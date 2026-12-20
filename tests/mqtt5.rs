//! End-to-end MQTT 5.0 integration tests over raw TCP, plus a
//! rumqttc v5 interop test and direct BrokerState semantics tests.
//!
//! The raw client speaks the wire protocol through the crate's own
//! `Packet` codec, so these tests pin both the codec and the broker
//! behaviour (negotiation, session expiry, offline queueing, will
//! delay, topic aliases, flow control, subscription options, shared
//! subscriptions, `$` topics, maximum packet size).

use bytes::{Bytes, BytesMut};
use serengeti::broker::Broker;
use serengeti::broker::state::{BrokerState, SessionState};
use serengeti::protocol::packet::{Packet, SubscriptionRequest, WillMessage};
use serengeti::protocol::properties::{
    ConnectProperties, PublishProperties, SubscribeProperties, UserProperty, WillProperties,
};
use serengeti::protocol::types::{
    Message, ProtocolVersion, QoS, RetainHandling, SubscriptionOptions,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Broker fixture
// ---------------------------------------------------------------------------

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn start_broker(max_read_buffer_size: usize) -> (u16, CancellationToken) {
    let port = free_port();
    let token = CancellationToken::new();
    let broker = Broker::new();
    let run_token = token.clone();
    // Own runtime on a plain thread: Broker::run's future need not be
    // Send, and this also isolates the broker from the test runtime.
    // SERENGETI_TEST_WORKERS=N (N > 1) runs the broker on a multi-thread
    // runtime instead, which exercises the code paths that differ by worker
    // count (for example spawned vs inline CONNECT handshakes).
    let workers: usize = std::env::var("SERENGETI_TEST_WORKERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    std::thread::spawn(move || {
        let runtime = if workers > 1 {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
                .unwrap()
        } else {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        runtime.block_on(async move {
            let _ = broker
                .run(
                    &format!("127.0.0.1:{port}"),
                    262_144,
                    1024,
                    max_read_buffer_size,
                    1_048_576,
                    100,
                    5,
                    run_token,
                )
                .await;
        });
    });
    // Wait until the listener accepts.
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return (port, token);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("broker did not start on port {port}");
}

// ---------------------------------------------------------------------------
// Raw client
// ---------------------------------------------------------------------------

struct RawClient {
    stream: TcpStream,
    buf: BytesMut,
    version: ProtocolVersion,
}

#[derive(Default)]
struct ConnectArgs {
    client_id: String,
    clean_start: bool,
    keep_alive: u16,
    will: Option<WillMessage>,
    username: Option<String>,
    password: Option<String>,
    properties: ConnectProperties,
}

impl RawClient {
    async fn connect(port: u16, args: ConnectArgs) -> Self {
        let mut client = Self {
            stream: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            buf: BytesMut::new(),
            version: ProtocolVersion::Mqtt5,
        };
        client
            .send(&Packet::Connect {
                protocol_version: ProtocolVersion::Mqtt5,
                keep_alive: if args.keep_alive == 0 {
                    10
                } else {
                    args.keep_alive
                },
                client_id: args.client_id,
                clean_start: args.clean_start,
                username: args.username,
                password: args.password,
                will: args.will,
                properties: args.properties,
            })
            .await;
        client
    }

    async fn connect_v311(port: u16, client_id: &str) -> Self {
        let mut client = Self {
            stream: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            buf: BytesMut::new(),
            version: ProtocolVersion::Mqtt311,
        };
        client
            .send(&Packet::Connect {
                protocol_version: ProtocolVersion::Mqtt311,
                keep_alive: 10,
                client_id: client_id.to_string(),
                clean_start: true,
                username: None,
                password: None,
                will: None,
                properties: ConnectProperties::default(),
            })
            .await;
        client
    }

    async fn send(&mut self, packet: &Packet) {
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        self.stream.write_all(&buf).await.unwrap();
    }

    async fn recv_timeout(&mut self, ms: u64) -> Option<Packet> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
        loop {
            match Packet::decode_with_version(&mut self.buf, Some(self.version)) {
                Ok(Some(packet)) => return Some(packet),
                Ok(None) => {}
                Err(e) => panic!("decode error: {e:?}"),
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let mut chunk = [0u8; 8192];
            match tokio::time::timeout(remaining, self.stream.read(&mut chunk)).await {
                Ok(Ok(0)) => return None,
                Ok(Ok(n)) => self.buf.extend_from_slice(&chunk[..n]),
                Ok(Err(e)) => panic!("read error: {e}"),
                Err(_) => return None,
            }
        }
    }

    async fn recv(&mut self) -> Packet {
        self.recv_timeout(3000)
            .await
            .expect("timed out waiting for packet")
    }

    async fn expect_silence(&mut self, ms: u64, what: &str) {
        if let Some(packet) = self.recv_timeout(ms).await {
            panic!("expected silence ({what}), got {packet:?}")
        }
    }

    async fn expect_connack(
        &mut self,
    ) -> (bool, u8, serengeti::protocol::properties::ConnackProperties) {
        match self.recv().await {
            Packet::ConnAck {
                session_present,
                reason_code,
                properties,
                ..
            } => (session_present, reason_code, properties),
            other => panic!("expected CONNACK, got {other:?}"),
        }
    }

    async fn subscribe(
        &mut self,
        packet_id: u16,
        topics: Vec<SubscriptionRequest>,
        sub_id: Option<u32>,
    ) -> Vec<u8> {
        self.send(&Packet::Subscribe {
            packet_id,
            topics,
            properties: SubscribeProperties {
                subscription_identifier: sub_id,
                ..Default::default()
            },
            protocol_version: self.version,
        })
        .await;
        match self.recv().await {
            Packet::SubAck { reason_codes, .. } => reason_codes,
            other => panic!("expected SUBACK, got {other:?}"),
        }
    }

    async fn publish(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
        packet_id: Option<u16>,
        properties: PublishProperties,
    ) {
        self.send(&Packet::Publish {
            topic: Arc::from(topic),
            qos,
            retain,
            dup: false,
            payload: Bytes::copy_from_slice(payload),
            packet_id,
            properties,
            protocol_version: self.version,
        })
        .await;
    }

    async fn publish_qos1(&mut self, topic: &str, payload: &[u8], packet_id: u16) {
        self.publish(
            topic,
            payload,
            QoS::AtLeastOnce,
            false,
            Some(packet_id),
            Default::default(),
        )
        .await;
        match self.recv().await {
            Packet::PubAck { packet_id: pid, .. } => assert_eq!(pid, packet_id),
            other => panic!("expected PUBACK, got {other:?}"),
        }
    }

    async fn graceful_disconnect(&mut self) {
        let _ = self.send(&Packet::disconnect(self.version)).await;
    }
}

#[tokio::test]
async fn v5_publish_with_subscription_identifier_is_protocol_error() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "subid-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    // [MQTT-3.3.4-6]: a client-to-server PUBLISH MUST NOT contain a
    // Subscription Identifier.
    pubc.publish(
        "some/topic",
        b"x",
        QoS::AtMostOnce,
        false,
        None,
        PublishProperties {
            subscription_identifiers: vec![9],
            ..Default::default()
        },
    )
    .await;
    match pubc.recv().await {
        Packet::Disconnect { reason_code, .. } => assert_eq!(reason_code, 0x82),
        other => panic!("expected DISCONNECT 0x82, got {other:?}"),
    }
    token.cancel();
}

fn opts(qos: QoS) -> SubscriptionOptions {
    SubscriptionOptions {
        qos,
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Negotiation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_connect_negotiation_properties() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "negotiator".into(),
            clean_start: true,
            properties: ConnectProperties {
                session_expiry_interval: Some(60),
                receive_maximum: Some(10),
                maximum_packet_size: Some(1 << 20),
                topic_alias_maximum: Some(4),
                request_response_information: Some(true),
                request_problem_information: Some(true),
                user_properties: vec![UserProperty::new("region", "eu")],
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    let (session_present, rc, props) = client.expect_connack().await;
    assert!(!session_present);
    assert_eq!(rc, 0);
    assert_eq!(props.receive_maximum, Some(1024));
    assert_eq!(props.maximum_packet_size, Some(10 * 1024 * 1024));
    assert_eq!(props.topic_alias_maximum, Some(16));
    assert_eq!(props.wildcard_subscription_available, Some(1));
    assert_eq!(props.subscription_identifiers_available, Some(1));
    assert_eq!(props.shared_subscription_available, Some(1));
    assert_eq!(props.retain_available, Some(1));
    assert!(props.response_information.is_some());
    token.cancel();
}

#[tokio::test]
async fn v5_empty_client_id_gets_assigned_identifier() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: String::new(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    let (_, rc, props) = client.expect_connack().await;
    assert_eq!(rc, 0);
    let assigned = props
        .assigned_client_identifier
        .expect("assigned id present");
    assert!(!assigned.is_empty());
    token.cancel();
}

#[tokio::test]
async fn v5_empty_client_id_with_clean_start_false_rejected() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: String::new(),
            clean_start: false,
            ..Default::default()
        },
    )
    .await;
    let (_, rc, _) = client.expect_connack().await;
    assert_eq!(rc, 0x85, "Client Identifier not valid");
    token.cancel();
}

#[tokio::test]
async fn v5_authentication_method_rejected() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "auth-method".into(),
            clean_start: true,
            properties: ConnectProperties {
                authentication_method: Some("PLAIN".into()),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    let (_, rc, _) = client.expect_connack().await;
    assert_eq!(rc, 0x8C, "Bad authentication method");
    token.cancel();
}

#[tokio::test]
async fn v5_unsupported_protocol_version_gets_connack_84() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // CONNECT with Protocol Level 6.
    let mut body = BytesMut::new();
    body.extend_from_slice(&[0x00, 0x04]);
    body.extend_from_slice(b"MQTT");
    body.extend_from_slice(&[6, 0x02]);
    body.extend_from_slice(&[0x00, 0x0A]);
    body.extend_from_slice(&[0x00, 0x01]);
    body.extend_from_slice(b"x");
    let mut frame = BytesMut::new();
    frame.extend_from_slice(&[0x10, body.len() as u8]);
    frame.extend_from_slice(&body);
    stream.write_all(&frame).await.unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
        .await
        .unwrap()
        .unwrap();
    buf.extend_from_slice(&chunk[..n]);
    match Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5))
        .unwrap()
        .unwrap()
    {
        Packet::ConnAck { reason_code, .. } => assert_eq!(reason_code, 0x84),
        other => panic!("expected CONNACK 0x84, got {other:?}"),
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// Publish/subscribe semantics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_publish_properties_pass_through_and_subscription_id() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "props-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    let codes = sub
        .subscribe(
            1,
            vec![SubscriptionRequest {
                topic_filter: "props/topic".into(),
                options: opts(QoS::AtLeastOnce),
            }],
            Some(7),
        )
        .await;
    assert_eq!(codes, vec![1]);

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "props-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish(
        "props/topic",
        b"hello",
        QoS::AtLeastOnce,
        false,
        Some(3),
        PublishProperties {
            payload_format_indicator: Some(1),
            message_expiry_interval: Some(600),
            content_type: Some("text/plain".into()),
            response_topic: Some("props/reply".into()),
            correlation_data: Some(Bytes::from_static(b"corr")),
            user_properties: vec![UserProperty::new("trace", "abc")],
            ..Default::default()
        },
    )
    .await;

    match sub.recv().await {
        Packet::Publish {
            topic,
            qos,
            retain,
            properties,
            payload,
            packet_id,
            ..
        } => {
            assert_eq!(topic.as_ref(), "props/topic");
            assert_eq!(qos, QoS::AtLeastOnce);
            assert!(!retain);
            assert_eq!(payload, Bytes::from_static(b"hello"));
            assert_eq!(packet_id, Some(1));
            assert_eq!(properties.payload_format_indicator, Some(1));
            assert_eq!(properties.content_type.as_deref(), Some("text/plain"));
            assert_eq!(properties.response_topic.as_deref(), Some("props/reply"));
            assert_eq!(
                properties.correlation_data,
                Some(Bytes::from_static(b"corr"))
            );
            assert_eq!(properties.subscription_identifiers, vec![7]);
            assert_eq!(properties.user_properties.len(), 1);
            assert_eq!(properties.user_properties[0].key, "trace");
            assert!(properties.message_expiry_interval.unwrap() > 0);
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_qos2_full_flow() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "q2-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("q2/topic", QoS::ExactlyOnce)],
        None,
    )
    .await;

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "q2-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish(
        "q2/topic",
        b"exactly",
        QoS::ExactlyOnce,
        false,
        Some(77),
        Default::default(),
    )
    .await;
    match pubc.recv().await {
        Packet::PubRec { packet_id, .. } => assert_eq!(packet_id, 77),
        other => panic!("expected PUBREC, got {other:?}"),
    }
    pubc.send(&Packet::pubrel(77)).await;

    match sub.recv().await {
        Packet::Publish {
            qos,
            payload,
            packet_id,
            ..
        } => {
            assert_eq!(qos, QoS::ExactlyOnce);
            assert_eq!(payload, Bytes::from_static(b"exactly"));
            let pid = packet_id.unwrap();
            sub.send(&Packet::pubrec(pid)).await;
            match sub.recv().await {
                Packet::PubRel {
                    packet_id: prel_pid,
                    ..
                } => assert_eq!(prel_pid, pid),
                other => panic!("expected PUBREL, got {other:?}"),
            }
            sub.send(&Packet::pubcomp(pid)).await;
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    }
    match pubc.recv().await {
        Packet::PubComp { packet_id, .. } => assert_eq!(packet_id, 77),
        other => panic!("expected PUBCOMP, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_retained_and_retain_handling() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rh-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish(
        "rh/topic",
        b"state",
        QoS::AtLeastOnce,
        true,
        Some(5),
        Default::default(),
    )
    .await;
    // Drain the PUBACK.
    let _ = pubc.recv().await;

    // Retain Handling 2 (never): no retained delivery.
    let mut sub_never = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rh-never".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub_never.expect_connack().await;
    sub_never
        .subscribe(
            1,
            vec![SubscriptionRequest {
                topic_filter: "rh/topic".into(),
                options: SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    retain_handling: RetainHandling::NeverSend,
                    ..Default::default()
                },
            }],
            None,
        )
        .await;
    sub_never
        .expect_silence(400, "RH=2 must not send retained")
        .await;

    // Retain Handling 0: retained delivered after SUBACK, RETAIN=1.
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rh-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("rh/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    match sub.recv().await {
        Packet::Publish {
            retain, payload, ..
        } => {
            assert!(retain, "retained delivery must set RETAIN");
            assert_eq!(payload, Bytes::from_static(b"state"));
        }
        other => panic!("expected retained PUBLISH, got {other:?}"),
    }

    // Re-subscribing the existing filter with Retain Handling 1: no resend.
    sub.subscribe(
        2,
        vec![SubscriptionRequest {
            topic_filter: "rh/topic".into(),
            options: SubscriptionOptions {
                qos: QoS::AtLeastOnce,
                retain_handling: RetainHandling::SendIfNewSubscription,
                ..Default::default()
            },
        }],
        None,
    )
    .await;
    sub.expect_silence(400, "RH=1 existing subscription must not resend retained")
        .await;

    // A brand-new subscription with Retain Handling 1 does receive it.
    let mut sub_new = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rh-new".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub_new.expect_connack().await;
    sub_new
        .subscribe(
            1,
            vec![SubscriptionRequest {
                topic_filter: "rh/topic".into(),
                options: SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    retain_handling: RetainHandling::SendIfNewSubscription,
                    ..Default::default()
                },
            }],
            None,
        )
        .await;
    match sub_new.recv().await {
        Packet::Publish {
            retain, payload, ..
        } => {
            assert!(retain);
            assert_eq!(payload, Bytes::from_static(b"state"));
        }
        other => panic!("expected retained PUBLISH for new RH=1 sub, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_message_expiry_drops_stale_retained() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "exp-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish(
        "exp/topic",
        b"short-lived",
        QoS::AtLeastOnce,
        true,
        Some(5),
        PublishProperties {
            message_expiry_interval: Some(1),
            ..Default::default()
        },
    )
    .await;
    let _ = pubc.recv().await;

    tokio::time::sleep(Duration::from_millis(1300)).await;

    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "exp-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("exp/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    sub.expect_silence(500, "expired retained message must not be delivered")
        .await;
    token.cancel();
}

#[tokio::test]
async fn v5_no_local_and_retain_as_published() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "nl-client".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    client.expect_connack().await;
    client
        .subscribe(
            1,
            vec![SubscriptionRequest {
                topic_filter: "nl/topic".into(),
                options: SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: true,
                    ..Default::default()
                },
            }],
            None,
        )
        .await;
    client
        .publish(
            "nl/topic",
            b"mine",
            QoS::AtMostOnce,
            false,
            None,
            Default::default(),
        )
        .await;
    client
        .expect_silence(400, "No Local must suppress own publish")
        .await;

    let mut other = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "nl-other".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    other.expect_connack().await;
    other
        .publish(
            "nl/topic",
            b"theirs",
            QoS::AtLeastOnce,
            false,
            Some(9),
            Default::default(),
        )
        .await;
    let _ = other.recv().await; // PUBACK
    match client.recv().await {
        Packet::Publish { payload, .. } => assert_eq!(payload, Bytes::from_static(b"theirs")),
        p => panic!("expected other's publish, got {p:?}"),
    }

    // Retain As Published: live forwarding keeps the RETAIN flag.
    let mut rap_sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rap-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    rap_sub.expect_connack().await;
    rap_sub
        .subscribe(
            1,
            vec![SubscriptionRequest {
                topic_filter: "rap/topic".into(),
                options: SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    retain_as_published: true,
                    ..Default::default()
                },
            }],
            None,
        )
        .await;
    other
        .publish(
            "rap/topic",
            b"live-retained",
            QoS::AtLeastOnce,
            true,
            Some(10),
            Default::default(),
        )
        .await;
    let _ = other.recv().await;
    match rap_sub.recv().await {
        Packet::Publish {
            retain, payload, ..
        } => {
            assert!(retain, "RAP=1 live forwarding keeps RETAIN");
            assert_eq!(payload, Bytes::from_static(b"live-retained"));
        }
        p => panic!("expected RAP publish, got {p:?}"),
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// Topic aliases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_topic_alias_inbound_and_outbound() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "alias-pub".into(),
            clean_start: true,
            properties: ConnectProperties {
                topic_alias_maximum: Some(4),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;

    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "alias-sub".into(),
            clean_start: true,
            properties: ConnectProperties {
                topic_alias_maximum: Some(4),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest {
            topic_filter: "alias/topic".into(),
            options: opts(QoS::AtMostOnce),
        }],
        None,
    )
    .await;

    // Inbound: bind alias 3 to the topic, then reuse it with empty name.
    pubc.publish(
        "alias/topic",
        b"one",
        QoS::AtMostOnce,
        false,
        None,
        PublishProperties {
            topic_alias: Some(3),
            ..Default::default()
        },
    )
    .await;
    pubc.publish(
        "",
        b"two",
        QoS::AtMostOnce,
        false,
        None,
        PublishProperties {
            topic_alias: Some(3),
            ..Default::default()
        },
    )
    .await;

    // Outbound (broker -> sub): the first aliased delivery carries the
    // full Topic Name together with the alias (the binding); only
    // subsequent deliveries may omit the topic (3.3.2.3.4).
    match sub.recv().await {
        Packet::Publish {
            topic,
            payload,
            properties,
            ..
        } => {
            assert_eq!(payload.as_ref(), b"one");
            assert_eq!(
                topic.as_ref(),
                "alias/topic",
                "first aliased delivery must carry the binding topic name"
            );
            assert_eq!(properties.topic_alias, Some(1));
        }
        other => panic!("expected binding PUBLISH, got {other:?}"),
    }
    match sub.recv().await {
        Packet::Publish {
            topic,
            payload,
            properties,
            ..
        } => {
            assert_eq!(payload.as_ref(), b"two");
            assert!(
                topic.is_empty(),
                "bound alias delivery must have empty topic, got {topic:?}"
            );
            assert_eq!(
                properties.topic_alias,
                Some(1),
                "same topic reuses its alias"
            );
        }
        other => panic!("expected aliased PUBLISH, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_topic_alias_invalid_disconnects() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "alias-bad".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    // Alias 99 exceeds the server-advertised maximum of 16.
    pubc.publish(
        "some/topic",
        b"x",
        QoS::AtMostOnce,
        false,
        None,
        PublishProperties {
            topic_alias: Some(99),
            ..Default::default()
        },
    )
    .await;
    match pubc.recv().await {
        Packet::Disconnect { reason_code, .. } => assert_eq!(reason_code, 0x94),
        other => panic!("expected DISCONNECT 0x94, got {other:?}"),
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// Sessions: expiry, offline queue, clean start
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_session_expiry_offline_queue_redelivered() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let persistent_props = ConnectProperties {
        session_expiry_interval: Some(60),
        ..Default::default()
    };
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "durable-sub".into(),
            clean_start: false,
            properties: persistent_props.clone(),
            ..Default::default()
        },
    )
    .await;
    let (present, _, _) = sub.expect_connack().await;
    assert!(!present);
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("durable/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    sub.graceful_disconnect().await;
    drop(sub);

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "durable-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish_qos1("durable/topic", b"while-away", 4).await;

    let mut sub2 = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "durable-sub".into(),
            clean_start: false,
            properties: persistent_props,
            ..Default::default()
        },
    )
    .await;
    let (present, rc, _) = sub2.expect_connack().await;
    assert_eq!(rc, 0);
    assert!(present, "session must be reported present on resume");
    match sub2.recv().await {
        Packet::Publish { payload, .. } => {
            assert_eq!(payload, Bytes::from_static(b"while-away"))
        }
        other => panic!("expected queued PUBLISH, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_clean_start_discards_prior_session() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let persistent_props = ConnectProperties {
        session_expiry_interval: Some(60),
        ..Default::default()
    };
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "clean-sub".into(),
            clean_start: false,
            properties: persistent_props.clone(),
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("clean/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    sub.graceful_disconnect().await;
    drop(sub);

    let mut sub2 = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "clean-sub".into(),
            clean_start: true,
            properties: persistent_props,
            ..Default::default()
        },
    )
    .await;
    let (present, _, _) = sub2.expect_connack().await;
    assert!(!present, "Clean Start must discard the prior session");

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "clean-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish_qos1("clean/topic", b"nobody", 3).await;
    sub2.expect_silence(400, "clean-started session has no subscriptions")
        .await;
    token.cancel();
}

#[tokio::test]
async fn v5_session_expiry_zero_discards_at_disconnect() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    // No Session Expiry Interval property => 0.
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "zero-sub".into(),
            clean_start: false,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("zero/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    sub.graceful_disconnect().await;
    drop(sub);

    let mut sub2 = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "zero-sub".into(),
            clean_start: false,
            ..Default::default()
        },
    )
    .await;
    let (present, _, _) = sub2.expect_connack().await;
    assert!(!present, "expiry 0 session must not survive disconnect");
    token.cancel();
}

// ---------------------------------------------------------------------------
// Will delay
// ---------------------------------------------------------------------------

fn will_message(delay_secs: u32) -> WillMessage {
    WillMessage {
        topic: Bytes::from_static(b"will/topic"),
        message: Bytes::from_static(b"gone"),
        qos: QoS::AtLeastOnce,
        retain: false,
        properties: WillProperties {
            will_delay_interval: Some(delay_secs),
            content_type: Some("text/plain".into()),
            user_properties: vec![UserProperty::new("wk", "wv")],
            ..Default::default()
        },
    }
}

#[tokio::test]
async fn v5_will_delay_defers_and_carries_properties() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "will-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("will/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;

    let mut willc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "will-client".into(),
            clean_start: false,
            will: Some(will_message(1)),
            properties: ConnectProperties {
                session_expiry_interval: Some(60),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    willc.expect_connack().await;
    // Ungraceful disconnect (socket drop, no DISCONNECT).
    drop(willc);

    sub.expect_silence(400, "will must be delayed by Will Delay Interval")
        .await;
    match sub.recv_timeout(3000).await {
        Some(Packet::Publish {
            payload,
            properties,
            ..
        }) => {
            assert_eq!(payload, Bytes::from_static(b"gone"));
            assert_eq!(properties.content_type.as_deref(), Some("text/plain"));
            assert_eq!(properties.user_properties.len(), 1);
            assert_eq!(properties.user_properties[0].key, "wk");
        }
        other => panic!("expected delayed will PUBLISH, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_will_delay_cancelled_by_clean_start_false_reconnect() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "will2-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("will/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;

    let mut willc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "will2-client".into(),
            clean_start: false,
            will: Some(will_message(1)),
            properties: ConnectProperties {
                session_expiry_interval: Some(60),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    willc.expect_connack().await;
    drop(willc);

    // Reconnect with Clean Start=0 inside the delay window.
    let mut again = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "will2-client".into(),
            clean_start: false,
            properties: ConnectProperties {
                session_expiry_interval: Some(60),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    again.expect_connack().await;

    sub.expect_silence(1800, "will must be cancelled by Clean Start=0 reconnect")
        .await;
    token.cancel();
}

#[tokio::test]
async fn v5_clean_start_with_positive_expiry_still_persists() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let props60 = ConnectProperties {
        session_expiry_interval: Some(60),
        ..Default::default()
    };
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "clean-persist-sub".into(),
            clean_start: true,
            properties: props60.clone(),
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("cp/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;
    sub.graceful_disconnect().await;
    drop(sub);

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "cp-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish_qos1("cp/topic", b"queued-for-clean-start", 4)
        .await;

    // Clean Start=1 discarded only the *prior* session at connect;
    // the session it created persists because expiry is positive.
    let mut sub2 = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "clean-persist-sub".into(),
            clean_start: false,
            properties: props60,
            ..Default::default()
        },
    )
    .await;
    let (present, _, _) = sub2.expect_connack().await;
    assert!(present, "Clean Start=1 + expiry>0 session must persist");
    match sub2.recv().await {
        Packet::Publish { payload, .. } => {
            assert_eq!(payload, Bytes::from_static(b"queued-for-clean-start"))
        }
        other => panic!("expected queued PUBLISH, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_will_delay_bounded_by_session_expiry() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "willb-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("will/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;

    // Session Expiry absent (= 0): the session ends at disconnect, so
    // a 5s Will Delay must not hold the will (3.1.3.2.2).
    let mut willc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "willb-client".into(),
            clean_start: false,
            will: Some(will_message(5)),
            ..Default::default()
        },
    )
    .await;
    willc.expect_connack().await;
    drop(willc);

    match sub.recv_timeout(2000).await {
        Some(Packet::Publish { payload, .. }) => {
            assert_eq!(payload, Bytes::from_static(b"gone"));
        }
        other => panic!("expected prompt will (bounded by expiry 0), got {other:?}"),
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// Flow control and packet-size limits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_receive_maximum_limits_inflight() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rm-sub".into(),
            clean_start: true,
            properties: ConnectProperties {
                receive_maximum: Some(1),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("rm/topic", QoS::AtLeastOnce)],
        None,
    )
    .await;

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "rm-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    for (i, payload) in [b"m1".as_slice(), b"m2".as_slice(), b"m3".as_slice()]
        .iter()
        .enumerate()
    {
        pubc.publish_qos1("rm/topic", payload, (i + 1) as u16).await;
    }

    let first_pid = match sub.recv().await {
        Packet::Publish {
            payload, packet_id, ..
        } => {
            assert_eq!(payload.as_ref(), b"m1");
            packet_id.unwrap()
        }
        other => panic!("expected first PUBLISH, got {other:?}"),
    };
    sub.expect_silence(400, "Receive Maximum=1 must hold the second publish")
        .await;
    sub.send(&Packet::puback(first_pid)).await;
    match sub.recv().await {
        Packet::Publish { payload, .. } => assert_eq!(payload.as_ref(), b"m2"),
        other => panic!("expected second PUBLISH after PUBACK, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_client_maximum_packet_size_enforced_outbound() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "small-sub".into(),
            clean_start: true,
            properties: ConnectProperties {
                maximum_packet_size: Some(48),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    let (_, _, props) = sub.expect_connack().await;
    assert_eq!(props.maximum_packet_size, Some(10 * 1024 * 1024));
    sub.subscribe(
        1,
        vec![SubscriptionRequest::new("small/topic", QoS::AtMostOnce)],
        None,
    )
    .await;

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "small-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    pubc.publish(
        "small/topic",
        &[b'x'; 200],
        QoS::AtMostOnce,
        false,
        None,
        Default::default(),
    )
    .await;

    match sub.recv().await {
        Packet::Disconnect { reason_code, .. } => assert_eq!(reason_code, 0x95),
        other => panic!("expected DISCONNECT 0x95, got {other:?}"),
    }
    token.cancel();
}

#[tokio::test]
async fn v5_server_maximum_packet_size_enforced_inbound() {
    // Broker advertises (and enforces) a 256-byte Maximum Packet Size.
    let (port, token) = start_broker(256).await;
    let mut client = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "big-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    let (_, _, props) = client.expect_connack().await;
    assert_eq!(props.maximum_packet_size, Some(256));
    client
        .publish(
            "big/topic",
            &vec![b'y'; 600],
            QoS::AtMostOnce,
            false,
            None,
            Default::default(),
        )
        .await;
    match client.recv().await {
        Packet::Disconnect { reason_code, .. } => assert_eq!(reason_code, 0x95),
        other => panic!("expected DISCONNECT 0x95, got {other:?}"),
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// Shared subscriptions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v5_shared_subscription_delivers_to_one_member() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut members = Vec::new();
    for id in ["shared-a", "shared-b"] {
        let mut m = RawClient::connect(
            port,
            ConnectArgs {
                client_id: id.into(),
                clean_start: true,
                ..Default::default()
            },
        )
        .await;
        m.expect_connack().await;
        m.subscribe(
            1,
            vec![SubscriptionRequest::new(
                "$share/grp1/shared/topic",
                QoS::AtLeastOnce,
            )],
            None,
        )
        .await;
        members.push(m);
    }

    let mut pubc = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "shared-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    pubc.expect_connack().await;
    for i in 0..4u16 {
        pubc.publish_qos1("shared/topic", format!("msg{i}").as_bytes(), i + 1)
            .await;
    }

    let mut counts = [0usize, 0usize];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while counts.iter().sum::<usize>() < 4 && tokio::time::Instant::now() < deadline {
        for (idx, member) in members.iter_mut().enumerate() {
            if let Some(Packet::Publish { packet_id, .. }) = member.recv_timeout(150).await {
                counts[idx] += 1;
                if let Some(pid) = packet_id {
                    member.send(&Packet::puback(pid)).await;
                }
            }
        }
    }
    assert_eq!(
        counts.iter().sum::<usize>(),
        4,
        "each message delivered exactly once: {counts:?}"
    );
    assert!(
        counts[0] >= 1 && counts[1] >= 1,
        "round-robin should spread load: {counts:?}"
    );
    token.cancel();
}

// ---------------------------------------------------------------------------
// MQTT 3.1.1 regression over the wire
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v311_wire_regression() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut client = RawClient::connect_v311(port, "legacy-client").await;
    match client.recv().await {
        Packet::ConnAck {
            session_present,
            reason_code,
            protocol_version,
            ..
        } => {
            assert!(!session_present);
            assert_eq!(reason_code, 0);
            assert_eq!(protocol_version, ProtocolVersion::Mqtt311);
        }
        other => panic!("expected v3 CONNACK, got {other:?}"),
    }
    let codes = client
        .subscribe(
            7,
            vec![SubscriptionRequest::new("legacy/topic", QoS::AtLeastOnce)],
            None,
        )
        .await;
    assert_eq!(codes, vec![1]);

    client
        .publish(
            "legacy/topic",
            b"old-school",
            QoS::AtLeastOnce,
            false,
            Some(3),
            Default::default(),
        )
        .await;
    // Broker PUBACKs the publisher copy and forwards to the subscription
    // (same client): order between PUBACK and the forwarded PUBLISH is
    // PUBACK-last in this broker (route first, then ack), so accept the
    // forwarded publish first, then drain the PUBACK.
    match client.recv().await {
        Packet::Publish {
            payload,
            properties,
            ..
        } => {
            assert_eq!(payload, Bytes::from_static(b"old-school"));
            assert!(properties.is_empty(), "v3 publish carries no properties");
        }
        Packet::PubAck { packet_id, .. } => {
            assert_eq!(packet_id, 3);
            match client.recv().await {
                Packet::Publish { payload, .. } => {
                    assert_eq!(payload, Bytes::from_static(b"old-school"))
                }
                other => panic!("expected forwarded PUBLISH, got {other:?}"),
            }
        }
        other => panic!("expected PUBLISH/PUBACK, got {other:?}"),
    }
    if let Some(Packet::PubAck { packet_id, .. }) = client.recv_timeout(300).await {
        assert_eq!(packet_id, 3);
    }
    token.cancel();
}

// ---------------------------------------------------------------------------
// rumqttc v5 interop
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rumqttc_v5_interop() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let result = tokio::task::spawn_blocking(move || {
        use rumqttc::v5::Event;
        use rumqttc::v5::mqttbytes::QoS as RumQos;
        use rumqttc::v5::mqttbytes::v5::{
            Packet as RumPacket, PublishProperties as RumPublishProps,
        };
        use rumqttc::v5::{Client, MqttOptions};

        let mut options = MqttOptions::new("rumqttc-v5-test", "127.0.0.1", port);
        options.set_keep_alive(Duration::from_secs(5));
        let (client, mut connection) = Client::new(options, 10);
        client
            .subscribe("rumqttc/topic", RumQos::AtLeastOnce)
            .unwrap();
        client
            .publish_with_properties(
                "rumqttc/topic",
                RumQos::AtLeastOnce,
                false,
                Bytes::from_static(b"rumqttc-hello"),
                RumPublishProps {
                    payload_format_indicator: Some(1),
                    content_type: Some("text/plain".into()),
                    user_properties: vec![("trace".into(), "rum".into())],
                    ..Default::default()
                },
            )
            .unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            let event = connection
                .recv_timeout(Duration::from_secs(5))
                .expect("timeout")
                .expect("connection error");
            if let Event::Incoming(RumPacket::Publish(p)) = event {
                assert_eq!(p.topic, "rumqttc/topic");
                assert_eq!(&p.payload[..], b"rumqttc-hello");
                let props = p.properties.expect("publish properties present");
                assert_eq!(props.content_type.as_deref(), Some("text/plain"));
                assert_eq!(props.payload_format_indicator, Some(1));
                assert_eq!(props.user_properties, vec![("trace".into(), "rum".into())]);
                return Ok::<(), String>(());
            }
        }
        Err("rumqttc did not receive its own v5 publish".to_string())
    })
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("rumqttc interop failed: {e}"),
        Err(e) => panic!("rumqttc task failed: {e}"),
    }
    token.cancel();
}

#[tokio::test]
async fn overlapping_subscriptions_deliver_once_end_to_end() {
    let (port, token) = start_broker(10 * 1024 * 1024).await;
    let mut sub = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "ov-sub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    sub.expect_connack().await;
    let filters = ["ov/#", "ov/+", "ov/x"];
    let reason_codes = sub
        .subscribe(
            1,
            filters
                .iter()
                .map(|filter| SubscriptionRequest {
                    topic_filter: (*filter).into(),
                    options: SubscriptionOptions {
                        qos: QoS::AtMostOnce,
                        ..Default::default()
                    },
                })
                .collect(),
            None,
        )
        .await;
    assert_eq!(reason_codes, vec![0, 0, 0]);

    let mut publisher = RawClient::connect(
        port,
        ConnectArgs {
            client_id: "ov-pub".into(),
            clean_start: true,
            ..Default::default()
        },
    )
    .await;
    publisher.expect_connack().await;
    publisher
        .publish(
            "ov/x",
            b"once",
            QoS::AtMostOnce,
            false,
            None,
            Default::default(),
        )
        .await;

    match sub.recv().await {
        Packet::Publish { topic, payload, .. } => {
            assert_eq!(topic.as_ref(), "ov/x");
            assert_eq!(payload.as_ref(), b"once");
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    }
    sub.expect_silence(400, "overlapping filters must deliver one copy")
        .await;
    token.cancel();
}

// ---------------------------------------------------------------------------
// BrokerState direct semantics
// ---------------------------------------------------------------------------

#[test]
fn state_matching_best_qos_and_subscription_ids() {
    let state = BrokerState::new();
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    state.register_client("c1".into(), tx);
    state.add_subscription_with_options(
        "a/#".into(),
        "c1".into(),
        SubscriptionOptions {
            qos: QoS::AtMostOnce,
            subscription_identifier: Some(5),
            ..Default::default()
        },
    );
    state.add_subscription_with_options(
        "a/b".into(),
        "c1".into(),
        SubscriptionOptions {
            qos: QoS::ExactlyOnce,
            subscription_identifier: Some(9),
            ..Default::default()
        },
    );
    let targets = state.matching_delivery_targets("a/b", Some("publisher"));
    assert_eq!(
        targets.len(),
        1,
        "overlapping filters collapse to one delivery"
    );
    assert_eq!(targets[0].options.qos, QoS::ExactlyOnce);
    assert_eq!(targets[0].subscription_identifiers, vec![5, 9]);
}

#[test]
fn state_dollar_topic_rule() {
    let state = BrokerState::new();
    state.add_subscription("#".into(), "wild".into());
    state.add_subscription("$SYS/#".into(), "syswatch".into());
    let targets = state.matching_delivery_targets("$SYS/broker/uptime", None);
    let ids: Vec<&str> = targets.iter().map(|t| t.client_id.as_ref()).collect();
    assert_eq!(
        ids,
        vec!["syswatch"],
        "wildcard-first filter must not match $ topics"
    );
}

#[test]
fn state_no_local_eligibility() {
    let state = BrokerState::new();
    state.add_subscription_with_options(
        "local/topic".into(),
        "selfish".into(),
        SubscriptionOptions {
            qos: QoS::AtLeastOnce,
            no_local: true,
            ..Default::default()
        },
    );
    assert!(
        state
            .matching_delivery_targets("local/topic", Some("selfish"))
            .is_empty()
    );
    assert_eq!(
        state
            .matching_delivery_targets("local/topic", Some("other"))
            .len(),
        1
    );
}

#[test]
fn state_shared_round_robin() {
    let state = BrokerState::new();
    for id in ["m1", "m2"] {
        state.add_subscription_with_options(
            "$share/grp/shared/topic".into(),
            id.into(),
            SubscriptionOptions {
                qos: QoS::AtLeastOnce,
                ..Default::default()
            },
        );
    }
    let mut counts = std::collections::HashMap::new();
    for _ in 0..4 {
        let targets = state.matching_delivery_targets("shared/topic", None);
        assert_eq!(targets.len(), 1, "exactly one shared member per publish");
        *counts
            .entry(targets[0].client_id.to_string())
            .or_insert(0usize) += 1;
    }
    assert_eq!(counts.get("m1"), Some(&2));
    assert_eq!(counts.get("m2"), Some(&2));
}

#[test]
fn state_shared_distinct_filters_select_independently() {
    let state = BrokerState::new();
    state.add_subscription_with_options("$share/g/a/#".into(), "c1".into(), opts(QoS::AtLeastOnce));
    state.add_subscription_with_options("$share/g/a/b".into(), "c2".into(), opts(QoS::AtLeastOnce));
    // Distinct (group, filter) shared subscriptions each select one
    // member for the same matching publish.
    let targets = state.matching_delivery_targets("a/b", None);
    let mut ids: Vec<String> = targets.iter().map(|t| t.client_id.to_string()).collect();
    ids.sort();
    assert_eq!(ids, vec!["c1".to_string(), "c2".to_string()]);
}

#[test]
fn state_shared_not_suppressed_by_ordinary_match() {
    let state = BrokerState::new();
    state.add_subscription_with_options("shared/topic".into(), "c1".into(), opts(QoS::AtLeastOnce));
    state.add_subscription_with_options(
        "$share/g/shared/topic".into(),
        "c1".into(),
        opts(QoS::AtLeastOnce),
    );
    state.add_subscription_with_options(
        "$share/g/shared/topic".into(),
        "c2".into(),
        opts(QoS::AtLeastOnce),
    );
    let targets = state.matching_delivery_targets("shared/topic", None);
    // c1 gets its ordinary copy; the shared selection (round-robin
    // starts at c1) is independent and also lands on c1 here.
    assert_eq!(targets.len(), 2);
    assert!(targets.iter().any(|t| t.shared_group.is_none()));
    assert!(
        targets
            .iter()
            .any(|t| t.shared_group.as_deref() == Some("g"))
    );
}

#[test]
fn state_remove_session_state_if_current_protects_successor() {
    let state = BrokerState::new();
    let client = "succ-client".to_string();
    let gen1 = state.claim_client_generation(&client);
    let gen2 = state.claim_client_generation(&client);
    state.store_session_state(
        client.clone(),
        SessionState {
            clean_session: false,
            ..Default::default()
        },
    );
    assert!(!state.remove_session_state_if_current(&client, Some(gen1)));
    assert!(state.get_session_state(&client).is_some());
    assert!(state.remove_session_state_if_current(&client, Some(gen2)));
    assert!(state.get_session_state(&client).is_none());
}

#[tokio::test]
async fn state_offline_queue_and_expiry_prune() {
    let state = BrokerState::new();
    state.add_subscription("off/topic".into(), "offline-client".into());
    let msg = Arc::new(Message::new(
        Arc::from("off/topic"),
        Bytes::from_static(b"queued"),
        QoS::AtLeastOnce,
        false,
    ));
    state.store_session_state(
        "offline-client".into(),
        SessionState {
            clean_session: false,
            in_flight_messages: Default::default(),
            queued_messages: Default::default(),
            expires_at_ms: serengeti::protocol::types::now_ms() + 60_000,
            session_expiry_interval: 60,
        },
    );
    assert!(state.enqueue_offline_message("offline-client", Arc::clone(&msg)));
    let taken = state
        .take_session_state(&"offline-client".to_string())
        .unwrap();
    assert_eq!(taken.queued_messages.len(), 1);

    // An already-expired session prunes its subscriptions.
    state.store_session_state(
        "offline-client".into(),
        SessionState {
            clean_session: false,
            expires_at_ms: 1,
            ..Default::default()
        },
    );
    assert!(state.prune_expired_session("offline-client"));
    assert_eq!(state.subscription_count("offline-client"), 0);
}

/// A parked client with keep_alive=0 sends nothing and has no deadline, so
/// only ownership revalidation can notice that a newer connection took over
/// its client ID. The stale connection must still be closed promptly, also
/// when it sits behind more than one revalidation batch of silent clients.
#[tokio::test]
async fn takeover_closes_silent_parked_connection() {
    let (port, token) = start_broker(1_048_576).await;

    async fn connect_silent(port: u16, client_id: &str) -> RawClient {
        let mut client = RawClient {
            stream: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            buf: BytesMut::new(),
            version: ProtocolVersion::Mqtt311,
        };
        client
            .send(&Packet::Connect {
                protocol_version: ProtocolVersion::Mqtt311,
                keep_alive: 0,
                client_id: client_id.to_string(),
                clean_start: true,
                username: None,
                password: None,
                will: None,
                properties: ConnectProperties::default(),
            })
            .await;
        client.expect_connack().await;
        client
    }

    let mut victim = connect_silent(port, "silent-victim").await;
    // More silent clients than one revalidation batch (256), parked after
    // the victim so it is not simply first in line.
    let mut fillers = Vec::new();
    for i in 0..300 {
        fillers.push(connect_silent(port, &format!("silent-filler-{i}")).await);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let _successor = connect_silent(port, "silent-victim").await;

    // The stale connection is closed (EOF), possibly after a DISCONNECT.
    let closed = tokio::time::timeout(Duration::from_secs(3), async {
        let mut chunk = [0u8; 256];
        loop {
            match victim.stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "stale parked connection was not closed");

    // Unrelated silent clients stay connected: silence alone cannot tell a
    // connected client from a closed one, so also require a PINGRESP.
    let mut filler = fillers.pop().unwrap();
    filler.expect_silence(200, "filler stays parked").await;
    filler.send(&Packet::PingReq).await;
    assert!(
        matches!(filler.recv().await, Packet::PingResp),
        "filler must still be connected"
    );
    token.cancel();
}
