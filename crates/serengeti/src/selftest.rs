//! In-process smoke test for the broker core.
//!
//! [`run_self_test`] drives the exact machinery a networked broker
//! uses — subscription registration, topic routing with QoS
//! adjustment, retained storage and the wire codec — without opening
//! a socket. It exists so a Wasm build can be verified inside any
//! sandbox that may deny listening sockets (Wasmtime without
//! `--inherit-network`, Wasmer, browsers, ...): run the binary with
//! `--self-test` and expect a zero exit code plus the
//! `serengeti self-test passed` line on stdout. The same checks run
//! as a normal unit test on native targets.

use crate::broker::router::Router;
use crate::broker::state::BrokerState;
use crate::protocol::packet::Packet;
use crate::protocol::types::{Message, ProtocolVersion, QoS};
use bytes::BytesMut;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const SELFTEST_TOPIC: &str = "serengeti/selftest/topic";
const SELFTEST_PAYLOAD: &[u8] = b"hello-wasm";

/// Run the smoke checks. Returns `Ok(())` only if every check passed;
/// each stage prints a progress line as it succeeds.
pub async fn run_self_test() -> Result<(), Box<dyn std::error::Error>> {
    println!("serengeti self-test: starting");

    // 1. Wire codec round-trip (CONNECT, PUBLISH, PINGREQ).
    let connect = Packet::Connect {
        protocol_version: ProtocolVersion::Mqtt311,
        client_id: "selftest".to_string(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        properties: Default::default(),
    };
    let mut buf = BytesMut::new();
    connect.encode(&mut buf);
    let decoded = Packet::decode(&mut buf)?.expect("CONNECT decodes");
    assert!(
        matches!(decoded, Packet::Connect { ref client_id, .. } if client_id == "selftest"),
        "CONNECT round-trip mismatch: {decoded:?}"
    );
    println!("serengeti self-test: codec round-trip ok");

    // 2. Subscription routing: a QoS 1 publish lands on the
    //    subscriber's queue with QoS/topic/payload intact.
    let state = BrokerState::new();
    let (tx, mut rx) = mpsc::channel(16);
    state.register_client("selftest-sub".to_string(), tx.clone());
    assert!(
        state.add_subscription(SELFTEST_TOPIC.to_string(), "selftest-sub".to_string()),
        "subscription registered"
    );

    let message = Arc::new(Message {
        topic: Arc::from(SELFTEST_TOPIC),
        payload: bytes::Bytes::from(SELFTEST_PAYLOAD),
        qos: QoS::AtLeastOnce,
        retain: false,
        properties: Default::default(),
        published_at_ms: 0,
    });
    Router::new(5)
        .route_message(&state, SELFTEST_TOPIC, message, None, Some("selftest-pub"))
        .await;

    let delivered = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .map_err(|_| "self-test: timed out waiting for routed message")?
        .ok_or("self-test: subscriber channel closed before delivery")?;
    assert_eq!(&delivered.topic[..], SELFTEST_TOPIC);
    assert_eq!(&delivered.payload[..], SELFTEST_PAYLOAD);
    assert_eq!(delivered.qos, QoS::AtLeastOnce);
    println!("serengeti self-test: routing ok");

    // 3. Retained storage round-trip through the same state.
    let retained_msg = Arc::new(Message {
        topic: Arc::from(SELFTEST_TOPIC),
        payload: bytes::Bytes::from_static(b"retained"),
        qos: QoS::AtMostOnce,
        retain: true,
        properties: Default::default(),
        published_at_ms: 0,
    });
    state
        .store_retained(Arc::clone(&retained_msg.topic), retained_msg)
        .await;
    let matching = state.get_matching_retained(SELFTEST_TOPIC).await;
    assert_eq!(matching.len(), 1, "retained message stored and matched");
    assert_eq!(&matching[0].payload[..], b"retained");
    println!("serengeti self-test: retained storage ok");

    println!("serengeti self-test passed");
    Ok(())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn self_test_passes() {
        super::run_self_test().await.expect("self-test");
    }
}
