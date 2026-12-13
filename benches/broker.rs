#![allow(clippy::redundant_closure)]

use bytes::{Bytes, BytesMut};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use serengeti::broker::router::Router;
use serengeti::broker::state::BrokerState;
use serengeti::broker::trie::TopicTrie;
use serengeti::protocol::packet::Packet;
use serengeti::protocol::properties::{PublishProperties, UserProperty};
use serengeti::protocol::types::{Message, ProtocolVersion, QoS};
use serengeti::storage::RetainedStorage;
use std::{hint::black_box, sync::Arc};
use tokio::sync::mpsc;

fn bench_trie_find_matching(c: &mut Criterion) {
    let mut group = c.benchmark_group("topic_trie_find_matching");

    for num_subs in [100, 1000, 10000] {
        let mut trie = TopicTrie::new();
        for i in 0..num_subs {
            trie.insert(&format!("home/room{}/temp", i), &format!("client{}", i));
        }
        trie.insert("home/+/temp", "wildcard_client");
        trie.insert("home/#", "catch_all");

        group.bench_with_input(BenchmarkId::new("match", num_subs), &num_subs, |b, _| {
            b.iter(|| {
                black_box(trie.find_matching("home/room500/temp"));
            })
        });
    }
    group.finish();
}

fn bench_trie_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("topic_trie_insert");

    for num_subs in [100, 1000, 10000] {
        group.bench_with_input(BenchmarkId::new("insert", num_subs), &num_subs, |b, n| {
            b.iter_batched(
                || TopicTrie::new(),
                |mut trie| {
                    for i in 0..*n {
                        trie.insert(&format!("home/room{}/temp", i), &format!("client{}", i));
                    }
                    black_box(trie);
                },
                criterion::BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}

fn bench_packet_encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("packet_encode");

    let packets = vec![
        (
            "connack",
            Packet::connack(false, 0, ProtocolVersion::Mqtt311),
        ),
        ("puback", Packet::puback(42)),
        ("pingresp", Packet::PingResp),
        (
            "publish_qos0_small",
            Packet::publish(
                Arc::from("test/topic"),
                QoS::AtMostOnce,
                false,
                Bytes::from_static(b"hello"),
                None,
            ),
        ),
        (
            "publish_qos1_small",
            Packet::publish(
                Arc::from("test/topic"),
                QoS::AtLeastOnce,
                false,
                Bytes::from_static(b"hello"),
                Some(42),
            ),
        ),
        (
            "publish_qos0_10kb",
            Packet::publish(
                Arc::from("test/topic"),
                QoS::AtMostOnce,
                false,
                Bytes::from(vec![0u8; 10240]),
                None,
            ),
        ),
        // MQTT 5.0: properties are encoded on every publish.
        (
            "publish_v5_qos1_props",
            Packet::Publish {
                topic: Arc::from("test/topic"),
                qos: QoS::AtLeastOnce,
                retain: false,
                dup: false,
                payload: Bytes::from_static(b"hello"),
                packet_id: Some(42),
                properties: PublishProperties {
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(60),
                    content_type: Some("text/plain".into()),
                    user_properties: vec![UserProperty::new("trace-id", "abc-123")],
                    ..Default::default()
                },
                protocol_version: ProtocolVersion::Mqtt5,
            },
        ),
        (
            "connack_v5",
            Packet::connack(false, 0, ProtocolVersion::Mqtt5),
        ),
    ];

    for (name, packet) in packets {
        group.bench_function(name, |b| {
            b.iter(|| {
                let mut buf = BytesMut::with_capacity(1024);
                black_box(&packet).encode(&mut buf);
                black_box(buf);
            })
        });
    }
    group.finish();
}

fn bench_packet_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("packet_decode");

    let mut encode_buf = BytesMut::new();
    Packet::publish(
        Arc::from("test/topic"),
        QoS::AtMostOnce,
        false,
        Bytes::from_static(b"hello"),
        None,
    )
    .encode(&mut encode_buf);
    let encoded_publish = encode_buf.freeze();

    let mut encode_buf = BytesMut::new();
    Packet::Publish {
        topic: Arc::from("test/topic"),
        qos: QoS::AtLeastOnce,
        retain: false,
        dup: false,
        payload: Bytes::from_static(b"hello"),
        packet_id: Some(42),
        properties: PublishProperties {
            payload_format_indicator: Some(1),
            content_type: Some("application/json".into()),
            correlation_data: Some(Bytes::from_static(b"corr-1")),
            user_properties: vec![UserProperty::new("k1", "v1"), UserProperty::new("k2", "v2")],
            ..Default::default()
        },
        protocol_version: ProtocolVersion::Mqtt5,
    }
    .encode(&mut encode_buf);
    let encoded_publish_v5 = encode_buf.freeze();

    let mut encode_buf = BytesMut::new();
    Packet::Connect {
        protocol_version: ProtocolVersion::Mqtt311,
        keep_alive: 60,
        client_id: "test_client".to_string(),
        clean_start: true,
        username: Some("user".to_string()),
        password: Some("pass".to_string()),
        will: None,
        properties: Default::default(),
    }
    .encode(&mut encode_buf);
    let encoded_connect = encode_buf.freeze();

    let mut encode_buf = BytesMut::new();
    Packet::Connect {
        protocol_version: ProtocolVersion::Mqtt5,
        keep_alive: 60,
        client_id: "test_client".to_string(),
        clean_start: true,
        username: Some("user".to_string()),
        password: Some("pass".to_string()),
        will: None,
        properties: serengeti::protocol::properties::ConnectProperties {
            session_expiry_interval: Some(300),
            receive_maximum: Some(64),
            maximum_packet_size: Some(1 << 20),
            topic_alias_maximum: Some(16),
            user_properties: vec![UserProperty::new("region", "eu")],
            ..Default::default()
        },
    }
    .encode(&mut encode_buf);
    let encoded_connect_v5 = encode_buf.freeze();

    group.bench_function("publish_qos0", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(&black_box(&encoded_publish)[..]);
            let _ = Packet::decode(&mut buf);
        })
    });

    group.bench_function("publish_v5_props", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(&black_box(&encoded_publish_v5)[..]);
            let _ = Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5));
        })
    });

    group.bench_function("connect", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(&black_box(&encoded_connect)[..]);
            let _ = Packet::decode(&mut buf);
        })
    });

    group.bench_function("connect_v5", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(&black_box(&encoded_connect_v5)[..]);
            let _ = Packet::decode(&mut buf);
        })
    });
    group.finish();
}

fn bench_router_route(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("router_route_message");

    for num_subscribers in [1, 10, 100] {
        group.bench_with_input(
            BenchmarkId::new("qos0", num_subscribers),
            &num_subscribers,
            |b, n| {
                b.iter_batched(
                    || {
                        let state = BrokerState::new();
                        let router = Router::new(5);
                        // Keep the receivers alive in the fixture:
                        // dropping them here would close every channel,
                        // and the timed call would measure failed sends
                        // instead of live fan-out.
                        let mut receivers = Vec::with_capacity(*n);
                        for i in 0..*n {
                            let (tx, rx) = mpsc::channel(1024);
                            receivers.push(rx);
                            state.register_client(format!("client{}", i), tx);
                            state
                                .add_subscription("test/topic".to_string(), format!("client{}", i));
                        }
                        let message = Arc::new(Message {
                            topic: Arc::from("test/topic"),
                            payload: Bytes::from_static(b"hello"),
                            qos: QoS::AtMostOnce,
                            retain: false,
                            properties: Default::default(),
                            published_at_ms: 0,
                        });
                        (router, state, message, receivers)
                    },
                    |(router, state, message, _receivers)| {
                        rt.block_on(async {
                            router
                                .route_message(&state, "test/topic", message, None, None)
                                .await;
                        });
                    },
                    criterion::BatchSize::SmallInput,
                )
            },
        );
    }
    group.finish();
}

fn bench_retained_storage(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("retained_storage");

    group.bench_function("memory_get_matching_1000", |b| {
        b.iter_batched(
            || {
                let storage = Arc::new(serengeti::storage::RetainedMemoryStorage::new());
                for i in 0..1000 {
                    let msg = Arc::new(Message {
                        topic: Arc::from(format!("test/retained/{}", i)),
                        payload: Bytes::from_static(b"data"),
                        qos: QoS::AtMostOnce,
                        retain: true,
                        properties: Default::default(),
                        published_at_ms: 0,
                    });
                    let _ = rt.block_on(
                        storage.store_retained(Arc::from(format!("test/retained/{}", i)), msg),
                    );
                }
                storage
            },
            |storage| {
                rt.block_on(async {
                    black_box(storage.get_matching("test/retained/#").await.unwrap());
                });
            },
            criterion::BatchSize::SmallInput,
        )
    });

    // Exact-topic subscribes take the key-lookup fast path instead of
    // scanning every retained message.
    group.bench_function("memory_get_exact_1000", |b| {
        b.iter_batched(
            || {
                let storage = Arc::new(serengeti::storage::RetainedMemoryStorage::new());
                for i in 0..1000 {
                    let msg = Arc::new(Message {
                        topic: Arc::from(format!("test/retained/{}", i)),
                        payload: Bytes::from_static(b"data"),
                        qos: QoS::AtMostOnce,
                        retain: true,
                        properties: Default::default(),
                        published_at_ms: 0,
                    });
                    let _ = rt.block_on(
                        storage.store_retained(Arc::from(format!("test/retained/{}", i)), msg),
                    );
                }
                storage
            },
            |storage| {
                rt.block_on(async {
                    black_box(storage.get_matching("test/retained/500").await.unwrap());
                });
            },
            criterion::BatchSize::SmallInput,
        )
    });

    group.finish();
}

fn bench_matching_delivery_targets(c: &mut Criterion) {
    let mut group = c.benchmark_group("matching_delivery_targets");

    for num_clients in [100, 1000, 10000] {
        group.bench_with_input(
            BenchmarkId::new("many_clients", num_clients),
            &num_clients,
            |b, n| {
                b.iter_batched(
                    || {
                        let state = BrokerState::new();
                        let mut receivers = Vec::with_capacity(*n);
                        for i in 0..*n {
                            let (tx, rx) = mpsc::channel(64);
                            receivers.push(rx);
                            state.register_client(format!("client{i}"), tx);
                            state.add_subscription("bench/topic".to_string(), format!("client{i}"));
                        }
                        (state, receivers)
                    },
                    |(state, _receivers)| {
                        black_box(state.matching_delivery_targets("bench/topic", None));
                    },
                    criterion::BatchSize::SmallInput,
                )
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_trie_find_matching,
    bench_trie_insert,
    bench_packet_encode,
    bench_packet_decode,
    bench_router_route,
    bench_retained_storage,
    bench_matching_delivery_targets,
);
criterion_main!(benches);
