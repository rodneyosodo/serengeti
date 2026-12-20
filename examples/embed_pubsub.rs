//! Embed Serengeti and exchange a QoS 1 message with a real MQTT client.
//!
//! Run with:
//!
//! ```bash
//! cargo run --example embed_pubsub
//! ```
//!
//! This starts an in-process broker on an OS-assigned port, connects a
//! `rumqttc` client to it, subscribes to `demo/#`, publishes a message and
//! verifies that the message is delivered back to the subscriber.

use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serengeti::embedded::EmbeddedBroker;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = EmbeddedBroker::start_default()?;
    let addr = broker.local_addr();
    println!("Serengeti embedded broker listening on {addr}");

    let mut options =
        MqttOptions::new("serengeti-rust-example", addr.ip().to_string(), addr.port());
    options.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(options, 16);

    let (suback_tx, suback_rx) = tokio::sync::oneshot::channel();
    let (message_tx, mut message_rx) = tokio::sync::mpsc::channel::<String>(4);
    let event_loop = tokio::spawn(async move {
        let mut suback_tx = Some(suback_tx);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => {
                    if let Some(tx) = suback_tx.take() {
                        let _ = tx.send(());
                    }
                }
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    let payload = String::from_utf8_lossy(&publish.payload).into_owned();
                    if message_tx.send(payload).await.is_err() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!("MQTT event loop stopped: {error}");
                    break;
                }
            }
        }
    });

    client.subscribe("demo/#", QoS::AtLeastOnce).await?;
    tokio::time::timeout(Duration::from_secs(5), suback_rx).await??;
    client
        .publish(
            "demo/hello",
            QoS::AtLeastOnce,
            false,
            "hello from embedded Rust",
        )
        .await?;

    let received = tokio::time::timeout(Duration::from_secs(5), message_rx.recv())
        .await?
        .ok_or("broker closed before delivering the message")?;
    println!("Received on demo/hello: {received}");
    assert_eq!(received, "hello from embedded Rust");

    client.disconnect().await?;
    event_loop.abort();
    let _ = event_loop.await;
    broker.shutdown()?;
    println!("Broker stopped");
    Ok(())
}
