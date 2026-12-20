"""Embed a Serengeti MQTT broker and exchange a message with paho-mqtt.

cargo build --release -p serengeti-ffi
PYTHONPATH=sdks/python python3 sdks/python/examples/pubsub.py
"""

import threading

import paho.mqtt.client as mqtt

from serengeti import SerengetiBroker


def make_client(client_id: str) -> mqtt.Client:
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    return mqtt.Client(client_id=client_id)


def main() -> None:
    with SerengetiBroker(port=0) as broker:
        print(f"embedded Serengeti broker listening on {broker.host}:{broker.port}")
        subscribed = threading.Event()
        got = threading.Event()
        received = []

        def on_connect(client, _userdata, _flags, _reason, _properties=None):
            client.subscribe("demo/#", qos=1)

        def on_subscribe(_client, _userdata, *_args):
            subscribed.set()

        def on_message(_client, _userdata, message):
            received.append((message.topic, message.payload.decode()))
            got.set()

        client = make_client("python-example")
        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_message = on_message
        client.connect(broker.host, broker.port)
        client.loop_start()
        try:
            if not subscribed.wait(5):
                raise RuntimeError("subscription was not acknowledged")
            client.publish("demo/hello", b"hello from Python", qos=1).wait_for_publish(
                5
            )
            if not got.wait(5):
                raise RuntimeError("did not receive the published message")
            print("received:", received[0])
        finally:
            client.disconnect()
            client.loop_stop()


if __name__ == "__main__":
    main()
