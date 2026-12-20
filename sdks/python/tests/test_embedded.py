"""End-to-end test of the Python Serengeti embedding SDK.

Run from the repository root after building the FFI library:
    cargo build --release -p serengeti-ffi
    PYTHONPATH=sdks/python python3 -m unittest discover -s sdks/python/tests -v
"""

import threading
import time
import unittest

import paho.mqtt.client as mqtt

from serengeti import SerengetiBroker, find_library, library_version


def make_client(client_id: str):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    return mqtt.Client(client_id=client_id)


class EmbeddedBrokerTest(unittest.TestCase):
    def test_library_is_loaded(self):
        self.assertTrue(find_library())
        self.assertTrue(library_version())

    def test_pubsub_round_trip_with_paho(self):
        with SerengetiBroker() as broker:
            self.assertGreater(broker.port, 0)
            self.assertEqual(broker.host, "127.0.0.1")

            received = []
            got_message = threading.Event()
            subscribed = threading.Event()

            client = make_client("python-sdk-sub")
            client.on_connect = lambda *args: client.subscribe("sdk/python", qos=1)
            client.on_subscribe = lambda *args: subscribed.set()
            client.on_message = lambda _c, _u, msg: (
                received.append((msg.topic, msg.payload, msg.qos)),
                got_message.set(),
            )
            client.connect(broker.host, broker.port, 30)
            client.loop_start()
            try:
                self.assertTrue(subscribed.wait(5), "subscribe was not acknowledged")
                info = client.publish("sdk/python", b"hello from paho", qos=1)
                info.wait_for_publish(timeout=5)
                self.assertTrue(got_message.wait(5), "message was not delivered")
                topic, payload, qos = received[0]
                self.assertEqual(topic, "sdk/python")
                self.assertEqual(payload, b"hello from paho")
                self.assertEqual(qos, 1)
            finally:
                client.disconnect()
                client.loop_stop()

            broker.stop()
            self.assertFalse(broker.running)

    def test_context_manager_closes_listener(self):
        import socket

        broker = SerengetiBroker(port=0)
        port = broker.port
        broker.close()
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
        # The listener is gone; a second broker can bind a new ephemeral port.
        with SerengetiBroker(port=0) as other:
            self.assertGreater(other.port, 0)
            self.assertNotEqual(port, other.port)

    def test_invalid_config_raises(self):
        with self.assertRaises(ValueError):
            SerengetiBroker(config={"unknown_field": 1})
        with self.assertRaises(RuntimeError) as ctx:
            SerengetiBroker(port=70000)
        self.assertIn("invalid config", str(ctx.exception))

    def test_invalid_auth_file_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            SerengetiBroker(auth_file="/definitely/missing/auth.json")
        self.assertIn("auth", str(ctx.exception).lower())

    def test_multiple_brokers_coexist(self):
        with SerengetiBroker() as first, SerengetiBroker() as second:
            self.assertNotEqual(first.port, second.port)


if __name__ == "__main__":
    unittest.main()
