"""Embed the Serengeti MQTT broker in a Python process.

Example:
    from serengeti import SerengetiBroker
    import paho.mqtt.client as mqtt

    with SerengetiBroker() as broker:
        client = mqtt.Client()
        client.connect(broker.host, broker.port)
        ...
"""

from .embedded import (
    SerengetiBroker,
    find_library,
    library_version,
)

__all__ = ["SerengetiBroker", "find_library", "library_version"]
