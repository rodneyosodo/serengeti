#!/usr/bin/env python3
"""Dependency-free MQTT 3.1.1 / 5.0 smoke client for the Wasm build.

Exercises a Serengeti broker (native or under Wasmtime/Wasmer) over a
real TCP socket: CONNECT (3.1.1 and 5.0), SUBSCRIBE, a QoS 1 PUBLISH
from a 5.0 publisher fanned out to the 3.1.1 subscriber with PUBACK,
retained delivery to a late subscriber, and PINGREQ/PINGRESP.

Usage: wasm-mqtt-smoke.py [port]   (default 18899, host 127.0.0.1)
Exit code 0 and a final "SMOKE PASS" line mean every check passed.
"""

import socket
import struct
import sys
import time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 18899
HOST = "127.0.0.1"


def enc_len(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            return bytes(out)


def enc_str(s):
    b = s.encode()
    return struct.pack(">H", len(b)) + b


def packet(ptype_flags, body):
    return bytes([ptype_flags]) + enc_len(len(body)) + body


def connect_packet(cid, v5=False, keepalive=30):
    body = b"\x00\x04MQTT" + bytes([5 if v5 else 4, 0x02]) + struct.pack(">H", keepalive)
    if v5:
        body += b"\x00"  # CONNECT properties length 0
    return packet(0x10, body + enc_str(cid))


def read_packet(s):
    first = s.recv(1)
    if not first:
        raise EOFError("eof")
    mult = 1
    length = 0
    while True:
        b = s.recv(1)[0]
        length += (b & 127) * mult
        mult *= 128
        if not (b & 128):
            break
    body = b""
    while len(body) < length:
        chunk = s.recv(length - len(body))
        if not chunk:
            raise EOFError("eof mid packet")
        body += chunk
    return first[0], body


def conn(cid, v5=False):
    s = socket.create_connection((HOST, PORT), timeout=5)
    s.sendall(connect_packet(cid, v5))
    t, body = read_packet(s)
    assert t >> 4 == 2, f"expected CONNACK got {t:#x} {body!r}"
    assert body[1] == 0, f"CONNACK return code {body[1]}"
    print(f"CONNECT {cid} v5={v5} ok")
    return s


def main():
    sub = conn("wasm-smoke-sub")
    sub.sendall(packet(0x82, struct.pack(">H", 1) + enc_str("wasm/topic") + bytes([1])))
    t, _ = read_packet(sub)
    assert t >> 4 == 9, f"expected SUBACK got {t:#x}"
    print("SUBSCRIBE ok")

    pub = conn("wasm-smoke-pub", v5=True)
    payload = b"hello-from-wasm-test"
    # QoS 1 PUBLISH (packet id 7); the trailing \x00 is the MQTT 5.0
    # properties length preceding the payload.
    pub.sendall(packet(0x32, enc_str("wasm/topic") + struct.pack(">H", 7) + b"\x00" + payload))
    t, _ = read_packet(pub)
    assert t >> 4 == 4, f"expected PUBACK got {t:#x}"
    print("PUBACK ok")

    t, body = read_packet(sub)
    assert t >> 4 == 3, f"expected PUBLISH got {t:#x}"
    tlen = struct.unpack(">H", body[:2])[0]
    topic = body[2 : 2 + tlen].decode()
    off = 2 + tlen
    # The subscription granted QoS 1 and the publisher used QoS 1, so
    # the delivery must be QoS 1 carrying a packet identifier; a QoS
    # downgrade on the wire must fail here, not slip through to the
    # broker's tolerant PUBACK handling.
    delivery_qos = (t >> 1) & 3
    assert delivery_qos == 1, f"expected QoS 1 delivery, got QoS {delivery_qos}"
    delivery_packet_id = struct.unpack(">H", body[off : off + 2])[0]
    off += 2
    got = body[off:]
    print(f"DELIVERED topic={topic} qos={delivery_qos} packet_id={delivery_packet_id} payload={got!r}")
    assert topic == "wasm/topic" and got == payload
    sub.sendall(packet(0x40, struct.pack(">H", delivery_packet_id)))  # PUBACK

    # Retained QoS 0 publish (5.0 properties length 0), then a late
    # subscriber must receive it with the RETAIN flag set.
    pub.sendall(packet(0x31, enc_str("wasm/retained") + b"\x00" + b"kept"))
    time.sleep(0.2)
    late = conn("wasm-smoke-late")
    late.sendall(packet(0x82, struct.pack(">H", 3) + enc_str("wasm/retained") + bytes([0])))
    t, _ = read_packet(late)
    assert t >> 4 == 9, f"expected SUBACK got {t:#x}"
    t, body = read_packet(late)
    assert t >> 4 == 3 and (t & 1), f"expected retained PUBLISH got {t:#x} {body!r}"
    assert body.endswith(b"kept"), body
    print("RETAINED ok")

    sub.sendall(b"\xc0\x00")
    t, _ = read_packet(sub)
    assert t >> 4 == 13, f"expected PINGRESP got {t:#x}"
    print("PINGRESP ok")

    for s in (sub, pub, late):
        s.sendall(b"\xe0\x00")  # DISCONNECT
        s.close()
    print("SMOKE PASS")


if __name__ == "__main__":
    main()
