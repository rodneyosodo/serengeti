// Tiny MQTT 3.1.1 client used by the Node SDK tests/examples so they do
// not depend on npm packages. Supports CONNECT, SUBSCRIBE, PUBLISH QoS 0/1
// and receiving PUBLISH QoS 0/1.
const net = require("node:net");

function encodeRemainingLength(length) {
  const bytes = [];
  do {
    let byte = length % 128;
    length = Math.floor(length / 128);
    if (length > 0) byte |= 0x80;
    bytes.push(byte);
  } while (length > 0);
  return Buffer.from(bytes);
}

function encodeString(value) {
  const data = Buffer.from(value, "utf8");
  const length = Buffer.alloc(2);
  length.writeUInt16BE(data.length, 0);
  return Buffer.concat([length, data]);
}

function encodePacket(typeFlags, body) {
  return Buffer.concat([
    Buffer.from([typeFlags]),
    encodeRemainingLength(body.length),
    body,
  ]);
}

class MiniMqttClient {
  constructor() {
    this.socket = null;
    this.buffer = Buffer.alloc(0);
    this.packets = [];
    this.waiters = [];
    this.nextPacketId = 1;
    this.closed = false;
    this.error = null;
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.length >= 2) {
      let multiplier = 1;
      let value = 0;
      let index = 1;
      let complete = false;
      while (index < this.buffer.length) {
        const encoded = this.buffer[index++];
        value += (encoded & 0x7f) * multiplier;
        if ((encoded & 0x80) === 0) {
          complete = true;
          break;
        }
        multiplier *= 128;
        if (index > 5) {
          this.error = new Error("malformed MQTT remaining length");
          return;
        }
      }
      if (!complete) return;
      if (this.buffer.length < index + value) return;
      const typeFlags = this.buffer[0];
      const body = Buffer.from(this.buffer.subarray(index, index + value));
      this.buffer = this.buffer.subarray(index + value);
      this.packets.push({ typeFlags, body });
    }
    this._flush();
  }

  _flush() {
    while (this.waiters.length && this.packets.length) {
      const waiter = this.waiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve(this.packets.shift());
    }
    if (this.closed) {
      this._failWaiters(this.error || new Error("connection closed"));
    }
  }

  _failWaiters(error) {
    const waiters = this.waiters.splice(0);
    for (const waiter of waiters) {
      clearTimeout(waiter.timer);
      waiter.reject(error);
    }
  }

  nextPacket(timeoutMs = 3000) {
    if (this.packets.length) {
      return Promise.resolve(this.packets.shift());
    }
    if (this.closed || this.error) {
      return Promise.reject(this.error || new Error("connection closed"));
    }
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error("timed out waiting for MQTT packet"));
      }, timeoutMs);
      this.waiters.push(waiter);
    });
  }

  _send(typeFlags, body) {
    if (!this.socket || this.socket.destroyed) {
      throw new Error("MQTT connection is closed");
    }
    this.socket.write(encodePacket(typeFlags, body));
  }

  async connect(host, port, clientId) {
    await new Promise((resolve, reject) => {
      const socket = net.createConnection({ host, port });
      this.socket = socket;
      let connected = false;
      socket.on("data", (chunk) => this._onData(chunk));
      socket.on("error", (error) => {
        this.error = error;
        if (!connected) reject(error);
        this._failWaiters(error);
      });
      socket.on("close", () => {
        this.closed = true;
        this._failWaiters(this.error || new Error("connection closed"));
      });
      socket.once("connect", () => {
        connected = true;
        resolve();
      });
    });

    const body = Buffer.concat([
      encodeString("MQTT"),
      Buffer.from([4, 0x02, 0x00, 0x3c]),
      encodeString(clientId),
    ]);
    this._send(0x10, body);
    const ack = await this.nextPacket();
    if (ack.typeFlags >> 4 !== 2 || ack.body.length < 2 || ack.body[1] !== 0) {
      throw new Error(`unexpected CONNACK: ${ack.body.toString("hex")}`);
    }
    return this;
  }

  async subscribe(topic, qos = 1) {
    const id = this._allocatePacketId();
    const idBytes = Buffer.alloc(2);
    idBytes.writeUInt16BE(id, 0);
    const body = Buffer.concat([
      idBytes,
      encodeString(topic),
      Buffer.from([qos]),
    ]);
    this._send(0x82, body);
    const ack = await this.nextPacket();
    if (ack.typeFlags >> 4 !== 9 || ack.body.readUInt16BE(0) !== id) {
      throw new Error(`unexpected SUBACK: ${ack.body.toString("hex")}`);
    }
    return ack.body[2];
  }

  async publish(topic, payload, qos = 1, retain = false) {
    const id = qos > 0 ? this._allocatePacketId() : 0;
    const parts = [encodeString(topic)];
    if (qos > 0) {
      const idBytes = Buffer.alloc(2);
      idBytes.writeUInt16BE(id, 0);
      parts.push(idBytes);
    }
    parts.push(
      Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload)),
    );
    this._send(0x30 | (qos << 1) | (retain ? 1 : 0), Buffer.concat(parts));
    if (qos > 0) {
      const ack = await this.nextPacket();
      if (ack.typeFlags >> 4 !== 4 || ack.body.readUInt16BE(0) !== id) {
        throw new Error(`unexpected PUBACK: ${ack.body.toString("hex")}`);
      }
    }
  }

  async nextPublish(timeoutMs = 3000) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const remaining = Math.max(1, deadline - Date.now());
      const packet = await this.nextPacket(remaining);
      const type = packet.typeFlags >> 4;
      if (type !== 3) continue;
      const qos = (packet.typeFlags >> 1) & 0x03;
      let offset = 0;
      const topicLength = packet.body.readUInt16BE(offset);
      offset += 2;
      const topic = packet.body
        .subarray(offset, offset + topicLength)
        .toString("utf8");
      offset += topicLength;
      let packetId = null;
      if (qos > 0) {
        packetId = packet.body.readUInt16BE(offset);
        offset += 2;
      }
      const payload = packet.body.subarray(offset);
      if (qos === 1 && packetId !== null) {
        const idBytes = Buffer.alloc(2);
        idBytes.writeUInt16BE(packetId, 0);
        this._send(0x40, idBytes);
      }
      return { topic, payload, qos };
    }
  }

  _allocatePacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = this.nextPacketId >= 65535 ? 1 : this.nextPacketId + 1;
    return id;
  }

  end() {
    if (this.socket && !this.socket.destroyed) {
      this._send(0xe0, Buffer.alloc(0));
      this.socket.end();
      this.socket.destroy();
    }
  }
}

module.exports = { MiniMqttClient };
