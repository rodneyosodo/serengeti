package io.serengeti;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/** Tiny blocking MQTT 3.1.1 client used by the Java SDK tests. */
final class MiniMqttClient implements AutoCloseable {

    record Publish(String topic, byte[] payload, int qos) {}

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private int nextPacketId = 1;

    MiniMqttClient(String host, int port) throws IOException {
        socket = new Socket(host, port);
        socket.setSoTimeout(3000);
        in = socket.getInputStream();
        out = socket.getOutputStream();
    }

    void connect(String clientId) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(encodeString("MQTT"));
        body.write(4); // MQTT 3.1.1
        body.write(0x02); // clean session
        body.write(0);
        body.write(60);
        body.writeBytes(encodeString(clientId));
        send(0x10, body.toByteArray());
        Packet ack = readPacket();
        if (type(ack) != 2 || ack.body.length < 2 || ack.body[1] != 0) {
            throw new IOException("unexpected CONNACK");
        }
    }

    int subscribe(String topicFilter, int qos) throws IOException {
        int id = allocatePacketId();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.write((id >> 8) & 0xff);
        body.write(id & 0xff);
        body.writeBytes(encodeString(topicFilter));
        body.write(qos);
        send(0x82, body.toByteArray());
        Packet ack = readPacket();
        if (
            type(ack) != 9 || ack.body.length < 3 || readU16(ack.body, 0) != id
        ) {
            throw new IOException("unexpected SUBACK");
        }
        return ack.body[2] & 0xff;
    }

    void publish(
        String topic,
        byte[] payload,
        int qos,
        boolean retain
    ) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(encodeString(topic));
        int id = 0;
        if (qos > 0) {
            id = allocatePacketId();
            body.write((id >> 8) & 0xff);
            body.write(id & 0xff);
        }
        body.writeBytes(payload);
        int flags = 0x30 | (qos << 1) | (retain ? 1 : 0);
        send(flags, body.toByteArray());
        if (qos > 0) {
            Packet ack = readPacket();
            if (type(ack) != 4 || readU16(ack.body, 0) != id) {
                throw new IOException("unexpected PUBACK");
            }
        }
    }

    Publish nextPublish() throws IOException {
        for (;;) {
            Packet packet = readPacket();
            if (type(packet) != 3) continue;
            int qos = (packet.flags >> 1) & 0x03;
            int offset = 0;
            int topicLength = readU16(packet.body, offset);
            offset += 2;
            String topic = new String(
                packet.body,
                offset,
                topicLength,
                StandardCharsets.UTF_8
            );
            offset += topicLength;
            int packetId = 0;
            if (qos > 0) {
                packetId = readU16(packet.body, offset);
                offset += 2;
            }
            byte[] payload = new byte[packet.body.length - offset];
            System.arraycopy(packet.body, offset, payload, 0, payload.length);
            if (qos == 1) {
                send(0x40, new byte[] {
                    (byte) (packetId >> 8),
                    (byte) (packetId & 0xff),
                });
            }
            return new Publish(topic, payload, qos);
        }
    }

    private record Packet(int flags, byte[] body) {}

    private static int type(Packet packet) {
        return packet.flags >> 4;
    }

    private int allocatePacketId() {
        int id = nextPacketId;
        nextPacketId = nextPacketId >= 65535 ? 1 : nextPacketId + 1;
        return id;
    }

    private static byte[] encodeString(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] result = new byte[bytes.length + 2];
        result[0] = (byte) ((bytes.length >> 8) & 0xff);
        result[1] = (byte) (bytes.length & 0xff);
        System.arraycopy(bytes, 0, result, 2, bytes.length);
        return result;
    }

    private static int readU16(byte[] data, int offset) {
        return ((data[offset] & 0xff) << 8) | (data[offset + 1] & 0xff);
    }

    private void send(int typeFlags, byte[] body) throws IOException {
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(typeFlags);
        int length = body.length;
        do {
            int encoded = length % 128;
            length /= 128;
            if (length > 0) encoded |= 0x80;
            packet.write(encoded);
        } while (length > 0);
        packet.writeBytes(body);
        out.write(packet.toByteArray());
        out.flush();
    }

    private Packet readPacket() throws IOException {
        int flags = in.read();
        if (flags < 0) throw new IOException("connection closed");
        int multiplier = 1;
        int length = 0;
        int encoded;
        do {
            encoded = in.read();
            if (encoded < 0) throw new IOException("connection closed");
            length += (encoded & 0x7f) * multiplier;
            multiplier *= 128;
        } while ((encoded & 0x80) != 0);
        byte[] body = in.readNBytes(length);
        if (body.length != length) throw new IOException(
            "truncated MQTT packet"
        );
        return new Packet(flags, body);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
