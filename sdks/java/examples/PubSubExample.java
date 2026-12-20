import io.serengeti.SerengetiBroker;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/** Embed a Serengeti broker and exchange a QoS 1 message using plain Java sockets. */
public final class PubSubExample {

    public static void main(String[] args) throws Exception {
        try (SerengetiBroker broker = SerengetiBroker.start()) {
            System.out.println(
                "embedded Serengeti broker listening on " + broker.address()
            );
            try (
                Socket sub = new Socket(broker.host(), broker.port());
                Socket pub = new Socket(broker.host(), broker.port())
            ) {
                sub.setSoTimeout(3000);
                InputStream subIn = sub.getInputStream();
                OutputStream subOut = sub.getOutputStream();
                connect(subIn, subOut, "java-example-sub");
                subscribe(subOut, subIn, "demo/#", 1);

                OutputStream pubOut = pub.getOutputStream();
                InputStream pubIn = pub.getInputStream();
                connect(pubIn, pubOut, "java-example-pub");
                publish(
                    pubOut,
                    pubIn,
                    "demo/hello",
                    "hello from Java".getBytes(StandardCharsets.UTF_8)
                );

                // Read the subscriber's PUBLISH packet and decode it.
                int flags = subIn.read();
                int length = readRemainingLength(subIn);
                byte[] body = subIn.readNBytes(length);
                int topicLength = ((body[0] & 0xff) << 8) | (body[1] & 0xff);
                String topic = new String(
                    body,
                    2,
                    topicLength,
                    StandardCharsets.UTF_8
                );
                int offset = 2 + topicLength;
                int qos = (flags >> 1) & 0x03;
                if (qos > 0) offset += 2;
                String payload = new String(
                    body,
                    offset,
                    body.length - offset,
                    StandardCharsets.UTF_8
                );
                System.out.println("received: " + topic + " = " + payload);
            }
        }
    }

    private static byte[] str(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[bytes.length + 2];
        out[0] = (byte) (bytes.length >> 8);
        out[1] = (byte) bytes.length;
        System.arraycopy(bytes, 0, out, 2, bytes.length);
        return out;
    }

    private static void send(
        OutputStream out,
        int type,
        byte[] body
    ) throws Exception {
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(type);
        int len = body.length;
        do {
            int b = len % 128;
            len /= 128;
            if (len > 0) b |= 0x80;
            packet.write(b);
        } while (len > 0);
        packet.writeBytes(body);
        out.write(packet.toByteArray());
        out.flush();
    }

    private static int readRemainingLength(InputStream in) throws Exception {
        int multiplier = 1;
        int value = 0;
        int encoded;
        do {
            encoded = in.read();
            if (encoded < 0) {
                throw new IOException("unexpected EOF reading remaining length");
            }
            value += (encoded & 0x7f) * multiplier;
            multiplier *= 128;
        } while ((encoded & 0x80) != 0);
        return value;
    }

    private static void readPacket(InputStream in) throws Exception {
        in.read(); // type
        int len = readRemainingLength(in);
        in.readNBytes(len);
    }

    private static void connect(
        InputStream in,
        OutputStream out,
        String clientId
    ) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(str("MQTT"));
        body.writeBytes(new byte[] { 4, 0x02, 0, 60 });
        body.writeBytes(str(clientId));
        send(out, 0x10, body.toByteArray());
        readPacket(in);
    }

    private static void subscribe(
        OutputStream out,
        InputStream in,
        String topic,
        int qos
    ) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(new byte[] { 0, 1 });
        body.writeBytes(str(topic));
        body.write(qos);
        send(out, 0x82, body.toByteArray());
        readPacket(in);
    }

    private static void publish(
        OutputStream out,
        InputStream in,
        String topic,
        byte[] payload
    ) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(str(topic));
        body.writeBytes(new byte[] { 0, 1 });
        body.writeBytes(payload);
        send(out, 0x32, body.toByteArray());
        readPacket(in);
    }
}
