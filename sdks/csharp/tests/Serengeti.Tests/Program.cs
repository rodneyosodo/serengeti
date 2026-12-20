using System.Net.Sockets;
using System.Text;
using Serengeti;

internal static class Program
{
    private static void Check(bool condition, string message)
    {
        if (!condition)
        {
            throw new Exception("assertion failed: " + message);
        }
    }

    private static void Main()
    {
        TestMetadata();
        TestPubSubRoundTrip();
        TestRetainedMessages();
        TestMultipleBrokersAndDispose();
        TestInvalidConfig();
        TestBuilderOptions();
        Console.WriteLine("csharp SDK tests passed");
    }

    private static void TestMetadata()
    {
        try
        {
            Check(SerengetiBroker.FindLibrary().Length > 0, "library path");
        }
        catch (InvalidOperationException)
        {
            // FindLibrary is path-only; LibraryVersion below verifies that the
            // system-loader fallback can still load when no candidate file exists.
        }
        Check(SerengetiBroker.LibraryVersion.StartsWith("0."), "version");
    }

    private static void TestPubSubRoundTrip()
    {
        using var broker = SerengetiBroker.Start();
        Check(broker.Port > 0, "ephemeral port");
        Check(broker.Host == "127.0.0.1", "default host");
        Check(broker.Address == $"127.0.0.1:{broker.Port}", "address");

        using var subscriber = new MiniMqttClient(broker.Host, broker.Port);
        subscriber.Connect("csharp-sdk-sub");
        Check(subscriber.Subscribe("sdk/csharp", 1), "subscribe");
        using var publisher = new MiniMqttClient(broker.Host, broker.Port);
        publisher.Connect("csharp-sdk-pub");
        publisher.Publish("sdk/csharp", Encoding.UTF8.GetBytes("hello from C#"), 1, false);

        var message = subscriber.NextPublish();
        Check(message.Topic == "sdk/csharp", "topic");
        Check(Encoding.UTF8.GetString(message.Payload) == "hello from C#", "payload");
        Check(message.Qos == 1, "qos");
        broker.Stop();
        Check(!broker.Running, "stopped");
    }

    private static void TestRetainedMessages()
    {
        using var broker = SerengetiBroker.Start();
        using (var publisher = new MiniMqttClient(broker.Host, broker.Port))
        {
            publisher.Connect("csharp-retain-pub");
            publisher.Publish("retained/csharp", Encoding.UTF8.GetBytes("last value"), 1, true);
        }
        using var subscriber = new MiniMqttClient(broker.Host, broker.Port);
        subscriber.Connect("csharp-retain-sub");
        Check(subscriber.Subscribe("retained/csharp", 0), "retained subscribe");
        var message = subscriber.NextPublish();
        Check(message.Topic == "retained/csharp", "retained topic");
        Check(Encoding.UTF8.GetString(message.Payload) == "last value", "retained payload");
    }

    private static void TestMultipleBrokersAndDispose()
    {
        var first = SerengetiBroker.Start();
        var second = SerengetiBroker.Start();
        try
        {
            Check(first.Port != second.Port, "distinct ports");
        }
        finally
        {
            first.Dispose();
            second.Dispose();
            first.Dispose(); // idempotent
        }
        Check(!first.Running, "disposed state");
    }

    private static void TestInvalidConfig()
    {
        bool threw = false;
        try
        {
            SerengetiBroker.StartWithJson("{\"unknown_field\":1}");
        }
        catch (InvalidOperationException e)
        {
            threw = e.Message.Contains("invalid config JSON");
        }
        Check(threw, "invalid config should throw");
    }

    private static void TestBuilderOptions()
    {
        using var broker = SerengetiBroker.CreateBuilder()
            .WithHost("127.0.0.1")
            .WithPort(0)
            .WithWorkerThreads(1)
            .Start();
        Check(broker.Port > 0, "builder port");
        using var client = new MiniMqttClient(broker.Host, broker.Port);
        client.Connect("csharp-builder-client");
    }
}

internal sealed record PublishMessage(string Topic, byte[] Payload, int Qos);

internal sealed class MiniMqttClient : IDisposable
{
    private readonly TcpClient _client;
    private readonly NetworkStream _stream;
    private int _nextPacketId = 1;

    public MiniMqttClient(string host, int port)
    {
        _client = new TcpClient(host, port);
        _client.ReceiveTimeout = 3000;
        _client.SendTimeout = 3000;
        _stream = _client.GetStream();
    }

    public void Connect(string clientId)
    {
        var body = new List<byte>();
        body.AddRange(EncodeString("MQTT"));
        body.AddRange(new byte[] { 4, 0x02, 0, 60 });
        body.AddRange(EncodeString(clientId));
        Send(0x10, body.ToArray());
        var ack = ReadPacket();
        if ((ack.Flags >> 4) != 2 || ack.Body.Length < 2 || ack.Body[1] != 0)
        {
            throw new IOException("unexpected CONNACK");
        }
    }

    public bool Subscribe(string topic, int qos)
    {
        int id = AllocatePacketId();
        var body = new List<byte> { (byte)(id >> 8), (byte)id };
        body.AddRange(EncodeString(topic));
        body.Add((byte)qos);
        Send(0x82, body.ToArray());
        var ack = ReadPacket();
        return (ack.Flags >> 4) == 9 && ack.Body.Length >= 3 && ReadU16(ack.Body, 0) == id;
    }

    public void Publish(string topic, byte[] payload, int qos, bool retain)
    {
        int id = qos > 0 ? AllocatePacketId() : 0;
        var body = new List<byte>();
        body.AddRange(EncodeString(topic));
        if (qos > 0)
        {
            body.Add((byte)(id >> 8));
            body.Add((byte)id);
        }
        body.AddRange(payload);
        Send(0x30 | (qos << 1) | (retain ? 1 : 0), body.ToArray());
        if (qos > 0)
        {
            var ack = ReadPacket();
            if ((ack.Flags >> 4) != 4 || ReadU16(ack.Body, 0) != id)
            {
                throw new IOException("unexpected PUBACK");
            }
        }
    }

    public PublishMessage NextPublish()
    {
        while (true)
        {
            var packet = ReadPacket();
            if ((packet.Flags >> 4) != 3)
            {
                continue;
            }
            int qos = (packet.Flags >> 1) & 3;
            int offset = 0;
            int topicLength = ReadU16(packet.Body, offset);
            offset += 2;
            string topic = Encoding.UTF8.GetString(packet.Body, offset, topicLength);
            offset += topicLength;
            if (qos > 0)
            {
                int id = ReadU16(packet.Body, offset);
                offset += 2;
                if (qos == 1)
                {
                    Send(0x40, new byte[] { (byte)(id >> 8), (byte)id });
                }
            }
            byte[] payload = packet.Body[offset..];
            return new PublishMessage(topic, payload, qos);
        }
    }

    private int AllocatePacketId()
    {
        int id = _nextPacketId;
        _nextPacketId = _nextPacketId >= 65535 ? 1 : _nextPacketId + 1;
        return id;
    }

    private static byte[] EncodeString(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        var result = new byte[bytes.Length + 2];
        result[0] = (byte)(bytes.Length >> 8);
        result[1] = (byte)bytes.Length;
        Buffer.BlockCopy(bytes, 0, result, 2, bytes.Length);
        return result;
    }

    private static int ReadU16(byte[] data, int offset) =>
        (data[offset] << 8) | data[offset + 1];

    private void Send(int typeFlags, byte[] body)
    {
        var packet = new List<byte> { (byte)typeFlags };
        int length = body.Length;
        do
        {
            int encoded = length % 128;
            length /= 128;
            if (length > 0) encoded |= 0x80;
            packet.Add((byte)encoded);
        } while (length > 0);
        packet.AddRange(body);
        _stream.Write(packet.ToArray(), 0, packet.Count);
        _stream.Flush();
    }

    private (int Flags, byte[] Body) ReadPacket()
    {
        int flags = _stream.ReadByte();
        if (flags < 0) throw new IOException("connection closed");
        int multiplier = 1;
        int length = 0;
        int encoded;
        do
        {
            encoded = _stream.ReadByte();
            if (encoded < 0) throw new IOException("connection closed");
            length += (encoded & 0x7f) * multiplier;
            multiplier *= 128;
        } while ((encoded & 0x80) != 0);
        var body = new byte[length];
        int read = 0;
        while (read < length)
        {
            int n = _stream.Read(body, read, length - read);
            if (n <= 0) throw new IOException("truncated MQTT packet");
            read += n;
        }
        return (flags, body);
    }

    public void Dispose()
    {
        _stream.Dispose();
        _client.Dispose();
    }
}
