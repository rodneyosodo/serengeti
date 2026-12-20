using System.Net.Sockets;
using System.Text;
using Serengeti;

// Embed a Serengeti MQTT broker in a .NET process and exchange a QoS 1
// message using plain TCP sockets (no MQTT client package required).
using var broker = SerengetiBroker.Start();
Console.WriteLine($"embedded Serengeti broker listening on {broker.Address}");

using var subscriber = new MiniClient(broker.Host, broker.Port);
subscriber.Connect("csharp-example-sub");
subscriber.Subscribe("demo/#");

using var publisher = new MiniClient(broker.Host, broker.Port);
publisher.Connect("csharp-example-pub");
publisher.Publish("demo/hello", Encoding.UTF8.GetBytes("hello from C#"));

var (topic, payload) = subscriber.NextPublish();
Console.WriteLine($"received: {topic} = {Encoding.UTF8.GetString(payload)}");

internal sealed class MiniClient : IDisposable
{
    private readonly TcpClient _client;
    private readonly NetworkStream _stream;
    private int _nextId = 1;

    public MiniClient(string host, int port)
    {
        _client = new TcpClient(host, port) { ReceiveTimeout = 3000, SendTimeout = 3000 };
        _stream = _client.GetStream();
    }

    private static byte[] Str(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        var result = new byte[bytes.Length + 2];
        result[0] = (byte)(bytes.Length >> 8);
        result[1] = (byte)bytes.Length;
        Buffer.BlockCopy(bytes, 0, result, 2, bytes.Length);
        return result;
    }

    private static byte[] Packet(int type, byte[] body)
    {
        var packet = new List<byte> { (byte)type };
        int len = body.Length;
        do
        {
            int b = len % 128;
            len /= 128;
            if (len > 0) b |= 0x80;
            packet.Add((byte)b);
        } while (len > 0);
        packet.AddRange(body);
        return packet.ToArray();
    }

    private void Send(int type, byte[] body)
    {
        var packet = Packet(type, body);
        _stream.Write(packet, 0, packet.Length);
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
            if (encoded < 0) throw new IOException("unexpected EOF reading remaining length");
            length += (encoded & 0x7f) * multiplier;
            multiplier *= 128;
        } while ((encoded & 0x80) != 0);
        var body = new byte[length];
        int read = 0;
        while (read < length)
        {
            int n = _stream.Read(body, read, length - read);
            if (n <= 0) throw new IOException("truncated packet");
            read += n;
        }
        return (flags, body);
    }

    public void Connect(string clientId)
    {
        var body = new List<byte>();
        body.AddRange(Str("MQTT"));
        body.AddRange(new byte[] { 4, 0x02, 0, 60 });
        body.AddRange(Str(clientId));
        Send(0x10, body.ToArray());
        ReadPacket();
    }

    public void Subscribe(string topic)
    {
        int id = _nextId++;
        var body = new List<byte> { (byte)(id >> 8), (byte)id };
        body.AddRange(Str(topic));
        body.Add(1);
        Send(0x82, body.ToArray());
        ReadPacket();
    }

    public void Publish(string topic, byte[] payload)
    {
        int id = _nextId++;
        var body = new List<byte>();
        body.AddRange(Str(topic));
        body.AddRange(new byte[] { (byte)(id >> 8), (byte)id });
        body.AddRange(payload);
        Send(0x32, body.ToArray());
        ReadPacket();
    }

    public (string Topic, byte[] Payload) NextPublish()
    {
        while (true)
        {
            var (flags, body) = ReadPacket();
            if ((flags >> 4) != 3) continue;
            int topicLength = (body[0] << 8) | body[1];
            string topic = Encoding.UTF8.GetString(body, 2, topicLength);
            int offset = 2 + topicLength;
            int qos = (flags >> 1) & 3;
            if (qos > 0) offset += 2;
            return (topic, body[offset..]);
        }
    }

    public void Dispose()
    {
        _stream.Dispose();
        _client.Dispose();
    }
}
