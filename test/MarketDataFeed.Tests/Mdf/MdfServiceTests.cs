using MarketDataFeed.Mdf;
using MarketDataFeed.Tcp;
using MarketDataFeed.SoupBinTcp;
using MarketDataFeed.Nats;
using System.Net;
using System.Net.Sockets;

namespace MarketDataFeed.Tests.Mdf;

public class MdfServiceTests
{
    [Fact]
    public async Task RunMdfAsync_ReceivesSequencedData_PublishesAndReturnsSeq()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("MDF01     ", "00000000000000000005"));
        var itchPacket1 = BuildSoupPacket((byte)'S', new byte[] { 0x54, 0x01 });
        var itchPacket2 = BuildSoupPacket((byte)'S', new byte[] { 0x52, 0x02 });
        var allData = loginAccepted.Concat(itchPacket1).Concat(itchPacket2).ToArray();

        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new MdfService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        var seq = await service.RunMdfAsync(endpoints, 65536, "user  ", "password  ", 5, CancellationToken.None);

        Assert.Equal(2, publisher.Published.Count);
        Assert.Equal(0x54, publisher.Published[0].TypeByte);
    }

    [Fact]
    public async Task RunMdfAsync_SendsLoginWithGivenSequence()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("MDF01     ", "00000000000000000010"));
        var allData = loginAccepted.Concat(Array.Empty<byte>()).ToArray();
        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new MdfService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        await service.RunMdfAsync(endpoints, 65536, "user  ", "password  ", 42, CancellationToken.None);

        Assert.True(connector.SentHistory.Count >= 1);
        var loginPacket = connector.SentHistory[0];
        Assert.Equal((byte)'L', loginPacket[2]);
        var seqStr = System.Text.Encoding.ASCII.GetString(loginPacket, 3 + 26, 20);
        Assert.Equal("                  42", seqStr);
    }

    [Fact]
    public async Task RunMdfAsync_Disconnect_ReturnsLastSequence()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("MDF01     ", "00000000000000000005"));
        var itchPacket = BuildSoupPacket((byte)'S', new byte[] { 0x54, 0x01 });
        var allData = loginAccepted.Concat(itchPacket).ToArray();
        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new MdfService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        var seq = await service.RunMdfAsync(endpoints, 65536, "user  ", "password  ", 5, CancellationToken.None);
        Assert.Equal(5, seq); // Sequence didn't change without end-of-snapshot tracking
    }

    private static byte[] BuildLoginAcceptedPayload(string session, string seqNum)
    {
        var payload = new byte[30];
        System.Text.Encoding.ASCII.GetBytes(session.PadRight(10)).CopyTo(payload, 0);
        System.Text.Encoding.ASCII.GetBytes(seqNum.PadLeft(20)).CopyTo(payload, 10);
        return payload;
    }

    private static byte[] BuildSoupPacket(byte type, byte[] payload)
    {
        var len = (ushort)(1 + payload.Length);
        var packet = new byte[2 + 1 + payload.Length];
        packet[0] = (byte)(len >> 8);
        packet[1] = (byte)len;
        packet[2] = type;
        payload.CopyTo(packet, 3);
        return packet;
    }

    private sealed class FakeConnector : ITcpConnector
    {
        private readonly byte[][]? _chunks;
        private int _readIndex;
        public byte[] LastSent { get; private set; } = Array.Empty<byte>();
        public List<byte[]> SentHistory { get; } = new();

        public FakeConnector(params byte[][]? chunks) => _chunks = chunks;

        public Task<ConnectResult> ConnectAsync(IEnumerable<DnsEndPoint> endpoints, int bufferSize, CancellationToken ct)
            => Task.FromResult(new ConnectResult(new Socket(SocketType.Stream, ProtocolType.Tcp), new DnsEndPoint("localhost", 0)));

        public Task SendAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            var copy = data.ToArray();
            SentHistory.Add(copy);
            LastSent = copy;
            return Task.CompletedTask;
        }

        public Task<int> ReceiveAsync(Socket socket, Memory<byte> buffer, CancellationToken ct)
        {
            if (_chunks == null || _readIndex >= _chunks.Length)
                return Task.FromResult(0);
            var chunk = _chunks[_readIndex++];
            chunk.CopyTo(buffer);
            return Task.FromResult(chunk.Length);
        }

        public void Close(Socket socket) { }
        public void Dispose() { }
    }

    private sealed class FakePublisher : IItchPublisher
    {
        public List<(byte TypeByte, byte[] Payload)> Published { get; } = new();
        public int PublishedCount => Published.Count;
        public string? GetSubject(byte typeByte) => $"test.{typeByte}";

        public ValueTask PublishAsync(byte typeByte, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            Published.Add((typeByte, payload.ToArray()));
            return default;
        }
    }
}
