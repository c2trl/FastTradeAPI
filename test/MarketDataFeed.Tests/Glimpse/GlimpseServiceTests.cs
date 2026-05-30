using MarketDataFeed.Glimpse;
using MarketDataFeed.Tcp;
using MarketDataFeed.SoupBinTcp;
using MarketDataFeed.Nats;
using System.Net;
using System.Net.Sockets;

namespace MarketDataFeed.Tests.Glimpse;

public class GlimpseServiceTests
{
    [Fact]
    public async Task RunGlimpseAsync_LoginAcceptedThenSnapshot_ReturnsSequenceNumber()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("SNAP01   ", "00000000000000000001"));
        var itchPacket1 = BuildSoupPacket((byte)'S', new byte[] { 0x54, 0x01 });
        var itchPacket2 = BuildSoupPacket((byte)'S', new byte[] { 0x52, 0x02 });
        var endOfSnapshot = BuildSoupPacket((byte)'S', BuildEndOfSnapshotPayload(12345));

        var allData = loginAccepted.Concat(itchPacket1).Concat(itchPacket2).Concat(endOfSnapshot).ToArray();
        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new GlimpseService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        var seq = await service.RunGlimpseAsync(endpoints, 65536, "user  ", "password  ", CancellationToken.None);

        Assert.Equal(12345, seq);
        Assert.Equal(2, publisher.Published.Count);
        Assert.Equal(0x54, publisher.Published[0].TypeByte);
        Assert.Equal(0x52, publisher.Published[1].TypeByte);
    }

    [Fact]
    public async Task RunGlimpseAsync_LoginRejected_Throws()
    {
        var loginRejected = BuildSoupPacket((byte)'J', new byte[] { (byte)'A' });
        var connector = new FakeConnector(loginRejected);
        var publisher = new FakePublisher();

        var service = new GlimpseService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            service.RunGlimpseAsync(endpoints, 65536, "user  ", "password  ", CancellationToken.None));
    }

    [Fact]
    public async Task RunGlimpseAsync_SendsLoginRequestWithSequence1()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("SNAP01   ", "00000000000000000001"));
        var endOfSnapshot = BuildSoupPacket((byte)'S', BuildEndOfSnapshotPayload(42));
        var allData = loginAccepted.Concat(endOfSnapshot).ToArray();
        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new GlimpseService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        await service.RunGlimpseAsync(endpoints, 65536, "user  ", "password  ", CancellationToken.None);

        // First sent packet should be Login Request (type 'L')
        Assert.NotNull(connector.SentHistory);
        Assert.True(connector.SentHistory.Count >= 1);

        var firstSent = connector.SentHistory[0];
        Assert.Equal(2 + 1 + 46, firstSent.Length);
        Assert.Equal((byte)'L', firstSent[2]); // Login Request type

        // Login Request payload should include sequence=1
        var seqField = System.Text.Encoding.ASCII.GetString(firstSent, 3 + 26, 20);
        Assert.Equal("                   1", seqField); // 19 spaces + "1"
    }

    [Fact]
    public async Task RunGlimpseAsync_SendsLogoutOnCompletion()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("SNAP01   ", "00000000000000000001"));
        var endOfSnapshot = BuildSoupPacket((byte)'S', BuildEndOfSnapshotPayload(42));
        var allData = loginAccepted.Concat(endOfSnapshot).ToArray();
        var connector = new FakeConnector(allData);
        var publisher = new FakePublisher();

        var service = new GlimpseService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        await service.RunGlimpseAsync(endpoints, 65536, "user  ", "password  ", CancellationToken.None);

        // Last sent should be Logout Request (type 'O')
        Assert.True(connector.SentHistory.Count >= 2);
        var lastSent = connector.SentHistory[^1];
        Assert.Equal((byte)'O', lastSent[2]);
    }

    [Fact]
    public async Task RunGlimpseAsync_NoEndOfSnapshot_Throws()
    {
        var loginAccepted = BuildSoupPacket((byte)'A', BuildLoginAcceptedPayload("SNAP01   ", "00000000000000000001"));
        var connector = new FakeConnector(loginAccepted);
        var publisher = new FakePublisher();

        var service = new GlimpseService(connector, publisher);
        var endpoints = new[] { new DnsEndPoint("localhost", 9999) };

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            service.RunGlimpseAsync(endpoints, 65536, "user  ", "password  ", CancellationToken.None));
    }

    private static byte[] BuildLoginAcceptedPayload(string session, string seqNum)
    {
        var payload = new byte[30];
        System.Text.Encoding.ASCII.GetBytes(session.PadRight(10)).CopyTo(payload, 0);
        System.Text.Encoding.ASCII.GetBytes(seqNum.PadLeft(20)).CopyTo(payload, 10);
        return payload;
    }

    private static byte[] BuildEndOfSnapshotPayload(long seqNum)
    {
        var payload = new byte[21];
        payload[0] = (byte)'G';
        var seqStr = seqNum.ToString().PadLeft(20, ' ');
        System.Text.Encoding.ASCII.GetBytes(seqStr).CopyTo(payload, 1);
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
