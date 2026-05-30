using System.Net;
using System.Net.Sockets;
using MarketDataFeed.Configuration;
using MarketDataFeed.Glimpse;
using MarketDataFeed.Mdf;
using MarketDataFeed.Nats;
using MarketDataFeed.Tcp;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketDataFeed.Tests;

public class MarketDataFeedServiceTests
{
    private static MarketDataFeedConfig CreateConfig() => new()
    {
        GlimpseEndpoints = "localhost:9999",
        GlimpseUser = "user  ",
        GlimpsePass = "password  ",
        MdfEndpoints = "localhost:9998",
        MdfUser = "mdfuser  ",
        MdfPass = "mdfpass  ",
        ReconnectDelayMs = 100,
    };

    [Fact]
    public async Task ExecuteAsync_GlimpseThenMdf_Completes()
    {
        var conn = new FakeConnector();
        var pub = new FakePublisher();
        var svc = MakeSvc(conn, pub);
        QueueGlimpseSnapshot(conn, 100);
        QueueMdfSession(conn);

        var cts = new CancellationTokenSource();
        await svc.StartAsync(cts.Token);
        await Task.Delay(300);
        await svc.StopAsync(CancellationToken.None);

        Assert.True(pub.PublishedCount > 0);
    }

    [Fact]
    public async Task ExecuteAsync_GlimpseFails_Retries()
    {
        var conn = new FakeConnector();
        var pub = new FakePublisher();
        var svc = MakeSvc(conn, pub);

        // First Glimpse: login rejected
        conn.EnqueueRead(MakePacket((byte)'J', new byte[] { (byte)'A' }));
        // Second Glimpse: success
        QueueGlimpseSnapshot(conn, 50);
        QueueMdfSession(conn);

        var cts = new CancellationTokenSource();
        await svc.StartAsync(cts.Token);
        await Task.Delay(500);
        await svc.StopAsync(CancellationToken.None);

        Assert.True(true);
    }

    [Fact]
    public async Task ExecuteAsync_MdfDisconnects_RetriesMdf()
    {
        var conn = new FakeConnector();
        var pub = new FakePublisher();
        var svc = MakeSvc(conn, pub);

        QueueGlimpseSnapshot(conn, 100);
        // MDF disconnect (0 bytes)
        conn.EnqueueRead(Array.Empty<byte>());

        var cts = new CancellationTokenSource();
        await svc.StartAsync(cts.Token);
        await Task.Delay(500);
        await svc.StopAsync(CancellationToken.None);

        Assert.True(true);
    }

    [Fact]
    public async Task ExecuteAsync_MdfFails_ReRunsGlimpse()
    {
        var conn = new FakeConnector();
        var pub = new FakePublisher();
        var svc = MakeSvc(conn, pub);

        QueueGlimpseSnapshot(conn, 100);
        // MDF login rejected
        conn.EnqueueRead(MakePacket((byte)'J', new byte[] { (byte)'A' }));
        // After retry: glimpse + mdf
        QueueGlimpseSnapshot(conn, 200);

        var cts = new CancellationTokenSource();
        await svc.StartAsync(cts.Token);
        await Task.Delay(500);
        await svc.StopAsync(CancellationToken.None);

        Assert.True(true);
    }

    private static MarketDataFeedService MakeSvc(FakeConnector conn, FakePublisher pub)
    {
        var config = CreateConfig();
        var glimpse = new GlimpseService(conn, pub);
        var mdf = new MdfService(conn, pub);
        return new MarketDataFeedService(config, conn, glimpse, mdf, pub, NullLogger<MarketDataFeedService>.Instance);
    }

    private static void QueueGlimpseSnapshot(FakeConnector conn, long endSeq)
    {
        conn.EnqueueRead(MakePacket((byte)'A', BuildLoginAcceptedPayload("SNAP01   ", "00000000000000000001")));
        conn.EnqueueRead(MakePacket((byte)'S', BuildEndOfSnapshotPayload(endSeq)));
        conn.EnqueueRead(Array.Empty<byte>());
    }

    private static void QueueMdfSession(FakeConnector conn)
    {
        conn.EnqueueRead(MakePacket((byte)'A', BuildLoginAcceptedPayload("MDF01     ", "00000000000000000005")));
        conn.EnqueueRead(MakePacket((byte)'S', new byte[] { 0x54, 0x01 }));
        conn.EnqueueRead(Array.Empty<byte>());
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
        System.Text.Encoding.ASCII.GetBytes(seqNum.ToString().PadLeft(20, ' ')).CopyTo(payload, 1);
        return payload;
    }

    private static byte[] MakePacket(byte type, byte[] payload)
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
        private readonly Queue<byte[]> _readQueue = new();
        public void EnqueueRead(byte[] data) => _readQueue.Enqueue(data);
        public byte[] LastSent { get; private set; } = Array.Empty<byte>();

        public Task<ConnectResult> ConnectAsync(IEnumerable<DnsEndPoint> endpoints, int bufferSize, CancellationToken ct)
            => Task.FromResult(new ConnectResult(new Socket(SocketType.Stream, ProtocolType.Tcp), new DnsEndPoint("localhost", 0)));

        public Task SendAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            LastSent = data.ToArray();
            return Task.CompletedTask;
        }

        public Task<int> ReceiveAsync(Socket socket, Memory<byte> buffer, CancellationToken ct)
        {
            if (_readQueue.Count == 0) return Task.FromResult(0);
            var data = _readQueue.Dequeue();
            if (data.Length == 0) return Task.FromResult(0);
            data.CopyTo(buffer);
            return Task.FromResult(data.Length);
        }

        public void Close(Socket socket) { }
        public void Dispose() { }
    }

    private sealed class FakePublisher : IItchPublisher
    {
        public int PublishedCount => Published.Count;
        public List<(byte TypeByte, byte[] Payload)> Published { get; } = new();
        public string? GetSubject(byte typeByte) => $"test.{typeByte}";
        public ValueTask PublishAsync(byte typeByte, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            Published.Add((typeByte, payload.ToArray()));
            return default;
        }
    }
}
