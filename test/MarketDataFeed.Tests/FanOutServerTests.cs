using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using FluentAssertions;
using MarketDataFeed.FanOut;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

public sealed class FanOutServerTests
{
    private static Options MakeOptions() => new()
    {
        NatsUrl = "nats://localhost:4222",
        NatsStream = "itch-marketdata",
        ReconnectDelayMs = 1,
        SocketBufferSize = 65536,
        PacketBufferSize = 65536,
        NatsStorageType = "Memory",
        NatsReplicas = 1,
        FanOutPort = 0, // ephemeral
        FanOutBind = "127.0.0.1",
    };

    private static (FanOutServer Server, Task RunTask, int Port, CancellationTokenSource Cts) StartServer(
        MessageStore store, TimeSpan? handshakeTimeout = null)
    {
        var server = new FanOutServer(store, MakeOptions(), null, handshakeTimeout ?? TimeSpan.FromSeconds(5));
        var cts = new CancellationTokenSource();
        var runTask = server.RunAsync(cts.Token);
        return (server, runTask, server.BoundPort, cts);
    }

    private static async Task WriteLineAsync(NetworkStream stream, string line)
    {
        await stream.WriteAsync(Encoding.ASCII.GetBytes(line + "\n"));
    }

    private static async Task<List<(uint Seq, byte[] Payload)>> ReadFramesAsync(NetworkStream stream, int count, TimeSpan timeout)
    {
        var results = new List<(uint, byte[])>();
        var buffer = new List<byte>();
        var readBuf = new byte[4096];
        using var cts = new CancellationTokenSource(timeout);

        while (results.Count < count)
        {
            while (buffer.Count >= 6)
            {
                var arr = buffer.ToArray();
                var len = BinaryPrimitives.ReadUInt16BigEndian(arr);
                if (arr.Length < 2 + len) break;
                var seq = BinaryPrimitives.ReadUInt32BigEndian(arr.AsSpan(2));
                var payload = arr.AsSpan(6, len - 4).ToArray();
                results.Add((seq, payload));
                buffer.RemoveRange(0, 2 + len);
            }
            if (results.Count >= count) break;

            var n = await stream.ReadAsync(readBuf, cts.Token);
            if (n == 0) throw new IOException("stream closed while waiting for frames");
            buffer.AddRange(readBuf.AsSpan(0, n).ToArray());
        }

        return results;
    }

    [Fact]
    public async Task RunAsync_HandshakeWithStartSeq_ReplaysStoreThenStreamsLive()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { (byte)'T', 1 });
        store.Append(2, new byte[] { (byte)'T', 2 });
        store.Commit();

        var (_, runTask, port, cts) = StartServer(store);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await WriteLineAsync(stream, "1");

        var replayed = await ReadFramesAsync(stream, count: 2, timeout: TimeSpan.FromSeconds(5));
        replayed.Select(f => f.Seq).Should().Equal(1u, 2u);

        store.Append(3, new byte[] { (byte)'T', 3 });
        store.Commit();
        store.Signal();
        var live = await ReadFramesAsync(stream, count: 1, timeout: TimeSpan.FromSeconds(5));
        live[0].Seq.Should().Be(3u);

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RunAsync_TypeFilter_SendsOnlyMatchingTypes()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { (byte)'T', 0xAA });
        store.Append(2, new byte[] { (byte)'R', 0xBB });
        store.Append(3, new byte[] { (byte)'T', 0xCC });
        store.Commit();

        var (_, runTask, port, cts) = StartServer(store);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await WriteLineAsync(stream, "0 T");

        var received = await ReadFramesAsync(stream, count: 2, timeout: TimeSpan.FromSeconds(5));
        received.Select(f => f.Seq).Should().Equal(1u, 3u);

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RunAsync_MalformedHandshake_Closes()
    {
        var store = new MessageStore();
        var (_, runTask, port, cts) = StartServer(store);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await WriteLineAsync(stream, "not-a-number");

        var buf = new byte[16];
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var n = await stream.ReadAsync(buf, readCts.Token);
        n.Should().Be(0, "server should close the connection on a malformed handshake");

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RunAsync_PartialHandshake_TimesOutAndCloses()
    {
        var store = new MessageStore();
        var (_, runTask, port, cts) = StartServer(store, handshakeTimeout: TimeSpan.FromMilliseconds(200));

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await stream.WriteAsync(Encoding.ASCII.GetBytes("5")); // no trailing newline — handshake never completes

        var buf = new byte[16];
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var n = await stream.ReadAsync(buf, readCts.Token);
        n.Should().Be(0, "server should close after the handshake timeout elapses");

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RunAsync_StoreReset_ClosesDownstreamConnection()
    {
        var store = new MessageStore();
        var (_, runTask, port, cts) = StartServer(store);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await WriteLineAsync(stream, "0");
        // Let the server finish reading the handshake and create its cursor (from the
        // current epoch) before resetting — otherwise Reset() may race ahead and the
        // cursor is created fresh in the new epoch, which correctly just parks.
        await Task.Delay(200);

        store.Reset();

        var buf = new byte[16];
        using var readCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var n = await stream.ReadAsync(buf, readCts.Token);
        n.Should().Be(0, "cursor observes the epoch bump and the server closes the socket");

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RunAsync_SlowClient_ReceivesEverythingAfterCatchUp()
    {
        var store = new MessageStore();
        var (_, runTask, port, cts) = StartServer(store);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        var stream = client.GetStream();
        await WriteLineAsync(stream, "0");

        // Don't read for a while — server backs up on TCP send, cursor stalls, nothing dropped.
        for (uint i = 1; i <= 50; i++)
            store.Append(i, BitConverter.GetBytes(i));
        store.Commit();
        store.Signal();
        await Task.Delay(200);

        var received = await ReadFramesAsync(stream, count: 50, timeout: TimeSpan.FromSeconds(10));
        received.Select(f => f.Seq).Should().Equal(Enumerable.Range(1, 50).Select(i => (uint)i));

        cts.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));
    }
}
