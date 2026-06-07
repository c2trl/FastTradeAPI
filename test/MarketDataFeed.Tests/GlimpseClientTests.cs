using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Glimpse;
using FastTrade.MarketDataFeed.SoupBinTcp;
using FastTrade.MarketDataFeed.Tests.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;

namespace FastTrade.MarketDataFeed.Tests;

public class GlimpseClientTests
{
    private static readonly MarketDataFeedOptions Options = new()
    {
        GlimpseEndpoints = [],
        GlimpseUser = "user",
        GlimpsePass = "pass",
        SocketBufferSize = 4096,
    };

    [Test]
    public async Task RunSingleEndpointAsync_ReturnsEndSequence()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Login accepted
        var accept = BuildLoginAcceptedPayload("SES001", 1);
        conn.EnqueueFrame(PacketType.LoginAccepted, accept);

        // Send some data frames, then EndOfSnapshot
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'T', 0x01]);
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'R', 0x02]);

        // EndOfSnapshot as an 'S' packet with 'G' ITCH type
        byte[] eosPayload = new byte[21];
        eosPayload[0] = (byte)'G';
        System.Text.Encoding.ASCII.GetBytes("500".PadRight(20)).CopyTo(eosPayload.AsSpan(1, 20));
        conn.EnqueueFrame(PacketType.SequencedData, eosPayload);

        var client = new GlimpseClient(Options, NullLogger<GlimpseClient>.Instance);

        long endSeq = await client.RunSingleEndpointAsync(conn, CancellationToken.None);

        await Assert.That(endSeq).IsEqualTo(500);
    }

    [Test]
    public async Task RunSingleEndpointAsync_ThrowsOnDisconnect()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);
        conn.Close();

        var client = new GlimpseClient(Options, NullLogger<GlimpseClient>.Instance);

        await Assert.That(() => client.RunSingleEndpointAsync(conn, CancellationToken.None))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task RunSingleEndpointAsync_RejectedLogin_Throws()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        conn.EnqueueFrame(PacketType.LoginRejected, [(byte)'A']);

        var client = new GlimpseClient(Options, NullLogger<GlimpseClient>.Instance);

        await Assert.That(() => client.RunSingleEndpointAsync(conn, CancellationToken.None))
            .Throws<InvalidOperationException>()
            .WithMessage("Glimpse login rejected (code=A).");
    }

    [Test]
    public async Task RunSingleEndpointAsync_SkipsHeartbeatsWhileScanning()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        var accept = BuildLoginAcceptedPayload("SES001", 0);
        conn.EnqueueFrame(PacketType.LoginAccepted, accept);

        // Heartbeats mixed with data
        conn.EnqueueFrame(PacketType.ServerHeartbeat, []);
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'T', 0x01]);
        conn.EnqueueFrame(PacketType.ServerHeartbeat, []);

        // EndOfSnapshot
        byte[] eosPayload = new byte[21];
        eosPayload[0] = (byte)'G';
        System.Text.Encoding.ASCII.GetBytes("999".PadRight(20)).CopyTo(eosPayload.AsSpan(1, 20));
        conn.EnqueueFrame(PacketType.SequencedData, eosPayload);

        var client = new GlimpseClient(Options, NullLogger<GlimpseClient>.Instance);

        long endSeq = await client.RunSingleEndpointAsync(conn, CancellationToken.None);

        await Assert.That(endSeq).IsEqualTo(999);
    }

    private static byte[] BuildLoginAcceptedPayload(string session, long seqNum)
    {
        byte[] payload = new byte[30];
        Array.Fill<byte>(payload, (byte)' ');
        System.Text.Encoding.ASCII.GetBytes(session.PadRight(10)).CopyTo(payload.AsSpan(0, 10));
        string seqStr = seqNum.ToString().PadLeft(20);
        System.Text.Encoding.ASCII.GetBytes(seqStr).CopyTo(payload.AsSpan(10, 20));
        return payload;
    }
}
