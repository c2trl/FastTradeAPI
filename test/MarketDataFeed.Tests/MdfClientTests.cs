using System.Threading.Channels;
using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Mdf;
using FastTrade.MarketDataFeed.Publishing;
using FastTrade.MarketDataFeed.SoupBinTcp;
using FastTrade.MarketDataFeed.Tests.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;

namespace FastTrade.MarketDataFeed.Tests;

public class MdfClientTests
{
    private static readonly MarketDataFeedOptions Options = new()
    {
        MdfEndpoints = [],
        MdfUser = "user",
        MdfPass = "pass",
        SocketBufferSize = 4096,
    };

    [Test]
    public async Task RunSingleEndpointAsync_LoginThenReadsMessages()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Enqueue LoginAccepted response
        var accept = BuildLoginAcceptedPayload("SES001", 100);
        conn.EnqueueFrame(PacketType.LoginAccepted, accept);

        // Enqueue sequenced data frames
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'T', 0x01, 0x02]);
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'R', 0x03, 0x04]);

        // Signal end of data
        conn.Close(); // triggers received==0 path

        var client = new MdfClient(Options, NullLogger<MdfClient>.Instance);
        var channel = Channel.CreateUnbounded<PayloadMessage>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        long lastSeq = await client.RunSingleEndpointAsync(conn, 1, channel.Writer, CancellationToken.None);

        // Should have processed login + 2 messages
        await Assert.That(lastSeq).IsEqualTo(102); // LoginAccepted seq=100 + 2 data frames

        // Read published messages
        var messages = new List<PayloadMessage>();
        while (channel.Reader.TryRead(out var msg))
        {
            messages.Add(msg);
        }

        await Assert.That(messages.Count).IsEqualTo(2);
        await Assert.That(messages[0].MessageType).IsEqualTo((byte)'T');
        await Assert.That(messages[1].MessageType).IsEqualTo((byte)'R');

        foreach (var m in messages) m.ReleaseSlice();
    }

    [Test]
    public async Task RunSingleEndpointAsync_SkipsNonSequencedPackets()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        var accept = BuildLoginAcceptedPayload("SES001", 50);
        conn.EnqueueFrame(PacketType.LoginAccepted, accept);

        // Heartbeat — should be skipped
        conn.EnqueueFrame(PacketType.ServerHeartbeat, []);
        // Valid data
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'T', 0x01]);
        conn.Close();

        var client = new MdfClient(Options, NullLogger<MdfClient>.Instance);
        var channel = Channel.CreateUnbounded<PayloadMessage>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        long lastSeq = await client.RunSingleEndpointAsync(conn, 1, channel.Writer, CancellationToken.None);

        await Assert.That(lastSeq).IsEqualTo(51); // LoginAccepted seq=50 + 1 data frame

        int count = 0;
        while (channel.Reader.TryRead(out var msg))
        {
            msg.ReleaseSlice();
            count++;
        }
        await Assert.That(count).IsEqualTo(1);
    }

    [Test]
    public async Task RunSingleEndpointAsync_DisconnectDuringLogin_Throws()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);
        conn.Close(); // No response to login request

        var client = new MdfClient(Options, NullLogger<MdfClient>.Instance);
        var channel = Channel.CreateUnbounded<PayloadMessage>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        await Assert.That(() => client.RunSingleEndpointAsync(conn, 1, channel.Writer, CancellationToken.None))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task RunSingleEndpointAsync_PartialFrameAtBufferBoundary()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        var accept = BuildLoginAcceptedPayload("SES001", 0);
        conn.EnqueueFrame(PacketType.LoginAccepted, accept);

        // Send a complete frame followed by a partial frame
        conn.EnqueueFrame(PacketType.SequencedData, [(byte)'T', 0x01]);

        // Send incomplete frame (header only, no type byte)
        byte[] partial = [0x00, 0x05]; // claims length 5 but no data
        conn.EnqueueReceive(partial);

        // Signal disconnect to end the read loop
        conn.Close();

        var client = new MdfClient(Options, NullLogger<MdfClient>.Instance);
        var channel = Channel.CreateUnbounded<PayloadMessage>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        long lastSeq = await client.RunSingleEndpointAsync(conn, 1, channel.Writer, CancellationToken.None);

        // Should still have processed the complete frame
        await Assert.That(lastSeq).IsGreaterThanOrEqualTo(1);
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
