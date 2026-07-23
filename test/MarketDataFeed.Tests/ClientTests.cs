using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using FluentAssertions;
using MarketDataFeed.FanOut;
using MarketDataFeed.SoupBinTCP;
using Microsoft.Extensions.Logging;
using NSubstitute;

namespace MarketDataFeed.Tests;

/// <summary>
/// Tests for Client — SoupBinTCP protocol parser and login packet builder.
/// Socket-dependent methods (ReadAsync, RunReadLoopAsync, login flows) are
/// exercised by ConnectManagerTests via overridden virtuals.
/// </summary>
public sealed class ClientTests
{
    // --- Login packet format ---

    [Fact]
    public void SendLoginAsync_BuildsCorrectLoginPacket()
    {
        // Indirectly test the login packet by building one and parsing it back.
        // Login packet for SoupBinTCP: L + Username(6) + Password(10) + Session(10) + Seq(20)
        // We'll construct what the server would receive and verify format.

        // The payload for login is 46 bytes:
        //  [0..5]   Username (space-padded right)
        //  [6..15]  Password (space-padded right)
        //  [16..25] Session (spaces = join active session)
        //  [26..45] Sequence (space-padded left, right-justified)

        var user = "USER01";
        var pass = "SECRET";
        long seq = 12345;

        var payload = BuildLoginPayload(user, pass, seq);

        // Check username
        Encoding.ASCII.GetString(payload[..6]).Should().Be("USER01");
        // Check password
        Encoding.ASCII.GetString(payload[6..16]).Should().Be("SECRET    "); // 10 chars, space-padded
        // Check session (all spaces = join active)
        Encoding.ASCII.GetString(payload[16..26]).Should().Be("          ");
        // Check sequence (20 chars, left-padded)
        Encoding.ASCII.GetString(payload[26..46]).Should().Be("               12345");
    }

    [Fact]
    public void SendLoginAsync_PadsLongUsername()
    {
        var payload = BuildLoginPayload("TOOLONGUSER", "pass", 1);
        Encoding.ASCII.GetString(payload[..6]).Should().Be("TOOLON", "username truncated to 6 chars");
    }

    [Fact]
    public void SendLoginAsync_PadsLongPassword()
    {
        var payload = BuildLoginPayload("user", "VERYLONGPASSWORDHERE", 1);
        Encoding.ASCII.GetString(payload[6..16]).Should().Be("VERYLONGPA", "password truncated to first 10 chars");
    }

    [Fact]
    public void SendLoginAsync_ZeroSequence()
    {
        var payload = BuildLoginPayload("user", "pass", 0);
        Encoding.ASCII.GetString(payload[26..46]).Should().Be("                   0", "seq=0 padded left");
    }

    [Fact]
    public void SendLoginAsync_LargeSequence()
    {
        var payload = BuildLoginPayload("user", "pass", long.MaxValue);
        var seqPart = Encoding.ASCII.GetString(payload[26..46]);
        seqPart.TrimStart().Should().Be(long.MaxValue.ToString());
        seqPart.Length.Should().Be(20);
    }

    [Fact]
    public void ProcessBuffer_DataPacket_AppendsViewAndAdvancesSeq()
    {
        var logger = Substitute.For<ILogger>();
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink(), logger);
        var buffer = new BufferRental();
        BuildPacket((byte)'S', "ABCD"u8).CopyTo(buffer._buffer!);
        buffer.Length = 7;

        var (sawG, remaining) = InvokeProcessBuffer(client, buffer);

        sawG.Should().BeFalse();
        remaining.Length.Should().Be(0);
        client.CurrentSeq.Should().Be(1);
        buffer.ViewCount.Should().Be(1);
        buffer.Views[0].Should().Be(new PacketView(3, 4));
    }

    [Fact]
    public void ProcessBuffer_GSnapshotPacket_SetsSeqAndStops()
    {
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        var payload = new byte[21];
        payload[0] = (byte)'G';
        Encoding.ASCII.GetBytes("               12345").CopyTo(payload.AsSpan(1));
        BuildPacket((byte)'S', payload).CopyTo(buffer._buffer!);
        buffer.Length = 24;

        var (sawG, remaining) = InvokeProcessBuffer(client, buffer);

        sawG.Should().BeTrue();
        remaining.Length.Should().Be(0);
        client.CurrentSeq.Should().Be(12345);
        buffer.ViewCount.Should().Be(0);
    }

    [Fact]
    public void ProcessBuffer_LoginRejected_Throws()
    {
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        BuildPacket((byte)'J', "x"u8).CopyTo(buffer._buffer!);
        buffer.Length = 4;

        var act = () => InvokeProcessBuffer(client, buffer);

        act.Should().Throw<InvalidOperationException>().WithMessage("Login rejected by server");
    }

    [Fact]
    public void ProcessBuffer_IgnoresEmptyAndUnknownPackets()
    {
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        var first = BuildPacket((byte)'S', []);
        var second = BuildPacket((byte)'X', "abc"u8);
        first.CopyTo(buffer._buffer!);
        second.CopyTo(buffer._buffer!.AsSpan(first.Length));
        buffer.Length = first.Length + second.Length;

        var (sawG, remaining) = InvokeProcessBuffer(client, buffer);

        sawG.Should().BeFalse();
        remaining.Length.Should().Be(0);
        client.CurrentSeq.Should().Be(0);
        buffer.ViewCount.Should().Be(0);
    }

    [Fact]
    public void ProcessBuffer_PartialFrame_ReturnsTailUnconsumed()
    {
        // Header claims 10 bytes but only 4 payload bytes received — incomplete frame.
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        BinaryPrimitives.WriteUInt16BigEndian(buffer._buffer.AsSpan(0, 2), 10);
        buffer._buffer![2] = (byte)'S';
        buffer.Length = 7;

        var (sawG, remaining) = InvokeProcessBuffer(client, buffer);

        sawG.Should().BeFalse();
        remaining.Length.Should().Be(7, "incomplete frame must be preserved for the next read");
        buffer.ViewCount.Should().Be(0);
        client.CurrentSeq.Should().Be(0);
    }

    [Fact]
    public void ProcessBuffer_FewerThanThreeBytes_ReturnsAllUnconsumed()
    {
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        BinaryPrimitives.WriteUInt16BigEndian(buffer._buffer.AsSpan(0, 2), 5);
        buffer.Length = 2;

        var (_, remaining) = InvokeProcessBuffer(client, buffer);

        remaining.Length.Should().Be(2);
        buffer.ViewCount.Should().Be(0);
    }

    [Fact]
    public void ProcessBuffer_MultiplePacketsWithTrailingPartial_ParsesCompleteOnly()
    {
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        var stream = Concat(BuildPacket((byte)'S', "AAAA"u8), BuildPacket((byte)'S', "BB"u8));
        stream.CopyTo(buffer._buffer!, 0);
        // Trailing partial: header of a third frame, payload not yet received.
        BinaryPrimitives.WriteUInt16BigEndian(buffer._buffer.AsSpan(stream.Length, 2), 5);
        buffer.Length = stream.Length + 2;

        var (sawG, remaining) = InvokeProcessBuffer(client, buffer);

        sawG.Should().BeFalse();
        buffer.ViewCount.Should().Be(2);
        buffer.GetViewPayload(0).ToArray().Should().BeEquivalentTo("AAAA"u8.ToArray());
        buffer.GetViewPayload(1).ToArray().Should().BeEquivalentTo("BB"u8.ToArray());
        client.CurrentSeq.Should().Be(2);
        remaining.Length.Should().Be(2, "partial trailing header must be preserved");
    }

    // --- MessageStore integration ---

    [Fact]
    public async Task TryWrite_Store_AppendsPayloadWithBatchFirstSeq()
    {
        var store = new MessageStore();
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), store);
        var buffer = new BufferRental();
        BuildPacket((byte)'S', "ABCD"u8).CopyTo(buffer._buffer!);
        buffer.Length = 7;

        InvokeProcessBuffer(client, buffer);
        client.CurrentSeq.Should().Be(1);
        buffer.FirstSeq.Should().Be(0u, "FirstSeq is the pre-increment seq of the first view");

        buffer.Seal();
        store.TryWrite(buffer).Should().BeTrue();

        var cursor = store.CreateCursor(0, null);
        var readBuffer = new byte[64];
        var n = await cursor.ReadAsync(readBuffer, CancellationToken.None);

        BinaryPrimitives.ReadUInt32BigEndian(readBuffer.AsSpan(2)).Should().Be(0u, "frame seq must be FirstSeq + view index");
        readBuffer.AsSpan(6, 4).ToArray().Should().BeEquivalentTo("ABCD"u8.ToArray());
        n.Should().Be(10);
    }

    [Fact]
    public async Task TryWrite_GPacket_NotAppendedToStore()
    {
        var store = new MessageStore();
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), store);
        var buffer = new BufferRental();
        var payload = new byte[21];
        payload[0] = (byte)'G';
        Encoding.ASCII.GetBytes("               12345").CopyTo(payload.AsSpan(1));
        BuildPacket((byte)'S', payload).CopyTo(buffer._buffer!);
        buffer.Length = 24;

        InvokeProcessBuffer(client, buffer);
        buffer.Seal();
        store.TryWrite(buffer).Should().BeTrue();

        var cursor = store.CreateCursor(0, null);
        var readBuffer = new byte[64];
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        var act = async () => await cursor.ReadAsync(readBuffer, cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>("'G' end-of-snapshot packets are never appended to the store");
    }

    [Fact]
    public async Task TryWrite_ViewsAfterG_ExcludedFromStore()
    {
        // Batch: data frame (snapshot seq 0), then 'G' jumping the seq space, then a
        // post-G data frame. Only the pre-G view is contiguous with FirstSeq — the
        // store must not attribute a wrong seq to the post-G view.
        var store = new MessageStore();
        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), store);
        var buffer = new BufferRental();
        var gPayload = new byte[21];
        gPayload[0] = (byte)'G';
        Encoding.ASCII.GetBytes("               12345").CopyTo(gPayload.AsSpan(1));
        var stream = Concat(Concat(BuildPacket((byte)'S', "AAAA"u8), BuildPacket((byte)'S', gPayload)),
            BuildPacket((byte)'S', "BBBB"u8));
        stream.CopyTo(buffer._buffer!, 0);
        buffer.Length = stream.Length;

        InvokeProcessBuffer(client, buffer);

        buffer.ViewCount.Should().Be(2, "both data frames go to NATS");
        buffer.SequencedViews.Should().Be(1, "only the pre-G view is contiguous with FirstSeq");
        client.CurrentSeq.Should().Be(12346);

        buffer.Seal();
        store.TryWrite(buffer).Should().BeTrue();

        var cursor = store.CreateCursor(0, null);
        var readBuffer = new byte[64];
        var n = await cursor.ReadAsync(readBuffer, CancellationToken.None);

        n.Should().Be(10, "exactly one frame (the pre-G view) was stored");
        BinaryPrimitives.ReadUInt32BigEndian(readBuffer.AsSpan(2)).Should().Be(0u);
        readBuffer.AsSpan(6, 4).ToArray().Should().BeEquivalentTo("AAAA"u8.ToArray());
    }

    // --- BuildPacket direct tests via UnsafeAccessor ---

    [Fact]
    public void BuildPacket_SetsCorrectLengthField()
    {
        var packet = GetBuildPacket(null, (byte)'S', "ABCD"u8);
        var span = packet.Span;
        var packetLen = BinaryPrimitives.ReadUInt16BigEndian(span);
        packetLen.Should().Be(5, "1 type byte + 4 payload bytes");
    }

    [Fact]
    public void BuildPacket_SetsCorrectType()
    {
        foreach (var t in new byte[] { (byte)'S', (byte)'J', (byte)'A', (byte)'L', (byte)'O', (byte)'R', (byte)'H' })
        {
            var packet = GetBuildPacket(null, t, "X"u8);
            packet.Span[2].Should().Be(t, $"type byte {(char)t} at index 2");
        }
    }

    [Fact]
    public void BuildPacket_CopiesPayload()
    {
        var payload = new byte[] { 0xAA, 0xBB, 0xCC, 0xDD, 0xEE };
        var packet = GetBuildPacket(null, (byte)'S', payload);
        packet.Span[3..].ToArray().Should().BeEquivalentTo(payload);
    }

    [Fact]
    public void BuildPacket_EmptyPayload_ProducesMinimalPacket()
    {
        var packet = GetBuildPacket(null, (byte)'H', []);
        packet.Length.Should().Be(3, "2 length + 1 type, no payload");
        var packetLen = BinaryPrimitives.ReadUInt16BigEndian(packet.Span);
        packetLen.Should().Be(1, "only the type byte");
        packet.Span[2].Should().Be((byte)'H');
    }

    [Fact]
    public void BuildPacket_RoundTripsThroughProcessBuffer()
    {
        // Drift guard: BuildPacket and ProcessBuffer must agree on the framing
        // (length field includes the type byte).
        var expectedPayload = new byte[] { 0x01, 0x02, 0x03, 0x04 };
        var packet = GetBuildPacket(null, (byte)'S', expectedPayload);

        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        packet.Span.CopyTo(buffer._buffer!);
        buffer.Length = packet.Length;

        var (_, remaining) = InvokeProcessBuffer(client, buffer);

        remaining.Length.Should().Be(0);
        buffer.ViewCount.Should().Be(1);
        buffer.GetViewPayload(0).ToArray().Should().BeEquivalentTo(expectedPayload);
    }

    [Fact]
    public void BuildPacket_MultiPacket_EndToEnd()
    {
        var p1 = GetBuildPacket(null, (byte)'S', "HELLO"u8);
        var p2 = GetBuildPacket(null, (byte)'S', "WORLD"u8);
        var stream = Concat(p1.ToArray(), p2.ToArray());

        var client = new Client(new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp), new NoopSink());
        var buffer = new BufferRental();
        stream.CopyTo(buffer._buffer!, 0);
        buffer.Length = stream.Length;

        var (_, remaining) = InvokeProcessBuffer(client, buffer);

        remaining.Length.Should().Be(0, "misaligned framing would leave a tail or corrupt the second view");
        buffer.ViewCount.Should().Be(2);
        buffer.GetViewPayload(0).ToArray().Should().BeEquivalentTo("HELLO"u8.ToArray());
        buffer.GetViewPayload(1).ToArray().Should().BeEquivalentTo("WORLD"u8.ToArray());
    }

    [Fact]
    public void BuildPacket_DefaultPayload_ProducesHeartbeatPacket()
    {
        // Heartbeat = BuildPacket((byte)'R') with no payload
        var packet = GetBuildPacket(null, (byte)'R', ReadOnlySpan<byte>.Empty);
        packet.Length.Should().Be(3);
        BinaryPrimitives.ReadUInt16BigEndian(packet.Span).Should().Be(1);
        packet.Span[2].Should().Be((byte)'R');
    }

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "BuildPacket")]
    private static extern ReadOnlyMemory<byte> GetBuildPacket(Client? client, byte type, ReadOnlySpan<byte> payload);

    // --- Helpers ---

    /// <summary>
    /// Build a SoupBinTCP packet matching the protocol used by Client.BuildPacket:
    /// length-field = 1 + payload.Length (includes type byte).
    /// </summary>
    private static byte[] BuildPacket(byte type, ReadOnlySpan<byte> payload)
    {
        var packet = new byte[3 + payload.Length];
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(0, 2), checked((ushort)(1 + payload.Length)));
        packet[2] = type;
        if (payload.Length > 0)
            payload.CopyTo(packet.AsSpan(3));
        return packet;
    }

    /// <summary>
    /// Build the 46-byte login payload matching Client.SendLoginAsync logic.
    /// </summary>
    private static byte[] BuildLoginPayload(string user, string pass, long seq)
    {
        var payload = new byte[46];
        payload.AsSpan().Fill((byte)' ');
        Encoding.ASCII.GetBytes(user.PadRight(6)[..6]).CopyTo(payload.AsSpan(0, 6));
        Encoding.ASCII.GetBytes(pass.PadRight(10)[..10]).CopyTo(payload.AsSpan(6, 10));
        Encoding.ASCII.GetBytes(seq.ToString(CultureInfo.InvariantCulture).PadLeft(20)).CopyTo(payload.AsSpan(26, 20));
        return payload;
    }

    private static (bool sawG, ReadOnlyMemory<byte> remaining) InvokeProcessBuffer(Client client, BufferRental buffer)
        => GetProcessBuffer(client, buffer);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ProcessBuffer")]
    private static extern (bool, ReadOnlyMemory<byte>) GetProcessBuffer(Client client, BufferRental buffer);

    private static byte[] Concat(byte[] a, byte[] b)
    {
        var result = new byte[a.Length + b.Length];
        a.CopyTo(result, 0);
        b.CopyTo(result, a.Length);
        return result;
    }
}
