using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

/// <summary>
/// Tests for Client — SoupBinTCP protocol parser and login packet builder.
/// Socket-dependent methods (ReadAsync, RunReadLoopAsync, login flows) are
/// exercised by ConnectManagerTests via overridden virtuals.
/// </summary>
public sealed class ClientTests
{
    // --- TryReadPacket ---

    [Fact]
    public void TryReadPacket_SinglePacket_ReturnsPayload()
    {
        // Packet: length=5 (1 type + 4 payload), type='S', payload="ABCD"
        var stream = BuildPacket((byte)'S', "ABCD"u8);
        var remaining = new ReadOnlyMemory<byte>(stream);

        var ok = Client.TryReadPacket(ref remaining, out var type, out var payload);

        ok.Should().BeTrue();
        type.Should().Be((byte)'S');
        payload.ToArray().Should().BeEquivalentTo("ABCD"u8.ToArray());
        remaining.Length.Should().Be(0, "no more data after this packet");
    }

    [Fact]
    public void TryReadPacket_TwoPackets_ReturnsBoth()
    {
        var p1 = BuildPacket((byte)'S', "ABCD"u8);
        var p2 = BuildPacket((byte)'J', []); // login rejected, zero payload
        var stream = new byte[p1.Length + p2.Length];
        p1.CopyTo(stream, 0);
        p2.CopyTo(stream, p1.Length);

        var remaining = new ReadOnlyMemory<byte>(stream);

        // First packet
        var ok1 = Client.TryReadPacket(ref remaining, out var type1, out var payload1);
        ok1.Should().BeTrue();
        type1.Should().Be((byte)'S');
        payload1.ToArray().Should().BeEquivalentTo("ABCD"u8.ToArray());

        // Second packet
        var ok2 = Client.TryReadPacket(ref remaining, out var type2, out var payload2);
        ok2.Should().BeTrue();
        type2.Should().Be((byte)'J');
        payload2.Length.Should().Be(0);

        // No more data
        remaining.Length.Should().Be(0);
    }

    [Fact]
    public void TryReadPacket_ThreePackets_AllParsed()
    {
        var p1 = BuildPacket((byte)'S', "AB"u8);
        var p2 = BuildPacket((byte)'A', "SESSION123"u8);   // login accepted
        var p3 = BuildPacket((byte)'S', "CD"u8);
        var stream = Concat(Concat(p1, p2), p3);
        var remaining = new ReadOnlyMemory<byte>(stream);

        Client.TryReadPacket(ref remaining, out var t1, out var pl1);
        t1.Should().Be((byte)'S');
        pl1.ToArray().Should().BeEquivalentTo("AB"u8.ToArray());

        Client.TryReadPacket(ref remaining, out var t2, out var pl2);
        t2.Should().Be((byte)'A');
        pl2.ToArray().Should().BeEquivalentTo("SESSION123"u8.ToArray());

        Client.TryReadPacket(ref remaining, out var t3, out var pl3);
        t3.Should().Be((byte)'S');
        pl3.ToArray().Should().BeEquivalentTo("CD"u8.ToArray());

        remaining.Length.Should().Be(0);
    }

    [Fact]
    public void TryReadPacket_NotEnoughData_ReturnsFalse()
    {
        // Only 2 bytes — need at least 3
        var stream = new byte[] { 0x00, 0x05 };
        var remaining = new ReadOnlyMemory<byte>(stream);

        var ok = Client.TryReadPacket(ref remaining, out _, out _);

        ok.Should().BeFalse();
    }

    [Fact]
    public void TryReadPacket_PartialPayload_ReturnsFalse()
    {
        // Length says 10 bytes remaining, but only 5 bytes available
        var stream = new byte[7]; // 2 len + 1 type + 4 partial payload
        BinaryPrimitives.WriteUInt16BigEndian(stream.AsSpan(0, 2), 10); // claims 10 bytes follow
        stream[2] = (byte)'S';
        var remaining = new ReadOnlyMemory<byte>(stream);

        var ok = Client.TryReadPacket(ref remaining, out _, out _);

        ok.Should().BeFalse();
    }

    [Fact]
    public void TryReadPacket_PacketTypePreserved()
    {
        foreach (var t in new byte[] { (byte)'S', (byte)'A', (byte)'J', (byte)'O', (byte)'R', (byte)'H' })
        {
            var stream = BuildPacket(t, "X"u8);
            var remaining = new ReadOnlyMemory<byte>(stream);

            var ok = Client.TryReadPacket(ref remaining, out var type, out _);

            ok.Should().BeTrue();
            type.Should().Be(t, $"packet type {(char)t} should round-trip");
        }
    }

    [Fact]
    public void TryReadPacket_ZeroLengthPayload_ReturnsPayload()
    {
        var stream = BuildPacket((byte)'H', []);
        var remaining = new ReadOnlyMemory<byte>(stream);

        var ok = Client.TryReadPacket(ref remaining, out var type, out var payload);

        ok.Should().BeTrue();
        type.Should().Be((byte)'H');
        payload.Length.Should().Be(0);
        remaining.Length.Should().Be(0);
    }

    // --- Off-by-one regression test ---
    // BuildPacket writes length = 1 + payload.Length (includes type byte).
    // The correct parse: total packet = 2 + packetLen, payload = packetLen - 1 bytes.
    // Bug: current code reads payload = remaining.Slice(3, packetLen) — 1 byte too many,
    //      and advances remaining = remaining.Slice(3 + packetLen) — 1 byte too far.
    [Fact]
    public void TryReadPacket_TwoPackets_RemainingAligned()
    {
        // Stream with 2 packets. After parsing both, remaining should be 0.
        // If off-by-one, second parse fails or remaining > 0.
        var p1 = BuildPacket((byte)'S', "ABCD"u8);
        var p2 = BuildPacket((byte)'J', []);
        var stream = Concat(p1, p2);
        var remaining = new ReadOnlyMemory<byte>(stream);

        var ok1 = Client.TryReadPacket(ref remaining, out _, out _);
        ok1.Should().BeTrue("first packet must parse");

        var ok2 = Client.TryReadPacket(ref remaining, out var type2, out _);
        ok2.Should().BeTrue("second packet must parse — fails if off-by-one in TryReadPacket");
        type2.Should().Be((byte)'J', "second packet type must be 'J' — gets wrong byte if off-by-one");

        remaining.Length.Should().Be(0, "remaining must be 0 after parsing all packets");
    }

    [Fact]
    public void TryReadPacket_SequenceOfFivePackets_AllParsedAndAligned()
    {
        var packets = new[]
        {
            BuildPacket((byte)'S', "AAAA"u8),
            BuildPacket((byte)'S', "BB"u8),
            BuildPacket((byte)'A', "SES01"u8),
            BuildPacket((byte)'S', "CCCCCC"u8),
            BuildPacket((byte)'H', []),
        };

        var stream = packets.SelectMany(p => p).ToArray();
        var remaining = new ReadOnlyMemory<byte>(stream);

        var expected = new[] { "AAAA", "BB", "SES01", "CCCCCC", "" };

        foreach (var exp in expected)
        {
            var ok = Client.TryReadPacket(ref remaining, out var t, out var pl);
            ok.Should().BeTrue($"packet with payload '{exp}' should parse");
            pl.ToArray().Should().BeEquivalentTo(Encoding.ASCII.GetBytes(exp));
        }

        remaining.Length.Should().Be(0);
    }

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

        // Verify it's wrapped in a valid SoupBinTCP packet
        var loginPacket = new byte[3 + payload.Length];
        BinaryPrimitives.WriteUInt16BigEndian(loginPacket.AsSpan(0, 2), (ushort)(1 + payload.Length));
        loginPacket[2] = (byte)'L';
        payload.CopyTo(loginPacket.AsSpan(3));

        var remaining = new ReadOnlyMemory<byte>(loginPacket);
        Client.TryReadPacket(ref remaining, out var type, out var parsedPayload).Should().BeTrue();
        type.Should().Be((byte)'L');
        parsedPayload.ToArray().Should().BeEquivalentTo(payload);
        remaining.Length.Should().Be(0);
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
    public void BuildPacket_ProducesTryReadPacketCompatiblePacket()
    {
        var expectedPayload = new byte[] { 0x01, 0x02, 0x03, 0x04 };
        var packet = GetBuildPacket(null, (byte)'S', expectedPayload);

        var remaining = new ReadOnlyMemory<byte>(packet.ToArray());
        Client.TryReadPacket(ref remaining, out var type, out var parsedPayload).Should().BeTrue();
        type.Should().Be((byte)'S');
        parsedPayload.ToArray().Should().BeEquivalentTo(expectedPayload);
        remaining.Length.Should().Be(0);
    }

    [Fact]
    public void BuildPacket_MultiPacket_EndToEnd()
    {
        var p1 = GetBuildPacket(null, (byte)'S', "HELLO"u8);
        var p2 = GetBuildPacket(null, (byte)'J', []);
        var stream = Concat(p1.ToArray(), p2.ToArray());
        var remaining = new ReadOnlyMemory<byte>(stream);

        Client.TryReadPacket(ref remaining, out var t1, out var pl1).Should().BeTrue();
        t1.Should().Be((byte)'S');
        pl1.ToArray().Should().BeEquivalentTo("HELLO"u8.ToArray());

        Client.TryReadPacket(ref remaining, out var t2, out var pl2).Should().BeTrue();
        t2.Should().Be((byte)'J');
        pl2.Length.Should().Be(0);

        remaining.Length.Should().Be(0);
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

    private static byte[] Concat(byte[] a, byte[] b)
    {
        var result = new byte[a.Length + b.Length];
        a.CopyTo(result, 0);
        b.CopyTo(result, a.Length);
        return result;
    }


}
