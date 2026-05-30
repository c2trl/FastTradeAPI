using MarketDataFeed.SoupBinTcp;

namespace MarketDataFeed.Tests.SoupBinTcp;

public class SoupBinTcpPacketReaderTests
{
    [Fact]
    public void TryReadPacket_EmptyBuffer_ReturnsFalse()
    {
        var reader = new SoupBinTcpPacketReader();
        var buffer = ReadOnlyMemory<byte>.Empty;

        var result = reader.TryReadPacket(buffer, out var packet);

        Assert.False(result);
        Assert.Equal(0, packet.Length);
    }

    [Fact]
    public void TryReadPacket_IncompleteHeader_ReturnsFalse()
    {
        var reader = new SoupBinTcpPacketReader();
        var buffer = new byte[] { 0x00 }.AsMemory();

        var result = reader.TryReadPacket(buffer, out _);

        Assert.False(result);
    }

    [Fact]
    public void TryReadPacket_IncompletePayload_ReturnsFalse()
    {
        var reader = new SoupBinTcpPacketReader();
        // length=5, but we only provide 3 bytes total (2 header + 3 payload instead of 5)
        var buffer = new byte[] { 0x00, 0x05, (byte)'S', 0x01, 0x02 }.AsMemory();

        var result = reader.TryReadPacket(buffer, out _);

        Assert.False(result);
    }

    [Fact]
    public void TryReadPacket_MinimumValidPacket_Succeeds()
    {
        var reader = new SoupBinTcpPacketReader();
        // length=1, type=S, payload=empty
        var buffer = new byte[] { 0x00, 0x01, (byte)'S' }.AsMemory();

        var result = reader.TryReadPacket(buffer, out var packet);

        Assert.True(result);
        Assert.Equal(3, packet.Length);
        Assert.Equal((byte)'S', packet.PacketType);
        Assert.Equal(0, packet.Payload.Length);
    }

    [Fact]
    public void TryReadPacket_SequencedDataWithPayload_Succeeds()
    {
        var reader = new SoupBinTcpPacketReader();
        var buffer = new byte[] { 0x00, 0x05, (byte)'S', 0x54, 0x01, 0x02, 0x03 }.AsMemory();

        var result = reader.TryReadPacket(buffer, out var packet);

        Assert.True(result);
        Assert.Equal((byte)'S', packet.PacketType);
        Assert.Equal(4, packet.Payload.Length);
        Assert.Equal(0x54, packet.Payload.Span[0]);
    }

    [Fact]
    public void TryReadPacket_LoginAccepted_Succeeds()
    {
        var reader = new SoupBinTcpPacketReader();
        // length=31 (1 type + 30 payload), type='A'
        var session = "SESSION01 ";
        session = session.PadRight(10, ' ');
        var seqNum = "00000000000000000042".PadLeft(20, ' ');
        var payload = System.Text.Encoding.ASCII.GetBytes(session + seqNum);
        var buffer = new byte[2 + 1 + payload.Length];
        var len = (ushort)(1 + payload.Length);
        buffer[0] = (byte)(len >> 8);
        buffer[1] = (byte)len;
        buffer[2] = (byte)'A';
        payload.CopyTo(buffer, 3);

        var result = reader.TryReadPacket(buffer.AsMemory(), out var packet);

        Assert.True(result);
        Assert.Equal((byte)'A', packet.PacketType);
        Assert.Equal(30, packet.Payload.Length);
    }

    [Fact]
    public void TryReadPacket_LoginRejected_Succeeds()
    {
        var reader = new SoupBinTcpPacketReader();
        var buffer = new byte[] { 0x00, 0x02, (byte)'J', (byte)'A' }.AsMemory();

        var result = reader.TryReadPacket(buffer, out var packet);

        Assert.True(result);
        Assert.Equal((byte)'J', packet.PacketType);
        Assert.Equal(1, packet.Payload.Length);
        Assert.Equal((byte)'A', packet.Payload.Span[0]);
    }

    [Fact]
    public void TryReadPacket_Heartbeat_Succeeds()
    {
        var reader = new SoupBinTcpPacketReader();
        var buffer = new byte[] { 0x00, 0x01, (byte)'H' }.AsMemory();

        var result = reader.TryReadPacket(buffer, out var packet);

        Assert.True(result);
        Assert.Equal((byte)'H', packet.PacketType);
        Assert.Equal(0, packet.Payload.Length);
    }

    [Fact]
    public void TryReadPacket_MultiplePackets_ConsumesFirst()
    {
        var reader = new SoupBinTcpPacketReader();
        var itchPayload1 = new byte[] { 0x54 };
        var packet1Len = (ushort)(1 + itchPayload1.Length);
        var session = "SESSION01 ";
        session = session.PadRight(10, ' ');
        var seqNum = "00000000000000000042".PadLeft(20, ' ');
        var aPayload = System.Text.Encoding.ASCII.GetBytes(session + seqNum);
        var packet2Len = (ushort)(1 + aPayload.Length);

        var buffer = new byte[2 + packet1Len + 2 + packet2Len];
        var offset = 0;
        buffer[offset++] = (byte)(packet1Len >> 8);
        buffer[offset++] = (byte)packet1Len;
        buffer[offset++] = (byte)'S';
        itchPayload1.CopyTo(buffer, offset); offset += itchPayload1.Length;
        buffer[offset++] = (byte)(packet2Len >> 8);
        buffer[offset++] = (byte)packet2Len;
        buffer[offset++] = (byte)'A';
        aPayload.CopyTo(buffer, offset);

        var result1 = reader.TryReadPacket(buffer.AsMemory(), out var packet1);
        Assert.True(result1);
        Assert.Equal((byte)'S', packet1.PacketType);
        var consumed1 = packet1.Length;

        var remaining = buffer.AsMemory(consumed1);
        var result2 = reader.TryReadPacket(remaining, out var packet2);
        Assert.True(result2);
        Assert.Equal((byte)'A', packet2.PacketType);
    }

    [Fact]
    public void TryReadPacket_BigEndianLength_DecodedCorrectly()
    {
        var reader = new SoupBinTcpPacketReader();
        var payload = new byte[260];
        payload[0] = 0x54;
        var buffer = new byte[2 + 1 + 260];
        buffer[0] = 0x01;
        buffer[1] = 0x05;
        buffer[2] = (byte)'S';
        payload.CopyTo(buffer, 3);

        var result = reader.TryReadPacket(buffer.AsMemory(), out var packet);

        Assert.True(result);
        Assert.Equal(260, packet.Payload.Length);
    }
}
