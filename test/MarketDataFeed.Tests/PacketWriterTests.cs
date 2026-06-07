using FastTrade.MarketDataFeed;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed.Tests;

public class PacketWriterTests
{
    [Test]
    public async Task WriteHeartbeat_WritesCorrectFrame()
    {
        byte[] buf = new byte[3];
        int written = PacketWriter.WriteHeartbeat(buf);

        await Assert.That(written).IsEqualTo(3);
        await Assert.That(buf[0]).IsEqualTo((byte)0x00);
        await Assert.That(buf[1]).IsEqualTo((byte)0x01);
        await Assert.That(buf[2]).IsEqualTo(PacketType.ClientHeartbeat);
    }

    [Test]
    public async Task WriteLogout_WritesCorrectFrame()
    {
        byte[] buf = new byte[3];
        int written = PacketWriter.WriteLogout(buf);

        await Assert.That(written).IsEqualTo(3);
        await Assert.That(buf[0]).IsEqualTo((byte)0x00);
        await Assert.That(buf[1]).IsEqualTo((byte)0x01);
        await Assert.That(buf[2]).IsEqualTo(PacketType.LogoutRequest);
    }

    [Test]
    public async Task WriteFrame_WritesWithPayload()
    {
        byte[] buf = new byte[10];
        byte[] payload = [0x41, 0x42, 0x43];

        int written = PacketWriter.WriteFrame(buf, PacketType.SequencedData, payload);

        int expectedLen = 1 + 3;
        await Assert.That(written).IsEqualTo(2 + expectedLen);

        await Assert.That(buf[0]).IsEqualTo((byte)0x00);
        await Assert.That(buf[1]).IsEqualTo((byte)0x04);
        await Assert.That(buf[2]).IsEqualTo(PacketType.SequencedData);
        await Assert.That(buf[3]).IsEqualTo((byte)0x41);
        await Assert.That(buf[4]).IsEqualTo((byte)0x42);
        await Assert.That(buf[5]).IsEqualTo((byte)0x43);
    }

    [Test]
    public async Task WriteFrame_WithEmptyPayload()
    {
        byte[] buf = new byte[3];
        int written = PacketWriter.WriteFrame(buf, PacketType.ClientHeartbeat, []);

        await Assert.That(written).IsEqualTo(3);
        await Assert.That(buf[0]).IsEqualTo((byte)0x00);
        await Assert.That(buf[1]).IsEqualTo((byte)0x01);
        await Assert.That(buf[2]).IsEqualTo(PacketType.ClientHeartbeat);
    }

    [Test]
    public async Task WriteFrame_BigEndianLength()
    {
        byte[] buf = new byte[2 + 1 + 255];
        byte[] payload = new byte[255];
        Array.Fill<byte>(payload, 0xFF);

        int written = PacketWriter.WriteFrame(buf, PacketType.SequencedData, payload);

        await Assert.That(written).IsEqualTo(2 + 1 + 255);
        await Assert.That(buf[0]).IsEqualTo((byte)0x01);
        await Assert.That(buf[1]).IsEqualTo((byte)0x00);
    }
}
