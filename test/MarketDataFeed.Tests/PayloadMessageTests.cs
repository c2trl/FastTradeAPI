using System.Buffers;
using FastTrade.MarketDataFeed.Publishing;

namespace FastTrade.MarketDataFeed.Tests;

public class PayloadMessageTests
{
    [Test]
    public async Task Create_AllocatesAndCopiesPayload()
    {
        byte[] payload = [0x01, 0x02, 0x03, 0x04];
        var msg = PayloadMessage.Create((byte)'T', payload);

        await Assert.That(msg.Length).IsEqualTo(4);
        await Assert.That(msg.MessageType).IsEqualTo((byte)'T');
        await Assert.That(msg.Payload.ToArray()).IsEquivalentTo(payload);

        msg.ReleaseSlice();
    }

    [Test]
    public async Task Create_PayloadIsIndependentOfSource()
    {
        byte[] payload = [0x01, 0x02];
        var msg = PayloadMessage.Create((byte)'R', payload);

        // Modify original — should not affect message
        payload[0] = 0xFF;

        await Assert.That(msg.Payload[0]).IsEqualTo((byte)0x01);

        msg.ReleaseSlice();
    }

    [Test]
    public async Task Wrap_ZeroCopyReferencesSharedBuffer()
    {
        var buf = new SharedBuffer(128);
        buf.Memory.Span[5] = 0xAB;
        buf.Memory.Span[6] = 0xCD;

        var slice = buf.Slice(5, 2);
        var msg = PayloadMessage.Wrap((byte)'T', slice);

        await Assert.That(msg.Length).IsEqualTo(2);
        await Assert.That(msg.MessageType).IsEqualTo((byte)'T');
        await Assert.That(msg.Payload[0]).IsEqualTo((byte)0xAB);
        await Assert.That(msg.Payload[1]).IsEqualTo((byte)0xCD);

        msg.ReleaseSlice();
        buf.Release();
    }

    [Test]
    public async Task Wrap_PayloadMatchesSliceSpan()
    {
        var buf = new SharedBuffer(64);
        buf.Memory.Span[10] = 0x42;

        var slice = buf.Slice(10, 1);
        var msg = PayloadMessage.Wrap((byte)'S', slice);

        await Assert.That(msg.Payload.Length).IsEqualTo(1);
        await Assert.That(msg.Payload[0]).IsEqualTo((byte)0x42);

        msg.ReleaseSlice();
        buf.Release();
    }

    [Test]
    public async Task Wrap_PayloadMemory_ValidForRead()
    {
        var buf = new SharedBuffer(64);
        buf.Memory.Span[0] = 0x01;
        buf.Memory.Span[1] = 0x02;

        var slice = buf.Slice(0, 2);
        var msg = PayloadMessage.Wrap((byte)'T', slice);

        var memory = msg.PayloadMemory;
        await Assert.That(memory.Length).IsEqualTo(2);
        await Assert.That(memory.Span[1]).IsEqualTo((byte)0x02);

        msg.ReleaseSlice();
        buf.Release();
    }

    [Test]
    public async Task ReleaseSlice_OnCreateMessage_DoesNotThrow()
    {
        var msg = PayloadMessage.Create((byte)'T', [0x01]);
        msg.ReleaseSlice(); // no-op for Create path
    }

    [Test]
    public async Task ReleaseSlice_OnWrapMessage_ReleasesSlice()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(0, 1);
        var msg = PayloadMessage.Wrap((byte)'T', slice);

        // This should decrement the buffer's ref count
        msg.ReleaseSlice();
        buf.Release();
    }

    [Test]
    public async Task Create_WithEmptyPayload()
    {
        var msg = PayloadMessage.Create((byte)'T', []);
        await Assert.That(msg.Length).IsEqualTo(0);
        await Assert.That(msg.Payload.Length).IsEqualTo(0);
        msg.ReleaseSlice();
    }

    [Test]
    public async Task Wrap_WithZeroLengthSlice()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(0, 0);
        var msg = PayloadMessage.Wrap((byte)'T', slice);
        await Assert.That(msg.Length).IsEqualTo(0);
        msg.ReleaseSlice();
        buf.Release();
    }
}
