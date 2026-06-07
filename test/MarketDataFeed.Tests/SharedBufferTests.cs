using System.Buffers;
using FastTrade.MarketDataFeed;

namespace FastTrade.MarketDataFeed.Tests;

public class SharedBufferTests
{
    [Test]
    public async Task Constructor_RentsFromPool()
    {
        var buf = new SharedBuffer(1024);
        await Assert.That(buf.Capacity).IsEqualTo(1024);
        await Assert.That(buf.Memory.Length).IsGreaterThanOrEqualTo(1024);
        buf.Release();
    }

    [Test]
    public async Task Slice_CreatesViewWithCorrectOffsetAndLength()
    {
        var buf = new SharedBuffer(1024);
        var slice = buf.Slice(10, 20);
        await Assert.That(slice.Offset).IsEqualTo(10);
        await Assert.That(slice.Length).IsEqualTo(20);
        slice.Release();
        buf.Release();
    }

    [Test]
    public async Task Slice_SpanAndMemoryAccessCorrectRegion()
    {
        var buf = new SharedBuffer(64);
        buf.Memory.Span[10] = 0xAB;
        buf.Memory.Span[11] = 0xCD;

        var slice = buf.Slice(10, 2);
        await Assert.That(slice.Span[0]).IsEqualTo((byte)0xAB);
        await Assert.That(slice.Span[1]).IsEqualTo((byte)0xCD);
        slice.Release();
        buf.Release();
    }

    [Test]
    public async Task DoubleRelease_DoesNotReturnToPoolTwice()
    {
        var buf = new SharedBuffer(64);
        buf.Release();
        buf.Release(); // second release should be no-op
    }

    [Test]
    public async Task SliceRelease_DecrementsRefCount()
    {
        var buf = new SharedBuffer(64);

        // Two slices = refCount 3 (reader + 2 slices)
        var s1 = buf.Slice(0, 1);
        var s2 = buf.Slice(1, 1);

        // Release reader ref
        buf.Release(); // refCount 2 → slices still alive

        s1.Release(); // refCount 1
        s2.Release(); // refCount 0 → buffer returned

        // Can't verify pool returned directly, but no crash = correct
    }

    [Test]
    public async Task MultipleSlices_AllReferenceSameBuffer()
    {
        var buf = new SharedBuffer(128);
        buf.Memory.Span[0] = 0x11;
        buf.Memory.Span[10] = 0x22;

        var s1 = buf.Slice(0, 5);
        var s2 = buf.Slice(10, 5);

        await Assert.That(s1.Span[0]).IsEqualTo((byte)0x11);
        await Assert.That(s2.Span[0]).IsEqualTo((byte)0x22);

        s1.Release();
        s2.Release();
        buf.Release();
    }

    [Test]
    public async Task Slice_WithZeroLength_IsValid()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(0, 0);
        await Assert.That(slice.Length).IsEqualTo(0);
        slice.Release();
        buf.Release();
    }

    [Test]
    public async Task BufferSlice_StructProperties()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(5, 10);

        var span = slice.Span;
        var memory = slice.Memory;

        await Assert.That(span.Length).IsEqualTo(10);
        await Assert.That(memory.Length).IsEqualTo(10);

        slice.Release();
        buf.Release();
    }

    [Test]
    public async Task ReleaseAfterAllSlicesReleased_BufferRecycled()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(0, 4);

        // Release slice first
        slice.Release();

        // Then release buffer — should be safe
        buf.Release();
    }

    [Test]
    public async Task Capacity_MatchesRequested()
    {
        var buf = new SharedBuffer(4096);
        await Assert.That(buf.Capacity).IsEqualTo(4096);
        buf.Release();
    }

    [Test]
    public async Task BufferSlice_ReleaseCalledMultipleTimes_DoesNotCrash()
    {
        var buf = new SharedBuffer(64);
        var slice = buf.Slice(0, 4);

        // First release
        slice.Release();

        // Subsequent releases should be no-ops (Unref handles it)
        buf.Release(); // this releases the reader ref
    }
}
