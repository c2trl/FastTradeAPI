using System.Buffers;
using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

/// <summary>
/// Tests for pure Interlocked BufferRental pattern via public API only.
/// No direct access to internal RefCount.
/// </summary>
public sealed class BufferRentalTests
{
    [Fact]
    public void Return_ReturnsBufferToPool()
    {
        var rental = new BufferRental();
        rental.Return();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void Return_IsIdempotentViaInterlockedExchange()
    {
        var rental = new BufferRental();
        rental.Return();
        rental.Return();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void ProducerDispose_DoesNotReturn_WhenSlicesStillOutstanding()
    {
        var rental = new BufferRental();

        // 2 slices via constructor → RefCount = 1 + 1 + 1 = 3
        var s1 = new PacketSlice(rental, rental.Buffer.AsMemory(0, 10));
        var s2 = new PacketSlice(rental, rental.Buffer.AsMemory(10, 10));

        // Producer drops ref: 3 → 2 (>0, no return)
        rental.Dispose();
        rental.Buffer.Should().NotBeNull();
    }

    [Fact]
    public void LastSliceDispose_ReturnsBuffer_AfterProducerDroppedRef()
    {
        var rental = new BufferRental();

        // 1 slice via constructor → RefCount = 2
        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(10, 50));

        // Producer drops ref → 1 (still >0)
        rental.Dispose();
        rental.Buffer.Should().NotBeNull();

        // Consumer disposes → 0 → buffer returned
        slice.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void LastSliceDispose_ReturnsBuffer_BeforeProducerDropsRef()
    {
        var rental = new BufferRental();

        // 1 slice via constructor → RefCount = 2
        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(10, 50));

        // Consumer disposes first → 2 → 1 (>0, no return)
        slice.Dispose();
        rental.Buffer.Should().NotBeNull();

        // Producer drops ref → 1 → 0 → buffer returned
        rental.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void BothRaceOnLastRef_InterlockedExchangeGuards()
    {
        var rental = new BufferRental();

        // 1 slice via constructor → RefCount = 2
        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(10, 50));

        // Both race: dispose decrements 2→1, producer decrements 1→0 → Return
        slice.Dispose();
        rental.Dispose(); // Interlocked.Exchange sees null → no-op

        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void Dispose_DoesNotReturn_WhenOtherSlicesAlive()
    {
        var rental = new BufferRental();

        // 2 slices via constructor → RefCount = 3
        var slice1 = new PacketSlice(rental, rental.Buffer.AsMemory(0, 100));
        var slice2 = new PacketSlice(rental, rental.Buffer.AsMemory(100, 100));

        // Producer drops ref → 2
        rental.Dispose();

        // Dispose slice1 → 1 (still >0)
        slice1.Dispose();
        rental.Buffer.Should().NotBeNull();

        // Dispose last slice → 0 → buffer returned
        slice2.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void PacketSlice_Payload_ReturnsCorrectView()
    {
        byte[] expected = [0x00, 0x00, 0x00, 0xAA, 0xBB, 0xCC, 0x00];
        var rental = new BufferRental();
        expected.CopyTo(rental.Buffer.AsSpan(0, 7));

        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(3, 3));

        var payload = slice.Payload;
        payload.ToArray().Should().BeEquivalentTo(new byte[] { 0xAA, 0xBB, 0xCC });
    }

    [Fact]
    public void PacketSlice_Payload_Works_AfterBufferReturned()
    {
        var rental = new BufferRental();

        rental.Buffer.AsSpan(0, 50).Fill(0xAB);
        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(0, 50));

        rental.Return();

        // Payload stores its own ref to the array — still accessible
        slice.Payload.ToArray().Should().AllBeEquivalentTo(0xAB);
    }
    [Fact]
    public void Dispose_BufferRentalTwice_IsIdempotent()
    {
        var rental = new BufferRental();
        rental.Dispose();
        rental.Buffer.Should().BeNull();
        // Second dispose: refCount 0→-1, Return sees null Buffer → no-op
        rental.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void PacketSlice_DisposedTwice_IsSafe()
    {
        var rental = new BufferRental();
        var slice = new PacketSlice(rental, rental.Buffer.AsMemory(0, 10));
        rental.Dispose(); // refCount 2→1
        slice.Dispose();  // refCount 1→0 → Return
        rental.Buffer.Should().BeNull();
        // Second dispose: refCount 0→-1, Return sees null → no-op
        slice.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void PacketSlice_NeverDisposed_KeepsBufferAlive()
    {
        var rental = new BufferRental();
        var unused = new PacketSlice(rental, rental.Buffer.AsMemory(0, 10));
        // Producer drops ref: refCount 2→1 (>0, no return)
        rental.Dispose();
        rental.Buffer.Should().NotBeNull("slice still holds a ref");
        // unused goes out of scope without Dispose — leak simulation
    }

    [Fact]
    public void PacketSlice_ZeroLengthPayload_RefCountManaged()
    {
        var rental = new BufferRental();
        var slice = new PacketSlice(rental, Memory<byte>.Empty);
        rental.Dispose(); // refCount 2→1
        slice.Dispose();  // refCount 1→0 → Return
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public void RemainMemory_ReturnsRemainingAfterLength()
    {
        var rental = new BufferRental();
        // Fill buffer with known data
        rental.Buffer!.AsSpan(0, 50).Fill(0xAA);
        rental.Length = 10;

        var remaining = rental.RemainMemory;
        remaining.Length.Should().Be(rental.Buffer!.Length - 10);
        remaining.Span[0].Should().Be(0xAA, "starts at offset Length=10");
    }

    [Fact]
    public void ReadOnlyMemory_ReturnsFullDataUpToLength()
    {
        var rental = new BufferRental();
        // Write data and set Length
        rental.Buffer!.AsSpan(0, 25).Fill(0xBB);
        rental.Length = 25;

        var view = rental.ReadOnlyMemory;
        view.Length.Should().Be(25);
        view.Span[0].Should().Be(0xBB);
    }

    [Fact]
    public void CopyLeftover_CopiesDataAndSetsLength()
    {
        var rental = new BufferRental();
        byte[] data = [0x10, 0x20, 0x30, 0x40];
        rental.CopyLeftover(data);

        rental.Length.Should().Be(4);
        rental.Buffer!.AsSpan(0, 4).ToArray().Should().BeEquivalentTo(data);
    }

    [Fact]
    public void CopyLeftover_AfterReturn_NoOp()
    {
        var rental = new BufferRental();
        rental.Return();
        // Buffer is null — CopyLeftover should be a no-op, not crash
        rental.CopyLeftover(stackalloc byte[] { 1, 2, 3 });
        rental.Length.Should().Be(0);
    }
    [Fact]
    public void AddRef_AfterReturn_StillIncrementsCount()
    {
        var rental = new BufferRental();
        rental.Return();     // refCount 1→0, Buffer nulled
        rental.AddRef();     // refCount 0→1 (but Buffer is null)
        rental.Dispose();    // refCount 1→0, Buffer already null → no-op
        rental.Buffer.Should().BeNull();
    }
}
