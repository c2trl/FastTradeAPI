using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

/// <summary>
/// Tests for the single-ownership BufferRental pattern.
/// No refcounting — producer handoffs via sink TryWrite, final consumer calls Return().
/// </summary>
public sealed class BufferRentalTests
{
    [Fact]
    public void Return_KeepsBufferWithPooledRental()
    {
        var rental = new BufferRental();
        var buffer = rental._buffer;

        rental.Return();

        rental._buffer.Should().BeSameAs(buffer);
        rental.ViewCount.Should().Be(0);
    }

    [Fact]
    public void Return_IsIdempotent()
    {
        var rental = new BufferRental();
        var buffer = rental._buffer;

        rental.Return();
        rental.Return();

        rental._buffer.Should().BeSameAs(buffer);
    }

    [Fact]
    public void AppendView_StoresView()
    {
        var rental = new BufferRental();
        rental.AppendView(10, 20);
        rental.ViewCount.Should().Be(1);
        rental.Views[0].Should().Be(new PacketView(10, 20));
    }

    [Fact]
    public void AppendView_MultipleViews()
    {
        var rental = new BufferRental();
        rental.AppendView(0, 10);
        rental.AppendView(10, 20);
        rental.AppendView(30, 5);

        rental.ViewCount.Should().Be(3);
        rental.Views[0].Should().Be(new PacketView(0, 10));
        rental.Views[1].Should().Be(new PacketView(10, 20));
        rental.Views[2].Should().Be(new PacketView(30, 5));
    }

    [Fact]
    public void Ctor_BufferSizeOver64K_Throws()
    {
        var act = () => new BufferRental(65537);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void AppendView_OffsetBeyondUshort_Throws()
    {
        // Internal ctor bypasses the 64KB ctor limit — AppendView must reject
        // offsets/lengths that would truncate in PacketView's ushort fields.
        var rental = new BufferRental(new byte[131072]);
        var act = () => rental.AppendView(70000, 10);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void AppendView_LengthBeyondUshort_Throws()
    {
        var rental = new BufferRental(new byte[131072]);
        var act = () => rental.AppendView(0, 70000);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void AppendView_AtUshortBoundary_Succeeds()
    {
        var rental = new BufferRental();
        rental.AppendView(ushort.MaxValue, ushort.MaxValue);
        rental.Views[0].Should().Be(new PacketView(ushort.MaxValue, ushort.MaxValue));
    }

    [Fact]
    public void Seal_NoViews_DoesNotThrow()
    {
        var rental = new BufferRental();
        rental.Seal();
        rental.ViewCount.Should().Be(0);
    }

    [Fact]
    public void GetViewPayload_ReturnsCorrectMemory()
    {
        var rental = new BufferRental();
        rental._buffer.AsSpan(0, 100).Fill(0xAB);
        rental._buffer.AsSpan(0, 10).Fill(0xCD);

        rental.AppendView(0, 10);
        var payload = rental.GetViewPayload(0);

        payload.Length.Should().Be(10);
        payload.Span[0].Should().Be(0xCD);
    }

    [Fact]
    public void GetViewPayload_SecondView_ReturnsCorrectSlice()
    {
        var rental = new BufferRental();
        rental._buffer.AsSpan(0, 100).Fill(0xAA);
        rental._buffer.AsSpan(20, 5).Fill(0xBB);

        rental.AppendView(0, 10);
        rental.AppendView(20, 5);

        var second = rental.GetViewPayload(1);
        second.Length.Should().Be(5);
        second.Span[0].Should().Be(0xBB);
    }

    [Fact]
    public void Return_ResetsViews()
    {
        var rental = new BufferRental();
        rental.AppendView(0, 10);

        rental.Return();

        rental.ViewCount.Should().Be(0);
    }

    [Fact]
    public void CopyLeftover_CopiesDataAndSetsLength()
    {
        var rental = new BufferRental();
        byte[] data = [0x10, 0x20, 0x30, 0x40];
        rental.CopyLeftover(data);

        rental.Length.Should().Be(4);
        rental._buffer.AsSpan(0, 4).ToArray().Should().BeEquivalentTo(data);
    }

    [Fact]
    public void Return_ResetsLength()
    {
        var rental = new BufferRental();
        rental.Length = 3;

        rental.Return();

        rental.Length.Should().Be(0);
    }

    [Fact]
    public void RemainMemory_ReturnsRemainingAfterLength()
    {
        var rental = new BufferRental();
        rental._buffer.AsSpan(0, 50).Fill(0xAA);
        rental.Length = 10;

        var remaining = rental.RemainMemory;
        remaining.Length.Should().Be(rental._buffer!.Length - 10);
        remaining.Span[0].Should().Be(0xAA);
    }

    [Fact]
    public void ReadOnlyMemory_ReturnsFullDataUpToLength()
    {
        var rental = new BufferRental();
        rental._buffer.AsSpan(0, 25).Fill(0xBB);
        rental.Length = 25;

        var view = rental.ReadOnlyMemory;
        view.Length.Should().Be(25);
        view.Span[0].Should().Be(0xBB);
    }

    [Fact]
    public void ViewArray_GrowsOnOverflow()
    {
        // Must exceed the initial Rent(512) capacity to exercise the grow path.
        var rental = new BufferRental();
        for (int i = 0; i < 600; i++)
            rental.AppendView(i, 1);

        rental.ViewCount.Should().Be(600);
        rental.Views[0].Should().Be(new PacketView(0, 1));
        rental.Views[599].Should().Be(new PacketView(599, 1));
    }

    [Fact]
    public void FullProducerConsumerFlow()
    {
        var rental = new BufferRental();

        // Simulate: fill + parse + append views
        rental._buffer.AsSpan(0, 50).Fill(0x42);
        rental.Length = 50;
        rental.AppendView(0, 20);
        rental.AppendView(20, 30);

        // Producer: seal + handoff
        rental.Seal();
        // (channel write — not tested here, just ownership handoff)

        // Consumer: read views
        rental.ViewCount.Should().Be(2);

        var v0 = rental.GetViewPayload(0);
        v0.Length.Should().Be(20);
        v0.Span[0].Should().Be(0x42);

        var v1 = rental.GetViewPayload(1);
        v1.Length.Should().Be(30);

        // Consumer: return to pool
        rental.Return();
        rental.ViewCount.Should().Be(0);
    }
}
