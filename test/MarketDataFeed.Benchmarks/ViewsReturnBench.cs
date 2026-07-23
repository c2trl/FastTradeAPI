using System.Buffers;
using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Benchmark: return _views to ArrayPool on Return() vs keep attached to pooled rental.
/// Simulates BufferRental's rent/return cycle.
/// </summary>
[ShortRunJob]
[MemoryDiagnoser]
public class ViewsReturnBench
{
    private const int Iterations = 1_000;

    [Benchmark(Baseline = true)]
    public int KeepViews()
    {
        int total = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var rental = BufferRental.Rent(65536);
            rental.AppendView(0, 10);
            rental.AppendView(10, 20);
            rental.Seal();
            total += rental.ViewCount;
            rental.Return();
        }
        return total;
    }

    [Benchmark]
    public int ReturnViews()
    {
        int total = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var rental = BufferRentalWithViewsReturn.Rent(65536);
            rental.AppendView(0, 10);
            rental.AppendView(10, 20);
            rental.Seal();
            total += rental.ViewCount;
            rental.Return();
        }
        return total;
    }
}

/// <summary>Copy of BufferRental that returns _views to ArrayPool on Return().</summary>
internal sealed class BufferRentalWithViewsReturn
{
    private static readonly ConcurrentQueue<BufferRentalWithViewsReturn> Pool = new();

    internal byte[]? Buffer;
    private PacketView[] _views;
    private int _viewCount;
    private bool _sealed;
    private int _returned;
    public int Length;

    public uint FirstSeq;
    public int SequencedViews = -1;

    public Memory<byte> RemainMemory => Buffer!.AsMemory(Length);
    public ReadOnlyMemory<byte> ReadOnlyMemory => Buffer!.AsMemory(0, Length);
    public int ViewCount => _viewCount;
    public ReadOnlySpan<PacketView> Views => _views.AsSpan(0, _viewCount);

    public BufferRentalWithViewsReturn(int bufferSize = 65536)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        _views = ArrayPool<PacketView>.Shared.Rent(512);
    }

    internal static BufferRentalWithViewsReturn Rent(int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        if (!Pool.TryDequeue(out var rental))
            return new BufferRentalWithViewsReturn(bufferSize);

        rental._returned = 0;
        if (rental.Buffer is null || rental.Buffer.Length < bufferSize)
        {
            if (rental.Buffer is not null)
                ArrayPool<byte>.Shared.Return(rental.Buffer);
            rental.Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        }

        if (rental._views is null)
            rental._views = ArrayPool<PacketView>.Shared.Rent(512);

        rental.Length = 0;
        rental.FirstSeq = 0;
        rental.SequencedViews = -1;
        rental._viewCount = 0;
        rental._sealed = false;
        return rental;
    }

    public void Seal() { _sealed = true; }

    public void AppendView(int offset, int length)
    {
        if ((uint)(offset | length) > ushort.MaxValue)
            throw new ArgumentOutOfRangeException();

        var views = _views;
        var count = _viewCount;
        if ((uint)count < (uint)views.Length)
        {
            views[count] = new PacketView((ushort)offset, (ushort)length);
            _viewCount = count + 1;
            return;
        }
        var larger = ArrayPool<PacketView>.Shared.Rent(views.Length * 2);
        views.AsSpan(0, _viewCount).CopyTo(larger);
        ArrayPool<PacketView>.Shared.Return(views);
        _views = larger;
        _views[_viewCount++] = new PacketView((ushort)offset, (ushort)length);
    }

    public void Return()
    {
        if (Interlocked.Exchange(ref _returned, 1) != 0) return;

        var b = Interlocked.Exchange(ref Buffer, null);
        if (b is null) return;

        ArrayPool<byte>.Shared.Return(b);
        ArrayPool<PacketView>.Shared.Return(_views);
        _views = null!;
        Length = 0;
        FirstSeq = 0;
        SequencedViews = -1;
        _viewCount = 0;
        _sealed = false;
        Pool.Enqueue(this);
    }
}
