using System.Buffers;
using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Benchmark: return Buffer to ArrayPool on Return() vs keep attached to pooled rental.
/// </summary>
[ShortRunJob]
[MemoryDiagnoser]
public class BufferReturnBench
{
    private const int Iterations = 1_000;

    [Benchmark(Baseline = true)]
    public int KeepBuffer()
    {
        int total = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var rental = KeepPool.Rent(65536);
            rental.AppendView(0, 10);
            rental.Seal();
            total += rental.Length;
            rental.Return();
        }
        return total;
    }

    [Benchmark]
    public int ReturnBuffer()
    {
        int total = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var rental = ReturnPool.Rent(65536);
            rental.AppendView(0, 10);
            rental.Seal();
            total += rental.Length;
            rental.Return();
        }
        return total;
    }
}

/// <summary>Pool that keeps Buffer attached to rental on Return().</summary>
internal sealed class KeepPool
{
    private static readonly ConcurrentQueue<KeepPool> Pool = new();

    internal byte[]? Buffer;
    private PacketView[] _views;
    private int _viewCount;
    private int _returned;
    public int Length;

    public KeepPool(int bufferSize = 65536)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        _views = ArrayPool<PacketView>.Shared.Rent(512);
    }

    internal static KeepPool Rent(int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        if (!Pool.TryDequeue(out var rental))
            return new KeepPool(bufferSize);

        rental._returned = 0;
        rental.Length = 0;
        rental._viewCount = 0;
        return rental;
    }

    public void Seal() { }
    public void AppendView(int offset, int length) => _viewCount++;

    public void Return()
    {
        if (Interlocked.Exchange(ref _returned, 1) != 0) return;
        Length = 0;
        _viewCount = 0;
        Pool.Enqueue(this);
    }
}

/// <summary>Pool that returns Buffer to ArrayPool on Return().</summary>
internal sealed class ReturnPool
{
    private static readonly ConcurrentQueue<ReturnPool> Pool = new();

    internal byte[]? Buffer;
    private PacketView[] _views;
    private int _viewCount;
    private int _returned;
    public int Length;

    public ReturnPool(int bufferSize = 65536)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        _views = ArrayPool<PacketView>.Shared.Rent(512);
    }

    internal static ReturnPool Rent(int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        if (!Pool.TryDequeue(out var rental))
            return new ReturnPool(bufferSize);

        rental._returned = 0;
        if (rental.Buffer is null || rental.Buffer.Length < bufferSize)
        {
            if (rental.Buffer is not null)
                ArrayPool<byte>.Shared.Return(rental.Buffer);
            rental.Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        }
        rental.Length = 0;
        rental._viewCount = 0;
        return rental;
    }

    public void Seal() { }
    public void AppendView(int offset, int length) => _viewCount++;

    public void Return()
    {
        if (Interlocked.Exchange(ref _returned, 1) != 0) return;

        var b = Interlocked.Exchange(ref Buffer, null);
        if (b is not null)
            ArrayPool<byte>.Shared.Return(b);
        Length = 0;
        _viewCount = 0;
        Pool.Enqueue(this);
    }
}
