using System.Buffers;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Compares receive-buffer ownership strategies. The retained-buffer case models
/// a one-reader pipeline that keeps its 64 KiB buffer between batches.
/// </summary>
[ShortRunJob]
[MemoryDiagnoser]
public class BufferRentalPoolBench
{
    private const int BufferSize = 65536;
    private const int ViewsPerRead = 200;
    private byte[] _retained = null!;

    [GlobalSetup]
    public void Setup() => _retained = new byte[BufferSize];

    [Benchmark(Baseline = true)]
    public int NewArrayPerRead()
    {
        var buffer = new byte[BufferSize];
        return Touch(buffer);
    }

    [Benchmark]
    public int ArrayPoolRentReturnPerRead()
    {
        var buffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        try
        {
            return Touch(buffer);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    [Benchmark]
    public int RetainedArrayPerRead() => Touch(_retained);

    private static int Touch(byte[] buffer)
    {
        var total = 0;
        for (var i = 0; i < ViewsPerRead; i++)
        {
            var offset = i * 300;
            buffer[offset] = (byte)i;
            total += buffer[offset];
        }
        return total;
    }
}
