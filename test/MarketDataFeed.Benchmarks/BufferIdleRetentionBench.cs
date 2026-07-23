using System.Buffers;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Measures memory retained after a peak burst of 64 KiB rentals goes idle.
/// Returned buffers remain eligible for ArrayPool trimming; kept buffers remain rooted by this pool.
/// </summary>
[ShortRunJob]
public class BufferIdleRetentionBench
{
    private const int BufferSize = 65536;
    private Rental[]? _idle;

    [Params(100, 1_000)]
    public int PeakRentals { get; set; }

    [Benchmark(Baseline = true)]
    public long KeepBufferAfterIdle() => Burst(returnBuffer: false);

    [Benchmark]
    public long ReturnBufferAfterIdle() => Burst(returnBuffer: true);

    private long Burst(bool returnBuffer)
    {
        var rentals = new Rental[PeakRentals];
        for (var i = 0; i < rentals.Length; i++)
            rentals[i] = new Rental();

        foreach (var rental in rentals)
            rental.Return(returnBuffer ? ReturnAction.ReturnToArrayPool : ReturnAction.Keep);

        _idle = rentals;
        return GC.GetTotalMemory(forceFullCollection: true);
    }

    public static void ReportIdleRetention(string mode, int peakRentals)
    {
        var action = mode switch
        {
            "keep" => ReturnAction.Keep,
            "return" => ReturnAction.ReturnToArrayPool,
            "drop" => ReturnAction.Drop,
            _ => throw new ArgumentException("Mode must be 'keep', 'return', or 'drop'.", nameof(mode))
        };

        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var before = GC.GetTotalMemory(forceFullCollection: true);

        var rentals = new Rental[peakRentals];
        for (var i = 0; i < rentals.Length; i++)
            rentals[i] = new Rental();
        foreach (var rental in rentals)
            rental.Return(action);

        var after = GC.GetTotalMemory(forceFullCollection: true);
        Console.WriteLine($"{mode}: {peakRentals:N0} idle rentals retain {(after - before):N0} bytes");
        GC.KeepAlive(rentals);
    }

    private enum ReturnAction { Keep, ReturnToArrayPool, Drop }

    private sealed class Rental
    {
        private byte[]? _buffer = ArrayPool<byte>.Shared.Rent(BufferSize);

        public void Return(ReturnAction action)
        {
            if (action is ReturnAction.Keep) return;

            var buffer = Interlocked.Exchange(ref _buffer, null);
            if (action is ReturnAction.ReturnToArrayPool && buffer is not null)
                ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
