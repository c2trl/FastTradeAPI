using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Compare ValueTask consumption patterns matching PublishConcurrentAsync usage.
///
/// Two strategies:
///   1. Simple await    — always await the ValueTask (~78ns, ~104B alloc)
///   2. Optimized       — IsCompleted check, .Result when sync, await when async
///
/// Simulates NATS PublishConcurrentAsync by returning a ValueTask{T}
/// backed by a ManualResetValueTaskSourceCore{T} (true IValueTaskSource pool behavior).
///
/// Sync ratio: % of calls that complete synchronously (0, 25, 50, 75, 100).
/// Default 50% to match real-world burst pattern.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkDotNet.Configs.BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class ValueTaskAwaitPatternBench
{
    // ─── Params ────────────────────────────────────────────────────

    [Params(0, 25, 50, 75, 100)]
    public int SyncRatio { get; set; }

    private const int Iterations = 1_000_000;

    // ─── IValueTaskSource simulation ───────────────────────────────

    private sealed class PooledFutureSource : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;

        public void SetResult(int value) => _core.SetResult(value);
        public void Reset() => _core.Reset();
        public int GetResult(short token) => _core.GetResult(token);
        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);
        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
            => _core.OnCompleted(continuation, state, token, flags);
        public short Version => _core.Version;
    }

    private readonly PooledFutureSource _futureSource = new();

    // ─── Generators ────────────────────────────────────────────────

    /// <summary>Returns ValueTask that completes synchronously when called.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask<int> SyncCompletion(int val)
    {
        _futureSource.Reset();
        _futureSource.SetResult(val);
        return new ValueTask<int>(_futureSource, _futureSource.Version);
    }

    /// <summary>Returns ValueTask that completes asynchronously on ThreadPool.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private async ValueTask<int> AsyncCompletion(int val)
    {
        await Task.Yield();
        return val;
    }

    /// <summary>Factory: chooses sync or async based on SyncRatio pattern.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask<int> GetFuture(int val)
    {
        // Use deterministic pattern based on val to avoid RNG in hot path
        return val % 100 < SyncRatio
            ? SyncCompletion(val)
            : AsyncCompletion(val);
    }

    [GlobalSetup]
    public void Setup() { }

    [IterationSetup]
    public void IterationSetup() { }

    // ─── Simple await — always await ValueTask ─────────────────────

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("AwaitPattern")]
    public async Task<int> SimpleAwait()
    {
        var sum = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var result = await GetFuture(i).ConfigureAwait(false);
            sum += result;
        }
        return sum;
    }

    // ─── Optimized — IsCompleted check, .Result only when sync ─────

    [Benchmark]
    [BenchmarkCategory("AwaitPattern")]
    public async Task<int> OptimizedIsCompletedCheck()
    {
        var sum = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var future = GetFuture(i);
            int result;
            if (future.IsCompleted)
            {
                result = future.Result;  // sync path — no state machine alloc
            }
            else
            {
                result = await future.ConfigureAwait(false);  // async path
            }
            sum += result;
        }
        return sum;
    }

     //─── Simulate real pipeline with subject resolve +channel write ─

    /// <summary>Minimal channel that accepts int results(simulates futures channel).</summary>
    private sealed class SimChannel
    {
        private int _val;
        public bool TryWrite(int v) { _val = v; return true; }
    }

    private readonly SimChannel _chan = new();

    [Benchmark]
    [BenchmarkCategory("Pipeline")]
    public async Task<int> Pipeline_SimpleAwait()
    {
        var sum = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var result = await GetFuture(i).ConfigureAwait(false);
            _chan.TryWrite(result);
            sum += result;
        }
        return sum;
    }

    [Benchmark]
    [BenchmarkCategory("Pipeline")]
    public async Task<int> Pipeline_Optimized()
    {
        var sum = 0;
        for (int i = 0; i < Iterations; i++)
        {
            var future = GetFuture(i);
            int result;
            if (future.IsCompleted)
            {
                result = future.Result;
            }
            else
            {
                result = await future.ConfigureAwait(false);
            }
            _chan.TryWrite(result);
            sum += result;
        }
        return sum;
    }
}
