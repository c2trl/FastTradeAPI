using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Single-thread rent/return: Bag vs Queue vs Stack.
/// Matches BufferRental pattern: TryTake + Add/Push, always same-thread.
/// </summary>
[ShortRunJob]
[MemoryDiagnoser]
public class PoolCollectionBench
{
    private const int N = 1_000;

    private ConcurrentBag<object> _bag = null!;
    private ConcurrentQueue<object> _queue = null!;
    private ConcurrentStack<object> _stack = null!;
    private object[] _items = null!;

    [GlobalSetup]
    public void Setup()
    {
        _items = new object[N];
        for (int i = 0; i < N; i++) _items[i] = new object();
        _bag = new ConcurrentBag<object>(_items);
        _queue = new ConcurrentQueue<object>(_items);
        _stack = new ConcurrentStack<object>(_items);
    }

    [IterationSetup(Target = nameof(Bag))]
    public void ResetBag() => _bag = new ConcurrentBag<object>(_items);

    [IterationSetup(Target = nameof(Queue))]
    public void ResetQueue() => _queue = new ConcurrentQueue<object>(_items);

    [IterationSetup(Target = nameof(Stack))]
    public void ResetStack() => _stack = new ConcurrentStack<object>(_items);

    [Benchmark(Baseline = true)]
    public int Bag()
    {
        int count = 0;
        for (int i = 0; i < N; i++)
        {
            if (_bag.TryTake(out var item))
            {
                _bag.Add(item);
                count++;
            }
        }
        return count;
    }

    [Benchmark]
    public int Queue()
    {
        int count = 0;
        for (int i = 0; i < N; i++)
        {
            if (_queue.TryDequeue(out var item))
            {
                _queue.Enqueue(item);
                count++;
            }
        }
        return count;
    }

    [Benchmark]
    public int Stack()
    {
        int count = 0;
        for (int i = 0; i < N; i++)
        {
            if (_stack.TryPop(out var item))
            {
                _stack.Push(item);
                count++;
            }
        }
        return count;
    }
}
