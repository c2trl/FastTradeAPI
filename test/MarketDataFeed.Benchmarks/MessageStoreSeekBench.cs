using BenchmarkDotNet.Attributes;
using MarketDataFeed.FanOut;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class MessageStoreSeekBench
{
    private const int MessageCount = 10_000_000;
    private const int PayloadSize = 50;

    private MessageStore _store = null!;
    private uint _seekSeq;

    [GlobalSetup]
    public void Setup()
    {
        _store = new MessageStore();
        var payload = new byte[PayloadSize];
        for (uint i = 1; i <= MessageCount; i++)
            _store.Append(i, payload);

        _seekSeq = MessageCount - 100; // near the tail — the case linear scan loses badly on
    }

    [Benchmark]
    public object CreateCursorNearTail() => _store.CreateCursor(_seekSeq, null);
}
