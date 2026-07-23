using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class ItchSubjectSwitch
{
    private ItchSubjects _subjects = null!;
    private byte[] _types = null!;

    private const int BatchSize = 1000;

    [GlobalSetup]
    public void Setup()
    {
        _subjects = new ItchSubjects("itch-marketdata");
        _types = new byte[BatchSize];
        var rng = new Random(42);
        var opts = new[] { (byte)'S', (byte)'R', (byte)'H', (byte)'X', (byte)'Y' };
        for (int i = 0; i < BatchSize; i++)
            _types[i] = opts[rng.Next(opts.Length)];
    }

    [Benchmark]
    public int ResolveSubject_Batch1000()
    {
        int count = 0;
        for (int i = 0; i < BatchSize; i++)
        {
            var s = _subjects.Resolve(_types[i]);
            if (s != null) count++;
        }
        return count;
    }
}
