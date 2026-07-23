using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Resolve strategy shootout for ITCH msg-type -> NATS subject, dispatch inlined into the loop
/// (no call overhead — measures the switch jump table vs the array load directly).
///
/// HitPercent sweeps the fraction of bytes that match a known type (the rest fall to default/null).
/// Tests whether the switch degrades vs the array as the hit ratio / target diversity changes:
/// more distinct hit targets taken => more indirect-branch mispredicts for the switch; the array
/// is branchless either way. Switch is the baseline.
/// </summary>
[MemoryDiagnoser]
public class ItchSubjectResolveBench
{
    private string?[] _table = null!;
    private byte[] _types = null!;

    private const string Stream = "itch-marketdata";
    private const int BatchSize = 1000;

    // 20 known ITCH type bytes -> max target diversity for the switch's jump table.
    private static readonly byte[] Known =
        "TRemMLkSOlbZiIfJgQhG"u8.ToArray();
    private const byte Miss = (byte)'X'; // always falls to default

    [Params(0, 30, 70, 100)]
    public int HitPercent;

    [GlobalSetup]
    public void Setup()
    {
        _table = new string?[256];
        foreach (var b in Known)
            _table[b] = Stream + "." + (char)b;

        _types = new byte[BatchSize];
        var rng = new Random(42);
        for (int i = 0; i < BatchSize; i++)
            _types[i] = rng.Next(100) < HitPercent
                ? Known[rng.Next(Known.Length)]
                : Miss;
    }

    [Benchmark(Baseline = true)]
    public int Switch_Batch1000()
    {
        int count = 0;
        var types = _types;
        for (int i = 0; i < BatchSize; i++)
            if (ResolveSwitch(types[i]) != null) count++;
        return count;
    }

    [Benchmark]
    public int Array_Batch1000()
    {
        int count = 0;
        var table = _table;
        var types = _types;
        for (int i = 0; i < BatchSize; i++)
            if (table[types[i]] != null) count++;
        return count;
    }

    // Small enough for the JIT to inline into the loop -> pure jump-table dispatch, no call.
    private static string? ResolveSwitch(byte msgType) => msgType switch
    {
        (byte)'T' => Stream + ".T",
        (byte)'R' => Stream + ".R",
        (byte)'e' => Stream + ".e",
        (byte)'m' => Stream + ".m",
        (byte)'M' => Stream + ".M",
        (byte)'L' => Stream + ".L",
        (byte)'k' => Stream + ".k",
        (byte)'S' => Stream + ".S",
        (byte)'O' => Stream + ".O",
        (byte)'l' => Stream + ".l",
        (byte)'b' => Stream + ".b",
        (byte)'Z' => Stream + ".Z",
        (byte)'i' => Stream + ".i",
        (byte)'I' => Stream + ".I",
        (byte)'f' => Stream + ".f",
        (byte)'J' => Stream + ".J",
        (byte)'g' => Stream + ".g",
        (byte)'Q' => Stream + ".Q",
        (byte)'h' => Stream + ".h",
        (byte)'G' => Stream + ".G",
        _ => null,
    };
}
