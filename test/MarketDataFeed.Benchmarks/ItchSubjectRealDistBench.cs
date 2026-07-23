using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Real SET-CONNECT traffic skew: .b 50%, .i 20%, .I 20%, other 10%.
/// Tests the "reorder cases by frequency" idea against the branchless array:
///   Switch:  C# switch -> jump table (case order is irrelevant; O(1) index).
///   IfChain: hand if-else ordered by frequency (b, i, I first), cold tail -> array.
///   Array:   single load from string?[256].
/// Switch is baseline.
/// </summary>
[MemoryDiagnoser]
public class ItchSubjectRealDistBench
{
    private const string Stream = "itch-marketdata";
    private const int BatchSize = 1000;

    private static readonly string B = Stream + ".b";   // 50%
    private static readonly string I = Stream + ".i";   // 20%
    private static readonly string Ic = Stream + ".I";  // 20%

    private string?[] _table = null!;
    private byte[] _types = null!;

    [GlobalSetup]
    public void Setup()
    {
        _table = new string?[256];
        foreach (var b in "TRemMLkSOlbZiIfJgQhG"u8)
            _table[b] = Stream + "." + (char)b;

        // Cold 10% spread over the remaining known types.
        var cold = "TRemMLkSOlZfJgQhG"u8.ToArray();
        _types = new byte[BatchSize];
        var rng = new Random(42);
        for (int i = 0; i < BatchSize; i++)
        {
            var r = rng.Next(100);
            _types[i] = r < 50 ? (byte)'b'
                      : r < 70 ? (byte)'i'
                      : r < 90 ? (byte)'I'
                      : cold[rng.Next(cold.Length)];
        }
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
    public int IfChainFreq_Batch1000()
    {
        int count = 0;
        var types = _types;
        var table = _table;
        for (int i = 0; i < BatchSize; i++)
            if (ResolveIfChain(table, types[i]) != null) count++;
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

    // Hot 90% (b/i/I) resolved in <=3 biased, well-predicted compares; cold tail -> array.
    private static string? ResolveIfChain(string?[] table, byte t)
    {
        if (t == (byte)'b') return B;
        if (t == (byte)'i') return I;
        if (t == (byte)'I') return Ic;
        return table[t];
    }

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
