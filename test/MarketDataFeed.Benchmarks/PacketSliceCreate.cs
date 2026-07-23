using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class PacketSliceCreate
{
    private BufferRental _rental = null!;

    [GlobalSetup]
    public void Setup()
    {
        _rental = new BufferRental();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _rental.Return();
    }

    [Benchmark]
    public void AppendView()
    {
        _rental.AppendView(4, 200);
    }
}
