using System.Buffers;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class PacketSliceCreate
{
    private byte[] _buffer = null!;
    private BufferRental _rental = null!;
    private PacketSlice _slice;

    [GlobalSetup]
    public void Setup()
    {
        _buffer = ArrayPool<byte>.Shared.Rent(65536);
        _rental = new BufferRental(_buffer, 1);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _rental.Return();
    }

    [Benchmark]
    public void CreateSlice()
    {
        _rental.AddRef();
        _slice = new PacketSlice(_rental, _rental.Buffer.AsMemory(4, 200));
    }
}
