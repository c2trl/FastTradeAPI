using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class TryReadPacketBench
{
    private byte[] _buffer = null!;
    private ReadOnlyMemory<byte> _mem = default;

    [GlobalSetup]
    public void Setup()
    {
        _buffer = new byte[65536];
        var rng = new Random(42);
        var off = 0;

        while (off + 400 < _buffer.Length)
        {
            var payloadLen = rng.Next(20, 200);
            _buffer[off] = (byte)(payloadLen >> 8);
            _buffer[off + 1] = (byte)payloadLen;
            _buffer[off + 2] = (byte)'S';
            rng.NextBytes(_buffer.AsSpan(off + 3, payloadLen));
            off += 3 + payloadLen;
        }
        _mem = new ReadOnlyMemory<byte>(_buffer, 0, off);
    }

    /// <summary>Production: ref ReadOnlyMemory, no offset, Buffer private.</summary>
    [Benchmark(Baseline = true)]
    public int MemoryRef()
    {
        var remaining = _mem;
        var sum = 0;
        while (Client.TryReadPacket(ref remaining, out _, out var p))
            sum += p.Length;
        return sum;
    }
}
