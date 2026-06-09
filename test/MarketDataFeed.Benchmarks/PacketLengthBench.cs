using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class PacketLengthBench
{
    private byte[] _buffer = null!;

    [Params(100, 1000, 10000)]
    public int PacketCount { get; set; }

    private int _totalLen;
    private int[] _offsets = null!;

    [GlobalSetup]
    public void Setup()
    {
        _buffer = new byte[65536];
        _offsets = new int[PacketCount];
        var rng = new Random(42);
        var off = 0;

        for (int i = 0; i < PacketCount; i++)
        {
            var payloadLen = rng.Next(20, 200);
            var totalPkt = 3 + payloadLen;
            if (off + totalPkt > _buffer.Length) break;

            _buffer[off] = (byte)(payloadLen >> 8);
            _buffer[off + 1] = (byte)payloadLen;
            _buffer[off + 2] = (byte)'S';
            rng.NextBytes(_buffer.AsSpan(off + 3, payloadLen));
            _offsets[i] = off;
            off += totalPkt;
        }
        _totalLen = off;
    }

    [Benchmark(Baseline = true)]
    public int ManualShift()
    {
        var sum = 0;
        for (int i = 0; i < PacketCount; i++)
        {
            var off = _offsets[i];
            var len = (_buffer[off] << 8) | _buffer[off + 1];
            sum += len;
        }
        return sum;
    }

    [Benchmark]
    public int BclReadUInt16()
    {
        var sum = 0;
        for (int i = 0; i < PacketCount; i++)
        {
            var off = _offsets[i];
            var len = BinaryPrimitives.ReadUInt16BigEndian(_buffer.AsSpan(off, 2));
            sum += len;
        }
        return sum;
    }
}
