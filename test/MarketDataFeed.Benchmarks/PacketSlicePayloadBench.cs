using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class PacketSlicePayloadBench
{
    private byte[] _buffer = null!;
    private BufferRental _rental = null!;
    private SliceOld _old;
    private SliceNew _new;

    [GlobalSetup]
    public void Setup()
    {
        _buffer = ArrayPool<byte>.Shared.Rent(65536);
        _buffer.AsSpan(0, 200).Fill(0xAB);
        _rental = new BufferRental(_buffer, 2);

        var payload = _buffer.AsSpan(10, 200);
        _old = new SliceOld(_rental, 10, 200);
        _new = new SliceNew(_rental, payload);
    }

    [GlobalCleanup]
    public void Cleanup() => _rental.Return();

    [Benchmark(Baseline = true)]
    public int Old_ComputeOnAccess()
    {
        var mem = _old.Payload;
        return mem.Length + mem.Span[0];
    }

    [Benchmark]
    public int New_StoredMemory()
    {
        var mem = _new.Payload;
        return mem.Length + mem.Span[0];
    }
}

internal readonly struct SliceOld
{
    private readonly BufferRental _rental;
    private readonly int _offset;
    private readonly int _length;

    public SliceOld(BufferRental rental, int offset, int length)
    {
        _rental = rental;
        _offset = offset;
        _length = length;
    }

    public ReadOnlyMemory<byte> Payload =>
        _rental.Buffer.AsMemory(_offset, _length);
}

internal readonly struct SliceNew
{
    private readonly BufferRental _rental;
    private readonly ReadOnlyMemory<byte> _payload;

    public SliceNew(BufferRental rental, ReadOnlySpan<byte> payload)
    {
        _rental = rental;
        ref byte bufRef = ref rental.Buffer![0];
        ref byte payloadRef = ref MemoryMarshal.GetReference(payload);
        var offset = (int)(Unsafe.ByteOffset(ref bufRef, ref payloadRef));
        _payload = rental.Buffer.AsMemory(offset, payload.Length);
    }

    public ReadOnlyMemory<byte> Payload => _payload;
}
