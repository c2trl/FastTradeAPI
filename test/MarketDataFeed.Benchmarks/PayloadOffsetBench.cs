using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Compare current offset-subtract approach vs passing payload span directly
/// to PacketSlice and deriving offset via Unsafe.ByteOffset inside ctor.
/// </summary>
[MemoryDiagnoser]
public class PayloadOffsetBench
{
    private byte[] _buffer = null!;
    private BufferRental _rental = null!;
    private int _total;

    private const int PacketCount = 100;

    // Pre-parsed: store each packet's payload span start offset + length
    // so both benchmarks parse identically, only differ in slice construction.
    private int[] _payloadOffsets = null!;
    private int[] _payloadLengths = null!;
    private int _parsedCount;

    [GlobalSetup]
    public void Setup()
    {
        _buffer = ArrayPool<byte>.Shared.Rent(65536);
        _rental = new BufferRental(_buffer, 1);
        _total = 0;

        var rng = new Random(42);
        for (int i = 0; i < PacketCount; i++)
        {
            var payloadLen = rng.Next(20, 200);
            var totalPktLen = 3 + payloadLen;
            if (_total + totalPktLen > _buffer.Length) break;

            _buffer[_total] = (byte)(payloadLen >> 8);
            _buffer[_total + 1] = (byte)payloadLen;
            _buffer[_total + 2] = (byte)'S';
            rng.NextBytes(_buffer.AsSpan(_total + 3, payloadLen));
            _total += totalPktLen;
        }

        // Pre-parse to get payload offsets for fair comparison
        _payloadOffsets = new int[200];
        _payloadLengths = new int[200];
        ParseOnce();
    }

    private void ParseOnce()
    {
        var data = new ReadOnlySpan<byte>(_buffer, 0, _total);
        var offset = 0;
        _parsedCount = 0;

        while (offset + 3 <= _total && _parsedCount < _payloadOffsets.Length)
        {
            var span = data.Slice(offset);
            if (!TryReadPacket(ref span, out _, out var payload))
                break;

            var packetLen = payload.Length;
            offset = _total - span.Length;
            _payloadOffsets[_parsedCount] = offset - packetLen;
            _payloadLengths[_parsedCount] = packetLen;
            _parsedCount++;
        }
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _rental.Return();
    }

    // ── Current approach: compute offset via integer subtract, pass (offset, length) ──

    [Benchmark(Baseline = true)]
    public int Current_OffsetSubtract()
    {
        var lastOff = 0;
        for (int i = 0; i < _parsedCount; i++)
        {
            var s = new PacketSliceOffLen(_rental, _payloadOffsets[i], _payloadLengths[i]);
            lastOff = s.Offset;
            s.Dispose();
        }
        return lastOff;
    }

    // ── Proposed approach: pass payload span, ctor uses Unsafe.ByteOffset ──

    [Benchmark]
    public int Proposed_PayloadSpan()
    {
        var data = new ReadOnlySpan<byte>(_buffer, 0, _total);
        var offset = 0;
        var lastOff = 0;

        for (int i = 0; i < _parsedCount; i++)
        {
            var payload = data.Slice(_payloadOffsets[i], _payloadLengths[i]);
            var s = new PacketSliceSpan(_rental, payload);
            lastOff = s.Offset;
            s.Dispose();
        }
        return lastOff;
    }

    // ── Existing parsing helper ──

    private static bool TryReadPacket(ref ReadOnlySpan<byte> data, out byte type, out ReadOnlySpan<byte> payload)
    {
        type = 0;
        payload = default;
        if (data.Length < 3) return false;
        var packetLen = (data[0] << 8) | data[1];
        type = data[2];
        if (data.Length < 3 + packetLen) return false;
        payload = data.Slice(3, packetLen);
        data = data.Slice(3 + packetLen);
        return true;
    }
}

// ── Mimics current PacketSlice(rental, offset, length) ──

internal readonly struct PacketSliceOffLen : IDisposable
{
    private readonly BufferRental _rental;
    public int Offset { get; }
    public int Length { get; }

    public PacketSliceOffLen(BufferRental rental, int offset, int length)
    {
        rental.AddRef();
        _rental = rental;
        Offset = offset;
        Length = length;
    }

    public void Dispose()
    {
        _rental.Dispose();
    }
}

// ── Proposed: PacketSlice(rental, payloadSpan) with Unsafe.ByteOffset ──

internal readonly struct PacketSliceSpan : IDisposable
{
    private readonly BufferRental _rental;
    public int Offset { get; }
    public int Length { get; }

    public PacketSliceSpan(BufferRental rental, ReadOnlySpan<byte> payload)
    {
        rental.AddRef();
        _rental = rental;
        Length = payload.Length;
        // Derive offset via pointer delta from buffer base
        ref byte bufRef = ref rental.Buffer![0];
        ref byte payloadRef = ref MemoryMarshal.GetReference(payload);
        Offset = (int)(Unsafe.ByteOffset(ref bufRef, ref payloadRef));
    }

    public void Dispose()
    {
        _rental.Dispose();
    }
}
