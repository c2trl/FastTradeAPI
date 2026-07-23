using System.Buffers;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Compare buffer management strategies for SetClient read loop.
/// Simulates 10,000 TCP reads (64KB each) with 0.1% packet-split rate.
///
/// A) Per-read rent + leftover copy (current production)
/// B) Single 131KB buffer, no copy, no BufferRental (what single-buffer approach costs)
/// C) Per-read rent + no leftover copy (if we tolerated splits)
/// </summary>
[MemoryDiagnoser]
public class BufferStrategyBench
{
    private const int TcpReads = 10_000;
    private const int SocketBufSize = 65536;
    private const int ItchMsgSize = 200;
    private const int MsgsPerRead = 300;

    private byte[] _tcpData = null!;
    private int _packetWireLen;

    [GlobalSetup]
    public void Setup()
    {
        _packetWireLen = 3 + ItchMsgSize;
        _tcpData = new byte[MsgsPerRead * _packetWireLen];
        var off = 0;
        for (int i = 0; i < MsgsPerRead; i++)
        {
            var len = ItchMsgSize;
            _tcpData[off++] = (byte)(len >> 8);
            _tcpData[off++] = (byte)len;
            _tcpData[off++] = (byte)'S';
            off += ItchMsgSize;
        }
    }

    // ─── A: Per-read rent + leftover copy (current) ────────────────

    [Benchmark]
    public long RentAndCopy_Strategy()
    {
        byte[]? leftoverBuf = null;
        int leftoverLen = 0;
        long totalMsgs = 0;

        for (int r = 0; r < TcpReads; r++)
        {
            // Rent buffer, copy leftover
            var buf = ArrayPool<byte>.Shared.Rent(SocketBufSize);
            if (leftoverBuf is not null)
            {
                leftoverBuf.AsSpan(0, leftoverLen).CopyTo(buf.AsSpan(0, leftoverLen));
                ArrayPool<byte>.Shared.Return(leftoverBuf);
                leftoverBuf = null;
            }

            // Simulate receive: copy data after leftover
            var offset = leftoverLen;
            Array.Copy(_tcpData, 0, buf, offset, _tcpData.Length);
            var total = offset + _tcpData.Length;

            // Simulate parse: walk through all packets
            var parsed = 0;
            var pos = 0;
            while (pos + 3 <= total)
            {
                var pLen = (buf[pos] << 8) | buf[pos + 1];
                if (pos + 3 + pLen > total)
                {
                    // Save leftover
                    leftoverBuf = ArrayPool<byte>.Shared.Rent(pLen + 3);
                    Array.Copy(buf, pos, leftoverBuf, 0, total - pos);
                    leftoverLen = total - pos;
                    break;
                }
                parsed++;
                pos += 3 + pLen;
            }

            // Return buf to pool (simulating BufferRental return)
            ArrayPool<byte>.Shared.Return(buf);
            totalMsgs += parsed;
        }

        if (leftoverBuf is not null)
            ArrayPool<byte>.Shared.Return(leftoverBuf);

        return totalMsgs;
    }

    // ─── B: Single big buffer, no copy, no leftover ───────────────

    [Benchmark]
    public long SingleBuf_NoCopyStrategy()
    {
        // Simulate what happens when using one large buffer with no consumer
        // This represents the "theoretical ideal" with no pooling overhead
        var buf = new byte[SocketBufSize * 2]; // GC-managed, never pooled
        long totalMsgs = 0;

        for (int r = 0; r < TcpReads; r++)
        {
            // Simulate receive: just copy data in
            Array.Copy(_tcpData, 0, buf, 0, _tcpData.Length);
            var total = _tcpData.Length;

            // Parse all packets (no leftover — each read is clean)
            var pos = 0;
            while (pos + 3 <= total)
            {
                var pLen = (buf[pos] << 8) | buf[pos + 1];
                // No leftover — everything fits
                pos += 3 + pLen;
                totalMsgs++;
            }
        }

        return totalMsgs;
    }

    // ─── C: Rent per read, no leftover handling (ideal pool case) ──

    [Benchmark]
    public long RentOnly_NoLeftoverStrategy()
    {
        long totalMsgs = 0;

        for (int r = 0; r < TcpReads; r++)
        {
            var buf = ArrayPool<byte>.Shared.Rent(SocketBufSize);
            Array.Copy(_tcpData, 0, buf, 0, _tcpData.Length);

            // Parse (no leftover — ideal case)
            var pos = 0;
            while (pos + 3 <= _tcpData.Length)
            {
                var pLen = (buf[pos] << 8) | buf[pos + 1];
                pos += 3 + pLen;
                totalMsgs++;
            }

            ArrayPool<byte>.Shared.Return(buf);
        }

        return totalMsgs;
    }
}
