using System.Buffers;
using System.Buffers.Binary;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Compare old per-message refcount (PacketSlice + AddRef/Dispose) vs
/// new batch (AppendView + Seal + batch Return).
///
/// Old: N channel writes + N ref inc + N ref dec per TCP read.
/// New: 1 channel write per TCP read, no refcount. View array pool-allocated.
///
/// Both paths parse identical SoupBinTCP framing:
/// [u16 BE packetLen][type byte][payload], packetLen includes the type byte.
/// Only the handoff strategy differs.
/// </summary>
[MemoryDiagnoser]
public class OldVsNewBench
{
    private const int TcpReads = 3000;
    private const int MsgsPerRead = 300;
    private const int PayloadLen = 200;
    private const int WireLen = 2 + 1 + PayloadLen; // len prefix + type + payload

    private byte[] _readBuf = null!;
    private ItchSubjects _subjects = null!;

    [GlobalSetup]
    public void Setup()
    {
        _subjects = new ItchSubjects("itch-bench");
        _readBuf = new byte[MsgsPerRead * WireLen];
        var off = 0;
        for (int i = 0; i < MsgsPerRead; i++)
        {
            // SoupBinTCP: packetLen counts type byte + payload
            BinaryPrimitives.WriteUInt16BigEndian(_readBuf.AsSpan(off), PayloadLen + 1);
            _readBuf[off + 2] = (byte)'S';
            _readBuf[off + 3] = (byte)'A'; // payload[0] != 'G' (not end-of-snapshot)
            off += WireLen;
        }
    }

    // ─── OLD: per-message PacketSlice with AddRef/Dispose ─────────

    /// <summary>Simulates old BufferRental with interlocked refcount.</summary>
    sealed class OldBuf
    {
        public byte[] Buffer;
        private int _refCount;

        public OldBuf(int size)
        {
            Buffer = ArrayPool<byte>.Shared.Rent(size);
            _refCount = 1;
        }

        public void AddRef() => Interlocked.Increment(ref _refCount);
        public void Dispose()
        {
            if (Interlocked.Decrement(ref _refCount) <= 0)
            {
                var b = Interlocked.Exchange(ref Buffer, null!);
                if (b != null)
                    ArrayPool<byte>.Shared.Return(b);
            }
        }
    }

    /// <summary>Old PacketSlice: holds OldBuf ref + offset + length + AddRef in ctor.</summary>
    readonly struct OldSlice : IDisposable
    {
        readonly OldBuf _buf;
        readonly int _offset;
        readonly int _length;

        public OldSlice(OldBuf buf, int offset, int length)
        {
            buf.AddRef();
            _buf = buf;
            _offset = offset;
            _length = length;
        }

        public ReadOnlyMemory<byte> Payload => _buf.Buffer.AsMemory(_offset, _length);
        public void Dispose() => _buf.Dispose();
    }

    [Benchmark(Baseline = true)]
    public async Task Old_PerSliceRefCount()
    {
        var channel = Channel.CreateUnbounded<OldSlice>(
            new UnboundedChannelOptions { SingleReader = true });
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var consumer = Task.Run(async () =>
        {
            while (await channel.Reader.WaitToReadAsync(cts.Token).ConfigureAwait(false))
                while (channel.Reader.TryRead(out var s))
                {
                    _ = _subjects.Resolve(s.Payload.Span[0]);
                    s.Dispose();
                }
        });

        for (int r = 0; r < TcpReads; r++)
        {
            var buf = new OldBuf(65536);
            _readBuf.CopyTo(buf.Buffer.AsSpan(0, _readBuf.Length));

            var pos = 0;
            var total = _readBuf.Length;
            var span = buf.Buffer.AsSpan(0, total);

            while (pos + 2 <= total)
            {
                var pLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(pos));
                if (pos + 2 + pLen > total) break;

                var slice = new OldSlice(buf, pos + 3, pLen - 1);
                channel.Writer.TryWrite(slice);

                pos += 2 + pLen;
            }

            buf.Dispose(); // drop producer base ref
        }

        channel.Writer.Complete();
        await consumer;
    }

    // ─── NEW: batch AppendView + Seal + Return ────────────────────

    [Benchmark]
    public async Task New_BatchAppendView()
    {
        var channel = Channel.CreateUnbounded<BufferRental>(
            new UnboundedChannelOptions { SingleReader = true });
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var consumer = Task.Run(async () =>
        {
            while (await channel.Reader.WaitToReadAsync(cts.Token).ConfigureAwait(false))
                while (channel.Reader.TryRead(out var batch))
                {
                    for (int i = 0; i < batch.ViewCount; i++)
                    {
                        _ = _subjects.Resolve(batch.GetViewPayload(i).Span[0]);
                    }
                    batch.Return();
                }
        });

        for (int r = 0; r < TcpReads; r++)
        {
            var buf = new BufferRental();
            _readBuf.CopyTo(buf.RemainMemory.Span);
            buf.Length = _readBuf.Length;

            var pos = 0;
            var total = buf.Length;
            var span = buf.ReadOnlyMemory.Span;

            while (pos + 2 <= total)
            {
                var pLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(pos));
                if (pos + 2 + pLen > total) break;

                buf.AppendView(pos + 3, pLen - 1);

                pos += 2 + pLen;
            }

            buf.Seal();
            channel.Writer.TryWrite(buf);
        }

        channel.Writer.Complete();
        await consumer;
    }
}
