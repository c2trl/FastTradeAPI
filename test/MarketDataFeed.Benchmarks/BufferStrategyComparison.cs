using System.Buffers;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class BufferStrategyComparison
{
    private const int TcpReads = 3000;
    private const int MsgsPerRead = 300;
    private const int PacketPayloadLen = 200;

    private byte[] _readBuffer = null!;
    private ItchSubjects _subjects = null!;
    private List<byte[]> _bufferPool = null!;

    [GlobalSetup]
    public void Setup()
    {
        _subjects = new ItchSubjects("itch-bench");
        var packetWireLen = 3 + PacketPayloadLen;
        _readBuffer = new byte[MsgsPerRead * packetWireLen];
        var offset = 0;
        for (int i = 0; i < MsgsPerRead; i++)
        {
            var len = PacketPayloadLen;
            _readBuffer[offset++] = (byte)(len >> 8);
            _readBuffer[offset++] = (byte)len;
            _readBuffer[offset++] = (byte)'S';
            for (int j = 0; j < PacketPayloadLen; j++)
                _readBuffer[offset++] = (byte)j;
        }
        _bufferPool = new List<byte[]>(TcpReads);
        for (int i = 0; i < TcpReads; i++)
            _bufferPool.Add(ArrayPool<byte>.Shared.Rent(_readBuffer.Length));
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        foreach (var buf in _bufferPool)
            ArrayPool<byte>.Shared.Return(buf);
    }

    // ─── Volatile ──────────────────────────────────────────────────

    private sealed class VolState(byte[] buf)
    {
        public byte[] Buffer = buf;
        public int RefCount;
        public volatile bool Done;
    }

    [Benchmark]
    public async Task Volatile_3000Reads()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var channel = Channel.CreateUnbounded<(VolState, int, int)>(new UnboundedChannelOptions { SingleReader = true });
        var consumer = Task.Run(async () =>
        {
            while (await channel.Reader.WaitToReadAsync(cts.Token).ConfigureAwait(false))
            {
                while (channel.Reader.TryRead(out var t))
                {
                    var (st, off, len) = t;
                    _ = _subjects.Resolve(st.Buffer.AsMemory(off, len).Span[0]);
                    if (Interlocked.Decrement(ref st.RefCount) <= 0 && st.Done)
                    {
                        var b = Interlocked.Exchange(ref st.Buffer, null!);
                        if (b != null) ArrayPool<byte>.Shared.Return(b);
                    }
                }
            }
        });

        for (int r = 0; r < TcpReads; r++)
        {
            var buf = _bufferPool[r];
            Array.Copy(_readBuffer, buf, _readBuffer.Length);
            var st = new VolState(buf);
            var offset = 0;
            while (offset + 3 <= _readBuffer.Length)
            {
                var packetLen = (_readBuffer[offset] << 8) | _readBuffer[offset + 1];
                var type = _readBuffer[offset + 2];
                if (offset + 3 + packetLen > _readBuffer.Length) break;
                if (type == (byte)'S')
                {
                    Interlocked.Increment(ref st.RefCount);
                    channel.Writer.TryWrite((st, offset + 3, packetLen));
                }
                offset += 3 + packetLen;
            }
            st.Done = true;
            Thread.MemoryBarrier();
            if (st.RefCount <= 0)
            {
                var b = Interlocked.Exchange(ref st.Buffer, null!);
                if (b != null) ArrayPool<byte>.Shared.Return(b);
            }
        }

        channel.Writer.Complete();
        await consumer;
    }

    // ─── Interlocked (production) ──────────────────────────────────

    [Benchmark]
    public async Task Interlocked_3000Reads()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var channel = Channel.CreateUnbounded<PacketSlice>(new UnboundedChannelOptions { SingleReader = true });
        var consumer = Task.Run(async () =>
        {
            while (await channel.Reader.WaitToReadAsync(cts.Token).ConfigureAwait(false))
            {
                while (channel.Reader.TryRead(out var slice))
                {
                    _ = _subjects.Resolve(slice.Payload.Span[0]);
                    slice.Dispose();
                }
            }
        });

        for (int r = 0; r < TcpReads; r++)
        {
            var buf = _bufferPool[r];
            Array.Copy(_readBuffer, buf, _readBuffer.Length);
            using var rental = new BufferRental(buf, 1);
            var offset = 0;
            while (offset + 3 <= _readBuffer.Length)
            {
                var packetLen = (_readBuffer[offset] << 8) | _readBuffer[offset + 1];
                var type = _readBuffer[offset + 2];
                if (offset + 3 + packetLen > _readBuffer.Length) break;
                if (type == (byte)'S')
                    channel.Writer.TryWrite(new PacketSlice(rental, rental.Buffer.AsMemory(offset + 3, packetLen)));
                offset += 3 + packetLen;
            }
        }

        channel.Writer.Complete();
        await consumer;
    }

    // ─── CopyPerMsg ────────────────────────────────────────────────

    [Benchmark]
    public async Task CopyPerMsg_3000Reads()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var channel = Channel.CreateUnbounded<byte[]>(new UnboundedChannelOptions { SingleReader = true });
        var consumer = Task.Run(async () =>
        {
            while (await channel.Reader.WaitToReadAsync(cts.Token).ConfigureAwait(false))
            {
                while (channel.Reader.TryRead(out var data))
                {
                    _ = _subjects.Resolve(data[0]);
                    ArrayPool<byte>.Shared.Return(data);
                }
            }
        });

        for (int r = 0; r < TcpReads; r++)
        {
            var offset = 0;
            while (offset + 3 <= _readBuffer.Length)
            {
                var packetLen = (_readBuffer[offset] << 8) | _readBuffer[offset + 1];
                var type = _readBuffer[offset + 2];
                if (offset + 3 + packetLen > _readBuffer.Length) break;
                if (type == (byte)'S')
                {
                    var copy = ArrayPool<byte>.Shared.Rent(packetLen);
                    Array.Copy(_readBuffer, offset + 3, copy, 0, packetLen);
                    channel.Writer.TryWrite(copy);
                }
                offset += 3 + packetLen;
            }
        }

        channel.Writer.Complete();
        await consumer;
    }
}
