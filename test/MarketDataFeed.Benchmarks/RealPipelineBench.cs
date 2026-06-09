using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Benchmark production pipeline with ref ReadOnlyMemory TryReadPacket.
/// 3000 TCP reads × 300 msgs = 900K ITCH messages.
/// Mirrors Client.ProcessBuffer + ReadAsync lifecycle exactly.
/// BufferRental.Buffer stays internal — accessed only via Data/Memory/AsSpan.
/// </summary>
[MemoryDiagnoser]
public class RealPipelineBench
{
    private const int TcpReads = 3000;
    private const int MsgsPerRead = 300;
    private const int PayloadLen = 200;

    private byte[] _readBuf = null!;
    private ItchSubjects _subjects = null!;

    [GlobalSetup]
    public void Setup()
    {
        _subjects = new ItchSubjects("itch-bench");
        var wireLen = 3 + PayloadLen;
        _readBuf = new byte[MsgsPerRead * wireLen];
        var off = 0;
        for (int i = 0; i < MsgsPerRead; i++)
        {
            var len = PayloadLen;
            _readBuf[off++] = (byte)(len >> 8);
            _readBuf[off++] = (byte)len;
            _readBuf[off++] = (byte)'S';
            off += PayloadLen;
        }
    }

    [Benchmark]
    public async Task Run()
    {
        var channel = Channel.CreateUnbounded<PacketSlice>(new UnboundedChannelOptions { SingleReader = true });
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

        var rental = new BufferRental();

        for (int r = 0; r < TcpReads; r++)
        {
            // ReadAsync: copy data into rental at current Length offset
            _readBuf.CopyTo(rental.RemainMemory.Span);
            rental.Length += _readBuf.Length;

            // ProcessBuffer: parse + dispatch via ref ReadOnlyMemory
            var remaining = rental.ReadOnlyMemory;

            while (Client.TryReadPacket(ref remaining, out var type, out var payload))
            {
                if (type == (byte)'S')
                    channel.Writer.TryWrite(new PacketSlice(rental, payload));
            }

            // Re-rent + CopyLeftover
            var next = new BufferRental();
            if (remaining.Length > 0)
                next.CopyLeftover(remaining.Span);
            rental.Dispose();
            rental = next;
        }

        channel.Writer.Complete();
        await consumer;
    }
}
