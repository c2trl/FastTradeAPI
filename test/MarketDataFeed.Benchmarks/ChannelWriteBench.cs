using System.Threading.Channels;
using BenchmarkDotNet.Attributes;

namespace MarketDataFeed.Benchmarks;

[MemoryDiagnoser]
public class ChannelWriteBench
{
    private Channel<int> _emptyChannel = null!;
    private Channel<int> _fullChannel = null!;
    private int _item;

    [Params(1, 128)]
    public int Capacity;

    [IterationSetup]
    public void Setup()
    {
        _item = 42;

        _emptyChannel = Channel.CreateBounded<int>(new BoundedChannelOptions(Capacity)
        {
            SingleWriter = true,
            SingleReader = false,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });

        _fullChannel = Channel.CreateBounded<int>(new BoundedChannelOptions(Capacity)
        {
            SingleWriter = true,
            SingleReader = false,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });

        for (int i = 0; i < Capacity; i++)
            _fullChannel.Writer.TryWrite(0);
    }

    [Benchmark(Baseline = true)]
    public void TryWrite_Empty()
    {
        _emptyChannel.Writer.TryWrite(_item);
    }

    [Benchmark]
    public async ValueTask WriteAsync_Empty()
    {
        await _emptyChannel.Writer.WriteAsync(_item);
    }

    [Benchmark]
    public void TryWrite_Full()
    {
        _fullChannel.Writer.TryWrite(_item);
    }

    [Benchmark]
    public async ValueTask WriteAsync_FullWithConsumer()
    {
        var c = Channel.CreateBounded<int>(new BoundedChannelOptions(Capacity)
        {
            SingleWriter = true,
            SingleReader = true,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });

        for (int i = 0; i < Capacity; i++)
            c.Writer.TryWrite(0);

        var cts = new CancellationTokenSource();
        var consumer = Task.Run(async () =>
        {
            try { await c.Reader.ReadAsync(cts.Token); }
            catch (OperationCanceledException) { }
        });

        await c.Writer.WriteAsync(_item);

        await cts.CancelAsync();
        await consumer;
    }
}
