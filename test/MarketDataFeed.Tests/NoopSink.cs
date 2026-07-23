using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

/// <summary>Sink test double: releases every batch, does nothing else.</summary>
internal sealed class NoopSink : IMessageSink
{
    public bool TryWrite(BufferRental batch)
    {
        batch.Return();
        return true;
    }

    public ValueTask ResetAsync() => ValueTask.CompletedTask;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
