namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Message sink abstraction. Swap or add backends (NATS, Kafka, fan-out store, ...)
/// by implementing this interface and changing the wiring in Worker.
/// </summary>
internal interface IMessageSink : IAsyncDisposable
{
    /// <summary>
    /// Hand off a sealed batch. The sink owns one consumer share of the batch and must
    /// call <see cref="BufferRental.Return"/> exactly once when done with every view.
    /// Returns false when the sink has shut down — the caller keeps the share.
    /// </summary>
    bool TryWrite(BufferRental batch);

    /// <summary>Reset the sink (e.g. purge a stream, drop retained data) before a new session begins.</summary>
    ValueTask ResetAsync();
}
