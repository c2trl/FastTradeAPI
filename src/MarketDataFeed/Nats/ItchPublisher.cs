using NATS.Client.Core;

namespace MarketDataFeed.Nats;

/// <summary>
/// Publishes ITCH message payloads to NATS JetStream on type-derived subjects.
/// Zero-alloc hot path: uses ReadOnlyMemory&lt;byte&gt; directly with no copying.
/// </summary>
public interface IItchPublisher
{
    /// <summary>Publishes an ITCH message payload to the subject derived from its type byte.</summary>
    ValueTask PublishAsync(byte typeByte, ReadOnlyMemory<byte> payload, CancellationToken ct);

    /// <summary>Gets the NATS subject for a given ITCH type byte, or null if unknown.</summary>
    string? GetSubject(byte typeByte);

    /// <summary>Total messages published since creation.</summary>
    int PublishedCount { get; }
}

/// <summary>
/// Default ITCH publisher using NATS JetStream.
/// Publishes raw ITCH message payloads to subjects like "itch-marketdata.T" etc.
/// JetStream stream capture is configured server-side via subject patterns.
/// </summary>
public sealed class ItchPublisher : IItchPublisher
{
    private readonly INatsConnection _connection;
    private readonly Itch.ItchMessageTypeRegistry _registry;
    private long _publishedCount;

    public ItchPublisher(INatsConnection connection, string? streamName)
    {
        _connection = connection;
        _registry = new Itch.ItchMessageTypeRegistry(streamName);
    }

    public int PublishedCount => (int)Interlocked.Read(ref _publishedCount);

    public string? GetSubject(byte typeByte) => _registry.GetSubject(typeByte);

    public ValueTask PublishAsync(byte typeByte, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        var subject = _registry.GetSubject(typeByte);

        // Unknown type: drop silently (no allocation)
        if (subject == null)
            return default;

        Interlocked.Increment(ref _publishedCount);
        return _connection.PublishAsync(subject, payload, cancellationToken: ct);
    }
}
