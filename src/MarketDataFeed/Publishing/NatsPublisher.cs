using System.Threading.Channels;
using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Itch;
using NATS.Client.Core;
using NATS.Client.JetStream;

namespace FastTrade.MarketDataFeed.Publishing;

internal sealed class NatsPublisher
{
    private readonly MarketDataFeedOptions _options;
    private readonly ILogger<NatsPublisher> _logger;
    private readonly ChannelReader<PayloadMessage> _reader;
    private readonly SubjectTable _subjects;
    private int _publishCount;

    public NatsPublisher(MarketDataFeedOptions options, ILogger<NatsPublisher> logger,
        ChannelReader<PayloadMessage> reader, SubjectTable subjects)
    {
        _options = options;
        _logger = logger;
        _reader = reader;
        _subjects = subjects;
    }

    public async Task RunAsync(CancellationToken ct)
    {
        var natsOpts = NatsOpts.Default with { Url = _options.NatsUrl };
        await using var connection = new NatsConnection(natsOpts);
        await connection.ConnectAsync().ConfigureAwait(false);

        var jsContext = new NatsJSContext(connection);
        _logger.LogInformation("Connected to NATS JetStream at {Url}", _options.NatsUrl);

        try
        {
            while (await _reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (_reader.TryRead(out PayloadMessage message))
                {
                    try
                    {
                        await PublishMessageAsync(jsContext, message, ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        message.ReleaseSlice();
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            while (_reader.TryRead(out var remaining))
                remaining.ReleaseSlice();
            _logger.LogInformation("NATS publisher stopped, published {Count} messages", _publishCount);
        }
    }

    private async Task PublishMessageAsync(NatsJSContext jsContext, PayloadMessage message, CancellationToken ct)
    {
        string? subject = _subjects.GetSubject(message.MessageType);
        if (subject == null)
        {
            _logger.LogTrace("Dropping unknown ITCH type 0x{Type:X2}", message.MessageType);
            return;
        }

        byte[] natsPayload = GC.AllocateUninitializedArray<byte>(message.Length);
        message.Payload.CopyTo(natsPayload);

        await jsContext.PublishAsync<byte[]>(subject, natsPayload, cancellationToken: ct)
            .ConfigureAwait(false);

        int count = Interlocked.Increment(ref _publishCount);
        if (count % 10000 == 0)
        {
            _logger.LogInformation("Published {Count} messages to NATS", count);
        }
    }
}
