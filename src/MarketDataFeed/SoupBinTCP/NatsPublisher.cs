using System.Threading.Channels;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Microsoft.Extensions.Logging;
using NATS.Net;

namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// NATS JetStream publisher with integrated ITCH message processing.
/// Reads PacketSlice from an internal bounded channel, resolves NATS subject
/// from the ITCH message type byte, publishes, then disposes the slice.
/// Unknown types are logged and dropped.
/// Uses its own background task for message processing and a separate
/// background task for ack tracking — keeps the hot path non-blocking.
/// </summary>
internal sealed class NatsPublisher : IAsyncDisposable
{
    private readonly NatsConnection _connection;
    private readonly NatsJSContext _js;
    private readonly Options _options;
    private readonly ItchSubjects _subjects;
    private readonly ILogger<NatsPublisher> _logger;
    private volatile bool _disposed;

    // Futures channel: tracks publish acks asynchronously
    private readonly Channel<NatsJSPublishConcurrentFuture> _channel = Channel.CreateBounded<NatsJSPublishConcurrentFuture>(
        new BoundedChannelOptions(512)
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = true,
            FullMode = BoundedChannelFullMode.Wait
        });
    private Task _processFutureTask = Task.CompletedTask;

    // Message channel: inbound PacketSlices from the TCP reader
    private readonly Channel<PacketSlice> _msgChannel = Channel.CreateUnbounded<PacketSlice>(
        new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });
    private Task _processMsgTask = Task.CompletedTask;

    /// <summary>Channel writer for producers (ConnectManager/Client) to enqueue PacketSlices.</summary>
    public ChannelWriter<PacketSlice> Writer => _msgChannel.Writer;

    public NatsPublisher(Options options, ItchSubjects subjects, ILogger<NatsPublisher> logger, CancellationToken ct)
    {
        _options = options;
        _connection = new NatsConnection(new NatsOpts { Url = options.NatsUrl });
        _js = new NatsJSContext(_connection);
        _subjects = subjects;
        _logger = logger;
        _processFutureTask = ProcessFutureAsync(ct);
        _processMsgTask = ProcessMessagesAsync(ct);
    }


    /// <summary>
    /// Background: read PacketSlice from msg channel, extract ITCH type byte,
    /// resolve subject, publish via JetStream, then dispose the slice.
    /// Unknown types are logged and dropped.
    /// </summary>
    private async Task ProcessMessagesAsync(CancellationToken ct)
    {
        var reader = _msgChannel.Reader;
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (reader.TryRead(out var slice))
                {
                    try
                    {
                        var payload = slice.Payload;
                        if (payload.Length == 0) continue;

                        var msgType = payload.Span[0];
                        var subject = _subjects.Resolve(msgType);

                        if (subject is null)
                        {
                            _logger.LogWarning("Unknown ITCH msg type: {Type}", (char)msgType);
                            continue;
                        }

                        var future = await _js.PublishConcurrentAsync(subject, payload).ConfigureAwait(false);
                        await _channel.Writer.WriteAsync(future, ct).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Publish failed");
                    }
                    finally
                    {
                        slice.Dispose();
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "ITCH message processor crashed");
        }
        finally
        {
            // Drain remaining
            while (_msgChannel.Reader.TryRead(out var slice))
                slice.Dispose();
        }
    }

    /// <summary>
    /// Background: consume futures from the bounded channel and await their acks.
    /// </summary>
    private async Task ProcessFutureAsync(CancellationToken cancellationToken)
    {
        var reader = _channel.Reader;
        try
        {
            while (await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
            {
                while (reader.TryRead(out var item))
                {
                    try
                    {
                        var ack = await item.GetResponseAsync().ConfigureAwait(false);
                        ack.EnsureSuccess();
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "ACK failed for sequence");
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // expected on shutdown
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "NATS future processor crashed");
        }
    }

    /// <summary>
    /// Create or update the JetStream and purge all messages.
    /// Called after a successful TCP connect (before login) to ensure
    /// a fresh stream for the new session.
    /// </summary>
    public async Task PurgeStreamAsync()
    {
        try
        {
            var storage = _options.NatsStorageType.Equals("Memory", StringComparison.OrdinalIgnoreCase)
                ? StreamConfigStorage.Memory
                : StreamConfigStorage.File;

            var config = new StreamConfig(name: _options.NatsStream, subjects: [$"{_options.NatsStream}.>"])
            {
                Storage = storage,
                NumReplicas = _options.NatsReplicas
            };
            await _js.CreateOrUpdateStreamAsync(config).ConfigureAwait(false);
            await _js.PurgeStreamAsync(_options.NatsStream, new StreamPurgeRequest())
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to setup stream {Stream}", _options.NatsStream);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        _channel.Writer.TryComplete();
        _msgChannel.Writer.TryComplete();
        await _processFutureTask;
        await _processMsgTask;
        await _connection.DisposeAsync();
    }
}
