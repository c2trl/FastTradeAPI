using System.Threading.Channels;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Microsoft.Extensions.Logging;
using NATS.Net;

namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// NATS JetStream publisher with integrated ITCH message processing.
/// Reads BufferRental batches from an internal unbounded channel, iterates views,
/// resolves NATS subject from the ITCH message type byte, publishes, then releases
/// the batch. Unknown types are logged and dropped.
/// Uses its own background task for message processing and a separate
/// background task for ack tracking — keeps the hot path non-blocking.
/// </summary>
internal sealed class NatsPublisher : IMessageSink
{
    private readonly INatsJSContext _js;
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
            // false: ack-loop continuations must run on the pool, never inline
            // on the publish thread — hot path stays non-blocking.
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });
    private Task _processFutureTask = Task.CompletedTask;

    // Message channel: inbound BufferRental batches from the TCP reader
    private readonly Channel<BufferRental> _msgChannel = Channel.CreateUnbounded<BufferRental>(
        new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });
    private Task _processMsgTask = Task.CompletedTask;

    /// <summary>Enqueue a batch onto the internal message channel. False after shutdown.</summary>
    public bool TryWrite(BufferRental batch) => _msgChannel.Writer.TryWrite(batch);

    /// <summary>
    /// Production: creates NatsJSContext from NatsConnection.
    /// JIT sees <c>new NatsJSContext(connection)</c> → guarded devirtualization at Tier 1,
    /// no need to wait for TieredPGO.
    /// </summary>
    public NatsPublisher(INatsConnection connection, Options options,
        ILogger<NatsPublisher> logger, CancellationToken ct)
    {
        _js = new NatsJSContext(connection);
        _options = options;
        _subjects = new ItchSubjects(options.NatsStream);
        _logger = logger;
        _processFutureTask = ProcessFutureAsync(ct);
        _processMsgTask = ProcessMessagesAsync(ct);
    }

    /// <summary>
    /// Injectable constructor for testing. Pass a mock <see cref="INatsJSContext"/>.
    /// </summary>
    public NatsPublisher(INatsJSContext js, Options options,
        ILogger<NatsPublisher> logger, CancellationToken ct)
    {
        _js = js;
        _options = options;
        _subjects = new ItchSubjects(options.NatsStream);
        _logger = logger;
        _processFutureTask = ProcessFutureAsync(ct);
        _processMsgTask = ProcessMessagesAsync(ct);
    }


    /// <summary>
    /// Background: read BufferRental batch from msg channel, iterate views,
    /// resolve NATS subject, publish, then release the batch.
    /// </summary>
    private async Task ProcessMessagesAsync(CancellationToken ct)
    {
        var reader = _msgChannel.Reader;
        var futureWriter = _channel.Writer;
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (reader.TryRead(out var batch))
                {
                    try
                    {
                        // Hoisted per batch: direct array indexing for the type byte
                        // beats Memory.Span's per-call type check. Safe to hold across
                        // awaits — Return() runs only in the finally below.
                        var buf = batch._buffer!;
                        var count = batch.ViewCount;
                        for (int i = 0; i < count; i++)
                        {
                            var v = batch.Views[i];
                            var type = buf[v.Offset];
                            var subject = _subjects.Resolve(type);

                            if (subject is null)
                            {
                                _logger.LogWarning("Unknown ITCH msg type: {Type}", (char)type);
                                continue;
                            }

                            // Catch per view, not per batch: one failed publish must not
                            // silently drop the rest of the batch's messages.
                            // PublishConcurrentAsync copies payload into the NATS send buffer
                            // before its await completes, so batch.Return() below cannot
                            // recycle memory NATS still reads.
                            try
                            {
                                var future = await _js
                                    .PublishConcurrentAsync(subject, buf.AsMemory(v.Offset, v.Length))
                                    .ConfigureAwait(false);
                                await futureWriter.WriteAsync(future, ct).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(ex, "Publish failed for {Subject}, message dropped", subject);
                            }
                        }
                    }
                    finally
                    {
                        batch.Return();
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
            while (_msgChannel.Reader.TryRead(out var batch))
                batch.Return();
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
    public async ValueTask ResetAsync()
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
            _logger.LogWarning(ex, "Failed to setup stream {Stream}", _options.NatsStream);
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
    }
}
