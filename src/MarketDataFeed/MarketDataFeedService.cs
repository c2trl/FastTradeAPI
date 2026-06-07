using System.Threading.Channels;
using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Glimpse;
using FastTrade.MarketDataFeed.Itch;
using FastTrade.MarketDataFeed.Mdf;
using FastTrade.MarketDataFeed.Publishing;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Orchestrates the Glimpse snapshot → MDF streaming → reconnect lifecycle.
/// Runs as a .NET BackgroundService.
/// </summary>
internal sealed class MarketDataFeedService : BackgroundService
{
    private readonly MarketDataFeedOptions _options;
    private readonly ILogger<MarketDataFeedService> _logger;
    private readonly ILoggerFactory _loggerFactory;
    private readonly SubjectTable _subjects;

    public MarketDataFeedService(MarketDataFeedOptions options, ILogger<MarketDataFeedService> logger,
        ILoggerFactory loggerFactory)
    {
        _options = options;
        _logger = logger;
        _loggerFactory = loggerFactory;
        // SubjectTable built once at service startup — the only string allocation in the pipeline.
        // 20 string.Concat calls for known ITCH type subjects (unavoidable, NATS API requires string).
        _subjects = new SubjectTable(options.NatsStream);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("MarketDataFeedService starting");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunCycleAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unhandled error in feed cycle, restarting after delay");
                await Task.Delay(_options.ReconnectDelayMs, stoppingToken).ConfigureAwait(false);
            }
        }

        _logger.LogInformation("MarketDataFeedService stopped");
    }

    private async Task RunCycleAsync(CancellationToken ct)
    {
        // Phase 1: Glimpse snapshot
        var glimpseClient = new GlimpseClient(_options, _loggerFactory.CreateLogger<GlimpseClient>());

        _logger.LogInformation("Starting Glimpse snapshot");
        long snapshotSeq = await glimpseClient.GetSnapshotAsync(ct).ConfigureAwait(false);
        _logger.LogInformation("Glimpse snapshot complete, sequence={Seq}", snapshotSeq);

        // Phase 2: MDF streaming with reconnection
        await RunMdfWithRetryAsync(snapshotSeq, ct).ConfigureAwait(false);
    }

    private async Task RunMdfWithRetryAsync(long startSequence, CancellationToken ct)
    {
        long currentSeq = startSequence;

        while (!ct.IsCancellationRequested)
        {
            // Create a fresh channel for this MDF session
            var channel = Channel.CreateUnbounded<PayloadMessage>(new UnboundedChannelOptions
            {
                SingleReader = true,
                SingleWriter = true,
            });

            var mdfClient = new MdfClient(_options, _loggerFactory.CreateLogger<MdfClient>());
            var natsPublisher = new NatsPublisher(_options, _loggerFactory.CreateLogger<NatsPublisher>(),
                channel.Reader, _subjects);

            // Run MDF and NATS publisher concurrently
            var mdfTask = RunMdfWithPublisherAsync(mdfClient, natsPublisher, currentSeq, channel, ct);

            try
            {
                long lastSeq = await mdfTask.ConfigureAwait(false);
                currentSeq = lastSeq;

                _logger.LogInformation("MDF disconnected at seq={Seq}, retrying MDF", currentSeq);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                // MDF failed — try full cycle (Glimpse + MDF)
                _logger.LogWarning(ex, "MDF all endpoints failed, re-running Glimpse snapshot");

                try
                {
                    var glimpseClient = new GlimpseClient(_options,
                        _loggerFactory.CreateLogger<GlimpseClient>());
                    currentSeq = await glimpseClient.GetSnapshotAsync(ct).ConfigureAwait(false);
                    _logger.LogInformation("Fresh snapshot complete, seq={Seq}", currentSeq);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception glimpseEx)
                {
                    _logger.LogError(glimpseEx, "Glimpse snapshot also failed, waiting before full retry");
                    await Task.Delay(_options.ReconnectDelayMs, ct).ConfigureAwait(false);
                }
            }
        }
    }

    private static async Task<long> RunMdfWithPublisherAsync(
        MdfClient mdfClient, NatsPublisher natsPublisher, long startSeq,
        Channel<PayloadMessage> channel, CancellationToken ct)
    {
        // Run both tasks, complete when either finishes
        var mdfTask = mdfClient.RunAsync(startSeq, channel.Writer, ct);
        var natsTask = natsPublisher.RunAsync(ct);

        // Wait for MDF to complete (disconnect or failure)
        try
        {
            long lastSeq = await mdfTask.ConfigureAwait(false);
            // Signal the publisher to stop
            channel.Writer.TryComplete();
            await natsTask.ConfigureAwait(false);
            return lastSeq;
        }
        catch
        {
            channel.Writer.TryComplete();
            throw;
        }
    }
}
