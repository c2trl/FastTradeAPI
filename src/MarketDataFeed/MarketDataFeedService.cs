using Microsoft.Extensions.Logging;
using MarketDataFeed.Configuration;
using MarketDataFeed.Glimpse;
using MarketDataFeed.Mdf;
using MarketDataFeed.Tcp;

namespace MarketDataFeed;

/// <summary>
/// Orchestrates the full MarketDataFeed lifecycle:
/// 1. Glimpse snapshot → get last sequence
/// 2. MDF real-time feed from that sequence
/// 3. On disconnect: retry MDF, then re-Glimpse, backoff
/// </summary>
public sealed class MarketDataFeedService : BackgroundService
{
    private readonly MarketDataFeedConfig _config;
    private readonly ITcpConnector _connector;
    private readonly GlimpseService _glimpse;
    private readonly MdfService _mdf;
    private readonly Nats.IItchPublisher _publisher;
    private readonly ILogger<MarketDataFeedService> _logger;

    public MarketDataFeedService(
        MarketDataFeedConfig config,
        ITcpConnector connector,
        GlimpseService glimpse,
        MdfService mdf,
        Nats.IItchPublisher publisher,
        ILogger<MarketDataFeedService> logger)
    {
        _config = config;
        _connector = connector;
        _glimpse = glimpse;
        _mdf = mdf;
        _publisher = publisher;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        long sequenceNumber = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // Phase 1: Glimpse snapshot
                _logger.LogInformation("Starting Glimpse snapshot...");
                sequenceNumber = await _glimpse.RunGlimpseAsync(
                    _config.GetGlimpseEndpoints(),
                    _config.SocketBufferSize,
                    _config.GlimpseUser,
                    _config.GlimpsePass,
                    stoppingToken).ConfigureAwait(false);

                _logger.LogInformation("Glimpse snapshot complete. Last sequence: {Seq}", sequenceNumber);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex, "Glimpse snapshot failed. Waiting {Delay}ms before retry.", _config.ReconnectDelayMs);
                await Task.Delay(_config.ReconnectDelayMs, stoppingToken).ConfigureAwait(false);
                continue;
            }

            // Phase 2: MDF real-time feed (with retry loop)
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    _logger.LogInformation("Starting MDF from sequence {Seq}...", sequenceNumber);
                    sequenceNumber = await _mdf.RunMdfAsync(
                        _config.GetMdfEndpoints(),
                        _config.SocketBufferSize,
                        _config.MdfUser,
                        _config.MdfPass,
                        sequenceNumber,
                        stoppingToken).ConfigureAwait(false);

                    _logger.LogWarning("MDF disconnected (sequence {Seq}). Retrying endpoints...", sequenceNumber);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogError(ex, "MDF failed. Will re-run Glimpse snapshot.");
                    break; // Exit MDF retry loop → re-run Glimpse
                }
            }
        }

        _logger.LogInformation("MarketDataFeedService stopped. Published {Count} messages.",
            _publisher.PublishedCount);
    }
}
