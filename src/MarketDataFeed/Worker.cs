using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed;

public class Worker : BackgroundService
{
    private readonly Options _options;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<Worker> _logger;

    public Worker(
        Options options,

        ILoggerFactory loggerFactory,
        ILogger<Worker> logger)
    {
        _options = options;
        _loggerFactory = loggerFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Starting SET Itch client");

        var subjects = new ItchSubjects(_options.NatsStream);
        var natsPublisher = new NatsPublisher(_options, subjects,
            _loggerFactory.CreateLogger<NatsPublisher>(), stoppingToken);

        try
        {
            var connectMgr = new ConnectManager(_options, natsPublisher.Writer,
                _loggerFactory.CreateLogger<ConnectManager>(), _loggerFactory.CreateLogger<Client>(),
                natsPublisher);
            await connectMgr.RunAsync(stoppingToken);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Connection failed, aborting");
        }

        _logger.LogInformation("Worker shutting down");
        await natsPublisher.DisposeAsync();
    }
}
