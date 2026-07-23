using MarketDataFeed.FanOut;
using MarketDataFeed.SoupBinTCP;
using NATS.Client.Core;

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

        var natsConnection = new NatsConnection(new NatsOpts { Url = _options.NatsUrl });
        var natsPublisher = new NatsPublisher(natsConnection, _options,
            _loggerFactory.CreateLogger<NatsPublisher>(), stoppingToken);

        IMessageSink sink = natsPublisher;
        var fanOutTask = Task.CompletedTask;
        if (_options.FanOutPort > 0)
        {
            // Chain: Client → store (copies frames for fan-out) → NATS publisher.
            var store = new MessageStore(logger: _loggerFactory.CreateLogger<MessageStore>(),
                next: natsPublisher);
            sink = store;
            fanOutTask = new FanOutServer(store, _options,
                _loggerFactory.CreateLogger<FanOutServer>()).RunAsync(stoppingToken);
        }

        try
        {
            var connectMgr = new ConnectManager(_options, sink,
                _loggerFactory.CreateLogger<ConnectManager>(), _loggerFactory.CreateLogger<Client>());
            await connectMgr.RunAsync(stoppingToken);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Connection failed, aborting");
        }

        _logger.LogInformation("Worker shutting down");
        await natsPublisher.DisposeAsync();
        await natsConnection.DisposeAsync();
        await fanOutTask;
    }
}
