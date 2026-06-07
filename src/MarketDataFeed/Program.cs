using FastTrade.MarketDataFeed.Configuration;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Entry point for the MarketDataFeed service.
/// </summary>
internal static class Program
{
    public static void Main(string[] args)
    {
        var options = MarketDataFeedOptions.LoadFromEnvironment();
        if (options == null)
        {
            Console.Error.WriteLine("""
                MarketDataFeed: missing required environment variables.
                Required:
                  GLIMPSE_ENDPOINTS  GLIMPSE_USER  GLIMPSE_PASS
                  MDF_ENDPOINTS      MDF_USER      MDF_PASS
                Optional:
                  NATS_URL           NATS_STREAM
                  RECONNECT_DELAY_MS SOCKET_BUFFER_SIZE
                """);
            Environment.Exit(1);
            return;
        }

        var host = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(args);

        host.Services.AddSingleton(options);

        // Register the NATS connection as a singleton for reuse
        host.Services.AddSingleton<BackgroundService, MarketDataFeedService>();

        using var app = host.Build();
        app.Run();
    }
}
