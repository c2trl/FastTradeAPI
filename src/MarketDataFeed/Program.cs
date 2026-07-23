using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed;

public class Program
{
    public static void Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);

        // Config from env vars
        var options = Options.FromEnv();
        builder.Services.AddSingleton(options);

        // Worker (BackgroundService)
        builder.Services.AddHostedService<Worker>();

        var host = builder.Build();
        host.Run();
    }
}
