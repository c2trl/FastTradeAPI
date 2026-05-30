using MarketDataFeed;
using MarketDataFeed.Configuration;
using MarketDataFeed.Glimpse;
using MarketDataFeed.Mdf;
using MarketDataFeed.Nats;
using MarketDataFeed.Tcp;
using NATS.Client.Core;
using NATS.Extensions.Microsoft.DependencyInjection;

var builder = Host.CreateApplicationBuilder(args);

// Configuration
var config = new MarketDataFeedConfig
{
    GlimpseEndpoints = Environment.GetEnvironmentVariable("GLIMPSE_ENDPOINTS") ?? "",
    GlimpseUser = Environment.GetEnvironmentVariable("GLIMPSE_USER") ?? "",
    GlimpsePass = Environment.GetEnvironmentVariable("GLIMPSE_PASS") ?? "",
    MdfEndpoints = Environment.GetEnvironmentVariable("MDF_ENDPOINTS") ?? "",
    MdfUser = Environment.GetEnvironmentVariable("MDF_USER") ?? "",
    MdfPass = Environment.GetEnvironmentVariable("MDF_PASS") ?? "",
    NatsUrl = Environment.GetEnvironmentVariable("NATS_URL") ?? MarketDataFeedConfig.DefaultNatsUrl,
    NatsStream = Environment.GetEnvironmentVariable("NATS_STREAM") ?? MarketDataFeedConfig.DefaultNatsStream,
    ReconnectDelayMs = int.TryParse(Environment.GetEnvironmentVariable("RECONNECT_DELAY_MS"), out var rd) ? rd : MarketDataFeedConfig.DefaultReconnectDelayMs,
    SocketBufferSize = int.TryParse(Environment.GetEnvironmentVariable("SOCKET_BUFFER_SIZE"), out var sb) ? sb : MarketDataFeedConfig.DefaultSocketBufferSize,
};

builder.Services.AddSingleton(config);

// NATS connection
builder.Services.AddNatsClient();

// TCP connector
builder.Services.AddSingleton<ITcpConnector, TcpConnector>();

// ITCH publisher
builder.Services.AddSingleton<IItchPublisher>(sp =>
{
    var conn = sp.GetRequiredService<INatsConnection>();
    return new ItchPublisher(conn, config.NatsStream);
});

// Services
builder.Services.AddSingleton<GlimpseService>();
builder.Services.AddSingleton<MdfService>();

// Background service
builder.Services.AddHostedService<MarketDataFeedService>();

var host = builder.Build();
host.Run();
