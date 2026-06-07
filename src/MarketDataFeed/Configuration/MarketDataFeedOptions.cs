namespace FastTrade.MarketDataFeed.Configuration;

/// <summary>
/// Configuration options for the MarketDataFeed service.
/// Populated from environment variables.
/// </summary>
internal sealed record MarketDataFeedOptions
{
    /// <summary>Comma-separated Glimpse endpoints (host:port).</summary>
    public string[] GlimpseEndpoints { get; init; } = [];

    /// <summary>Glimpse username.</summary>
    public string GlimpseUser { get; init; } = "";

    /// <summary>Glimpse password.</summary>
    public string GlimpsePass { get; init; } = "";

    /// <summary>Comma-separated MDF endpoints (host:port).</summary>
    public string[] MdfEndpoints { get; init; } = [];

    /// <summary>MDF username.</summary>
    public string MdfUser { get; init; } = "";

    /// <summary>MDF password.</summary>
    public string MdfPass { get; init; } = "";

    /// <summary>NATS server URL.</summary>
    public string NatsUrl { get; init; } = "nats://localhost:4222";

    /// <summary>NATS stream/subject prefix.</summary>
    public string NatsStream { get; init; } = "itch-marketdata";

    /// <summary>Delay between reconnect attempts (ms).</summary>
    public int ReconnectDelayMs { get; init; } = 5000;

    /// <summary>TCP receive buffer size.</summary>
    public int SocketBufferSize { get; init; } = 65536;

    /// <summary>
    /// Loads configuration from environment variables.
    /// Returns null if required variables are missing.
    /// </summary>
    public static MarketDataFeedOptions? LoadFromEnvironment()
    {
        var glimpseEndpoints = Environment.GetEnvironmentVariable("GLIMPSE_ENDPOINTS");
        var glimpseUser = Environment.GetEnvironmentVariable("GLIMPSE_USER");
        var glimpsePass = Environment.GetEnvironmentVariable("GLIMPSE_PASS");
        var mdfEndpoints = Environment.GetEnvironmentVariable("MDF_ENDPOINTS");
        var mdfUser = Environment.GetEnvironmentVariable("MDF_USER");
        var mdfPass = Environment.GetEnvironmentVariable("MDF_PASS");

        if (string.IsNullOrWhiteSpace(glimpseEndpoints) ||
            string.IsNullOrWhiteSpace(glimpseUser) ||
            string.IsNullOrWhiteSpace(glimpsePass) ||
            string.IsNullOrWhiteSpace(mdfEndpoints) ||
            string.IsNullOrWhiteSpace(mdfUser) ||
            string.IsNullOrWhiteSpace(mdfPass))
        {
            return null;
        }

        int TryParseDelay(string? val, int fallback) =>
            int.TryParse(val, out int parsed) && parsed > 0 ? parsed : fallback;

        int TryParseBufferSize(string? val, int fallback) =>
            int.TryParse(val, out int parsed) && parsed >= 4096 ? parsed : fallback;

        return new MarketDataFeedOptions
        {
            GlimpseEndpoints = SplitEndpoints(glimpseEndpoints),
            GlimpseUser = glimpseUser.Trim(),
            GlimpsePass = glimpsePass.Trim(),
            MdfEndpoints = SplitEndpoints(mdfEndpoints),
            MdfUser = mdfUser.Trim(),
            MdfPass = mdfPass.Trim(),
            NatsUrl = Environment.GetEnvironmentVariable("NATS_URL") ?? "nats://localhost:4222",
            NatsStream = Environment.GetEnvironmentVariable("NATS_STREAM") ?? "itch-marketdata",
            ReconnectDelayMs = TryParseDelay(Environment.GetEnvironmentVariable("RECONNECT_DELAY_MS"), 5000),
            SocketBufferSize = TryParseBufferSize(Environment.GetEnvironmentVariable("SOCKET_BUFFER_SIZE"), 65536),
        };
    }

    private static string[] SplitEndpoints(string value)
    {
        return value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    }
}
