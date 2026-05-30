using System.Net;

namespace MarketDataFeed.Configuration;

/// <summary>
/// Configuration model for MarketDataFeed.
/// All properties are bound from environment variables.
/// </summary>
public class MarketDataFeedConfig
{
    public const string DefaultNatsUrl = "nats://localhost:4222";
    public const string DefaultNatsStream = "itch-marketdata";
    public const int DefaultReconnectDelayMs = 5000;
    public const int DefaultSocketBufferSize = 65536;

    public string GlimpseEndpoints { get; set; } = string.Empty;
    public string GlimpseUser { get; set; } = string.Empty;
    public string GlimpsePass { get; set; } = string.Empty;
    public string MdfEndpoints { get; set; } = string.Empty;
    public string MdfUser { get; set; } = string.Empty;
    public string MdfPass { get; set; } = string.Empty;
    public string NatsUrl { get; set; } = DefaultNatsUrl;
    public string NatsStream { get; set; } = DefaultNatsStream;
    public int ReconnectDelayMs { get; set; } = DefaultReconnectDelayMs;
    public int SocketBufferSize { get; set; } = DefaultSocketBufferSize;

    public IEnumerable<DnsEndPoint> GetGlimpseEndpoints()
    {
        if (string.IsNullOrWhiteSpace(GlimpseEndpoints))
            throw new InvalidOperationException("GLIMPSE_ENDPOINTS is not configured.");
        return ParseEndpoints(GlimpseEndpoints);
    }

    public IEnumerable<DnsEndPoint> GetMdfEndpoints()
    {
        if (string.IsNullOrWhiteSpace(MdfEndpoints))
            throw new InvalidOperationException("MDF_ENDPOINTS is not configured.");
        return ParseEndpoints(MdfEndpoints);
    }

    private static IEnumerable<DnsEndPoint> ParseEndpoints(string csv)
    {
        foreach (var entry in csv.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var parts = entry.Split(':', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            if (parts.Length != 2 || !int.TryParse(parts[1], out var port))
                throw new FormatException($"Invalid endpoint format: '{entry}'. Expected 'host:port'.");
            yield return new DnsEndPoint(parts[0], port);
        }
    }
}

/// <summary>
/// Tracks current SoupBinTCP session state.
/// </summary>
public class SessionState
{
    public string? SessionId { get; private set; }
    public long SequenceNumber { get; private set; }

    public void Update(string sessionId, long sequenceNumber)
    {
        SessionId = sessionId;
        SequenceNumber = sequenceNumber;
    }

    public void UpdateSequenceNumber(long sequenceNumber)
    {
        SequenceNumber = sequenceNumber;
    }

    public void Reset()
    {
        SessionId = null;
        SequenceNumber = 0;
    }
}
