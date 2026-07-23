namespace MarketDataFeed.SoupBinTCP;

public sealed record SoupBinTcpEndpoint(string Host, int Port);

public sealed class Options
{
    public List<SoupBinTcpEndpoint> GlimpseEndpoints { get; } = new();
    public string? GlimpseUser { get; init; }
    public string? GlimpsePass { get; init; }

    public List<SoupBinTcpEndpoint> MdfEndpoints { get; } = new();
    public string? MdfUser { get; init; }
    public string? MdfPass { get; init; }

    public required string NatsUrl { get; init; }
    public required string NatsStream { get; init; }
    public required int ReconnectDelayMs { get; init; }
    public required int SocketBufferSize { get; init; }
    public required int PacketBufferSize { get; init; }
    public required string NatsStorageType { get; init; }
    public required int NatsReplicas { get; init; }
    public required int FanOutPort { get; init; }
    public required string FanOutBind { get; init; }

    public static Options FromEnv()
    {
        static List<SoupBinTcpEndpoint> ParseEndpoints(string? raw)
        {
            if (string.IsNullOrEmpty(raw)) return new();
            return raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(part =>
                {
                    var seg = part.Split(':');
                    return new SoupBinTcpEndpoint(seg[0], int.Parse(seg[1]));
                })
                .ToList();
        }

        var opts = new Options
        {
            GlimpseUser = Environment.GetEnvironmentVariable("GLIMPSE_USER"),
            GlimpsePass = Environment.GetEnvironmentVariable("GLIMPSE_PASS"),
            MdfUser = Environment.GetEnvironmentVariable("MDF_USER"),
            MdfPass = Environment.GetEnvironmentVariable("MDF_PASS"),
            NatsUrl = Environment.GetEnvironmentVariable("NATS_URL") ?? "nats://localhost:4222",
            NatsStream = Environment.GetEnvironmentVariable("NATS_STREAM") ?? "itch-marketdata",
            ReconnectDelayMs = ParseInt("RECONNECT_DELAY_MS", 5000),
            SocketBufferSize = ParseInt("SOCKET_BUFFER_SIZE", 4 * 1024 * 1024),  // 4MB buffer for OS socket recv
            PacketBufferSize = ParseInt("PACKET_BUFFER_SIZE", 65536),  // 64KB buffer for packet processing
            NatsStorageType = Environment.GetEnvironmentVariable("NATS_STORAGE_TYPE") ?? "Memory",
            NatsReplicas = ParseInt("NATS_REPLICAS", 1),
            FanOutPort = ParseInt("FANOUT_PORT", 0),  // 0 = fan-out disabled
            FanOutBind = Environment.GetEnvironmentVariable("FANOUT_BIND") ?? "0.0.0.0"
        };

        opts.GlimpseEndpoints.AddRange(ParseEndpoints(Environment.GetEnvironmentVariable("GLIMPSE_ENDPOINTS")));
        opts.MdfEndpoints.AddRange(ParseEndpoints(Environment.GetEnvironmentVariable("MDF_ENDPOINTS")));
        return opts;

        int ParseInt(string key, int fallback)
        {
            var raw = Environment.GetEnvironmentVariable(key);
            return raw is not null && int.TryParse(raw, out var val) ? val : fallback;
        }
    }
}
