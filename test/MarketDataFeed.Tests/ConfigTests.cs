using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

public sealed class ConfigTests : IDisposable
{
    private readonly Dictionary<string, string?> _savedEnv = new();

    public ConfigTests()
    {
        foreach (var key in _allEnvKeys)
            _savedEnv[key] = Environment.GetEnvironmentVariable(key);
    }

    public void Dispose()
    {
        foreach (var (key, val) in _savedEnv)
            Environment.SetEnvironmentVariable(key, val);
    }

    private static readonly string[] _allEnvKeys =
    [
        "GLIMPSE_ENDPOINTS", "GLIMPSE_USER", "GLIMPSE_PASS",
        "MDF_ENDPOINTS", "MDF_USER", "MDF_PASS",
        "NATS_URL", "NATS_STREAM", "RECONNECT_DELAY_MS", "SOCKET_BUFFER_SIZE",
        "NATS_STORAGE_TYPE", "NATS_REPLICAS", "FANOUT_PORT", "FANOUT_BIND",
    ];

    [Fact]
    public void FromEnv_ReadsAllEnvVars()
    {
        SetEnv("GLIMPSE_ENDPOINTS", "glimpse.set.or.th:15000,glimpse-dr.set.or.th:15002");
        SetEnv("GLIMPSE_USER", "glimpse-user");
        SetEnv("GLIMPSE_PASS", "glimpse-pass");
        SetEnv("MDF_ENDPOINTS", "mdf.set.or.th:15001,mdf-dr.set.or.th:15003");
        SetEnv("MDF_USER", "mdf-user");
        SetEnv("MDF_PASS", "mdf-pass");
        SetEnv("NATS_URL", "nats://nats-cluster:4222");
        SetEnv("NATS_STREAM", "custom-stream");
        SetEnv("RECONNECT_DELAY_MS", "3000");
        SetEnv("SOCKET_BUFFER_SIZE", "131072");
        SetEnv("NATS_STORAGE_TYPE", "File");
        SetEnv("NATS_REPLICAS", "3");
        SetEnv("FANOUT_PORT", "7000");
        SetEnv("FANOUT_BIND", "127.0.0.1");

        var opts = Options.FromEnv();

        opts.GlimpseEndpoints.Should().HaveCount(2);
        opts.GlimpseEndpoints[0].Should().Be(new SoupBinTcpEndpoint("glimpse.set.or.th", 15000));
        opts.GlimpseEndpoints[1].Should().Be(new SoupBinTcpEndpoint("glimpse-dr.set.or.th", 15002));
        opts.GlimpseUser.Should().Be("glimpse-user");
        opts.GlimpsePass.Should().Be("glimpse-pass");

        opts.MdfEndpoints.Should().HaveCount(2);
        opts.MdfEndpoints[0].Should().Be(new SoupBinTcpEndpoint("mdf.set.or.th", 15001));
        opts.MdfEndpoints[1].Should().Be(new SoupBinTcpEndpoint("mdf-dr.set.or.th", 15003));
        opts.MdfUser.Should().Be("mdf-user");
        opts.MdfPass.Should().Be("mdf-pass");

        opts.NatsUrl.Should().Be("nats://nats-cluster:4222");
        opts.NatsStream.Should().Be("custom-stream");
        opts.ReconnectDelayMs.Should().Be(3000);
        opts.SocketBufferSize.Should().Be(131072);
        opts.NatsStorageType.Should().Be("File");
        opts.NatsReplicas.Should().Be(3);
        opts.FanOutPort.Should().Be(7000);
        opts.FanOutBind.Should().Be("127.0.0.1");
    }

    [Fact]
    public void FromEnv_EmptyEndpoints_WhenVarMissing()
    {
        var opts = Options.FromEnv();

        opts.GlimpseEndpoints.Should().BeEmpty();
        opts.MdfEndpoints.Should().BeEmpty();
        opts.GlimpseUser.Should().BeNull();
        opts.MdfUser.Should().BeNull();
        opts.NatsUrl.Should().Be("nats://localhost:4222");
        opts.NatsStream.Should().Be("itch-marketdata");
        opts.ReconnectDelayMs.Should().Be(5000);
        opts.SocketBufferSize.Should().Be(4 * 1024 * 1024);
        opts.PacketBufferSize.Should().Be(65536);
        opts.NatsStorageType.Should().Be("Memory");
        opts.NatsReplicas.Should().Be(1);
        opts.FanOutPort.Should().Be(0);
        opts.FanOutBind.Should().Be("0.0.0.0");
    }

    [Fact]
    public void FromEnv_SingleEndpoint()
    {
        SetEnv("GLIMPSE_ENDPOINTS", "glimpse.set.or.th:15000");
        SetEnv("MDF_ENDPOINTS", "mdf.set.or.th:15001");

        var opts = Options.FromEnv();

        opts.GlimpseEndpoints.Should().HaveCount(1);
        opts.GlimpseEndpoints[0].Should().Be(new SoupBinTcpEndpoint("glimpse.set.or.th", 15000));
        opts.MdfEndpoints.Should().HaveCount(1);
        opts.MdfEndpoints[0].Should().Be(new SoupBinTcpEndpoint("mdf.set.or.th", 15001));
    }

    [Fact]
    public void FromEnv_ThreeEndpoints()
    {
        SetEnv("GLIMPSE_ENDPOINTS", "a:1,b:2,c:3");

        var opts = Options.FromEnv();

        opts.GlimpseEndpoints.Should().HaveCount(3);
        opts.GlimpseEndpoints[0].Should().Be(new SoupBinTcpEndpoint("a", 1));
        opts.GlimpseEndpoints[1].Should().Be(new SoupBinTcpEndpoint("b", 2));
        opts.GlimpseEndpoints[2].Should().Be(new SoupBinTcpEndpoint("c", 3));
    }

    private static void SetEnv(string key, string? value)
    {
        Environment.SetEnvironmentVariable(key, value);
    }
}
