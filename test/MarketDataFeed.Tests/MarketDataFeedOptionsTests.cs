namespace FastTrade.MarketDataFeed.Tests;

public class MarketDataFeedOptionsTests
{
    private static readonly SemaphoreSlim EnvSemaphore = new(1, 1);

    private const string GlimpseEndpoints = "GLIMPSE_ENDPOINTS";
    private const string GlimpseUser = "GLIMPSE_USER";
    private const string GlimpsePass = "GLIMPSE_PASS";
    private const string MdfEndpoints = "MDF_ENDPOINTS";
    private const string MdfUser = "MDF_USER";
    private const string MdfPass = "MDF_PASS";

    private async Task WithEnvLock(Func<Task> fn)
    {
        await EnvSemaphore.WaitAsync();
        try { await fn(); }
        finally { EnvSemaphore.Release(); }
    }

    [Test]
    public async Task LoadFromEnvironment_ReturnsNull_WhenRequiredVarsMissing()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options).IsNull();
        });
    }

    [Test]
    public async Task LoadFromEnvironment_ReturnsOptions_WhenAllRequiredPresent()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();

            await Assert.That(options).IsNotNull();
            await Assert.That(options!.GlimpseEndpoints).IsEquivalentTo(["host1:9000", "host2:9000"]);
            await Assert.That(options.GlimpseUser).IsEqualTo("testuser");
            await Assert.That(options.GlimpsePass).IsEqualTo("testpass");
            await Assert.That(options.MdfEndpoints).IsEquivalentTo(["mdf1:9100"]);
            await Assert.That(options.MdfUser).IsEqualTo("mdfuser");
            await Assert.That(options.MdfPass).IsEqualTo("mdfpass");
            await Assert.That(options.NatsUrl).IsEqualTo("nats://localhost:4222");
            await Assert.That(options.NatsStream).IsEqualTo("itch-marketdata");
        });
    }

    [Test]
    public async Task LoadFromEnvironment_ParsesOptionalNatsUrl()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("NATS_URL", "nats://custom:4222");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.NatsUrl).IsEqualTo("nats://custom:4222");
        });
    }

    [Test]
    public async Task LoadFromEnvironment_ParsesOptionalNatsStream()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("NATS_STREAM", "custom-stream");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.NatsStream).IsEqualTo("custom-stream");
        });
    }

    [Test]
    public async Task LoadFromEnvironment_ParsesReconnectDelay()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("RECONNECT_DELAY_MS", "10000");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.ReconnectDelayMs).IsEqualTo(10000);
        });
    }

    [Test]
    public async Task LoadFromEnvironment_RejectsInvalidReconnectDelay()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("RECONNECT_DELAY_MS", "invalid");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.ReconnectDelayMs).IsEqualTo(5000);
        });
    }

    [Test]
    public async Task LoadFromEnvironment_RejectsNegativeReconnectDelay()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("RECONNECT_DELAY_MS", "-1");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.ReconnectDelayMs).IsEqualTo(5000);
        });
    }

    [Test]
    public async Task LoadFromEnvironment_ParsesSocketBufferSize()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("SOCKET_BUFFER_SIZE", "131072");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.SocketBufferSize).IsEqualTo(131072);
        });
    }

    [Test]
    public async Task LoadFromEnvironment_RejectsBufferBelowMinimum()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable("SOCKET_BUFFER_SIZE", "100");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();
            await Assert.That(options!.SocketBufferSize).IsEqualTo(65536);
        });
    }

    [Test]
    public async Task LoadFromEnvironment_TrimsWhitespace()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            Environment.SetEnvironmentVariable(GlimpseEndpoints, " a:1 , b:2 ");
            Environment.SetEnvironmentVariable(GlimpseUser, " user ");
            Environment.SetEnvironmentVariable(GlimpsePass, " pass ");
            Environment.SetEnvironmentVariable(MdfEndpoints, " c:3 ");
            Environment.SetEnvironmentVariable(MdfUser, " mdfu ");
            Environment.SetEnvironmentVariable(MdfPass, " mdfp ");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();

            await Assert.That(options!.GlimpseUser).IsEqualTo("user");
            await Assert.That(options.GlimpsePass).IsEqualTo("pass");
            await Assert.That(options.MdfUser).IsEqualTo("mdfu");
        });
    }

    [Test]
    public async Task SplitEndpoints_SplitsAndTrims()
    {
        await WithEnvLock(async () =>
        {
            ClearEnvVars();
            SetRequiredVars();
            Environment.SetEnvironmentVariable(GlimpseEndpoints, "192.168.1.1:9000, 10.0.0.1:9001 , host:port");

            var options = Configuration.MarketDataFeedOptions.LoadFromEnvironment();

            await Assert.That(options!.GlimpseEndpoints.Length).IsEqualTo(3);
            await Assert.That(options.GlimpseEndpoints[0]).IsEqualTo("192.168.1.1:9000");
            await Assert.That(options.GlimpseEndpoints[1]).IsEqualTo("10.0.0.1:9001");
            await Assert.That(options.GlimpseEndpoints[2]).IsEqualTo("host:port");
        });
    }

    private static void ClearEnvVars()
    {
        Environment.SetEnvironmentVariable(GlimpseEndpoints, null);
        Environment.SetEnvironmentVariable(GlimpseUser, null);
        Environment.SetEnvironmentVariable(GlimpsePass, null);
        Environment.SetEnvironmentVariable(MdfEndpoints, null);
        Environment.SetEnvironmentVariable(MdfUser, null);
        Environment.SetEnvironmentVariable(MdfPass, null);
        Environment.SetEnvironmentVariable("NATS_URL", null);
        Environment.SetEnvironmentVariable("NATS_STREAM", null);
        Environment.SetEnvironmentVariable("RECONNECT_DELAY_MS", null);
        Environment.SetEnvironmentVariable("SOCKET_BUFFER_SIZE", null);
    }

    private static void SetRequiredVars()
    {
        Environment.SetEnvironmentVariable(GlimpseEndpoints, "host1:9000, host2:9000");
        Environment.SetEnvironmentVariable(GlimpseUser, "testuser");
        Environment.SetEnvironmentVariable(GlimpsePass, "testpass");
        Environment.SetEnvironmentVariable(MdfEndpoints, "mdf1:9100");
        Environment.SetEnvironmentVariable(MdfUser, "mdfuser");
        Environment.SetEnvironmentVariable(MdfPass, "mdfpass");
    }
}
