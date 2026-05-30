using MarketDataFeed.Configuration;

namespace MarketDataFeed.Tests.Configuration;

public class MarketDataFeedConfigTests
{
    [Fact]
    public void Config_HasCorrectDefaultValues()
    {
        var config = new MarketDataFeedConfig
        {
            GlimpseEndpoints = "host1:1234",
            GlimpseUser = "user",
            GlimpsePass = "pass",
            MdfEndpoints = "host2:5678",
            MdfUser = "mdfuser",
            MdfPass = "mdfpass",
        };

        Assert.Equal("nats://localhost:4222", config.NatsUrl);
        Assert.Equal("itch-marketdata", config.NatsStream);
        Assert.Equal(5000, config.ReconnectDelayMs);
        Assert.Equal(65536, config.SocketBufferSize);
    }

    [Fact]
    public void Config_CustomValues_Applied()
    {
        var config = new MarketDataFeedConfig
        {
            GlimpseEndpoints = "primary:1234,dr1:1234,dr2:1234",
            GlimpseUser = "glimpse-user",
            GlimpsePass = "glimpse-secret",
            MdfEndpoints = "mdf-primary:5678,mdf-dr1:5678",
            MdfUser = "mdf-user",
            MdfPass = "mdf-secret",
            NatsUrl = "nats://my-nats:4222",
            NatsStream = "custom-stream",
            ReconnectDelayMs = 3000,
            SocketBufferSize = 131072,
        };

        Assert.Equal("nats://my-nats:4222", config.NatsUrl);
        Assert.Equal("custom-stream", config.NatsStream);
        Assert.Equal(3000, config.ReconnectDelayMs);
        Assert.Equal(131072, config.SocketBufferSize);

        var glimpseEndpoints = config.GetGlimpseEndpoints().ToArray();
        Assert.Equal(3, glimpseEndpoints.Length);
        Assert.Equal("primary", glimpseEndpoints[0].Host);
        Assert.Equal(1234, glimpseEndpoints[0].Port);

        var mdfEndpoints = config.GetMdfEndpoints().ToArray();
        Assert.Equal(2, mdfEndpoints.Length);
        Assert.Equal("mdf-primary", mdfEndpoints[0].Host);
        Assert.Equal(5678, mdfEndpoints[0].Port);
    }

    [Fact]
    public void Config_EndpointParsing_HandlesSingleEndpoint()
    {
        var config = new MarketDataFeedConfig
        {
            GlimpseEndpoints = "single:9999",
            GlimpseUser = "u",
            GlimpsePass = "p",
            MdfEndpoints = "single:9999",
            MdfUser = "u",
            MdfPass = "p",
        };

        var endpoints = config.GetGlimpseEndpoints().ToArray();
        Assert.Single(endpoints);
        Assert.Equal("single", endpoints[0].Host);
        Assert.Equal(9999, endpoints[0].Port);
    }

    [Fact]
    public void Config_MissingEndpoints_Throws()
    {
        var config = new MarketDataFeedConfig
        {
            GlimpseUser = "u",
            GlimpsePass = "p",
            MdfUser = "u",
            MdfPass = "p",
        };

        Assert.Throws<InvalidOperationException>(() => config.GetGlimpseEndpoints());
        Assert.Throws<InvalidOperationException>(() => config.GetMdfEndpoints());
    }
}

public class SessionStateTests
{
    [Fact]
    public void SessionState_StartsEmpty()
    {
        var state = new SessionState();
        Assert.Equal(0, state.SequenceNumber);
        Assert.Null(state.SessionId);
    }

    [Fact]
    public void SessionState_Update_SetsValues()
    {
        var state = new SessionState();
        state.Update("SESSION1", 42);

        Assert.Equal("SESSION1", state.SessionId);
        Assert.Equal(42, state.SequenceNumber);
    }

    [Fact]
    public void SessionState_UpdateSequenceNumber_OnlyUpdatesSequence()
    {
        var state = new SessionState();
        state.Update("SESSION1", 42);
        state.UpdateSequenceNumber(100);

        Assert.Equal("SESSION1", state.SessionId);
        Assert.Equal(100, state.SequenceNumber);
    }

    [Fact]
    public void SessionState_Reset_ClearsValues()
    {
        var state = new SessionState();
        state.Update("SESSION1", 42);
        state.Reset();

        Assert.Equal(0, state.SequenceNumber);
        Assert.Null(state.SessionId);
    }
}
