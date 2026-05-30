using MarketDataFeed.Itch;

namespace MarketDataFeed.Tests.Itch;

public class ItchMessageTypeRegistryTests
{
    [Fact]
    public void GetSubject_KnownType_ReturnsCorrectSubject()
    {
        var registry = new ItchMessageTypeRegistry("test-stream");

        Assert.Equal("test-stream.T", registry.GetSubject((byte)'T'));
        Assert.Equal("test-stream.R", registry.GetSubject((byte)'R'));
        Assert.Equal("test-stream.e", registry.GetSubject((byte)'e'));
    }

    [Fact]
    public void GetSubject_UnknownType_ReturnsNull()
    {
        var registry = new ItchMessageTypeRegistry("test-stream");

        Assert.Null(registry.GetSubject((byte)0x00));
        Assert.Null(registry.GetSubject((byte)0xFF));
    }

    [Fact]
    public void IsKnownType_KnownType_ReturnsTrue()
    {
        var registry = new ItchMessageTypeRegistry("test-stream");

        Assert.True(registry.IsKnownType((byte)'T'));
        Assert.True(registry.IsKnownType((byte)'G'));
    }

    [Fact]
    public void IsKnownType_UnknownType_ReturnsFalse()
    {
        var registry = new ItchMessageTypeRegistry("test-stream");

        Assert.False(registry.IsKnownType((byte)0x00));
    }

    [Fact]
    public void GetSubject_DefaultStream_UsesIcthMarketData()
    {
        var registry = new ItchMessageTypeRegistry(null);

        Assert.Equal("itch-marketdata.T", registry.GetSubject((byte)'T'));
    }

    [Fact]
    public void GetSubject_EmptyStream_UsesIcthMarketData()
    {
        var registry = new ItchMessageTypeRegistry("");

        Assert.Equal("itch-marketdata.T", registry.GetSubject((byte)'T'));
    }
}
