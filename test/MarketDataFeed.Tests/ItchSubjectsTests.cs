using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

public sealed class ItchSubjectsTests
{
    [Fact]
    public void PrecomputesAll19Types()
    {
        var s = new ItchSubjects("itch");

        // Time
        s.Seconds.Should().Be("itch.T");
        // Reference Data
        s.OrderBookDirectory.Should().Be("itch.R");
        s.ExchangeDirectory.Should().Be("itch.e");
        s.MarketDirectory.Should().Be("itch.m");
        s.ComboLegDirectory.Should().Be("itch.M");
        s.TickSizeTable.Should().Be("itch.L");
        s.PriceLimit.Should().Be("itch.k");
        // Event and State
        s.SystemEvent.Should().Be("itch.S");
        s.OrderBookState.Should().Be("itch.O");
        s.HaltInfo.Should().Be("itch.l");
        // Price
        s.MarketByPrice.Should().Be("itch.b");
        s.EquilibriumPrice.Should().Be("itch.Z");
        s.TradeTicker.Should().Be("itch.i");
        s.TradeStatistics.Should().Be("itch.I");
        s.Inav.Should().Be("itch.f");
        s.IndexPrice.Should().Be("itch.J");
        s.MarketStatistic.Should().Be("itch.g");
        s.ReferencePrice.Should().Be("itch.Q");
        s.OpenInterest.Should().Be("itch.h");
        // Glimpse
        s.EndOfSnapshot.Should().Be("itch.G");
        // Unknown
        s.Unknown.Should().Be("itch.UNKNOWN");
    }

    [Fact]
    public void Resolve_ReturnsCorrectSubject_ForAllTypes()
    {
        var s = new ItchSubjects("test");

        // Time
        s.Resolve((byte)'T').Should().Be("test.T");
        // Reference Data
        s.Resolve((byte)'R').Should().Be("test.R");
        s.Resolve((byte)'e').Should().Be("test.e");
        s.Resolve((byte)'m').Should().Be("test.m");
        s.Resolve((byte)'M').Should().Be("test.M");
        s.Resolve((byte)'L').Should().Be("test.L");
        s.Resolve((byte)'k').Should().Be("test.k");
        // Event and State
        s.Resolve((byte)'S').Should().Be("test.S");
        s.Resolve((byte)'O').Should().Be("test.O");
        s.Resolve((byte)'l').Should().Be("test.l");
        // Price
        s.Resolve((byte)'b').Should().Be("test.b");
        s.Resolve((byte)'Z').Should().Be("test.Z");
        s.Resolve((byte)'i').Should().Be("test.i");
        s.Resolve((byte)'I').Should().Be("test.I");
        s.Resolve((byte)'f').Should().Be("test.f");
        s.Resolve((byte)'J').Should().Be("test.J");
        s.Resolve((byte)'g').Should().Be("test.g");
        s.Resolve((byte)'Q').Should().Be("test.Q");
        s.Resolve((byte)'h').Should().Be("test.h");
        // Glimpse
        s.Resolve((byte)'G').Should().Be("test.G");
    }

    [Fact]
    public void Resolve_ReturnsNull_ForUnknownType()
    {
        var s = new ItchSubjects("test");

        s.Resolve((byte)'X').Should().BeNull();
        s.Resolve((byte)'x').Should().BeNull();
        s.Resolve((byte)'U').Should().BeNull();
        s.Resolve((byte)'?').Should().BeNull();
        s.Resolve((byte)0x00).Should().BeNull();
    }
}
