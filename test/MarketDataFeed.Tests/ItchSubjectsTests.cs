using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

public sealed class ItchSubjectsTests
{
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
