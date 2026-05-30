using System.Text;
using MarketDataFeed.SoupBinTcp;

namespace MarketDataFeed.Tests.SoupBinTcp;

public class LoginHandlerTests
{
    [Fact]
    public void CreateLoginRequest_BuildsCorrectPayload()
    {
        var username = "38O03 ";
        var password = "E8avkM?1  ";
        const string session = "";
        const long sequenceNumber = 1;
        var payload = LoginHandler.CreateLoginRequestPayload(username, password, session, sequenceNumber);

        Assert.Equal(46, payload.Length);

        var m = payload.AsMemory();
        Assert.Equal("38O03 ", Encoding.ASCII.GetString(m[..6].Span));
        Assert.Equal("E8avkM?1  ", Encoding.ASCII.GetString(m.Slice(6, 10).Span));
        Assert.Equal("          ", Encoding.ASCII.GetString(m.Slice(16, 10).Span)); // all spaces = join current
        Assert.Equal("                   1", Encoding.ASCII.GetString(m.Slice(26, 20).Span)); // 19 spaces + "1"
    }

    [Theory]
    [InlineData("user  ", "password  ", "", 0)]
    [InlineData("abcdef", "1234567890", "SESS123456", 99999)]
    [InlineData("test  ", "test      ", "          ", 42)]
    public void CreateLoginRequest_PaddingCorrect(
        string username, string password, string session, long seqNumber)
    {
        var payload = LoginHandler.CreateLoginRequestPayload(username, password, session, seqNumber);
        Assert.Equal(46, payload.Length);

        var m = payload.AsMemory();
        Assert.Equal(username[..6], Encoding.ASCII.GetString(m[..6].Span));
        Assert.Equal(password[..10], Encoding.ASCII.GetString(m.Slice(6, 10).Span));
        Assert.Equal(session.PadRight(10)[..10], Encoding.ASCII.GetString(m.Slice(16, 10).Span));

        // Sequence: 20 chars, left-padded with spaces
        var seqField = Encoding.ASCII.GetString(m.Slice(26, 20).Span);
        Assert.Equal(seqNumber.ToString().PadLeft(20, ' '), seqField);
    }

    [Fact]
    public void CreateLoginRequest_ShortUsername_Throws()
    {
        Assert.Throws<ArgumentException>(() =>
            LoginHandler.CreateLoginRequestPayload("ab", "password  ", "", 1));
    }

    [Fact]
    public void CreateLoginRequest_ShortPassword_Throws()
    {
        Assert.Throws<ArgumentException>(() =>
            LoginHandler.CreateLoginRequestPayload("user  ", "short", "", 1));
    }

    [Fact]
    public void TryParseLoginAccepted_ValidPayload_Succeeds()
    {
        var payload = new byte[30];
        Encoding.ASCII.GetBytes("SESSION01 ".PadRight(10)).CopyTo(payload, 0);
        Encoding.ASCII.GetBytes("00000000000000001000".PadLeft(20)).CopyTo(payload, 10);

        var result = LoginHandler.TryParseLoginAccepted(payload, out var parsedSession, out var parsedSeq);

        Assert.True(result);
        Assert.Equal("SESSION01", parsedSession);
        Assert.Equal(1000, parsedSeq);
    }

    [Fact]
    public void TryParseLoginAccepted_ShortPayload_ReturnsFalse()
    {
        var payload = new byte[20];

        var result = LoginHandler.TryParseLoginAccepted(payload, out _, out _);

        Assert.False(result);
    }

    [Fact]
    public void TryParseLoginRejected_ValidPayload_ReturnsCode()
    {
        var payload = new byte[] { (byte)'A' };

        var result = LoginHandler.TryParseLoginRejected(payload, out var code);

        Assert.True(result);
        Assert.Equal((byte)'A', code);
    }

    [Fact]
    public void TryParseLoginRejected_EmptyPayload_ReturnsFalse()
    {
        var result = LoginHandler.TryParseLoginRejected(ReadOnlyMemory<byte>.Empty, out _);

        Assert.False(result);
    }

    [Fact]
    public void TryParseEndOfSnapshot_ValidPayload_Succeeds()
    {
        var payload = new byte[21];
        payload[0] = (byte)'G';
        Encoding.ASCII.GetBytes("00000000000000123456".PadLeft(20)).CopyTo(payload, 1);

        var result = LoginHandler.TryParseEndOfSnapshot(payload, out var sequenceNumber);

        Assert.True(result);
        Assert.Equal(123456, sequenceNumber);
    }

    [Fact]
    public void TryParseEndOfSnapshot_WrongType_ReturnsFalse()
    {
        var payload = new byte[21];
        payload[0] = (byte)'X'; // wrong marker
        Encoding.ASCII.GetBytes("00000000000000123456".PadLeft(20)).CopyTo(payload, 1);

        var result = LoginHandler.TryParseEndOfSnapshot(payload, out _);

        Assert.False(result);
    }

    [Fact]
    public void TryParseEndOfSnapshot_ShortPayload_ReturnsFalse()
    {
        var payload = new byte[] { (byte)'G' };

        var result = LoginHandler.TryParseEndOfSnapshot(payload, out _);

        Assert.False(result);
    }
}
