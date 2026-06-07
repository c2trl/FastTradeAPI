namespace FastTrade.MarketDataFeed.SoupBinTcp;

/// <summary>
/// Parses a Login Rejected ('J') packet payload.
/// Layout: RejectCode(1) — ASCII: 'A' = unauthorized, 'S' = session invalid.
/// </summary>
internal readonly struct LoginRejected
{
    public readonly char RejectCode;

    private LoginRejected(char rejectCode)
    {
        RejectCode = rejectCode;
    }

    /// <summary>
    /// Try to parse a Login Rejected payload. Returns null on invalid data.
    /// </summary>
    public static LoginRejected? TryParse(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 1)
            return null;

        return new LoginRejected((char)payload[0]);
    }
}
