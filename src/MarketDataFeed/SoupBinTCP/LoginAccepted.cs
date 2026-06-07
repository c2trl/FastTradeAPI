namespace FastTrade.MarketDataFeed.SoupBinTcp;

/// <summary>
/// Parses a Login Accepted ('A') packet payload.
/// Layout: Session(10) + SequenceNumber(20) — ASCII, space-padded.
/// </summary>
internal readonly struct LoginAccepted
{
    public readonly string Session;
    public readonly long SequenceNumber;

    private LoginAccepted(string session, long sequenceNumber)
    {
        Session = session;
        SequenceNumber = sequenceNumber;
    }

    /// <summary>
    /// Try to parse a Login Accepted payload. Returns null on invalid data.
    /// This allocates strings — call on cold path only (connection setup).
    /// </summary>
    public static LoginAccepted? TryParse(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 30)
            return null;

        // Session: bytes [0..10), trim spaces
        ReadOnlySpan<byte> sessionBytes = payload[..10].TrimEnd((byte)' ');
        string session = System.Text.Encoding.ASCII.GetString(sessionBytes);

        // Sequence number: bytes [10..30), trim spaces
        ReadOnlySpan<byte> seqBytes = payload.Slice(10, 20).TrimEnd((byte)' ');
        if (!long.TryParse(System.Text.Encoding.ASCII.GetString(seqBytes), out long seqNum))
            return null;

        return new LoginAccepted(session, seqNum);
    }
}
