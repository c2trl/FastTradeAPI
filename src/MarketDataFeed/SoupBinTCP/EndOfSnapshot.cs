namespace FastTrade.MarketDataFeed.SoupBinTcp;

/// <summary>
/// Parses an End-of-Snapshot 'G' message embedded in an 'S' packet payload.
/// Layout: [0]='G' + bytes [1..21) = sequence number as ASCII, space-padded.
/// </summary>
internal readonly struct EndOfSnapshot
{
    public readonly long SequenceNumber;

    private EndOfSnapshot(long sequenceNumber)
    {
        SequenceNumber = sequenceNumber;
    }

    /// <summary>
    /// Try to parse an End-of-Snapshot message from an ITCH payload.
    /// The payload is the content of an 'S' packet (first byte is ITCH type).
    /// Returns null if not an 'G' message or parse fails.
    /// </summary>
    public static EndOfSnapshot? TryParse(ReadOnlySpan<byte> soupPayload)
    {
        if (soupPayload.Length < 21)
            return null;

        if (soupPayload[0] != (byte)'G' /* EndOfSnapshot */)
            return null;

        // Bytes [1..21) = sequence number, left-justified, space-padded
        ReadOnlySpan<byte> seqBytes = soupPayload.Slice(1, 20).TrimEnd((byte)' ');
        if (seqBytes.Length == 0)
            return null;

        // ASCII digits only — fast path parse without string allocation
        long value = 0;
        for (int i = 0; i < seqBytes.Length; i++)
        {
            byte b = seqBytes[i];
            if (b < (byte)'0' || b > (byte)'9')
                return null;
            value = value * 10 + (b - (byte)'0');
        }

        return new EndOfSnapshot(value);
    }
}
