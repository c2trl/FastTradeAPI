using System.Buffers.Binary;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Builds a SoupBinTCP Login Request packet payload and wraps it in a frame.
/// Layout: Username(6) + Password(10) + Session(10) + SeqNum(20) — all ASCII, space-padded.
/// </summary>
internal readonly struct LoginRequest
{
    private const int UsernameLength = 6;
    private const int PasswordLength = 10;
    private const int SessionLength = 10;
    private const int SeqNumLength = 20;
    private const int PayloadLength = UsernameLength + PasswordLength + SessionLength + SeqNumLength; // 46

    public static int Write(Span<byte> destination, ReadOnlySpan<char> username, ReadOnlySpan<char> password,
        ReadOnlySpan<char> session, ReadOnlySpan<char> sequenceNumber)
    {
        int offset = 0;

        // Username: right-padded to 6
        WriteRightPadded(destination.Slice(offset, UsernameLength), username);
        offset += UsernameLength;

        // Password: right-padded to 10
        WriteRightPadded(destination.Slice(offset, PasswordLength), password);
        offset += PasswordLength;

        // Session: right-padded to 10
        WriteRightPadded(destination.Slice(offset, SessionLength), session);
        offset += SessionLength;

        // Sequence number: left-padded to 20
        WriteLeftPadded(destination.Slice(offset, SeqNumLength), sequenceNumber);
        offset += SeqNumLength;

        return offset;
    }

    /// <summary>
    /// Build the full Login Request frame (length prefix + type + payload).
    /// Returns the total frame size written to buffer.
    /// </summary>
    public static int WriteFrame(Span<byte> buffer, ReadOnlySpan<char> username, ReadOnlySpan<char> password,
        ReadOnlySpan<char> session, ReadOnlySpan<char> sequenceNumber)
    {
        int offset = 0;

        // Length placeholder (filled after payload)
        int lengthOffset = offset;
        offset += 2;

        // Packet type
        buffer[offset] = PacketType.LoginRequest;
        offset++;

        // Payload
        int payloadStart = offset;
        offset += Write(buffer.Slice(offset), username, password, session, sequenceNumber);

        // Write length (big-endian, counts type + payload)
        int payloadLength = offset - payloadStart;
        ushort length = (ushort)(payloadLength + 1); // +1 for the type byte
        BinaryPrimitives.WriteUInt16BigEndian(buffer.Slice(lengthOffset), length);

        return offset;
    }

    /// <summary>
    /// Build a full Login Request frame into a newly allocated byte array.
    /// This allocates — use only for cold path (connection setup).
    /// </summary>
    public static byte[] BuildFrame(string username, string password, string session, string sequenceNumber)
    {
        byte[] buffer = new byte[2 + 1 + PayloadLength]; // length + type + payload
        WriteFrame(buffer, username, password, session, sequenceNumber);
        return buffer;
    }

    private static void WriteRightPadded(Span<byte> dest, ReadOnlySpan<char> value)
    {
        int copyLen = Math.Min(value.Length, dest.Length);
        for (int i = 0; i < copyLen; i++)
            dest[i] = (byte)value[i];
        for (int i = copyLen; i < dest.Length; i++)
            dest[i] = (byte)' ';
    }

    private static void WriteLeftPadded(Span<byte> dest, ReadOnlySpan<char> value)
    {
        int copyLen = Math.Min(value.Length, dest.Length);
        int padLen = dest.Length - copyLen;
        for (int i = 0; i < padLen; i++)
            dest[i] = (byte)' ';
        for (int i = 0; i < copyLen; i++)
            dest[padLen + i] = (byte)value[i];
    }
}
