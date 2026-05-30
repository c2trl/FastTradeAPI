using System.Buffers.Text;
using System.Text;

namespace MarketDataFeed.SoupBinTcp;

/// <summary>
/// Builds and parses SoupBinTCP login packets.
/// </summary>
public static class LoginHandler
{
    /// <summary>
    /// Creates the 46-byte Login Request payload.
    /// Fields are ASCII, space-padded as specified.
    /// </summary>
    public static byte[] CreateLoginRequestPayload(
        string username, string password, string session, long sequenceNumber)
    {
        if (username.Length < 6)
            throw new ArgumentException("Username must be at least 6 characters.", nameof(username));
        if (password.Length < 10)
            throw new ArgumentException("Password must be at least 10 characters.", nameof(password));

        var payload = new byte[46];
        Encoding.ASCII.GetBytes(username.PadRight(6).AsSpan(0, 6), payload.AsSpan(0, 6));
        Encoding.ASCII.GetBytes(password.PadRight(10).AsSpan(0, 10), payload.AsSpan(6, 10));
        Encoding.ASCII.GetBytes(session.PadRight(10).AsSpan(0, 10), payload.AsSpan(16, 10));

        // Sequence number: 20 chars, left-padded with spaces
        var seqStr = sequenceNumber.ToString().PadLeft(20, ' ');
        Encoding.ASCII.GetBytes(seqStr.AsSpan(0, 20), payload.AsSpan(26, 20));

        return payload;
    }

    /// <summary>
    /// Parses a Login Accepted ('A') payload.
    /// Returns session ID (trimmed) and the next sequence number.
    /// </summary>
    public static bool TryParseLoginAccepted(
        ReadOnlyMemory<byte> payload, out string sessionId, out long sequenceNumber)
    {
        sessionId = string.Empty;
        sequenceNumber = 0;

        if (payload.Length < 30)
            return false;

        var span = payload.Span;
        sessionId = Encoding.ASCII.GetString(span[..10]).TrimEnd();
        var seqStr = Encoding.ASCII.GetString(span.Slice(10, 20)).Trim();
        return long.TryParse(seqStr, out sequenceNumber);
    }

    /// <summary>
    /// Parses a Login Rejected ('J') payload.
    /// Returns the single-byte reject code.
    /// </summary>
    public static bool TryParseLoginRejected(ReadOnlyMemory<byte> payload, out byte rejectCode)
    {
        rejectCode = 0;
        if (payload.Length < 1)
            return false;
        rejectCode = payload.Span[0];
        return true;
    }

    /// <summary>
    /// Parses an End-of-Snapshot 'G' message embedded inside an 'S' packet payload.
    /// Format: [1 byte 'G'] [20 bytes ASCII sequence number, left-justified space-padded].
    /// </summary>
    public static bool TryParseEndOfSnapshot(ReadOnlyMemory<byte> payload, out long sequenceNumber)
    {
        sequenceNumber = 0;

        if (payload.Length < 21)
            return false;

        if (payload.Span[0] != (byte)'G')
            return false;

        var seqStr = Encoding.ASCII.GetString(payload.Span.Slice(1, 20)).Trim();
        return long.TryParse(seqStr, out sequenceNumber);
    }

    /// <summary>
    /// Builds a complete Login Request packet (2-byte length header + type byte + 46-byte payload).
    /// </summary>
    public static byte[] BuildLoginRequestPacket(
        string username, string password, string session, long sequenceNumber)
    {
        var payload = CreateLoginRequestPayload(username, password, session, sequenceNumber);
        var packet = new byte[2 + 1 + payload.Length];
        var totalLen = (ushort)(1 + payload.Length);
        packet[0] = (byte)(totalLen >> 8);
        packet[1] = (byte)totalLen;
        packet[2] = SoupBinTcpPacketType.LoginRequest;
        payload.CopyTo(packet, 3);
        return packet;
    }
}
