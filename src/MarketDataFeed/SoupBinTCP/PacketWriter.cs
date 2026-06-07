using System.Buffers.Binary;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Builds SoupBinTCP client → server packet frames.
/// All methods write into a provided span and return the number of bytes written.
/// </summary>
internal static class PacketWriter
{
    /// <summary>
    /// Writes a Client Heartbeat ('R') packet with empty payload.
    /// Frame: [2 length][1 type] = 3 bytes total.
    /// </summary>
    public static int WriteHeartbeat(Span<byte> buffer)
    {
        BinaryPrimitives.WriteUInt16BigEndian(buffer, 1); // length = 1 (just type byte)
        buffer[2] = PacketType.ClientHeartbeat;
        return 3;
    }

    /// <summary>
    /// Writes a Logout Request ('O') packet with empty payload.
    /// Frame: [2 length][1 type] = 3 bytes total.
    /// </summary>
    public static int WriteLogout(Span<byte> buffer)
    {
        BinaryPrimitives.WriteUInt16BigEndian(buffer, 1); // length = 1 (just type byte)
        buffer[2] = PacketType.LogoutRequest;
        return 3;
    }

    /// <summary>
    /// Writes a frame with a generic payload. Used for Login Request.
    /// Payload should already include the type byte at position 0.
    /// </summary>
    public static int WriteFrame(Span<byte> buffer, byte packetType, ReadOnlySpan<byte> payload)
    {
        // Length = type byte (1) + payload
        int frameLength = 1 + payload.Length;
        BinaryPrimitives.WriteUInt16BigEndian(buffer, (ushort)frameLength);
        buffer[2] = packetType;
        payload.CopyTo(buffer.Slice(3));
        return 2 + frameLength;
    }
}
