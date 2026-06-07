using System.Buffers.Binary;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Stateless SoupBinTCP frame parser. Operates on a provided span — no internal buffer.
/// Advances the input span and offset tracker past consumed bytes.
/// </summary>
internal static class SoupBinTcpFrameReader
{
    /// <summary>
    /// Tries to read one complete frame from the beginning of <paramref name="data"/>.
    /// On success, advances <paramref name="data"/> and <paramref name="bufferOffset"/>
    /// past the consumed bytes.
    /// <paramref name="bufferOffset"/> is the position of <paramref name="data"/>[0]
    /// within the containing buffer.
    /// Returns false if a complete frame is not yet available.
    /// </summary>
    public static bool TryReadFrame(
        ref ReadOnlySpan<byte> data,
        ref int bufferOffset,
        out byte packetType,
        out int payloadOffset,
        out int payloadLength)
    {
        if (data.Length < 3)
        {
            packetType = 0;
            payloadOffset = 0;
            payloadLength = 0;
            return false;
        }

        ushort frameLen = BinaryPrimitives.ReadUInt16BigEndian(data);

        // Minimum frame: length 1 (type byte only)
        if (frameLen < 1)
        {
            packetType = 0;
            payloadOffset = 0;
            payloadLength = 0;
            return false;
        }

        int totalFrameSize = 2 + frameLen;

        if (data.Length < totalFrameSize)
        {
            packetType = 0;
            payloadOffset = 0;
            payloadLength = 0;
            return false;
        }

        packetType = data[2];
        payloadLength = frameLen - 1;
        payloadOffset = bufferOffset + 3;

        data = data.Slice(totalFrameSize);
        bufferOffset += totalFrameSize;

        return true;
    }
}
