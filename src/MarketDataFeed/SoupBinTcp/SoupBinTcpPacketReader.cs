using System.Buffers.Binary;

namespace MarketDataFeed.SoupBinTcp;

/// <summary>
/// Result of a SoupBinTCP packet parse operation.
/// </summary>
public readonly struct SoupBinTcpPacket
{
    public SoupBinTcpPacket(byte packetType, ReadOnlyMemory<byte> payload, int totalLength)
    {
        PacketType = packetType;
        Payload = payload;
        Length = totalLength;
    }

    /// <summary>Packet type byte.</summary>
    public byte PacketType { get; }

    /// <summary>Payload (content after the type byte).</summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>Total packet length in bytes (2 header + 1 type + payload).</summary>
    public int Length { get; }
}

/// <summary>
/// Zero-alloc parser for SoupBinTCP framing.
/// Parses big-endian 2-byte length prefix + 1-byte type + variable payload.
/// </summary>
public struct SoupBinTcpPacketReader
{
    /// <summary>
    /// Attempt to parse a single SoupBinTCP packet from the given buffer.
    /// </summary>
    /// <param name="buffer">Available data (may contain multiple packets).</param>
    /// <param name="packet">The parsed packet on success.</param>
    /// <returns>True if a complete packet was parsed.</returns>
    public bool TryReadPacket(ReadOnlyMemory<byte> buffer, out SoupBinTcpPacket packet)
    {
        packet = default;

        if (buffer.Length < 3)
            return false;

        // Big-endian 2-byte length: counts bytes after the length field
        var length = BinaryPrimitives.ReadUInt16BigEndian(buffer.Span);
        var totalLength = 2 + length; // 2 header bytes + length value

        if (buffer.Length < totalLength)
            return false;

        var typeByte = buffer.Span[2];
        var payloadLength = length - 1; // length includes the type byte
        var payload = payloadLength > 0
            ? buffer.Slice(3, payloadLength)
            : ReadOnlyMemory<byte>.Empty;

        packet = new SoupBinTcpPacket(typeByte, payload, totalLength);
        return true;
    }
}
