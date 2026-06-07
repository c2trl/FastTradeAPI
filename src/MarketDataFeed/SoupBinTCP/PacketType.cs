namespace FastTrade.MarketDataFeed.SoupBinTcp;

/// <summary>
/// SoupBinTCP packet type bytes (server → client and client → server).
/// </summary>
internal static class PacketType
{
    // Server → Client
    public const byte LoginAccepted = (byte)'A';    // 0x41
    public const byte LoginRejected = (byte)'J';    // 0x4A
    public const byte SequencedData = (byte)'S';    // 0x53
    public const byte ServerHeartbeat = (byte)'H';  // 0x48

    // Client → Server
    public const byte LoginRequest = (byte)'L';     // 0x4C
    public const byte ClientHeartbeat = (byte)'R';  // 0x52
    public const byte LogoutRequest = (byte)'O';    // 0x4F
}
