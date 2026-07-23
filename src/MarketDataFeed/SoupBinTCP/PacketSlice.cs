namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Lightweight offset+length into a BufferRental's byte array.
/// No reference to the buffer — resolved through batch.GetViewPayload().
/// </summary>
internal readonly record struct PacketView(ushort Offset, ushort Length);
