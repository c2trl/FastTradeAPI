namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Zero-alloc slice over a BufferRental. Pure Interlocked pattern.
/// Dispose() decrements RefCount atomically. Whoever hits 0 returns buffer.
/// </summary>
internal readonly struct PacketSlice : IDisposable
{
    private readonly BufferRental _rental;
    private readonly ReadOnlyMemory<byte> _payload;

    public PacketSlice(BufferRental rental, ReadOnlyMemory<byte> payload)
    {
        rental.AddRef();
        _rental = rental;
        _payload = payload;
    }

    public ReadOnlyMemory<byte> Payload => _payload;

    /// <summary>
    /// Atomically decrement RefCount. If this brings it to 0, return buffer to pool.
    /// </summary>
    public void Dispose()
    {
        _rental.Dispose();
    }
}
