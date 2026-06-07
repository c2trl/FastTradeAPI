namespace FastTrade.MarketDataFeed.Publishing;

/// <summary>
/// Carries an ITCH message payload as a reference-counted view into a <see cref="SharedBuffer"/>.
///
/// Construction:
/// <list type="bullet">
///   <item><description><see cref="Create"/> — copies data into a dedicated buffer (cold path).</description></item>
///   <item><description><see cref="Wrap"/> — takes a <see cref="BufferSlice"/> ref into a shared buffer, zero copy (hot path).</description></item>
/// </list>
///
/// The receiver MUST call <see cref="ReleaseSlice"/> to release the buffer reference.
/// </summary>
internal readonly struct PayloadMessage
{
    private readonly byte[]? _ownedBuffer; // non-null for Create path
    private readonly BufferSlice _slice;   // valid for Wrap path
    private readonly bool _isSlice;        // true when Wrap was used

    public readonly int Length;
    public readonly byte MessageType;

    private PayloadMessage(byte messageType, byte[] buffer, int length)
    {
        _ownedBuffer = buffer;
        _isSlice = false;
        _slice = default;
        Length = length;
        MessageType = messageType;
    }

    private PayloadMessage(byte messageType, BufferSlice slice)
    {
        _ownedBuffer = null;
        _isSlice = true;
        _slice = slice;
        Length = slice.Length;
        MessageType = messageType;
    }

    /// <summary>
    /// Creates by copying payload into a dedicated rented buffer. Cold path only.
    /// </summary>
    public static PayloadMessage Create(byte messageType, ReadOnlySpan<byte> payload)
    {
        var buffer = System.Buffers.ArrayPool<byte>.Shared.Rent(payload.Length);
        payload.CopyTo(buffer);
        return new PayloadMessage(messageType, buffer, payload.Length);
    }

    /// <summary>
    /// Wraps a BufferSlice into a shared buffer. Zero copy — hot path.
    /// The slice holds a reference to the shared buffer.
    /// </summary>
    public static PayloadMessage Wrap(byte messageType, BufferSlice slice)
    {
        return new PayloadMessage(messageType, slice);
    }

    /// <summary>
    /// Payload bytes as a span. Valid only during the calling scope.
    /// </summary>
    public ReadOnlySpan<byte> Payload => _isSlice ? _slice.Span : _ownedBuffer.AsSpan(0, Length);

    /// <summary>
    /// Payload bytes as memory, safe for async operations during the caller's scope.
    /// The underlying buffer is only valid while the ref count is held.
    /// </summary>
    public ReadOnlyMemory<byte> PayloadMemory => _isSlice ? _slice.Memory : _ownedBuffer.AsMemory(0, Length);

    /// <summary>
    /// Releases the shared buffer reference. Call after consuming the payload.
    /// </summary>
    public void ReleaseSlice()
    {
        if (_isSlice)
            _slice.Release();
    }
}
