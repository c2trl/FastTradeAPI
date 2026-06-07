using System.Buffers;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// A reference-counted pooled buffer. Multiple <see cref="BufferSlice"/> views
/// may reference the same buffer. The underlying array is returned to the pool
/// only after the last reference is released.
///
/// Design matches AGENTS.md Buffer Management Design:
/// - Shared buffer may contain multiple messages.
/// - Messages are lightweight views into the shared buffer.
/// - Buffer lifetime is managed separately from message lifetime.
/// - Buffer recycled only after all references are released.
/// </summary>
internal sealed class SharedBuffer
{
    private byte[] _buffer;
    private int _refCount;
    private int _capacity;

    public SharedBuffer(int capacity)
    {
        _capacity = capacity;
        _buffer = ArrayPool<byte>.Shared.Rent(capacity);
        _refCount = 1; // initial reference owned by the reader
    }

    /// <summary>
    /// Returns the addressable memory. May be larger than <see cref="Capacity"/> due to pool rounding.
    /// </summary>
    public Memory<byte> Memory => _buffer;

    /// <summary>Capacity requested at construction.</summary>
    public int Capacity => _capacity;

    /// <summary>
    /// Creates a slice view that holds a reference to this buffer.
    /// The caller MUST call <see cref="BufferSlice.Release"/> when done.
    /// </summary>
    public BufferSlice Slice(int offset, int length)
    {
        Interlocked.Increment(ref _refCount);
        return new BufferSlice(this, offset, length);
    }

    /// <summary>
    /// Releases this instance's reference and returns the buffer to pool.
    /// Call once when the reader is done with the buffer.
    /// </summary>
    public void Release()
    {
        var buf = Interlocked.Exchange(ref _buffer, null!);
        if (buf == null) return;

        // If no outstanding slices, return to pool immediately.
        // Otherwise the last Unref() call handles it.
        if (Interlocked.Decrement(ref _refCount) <= 0)
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }

    /// <summary>
    /// Called by a BufferSlice when it's released. Decrements ref count.
    /// When it hits 0, returns the buffer to pool.
    /// </summary>
    internal void Unref()
    {
        // This should not be called concurrently with Release() for the same buffer.
        // Slices are released on the NATS publisher side (single consumer),
        // while Release() is called on the TCP reader side (single producer).
        if (Interlocked.Decrement(ref _refCount) <= 0)
        {
            var buf = Interlocked.Exchange(ref _buffer, null!);
            if (buf != null)
                ArrayPool<byte>.Shared.Return(buf);
        }
    }
}

/// <summary>
/// A slice view into a <see cref="SharedBuffer"/> with a reference.
/// Dispose/Release to decrement the buffer's ref count.
/// </summary>
internal readonly struct BufferSlice
{
    private readonly SharedBuffer _owner;
    public readonly int Offset;
    public readonly int Length;

    internal BufferSlice(SharedBuffer owner, int offset, int length)
    {
        _owner = owner;
        Offset = offset;
        Length = length;
    }

    public ReadOnlySpan<byte> Span => _owner.Memory.Span.Slice(Offset, Length);
    public ReadOnlyMemory<byte> Memory => _owner.Memory.Slice(Offset, Length);

    /// <summary>
    /// Releases the reference, allowing the shared buffer to be recycled
    /// once all references are released.
    /// </summary>
    public void Release() => _owner.Unref();
}
