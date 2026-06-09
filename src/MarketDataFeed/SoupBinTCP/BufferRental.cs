using System.Buffers;
using System.Runtime.CompilerServices;

namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// BufferRental with pure Interlocked pattern.
/// RefCount starts at 1 (producer lease). Producer calls Dispose() to drop lease.
/// Consumer's PacketSlice.Dispose() drops slice ref.
/// Whoever brings RefCount to 0 calls Return(). No volatile, no MemoryBarrier.
/// </summary>
internal sealed class BufferRental : IDisposable
{
    internal byte[]? Buffer;
    private int _refCount;
    public int Length;
    
    public Memory<byte> RemainMemory
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Buffer!.AsMemory(Length);
    }

    /// <summary>Read-only view of current data (0..Length). For parsing.</summary>
    public ReadOnlyMemory<byte> ReadOnlyMemory
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Buffer!.AsMemory(0, Length);
    }

    /// <summary>Writable space after current data (Length..end). For ReceiveAsync target.</summary>
    public BufferRental(int bufferSize = 65536)
    {
        _refCount = 1; // producer lease
        Length = 0;
        Buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
    }

    /// <summary>For testing/benchmark: wrap existing buffer with given initial ref count.</summary>
    internal BufferRental(byte[] buffer, int refCount)
    {
        _refCount = refCount;
        Length = 0;
        Buffer = buffer;
    }

    public void CopyLeftover(ReadOnlySpan<byte> leftover)
    {
        if (Buffer is null) return; // already returned to pool — no-op
        leftover.CopyTo(Buffer);
        Length = leftover.Length;
    }

    /// <summary>Atomically increment ref count for a new slice owner.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AddRef() => Interlocked.Increment(ref _refCount);

    /// <summary>
    /// Return buffer to pool via Interlocked.Exchange. Idempotent.
    /// Called by whoever brings RefCount to 0.
    /// </summary>
    public void Return()
    {
        var b = Interlocked.Exchange(ref Buffer, null);
        if (b != null)
            ArrayPool<byte>.Shared.Return(b);
    }

    /// <summary>
    /// Drop producer lease. If all slices already consumed, return buffer.
    /// Called via using(var rental) at end of TCP read scope.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose()
    {
        if (Interlocked.Decrement(ref _refCount) <= 0)
            Return();
    }
}
