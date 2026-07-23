using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Pooled receive buffer with inline view list. Ownership is explicit:
/// producer owns buffer during parse; Seal() + sink TryWrite hands it off;
/// final consumer calls Return().
/// </summary>
internal sealed class BufferRental
{
    private static readonly ConcurrentQueue<BufferRental> Pool = new();

    internal byte[]? _buffer;
    private PacketView[] _views;
    private int _viewCount;
    private bool _sealed;
    private int _returned;
    public int Length;

    /// <summary>Sequence number of Views[0]. Set by producer at first AppendView.</summary>
    public uint FirstSeq;

    /// <summary>
    /// Number of leading views whose sequence numbers run contiguously from FirstSeq.
    /// -1 means all views are sequenced.
    /// </summary>
    public int SequencedViews = -1;

    public Memory<byte> RemainMemory
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer!.AsMemory(Length);
    }

    public ReadOnlyMemory<byte> ReadOnlyMemory
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer!.AsMemory(0, Length);
    }

    public int ViewCount => _viewCount;

    public ReadOnlySpan<PacketView> Views => _views.AsSpan(0, _viewCount);

    public BufferRental(int bufferSize = 65536)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        _buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        _views = ArrayPool<PacketView>.Shared.Rent(512);
    }

    internal BufferRental(byte[] buffer)
    {
        _buffer = buffer;
        _views = ArrayPool<PacketView>.Shared.Rent(512);
    }

    internal static BufferRental Rent(int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferSize, 65536);
        if (!Pool.TryDequeue(out var rental))
            return new BufferRental(bufferSize);

        rental._returned = 0;
        if (rental._buffer is null || rental._buffer.Length < bufferSize)
        {
            if (rental._buffer is not null)
                ArrayPool<byte>.Shared.Return(rental._buffer);
            rental._buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        }

        rental.Length = 0;
        rental.FirstSeq = 0;
        rental.SequencedViews = -1;
        rental._viewCount = 0;
        rental._sealed = false;
        return rental;
    }

    public void CopyLeftover(ReadOnlySpan<byte> leftover)
    {
        if (_buffer is null) return;
        leftover.CopyTo(_buffer);
        Length = leftover.Length;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AppendView(int offset, int length)
    {
        Debug.Assert(!_sealed, "AppendView after Seal — producer touched buffer after handoff");
        if ((uint)(offset | length) > ushort.MaxValue)
            ThrowViewOutOfRange(offset, length);

        var views = _views;
        var count = _viewCount;
        if ((uint)count < (uint)views.Length)
        {
            views[count] = new PacketView((ushort)offset, (ushort)length);
            _viewCount = count + 1;
            return;
        }

        GrowAndAppend((ushort)offset, (ushort)length);
    }

    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowViewOutOfRange(int offset, int length) =>
        throw new ArgumentOutOfRangeException(nameof(offset),
            $"View exceeds ushort range (offset={offset}, length={length}); backing buffer must not exceed 64KB");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void GrowAndAppend(ushort offset, ushort length)
    {
        var larger = ArrayPool<PacketView>.Shared.Rent(_views.Length * 2);
        _views.AsSpan(0, _viewCount).CopyTo(larger);
        ArrayPool<PacketView>.Shared.Return(_views);
        _views = larger;
        _views[_viewCount++] = new PacketView(offset, length);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Seal() => _sealed = true;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlyMemory<byte> GetViewPayload(int index)
    {
        var view = _views[index];
        return _buffer!.AsMemory(view.Offset, view.Length);
    }

    /// <summary>Return this rental, including its byte and view arrays, to its pool.</summary>
    public void Return()
    {
        if (Interlocked.Exchange(ref _returned, 1) != 0) return;

        Length = 0;
        FirstSeq = 0;
        SequencedViews = -1;
        _viewCount = 0;
        _sealed = false;
        Pool.Enqueue(this);
    }
}
