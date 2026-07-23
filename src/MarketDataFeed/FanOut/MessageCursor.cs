using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace MarketDataFeed.FanOut;

internal sealed class MessageCursor
{
    private const int Lapped = -1;

    private readonly MessageStore _store;
    private readonly uint _startSeq;
    private readonly bool[]? _typeFilter;
    private readonly long _epoch;
    private Segment? _segment;
    private long _segGen;
    private int _offset;
    private bool _positioned;
    private uint _resumeSeq; // seq of the next frame to scan; drives lap recovery

    internal MessageCursor(MessageStore store, uint startSeq, bool[]? typeFilter, long epoch)
    {
        _store = store;
        _startSeq = startSeq;
        _typeFilter = typeFilter;
        _epoch = epoch;
        _resumeSeq = startSeq;
    }

    public async ValueTask<int> ReadAsync(Memory<byte> dest, CancellationToken ct)
    {
        while (true)
        {
            if (_store.CurrentEpoch != _epoch)
                return 0;

            if (!_positioned)
            {
                // Not yet at the start frame (store was empty at connect, or startSeq
                // isn't written yet) — re-seek, resuming from the parked watermark.
                (_segment, _segGen, _offset, _positioned) = _store.Seek(_startSeq, _segment, _segGen, _offset);
            }

            var copied = 0;
            if (_positioned)
            {
                copied = CopyMatching(dest.Span);
                if (copied == Lapped)
                {
                    // Our segment was recycled. Not necessarily data loss — a fully
                    // drained head segment recycles under an up-to-date cursor too.
                    // Re-seek by sequence; only an actual gap kills the cursor.
                    var (seg, gen, off, positioned) = _store.Seek(_resumeSeq, null, 0, 0);
                    if (seg is null || !positioned || !SeqAtEquals(seg, gen, off, _resumeSeq))
                        return 0; // truly lapped (or store reset) — client must reconnect
                    (_segment, _segGen, _offset) = (seg, gen, off);
                    continue;
                }
            }
            if (copied > 0)
                return copied;

            if (_store.CurrentEpoch != _epoch)
                return 0;

            var wait = _store.WaitTask;
            // Re-check after capturing the wait task: if new data (or a reset) landed
            // between the copy attempt above and here, the captured task is already done.
            if (HasMoreCommittedData())
                continue;

            await wait.WaitAsync(ct).ConfigureAwait(false);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool HasMoreCommittedData()
    {
        var seg = _segment;
        if (seg is null)
            return _store.Head is not null;
        if (Volatile.Read(ref seg.Gen) != _segGen)
            return true; // recycled under us — force the read loop to resolve it
        return Volatile.Read(ref seg.Committed) > _offset || Volatile.Read(ref seg.Next) is not null;
    }

    /// <summary>
    /// Copy committed frames matching the filter into dest. Cursor state (_offset,
    /// _resumeSeq, written) only advances past reads that survived the seqlock
    /// validation, so a recycle mid-copy discards the unvalidated tail and either
    /// delivers what is proven or reports Lapped.
    /// </summary>
    private int CopyMatching(Span<byte> dest)
    {
        var written = 0;
        while (true)
        {
            var seg = _segment!;
            var gen = _segGen;
            var committed = Volatile.Read(ref seg.Committed);
            var pos = _offset;
            var w = written;
            var seq = _resumeSeq;
            var destFull = false;

            while (pos < committed)
            {
                var span = seg.Data.AsSpan(pos, committed - pos);
                var len = BinaryPrimitives.ReadUInt16BigEndian(span);
                var frameLength = 2 + len;

                if (frameLength > dest.Length - w)
                {
                    destFull = true;
                    break;
                }

                var frameSeq = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(2));
                var type = span[MessageStore.FrameHeaderLength];
                if (_typeFilter is null || _typeFilter[type])
                {
                    span.Slice(0, frameLength).CopyTo(dest.Slice(w));
                    w += frameLength;
                }

                seq = frameSeq + 1;
                pos += frameLength;
            }

            // Seqlock validation: trust the reads above only if the segment wasn't
            // recycled underneath them.
            Thread.MemoryBarrier();
            if (Volatile.Read(ref seg.Gen) != gen)
                return written > 0 ? written : Lapped;

            _offset = pos;
            _resumeSeq = seq;
            written = w;
            if (destFull)
                return written;

            var next = Volatile.Read(ref seg.Next);
            if (next is null)
                return written;

            // Tail-skip guard: the Committed snapshot may predate the writer's final
            // appends to this segment before it rolled over — re-check and drain the
            // tail before hopping, or those frames are skipped permanently.
            if (Volatile.Read(ref seg.Committed) != committed)
                continue;

            var nextGen = Volatile.Read(ref next.Gen);
            Thread.MemoryBarrier();
            if (Volatile.Read(ref seg.Gen) != gen)
                return written > 0 ? written : Lapped;
            // seg still valid ⇒ next not recycled (head-order recycling), so nextGen
            // is its live incarnation.
            _segment = next;
            _segGen = nextGen;
            _offset = 0;
        }
    }

    /// <summary>Frame at (seg, offset) starts with the expected seq, validated against gen.</summary>
    private static bool SeqAtEquals(Segment seg, long gen, int offset, uint expected)
    {
        if (Volatile.Read(ref seg.Committed) < offset + MessageStore.FrameHeaderLength)
            return false;
        var seqAt = BinaryPrimitives.ReadUInt32BigEndian(seg.Data.AsSpan(offset + 2));
        Thread.MemoryBarrier();
        return Volatile.Read(ref seg.Gen) == gen && seqAt == expected;
    }
}
