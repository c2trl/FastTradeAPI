using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using MarketDataFeed.SoupBinTCP;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketDataFeed.FanOut;

/// <summary>
/// Preallocated ring of segments holding sequence-numbered ITCH messages, framed for
/// downstream TCP fan-out as [len u16 BE][seq u32 BE][ITCH payload] (len = 4 + payload length).
///
/// Single writer (the SoupBinTCP read loop, one session at a time — see ConnectManager),
/// many lock-free readers (MessageCursor per downstream client).
///
/// Capacity is fixed (segmentCount x segmentSize; byte[]s are allocated on first use and
/// reused forever — no steady-state allocation). When full, the oldest segment is recycled:
/// its Gen counter is bumped and any reader still relying on it observes the bump and
/// re-seeks by sequence, disconnecting only if its next frame has left the ring.
/// Recycling strictly takes the head segment — readers depend on "my segment is still
/// valid ⇒ every segment after it is valid" when hopping the chain.
///
/// Appends publish in batches: Append() writes frames, Commit() (once per TCP receive,
/// before Signal) makes them visible to readers.
/// </summary>
internal sealed class MessageStore : IMessageSink
{
    internal const int FrameHeaderLength = 6; // len(2) + seq(4)

    /// <summary>
    /// Largest appendable payload: the frame's u16 length field covers seq(4) + payload,
    /// so payload is capped at 65531. A SoupBinTCP payload can reach 65534 — callers must
    /// check this bound and skip oversized messages instead of letting Append throw.
    /// </summary>
    internal const int MaxPayloadLength = ushort.MaxValue - (FrameHeaderLength - 2);

    private readonly int _segmentSize;
    private readonly Segment[] _segments; // live segments in circular FirstSeq order
    private int _segmentHead;
    private int _segmentCount;
    private readonly Queue<Segment> _free;
    private readonly Lock _segmentsLock = new();
    private Segment? _head;
    private Segment? _tail;
    private uint _tailFrameCount;
    private int _tailPending; // write offset not yet published by Commit()
    private long _epoch;
    private TaskCompletionSource _tcs = NewTcs();

    private readonly ILogger _logger;
    private readonly IMessageSink? _next;

    /// <param name="next">Downstream sink the batch is forwarded to after the copy
    /// (decorator chain, e.g. store → NATS). Terminal store when null.</param>
    public MessageStore(int segmentSize = 1 << 20, int segmentCount = 512, ILogger? logger = null,
        IMessageSink? next = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(segmentCount, 2);
        _segmentSize = segmentSize;
        _logger = logger ?? NullLogger.Instance;
        _next = next;
        _segments = new Segment[segmentCount];
        _free = new Queue<Segment>(segmentCount);
        for (var i = 0; i < segmentCount; i++)
            _free.Enqueue(new Segment());
    }

    private static TaskCompletionSource NewTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Append one ITCH message; not visible to readers until Commit(). Writer-only; not
    /// thread-safe against concurrent Append/Commit/Reset calls (the caller — Client's
    /// read loop — never overlaps them).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(uint seq, ReadOnlySpan<byte> payload)
    {
        if (payload.Length > MaxPayloadLength)
            throw new ArgumentOutOfRangeException(nameof(payload), payload.Length,
                $"Payload does not fit the fan-out frame's u16 length field (max {MaxPayloadLength} bytes)");

        var frameLength = FrameHeaderLength + payload.Length;

        if (_tail is null || _tailPending + frameLength > _segmentSize)
            RollTail(seq, frameLength);

        var written = _tailPending;
        var span = _tail!.Data.AsSpan(written, frameLength);
        BinaryPrimitives.WriteUInt16BigEndian(span, checked((ushort)(FrameHeaderLength - 2 + payload.Length)));
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(2), seq);
        payload.CopyTo(span.Slice(FrameHeaderLength));

        if ((_tailFrameCount & (Segment.IndexStride - 1)) == 0)
        {
            var slot = (int)(_tailFrameCount >> 6);
            _tail.FrameOffsets[slot] = written;
            Volatile.Write(ref _tail.IndexCount, slot + 1);
        }
        _tailFrameCount++;

        _tailPending = written + frameLength;
    }

    /// <summary>Publish all frames appended since the last Commit. Once per receive batch, before Signal.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Commit()
    {
        if (_tail is not null)
            Volatile.Write(ref _tail.Committed, _tailPending);
    }

    private void RollTail(uint seq, int frameLength)
    {
        if (_tail is not null)
            Volatile.Write(ref _tail.Committed, _tailPending); // commit the old tail before rolling

        Segment seg;
        var recycled = _free.Count == 0;
        if (!recycled)
        {
            seg = _free.Dequeue();
        }
        else
        {
            // Ring full — recycle the oldest. Must be the head (see class doc).
            seg = _head!;
            Volatile.Write(ref _head, seg.Next);
            lock (_segmentsLock)
                _segmentHead = (_segmentHead + 1) % _segments.Length;
        }

        seg.Reacquire(Math.Max(_segmentSize, frameLength), seq);

        if (_tail is null)
            Volatile.Write(ref _head, seg);
        else
            Volatile.Write(ref _tail.Next, seg);
        lock (_segmentsLock)
        {
            var index = (_segmentHead + (recycled ? _segmentCount - 1 : _segmentCount)) % _segments.Length;
            _segments[index] = seg;
            if (!recycled)
                _segmentCount++;
        }
        _tail = seg;
        _tailFrameCount = 0;
        _tailPending = 0;
    }

    /// <summary>Wake cursors parked waiting for new data. Call once per receive batch, after Commit.</summary>
    public void Signal()
    {
        var old = Interlocked.Exchange(ref _tcs, NewTcs());
        old.TrySetResult();
    }

    /// <summary>
    /// IMessageSink: copy each sequenced view into the ring synchronously on the caller's
    /// thread (seq = FirstSeq + view index), commit, signal, then hand the batch on to the
    /// next sink (or release it when terminal). Same single-writer constraint as Append.
    /// </summary>
    public bool TryWrite(BufferRental batch)
    {
        var buf = batch._buffer!;
        var views = batch.Views;
        var count = batch.SequencedViews >= 0 ? batch.SequencedViews : views.Length;
        for (var i = 0; i < count; i++)
        {
            var v = views[i];
            if (v.Length <= MaxPayloadLength)
                Append(batch.FirstSeq + (uint)i, buf.AsSpan(v.Offset, v.Length));
            else
                _logger.LogWarning(
                    "Seq {Seq} payload ({Length} bytes) exceeds the fan-out frame limit; skipped for fan-out",
                    batch.FirstSeq + (uint)i, (int)v.Length);
        }
        Commit();
        Signal();

        if (_next is not null)
            return _next.TryWrite(batch);
        batch.Return();
        return true;
    }

    /// <summary>IMessageSink: drop retained data before a new session (glimpse/MDF seq spaces differ), then reset downstream.</summary>
    public async ValueTask ResetAsync()
    {
        Reset();
        if (_next is not null)
            await _next.ResetAsync().ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>Drop all retained data and disconnect parked cursors (they observe epoch change → return 0).</summary>
    public void Reset()
    {
        Volatile.Write(ref _head, null);
        _tail = null;
        _tailPending = 0;
        _tailFrameCount = 0;
        lock (_segmentsLock)
        {
            for (var i = 0; i < _segmentCount; i++)
            {
                var seg = _segments[(_segmentHead + i) % _segments.Length];
                // Invalidate readers still borrowing the segment before it can be reused.
                Interlocked.Increment(ref seg.Gen);
                _free.Enqueue(seg);
            }
            _segmentHead = 0;
            _segmentCount = 0;
        }
        Interlocked.Increment(ref _epoch);
        Signal();
    }

    public MessageCursor CreateCursor(uint startSeq, bool[]? typeFilter)
    {
        var epoch = Volatile.Read(ref _epoch);
        return new MessageCursor(this, startSeq, typeFilter, epoch);
    }

    /// <summary>
    /// Locate the first frame with seq &gt;= startSeq. Resumes from (resumeSeg, resumeGen,
    /// resumeOff) when that incarnation is still valid — every frame below the watermark is
    /// confirmed &lt; startSeq. When the target frame isn't committed yet, returns
    /// Positioned=false parked at the scan watermark. A walk invalidated by recycling
    /// restarts from the segment list.
    /// </summary>
    internal (Segment? Seg, long Gen, int Offset, bool Positioned) Seek(
        uint startSeq, Segment? resumeSeg, long resumeGen, int resumeOff)
    {
        while (true)
        {
            Segment? seg;
            long gen;
            int pos;

            if (resumeSeg is not null && Volatile.Read(ref resumeSeg.Gen) == resumeGen)
            {
                (seg, gen, pos) = (resumeSeg, resumeGen, resumeOff);
            }
            else
            {
                lock (_segmentsLock)
                    seg = FindSegment(startSeq);
                if (seg is null)
                    return (null, 0, 0, false);
                gen = Volatile.Read(ref seg.Gen);
                pos = 0;
            }
            resumeSeg = null; // a lapped retry rescans from the list

            if (TryWalk(ref seg, ref gen, ref pos, startSeq, out var positioned))
                return (seg, gen, pos, positioned);
        }
    }

    /// <summary>
    /// Walk from seg toward the first frame with seq &gt;= startSeq, validating segment
    /// generations seqlock-style (reads first, MemoryBarrier, Gen re-check). Returns false
    /// when a segment was recycled underneath the walk — caller restarts.
    /// </summary>
    private static bool TryWalk(ref Segment seg, ref long gen, ref int pos, uint startSeq, out bool positioned)
    {
        while (true)
        {
            var firstSeq = seg.FirstSeq;
            var committed = Volatile.Read(ref seg.Committed);

            if (startSeq > firstSeq)
            {
                var indexCount = Volatile.Read(ref seg.IndexCount);
                var diff = (int)(startSeq - firstSeq);
                var entryIdx = indexCount == 0 ? 0 : Math.Min(diff / Segment.IndexStride, indexCount - 1);
                pos = Math.Max(pos, seg.FrameOffsets[entryIdx]);

                while (pos < committed)
                {
                    var span = seg.Data.AsSpan(pos, committed - pos);
                    var len = BinaryPrimitives.ReadUInt16BigEndian(span);
                    var seqAt = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(2));
                    if (seqAt >= startSeq)
                        break;
                    pos += 2 + len;
                }
            }
            else
            {
                pos = 0;
            }

            // Validate everything read above before trusting it.
            Thread.MemoryBarrier();
            if (Volatile.Read(ref seg.Gen) != gen)
            {
                positioned = false;
                return false;
            }

            if (startSeq <= firstSeq || pos < committed)
            {
                positioned = true;
                return true;
            }

            var next = Volatile.Read(ref seg.Next);
            if (next is null)
            {
                positioned = false; // parked at the scan watermark
                return true;
            }

            // Tail-skip guard: the Committed snapshot may predate the final appends to
            // this segment before it rolled over — rescan before walking into Next.
            if (Volatile.Read(ref seg.Committed) != committed)
                continue;

            var nextGen = Volatile.Read(ref next.Gen);
            Thread.MemoryBarrier();
            if (Volatile.Read(ref seg.Gen) != gen)
            {
                // seg recycled — and with it, possibly next. Restart.
                positioned = false;
                return false;
            }
            // seg still valid ⇒ next cannot have been recycled (head-order recycling),
            // so nextGen is its live incarnation.
            seg = next;
            gen = nextGen;
            pos = 0;
        }
    }

    /// <summary>
    /// Last segment with FirstSeq &lt;= startSeq, clamped to the first segment when startSeq
    /// precedes all retained data (binary search; caller holds _segmentsLock).
    /// </summary>
    private Segment? FindSegment(uint startSeq)
    {
        if (_segmentCount == 0)
            return null;

        var lo = 0;
        var hi = _segmentCount - 1;
        while (lo < hi)
        {
            var mid = lo + (hi - lo + 1) / 2;
            if (_segments[(_segmentHead + mid) % _segments.Length].FirstSeq <= startSeq)
                lo = mid;
            else
                hi = mid - 1;
        }
        return _segments[(_segmentHead + lo) % _segments.Length];
    }

    internal long CurrentEpoch => Volatile.Read(ref _epoch);
    internal Segment? Head => Volatile.Read(ref _head);
    internal Task WaitTask => Volatile.Read(ref _tcs).Task;
}
