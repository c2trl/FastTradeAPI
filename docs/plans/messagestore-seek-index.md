# Plan: O(1)-ish cursor seek for MessageStore

## Status: Implemented

## Context

`MessageStore` (docs/plans/itch-store-fanout.md, docs/messagestore.md) positions a new
cursor by linear scan: `MessageCursor.Position()` walks frame headers from the head
segment until it reaches `startSeq`. Comparison against the arena+index design in
docs/store-internals-diagram.html showed that seek is the one operation where the
current design loses badly: a late-joining downstream client requesting seq N scans N
frame headers (O(n)), vs one array lookup (O(1)) in the indexed design.

Honest sizing before committing: a full SET day is tens of millions of messages; a scan
of 50M frame headers (read u16 + add) is tens of milliseconds, paid once per client
connect — not per message. This is a connect-latency improvement, not a hot-path fix.
Worth doing because it is cheap and bounded; not worth copying the full paged
{offset,length}-per-seq index from the HTML design (8 B/message ≈ hundreds of MB/day of
index for data we already store framed).

Chosen approach — two bounded steps instead of one giant index:

1. **Binary search across segments** by `FirstSeq` (seqs are strictly contiguous within
   a session, so segment FirstSeq values are sorted).
2. **Sparse in-segment index**: the writer records the byte offset of every 64th frame.
   Seek lands within 64 frames of the target, then walks at most 63 headers.

Seek cost becomes O(log segments + 64) ≈ microseconds, with index memory of
4 B per 64 frames (~3 MB per 50M messages) instead of 8 B per frame.

**Not** adopting the HTML design's chunk reuse across Reset: our readers are lock-free
and may hold a segment mid-copy through a Reset; reuse would overwrite bytes under
them. The GC-held-segment epoch model stays (that safety property is why Reset is
lock-free here, and reader stalls during Reset were the HTML design's cost).

## Changes — all in `src/MarketDataFeed/FanOut/MessageStore.cs`

### Segment: add sparse offset index

```csharp
private sealed class Segment
{
    public const int IndexStride = 64;              // one entry per 64 frames
    public readonly byte[] Data;
    public readonly uint FirstSeq;
    public readonly int[] FrameOffsets;             // offset of frame (i * IndexStride)
    public int IndexCount;                          // entries valid; published before Committed
    public int Committed;
    public Segment? Next;
}
```

- `FrameOffsets` sized `segmentSize / (FrameHeaderLength + 1) / IndexStride + 1` —
  worst case (1-byte payloads) fits; ~1 KB per 1 MB segment.
- Writer in `Append`: when `frameIndexInSegment % IndexStride == 0`, store the offset
  and bump `IndexCount` **before** the `Volatile.Write(Committed)` publish — readers
  that see a committed frame are guaranteed to see every index entry at or below it
  (same release fence).

### MessageStore: segment list for binary search

- Add `private readonly List<Segment> _segments` + `private readonly Lock _segmentsLock`.
  Writer appends under the lock (rare — once per ~1 MB); `Reset` clears under the lock.
- The linked `Next` chain stays as-is for the streaming path — `ReadAsync` never takes
  the lock; only `CreateCursor` (once per client connect) does.

### CreateCursor / Position rewrite

```
CreateCursor(startSeq, filter):
  lock (_segmentsLock):
      binary-search _segments by FirstSeq → segment containing startSeq
      (below first → head + offset 0; above last committed → tail, park as today)
  in that segment (no lock):
      entryIdx = min((startSeq - FirstSeq) / IndexStride, Volatile.Read(IndexCount) - 1)
      offset   = FrameOffsets[entryIdx]
      walk ≤ 63 frame headers from offset to the first frame with seq >= startSeq
```

`MessageCursor.Position()` (the linear scan and its cross-segment recursion) is deleted;
the cursor is constructed already positioned. Implementation note: `_positioned` survives
(park-high and empty-store cursors can't be positioned at construction — the target frame
doesn't exist yet), but as a resume guard: `PositionInSegment` takes a resume offset and
`ReadAsync` re-runs it from the parked watermark on each wake until the target lands.
Clamp-low / park-high / empty-store semantics are unchanged and covered by existing tests.

## Files

- `src/MarketDataFeed/FanOut/MessageStore.cs` — all production changes.
- `test/MarketDataFeed.Tests/MessageStoreTests.cs` — extend, don't rewrite.
- `test/MarketDataFeed.Benchmarks/MessageStoreSeekBench.cs` — new (see verification).
- `docs/messagestore.md` — update the cursor-seek diagram section after implementation.

## Tests to add (existing 8 MessageStore tests must stay green)

- `CreateCursor_StartSeqOnIndexStrideBoundary_PositionsExactly` — seq exactly at a
  sampled frame.
- `CreateCursor_StartSeqJustPastStrideEntry_WalksWithinStride` — worst case, 63-frame walk.
- `CreateCursor_ManySegments_BinarySearchFindsCorrectSegment` — tiny segmentSize, seek
  into first / middle / last segment and one past the tail (parks).
- `CreateCursor_WhileWriterAppending_NeverMissesOrDuplicates` — stress: writer appends,
  concurrent CreateCursor at random seqs; every cursor's first frame seq == requested
  (or clamped) seq.
- Existing `CreateCursor_StartSeqInMiddle_SkipsEarlierFrames`,
  `CreateCursor_StartSeqBelowBase_ClampsToBase`,
  `CreateCursor_StartSeqBeyondTail_ReceivesFutureAppends` re-verify the semantics didn't move.

## Verification

1. `dotnet test` — full suite green in Debug and Release. ✅ (74/74 both configs)
2. New BenchmarkDotNet bench `MessageStoreSeekBench`: populate 10M frames (50 B
   payloads), measure `CreateCursor(seq near tail)` before/after. Expect linear-scan
   milliseconds → sub-10 µs. Record numbers in this file. ✅
   ```
   | Method               | Mean     | Error    | StdDev   | Gen0   | Allocated |
   |--------------------- |---------:|---------:|---------:|-------:|----------:|
   | CreateCursorNearTail | 25.56 ns | 0.566 ns | 0.880 ns | 0.0041 |      64 B |
   ```
   .NET 10.0.9, Release, 10M messages / 50 B payload. Binary search over ~600
   segments + ≤63-frame walk, well under the sub-10 µs target (old linear scan of
   ~10M frame headers would have been low-tens-of-milliseconds).
3. Loopback check: `FanOutServerTests` unchanged and green — proves the server path
   (handshake → CreateCursor → replay) still behaves. ✅

## Explicitly out of scope

- Chunk/segment reuse across Reset (unsafe with lock-free readers; see Context).
- Full per-seq {offset,length} index (memory cost not justified by a once-per-connect win).
- Any change to the wire format, handshake, or `FanOutServer`.
