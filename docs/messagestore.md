# MessageStore — in-memory ITCH log + TCP fan-out

`src/MarketDataFeed/FanOut/MessageStore.cs`. One writer (the SoupBinTCP read loop), many
lock-free readers (one `MessageCursor` per downstream TCP client, driven by `FanOutServer`).

## Overall shape

```
                                   MessageStore
        ┌───────────────────────────────────────────────────────────────┐
        │  single writer: Client.RunReadLoopAsync (one session at a     │
        │  time — ConnectManager never runs two sessions concurrently)  │
        │                                                                │
        │   Append(seq, payload)                                        │
        │        │                                                      │
        │        ▼                                                      │
        │  _head ──▶┌─────────────┐   ┌─────────────┐   ┌─────────────┐ │
        │           │  Segment 1  │──▶│  Segment 2  │──▶│  Segment 3  │─┼─▶ null (_tail)
        │           │ FirstSeq=1  │   │ FirstSeq=141│   │ FirstSeq=282│ │
        │           │ byte[1MB]   │   │ byte[1MB]   │   │ byte[1MB]   │ │
        │           │ Committed=▲ │   │ Committed=▲ │   │ Committed=▲ │ │
        │           └─────────────┘   └─────────────┘   └─────────────┘ │
        └───────────────────────────────────────────────────────────────┘
                                  │
                                  │  Signal() — once per socket receive batch
                                  ▼
        ┌───────────────┐   ┌───────────────┐   ┌───────────────┐
        │   Cursor A    │   │   Cursor B    │   │   Cursor C    │
        │ (TCP client 1)│   │ (TCP client 2)│   │ (TCP client 3)│
        │ own (segment, │   │ own (segment, │   │ own (segment, │
        │  offset) pos  │   │  offset) pos  │   │  offset) pos  │
        └───────────────┘   └───────────────┘   └───────────────┘
```

Segments are plain `byte[]` — **never** `ArrayPool` — because a cursor can be mid-copy
out of a segment when the store resets; the GC keeps that segment alive until every
reader is done with it, instead of a producer recycling bytes out from under a reader.

## Segment layout and the wire frame

```
Segment.Data (fixed-size byte[]):
┌───────────────────────────────────────────────────────────────────┐
│  frame 1        │  frame 2        │  frame 3        │  (unwritten) │
│ len|seq|payload │ len|seq|payload │ len|seq|payload │              │
└───────────────────────────────────────────────────────────────────┘
                                     ▲
                                Committed (volatile int)
                    readers may read bytes [0, Committed)
                    writer may write bytes [Committed, capacity)

One frame, exactly as sent to downstream TCP clients:

 byte offset:  0     1     2     3     4     5     6 ── (6 + payload.Length - 1)
             ┌─────┬─────┬─────┬─────┬─────┬─────┬───────────────────┐
             │        len (u16 BE)     │      seq (u32 BE)     │  ITCH payload   │
             └─────────────────────────┴───────────────────────┴─────────────────┘
             len = 4 + payload.Length (bytes after the len field itself)
```

A frame is never split across two segments: if it doesn't fit in the room left in the
current segment, a new segment is allocated and linked in before the frame is written.

## Append + Signal (writer side)

```
Client.ProcessBuffer                 (per ITCH message; seq = _currentSeq BEFORE increment)
        │
        ▼
MessageStore.Append(seq, payload)
        │
        ├─ doesn't fit in current segment? → new Segment, Volatile.Write(tail.Next, seg)
        ├─ write [len][seq][payload] into segment bytes (plain writes — writer-only)
        └─ Volatile.Write(segment.Committed, newLength)   ← publishes the frame to readers

Client.RunReadLoopAsync              (once per socket receive, after every Append in the batch)
        │
        ▼
MessageStore.Signal()
        │
        └─ Interlocked.Exchange(_tcs, new TaskCompletionSource())
           .TrySetResult() on the OLD one → wakes every parked cursor
```

Publishing per-message (`Volatile.Write(Committed)`) instead of batching keeps the design
simple; only the wake-up (`Signal`) is batched, since a `TaskCompletionSource` allocation
per receive batch is cheap but per message would not be.

## Cursor read (reader side, lock-free)

```
MessageCursor.ReadAsync(dest, ct)
        │
        ├─ store epoch != cursor's captured epoch? ──yes──▶ return 0  (store was Reset)
        │
        ├─ walk frames in [offset, Volatile.Read(Committed)) of the current segment:
        │     • frame seq < startSeq        → skip (still advances offset)
        │     • type filtered out           → skip (still advances offset)
        │     • matches & fits in dest       → copy whole frame, advance offset
        │     • segment exhausted & Next set → move to Next segment, keep walking
        │
        ├─ copied any bytes? ──yes──▶ return bytes copied
        │
        ├─ capture the current wait-task, then re-check Committed/epoch once more
        │  (closes the lost-wakeup window between the walk above and the await below)
        │
        └─ still nothing new ──▶ await wait-task
                                   (resumes on the next Signal() or Reset())
```

Every downstream client gets its own cursor and its own (segment, offset) position —
a slow client just stalls its own cursor (TCP backpressure); the store keeps everything
for the session regardless, so nothing is dropped and no client is ever disconnected
for lagging.

## Reset (session boundary)

```
Client.RunSession                 (every successful upstream reconnect, before login —
        │                          glimpse and MDF have different seq spaces)
        ▼
MessageStore.Reset()
        │
        ├─ drop _head/_tail (old segments stay alive for any reader still mid-copy)
        ├─ Interlocked.Increment(epoch)
        └─ Signal()                          → wakes every parked cursor
                                                       │
                                                       ▼
                                     next ReadAsync sees epoch mismatch → returns 0
                                                       │
                                                       ▼
                                     FanOutServer closes that client's socket
                                     (client must reconnect and re-handshake)
```

## Handshake → cursor (how a client picks up where it left off)

```
TCP client connects → sends ASCII line "<startSeq> <types>\n" (types omitted/"*" = all)
        │
        ▼
FanOutServer parses line → uint startSeq, bool[]? typeFilter (256-entry, indexed by
                             the ITCH type byte = payload[0])
        │
        ▼
MessageStore.CreateCursor(startSeq, typeFilter)
        │
        ├─ startSeq below earliest retained frame → clamps to earliest (replay everything)
        ├─ startSeq beyond the current tail       → cursor parks until the feed reaches it
        └─ store currently empty                  → cursor parks until the first Append
```

## Cursor seek: binary search + sparse index

`CreateCursor` no longer scans frame headers from the head segment to find `startSeq` —
that was O(n) in frames retained, tens of milliseconds for a full SET day. Instead:

```
CreateCursor(startSeq, typeFilter)
        │
        ├─ lock _segmentsLock: binary search _segments (sorted by FirstSeq) for the
        │  last segment with FirstSeq <= startSeq          — O(log segments)
        │
        └─ unlocked: PositionInSegment(segment, resumeOffset, startSeq)
                 │
                 ├─ startSeq <= segment.FirstSeq  → offset 0, positioned
                 ├─ else: sparse index lookup — segment.FrameOffsets[i] holds the byte
                 │  offset of every 64th frame (written by Append, published before
                 │  Committed) — lands within 64 frames of the target
                 ├─ linear walk ≤ 63 headers from there to the exact frame            — O(1)
                 └─ segment exhausted, already rolled to Next → walk forward
```

If positioning reaches the end of committed data without finding a match (the writer
simply hasn't reached `startSeq` yet), it returns `Positioned = false` with the offset
as a scan watermark — every frame below it is confirmed `< startSeq`. The cursor parks;
each wake-up, `ReadAsync` re-runs `PositionInSegment` resuming from that watermark
(never re-scanning confirmed frames) until the target frame lands. `CopyMatching` never
looks at seq numbers at all — it only ever streams from a confirmed position, applying
the type filter. Once positioned, a cursor never re-seeks.

Index memory: one `int` offset per 64 frames (~4 B/64 msgs, ≈3 MB per 50M messages),
sized per-segment for the worst case of 1-byte payloads.

## Invariants

- Single writer for the process lifetime → `Append`/`Signal`/`Reset` need no locks against
  each other; only writer→reader visibility needs `Volatile`.
- A committed frame's bytes never change — `Committed` only grows, so anything a reader
  has already seen stays valid forever (or until GC'd with its segment, once unreachable).
- `Reset` doesn't corrupt in-flight reads: a cursor mid-copy from a soon-to-be-old segment
  finishes that copy safely; only its *next* call observes the epoch change.
