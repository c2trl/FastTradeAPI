# Plan: In-Memory ITCH Store + TCP Fan-Out Server

## Status: Implemented and verified

All 5 implementation steps below are done and merged into the working tree.

- **Tests**: 76 total (8 `MessageStoreTests` + 2 `ClientTests` store-integration + 2 `ConfigTests` + 6 `FanOutServerTests`, plus pre-existing suite). All pass in both Debug and Release (`dotnet test`).
- **`FanOutServerTests`** use a real loopback `Socket`/`TcpClient`/`NetworkStream` — not mocks — driving the actual `FanOutServer` + `MessageStore` end to end (handshake parse, replay-then-live, type filter, malformed-handshake close, handshake-timeout close, store-reset disconnect, slow-client backpressure with zero drops).
- Caught and fixed one **test-only** race in `RunAsync_StoreReset_ClosesDownstreamConnection` (Release-mode timing let `store.Reset()` run before the server had read the handshake and created its cursor, so the cursor legitimately started in the post-reset epoch instead of the pre-reset one — added a short sync delay in the test, not a product bug).
- **Manual smoke test** against the real compiled worker (not just the test harness): ran `MarketDataFeed.dll` with `FANOUT_PORT` set and a deliberately unreachable Glimpse/MDF endpoint (no real NATS cluster or SET credentials available in this environment), then connected an external raw Python socket client to the fan-out port — confirmed handshake accepted + cursor parks correctly on an empty store, and a malformed handshake closes the connection cleanly. Full NATS/SET end-to-end was not exercised (infra unavailable here).
- Renames landed mid-implementation per user direction (see "Modified files" below): `IMessagePublisher` → `IMessageSink`, `PurgeStreamAsync()` → `ResetAsync()`.

## Problem summary

MarketDataFeed currently receives SET ITCH over SoupBinTCP (`Client`) and publishes to NATS JetStream (`NatsPublisher`). Requirement: additionally retain every ITCH message in memory (sequence-numbered log, like the JetStream memory stream) and fan it out over TCP to multiple downstream clients. Flow: SET → feed → downstream TCP clients. NATS path stays unchanged.

**Downstream wire protocol** (user-confirmed):
- Data frame: `[len u16 BE][seq u32 BE][ITCH payload]`, `len = 4 + payload length` (counts everything after len). No SoupBinTCP session packets downstream. u32 seq is safe: store resets every session, SET intraday volume ≪ 4.29B. `MessageStore`/`MessageCursor` are `uint`-native end to end (Segment.FirstSeq, Append(uint seq, ...), CreateCursor(uint startSeq, ...)) — no long↔uint casts inside the store. `Client._currentSeq` stays `long` (existing field, upstream 20-digit ASCII field, untouched); the single cast `checked((uint)_currentSeq)` happens at the `Client.cs` call site into `_store.Append`.
- Handshake (client → server, once, ASCII line, `\n`-terminated, max 300 bytes): `"<startSeq> <types>\n"` — `startSeq` = decimal u64; `types` = concatenated ITCH type chars (e.g. `TRmM`, type = first payload byte); omitted or `*` = all types. Examples: `"1 TRmM\n"` (from seq 1, four types), `"5000\n"` (from seq 5000, all types). Trailing `\r` before `\n` tolerated (telnet-friendly). Malformed line / no `\n` within limit or timeout → close. Server replays store from start seq (matching types only), then streams live.
- Retention: unbounded, whole session. Store resets whenever `PurgeStreamAsync` fires (every successful upstream connect — glimpse and MDF, `Client.cs:179-180`); on reset all downstream clients are disconnected (seq space restarts; they reconnect and re-handshake).
- Slow clients: independent read cursor per client, never dropped (TCP backpressure stalls their cursor; store retains everything).

## Key facts verified in source

- Seq semantics: `RunSession` sets `_currentSeq = startSeq` (`Client.cs:172`); `ProcessBuffer` appends view then `_currentSeq++` (`Client.cs:82-83`). A message's own seq = `_currentSeq` read **before** increment. `ConnectManager` resumes MDF with `startSeq = client.CurrentSeq` (next expected) — consistent.
- Writer is single-threaded for process lifetime: `ConnectManager.RunAsync` runs sessions sequentially; only one read loop ever alive. Store writer needs no locks — only reader-visibility ordering.
- `BufferRental` is single-owner/single-`Return()`; buffer contract (CLAUDE.md §10 rule 6) requires copying anything outliving `Return()`. Store therefore copies bytes synchronously in `ProcessBuffer`, before buffer handoff — contract untouched.
- No existing TCP server/store code; this is greenfield. `InternalsVisibleTo` already covers Tests + Benchmarks.

## New files

### `src/MarketDataFeed/FanOut/MessageStore.cs` (namespace `MarketDataFeed.FanOut`)

`MessageStore` + private `Segment` + `MessageCursor`.

```csharp
internal sealed class MessageStore
{
    public MessageStore(int segmentSize = 1 << 20);        // ctor param for tests only
    // writer side (single-threaded by construction):
    public void Append(uint seq, ReadOnlySpan<byte> payload);  // frame + copy + volatile publish
    public void Signal();                                     // wake parked cursors, once per recv batch
    public void Reset();                                      // epoch++, drop segments, wake all
    // reader side (any thread):
    public MessageCursor CreateCursor(uint startSeq, bool[]? typeFilter); // 256-entry lookup by type byte; null = all types
}

internal sealed class MessageCursor
{
    // Copies whole committed matching frames into dest; parks when caught up.
    // Returns bytes copied (>0), or 0 = store Reset → caller disconnects client.
    public ValueTask<int> ReadAsync(Memory<byte> dest, CancellationToken ct);
}
```

- **Segment**: `{ byte[] Data; uint FirstSeq; int Committed; Segment? Next; }`. Frames stored back-to-back in exact wire format, never split across segments (roll to new segment when frame doesn't fit). Plain `new byte[]`, **never ArrayPool** — readers may hold a segment ref across `Reset()`; GC keeps it alive, committed bytes immutable forever.
- **Append**: write frame bytes plain, then `Volatile.Write(ref seg.Committed, newLen)` (release). Roll: new segment, `Volatile.Write(ref old.Next, ...)`. `len` written via `checked((ushort)(4 + payload.Length))`; `seq` (already `uint`) written directly, no cast.
- **Signal**: `Interlocked.Exchange(ref _tcs, new TaskCompletionSource(RunContinuationsAsynchronously))` then `old.TrySetResult()`. One alloc per receive batch, not per message.
- **Reset**: clear head, `Volatile.Write` epoch increment, fire signal; parked cursors wake, see epoch mismatch, return 0.
- **Cursor loop** (lock-free): check epoch → walk frames bounded by `Volatile.Read(seg.Committed)` (acquire) → skip `seq < startSeq` → filter by type byte at frame offset+6 → copy whole matching frames while they fit in dest → advance via volatile `Next`. If nothing copied: capture wait task **before** final committed/epoch re-check (lost-wakeup guard), `await task.WaitAsync(ct)`.
- Semantics: `startSeq` below earliest retained → clamp to earliest; beyond tail → park until feed reaches it; empty store → park; handshake seq > `uint.MaxValue` → clamp.

### `src/MarketDataFeed/FanOut/FanOutServer.cs`

```csharp
internal sealed class FanOutServer
{
    public FanOutServer(MessageStore store, Options options, ILogger<FanOutServer>? logger = null);
    public Task RunAsync(CancellationToken ct); // bind+listen synchronously, then accept loop
    // internal bound-port accessor for tests (ephemeral port 0)
}
```

- Bind `Options.FanOutBind:FanOutPort`, `AcceptAsync(ct)` loop; per-client task tracked; shutdown = cancel linked CTS + await clients. Per-client exceptions logged, never crash accept loop.
- Per client: `NoDelay = true`. Read handshake bytes until `\n` (max 300 bytes) under 5 s timeout (internal ctor param for tests); 0-byte read / timeout / no `\n` within limit → close. Parse ASCII: trim `\r`, split on space; `ulong.TryParse` the seq token (wire format is unbounded decimal ASCII), clamp to `uint.MaxValue` before calling `CreateCursor(uint, ...)` (a client-sent value that large will never be reached in a session anyway — clamping and parking is equivalent to and simpler than rejecting); types token absent or `*` → null filter, else build 256-entry `bool[]` from each char. Unparseable → close (log debug).
- After handshake, post persistent 1-byte `ReceiveAsync`: any completion (FIN, stray data, error) cancels per-client CTS — disconnect detector.
- Send loop: 128 KB send buffer (≥ max frame 65537, whole-frame invariant); `while ((n = await cursor.ReadAsync(buf, ct)) > 0) await SendExactAsync(...)` (loop partial sends). `ReadAsync == 0` (reset) or exception → close socket.
- One code path for filtered/unfiltered (no bulk-copy fast path — u16 length read per frame is noise next to memcpy; per CLAUDE.md §2).

## Modified files

### `src/MarketDataFeed/SoupBinTCP/IMessagePublisher.cs` → renamed `IMessageSink.cs`

Discussed while wiring `Client`: renamed `IMessagePublisher` → `IMessageSink`, `PurgeStreamAsync()` → `ResetAsync()` — both now read as generic sink concepts ("invalidate retained history before a new session") rather than NATS-specific pub/sub language, since `Client.RunSession` already parallels this call with `_store?.Reset()`. `NatsPublisher` implements the (unchanged-shape) interface under the new name. `MessageStore` deliberately does **not** implement `IMessageSink` — its `Writer: ChannelWriter<BufferRental>` member doesn't apply (`MessageStore` never consumes the channel; it gets bytes synchronously in `Client.ProcessBuffer`, before the buffer ever reaches a channel). Forcing that shape on would mean a dummy/throwing property. `Client`/`ConnectManager` parameter and field names renamed `publisher`/`_publisher` → `sink`/`_sink` to match the type.

### `src/MarketDataFeed/SoupBinTCP/Client.cs` — 3 hooks

1. Ctor: add `MessageStore? store = null` param (mirrors optional logger); field `_store`.
2. **Append** (`Client.cs:80-84`):
   ```csharp
   if (span[pos + 3] != (byte)'G')
   {
       buffer.AppendView(pos + 3, packetLen - 1);
       _store?.Append(checked((uint)_currentSeq), span.Slice(pos + 3, packetLen - 1)); // seq BEFORE increment
       _currentSeq++;
   }
   ```
   Synchronous copy on read-loop thread, before buffer handoff — buffer contract intact. 'G'/'A'/'J'/heartbeats never stored. `_currentSeq` (`long`, existing field) is cast to `uint` only here, at the single call site into the uint-native store.
3. **Signal** (`Client.cs:125`): after `ProcessBuffer` returns in `RunReadLoopAsync`: `_store?.Signal();`
4. **Reset** (`Client.cs:177-180`): next to purge (after successful `ConnectAsync`, before login): `_store?.Reset();` — during upstream outages downstream keeps replaying retained data; reset only on successful reconnect.

### `src/MarketDataFeed/SoupBinTCP/ConnectManager.cs`

Ctor: add `MessageStore? store = null` (existing test subclasses compile unchanged); `CreateClient()` (~line 81) passes `_store` to `Client` ctor.

### `src/MarketDataFeed/SoupBinTCP/Options.cs`

| Env var | Prop | Default | Meaning |
|---|---|---|---|
| `FANOUT_PORT` | `FanOutPort` (int) | `0` | 0 = disabled; else listen port |
| `FANOUT_BIND` | `FanOutBind` (string) | `"0.0.0.0"` | listen address |

Follow `FromEnv()` pattern. Segment size / handshake timeout stay internal constants (ctor-injectable for tests). Update `.env.example`.

### `src/MarketDataFeed/Worker.cs`

```csharp
MessageStore? store = null;
Task fanOutTask = Task.CompletedTask;
if (_options.FanOutPort > 0)
{
    store = new MessageStore();
    fanOutTask = new FanOutServer(store, _options,
        _loggerFactory.CreateLogger<FanOutServer>()).RunAsync(stoppingToken);
}
var connectMgr = new ConnectManager(_options, natsPublisher.Writer, ..., natsPublisher, store);
// shutdown: await fanOutTask;
```

`Program.cs`, `BufferRental.cs`, `ItchSubjects.cs`: **no changes**. `NatsPublisher.cs` changed only for the `IMessageSink` rename (implements the renamed interface, `PurgeStreamAsync` → `ResetAsync`) — its NATS publish behavior is otherwise untouched.

## Threading / memory model

- Writer: single logical thread (sequential sessions) — `Append`/`Signal`/`Reset` never concurrent with each other.
- Publication: plain byte writes → `Volatile.Write(Committed)` release; readers `Volatile.Read(Committed)` acquire, only touch bytes below it (immutable after commit).
- Segment chain/head: volatile write/read. Epoch: `Volatile.Read/Write` on long.
- Reset vs readers: reader may finish copying already-committed old-epoch frames (valid pre-reset data); next `ReadAsync` sees epoch bump → 0. GC (not pooling) prevents reuse-under-reader.

## Edge cases to cover in tests

Pre-increment seq; 'G' not stored; reset on every session incl. MDF failover (clients disconnected, history dropped — mirrors NATS purge, accepted); startSeq clamp low / park high / empty store park; types omitted or `*` = all; malformed/partial/timed-out handshake line → close; client bytes after handshake → close; handshake seq > uint.MaxValue clamp; upstream seq > uint.MaxValue → checked cast throws (unreachable intraday); frames never split across segments or sends; slow client never evicted, receives everything after catch-up.

## Implementation order + verification (all steps done)

1. ☑ **`MessageStore` + `test/MarketDataFeed.Tests/MessageStoreTests.cs`** (pure, no deps). `Method_Scenario_ExpectedResult` naming: `Append_SingleMessage_CursorReadsWireFrame` (assert exact BE header bytes), `CreateCursor_StartSeqInMiddle_SkipsEarlierFrames`, `CreateCursor_StartSeqBeyondTail_ReceivesFutureAppends`, `CreateCursor_StartSeqBelowBase_ClampsToBase`, `ReadAsync_TypeFilter_ReturnsOnlyMatchingFrames`, `Reset_WakesParkedCursor_ReadReturnsZero`, `Append_ExceedsSegment_RollsAndCursorSpansSegments` (tiny segmentSize), `ReadAsync_ConcurrentWriterAndReaders_AllFramesDeliveredInOrder` (1 writer, 3 cursors stress). 8/8 passing.
2. ☑ **Client/ConnectManager hooks + tests**: extended `ClientTests` via existing `[UnsafeAccessor]` `ProcessBuffer` technique: `ProcessBuffer_WithStore_AppendsPayloadWithPreIncrementSeq`, `ProcessBuffer_GPacket_NotAppendedToStore`. Passing.
3. ☑ **Options + ConfigTests** for the 2 env vars. Passing.
4. ☑ **`FanOutServer` + `FanOutServerTests.cs`** — first loopback harness in repo: real socket on `127.0.0.1:0`, bound port exposed internally. Tests: `RunAsync_HandshakeWithStartSeq_ReplaysStoreThenStreamsLive`, `RunAsync_TypeFilter_SendsOnlyMatchingTypes`, `RunAsync_MalformedHandshake_Closes`, `RunAsync_PartialHandshake_TimesOutAndCloses`, `RunAsync_StoreReset_ClosesDownstreamConnection`, `RunAsync_SlowClient_ReceivesEverythingAfterCatchUp`. 6/6 passing (re-ran 3x in Release to confirm the reset-race fix held).
5. ☑ **Worker wiring + `.env.example`**. `dotnet build -c Release` clean, full `dotnet test` 76/76 passing in Debug and Release. Manual smoke test against the real compiled worker: `FANOUT_PORT` set, connected an external raw socket client, sent `1\n` handshake, observed correct parked-cursor behavior on an empty store and clean close on a malformed handshake.

## Open item to confirm with downstream team

Handshake line format `"<startSeq> <types>\n"` — documented in `FanOutServer.cs` header; must match downstream client implementations.
