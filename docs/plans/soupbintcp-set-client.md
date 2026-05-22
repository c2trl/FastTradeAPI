# Plan: SoupBinTCP SET Market Data Client

## Problem summary

Build a high-performance SoupBinTCP client connecting to Stock Exchange of Thailand (SET) ITCH market data feed. Process Glimpse snapshot + MDF real-time data, publish ITCH messages to NATS by message type via concurrent publish. Zero-alloc hot path. K8s-native config via env vars.

Requirements: `docs/brainstorms/soupbintcp-set-client.md`

CEO Review: adopted single `SetItchClient` with state machine (merged Glimpse + MDF). Double-channel NATS pipeline.

## Relevant learnings

None — greenfield project.

## Scope boundaries

**In scope:**
- SoupBinTCP framing (2-byte BE length + 1-byte type + payload)
- Glimpse snapshot: connect seq=1, read all packets, extract "G" end-of-snapshot seq
- ITCH MDF real-time: connect with seq, read Sequenced Data ("S") packets, push to Channel
- Double-channel NATS pipeline: msg channel → `PublishConcurrentAsync` → future channel → FutureHandler
- Auto-reconnect: MDF-first (with last seq), Glimpse fallback on failure
- Config via environment variables
- Zero-alloc hot path (ArrayPool, BufferRental, Span, Channel with PacketSlice)

**Out of scope:**
- ITCH message body parsing (beyond msg type byte)
- MDFA gateway (news + LiVE)
- MoldUDP64 protocol
- Persistent storage
- Dashboard/UI

## Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                         Worker Host                                  │
│                                                                      │
│  ┌────────────────┐     ┌───────────────┐     ┌──────────────────┐  │
│  │  SetItchClient  │────►│  ItchFrame    │────►│  NatsJSPublish   │  │
│  │  (state machine)│     │  Writer       │     │  ConcurrentFuture│  │
│  │                 │     │               │     │  Channel         │  │
│  │  IDLE           │     │ PacketSlice   │     │                  │  │
│  │  → GLIMPSE_CONN │     │ → switch type │     │  FutureHandler   │  │
│  │  → GLIMPSE_RECV │     │ → publish     │     │  (optional)      │  │
│  │  → MDF_CONN     │     │ → Dispose()   │     │  tracks ack/err │  │
│  │  → MDF_STREAM   │     │               │     │                  │  │
│  │  → RECONNECT     │     │               │     │                  │  │
│  └────────┬───────┘     └───────────────┘     └──────────────────┘  │
│           │                        ▲                                 │
│           │  Channel<PacketSlice>  │  Channel<NatsJSPublish          │
│           │        (struct)        │  ConcurrentFuture>              │
│           ▼                        │                                 │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │                   ReconnectManager                              │  │
│  │  MDF reconnect with last seq → fail → Glimpse fallback → retry  │  │
│  └───────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

### Data flow

```
TCP socket bytes
  ↓ ArrayPool<byte>.Shared.Rent(65536) + new BufferRental { RefCount = 0 }
  ↓ ReadOnlySpan<byte> parse: 2-byte length (big-endian) + 1-byte type
  ↓ if type == 'S': RefCount++ → new PacketSlice(rental, off, len)
  ↓ Channel<PacketSlice>.WriteAsync(slice)                     ← Channel 1 (msg)
  ↓ ItchFrameWriter: slice.Payload.Span[0] → switch → subject
  ↓ natsJSContext.PublishConcurrentAsync(subject, slice.Payload)
  ↓ slice.Dispose() → --RefCount → if 0 && ProducerDone → Return()
  ↓ After loop: ProducerDone = true → Return() (guard handles double)
  ↓ Channel<NatsJSPublishConcurrentFuture>.WriteAsync(future)  ← Channel 2 (future)
  ↓ FutureHandler: await future completion, log errors
```

### Buffer management

One TCP read = one BufferRental. RefCount tracks outstanding slices in channel. ProducerDone prevents premature return. Producer always calls Return() — Interlocked.Exchange guard prevents double-return.

```csharp
internal sealed class BufferRental
{
    public byte[] Buffer;
    public int RefCount;
    public volatile bool ProducerDone;

    public void Return()
    {
        var b = Interlocked.Exchange(ref Buffer, null!);
        if (b != null)
            ArrayPool<byte>.Shared.Return(b);
    }
}

internal readonly struct PacketSlice : IDisposable
{
    private readonly BufferRental _rental;
    public readonly int Offset;
    public readonly int Length;

    public ReadOnlyMemory<byte> Payload =>
        _rental.Buffer.AsMemory(Offset, Length);

    public void Dispose()
    {
        if (--_rental.RefCount <= 0 && _rental.ProducerDone)
            _rental.Return();
    }
}
```

Allocations: 1 BufferRental class per TCP read (~64KB). Zero alloc per msg in hot path.

### NATS subject pre-compute

String interpolation per msg = alloc. Pre-compute all ITCH subjects once at startup.

```csharp
internal sealed class ItchSubjects
{
    // ITCH message types — fill from SET CONNECT ITCH Spec v1.10
    public readonly string SystemEvent;     // 'S'
    public readonly string StockDirectory;  // 'R'
    public readonly string StockTrading;    // 'H'
    // TODO: fill remaining types from SET ITCH spec
    public readonly string Unknown;

    public ItchSubjects(string stream)
    {
        SystemEvent    = $"{stream}.S";
        StockDirectory = $"{stream}.R";
        StockTrading   = $"{stream}.H";
        // TODO: fill remaining from SET ITCH spec
        Unknown        = $"{stream}.UNKNOWN";
    }
}
```

Hot path — switch compiles to jump table, zero alloc, no bounds check:

```csharp
byte mt = payload.Span[0];
string? subject = mt switch
{
    (byte)'S' => _subjects.SystemEvent,
    (byte)'R' => _subjects.StockDirectory,
    (byte)'H' => _subjects.StockTrading,
    // TODO: fill remaining from SET ITCH spec
    _         => null,
};

if (subject is null)
{
    logger.LogWarning("Unknown ITCH msg type: {Type}", (char)mt);
    slice.Dispose();
    continue;
}
```

## Implementation units

### Unit 1: Config binding

| Aspect | Detail |
|--------|--------|
| **Goal** | Strongly-typed config from env vars, registered in DI |
| **Files** | `SoupBinTCP/Config.cs` (create) |
| **Patterns** | `IOptions<T>`, env var override |
| **Test scenarios** | Parse all env vars correctly; defaults applied when env unset; invalid port rejects; missing required var crashes |
| **Verification** | `dotnet build`; unit test reads env vars and validates |
| **Dependencies** | None |

**TDD gate:** Write test that reads env vars → asserts config values → implement → pass.

---

### Unit 2: SoupBinTCP packet struct + BufferRental + PacketSlice

| Aspect | Detail |
|--------|--------|
| **Goal** | `SoupBinTCPPacket` parser on span. `BufferRental` class with volatile ProducerDone. `PacketSlice` struct for zero-alloc channel transport |
| **Files** | `SoupBinTCP/SoupBinTCPPacket.cs` (create), `SoupBinTCP/BufferRental.cs` (create), `SoupBinTCP/PacketSlice.cs` (create) |
| **Test files** | `test/MarketDataFeed.Tests/SoupBinTCPPacketTests.cs`, `test/MarketDataFeed.Tests/BufferRentalTests.cs`, `test/MarketDataFeed.Tests/BufferSafetyTests.cs` |
| **Patterns** | `ReadOnlySpan<byte>`, `BinaryPrimitives.ReadUInt16BigEndian`, plain int RefCount, volatile ProducerDone, Interlocked.Exchange guard on Return |
| **Test scenarios** | Parse valid packet; reject short buffer; parse max-length packet |
| **Buffer safety** | Dedicated test suite — see section below |
| **Verification** | `dotnet test` |
| **Dependencies** | None |

**TDD gate:** Write test that feeds bytes → asserts correct length, type, payload → implement → pass.

---

### Buffer safety tests

Dedicated concurrent test suite for BufferRental + PacketSlice. Run alongside Unit 2.

| Test | Procedure | Assertion |
|------|-----------|-----------|
| **Producer returns first** | Producer creates N slices, sets ProducerDone, calls Return(). Consumer disposes all slices. | Buffer returned exactly once. Interlocked.Exchange guard passes. |
| **Consumer returns first** | Consumer --RefCount=0 before flag set → skips. Producer sets flag, reads RefCount=0 → Return(). | Buffer returned exactly once. |
| **High concurrency stress** | 1000 iterations. Separate threads for produce + consume. Random delays inserted. | No buffer leak. No double return. All slices deliver valid data. |
| **Double-return guard** | Force Return() on same BufferRental twice. | 2nd call: Interlocked.Exchange returns null → skip. |
| **Partial TCP reassembly** | ITCH msg across 2 reads. Leftover bytes passed to next BufferRental. | All data intact. No copy needed. |

**TDD gate:** Write concurrent test spawning producer thread (creates slices) + consumer thread (disposes). Track Return call count. Run 1000 iterations with random Thread.SpinWait to surface races. Assert 1x Return per BufferRental.

---

### Unit 3: SetItchClient — connection + login + framing + state machine

| Aspect | Detail |
|--------|--------|
| **Goal** | Single client class. State machine: IDLE → GLIMPSE_CONNECT → GLIMPSE_RECV → MDF_CONNECT → MDF_STREAM → RECONNECT. Socket connect, login request/response, packet framing, heartbeat. Buffer management: rent BufferRental per TCP read, ++RefCount per 'S' packet, set ProducerDone + Return after loop |
| **Files** | `SoupBinTCP/SetItchClient.cs` (create) |
| **Test files** | `test/MarketDataFeed.Tests/SetItchClientTests.cs` |
| **Patterns** | `Socket`, `BufferRental`, `PacketSlice`, `Channel<PacketSlice>`, `ReadOnlySpan`, `Timer`, `ValueTask`, state enum + switch |
| **Test scenarios** | Login flow (Glimpse seq=1, MDF with seq); login rejected; partial packet reassembly; server heartbeat; heartbeat timeout triggers reconnect; "G" end-of-snapshot detection; MDF "S" packet → PacketSlice → channel push |
| **Verification** | `dotnet test` with mock TCP server |
| **Dependencies** | Units 1 + 2 |
| **Buffer/socket** | 64KB buffer (tunable via `SOCKET_BUFFER_SIZE`). Partial packet reassembly: keep leftover bytes + new BufferRental for next read. |

**TDD gate:** Mock TCP server sending Glimpse flow → test state transitions, seq extraction, and buffer lifecycle → implement → pass.

---

### Unit 4: ItchFrameWriter + ItchSubjects

| Aspect | Detail |
|--------|--------|
| **Goal** | Background task: read `Channel<PacketSlice>` (msg channel), extract 1st byte via switch on pre-computed subjects, call `PublishConcurrentAsync`, write future to channel, then `slice.Dispose()` — unknown type logs + drops |
| **Files** | `SoupBinTCP/ItchFrameWriter.cs` (create), `SoupBinTCP/ItchSubjects.cs` (create) |
| **Test files** | `test/MarketDataFeed.Tests/ItchFrameWriterTests.cs` |
| **Patterns** | `ChannelReader`, `INatsJSContext.PublishConcurrentAsync`, `ValueTask`, switch with pre-computed fields |
| **Zero-alloc key** | Subjects pre-computed once. No string alloc, no bounds check in hot path |
| **Test scenarios** | Known type → correct subject; unknown type → log + drop (no publish); empty channel → clean exit; NATS failure → error logged; slice.Dispose() triggers Return when ProducerDone |
| **Verification** | `dotnet test` with mock NATS context |
| **Dependencies** | Units 2 + 3, NATS.Net package |

**TDD gate:** Write payload to msg channel → mock NATS asserts correct subject + payload → implement → pass.

---

### Unit 5: FutureHandler (optional)

| Aspect | Detail |
|--------|--------|
| **Goal** | Background task: read `Channel<NatsJSPublishConcurrentFuture>`, await each, log success/failure |
| **Files** | `SoupBinTCP/FutureHandler.cs` (create) |
| **Test files** | `test/MarketDataFeed.Tests/FutureHandlerTests.cs` |
| **Patterns** | `ChannelReader`, `await future.WaitForCompletionAsync()`, logging |
| **Test scenarios** | Future OK → logged; future fails → error logged; channel completes → clean exit |
| **Verification** | `dotnet test` |
| **Dependencies** | Unit 4 |

**TDD gate:** Write future to channel → mock future completes → assert log output → implement → pass.

---

### Unit 6: ReconnectManager

| Aspect | Detail |
|--------|--------|
| **Goal** | On disconnect: attempt MDF reconnect with last seq. If fail → spawn Glimpse flow → retry MDF with new seq |
| **Files** | `SoupBinTCP/ReconnectManager.cs` (create) |
| **Test files** | `test/MarketDataFeed.Tests/ReconnectManagerTests.cs` |
| **Patterns** | State machine, Timer for retry delay, delegates back to SetItchClient |
| **Test scenarios** | MDF reconnect succeeds; MDF fails → Glimpse → MDF succeeds; both fail → backoff |
| **Verification** | `dotnet test` with controlled mock server |
| **Dependencies** | Unit 3 |

**TDD gate:** Mock server tracks reconnect attempts → assert MDF-first then Glimpse fallback → implement → pass.

---

### Unit 7: Worker orchestration + DI wiring

| Aspect | Detail |
|--------|--------|
| **Goal** | Worker.cs: on start → create msg channel + future channel → start SetItchClient → start ItchFrameWriter → start FutureHandler (optional). Program.cs registers all services |
| **Files** | `Program.cs` (modify), `Worker.cs` (modify), `MarketDataFeed.csproj` (modify — add NATS.Net) |
| **Test files** | `test/MarketDataFeed.Tests/MarketDataFeed.Tests.csproj` (create), `test/MarketDataFeed.Tests/WorkerTests.cs` |
| **Patterns** | `BackgroundService`, `Channel<T>`, `IHostedService` |
| **Test scenarios** | Full startup flow; graceful shutdown; Channel cap at 1000 → backpressure blocks SetItchClient |
| **Verification** | `dotnet build`; `dotnet run` connects and logs |
| **Dependencies** | All prior units |

**TDD gate:** N/A — integration verification.

---

## Performance comparison

Assumptions: 100K msg/s, avg 200B payload, 64KB TCP read ≈ 300 msgs/batch. Server GC background mode.

### Approaches

| | BufferRental + volatile (plan) | BufferRental + Interlocked | Copy per msg (ArrayPool) |
|---|---|---|---|
| **Hot path cost** | plain ++/-- (~1 ns per msg) | Interlocked.Increment/Decrement (~40 ns per msg) | ArrayPool.Rent + memcpy 200B + Return (~130 ns per msg) |
| **Alloc per read** | 1 BufferRental class (~32B) | 1 BufferRental class (~32B) | 0 (ArrayPool recycles) |
| **GC pause amortized** | 1 gen0 per ~30 min → ~10 μs | 1 gen0 per ~30 min → ~10 μs | 0 |
| **GC impact on latency** | ~10 μs every 30 min | ~10 μs every 30 min | None |
| **CPU per 100K msg** | **~0.2 ms/s** | **~4 ms/s** (100K × 40 ns) | **~13 ms/s** (100K × 130 ns) |
| **Memory in flight** | ~192 KB | ~192 KB | ~20 MB (pooled) |
| **Bug surface** | Concurrent ref-count, ProducerDone, guard | Concurrent ref-count + Interlocked | Trivially safe |
| **Complexity** | Medium | Medium | Low |
| **Latency stability** | ✅ Flat (GC 1× per 30 min) | ✅ Flat (GC 1× per 30 min) | ✅ Perfect |

### GC detail

Server GC gen0 = background concurrent collection. Managed threads not stopped. Only ~10 μs at safe points. Not a full STW pause.

**GC cost amortized over 1 second:**

| | BufferRental class (32B @ 333/s) | Copy per msg |
|---|---|---|
| Alloc rate | ~10 KB/s | 0 |
| Gen0 interval (server GC) | ~30 min | ∞ |
| Amortized GC CPU/s | ~0.005 ms/s | 0 |

### Verdict

All three zero-GC for practical purposes with Server GC. Choice depends on CPU budget:

- **BufferRental + volatile (plan):** ~0.2 ms/s CPU. Best headroom for >500K msg/s. Medium complexity.
- **BufferRental + Interlocked:** ~4 ms/s CPU. Same complexity, more CPU cost. No advantage over volatile plan.
- **Copy per msg:** ~13 ms/s CPU. Simplest code. Good up to ~500K msg/s.

**Plan uses BufferRental + volatile** for maximum throughput headroom while keeping GC flat.

## Verification strategy

| Level | Command | When |
|-------|---------|------|
| Build | `dotnet build` | After each unit |
| Unit tests | `dotnet test` | After units 1-6 |
| Integration | `dotnet run` with env vars | After unit 7 |
| Zero-alloc check | `dotnet run -c Release --project test/MarketDataFeed.Benchmarks` | After all units |

## Benchmarks

Run real measurements after implementation, not estimates. Use `BenchmarkDotNet`. Create `test/MarketDataFeed.Benchmarks/`.

### Benchmarks to run

| Benchmark | What it measures | Expected (plan) vs Actual |
|-----------|-----------------|---------------------------|
| `BufferRentalThroughput` | ++/-- + ProducerDone + Return lifecycle at 300 msgs/batch | ~2 ns/msg |
| `PacketSliceCreate` | Create PacketSlice from span | ~0 alloc |
| `ItchSubjectSwitch` | Switch on byte → pre-computed string | ~0 alloc |
| `PublishConcurrentAsync` | Call with pre-computed subject + payload | ~(NATS internal) |
| `FullPipeline` | TCP read → parse → channel → publish → dispose (in-memory mock) | ~1300 ns/msg |
| `AllocationCounter` | Confirm zero alloc in hot path | 0 bytes per msg |

### Comparison benchmarks

Run same `FullPipeline` with alternate buffer strategies:

| Benchmark | Approach |
|-----------|----------|
| `FullPipeline_Volatile_Plan` | BufferRental + volatile ProducerDone (current plan) |
| `FullPipeline_Interlocked` | BufferRental + Interlocked on all ops |
| `FullPipeline_CopyPerMsg` | ArrayPool.Rent + memcpy + Return per msg |

### Command

```bash
dotnet run -c Release --project test/MarketDataFeed.Benchmarks
```

Output to `test/MarketDataFeed.Benchmarks/BenchmarkDotNet.Artifacts/`. Compare against estimates. Update design decisions if real numbers deviate >50% from estimates.

## Design decisions (CEO Review)

| Decision | Value |
|----------|-------|
| Client architecture | Single `SetItchClient` with state machine (merged Glimpse + MDF) |
| Buffer management | BufferRental class. plain int RefCount (++ per slice, -- on dispose). volatile ProducerDone flag. Producer always calls Return() — Interlocked.Exchange guard prevents double-return. No Interlocked on hot path. |
| NATS subjects | Pre-computed ItchSubjects class + switch on byte — zero alloc. Unknown type → log + drop |
| Missing config | Crash at startup — validate all required env vars |
| Reconnect | MDF-first with last seq → Glimpse fallback if fail |
| Channel capacity | 1000 items (bounded). Full = backpressure to socket read |
| FutureHandler | Config flag `FUTURE_HANDLER_ENABLED`, default on — logs publish errors only |
| Socket buffer | 64KB (tunable via `SOCKET_BUFFER_SIZE`) |
| Partial packet | Keep leftover bytes + new BufferRental for next read |

## Config (environment variables)

| Variable | Default | Required | Description |
|----------|---------|----------|-------------|
| `GLIMPSE_HOST` | — | Yes | Glimpse server host |
| `GLIMPSE_PORT` | — | Yes | Glimpse server port |
| `GLIMPSE_USER` | — | Yes | Glimpse username |
| `GLIMPSE_PASS` | — | Yes | Glimpse password |
| `MDF_HOST` | — | Yes | MDF server host |
| `MDF_PORT` | — | Yes | MDF server port |
| `MDF_USER` | — | Yes | MDF username |
| `MDF_PASS` | — | Yes | MDF password |
| `NATS_URL` | `nats://localhost:4222` | No | NATS server URL |
| `NATS_STREAM` | `itch-marketdata` | No | NATS stream name prefix |
| `RECONNECT_DELAY_MS` | `5000` | No | Delay between reconnect attempts |
| `FUTURE_HANDLER_ENABLED` | `true` | No | Enable FutureHandler for publish tracking |
| `SOCKET_BUFFER_SIZE` | `65536` | No | TCP read buffer size |
