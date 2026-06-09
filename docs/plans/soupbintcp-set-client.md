# Plan: SoupBinTCP SET Market Data Client

## Problem summary

Build a high-performance SoupBinTCP client connecting to Stock Exchange of Thailand (SET) ITCH market data feed. Process Glimpse snapshot + MDF real-time data, publish ITCH messages to NATS by message type. Zero-alloc hot path. K8s-native config via env vars.

## Architecture (current)

```
Worker.cs
  ├── SetClient (Glimpse + MDF via shared RunReadLoopAsync)
  │   ├── Connect + send login → enter RunReadLoopAsync
  │   └── RunReadLoopAsync:
  │       └── loop:
  │           ├── ReadAsync: reuse _buffer with leftover offset + ReceiveAsync
  │           └── ProcessBuffer(sync):
  │               ├── BufferRental wraps buf (RefCount=1 default)
  │               ├── while(TryReadPacket(buf, total, ref offset, ...)):
  │               │   'J' → throw
  │               │   'S' + payload.Span[0] == 'G' → extract seq (Glimpse End of Snapshot)
  │               │   'S' + else → PacketSlice(rental, payload) → Channel<PacketSlice>
  │               └── Re-rent _buffer, copy leftover via Span.CopyTo
  │
  ├── RunHeartbeatAsync (PeriodicTimer, 1s, sends 'R')
  │
  └── ItchFrameWriter
      └── WaitToReadAsync + TryRead → subject lookup → PublishAsync → Dispose

Read per read:  ReceiveAsync into _buffer at leftover offset.
Leftover:       Copied into re-rented buffer. No separate pinned buffer.
Pool bucket:    2^16 (65536). No doubling from over-allocation.
```

## Scope boundaries

**In scope:**
- SoupBinTCP framing (2-byte BE length + 1-byte type + payload) via BinaryPrimitives
- Glimpse snapshot: connect seq=1, read all ITCH 'S' packets, extract 'G' end-of-snapshot seq (20-byte ASCII at offset 1)
- ITCH MDF real-time: connect with seq, read Sequenced Data ("S") packets, push to Channel
- Single NATS pipeline: msg channel → ItchFrameWriter → PublishAsync → slice.Dispose()
- Auto-reconnect: MDF-first (with last seq), Glimpse fallback on failure
- Config via environment variables
- Zero-alloc hot path (BufferRental + PacketSlice, ArrayPool, Span.CopyTo)

**Out of scope:**
- ITCH message body parsing (beyond msg type byte)
- Double-channel future pipeline (FutureHandler exists but unwired)
- MDFA gateway (news + LiVE)
- MoldUDP64 protocol
- Persistent storage, Dashboard/UI

## Buffer management

### BufferRental (pure Interlocked)

```csharp
internal sealed class BufferRental : IDisposable
{
    internal int RefCount = 1; // producer lease
    public required byte[] Buffer;

    public void AddRef() => Interlocked.Increment(ref RefCount);

    public void Return()
    {
        var b = Interlocked.Exchange(ref Buffer, null);
        if (b != null) ArrayPool<byte>.Shared.Return(b);
    }

    public void Dispose()
    {
        if (Interlocked.Decrement(ref RefCount) <= 0)
            Return();
    }
}
```

**Pattern:** RefCount starts at 1 (producer lease). PacketSlice constructor calls `rental.AddRef()`. `Dispose()` drops producer lease. Last consumer `PacketSlice.Dispose()` brings RefCount to 0 → `Return()`. No volatile, no MemoryBarrier, no ProducerDone flag.

### PacketSlice

```csharp
internal readonly struct PacketSlice : IDisposable
{
    private readonly BufferRental _rental;
    private readonly ReadOnlyMemory<byte> _payload;

    public PacketSlice(BufferRental rental, ReadOnlyMemory<byte> payload)
    {
        rental.AddRef();
        _rental = rental;
        _payload = payload;
    }

    public ReadOnlyMemory<byte> Payload => _payload;

    public void Dispose()
    {
        if (Interlocked.Decrement(ref _rental.RefCount) <= 0)
            _rental.Return();
    }
}
```

### Read cycle (per TCP read)

```
ReadAsync:
  1. ReceiveAsync → _buffer[leftover..]       ← leftover offset tracked, no re-rent
  2. Returns (_buffer, prev + read)

ProcessBuffer(buf, total):
  1. BufferRental { Buffer = buf }             ← wraps buf, owns ref (RefCount=1 default)
  2. while(TryReadPacket(buffer, total, ref offset, out type, out ReadOnlyMemory<byte> payload))
  3. 'S' data → PacketSlice(rental, payload)   ← AddRef + store payload as ReadOnlyMemory<byte>
  4. 'S'+'G' → extract seq from payload.Span[1..20] (ASCII, trimmed, parsed as long)
  5. Re-rent _buffer (new pool buf)            ← old buf alive via rental, consumers return it
  6. If leftover: buf[offset..].CopyTo(_buffer)
  7. If no leftover: _leftoverLen = 0
```

Per-read cost: 1 ArrayPool.Rent + 1 Span.CopyTo(≤4KB) + 1 ArrayPool.Return (via consumers). Leftover copy is ~200ns — 0.2% of a 64KB TCP read (~100μs).

TryReadPacket signature: `(byte[] buffer, int total, ref int offset, out byte type, out ReadOnlyMemory<byte> payload)`. Uses `BinaryPrimitives.ReadUInt16BigEndian` for length parsing. Offset advances naturally — no manual `total - span.Length` recalculation.

## All 20 ITCH message types

| Type | Byte | Subject suffix | Description |
|------|------|---------------|-------------|
| T | 0x54 | `.T` | Seconds |
| R | 0x52 | `.R` | Order Book Directory |
| e | 0x65 | `.e` | Exchange Directory |
| m | 0x6D | `.m` | Market Directory |
| M | 0x4D | `.M` | Combo OB Leg Directory |
| L | 0x4C | `.L` | Tick Size Table |
| k | 0x6B | `.k` | Price Limit |
| S | 0x53 | `.S` | System Event |
| O | 0x4F | `.O` | Order Book State |
| l | 0x6C | `.l` | Halt Information |
| b | 0x62 | `.b` | Market by Price |
| Z | 0x5A | `.Z` | Equilibrium Price |
| i | 0x69 | `.i` | Trade Ticker |
| I | 0x49 | `.I` | Trade Statistics |
| f | 0x66 | `.f` | iNAV |
| J | 0x4A | `.J` | Index Price |
| g | 0x67 | `.g` | Market Statistic |
| Q | 0x51 | `.Q` | Reference Price |
| h | 0x68 | `.h` | Open Interest |
| G | 0x47 | `.G` | End of Snapshot (Glimpse) — inside 'S' SoupBinTCP packet |

Lookup via `switch` expression on byte — JIT compiles to jump table. Zero alloc.

## Glimpse flow

```
RunGlimpseAsync:
  1. _stopAfterLogin = true
  2. Connect → send login 'L'
  3. RunReadLoopAsync:
       Receive data → ProcessBuffer writes ITCH 'S' packets to channel
       On 'S'+'G' (End of Snapshot): set _startSequence, return sawG=true
       _stopAfterLogin && sawG → break
  4. Send logout 'O' → DisposeAsync (return buffer, close socket)
  5. Return _startSequence
```

'G' packet payload format (from SET spec):
| Name | Offset | Length | Value | Notes |
|------|--------|--------|-------|-------|
| Msg Type | 0 | 1 | "G" | End of Snapshot Message |
| Sequence Number | 1 | 20 | Alpha-numeric, left-justified, space-padded | ASCII string, parsed as long |

## MDF flow

```
RunMdfAsync(startSeq):
  1. Connect → send login 'L' with `|seq={startSeq}`
  2. RunReadLoopAsync:
       Receive data → ProcessBuffer writes ITCH 'S' packets to channel
       On 'S'+'G' (login confirm): skip channel write, continue loop
       Runs until cancellation or disconnect
```

## Key design decisions

| Decision | Value |
|----------|-------|
| Buffer pattern | Pure Interlocked. RefCount=1 producer lease. PacketSlice ctor calls AddRef(). |
| PacketSlice lifecycle | `ctor → AddRef`, `Dispose → Decrement`. Stores ReadOnlyMemory<byte> directly. |
| Read buffer | Field `_buffer` reused per read with leftover offset. Re-rented each ProcessBuffer call. |
| Leftover | Copied inline to next re-rented buffer via Span.CopyTo. No separate pinned buffer. |
| Login | Connect + send login + enter main read loop. 'J' parsed inline. |
| 'G' handling | ITCH message inside 'S' SoupBinTCP packet, not standalone SoupBinTCP type. ASCII 20-char seq at payload offset 1. |
| Heartbeat | PeriodicTimer(1s) → client heartbeat 'R'. Server 'H' silently skipped. |
| Packet parsing | `TryReadPacket(byte[], int, ref int, out byte, out ReadOnlyMemory<byte>)` — direct array indexing, BinaryPrimitives for length. No span slicing. |
| Channel consumer | `WaitToReadAsync` + `TryRead` — no async enumerator overhead. |
| Channel | Unbounded — writer never blocks. Consumer (ItchFrameWriter) must keep up. |
| NATS lookup | Switch expression on byte, not Dictionary. |
| ITCH subjects | 20 pre-computed strings (19 types + UNKNOWN). |

## Changes from initial implementation

| Area | Before | After |
|------|--------|-------|
| TryReadPacket | `ref ReadOnlySpan<byte>` + span slicing | `(byte[], int, ref int)` + direct array indexing |
| PacketSlice ctor | `(BufferRental, int offset, int length)` — offset computed via Unsafe.ByteOffset | `(BufferRental, ReadOnlyMemory<byte> payload)` — stores directly, no unsafe |
| PacketSlice fields | `_rental`, `_offset`, `_length` + computed Payload | `_rental`, `_payload` (ReadOnlyMemory<byte>) — Payload returns field |
| Length parsing | `(data[0] << 8) \| data[1]` | `BinaryPrimitives.ReadUInt16BigEndian` |
| 'G' seq parsing | `payload.Slice(5, 4)` binary big-endian int | `payload.Span.Slice(1, 20).TrimEnd(' ')` ASCII → long.Parse |
| 'G' check guard | `_loginConfirmed` flag | Direct `payload.Span[0] != (byte)'G'` — 99% path first |
| BufferRental | `public int RefCount` (direct Interlocked.Increment) | `internal int RefCount`, `AddRef()` method |
| SaveLeftover | Dedicated method | Inlined in ProcessBuffer |
| Loop control | Manual `offset = total - span.Length` | `while(TryReadPacket(buf, total, ref offset, ...))` — offset advances naturally |
| RunReadLoopAsync | Returns `long?` from ProcessBuffer return | Returns void, stops on `_stopAfterLogin && sawG` |
| RunGlimpseAsync | Returns processBuffer result | Sends 'O' logout, calls DisposeAsync, returns `_startSequence` field |
| Class name | `SetItchOptions` | `SetOptions` |

## Benchmark results

### Packet length parsing

```
| Method          | PacketCount | Mean    | Ratio |
|---------------- |------------ |--------:|------:|
| ManualShift     | 100         | 62.5 ns | 1.00  |
| BclReadUInt16   | 100         | 56.7 ns | 0.91  |
| ManualShift     | 1000        | 606 ns  | 1.00  |
| BclReadUInt16   | 1000        | 600 ns  | 0.99  |
```

BinaryPrimitives not slower — JIT maps to `movbe` (Intel) / `rev16` (ARM).

### PacketSlice payload access

```
| Method              | Mean     | Ratio |
|-------------------- |---------:|------:|
| Compute-on-access   | 0.385 ns | 1.00  |
| Stored ReadOnlyMemory | 0.384 ns | 1.00  |
```

Identical. Stored Memory is cleaner — no recomputation.

### Memory.Span overhead

```
| Method        | Mean     | Ratio |
|-------------- |---------:|------:|
| SpanDirect    | 0.197 ns | 1.00  |
| MemoryViaSpan | 0.197 ns | 1.00  |
```

Zero-cost. JIT inlines `.Span` getter on array-backed Memory to a struct copy.

### Real pipeline (3000 TCP reads × 300 msgs = 900K total)

```
| Benchmark       | Mean     | Msgs/sec   | Allocated |
|---------------- |---------:|:----------:|:---------:|
| RealPipeline    | 89 ms    | ~10M/s     | 3.2 MB    |
```

Zero per-message GC allocation. BufferRental class (32B) allocated once per TCP read (~300 msgs).

### Command

```bash
dotnet run -c Release --project test/MarketDataFeed.Benchmarks --filter *
```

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
| `NATS_STREAM` | `itch-marketdata` | No | NATS subject prefix |
| `RECONNECT_DELAY_MS` | 5000 | No | Reconnect retry delay |
| `SOCKET_BUFFER_SIZE` | 65536 | No | TCP socket buffer size |
