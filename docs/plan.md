# MarketDataFeed — .NET 10 SoupBinTCP SET Market Data Feed Client

## Project layout

```
/FastTradeAP.slnx                — solution (MarketDataFeed + Tests + Benchmarks)
/src/MarketDataFeed/
├── MarketDataFeed.csproj        — .NET 10 Worker SDK project
├── Program.cs                   — entry: Host.CreateApplicationBuilder + DI
├── Worker.cs                    — BackgroundService: wires NatsPublisher + ConnectManager
├── AGENTS.md                    — dev constraints (zero alloc, Span, Channel, no MemoryBarrier)
└── SoupBinTCP/
    ├── Options.cs               — config from env vars (record types for endpoints)
    ├── BufferRental.cs          — ArrayPool rental with pure Interlocked ref-counting
    ├── PacketSlice.cs           — ref-counted slice over BufferRental (readonly struct)
    ├── Client.cs                — SoupBinTCP protocol: login, read loop, heartbeat, packet parser
    ├── ConnectManager.cs        — reconnection orchestration: Glimpse → MDF → failover loop
    ├── ItchSubjects.cs          — precomputed NATS subjects per ITCH type byte (switch jump table)
    └── NatsPublisher.cs         — JetStream publisher: concurrent publish + future ack channel

/test/
├── MarketDataFeed.Tests/
│   ├── MarketDataFeed.Tests.csproj
│   ├── ClientTests.cs           — TryReadPacket, BuildPacket, login payload format
│   ├── ConnectManagerTests.cs   — virtual TryConnect override: failover sequencing
│   ├── ConfigTests.cs           — Options.FromEnv parsing
│   ├── ItchSubjectsTests.cs     — all 19 ITCH type → subject mappings
│   ├── BufferRentalTests.cs     — single-thread ref-count lifecycle
│   ├── BufferRentalConcurrentTests.cs — multi-thread Interlocked races
│   └── BufferRentalStressTests.cs — long-duration randomized stress
└── MarketDataFeed.Benchmarks/
    ├── MarketDataFeed.Benchmarks.csproj
    ├── Program.cs               — BenchmarkDotNet with MemoryDiagnoser
    ├── RealPipelineBench.cs     — 3000 TCP reads × 300 msgs = 900K ITCH msgs
    ├── TryReadPacketBench.cs    — throughput benchmark for ref-based packet parsing
    └── (other bench files)
```

---

## SoupBinTCP protocol

### Packet wire format (big-endian length prefix)

```
[2 bytes: payload length] [1 byte: packet type] [N bytes: payload]
```

Length field counts bytes after itself (type + payload). Min valid packet: 3 bytes (length=1, type present, zero payload).

### Server → Client packets

| Type byte | Name | Payload |
|-----------|------|---------|
| `'A'` (0x41) | Login Accepted | Session(10 ASCII) + Sequence Number(20 ASCII), space-padded |
| `'J'` (0x4A) | Login Rejected | Reject Code(1 ASCII): `'A'`=unauthorized, `'S'`=session invalid. Server closes socket after sending. |
| `'S'` (0x53) | Sequenced Data | Variable-length ITCH message |
| `'H'` (0x48) | Server Heartbeat | Empty payload |

### Client → Server packets

| Type byte | Name | Payload |
|-----------|------|---------|
| `'L'` (0x4C) | Login Request | Username(6) + Password(10) + Requested Session(10) + Requested Sequence Number(20) — all ASCII, space-padded |
| `'R'` (0x52) | Client Heartbeat | Empty payload |
| `'O'` (0x4F) | Logout Request | Empty payload |

### Login Request payload layout

| Offset | Length | Content |
|--------|--------|---------|
| 0 | 6 | Username, right-padded with spaces |
| 6 | 10 | Password, right-padded with spaces |
| 16 | 10 | Requested Session: all spaces = join currently active session |
| 26 | 20 | Requested Sequence Number, left-padded with spaces. `1` = from start, `0` = most recent, `N` = resume from N |

### Login Accepted payload layout

| Offset | Length | Content |
|--------|--------|---------|
| 0 | 10 | Session ID, space-padded |
| 10 | 20 | Next sequence number to be sent, space-padded |

### Heartbeat

- Server sends `'H'` every 1s since last data. Client silently ignores.
- Client sends `'R'` every 1s via `PeriodicTimer` in background task. TCP read loop and heartbeat run concurrently via linked `CancellationTokenSource`.

### End-of-Snapshot 'G' message (inside 'S' packet payload)

| Offset | Length | Content |
|--------|--------|---------|
| 0 | 1 | `'G'` (0x47) |
| 1 | 20 | Sequence number as ASCII text, left-justified, space-padded |

Parse: `payload.Span.Slice(1, 20).TrimEnd((byte)' ')`, parse as `long`.

---

## ITCH message types

Type byte is first byte of SoupBinTCP `'S'` payload. Client does not parse beyond type byte. Subject: `{stream}.{suffix}` where `stream` = `NATS_STREAM` env var (default `itch-marketdata`).

| Type | Byte | Subject suffix | Glimpse | MDF | Description |
|------|------|---------------|---------|-----|-------------|
| T | 0x54 | `.T` | yes | yes | Seconds (time) |
| R | 0x52 | `.R` | yes | yes | Order Book Directory |
| e | 0x65 | `.e` | yes | yes | Exchange Directory |
| m | 0x6D | `.m` | yes | yes | Market Directory |
| M | 0x4D | `.M` | yes | yes | Combo Leg Directory |
| L | 0x4C | `.L` | yes | yes | Tick Size Table |
| k | 0x6B | `.k` | yes | yes | Price Limit |
| S | 0x53 | `.S` | | yes | System Event |
| O | 0x4F | `.O` | | yes | Order Book State |
| l | 0x6C | `.l` | | yes | Halt Info |
| b | 0x62 | `.b` | yes | yes | Market By Price |
| Z | 0x5A | `.Z` | | yes | Equilibrium Price |
| i | 0x69 | `.i` | | yes | Trade Ticker |
| I | 0x49 | `.I` | yes | yes | Trade Statistics |
| f | 0x66 | `.f` | yes | yes | iNAV |
| J | 0x4A | `.J` | yes | yes | Index Price |
| g | 0x67 | `.g` | yes | yes | Market Statistic |
| Q | 0x51 | `.Q` | yes | yes | Reference Price |
| h | 0x68 | `.h` | yes | yes | Open Interest |
| G | 0x47 | `.G` | yes (snapshot marker) | | End of Snapshot |

Unknown type bytes: log warning, drop.

---

## Config (environment variables)

Endpoint lists: first = primary, subsequent = DR failover tried in order.

| Variable | Default | Required | Description |
|----------|---------|----------|-------------|
| `GLIMPSE_ENDPOINTS` | — | Yes | Comma-separated `host:port` — primary, DR1, DR2, ... |
| `GLIMPSE_USER` | — | Yes | Glimpse username |
| `GLIMPSE_PASS` | — | Yes | Glimpse password |
| `MDF_ENDPOINTS` | — | Yes | Comma-separated `host:port` — primary, DR1, DR2, ... |
| `MDF_USER` | — | Yes | MDF username |
| `MDF_PASS` | — | Yes | MDF password |
| `NATS_URL` | `nats://localhost:4222` | No | NATS server URL |
| `NATS_STREAM` | `itch-marketdata` | No | NATS subject prefix |
| `RECONNECT_DELAY_MS` | 5000 | No | Delay before retrying glimpse after all endpoints fail |
| `SOCKET_BUFFER_SIZE` | 4194304 (4 MB) | No | OS socket receive buffer size |
| `PACKET_BUFFER_SIZE` | 65536 | No | Per-rental ArrayPool buffer size for packet processing |
| `NATS_STORAGE_TYPE` | `Memory` | No | JetStream storage type: `File` or `Memory` |
| `NATS_REPLICAS` | 1 | No | JetStream stream replication factor |

---

## Reconnection and failover

Loop until cancellation or MDF connects successfully:

1. **Glimpse (snapshot):** Walk `GlimpseEndpoints` in order. First success → get sequence number. All fail → wait `RECONNECT_DELAY_MS`, retry from step 1.
2. **Glimpse returns seq=1 (no data):** Retry glimpse immediately (no delay).
3. **MDF:** Walk `MdfEndpoints` in order with seq from glimpse. First success → worker returns (streaming starts). Each failure advances `seq` to whatever `Client.CurrentSeq` was at failure (may have advanced past startSeq).
4. **All MDF endpoints fail:** Reset seq=0, loop back to step 1 (re-glimpse).

Note: On MDF disconnect mid-stream (TCP read returns 0), the `TryConnect` returns `(false, client.CurrentSeq)`. ConnectManager then retries the next MDF endpoint with that last seq. If all MDF fail, re-glimpses from scratch.

---

## Pipeline architecture

```
TCP Socket → Client.ReadAsync (BufferRental) → Client.ProcessBuffer (TryReadPacket)
  → Channel<PacketSlice> → NatsPublisher.ProcessMessagesAsync
    → ItchSubjects.Resolve(msgType) → PublishConcurrentAsync(subject, payload)
      → Channel<NatsJSPublishConcurrentFuture> → NatsPublisher.ProcessFutureAsync (ack handler)
```

All stages zero-alloc on hot path. BufferRental uses ArrayPool<byte> with Interlocked ref-counting. PacketSlice is a `readonly struct` that increments rental ref count on construction and decrements on Dispose. Whoever brings ref count to 0 returns buffer to pool.

Heartbeat runs in a separate background task via `PeriodicTimer(1s)`, linked via `CancellationTokenSource` to the read loop.

---

## Key implementation choices

| Concern | Decision |
|---------|----------|
| Buffer management | `ArrayPool<byte>.Shared.Rent()` via `BufferRental`. Pure `Interlocked` ref-counting — no `volatile`, no `MemoryBarrier`. |
| PacketSlice lifetime | `readonly struct` holding rental ref + payload `ReadOnlyMemory<byte>`. `Dispose()` atomically decrements ref count. Last decrement returns buffer. |
| Packet parser | `Client.TryReadPacket(ref ReadOnlyMemory<byte> remaining, out byte type, out ReadOnlyMemory<byte> payload)` — pure span slicing, no allocation. |
| NATS publishing | `NatsJSContext.PublishConcurrentAsync` — non-blocking, returns future. Futures queued to separate channel for ack processing. |
| Concurrency | `Channel<PacketSlice>` (unbounded, single reader/writer) decouples TCP reader from NATS publisher. Separate bounded channel for ack futures. |
| Heartbeat | `PeriodicTimer` in dedicated task. Linked CTS with read loop — cancel on read exit or heartbeat error. |
| Subject lookup | `switch` on byte — JIT compiles to jump table. Faster than Dictionary for 19 entries. |
| DI | Singleton `Options`. `Worker` as `BackgroundService`. No interfaces (internal sealed classes). |
| Tests | xUnit + FluentAssertions. `ConnectManager` uses `protected virtual TryConnect` for mock-free testing. |

---

## Out of scope

- ITCH message body parsing beyond type byte
- MDFA gateway (news + LiVE price feed)
- MoldUDP64 protocol
- Persistent storage, dashboard, UI
- Multiple NATS streams/consumers
