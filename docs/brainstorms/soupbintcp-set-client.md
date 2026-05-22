# SoupBinTCP SET Market Data Client

## Problem

Connect to Stock Exchange of Thailand (SET) ITCH market data feed. Need SoupBinTCP client that handles Glimpse snapshot + MDF real-time data, decodes ITCH messages, and publishes to NATS.

## Goals

- SoupBinTCP client for SET Glimpse (snapshot) and ITCH MDF (real-time price feed)
- Zero-alloc hot path per AGENTS.md constraints
- Publish all ITCH messages to NATS by message type
- Auto-reconnect with MDF-first strategy, Glimpse fallback
- Kubernetes-friendly config via environment variables

## Non-goals

- ITCH message decoding beyond SoupBinTCP framing (message body parsing done downstream)
- MDFA gateway (news + additional price feeds) — future
- MoldUDP64 protocol support
- Persistent storage of snapshot data
- Web dashboard or UI

## Architecture

### Approach: Two agents, shared SoupBinTCP base (chosen)

```
┌─────────────────────────────────────────────────────┐
│                   Worker Host                        │
│                                                      │
│  ┌──────────┐    ┌──────────────┐   ┌──────────┐   │
│  │ Glimpse  │───►│ SoupBinTCP   │   │  NATS    │   │
│  │ Agent    │    │ Client (base)│   │  Writer  │   │
│  │          │    │              │   │          │   │
│  │ short-   │    │ • socket     │   │ Channel  │   │
│  │ lived    │    │ • framing    │   │ consumer │   │
│  │          │    │ • heartbeat  │   │ → NATS   │   │
│  │          │    │ • reconnect  │   │ publish  │   │
│  └──────────┘    └──────┬───────┘   └──────────┘   │
│  ┌──────────┐           │                           │
│  │  MDF     │◄──────────┘                           │
│  │  Agent   │                                       │
│  │          │                                       │
│  │ long-    │                                       │
│  │ lived    │                                       │
│  └──────────┘                                       │
│         ┌─────────────┐                             │
│         │  Reconnect  │                             │
│         │  Manager    │                             │
│         │             │                             │
│         │ MDF first   │                             │
│         │ → Glimpse   │                             │
│         │ fallback    │                             │
│         └─────────────┘                             │
└─────────────────────────────────────────────────────┘
```

### Module breakdown

| Module | Responsibility |
|--------|---------------|
| `SoupBinTCPClient` | Base class. Socket connect, login sequence, packet framing (length + type + payload), heartbeat timer, reconnect logic |
| `GlimpseAgent` | Short-lived. Connects sequence=1, consumes all snapshot packets, extracts End-of-Snapshot sequence, disconnects. Passes seq to MDFAgent |
| `MdfAgent` | Long-lived. Connects with seq from Glimpse. Reads Sequenced Data packets, pushes ITCH payloads to Channel |
| `ItchFrameWriter` | Reads Channel, extracts ITCH msg type byte, publishes to NATS subject `{stream}.{msgType}` |
| `ReconnectManager` | On disconnect: try MDF reconnect with last seq. If fail → spawn GlimpseAgent then retry MDF |
| `SoupBinTCPPacket` | `readonly struct` — packet length, type byte, `ReadOnlyMemory<byte>` payload |

### Data flow (hot path)

```
TCP socket bytes
  ↓ ArrayPool<byte>.Rent()
  ↓ ReadOnlySpan<byte> parse: 2-byte length (big-endian) + 1-byte type
  ↓ if type == 'S': payload = ITCH message
  ↓ Channel<ReadOnlyMemory<byte>>.WriteAsync(payload)
  ↓ ItchFrameReader: read first byte = msg type
  ↓ NATS publish to {stream}.{msgType}
  ↓ ArrayPool<byte>.Return()
```

### Zero-alloc strategy

- Socket reads into rented `byte[]` from `ArrayPool<byte>.Shared`
- Packet parsing uses `ReadOnlySpan<byte>` — no substring or array slicing allocations
- ITCH payload passed as `ReadOnlyMemory<byte>` through Channel — no copy
- Frame headers (length, type) parsed inline, not allocated as objects
- Heartbeat responses written to stackalloc `byte[]` buffer

### State machine (per MDFAgent)

```
DISCONNECTED → CONNECTING → LOGIN_SENT → LOGGED_IN → STREAMING
                      ↑                                    │
                      └──────── RECONNECTING ←─────────────┘
                                        │
                                   MDF seq retry
                                        │ fail
                                   GLIMPSE_FALLBACK → (spawn GlimpseAgent)
```

## Config (environment variables)

| Variable | Default | Description |
|----------|---------|-------------|
| `GLIMPSE_HOST` | — | Glimpse server host |
| `GLIMPSE_PORT` | — | Glimpse server port |
| `GLIMPSE_USER` | — | Glimpse username |
| `GLIMPSE_PASS` | — | Glimpse password |
| `MDF_HOST` | — | MDF server host |
| `MDF_PORT` | — | MDF server port |
| `MDF_USER` | — | MDF username |
| `MDF_PASS` | — | MDF password |
| `NATS_URL` | `nats://localhost:4222` | NATS server URL |
| `NATS_STREAM` | `itch-marketdata` | NATS stream name |
| `RECONNECT_DELAY_MS` | `5000` | Delay between reconnect attempts |

## Error handling

| Failure | Behavior |
|---------|----------|
| TCP connect fail | Retry with backoff (RECONNECT_DELAY_MS) |
| Login rejected ("J") | Log + stop (credentials wrong) |
| Socket disconnect during streaming | ReconnectManager: MDF first → Glimpse fallback |
| Heartbeat timeout (no data 45s) | Force reconnect |
| NATS connection lost | Queue messages in Channel, retry connect |

## Success criteria

- Glimpse connects, processes all snapshot messages, extracts "G" end-of-snapshot seq
- MDF connects with Glimpse seq, receives real-time data
- All ITCH message types published to `{stream}.{msgType}` NATS subjects
- Reconnect: socket kill → MDF reconnects within 5s → data resumes
- Zero allocation in framing hot path (verified by AllocationProfiler or benchmark)
- Graceful shutdown on Ctrl+C

## Files to create/modify

| File | Action |
|------|--------|
| `SoupBinTCP/SoupBinTCPClient.cs` | Create — base client |
| `SoupBinTCP/SoupBinTCPPacket.cs` | Create — packet struct |
| `SoupBinTCP/GlimpseAgent.cs` | Create — snapshot agent |
| `SoupBinTCP/MdfAgent.cs` | Create — live feed agent |
| `SoupBinTCP/ReconnectManager.cs` | Create — reconnect orchestration |
| `SoupBinTCP/ItchFrameWriter.cs` | Create — Channel → NATS writer |
| `SoupBinTCP/Config.cs` | Create — env var config binding |
| `Program.cs` | Modify — register services |
| `Worker.cs` | Modify — orchestrate agents |
| `MarketDataFeed.csproj` | Modify — add NATS package |
