# MarketDataFeed — SoupBinTCP SET Market Data Feed Client Specification

## Requirements

A golang background service that:

1. Connects to SET (Stock Exchange of Thailand) ITCH market data servers via SoupBinTCP protocol
2. Fetches a full order-book snapshot from the Glimpse server (snapshot endpoint)
3. Connects to the real-time MDF (Market Data Feed) server starting from the snapshot's last sequence number
4. Parses SoupBinTCP framing, extracts each ITCH message payload, and publishes each to NATS JetStream on a subject derived from the ITCH message type byte
5. Zero-alloc hot path — no per-message heap allocations during TCP read processing
6. On disconnect: retry MDF with last known sequence. If MDF fails, re-run Glimpse snapshot, then retry MDF from fresh sequence. Each server type has a primary endpoint and DR failover endpoints attempted in order.

---


## SoupBinTCP protocol

### Packet wire format (big-endian length prefix)

```
[2 bytes: payload length] [1 byte: packet type] [N bytes: payload]
```

The length field counts bytes after itself (type + payload). Minimum valid packet is 3 bytes (length=1, type present, zero payload).

### Server → Client packets

| Type byte | Name | Payload |
|-----------|------|---------|
| `'A'` (0x41) | Login Accepted | Session(10 ASCII) + Sequence Number(20 ASCII), space-padded |
| `'J'` (0x4A) | Login Rejected | Reject Code(1 ASCII): `'A'`=unauthorized, `'S'`=session invalid. Server closes the socket after sending. |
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

- Server sends `'H'` every 1 second since last data was sent. Client silently ignores these (no action).
- Client must send `'R'` every 1 second since last data was sent.

### Connection lifecycle

**Glimpse (snapshot):**
1. Connect to endpoint
2. Send Login Request with sequence=1
3. If server responds `'J'` → abort (throw/close)
4. If server responds `'A'` → enter read loop
5. Read loop: receive `'S'` packets. For each, forward the enclosed ITCH message payload. When an `'S'` packet contains a `'G'` End-of-Snapshot message, extract the sequence number and stop.
6. Send Logout Request `'O'`
7. Close connection. Return the extracted sequence number.

**MDF (real-time):**
1. Connect to endpoint
2. Send Login Request with the sequence number obtained from Glimpse
3. Read loop: receive `'S'` packets. Forward each ITCH message payload.
4. Run until the connection drops or cancellation is requested
5. On disconnect (TCP read returns 0 bytes), close and return last processed sequence number

### End-of-Snapshot 'G' message (inside 'S' packet payload)

| Offset | Length | Content |
|--------|--------|---------|
| 0 | 1 | `'G'` (0x47) |
| 1 | 20 | Sequence number as ASCII text, left-justified, space-padded |

Parse: take bytes [1..21), trim trailing spaces (0x20), parse as `long`.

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

---

## Reconnection and failover

Loop until cancellation or MDF connects successfully:

1. **Glimpse (snapshot):** Walk `GLIMPSE_ENDPOINTS` in order. First success → get sequence number. All fail → wait `RECONNECT_DELAY_MS`, retry from step 1.
2. **Glimpse returns seq=1 (no data):** Retry glimpse immediately (no delay).
3. **MDF:** Walk `MDF_ENDPOINTS` in order with seq from glimpse. First success → worker returns (streaming starts). Each failure advances `seq` was at failure (may have advanced past startSeq).
4. **All MDF endpoints fail:** Reset seq=0, loop back to step 1 (re-glimpse).


---

## Config (environment variables)

Endpoint lists are ordered: first entry is primary, subsequent entries are DR failover targets tried in sequence.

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
| `RECONNECT_DELAY_MS` | 5000 | No | Delay between reconnect attempts |
| `SOCKET_BUFFER_SIZE` | 65536 | No | TCP receive buffer size |

---

## Constraints

- Zero-alloc hot path: no per-message heap allocations during TCP packet parsing and dispatch.
- NATS publishing must be concurrent with TCP reading. Use an in-process channel for decoupling.
- All socket operations are async (`Socket.ReceiveAsync`/`SendAsync` with `Memory<byte>`).
- Target: `net10.0`. Packages: `Microsoft.Extensions.Hosting`, `NATS.Net`.

---

## Out of scope

- ITCH message body parsing beyond the type byte
- MDFA gateway (news + LiVE price feed)
- MoldUDP64 protocol
- Persistent storage, dashboard, UI
- Multiple NATS streams/consumers
