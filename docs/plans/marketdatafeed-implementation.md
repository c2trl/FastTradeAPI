# Plan: marketdatafeed — SoupBinTCP SET Market Data Feed Client

## Problem summary

Implement a Go background service that:
1. Connects to SET ITCH market data servers via SoupBinTCP protocol
2. Fetches full order-book snapshot from Glimpse server
3. Connects to real-time MDF server starting from snapshot's last sequence number
4. Parses SoupBinTCP framing, extracts ITCH messages, publishes to NATS JetStream
5. Zero-alloc hot path — no per-message heap allocations during TCP read processing
6. Disconnect recovery: retry MDF with last seq. If MDF fails, re-run Glimpse, retry MDF from fresh seq. Each server type has primary + DR failover endpoints.

## Relevant learnings

No prior solutions found in `docs/solutions/`. Greenfield project.

## Scope boundaries

**In scope:**
- SoupBinTCP client (Login, Sequenced Data, Heartbeat, Logout)
- Glimpse snapshot (login at seq=1, read until 'G' end-of-snapshot marker)
- MDF real-time streaming (login at given seq, continuous read)
- ITCH type-byte dispatch → NATS JetStream publish
- Endpoint failover (primary → DR1 → DR2 → ...)
- Reconnect loop with backoff
- Zero-alloc hot path
- Unit tests with mock TCP server
- Benchmarks for hot path

**Out of scope:**
- ITCH message body parsing beyond type byte
- MDFA gateway (news + LiVE price feed)
- MoldUDP64 protocol
- Persistent storage, dashboard, UI, metrics
- Multiple NATS streams/consumers
- Graceful shutdown beyond cancellation token

## Architecture decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Project layout | Flat Go package under `src/marketdatafeed/` | Go convention: lowercase package name. Tests in `*_test.go` alongside source. Benchmarks in same package. |
| Async I/O | `net.Conn` with goroutines + channels | Go net.Conn Read/Write block in goroutines; no async/await needed. Worker goroutine pumps TCP → channel → NATS publisher. |
| Decoupling | Generic SoupBinTCP client with `PacketHandler` callback | Single client handles connect/login/framing/heartbeat/logout. Glimpse and MDF are thin wrappers with different handlers — zero code dup. |
| Zero-alloc | `arena` or pooled byte slices via `sync.Pool` | Hot path reuses byte buffers. Single allocation per batch read, sliced for each message. |
| Config | `os.Getenv` + struct, no framework | Minimal deps. Single config struct populated at startup. |
| NATS client | `github.com/nats-io/nats.go` | Standard Go NATS client. JetStream API stable. |
| Failover | Ordered endpoint slice, iterate until success | Simple, matches spec. Each endpoint list is [primary, DR1, DR2, ...]. |
| Reconnect | Loop with `time.Ticker` / `time.After` | No external dependency needed. |
| Testing | `net/http/httptest`-style custom TCP test server | Start listener, accept conn, serve SoupBinTCP handshake + data, close. Full protocol simulation. |

No ADR-worthy decisions (all reversible, standard patterns).

## TDD enforcement (all units)

Every unit follows strict **RED → GREEN → REFACTOR** cycle:

| Step | Action | Gate |
|------|--------|------|
| RED | Write failing test for one scenario | `go test` fails with expected error |
| GREEN | Implement minimal production code | `go test` passes |
| REFACTOR | Clean code, remove dup, check coverage | `go test -cover` ≥ 85% target |

**Hard rules:**
- No production code written before a failing test exists
- Each test scenario is added as an independent RED→GREEN iteration (not one big batch)
- Table-driven tests encouraged for multiple input/output cases
- `TestMain` with shared mock TCP server setup where applicable
- End-of-unit: package-level `go test -cover` must meet ≥85% coverage
- Benchmarks: `go test -bench=. -benchmem` verifies zero-alloc constraint

**Violation rejection criteria** (from AGENTS.md):
- Implements code before failing test
- Lacks RED step verification
- Lacks GREEN step verification
- Skips verification entirely
- Uses placeholders or unstated assumptions

## Implementation units

### Unit 1: SoupBinTCP packet types and framing

**Goal:** Define all SoupBinTCP packet type constants, marshal/unmarshal LoginRequest/LoginAccepted/LoginRejected/SequencedData/Heartbeat/LogoutRequest. Implement length-prefixed frame reader (big-endian 2-byte length + 1-byte type + payload).

**Files:**
- `src/marketdatafeed/soupbintcp.go` — types, marshal, unmarshal
- `src/marketdatafeed/soupbintcp_test.go` — unit tests (table-driven)

**TDD steps:**
1. **RED:** Write table-driven test for `MarshalLoginRequest` with expected bytes → `go test` fails (no code)
2. **GREEN:** Implement marshal → test passes
3. **RED:** Write test for `ParseLoginAccepted` extracting session + seq → fails
4. **GREEN:** Implement parser → passes
5. **RED:** Write tests for error cases (short packet, length mismatch, truncated) → fail
6. **GREEN:** Implement validation → pass
7. **REFACTOR:** Clean up, verify coverage ≥85%

**Patterns to follow:**
- Go stdlib: define `const` for packet type bytes as `byte`
- Use `encoding/binary.BigEndian` for length prefix
- LoginRequest/LoginAccepted: fixed-size ASCII fields, space-padded
- `io.ReadFull` for exact byte reads

**Test scenarios:**
- Happy: marshal LoginRequest, parse back → matches
- Happy: parse LoginAccepted from raw bytes → session + sequence extracted
- Happy: parse LoginRejected with 'A', 'S' codes
- Happy: parse ServerHeartbeat (empty payload)
- Happy: parse SequencedData with ITCH payload
- Edge: minimum valid packet (length=1, type only)
- Edge: LoginRequest all-spaces session = join active
- Edge: Sequence number padding (left-padded spaces for request, right-padded for response)
- Error: packet shorter than 3 bytes
- Error: payload length mismatch (length field says N but fewer bytes available)
- Error: truncated multi-packet read

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run SoupBinTCP -count=1
cd src/marketdatafeed && go test -cover -run SoupBinTCP
```

**Dependencies:** None

---

### Unit 2: TCP connection manager with failover

**Goal:** Implement TCP connect/disconnect with endpoint failover. Given ordered endpoint list `[primary, DR1, ...]`, try each with timeout. First success returns connection. All fail returns error.

**Files:**
- `src/marketdatafeed/connection.go` — `DialWithFailover`, reconnect logic, `ConnWrapper` (tracks last seq)
- `src/marketdatafeed/connection_test.go` — tests with local TCP listener

**TDD steps:**
1. **RED:** Write test for `DialWithFailover` with one listening endpoint → fails
2. **GREEN:** Implement basic connect → passes
3. **RED:** Write test for failover (1st down, 2nd up) → fails
4. **GREEN:** Implement endpoint iteration → passes
5. **RED:** Write test for all endpoints down → fails
6. **GREEN:** Implement error return → passes
7. **RED:** Write test for connect timeout → fails
8. **GREEN:** Implement `net.DialTimeout` with deadline → passes
9. **REFACTOR:** Verify coverage ≥85%

**Patterns to follow:**
- `net.DialTimeout` with configurable timeout
- `io.Closer` interface for cleanup
- Store `lastSequenceNumber` on conn wrapper for reconnection

**Test scenarios:**
- Happy: connect to listening endpoint, returns conn
- Happy: first endpoint fails, second succeeds → ok
- All endpoints fail → returns error
- Connection drop detection (read returns 0 bytes / EOF)

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Connection -count=1
cd src/marketdatafeed && go test -cover -run Connection
```

**Dependencies:** Unit 1

---

### Unit 3: Generic SoupBinTCP client

**Goal:** Implement a single `Client` struct that handles the entire SoupBinTCP lifecycle:
1. Connect to endpoint, send LoginRequest, validate LoginAccepted/Rejected
2. Read loop: frame parser → type switch. Forward each 'S' payload to caller's `PacketHandler` callback. Silently drop 'H' server heartbeats.
3. Client heartbeat: send 'R' every 1s since last data or heartbeat sent
4. On disconnect (EOF/0-byte read) or context cancel: send Logout, close conn, return last sequence
5. Expose `DialWithFailover` internally: iterate endpoint list, first success wins

**Files:**
- `src/marketdatafeed/client.go` — `Client` struct, `NewClient()`, `Dial()`, `ReadLoop(ctx)`, `Close()`
- `src/marketdatafeed/client_test.go` — tests with mock TCP server

**TDD steps:**
1. **RED:** Write test for `NewClient` with mock TCP server that sends LoginAccepted → fails
2. **GREEN:** Implement `Dial` + login handshake → passes
3. **RED:** Write test for 'S' packet → handler called with payload → fails
4. **GREEN:** Implement frame reader → passes
5. **RED:** Write test for LoginRejected 'A' → returns error → fails
6. **GREEN:** Implement reject handling → passes
7. **RED:** Write test for 'H' server heartbeat → handler NOT called → fails
8. **GREEN:** Implement type switch with silent drop → passes
9. **RED:** Write test for disconnect → returns last seq → fails
10. **GREEN:** Implement EOF handling → passes
11. **RED:** Write test for `ErrStop` sentinel → ReadLoop stops clean → fails
12. **GREEN:** Implement sentinel check → passes
13. **RED:** Write test for client heartbeat 'R' after idle → fails
14. **GREEN:** Implement heartbeat ticker → passes
15. **RED:** Write test for context cancellation → clean exit → fails
16. **GREEN:** Implement ctx.Done() select → passes
17. **REFACTOR:** Zero-alloc check, coverage ≥85%

**Patterns to follow:**
- `ClientOptions` struct: `Username, Password, Session, Sequence int64, PacketHandler func([]byte) error, HeartbeatInterval time.Duration`
- `PacketHandler` returns error type `ErrStop` for Glimpse to signal "stop on 'G'"
- Zero-alloc: read buffer from `sync.Pool`, slice for each message, handler gets sub-slice
- Frame reader: read 2-byte length (big-endian), read N-byte payload, dispatch on type byte
- For 'S' packets: track sequence counter (increment per 'S' received)
- For 'H' packets: no-op, continue loop
- Heartbeat ticker: `time.NewTicker(1 * time.Second)`, reset on every received packet
- On EOF: return `io.EOF` wrapped with last seq for propagator
- On ctx.Done(): return ctx.Err()

**Test scenarios:**
- Happy: LoginAccepted → read 'S' packets → handler called for each
- Happy: server heartbeat 'H' → silently dropped, handler not called
- Happy: client heartbeat → sends 'R' after 1s idle (inspect via mock)
- Happy: disconnect → returns last seq via EOF
- Happy: context cancellation → clean exit
- Error: LoginRejected 'A' → returns error
- Error: LoginRejected 'S' → returns error
- Error: truncated frame (io.ErrUnexpectedEOF)
- Edge: `PacketHandler` returns `ErrStop` → ReadLoop stops without error
- Edge: zero-payload 'S' packet
- Edge: reconnect with explicit seq

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Client -count=1
cd src/marketdatafeed && go test -cover -run Client
```

**Dependencies:** Unit 1, Unit 2

---

### Unit 4: Glimpse snapshot (thin wrapper)

**Goal:** Thin public function wrapping generic SoupBinTCP client. Connect at seq=1, read until 'G' end-of-snapshot marker, return extracted sequence number.

**Files:**
- `src/marketdatafeed/glimpse.go` — `Glimpse(endpoints []string, user, pass string) (seq int64, err error)`
- `src/marketdatafeed/glimpse_test.go` — tests with mock TCP server

**TDD steps:**
1. **RED:** Write test for `Glimpse` with mock sending 'G' → expect seq → fails
2. **GREEN:** Implement handler with 'G' parse + `ErrStop` → passes
3. **RED:** Write test for empty snapshot (no 'G') → returns 1 → fails
4. **GREEN:** Implement fallback to seq=1 → passes
5. **RED:** Write test for LoginRejected → error propagated → fails
6. **GREEN:** Delegates to Client → passes
7. **RED:** Write test for trailing-space 'G' payload → correct seq → fails
8. **GREEN:** Implement `strings.TrimRight` on seq bytes → passes
9. **REFACTOR:** Verify coverage ≥85%

**Patterns to follow:**
- Create `Client` with `PacketHandler` that checks `payload[0] == 'G'`
- On 'G': parse bytes [1..21) trim spaces → `strconv.ParseInt`, return `ErrStop`
- On non-'G': return nil (ignore data packets during glimpse)
- Return seq from handler or error from ReadLoop
- Glimpse returns seq=1 when no 'G' received (empty snapshot)

**Test scenarios:**
- Happy: mock server sends LoginAccepted → multiple 'S' → final 'G' → returns seq
- Happy: empty snapshot (no 'G') → returns 1
- Error: LoginRejected 'A' or 'S' → abort
- Error: disconnect mid-stream
- Edge: 'G' payload trailing spaces → trimmed correctly

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Glimpse -count=1
cd src/marketdatafeed && go test -cover -run Glimpse
```

**Dependencies:** Unit 3 (generic client)

---

### Unit 5: MDF real-time (thin wrapper)

**Goal:** Thin public function wrapping generic SoupBinTCP client. Connect at given seq, forward every 'S' ITCH payload to output channel until disconnect or cancellation.

**Files:**
- `src/marketdatafeed/mdf.go` — `MDF(endpoints []string, seq int64, user, pass string, msgChan chan<- []byte, ctx context.Context) (lastSeq int64, err error)`
- `src/marketdatafeed/mdf_test.go` — tests with mock TCP server

**TDD steps:**
1. **RED:** Write test for `MDF` with mock sending packets → messages appear on channel → fails
2. **GREEN:** Implement handler writing to `msgChan` → passes
3. **RED:** Write test for disconnect → returns last seq → fails
4. **GREEN:** Delegates to Client → passes
5. **RED:** Write test for context cancellation → clean exit → fails
6. **GREEN:** Implement bounded send with ctx select → passes
7. **RED:** Write test for LoginRejected → error propagated → fails
8. **GREEN:** Delegates to Client → passes
9. **REFACTOR:** Verify coverage ≥85%

**Patterns to follow:**
- Create `Client` with `PacketHandler` that writes payload to `msgChan`
- Bounded channel send: `select { case msgChan <- payload: ...; case <-ctx.Done(): return ctx.Err() }`
- Return lastSeq from ReadLoop on disconnect

**Test scenarios:**
- Happy: packets → written to channel
- Happy: disconnect → returns last seq
- Happy: context cancellation → clean exit
- Channel full → backpressure handled via select

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run MDF -count=1
cd src/marketdatafeed && go test -cover -run MDF
```

**Dependencies:** Unit 3 (generic client)

---

### Unit 6: ITCH dispatcher + NATS publisher

**Goal:** Read ITCH payloads from channel, extract type byte (first byte of SoupBinTCP 'S' payload), compute NATS subject as `{stream}.{suffix}`, publish to JetStream. Zero-alloc hot path.

**Files:**
- `src/marketdatafeed/dispatcher.go` — type-to-subject map, `PublishITCH(ctx, msgChan, js nats.JetStreamContext, stream string)`
- `src/marketdatafeed/dispatcher_test.go` — tests with in-memory NATS (or mock)

**TDD steps:**
1. **RED:** Write test for known type byte 'T' (0x54) → subject `itch-marketdata.T` → fails
2. **GREEN:** Implement type-to-subject lookup → passes
3. **RED:** Write table-driven test for all 21 known types from spec → fails for missing entries
4. **GREEN:** Complete subject map → all pass
5. **RED:** Write test for unknown type byte → log warning, no publish → fails
6. **GREEN:** Implement unknown-type drop → passes
7. **RED:** Write test for `PublishITCH` with NATS mock → message received → fails
8. **GREEN:** Implement JetStream publish → passes
9. **RED:** Write test for concurrent messages → no race → fails
10. **GREEN:** Ensure thread-safe map read → passes
11. **REFACTOR:** Zero-alloc verification, coverage ≥85%

**Patterns to follow:**
- Subject map: `map[byte]string` initialized once, no alloc per message
- Unknown type byte: `log.Warnf("unknown ITCH type: %c", typeByte)`, drop
- Zero-alloc: reuse byte slices from pool. Each ITCH payload is a sub-slice of pooled read buffer.
- JetStream publish: `js.PublishAsync(subject, data)` for async (non-blocking)

**Test scenarios:**
- Happy: known type byte → correct subject constructed
- Happy: publish via NATS JetStream mock → message received
- Unknown type byte → logged, dropped
- All known types from spec table covered
- Concurrent publish with multiple messages

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Dispatcher -count=1
cd src/marketdatafeed && go test -cover -run Dispatcher
```

**Dependencies:** Unit 5 (MDF channel contract)

---

### Unit 7: Orchestrator (background service)

**Goal:** Implement top-level reconnect loop. For each iteration: run Glimpse → get seq → run MDF at seq. On MDF disconnect, retry with last seq. On MDF connect failure, re-run Glimpse. All endpoints fail → wait `RECONNECT_DELAY`, retry. Loop until cancellation.

**Files:**
- `src/marketdatafeed/orchestrator.go` — `Run(ctx, config, js)` main entry point
- `src/marketdatafeed/orchestrator_test.go` — integration tests with mock TCP servers

**TDD steps:**
1. **RED:** Write integration test with mock TCP servers → Glimpse returns seq, MDF runs → fails
2. **GREEN:** Implement basic Run() with mock injectable Glimpse/MDF → passes
3. **RED:** Write test for MDF disconnect → reconnects with last seq → fails
4. **GREEN:** Implement reconnect via MDF wrapper call → passes
5. **RED:** Write test for MDF all endpoints fail → re-runs Glimpse → fails
6. **GREEN:** Implement fallback to Glimpse → passes
7. **RED:** Write test for Glimpse all endpoints fail → delay → retry → fails
8. **GREEN:** Implement RECONNECT_DELAY backoff → passes
9. **RED:** Write test for Glimpse returns seq=1 → retry immediately → fails
10. **GREEN:** Implement early continue on seq≤1 → passes
11. **REFACTOR:** Verify coverage ≥85%

**Patterns to follow:**
- Glimpse seq returns 1 (no data): retry immediately per spec
- MDF connect fails → try next endpoint in list
- All MDF endpoints fail → reset seq=0, loop to Glimpse
- All Glimpse endpoints fail → wait `RECONNECT_DELAY`, retry Glimpse

**Pseudo-flow:**
```
for !ctx.Done():
  seq = 0
  // Glimpse phase — thin wrapper handles Dial + ReadLoop internally
  seq = Glimpse(config.GlimpseEndpoints, config.GlimpseUser, config.GlimpsePass)
  if seq <= 1: continue  // empty snapshot, retry immediately
  // MDF phase — thin wrapper handles Dial + ReadLoop per endpoint attempt
  for endpoint in config.MDFEndpoints:
    lastSeq = MDF([endpoint], seq, config.MDFUser, config.MDFPass, msgChan, ctx)
    if lastSeq > 0:
      seq = lastSeq
      break  // disconnect, retry MDF from lastSeq
    // failed to connect: try next endpoint
  if lastSeq == 0:
    // all MDF failed, re-glimpse from scratch
    sleep(config.ReconnectDelay)
```

**Test scenarios:**
- Happy: Glimpse → MDF → cancel → clean exit
- MDF disconnect → reconnects with last seq
- MDF all endpoints fail → re-runs Glimpse
- Glimpse all endpoints fail → delay → retry
- Glimpse returns seq=1 → retry immediately

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Orchestrator -count=1
cd src/marketdatafeed && go test -cover -run Orchestrator
```

**Dependencies:** Unit 4 (Glimpse), Unit 5 (MDF), Unit 6 (dispatcher channel contract)

---

### Unit 8: Configuration + entry point

**Goal:** Parse env vars into Config struct. Wire up `main()` with signal handling and orchestrator.

**Files:**
- `src/marketdatafeed/config.go` — `Config` struct, `LoadConfig() Config`, defaults
- `src/marketdatafeed/config_test.go`
- `src/marketdatafeed/main.go` — `main()`, setup logging, NATS connection, start orchestrator
- `src/marketdatafeed/main_test.go` — minimal smoke test

**TDD steps:**
1. **RED:** Write test for `LoadConfig` with all env vars set → correct struct → fails
2. **GREEN:** Implement struct + env reading → passes
3. **RED:** Write test for defaults (optional vars unset) → defaults applied → fails
4. **GREEN:** Implement defaults → passes
5. **RED:** Write test for missing required var → error → fails
6. **GREEN:** Implement validation → passes
7. **RED:** Write test for invalid numeric value → error → fails
8. **GREEN:** Implement parse error handling → passes
9. **RED:** Integration: `main.go` starts orchestrator on signal → fails
10. **GREEN:** Implement `main()` with signal.NotifyContext → passes
11. **REFACTOR:** Verify coverage ≥85%

**Patterns to follow:**
- `os.Getenv` with `os.LookupEnv` for required/optional
- `strconv.Atoi` for numeric env vars with defaults
- `strings.Split` for comma-separated endpoint lists
- Signal handling: `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)`

**Test scenarios:**
- Happy: all env vars set → correct Config
- Happy: defaults used for optional vars
- Missing required var → error
- Invalid numeric value → error

**Verification:**
```bash
cd src/marketdatafeed && go test -v -run Config -count=1
cd src/marketdatafeed && go test -cover -run Config
cd src/marketdatafeed && go build ./...
```

**Dependencies:** Unit 7 (orchestrator)

---

### Unit 9: Zero-alloc benchmarks

**Goal:** Verify hot path has zero heap allocations per message. Benchmark throughput of frame parsing + dispatch.

**Files:**
- `src/marketdatafeed/bench_test.go` — Go benchmarks in-package (standard `testing.B`)

**TDD steps (benchmark gate, not RED→GREEN):**
1. **SETUP:** Write benchmarks alongside production code
2. **MEASURE:** `go test -bench=. -benchmem` — assert `0 allocs/op` for hot path
3. **COMPARE:** Run with/without `sync.Pool` to confirm improvement
4. **GATE:** Throughput ≥100k msgs/sec, zero alloc per message

**Patterns to follow:**
- `testing.B.ReportAllocs()` — assert `0 allocs/op` for hot path
- Benchmark: SoupBinTCP frame parsing
- Benchmark: ITCH type dispatch + subject construction
- Benchmark: full pipeline (frame read → dispatch) excluding NATS
- Use `testing.B.RunParallel` for concurrent benchmarks

**Verification:**
```bash
cd src/marketdatafeed && go test -bench=. -benchmem -count=1
```

**Dependencies:** Unit 1, Unit 6

---

## Dependencies between units

```
Unit 1 (SoupBinTCP types)
  └── Unit 2 (TCP connection)
        └── Unit 3 (Generic Client)
              ├── Unit 4 (Glimpse wrapper)
              ├── Unit 5 (MDF wrapper)
              └── Unit 6 (Dispatcher + NATS) <── Unit 5 channel
                    └── Unit 7 (Orchestrator) <── Unit 4, Unit 5, Unit 6
                          └── Unit 8 (Config + main)

Unit 1 ──> Unit 9 (Benchmarks) <── Unit 6
```

**Parallel-safe groups:**
- Group A: Unit 1, Unit 2 (serial — types → connection)
- Group B: Unit 3 (depends on A)
- Group C: Unit 4, Unit 5, Unit 6 (depends on B, parallel with each other)
- Group D: Unit 7 (depends on C)
- Group E: Unit 8 (depends on D), Unit 9 (depends on A + Unit 6)

## Verification strategy

**Coverage target: ≥85%** across package. Gate enforced per-unit and at package level.

**Per-unit:** Listed above (targeted `go test -run ...` + `go test -cover -run ...`)

**Coverage report (human-readable):**
```bash
cd src/marketdatafeed && go test -coverprofile=coverage.out ./...
go tool cover -func=coverage.out | grep -E 'total|marketdatafeed'
```

**Coverage HTML (visual):**
```bash
cd src/marketdatafeed && go tool cover -html=coverage.out -o coverage.html
```

**Integration:**
```bash
cd src/marketdatafeed && go test -v -count=1 ./...
```

**Build:**
```bash
cd src/marketdatafeed && go build ./...
```

**Benchmark (zero-alloc gate):**
```bash
cd src/marketdatafeed && go test -bench=. -benchmem -count=1
```

**Full project:**
```bash
go vet ./...
cd src/marketdatafeed && go test -race -coverprofile=coverage.out -count=1 ./...
# Fail if <85%
go tool cover -func=coverage.out | tail -1 | awk '{print $NF}' | sed 's/%//' | awk '{if ($1 < 85) {print "Coverage " $1 "% < 85% — FAIL"; exit 1} else {print "Coverage " $1 "% — PASS"}}'
```

**Coverage gate script (`.github/scripts/check-coverage.sh` or inline):**
```bash
COV=$(go tool cover -func=coverage.out | tail -1 | awk '{print $NF}' | sed 's/%//')
if [ "$(echo "$COV < 85" | bc)" -eq 1 ]; then
  echo "FAIL: coverage $COV% < 85%"
  exit 1
fi
echo "PASS: coverage $COV%"
```

---

## Env config reference

| Variable | Required | Default | Go type |
|----------|----------|---------|---------|
| GLIMPSE_ENDPOINTS | Yes | — | `[]string` (comma-sep) |
| GLIMPSE_USER | Yes | — | `string` |
| GLIMPSE_PASS | Yes | — | `string` |
| MDF_ENDPOINTS | Yes | — | `[]string` (comma-sep) |
| MDF_USER | Yes | — | `string` |
| MDF_PASS | Yes | — | `string` |
| NATS_URL | No | `nats://localhost:4222` | `string` |
| NATS_STREAM | No | `itch-marketdata` | `string` |
| RECONNECT_DELAY_MS | No | `5000` | `int` (milliseconds) |
| SOCKET_BUFFER_SIZE | No | `4194304` (4MB) | `int` |
| PACKET_BUFFER_SIZE | No | `65536` | `int` |

## Project file tree (final)

```
FastTradeAPI/
├── spec.md
├── AGENTS.md
├── go.mod
├── go.sum
├── src/
│   └── marketdatafeed/
│       ├── main.go              — entry point + signal handling
│       ├── config.go             — env var parsing
│       ├── config_test.go
│       ├── soupbintcp.go         — packet types + framing marshal/unmarshal
│       ├── soupbintcp_test.go
│       ├── connection.go         — DialWithFailover
│       ├── connection_test.go
│       ├── client.go             — generic SoupBinTCP client (core)
│       ├── client_test.go
│       ├── glimpse.go            — Glimpse thin wrapper
│       ├── glimpse_test.go
│       ├── mdf.go                — MDF thin wrapper
│       ├── mdf_test.go
│       ├── dispatcher.go         — ITCH type-byte → NATS JetStream
│       ├── dispatcher_test.go
│       ├── orchestrator.go       — reconnect loop
│       ├── orchestrator_test.go
│       └── bench_test.go         — zero-alloc benchmarks
├── docs/
│   └── plans/
│       └── marketdatafeed-implementation.md
```
