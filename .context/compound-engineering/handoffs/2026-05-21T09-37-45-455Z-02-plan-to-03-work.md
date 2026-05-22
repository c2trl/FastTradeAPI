## Current Task
Continue from 02-plan to 03-work.

## Hot Context
- docs/plans/soupbintcp-set-client.md
- docs/brainstorms/soupbintcp-set-client.md
- src/MarketDataFeed/AGENTS.md
- src/MarketDataFeed/Program.cs
- src/MarketDataFeed/Worker.cs

## Current Truth
- Plan has 7 TDD-gated implementation units
- BufferRental: plain int RefCount, volatile ProducerDone, Interlocked.Exchange guard on Return
- SetItchClient merges Glimpse+MDF in single state machine
- NATS subjects pre-computed in ItchSubjects class + switch on byte
- Unknown ITCH type → log warning + drop (not publish)
- Channel capacity 1000, backpressure to socket read
- Reconnect: MDF-first with last seq → Glimpse fallback
- Missing config → crash at startup
- 64KB socket buffer tunable via SOCKET_BUFFER_SIZE

## Verified Facts
- Current stage: 02-plan
- Next stage: 03-work

## Invalidated Assumptions
- N/A

## Open Decisions
- N/A

## Active Files
- docs/plans/soupbintcp-set-client.md
- docs/brainstorms/soupbintcp-set-client.md
- src/MarketDataFeed/AGENTS.md
- src/MarketDataFeed/Program.cs
- src/MarketDataFeed/Worker.cs

## Active Rules
- TDD gates: RED→GREEN→REFACTOR for every unit
- Zero-alloc hot path: ArrayPool, BufferRental, PacketSlice struct, Channel
- BufferRental: plain int RefCount, volatile ProducerDone, Interlocked.Exchange guard on Return
- Pre-compute subjects, switch on byte — unknown type = log+drop, no string alloc in hot path

## Recently Accessed Files
- docs/plans/soupbintcp-set-client.md
- docs/brainstorms/soupbintcp-set-client.md
- src/MarketDataFeed/AGENTS.md
- src/MarketDataFeed/Program.cs
- src/MarketDataFeed/Worker.cs

## Artifacts
- brainstorm: docs/brainstorms/soupbintcp-set-client.md
- plan: docs/plans/soupbintcp-set-client.md

## Current Blocker
- N/A

## Verification
- Not run

## Compression Risk
- N/A

## Do Not Repeat
- Do not reload full history unless the handoff lacks required evidence.

## Next Minimal Step
- /skill:03-work
