## Current Task
Continue from code-review to implementation.

## Hot Context
- src/MarketDataFeed/SoupBinTCP/NatsPublisher.cs
- src/MarketDataFeed/SoupBinTCP/BufferRental.cs
- test/MarketDataFeed.Tests/NatsPublisherTests.cs
- docs/plans/soupbintcp-set-client.md

## Current Truth
- BufferRental.cs at 100% line+branch coverage
- NatsPublisher.cs unchanged — original code with test-only ctor hack
- Generic struct proxy pattern agreed for NatsPublisher rewrite
- Options.cs: required properties, no defaults, env-only fallbacks
- ConnectManager.cs BufferSize→PacketBufferSize fixed
- 73 tests pass, BufferRental 100% covered

## Verified Facts
- Current stage: code-review
- Next stage: implementation

## Invalidated Assumptions
- INatsConnection interface call cost matters for hot path — it doesn't, only DisposeAsync (cold)
- Generic constraint with class type eliminates dispatch — false, reference type generic shares code, still virtual dispatch
- PublishConcurrentAsync is network I/O — false, it's memcpy to NATS ring buffer ~100ns

## Open Decisions
- Apply generic struct proxy pattern to NatsPublisher.cs — user will trigger when ready
- Add proxy pattern to AGENTS.md when applied

## Active Files
- src/MarketDataFeed/SoupBinTCP/NatsPublisher.cs
- src/MarketDataFeed/SoupBinTCP/BufferRental.cs
- test/MarketDataFeed.Tests/NatsPublisherTests.cs
- docs/plans/soupbintcp-set-client.md

## Active Rules
- N/A

## Recently Accessed Files
- src/MarketDataFeed/SoupBinTCP/NatsPublisher.cs
- src/MarketDataFeed/SoupBinTCP/BufferRental.cs
- test/MarketDataFeed.Tests/NatsPublisherTests.cs
- docs/plans/soupbintcp-set-client.md

## Artifacts
- review: code review completed - 64+12 tests pass, BufferRental 100% coverage
- nats-publisher-design: generic struct proxy pattern agreed, not yet applied

## Current Blocker
- N/A

## Verification
- Not run

## Compression Risk
- N/A

## Do Not Repeat
- Do not reload full history unless the handoff lacks required evidence.

## Next Minimal Step
- /skill:implementation
