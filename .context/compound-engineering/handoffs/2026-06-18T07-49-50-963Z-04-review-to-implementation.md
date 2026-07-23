## Current Task
Continue from 04-review to implementation.

## Hot Context
- src/MarketDataFeed/SoupBinTCP/IMqSink.cs
- src/MarketDataFeed/SoupBinTCP/ItchPublisher.cs
- src/MarketDataFeed/SoupBinTCP/ItchSubjects.cs
- test/MarketDataFeed.Tests/ItchPublisherTests.cs

## Current Truth
- IMqSink+ItchPublisher<T> implements struct proxy pattern for devirtualized NATS publish
- 10 ItchPublisher tests pass
- High finding: BuildSlice in tests leaks BufferRental (no using)
- Moderate finding: NatsMqSink mutable struct on readonly field - defensive copy breaks _disposed guard but harmless due to ItchPublisher guard
- NatsPublisher.cs unchanged - struct proxy rewrite deferred
- BufferRental.cs at 100% line+branch coverage

## Verified Facts
- Current stage: 04-review
- Next stage: implementation

## Invalidated Assumptions
- N/A

## Open Decisions
- Fix BuildSlice leak when implementing next feature
- Migrate NatsPublisher to use ItchPublisher<T>+IMqSink pattern
- Add proxy pattern to AGENTS.md when applied

## Active Files
- src/MarketDataFeed/SoupBinTCP/IMqSink.cs
- src/MarketDataFeed/SoupBinTCP/ItchPublisher.cs
- src/MarketDataFeed/SoupBinTCP/ItchSubjects.cs
- test/MarketDataFeed.Tests/ItchPublisherTests.cs

## Active Rules
- N/A

## Recently Accessed Files
- src/MarketDataFeed/SoupBinTCP/IMqSink.cs
- src/MarketDataFeed/SoupBinTCP/ItchPublisher.cs
- src/MarketDataFeed/SoupBinTCP/ItchSubjects.cs
- test/MarketDataFeed.Tests/ItchPublisherTests.cs

## Artifacts
- plan: docs/plans/soupbintcp-set-client.md
- review: completed - 10/10 ItchPublisher tests pass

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
