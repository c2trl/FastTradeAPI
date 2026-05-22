## Pipeline
Socket -> Frame Decoder -> ITCH MSG Channel -> NATS PublishConcurrentAsync -> Future Channel -> FutureHandler

## Agents MUST:

- Minimize allocations
- Zero allocation in hot path
- Prefer `Span<T>` / `ReadOnlySpan<T>` / `Memory<T>` / `ReadOnlyMemory<T>`
- Prefer `readonly struct`
- ArrayPool<T> for reusable buffers
- Use Channel<T> for pipeline stages
- Avoid locks on critical paths
- Use `ValueTask` where appropriate