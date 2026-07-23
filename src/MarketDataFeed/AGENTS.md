## Think Before Coding

**Don't assume. Don't hide confusion. Surface tradeoffs.**

Before implementing:
- State your assumptions explicitly. If uncertain, ask.
- If multiple interpretations exist, present them - don't pick silently.
- If a simpler approach exists, say so. Push back when warranted.
- If something is unclear, stop. Name what's confusing. Ask.

## Simplicity First

**Minimum code that solves the problem. Nothing speculative.**

- No features beyond what was asked.
- No abstractions for single-use code.
- No "flexibility" or "configurability" that wasn't requested.
- No error handling for impossible scenarios.
- If you write 200 lines and it could be 50, rewrite it.

Ask yourself: "Would a senior engineer say this is overcomplicated?" If yes, simplify.

## Agents MUST:

- Minimize allocations
- Zero allocation in hot path
- Prefer `Span<T>` / `ReadOnlySpan<T>` / `Memory<T>` / `ReadOnlyMemory<T>`
- Prefer `readonly struct`
- ArrayPool<T> for reusable buffers
- Use Channel<T> for pipeline stages
- Avoid locks on critical paths

## Show Code Gate

- "show code" = show only, don't apply
- Wait for explicit "apply" before writing edits
- No file writes until user confirms
