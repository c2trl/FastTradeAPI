# Agent Rules — Low-Latency Systems

**Correctness first, then determinism, then latency. This governs every line written.**

---

## 1. Pre-write verification

Before writing any hot-path code (data-plane reads, frame parsing, buffer management, publish pipeline), you **must** re-read this file from disk and produce a compliance table against the sections below. A table like:

```
Buffer: shared buffer holds multiple frames?     ✅ — batched read, zero copy
Perf:   no per-message allocations?              ✅ — ArrayPool
Perf:   no payload copies?                       ❌ — CopyTo in frame loop, must fix
```

If any row is ❌, do not write code until it is ✅. The table is required — do not skip.

---

## 2. Buffer contract (hot path)

Every buffer in the data plane must satisfy:

1. **A shared buffer may contain multiple messages.** One receive call fills a buffer. Multiple protocol frames are parsed from it. No per-message reads.

2. **Messages are lightweight views into the shared buffer.** A view is an offset + length into the buffer. No per-message copies.

3. **Message boundaries are preserved.** The parser advances an offset, not a cursor that discards data.

4. **Multiple messages may reference the same buffer.** The buffer outlives the parse loop because downstream consumers hold references to their slices.

5. **Buffer lifetime is managed separately from message lifetime.** The buffer is released when the reader is done with it. Slices hold ref-counted references that keep the underlying memory alive.

6. **A buffer is recycled only after all references are released.** When the last slice consumer releases its reference, the backing memory returns to the pool.

These six rules are the buffer contract. Violating any of them in hot-path code is a design error.

---

## 3. Hot path requirements

### Forbidden

- `new byte[]` (except in cold-path setup or the final NATS/network API call)
- `GC.AllocateUninitializedArray` (same exception)
- `.CopyTo()` (same exception — only where the copy is unavoidable for the external API)
- String interpolation `$"..."` — pre-compute formatted strings at init
- `string.Concat`, `string.Join`, `+` for string composition in per-message code
- LINQ (`.Select`, `.Where`, `.ToList`, `.ToArray`, etc.)
- `IAsyncEnumerable<T>`, `await foreach`, `ReadAllAsync`
- Reflection, `dynamic`
- Boxing (casting `int` to `object`, etc.)
- `Stream`, `IEnumerable` in data path

### Required

- Pooled buffers (`ArrayPool<T>`, `MemoryPool<T>`) for all runtime allocations
- Structs for small immutable values
- `Span<T>` / `ReadOnlySpan<T>` / `Memory<T>` where appropriate
- Stateless parsers operating on caller-provided spans — no internal accumulation state
- Synchronous channel writes (`TryWrite`) in frame loops, not `await WriteAsync`
- Unbounded channel for producer-consumer decoupling with `SingleReader=true, SingleWriter=true`
- Pre-computed lookup tables instead of per-message string formatting

### Per-file verification (after every hot-path edit)

After writing or editing a hot-path file, re-read it and verify:

1. **`grep 'new '`** — every `new` is suspect. Justify or fix.
2. **`grep 'CopyTo'`** — if outside the final API call boundary, fix.
3. **`grep 'GC.AllocateUninitializedArray'`** — same as above.
4. **`grep '\$"'`** — string interpolation allocates. Pre-compute.
5. **`grep 'await foreach\|ReadAllAsync'`** — use `WaitToReadAsync`+`TryRead`.
6. **`grep '\.Select\|\.Where'`** — LINQ forbidden in hot path.

Verification is not optional per-file. If a hot-path file was written and not verified, the protocol was violated.

---

## 4. Cold path simplicity

Cold paths (login, handshake, one-shot operations) must use the simplest possible code, even if that means per-call allocations. Do not apply hot-path buffer management to code that runs once per connection.

### Wrong pattern (over-engineered cold path)

```csharp
// SharedBuffer lifecycle + tail shifting + buffer compaction
// for a 33-byte response that arrives in one TCP segment.
var recycler = new PooledBufferManager(65536);
try {
    int tail = 0;
    while (true) {
        int read = await ReceiveAsync(recycler.Slice(tail, ...));
        tail = CompactAndShift(...);
        ...
    }
} finally { recycler.Release(); }
```

### Correct pattern (simple cold path)

```csharp
// One-off operation. Simple array, simple loop.
byte[] buf = GC.AllocateUninitializedArray<byte>(4096);
int received = await ReceiveAsync(buf.AsMemory(0, 4096));
var data = buf.AsSpan(0, received);
int offset = 0;

while (TryParseFrame(ref data, ref offset, out var frame))
{
    if (IsHeartbeat(frame)) continue;
    if (IsResponse(frame)) return Extract(frame);
}
// No buffer compaction — re-read into a fresh array if needed.
```

### Decision table

| Scenario | Buffer strategy | Why |
|----------|----------------|-----|
| Login, handshake, one-shot | Simple `byte[]` or `GC.AllocateUninitializedArray` | Runs once. Allocation is free. |
| Steady-state streaming | Pooled buffer with ref-counted views | Runs millions of times. Zero alloc required. |
| Buffer compaction | Only in the hot-path steady-state loop | Cold path re-reads into a fresh buffer. |

If you find yourself writing buffer-release, tail-tracking, or compaction logic in a cold-path function, stop and use a simple array instead.

---

## 5. General

- TUnit for testing framework
- BenchmarkDotNet when performance is questioned — no claims without numbers
- No mocks for solution-internal code. Mock external dependencies only.
- Before introducing an abstraction: measure allocation impact, measure latency impact, justify complexity.
- `dotnet-coverage collect -f cobertura -o coverage.cobertura.xml dotnet test` after adding or modifying tests.

<!-- lean-ctx-compression -->
OUTPUT STYLE: dense
- Each statement = one atomic fact line
- Use abbreviations: fn, cfg, impl, deps, req, res, ctx, err, ret
- Diff lines only (+/-/~), never repeat unchanged code
- Symbols: → (causes), + (adds), − (removes), ~ (modifies), ∴ (therefore)
- No narration, no filler, no hedging
- BUDGET: ≤200 tokens per response unless code block required
<!-- /lean-ctx-compression -->
<!-- lean-ctx -->
## lean-ctx

Prefer lean-ctx MCP tools over native equivalents for token savings.
Full rules: @LEAN-CTX.md
<!-- /lean-ctx -->
