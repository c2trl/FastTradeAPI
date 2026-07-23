## Buffer contract (hot path)

Pooled, ref-counted receive buffers; messages are views into them; handoff is one batch per fill. Language-agnostic — implement these steps with whatever the runtime gives you.

**Producer (one socket read = one fill):**

1. Acquire a buffer from the pool → refcount 1 (base reference, producer-owned), empty view list.
2. One receive call fills the buffer; parse every complete frame from it. No per-message reads.
3. Per message: append a view (pointer/offset + length into this buffer's memory) to the buffer's view list. Never a copy, never memory the buffer doesn't own.
4. After the whole fill, flush once through the single batch constructor: it takes one reference per view, seals the buffer against further appends, and hands views + buffer to the consumer as one unit. One handoff per fill, never per message. Never assemble a batch outside the constructor.
5. Flush before **every** exit path. Unflushed views = messages the sequence counter already counted = silent loss on reconnect.
6. Copy any incomplete frame tail into a freshly acquired buffer, release the old buffer's base reference, continue with the new one.

**Consumer:**

7. Owns one reference per view. Route each view to its destination through the shared routing helper — it releases undeliverable views; a delivered view's reference is released only after the downstream system acknowledges it.
8. Never touch a batch after releasing its last reference. Refcount 0 → buffer returns to pool; only then may its view list be reused.
9. A barrier batch carries a signal instead of data: acknowledge it and continue. Producers use barriers to order out-of-band operations (e.g. a purge) after all in-flight handoffs.

**Hard rules:**

- Zero per-message heap allocations in the fill loop. Payload bytes are copied exactly twice: the leftover tail (producer) and the downstream write.
- Batch boundary = one read result. Never a timer, never wait for more data.
- Misuse must fail loudly at the offending call: release without a matching reference, append after seal. Never clamp, never swallow.

Violating any of this in hot-path code = design error.

---