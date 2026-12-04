# WHATWG Streams Standard: a technical study for the datastream-rs next-gen pipeline

Primary source: https://streams.spec.whatwg.org/ (Living Standard). Anchors below are relative to that URL. Secondary sources: MDN's Streams concepts and `tee()` pages, and whatwg/streams issue #1235. I read the spec through WebFetch and checked the algorithm steps against the abstract operations. Nothing here quotes the spec at length; it is all paraphrase.

---

## 0. Takeaways

1. **The backpressure model is simple and worth copying: one number per queue.** `desiredSize = highWaterMark − queueTotalSize`. Sources are pulled only when that number is above 0, or when a reader is already waiting. Producers wait on a `ready` signal that changes only when backpressure turns on or off.
2. **Byte-based high-water marks and BYOB are the zero-copy ideas.** A ByteLength strategy lets 4 KiB and 64 KiB blocks share one memory budget. BYOB plus `autoAllocateChunkSize` is "the framework lends the source a buffer to fill", which is `io::Read` or a block pool in Rust.
3. **pipeTo defines four propagation rules: errors forward, errors backward, close forward, close backward.** Each can be opted out (`preventAbort` / `preventCancel` / `preventClose`), and an AbortSignal can stop the pipe. When a pipe stops, the locks are released and unread chunks stay queued. This is the cleanest model I have seen for **inserting a processor into a running graph without losing data**.
4. **The spec's `tee()` is the wrong default for us.** The faster branch sets the pace and the slower branch buffers without limit. This is a known flaw, kept for web compatibility (issue #1235 is still open). The current Disruptor ring, where the slowest subscriber gates the producer, is already the better semantics. We should keep it and make the policy explicit.
5. **JS overheads to avoid:** a promise per chunk per hop, microtask hops (tee enqueues each chunk in a queued microtask), a `size()` callback per chunk, float `queueTotalSize`, two queues plus a promise handshake per TransformStream, and only one write in flight per sink.

---

## 1. ReadableStream (§4, `#rs-model`, `#rs-class`)

### Underlying source and controller (`#underlying-source-api`)
- `start(controller)` runs during construction. `pull` is not called until start has finished. A rejected start errors the stream.
- `pull(controller)` (`#dom-underlyingsource-pull`) is called whenever the internal queue stops being full. Three rules:
  - It is never called before start completes.
  - If it returns a promise, it is **not called again until that promise fulfills**. This is enforced by the `pulling`/`pullAgain` flags in `ReadableStreamDefaultControllerCallPullIfNeeded`: a request made during a pull sets `pullAgain`, and the pull is re-run once the current one settles.
  - It is only called repeatedly if it actually enqueued something or filled a BYOB request. This prevents busy loops; a source with nothing ready has to push later by itself.
- `cancel(reason)` runs when the consumer loses interest. The stream closes, not errors, even if cancel fails.
- Controller methods (`#rs-default-controller-class`): `enqueue(chunk)`, `close()` (queued chunks can still be read), `error(e)`, and `desiredSize`. `desiredSize` is `null` when errored, 0 when closed, otherwise HWM minus queue total, and it can go negative (`ReadableStreamDefaultControllerGetDesiredSize`).
- **When pull fires (`ReadableStreamDefaultControllerShouldCallPull`):**
  - Return false if the stream cannot close or enqueue (close already requested, or not "readable"), or if it has not started.
  - Return true if the stream is locked **and** has pending read requests.
  - Otherwise return true only if `desiredSize > 0`.
  - Consequence: **HWM = 0 means pure on-demand.** There is no read-ahead, and the source is pulled only when a reader is waiting. HWM = n means up to n units of prefetch. `ReadableStream.from(iterable)` deliberately uses HWM 0 so the iterator is never advanced ahead of demand.
- Push vs pull sources (`#rs-model`): a push source (a socket, say) calls `enqueue` from events. To honour backpressure it pauses the OS source when `desiredSize <= 0` and resumes in `pull()`. A pull source does its work inside `pull()`.

### Readers and locking (`#locking`, `#generic-reader-mixin`)
- `getReader()` returns a default reader or a BYOB reader and **locks** the stream: at most one active reader. `releaseLock()` gives the lock up. Any pending reads are rejected, but **chunks still in the queue stay there for the next reader**. `pipeTo`, `tee` and async iteration all take the lock. The stream also records a `[[disturbed]]` flag once it has been read from or cancelled.

### Byte streams, BYOB and `autoAllocateChunkSize` (`#rbs-controller-class`, `#byob-reader-class`)
- With `type: "bytes"` you get a `ReadableByteStreamController`. A `size()` strategy is rejected with RangeError because the queue is always counted in bytes, and the default HWM is 0 (default streams use 1).
- **Why BYOB exists:** the spec says BYOB readers read into a developer-supplied buffer, which minimises copies (§2.6). §4.1 adds that it gives precise control over allocation.
  - The consumer calls `reader.read(view, {min})`. The `min` option means the read is only fulfilled once at least `min` elements have arrived, which is effectively `read_exact` with a floor.
  - The source sees `controller.byobRequest.view`, writes straight into it, and calls `respond(bytesWritten)`. Alternatively it calls `respondWithNewView(view)` with the same buffer, same offset, and length no larger than the original.
  - §9.1.1 tells source specs to write into the current BYOB view whenever there is one.
- **`autoAllocateChunkSize`** (`#dom-underlyingsource-autoallocatechunksize`): when a *default* reader reads and the queue is empty, the controller allocates a buffer of that size and creates a pull-into descriptor. The source then sees a `byobRequest` even for default readers. A source can therefore always write in place, and the framework owns the allocation policy. This is very close to "the framework hands a source a recycled 4/8/16/64 KiB block to fill".
- **Ownership transfer:** `enqueue()` and `respond()` transfer the ArrayBuffer (`TransferArrayBuffer`), which detaches the caller's handle. The spec does not state a reason. The effect is to stop the producer mutating bytes after handing them off. This is JS emulating move semantics, and Rust gets it for free (`WritableBlock` → `freeze()` → `SharedBlock`).

### tee() (`#rs-tee`, `#readable-stream-tee`)
- `tee()` locks the source and returns two branches. One shared pull algorithm reads from the source when **either** branch pulls. Each chunk is then enqueued into **every uncancelled branch, without checking the other branch's desiredSize**, and this happens inside a queued microtask.
- The source is cancelled only once **both** branches have cancelled, with a composite reason (an array of the two reasons).
- The model text (§2.4) only says that backpressure from the two branches aggregates, so the source is throttled only when *neither* branch reads. MDN states the consequence plainly: backpressure follows the faster consumer, and the slower branch queues without limit. In MDN's words, avoid it "to read very large streams in parallel at different speeds".
- A fix is proposed in issue #1235 (non-exclusive readers / an opt-in `tee({fullBackpressure})`). It is still open, and a maintainer noted that changing `tee()` semantics would break existing sites.
- Chunk sharing: default streams hand both branches the same object (the spec warns about interference if chunks are mutable). Byte streams **clone every chunk** for branch 2 (`CloneAsUint8Array`), a full copy per fan-out.

### Async iteration (`#rs-asynciterator`)
- `for await (const c of rs)` takes a default reader. `next()` is one `read()`. On close or error the reader is released.
- An early `break` calls `return()`, which **cancels the stream by default**. `values({preventCancel: true})` only releases the lock instead.

---

## 2. WritableStream (§5, `#ws-model`, `#underlying-sink-api`)

- Sink methods: `start(controller)`, `write(chunk, controller)`, `close()` and `abort(reason)`.
  - `write` is **never called concurrently**. The next write waits for the previous write's promise (`[[inFlightWriteRequest]]` in `WritableStreamDefaultControllerAdvanceQueueIfNeeded` / `ProcessWrite`).
  - `close()` runs after all queued writes have finished.
  - `abort()` runs when the producer aborts; the stream ends up errored whatever abort returns.
  - `controller.signal` is an AbortSignal that fires on abort so an in-flight write can be interrupted. `controller.error(e)` is also available.
- The chunk being written counts against the queue until its write settles: `ProcessWrite` dequeues only after success. So `desiredSize` does not rise when the sink *starts* a chunk, only when it *finishes* it.
- **How a producer sees backpressure** (`#writablestreamdefaultwriter`):
  - `writer.desiredSize` is `null` when erroring or errored, 0 when closed, otherwise HWM minus queue total.
  - `writer.ready` is a promise that resolves when desiredSize goes from ≤0 to >0.
  - `WritableStreamUpdateBackpressure` **replaces `ready` with a fresh pending promise only on the transition to backpressure, and resolves it only on the transition away**. `WritableStreamDefaultControllerGetBackpressure` is simply `desiredSize ≤ 0`.
  - The idiomatic producer loop is `await writer.ready; writer.write(chunk)`, ignoring each write's promise.
- `write()` without awaiting `ready` still queues the chunk. Backpressure is advisory, and the queue is unbounded if ignored.
- States: `writable → erroring → errored`, plus `closed`. "Erroring" lets an in-flight write or close finish before the sink's abort runs (`WritableStreamStartErroring` / `FinishErroring`, `[[pendingAbortRequest]]`). The default HWM is 1, measured as a count.

---

## 3. TransformStream (§6, `#ts-model`, `#transformer-api`)

- A transform is a `{writable, readable}` pair. The transformer has `start`, `transform(chunk, controller)` (zero or more `controller.enqueue` calls per input), `flush(controller)` before close, and `cancel(reason)`. `controller.terminate()` closes the readable side and errors the writable side. With no `transform`, it is the **identity transform** (`#ts-constructor`); an identity transform is the standard way to add a buffer to a chain or to bridge push code into a stream.
- **Default HWMs: writable 1, readable 0.** So each transform adds exactly one chunk of buffering, on its writable side.
- **How backpressure crosses a transform:**
  - The stream has a `[[backpressure]]` boolean and a `[[backpressureChangePromise]]`. Backpressure starts as true.
  - `TransformStreamDefaultSinkWriteAlgorithm` makes a write wait on the change promise while backpressure is true.
  - `TransformStreamDefaultSourcePullAlgorithm` (the readable side being pulled) sets backpressure to false and resolves the promise.
  - `enqueue` sets it back to true when the readable side's desiredSize drops to ≤0.
  - Net effect: the transform runs lazily, only when downstream has asked for data.
- **Cancel and error across the pair:**
  - Cancelling the readable side runs `cancel(reason)` and then errors the writable side (`#transform-stream-default-source-cancel`).
  - Aborting the writable side runs `cancel` and errors the readable side (`#transform-stream-default-sink-abort-algorithm`).
  - A failed transform or flush errors both sides, and `TransformStreamErrorWritableAndUnblockWrite` releases any write stuck waiting on backpressure.

---

## 4. Queuing strategies (§7, `#qs-api`, `#qs-abstract-ops`, `#queue-with-sizes`)

- A strategy is `{highWaterMark, size(chunk)}`.
  - `CountQueuingStrategy`: `size` returns 1.
  - `ByteLengthQueuingStrategy`: `size` returns `chunk.byteLength`.
- `ExtractHighWaterMark` rejects NaN or negative values with RangeError. +∞ is allowed and means never apply backpressure.
- `EnqueueValueWithSize` requires a finite, non-negative size and adds it to `queueTotalSize`. `DequeueValue` subtracts and clamps to 0 to absorb floating-point drift.
- In a chain, the total buffered amount is roughly the sum of every queue's HWM: source readable, each transform's writable (plus readable), and the final writable.

---

## 5. pipeTo / pipeThrough (`#rs-pipe-to`, `#rs-pipe-through`, `#readable-stream-pipe-to`)

- `pipeTo(dest, {preventClose, preventAbort, preventCancel, signal})` rejects if either stream is already locked. It takes a reader on the source and a writer on the destination.
- `pipeThrough({writable, readable}, opts)` is `pipeTo(transform.writable)` that returns `transform.readable`.
- **The loop** ("in parallel but not really"):
  - It works on internal state, never the public API, so it is unobservable and engines can fast-path it. That last part is my inference.
  - **It does not read while the writer's desiredSize is ≤0 or null.** A BYOB reader may size its reads from desiredSize.
  - It must not delay reads or writes for any other reason.
  - Once `shuttingDown` is set, it starts no new reads, and chunks already read are still written.
- **Propagation rules, checked in this order:**

| Condition | Default action | Opt-out |
|---|---|---|
| Source errored (now or later) | abort dest with the source's error | `preventAbort` |
| Dest errored | cancel source with the dest's error | `preventCancel` |
| Source closed | close dest (`WritableStreamDefaultWriterCloseWithErrorPropagation`) | `preventClose` |
| Dest closing or closed | cancel source with a new TypeError | `preventCancel` |
| `signal` aborted | abort dest **and** cancel source with `signal.reason` (both run together) | `preventAbort` / `preventCancel` |

- **Shutdown with an action:**
  1. Set `shuttingDown`.
  2. If dest is still writable and not closing, write any chunks already read but not yet written, and wait for them to settle.
  3. Run the action.
  4. Finalize: release the writer, release the reader, detach from the signal, and resolve or reject the pipe promise.
- Because finalize releases both locks, and released readers leave queued chunks in place, **an aborted pipe leaves both streams reusable with no data lost**. That is the spec's "switch destination" example (`#example-pipe-switch-dest`, `#example-pipe-abortsignal`): pipe with `preventClose`, abort the signal, then pipe the same readable somewhere else.

---

## 6. What to adopt in Rust (with analogs)

**Adopt directly:**
- **`desired_size()` as the one backpressure number, measured in bytes.** Use integer bytes rather than float with a `size()` callback: `size = block.len()` inline. A byte HWM such as "256 KiB in flight per edge" gives uniform latency and memory bounds whether blocks are 4 KiB or 64 KiB. A fixed ring of N slots holds 16× more data at 64 KiB than at 4 KiB.
- **Pull semantics with HWM 0 meaning on-demand.** A synchronous, fused chain of stages (today's ~12 ns per stage) *is* the HWM-0 case: no queue, pull through on demand. Queues with HWM > 0 should exist only at boundaries between execution contexts: thread, tokio task, FPGA DMA. This matches the spec's lazy transform (backpressure starts true) and suggests that a sync processor between two async edges should never get its own queue.
- **Non-reentrant pull.** `pulling`/`pullAgain` maps to `fn poll_pull(&mut self, cx, ctl) -> Poll<Result<()>>`, which `&mut self` cannot re-enter anyway. "Pull returned without enqueuing" becomes `Poll::Pending` plus a stored `Waker`, which is exactly the spec's "only re-pulled if it enqueued".
- **`ready()` as a Future that changes only on transitions.** `futures::Sink::poll_ready` + `start_send` is literally `writer.ready` + `writer.write` without a promise per chunk. For sync drivers, offer `ready_blocking()` on top of the existing `WaitStrategy` (Spin/Yield/Block/Sleep). The spec wakes on every ≤0 → >0 edge, which causes ping-pong with a single free slot. Add **hysteresis** (a low watermark or wake batch; the ring's `wake_batch` already does this). That is an improvement over the spec, not a deviation from its model.
- **Count in-flight blocks as occupied** until the consumer finishes, as WritableStream does. The ring's prompt freeing of consumed slots already has this property.
- **BYOB as the source API for I/O and hardware.** `fn fill(&mut self, buf: &mut [u8]) -> io::Result<usize>` is `respond(n)`. `autoAllocateChunkSize` becomes a framework-owned **block pool**: the edge lends the source a recycled `WritableBlock` of the configured size, the source fills and commits it, and it is frozen into a `SharedBlock`. This also fits an FPGA/DMA backend, where buffers must come from pinned or registered memory owned by the backend, never allocated by the source. `min` maps to "commit only full blocks" or alignment. `respondWithNewView` maps to committing a shorter prefix.
- **Transfer = move.** Rust ownership replaces `TransferArrayBuffer`. Immutable `SharedBlock` (Arc) makes fan-out free and safe, so we avoid both the default tee's mutable-sharing hazard and the byte tee's copy per chunk. `into_writable` copy-on-write covers the rare stage that mutates.
- **Bidirectional termination with per-edge policy.**
  - Model an edge end as `enum End { Close, Error(Arc<dyn Error + Send + Sync>), Cancel(Reason) }`. Errors and close flow downstream; cancel flows upstream.
  - Give each edge `prevent_close`, `prevent_abort` and `prevent_cancel`, plus a cancellation token (the AbortSignal analog, for example `tokio_util::CancellationToken` or an atomic flag for the threads backend).
  - Graceful shutdown means stop pulling and drain in-flight blocks; abort means drop the queue.
  - Today `Subscriber::drop` marks the cursor `GONE`, which is one branch's cancel. Nothing tells the producer when *all* subscribers are gone. Add the spec's rule: cancel the source once all branches have cancelled, with a composite reason.
- **Locking as ownership, for runtime insertion.**
  - At build time, edges are typed, move-only `Reader` and `Writer` halves, checked at compile time like today's `connect`.
  - At runtime, a stream handle holds an `Option<ReaderHalf>`: `take()` is `getReader()` (an error if already locked), and putting it back is `releaseLock()`. Queued blocks stay in the ring.
  - **Inserting processor X between A and B at runtime is the spec's switch-destination pattern:**
    1. Signal the A→B pipe to stop with prevent_close and prevent_cancel. It drains blocks already read into B, then releases both halves.
    2. Connect A→X→B.
  - No block is lost or duplicated, and B never sees a close. This gives requirement 3 a precise, testable contract.
- **Async iteration gives Drop-as-cancel.** Dropping a reader or `Stream` cancels by default, matching `return()`. An explicit `detach()`/`release()` gives `preventCancel` semantics.

**Change or avoid:**
- **tee policy.** Keep slowest-gates (bounded, the Disruptor default) and make it explicit, for example a `TeePolicy::{Slowest, LossyLag(max_bytes)}` enum. A lossy tap suits monitors and probes that must never stall the main path. Never offer the spec's unbounded faster-paces mode. Also allow subscribers to be added at runtime; the current ring fixes the subscriber set at construction, which conflicts with requirement 3. A new subscriber joins at the current cursor.
- **No per-chunk promises or microtasks.** Check `ready` or `desired_size` once per *batch*, through relaxed atomics. Wake only on edges. Our per-block budget at 4 KiB is about 160 ns of memory time, and one heap-allocated future plus a scheduler hop per block per hop would consume most of it.
- **Don't serialize the sink to one write in flight.** Allow vectored or batched delivery, for example `reserve(n)` or `write_batch(&[SharedBlock])`. The spec has no writev.
- **Don't model a transform as two queues plus a handshake.** Fuse sync transforms, and put a single queue at each execution boundary.
- **Avoid float sizes and clamping.** Use `usize` bytes, and add an optional count limit so blocks smaller than expected cannot exhaust slots.

---

## Sources
- WHATWG Streams Standard: https://streams.spec.whatwg.org/ (sections cited inline: `#rs-model`, `#pipe-chains`, `#queuing-strategies`, `#locking`, `#underlying-source-api`, `#dom-underlyingsource-pull`, `#dom-underlyingsource-autoallocatechunksize`, `#rbs-controller-class`, `#byob-reader-class`, `#rs-tee`, `#readable-stream-tee`, `#rs-asynciterator`, `#underlying-sink-api`, `#writablestreamdefaultwriter`, `#transformer-api`, `#ts-constructor`, `#transform-stream-default-sink-write-algorithm`, `#transform-stream-default-source-pull`, `#qs-api`, `#queue-with-sizes`, `#rs-pipe-to`, `#readable-stream-pipe-to`, `#example-pipe-switch-dest`)
- [MDN – Streams API concepts](https://developer.mozilla.org/en-US/docs/Web/API/Streams_API/Concepts)
- [MDN – ReadableStream.tee()](https://developer.mozilla.org/docs/Web/API/ReadableStream/tee)
- [whatwg/streams issue #1235 – tee() backpressure proposal (open)](https://www.github.com/whatwg/streams/issues/1235)
- [whatwg/streams issue #1186 – related tee discussion](https://github.com/whatwg/streams/issues/1186)

Repo context I read (I ran nothing): `src/ring.rs`. The subscriber set is fixed at `ring()` construction, `Subscriber::drop` stores `GONE`, `Producer::drop` sets `closed`, and the `Block` strategy has a `wake_batch`.