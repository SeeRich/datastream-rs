# Prior art: changing a running graph, mixing sync and async, pluggable backends

Research only. I ran no cargo or compilers; I read docs, source and three repo files (`src/ring.rs`, `src/datastream.rs`). Claims I could not confirm in source are marked "(unverified)".

---

## A. Inserting or removing elements in a running graph

### A1. GStreamer: probes plus in-band events

**The documented recipe for replacing element2 in element1 → element2 → element3 with element4** ([pipeline manipulation](https://gstreamer.freedesktop.org/documentation/application-development/advanced/pipeline-manipulation.html)):
1. Put a **BLOCK** probe on element1's source pad. Its callback runs once data is held at the pad.
2. Unlink element1 from element2.
3. **Drain element2.** Put an event probe on its source pad and send **EOS** into its sink pad, because "some elements might internally keep some data". When EOS comes out, drop it and remove the probe.
4. Unlink element2 from element3, remove it, and set it to NULL.
5. Add element4, link it, and bring it to the pipeline's state (at least PAUSED). A new element is in NULL and errors on data.
6. Remove the block probe so data flows into element4.

**Probe types** ([probes design](https://gstreamer.freedesktop.org/documentation/additional/design/probes.html)):
- Data probes (BUFFER, EVENT_*, QUERY_*) can observe, change or drop items.
- BLOCK fires when new data arrives and holds it there.
- IDLE fires "as soon as no data is flowing over the pad". It runs right away if the pad is already idle, otherwise when the in-flight push returns. It keeps the pad idle until removed.
- Push order: block probes, then data probes, then the peer's chain function. Idle probes run after the data reaches the peer. Because data probes run "before the peer pad is checked", you can link from inside a probe.

**Ordering comes from serialized events** ([events design](https://gstreamer.freedesktop.org/documentation/additional/design/events.html)):
- EOS, SEGMENT and TAG travel *in the data stream* under the pad's STREAM_LOCK, so they stay ordered with buffers.
- FLUSH_START is out-of-band and can come from the application thread. FLUSH_STOP is serialized.
- **Sticky events** (stream-start, caps, segment) are stored on pads. When a pad is relinked they are re-sent before the next buffer. That is how a newly inserted element learns the stream format without the application replaying it.

**Hot-path cost** (from [gstpad.c](https://raw.githubusercontent.com/GStreamer/gstreamer/main/subprojects/gstreamer/gst/gstpad.c)):
- Probe dispatch is guarded by `if (G_UNLIKELY (pad->num_probes))`, one load and branch per push.
- A blocked pad waits in `while (GST_PAD_IS_BLOCKED(pad)) GST_PAD_BLOCK_WAIT(pad)`.
- `gst_pad_push_data` already takes `GST_OBJECT_LOCK` per buffer, and the peer's chain path takes `GST_PAD_STREAM_LOCK`. Probes are cheap because they ride on locks that are taken anyway. A lock-free design has to supply its own quiescence signal.

**Caveats from the docs:**
- Unlinking a pad while data is flowing is a fatal error.
- Skipping the drain loses buffered data, or corrupts files for muxers and encoders.
- Adding elements can force caps renegotiation (fix: insert converters) and can change latency or clock selection.
- Probe callbacks run on the streaming thread and must not change pipeline state. Hand the work to the application thread.
- `insertbin` and `switchbin` package this pattern.

### A2. GNU Radio 3.x: stop the world

`lock()` calls `d_scheduler->stop()` and increments a counter. `unlock()` calls `restart()` once the count reaches 0. `restart()` does four things ([top_block_impl.cc](https://raw.githubusercontent.com/gnuradio/gnuradio/main/gnuradio-runtime/lib/top_block_impl.cc)):
- `wait_for_jobs()`
- re-flattens the graph and validates it
- `new_ffg->merge_connections(d_ffg); // reuse buffers, etc`
- builds a **new scheduler**, i.e. new threads

`merge_connections` ([flat_flowgraph.cc](https://raw.githubusercontent.com/gnuradio/gnuradio/main/gnuradio-runtime/lib/flat_flowgraph.cc)):
- keeps output buffers and matching readers for blocks that survive
- nulls readers on removed edges
- gives a changed edge a new reader on the *existing* upstream buffer
- allocates fresh buffers only for new blocks

So samples sitting in surviving buffers are kept, but the edit costs a full thread teardown and restart. `lock()`/`unlock()` "cannot be called from a flow graph thread or deadlock will occur", and buffer sizes are fixed after start ([Handling Flowgraphs wiki](https://wiki.gnuradio.org/index.php/Handling_Flowgraphs)). Hot-path cost is zero; edit latency is high.

### A3. GNU Radio 4: edits as scheduler messages, quiescence without teardown

In [Scheduler.hpp](https://raw.githubusercontent.com/fair-acc/gnuradio4/main/core/include/gnuradio-4.0/Scheduler.hpp) and [Graph.hpp](https://raw.githubusercontent.com/fair-acc/gnuradio4/main/core/include/gnuradio-4.0/Graph.hpp), graph edits are property messages: `kEmplaceBlock`, `kRemoveBlock`, `kReplaceBlock`, `kEmplaceEdge`, `kRemoveEdge`, `kGroupBlocks`, `kUngroupBlocks`. They arrive on the scheduler's `msgIn` port while the graph is **running**.

- **Message checks are amortized.** The scheduler checks messages only when a ratio gate opens (`process_stream_to_message_ratio`, default 16 work iterations) or an entry port has traffic. The hot-path cost is a counter.
- **Structural edits run under a `WorkQuiescenceGuard`.** It sets `_workQuiescenceRequested` and waits for `_nWorkersInWork` to drain. The code comments the store/load fence that ordering needs. Workers only enter `work()` while the flag is clear. Threads stay alive and only stop between `work()` calls, like an RCU grace period.
- **New blocks are queued for adoption.** They are assigned to a worker by pointer hash, and each worker adopts its share inside its own guard.
- **Removed or replaced blocks become "zombies".** They are freed by `cleanupZombieBlocks()` "when it reaches a safe state".
- **Edge type checks happen at runtime.** Edges have states: `WaitingToBeConnected`, `Connected`, `IncompatiblePorts`, `ErrorConnecting`, `Overridden`. Type mismatches are caught by comparing type names.
- **Data loss is documented in one case.** On a bus merge, "what the moving ports had not yet read is lost with their old cursors". I could not determine from the source whether a plain replace keeps in-flight data (unverified).

### A4. Rust frameworks, briefly

- **FutureSDR.** Blocks are added before start. A running flowgraph only accepts messages and handler calls (parameter changes, not topology). The maintainer said runtime add was "not possible at the moment" ([discussion #118](https://github.com/FutureSDR/FutureSDR/discussions/118), [flowgraph.rs](https://docs.rs/crate/futuresdr/latest/source/src/runtime/flowgraph.rs)). One relevant point: when a fan-out reader finishes, "one reader finishing therefore stops further production for every reader" ([buffer/mod.rs](https://docs.rs/crate/futuresdr/latest/source/src/runtime/buffer/mod.rs)). Detaching one branch at runtime must not be treated as cancelling the stream.
- **RustRadio.** Build then `run()`. The same blocks run under `Graph` (single thread), `MTGraph` (multithreaded) and `AsyncGraph` (tokio feature) ([docs](https://docs.rs/rustradio/latest/rustradio/)). This is prior art for one block API across several schedulers. I found no runtime edits.
- **dora-rs.**
  - Nodes with `path: dynamic` are started outside the framework and attach to a running dataflow by node ID ([dora-node-api](https://docs.rs/crate/dora-node-api/0.5.0/source/src/lib.rs)).
  - Newer CLIs list `dora node add` / `dora node connect` for live edits ([dora-cli](https://docs.rs/crate/dora-cli/1.0.1)). I did not check how they work (unverified).
  - Dora's model is a process-level message bus, not block buffers.
- **Arroyo / Flink-style systems.**
  - Checkpoints use asynchronous barrier snapshotting: in-band barriers, a Chandy-Lamport extension ([Arroyo concepts, mirror](https://326520d1-arroyo-docs.project-watercourse.workers.dev/concepts/)).
  - Rescaling and code updates are stop, checkpoint, restart ([Flink savepoints](https://ververica.com/blog/savepoints-part-2-updating-applications)).
  - Like GR3, plus state migration.
- **timely / differential.** Each dataflow is static, but new dataflows can be installed at runtime and attach to existing indexed streams ("shared arrangements", [paper](https://arxiv.org/pdf/1812.02639)). This is a "tap a live output" model rather than splicing.
- **Hydroflow / DFIR.** The graph is compiled and stratified at build time ([stratification](https://hydro-project.github.io/hydroflow/book/stratification.html)). I found no runtime edits.

### A5. Lessons

1. **The only safe edit point is between blocks.** GStreamer uses pad-level BLOCK/IDLE probes. GR4 uses per-worker "not inside work()". GR3 uses "all threads stopped". In this repo:
   - **Fused synchronous chains:** the per-stage `parking_lot::Mutex` in `Stage` is already GStreamer's STREAM_LOCK. Holding stage A's lock guarantees no block is inside A or anything fused below it. Mutating A's `outputs` under that lock is an IDLE-probe equivalent with **zero added hot-path cost**.
   - **Threaded edges (the ring):** the safe point is a *sequence number*.
2. **In-band vs out-of-band edits:**
   - **In-band**, like GStreamer serialized events or Flink barriers. Put a control item into the ring at sequence *s*. The consumer applies the edit when it reaches *s*. Ordering holds by construction, no other thread stops, and the cost is a tag check per item.
   - **Out-of-band**, like GR4 quiescence or GR3 lock. Set a flag and wait until workers are idle. Simpler and fine for rare edits, but it adds pause latency and needs care against deadlock (GR3 forbids calling it from a work thread).
   - Most systems mix them: a control message triggers a brief quiescence.
3. **Three kinds of edit, from easiest to hardest:**
   - **Tap (add a consumer).** Trivial and lock-free. GR3 gives new readers a cursor on the existing buffer, and differential shares arrangements.
   - **Add or remove at a leaf.**
   - **Splice or replace mid-chain.** Needs block upstream, drain the old element (EOS), relink, replay sticky state, unblock.
4. **Drain stateful elements.** Filters with history, decimators and muxers hold data. Either push an EOS/flush through them before removal, or accept the loss (GR3 keeps buffers but drops the removed block's internal state).
5. **Replay format and parameters to new elements.** GStreamer sticky events, re-sent on link. Rust types are checked at compile time, but runtime facts like sample rate, block size and stream start must be replayed. Runtime insertion also loses the static check of `a.connect(&b)`. GR4 falls back to runtime type names and edge error states; a `TypeId` check at insert time is the Rust equivalent.
6. **Hot-path cost:**

   | System | Per-item cost | Edit cost |
   |---|---|---|
   | GStreamer | one branch (`num_probes`), plus locks it already takes | microseconds |
   | GR4 | a check every 16 `work()` calls | a quiescence wait |
   | GR3 | zero | thread teardown and restart |

   **Target: one Relaxed atomic load (a "control epoch") per block or per batch.** That is about 1 ns against the ~160 ns budget per 4 KiB block.
7. **Backpressure during an edit is real.** A BLOCK probe stalls the producer, the ring fills, and a live source overruns. Bound the edit time, or give live sources a leaky policy.
8. **Joining the broadcast ring at runtime is safe if a subscriber joins "at the head".** The existing `GONE` cursor sentinel already marks inactive slots. With a fixed-capacity cursor array, a joiner claims a `GONE` slot and sets its cursor to the current `published` value.
   - The producer only overwrites items older than its cached `min_cursor`, which is at most `published`. So the joiner never sees an overwritten slot.
   - Its backpressure takes effect when the producer next refreshes `min_cursor`.
   - Leaving sets `GONE`, which `min_cursor()` already skips.
   - This is my reading of `ring.rs`, not tested.

---

## B. Mixing sync and async, and pluggable backends

### B1. Channels with both sync and async endpoints

- **flume:** "mix 'n match with sync code" on one channel. OS-level primitives by default, with an optional `spin` feature ([repo](https://github.com/zesterer/flume)).
- **async-channel:** `send`/`recv` are async, and `send_blocking`/`recv_blocking` exist ("should not be used in an asynchronous context … may result in deadlocks", [docs](https://docs.rs/async-channel/latest/async_channel/struct.Sender.html)). It is built on **event-listener**, Vyukov's eventcount: check the condition, `listen()`, **check again**, then `wait()` or `.await` ([docs](https://docs.rs/event-listener/latest/event_listener/)). That one primitive turns any lock-free structure into a blocking *and* async one, and works under `no_std` with `critical-section`.
- **kanal:** one channel viewed through `as_async()`/`as_sync()`. Copies directly between sender and receiver stacks, uses a tuned mutex, and is model-checked with loom ([repo](https://github.com/fereidani/kanal)).
- **tokio::sync::mpsc:**
  - Bounded channels give backpressure. Sync code uses `blocking_send`/`blocking_recv`, which panic inside an async context (from the method docs).
  - `reserve()` returns a `Permit` (capacity first, value later); `tokio_util::sync::PollSender` turns that into a `Sink` with `poll_reserve` ([docs](https://docs.rs/tokio/latest/tokio/sync/mpsc/index.html)).
  - tokio::sync primitives use only Wakers, so they work on any executor. Only tokio's IO and timers need its runtime.
- **crossbeam plus AtomicWaker:** crossbeam has no async side. The usual bridge is a lock-free queue plus `futures::task::AtomicWaker` (single waiter), or event-listener (many waiters).

**The repo's ring already has the right shape.** The sleeper path sets `cursor.sleeping` and increments `sleepers` (SeqCst), re-checks `published`, then parks. The producer stores `published` (SeqCst) and only calls `wake()` if `sleepers > 0`. That is exactly event-listener's check-listen-recheck protocol. **Making it async means storing a `Waker` (or a `Thread`-or-`Waker` enum) in the cursor instead of a `Thread`.** A sync consumer can use a Waker that unparks its thread (the `futures::executor::block_on`/`pollster` pattern), so one code path serves both. The producer side would gain a waker slot for "ring full" so an async producer can await space.

### B2. What a wakeup costs vs a spin

| Operation | Cost | Source |
|---|---|---|
| Uncontended send+recv on an existing channel | flume 18 ns, std 42 ns, crossbeam 56 ns | [flume 0.7 benches](https://docs.rs/crate/flume/0.7.0) |
| Cross-thread, 1000 messages out and back (`hydra-1t-1000m`) | crossbeam 71.6 µs, flume 89.6 µs, std 180 µs for 2000 messages, so roughly 36–90 ns per message when batched | same |
| Context switch (pipe/condvar) | 1.2–1.5 µs pinned, about 2.2 µs unpinned; a 64 KiB memcpy is about 3 µs | [Bendersky](https://eli.thegreenplace.net/2018/measuring-context-switching-and-memory-overheads-for-linux-threads/) |

Against the budget in the brief:
- **4 KiB blocks (about 160 ns):** a park/unpark per block is 10x over. Wakes must be batched (the ring's `Block{batch}` already does this) or edge-triggered.
- **64 KiB blocks (about 2.6 µs):** one wake per block is borderline acceptable.
- **Free path:** when nobody sleeps, the producer should pay only one load of the `sleepers` count, as it does today.
- **tokio scheduling:** tokio's LIFO slot makes "task A wakes task B" cheap ([scheduler blog](https://tokio.rs/blog/2019-10-scheduler)). Its coop budget forces a yield after 128 operations ([preemption blog](https://tokio.rs/blog/2020-04-preemption)). An async consumer on an always-full ring must yield on its own every N blocks or it starves other tasks.

### B3. futures `Sink`/`Stream` vs WHATWG streams

**`Sink` is two-phase** ([docs](https://docs.rs/futures/latest/futures/sink/trait.Sink.html)). `poll_ready` "must be called and return `Poll::Ready(Ok(()))` prior to each call to `start_send`", and Pending registers the task to be woken. Completion needs `poll_flush`/`poll_close`. The mapping to WHATWG ([spec](https://streams.spec.whatwg.org/)):

| futures | WHATWG |
|---|---|
| `poll_ready` | `writer.ready`, which resolves when desiredSize goes from ≤0 to >0 (edge-triggered) |
| capacity left | `desiredSize` = highWaterMark minus queued size, with a pluggable `size()` (bytes or blocks) |
| `start_send` | `writer.write()` without awaiting it |
| `poll_flush` / `poll_close` | awaiting the write promises / `close()` |
| `Stream::poll_next` with bounded buffering | underlying source `pull()`, called only while the queue is not full |

- **tokio-util codecs:** `FramedWrite::poll_ready` flushes when its buffer reaches `backpressure_boundary`, default 8 KiB (`INITIAL_CAPACITY = 8 * 1024`) ([framed_impl.rs](https://raw.githubusercontent.com/tokio-rs/tokio/master/tokio-util/src/codec/framed_impl.rs)).
- **Reserve, fill in place, commit.** `Sink::poll_ready`, tokio `reserve()`/`Permit`, and WHATWG BYOB readers ("minimizing copies") are the same idea, and it is the natural zero-copy API for blocks: reserving a slot or buffer is the backpressure point.
- **WHATWG `tee()` is not fully backpressured.** It is paced by the *faster* branch, so the slower branch's queue grows without limit. Opt-in full backpressure is discussed in [whatwg/streams#1235](https://www.github.com/whatwg/streams/issues/1235), and [MDN](https://developer.mozilla.org/docs/Web/API/ReadableStream/tee) warns about it. The repo's broadcast ring is paced by the slowest subscriber. Document that as deliberate, and consider an opt-in per-subscriber "leaky" policy for live sources.
- **Lifecycle words worth borrowing:** cancel (from the reader side), abort (from the writer side, errors the stream), close (drains first), plus `preventClose`/`preventAbort`/`preventCancel` on pipes. These give runtime detach a vocabulary.

### B4. Libraries that do not depend on one executor

- **Depend only on `core::task::Waker`/`Context`.** Then tokio, smol/async-executor, futures-executor and embassy all work.
- **Calling async from sync code** needs a thread-unpark waker (`futures::executor::block_on`, `pollster`).
- **Sync work inside tokio:** never block on a runtime thread. `blocking_*` and `Handle::block_on` panic there, and the async-channel docs warn of deadlock. Use `spawn_blocking`/`block_in_place`, or keep sync stages on their own threads.
- **Spawning through a trait.** FutureSDR's `Scheduler` trait is minimal: `start_normal_domain(spec)` plus `fn spawn<T: Send+'static>(&self, impl Future<Output=T> + Send + 'static) -> Task<T>`. Implementations are smol, a "flow" scheduler, local schedulers, and wasm schedulers; the docs describe a scheduler as deciding "how normal block tasks and detached sendable async tasks are run" ([scheduler.rs](https://docs.rs/crate/futuresdr/latest/source/src/runtime/scheduler/scheduler.rs)).
- **embassy is the strict lower bound** ([docs](https://docs.rs/embassy-executor/latest/embassy_executor/)): no heap, tasks in statics sized at compile time (`pool_size`), interrupt executors for priorities, and a wake polls only the woken task.
- **Implications for the design:**
  - Avoid a `Box<dyn Future>` per block (an allocation per block eats the 4 KiB budget).
  - Prefer `async fn` in traits with static dispatch, or a poll-style trait.
  - Run fused sync chains *inside* one task and cross task boundaries only at buffers ("async at the edges, sync in the middle").
  - FutureSDR runs every block as a task with an inbox and pays a notify per handoff. The repo's fused chain (about 12 ns per stage) is far cheaper.

### B5. Accelerator backends: a finite pool of owned buffers

- **FutureSDR Zynq H2D/D2H** ([zynq/mod.rs](https://docs.rs/crate/futuresdr/0.0.37/source/src/runtime/buffer/zynq/mod.rs), [h2d.rs](https://docs.rs/crate/futuresdr/0.0.37/source/src/runtime/buffer/zynq/h2d.rs)):
  - `BufferFull { buffer: DmaBuffer, used_bytes }` and `BufferEmpty { buffer }` move between a full queue and an empty pool.
  - When the pool is empty, the writer's `bytes()` returns a zero-length slice. That is the backpressure.
  - The device side's `submit()` returns the buffer and sends `Notify` to the writer's inbox.
  - `Notify` uses `try_send`, and a full inbox drops it.
- **FutureSDR "circuit" buffer** ([circuit.rs](https://docs.rs/crate/futuresdr/latest/source/src/runtime/buffer/circuit.rs)): a closed loop of preallocated buffers. "If the final owner drops the buffer instead of forwarding it, the buffer automatically returns to that origin queue." `get_empty_buffer()` returns `None` when the pool is exhausted. Older versions had Vulkan and wgpu buffers in the same style.
- **io_uring provided buffer rings** ([register_buf_ring(3)](https://man7.org/linux/man-pages/man3/io_uring_register_buf_ring.3.html), [provided_buffers(7)](https://www.man7.org/linux/man-pages/man7/io_uring_provided_buffers.7.html)):
  - The application posts buffers, and the kernel picks one at completion time (`IORING_CQE_F_BUFFER` plus buffer ID).
  - An empty ring makes the request fail with `-ENOBUFS`. Pool exhaustion is the backpressure signal.
- **Ownership** ([without.boats, "Notes on io-uring"](https://without.boats/blog/io-uring/)): with completion-based devices, borrowed buffers are unsound under cancellation, because dropping a future does not stop the device writing. "Logical ownership is the only way to make this work"; buffered, runtime-owned interfaces avoid an extra copy. The same holds for DMA engines and GPU queues (wgpu buffer mapping is async).
- **Implications for the design:**
  - Make the block an **owned handle that returns to its pool on `Drop`**. The repo's `SharedBlock`/`WritableBlock` with recycling is close; recycling already beat allocating, 18.6 vs 16.5 GB/s.
  - The pool (allocator, host-visible or not, alignment) is the backend boundary.
  - Backpressure comes from the pool being finite, which works the same on threads, tokio and FPGA.
  - Device stages take owned blocks and hand them back asynchronously, which fits a `Sink`/`Stream` shape.
  - Offer CPU `&[u8]` views only for host-mappable memory.

---

## Summary of recommendations

**For runtime edits:**
1. Edits happen only at block boundaries. Per stage, take the existing stage mutex (an IDLE-probe equivalent). Across threads, use a sequence-numbered in-band control item in the ring. Fall back to a GR4-style quiescence flag for rare global edits.
2. Support tap/attach (join the broadcast ring at `published`) first, then splice with BLOCK, drain, relink, replay sticky parameters, unblock.
3. Keep hot-path cost to one Relaxed load per block (or per batch).
4. Check types with `TypeId` at runtime insertion.

**For sync/async and backends:**
1. Put a Waker-based eventcount in the ring: a cursor holds a Thread or a Waker, wake only when sleepers > 0, and batch wakes.
2. Use reserve, fill, commit as the one write API, mapped to `Sink::poll_ready` and WHATWG `writer.ready`.
3. Depend on `core::task` only, and abstract spawning with a FutureSDR-style trait.
4. Use owned, pool-backed blocks as the backend boundary, with backpressure from pool exhaustion.