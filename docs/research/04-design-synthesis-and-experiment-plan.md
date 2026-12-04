# datastream-rs next generation: judgment, synthesized architecture, experiment plan

This document scores the three proposals (perf-first, FutureSDR-style, WHATWG-style) against the research reports, synthesizes one architecture, and plans the experiments that test it. Nothing was compiled or run, because a benchmark was running on the machine. Numbers taken from `bench/v3-baseline.txt` (commit fc7eea1, 2026-12-03) are measured. Every other number is an estimate and names the experiment that will measure it.

**Naming.** Two of the proposals were both titled "Proposal C". In this document:
- **A** is perf-first ("Fused Segments").
- **B** is FutureSDR-style ("Kernels on Domains").
- **C** is WHATWG-style ("Streams").

---

## 0. Summary

- **No proposal wins outright.**
  - A (38/50) and C (39/50) share one skeleton: fused synchronous segments with one lock per batch, queues only at execution boundaries, poll-able drivers, and edits at batch boundaries.
  - B (33/50) has the best device and edit-protocol details. Its core idea, every element a task polled breadth-first, is the wrong default at 4 KiB.
- **Synthesis: "Segments over Queues", a new module `datastream_rs::flow`.**
  1. A typed DAG builder (from A).
  2. At start, the graph is partitioned into fused sync segments (A/C).
  3. Segments are joined by a single queue type, "ring v3", placed only at explicit boundaries. Ring v3 is the v0.2 Disruptor ring plus Wakers, batched publish, spare cursor slots, producer-mediated join and cursor handoff (A/B/C).
  4. Each segment is driven by a `Pipe` with `try_run` and `poll_run`, which any `Executor` can run (A/C).
  5. Backpressure, stream ends and edits use the WHATWG vocabulary (C).
  6. Accelerators plug in through a `Device` trait driven by the framework over finite pools of owned buffers (B/C).
  7. The v0.2 `Processor` trait is reused unchanged. `AsyncProcessor` uses stable RPITIT (return-position `impl Trait` in traits) and always heads a pipe.
- **Six experiments.** Each is one file under `experiments/`, can be implemented in parallel, and has no code dependency on the others.
- **Facts from the repo that shape the plan**, all verified in the source:
  1. `mod ring;` is private, so experiments cannot reach the ring through the public API.
     - `#[path = "../src/ring.rs"] mod ring02;` compiles the unmodified v0.2 ring into an example; it needs only `std` and `crossbeam_utils`.
     - `#[path = "../examples/common/mod.rs"] mod bench;` reuses the vetted `sum`, `make_pool` and `report` helpers.
     - Baselines therefore stay byte-identical and `src/` is never touched.
  2. **v0.2 copies every block that a mutating stage receives after a `ThreadedBuffer`.** `run_subscriber` forwards `Input::borrowed`, so `into_writable` reaches `Arc::unwrap_or_clone` while the ring slot still holds a reference. The new design hands out owned blocks on queues with a single subscriber. E2 measures the gap.
  3. **The v0.2 producer sleeps a blind 20 µs when the ring is full** (`producer_wait`), and no consumer ever wakes it. An async producer needs a real waker. E1 tests whether consumer-side wakes with hysteresis also help sync producers.
  4. **The `Emitter` and `Input` constructors and the `Downstream` trait are private to `datastream.rs`.** The new module can reuse `Processor` verbatim after changing only visibility (to `pub(crate)`). The public v0.2 API does not change.
  5. The working-tree `Cargo.toml` already adds tokio, futures, atomic-waker and crossbeam-channel as dev-dependencies, and a comment there points to `docs/ARCHITECTURE_EXPERIMENTS.md`. Neither `experiments/` nor `docs/` exists yet.

**Baseline anchors** (from `v3-baseline.txt`):

| Row | Measured | Per block |
|---|---|---|
| Broadcast, real reads, 4 KiB × 1 / 4 / 8 consumers | 25.59 / 23.15 / 18.26 GB/s | 160 / 177 / 224 ns |
| Broadcast, real reads, 64 KiB × 4 | 25.46 GB/s | 2.57 µs |
| Transport, no reads, 4 KiB × 1 / 4 / 8 (`throughput_monitor`; includes one v0.2 stage lock) | 18.18 / 13.19 / 10.74 Mblk/s | 55 / 76 / 93 ns |
| Producer writes, 4 KiB × 4: alloc / recycle | 17.09 / 20.89 GB/s | 240 / 196 ns |
| Producer writes, 64 KiB × 4: alloc / recycle | 29.41 / 29.37 GB/s | |
| Synchronous chain | 12.5 ns/stage (8 stages), 15.9 (1 stage) | |

**Noise.** The same 4 KiB × 4 configuration reads between 21.9 and 23.2 GB/s in different sections of that one file. Differences under about 5% are noise unless the runs are interleaved.

---

## 1. Scorecard

Each criterion is scored from 1 to 10.

| Criterion | A: Fused Segments | B: Kernels on Domains | C: Streams |
|---|---|---|---|
| Meets all 4 requirements | 9 | 9 | 9 |
| Hot path vs baseline | 9 | 6 | 8 |
| API ergonomics & type safety | 7 | 5 | 7 |
| Implementable in a few thousand lines | 6 | 4 | 6 |
| Backend extensibility (incl. FPGA) | 7 | 9 | 9 |
| **Total** | **38** | **33** | **39** |

### A: Fused Segments

**Strengths.**
- The most disciplined reasoning about the hot path:
  - stages owned by their segment, with one lock per batch;
  - the spill rule: all waiting happens in the driver, never in the call chain;
  - `try_run` (no Waker traffic while spinning) separated from `poll_run`;
  - batched publish;
  - "editability costs 0 per block".
- Typed `NodeRef` and `EdgeRef` handles in the builder.
- An explicit order of what to cut if time runs short.

**Weaknesses.**
- Placement is checked at compile time (`Hosts<K>`, `Transport<T>` on `Arc<B>`). That adds type-level noise for rules a check at `start()` covers.
- The wrapper types `Sync<P>` and `Async<P>` shadow `core::marker::Sync` in any glob import.
- Device authors hand-write a whole `Drive` loop.
- Migrating a fused subtree into a new segment during an edit is complex, for a rare case.
- The header-refcount block handle is new unsafe code for at most about 10% on the producer side.
- `on_gap` would require changing the v0.2 `Processor` trait.

**Adopt:**
- segments;
- the spill/stash rule;
- the `try_run`/`poll_run` split;
- batched publish;
- typed handles;
- `Applied { switch_seq }`;
- BYOB `alloc()` from the boundary's pool;
- lossy taps as a separate side queue.

**Drop:**
- compile-time placement;
- subtree migration;
- the header handle as a commitment (it becomes an optional sub-variant of E6).

### B: Kernels on Domains

**Strengths.**
- **The best accelerator story.** A `Device` trait plus a driver loop owned by the framework. In-flight buffers are held in the struct, not in the future, so ownership stays safe when the work is aborted.
- **Interruptible waits** inside `work()`, which fix FutureSDR issue #200.
- **The most concrete edit protocol:**
  - cursor handoff ("B's ring cursor moves to X");
  - an in-band `End::Handoff` seal for removing a node while draining it;
  - a tap that the producer joins on the subscriber's behalf, with a loom test that the naive self-join fails.
- Consumers wake a parked producer.
- `take()` on exclusive edges.

**Weaknesses.**
- Making every element a kernel task polled breadth-first through `LocalEdge`s replaces the depth-first fused chain.
  - This risks cache locality for stages that touch every byte.
  - It adds a poll and a queue push/pop per stage per block.
- The API is heavy and partly untyped: `PortList` tuples, `inp::<0>()`, `Io<'_, (A,), (B,)>`, and message handlers dispatched by string with `Pmt` values.
- `LocalEdge` needs `unsafe impl Send` and a runtime conversion from local edge to ring.
- It is the largest implementation of the three.

**Adopt:**
- `Device` with a framework driver;
- interruptible waits (as `AsyncEmitter::interrupted()`);
- handoff and `End::Handoff`;
- producer-mediated join;
- consumers waking the producer, with hysteresis at a quarter of capacity;
- `take()` on queues with a single subscriber;
- "publish before you wait".

**Drop:**
- a task per element;
- domains;
- tuple ports;
- `Pmt`.

### C: Streams

**Strengths.**
- **The clearest semantics:**
  - a queue exists only at a boundary;
  - `desired_size` and `ready()`;
  - a byte high-water mark with a slot cap and a `min_blocks` floor;
  - release/acquire as the splice primitive;
  - a precise `switch_seq` table;
  - pipeTo-style propagation: close and abort flow forward, cancel flows backward, with the composite-cancel rule;
  - an explicit rejection of WHATWG's `tee()`.
- `PipelinedTransform` (a window, `submit`, completions in order) has the same shape as B's device driver.
- Memory kinds are part of the payload type.

**Weaknesses.**
- The move-only `Readable<'g, T>` builder is cycle-free by construction, but it can express fan-in only through `merge`, and it needs separate `SpliceRef` and `EdgeRef` handles for edits.
- Seven processor traits, plus a rename of v0.2's `Processor` that needs a `Compat` adapter.
- `DetachAfter` cannot evict a branch stuck inside a call; C says so itself.
- `Buf<M: Memory>` puts a type parameter on every byte block.

**Adopt:**
- the vocabulary and semantics: `Queue`, high-water mark, `desired_size`, `ready`, the End/Cancel rules, `TeePolicy`, `switch_seq`;
- queues only at boundaries;
- `Pipe` as the unit an executor runs;
- optional `make_edge`-style transports;
- `Caps` checks at `start()`.

**Drop:**
- the move-only chain builder (it can come back later as sugar);
- `DetachAfter`;
- on-demand sources with high-water mark 0 (deferred);
- the generic memory parameter (replaced by distinct payload types).

---

## 2. Synthesized architecture hypothesis: "Segments over Queues"

### 2.1 One picture

```
 user thread (sync)            Threads executor                              Tokio executor
 Inlet::push ──▶ Queue Qa ──┐
                            ├─▶ [pipe P0: merge → Stamp → Crc (fused, HWM 0)] ──▶ Queue Q (ring v3, byte HWM)
 user task (async)          │                                                    ├─ Lockstep ─▶ [P1: SeqCheck → Stats]       (Threads)
 Inlet::send().await ─▶ Qb ─┘                                                    ├─ Lockstep ─▶ [P2: async SlowNet]          (Tokio)
                                                                                 ├─ Lossy 64 ─▶ [P3: RateMeter] (attached at runtime)
                                                                                 └─ Lockstep ─▶ [P4: DeviceStage<SimFpga>] ─▶ Queue ─▶ Outlet
```

**Partitioning.** A flowgraph is a typed DAG. At `start()` it is partitioned into **segments**.
- A segment is a maximal tree of synchronous processors joined by fused edges: no queue, high-water mark 0, depth-first calls, exactly as in v0.2.
- Each segment has exactly one **head**: an inlet, a pull source, a queue subscription, a merge, an async processor, or a device.
- Each segment is driven by exactly one **pipe**.

**Queues.** Queues (ring v3) exist only where the user put them.

**Waiting.**
- A pipe never blocks inside the call chain. A full queue stashes the block, and the pipe waits before it takes more input.
- Every waiting point is a `Waker`, so the same pipe runs on a thread, a tokio task, or a device's IRQ thread.

**Edits.** Edits happen only at batch boundaries, either under the segment lock or by moving a ring cursor.

### 2.2 Decisions

| # | Decision | From | Why | Tested by | Fallback if refuted |
|---|---|---|---|---|---|
| D1 | A fused segment is a stage tree owned by the segment (`Box<dyn Downstream>`, no `Arc<Mutex>` per stage). One `parking_lot` lock per batch | A, C | v0.2 pays two locked RMW operations per stage per block, an estimated ~8 of its 12.5 ns | E2, E4 | One `Arc<Mutex>` per node (v0.2 style); that node lock becomes the edit point |
| D2 | Calls inside a segment are depth-first (v0.2 `Emitter` semantics), not breadth-first rounds | A, C over B | The block stays in L1/L2 across stages; no queue per stage | E2, E3 | — |
| D3 | One queue type, ring v3: the v0.2 protocol plus an `AtomicWaker` per cursor, a producer waker, batched publish, spare cursor slots, producer-mediated join, release/acquire, and `take()` for a single subscriber | A, B, C | One Waker protocol serves threads, tokio and IRQ wakers. Disruptor-style in-place reads keep the 84–96% read efficiency | E1, E4 | Two flavours chosen at start: park-based for thread to thread, waker-based otherwise |
| D4 | Never block inside the call chain. Stash at a full queue; the driver waits | A (spill), C (stash) | The same segment code runs on every executor, and edits can proceed during stalls | E5 | A `max_stash` limit; beyond it a threads driver blocks inline |
| D5 | `Pipe` has `try_run` (never touches Wakers) and `poll_run` (registers, then rechecks) | A | Keeps today's spin-then-park cost profile exactly | E1 | A single `poll_run` |
| D6 | v0.2 `Processor` is reused unchanged. `AsyncProcessor` (stable RPITIT + `Send`) always heads a pipe, followed by a fused sync tail | A, C | No nightly and no boxing per block. Suspending in the middle of a segment would need self-referential futures | E3 | A poll-style async trait |
| D7 | Backpressure defaults to `Queue::bytes(4 MiB)` (slot cap 1024, floor 64); `Queue::blocks(n)` is also available. The slowest lockstep subscriber sets the pace. Pools act as credits | C, B | Bounds memory and latency independently of block size | E5 | Derive slots from bytes at build time; account at runtime only for `ByteLen` payloads |
| D8 | Edits follow WHATWG switch semantics with a `switch_seq`. Mechanisms: segment lock, producer-mediated join, cursor handoff, `End::Handoff` | B, C | Exact (no loss, duplication or reordering) at zero per-block cost | E4 | Cut `insert_async` (handoff) from v1 |
| D9 | Backends: `Executor` (spawns a `Pipe`), `Device` plus a framework `DeviceStage`, `BlockAlloc`/`BlockPool`, and an optional `Transport` | B, C | Executor, transport and memory are orthogonal; a device author writes no scheduling loop | E6 | A custom `Pipe` per device |
| D10 | A `Buf` byte payload whose `Drop` returns its memory to the pool. `SharedBlock` stays v0.2's `Arc` | B, C | Pool credits and DMA ownership with no new unsafe handle | E6 | In-order reclaim recycling (the v0.2 trick) |
| D11 | Tee policies: `Lockstep` (default) and `Lossy { capacity }` on a side queue. Never WHATWG's tee, where the faster branch sets the pace | all | Memory stays bounded; monitors never stall the main path | E5 | Sampled lossy taps, or cut |
| D12 | Placement is checked at `start()` through `Caps`, not in the type system | C over A | Fewer generics; the rules are few | — | — |

### 2.3 How each requirement is met

**R1, sync and async.**
- *Writing processors:*
  - `Processor`: sync, can be fused anywhere.
  - `AsyncProcessor`: heads a pipe; uses `out.send().await`, `out.ready().await` and `out.interrupted()`.
  - `Source`: sync pull; one marked `BLOCKING` gets its own thread.
- *Driving from sync code:* `Inlet::push`, `Inlet::push_batch`, `Inlet::alloc_blocking`, `Outlet::recv`, `RunningGraph::wait`, `Edit::wait`.
- *Driving from async code:* `Inlet::send().await`, `alloc_async`, `Sink`; `Outlet::next().await`, `Stream`; `RunningGraph: IntoFuture`; `Edit: IntoFuture`.
- *One readiness protocol:* only `core::task::Waker`. Sync waits spin per `WaitStrategy`, then park on a Waker that unparks the thread.
- *Safety net:* with feature `tokio`, debug builds assert that blocking calls are not made on a runtime thread, and point to the async variant.

**R2, backpressure.** See §2.4.

**R3, DAG at construction plus runtime insertion.**
- The builder is typed and validated at `start()`: cycle search (DFS), fan-in rules, unconnected inputs, executor `Caps`, pool sizing.
- Edits go through `GraphHandle` (§2.5).

**R4, backends.** See §2.6.

### 2.4 Backpressure semantics

- **Inside a segment:** high-water mark 0. Fan-out inside a segment is lockstep and passes borrowed blocks, as in v0.2.
- **At a queue:**
  - `desired_size = hwm − in_flight`. A block counts as in flight from publication until the slowest lockstep cursor passes it, so a block still being processed counts, as in WHATWG.
  - The bound is hard: `try_push` fails when the queue is full, and there is no unbounded path.
  - A block larger than the high-water mark is admitted into an empty queue, so oversized blocks never deadlock.
- **Stash:**
  - A full queue stashes the block in its writer; the pipe finishes the current input block and then stops reading.
  - Overshoot is at most the outputs of one input block. Processors that amplify should check `desired_size`.
- **Waiting:**
  - A producer waits on `poll_ready`. Consumers wake it once their cursor passes `wake_at`, which is set so that at least `low_water` of the capacity is free.
  - A subscriber is woken once `wake_batch` blocks are pending, when the producer publishes before waiting, or when the queue is sealed.
- **Pools:**
  - `BlockPool` hands out credits, and an empty pool is treated like a full queue.
  - `start()` checks that each pool is at least the sum of the queue floors, the stash and the `held_blocks` along its path. If not, it returns `BuildError::PoolTooSmall`.
- **Fan-out:**
  - `Lockstep`: the slowest subscriber sets the pace.
  - `Lossy { capacity }`: a separate SPSC queue filled with `try_push`. Drops are counted, and the tap never slows the producer.
- **Ends:**
  - `End::Close` drains the queue, then `finish()` runs in topological order.
  - `End::Abort(reason)` drops queued blocks.
  - `Cancel` flows upstream only once **every** lockstep subscriber of a queue is gone, with a composite reason. One finished branch never stops the others, unlike FutureSDR.

### 2.5 Runtime edit contract

| Edit | Applied by | Mechanism | `switch_seq` |
|---|---|---|---|
| `insert` on a fused edge | The editor thread, holding the owning segment's lock | Splice a `Box<dyn Downstream>` | Segment input sequence number |
| `insert` on a subscription (consumer side) | The editor, holding the subscriber pipe's segment lock | Fuse X at the pipe head | Subscriber cursor |
| `insert` on a queue's input (producer side; affects every branch) | The editor, holding the producer's segment lock | Fuse X before the queue writer | Producer sequence number |
| `insert_async` on a subscription | The subscriber pipe, at a batch boundary | B releases its reader and X's new pipe acquires it; B's input becomes a new queue fed by X | Cursor at release |
| `attach` (tap) | The editor, holding the producer's segment lock | Claim a spare cursor slot at `writer.next` | `writer.next` |
| `remove`, fused | Segment lock | `Drain`: X's `finish()` output is emitted, then X is bypassed. `Discard`: X is dropped | Segment input sequence number |
| `remove_async`, the inverse of a handoff | X's pipe | Release E's reader, flush X, seal E2 with `End::Handoff(reader)`, in band | X's cursor |
| `detach` | The subscriber pipe | Cursor set to `GONE`; composite cancel if it was the last subscriber | — |
| `with_processor` | Segment lock | A closure runs on the caller's thread | — |

**Guarantees.** They hold for every edit except `Removal::Discard`, `TeePolicy::Lossy` and `Stop::Abort`, and each one is tested in E4.
- **G1, exactly once:** every block emitted upstream of an edited edge reaches every pre-existing downstream exactly once.
- **G2, order:** FIFO per edge. X's outputs for blocks ≥ s come after every old-route output for blocks < s.
- **G3, a clean cut:** blocks below `switch_seq` take the old route entirely, and blocks at or above it take the new route entirely.
- **G4, no spurious end:** a downstream never sees an End because of an edit.
- **G5, backpressure never lapses:** during a handoff the cursor that gates the producer is moved, never freed. Taps join at the producer's next sequence number.
- **G6, type safety:** edits through typed handles are checked at compile time. `insert_dyn` checks `TypeId`s before anything is touched.
- **G7, liveness:**
  - Fused edits wait at most one batch (budget: min of 64 blocks and 256 KiB).
  - A handoff waits one batch plus a pipe spawn.
  - A splice of an async head's input waits for the `process()` call in flight. Processors can `select!` on `out.interrupted()`.

**Why a producer-mediated join is sound.** The cached `min_cursor` is at most every cursor, which is at most `published`, which equals `next`.
- The joiner starts at `next` and never reads a slot older than that.
- Holding the producer's segment lock orders the joiner's cursor store before the producer's next scan of the cursors.
- So the slot overwrite check stays valid. This will be loom-tested in phase 2.

### 2.6 Backend extension surface

| Backend | What its author implements | Lines (est.) |
|---|---|---|
| Threads | `Executor::spawn`: a thread running `pipe.run_blocking(wait, budget)` | ~40 |
| Tokio (feature) | `Executor::spawn`: `handle.spawn(poll_fn(..poll_run..))`; blocking pipes go to `spawn_blocking` | ~60 |
| Caller | Nothing: `Inlet::push` drives the inlet's segment | 0 |
| FPGA / GPU | `Device` (`window`, `poll_ready`, `submit`, `flush`, `poll_complete`, `quiesce`), plus `BlockAlloc` for DMA memory, plus optionally its own `Executor` (an IRQ thread) | ~200–300 of glue (E6 measures) |
| New transport (shared-memory IPC, device to device) | Optional `Transport<T>` returning type-erased raw writer and readers | phase 2 |

The core depends only on `core::task` and `atomic-waker`, plus the `parking_lot` and `crossbeam-utils` it already uses. tokio is optional.

### 2.7 Hot-path budget

| Path | v0.2 (measured) | Target (estimate) | Mechanism | Experiment |
|---|---|---|---|---|
| Fused stage | 12.5 ns/stage | ≤ 5 ns/stage | No per-stage lock; only a dyn call and the Emitter | E2 |
| Segment entry | One lock per stage | One lock per batch (≤ 0.2 ns/block at 64), or ~10 ns per single `Inlet::push` | Segment lock | E2 |
| Queue hop, thread to thread | 55 / 76 / 93 ns/block with 1 / 4 / 8 subscribers | At most +3%; batched publish at least −15% with 1 subscriber | Waker touched only on the sleep path | E1 |
| Queue hop to a tokio subscriber | n/a | 85–90% or more of thread throughput on reads | Wake once per `wake_batch`, short spin first | E1 |
| Mutating stage after a queue | One block copy (v0.2) | No copy when the queue has a single subscriber | Owned delivery (`take`) | E2 |
| Async head, future ready immediately | n/a | At most +3 ns/block | RPITIT; monomorphized driver boxed once | E3 |
| Editability, no edit pending | n/a | At most 1%: one Relaxed load per batch; spare cursor scan at most 2% | Segment lock, `GONE` slots | E4 |
| Byte accounting | n/a | At most 1 ns/block | Cumulative byte count kept by the producer only | E1, E5 |
| Lossy tap | n/a | At most 30 ns per tapped block, on the producer | Refcount clone plus SPSC `try_push` | E5 |
| Pooled source | alloc 240 / recycle 196 ns/block (4 KiB × 4) | At most 196 ns/block | Free list; credit returned on `Drop` | E6 |
| Device job, host side | n/a | At most 1 µs per job; doorbell once per batch | `DeviceStage` | E6 |

**Worked example.** 4 KiB blocks: inlet → 4 fused stages → queue → 4 subscribers, each with 2 fused stages.
- v0.2: about 6 × 12.5 = 75 ns of stage overhead per block, plus the ring.
- Target: about 6 × 4 + 0.4 ≈ 25 ns, plus the ring.
- Against a memory budget of ~164 ns per block, framework overhead drops from about half to about 15%.

### 2.8 Rejected or deferred

**Rejected:**
- A task per element (FutureSDR/B): a wake and a queue per hop at 4 KiB.
- WHATWG `tee()`: the faster branch sets the pace and the slower one buffers without limit.
- A `Box<dyn Future>` per block.
- A promise or microtask hop per chunk.
- Float sizes.
- One write in flight.
- Nightly return-type notation.
- Placement encoded in types (A).
- Migrating a fused subtree to a new segment at runtime (A). `insert_async` is accepted only on subscription edges.
- `DetachAfter` eviction (C).

**Deferred to phase 2:**
- Replaying sticky stream info (`on_attach`).
- `!Send` local processors.
- Graph-owned `AsyncSource`. In v1, a user task plus `Inlet::send` covers async sources.
- Typed multi-input processors (use `merge`).
- Custom transports.
- Claiming device subgraphs.
- Core pinning, which needs an affinity dependency the library does not have.

---

## 3. Experiment plan

### 3.0 Ground rules for every experiment

**Files and owners.**

| Path | Owner | Notes |
|---|---|---|
| `Cargo.toml` `[[example]]` entries for e1–e6 | Lead, in one commit **before** fan-out | Avoids six concurrent edits |
| `experiments/common.rs`, `experiments/interleave.sh` | E1 | Others never write `mod common;`; they paste the snippet below |
| `experiments/eN_*.rs` | Experiment N | Self-contained |
| `bench/exp/eN-YYYY-MM-DD.txt` | Experiment N | Raw result lines |
| `src/`, `examples/`, `scripts/`, `tests/` | Nobody | Read-only |

**Registration** (added by the lead):

```toml
[[example]]
name = "e1_edges"
path = "experiments/e1_edges.rs"
[[example]]
name = "e2_exec_models"
path = "experiments/e2_exec_models.rs"
[[example]]
name = "e3_async_calls"
path = "experiments/e3_async_calls.rs"
[[example]]
name = "e4_runtime_edits"
path = "experiments/e4_runtime_edits.rs"
[[example]]
name = "e5_backpressure"
path = "experiments/e5_backpressure.rs"
[[example]]
name = "e6_device_backend"
path = "experiments/e6_device_backend.rs"
```

**Top of every experiment file:**

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), make_pool, single_core_ceiling, report

#[path = "../src/ring.rs"]
#[allow(dead_code)]
mod ring02; // only where the unmodified v0.2 ring is needed
```

**Allowed dependencies:**
- the `datastream_rs` public API;
- tokio, futures, crossbeam-utils, crossbeam-channel, parking_lot, atomic-waker, clap, mimalloc.

An experiment that needs a *modified* ring copies the roughly 300 non-test lines of `src/ring.rs` into a local module. E1 and E4 each do this independently, and the duplication is intended.

**Helper snippet.** The canonical copy lives in `experiments/common.rs`; other experiments paste it rather than import it.

```rust
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

/// 1-minute load average. Exits with status 2 above 1.5 unless `force`.
fn check_load(force: bool) -> f64 {
    let l: f64 = std::fs::read_to_string("/proc/loadavg").ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok()).unwrap_or(f64::NAN);
    if l > 1.5 && !force {
        eprintln!("load1={l:.2}: machine busy, not measuring (use --force)");
        std::process::exit(2);
    }
    l
}
/// CPU seconds used by this process, all threads (utime + stime; `getconf CLK_TCK` = 100).
fn cpu_secs() -> f64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap();
    let f: Vec<&str> = s[s.rfind(')').unwrap() + 2..].split_whitespace().collect();
    (f[11].parse::<f64>().unwrap() + f[12].parse::<f64>().unwrap()) / 100.0
}
/// A Waker that unparks a thread, so sync code waits through the same protocol as async code.
struct ThreadWaker(std::thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) { self.0.unpark() }
    fn wake_by_ref(self: &Arc<Self>) { self.0.unpark() }
}
fn thread_waker() -> Waker { Arc::new(ThreadWaker(std::thread::current())).into() }
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    let w = thread_waker();
    let mut cx = Context::from_waker(&w);
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v; }
        std::thread::park();
    }
}
/// Latency samples in ns (record every 64th block); percentiles at the end.
#[derive(Default)]
struct Samples(Vec<u64>);
impl Samples {
    fn add(&mut self, ns: u64) { self.0.push(ns) }
    fn pct(&mut self, p: f64) -> u64 {
        self.0.sort_unstable();
        self.0.get(((self.0.len().max(1) - 1) as f64 * p) as usize).copied().unwrap_or(0)
    }
}
```

**Result lines.**
- Throughput rows use `bench::report(consumers, block, depth, blocks, elapsed, ceiling, tag)`. That keeps the `unique=` field that `scripts/bench.sh` parses. The tag starts with `exp=eN variant=... load1=...`.
- Other rows are a single line of the form `exp=eN ... metric=<primary value> key=value ...`.
- Each process run prints exactly one result line, and the shell does the sweeps, so `interleave.sh` can pick medians.

**Measurement protocol.**
1. **Load.**
   - `uptime` must show load1 < 1.0.
   - `top -bn1 -o %CPU | head -15` must show nothing above 5% CPU.
   - Record both in the header of the result file. `check_load()` exits if load1 > 1.5.
   - Never measure while another benchmark is running.
2. **Build:** `RUSTFLAGS="-C target-cpu=native" cargo build --release --examples`.
3. **Codegen check:** `objdump -d --no-show-raw-insn target/release/examples/eN_x | awk '/bench3sum.*>:$/,/ret/' | grep -c vpgather` must print 0. The `vpgatherdq` trap once capped one core at 21 GB/s.
4. **Same-day reference.**
   - `throughput_monitor` must reproduce `v3-baseline` within ±5% on two rows: 4 KiB × 4 with the pool source, and 4 KiB × 1 with `--noread`. Otherwise stop for the day.
   - E1's `--edge ring02` is then the in-binary reference. Its transport is expected to be *faster* than `throughput_monitor`'s, because it has no v0.2 stage lock in front of the ring.
5. **Interleaving.**
   - Run `experiments/interleave.sh 5 'cmd A' 'cmd B' ...`, which runs A, B, ... in turn for 5 rounds, and report each variant's median and spread.
   - Rerun a row if any spread exceeds 5%.
   - Treat a difference as real only if it exceeds the larger of 3% and twice the spread.
6. **Threads:**
   - Leave threads unpinned, as in the baseline.
   - Label as `oversub` any row with more runnable threads than the 8 physical cores, for example 8 consumers plus a producer.
7. **Records:** save raw lines to `bench/exp/eN-YYYY-MM-DD.txt`. The summary table goes into `docs/ARCHITECTURE_EXPERIMENTS.md` with the git revision and load.

**`experiments/interleave.sh`** (owned by E1):

```bash
#!/usr/bin/env bash
# experiments/interleave.sh ROUNDS 'cmd A' 'cmd B' ...
# Runs the commands round-robin ROUNDS times. For each command, prints the run whose primary
# metric (unique= if present, else metric=) is the median, followed by the min-max spread.
set -euo pipefail
rounds=$1; shift
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
for ((r = 0; r < rounds; r++)); do
  for ((i = 1; i <= $#; i++)); do bash -c "${!i}" >> "$tmp/$i"; done
done
for ((i = 1; i <= $#; i++)); do
  awk 'match($0, /(unique|metric)= *[0-9.]+/) { v = substr($0, RSTART, RLENGTH); sub(/^[a-z]+= */, "", v); print v "\t" $0 }' "$tmp/$i" |
    sort -n | awk -F'\t' '{ v[NR] = $1; l[NR] = $2 } END { m = int((NR + 1) / 2); printf "%s  spread=%.1f%%\n", l[m], (v[m] > 0 ? 100 * (v[NR] - v[1]) / v[m] : 0) }'
done
```

---

### 3.1 E1: Edges (`experiments/e1_edges.rs`, ~700 lines; also owns `common.rs` and `interleave.sh`)

**Question:** can one Waker-capable queue serve sync and async endpoints at v0.2 cost, and is writing our own queue still justified?

**Hypotheses.**
- **H1:** Waker support costs at most 3% of transport and at most 1% of real-read throughput versus `ring02`, thread to thread. Waker support here means an `AtomicWaker` per cursor, a producer waker, and the try/poll split.
- **H2:** Batched publish raises transport with 1 consumer by at least 15% over `ring3`, and raises 4 KiB × 4 with a recycling source by at least 5%. Batched publish means one SeqCst `published` store and one sleeper check per 16 pushes.
- **H3:** Waking the producer from the consumer side removes the blind 20 µs sleeps. The producer's waits per second fall at least 10× at equal throughput. The producer is woken once cursors pass `wake_at`, with low water at 25%.
- **H4:** Off-the-shelf channels lose on fan-out:
  - crossbeam-channel with one channel per consumer is at least 30% slower on transport with 4 consumers;
  - tokio mpsc with one channel per consumer is at least 2× slower;
  - tokio broadcast is lossy, so it serves only as a reference for the cost of cloning on receive.
- **H5:** Tokio-task consumers on ring v3 reach at least 90% of thread consumers on real reads at 16 and 64 KiB, and at least 80% at 4 KiB. With a 1–5 µs spin before returning Pending, they reach at least 90% at 4 KiB.
- **H6:** Idle cost:
  - ring v3 with thread consumers matches `ring02` under the `Block` strategy (about 2% of a core for 4 subscribers);
  - tokio-task consumers cost about 0.

**Variants (`--edge`):**
- `ring02`: `src/ring.rs` through `#[path]`, unchanged. Items are `SharedBlock<Block>`; dropping the producer ends the stream.
- `ring3`: a local copy of the ring with the H1 changes. It publishes on every push.
- `ring3-batch`: adds `try_push` without publishing, and calls `publish()` every `--publish-every` pushes and before any wait.
- `ring3-bytes`: `ring3-batch` plus byte accounting kept by the producer. `--hwm-bytes 0` measures the pure overhead.
- `xbeam`: one `crossbeam_channel::bounded(depth)` per consumer; the producer sends a clone to each.
- `tokio-mpsc`: one `tokio::sync::mpsc::channel(depth)` per consumer.
- `tokio-bcast`: `tokio::sync::broadcast::channel(depth)`. Reports `lagged=`; rows are tagged `lossy`.
- **Endpoint modes:**
  - `--consumer thread|task`.
  - `--producer thread|task`; `task` is available for the `ring3*` and `tokio-mpsc` variants.

**CLI flags:**

```
--edge  --consumer  --producer  --consumers N (4)  --blocksize B (4096)  --numblocks N (1000000)
--depth D (1024)  --source pool|recycle  --noread  --pool-mib 64  --publish-every 16  --hwm-bytes 0
--wake-batch 64  --low-water 0.25  --spin-us 0  --budget 128  --workers W (consumers+1)  --idle-ms 0  --force
```

**Matrix.**
1. **Transport:** `--noread`, 4 KiB, 1/4/8 consumers, every edge with thread consumers. `ring3-batch` and `tokio-mpsc` also with task consumers.
2. **Reads:** 4/8/16/64 KiB × 1/4/8 consumers.
   - `ring02`, `ring3` and `ring3-batch` with thread consumers.
   - `ring3-batch` with task consumers at spin 0, 1 and 5 µs.
   - `tokio-mpsc` with task consumers.
3. **Producer writes:** `--source recycle` at 4 KiB × 4 and 64 KiB × 4, for `ring02`, `ring3` and `ring3-batch`.
4. **Async producer:** `ring3-batch` with `--producer task` vs `thread`, 4 KiB × 4, with and without reads.
5. **Idle:** `--idle-ms 1000` for `ring02`, `ring3` with thread consumers, and `ring3` with task consumers.

**Metrics:** Mblk/s; unique GB/s; eff; `pwaits=` (producer waits); `cwakes=` (consumer wakeups); `idle_cores=` (CPU seconds over wall time, idle mode only).

**Implementation notes for the local `ring3` copy.**
- **(a) Cursor.** `Cursor { next, sleeping, waker: AtomicWaker }`. A sync consumer registers its thread waker once; `will_wake` then avoids clones.
- **(b) Subscriber.**
  - `try_batch(max, f) -> Batch(n) | Empty | Closed`, which never registers a Waker.
  - `poll_batch(cx, max, f)`. When empty: register the Waker, set `sleeping` and increment `sleepers` (SeqCst), recheck `published` and `closed`, then return Pending.
  - `run_blocking(wait)`, built on top of the two.
- **(c) Producer.**
  - `try_push` returns Full instead of waiting.
  - `poll_ready(cx)`: refresh `min_cursor`. If there is still no room, set `wake_at = seq − cap + cap·low_water`, set `producer_waiting = true` (SeqCst), register the Waker, and recheck.
  - `publish()` is separate from writing slots.
- **(d) Consumer-side producer wake.** Where a consumer already stores its cursor, it does one Relaxed load of `producer_waiting`. Once its cursor is at least `wake_at`, it calls `swap(false)` so only one consumer wakes the producer.
- **(e) Publish before waiting.** The producer publishes everything pending before it waits.

**Implementation notes for the harness.**
- **Task consumer:** a `poll_fn` loop.
  - Call `try_batch` until `--budget` blocks have been processed; then `wake_by_ref` and return Pending (the cooperative yield).
  - On Empty, keep calling `try_batch` for up to `--spin-us`, then fall back to `poll_batch`.
- **Producer.** The producer thread pushes one block at a time, as `throughput_monitor` does. The exception is `ring3-batch`, which models a pipe: push 16 blocks, then publish.
- **Counters.** They are incremented only on slow paths.

**Decisions informed:**
- D3: one Waker-based ring, or two flavours;
- D5;
- batched publish;
- whether tokio may host hot fan-out subscribers by default;
- whether to keep our own ring at all.

**Acceptance.**
- **Validity gate:** `ring02` read rows are within ±5% of the same-day `throughput_monitor` rows.
- **H1:**
  - If the overhead is at most 3% on transport and at most 1% on reads, use one Waker-based ring.
  - If it is 3–5%, specialize with `enum Waiter { Thread, Waker }`.
  - If it is above 5%, use two flavours.
- **H2:** a transport gain of at least 10% with 1 consumer means pipes and `push_batch` use batched publish. A gain under 5% means drop it.
- **H5:** if task consumers reach at least 85% on 4 KiB × 4 reads with the best spin, tokio may host compute pipes. Otherwise the default placement at `start()` puts sync segments on Threads ("async at the edges"), and the rule is documented.
- **H4:** if confirmed (expected), keep our own ring. If `xbeam` comes within 10% with 4 consumers, reconsider the scope of ring v3.

---

### 3.2 E2: Execution models (`experiments/e2_exec_models.rs`, ~650 lines)

**Question:** which unit of execution should the design use?
- a fused segment (v0.2);
- a segment without per-stage locks;
- a stage per thread;
- a task per stage (FutureSDR);
- a segment per tokio task.

**Hypotheses.**
- **H1:** A stage tree owned by the segment, with one lock per batch, costs at most 5 ns/stage for u64 pass-through, against 12.5 for v0.2's `DataStream` chain. A static `Chain<A, B>` costs at most 2 ns.
- **H2:** For S = 4 stages that each read every byte:
  - the fused segment delivers at least 2× the GB/s *per busy core* of stage-per-thread, at every block size;
  - it stays within 25% of stage-per-thread's absolute throughput at 4–16 KiB, while using 1 core instead of S + 1.
- **H3:** Task-per-stage on tokio, with mpsc between stages, reaches at most 50% of stage-per-thread at 4 KiB and at most 80% at 64 KiB.
- **H4:** A fused segment run as one tokio task, fed by one mpsc channel, is within 10% of the same segment on a thread at 16 KiB and above, and within 20% at 4 KiB.
- **H5:** With a mutating stage (`xor`):
  - v0.2 stage-per-thread copies every block at each boundary, so copies per block = S − 1;
  - owned delivery (the mpsc variants and fused segments) makes no copies and is at least 30% faster at 64 KiB.

**Variants (`--model`):**
- `v02-fused`: a v0.2 `DataStream` chain on the pushing thread, using the public API.
- `segment`: a local stage tree owned by the segment; a `parking_lot::Mutex` is taken once per `--batch` blocks.
- `segment-static`: a monomorphized `Chain<A, Chain<B, ...>>`. This is the floor; it cannot be edited.
- `v02-threads`: a v0.2 `ThreadedBuffer::new(&prev, depth)` between consecutive groups of stages. `--segments K` sets the number of groups; the default K = S gives one thread per stage.
- `tokio-tasks`: one tokio task per stage, with `tokio::sync::mpsc::channel(depth)` between them. The source thread uses `blocking_send`.
- `tokio-segment`: the chain split into `--segments K` fused groups (default 1), one tokio task each, with mpsc between them.

**Workloads (`--work`):**
- `forward`: data untouched.
- `read`: `bench::sum` over the block.
- `xor`: `into_writable`, XOR every word, emit. Copies are counted by comparing data pointers before and after.
- `heavy`: `--passes P` arithmetic passes per word, standing in for compute-bound stages.

**CLI flags:**

```
--model  --stages S (4)  --segments K  --work forward|read|xor|heavy  --passes 4  --payload block|u64
--blocksize B (4096)  --numblocks N  --depth 1024  --batch 64  --workers W  --source pool|recycle  --force
```

**Matrix.**
- Stages 1/4/8 × work `read`/`xor`/`heavy` × 4/8/16/64 KiB × every model.
- `--payload u64 --work forward` × stages 1/8/32 for `v02-fused`, `segment` and `segment-static`. This replicates `chain_overhead`.

**Metrics:** Mblk/s; unique GB/s; `cpu=` busy cores (CPU seconds over wall time); `gbs_per_core=`; `ns_stage=` (u64 mode); `copies_per_block=`.

**Implementation notes.**
- The v0.2 variants use only the public API, with processors implemented as `datastream_rs::Processor`.
- The local variants need their own small `Emitter`/`Down`, because v0.2's constructors are private. About 80 lines:
  - `trait Down { fn push(&mut self, b: In<'_>); fn finish(&mut self); }`
  - `In<'a> = Owned(SharedBlock) | Borrowed(&'a SharedBlock)`
  - `struct Node<P> { p: P, outs: Vec<Box<dyn Down>> }`
- The block source is the same as `throughput_monitor`'s (`pool` or `recycle`; copy its `Blocks`).

**Decisions informed:**
- D1: the gate for stages owned by the segment;
- D2;
- whether compute segments may run on tokio;
- whether to offer a static `Chain`;
- `take()` in D3, owned delivery on queues with a single subscriber.

**Acceptance.**
- **H1:** if `segment` saves at least 6 ns/stage, adopt D1. If it saves less than 4, keep one `Arc<Mutex>` per node.
- **Static chain:** if `segment-static` beats `segment` by more than 3 ns/stage, add an opt-in `seal()` for static fusion in phase 2.
- **H3:** if confirmed (expected), task-per-stage is rejected as the default.
- **H4:** if it holds, tokio may run compute segments. Otherwise sync segments default to Threads.
- **H5:** if confirmed, `take()` on queues with a single subscriber is a v1 must-have.

---

### 3.3 E3: Sync vs async processor call overhead (`experiments/e3_async_calls.rs`, ~500 lines)

**Question:** what does an `AsyncProcessor` cost when its future is immediately ready, and where can async stages live?

**Hypotheses.**
- **H1:** An RPITIT `async fn process` costs at most 2 ns/block more than a sync dyn call, when polled inline by a monomorphized driver. The trait declares `-> impl Future<Output = ...> + Send + 'a`. It compiles on stable 1.100 under a generic `spawn<F: Future + Send + 'static>` bound, with no return-type notation.
- **H2:** A boxed future per call (async_trait style) costs 20–40 ns and one allocation per block per stage.
- **H3:** An async head followed by a sync dyn tail in one task is within 3 ns/block of an all-sync segment. An async stage that returns Pending every 64th block adds at most 1 ns/block amortized.
- **H4:** B's domain model costs 5–10 ns/stage. That is cheaper than a queue hop (40–70 ns at 4 KiB) but more than a fused sync stage. The domain model means async stages as futures boxed once and polled round-robin through local queues, with a batch of 32.
- **H5:** An async head behind one ring hop (thread, thread waker) costs one hop plus at most 3 ns.

**Variants (`--variant`):**
- `sync-dyn`.
- `sync-static`.
- `async-static`: S async stages chained in one async fn, so the whole segment is a single future.
- `async-head`: one async head plus S − 1 sync dyn stages.
- `async-dyn-boxed`.
- `async-domain`.
- `async-pipe`: an async head on a second thread behind a `ring02` subscriber. It calls `block_on` per block with a reused thread waker. It is compared with `sync-pipe`: the same hop with a sync head.

**CLI flags:**

```
--variant  --stages S (1|4|8)  --payload u64|4k|64k  --work forward|read  --pending-every N (0)
--batch 32  --numblocks N  --count-allocs  --force
```

**Metrics:**
- `ns_stage=`.
- `allocs_per_block=`, from a counting `GlobalAlloc` that wraps mimalloc. Single-threaded variants only, because the shared counter perturbs multithreaded runs.
- Mblk/s.

**Implementation notes.**
- The trait under test has exactly the shape of the API sketch, implemented with `async fn`: `fn process<'a>(&'a mut self, input: In<'a, Self::In>, out: &'a mut AEm<Self::Out>) -> impl Future<Output = Result<(), E>> + Send + 'a;`
- The executor polls with `std::task::Waker::noop()` (stable since 1.85). With `--pending-every`, a yield-once future calls `wake_by_ref` and returns Pending.
- `async-domain` uses `Rc<RefCell<VecDeque>>` local edges on one thread. `Send` is not needed in the experiment; production would need an unsafe `Send`.
- Optional: use `objdump` to confirm that the state machine in `async-static` is inlined into the driver.

**Decisions informed:**
- D6: the shape of `AsyncProcessor`, and the rule that an async processor heads a pipe;
- whether to offer an "async group" (domain) option;
- the ban on a boxed future per block.

**Acceptance.**
- **H1:** if the overhead is at most 3 ns, adopt the RPITIT `AsyncProcessor`. If it is above 5 ns, use a poll-style trait plus an `async` adapter.
- **Async group:** offer it in phase 2 if `async-domain` costs at most 10 ns/stage and is at least 30 ns cheaper than `async-pipe` at 4 KiB. Otherwise an async processor always heads a pipe.
- **Boxed futures:** if `async-dyn-boxed` shows at least one allocation per block, document it as rejected.

---

### 3.4 E4: Runtime edits, hot-path cost, correctness and latency (`experiments/e4_runtime_edits.rs`, ~900 lines; stretch items marked)

**Question:** can every v1 edit kind be exact, with no loss, duplication or reordering and an exact switch point, while costing nothing per block when no edit is pending?

**H1, cost.**
- A segment driver that does one Relaxed load of `ctl_pending` per batch is within 1% of one that does not. When an editor is waiting, the driver also releases the lock with `unlock_fair`.
- 8 or 16 spare cursor slots (`GONE`) cost at most 2% of transport at 4 KiB with 1/4/8 consumers. With a scan over a live bitmask, at most 1%.

**H2, correctness.** Zero violations over at least 10^5 random edits per kind, at full load:
- `fused`: insert and remove (both `Drain` and `Discard`) an identity stage in the middle of the inlet's segment, under the segment lock.
- `head`: insert and remove at the head of a subscriber pipe's segment (a consumer-side splice).
- `tap`: a join mediated by the producer. Under the producer's segment lock, claim a `GONE` slot with cursor = `producer.next`. The tap must see exactly the blocks at or after `switch_seq`.
- `handoff` (stretch): at a batch boundary, move a subscriber, and with it its cursor, to X on a new thread. B switches to reading X's output queue.
- `unhandoff` (stretch): X releases E's cursor, flushes, and closes E2 with the released subscriber attached (`End::Handoff`). B drains E2, then resumes reading E.
- A second subscriber C on the same queue must see every block, unmarked, throughout.

**H3, latency under load** (4 KiB, 4 subscribers):
- p99 under 50 µs for `fused` and `head` edits;
- p99 under 20 µs for `tap`;
- p99 under 1 ms for `handoff` (a thread spawn);
- an editor holds a segment lock for at most 5 µs;
- throughput during a storm of 100 edits/s stays at 95% or more of steady state.

**Modes (`--mode`):**
- `cost-segment`: control-flag check on or off, batch 16/64/256, with u64 and 4 KiB payloads.
- `cost-spare`: `--spare 0|8|16|64`, with or without `--bitmask`.
- `stress`.
- `latency`.

**CLI flags:**

```
--mode  --kinds fused,head,tap,handoff,unhandoff  --edits N (100000)  --rate R (0 = max)  --seconds T
--seed S  --consumers 4  --blocksize 4096  --batch 64  --spare 8  --bitmask  --force
```

**Metrics:**
- `violations=`, which must be 0;
- edits applied per kind;
- `p50_us=`, `p99_us=`, `max_us=`;
- `hold_max_us=`;
- Mblk/s in steady state and during a storm;
- transport Mblk/s in the cost modes.

**Implementation notes.**
- **The local ring is a copy of `src/ring.rs`, plus:**
  - spare cursor slots, initialised to `GONE`;
  - `Producer::subscribe() -> Option<Subscriber>`, which claims a `GONE` slot with cursor = `next`. It is called only while holding the producer's segment lock;
  - `Subscriber::position()`;
  - a field `handoff: Mutex<Option<Subscriber<T>>>`, used by `unhandoff`.
- The handoff itself needs no ring change: break out of `run` at a boundary and move the `Subscriber` value to the new thread.
- **Blocks and checkers.**
  - Blocks are 4 KiB `Vec<u64>` with word 0 holding the sequence number.
  - Stages are identity functions; X records the first, the last and the count of sequence numbers it saw.
  - B must see a contiguous sequence.
  - Each X's first sequence number must equal the reported `switch_seq`, and its range must be contiguous.
  - The tap's first sequence number must equal its `switch_seq`.
  - C must see every block.
- **Segment.** `parking_lot::Mutex<Seg { chain: Vec<Box<dyn Stage>>, input_seq: u64 }>`, plus an `editor_waiting: AtomicBool`. The driver locks once per batch, checks the flag, and uses `MutexGuard::unlock_fair` when it is set.
- **Editor.** The editor thread picks random kinds and positions with a seeded xorshift generator.
- **Stress tests only.** Correctness here is established by stress testing. The loom models are written in phase 2 against `src/flow`, because building an example under `cfg(loom)` would also rebuild tokio under loom.

**Decisions informed:**
- D1: the edit point;
- D8: which edit kinds ship in v1;
- the default number of spare slots and how they are scanned;
- whether `ctl_pending` is checked per batch or only at cursor-release boundaries.

**Acceptance.**
- **Correctness is a hard stop.** Any violation means that protocol is redesigned before phase 2.
- **H1 within targets:** keep the design. If the cost exceeds 1%, check the flag only every 16 batches. If the spare-slot scan exceeds 2%, use a live bitmask, or a compact list of live cursors kept by the producer.
- **H3 met:** ship `fused`, `head`, `tap` and `handoff` in v1. If `handoff` p99 exceeds 5 ms, use a pool of pre-spawned pipes, or cut `insert_async` from v1.

---

### 3.5 E5: Backpressure (`experiments/e5_backpressure.rs`, ~700 lines)

**Question:** does the design bound memory and latency for every kind of producer and every block size, and should the high-water mark be in bytes or in blocks?

**Hypotheses.**
- **H1, the bound.** With a slow consumer (`--consumer-delay-us`), peak in-flight bytes stay at or below HWM + one batch + the stash.
  - With an amplification factor of k, the stash holds k blocks.
  - This holds for sync (thread) and async (tokio task) producers on the same edge code.
- **H2, blocks vs bytes with uniform block sizes**, measured through the public API as a proxy:
  - `ThreadedBuffer` with depth = 4 MiB / block size (64 at 64 KiB) matches depth 1024 within 3% at 4/16/64 KiB with 1 and 4 readers;
  - peak in-flight memory at 64 KiB drops from up to 64 MiB to at most 4 MiB;
  - p99 latency drops proportionally under a bursty reader.
- **H3, mixed block sizes.** With 4 KiB and 64 KiB blocks alternating on one edge, a count limit of 1024 slots lets peak memory reach at least 8× that of a 4 MiB byte limit.
- **H4, hysteresis.** Waking the producer at low water (50% of the high-water mark free) instead of on every freed slot cuts producer wakeups per second by at least 10×, with at most 2% change in throughput, for sync and async producers.
- **H5, tee.**
  - A slow `Lossy { capacity: 64 }` tap costs the main path at most 5% at 64 KiB and at most 10% at 4 KiB, with delivered + dropped = produced.
  - A slow `Lockstep` subscriber slows the producer to its own pace (sanity check).
- **H6, pools.**
  - With pool size ≥ queue floor + stash + held blocks, nothing deadlocks.
  - With a smaller pool, a watchdog reports starvation within 100 ms.

**Modes (`--mode`):**
- `proxy`: the v0.2 public API, with depth derived from `--hwm-bytes`.
- `bound`.
- `hysteresis`.
- `tap`.
- `pool`.

**CLI flags:**

```
--mode  --producer thread|task  --hwm blocks:N|bytes:B  --sizes 4096|16384|65536|mixed  --consumers 1
--consumer-delay-us D  --burst-ms M  --amplify K (1)  --wake low-water|every  --low-water 0.5
--tap none|lockstep|lossy  --tap-capacity 64  --tap-delay-us D  --pool P  --held H  --seconds T (5)
--source alloc|recycle  --force
```

**Metrics:**
- `peak_mib=`, and `bound_mib=` as computed from the configuration;
- GB/s;
- `pstalls=`;
- `pwakes_per_s=`;
- `p50_us=` and `p99_us=`, from a timestamp written into word 1 of each block and sampled every 64th block;
- `tap_delivered=` and `tap_dropped=`;
- `starved=` and `detect_ms=`.

**Implementation notes.**
- **`proxy` mode.**
  - Copies `throughput_monitor`'s source and reader.
  - Peak in-flight memory = peak number of live `Tracked` payloads. `Tracked` decrements a global counter in `Drop`.
  - The producer's reclaim drops most blocks, so the counter is mostly uncontended.
- **The other modes use a deliberately simple local edge:**
  - The edge is `parking_lot::Mutex<State { q: VecDeque<(SharedBlock<T>, usize)>, bytes, prod_waker: Option<Waker>, cons_waker: Option<Waker>, closed }>`, with `try_push`, `poll_ready` and `poll_recv`.
  - Sync sides use a thread waker and async sides use a task waker, so one code path serves both.
  - What is tested here is semantics, not speed; E1 covers speed.
- **Amplifier.** A fused stage in front of the edge emits k blocks per input. Overflow goes into a stash, and the driver waits before taking the next input (D4).
- **Lossy tap.** A second edge filled with `try_push`; drops are counted.
- **Pool.** A crossbeam-channel free list of `Tracked` buffers. The consumer keeps the last `--held` blocks.

**Decisions informed:**
- D4: the stash bound;
- D7: whether the default is `Queue::bytes(4 MiB)` or a block count, and whether to account bytes at runtime or derive slots at build time;
- the default hysteresis;
- D11: whether lossy taps ship;
- the pool-sizing rule checked at `start()`.

**Acceptance.**
- **H1** must hold in 100% of runs. Otherwise the stash/driver rule is wrong, and that blocks everything else.
- **H2:**
  - If the byte limit is within 3%, default to `Queue::bytes(4 MiB)`.
  - If 64 KiB loses more than 5%, raise the floor to 128 slots or default to 16 MiB.
- **H3:**
  - If the ratio is at least 4×, keep runtime byte accounting (provided E1 shows it costs at most 1%).
  - Otherwise derive slots at build time and offer bytes as sugar.
- **H4:** adopt low water at 50%, or the best measured value.
- **H5:**
  - If met, ship `Lossy`.
  - If it costs more than 10% at 4 KiB, offer only sampled taps.
- **H6:**
  - Zero deadlocks with valid pool sizes.
  - If detection works, ship `BuildError::PoolTooSmall` plus the runtime watchdog.

---

### 3.6 E6: Simulated FPGA backend and block pools (`experiments/e6_device_backend.rs`, ~800 lines)

**Question:** is "a `Device` trait, a framework driver, and finite pools of owned buffers" sufficient and efficient for an accelerator? And do pools beat v0.2's allocation and recycling?

**Hypotheses.**
- **H1, Little's law.**
  - Device throughput = min(`--dev-gbps`, window × block / latency, host limit), within 10%.
  - With 64 KiB blocks, a window of 8, 5 µs latency and a 10 GB/s device: at least 9 GB/s.
  - 4 KiB blocks need at least 16 blocks per job to reach 50% of device bandwidth.
- **H2, ownership: zero violations.** A violation is any of:
  - the host writing to a buffer the device owns;
  - a buffer reused before its job completes;
  - a double free.

  This includes `--abort-after`, which drops the pipe while jobs are in flight.
- **H3, BYOB.** A source that writes straight into lent DMA buffers beats one that writes into a heap block and then copies, by at least 20%, when the device is faster than 10 GB/s.
- **H4, host cost.** At most 1 µs of host CPU per job (submit, complete, forward), for both the thread and the tokio driver.
- **H5, trait sufficiency.** The SimFpga glue that implements `Device` and `BlockAlloc` is at most 300 lines, and needs nothing beyond the public traits in the sketch.
- **H6, CPU pools.**
  - Setup: a pool of `Buf` blocks that return to the pool on drop (inside v0.2's `SharedBlock`, which is an `Arc`), with 4 KiB blocks broadcast to 4 consumers.
  - Target: at least v0.2 recycle (20.9 GB/s), and at least 15% above alloc (17.1 GB/s).

**Modes (`--mode`):**
- `device`.
- `cpu`: the same transform as a fused CPU stage; the baseline.
- `pool`: the public `ThreadedBuffer::broadcast` with 4 consumers reading every byte; `--source alloc|recycle|pool`.

**CLI flags:**

```
--mode  --window W (8)  --latency-us L (5)  --dev-gbps G (10; 0 = unthrottled memcpy)  --blocks-per-job J (1)
--byob on|off  --driver thread|tokio  --h2d-bufs P (32)  --d2h-bufs P (32)  --blocksize B  --numblocks N
--consumers 4  --abort-after N (0)  --source alloc|recycle|pool  --freelist chan|mutex  --handle arc|header (stretch)  --force
```

**Metrics:**
- GB/s, and `predicted=` GB/s;
- `host_us_per_job=`;
- `cpu=`;
- `violations=`;
- `max_in_flight=`;
- `h2d_stalls=` and `d2h_stalls=`;
- `abort_ok=`.

**Implementation notes.**
- **Pool.**
  - N buffers from `std::alloc::alloc`, 4096-byte aligned. The free list is `crossbeam_channel::bounded(N)` or a `Mutex<Vec>`.
  - `Buf::drop` returns the memory to the pool, and wakes an `AtomicWaker` if a waiter flag is set.
  - Each buffer has an owner tag (`AtomicU8`: Pool, Host or Device), asserted on every transition. Returned buffers are overwritten with a poison pattern.
- **SimFpga.**
  - An engine thread receives jobs over `crossbeam_channel::bounded(window)`.
  - Completion time = max(submit + latency, previous completion + bytes / dev_gbps).
  - At completion the engine XORs the input into the output and verifies the input checksum taken at submit, which detects host writes while the device owns the buffer.
  - It then pushes the completion and wakes the host's `AtomicWaker`, standing in for an IRQ.
- **Driver.**
  - A `Device` impl and a generic `DeviceStage<D>` driver, written against a local copy of the sketch's `Device` trait.
  - The driver runs either on a thread (spin, then park on a thread waker) or as a tokio task (`poll_fn`).
- **Abort.** Dropping `DeviceStage` calls `quiesce()`, which waits for outstanding jobs before any buffer may return to a pool.

**Decisions informed:**
- D9: a `Device` trait with a framework driver, versus custom pipes or an H2D/D2H token API;
- D10: the pool design, and whether an intrusive header handle is worth it;
- where BYOB `alloc()` lives (`Inlet` or `Emitter`).

**Acceptance.**
- **Adopt D9** if all of the following hold:
  - H1 is within 10% of the prediction;
  - H2 has zero violations (a hard gate);
  - H3 shows the gain;
  - H4 is at most 1 µs per job;
  - H5 is at most 300 lines.
- **Fallback:** if the generic driver needs an extra copy, or breaks ownership on abort, device edges become a first-class transport with an H2D/D2H token API.
- **H6:**
  - If the pool is at least as fast as recycle (within noise), adopt `Buf` pools (D10).
  - If the pool is more than 5% slower, build pools on in-order reclaim instead. The ring already knows when every subscriber has passed a block.

---

### 3.7 Staffing and order

1. **Day 0, the lead (about 30 minutes):** register the six `[[example]]` targets, create `bench/exp/`, and commit. Nothing else is shared.
2. **In parallel, one engineer per experiment.** Estimated effort:

   | Experiment | Effort |
   |---|---|
   | E3 | ½ day |
   | E2, E5 | 1 day each |
   | E1, E6 | 1–1.5 days each |
   | E4 | 1.5–2 days |

   With only five engineers, one person does E3 and then E5.
3. **Measurement:** run everything in one quiet session at the end, interleaved row by row, and never while another benchmark is running.
4. **Output:** `docs/ARCHITECTURE_EXPERIMENTS.md`. For each experiment, record:
   - the hypothesis;
   - the result table;
   - the verdict;
   - the resulting change to the design, citing the D-number from §2.2.

   Add a final table comparing the new design with the v0.2 baseline rows.

---

## 4. Final API sketch (`src/flow/`)

### 4.0 Layout, size, and changes to v0.2

```
src/flow/mod.rs        re-exports, Item, ByteLen, errors                   ~150
src/flow/graph.rs      Graph, handles, Fragment, validation, partitioning  ~550
src/flow/segment.rs    Node<P>, Segment, stash, edit hooks, AsyncEmitter   ~400
src/flow/queue.rs      ring v3 (+ loom tests)                              ~800
src/flow/pipe.rs       Pipe, Step, run_blocking, async-head driver         ~350
src/flow/exec.rs       Executor, Caps, Threads; exec/tokio.rs (feature)    ~150
src/flow/io.rs         Inlet, Outlet, RunningGraph, Report                 ~350
src/flow/edit.rs       GraphHandle, Edit, DynProcessor                     ~500
src/flow/pool.rs       Buf, BlockPool, BlockAlloc                          ~300
src/flow/device.rs     Device, DeviceStage                                 ~250
                                                                     total ≈ 3.8k lines + tests
```

**Changes to v0.2.** Only visibility changes; no behaviour change and no change to the public API.
- `datastream.rs`:
  - `pub(crate) use sealed::Downstream;`
  - `Input::owned` and `Input::borrowed` become `pub(crate)`.
  - Add `pub(crate) fn Emitter::new(outputs: &mut [Box<dyn Downstream<T>>]) -> Emitter<'_, T>`.
- `lib.rs`: `pub mod flow;`
- New Cargo features:
  - `tokio`: an optional dependency, with only tokio's `rt` feature.
  - `futures`: `Sink` and `Stream` impls through futures-sink and futures-core.

### 4.1 Core types and processors

```rust
// ===================== src/flow/mod.rs =====================
//! Flowgraphs: typed DAGs of fused synchronous segments joined by queues, run by pluggable executors.
pub use crate::{Emitter, Input, Processor, SharedBlock, WaitStrategy, WritableBlock}; // reused unchanged

pub trait Item: Send + Sync + 'static {}
impl<T: Send + Sync + 'static> Item for T {}

/// Block size for byte-based queues.
pub trait ByteLen { fn byte_len(&self) -> usize; }
impl<T> ByteLen for Vec<T> { fn byte_len(&self) -> usize { self.len() * std::mem::size_of::<T>() } }

#[derive(Clone, Debug)]
pub struct Reason(pub Arc<dyn std::error::Error + Send + Sync>);
pub enum End { Close, Abort(Reason) }

#[derive(Debug)]
pub enum FlowError {
    Closed,                                     // pushed after close, or the graph stopped
    Cancelled(Reason),                          // composite: every lockstep subscriber has left
    Aborted(Reason),
    Processor { node: String, error: Reason },  // returned by an AsyncProcessor or a Device
    Panicked { node: String, message: String }, // caught once per batch; aborts downstream
}

// ===================== src/flow/segment.rs (processor traits) =====================
/// An async processing step. It always heads a pipe; sync processors connected after it are fused
/// into the same task. `input` may be held across awaits: the subscriber cursor does not pass that
/// block until the future completes, so reading it in place touches no refcount.
pub trait AsyncProcessor: Send + 'static {
    type In: Item;
    type Out: Item;
    /// Set to Some("tokio") if the processor uses that runtime's timers or I/O; checked at start().
    const REACTOR: Option<&'static str> = None;
    fn process<'a>(
        &'a mut self,
        input: Input<'a, Self::In>,
        out: &'a mut AsyncEmitter<Self::Out>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a;
    fn finish<'a>(
        &'a mut self,
        _out: &'a mut AsyncEmitter<Self::Out>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a {
        async { Ok(()) }
    }
}

/// Output side of an async head. Emitted blocks go into a small head buffer that the pipe runs
/// through the fused tail between polls. The segment lock is never held across an await.
pub struct AsyncEmitter<T: Item> { /* head buffer, Arc<PipeShared>, boundary readiness */ }
impl<T: Item> AsyncEmitter<T> {
    pub fn emit(&mut self, value: T);
    pub fn emit_writable(&mut self, block: WritableBlock<T>);
    pub fn emit_shared(&mut self, block: SharedBlock<T>);              // never waits; may stash downstream
    pub fn forward(&mut self, input: Input<'_, T>);
    pub async fn send(&mut self, block: SharedBlock<T>) -> Result<(), FlowError>; // WHATWG `ready` + `write`
    pub async fn ready(&mut self) -> Result<(), FlowError>;
    pub fn desired_size(&self) -> isize;
    /// Resolves when an edit or a stop needs this pipe at a boundary; `select!` on it around long awaits.
    pub fn interrupted(&self) -> impl Future<Output = ()> + Send + '_;
}
impl AsyncEmitter<Buf> {
    pub async fn alloc(&mut self) -> WritableBlock<Buf>;               // BYOB from the downstream pool
}

/// A graph-owned pull source.
pub trait Source: Send + 'static {
    type Out: Item;
    /// pull() may block (file read, SDR driver): the pipe gets a dedicated thread.
    const BLOCKING: bool = false;
    /// Called only while every lockstep queue downstream has room and nothing is stashed.
    fn pull(&mut self, out: &mut Emitter<'_, Self::Out>) -> Pull;
    fn cancel(&mut self, _why: &Reason) {}
}
pub enum Pull { Emitted, Idle, Done } // Idle: retried with backoff (up to 1 ms)
```

### 4.2 Handles and the graph builder

```rust
// ===================== src/flow/graph.rs =====================
// All handles are Copy + Eq + Hash + Debug and hold PhantomData<fn() -> X>. Ids come from a global
// counter, so handles built in a Fragment stay valid after the fragment is attached at runtime.
pub struct NodeRef<P: Processor>     { /* NodeId */ }
pub struct AsyncRef<P: AsyncProcessor> { /* NodeId */ }
pub struct SourceRef<S: Source>      { /* NodeId */ }
pub struct DeviceRef<D: Device>      { /* NodeId */ }
pub struct InletRef<T: Item>         { /* PortId */ }
pub struct OutletRef<T: Item>        { /* EdgeId */ }
pub struct QueueRef<T: Item>         { /* QueueId */ }
pub struct MergeRef<T: Item>         { /* NodeId */ }
pub struct EntryRef<T: Item>         { /* PortId */ }
pub struct EdgeRef<T: Item>          { /* EdgeId: a fused edge or a subscription */ }
impl<T: Item> EdgeRef<T> { pub fn id(&self) -> EdgeId; }
impl<T: Item> QueueRef<T> { pub fn input(&self) -> EdgeRef<T>; } // the fused edge into the writer (producer-side splices)

pub trait Outlet: Copy     { type Out: Item; #[doc(hidden)] fn port(&self) -> PortId; }
pub trait FusedInlet: Copy { type In: Item;  #[doc(hidden)] fn node(&self) -> NodeId; }
pub trait QueueInlet: Copy { type In: Item;  #[doc(hidden)] fn node(&self) -> NodeId; }
pub trait PipeHead: Copy   {                 #[doc(hidden)] fn node(&self) -> NodeId; }

impl<P: Processor> Outlet for NodeRef<P>          { type Out = P::Out; /* .. */ }
impl<P: Processor> FusedInlet for NodeRef<P>      { type In = P::In;   /* .. */ }
impl<P: Processor> QueueInlet for NodeRef<P>      { type In = P::In;   /* .. */ }
impl<P: Processor> PipeHead for NodeRef<P>        { /* valid once subscribed */ }
impl<P: AsyncProcessor> Outlet for AsyncRef<P>    { type Out = P::Out; /* .. */ }
impl<P: AsyncProcessor> QueueInlet for AsyncRef<P> { type In = P::In;  /* .. */ } // no FusedInlet: fusing one is a compile error
impl<P: AsyncProcessor> PipeHead for AsyncRef<P>  { /* .. */ }
impl<D: Device> Outlet for DeviceRef<D>           { type Out = D::Out; /* .. */ }
impl<D: Device> QueueInlet for DeviceRef<D>       { type In = D::In;   /* .. */ }
impl<D: Device> PipeHead for DeviceRef<D>         { /* .. */ }
impl<S: Source> Outlet for SourceRef<S>           { type Out = S::Out; /* .. */ }
impl<S: Source> PipeHead for SourceRef<S>         { /* .. */ }
impl<T: Item> Outlet for InletRef<T>              { type Out = T; /* .. */ }
impl<T: Item> Outlet for MergeRef<T>              { type Out = T; /* .. */ }
impl<T: Item> PipeHead for MergeRef<T>            { /* .. */ }
impl<T: Item> Outlet for EntryRef<T>              { type Out = T; /* .. */ }

pub struct Graph { /* nodes, fused edges, queues, subscriptions, placement */ }
impl Graph {
    pub fn new() -> Self;
    pub fn add<P: Processor>(&mut self, p: P) -> NodeRef<P>;
    pub fn add_async<P: AsyncProcessor>(&mut self, p: P) -> AsyncRef<P>;
    pub fn add_source<S: Source>(&mut self, s: S) -> SourceRef<S>;
    pub fn add_device<D: Device>(&mut self, d: D) -> DeviceRef<D>;
    /// External producer. `push` runs the fused segment after it on the caller's thread (v0.2 semantics);
    /// if it feeds a queue directly, `push` is just a ring write.
    pub fn inlet<T: Item>(&mut self) -> InletRef<T>;
    /// The same, with BYOB: `Inlet::alloc*` lends blocks from `pool` (for example a device's DMA memory).
    pub fn inlet_with_pool(&mut self, pool: &BlockPool) -> InletRef<Buf>;

    /// Fused edge (HWM 0, no queue). Does not compile if `b` is async or a device.
    pub fn connect<A: Outlet, B: FusedInlet<In = A::Out>>(&mut self, a: &A, b: &B) -> EdgeRef<A::Out>;
    /// The only way to create a queue (ring v3). `a`'s segment writes into it.
    pub fn queue<A: Outlet>(&mut self, a: &A, q: Queue) -> QueueRef<A::Out>;
    /// Starts a new pipe headed by `b`, which reads every block of `q`.
    pub fn subscribe<B: QueueInlet>(&mut self, q: &QueueRef<B::In>, b: &B, tee: TeePolicy) -> EdgeRef<B::In>;
    /// One pipe reading several queues in arrival order; it closes when all of its inputs have closed.
    pub fn merge<T: Item>(&mut self, inputs: &[&QueueRef<T>]) -> MergeRef<T>;
    /// External consumer of `q`.
    pub fn outlet<T: Item>(&mut self, q: &QueueRef<T>, tee: TeePolicy) -> OutletRef<T>;
    /// Executor for the pipe headed by `head`. Default: Device::executor(), else the runtime's default.
    pub fn place<H: PipeHead>(&mut self, head: &H, on: &ExecRef);
    /// Validates, partitions into segments, builds the queues and spawns the pipes.
    pub fn start(self, rt: &Runtime) -> Result<RunningGraph, BuildError>;
}

/// A sub-graph with one typed entry, built with the normal API and attached to a running queue.
pub struct Fragment<T: Item> { /* graph: Graph, entry: EntryRef<T> */ }
impl<T: Item> Fragment<T> { pub fn new() -> (Self, EntryRef<T>); }
impl<T: Item> std::ops::Deref for Fragment<T> { type Target = Graph; /* .. */ }
impl<T: Item> std::ops::DerefMut for Fragment<T> { /* .. */ }

#[derive(Debug)]
pub enum BuildError {
    Cycle(Vec<String>),
    Unconnected { node: String },
    FanInAcrossPipes { node: String },                 // fused inputs from different pipes: use queues + merge
    Placement { node: String, reason: &'static str },  // e.g. a BLOCKING source, or a REACTOR mismatch
    PoolTooSmall { pool: String, have: usize, need: usize },
    ForeignHandle,                                     // a handle from another Graph
}
```

### 4.3 Queues, executors, and pipes

```rust
// ===================== src/flow/queue.rs (public configuration) =====================
#[derive(Clone, Copy, Debug)]
pub struct Queue {
    pub hwm: Hwm,
    pub max_slots: usize,         // ring capacity (power of two), default 1024
    pub min_slots: usize,         // never "full" below this many blocks (keeps batching alive at 64 KiB), default 64
    pub wake_batch: usize,        // wake a parked subscriber once this many blocks are waiting, default 64
    pub low_water: f32,           // wake a waiting producer once this fraction is free, default 0.5 (E5)
    pub spare_subscribers: usize, // cursor slots reserved for runtime taps, default 8 (E4)
}
#[derive(Clone, Copy, Debug)]
pub enum Hwm { Blocks(usize), Bytes(usize) }
impl Queue {
    pub const fn bytes(hwm: usize) -> Self;
    pub const fn blocks(n: usize) -> Self;
    pub const fn spare(self, n: usize) -> Self;
    pub const fn wake_batch(self, n: usize) -> Self;
}
impl Default for Queue { fn default() -> Self { Queue::bytes(4 << 20) } } // provisional: E5 decides

#[derive(Clone, Copy, Debug)]
pub enum TeePolicy { Lockstep, Lossy { capacity: usize } }

// Internal ring v3 surface (pub(crate)), for implementers:
//   queue::<T>(&Queue, &[TeePolicy]) -> (Writer<T>, Vec<Reader<T>>)
//   Writer: try_push(b) -> Result<(), SharedBlock<T>>  (no publish) | publish() | poll_ready(cx) (publishes first;
//           wake_at hysteresis) | desired_size() | subscribe(tee) -> Option<Reader<T>> (caller holds the producer's
//           segment lock) | seal(Close | Abort(Reason) | Handoff(Released<T>))
//   Reader: try_batch(max, f: FnMut(Input<'_, T>) -> ControlFlow<()>) -> Batch(n) | Empty | Ended  (Input::owned when
//           this is the only live subscriber, else borrowed) | poll_batch(cx, max, f) | release() -> Released<T> |
//           position() -> u64
//   Released: acquire() -> Reader<T>   (the cursor keeps gating the producer between release and acquire)

// ===================== src/flow/exec.rs =====================
pub struct Runtime { /* named executors */ }
impl Runtime {
    pub fn new() -> Self;                                         // registers "default" = Threads::default()
    pub fn register<E: Executor>(&mut self, name: &'static str, e: E) -> ExecRef;
    pub fn default_executor(&self) -> ExecRef;
}
#[derive(Clone)]
pub struct ExecRef(Arc<dyn Executor>);

pub trait Executor: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn caps(&self) -> Caps;
    /// Run `pipe` to completion, polling it again whenever its Waker fires. Pipes report their own exit.
    fn spawn(&self, pipe: Pipe) -> Result<(), SpawnError>;
}
#[derive(Clone, Copy, Debug)]
pub struct Caps { pub may_block: bool, pub reactor: Option<&'static str> }

/// The unit an executor runs: one segment and its head. One virtual call per batch, never per block.
pub struct Pipe { /* Box<dyn RunPipe> */ }
pub enum Step { Progress(usize), Idle, Done }
impl Pipe {
    pub fn id(&self) -> PipeId;
    pub fn is_blocking(&self) -> bool;
    pub fn reactor(&self) -> Option<&'static str>;
    /// Up to `budget` input blocks. Never touches Wakers (the spin path).
    pub fn try_run(&mut self, budget: usize) -> Step;
    /// Same, but registers `cx` on everything it waits for, rechecks, then returns Pending.
    pub fn poll_run(&mut self, cx: &mut Context<'_>, budget: usize) -> Poll<()>;
    /// Thread loop: try_run while busy; spin or yield per `wait`; then poll_run and park.
    pub fn run_blocking(self, wait: WaitStrategy, budget: usize);
}

pub struct Threads { pub wait: WaitStrategy, pub budget: usize }
impl Default for Threads { /* wait: WaitStrategy::default(), budget: 64 */ }
impl Executor for Threads { /* thread::Builder::new().name(..).spawn(move || pipe.run_blocking(wait, budget)) */ }

#[cfg(feature = "tokio")]
pub struct Tokio { pub handle: tokio::runtime::Handle, pub budget: usize, pub spin: Duration }
#[cfg(feature = "tokio")]
impl Executor for Tokio {
    // Blocking pipes go to spawn_blocking(run_blocking). Others go to handle.spawn(poll_fn(|cx| pipe.poll_run(cx, budget))).
    // poll_run self-wakes and returns Pending after `budget` blocks (cooperative yield), and spins for `spin`
    // with try_run before a real Pending (value decided by E1).
}
```

### 4.4 Running the graph: inlets, outlets, reports

```rust
// ===================== src/flow/io.rs =====================
pub struct RunningGraph { /* .. */ }
impl RunningGraph {
    pub fn handle(&self) -> GraphHandle;
    pub fn inlet<T: Item>(&self, r: &InletRef<T>) -> Inlet<T>;      // each inlet can be taken once
    pub fn outlet<T: Item>(&self, r: &OutletRef<T>) -> Outlet<T>;
    pub fn wait(self) -> Result<Report, FlowError>;                 // sync driver
}
impl IntoFuture for RunningGraph {                                  // async driver: `running.await`
    type Output = Result<Report, FlowError>;
    type IntoFuture = WaitGraph;
}

/// One producer per inlet (Send, not Clone). For several producers, use several inlets plus `merge`.
pub struct Inlet<T: Item> { /* .. */ }
impl<T: Item> Inlet<T> {
    pub fn push(&mut self, b: SharedBlock<T>) -> Result<(), Closed<T>>;   // waits under backpressure, segment lock released
    pub fn push_batch(&mut self, blocks: impl IntoIterator<Item = SharedBlock<T>>) -> Result<(), Closed<T>>; // 1 lock, 1 publish
    pub fn try_push(&mut self, b: SharedBlock<T>) -> Result<(), TryPushError<T>>;
    pub async fn send(&mut self, b: SharedBlock<T>) -> Result<(), Closed<T>>; // never blocks the thread
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>>;
    pub fn desired_size(&self) -> isize;                                       // in bytes or blocks, per the Queue
    pub fn close(self);                                                        // End::Close
    pub fn abort(self, reason: Reason);
}
impl Inlet<Buf> {
    pub fn try_alloc(&mut self) -> Option<WritableBlock<Buf>>;
    pub fn alloc_blocking(&mut self) -> WritableBlock<Buf>;
    pub async fn alloc_async(&mut self) -> WritableBlock<Buf>;
}

pub struct Outlet<T: Item> { /* .. */ }
impl<T: Item> Outlet<T> {
    pub fn recv(&mut self) -> Option<SharedBlock<T>>;                     // None after Close
    pub fn try_recv(&mut self) -> Result<Option<SharedBlock<T>>, FlowError>;
    pub async fn next(&mut self) -> Option<SharedBlock<T>>;
}
#[cfg(feature = "futures")]
impl<T: Item> futures_sink::Sink<SharedBlock<T>> for Inlet<T> { /* poll_ready + start_send */ }
#[cfg(feature = "futures")]
impl<T: Item> futures_core::Stream for Outlet<T> { type Item = SharedBlock<T>; /* .. */ }

pub struct Closed<T>(pub SharedBlock<T>);
pub enum TryPushError<T> { Full(SharedBlock<T>), Closed(SharedBlock<T>) }

pub struct Report { /* .. */ }
impl Report {
    pub fn take<P: Processor>(&mut self, n: &NodeRef<P>) -> Option<P>;          // final processor state
    pub fn take_async<P: AsyncProcessor>(&mut self, n: &AsyncRef<P>) -> Option<P>;
    pub fn queue<T: Item>(&self, q: &QueueRef<T>) -> QueueStats;
    pub fn edge<T: Item>(&self, e: &EdgeRef<T>) -> EdgeStats;
}
pub struct QueueStats { pub peak_bytes: usize, pub peak_blocks: usize, pub producer_waits: u64, pub subscriber_wakes: u64 }
pub struct EdgeStats { pub delivered: u64, pub dropped: u64 }                   // dropped > 0 only for Lossy
```

### 4.5 Runtime edits

```rust
// ===================== src/flow/edit.rs =====================
#[derive(Clone)]
pub struct GraphHandle { /* .. */ }
impl GraphHandle {
    /// Splices `p` into a running edge. On a fused edge this happens under the owning segment's lock;
    /// on a subscription, `p` is fused at the head of the subscriber's pipe.
    pub fn insert<T: Item, P: Processor<In = T, Out = T>>(&self, at: &EdgeRef<T>, p: P)
        -> Result<Edit<NodeRef<P>>, EditError>;
    /// Splices an async processor into a subscription. It gets its own pipe on `on` and takes over the
    /// subscriber's cursor; the old subscriber then reads `p`'s output through a new queue `q`.
    /// Returns EditError::Unsupported on fused edges.
    pub fn insert_async<T: Item, P: AsyncProcessor<In = T, Out = T>>(
        &self, at: &EdgeRef<T>, p: P, q: Queue, on: &ExecRef,
    ) -> Result<Edit<AsyncRef<P>>, EditError>;
    /// Adds a branch to a running queue. It sees exactly the blocks from `switch_seq` on.
    pub fn attach<T: Item>(&self, q: &QueueRef<T>, f: Fragment<T>, tee: TeePolicy)
        -> Result<Edit<EdgeRef<T>>, EditError>;
    /// Removes a T -> T node. Drain: its finish() output precedes the next block. Discard: its state is dropped.
    pub fn remove<T: Item, P: Processor<In = T, Out = T>>(&self, n: &NodeRef<P>, how: Removal)
        -> Result<Edit<P>, EditError>;
    pub fn remove_async<T: Item, P: AsyncProcessor<In = T, Out = T>>(&self, n: &AsyncRef<P>, how: Removal)
        -> Result<Edit<P>, EditError>;
    /// A subscription leaves. The producer is cancelled only when no lockstep subscriber remains.
    pub fn detach<T: Item>(&self, e: &EdgeRef<T>) -> Result<Edit<()>, EditError>;
    /// Runs `f` on the processor between batches, on the caller's thread, under the segment lock.
    pub fn with_processor<P: Processor, R>(&self, n: &NodeRef<P>, f: impl FnOnce(&mut P) -> R)
        -> Result<R, EditError>;
    /// For configuration and plugins: TypeIds are checked against the edge before anything is touched.
    pub fn insert_dyn(&self, at: EdgeId, p: DynProcessor) -> Result<Edit<NodeId>, EditError>;
    pub fn stop(&self, how: Stop) -> Edit<()>;
    pub fn describe(&self) -> Topology;
}
pub enum Removal { Drain, Discard }
pub enum Stop { Drain, Abort(Reason) }
pub struct DynProcessor { /* boxed processor + TypeId and type_name of In and Out */ }
impl DynProcessor { pub fn new<P: Processor>(p: P) -> Self; }

/// Completes once the edit has been applied. Validation errors are returned immediately (outer Result).
#[must_use]
pub struct Edit<R> { /* oneshot */ }
impl<R> Edit<R> {
    pub fn wait(self) -> Result<Applied<R>, EditError>;
    pub fn wait_timeout(self, d: Duration) -> Result<Applied<R>, EditError>;
}
impl<R: Send + 'static> IntoFuture for Edit<R> {
    type Output = Result<Applied<R>, EditError>;
    type IntoFuture = EditFuture<R>;
}
pub struct Applied<R> { pub value: R, pub switch_seq: u64, pub latency: Duration }

#[derive(Debug)]
pub enum EditError {
    TypeMismatch { expected: &'static str, found: &'static str },
    Unsupported(&'static str),
    NoSpareSlot { queue: String },
    Gone,     // the node or edge no longer exists
    Closed,   // the stream has already ended
    Timeout,
}
```

### 4.6 Pools and payload

```rust
// ===================== src/flow/pool.rs =====================
/// A fixed-capacity byte block (4/8/16/64 KiB). When it comes from a pool, Drop returns the memory to
/// that pool (one credit), so a buffer can never return while any reader or a device still holds it.
pub struct Buf { /* ptr, len, cap, dma: Option<u64>, home: Option<Arc<PoolShared>> */ }
impl Buf {
    pub fn heap(capacity: usize) -> Self;          // not pooled; 64-byte aligned
    pub fn capacity(&self) -> usize;
    pub fn set_len(&mut self, n: usize);           // panics if n > capacity
    pub fn spare_mut(&mut self) -> &mut [u8];
    pub fn dma_addr(&self) -> Option<u64>;
    pub fn as_words(&self) -> &[u64];              // requires len % 8 == 0; pool memory is 4 KiB aligned
    pub fn as_words_mut(&mut self) -> &mut [u64];
}
impl std::ops::Deref for Buf { type Target = [u8]; /* .. */ }
impl std::ops::DerefMut for Buf { /* .. */ }
impl Clone for Buf { /* heap copy, used by into_writable when a block is shared */ }
impl Drop for Buf { /* pooled memory returns to its pool, waking one waiter if any */ }
impl ByteLen for Buf { /* len */ }

#[derive(Clone)]
pub struct BlockPool { /* Arc<PoolShared> */ }
impl BlockPool {
    pub fn new(count: usize, block_bytes: usize) -> Self;                          // host memory
    pub fn with_alloc(count: usize, block_bytes: usize, a: impl BlockAlloc) -> Self;
    pub fn try_alloc(&self) -> Option<WritableBlock<Buf>>;
    pub fn alloc_blocking(&self, wait: WaitStrategy) -> WritableBlock<Buf>;
    pub fn poll_alloc(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<Buf>>;
    pub async fn alloc_async(&self) -> WritableBlock<Buf>;
    pub fn available(&self) -> usize;
    pub fn capacity(&self) -> usize;
    pub fn block_bytes(&self) -> usize;
}
/// Memory provider for a pool: heap, hugepages, pinned or DMA memory.
/// Unsafe to implement: `alloc` must return `bytes` of valid memory that stays valid until `free`.
pub unsafe trait BlockAlloc: Send + Sync + 'static {
    fn alloc(&self, bytes: usize) -> Option<RawMem>;
    unsafe fn free(&self, mem: RawMem, bytes: usize);
    fn kind(&self) -> MemKind;
}
pub struct RawMem { pub ptr: std::ptr::NonNull<u8>, pub dma_addr: Option<u64> }
pub enum MemKind { Host, HostDma }
// Device-only (unmappable) memory is a separate payload type without Deref, so no CPU stage can read it.
```

### 4.7 Devices

```rust
// ===================== src/flow/device.rs =====================
/// What an accelerator backend implements. The framework's DeviceStage owns the loop:
/// - it submits while input is available and poll_ready allows;
/// - it calls flush() once per batch;
/// - it forwards completions in order.
/// The device keeps every SharedBlock it was given until the job completes.
pub trait Device: Send + 'static {
    type In: Item;
    type Out: Item;
    /// Maximum jobs in flight (descriptor ring size). The driver never exceeds it.
    fn window(&self) -> usize;
    /// Ready when the next submit can proceed: a descriptor slot is free and an output credit is available.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Reason>>;
    fn submit(&mut self, input: SharedBlock<Self::In>) -> Result<(), Reason>;
    /// Doorbell for everything submitted since the last flush.
    fn flush(&mut self) {}
    /// Oldest completion, in submission order. The device's IRQ or eventfd thread wakes `cx`.
    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<Self::Out>, Reason>>;
    /// Abort path: returns only once the device no longer touches any buffer it was given.
    fn quiesce(&mut self);
    /// Executor for this device's pipe (for example its IRQ thread). None means the graph default.
    fn executor(&self) -> Option<ExecRef> { None }
}
// DeviceStage<D> (internal) implements the pipe head. Its try_run polls with Waker::noop(), and its
// poll_run registers the real Waker. Phase 2 adds an optional Transport<T> for device-to-device edges.
```

---

## 5. Combined example: `examples/flow_demo/` (all four requirements)

**Files:**
- `examples/flow_demo/main.rs`
- `examples/flow_demo/procs.rs`: `Stamp`, `Crc32`, `SeqCheck`, `Mark`, `RateMeter` (sync); `SlowNet`, `Compress` (async).
- `examples/flow_demo/sim_fpga.rs`: a `Device` plus a `BlockAlloc`, written only against the public API. This shows a backend can live outside the crate.

**Cargo entry:** `required-features = ["tokio"]`.

**Run:** `cargo run --release --features tokio --example flow_demo -- [--async-drive] [--blocks 200000] [--blocksize 16384]`

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let n = args.blocks;
    let tokio_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;

    // R4: three backends. Threads is the default; Tokio and a simulated FPGA plug in.
    let mut rt = Runtime::new();
    let io = rt.register("io", Tokio { handle: tokio_rt.handle().clone(), budget: 128, spin: Duration::from_micros(1) });
    let fpga = SimFpga::open(SimConfig { window: 8, latency: Duration::from_micros(5), gbps: 10.0,
                                         h2d_bufs: 64, d2h_bufs: 32, block: args.blocksize });

    // R3a: the DAG, built and type-checked before anything runs.
    let mut g = Graph::new();
    let sync_in = g.inlet_with_pool(fpga.h2d_pool());   // R1: driven by a std::thread
    let async_in = g.inlet_with_pool(fpga.h2d_pool());  // R1: driven by a tokio task
    let qa = g.queue(&sync_in, Queue::bytes(1 << 20));
    let qb = g.queue(&async_in, Queue::bytes(1 << 20));
    let merged = g.merge(&[&qa, &qb]);
    let stamp = g.add(Stamp::default());                // writes a global sequence number; owned delivery, no copy
    let crc = g.add(Crc32::default());
    g.connect(&merged, &stamp);
    g.connect(&stamp, &crc);                            // fused: no queue, no lock per stage
    let q = g.queue(&crc, Queue::bytes(4 << 20));       // R2: byte high-water mark
    let check = g.add(SeqCheck::default());
    let e_check = g.subscribe(&q, &check, TeePolicy::Lockstep);
    let net = g.add_async(SlowNet::new(Duration::from_micros(20)));  // R1: async processor (tokio timer)
    let e_net = g.subscribe(&q, &net, TeePolicy::Lockstep);          // R2: the slowest subscriber paces both producers
    g.place(&net, &io);
    let xor = g.add_device(fpga.xor_stage(0x5a));       // R4: device stage, at most 8 jobs in flight
    g.subscribe(&q, &xor, TeePolicy::Lockstep);
    let back = g.queue(&xor, Queue::blocks(64));
    let out = g.outlet(&back, TeePolicy::Lockstep);

    let running = g.start(&rt)?;
    let h = running.handle();

    // R1 + R2: a sync producer and an async producer. Both lend DMA buffers (BYOB), and both are
    // throttled by pool credits and by the 4 MiB queue.
    let mut tx = running.inlet(&sync_in);
    let producer = std::thread::spawn(move || {
        for i in 0..n {
            let mut b = tx.alloc_blocking();
            fill(&mut b, 0, i);
            if tx.push(b.freeze()).is_err() { return Err(FlowError::Closed); }
        }
        tx.close();
        Ok(())
    });
    let mut atx = running.inlet(&async_in);
    let async_producer = tokio_rt.spawn(async move {
        for i in 0..n {
            let mut b = atx.alloc_async().await;
            fill(&mut b, 1, i);
            if atx.send(b.freeze()).await.is_err() { return Err(FlowError::Closed); }
        }
        atx.close();
        Ok(())
    });

    // R3b: edit the running graph.
    std::thread::sleep(Duration::from_millis(10));
    let mark = h.insert(&e_check, Mark::default())?.wait()?;                // consumer-side splice
    let (mut f, entry) = Fragment::<Buf>::new();
    let meter = f.add(RateMeter::default());
    f.connect(&entry, &meter);
    let tap = h.attach(&q, f, TeePolicy::Lossy { capacity: 64 })?.wait()?;  // runtime tap that never stalls
    let zip = h.insert_async(&e_net, Compress::default(), Queue::blocks(64), &io)?.wait()?; // cursor handoff
    std::thread::sleep(Duration::from_millis(10));
    let mark_done = h.remove(&mark.value, Removal::Drain)?.wait()?;

    // R1: drain the device output from sync or from async code, and wait for the graph either way.
    let mut outlet = running.outlet(&out);
    let received = if args.async_drive {
        tokio_rt.block_on(async {
            let mut k = 0;
            while let Some(b) = outlet.next().await { verify_xor(&b, 0x5a); k += 1; }
            k
        })
    } else {
        let mut k = 0;
        while let Some(b) = outlet.recv() { verify_xor(&b, 0x5a); k += 1; }
        k
    };
    producer.join().unwrap()?;
    tokio_rt.block_on(async_producer)??;
    let mut report = if args.async_drive { tokio_rt.block_on(running.into_future())? } else { running.wait()? };

    // Each requirement leaves checkable evidence.
    let total = 2 * n;
    assert_eq!(received, total);                                              // nothing lost through the device
    assert_eq!(report.take(&check).unwrap().violations, 0);                   // no loss, dup or reorder across edits
    assert_eq!(mark_done.value.first_seq, Some(mark.switch_seq));             // X saw exactly the blocks >= switch_seq
    let t = report.edge(&tap.value);
    assert_eq!(t.delivered + t.dropped, total - tap.switch_seq);              // lossy tap accounting is exact
    assert!(report.queue(&q).peak_bytes <= (4 << 20) + 64 * args.blocksize);  // R2: memory bound held
    let s = fpga.stats();
    assert!(s.max_in_flight <= 8 && s.ownership_violations == 0);             // R4: credits and ownership held
    println!("mark at {}, tap at {}, compress at {}", mark.switch_seq, tap.switch_seq, zip.switch_seq);
    Ok(())
}
```

**Requirement coverage:**

| Requirement | Where in the example | Evidence |
|---|---|---|
| R1 sync/async | **Sync processors:** `Stamp`, `Crc32`, `SeqCheck`, `Mark`, `RateMeter`. **Async processors:** `SlowNet` (tokio timer), `Compress`. **Producers:** a std::thread using `push`/`alloc_blocking`, and a tokio task using `send`/`alloc_async`. **Output:** drained with `recv` or `next().await`. **Waiting for the graph:** `wait()` or `.await`, selected by `--async-drive` | Both drive modes pass identical assertions |
| R2 backpressure | 4 MiB byte high-water mark on `q`; `SlowNet` paces both producers; 64 H2D DMA credits; a device window of 8; a lossy tap that never stalls | `peak_bytes` within the bound; `max_in_flight` ≤ 8; tap delivered + dropped is exact |
| R3 DAG plus runtime insertion | Built up front: merge, fused chain, a queue with three kinds of subscriber, and a device. At runtime: a fused insert, attaching a lossy fragment, `insert_async` (handoff), and `remove(Drain)` | `SeqCheck` reports 0 violations; every `switch_seq` equals the first sequence number X saw |
| R4 backends | Threads (default); Tokio (registered); SimFpga (`Device` + `BlockAlloc`, written outside the crate) | XOR verified at the outlet; 0 ownership violations |

**Test mirror:** `tests/flow_requirements.rs` runs the same graph with 10k blocks and a zero-latency SimFpga, in both drive modes. It adds one focused test per edit kind, asserting G1–G6.

---

## 6. After the experiments: phase-2 order and gates

1. **Ring v3** in `src/flow/queue.rs`, with loom models for:
   - join vs overwrite;
   - release then acquire across threads;
   - a lost wakeup on the producer waker;
   - `take()` with a single subscriber while a join is in progress.
2. **Segments, pipes, `Threads`, `Inlet` and `Outlet`.**
   - **Parity gate:** a flow port of `throughput_monitor` (inlet → queue → 4 subscribers) must come within 3% of v0.2 on every `v3-baseline` row, interleaved.
   - A port of `chain_overhead` must match E2's `segment` number.
3. **The `Tokio` executor and `AsyncProcessor` heads**, with placement as E1, E2 and E3 decide.
4. **Edits:** first fused, head and tap; then handoff and its inverse. The E4 harness is retargeted at `src/flow` and must show 0 violations.
5. **Pools, `Device`, and the SimFpga example.** Miri on `Buf` and `BlockPool`.
6. **Lossy tee and the final form of byte accounting**, per E5.
7. **Delivery:** `examples/flow_demo` and `tests/flow_requirements.rs` pass, and `docs/ARCHITECTURE_EXPERIMENTS.md` is complete with measured numbers against the v0.2 baseline.

**Files read for this synthesis** (nothing was written):
- `src/{lib,datablock,datastream,ring}.rs`
- `examples/{throughput_monitor,chain_overhead}.rs`
- `examples/common/mod.rs`
- `bench/v3-baseline.txt`
- `scripts/bench.sh`
- `README.md`
- `Cargo.toml` and its uncommitted diff
- `tests/pipeline.rs`
