# Proposal C (performance first): Fused Segments

**Lens.** Every new feature (async, runtime edits, backends) must cost nothing per block on the hot path. They are added only at **segment boundaries**, or ride on synchronization the hot path already pays for.

**What I read (I ran nothing):**
- `src/ring.rs`, `src/datastream.rs`, `src/datablock.rs`, `README.md`, `bench/v3-baseline.txt`, `examples/chain_overhead.rs`, `tests/pipeline.rs`.
- The parking_lot 0.12.5 source: `RawMutex::lock` and `unlock` are each one `cmpxchg`.
- The atomic-waker 1.1.2 source: `register` skips the waker clone when `will_wake` holds.

Every number marked *est.* is an estimate. §6 lists the experiment that tests it.

---

## 0. Summary

**One model.** The graph is a DAG of typed nodes. At `start()`, the runtime partitions it into **segments**:
- A segment is a maximal subgraph of synchronous stages, fused into one call tree with HWM 0 (no queue).
- Exactly one **driver** runs a segment: a pinned thread, a tokio task, the user's thread calling `push`, or a device service loop.
- Segments are connected by **boundary edges**. A boundary edge is the existing Disruptor broadcast ring, upgraded to support wakers, or a backend-provided transport such as FPGA DMA queues.

**Key decisions:**
1. **One lock per segment per batch, not one per stage per block.** Today every stage pays a parking_lot lock and unlock: 2 locked `cmpxchg`, which I estimate is about 8 of the measured 12.5 ns per stage. A segment owns its stages outright (`Box<dyn Downstream>`, no `Arc<Mutex>`). The driver takes the segment lock once per batch, the same way `run_subscriber` already locks once per batch.
   - *Est.:* 12.5 → 3–4 ns per stage.
   - That same lock is the safe point for runtime edits, so edits cost **0 ns per block**.
2. **Segments never block inside the call chain.** A write to a boundary is `try_send`. If the edge is full, the block goes into a per-edge **spill slot**, and the *driver* waits before it feeds the next input. The driver waits by spinning and parking (threads), by `.await` (tokio), or on an interrupt (FPGA).
   - The same segment code therefore runs on every executor. Only drivers know how to wait.
   - Backpressure is applied at input-block granularity.
3. **Segments are poll-able state machines.** The `Drive` trait has `try_run` (never touches wakers) and `poll_run` (registers a waker).
   - The threads executor spins on `try_run` and only falls back to `poll_run` and `park` when idle. This keeps today's spin-then-park behaviour exactly.
   - The tokio executor is a single `poll_fn`.
   - A backend author implements a two-method `Executor` and, optionally, a typed `Transport<T>` and a custom `Drive`.
4. **Async processors are segment heads, by default.** They use return-position `impl Future + Send` in traits, which works on stable with no boxing per block.
   - The async processor plus the fused sync tail after it forms one task.
   - Fusing async stages inside a task over local, non-atomic edges is an *experiment* (E5), not a commitment.
5. **The block handle becomes pool-capable and allocation-free on freeze.**
   - Today `freeze()` calls `Arc::new`, and `into_writable` frees the Arc header. So a modifying stage costs one alloc plus one free per block.
   - A custom header-refcounted handle makes both conversions plain casts, and returns pooled blocks to their pool on the last drop.
   - Pools give credit-based backpressure. This one mechanism serves threads, tokio and FPGA DMA buffers, plus BYOB in the WHATWG sense: `Emitter::alloc()` lends the downstream edge's buffers.
6. **Runtime edits use WHATWG "switch destination" semantics on segment boundaries.**
   - Fused edges hold no in-flight blocks, so an edit is exact.
   - On ring edges, queued blocks stay in the ring and the subscriber cursor itself is handed over.
   - Every edit reports the sequence number where it took effect.

---

## 1. Core abstractions

### 1.1 Execution model

```
 caller thread (sync push)   |      Threads executor (pinned)       |  tokio
┌──────── segment S0 ────────┐ ring R1 (broadcast, bytes HWM)  ┌──── S1 ─────┐
│ Input → Gain → Scale ──┬───┼─▶[■■■■■■■□□□□]──┬──────────────▶│ Fft → Check │
│    (fused, HWM 0)      │   │                 ├──────────────▶ S2: async NetSink (tokio)
│                        └─ Stats (fused)      ├──lossy SPSC──▶ S3: Monitor
└────────────────────────────┘                 └──DMA edge────▶ S4: FirOnFpga (device Drive) ─▶ ...
```

**Where `start()` puts a boundary edge (anywhere else, stages fuse):**
- the edge is explicitly marked boundary (`EdgeSpec::boundary()` or `broadcast()`, which replace `ThreadedBuffer`);
- the downstream node is placed on a different backend or executor;
- the downstream node is async;
- the downstream node has fan-in from different segments;
- the edge is a lossy tap.

A graph with no boundaries spawns nothing and runs entirely on the pushing thread, as v0.2 does today.

### 1.2 Block payload

```rust
/// Immutable, shareable. One pointer; Deref<Target = T>; Clone = refcount increment.
pub struct SharedBlock<T> { hdr: NonNull<Header<T>> }
/// Uniquely owned; DerefMut. Same allocation as SharedBlock, so conversions are casts.
pub struct WritableBlock<T> { hdr: NonNull<Header<T>> }

#[repr(C)]
struct Header<T> {
    refs: AtomicUsize,
    home: Option<Arc<PoolShared<T>>>, // None: free on last drop. Some: return to pool.
    data: T,
}

impl<T> SharedBlock<T> {
    pub fn new(v: T) -> Self;                                          // 1 alloc (as today)
    pub fn try_into_writable(self) -> Result<WritableBlock<T>, Self>;  // refs==1: cast, no alloc
    pub fn into_writable(self) -> WritableBlock<T> where T: Clone;     // copies only if shared
    pub fn ptr_eq(&self, other: &Self) -> bool;
    pub fn pool(&self) -> Option<PoolId>;
}
impl<T> WritableBlock<T> {
    pub fn new(v: T) -> Self;
    pub fn freeze(self) -> SharedBlock<T>;   // cast (today: Arc::new = 1 alloc)
}

/// Fixed set of blocks; acquiring is the backpressure point (credits), like FutureSDR's
/// circuit buffers, io_uring provided buffers, and WHATWG autoAllocateChunkSize.
pub struct BlockPool<T> { shared: Arc<PoolShared<T>> }
impl<T: Send + Sync + 'static> BlockPool<T> {
    pub fn new(count: usize, init: impl FnMut() -> T) -> Self;           // heap memory
    pub fn with_alloc(count: usize, alloc: impl BlockAlloc<T>) -> Self;  // hugepage/pinned/DMA memory
    pub fn try_acquire(&self) -> Option<WritableBlock<T>>;
    pub fn acquire(&self, wait: WaitStrategy) -> WritableBlock<T>;        // sync
    pub fn poll_acquire(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<T>>;
    pub fn acquire_async(&self) -> impl Future<Output = WritableBlock<T>> + Send + '_;
}
pub trait BlockAlloc<T>: Send + Sync + 'static { fn alloc(&self) -> T; fn id(&self) -> MemKind; }

/// Byte payload for 4/8/16/64 KiB blocks; memory owned by the pool's allocator.
pub struct Buf { ptr: NonNull<u8>, cap: usize, len: usize }
impl Deref for Buf { type Target = [u8]; }        // &[..len]
impl Buf { pub fn spare_mut(&mut self) -> &mut [u8]; pub fn set_len(&mut self, n: usize); pub fn dma_addr(&self) -> Option<u64>; }
pub trait ByteLen { fn byte_len(&self) -> usize; }  // opt-in, for byte-based capacity
```

**Drop path:**
- `fetch_sub(1, Release)`. Only when the count reaches 0: an Acquire fence, then either dealloc or `pool.recycle(hdr)`.
- `recycle` is one lock-free push onto the free list, plus one Relaxed load of `waiters`. It calls `wake` only if someone is waiting.
- Cost per block is the same as `Arc` today. Pooled blocks never touch malloc.

**Unchanged:** the rules (shared and immutable, or unique and mutable) and the in-place, refcount-free reads by broadcast subscribers.

### 1.3 Processors

```rust
pub trait Processor: Send + 'static {                       // unchanged core of v0.2
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    fn process(&mut self, input: Input<'_, Self::In>, out: &mut Emitter<'_, Self::Out>);
    fn finish(&mut self, _out: &mut Emitter<'_, Self::Out>) {}
    /// Sticky stream facts (block size, rate, ...) replayed to a node inserted at runtime.
    fn on_attach(&mut self, _info: &StreamInfo) {}
}

/// Stable Rust: RPITIT with a Send bound in the trait (no RTN / nightly, unlike FutureSDR).
/// Implementors just write `async fn process(..)`. The driver loop is monomorphized per P and
/// boxed once at spawn, so there is no allocation per block.
pub trait AsyncProcessor: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    fn process<'a, 'b>(&'a mut self, input: Input<'a, Self::In>, out: &'a mut AsyncEmitter<'b, Self::Out>)
        -> impl Future<Output = Result<(), StageError>> + Send;
    fn finish<'a, 'b>(&'a mut self, _out: &'a mut AsyncEmitter<'b, Self::Out>)
        -> impl Future<Output = Result<(), StageError>> + Send { async { Ok(()) } }
}

/// Graph-owned pull sources (WHATWG underlying source). `pull` is only called while every lossless
/// downstream boundary has room (desired_size > 0), so backpressure reaches the origin without a
/// blocked thread. HWM 0 means pull on demand.
pub trait Source: Send + 'static {
    type Out: Send + Sync + 'static;
    fn pull(&mut self, out: &mut Emitter<'_, Self::Out>) -> Pull;   // Pull::{Emitted, Idle, Done}
}
pub trait AsyncSource: Send + 'static {
    type Out: Send + Sync + 'static;
    fn pull<'a, 'b>(&'a mut self, out: &'a mut AsyncEmitter<'b, Self::Out>)
        -> impl Future<Output = Result<Pull, StageError>> + Send;
}

pub struct Input<'a, T>(/* Owned(SharedBlock<T>) | Borrowed(&'a SharedBlock<T>) — as today */);

pub struct Emitter<'a, T> { outs: &'a mut [Box<dyn Downstream<T>>], seg: &'a SegFlags, lend: Option<&'a BlockPool<T>> }
impl<T> Emitter<'_, T> {
    pub fn emit(&mut self, v: T);
    pub fn emit_writable(&mut self, b: WritableBlock<T>);
    pub fn emit_shared(&mut self, b: SharedBlock<T>);
    pub fn forward(&mut self, input: Input<'_, T>);   // no refcount traffic, as today
    /// BYOB: an empty block from the pool of the boundary this output feeds (DMA memory for a
    /// device edge), else the segment default pool. None = pool exhausted (credit backpressure).
    pub fn alloc(&mut self) -> Option<WritableBlock<T>>;
    pub fn desired_size(&self) -> isize;              // min over lossless boundary outputs (advisory)
    pub fn is_connected(&self) -> bool;
}

pub struct AsyncEmitter<'a, T> { em: Emitter<'a, T>, waits: &'a mut BoundaryWaits }
impl<T> AsyncEmitter<'_, T> {
    pub fn emit_shared(&mut self, b: SharedBlock<T>);                         // never waits; may spill
    pub async fn send(&mut self, b: SharedBlock<T>) -> Result<(), Closed>;   // waits for room, then emits
    pub async fn ready(&mut self) -> Result<(), Closed>;                     // WHATWG writer.ready
    pub async fn alloc(&mut self) -> WritableBlock<T>;                       // waits for a pool credit
}
```

**An async head reads in place.** The driver loop is:

```rust
while let Some(i) = rx.next_borrowed().await {
    p.process(i, &mut out).await?;
    rx.advance();
}
```

The `Input` borrows the ring slot across the awaits. The cursor is not advanced until `process` completes, so a broadcast subscriber that runs async code still touches no refcount unless it calls `into_shared()`.

### 1.4 Edges

```rust
pub enum Capacity { Blocks(usize), Bytes(usize) }         // Bytes needs T: ByteLen (captured as fn ptr)
pub enum TeePolicy { Lossless, Lossy { blocks: usize } }   // Lossless = slowest gates (default)
pub enum SpliceAt { Producer, Consumer }

#[derive(Clone)]
pub struct EdgeSpec {
    pub capacity: Capacity,          // default Bytes(8 MiB) capped by max_blocks
    pub max_blocks: usize,           // ring slots, default 1024 (power of two)
    pub max_subscribers: usize,      // preallocated cursor slots for runtime attach, default 8
    pub policy: TeePolicy,
    pub wake_bytes: usize,           // wake a sleeping consumer once this much is pending (default 256 KiB)
    pub low_water: f32,              // wake a waiting producer once this fraction is free (default 0.25)
}
impl EdgeSpec { pub fn boundary() -> Self; pub fn broadcast() -> Self; pub fn tap() -> Self; /* builders */ }

/// Transport halves, implemented by the ring (all T) and by device backends (their T).
pub trait EdgeTx<T>: Send {
    fn try_send(&mut self, b: SharedBlock<T>) -> Result<(), SendError<T>>;  // Full(b) | Closed(b, Cancel)
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Closed>>;  // edge-triggered, hysteresis
    fn flush(&mut self);                     // publish batched writes + wake sleepers
    fn desired_size(&self) -> isize;
    fn pool(&self) -> Option<&BlockPool<T>> { None }    // lent upstream via Emitter::alloc
    fn close(&mut self, end: End);
}
pub trait EdgeRx<T>: Send {
    /// Visit up to `max` available blocks in place; never blocks.
    fn drain(&mut self, max: usize, f: &mut dyn FnMut(&SharedBlock<T>)) -> Drained; // Some(n)|Empty|Ended(End)
    fn take(&mut self) -> Option<SharedBlock<T>>;      // owned (device stages keep blocks across DMA)
    fn poll_available(&mut self, cx: &mut Context<'_>) -> Poll<()>;
    fn cancel(&mut self, why: Cancel);
}
pub struct EdgePair<T> { pub tx: Box<dyn EdgeTx<T>>, pub rx: Box<dyn EdgeRx<T>> }

pub enum End { Close, Abort(StageError) }                       // flows downstream (in-band Msg::End)
pub enum Cancel { Detached, AllConsumersGone, Error(StageError) } // flows upstream
pub type StageError = Arc<dyn std::error::Error + Send + Sync>;
```

**Ring item type.** Ring items stay `Msg<T> = Data(SharedBlock<T>) | End(End) | Control(EditToken)`. The in-band control variant costs a predicted branch per item.

### 1.5 Graph builder

```rust
pub trait Node { type In: Send + Sync + 'static; type Out: Send + Sync + 'static; }
pub struct Sync<P>(P); pub struct Async<P>(P); pub struct Custom<N>(N);   // Node impls by kind
#[derive(Copy, Clone)] pub struct NodeRef<K: Node> { id: NodeId, _k: PhantomData<fn() -> K> }
#[derive(Copy, Clone)] pub struct EdgeRef<T> { id: EdgeId, _t: PhantomData<fn() -> T> }
pub struct SourceRef<T>; pub struct SinkRef<T>;
pub trait Outlet { type Out: Send + Sync + 'static; fn node(&self) -> NodeId; }  // NodeRef, SourceRef
pub trait Inlet  { type In:  Send + Sync + 'static; fn node(&self) -> NodeId; }  // NodeRef, SinkRef

impl Graph {
    pub fn new() -> Self;
    pub fn add<P: Processor>(&mut self, p: P) -> NodeRef<Sync<P>>;
    pub fn add_async<P: AsyncProcessor>(&mut self, p: P) -> NodeRef<Async<P>>;
    pub fn add_source<S: Source>(&mut self, s: S) -> NodeRef<Sync<S>>;
    pub fn add_custom<N: CustomNode>(&mut self, n: N) -> NodeRef<Custom<N>>;
    pub fn source<T: Send + Sync + 'static>(&mut self) -> SourceRef<T>;          // user-driven input
    pub fn sink<T: Send + Sync + 'static>(&mut self, spec: EdgeSpec) -> SinkRef<T>; // user-read output
    /// Compile-time placement check: the backend must transport the node's types and host its kind.
    pub fn place<K: Node, B>(&mut self, n: &NodeRef<K>, b: &Arc<B>)
        where B: Backend + Transport<K::In> + Transport<K::Out> + Hosts<K>;
    pub fn connect<A: Outlet, B: Inlet<In = A::Out>>(&mut self, a: &A, b: &B) -> EdgeRef<A::Out>; // fuse if possible
    pub fn connect_with<A: Outlet, B: Inlet<In = A::Out>>(&mut self, a: &A, b: &B, s: EdgeSpec) -> EdgeRef<A::Out>;
    /// Validates (DAG/cycle check, every inlet connected, max_subscribers), partitions into
    /// segments, builds transports, spawns drivers.
    pub fn start(self, rt: &Runtime) -> Result<RunningGraph, BuildError>;
}
```

**Typing.** Type mismatches are compile errors, as `a.connect(&b)` is today. Each edge also records `TypeId` and `type_name` for the dynamic edit APIs. The builder is the same type used to build *subgraphs* that are attached at runtime (§2, R3).

### 1.6 Runtime, executors, backends

```rust
pub enum Step { Progress(usize), Idle, Done(Result<(), StageError>) }

/// A segment (or device stage) as a poll-able state machine. Built by the framework for normal
/// segments; implemented by hand only for custom device nodes.
pub trait Drive: Send + 'static {
    /// Non-blocking progress over at most `budget` input blocks. Never registers wakers.
    fn try_run(&mut self, budget: usize) -> Step;
    /// Same, but before returning Pending registers cx's waker on what it waits for
    /// (an empty input, a spilled output, an empty pool, a device completion).
    fn poll_run(&mut self, cx: &mut Context<'_>, budget: usize) -> Poll<Result<(), StageError>>;
}
pub struct SegmentTask(Box<dyn Drive>);

pub trait Executor: Send + Sync + 'static {
    fn spawn(&self, task: SegmentTask, hints: &PlacementHints) -> TaskHandle;  // TaskHandle: join/abort
}
pub trait Backend: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn executor(&self) -> Arc<dyn Executor>;
}
/// Typed transport capability. The ring gives a blanket impl for CPU backends; a device backend
/// implements it only for its payload type (e.g. Buf), so placement errors are compile errors.
pub trait Transport<T>: Backend { fn edge(&self, spec: &EdgeSpec) -> Result<EdgePair<T>, BuildError>; }
pub trait Hosts<K: Node>: Backend {}   // Threads/Tokio: all Sync/Async nodes; Fpga: its Custom nodes only

pub trait CustomNode: Send + 'static {
    type In: Send + Sync + 'static; type Out: Send + Sync + 'static;
    fn into_task(self: Box<Self>, rx: Box<dyn EdgeRx<Self::In>>, tx: Box<dyn EdgeTx<Self::Out>>) -> SegmentTask;
}

pub struct Runtime { /* registered backends; the default for sync compute is Threads */ }
impl Runtime { pub fn new() -> Self; pub fn with<B: Backend>(self, b: &Arc<B>) -> Self; }
```

### 1.7 The running graph and the control handle

```rust
impl RunningGraph {
    pub fn input<T>(&self, s: &SourceRef<T>) -> InputHandle<T>;    // Clone + Send + Sync
    pub fn output<T>(&self, s: &SinkRef<T>) -> OutputHandle<T>;
    pub fn handle(&self) -> GraphHandle;
    pub fn wait(self) -> Result<Report, StageError>;                // sync
    pub fn wait_async(self) -> impl Future<Output = Result<Report, StageError>> + Send;
}
impl<T> InputHandle<T> {                    // drives the source segment on the caller's thread/task
    pub fn push(&self, b: SharedBlock<T>) -> Result<(), Closed>;               // blocks under backpressure
    pub fn try_push(&self, b: SharedBlock<T>) -> Result<(), SendError<T>>;
    pub fn push_batch(&self, it: impl IntoIterator<Item = SharedBlock<T>>) -> Result<(), Closed>; // 1 lock
    pub async fn push_async(&self, b: SharedBlock<T>) -> Result<(), Closed>;
    pub fn alloc(&self) -> Option<WritableBlock<T>>;                            // BYOB from first boundary
    pub fn close(&self, end: End);
}   // + impl futures::Sink<SharedBlock<T>>
impl<T> OutputHandle<T> { pub fn recv(&mut self) -> Option<SharedBlock<T>>; }   // + impl futures::Stream

#[derive(Clone)] pub struct GraphHandle(Arc<Control>);
impl GraphHandle {
    /// Splice X: T -> T into a running edge. Compile-time typed.
    pub fn insert<T, P>(&self, at: &EdgeRef<T>, p: P, how: SpliceAt, place: Placement)
        -> Result<Edit<NodeRef<Sync<P>>>, EditError> where P: Processor<In = T, Out = T>;
    pub fn insert_async<T, P>(&self, at: &EdgeRef<T>, p: P, how: SpliceAt, place: Placement)
        -> Result<Edit<NodeRef<Async<P>>>, EditError> where P: AsyncProcessor<In = T, Out = T>;
    /// Add a branch (tap) at an outlet; a sub-Graph can be attached whole.
    pub fn attach<A: Outlet>(&self, from: &A, sub: SubGraph<A::Out>, spec: EdgeSpec) -> Result<Edit<SubGraphRefs>, EditError>;
    pub fn detach<T>(&self, e: &EdgeRef<T>, end: End) -> Result<Edit<()>, EditError>;
    pub fn remove<K: Node<In = T, Out = T>, T>(&self, n: &NodeRef<K>, end: End) -> Result<Edit<EdgeRef<T>>, EditError>;
    pub fn replace<K: Node, Q>(&self, old: &NodeRef<K>, new: Q, end: End) -> Result<Edit<NodeRef<Sync<Q>>>, EditError>
        where Q: Processor<In = K::In, Out = K::Out>;
    /// Dynamic (by id/name) variant: TypeId-checked against the edge.
    pub fn insert_dyn(&self, at: EdgeId, p: Box<dyn DynProcessor>, how: SpliceAt, place: Placement) -> Result<Edit<NodeId>, EditError>;
    pub fn with_processor<P: Processor, R>(&self, n: &NodeRef<Sync<P>>, f: impl FnOnce(&mut P) -> R) -> R;
    pub fn describe(&self) -> Topology;
}
/// Resolves when the edit has been applied; `applied_at` is the cut sequence number.
pub struct Edit<R> { /* impl Future<Output = Result<Applied<R>, EditError>>; fn wait(self) */ }
pub struct Applied<R> { pub value: R, pub applied_at: u64 }
pub enum EditError { TypeMismatch { expected: &'static str, found: &'static str }, Cycle, Unsupported(&'static str), Gone, Closed }
```

**Segment internals.** Edits are closures built where the types are known: `Box<dyn FnOnce(&mut Segment) -> Result<()> + Send>`. Applying one downcasts an output list with `Any`, so it is checked and safe. `Segment { stages: owned tree, heads, ctl_pending: AtomicBool, inbox }` lives in `Arc<Mutex<Segment>>`. A stage with fan-in *inside* one segment keeps a per-node `Arc<Mutex>`; this is rare, and only that node pays.

---

## 2. How each requirement is met

### R1. Sync and async

**Processors:**
- `Processor`: sync, unchanged from v0.2.
- `AsyncProcessor` and `AsyncSource`: stable RPITIT with `+ Send` in the trait. Users write `async fn`.
- The driver for an async head is an `async` loop monomorphized per `P`, boxed once at spawn. There is no allocation per block.

**Where they run:** any processor can run on any executor, because every segment is a `Drive`.
- An async processor on the threads executor is polled with a waker that unparks the thread (the pollster pattern).
- A sync segment on tokio runs inline on a worker, with a budget per poll and a cooperative yield.
- Processors that block (file I/O, a driver that blocks) are marked `.blocking()` and placed on Threads.

**Driving from sync code:**
- `InputHandle::push`, `push_batch` and `try_push`; `OutputHandle::recv`; `RunningGraph::wait`.
- `push()` blocks *without* holding the segment lock (§3), so edits and `with_processor` still work during a stall.
- In debug builds, `push()` asserts it is not called inside a tokio context. It points to `push_async`, like tokio's `blocking_send`.

**Driving from async code:**
- `push_async` / `Sink` (`poll_ready` + `start_send` is WHATWG's `writer.ready` + `write()`).
- `OutputHandle` implements `Stream`.
- `wait_async`. Edits return `Edit`, which is also a `Future`.

**Placement:** a mixed graph puts compute segments on Threads (the default) and I/O nodes `.on(&tokio)`. Rings connect them, because rings are waker-based on both sides.

### R2. Backpressure

Summary (details in §3):
- Inside a segment: synchronous, HWM 0, so there is no queue.
- At boundaries: a bounded ring, capacity in bytes or blocks, the slowest lossless subscriber gates.
- Pools: credits.
- Pull sources: called only when there is room.
- Async waiting is edge-triggered with hysteresis.
- The spill slot moves every wait out of the call chain and into the driver.

### R3. A DAG at construction plus runtime insertion

At construction:
- typed `Graph` builder with `connect`;
- validation at `start()`: cycle DFS, inlets connected, placement bounds checked at compile time;
- partitioning into segments.

At runtime: `GraphHandle` edits. The rest of this section is the exact contract.

**Where edits apply.** Edits happen only at block boundaries of the affected segment's driver. There are two mechanisms, and neither adds per-block work:

1. **Fused edges (inside a segment).** The editor sets `ctl_pending`. The driver checks it once per batch with one Relaxed load, then releases the lock with `unlock_fair`, handing it off directly. The editor runs the edit closure under the segment lock.
   - If the segment is idle, the editor takes the lock immediately.
   - The driver never holds the lock while waiting (spill and wait happen outside), so edits proceed during backpressure stalls.
   - Thread spawns and allocation happen *before* taking the lock. The critical section is pointer swaps only (*est.* < 5 µs).
2. **Ring edges (between segments).** Three cases:
   - *Consumer-side splice:* X is fused into the consumer segment's head, under that segment's lock.
   - *Producer-side splice:* X is fused before the ring writer, under the producer segment's lock.
   - *Attach:* a new subscriber joins at the head by claiming a `GONE` cursor slot.
     - The current `min_cursor()` scan already skips `GONE` slots.
     - Join protocol: load `published` → P. Store cursor = P (SeqCst). Load `published` again → P2. Start reading at P2.
     - The producer's min scan needs SeqCst loads. On x86 these are plain `mov`s, so they cost nothing.
     - Needs a loom model. The fallback is a join applied by the producer: it assigns the cursor at its next scan.

**What each edit does to in-flight blocks:**

| Edit | Cut point (`applied_at`) | In-flight blocks |
|---|---|---|
| insert/remove on a fused edge | segment input index n | none exist: HWM 0, a fused edge holds no block between batches |
| consumer-side splice on ring | consumer cursor n | blocks queued in the ring (≥ n) go through X |
| producer-side splice on ring | producer sequence n | queued blocks (< n) bypass X; they were emitted before the edit |
| insert X on another backend into a ring edge | consumer cursor n | the `Subscriber` object (cursor at n) is *moved* to X's new segment; the old consumer now reads X's output ring. No copy hop is added for A→X, and nothing is lost or replayed |
| insert X on another backend into a fused edge A→B | segment input index n | A's output becomes ring R1 → X's segment → ring R2. B's fused subtree is *moved* to a new segment reading R2. B finished every block < n synchronously before the cut |
| attach / tap | ring `published` at join | the new branch sees exactly blocks ≥ n |
| detach / remove / replace | n | a spilled block moves with its edge writer. A removed or replaced node's internal state (FIR history, partial frames) is flushed by `finish()` (`End::Close`, so its outputs precede the replacement's) or dropped (`End::Abort`) |

**Guarantees, each testable in E6:**
- **G1. No loss and no duplication.** Every block A emits reaches B exactly once (through X when spliced). The only exceptions are a `detach`/`remove` with `End::Abort`, or a lossy tap.
- **G2. Order.** B receives A's blocks in order. X's outputs for blocks ≥ n come after every old-path block < n.
- **G3. Atomicity within a segment.** All edges of a segment cut at the same input index.
- **G4. Reported.** `Applied::applied_at` gives the cut sequence number.
- **G5. Liveness.**
  - Within one driver batch for an active sync segment (≤ 64 blocks, about 10 µs at 4 KiB); immediately for an idle one.
  - For an async stage, once its current `process` future completes. FutureSDR has the same limitation (#200). Processors can `select!` on `ctx.edit_requested()` for long awaits.
- **G6. Type safety.**
  - Typed handles: compile time (`P: Processor<In = T, Out = T>` on an `EdgeRef<T>`; `replace` needs equal In and Out).
  - `insert_dyn`: `TypeId` check against the edge, else `EditError::TypeMismatch`.
  - `attach` with a sub-graph: reachability check, else `EditError::Cycle`.
  - Placement bounds: compile time on typed paths, `Unsupported` on dyn paths.
- **G7. Sticky information.**
  - A newly inserted node gets `on_attach(&StreamInfo)` before its first block, as GStreamer replays sticky events.
  - Upstream counts for finish and fan-in are updated inside the edit.

**Not supported in v1:**
- Edits *inside* a device subgraph (a bitstream is fixed; a backend may expose its own hooks).
- Changing a node's In/Out types.
- Splicing a non-identity-typed X (T→U) into a T edge. Use `replace` on the downstream node instead.

**Where `SpliceAt` matters.** With fan-out, `insert_after(node)` means a producer-side splice and affects every branch. Inserting on a specific branch `EdgeRef` means a consumer-side splice and affects only that branch.

### R4. Extensible backends

There are three orthogonal axes, as in FutureSDR:
- **logic:** `Processor`, `AsyncProcessor`, `Source`, `CustomNode`;
- **execution:** `Executor` runs `Drive`s;
- **transport:** `Transport<T>` yields `EdgeTx`/`EdgeRx`, plus a `BlockPool` allocator.

Unlike FutureSDR, transports are typed, so placement errors are compile errors. The pool and BYOB handoff is standardized: an upstream CPU stage writes straight into device memory via `Emitter::alloc()`. Details in §4.

---

## 3. Backpressure semantics

**Count versus bytes:**
- Boundaries default to `Capacity::Bytes(8 MiB)`, capped by `max_blocks = 1024` slots.
- Byte accounting is local to the producer and uses no atomics. The producer adds `byte_len` on push and subtracts it in `reclaim()`, which already visits and drops every consumed slot.
- The check is one compare per push. For `Blocks` capacity it compiles away.
- Effect: 4 KiB is slot-bound (as today); 64 KiB is limited to 128 blocks (8 MiB). The memory bound is then uniform, and the wake batch can be expressed in bytes (`wake_bytes`, default 256 KiB). That is 64 blocks at 4 KiB, and 4 at 64 KiB, about 10 µs of data either way.

**Fused edges:** HWM 0. Fan-out inside a segment is lockstep: block n visits every branch before block n+1 enters any branch. Nothing is buffered.

**The spill rule:**
- A boundary write is `if spill.is_empty() && ring.try_send(b) {} else { spill.push(b); seg.spilled = true }`. The fast path is one predicted branch, the same branch as today's `seq >= min_cursor + cap` check.
- After each input block, the driver checks `seg.spilled` (one bool) and waits before taking more input.
- Over-admission is bounded by the outputs one input produces across all boundary outputs. WHATWG has the same advisory semantics, but here the framework enforces the wait.
- A stage that emits many blocks per input should use `AsyncEmitter::send().await` (async), or simply emit and let the threads driver block in the spill path.

**Who waits, and how:**

| Waiter | Output full | Input empty |
|---|---|---|
| Threads driver | `try_run` → Idle; Backoff spin; then `poll_run` registers the waker; `park_timeout` | same; consumer woken when ≥ `wake_bytes` pending, or on flush/close |
| Tokio driver | `poll_ready` Pending; producer waker woken when ≥ `low_water` of the ring is free (hysteresis, no ping-pong on one slot) | `poll_available` Pending; same `wake_bytes` batching |
| User `push` (sync) | releases the segment lock, waits on edge readiness (WaitStrategy), relocks, flushes spill | n/a |
| User `push_async` / `Sink` | `.await` on `poll_ready` | n/a |
| Pool `alloc` | `try_acquire` None → `acquire` (sync) / `acquire_async` (async); recycle wakes only if `waiters > 0` | n/a |
| Pull `Source` | not called while `desired_size ≤ 0` | n/a |

**Waking the producer.** Consumers check one Relaxed `producer_waiting` flag when they publish their cursor (every 16 items, as today). They wake the producer only once their cursor passes `wake_at`, which the producer sets. A spurious wake makes the producer rescan and sleep again.

**Fan-out with a slow branch (tee):**
- **Lossless (default):** the slowest subscriber gates the producer. Memory stays bounded and nothing is lost. This is a deliberate rejection of WHATWG `tee()`, which follows the faster branch and buffers the slower one without limit.
- **Lossy:** for monitors and probes.
  - The producer feeds a separate bounded SPSC with `try_push`. A full queue drops the newest block and increments a counter.
  - The tap processor gets `on_gap(dropped)` in-band.
  - The main path pays one refcount increment plus one slot write per tap per block. Nothing in this path can stall the producer.
  - A lossy cursor on the main ring is not possible without seqlock reads, which are unsound for non-`Copy` `T`.
- **Detach:**
  - One subscriber leaving sets its cursor to `GONE`.
  - Only when the *last* consumer of a node is gone, and the node has no other outputs (`prevent_cancel` is false), does `Cancel::AllConsumersGone` flow upstream: `push` returns `Err(Closed)`.
  - FutureSDR's rule, where one finished reader kills the writer, is avoided.
- **End signals:** `End::Close` drains: queued blocks are delivered and `finish` runs in topological order. `End::Abort` drops queued blocks; an out-of-band flag tells consumers to stop.

---

## 4. Backends: what plugs in, and how

### Threads (the default compute backend)

```rust
pub struct Threads { cores: Vec<CoreId>, timeout: Duration, next: AtomicUsize }
impl Executor for Threads {
    fn spawn(&self, mut t: SegmentTask, h: &PlacementHints) -> TaskHandle {
        let core = h.core.unwrap_or_else(|| self.next_core());
        TaskHandle::thread(spawn_pinned(core, move || {
            let waker = thread_unpark_waker();            // Arc<Thread> as Wake
            let mut cx = Context::from_waker(&waker);
            let backoff = Backoff::new();
            loop {
                match t.0.try_run(64) {                   // no waker traffic while busy or spinning
                    Step::Progress(_) => backoff.reset(),
                    Step::Done(r) => return r,
                    Step::Idle if !backoff.is_completed() => backoff.snooze(),
                    Step::Idle => match t.0.poll_run(&mut cx, 64) {
                        Poll::Ready(r) => return r,
                        Poll::Pending => thread::park_timeout(self.timeout),
                    },
                }
            }
        }))
    }
}
impl Backend for Threads { /* executor() */ }
impl<T: Send + Sync + 'static> Transport<T> for Threads { fn edge(&self, s: &EdgeSpec) -> Result<EdgePair<T>, BuildError> { ring::edge(s) } }
impl<P: Processor> Hosts<Sync<P>> for Threads {}  impl<P: AsyncProcessor> Hosts<Async<P>> for Threads {}
```

This keeps today's spin-then-park behaviour exactly. The only change is that the ring cursor stores an `AtomicWaker` instead of a `Thread`, and touches it only on the sleep path.

### Tokio

```rust
pub struct Tokio { handle: tokio::runtime::Handle, budget: usize }
impl Executor for Tokio {
    fn spawn(&self, mut t: SegmentTask, _: &PlacementHints) -> TaskHandle {
        let budget = self.budget;                         // e.g. 128 blocks, then self-wake + Pending (coop)
        TaskHandle::tokio(self.handle.spawn(std::future::poll_fn(move |cx| t.0.poll_run(cx, budget))))
    }
}
```

**Design points:**
- The core crate depends only on `core::task` and `atomic-waker`. Tokio sits behind a feature flag, and smol or embassy-style executors are equally trivial to add.
- `poll_run` registers wakers only when it is about to return Pending. Registration skips the clone when `will_wake` holds.

### FPGA (DMA buffers, ownership passing, finite pool)

The backend owns three things for its subgraph:
- the memory (`BlockAlloc` over udmabuf or XDMA coherent memory);
- the transport (`Transport<Buf>`, whose writer *requires* blocks from its pool, so the BYOB lend makes it zero-copy);
- placement (one pinned service thread polling completion queues and eventfds).

```rust
pub struct Fpga { dev: Arc<Xdma>, h2d: BlockPool<Buf>, d2h: BlockPool<Buf>, exec: Arc<Threads> /* 1 pinned core */ }
impl Backend for Fpga { fn executor(&self) -> Arc<dyn Executor> { self.exec.clone() } }
impl Transport<Buf> for Fpga {
    fn edge(&self, s: &EdgeSpec) -> Result<EdgePair<Buf>, BuildError> {
        let EdgePair { tx, rx } = ring::edge::<Buf>(s)?;
        // Upstream Emitter::alloc() now lends DMA buffers; a foreign (heap) block is copied in and counted.
        Ok(EdgePair { tx: Box::new(PoolBound::new(tx, self.h2d.clone())), rx })
    }
}
impl Hosts<Custom<FirOnFpga>> for Fpga {}   // user Processors cannot be placed here: compile error

/// The device stage: N descriptors in flight, ownership passed to the device and back.
pub struct FirOnFpga { q: DmaQueue, inflight: VecDeque<(SharedBlock<Buf>, WritableBlock<Buf>)>,
                       out_pool: BlockPool<Buf>, rx: Box<dyn EdgeRx<Buf>>, tx: Box<dyn EdgeTx<Buf>>, stash: Option<SharedBlock<Buf>> }
impl Drive for FirOnFpga {
    fn try_run(&mut self, budget: usize) -> Step {
        let mut n = 0;
        // 1. Completions, in order: the device has finished with both buffers.
        while self.stash.is_none() && self.q.try_complete() {
            let (input, output) = self.inflight.pop_front().unwrap();
            drop(input);                                     // H2D credit returns to its pool; upstream can alloc again
            if let Err(SendError::Full(b)) = self.tx.try_send(output.freeze()) { self.stash = Some(b) }
            n += 1;
        }
        // 2. Submissions while descriptors and D2H credits last (credit-based backpressure both ways).
        while n < budget && self.q.has_room() {
            let Some(out) = self.out_pool.try_acquire() else { break };
            let Some(inp) = self.rx.take() else { break };   // owned: the device holds it across DMA
            self.q.submit(inp.dma_addr().unwrap(), inp.len(), out.dma_addr().unwrap());
            self.inflight.push_back((inp, out)); n += 1;
        }
        self.q.doorbell();                                   // one MMIO write per batch, not per block
        if n > 0 { Step::Progress(n) } else { Step::Idle }
    }
    fn poll_run(&mut self, cx: &mut Context<'_>, budget: usize) -> Poll<Result<(), StageError>> {
        // Register cx on: completion eventfd (interrupt), rx.poll_available, out_pool.poll_acquire, tx.poll_ready.
        /* ... */
    }
}
```

**What a backend author implements:**
1. `Executor` (or reuse `Threads`/`Tokio`).
2. Optionally `BlockAlloc<T>` for special memory.
3. Optionally `Transport<T>` for the payload types it carries.
4. Optionally `CustomNode` and `Drive` for device stages.
5. `Hosts<K>` marker impls.

They never touch processor logic, the graph, or the edit machinery. Edits around a device node (splice before or after, attach a tap to its output) work, because they happen on CPU segment boundaries.

**Testing without hardware:** `SimFpga` uses the same code with a worker thread that memcpy-transforms buffers, with configurable latency, descriptor count and pool size. The example and the experiments use it.

---

## 5. Hot-path cost per block per hop

Measured anchors from v3-baseline:
- fused stage: 12.5 ns;
- transport limit: 18.2 M blocks/s with 1 consumer (55 ns/block), 13.2 M with 4 (76 ns), 10.7 M with 8 (93 ns);
- 4 KiB×4 with real reads: 23.15 GB/s = 177 ns/block, with transport overlapped.

Budget: about 160 ns of memory time per 4 KiB block, so framework overhead should stay ≤ ~50–100 ns in total; about 2.6 µs per 64 KiB block.

| Edge / feature | Today | Proposed (*est.*) | Reasoning |
|---|---|---|---|
| Fused sync→sync | 12.5 ns/stage | **3–4 ns/stage** | Removes the per-stage lock (2 `lock cmpxchg` ≈ 8 ns); leaves a dyn call + emitter split (E1) |
| Segment entry, user `push` | per-stage locks | ~8 ns per push (1 lock); `push_batch` ~0.2 ns/block | One segment lock instead of N stage locks |
| Driver batch overhead | 1 lock/batch (subscriber) | same + 1 Relaxed `ctl_pending` load | ≤ 0.2 ns/block at batch 64 |
| Modifying stage (`into_writable` → `emit_writable`) | + Arc free + Arc alloc ≈ 15–25 ns | **~0 extra** (casts) | Header handle (E2) |
| Ring boundary, threads, publish per push | 55 / 76 / 93 ns throughput limit | same ±3% | Waker fields touched only on sleep (E3) |
| Ring boundary, **publish per driver batch** | n/a | **35–45 ns** (1 consumer) | Today every push does a SeqCst store (`xchg`, a full barrier) that waits on the RFO of the slot write. One `xchg` per ≤ 64 blocks lets the store buffer pipeline RFOs (E3) |
| Byte accounting | n/a | ~0.5 ns | Producer-local add/sub; subtraction inside `reclaim()` |
| Ring → tokio consumer | n/a | ring cost + 0–20 ns amortized | Consumer-bound: ring mostly full, ~no wakes. Producer-bound: 1 wake (1–5 µs) per `wake_bytes` = 64 blocks at 4 KiB (E4) |
| Async head stage (own segment) | n/a | 1 ring hop (~40–70 ns) + ~3 ns poll of a ready future | Monomorphized loop, borrowed `Input`, no alloc |
| Async stage fused in-task (local edge, E5) | n/a | 5–10 ns | Non-atomic queue push/pop + amortized sub-future poll |
| Async via boxed future per block (rejected) | n/a | 25–40 ns + 1 alloc | Measured only as a reference in E5 |
| Lossy tap | n/a | +10–15 ns/tap on the producer | Refcount increment + SPSC slot write; never blocks |
| Pool acquire + recycle | malloc/free | ~5–10 ns | Free-list pop on acquire; push on last drop; wake only if waiting |
| Device edge (CPU side) | n/a | ~20 ns + doorbell/16 + completion poll | Doorbell (~0.3–0.5 µs uncached MMIO) batched ≥ 16 descriptors |
| Runtime edits when none happen | n/a | **0** | Rides the batch lock; `GONE` cursor slots are already scanned |
| Async/backends in a sync-only graph | n/a | **0** | `try_run` path; no wakers touched while busy |

**Worked example at 4 KiB:**
- Graph: source → 4 fused stages → broadcast to 4 → 2 fused stages per branch.
- Today: about 4×12.5 + 2×12.5 = 75 ns of stage overhead, plus ring cost.
- Proposed: about 8 (entry) + 14 + 7 = 29 ns, plus ring cost (with batched publish).
- That brings framework overhead from roughly the whole 160 ns budget down to well under half of it.

At 64 KiB, everything above is noise except the per-block wake policy, which is why the wake batch is in bytes.

---

## 6. Falsifiable experiments

**Method (from the bench notes for this machine):**
- Check `uptime`/`top` first.
- Interleave variants A B A B for 5 rounds and take the median.
- Inspect the disassembly of the read kernel (watch for `vpgatherdq`).
- Reuse `scripts/bench.sh` rows, and compare against `bench/v3-baseline.txt`.
- Each experiment is a standalone file under `experiments/`, so the shipped crate isn't touched until a decision is made.

### E1. Segment fusion without a per-stage lock

| | |
|---|---|
| **Hypothesis** | The per-stage parking_lot lock/unlock is ≥ 60% of the 12.5 ns/stage. Segment-owned stages reach ≤ 4 ns/stage |
| **Variants** | V0 today's `DataStream` chain. V1 owned tree, 1 segment lock per push. V2 V1 + `push_batch(64)`. V3 static `then()` combinator (`Fuse<A,B>`, fully inlined), as a floor |
| **Workloads** | Forward-only u64 with 1/8/32 stages. 4-stage `Vec<u8>` 4 KiB chain that touches one cache line per stage |
| **Metric** | ns/block/stage |
| **Expected** | V0 12.5; V1 ≤ 4 (+8 ns per push); V2 ≤ 3; V3 ≤ 1 |
| **Kill / change** | V1 saves < 5 ns/stage → keep per-stage `Arc<Mutex<Stage>>` (edits use the per-stage lock as the idle point) and drop the owned-tree segment, which also keeps v0.2's "push into any stage" handles. If V3 beats V1 by > 3 ns/stage, add `then()` as an opt-in for hot, non-editable inner loops |

### E2. Header-refcount block handle and pools versus `Arc<T>`

| | |
|---|---|
| **Hypothesis** | Zero-alloc `freeze`/`into_writable` saves 15–25 ns per modifying stage. Pool recycle-on-drop matches or beats today's "recycle by polling the oldest clone" |
| **Variants** | A `Arc<T>`. B header handle. B+Pool. Today's `--source recycle`. `--source alloc` |
| **Workloads and sizes** | (i) 4-stage modify chain at 4 KiB, in ns/block. (ii) Producer writes 4/8/64 KiB, 4 consumers, real reads, in unique GB/s. (iii) Allocations in steady state |
| **Expected** | (i) −15–25 ns/stage. (ii) B+Pool ≥ recycle (v3: 20.9 / 23.2 / 29.4 GB/s) and ≥ alloc +20% at 4 KiB. (iii) 0 allocations |
| **Kill / change** | (i) < 5 ns *and* (ii) within noise of recycle → keep `Arc`, and build `BlockPool` on the polling recycle pattern. Async `acquire` then waits on the ring's producer waker. Also kill on any Miri or loom failure of the header handle that can't be fixed |

### E3. Ring v2: wakers plus batched publish

| | |
|---|---|
| **Hypothesis** | (a) Waker support costs ≤ 3%, because wakers are touched only on sleep. (b) Publishing once per driver batch (one SeqCst store and `sleepers` check per ≤ 64 blocks) raises transport by ≥ 25% at 1 consumer |
| **Variants** | R0 current ring. R1 `AtomicWaker` per cursor + producer waker, try/poll split, byte accounting on with an unlimited HWM, publish per push. R2 R1 + batched publish |
| **Workloads** | Transport with no reads, 4 KiB, 1/4/8 consumers. Real reads 4 KiB×{1,4,8} and 64 KiB×4. Producer writes, 4 KiB×4 (recycle). Idle CPU with no traffic |
| **Metric** | M blocks/s, GB/s, idle CPU % |
| **Expected** | R1 within ±3% everywhere. R2 transport at 1 consumer goes 18.2 → ≥ 23 M/s, producer-writes at 4 KiB ≥ +5%, real reads unchanged (consumer-bound) |
| **Kill / change** | R1 > 5% slower on any row → two ring flavours selected at build: park-based when both ends are Threads, waker-based otherwise. R2 < 5% gain → drop batched publish and keep immediate visibility |

### E4. Tokio versus threads on the same ring; wake batch in bytes

| | |
|---|---|
| **Hypothesis** | Tokio consumers reach ≥ 85% of thread throughput at 64 KiB and ≥ 75% at 4 KiB. A byte-based wake batch cuts p99 latency at 64 KiB about 10× with ≤ 2% throughput change |
| **Variants** | Consumers as threads (Block) vs tokio tasks (multi-thread runtime, workers = consumers + 1) with budget 32/128/512. Wake batch 64 blocks vs 256 KiB. Producer as a sync thread vs an async task (`push_async`) |
| **Sizes and consumers** | 4/16/64 KiB; 1/4 consumers |
| **Metric** | Unique GB/s; wakes/s (counter); p99 latency of timestamped blocks at 10% load |
| **Kill / change** | Tokio < 60% at 4 KiB → document and enforce "compute segments on Threads, tokio for I/O stages only"; `Runtime` places sync segments on Threads even under `#[tokio::main]`. No latency win from bytes → keep a block-count batch |

### E5. Where an async processor runs

| | |
|---|---|
| **Hypothesis** | The default (an async stage starts a new segment) costs one ring hop, 40–70 ns. Fusing in-task over non-atomic local edges brings that to 5–10 ns |
| **Variants** | S own segment (SPSC ring; same worker vs different). L in-task sub-future with local in/out queues (an `UnsafeCell` queue owned by one task). B boxed future per block in a dyn chain (reference only) |
| **Processors** | Async identity that never awaits; one that awaits a `Notify`/yield every 64th block; `tokio::io::sink` write per block |
| **Sizes and shape** | 4 KiB and 64 KiB, in a sync → async → sync chain |
| **Metric** | ns/block added over an all-sync chain; allocations/block |
| **Expected** | S +40–70; L +5–10; B +25–40 with 1 alloc/block |
| **Kill / change** | Ship L only if it beats S by > 30 ns/block at 4 KiB *and* passes Miri plus a loom model; otherwise async stages always start a segment (S). B is never shipped |

### E6. Runtime edits: exactness, and zero cost when unused

**Setup:**
- A pool source of sequence-numbered 4 KiB blocks → 4-stage fused chain → broadcast to 4 → checker sinks.
- An edit thread performs 10,000 random edits:
  - insert/remove an identity stage on a fused edge;
  - consumer-side and producer-side splices on the ring;
  - attach/detach at the head;
  - a cross-backend split (thread spawn);
  - `replace` of a stateful running-sum stage with a `finish` flush.

| | |
|---|---|
| **Metrics** | (a) Checker: zero loss/dup/reorder over ≥ 10⁹ blocks; each attach starts exactly at its reported `applied_at`. (b) Steady-state throughput with edits compiled in but idle, vs v3 (4 KiB×4 = 23.15 GB/s; chain at E1's value). (c) Edit latency p50/p99 and maximum lock hold. (d) Throughput during a 100 edits/s storm |
| **Expected** | (a) 0 violations. (b) Within 2%. (c) Fused p99 < 50 µs; ring splice < 100 µs; split < 1 ms; lock hold < 5 µs. (d) ≥ 95% |
| **Kill / change** | Any (a) violation is a bug that blocks shipping. (b) > 3% → move edit signalling to in-band `Msg::Control` items only and remove `ctl_pending`. (c) In-segment p99 > 1 ms → parking_lot barging; use explicit handoff. A loom failure of the head join → the producer-assisted join |

### E7. Capacity in bytes versus blocks

| | |
|---|---|
| **Hypothesis** | `Bytes(4–8 MiB)` matches the best fixed depth for every block size within 3%, with peak in-flight memory ≤ the HWM plus one batch |
| **Variants** | `Blocks(1024)` vs `Bytes(1/4/16/64 MiB)` (max_blocks 1024) |
| **Sizes and workloads** | 4/16/64 KiB; real reads ×4 and producer-writes (recycle); plus the README's oversubscribed run (16 spin loops), where depth 8192 was 7× better |
| **Metric** | GB/s, peak in-flight bytes, producer stall count |
| **Kill / change** | No memory or latency benefit without a throughput loss → keep count capacity, and offer bytes only as build-time sugar (`bytes / block_size` → slots) |

### E8. Isolating a lossy tap

| | |
|---|---|
| **Hypothesis** | A slow lossy tap costs the main path ≤ 5% and never stalls it. A slow lossless subscriber gates it, by design |
| **Variants** | No tap vs slow lossless subscriber (sleeps 1 ms per 100 blocks) vs equally slow lossy SPSC tap |
| **Setup and metric** | 4 KiB, 4 main consumers. Main GB/s; tap accounting (delivered + dropped = produced) |
| **Kill / change** | Overhead > 10% → feed taps off the producer thread (a helper subscriber that forwards with `try_push`), or offer only sampled taps (every k-th block) |

---

## 7. Risks, and what I would cut

1. **API break from segment-owned stages.** v0.2 allows pushing into any stage and taking a `processor()` guard.
   - Mitigation: keep `DataStream`/`ThreadedBuffer` as a thin facade over a one-node `Graph` for one release. `with_processor` replaces the guard.
   - If E1 fails, cut the owned tree and keep per-stage locks. Edits still work with the per-stage lock as the idle probe, at about 9 ns/stage more.
2. **New unsafe code:** the header handle, the head-join protocol, and the local edge.
   - All three need Miri and loom models.
   - Cuts: `Arc` + polling recycle (E2); producer-assisted join; no in-task async fusion (E5).
3. **Waker-based ring regresses the sync fast path.** Cut: two ring flavours (E3).
4. **Tokio running compute.** Hurts tail latency for other tasks, and throughput at 4 KiB. Cut: tokio only for I/O stages; Threads is the default for sync segments (E4).
5. **Spill growth.** Bounded by blocks per input × boundary outputs × concurrent pushers. A pathological splitter can over-admit.
   - Mitigation: a `max_spill` per segment. Beyond it, a threads driver blocks inline (lock held, today's behaviour), and an async emitter must use `send().await`.
6. **Edit latency of async stages** is bounded by their current `process` future (the FutureSDR #200 pitfall).
   - Mitigation: `ctx.edit_requested()` to `select!` on.
   - Cut: async nodes can only be inserted, removed or replaced as whole segments, never spliced into.
7. **Moving a fused subtree to a new segment** changes its thread and adds a ring hop: latency and throughput change after the edit. Documented; the `Applied` report includes the new topology.
8. **The FPGA path can't be validated on this machine.** Mitigation: `SimFpga` exercises the API, the credit backpressure and the ownership handoff. The real XDMA backend is a separate crate, outside the core.
9. **Complexity budget.** If time runs short, ship in this order:
   1. segments + spill + waker ring + Threads;
   2. tokio executor + async heads;
   3. edits: fused, consumer splice, attach/detach;
   4. pools and BYOB;
   5. cross-backend split and `SimFpga`;
   6. lossy taps.

   Cut from the end.

---

## 8. A demo example covering all four requirements

```rust
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let threads = Arc::new(Threads::pinned(2..6));
    let tokio = Arc::new(Tokio::current());
    let fpga = Arc::new(SimFpga::new(SimCfg { buffers: 8, block: 16 << 10, latency: Duration::from_micros(30) }));
    let rt = Runtime::new().with(&threads).with(&tokio).with(&fpga);

    let mut g = Graph::new();
    let sync_src = g.source::<Buf>();                        // driven from a std::thread (sync)
    let async_src = g.source::<Buf>();                       // driven from this task (async)
    let merge = g.add(SeqStamp::default());                  // fan-in from two segments; sync
    let scale = g.add(Scale(2));                             // fused with merge
    let check = g.add(SeqChecker::default()); g.place(&check, &threads);
    let net = g.add_async(SlowNetSink::new(Duration::from_micros(200))); g.place(&net, &tokio); // backpressure
    let fir = g.add_custom(FirOnFpga::new(&fpga, TAPS)); g.place(&fir, &fpga);                // DMA, 8 credits
    let fir_out = g.sink::<Buf>(EdgeSpec::boundary());
    g.connect(&sync_src, &merge); g.connect(&async_src, &merge);
    let e_ms = g.connect(&merge, &scale);
    let bc = EdgeSpec::broadcast().capacity(Capacity::Bytes(4 << 20));
    g.connect_with(&scale, &check, bc.clone());
    g.connect_with(&scale, &net, bc.clone());
    g.connect_with(&scale, &fir, EdgeSpec::boundary());
    g.connect(&fir, &fir_out);

    let run = g.start(&rt)?;                                  // R3a: validated DAG, partitioned into segments
    let (input_s, input_a, ctl) = (run.input(&sync_src), run.input(&async_src), run.handle());
    let t = std::thread::spawn(move || for _ in 0..N { let b = input_s.alloc().unwrap(); input_s.push(fill(b)).unwrap(); });
    // R3b: insert a processor into the running graph; attach a lossy monitor tap.
    let gain = ctl.insert(&e_ms, Gain(3), SpliceAt::Consumer, Placement::Inline)?.await?;
    let tap = ctl.attach(&scale, SubGraph::of(RateMonitor::default()), EdgeSpec::tap())?.await?;
    for _ in 0..N { input_a.push_async(fill(input_a.alloc().unwrap())).await?; }   // R1: async driving; R2: awaits under backpressure
    t.join().unwrap(); input_a.close(End::Close);
    let mut out = run.output(&fir_out); while let Some(_b) = out.next().await {}  // R4: device results back on CPU
    let report = run.wait_async().await?;
    assert_eq!(report.node(&check).violations, 0);           // no loss/dup across the edits
    assert!(report.node(&net).max_lag_bytes <= 4 << 20);     // backpressure held memory bound
    println!("gain applied at seq {}, tap at seq {}", gain.applied_at, tap.applied_at);
    Ok(())
}
```

---

**Files read:**
- src/ring.rs
- src/datastream.rs
- src/datablock.rs
- src/lib.rs
- README.md
- bench/v3-baseline.txt
- examples/chain_overhead.rs
- examples/throughput_monitor.rs
- tests/pipeline.rs
- Cargo.toml

`Cargo.toml` has uncommitted dev-dependencies (tokio, futures, atomic-waker, crossbeam-channel) for `experiments/`.