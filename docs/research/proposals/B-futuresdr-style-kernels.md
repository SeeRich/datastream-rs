# Proposal B: "Kernels on Domains", an async-kernel (FutureSDR-style) architecture for datastream-rs v0.3

I read `src/{lib,datablock,datastream,ring}.rs`, `README.md`, `examples/{throughput_monitor,chain_overhead}.rs` and `bench/v3-baseline.txt`. I ran no commands that compile or execute anything.

**Terminology.** A *kernel* is a processing element (FutureSDR calls it a "block"). A *block* is a unit of data (a 4–64 KiB buffer).

## 0. The design in brief

1. **Kernels.** Every processing element is a `Kernel` with `work(&mut self, io) -> impl Future + Send`, working over typed `Reader<T>`/`Writer<T>` ports. The ports are owned by the runtime, not by the kernel struct.
   - The v0.2 `Processor` trait is kept unchanged and becomes a kernel through a zero-cost adapter.
   - It works on stable Rust: return-position `impl Trait` in traits (RPITIT) with `+ Send` written in the trait. No return-type notation (RTN) and no nightly, unlike FutureSDR.
2. **One future per kernel, polled inline.** Each kernel is monomorphized into one `KernelTask` future. There is one heap allocation per kernel when it is spawned, and none per call.
   - A `work()` that never awaits finishes on its first poll. In practice that is a function call, with no waker traffic.
3. **Domains.** Kernels are grouped into domains. A domain is a tiny executor: it polls its kernel tasks in topological order, one batch per kernel per round, and connects them with non-atomic `LocalEdge`s.
   - A `Scheduler` maps domains onto threads, tokio, the caller's thread, or wasm.
   - "FutureSDR task per kernel" and "v0.2 fused chain" therefore become two *placements* of the same kernel code.
4. **Ring v2 between domains.** Edges that cross domains use an upgraded version of today's broadcast ring:
   - a Waker-based eventcount, so a sync thread park and an async task wake share one code path;
   - batched publication;
   - byte accounting done only on the producer side;
   - spare cursor slots, so taps can be added at runtime;
   - consumers wake a parked producer (today the producer sleeps for 20 µs instead).
5. **Runtime edits.** Because port endpoints live in the task and not inside the kernel struct, they can be rewired. (FutureSDR keeps buffers inside the block structs, which is the structural reason it cannot rewire a running graph.)
   - Edits are control messages, applied only between two `work()` calls.
   - A splice *moves B's ring cursor to the new kernel X*. This is WHATWG's releaseLock/getReader. The result: every block is processed exactly once and in order, B never sees EOF, and A is never touched.
6. **Pool-backed blocks.** `SharedBlock`/`WritableBlock` gain a `BlockPool`, and a buffer returns to its pool when its last handle drops.
   - The pool is the backend boundary. An FPGA backend supplies a pool of DMA memory plus a small `Device` impl, and its blocks travel through the same rings.

---

## 1. Core abstractions

### 1.1 Payload (keeps v0.2's rule: shared and immutable, or owned by one stage and mutable)

```rust
/// Unique, mutable. If it came from a pool and is dropped without being frozen, it goes back to the pool.
pub struct WritableBlock<T> { slot: SlotPtr<T> }
/// Immutable; clone = one atomic increment. The LAST drop returns the whole slot (header + buffer) to its pool.
pub struct SharedBlock<T> { slot: SlotPtr<T> }

struct Slot<T> {                       // one allocation, recycled whole
    refs: AtomicUsize,
    home: Option<Arc<dyn Home<T>>>,    // None = plain heap block (v0.2 behaviour)
    value: T,
}
pub trait Home<T>: Send + Sync + 'static { fn give_back(&self, slot: SlotBox<T>); }

impl<T> WritableBlock<T> { pub fn new(v: T) -> Self; pub fn freeze(self) -> SharedBlock<T>; /* refcount store, no alloc */ }
impl<T> SharedBlock<T> {
    pub fn into_writable(self) -> WritableBlock<T> where T: Clone;    // move if unique, else copy
    pub fn try_into_writable(self) -> Result<WritableBlock<T>, Self>; // never copies
}

/// A finite set of reusable blocks. Running out is backpressure (credit model: FutureSDR "circuit", io_uring buffer rings).
pub trait BlockPool<T>: Send + Sync + 'static {
    fn try_take(&self) -> Option<WritableBlock<T>>;
    fn poll_take(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<T>>;
    fn memory(&self) -> MemoryKind;            // Host | HostDma { iova_base } | DeviceOnly(DeviceId)
    fn block_bytes(&self) -> usize;
}

/// What a port carries. Its byte length drives byte-based backpressure.
pub trait Item: Send + Sync + 'static { fn byte_len(&self) -> usize; }

/// The standard byte block. Fixed capacity (4/8/16/64 KiB) and a fill length.
/// `mem` records which pool or memory region it lives in, so a device kernel can get its DMA address.
pub struct Bytes { buf: NonNull<u8>, len: usize, cap: usize, mem: MemRef }
impl Deref for Bytes { type Target = [u8]; }      // DerefMut via WritableBlock
impl Bytes { pub fn dma_addr(&self) -> Option<u64>; pub fn set_len(&mut self, n: usize); }
```

**Why change the payload.** Two reasons:
- In v0.2, `freeze()` is `Arc::new` (one allocation per block) and `into_writable()` is `Arc::unwrap_or_clone` (one free). Every mutating stage therefore pays a malloc and a free. Recycling whole slots removes both.
- Drop-to-pool is exactly the ownership model DMA needs. A buffer cannot go back to the device's free set while any CPU reader, or the device itself, still holds a handle.

### 1.2 Kernels: sync, async and blocking

```rust
pub trait Kernel: Send + 'static {
    type In: PortList;      // (), (T,), (A, B), ...
    type Out: PortList;

    fn work(&mut self, io: &mut Io<'_, Self::In, Self::Out>)
        -> impl Future<Output = Result<Work, KernelError>> + Send;

    fn init(&mut self, _cx: &mut InitCx<'_>) -> impl Future<Output = Result<(), KernelError>> + Send { async { Ok(()) } }
    fn deinit(&mut self) -> impl Future<Output = ()> + Send { async {} }
    /// Called on Removal::Drain, before the kernel leaves a running graph: emit any buffered state.
    fn drain(&mut self, _io: &mut Io<'_, Self::In, Self::Out>) -> Result<(), KernelError> { Ok(()) }
    /// Parameter messages (FutureSDR message handlers, simplified). Always runs between work() calls.
    fn handle(&mut self, _handler: &str, _msg: Pmt) -> Result<Pmt, KernelError> { Err(KernelError::NoSuchHandler) }
    fn meta(&self) -> KernelMeta { KernelMeta::default() }
}

pub enum Work { Progress, Starved, Done }   // Starved: the run loop arms wakers on the starved ports + inbox

pub struct KernelMeta {
    pub name: &'static str,
    pub blocking: bool,              // calls blocking APIs in work() -> gets its own Blocking domain (OS thread)
    pub budget: Budget,              // per work() call; default { blocks: 64, bytes: 128 KiB (≈ L2/2 on the 9900K) }
    pub requirements: PortRequirements, // min blocks in flight per port (FutureSDR BufferRequirements; fixes its #195)
}

/// The v0.2 trait, UNCHANGED. Existing processors keep working.
pub trait Processor: Send + 'static {
    type In: Item; type Out: Item;
    fn process(&mut self, input: Input<'_, Self::In>, out: &mut Emitter<'_, Self::Out>);
    fn finish(&mut self, _out: &mut Emitter<'_, Self::Out>) {}
}
pub struct Proc<P>(pub P);
impl<P: Processor> Kernel for Proc<P> {
    type In = (P::In,);
    type Out = (P::Out,);
    async fn work(&mut self, io: &mut Io<'_, (P::In,), (P::Out,)>) -> Result<Work, KernelError> {
        let (input, output) = io.split1();
        if !output.flush_spill() { return Ok(Work::Starved); }       // an earlier over-emission is still queued
        let budget = output.budget_hint();
        // next_input(): Input::owned on exclusive edges (moves, so into_writable never copies),
        // Input::borrowed in place on broadcast edges (no refcount traffic)
        let n = input.for_each_input(budget, |blk| self.0.process(blk, &mut Emitter::new(output)));
        if n > 0 { return Ok(Work::Progress) }
        if input.is_ended() { self.0.finish(&mut Emitter::new(output)); return Ok(Work::Done) }
        Ok(Work::Starved)
    }
}

/// Per-block async logic (remote call, slow device op). One block in flight. Use it only when the
/// per-block wait is much longer than ~200 ns.
pub trait AsyncProcessor: Send + 'static {
    type In: Item; type Out: Item;
    fn process(&mut self, b: SharedBlock<Self::In>)
        -> impl Future<Output = Result<Option<SharedBlock<Self::Out>>, KernelError>> + Send;
}
pub struct AsyncProc<P>(pub P);     // impl Kernel
```

`!Send` kernels (UI state, `Rc`) would need a `LocalKernel` trait and local domains. That is deliberately left out of v0.3.

### 1.3 Ports, `Io`, `Reader`, `Writer`

```rust
pub trait PortList: Send + 'static {
    type Readers: Send;                 // (Reader<A>, Reader<B>, ..)
    type Writers: Send;
    fn types() -> Vec<PortType>;        // TypeId + type_name, for dynamic checks
    // type-erased rebinding used by the control plane (macro-generated for tuples up to 8):
    fn swap_reader(r: &mut Self::Readers, idx: usize, new: ErasedReader) -> Result<ErasedReader, PortError>;
    fn swap_writer(w: &mut Self::Writers, idx: usize, new: ErasedWriter) -> Result<ErasedWriter, PortError>;
}
pub trait PortAt<const I: usize> { type Item: Item; }   // (A, B): PortAt<0, Item = A>, PortAt<1, Item = B>

pub struct Io<'a, I: PortList, O: PortList> {
    pub inputs: &'a mut I::Readers,
    pub outputs: &'a mut O::Writers,
    ctl: &'a ControlFlag, timer: &'a dyn Timer, graph: &'a GraphHandle,
}
impl<'a, A: Item, B: Item> Io<'a, (A,), (B,)> { pub fn split1(&mut self) -> (&mut Reader<A>, &mut Writer<B>); }
impl<I: PortList, O: PortList> Io<'_, I, O> {
    pub fn sleep(&self, d: Duration) -> Sleep;      // executor-agnostic timer (Scheduler::timer)
    pub fn graph(&self) -> &GraphHandle;            // a kernel may request edits (they are async and never self-deadlock)
}

pub struct Reader<T: Item> { edge: ReaderEdge<T> }
enum ReaderEdge<T: Item> { Unbound, Local(LocalReader<T>), Ring(RingReader<T>), Lossy(SpscReader<T>), Custom(Box<dyn RawReader<T>>) }
impl<T: Item> Reader<T> {
    pub fn available(&mut self) -> usize;                  // Ring: one Acquire load; Local: none
    pub fn peek(&self, i: usize) -> &SharedBlock<T>;       // in place
    pub fn consume(&mut self, n: usize);                   // the cursor store is batched (every 16 blocks + at batch end)
    pub fn pop(&mut self) -> Option<SharedBlock<T>>;       // moves on exclusive edges, clones on broadcast
    pub fn for_each_input(&mut self, b: Budget, f: impl FnMut(Input<'_, T>)) -> usize;
    pub fn end(&self) -> Option<&End>;                     // Some once sealed AND drained
    pub fn is_ended(&self) -> bool;
    /// Resolves when >= min blocks are available, the edge has ended, or a structural edit is pending.
    pub fn ready(&mut self, min: usize) -> ReadyFut<'_, T>; // Output = Result<usize, Interrupted>
}

pub struct Writer<T: Item> { edge: WriterEdge<T>, spill: VecDeque<SharedBlock<T>>, pool: Option<Arc<dyn BlockPool<T>>> }
impl<T: Item> Writer<T> {
    pub fn capacity(&mut self) -> usize;                   // blocks pushable now without waiting
    pub fn desired_bytes(&mut self) -> isize;              // WHATWG desiredSize, in bytes; <= 0 means backpressure
    pub fn push(&mut self, b: SharedBlock<T>);             // capacity()==0 -> spill (counted against the budget)
    pub fn try_push(&mut self, b: SharedBlock<T>) -> Result<(), SharedBlock<T>>; // live sources may drop instead of waiting
    pub fn alloc(&mut self) -> Option<WritableBlock<T>>;   // BYOB: a block from the edge's pool (DMA memory if the reader is a device)
    pub fn alloc_async(&mut self) -> AllocFut<'_, T>;      // waits for pool credit (Interrupted if an edit is pending)
    pub fn reserve(&mut self, n: usize) -> ReserveFut<'_, T>; // Output = Result<(), Closed | Interrupted>
    pub fn is_cancelled(&self) -> bool;                    // EVERY lockstep reader is gone (composite cancel)
}
```

**Waits inside `work()` can be interrupted.** All of `Io`'s built-in waits (`ready`, `reserve`, `alloc_async`, `sleep`) resolve with `Err(Interrupted)` as soon as the kernel's inbox holds a structural edit or a stop. The kernel propagates it with `?`, and the run loop applies the edit and calls `work()` again.
- This fixes FutureSDR issue #200, where an await inside `work()` blocks terminate and other control messages.
- Only foreign awaits, such as a socket or a device future the kernel awaits directly, delay an edit. The device kernel in §4 selects its completion wait against `ctl` for exactly this reason.

### 1.4 Edges and buffer families (backend extension point 1 of 3)

```rust
pub enum End { Close, Error(Arc<dyn std::error::Error + Send + Sync>), Handoff(ErasedReader) }

/// Implemented by a buffer family (shared-memory IPC, io_uring, an exotic device ring, ...).
/// The built-in families (Local, Ring) are enum variants, so the hot path is statically dispatched.
/// Custom families pay a dyn call per batch.
pub trait EdgeFactory<T: Item>: Send + Sync + 'static {
    fn locality(&self) -> Locality;    // SameDomain | CrossThread | CrossProcess | Device
    fn create(&self, req: &EdgeRequirements) -> Result<(Box<dyn RawWriter<T>>, Box<dyn RawReader<T>>), EdgeError>;
}
pub trait RawWriter<T: Item>: Send {
    fn capacity(&mut self) -> usize;
    fn desired_bytes(&mut self) -> isize;
    fn push(&mut self, b: SharedBlock<T>);                         // precondition: capacity() > 0
    fn publish(&mut self, starving: bool);                         // make pushes visible; wake parked readers past threshold (or all if starving)
    fn poll_capacity(&mut self, cx: &mut Context<'_>, min: usize) -> Poll<Result<usize, Cancelled>>;
    fn subscribe(&mut self, at: JoinAt) -> Result<Box<dyn RawReader<T>>, EdgeError>;  // runtime tap (called by the producer)
    fn seal(&mut self, end: End);
    fn pool(&self) -> Option<Arc<dyn BlockPool<T>>> { None }
}
pub trait RawReader<T: Item>: Send {
    fn available(&mut self) -> usize;
    fn get(&self, i: usize) -> &SharedBlock<T>;
    fn take(&mut self, i: usize) -> Option<SharedBlock<T>>;        // Some only on exclusive edges
    fn consume(&mut self, n: usize);
    fn poll_available(&mut self, cx: &mut Context<'_>, min: usize) -> Poll<()>;
    fn take_end(&mut self) -> Option<End>;
}
```

**Ring v2**, the built-in cross-domain edge. It keeps v0.2's core protocol and its loom tests, and changes the following:
- **Batched publication.** The producer stores `published` once per `publish()` call: at the end of each `work()` batch, and every 16 pushes. Today it does a SeqCst store per item (an `xchg` on x86, on a line every consumer polls).
- **Slots.** Each slot holds a `SharedBlock<T>`, which is 8 bytes. Option A keeps today's `CachePadded` slots. Option B packs 8 slots per cache line. E2 decides.
- **Cursor** `{ next: AtomicUsize, parked: AtomicBool, waker: AtomicWaker }`.
  - It follows event-listener's check, register, recheck protocol.
  - A sync reader registers a Waker that unparks its thread; an async reader registers its task Waker. The code is the same for both.
  - The producer still pays only one load of `sleepers` when nobody is parked.
- **Producer waiting.** A `producer_parked` flag plus an `AtomicWaker`. Consumers check it with one Relaxed load whenever they store their cursor (every 16 blocks), and wake the producer once free space is at least capacity/4. This hysteresis avoids waking on every freed slot.
- **Byte accounting is local to the producer.** It keeps a producer-local array `cum_bytes[slot]`, and in-flight bytes = `cum(published) − cum(min_cursor)`. No shared atomics are added.
- **Spare cursor slots.** `max_subscribers` slots (default 16). Inactive slots hold `GONE`, and a live bitmask means `min_cursor()` scans only live cursors.
- **`seal(End)`** replaces `closed`, and it carries a reason: Close, Error, or Handoff.
- **`take()` on exclusive edges.** On a ring with a single subscriber, the reader may `Option::take` the slot. This moves ownership, so a mutating stage after a thread boundary no longer copies. (v0.2 copies there today, because `run_subscriber` passes `Input::borrowed`.)

**`LocalEdge`** is a non-atomic array ring inside one domain. It is `unsafe impl Send` under one invariant: both endpoints are polled only by their domain, and the domain is polled by one thread at a time. Endpoints never leave the domain. Before an endpoint would have to move out, the domain converts the edge into a ring (§2.3).

### 1.5 Graph builder (a DAG, built before start)

```rust
pub struct Flowgraph { /* nodes, edges, placement */ }
#[derive(Clone, Copy)] pub struct NodeRef<K> { id: NodeId, _k: PhantomData<fn() -> K> }
#[derive(Clone, Copy)] pub struct OutPort<T> { node: NodeId, idx: u16, _t: PhantomData<fn() -> T> }
#[derive(Clone, Copy)] pub struct InPort<T>  { node: NodeId, idx: u16, _t: PhantomData<fn() -> T> }
#[derive(Clone, Copy)] pub struct EdgeRef<T> { id: EdgeId, _t: PhantomData<fn() -> T> }

impl Flowgraph {
    pub fn add<K: Kernel>(&mut self, k: K) -> NodeRef<K>;
    pub fn connect<T: Item>(&mut self, from: OutPort<T>, to: InPort<T>) -> EdgeRef<T>;            // compile-time typed
    pub fn connect_with<T: Item>(&mut self, from: OutPort<T>, to: InPort<T>, cfg: EdgeConfig<T>) -> EdgeRef<T>;
    pub fn connect_dyn(&mut self, from: (NodeId, usize), to: (NodeId, usize), cfg: ErasedEdgeConfig) -> Result<EdgeId, GraphError>; // TypeId-checked
    pub fn inlet<T: Item>(&mut self, to: InPort<T>, cfg: EdgeConfig<T>) -> InletRef<T>;          // external sync/async producer
    pub fn outlet<T: Item>(&mut self, from: OutPort<T>, cfg: EdgeConfig<T>) -> OutletRef<T>;     // external consumer
    pub fn place(&mut self, nodes: &[NodeId], p: Placement);  // Fuse(group) | OwnDomain | Caller | Pinned(core) | Scheduler("io")
    pub fn validate(&self) -> Result<Plan, GraphError>;       // start() runs it; public for tests
}
impl<K: Kernel> NodeRef<K> {
    pub fn out<const I: usize>(&self) -> OutPort<<K::Out as PortAt<I>>::Item> where K::Out: PortAt<I>;
    pub fn inp<const I: usize>(&self) -> InPort<<K::In as PortAt<I>>::Item> where K::In: PortAt<I>;
}
pub struct EdgeConfig<T: Item> {
    pub max_bytes: usize,        // default 4 MiB (= v0.2's 1024 x 4 KiB); caps 64 KiB blocks at 64 in flight
    pub max_blocks: usize,       // ring slots, default 1024 (protects against many tiny blocks)
    pub boundary: Boundary,      // Auto | Fused | Thread | Device
    pub pool: Option<Arc<dyn BlockPool<T>>>,
    pub tee: TeePolicy,          // for this reader: Lockstep (default) | Lossy { max_lag_bytes }
    pub factory: Option<Arc<dyn EdgeFactory<T>>>,
}
```

`validate()` runs these checks, then plans the domains:
- **Acyclic stream graph.** A DFS over stream edges. Message edges may form cycles.
- **Every input bound exactly once.** Fan-in only happens through multi-input kernels. Fan-out from an output is broadcast. An unconnected output gets a null writer and a warning.
- **Item types match.** `TypeId` equality for `connect_dyn`.
- **Requirements fit.** `PortRequirements` are merged, and min-in-flight must not exceed `max_blocks` or the pool size.
- **Memory is compatible.** A host kernel cannot read `DeviceOnly` blocks.
- **Domain planning (auto-fusion).**
  - `blocking` kernels get their own Blocking domain.
  - `Boundary::Thread` edges and explicit placements cut domains.
  - Maximal chains with no cut are fused into one domain.
  - By default this keeps v0.2's semantics, where only an explicit boundary (v0.2's `ThreadedBuffer`) creates a thread.

### 1.6 Runtime, domains and schedulers (backend extension point 2 of 3)

```rust
/// One per kernel: the monomorphized run loop, boxed once at spawn.
pub struct KernelTask { fut: Pin<Box<dyn Future<Output = TaskExit> + Send>>, flag: TaskFlag, id: NodeId }

/// A group of kernel tasks that one thread polls at a time. The runtime builds it; schedulers only run it.
pub struct Domain { tasks: Vec<KernelTask>, flags: Arc<DomainFlags>, kind: DomainKind }
pub enum DomainKind { Normal, Blocking }
impl Future for Domain { type Output = DomainExit; }       // for executors
impl Domain { pub fn run_blocking(self, wait: WaitStrategy) -> DomainExit; } // spin -> yield -> park on this thread

pub trait Scheduler: Send + Sync + 'static {               // object-safe: spawning is per domain, never per block
    fn spawn_domain(&self, d: Domain, hints: DomainHints) -> DomainJoin;   // hints: affinity, kind, priority
    fn spawn(&self, f: BoxFuture<'static, ()>);                            // helpers: device completion, bridges
    fn timer(&self) -> Arc<dyn Timer>;
}
pub trait Timer: Send + Sync { fn sleep(&self, d: Duration) -> BoxFuture<'static, ()>; }

pub struct Runtime { /* named schedulers */ }
impl Runtime {
    pub fn new(s: impl Scheduler) -> Self;
    pub fn builder() -> RuntimeBuilder;        // .scheduler("cpu", ThreadScheduler::pinned()).scheduler("io", TokioScheduler::current())
    pub fn start(&self, fg: Flowgraph) -> Result<Running, StartError>;     // sync; returns after the init barrier
    pub fn start_async(&self, fg: Flowgraph) -> impl Future<Output = Result<Running, StartError>> + Send;
    pub fn run(&self, fg: Flowgraph) -> Result<Terminated, RunError>;
}
impl Running {
    pub fn handle(&self) -> GraphHandle;
    pub fn inlet<T: Item>(&self, r: InletRef<T>) -> Inlet<T>;
    pub fn outlet<T: Item>(&self, r: OutletRef<T>) -> Outlet<T>;
    pub fn wait(self) -> Result<Terminated, RunError>;      // sync
}
impl IntoFuture for Running { type Output = Result<Terminated, RunError>; /* async */ }

impl<T: Item> Inlet<T> {                    // zero-copy: moves block handles into the ring (FutureSDR's ChannelSource copies)
    pub fn alloc(&mut self) -> WritableBlock<T>;                        // blocks for pool credit (BYOB)
    pub async fn alloc_async(&mut self) -> WritableBlock<T>;
    pub fn push(&mut self, b: SharedBlock<T>) -> Result<(), Closed<T>>; // blocks on backpressure (WaitStrategy)
    pub fn try_push(&mut self, b: SharedBlock<T>) -> Result<(), TryPushError<T>>;
    pub async fn send(&mut self, b: SharedBlock<T>) -> Result<(), Closed<T>>;
    pub fn close(self); pub fn abort(self, e: impl Into<Box<dyn Error + Send + Sync>>);
}
impl<T: Item> futures::Sink<SharedBlock<T>> for Inlet<T> { /* poll_ready = poll_capacity */ }
impl<T: Item> futures::Stream for Outlet<T> { type Item = SharedBlock<T>; }
impl<T: Item> Outlet<T> { pub fn recv(&mut self) -> Option<SharedBlock<T>>; }
```

**The run loop.** This is what each kernel monomorphizes into. It is FutureSDR's `wrapped_kernel` loop, trimmed:

```rust
async fn kernel_task<K: Kernel>(mut k: K, mut ports: Ports<K>, mut ctl: Control) -> TaskExit {
    if let Err(e) = k.init(&mut ctl.init_cx()).await { return TaskExit::InitFailed(e) }
    loop {
        if ctl.pending() { ctl.apply(&mut k, &mut ports)?; }          // ONE Relaxed load per work() call
        match k.work(&mut ports.io(&ctl)).await {                     // inline poll; no allocation
            Ok(Work::Progress) => { ports.publish_all(false); yield_to_domain().await } // downstream runs this round
            Ok(Work::Starved)  => { ports.publish_all(true); ports.park_until_any(&ctl).await } // arm, recheck, Pending
            Ok(Work::Done)     => { ports.seal_all(End::Close); break }
            Err(KernelError::Interrupted) => continue,
            Err(e)             => { ports.seal_all(End::error(e)); break }
        }
    }
    k.deinit().await; TaskExit::Done
}
```

**How a domain polls its tasks.**
- Each round, the domain polls the tasks whose flag is set, in topological order.
  - A `LocalEdge` push sets the reader's flag with a plain Relaxed store.
  - Cross-domain wakers also set the flag and wake the domain's outer waker.
- The domain returns `Pending` once no task progressed and the recheck after registering finds nothing.
- On an executor, it also returns `Pending` after N rounds, for fairness. Tokio's coop budget never fires for us because we use no tokio resources.

### 1.7 `GraphHandle`: the control plane for runtime edits

```rust
#[derive(Clone)] pub struct GraphHandle { cp: Arc<ControlPlane> }
impl GraphHandle {
    pub fn insert<K, T>(&self, at: EdgeRef<T>, k: K, o: InsertOpts) -> Edit<Inserted<K, T>>
        where T: Item, K: Kernel<In = (T,), Out = (T,)>;                 // compile-time type check
    pub fn tap<K, T>(&self, from: OutPort<T>, k: K, o: TapOpts) -> Edit<NodeRef<K>>
        where T: Item, K: Kernel<In = (T,)>;
    pub fn remove<K: Kernel>(&self, n: NodeRef<K>, how: Removal) -> Edit<K>;   // returns the kernel's final state
    pub fn insert_dyn(&self, at: EdgeId, k: Box<dyn DynKernel>, o: InsertOpts) -> Edit<NodeId>; // TypeId-checked at prepare
    pub fn post(&self, n: NodeId, handler: &str, m: Pmt) -> Edit<()>;
    pub fn call(&self, n: NodeId, handler: &str, m: Pmt) -> Edit<Pmt>;
    pub fn stop(&self, how: Stop) -> Edit<()>;     // Stop::Drain (close sources, let data flow out) | Stop::Abort
    pub fn describe(&self) -> GraphDescription;
}
pub struct Inserted<K, T> { pub node: NodeRef<K>, pub upstream: EdgeRef<T>, pub downstream: EdgeRef<T>, pub switch_seq: u64 }
pub struct InsertOpts { pub placement: Placement /* SameAsReader (default) | OwnDomain | Domain(id) */, pub at: SwitchAt /* Now | Seq(u64) */ }
pub struct TapOpts { pub join: JoinAt /* Next | Retained */, pub tee: TeePolicy, pub placement: Placement }
pub enum Removal { Drain, Abort }
pub struct Edit<R> { /* completes when applied */ }
impl<R> Edit<R> { pub fn wait(self) -> Result<R, EditError>; }               // sync
impl<R> IntoFuture for Edit<R> { type Output = Result<R, EditError>; }        // async
pub trait DynKernel: Send {                                                  // blanket impl for every K: Kernel
    fn port_types(&self) -> (Vec<PortType>, Vec<PortType>);
    fn into_task(self: Box<Self>, ports: ErasedPorts, ctl: Control) -> Result<KernelTask, PortError>;
}
```

---

## 2. How each requirement is met

### R1: Sync and async support

| Need | How |
|---|---|
| Sync processing logic | `Processor` (unchanged from v0.2), wrapped in `Proc(p)`. Or `async fn work` with no awaits, which finishes on its first poll at no extra cost. |
| Async processing logic | `Kernel::work` may await. `Io` waits are interruptible. `AsyncProcessor` covers one async op per block. Timers come through `io.sleep()`, independent of the executor. |
| Blocking logic (sync drivers, file I/O) | `meta().blocking = true` gives the kernel its own Blocking domain, which is an OS thread under every scheduler. |
| Drive from sync code | `Runtime::start/run/wait`, `Inlet::push/alloc` (they block under a `WaitStrategy`), `Outlet::recv`, `Edit::wait()`. A `CallerScheduler` can run a domain inline inside `Inlet::push`, which is exactly v0.2's synchronous fused push. |
| Drive from async code | `start_async`, `Running: IntoFuture`, `Inlet::send().await` / `Sink`, `Outlet: Stream`, `Edit: IntoFuture`. |
| Safety net | `Domain::poll` sets a thread-local "inside a domain" marker. Blocking calls (`Inlet::push`, `Edit::wait`) panic in debug builds when called on such a thread, and point to the async variant. |

The ring needs no executor because it depends only on `core::task::Waker`. Tokio, smol, a pollster-style thread waker and embassy-like executors all work.

### R2: Backpressure

Every edge has a bounded queue measured in bytes and slots. Pools add hard credit limits. Writers wait without blocking a thread (a `Pending`) or by blocking the calling thread, through one protocol. Full semantics are in §3.

### R3: Build a DAG at construction, insert at runtime

The construction half is §1.5. The runtime half follows.

#### 2.1 The edit pipeline: prepare, commit, apply, ack

**Prepare.** This runs on the caller's thread, under the control-plane mutex, and never on a data thread. Nothing in the running graph changes during prepare.
1. Resolve edge E (A.out[i] → B.in[j]). Reject the edit if B has exited, E is sealed, or another edit on E is in flight. Edits on different edges proceed concurrently.
2. **Type check.**
   - For typed handles, the check is at compile time: `K: Kernel<In=(T,), Out=(T,)>` with `EdgeRef<T>`.
   - For `insert_dyn` (plugins, REST), compare the `TypeId`s of X's port 0 with E's item type, and the `MemoryKind`s (X must be able to read E's pool memory).
   - Merge `PortRequirements`: X's minimum in flight must fit E's capacity or pool.
   - Any failure returns an `EditError`, and the graph has not been touched.
3. **Placement.** The default is `SameAsReader`, so X joins B's domain. That makes E2 (X→B) a LocalEdge, and E keeps its current kind.
4. Build X's task with input 0 **unbound**. An unbound input is permanently Starved and costs no CPU. Spawn the task now, so X's `init()` runs before the switch and a slow init never stalls data.

**Commit.** Send one control message, `Rebind { port: j, install: E2.reader, hand_off_to: (X, 0), at }`, to B's bounded inbox. If B is parked, it is woken.

**Apply.** This runs on B's thread, at a `work()` boundary. B is never inside `work()` at that moment. If B is waiting inside `work()`, its `Io` wait returns `Interrupted` immediately.
1. If `at = Seq(s)` and B's cursor is below s, B keeps reading but `available()` is clamped at s. The edit applies when the cursor reaches s. This allows splitting at a frame boundary.
2. `old = swap_reader(j, E2.reader)`. Here `old` is E's reader with cursor p, the first block B has *not consumed*. Blocks B peeked at but did not consume stay in E. The atomic cursor is stored as p before the reader moves.
3. Hand `old` to X: a `Bind` message if X is in another domain, or a direct install on the same thread if X shares B's domain.
4. Ack to the control plane with p. The `Edit` resolves to `Inserted { switch_seq: p, .. }`.

#### 2.2 Guarantees, and what happens to in-flight blocks

- **G1, exactly once.** Blocks [0, p) are consumed by B and blocks [p, ∞) by X. The cursor is a single integer, moved while nobody is reading. The producer's view of that cursor never becomes `GONE` and never goes backwards, so no slot in [p, …) can be overwritten or reclaimed before X has read it.
- **G2, order.** B's input on port j is E[0..p) followed by X(E[p..)), in X's emission order.
- **G3, no spurious end.** B never sees an End on port j because of an edit. When A finishes, X sees E's Close, finishes, and seals E2 with Close.
- **G4, A is transparent.** A is not signalled, paused or reconfigured. Its backpressure keeps working; it now comes from X's pace.
- **G5, in-flight blocks.**
  - Blocks queued in E at commit time are processed by X. These are take-over semantics, the same as WHATWG's rule that `releaseLock()` leaves queued chunks for the next reader.
  - Blocks B has already consumed, including any it keeps as internal state (filter history, for example), stay with B.
  - X's output reaches B through E2 only, so it can never interleave with E.
- **G6, other subscribers are unaffected.** If E is a broadcast ring read by B and C, X takes over B's cursor slot only, and C sees nothing change.
- **G7, failure is explicit.**
  - If X panics or errors, E2 is sealed with `End::Error` and B applies its policy (by default it propagates the error).
  - X's ring cursor drops to `GONE`, so a dead branch never stalls A.
  - If the commit finds B already finished, the edit rolls back: X is terminated and E2 is dropped.
- **Latency.** One B batch (at most 128 KiB, about 5 µs at 25 GB/s), plus one cross-thread wake of X (2–5 µs if X is parked, about 0 if it shares B's domain).

**Remove X with `Removal::Drain`:**
1. Send `Detach` to X.
2. At its next boundary, X stops reading E at cursor q, calls `drain()` to emit buffered state, and seals E2 with `End::Handoff(E.reader@q)`. The seal is *in band*: it comes after X's last output.
3. B drains E2 up to the seal, then installs the reader it carries.

B then sees X(E[p..q)) followed by E[q..), again with no loss and no duplicates. `Removal::Abort` instead drops X at once: X's internal state and the unread contents of E2 are lost, and B resumes E at q. That loss is documented.

**Tap (add a consumer to A.out[i]):**
- The control message goes to the *producer* A, at its boundary, because only the producer knows its exact write position. A calls `writer.subscribe(join)` before its next push. That claims a `GONE` cursor slot and sets it to `next` (`JoinAt::Next`) or to the minimum live cursor (`JoinAt::Retained`, which sees blocks still held in the ring).
- **Why the producer has to do it.** If a reader joined by itself, the following race would be possible:
  1. The joiner reads `published = p`.
  2. Before the joiner stores its cursor, the producer refreshes its minimum over the other cursors, which may already be past p.
  3. The producer then overwrites slot p while the joiner reads it.

  E5 checks this naive variant in loom and expects loom to flag it.
- When A is an `Inlet`, its push path checks the control flag, at one Relaxed load per push.
- **Lossy taps** get an SPSC queue that the producer fills with `try_push`, so they never gate the producer.

**Fused case (A and B in the same domain, joined by a LocalEdge).**
- The domain applies the edit itself, between rounds. It is the only thread that touches the edge, so G1–G7 hold trivially.
- If X must run on another thread, the domain first converts the local edge into a ring. It moves the unread blocks into the ring in order, then rebinds.

**Other edits:**
- Connecting two existing nodes at runtime is allowed only if the target input is unbound and the stream graph stays acyclic. Both are checked against the live topology under the control-plane mutex.
- A kernel may edit the graph through `io.graph()`. Edits that target the calling kernel itself are applied at its own next boundary, so this never deadlocks (unlike GNU Radio 3's `lock()` from a work thread).

### R4: Extensible backends

There are three orthogonal axes, as in FutureSDR, and each has a small trait:
- **Executor:** `Scheduler`, 3 methods.
- **Transport:** `EdgeFactory` + `RawWriter`/`RawReader`.
- **Memory and devices:** `BlockPool` + `Device`.

Details are in §4.

---

## 3. Backpressure semantics

- **Unit: bytes, with a slot cap.**
  - Each edge has `desired_bytes = max_bytes − in_flight_bytes`, where in-flight bytes are those published but not yet consumed by the slowest lockstep reader. This is WHATWG's `desiredSize` with a ByteLength strategy, in integer bytes, computed only by the producer.
  - `max_blocks` separately caps the slot count, so many tiny blocks cannot exhaust the slots.
  - Byte limits keep latency and memory similar whether a graph mixes 4 KiB and 64 KiB blocks or not. A fixed slot count would hold 16× more data at 64 KiB.
- **Pools are hard credits.** A pool of N blocks bounds the memory of everything downstream of it to N × the block size, whatever the edge budgets. `alloc()` blocks the thread and `alloc_async()` waits as a future. This is also how DMA buffers work.
- **Spill.** A sync `Processor` may emit more blocks than the writer has room for. The overflow goes into a per-port spill queue that counts against `desired_bytes`, and `work()` is not called again until the spill has flushed. So spill is bounded by what one `process()` call emits, and v0.2's "emit as many as you like" semantics stay.
- **Sync waiting and async awaiting are one protocol.** Both use `poll_capacity` and `poll_available`.
  - Thread domains and `Inlet::push` wait by spinning, then yielding, then parking, per `WaitStrategy`, with a waker that unparks the thread.
  - Async code gets `Pending` with its task waker.
- **Wakes are edge-triggered, with hysteresis.** A wake costs something only if the peer is actually parked; otherwise it is one Relaxed load.
  - Readers are woken once at least `min(wake_batch, max_blocks/4)` blocks, or `max_bytes/4` bytes, are pending.
  - Readers are also woken by a seal, and by `publish(starving = true)`: when a producer runs out of input, it flushes its readers. This removes most of the cases where today's 1 ms timeout is what eventually wakes a reader. The timeout stays only as a safety net.
  - Producers are woken once free space reaches capacity/4.
- **Fan-out (tee).**
  - `Lockstep` (the default): the slowest reader sets the pace. It is bounded, and it is today's Disruptor semantics.
  - `Lossy { max_lag_bytes }`: a per-tap SPSC queue. When it is full, blocks are dropped and the drops are counted in metrics. The main path never waits for a lossy tap.
  - There is deliberately no unbounded "the faster branch sets the pace" mode like WHATWG's `tee()`.
- **Cancel.**
  - A lockstep reader that drops or ends leaves (its cursor becomes `GONE`).
  - The writer sees `is_cancelled()` only once *all* lockstep readers are gone (composite cancel). In FutureSDR, by contrast, one finished reader stops the writer for everyone.
  - Close and Error flow downstream; Cancel flows upstream.
- **Live sources** (an SDR, a socket) check `desired_bytes()` and may `try_push` and drop or decimate rather than block. This is WHATWG's push-source pattern.
- **The control plane is backpressured too.** Inboxes are bounded (64 entries), and `Edit` futures wait when an inbox is full.

## 4. Backend extensibility

| Backend | What its author implements | What it reuses |
|---|---|---|
| OS threads | `ThreadScheduler { pin, wait }`: `spawn_domain` = `thread::spawn(move \|\| d.run_blocking(wait))`; `timer` = a shared timer thread. About 150 lines. | Ring v2, domains, kernels |
| Tokio | `TokioScheduler { handle }`: Normal domain → `handle.spawn(domain)`; Blocking domain → a dedicated `std::thread` running `run_blocking` (it is long-lived, so not `spawn_blocking`); `timer` → `tokio::time::sleep`. About 60 lines. | everything |
| Caller thread | `CallerScheduler`: the domain is polled inside `Inlet::push`, which reproduces v0.2's fused synchronous chain. | everything |
| wasm (later) | a single-threaded scheduler, plus a `LocalKernel` trait | rings (Waker only) |
| New transport (shared-memory IPC, io_uring, RDMA) | `EdgeFactory<T>` + `RawWriter`/`RawReader` (about 12 methods) | kernels, schedulers, the control plane (`subscribe` and handoff are part of the trait) |
| FPGA / GPU | `Device` (below) plus a `BlockPool` over its memory, for example `DmaPool::from_region(..)` | the generic `DeviceKernel`, the ordinary rings, any scheduler |

**Mixing schedulers.** A `Runtime` can hold several named schedulers, and `Placement::Scheduler("io")` picks one per domain. For example, the hot broadcast consumers can run on pinned threads while I/O-bound kernels run on tokio. The edges between them are rings, and rings only need Wakers.

**FPGA.** The device is not a scheduler. It is a kernel driving owned buffers:

```rust
/// What an FPGA/GPU backend author implements.
pub trait Device: Send + Sync + 'static {
    /// The finite set of DMA buffers (CMA / udmabuf / XDMA / VFIO), allocated once at open.
    /// Running out is backpressure. These buffers produce `Bytes` whose `dma_addr()` is Some.
    fn h2d_pool(&self) -> Arc<dyn BlockPool<Bytes>>;
    fn d2h_pool(&self) -> Arc<dyn BlockPool<Bytes>>;
    /// Hands buffers to the device. The device never frees them: the caller keeps the handles until completion.
    fn submit(&self, job: Job<'_>) -> Result<JobId, DeviceError>;   // Job { inputs: &[&Bytes], outputs: &mut [WritableBlock<Bytes>] }
    /// Completion events. Must use only the Waker (an interrupt thread, an eventfd, or a helper spawned via Scheduler::spawn).
    fn poll_complete(&self, cx: &mut Context<'_>) -> Poll<Result<JobId, DeviceError>>;
    fn max_in_flight(&self) -> usize;
}

/// Provided by the framework: turns any Device into a Kernel.
pub struct DeviceKernel<D: Device> {
    dev: D,
    // Lives in the struct, NOT inside the work() future: if work() is dropped (abort), buffers the device
    // still owns are not freed. deinit() waits for or cancels outstanding DMA. (without.boats' ownership argument)
    in_flight: VecDeque<(JobId, Vec<SharedBlock<Bytes>>, Vec<WritableBlock<Bytes>>)>,
    batch: usize,                        // blocks per job (scatter-gather), so 4 KiB blocks amortize the per-job cost
}
impl<D: Device> Kernel for DeviceKernel<D> {
    type In = (Bytes,); type Out = (Bytes,);
    async fn work(&mut self, io: &mut Io<'_, (Bytes,), (Bytes,)>) -> Result<Work, KernelError> {
        // 1. While in_flight < max, the input has >= batch blocks (or has ended), and the D2H pool has credit:
        //    pop the inputs (bounce-copy any block whose dma_addr() is None, warning once), take output blocks, submit.
        // 2. If nothing can be submitted, await poll_complete OR input readiness OR ctl (-> Interrupted).
        // 3. On completion: drop the input handles (each goes back to the H2D pool when its LAST holder drops),
        //    freeze the output blocks and push them (CPU readers read host-mapped DMA memory in place).
        todo!()
    }
}
```

- **CPU to FPGA.** `fg.inlet(xor.inp::<0>(), EdgeConfig::bytes(..).pool(dev.h2d_pool()))`. The producer `alloc()`s DMA buffers and writes into them directly (WHATWG BYOB / `autoAllocateChunkSize`). CPU stages that mutate in place keep the same buffer, so the block reaches the device with no copy.
- **FPGA to CPU.** Output blocks come from the D2H pool. When the last CPU reader drops a block, the buffer goes back to the pool, and that is the device's credit to produce more.
- **FPGA to FPGA without touching the CPU.** A backend can optionally implement `claim(&self, chain: &[NodeDesc]) -> Option<Box<dyn DynKernel>>`, which replaces a chain of kernels with one on-device kernel. This is phase 2.
- **Testing without hardware.** An `EmuDevice { buffers, latency, gbps }`, run on a worker thread, provides the same `Device` impl. E8 and the example use it.

## 5. Expected hot-path cost per block per hop

**Budget.** A 4 KiB block takes about 164 ns of memory time at 25 GB/s.
- Today a reading consumer with 4 consumers spends about 178 ns per block (23 GB/s). That is about 15–25 ns of visible overhead per block on the consumer's core.
- **Every 8 ns added on the consumer's core costs about 5% at 4 KiB.** The producer's transport cost overlaps with that, on another core.
- At 64 KiB the budget is about 2.6 µs, so only the device path is ever tight there.

| Hop | Per block | Per batch (amortized) | Estimate at 4 KiB | Reasoning |
|---|---|---|---|---|
| Fused `LocalEdge` (same domain) | non-atomic push + pop of an 8-byte handle, plus an inlined `process()` call: about 2–4 ns | task poll + inbox load + budget check ≈ 15 ns, divided by 32 ≈ 0.5 ns | **≈ 4–6 ns per block per stage** (v0.2: 12.5, because it takes a mutex per stage per block) | E3: breadth-first batches may lose cache locality |
| Ring v2, ThreadScheduler | write a slot pointer; consumer reads in place with no refcount; producer reclaim drop ≈ 5 ns | one `published` store + one cursor store + a parked check ≈ 40 ns, divided by 32 | **transport ≈ 20–35 ns/block** (v0.2: 55 ns with 1 consumer, about 75 with 4); consumer-side overhead ≤ 15 ns | today's SeqCst store per item and its line ping-pong are batched away (E2) |
| Ring v2, TokioScheduler | as above | plus a task wake (1–5 µs when the worker is parked) at most once per ≥ 64 blocks, about 0 when busy | **baseline + 0–15 ns** | E1 |
| `Inlet` push (sync) | ring producer cost + one Relaxed control-flag load | — | ≈ ring | |
| Lossy tap | Arc clone + SPSC push + a drop on another thread ≈ 20–40 ns | — | per tap, on the producer | meant for monitors only |
| Device (DMA) | — | submit ≈ 1 µs + completion wake 2–5 µs per job | 4 KiB needs about 16 or more blocks per job; 64 KiB is fine at 1 per job | E8 (Little's law) |
| `AsyncProc` that really suspends per block | +100–300 ns (waker registration + task switch) | — | over budget at 4 KiB | document: batch, or use it only for slow operations |
| Editability | 0 | one Relaxed load per `work()` call | < 0.1 ns/block | E5 |

## 6. Falsifiable experiments

**Method for all of them**, from this machine's benchmarking notes:
- Check the machine is idle first (`uptime`).
- Interleave the variants A B A B, 5 rounds, and take the median.
- Check the read kernel's disassembly (watch for the `vpgatherdq` trap).
- Compare against `bench/v3-baseline.txt` through the `throughput_monitor` harness.

**E1. Run-loop and executor overhead on the broadcast path**
- **Hypothesis:** consumers driven as `KernelTask`s inside Domains cost ≤ 3% versus v0.2's `ThreadedBuffer` on `ThreadScheduler`, and ≤ 10% on tokio with reads at 4 KiB (≤ 25% transport-only).
- **Variants:**
  - V0: v0.2 `ThreadedBuffer::broadcast`.
  - V1: the same ring, with each consumer as `Proc(Reader)` in its own Domain under `run_blocking(Block)`.
  - V2: `TokioScheduler`, multi-thread, `worker_threads` = consumers + 1.
  - V3: tokio consumers, with the producer as an `Inlet` on a plain thread.
- **Metrics:** unique GB/s, and M blocks/s with `--noread`; idle CPU with the source paused.
- **Sweep:** 1/4/8 consumers × 4/8/16/64 KiB.
- **Decision rule:**
  - If V1 is more than 5% slower, the run loop has a bug. Profile it; a one-kernel domain may get a special `Subscriber::run`-style loop.
  - If V2 is more than 25% slower with reads at 4 KiB, tokio becomes an I/O and edge scheduler only. The documented default becomes mixed schedulers, with pinned threads for hot domains.

**E2. Ring v2 versus v1, one change at a time**
- **Hypothesis:** batched `published` stores, plus packed slots, raise transport from 18 to at least 30 M blocks/s with 1 consumer, and from 13 to at least 20 with 4, without lowering read throughput. Consumers waking the producer removes its 20 µs sleeps without costing throughput.
- **Variants, cumulative:** v1 → + batched publish → + packed slots → + Waker eventcount (thread waker) → + producer-local byte accounting → wake-on-starve versus the 1 ms timeout.
- **Metrics:** transport M blocks/s, read GB/s, p99 latency of a trickle source (1 block per 100 µs), idle CPU.
- **Sweep:** 4 and 64 KiB × 1/4/8 consumers. Also 64 KiB with `max_bytes` = 4 MiB, i.e. 64 slots.
- **Decision rule:**
  - If packed slots lose (false sharing between the producer's write and a neighbouring read), keep `CachePadded`.
  - If the eventcount Waker costs more than 3% versus a raw `Thread::unpark`, specialize: `enum Waiter { Thread, Waker }`.
  - If the 4 MiB byte cap costs more than 3% at 64 KiB, raise the default to 16 MiB.

**E3. Fused domain: breadth-first batched rounds versus v0.2's depth-first push**
- **Hypothesis:** with a 128 KiB per-call byte budget, a fused domain costs ≤ 6 ns per block per stage for forward-only stages, and stays within 10% of depth-first for stages that touch every byte, at every block size.
- **Variants:**
  - V0: a v0.2 `DataStream` chain.
  - V1: a Domain with LocalEdges and a 128 KiB budget.
  - V2: budget = 1 block (about depth-first).
  - V3: a 1 MiB budget, which exceeds L2.
- **Workloads:** forward-only (`chain_overhead`); in-place XOR of every byte (the `into_writable` path); a read-only checksum per stage.
- **Sweep:** 1/4/8 stages × 4/16/64 KiB, with a recycling source.
- **Expected:** V1 beats V0 on forward-only. On XOR, V1 ≈ V0 at 4 KiB (32 × 4 KiB stays in L2), and V3 is the worst.
- **Decision rule:** if V1 is more than 10% slower than V0 on the touching workloads at any size, consecutive fused `Processor`s compile into a depth-first `Chain<P1, P2, ..>` combinator kernel, and the async run loop exists only at domain edges.

**E4. What an inline poll of an async `work()` costs**
- **Hypothesis:** an RPITIT `async fn work` that never awaits, polled by the monomorphized run loop, costs ≤ 1 ns more per call than a sync fn. `Pin<Box<dyn Future>>` per call (async_trait style) costs 20–40 ns more.
- **Variants:** sync fn; RPITIT polled inline; a boxed future per call; RPITIT behind a per-call `dyn` vtable (a control).
- **Metric:** ns per call with 0, 1 and 32 blocks per call. Also confirm in the disassembly that the state machine is inlined.
- **Decision rule:** if RPITIT costs more than 5 ns extra, switch `Kernel` to a poll-style `fn poll_work(&mut self, cx, io) -> Poll<Result<Work>>`, and offer `async` through an adapter for device kernels only.

**E5. Correctness and cost of runtime splice, tap and remove**
- **Hypothesis:** the cursor handoff gives 0 lost, duplicated or reordered blocks over 10⁵ edits at full load. p99 edit latency stays under 50 µs across threads and under 10 µs within one domain. Being editable costs under 1% in steady state.
- **Setup:**
  - The source stamps sequence numbers into 4 KiB blocks, and X marks the blocks it passes.
  - B checks that sequences are continuous and that the marks alternate cleanly: a raw prefix, then an X segment, then raw again, and so on.
  - X is inserted and removed at random intervals. Lockstep and lossy taps are added and removed alongside.
  - A second broadcast subscriber C must see every block, unmarked.
- **Variants:** E as a ring versus a LocalEdge; X in B's domain versus its own; `Drain` versus `Abort`; a build with the edit checks compiled out, to measure overhead.
- **Loom models:**
  - (a) the B→X handoff while the producer wraps a capacity-2 ring;
  - (b) the producer-mediated tap join, which must pass;
  - (c) the naive self-join, which must *fail*.
- **Decision rule:**
  - Any loss: stop, and redesign around in-band sequence barriers.
  - p99 over 1 ms: fix the interrupt plumbing in `Io` waits.
  - Overhead over 1%: check the control flag only every N `work()` calls (GNU Radio 4's ratio gate).

**E6. Spare cursor slots for runtime taps**
- **Hypothesis:** 16 cursor slots with a live bitmask cost under 2% transport versus a ring with a fixed N.
- **Variants:** fixed N; 16 slots, scanning all; 16 with a bitmask; 64 with a bitmask.
- **Metrics:** transport M blocks/s at 4 KiB, 1/4/8 consumers; tap join latency.
- **Decision rule:** if the scan costs more than 2%, the producer keeps a compact list of live cursors, rebuilt on join and leave. The producer can own that list because joins already go through it.

**E7. Pool-backed blocks**
- **Hypothesis:** with `HostPool` (slot recycling, return on last drop), 4 KiB × 4 consumers matches or beats today's producer-side recycling (18.6–20.9 GB/s), beats allocating each block (16.5–17.1) by at least 15%, and `freeze` and `into_writable` stop allocating.
- **Variants:** v0.2 Arc allocation; v0.2 recycle-by-clone; `HostPool` with a global lock-free free list; `HostPool` with per-thread return caches of 16; pool sizes 64/256/1024.
- **Metrics:** unique GB/s, allocation count, producer stall time when the pool runs out.
- **Sweep:** 4/8/64 KiB × 4/8 consumers.
- **Decision rule:** if returning to the pool on drop is more than 5% slower than recycle-by-clone (the cross-core free list is contended), the CPU pool takes blocks back through the ring's in-order reclaim instead. The ring already knows when every consumer has passed a block, and that is what recycle-by-clone does today. Drop-to-pool would then be kept for device pools only.

**E8. Emulated FPGA**
- **Hypothesis:** with `DeviceKernel` and a DMA pool, throughput follows Little's law: min(device bandwidth, buffers in flight × block size / latency). With 64 KiB blocks, 8 buffers, 5 µs latency and 10 GB/s, it reaches at least 90% of device bandwidth. 4 KiB blocks need at least 16 blocks per job. Ownership violations: zero.
- **Setup:**
  - `EmuDevice` runs on a worker thread, with per-job latency of 2/5/20 µs and a throttled memcpy.
  - Ownership is checked with a generation/owner tag per pool block plus a poison pattern. The CPU must never hold a writable handle to a block the device owns, including when `work()` is aborted.
- **Sweep:** pools of 2/4/8/16/64 × 4/16/64 KiB × 1/4/16/64 blocks per job × thread versus tokio for the completion wake.
- **Metrics:** GB/s versus the prediction, CPU µs per job, violations.
- **Decision rule:** if the generic Kernel + pool model needs an extra copy, or breaks ownership on abort, device edges become a first-class buffer family with an H2D/D2H token API (like FutureSDR's Zynq buffers).

**Suggested order:** E2 → E4 → E1 → E3 → E5 + E6 → E7 → E8. E2 may raise the baseline itself, which gives the async layer more headroom.

## 7. Risks, and what to cut if an experiment fails

1. **The async run loop costs too much at 4 KiB** (E1, E4). Cut: keep v0.2's threads and sync `Processor` as the hot path. Use async only at the edges: `Inlet`/`Outlet`, device kernels, I/O kernels.
2. **Breadth-first batching hurts cache locality** (E3). Cut: depth-first `Chain` combinators inside domains, with domains still used for placement and edits.
3. **The edit protocol is complex or has bugs** (E5). Cut, in order:
   - drop `Removal::Drain` and arbitrary runtime connects;
   - keep tap plus take-over insert;
   - for everything else, pause a whole domain at a round boundary (a GNU Radio 4-style quiescence wait, applied to one domain only).
4. **Tokio has no core pinning, and work-stealing moves consumers between cores.** Mixed schedulers address this, and pinned threads stay the documented choice for broadcast consumers. The domain also yields every N rounds so it does not starve other tasks.
5. **Typed tuple ports without a proc-macro are clumsy for multi-port kernels.** Most kernels are (T,) → (U,). A `#[derive(Kernel)]` can come later.
6. **`+ Send` futures exclude `!Send` state.** `LocalKernel` and local domains are deferred.
7. **The byte cap and the slot cap interact with the wake batch** (an unreachable batch was a real bug in v0.2's ring). Every threshold is derived as min(configured, capacity/4) in both units, and tests cover it.
8. **Custom edges pay a dyn call.** `for_each_input` with `&mut dyn FnMut` makes that one call per batch.
9. **Scope for v0.3:**
   - edges: Local and Ring;
   - schedulers: Thread, Tokio and Caller;
   - memory and devices: `HostPool` and `EmuDevice`;
   - kept from v0.2: `Processor`, `WaitStrategy`, and the ring's core protocol and loom tests;
   - deferred: real FPGA drivers, wasm, device subgraph claiming.

---

## Appendix A: one example that exercises all four requirements

```rust
use std::time::Duration;
use datastream::prelude::*;   // Kernel, Processor, Proc, Io, Work, Flowgraph, EdgeConfig, Runtime, Bytes, ...
use datastream::sched::{ThreadScheduler, TokioScheduler};
use datastream::device::{DeviceKernel, EmuDevice, EmuConfig};

const BLOCK: usize = 16 << 10;
const N: u64 = 200_000;

struct Xor(u8);                                        // R1: a sync processor (the v0.2 trait, unchanged)
impl Processor for Xor {
    type In = Bytes; type Out = Bytes;
    fn process(&mut self, i: Input<'_, Bytes>, o: &mut Emitter<'_, Bytes>) {
        let mut b = i.into_writable();                 // exclusive edge: a move, so the DMA buffer is kept
        b.iter_mut().for_each(|x| *x ^= self.0);
        o.emit_writable(b);
    }
}

#[derive(Default)] struct SlowSink { seen: u64, gaps: u64, last: Option<u64> }
impl Kernel for SlowSink {                             // R1: an async kernel; R2: it is slow on purpose
    type In = (Bytes,); type Out = ();
    async fn work(&mut self, io: &mut Io<'_, (Bytes,), ()>) -> Result<Work, KernelError> {
        let n = io.inputs.0.ready(1).await?;           // interruptible: edits apply immediately
        for i in 0..n { self.gaps += seq_gap(&mut self.last, io.inputs.0.peek(i)); }
        io.inputs.0.consume(n);
        self.seen += n as u64;
        io.sleep(Duration::from_micros(2) * n as u32).await;   // executor-agnostic timer
        Ok(if io.inputs.0.is_ended() { Work::Done } else { Work::Progress })
    }
}

fn build(dev: &EmuDevice) -> (Flowgraph, InletRef<Bytes>, EdgeRef<Bytes>, OutPort<Bytes>, NodeRef<SlowSink>) {
    let mut fg = Flowgraph::new();                     // R3: a DAG built at construction, type-checked at compile time
    let xor  = fg.add(Proc(Xor(0x5a)));
    let fpga = fg.add(DeviceKernel::new(dev.clone()).batch(4));
    let sink = fg.add(SlowSink::default());
    // R2 + R4: 256 KiB edge budget; the source fills blocks taken from the device's finite DMA pool (BYOB)
    let inlet = fg.inlet(xor.inp::<0>(), EdgeConfig::bytes(256 << 10).pool(dev.h2d_pool()));
    let e = fg.connect_with(xor.out::<0>(), fpga.inp::<0>(), EdgeConfig::thread());  // domain boundary
    fg.connect(fpga.out::<0>(), sink.inp::<0>());
    (fg, inlet, e, xor.out::<0>(), sink)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {   // R1: driven from sync code
    let dev = EmuDevice::new(EmuConfig { buffers: 8, block: BLOCK, latency: Duration::from_micros(5), gbps: 10.0 });
    let (fg, inlet, e, xor_out, sink) = build(&dev);
    let rt = Runtime::new(ThreadScheduler::default());  // R4: swap in TokioScheduler and nothing else changes
    let running = rt.start(fg)?;
    let graph = running.handle();
    let mut tx = running.inlet(inlet);
    let producer = std::thread::spawn(move || {
        for seq in 0..N {
            let mut b = tx.alloc();                     // R2: blocks while all 8 DMA buffers are in use
            stamp(&mut b, seq);
            tx.push(b.freeze()).unwrap();               // R2: blocks while the edge budget is used up
        }
        tx.close();
    });
    std::thread::sleep(Duration::from_millis(20));
    // R3: splice a checker into the running CPU->FPGA edge, and tap a lossy monitor onto xor's output
    let ins = graph.insert(e, Proc(SeqCheck::default()), InsertOpts::default()).wait()?;
    let _mon = graph.tap(xor_out, Proc(RateMeter::default()), TapOpts::lossy(1 << 20)).wait()?;
    std::thread::sleep(Duration::from_millis(20));
    let checker = graph.remove(ins.node, Removal::Drain).wait()?;  // hands the cursor back to the FPGA kernel
    producer.join().unwrap();
    let done = running.wait()?;
    let s = done.kernel(sink);
    assert_eq!((s.seen, s.gaps), (N, 0));               // nothing lost or reordered across the edits
    assert_eq!(checker.0.gaps, 0);
    assert!(dev.stats().max_outstanding <= 8);          // R2: the credit bound held
    println!("checker took over at block {}", ins.switch_seq);
    Ok(())
}

#[tokio::main] async fn main_async() -> Result<(), Box<dyn std::error::Error>> {   // R1: driven from async code
    let dev = EmuDevice::new(EmuConfig::default());
    let (fg, inlet, e, _, _) = build(&dev);
    let running = Runtime::new(TokioScheduler::current()).start_async(fg).await?;
    let (graph, mut tx) = (running.handle(), running.inlet(inlet));
    tokio::spawn(async move {
        for seq in 0..N { let mut b = tx.alloc_async().await; stamp(&mut b, seq); tx.send(b.freeze()).await.unwrap(); }
        tx.close();
    });
    graph.insert(e, Proc(SeqCheck::default()), InsertOpts::default()).await?;
    running.await?;
    Ok(())
}
```

**Grounded in the repo:**
- `src/ring.rs` (`src/ring.rs`):
  - the SeqCst `published` store per item under `Block`;
  - the 20 µs producer sleep in `producer_wait`;
  - subscribers fixed at `ring()` construction;
  - the `GONE` cursor sentinel.
- `src/datablock.rs`:
  - `freeze` = `Arc::new`;
  - `into_writable` = `Arc::unwrap_or_clone`.
- `src/datastream.rs`:
  - a mutex per stage per block in the fused chain;
  - `run_subscriber` passes `Input::borrowed`, so a mutating stage after a thread boundary copies.

All proposed types are design sketches; nothing was written to disk.