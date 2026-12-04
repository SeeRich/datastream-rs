# Proposal C: a Streams-spec (WHATWG) architecture for datastream-rs v0.3

**Lens:** Readable/Writable/Transform objects, byte-based queuing strategies, pull sources, BYOB, tee, pipeTo propagation, and a `ready()` signal that serves both sync and async drivers.

**Status:** design only. I compiled and ran nothing, because a benchmark is running on the machine.
- Every cost below is an estimate, tied to the v0.2 measurements in `bench/v3-baseline.txt` and `README.md`.
- I read `src/{lib,datablock,datastream,ring}.rs`, `README.md`, `bench/v3-baseline.txt` and `examples/{throughput_monitor,chain_overhead}.rs`.
- The uncommitted `Cargo.toml` already adds tokio, futures, atomic-waker and crossbeam-channel as dev-deps, pointing at `experiments/` and `docs/ARCHITECTURE_EXPERIMENTS.md`. Neither of those exists yet.

---

## 0. The design in one page

| WHATWG concept | This design |
|---|---|
| ReadableStream + underlying source | `Source` / `AsyncSource` at the head of a pipe. At build time it is a `Readable<'g, T>` port; for user code it is an external `ReadableStream<T>` |
| WritableStream + underlying sink | `Sink` / `AsyncSink`, or an external `WritableStream<T>` that user code writes into |
| TransformStream | `Transform` (sync, fused) or `AsyncTransform` (head of its own pipe) |
| Internal queue + QueuingStrategy | A **queue edge**: the broadcast ring, upgraded to "ring v3", with a `QueuingStrategy` counted in bytes |
| Identity TransformStream with HWM > 0 ("add a buffer") | `.queue(strategy)`. This is the **only** place a queue exists |
| Chain with HWM 0 | A **fused segment**: no queue, pull-through. This is today's synchronous call chain |
| `pipeTo` loop | A **`Pipe`**, the unit a backend runs (OS thread, tokio task, device executor) |
| `desiredSize` / `writer.ready` | `Writer::desired_size()`, `ready()` (a Future), `ready_blocking()` |
| BYOB + `autoAllocateChunkSize` | `Ctl::lend()` / `Writer::lend()`, served from a finite `BlockPool` (host or DMA memory) |
| `tee()` | `Queued::tee(policy)`: N readers on one ring. Policies: `Lockstep` (default), `Lossy`, `DetachAfter` |
| Reader lock / `releaseLock` | `Reader<T>` is move-only. `release()` keeps the cursor position, the queued data and the backpressure; another pipe can `acquire()` it |
| `preventClose` / `preventAbort` / `preventCancel`, AbortSignal | `PipeOptions` + `CancelToken` |

**Three rules keep it fast at 4 KiB:**
1. **Queues exist only at execution-context boundaries.** Sync transforms between two queues are fused into one pipe and never get a queue of their own (HWM 0, as in the spec's lazy TransformStream).
2. **Backpressure is checked once per batch, not once per block.** A waiting side is woken only on a transition, with hysteresis. There is no promise or future allocated per chunk.
3. **Blocks are read in place** from queue slots as borrowed `Chunk`s, for sync *and* async processors. Fan-out therefore touches no refcounts. This is the property behind today's 84–92% read efficiency.

```
 user thread (sync)            Threads backend                          Tokio backend
 WritableStream<Buf> --E1--> [pipe P1: Crc -> Window -> tee] --E2 (Lockstep tee)--> [pipe P2: async Compress -> TcpSink]
 write_blocking()   bytes HWM  fused, editable, segment lock/batch   \
 lend() from pool                                                    +--> [pipe P3 (thread): Fft -> FileSink]
```

**Kept from v0.2:**
- `SharedBlock` / `WritableBlock` and the copy-on-write rules.
- The ring's cursor protocol: prompt freeing, `RELEASE_EVERY = 16`, wake batch, the `GONE` sentinel.
- Compile-time typed connections.
- Transforms that emit 0..n blocks (`Emitter` becomes `Ctl`).
- Fan-out that passes borrowed inputs.

**Changed from v0.2:**
- The per-stage `Mutex` becomes one segment lock per pipe, taken once per batch.
- `ThreadedBuffer` becomes `.queue(strategy).on(backend)`.
- `WaitStrategy` moves from the ring to the thread backend.
- The ring gains Wakers, byte accounting, runtime-joinable reader slots, release/handover and cancel reasons.
- `Processor` becomes `Transform`, which returns `Result` and adds `start`, `flush` (was `finish`) and `cancel`.

---

## 1. Core abstractions

### 1.1 Payload

```rust
// Unchanged from v0.2.
pub struct SharedBlock<T>(Arc<T>);   // immutable, any number of readers/threads
pub struct WritableBlock<T>(T);      // exclusively owned, mutable; freeze() moves without copying

/// ByteLengthQueuingStrategy::size(), read once per block when it is enqueued (inlined, integer).
pub trait ByteLen { fn byte_len(&self) -> usize; }
impl<T> ByteLen for Vec<T>   { fn byte_len(&self) -> usize { self.len() * size_of::<T>() } }
impl<T> ByteLen for Box<[T]> { fn byte_len(&self) -> usize { self.len() * size_of::<T>() } }

/// Where a buffer lives. Only host-visible memory can be dereferenced by CPU stages, so a
/// non-mappable device buffer cannot reach a CPU stage: that is a compile error.
pub trait Memory: Send + Sync + 'static { const KIND: MemoryKind; }
pub trait HostVisible: Memory {}
pub struct Host; // impl Memory + HostVisible

/// A fixed-capacity byte buffer that goes back to its pool on Drop.
/// It plays the role of the WHATWG BYOB buffer and of FutureSDR's "circuit" buffer.
pub struct Buf<M: Memory = Host> { ptr: NonNull<u8>, len: usize, cap: usize, home: PoolHome<M> }
impl<M: HostVisible> Deref for Buf<M> { type Target = [u8]; /* .. */ }
impl<M: HostVisible> DerefMut for Buf<M> { /* .. */ }
impl<M: Memory> Buf<M> {
    pub fn set_len(&mut self, n: usize);           // WHATWG respond(bytesWritten)
    pub fn capacity(&self) -> usize;
    pub fn device_addr(&self) -> Option<u64>;      // physical/IOVA address for DMA descriptors
}
impl<M: HostVisible> Buf<M> {                      // typed sample views (bytemuck-style Pod)
    pub fn as_pod<T: Pod>(&self) -> &[T];
    pub fn as_pod_mut<T: Pod>(&mut self) -> &mut [T];
}

/// A finite set of equal-sized buffers. When it runs out, that is backpressure: the buffers are credits.
pub trait BlockPool<M: Memory = Host>: Send + Sync + 'static {
    fn block_bytes(&self) -> usize;
    fn capacity(&self) -> usize;
    fn available(&self) -> usize;
    fn try_acquire(&self) -> Option<WritableBlock<Buf<M>>>;
    fn poll_acquire(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<Buf<M>>>; // woken when a buffer returns
}
```

Generic `T` payloads such as `Vec<f32>` or `u64` keep working everywhere except on device edges, which require `Buf<Dma>`.

**Implementation option, tested in E6:** pool-backed `SharedBlock<Buf>` can reuse its refcount allocation through an intrusive header, instead of calling `Arc::new` per block. Today's `recycle` source still allocates one `Arc` per block. The public API would not change.

### 1.2 Processor roles: sync and async

All async traits use stable RPITIT with an explicit `+ Send`. That needs no nightly and no return-type notation, and there is **no `Box<dyn Future>` per block**. Every pipe future is monomorphized once at spawn.

```rust
pub type Result<T, E = StreamError> = core::result::Result<T, E>;
#[derive(Clone)] pub struct Reason(Arc<dyn std::error::Error + Send + Sync>); // composite for tee cancel

pub trait Source: Send + 'static {
    type Out: Send + Sync + 'static;
    /// pull() may block the thread (file read, SDR driver). The pipe then gets a dedicated thread.
    const BLOCKING: bool = false;
    fn start(&mut self, _ctl: &mut Ctl<'_, Self::Out>) -> Result<()> { Ok(()) }
    /// Called only while every downstream queue of this pipe has desired_size > 0, the pipe's
    /// stash is empty and output pool credits exist. For an on_demand queue, a reader must also be waiting.
    fn pull(&mut self, ctl: &mut Ctl<'_, Self::Out>) -> Result<Pull>;
    fn cancel(&mut self, _reason: &Reason) {}
}
pub enum Pull { More, Done, /* AsyncSource only: */ Pending }

pub trait Transform: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    /// Runs before the first chunk, including when the node is inserted at runtime.
    /// ctl.info() holds the upstream's sticky stream info. Returning Err refuses: an edit is rolled back.
    fn start(&mut self, _ctl: &mut Ctl<'_, Self::Out>) -> Result<()> { Ok(()) }
    fn transform(&mut self, chunk: Chunk<'_, Self::In>, ctl: &mut Ctl<'_, Self::Out>) -> Result<()>;
    /// Upstream closed (v0.2 finish), or the node is being removed with Removal::Drain.
    fn flush(&mut self, _ctl: &mut Ctl<'_, Self::Out>) -> Result<()> { Ok(()) }
    /// Downstream cancelled, the graph aborted, or the node is removed with Removal::Discard.
    fn cancel(&mut self, _reason: &Reason) {}
    fn requirements(&self) -> Requirements { Requirements::default() }
    fn name(&self) -> &'static str { core::any::type_name::<Self>() }
}

pub trait Sink: Send + 'static {
    type In: Send + Sync + 'static;
    const BLOCKING: bool = false;
    fn start(&mut self, _info: &Info) -> Result<()> { Ok(()) }
    fn write(&mut self, chunk: Chunk<'_, Self::In>) -> Result<()>;
    fn close(&mut self) -> Result<()> { Ok(()) }
    fn abort(&mut self, _reason: &Reason) {}
}

pub trait AsyncSource: Send + 'static {
    type Out: Send + Sync + 'static;
    /// Some("tokio") if the processor uses that runtime's I/O or timers. Placement is checked at build time.
    const REACTOR: Option<&'static str> = None;
    fn start(&mut self, _ctl: &mut AsyncCtl<'_, Self::Out>) -> impl Future<Output = Result<()>> + Send { async { Ok(()) } }
    fn pull(&mut self, ctl: &mut AsyncCtl<'_, Self::Out>) -> impl Future<Output = Result<Pull>> + Send;
    fn cancel(&mut self, _reason: Reason) -> impl Future<Output = ()> + Send { async {} }
}

pub trait AsyncTransform: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    const REACTOR: Option<&'static str> = None;
    fn start(&mut self, _ctl: &mut AsyncCtl<'_, Self::Out>) -> impl Future<Output = Result<()>> + Send { async { Ok(()) } }
    /// The chunk stays borrowed from its queue slot for the whole call: the reader's cursor does
    /// not pass it until the future completes. No refcount is touched. As in WHATWG, the chunk
    /// counts as queued until the call completes.
    fn transform(&mut self, chunk: Chunk<'_, Self::In>, ctl: &mut AsyncCtl<'_, Self::Out>)
        -> impl Future<Output = Result<()>> + Send;
    fn flush(&mut self, _ctl: &mut AsyncCtl<'_, Self::Out>) -> impl Future<Output = Result<()>> + Send { async { Ok(()) } }
    fn cancel(&mut self, _reason: Reason) -> impl Future<Output = ()> + Send { async {} }
}

pub trait AsyncSink: Send + 'static {
    type In: Send + Sync + 'static;
    const REACTOR: Option<&'static str> = None;
    fn write(&mut self, chunk: Chunk<'_, Self::In>) -> impl Future<Output = Result<()>> + Send;
    fn close(&mut self) -> impl Future<Output = Result<()>> + Send { async { Ok(()) } }
    fn abort(&mut self, _reason: Reason) -> impl Future<Output = ()> + Send { async {} }
}

/// For devices that keep several blocks in flight (DMA engines, GPU queues, io_uring).
/// The framework owns the loop. It submits while input, window and credits allow, and forwards
/// completions in order. The implementor never blocks. This standardizes FutureSDR's ad-hoc Zynq H2D/D2H pattern.
pub trait PipelinedTransform: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    fn start(&mut self, _info: &Info) -> Result<()> { Ok(()) }
    fn max_in_flight(&self) -> usize;
    /// Extra resources needed before the next submit (e.g. an output DMA buffer credit).
    fn poll_capacity(&mut self, _cx: &mut Context<'_>) -> Poll<Result<()>> { Poll::Ready(Ok(())) }
    fn submit(&mut self, input: SharedBlock<Self::In>) -> Result<()>;
    /// Called only while blocks are in flight. Returns the oldest completion.
    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<Self::Out>>>;
    fn cancel(&mut self, _reason: &Reason) {}
}

#[derive(Clone, Copy, Default)]
pub struct Requirements {   // merged from both ends at build time and at every runtime insertion
    pub min_block_bytes: usize, pub max_block_bytes: usize, pub block_multiple: usize,
    pub held_blocks: usize, // blocks this node may keep past transform(); used to size pools against deadlock
}
```

**Placement rule (async at the edges, sync in the middle):**
- An async processor or a `PipelinedTransform` is always the **head** of its pipe (an async sink is its tail).
- Any number of sync transforms can be fused after it in the same task.
- A pipe never contains two async processors. Each async node therefore costs one queue hop, which is cheap next to the I/O or device latency it exists to hide.
- This also avoids FutureSDR's pitfall where awaiting inside `work()` blocks control messages ([#200](https://github.com/FutureSDR/FutureSDR/issues/200)):
  - Segment edits never wait on the async head, because the segment lock is never held across an await.
  - `stop`/abort is `select`ed against the head future and drops it.
  - Only splices of that pipe's own input wait for the in-flight call.

**Convenience adapters:** `transform_fn(|chunk, ctl| ..)`, `sink_fn(..)`, `source_iter(iter)` and `Compat<P: v0_2::Processor>`, so v0.2 processors compile unchanged.

### 1.3 Chunks and controllers

```rust
/// What a processor receives. Same as v0.2 Input: borrowed from a queue slot or from a fan-out
/// sibling (no refcount traffic), or owned (last consumer, so into_writable can move without copying).
pub struct Chunk<'a, T> { /* Owned(SharedBlock<T>) | Borrowed(&'a SharedBlock<T>), seq: u64 */ }
impl<'a, T> Chunk<'a, T> {
    pub fn block(&self) -> &SharedBlock<T>;
    pub fn into_shared(self) -> SharedBlock<T>;
    pub fn into_writable(self) -> WritableBlock<T> where T: Clone;
    pub fn seq(&self) -> u64;   // port-local sequence number; runtime edits report their switch point in it
}
impl<T> Deref for Chunk<'_, T> { type Target = T; /* .. */ }

/// The TransformStreamDefaultController merged with the v0.2 Emitter.
pub struct Ctl<'a, T> { /* outputs subtree, pipe context, info, pool */ }
impl<T: Send + Sync + 'static> Ctl<'_, T> {
    pub fn enqueue(&mut self, block: SharedBlock<T>);          // never blocks (see section 3.2)
    pub fn enqueue_writable(&mut self, block: WritableBlock<T>);
    pub fn forward(&mut self, chunk: Chunk<'_, T>);             // pass through without touching data or refcount
    pub fn desired_size(&self) -> isize;                        // bytes; minimum over this node's boundary queues
    pub fn lend(&mut self) -> Option<WritableBlock<T>>;         // BYOB: a buffer from the output pool, if one is wired
    pub fn info<I: Any + Send + Sync>(&self) -> Option<&I>;    // sticky upstream info (rate, format, block size)
    pub fn set_info<I: Any + Send + Sync>(&mut self, info: I); // in-band and ordered with data; replayed to nodes inserted later
    pub fn terminate(&mut self);                                // close downstream, cancel upstream
    pub fn is_connected(&self) -> bool;
}
/// AsyncCtl offers the same plus awaitable capacity. Blocks enqueued by an async head go into a
/// one-chunk head buffer, which the pipe drains into the fused segment between polls.
pub struct AsyncCtl<'a, T> { /* .. */ }
impl<T: Send + Sync + 'static> AsyncCtl<'_, T> {
    pub fn ready(&mut self) -> impl Future<Output = Result<()>> + Send + '_;
    pub fn lend_async(&mut self) -> impl Future<Output = Result<WritableBlock<T>>> + Send + '_;
    // + enqueue, forward, desired_size, info, set_info, terminate
}
```

### 1.4 Queues: strategy, writer, reader, tee

```rust
#[derive(Clone, Copy, Debug)]
pub struct QueuingStrategy {
    /// desired_size = high_water_bytes - queued_bytes, where queued_bytes counts the bytes
    /// between the writer and the slowest gating reader, including blocks still being processed.
    pub high_water_bytes: usize,
    pub max_blocks: usize,      // hard slot cap (ring capacity, power of two); also bounds tiny blocks
    pub min_blocks: usize,      // never "full" below this many blocks: keeps batching alive with big blocks
                                // (must be >= 2 * RELEASE_EVERY = 32)
    pub low_water_bytes: usize, // hysteresis: a waiting writer wakes when queued <= this (default hwm/2)
    pub wake_batch: usize,      // a parked reader wakes once this many blocks wait (today's Block{batch})
}
impl QueuingStrategy {
    pub const fn bytes(high_water: usize) -> Self;  // max_blocks 4096, min_blocks 64
    pub const fn blocks(n: usize) -> Self;          // CountQueuingStrategy == v0.2 `depth`
    pub const fn on_demand() -> Self;               // HWM 0: the source is pulled only while a reader waits
}
impl Default for QueuingStrategy { fn default() -> Self { Self::bytes(4 << 20) } } // = 1024 x 4 KiB, today's depth

/// Producer half (WritableStreamDefaultWriter). Built-in queues are enum-dispatched; backend
/// queues arrive as Box<dyn RawWriter<T>>, costing one virtual call per block.
pub struct Writer<T> { /* .. */ }
impl<T: Send + Sync + 'static> Writer<T> {
    pub fn desired_size(&self) -> Option<isize>;            // None = errored or cancelled
    pub fn ready(&mut self) -> Ready<'_, T>;               // Future; resolves on the <=0 -> >0 transition (with hysteresis)
    pub fn ready_blocking(&mut self) -> Result<()>;        // same signal; spins per WaitStrategy, then parks
    pub fn try_write(&mut self, b: SharedBlock<T>) -> core::result::Result<(), TryWriteError<T>>;
    pub async fn write(&mut self, b: SharedBlock<T>) -> Result<()>;      // ready().await + try_write
    pub fn write_blocking(&mut self, b: SharedBlock<T>) -> Result<()>;
    pub fn lend(&mut self) -> Option<WritableBlock<T>>;     // BYOB from the queue's pool (DMA memory for H2D)
    pub async fn lend_async(&mut self) -> Result<WritableBlock<T>>;
    pub fn lend_blocking(&mut self) -> Result<WritableBlock<T>>;
    pub fn close(self) -> Closing;                          // in-band Close; Closing: wait() / IntoFuture
    pub fn abort(self, reason: Reason);                     // drops queued blocks, errors the readers
}
// impl futures_sink::Sink<SharedBlock<T>> for Writer<T>  (poll_ready = writer.ready, start_send = write)

/// Consumer half (ReadableStreamDefaultReader). Holding the Reader means holding the lock.
pub struct Reader<T> { /* .. */ }
impl<T: Send + Sync + 'static> Reader<T> {
    /// Hot path: borrow up to `max` blocks in place. `f` may break early.
    pub fn read_batch(&mut self, max: usize, f: impl FnMut(Chunk<'_, T>) -> ControlFlow<()>) -> ReadState;
    pub fn poll_readable(&mut self, cx: &mut Context<'_>) -> Poll<ReadState>;
    pub fn peek(&self) -> Option<Chunk<'_, T>>;             // used by async heads: borrow across an await
    pub fn advance(&mut self);
    pub async fn read(&mut self) -> Result<Option<SharedBlock<T>>>;  // owned (+1 refcount); for user code
    pub fn read_blocking(&mut self) -> Result<Option<SharedBlock<T>>>;
    pub fn blocking_iter(&mut self) -> impl Iterator<Item = Result<SharedBlock<T>>> + '_;
    /// releaseLock: the cursor stays where it is, keeps gating the writer, and the queued blocks stay.
    pub fn release(self) -> Released<T>;
    /// This branch leaves. The writer is cancelled only once every branch has cancelled.
    pub fn cancel(self, reason: Reason);
}
impl<T> Drop for Reader<T> { fn drop(&mut self) { /* cancel(Reason::dropped()) unless released */ } }
// impl futures_core::Stream for Reader<T> (Item = Result<SharedBlock<T>>)
pub struct Released<T> { /* Send */ }
impl<T> Released<T> { pub fn acquire(self) -> Reader<T>; }   // on any thread: registers the new owner's waker

pub enum ReadState { Batch(usize), Empty, Closed, Errored(Reason), Gap { lost: u64 } }

#[derive(Clone, Copy, Debug)]
pub enum TeePolicy {
    /// The slowest gating branch sets the pace (today's broadcast ring). Default.
    Lockstep,
    /// The branch never slows the others. It gets its own bounded side queue fed by a refcount
    /// clone of every `every`-th block, and sees ReadState::Gap when it falls behind.
    Lossy { capacity: usize, every: u32 },
    /// Lockstep, but a branch that has gated the writer for longer than `after` is asked to
    /// leave at its next batch boundary and sees Errored(Overrun).
    DetachAfter(Duration),
}

/// Backend-supplied transport, such as a host-to-device DMA queue.
pub trait RawWriter<T>: Send {
    fn try_write(&mut self, b: SharedBlock<T>) -> core::result::Result<(), SharedBlock<T>>;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;
    fn desired_size(&self) -> Option<isize>;
    fn poll_lend(&mut self, _cx: &mut Context<'_>) -> Poll<Option<WritableBlock<T>>> { Poll::Ready(None) }
    fn close(&mut self);
    fn abort(&mut self, reason: Reason);
}
pub trait RawReader<T>: Send {
    fn read_batch(&mut self, max: usize, f: &mut dyn FnMut(Chunk<'_, T>) -> ControlFlow<()>) -> ReadState;
    fn poll_readable(&mut self, cx: &mut Context<'_>) -> Poll<ReadState>;
    fn peek(&self) -> Option<Chunk<'_, T>>;
    fn advance(&mut self);
    fn cancel(&mut self, reason: Reason);
    /// Returns None if this transport cannot hand its position to another reader.
    /// Runtime splices on such a queue are then refused with NotSpliceable.
    fn release(self: Box<Self>) -> Option<Box<dyn RawReader<T>>>;
}
```

### 1.5 Pipes and segments: the unit of execution

A **pipe** has three parts: one input, one fused segment, and its outputs.
- **Input**: an edge reader, a sync `Source`, an `AsyncSource`, an `AsyncTransform` head over an edge reader, or a `PipelinedTransform` head.
- **Segment**: a typed tree of boxed sync stages. It is today's `Box<dyn Downstream<T>>` tree, but **without a mutex per stage**. The whole tree sits behind one `Arc<parking_lot::Mutex<Segment>>`, which the pipe takes **once per batch**.
- **Outputs**: boundary writers. Each has a stash that holds at most the outputs of one input chunk.

```rust
// Internal, shown for cost reasoning.
trait StageIn<T>: Send {                       // v0.2 Downstream<T> minus the per-stage lock
    fn push(&mut self, chunk: Chunk<'_, T>, cx: &mut PipeCx);
    fn flush(&mut self, cx: &mut PipeCx);
    fn as_any_mut(&mut self) -> &mut dyn Any;  // runtime edits downcast to the typed outs Vec, once per edit
}
struct Node<P: Transform> { p: P, id: NodeId, outs: SmallVec<[Box<dyn StageIn<P::Out>>; 2]> }
struct WriterOut<T> { w: Writer<T>, stash: VecDeque<SharedBlock<T>> }   // stash is usually empty

// Pseudo-code of the pipe loop. Async backends call it directly; thread backends call it through run_blocking.
fn poll_run(&mut self, cx: &mut Context<'_>) -> Poll<PipeExit> {
    loop {
        if self.inbox.pending.load(Relaxed) { self.apply_inbox()?; }   // queue-level edits, stop: 1 load per batch
        ready!(self.outputs.poll_drain_stash(cx));                     // only does work when a stash is non-empty
        ready!(self.outputs.poll_ready(cx));                           // cached limit; reload cursors only when hit
        let mut seg = self.segment.lock();                             // 1 uncontended lock per batch
        let st = self.input.read_batch(BATCH, |chunk| {
            seg.push(chunk, &mut self.outputs);                        // fused sync stages, data read in place
            if self.outputs.stashed() { Break(()) } else { Continue(()) }
        });
        if self.editor_waiting() { MutexGuard::unlock_fair(seg) } else { drop(seg) }
        match st {
            ReadState::Batch(n) => if self.spend(n) { cx.waker().wake_by_ref(); return Poll::Pending }, // coop yield
            ReadState::Empty    => ready!(self.input.poll_readable(cx)),   // check, register waker, check again
            ReadState::Closed   => return self.finish(),                  // flush stages in topological order, close writers
            ReadState::Errored(r) => return self.abort(r),                // pipeTo propagation rules (section 3.5)
            ReadState::Gap { lost } => self.segment.lock().note_gap(lost),
        }
    }
}
```

- Panics are caught once per batch (`catch_unwind`, free on the non-panicking path) and reported as `PipeExit::Panicked`. They then propagate as an abort.
- `with_processor` and fused edits take the same segment lock. That puts them exactly between batches, so no chunk is inside the segment. This is GStreamer's STREAM_LOCK / IDLE probe with **zero added hot-path cost**.

### 1.6 Graph builder (the DAG at construction)

```rust
pub struct GraphBuilder { /* RefCell<Topology>: nodes, typed ports (TypeId + name), edges, backends */ }
#[derive(Clone)] pub struct BackendRef(Arc<dyn Backend>);
#[must_use] pub struct Readable<'g, T> { g: &'g GraphBuilder, port: PortId, _t: PhantomData<fn() -> T> } // move-only: the build-time lock
#[must_use] pub struct Queued<'g, T>   { /* an edge (queue) not yet assigned to a reader pipe */ }
#[derive(Clone, Copy)] pub struct NodeRef<P>  { id: NodeId, _p: PhantomData<fn() -> P> }
#[derive(Clone, Copy)] pub struct EdgeRef<T>  { edge: EdgeId, reader: u16, _t: PhantomData<fn() -> T> }
#[derive(Clone, Copy)] pub struct SpliceRef<T>{ at: PortId, _t: PhantomData<fn() -> T> }   // any point where T flows

impl GraphBuilder {
    pub fn new() -> Self;                                         // default backend: Threads
    pub fn backend<B: Backend>(&self, b: B) -> BackendRef;
    pub fn from_source<S: Source>(&self, s: S) -> Readable<'_, S::Out>;
    pub fn from_async_source<S: AsyncSource>(&self, s: S, on: &BackendRef) -> Readable<'_, S::Out>;
    /// An external producer: user code writes from sync or async code.
    pub fn writable<T: Send + Sync + 'static>(&self, s: QueuingStrategy) -> (Readable<'_, T>, WritableStream<T>);
    /// v0.2 push semantics: write_blocking runs the fused segment on the caller's thread (HWM 0).
    pub fn writable_inline<T: Send + Sync + 'static>(&self) -> (Readable<'_, T>, WritableStream<T>);
    pub fn merge<T: Send + Sync + 'static, const N: usize>(&self, inputs: [Queued<'_, T>; N],
        policy: MergePolicy, on: &BackendRef) -> Readable<'_, T>;  // closes when all inputs have closed
    pub fn start(self) -> core::result::Result<RunningGraph, BuildError>;
}
impl<'g, T: Send + Sync + 'static> Readable<'g, T> {
    pub fn pipe_through<X: Transform<In = T>>(self, x: X) -> Readable<'g, X::Out>;                 // fused, no queue
    pub fn pipe_through_ref<X: Transform<In = T>>(self, x: X) -> (NodeRef<X>, Readable<'g, X::Out>);
    pub fn tee<const N: usize>(self) -> [Readable<'g, T>; N];        // fused fan-out (borrowed chunks, as in v0.2)
    pub fn queue(self, s: QueuingStrategy) -> Queued<'g, T>;          // the only way to create a queue
    pub fn pipe_to<S: Sink<In = T>>(self, s: S, o: PipeOptions) -> NodeRef<S>;
    pub fn splice_ref(&self) -> SpliceRef<T>;
    pub fn into_stream(self, s: QueuingStrategy) -> ReadableStream<T>; // an external consumer (sync or async)
    pub fn discard(self);                                             // explicit; dropping an unconsumed port is a build error
}
impl<'g, T: Send + Sync + 'static> Queued<'g, T> {
    pub fn tee<const N: usize>(self, p: TeePolicy) -> [Queued<'g, T>; N];   // N readers on one ring
    pub fn on(self, b: &BackendRef) -> Readable<'g, T>;                      // a new pipe on b reads this queue
    pub fn pipe_through_async<X: AsyncTransform<In = T>>(self, x: X, on: &BackendRef) -> Readable<'g, X::Out>;
    pub fn pipe_through_device<X: PipelinedTransform<In = T>>(self, x: X, on: &BackendRef) -> Readable<'g, X::Out>;
    pub fn pipe_to_async<S: AsyncSink<In = T>>(self, s: S, on: &BackendRef, o: PipeOptions) -> NodeRef<S>;
    pub fn edge_ref(&self) -> EdgeRef<T>;                                    // a handle for runtime taps and splices
}
```

**Properties of the builder:**
- **Typed edges at compile time.** `pipe_through` only accepts `X: Transform<In = T>`.
- **Cycle-free by construction.** Every node consumes ports that already exist and produces new ones. No API connects backwards.
- **WHATWG locking enforced by moves.** A `Readable` can be consumed once; fan-out is only possible through an explicit `tee`.

**What `start()` checks:**
- No dropped, unconsumed ports.
- Each processor's `BLOCKING` and `REACTOR` against its backend's `Caps`.
- `Requirements` merged across every edge. A conflict is an error, which addresses FutureSDR's #195.
- Pool capacity at least the sum of `held_blocks`, plus queue `min_blocks`, plus stash, so pool-starvation deadlocks are caught up front.
- Every async or device head sits at the head of a pipe.

### 1.7 Backend traits

```rust
pub trait Backend: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn caps(&self) -> Caps;
    /// Run `pipe` until poll_run returns Ready, polling again whenever its waker fires.
    /// Called at start and for every pipe a runtime edit creates. Completion and panics are
    /// reported by the pipe itself, so backends return nothing but spawn errors.
    fn spawn(&self, pipe: Pipe) -> core::result::Result<(), BackendError>;
    /// Optionally supply the queue for blocks crossing into (Inbound) or out of (Outbound) this
    /// backend from `peer`. None means the generic ring v3 is used.
    fn make_edge(&self, _peer: &dyn Backend, _dir: EdgeDir, _spec: &EdgeSpec)
        -> Option<core::result::Result<ErasedEdge, BackendError>> { None }
}
pub struct Caps { pub blocking_ok: bool, pub reactor: Option<&'static str>, pub memory: &'static [MemoryKind] }
pub struct EdgeSpec { pub item: TypeId, pub item_name: &'static str, pub strategy: QueuingStrategy,
                      pub max_readers: usize, pub tee: TeePolicy, pub requirements: Requirements }
/// Downcast to (Box<dyn RawWriter<T>>, Vec<Box<dyn RawReader<T>>>) after a TypeId check.
pub struct ErasedEdge(Box<dyn Any + Send>);

/// Opaque and poll-driven. A backend never sees processors, segments, tee policies or edits.
pub struct Pipe { /* Box<dyn RunPipe>: one virtual call per poll, not per block */ }
impl Pipe {
    pub fn id(&self) -> PipeId;
    pub fn is_blocking(&self) -> bool;
    pub fn reactor(&self) -> Option<&'static str>;
    pub fn poll_run(&mut self, cx: &mut Context<'_>) -> Poll<PipeExit>;   // up to `budget` blocks per call
    pub fn set_budget(&mut self, blocks: u32);                           // cooperative yield on async executors
    pub fn set_async_spin(&mut self, d: Duration);                       // bounded spin before returning Pending (E2)
    /// For thread-like backends: Spin/Yield poll without registering wakers; Block spins with
    /// Backoff, then registers a thread-unpark Waker and parks (today's protocol).
    pub fn run_blocking(self, wait: WaitStrategy) -> PipeExit;
}
```

### 1.8 Running graph and control handle

```rust
pub struct RunningGraph { /* Arc<GraphShared>: shadow Topology (Mutex), pipe inboxes and wakers, segment locks */ }
impl RunningGraph {
    pub fn handle(&self) -> GraphHandle;                                      // Clone + Send + Sync
    pub fn join(self) -> core::result::Result<Report, GraphError>;            // sync driver
    pub async fn join_async(self) -> core::result::Result<Report, GraphError>;// async driver
}
impl Report { pub fn take<P: 'static>(&mut self, n: NodeRef<P>) -> Option<P>; } // final processor state

impl GraphHandle {
    pub fn tap<T: Send + Sync + 'static>(&self, at: impl Into<SpliceRef<T>>, policy: TeePolicy,
        build: impl FnOnce(&GraphBuilder, Queued<'_, T>) + Send) -> core::result::Result<Edit, EditError>;
    pub fn insert<T, X>(&self, at: impl Into<SpliceRef<T>>, x: X, place: Placement)
        -> core::result::Result<(Edit, NodeRef<X>), EditError>
        where T: Send + Sync + 'static, X: Transform<In = T, Out = T>;
    pub fn insert_async<T, X>(&self, at: EdgeRef<T>, x: X, on: &BackendRef, out: QueuingStrategy)
        -> core::result::Result<(Edit, NodeRef<X>), EditError>
        where T: Send + Sync + 'static, X: AsyncTransform<In = T, Out = T>;
    /// Built from config or a plugin: TypeIds are checked against the topology before any pipe is touched.
    pub fn insert_dyn(&self, at: PortId, x: DynTransform, place: Placement) -> core::result::Result<Edit, EditError>;
    pub fn remove(&self, node: NodeId, how: Removal) -> core::result::Result<Edit, EditError>; // In == Out nodes only
    pub fn cancel_branch<T>(&self, at: EdgeRef<T>, reason: Reason) -> core::result::Result<Edit, EditError>;
    pub fn with_processor<P: 'static, R>(&self, n: NodeRef<P>, f: impl FnOnce(&mut P) -> R)
        -> core::result::Result<R, EditError>;                             // takes the segment lock (between batches)
    pub fn stop(&self, how: Stop) -> Edit;                                 // Stop::Drain | Stop::Abort(Reason)
    pub fn describe(&self) -> TopologySnapshot;
}
#[must_use] pub struct Edit { /* oneshot */ }
impl Edit { pub fn wait(self) -> core::result::Result<Applied, EditError>;
            pub fn wait_timeout(self, d: Duration) -> core::result::Result<Applied, EditError>; }
impl IntoFuture for Edit { type Output = core::result::Result<Applied, EditError>; /* .. */ }
pub struct Applied { pub switch_seq: u64, pub latency: Duration }
pub enum Placement {
    Upstream,                                              // fused before the queue writer: every branch sees X
    Downstream,                                            // fused at the head of this branch's reader pipe (default, cheapest)
    Pipe { backend: BackendRef, out: QueuingStrategy },   // its own pipe with a new queue in front of the old reader
}
pub enum Removal { Drain, Discard }
pub enum EditError { TypeMismatch { at: String, expected: &'static str, found: &'static str },
    Requirements(String), Backend(String), NoReaderSlot { edge: EdgeId, max_readers: usize },
    NotSpliceable(&'static str), StreamClosed, NodeGone, StartFailed(StreamError), Timeout }
```

---

## 2. How each requirement is met

### R1: Sync and async support

| | Sync | Async |
|---|---|---|
| Writing a processor | `Source`, `Transform`, `Sink`: plain methods returning `Result` | `AsyncSource`, `AsyncTransform`, `AsyncSink` (RPITIT, no boxing). Devices use `PipelinedTransform` (poll-based) |
| Where it runs | Fused into any pipe on any backend. A `BLOCKING` one gets a dedicated thread (or `spawn_blocking` on tokio) | At the head (or tail) of its own pipe. The pipe runs on tokio, or on a plain thread via `run_blocking` (polled with a thread-unpark Waker), unless `REACTOR` pins it to one runtime |
| Feeding data in | `WritableStream::get_writer()`, then `write_blocking` / `lend_blocking` | `write().await`, `lend_async().await`, `futures::Sink` |
| Taking data out | `ReadableStream::get_reader()`, then `read_blocking`, `blocking_iter()` | `read().await`, `futures::Stream` |
| Running the graph | `g.start()?` then `running.join()` | `g.start()?` then `running.join_async().await` |
| Runtime edits | `handle.insert(..)?.wait()` | `handle.insert(..)?.await` |

- **One readiness primitive serves both modes:** `poll_ready` / `poll_readable` over `core::task::Waker`. Blocking calls are a spin, then park on a thread-unpark Waker.
- The core crate depends only on `core::task`. tokio is an optional backend crate or feature.
- External endpoints are zero-copy. FutureSDR's `ChannelSource` copies every chunk into a `Box<[T]>`; here user code writes `SharedBlock`s or pool buffers straight into the ring.

### R2: Backpressure

Covered in section 3. In short:
- One `desired_size` per queue, in bytes, with hard slot and floor limits.
- The pipe gates reads and pulls on every output's `desired_size > 0`.
- Pools act as credits.
- Async drivers await it, sync drivers block on it, and both use the same signal.

### R3: DAG at construction, plus runtime insertion

**Construction** uses the builder in section 1.6: typed, cycle-free by construction, validated at `start()`.

**Runtime.** Every runtime edit has a **switch point `s`**: a port-local sequence number. Blocks with `seq < s` follow the old route entirely, and blocks with `seq >= s` follow the new route entirely. Guarantees for every edit except an explicit `Removal::Discard` or `Stop::Abort`:
- Every block reaches every pre-existing downstream **exactly once**.
- **Per-branch FIFO order** is preserved.
- **Backpressure never lapses**, because the cursor slot gating the writer is transferred, never freed, during a switch.

| Edit | Applied by, and where | Switch point `s` | In-flight blocks |
|---|---|---|---|
| `insert` into a fused segment (a SpliceRef inside a segment, or `Placement::Upstream`/`Downstream`) | The handle's thread, holding the owning pipe's segment lock. The pipe released it between batches, so no chunk is inside the segment. The pipe sees the editor flag and unlocks fairly, so the wait is at most one batch | Sequence number of the next chunk to reach that point | Outputs already in the pipe's stash or in downstream queues are older than `s` and drain first. X sees exactly the chunks `>= s` |
| `insert` with `Placement::Pipe` on queue edge E (A → E → B) | (1) Validate. (2) Spawn P_X, with no input yet, and run `X.start(info)`; on Err the edit fails and nothing changes. (3) Message B's inbox: at a batch boundary B swaps its input to E2 (P_X's output) and sends its E reader to P_X as `Released`. (4) P_X calls `acquire()` and resumes at `s` | B's cursor on E when it releases | Blocks `s..published` stay in E and are read once, by P_X. A stays gated by the same cursor slot throughout. B's stash (outputs `< s`) drains first |
| `tap(E)` | The pipe owning E's writer, at its next write. For an external writer, at its next write or close. The producer applies the join itself: it sets `cursor[k] = next` before publishing anything new, so there is no race with the overwrite check. A lock-free joiner-side protocol is possible but needs a loom proof (E4) | The writer's next sequence number | None. The tap sees exactly `>= s`. Under Lockstep it gates the writer from `s` on; under Lossy it never does |
| `tap(SpliceRef)` in a segment | Segment lock. A new fused branch: a sink, or `queue(..)` plus a new pipe | Next chunk | None |
| `remove(X, Drain)`, fused | Segment lock. `X.flush()` runs, then X's outputs are reconnected to X's input | Next chunk | X's buffered state is emitted before any chunk `>= s` passes |
| `remove(X, Discard)`, fused | Segment lock. `X.cancel(reason)` runs | Next chunk | X's internal state is dropped (documented). Queue contents are unaffected |
| `remove` of P_X (inverse splice) | P_X, at a boundary: releases its E reader at `s`, flushes X into E2, writes an **in-band `Handover(Released)` marker** into E2, and exits. When B reads the marker it swaps its input back to E at `s` | P_X's cursor on E | E2 contents (`< s`, plus the flush) reach B before the marker. This is the GStreamer serialized-event / Flink barrier idea, and it is why ring items become `Data | Marker` |
| `cancel_branch` | The reader's pipe | — | That branch's unread blocks leave its view. Other branches are unaffected. The writer is cancelled only once all branches are gone (composite `Reason`) |
| `stop(Drain)` / `stop(Abort)` | Sources close, or every edge aborts | — | Drain processes everything queued. Abort drops it |

**Type checking at insertion time:**
- **Static.** `EdgeRef<T>` and `SpliceRef<T>` are `Copy` handles that carry `T` from build time, so `insert::<T, X: Transform<In = T, Out = T>>` is checked by the compiler.
- **Dynamic.** `DynTransform::new(x)` records `TypeId` and type names for `In` and `Out`. `insert_dyn` compares them with the shadow topology **before any pipe is contacted** and returns `TypeMismatch { expected, found }`. The actual splice downcasts `as_any_mut()` to `SmallVec<[Box<dyn StageIn<T>>; 2]>`; a second mismatch there returns the same error rather than panicking.
- **Also checked before applying:**
  - `Requirements` merged with the edge's; for example, X needs a block multiple of 8 KiB but the edge carries 4 KiB blocks.
  - Backend caps: a `BLOCKING` X cannot go onto tokio.
  - A free reader slot on the edge, for taps (`max_readers`, default 8).
  - X's `start()`, which receives the edge's sticky `Info`.

**Where insertion is refused:**
- **Type-changing inserts**, where X is `T → U` and the downstream consumes `T`. That is a replace of the downstream, deferred to v2.
- **Inside an async head or a `PipelinedTransform`.** These are atomic; insert before or after them.
- **Device-internal edges** whose `RawReader::release` returns None (`NotSpliceable`).
- **Closed streams** (`StreamClosed`).
- **`Placement::Upstream` on a user-owned `WritableStream`.** The edit cannot run code on the user's thread.
- **Cycles.** These cannot be expressed with the API.

**Edits are serialized.** The shadow topology mutex serializes edits. Each edit validates on a copy and commits only after `Applied`.

**Latency of an edit:**
- Fused edits wait for at most one batch.
- Queue splices wait for one batch, plus a wake of the parked pipe (the inbox send wakes its Waker), plus spawning the new pipe. A thread spawn takes tens of µs.

### R4: Extensible backends

Covered in section 4. A backend implements `spawn(Pipe)`. Optionally it also supplies queues (`make_edge` with `RawWriter`/`RawReader`), memory (`Memory` + `BlockPool`), and device processors (`PipelinedTransform`).
- Executor, transport and logic are orthogonal, mirroring FutureSDR's three-way split.
- Pipes are poll-based, so one `Pipe` type runs unchanged on a dedicated thread, a thread pool, tokio, or a device executor driven by IRQs.

---

## 3. Backpressure semantics

**3.1 One number, in bytes.**
- `desired_size = high_water_bytes - queued_bytes`, where queued bytes are those written but not yet released by the slowest *gating* reader. A block a reader is still processing counts, as WHATWG counts an in-flight write.
- `max_blocks` is a hard cap and `min_blocks` is a floor.
- A single block larger than the HWM is admitted into an empty queue, and `desired_size` goes negative. Giant blocks therefore cannot deadlock.
- Why bytes: 4 MiB is 1024 × 4 KiB or 64 × 64 KiB. Today's 1024 slots allow up to 64 MiB of lag at 64 KiB. Prompt freeing bounds memory to the actual lag, but that lag is bounded by slots, not bytes. A byte HWM gives a memory and latency bound that does not depend on block size.
- `QueuingStrategy::blocks(n)` keeps count semantics.
- **Cost of byte accounting.** The producer stores a cumulative byte offset inside each slot's existing `CachePadded` line, which it is writing anyway. It computes `queued = bytes_written - slot[min_cursor].cum` only on the slow path, where it already reloads cursors. There is no new cross-core traffic.

**3.2 Where backpressure is enforced (three levels plus pools):**
- **(a) Queue, hard.** The ring never exceeds its limits; `try_write` returns `Full`. Unlike WHATWG, `write()` always waits: no unbounded queue exists.
- **(b) Pipe, the gate.** A pipe reads or pulls its next input only when every output reports `desired_size > 0` and its stash is empty. This is WHATWG's "pipeTo does not read while dest desiredSize ≤ 0", together with `ShouldCallPull`. For an `on_demand` queue, `desired_size = pending_reads - queued`, so the source runs only when someone is waiting (HWM 0).
- **(c) Segment, soft.**
  - Inside a fused segment, `enqueue` never blocks: a sync call stack cannot suspend on an async executor.
  - A block that hits a full boundary writer goes into that writer's stash, and the read loop breaks after the current chunk.
  - So overshoot is bounded by the outputs of **one** input chunk, usually one block. Amplifying transforms (1 → 1000) are told to consult `ctl.desired_size()`.
- **(d) Pools.** Pool buffers are credits. A pipe whose output lends from a pool treats an empty pool exactly like a full queue: the effective `desired = min(queue desired, pool.available × block_bytes)`.

**3.3 Sync blocking and async awaiting use the same signal.**
- The ring stores Wakers (one `AtomicWaker` per cursor, plus one for the producer) instead of `Thread` handles.
- It keeps today's check–listen–check-again protocol: `sleeping` flag, `sleepers` count, SeqCst ordering.
- **New: the producer gets a real waiter.** Today it spins and then sleeps 20 µs when the ring is full; an async producer needs a Waker. Subscribers check `producer_waiting` when they publish their cursor (every 16 blocks, and before waiting) and swap it to false, so only one subscriber wakes it.
- **Hysteresis:**
  - The writer wakes when queued bytes fall to `low_water_bytes`.
  - Readers wake at `wake_batch`.
  - The fast path is unchanged: the writer compares against a cached limit.
- **WaitStrategy moves to the thread backend.** Spin, Yield, Block and Sleep describe how a thread idles. The queue only signals.

**3.4 Fan-out with a slow branch:**

| Policy | What a slow branch does to the others | Memory | Use for |
|---|---|---|---|
| `Lockstep` (default) | Gates all of them at its pace, bounded by the strategy | ≤ HWM | Data paths where every branch must see every block |
| `Lossy { capacity, every }` | Nothing. The branch loses blocks and sees `Gap { lost }` | ≤ capacity blocks | Probes, monitors, UI |
| `DetachAfter(d)` | Gates until it has stalled the writer for `d`, then is asked to leave at its next batch boundary (`Errored(Overrun)`) | ≤ HWM | Best-effort consumers of a live source |

- **WHATWG's default `tee()` is never offered.** There the faster branch sets the pace and the slower one buffers without limit (whatwg/streams#1235).
- **Honest caveat on `DetachAfter`.** A branch stuck *inside* a processor call cannot be evicted. It holds a borrowed slot, so evicting it would be use-after-free. Only `Lossy` isolates a branch that can block for an arbitrary time.
- **Cancel rule.** A writer is cancelled only once *all* branches have cancelled, with a composite `Reason`. One branch finishing does not stop the others; in FutureSDR it does.

**3.5 Close, abort and cancel propagation (the pipeTo rules):**

| Event | Default | Opt-out (`PipeOptions`) |
|---|---|---|
| Upstream closes | In-band `Close` after the last block; readers drain, then `flush` and `close` downstream in order | `prevent_close`: the sink stays open for a later pipe (switch destination) |
| Upstream errors | Abort downstream: queued blocks dropped, readers `Errored(reason)` | `prevent_abort`: the output writer is *released*, not aborted. Downstream drains what is queued and waits, and a runtime edit can attach a replacement upstream |
| Downstream cancels | The branch leaves; once all branches have left, upstream `cancel()`s, recursively | `prevent_cancel`: the reader is *released* (it parks, keeps gating, data accumulates) instead of cancelling. Use it when you intend to reattach |
| `CancelToken` fired | Abort downstream **and** cancel upstream with the token's reason | Same flags |

**3.6 Deliberate deviations from the spec:**
- Backpressure is hard, never advisory.
- Tee semantics differ, as above.
- There is no promise per chunk and no microtask hop. Readiness is checked once per batch.
- One queue per boundary, instead of two queues plus a handshake per TransformStream.
- Sizes are integer bytes; there is no float `queueTotalSize` and no per-chunk `size()` callback.
- Hysteresis on wakeups.
- Batched reads, so there is no "one write in flight" serialization.

---

## 4. Backends: what plugs in, and how

**Threads.** About 20 lines:

```rust
pub struct Threads { wait: WaitStrategy, pin: Option<Vec<usize>> }
impl Backend for Threads {
    fn name(&self) -> &str { "threads" }
    fn caps(&self) -> Caps { Caps { blocking_ok: true, reactor: None, memory: &[MemoryKind::Host] } }
    fn spawn(&self, pipe: Pipe) -> core::result::Result<(), BackendError> {
        let wait = self.wait;
        std::thread::Builder::new().name(format!("ds-{}", pipe.id()))
            .spawn(move || { pipe.run_blocking(wait); })?;
        Ok(())
    }
}
```

A `ThreadPool { n }` variant can poll k pipes per thread round-robin. Each pipe's Waker pushes its id onto the thread's ready queue, which is FutureSDR's FlowScheduler idea. It comes almost free because pipes are poll-based.

**Tokio.**

```rust
pub struct Tokio { handle: tokio::runtime::Handle, spin: Duration, budget: u32 }
impl Backend for Tokio {
    fn name(&self) -> &str { "tokio" }
    fn caps(&self) -> Caps { Caps { blocking_ok: false, reactor: Some("tokio"), memory: &[MemoryKind::Host] } }
    fn spawn(&self, mut pipe: Pipe) -> core::result::Result<(), BackendError> {
        if pipe.is_blocking() {   // a BLOCKING source or sink never runs on a worker thread
            self.handle.spawn_blocking(move || pipe.run_blocking(WaitStrategy::default()));
        } else {
            pipe.set_budget(self.budget);    // e.g. 128 blocks, then yield (tokio's coop budget)
            pipe.set_async_spin(self.spin);  // e.g. 1 µs bounded spin before Pending (validated in E2)
            self.handle.spawn(std::future::poll_fn(move |cx| pipe.poll_run(cx)));
        }
        Ok(())
    }
}
```

**FPGA** (Zynq-style AXI DMA with a finite pool of DMA buffers):

```rust
pub struct Dma;   // impl Memory (KIND = Dma) + HostVisible: mmap'd, coherent or cache-maintained
pub type DmaBuf = Buf<Dma>;

pub struct ZynqBackend { dev: Arc<AxiDma>, exec: DeviceExecutor /* 1 thread: epoll on UIO irq fd, polls woken pipes */ }
impl Backend for ZynqBackend {
    fn name(&self) -> &str { "zynq" }
    fn caps(&self) -> Caps { Caps { blocking_ok: false, reactor: Some("zynq"), memory: &[MemoryKind::Dma] } }
    fn spawn(&self, pipe: Pipe) -> core::result::Result<(), BackendError> { self.exec.spawn(pipe) }
    fn make_edge(&self, _peer: &dyn Backend, dir: EdgeDir, spec: &EdgeSpec)
        -> Option<core::result::Result<ErasedEdge, BackendError>> {
        match dir {
            // Into the device: the queue owns a DmaPool and lends buffers to the upstream pipe
            // (Ctl::lend / Writer::lend). The CPU producer writes straight into DMA memory.
            EdgeDir::Inbound => Some(H2dQueue::<DmaBuf>::new(self.dev.pool(spec), spec).map(ErasedEdge::new)),
            // Out of the device: DmaBuf is host-visible, so the generic ring works. A buffer returns
            // to the D2H pool when its last CPU reader drops it, which is the credit return.
            EdgeDir::Outbound => None,
        }
    }
}

pub struct FpgaFir { dma: Arc<AxiDma>, out: Arc<DmaPool>, jobs: VecDeque<DmaJob>, window: usize }
impl PipelinedTransform for FpgaFir {
    type In = DmaBuf; type Out = DmaBuf;
    fn max_in_flight(&self) -> usize { self.window }
    fn poll_capacity(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.out.poll_reserve(cx).map(Ok)      // an output buffer is a credit
    }
    fn submit(&mut self, input: SharedBlock<DmaBuf>) -> Result<()> {
        let out = self.out.take_reserved();
        self.jobs.push_back(self.dma.start(input, out)?);   // descriptors use device_addr()
        Ok(())
    }
    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<DmaBuf>>> {
        let job = self.jobs.front_mut().expect("framework polls only while in flight");
        let out = ready!(job.poll(cx))?;        // the IRQ wakes cx's waker
        self.jobs.pop_front();
        Poll::Ready(Ok(out.freeze()))
    }
}
```

- **Credits chain end to end:** H2D pool (the upstream `lend`) → in-flight window → D2H pool → downstream queue HWM.
- Each one exhausted means `Pending` with a registered Waker. Backpressure reaches the source's `pull` with no polling loops.
- A CPU stage producing `Vec<f32>` cannot connect to a `DmaBuf` input: that is a compile error. The user adds an explicit `CopyInto::<DmaBuf>` transform, so the copy is visible in the graph and never silent.

**What a backend author implements:**
1. **Required:** `Backend::{name, caps, spawn}`. This means "run a poll-able `Pipe`, and poll it again when its Waker fires".
2. **Optional:** `make_edge` plus `RawWriter<T>`/`RawReader<T>`, for a custom transport such as device queues, shared memory between processes, or the network.
3. **Optional:** a `Memory` marker and a `BlockPool` for device memory.
4. **Optional:** device processors (`PipelinedTransform`, or `AsyncTransform` with `REACTOR`). These are ordinary processors; the backend only provides the reactor they need.

**Not required of a backend:** knowing about processors, segments, tee, runtime edits, termination or panics. Those live in `Pipe` and the generic queue.

**Edits on devices:** the inbox and handover protocol is generic. A device-native edge inside the fabric returns `release() -> None`, so splices there are refused instead of silently racing.

---

## 5. Expected hot-path cost per block per hop

The memory budget per block at about 25 GB/s:

| Block size | Memory time |
|---|---|
| 4 KiB | about 160 ns |
| 16 KiB | about 650 ns |
| 64 KiB | about 2.6 µs |

| Hop | Estimate | Reasoning | Against 4 KiB |
|---|---|---|---|
| Fused sync stage (same pipe) | **3–5 ns** | v0.2 measures 12.5 ns/stage. About 8–9 ns of that is the parking_lot lock and unlock (two `lock cmpxchg`) per stage; the rest is the virtual call plus Emitter. The lock moves to once per batch | ≤ 3% |
| Pipe overhead per batch (inbox flag, segment lock, ready and stash checks, budget) | ~20–25 ns per batch, so **≈ 0.4 ns/block** at 64-block batches; 25 ns worst case with 1-block batches | One Relaxed load, one uncontended lock pair, a few branches | ≤ 1% streaming |
| Queue edge, thread → thread, Lockstep | v0.2 transport is 55 / 76 / 93 ns end to end for 1 / 4 / 8 readers (18.2 / 13.2 / 10.7 M blocks/s). **+1–3 ns** for byte accounting and the stash branch; Wakers add nothing on the fast path | Split across cores: producer about 30–40 ns, each reader about 15–25 ns | Fits. Measured 84–92% read efficiency at 4 KiB today |
| Queue edge into a tokio task reader | Same as above, plus wake cost. Zero when the reader is behind, because it never parks. When it keeps up: (1–5 µs to unpark a worker) / `wake_batch` = **15–80 ns/block** at batch 64, unless it spins briefly first | Thread `Block` already pays one unpark per batch, but it spins first; async readers do not unless given a spin budget | **Risk: E2** |
| Async head (AsyncTransform/Sink) when the future is immediately Ready | **1–3 ns** | Static monomorphized future, borrowed chunk (no refcount), head-buffer push/pop | ≤ 2% |
| Lossy tap (on the producer) | **10–30 ns per tapped block**: refcount clone plus SPSC push | The line is producer-local at clone time; the consumer's drop moves it later | 5–15% of a producer-bound 4 KiB source (v3: 196–240 ns/block). Hence `every` |
| Pool-backed BYOB source | ~10–20 ns acquire plus return; this replaces malloc, free and the `Arc` allocation | v3 alloc gives 17.1 GB/s and recycle gives 20.9 GB/s at 4 KiB × 4 | Net gain (E6) |
| Device edge (H2D/D2H) | One virtual call plus pool ops, ~15–25 ns, plus DMA descriptor submission (100s of ns; scatter-gather amortizes it) | — | Fine at ≥ 16 KiB. At 4 KiB only with multiple blocks per descriptor |
| Inline sync writer (`writable_inline`, HWM 0) | One segment lock per write (~10 ns) plus the stages | v0.2 takes a lock per stage | Better than v0.2 |
| Edit machinery while no edit is pending | One Relaxed load per batch | — | ~0 |

---

## 6. Falsifiable experiments

**Method for all experiments** (from the benchmarking memory and README):
- Check `uptime`/`top` first.
- Interleave A/B runs, 5 rounds, and take the median.
- Check the read kernel's disassembly for `vpgatherdq`.
- Report unique GB/s and efficiency with the existing `throughput_monitor`, extended with `--arch v2|v3` and `--ring v2|v3`. Prototypes live in `experiments/`.

**E1. Ring v3 costs at most 3% of transport.**
- **Hypothesis:** Wakers, byte accounting, the inbox flag per batch, and the stash/`ControlFlow::Break` per block cost ≤ 3% of transport and ≤ 1% of real reads.
- **Variants:** `src/ring.rs` versus ring v3, each feature switchable.
- **Metric:** transport M blocks/s (`--noread`) with 1/4/8 readers; unique GB/s with real reads.
- **Block sizes:** 4, 8, 16, 64 KiB.
- **Expected:** transport ≥ 17.6 / 12.8 / 10.4 M blocks/s against 18.2 / 13.2 / 10.7; 4 KiB × 4 reads ≥ 22.7 GB/s against 23.2.
- **Change if:** transport loses more than 5% or reads more than 2%. Then drop per-slot byte accounting (bytes = count × nominal block size), and move the inbox check to the cursor-release boundary (every 16 blocks).

**E2. Async readers on tokio come close to thread readers.**
- **Hypothesis:** on the same ring, tokio-task readers with a 1 µs spin budget reach ≥ 90% of thread readers at 4 KiB × 4 and ≥ 97% at 64 KiB. Without a spin budget they reach ≤ 75% at 4 KiB, which is why the budget exists. An always-Ready `AsyncTransform` head costs ≤ 3 ns/block over a sync head.
- **Variants:**
  - (a) v2 thread park
  - (b) v3 thread readers with a thread-unpark Waker
  - (c) v3 tokio readers with spin 0 / 1 / 5 µs × `wake_batch` 64 / 256, on 4 and 8 workers
  - (d) tokio `mpsc` / async-channel, one channel per reader, cloning the `SharedBlock`
- **Metric:** unique GB/s, transport, wakeups/s, idle CPU.
- **Block sizes:** 4, 16, 64 KiB; 1, 4, 8 readers.
- **Change if:** best (c) is below 80% at 16 KiB. Then the design restricts async to I/O-edge pipes. Hot fan-out readers stay on threads, and a bridge queue wakes tokio every 256 blocks. This becomes a documented rule ("async at the edges"), not a hidden cost.

**E3. A fused segment without per-stage locks is several times cheaper than v0.2.**
- **Hypothesis:** an editable `dyn` tree with one segment lock per batch costs ≤ 5 ns/stage, against 12.5 today, and is within 3 ns/stage of a sealed static chain built from monomorphized closures.
- **Variants:** v0.2 `DataStream` chain; v3 dyn tree; static chain. 1, 8 and 32 stages. Payloads `u64` and 4 KiB. Segment lock per batch versus per chunk, which is the inline-writer case.
- **Metric:** ns/block/stage (`chain_overhead`).
- **Change if:**
  - The dyn tree is not at least 2× faster than v0.2: keep v0.2's per-stage handles, which are simpler.
  - The dyn tree is more than 5 ns/stage slower than the static chain: add opt-in `Readable::seal()` static fusion for segments that never need editing.

**E4. Runtime edits are lossless with bounded latency.**
- **Hypothesis:** zero loss or duplication over 10,000 random edits per kind:
  - fused insert and remove (Drain and Discard)
  - `Placement::Pipe` insert on threads and on tokio
  - inverse splice with the in-band marker
  - tap
  
  Each runs while streaming sequence-numbered 4 KiB blocks at full speed. Latency targets under load: fused p99 < 200 µs, pipe splice p99 < 1 ms (dominated by spawn), tap applied within ≤ 16 blocks. Throughput in 1 ms windows never drops below 50% of steady state.
- **Also:** loom models for reader handover (`release` → `acquire` on another thread, with the producer racing the overwrite), for the producer-applied join, and for the optional lock-free join.
- **Metric:** a checker sink asserts that exactly the blocks `>= switch_seq` were transformed; edit-latency percentiles; windowed GB/s.
- **Change if:**
  - Any loss or duplication: that is a protocol bug, and it blocks everything else.
  - Fused p99 > 2 ms (the editor starved): enforce `unlock_fair` on the editor flag.
  - Multi-pipe edits p99 > 5 ms: replace per-pipe inboxes with a GR4-style graph-wide quiescence flag for those edits only.

**E5. A byte HWM bounds memory and latency independently of block size, at no throughput cost.**
- **Hypothesis:** `bytes(4 MiB)` with `min_blocks` 64 matches `blocks(1024)` throughput within 3% for 1–4 readers at every block size, while peak in-flight bytes at 64 KiB drop from up to 64 MiB to ≤ 4 MiB, and p99 latency under a bursty reader drops proportionally.
- **Variants:** blocks(1024), blocks(8192), bytes(1 / 4 / 16 MiB) × `min_blocks` 32 / 64 / 128. Repeat with 16 busy loops beside the pipeline; the README found that depth 8192 was 7× better there.
- **Metric:** GB/s, peak queued bytes (instrumented), p99 latency from a timestamp written into each block.
- **Block sizes:** 4, 8, 16, 64 KiB.
- **Change if:**
  - 64 KiB loses more than 5%: raise the default `min_blocks` to 128.
  - Bytes give no memory or latency win at equal throughput, because prompt freeing already bounds memory in practice: drop byte accounting and keep count only.
- **Expected under oversubscription:** small HWMs lose. Document "raise the HWM or reserve cores" rather than pick a large default.

**E6. A BYOB pool beats per-block allocation and today's recycling.**
- **Hypothesis:** a pool with return-on-drop and an intrusive refcount header (no `Arc::new` per block) gives ≥ 21.5 GB/s at 4 KiB × 4 with a writing producer, against v3's 20.9 for recycle and 17.1 for alloc. It is never worse at 8 or 64 KiB. Pool exhaustion backpressures without deadlock when pool size ≥ queue `min_blocks` + stash + `held_blocks`. The starvation detector fires when that condition is violated.
- **Variants:** alloc; v0.2 recycle (`try_into_writable`); pool + `Arc`; pool + intrusive header. Pool size 64 / 256 / 1024.
- **Metric:** GB/s, allocations/s, producer ns/block (perf, if paranoid=1).
- **Change if:** the intrusive-header pool is not better than pool + `Arc`: keep `Arc`-based `SharedBlock`, with no custom refcount. If no pool beats v0.2 recycle, implement `BlockPool` on top of `try_into_writable`.

**E7. Tee policies isolate a slow branch.**
- **Hypothesis:** with a branch that sleeps 1 ms per block:
  - The main path with a `Lossy { capacity: 64, every: 1 }` tap stays within 3% of no tap at 64 KiB and within 10% at 4 KiB, where the producer's clone cost shows.
  - `Lockstep` collapses to about 1 k blocks/s, which is the sanity check.
  - `DetachAfter(10 ms)` recovers full speed within about 10 ms and reports `Overrun`.
- **Metric:** main-path GB/s; the tap's reported gaps.
- **Block sizes:** 4, 64 KiB.
- **Change if:** Lossy costs more than 10% at 4 KiB. Then default `every` to a sampling rate such as 1/16, and document lossy taps as monitoring-only.

**E8. The backend trait is sufficient for a device backend.**
- **Hypothesis:** a simulated FPGA backend can be written out of crate, in `examples/`, using only the public API, in ≤ 300 lines of glue. It has a DMA "engine" thread with fixed latency plus a memcpy into a finite `DmaPool`, a `PipelinedTransform` with window W, and an H2D queue that lends buffers.
- **Expected:** throughput rises with W until W × block / latency reaches the memcpy rate. There are zero implicit copies when the upstream uses `lend()`.
- **Variants:** W = 1 / 4 / 16; block sizes 16 and 64 KiB; with and without `lend()` (explicit `CopyInto`).
- **Metric:** GB/s; `pub(crate)` items the backend had to use (target 0); lines of glue.
- **Change if:** the backend needs private access or much more glue. Then the backend surface is wrong: expose a stable `PipeBuilder`, or move edge factories into a separate trait.

---

## 7. Risks, and what to cut if an experiment fails

1. **Async wakeups at 4 KiB (E2).** If spin budgets do not rescue it, cut "async readers on hot fan-out rings". Async processors still get their own pipes, but hot fan-out stays on threads, with a 256-block wake bridge to tokio. R1 is still met, as "async at the edges".
2. **Complexity of queue-level splices (E4).** Cut `Placement::Pipe` insert and inverse splice for v1. Keep tap (producer-applied) and fused insert/remove under the segment lock. Those are nearly trivially correct and fully satisfy "insert an element into a running graph". Pipe-level splicing comes later.
3. **Byte accounting overhead or no benefit (E1, E5).** Use count-only queues, with `bytes()` as a constructor that derives the count from the nominal block size.
4. **Intrusive pool header (E6).** Keep `Arc`. Pools still provide BYOB and credits.
5. **Lossy tee cost (E7).** Ship `Lockstep` plus cooperative `DetachAfter` only, with lossy available as sampled.
6. **Dyn segment loses cross-stage inlining (E3).** Offer an opt-in `seal()` static segment that cannot be edited.
7. **Pool-starvation deadlocks.** A stage that holds blocks while the source waits on the pool can deadlock. Mitigations: `Requirements::held_blocks` validation at build time and at insertion, plus a starvation watchdog that logs which pool and which holders.
8. **Fixed reader slots.** `max_readers` fixes the reader slots per ring (default 8); a tap beyond that gets `NoReaderSlot`. Growing the cursor array lock-free needs an RCU swap; defer it.
9. **`+ Send` on async trait methods excludes `!Send` processors** (UI, WASM). A `LocalBackend` with local traits comes later.
10. **API surface.** Seven processor traits plus endpoints. Mitigations: `transform_fn`/`sink_fn`/`source_iter` adapters, `Compat` for v0.2 processors, and a prelude. If users find it heavy, merge `Sink` into `Transform<Out = ()>`, as in v0.2.
11. **Small HWMs and oversubscription.** Lockstep tee is still paced by the slowest branch, and under CPU oversubscription small HWMs make it worse (README: 40× collapse). This design does not fix that; it documents it and makes depth a per-edge byte setting.

**Suggested build order**, cheapest validation first:
1. Ring v3 (E1, loom)
2. Pipe and segment (E3)
3. Builder and Threads backend, reaching parity with `throughput_monitor`
4. Tokio backend (E2)
5. Tap and fused edits (E4, part 1)
6. Byte HWM (E5)
7. Pools (E6)
8. Tee policies (E7)
9. Pipe splices (E4, part 2)
10. FPGA simulation (E8)

---

## Appendix A: an example that exercises all four requirements

This could become `examples/streams_demo.rs`.

```rust
fn main() -> datastream::Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    let g = GraphBuilder::new();
    let threads = g.backend(Threads::new());                       // R4: OS-thread backend
    let tokio   = g.backend(Tokio::new(rt.handle().clone()));      // R4: tokio backend

    // R1 (sync driver) + R2 (credits): a plain thread writes 16 KiB pool buffers (BYOB).
    let (input, stream) = g.writable::<Buf>(QueuingStrategy::bytes(1 << 20)
        .with_pool(HostPool::new(16 * 1024, 128)));

    // R3 (DAG at construction): fused Crc, then a Lockstep tee onto two pipes.
    let (crc, checked) = input.pipe_through_ref(Crc32::default());
    let [to_disk, to_net] = checked.queue(QueuingStrategy::bytes(2 << 20)).tee(TeePolicy::Lockstep);
    let disk_edge = to_disk.edge_ref();
    let disk = to_disk.on(&threads).pipe_to(SeqSink::default(), PipeOptions::default());
    // R1 (async processor) on tokio: a deliberately slow branch, which throttles the producer (R2).
    let net = to_net.pipe_through_async(AsyncDelay::micros(50), &tokio)
        .queue(QueuingStrategy::blocks(64))
        .pipe_to_async(AsyncCount::default(), &tokio, PipeOptions::default());

    let running = g.start()?;
    let handle = running.handle();

    let producer = std::thread::spawn(move || -> datastream::Result<isize> {
        let mut w = stream.get_writer()?;
        let mut min_desired = isize::MAX;
        for seq in 0..200_000u64 {
            let mut b = w.lend_blocking()?;                    // waits while the pool is empty (R2)
            b.as_pod_mut::<u64>()[0] = seq;
            min_desired = min_desired.min(w.desired_size().unwrap());
            w.write_blocking(b.freeze())?;                     // waits while desired_size <= 0 (R2)
        }
        w.close().wait()?;
        Ok(min_desired)
    });

    // R3 (runtime insertion) into the running disk branch, then a lossy tap on the same edge.
    std::thread::sleep(Duration::from_millis(20));
    let (edit, _checker) = handle.insert(disk_edge, SeqChecker::new(), Placement::Downstream)?;
    let applied = edit.wait()?;                                // SeqChecker asserts contiguity from switch_seq
    handle.tap(disk_edge, TeePolicy::Lossy { capacity: 64, every: 1 }, |_, q| {
        q.on(&threads).pipe_to(RateProbe::default(), PipeOptions::default());
    })?.wait()?;

    let min_desired = producer.join().unwrap()?;
    let mut report = rt.block_on(running.join_async())?;       // R1: async driver
    assert!(min_desired <= 0, "backpressure never engaged");
    assert_eq!(report.take(disk).unwrap().count, 200_000);     // nothing lost across the live insertion
    assert_eq!(report.take(net).unwrap().count, 200_000);
    println!("inserted at seq {} in {:?}; crc {:08x}", applied.switch_seq, applied.latency,
             report.take(crc).unwrap().value());
    Ok(())
}
```

## Appendix B: ring.rs changes for "ring v3"

1. **Cursor.** `{ next: AtomicUsize, state: AtomicU8 /* Free | Active | Released | Cancelled */, waker: AtomicWaker, evict: AtomicBool }`. There are `max_readers` preallocated slots; `Free` uses the `GONE` value, so `min_cursor()` is unchanged.
2. **Producer-applied join.** A `pending_joins` bitmap, checked on the producer's slow path and every `RELEASE_EVERY` pushes. The join sets `cursor[k] = next` before the next publish.
3. **Producer waiter.** `producer_waker: AtomicWaker` and `producer_waiting: AtomicBool`, checked by subscribers at cursor publish and swapped to false so only one waker fires.
4. **Byte accounting.** A `cum_bytes: u64` inside each `CachePadded` slot, written by the producer only; `bytes_written` is producer-local.
5. **Items.** `Item<T> = Data(SharedBlock<T>) | Marker(Box<dyn Any + Send>)`. Markers carry in-band handovers and info changes. `closed` stays a flag; `aborted` is a new flag plus a `Reason`, checked once per batch.
6. **Release and acquire.** The cursor value stays, and the new owner re-registers its Waker. Cancel reasons go into a cold `Mutex<Vec<Reason>>`. When every slot is Cancelled, `poll_ready` returns `Err(Cancelled(composite))`.
7. **WaitStrategy** leaves the ring; `wake_batch` stays, now as `QueuingStrategy::wake_batch`.
8. **Loom models** to add: join versus overwrite, release then acquire across threads, and the lost-wakeup check on the producer waiter.

## Appendix C: v0.2 to v3 mapping

| v0.2 | v3 |
|---|---|
| `DataStream::new(p)` + `push` | `g.writable_inline::<T>()` + `pipe_through(p)`. A thin `DataStream` facade can stay |
| `a.connect(&b)` | `a.pipe_through(b)` / `pipe_to(b)` |
| `ThreadedBuffer::new(&up, n)` | `up.queue(QueuingStrategy::blocks(n)).on(&threads)` |
| `ThreadedBuffer::broadcast(&up, 4, opts)` | `up.queue(s).tee::<4>(TeePolicy::Lockstep).map(\|q\| q.on(&threads))` |
| `Processor::{process, finish}` | `Transform::{transform, flush}`, plus `start` and `cancel`; `Compat<P>` adapts old code |
| `stage.processor()` | `handle.with_processor(node, \|p\| ..)` while running; `report.take(node)` after |
| `BufferOptions::wait` | `Threads::new().wait(..)` |

**Files read:**
- `src/ring.rs`
- `src/datastream.rs`
- `src/datablock.rs`
- `README.md`
- `bench/v3-baseline.txt`
- `examples/throughput_monitor.rs`