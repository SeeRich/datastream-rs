# FutureSDR architecture study (inspiration for datastream-rs next-gen design)

**What I read:** FutureSDR `main` at commit `42832f5` (2026-10-20, workspace v0.10.0). I read the source directly from GitHub, plus the mdBook (`book/src/*.md`), the futuresdr.org blog, the MobiCom'23 demo paper, and the GitHub issues. I ran nothing locally (no cargo).

**Version warning:** FutureSDR went through a large rewrite in 2025-26, and a lot of the material online describes the old API:
- The old `#[async_trait] Kernel` with `StreamIo`/`MessageIo` and `io.block_on(Box<dyn Future>)` is gone.
- The thread-per-block scheduler was moved to `perf/` in Nov 2025 (commit d57296e). Its doc said: "mainly for comparison to GNU Radio. Do not use."
- Vulkan support was removed on 2026-07-29 (commit c04a2d4).
- Zynq DMA buffers now live in `examples/zynq`. `src/runtime/buffer/{zynq,vulkan}.rs` and `scheduler/tpb.rs` no longer exist.
- The crate now **requires nightly**: `#![feature(return_type_notation, associated_type_defaults, specialization)]`.

---

## 1. Block/Kernel model

A block is a plain struct. Stream ports are **typed buffer-endpoint fields**, and `#[derive(Block)]` generates the port plumbing (`KernelInterface`). The user implements `Kernel` ([kernel.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/kernel.rs)):

```rust
pub trait Kernel {
    type BlockOn: Future<Output = ()> + 'static = std::future::Pending<()>;
    fn block_on(&mut self) -> Option<Pin<&mut Self::BlockOn>> { None }
    fn work(&mut self, _io: &mut WorkIo, _mo: &mut MessageOutputs, _b: &BlockMeta)
        -> impl Future<Output = Result<()>> { async { Ok(()) } }
    fn init(&mut self, _mo: &mut MessageOutputs, _b: &BlockMeta) -> impl Future<Output = Result<()>> { .. }
    fn deinit(&mut self, _mo: &mut MessageOutputs, _b: &BlockMeta) -> impl Future<Output = Result<()>> { .. }
}
pub trait SendKernel: Kernel<BlockOn: Send> + KernelInterface + Send
where Self: Kernel<work(..): Send, init(..): Send, deinit(..): Send>, ... {}   // RTN => nightly

pub struct WorkIo { pub call_again: bool, pub finished: bool }   // work_io.rs
```

A typical block looks like this:

```rust
#[derive(Block)]
#[message_inputs(set_gain)]          // also: #[message_outputs(..)], #[blocking], #[type_name(..)]
struct Scale { #[input] input: DefaultCpuReader<f32>, #[output] output: DefaultCpuWriter<f32>, gain: f32 }

impl Kernel for Scale {
  async fn work(&mut self, io: &mut WorkIo, _mo: &mut MessageOutputs, _m: &BlockMeta) -> Result<()> {
    let (i, o) = (self.input.slice(), self.output.slice());
    let n = i.len().min(o.len());  /* ... */
    self.input.consume(n); self.output.produce(n);
    if self.input.finished() && n == i.len() { io.finished = true; }
    Ok(())
  }
}
// Message handler: an inherent async method, dispatched by generated call_handler (no boxing)
async fn set_gain(&mut self, io: &mut WorkIo, mo: &mut MessageOutputs, meta: &BlockMeta, p: Pmt) -> Result<Pmt>
```

**Messages.** Payloads are `Pmt`, a dynamic enum (`F64`, `VecF32`, `Blob`, `MapStrPmt`, `Any`, `Finished`, ...). Message edges may contain cycles. `mo.post(port, pmt).await` goes into the destination's **bounded** inbox (`queue_size` = 128, a kanal mpsc), so messages are backpressured too.

**`BlockMeta`.** It now holds only an instance name.

**Lifecycle.** Init and start are two separate barriers (`Initialize`, then `Start`). The per-block run loop ([wrapped_kernel.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/wrapped_kernel.rs)) is the core of the design. Condensed:

```rust
loop {
  work_io.call_again |= inbox.take_pending();               // coalesced stream wakeups
  if inbox.take_message_pending() { while let Some(m) = inbox.try_recv() {
      // StreamInputDone/StreamOutputDone/Post/Call/Terminate -> call_handler(..).await
      work_io.call_again = true; } }
  if work_io.finished { ports.notify_finished().await; mo.notify_finished().await; deinit().await; break }
  if !work_io.call_again {
      match kernel.block_on() { Some(f) => select(f, inbox.notified()).await, None => inbox.notified().await }
      work_io.call_again = true; continue;
  }
  work_io.call_again = false;
  kernel.work(&mut work_io, mo, meta).await?;
  if COOPERATIVE && work_io.call_again { yield_now().await }  // local (single-thread) domains only
}
```

Panics inside a block are caught (`catch_unwind`) and reported as `BlockError`.

## 2. How sync and async coexist

- **One trait for both.** There is only an async `work()`. Sync blocks were dropped after the 2022 "Sync vs Async Blocks" post found "minor" differences. Since the 2026 rewrite, `work` returns `impl Future` (RPITIT) instead of an `async_trait` box. A block that never awaits therefore costs no allocation and can be inlined.
- **Blocking code** (e.g. the SDR driver in `seify::Source`): mark the block `#[blocking]`. `Flowgraph::add` then creates a **new local domain, meaning a dedicated OS thread, for each blocking block**. Such a block calls the blocking driver inside `work()` and sets `call_again = true`.
- **Non-`Send` state** (UI, WebAudio, `Rc`): goes in local domains (`fg.local_domain()`, `with_local_domain(|ctx| ..)`, `~>` connections). These are single-threaded executors, which are web workers on WASM.
- **Waiting on a timer or future:** use `Kernel::block_on()`, which returns a typed future (e.g. `type BlockOn = Timer` in `Throttle`). The block wakes when that future resolves *or* when data or a message arrives.
- **Pitfall:** awaiting directly inside `work()` stalls message handling, including terminate, until the await finishes. bastibl confirms this in [issue #200](https://github.com/FutureSDR/FutureSDR/issues/200). The in-tree `ChannelSource` does exactly this with `receiver.recv().await`.
- **Driving the graph from sync code:** `Runtime::run(fg)` (blocking), `Runtime::start(fg)` returning a `RunningFlowgraph`, and `futuresdr::runtime::block_on(fut)`.
- **Driving it from async code:** `run_async`, `start_async`, plus `add_async`/`stream_async`/`connect_async!`, which WASM requires.
- **Feeding data in from outside:** `ChannelSource`/`ChannelSink` over a bounded `mpsc<Box<[T]>>`. Every chunk is copied, and `try_send` is the only non-async send.
- **No fusion.** There is no synchronous "push into source and run downstream inline" path. Every block is its own task.

## 3. Flowgraph construction, validation, runtime reconfiguration

```rust
let mut fg = Flowgraph::new();
connect!(fg, src > head > snk; msg_src | msg_copy | msg_sink; src.output > input.head);
let r = fg.add(block)?;                       // BlockRef<K>, typed, Copy
fg.stream_dyn(src, "output", snk, "input")?;  // by name; type check deferred to startup
// typed edge (what connect! expands to):
pub fn stream<KS, KD, B, FS, FD>(&mut self, src: &BlockRef<KS>, sp: FS, dst: &BlockRef<KD>, dp: FD) -> Result<()>
where B: ThreadSafeConnect, FS: FnOnce(&mut KS) -> &mut B, FD: FnOnce(&mut KD) -> &mut B::Reader
```

**Validation:**
- At compile time, writer type `B` must pair with `B::Reader`, which also fixes the item type.
- For `stream_dyn`, the check happens at startup: `reader_type_id` (`TypeId`) must match.
- `max_readers` is checked against fan-out.
- Every port must be connected (`validate()`).
- A DFS cycle check enforces that "stream connections must form a directed acyclic graph" ([prepare.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/flowgraph/prepare.rs)).
- `BufferRequirements { min_items, min_buffer_size_in_items }` from both endpoints are merged before `connect()`. This fixed the classic deadlock where an FFT of 4097 points didn't fit in the 32 KiB default buffer ([#195](https://github.com/FutureSDR/FutureSDR/issues/195)).

**Runtime reconfiguration: none.** The rustdoc calls `Flowgraph` "a one-shot construction object: running it consumes the graph." `FlowgraphHandle` ([flowgraph_handle.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/flowgraph_handle.rs)) can only do the following:
- `post` and `call` a message handler (`call` returns a `Pmt`);
- `describe` and `describe_block`;
- `stop` and `stop_and_wait`;
- `block(id)`.

The same operations are exposed over REST (`/api/fg/{fg}/block/{blk}/call/{handler}/`). `RuntimeHandle::start(fg)` can launch *additional* flowgraphs on the same scheduler, but they can only be bridged through channels.

Existing workarounds:
- Pre-wire every alternative path and toggle with messages (e.g. `Selector` with a `DropPolicy`).
- Start a separate flowgraph and bridge it with channels.

The MobiCom'23 demo ([Volz/Koch/Bloessl](https://www.esa.informatik.tu-darmstadt.de/assets/publications/materials/2023/MobiCom_2023_DV_preprint.pdf)) switches the FPGA/CPU split point "during runtime". The paper doesn't describe the mechanism; it is presumably pre-wired paths. In [#212](https://github.com/FutureSDR/FutureSDR/issues/212) bastibl tried hierarchical "mega blocks" and gave up: "always some edge case broke. It also introduced much more complexity than I expected."

**The structural reason:** buffers are fields *inside* the block structs, and connecting needs `&mut` to both endpoint structs. Once blocks are moved into executor tasks, there is no handle left to rewire them.

## 4. Scheduler abstraction and wakeups

([custom_schedulers.md](https://github.com/FutureSDR/FutureSDR/blob/main/book/src/custom_schedulers.md), [scheduler.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/scheduler/scheduler.rs))

```rust
pub trait Scheduler: Clone + 'static where Self: Send {
    fn start_normal_domain(&self, spec: NormalDomainSpec) -> Result<NormalRunningDomain>;
    fn spawn<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) -> Task<T>;
}
pub trait LocalScheduler: Default + 'static {
    fn spawn<T: 'static>(&self, f: impl Future<Output = T> + 'static) -> Task<T>;
    async fn run<'a, T: 'a>(&'a self, f: impl Future<Output = T> + 'a) -> T;
    async fn run_local_domain<'a, S>(&'a self, spec: LocalDomainSpec<'a, S>) -> Result<()> { /* default */ }
}
```

`NormalDomainSpec` carries the `DomainTopology` (blocks and edges) and the `RunnableBlock`s. A scheduler must return every block object when it stops, because the final state can be inspected via `TerminatedFlowgraph`.

Implementations:
- **SmolScheduler** (default): one shared `async_executor::Executor`, N worker threads (one per core), optional pinning. Its `start_normal_domain` is just `spawn(block.run())` for each block. It knows nothing about the topology.
- **FlowScheduler** (feature `flow_scheduler`): per-worker local queues with a deterministic block-to-worker mapping, or `with_pinned_blocks(vec![vec![ids..], ..])`. Each worker runs its local blocks round-robin, upstream to downstream, and falls back to a global queue.
- **WasmMainScheduler / WasmScheduler(n):** blocks are assigned to web workers statically. Cross-worker wakeups use polling loops.
- **Local domains:** a thread (or worker) running a `LocalScheduler`. Can be pinned with `local_domain_pinned(cpuid)`.

**Wakeups** ([block_inbox.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/block_inbox.rs)):
- Stream progress does **not** go through a channel any more. It uses a coalescing `BlockNotifier { pending: AtomicBool, message_pending: AtomicBool, waker: AtomicWaker }`.
- `notify()` is `if !pending.swap(true) { waker.wake() }`.
- Control messages (StreamInputDone/OutputDone, Post, Call, Terminate) go through the bounded mpsc inbox and then set `message_pending` and call `notify()`.
- Local domains use an `Rc` variant of the same notifier.

## 5. Buffer abstraction, backpressure, accelerators, tags

([buffer/core.rs](https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/buffer/core.rs), [stream_buffers.md](https://github.com/FutureSDR/FutureSDR/blob/main/book/src/stream_buffers.md))

```rust
pub trait BufferWriter: Any {
    type Inbox: BufferInbox; type Reader: BufferReader<Inbox = Self::Inbox>;
    fn max_readers(&self) -> usize { 1 }
    fn buffer_requirements(&self) -> BufferRequirements; fn raise_buffer_requirements(&mut self, r: BufferRequirements);
    fn init(&mut self, block: BlockId, port: PortIndex, inbox: Self::Inbox);
    fn validate(&self) -> Result<()>;
    fn connect(&mut self, dest: &mut Self::Reader);          // setup only; "store peer queues, not samples"
    fn notify_finished(&mut self) -> impl Future<Output = ()>;
    /* block_id, port_id */ }
pub trait BufferReader: Any { type Inbox; /* init, validate, notify_finished, */ fn finish(&mut self); fn finished(&self) -> bool; .. }
pub trait ThreadSafeConnect: BufferWriter {            // cross-domain connect without moving endpoints
    type ReaderToken: Send; type WriterToken: Send;
    fn take_reader_token(r: &mut Self::Reader) -> Self::ReaderToken;   // 1. offer (reader's thread)
    fn connect_reader(&mut self, t: Self::ReaderToken) -> Self::WriterToken; // 2. writer's thread
    fn finish_reader(r: &mut Self::Reader, t: Self::WriterToken); }    // 3. install (reader's thread)
pub trait CpuBufferWriter: BufferWriter + Default { type Item: CpuSample;
    fn slice_with_tags(&mut self) -> (&mut [Self::Item], Tags<'_>); fn produce(&mut self, n: usize); }
pub trait CpuBufferReader: BufferReader + Default { type Item: CpuSample;
    fn slice_with_tags(&mut self) -> (&[Self::Item], &[ItemTag]); fn consume(&mut self, n: usize); fn max_contiguous_items(&self) -> usize; }
pub trait InplaceWriter: BufferWriter + Default { type Buffer: InplaceBuffer;
    fn put_full_buffer(&mut self, b: Self::Buffer) -> Result<()>; fn get_empty_buffer(&mut self) -> Option<Self::Buffer>;
    fn inject_buffers_with_items(&mut self, n_buffers: usize, n_items: usize); .. }
pub trait InplaceReader: BufferReader + Default { fn get_full_buffer(&mut self) -> Option<Self::Buffer>; .. }
```

The built-in CPU buffers:
- **`circular`** (native default): a double-mapped ring (`vmcircbuffer`), sized in pages, 32 KiB by default, with unlimited readers.
  - Each `slice`/`produce`/`consume` takes a shared `spin::Mutex`.
  - Every `produce` notifies all readers and every `consume` notifies the writer, unconditionally (the code says "we never arm the notifier").
  - Backpressure: the writer's slice is `min(free space over readers)`. If it's empty, the block returns and sleeps until a reader's `consume` notifies it.
- **`slab`** (WASM default) and **`local`**: queue-backed. Two `CacheAlignedBuffer`s by default, with an `Arc<Mutex<{empty, full}>>` (or `Rc<RefCell>`), so synchronization happens per page swap.
- **`mpsc_queue`**: multi-reader shared immutable pages; a slow reader backpressures the writer.
- **`circuit`** (in-place, inspired by [qsdr](https://github.com/daniestevez/qsdr)):
  - A fixed pool of buffers is injected at the source.
  - Each `Buffer` carries a `CircuitReturn` origin handle. On `Drop`, the buffer goes back to the source's empty queue and wakes the source.
  - **Backpressure is credit-based**: the pool size bounds what is in flight.
  - Circuit buffers also implement the CPU traits, so hybrid graphs work.

**Accelerators** plug in as *buffer pairs plus a block*, not as schedulers:
- **Zynq** ([examples/zynq](https://github.com/FutureSDR/FutureSDR/tree/main/examples/zynq)):
  - `H2DWriter` implements `CpuBufferWriter`: a CPU source writes straight into mmap'd `DmaBuffer`s.
  - `H2DReader` exposes `get_buffer() -> Option<BufferFull>` and `submit(BufferEmpty)`.
  - The `Zynq` block awaits `AxiDmaAsync::start_h2d/start_d2h/wait_d2h` inside `work()`, then hands buffers back.
  - Ownership ping-pongs over `Arc<Mutex<VecDeque>>` queues, with a `notify()` to the peer.
- **wgpu** works the same way (`H2DWriter`/`D2HReader`, staging `wgpu::Buffer` tokens), and so does **Burn** (tensors).
- The docs are explicit that accelerator APIs are "intentionally not standardized beyond `BufferWriter` / `BufferReader`."

**Tags:** `ItemTag { index, tag: Tag }`, where `Tag` is `Id`/`String`/`Data(Pmt)`/`NamedUsize`/... or a boxed `dyn TagAny`. In `circular`, tags are cloned into each reader's metadata on every produce.

**Termination:**
- A writer notifies its readers with `StreamInputDone`.
- A reader that finishes sends `StreamOutputDone` upstream, which **finishes the upstream block as a whole**. With fan-out, one reader finishing stops production for every reader.

## 6. Published performance / known overheads

- **No authoritative numbers are published.** The blog posts ([benchmarking](https://www.futuresdr.org/blog/benchmarking/), [sync-vs-async](https://www.futuresdr.org/blog/sync-vs-async/), [red-slab](https://www.futuresdr.org/blog/red-slab/)) show charts only. Their setup: 6 pipes of copy blocks, each copying a random 1–512 samples per call, 200e6 f32 per source, 6 cores.
- **Qualitative findings from those posts:**
  - Async `work()` overhead versus sync: "minor".
  - Slab beat circular. The stated reasons were synchronization only on buffer swap, and chunks of about 16k samples versus a few samples per call for circular.
  - LTTng tracing costs about 4%.
- The [2026 project update](https://www.futuresdr.org/blog/project-updates/) is qualitative only (removed `async_trait` boxing and boxed message handlers).
- The [qsdr SDR-runtimes comparison](https://daniestevez.github.io/qsdr/sdr_runtimes.html) and Estévez's FOSDEM'25 talk benchmark FutureSDR against GNU Radio 3.10/4.0 on a Kria KV260 (Cortex-A53). Results are plots only. Their key point: runtime overhead scales with work() calls per second.
- The `perf/` directory holds sweep harnesses (null, msg, fir, inplace, latency, with GNU Radio C++ counterparts) but no committed results.
- **My estimate from reading the code (not measured):** one cross-block hop on the default path costs roughly:
  - 2–4 locks on a shared spin mutex (slice + produce on one side, slice + consume on the other);
  - an AtomicBool swap, plus an `AtomicWaker::wake` that reschedules the task;
  - a futex unpark if the worker sleeps.

  That is probably a few hundred ns hot and µs-scale when parked. It is amortized over the 32 KiB default page. **For our 4 KiB budget (about 160 ns of memory time) this per-hop model would dominate.** That's why FutureSDR leans on big pages and in-place pools.

## 7. Where FutureSDR falls short of our 4 requirements, and lessons

**R1 Sync/Async**
- Strong for block authors: one async trait with no boxing, `#[blocking]`, local domains, `block_on`.
- Weak elsewhere:
  - Nightly is required (RTN for `Send` bounds).
  - Awaiting in `work()` blocks control messages.
  - No fused synchronous path: every block is a task, every edge a buffer plus a wake.
  - Sync ingress is a copying channel.
- *Lessons:*
  - Keep our fused sync call chain as the in-task fast path, and use tasks plus rings only at explicit boundaries.
  - A single trait with `-> impl Future` is a good unifier, but check RTN on our stable toolchain. Otherwise offer `Processor` (sync) plus `AsyncProcessor`, with a blanket adapter.
  - Copy the "wake on X OR data/control" (`block_on`) pattern instead of free-form awaits.

**R2 Backpressure**
- Solid and uniform: bounded rings, bounded message inboxes, credit pools.
- Weaknesses: the slowest reader throttles all readers, there are no lossy edge policies, and one finished reader kills the writer for everyone.
- *Lessons:*
  - Our ring plus `WritableBlock` recycling maps directly onto the circuit/credit model, and FPGA DMA buffer pools fit it identically.
  - Notify only when the peer is parked (our `WaitStrategy::Block`), not on every produce as `circular` does.
  - Make fan-out detach and drop policies explicit per edge.

**R3 DAG plus runtime insertion**
- FutureSDR has the DAG half: typed `connect!`, `stream_dyn` with a `TypeId` check, DAG and port validation, and `BufferRequirements` negotiation.
- It has **no live mutation**.
- *Lessons:*
  - Keep edge endpoints reachable after start, e.g. stage-owned slots addressed through a control inbox, rather than burying them in moved structs.
  - Reuse the `ThreadSafeConnect` offer → connect → install token protocol as *runtime* messages delivered through each stage's control inbox and applied at a block boundary. This gives insertion and splicing without stopping the graph.
  - Validate new edges with the same type and requirement checks used at construction.

**R4 Extensible backends**
- FutureSDR's best area. Executor (a two-method `Scheduler` plus `LocalScheduler`), transport (typed `BufferWriter`/`BufferReader` families) and logic (`Kernel`) are orthogonal.
- Accelerators enter as an H2D/D2H buffer pair whose host side implements the CPU traits, so unmodified CPU blocks work at the edges.
- Costs:
  - Accelerator blocks are hand-written against non-standard token APIs.
  - Placement is static.
  - Vulkan was deleted, which shows the maintenance cost.
- *Lessons:*
  - Mirror the three-axis split.
  - Standardize one "owned block token" handoff (full/empty pools with credits) for every device backend.
  - Let a backend own both placement and transport for its subgraph.

## Sources
- Repo: https://github.com/FutureSDR/FutureSDR (commit 42832f5)
- Kernel: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/kernel.rs
- Run loop: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/wrapped_kernel.rs
- Notifier/inbox: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/block_inbox.rs
- Buffer traits: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/buffer/core.rs
- Circular buffer: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/buffer/circular.rs
- Circuit (in-place) buffer: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/buffer/circuit.rs
- Typed connect: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/flowgraph/stream_api.rs
- Validation: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/flowgraph/prepare.rs
- Running-graph handle: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/flowgraph_handle.rs
- Schedulers: https://github.com/FutureSDR/FutureSDR/blob/main/src/runtime/scheduler/ (smol.rs, flow.rs, local.rs, scheduler.rs)
- Zynq example: https://github.com/FutureSDR/FutureSDR/tree/main/examples/zynq
- vmcircbuffer: https://github.com/FutureSDR/vmcircbuffer/blob/main/src/generic.rs
- Book: https://github.com/FutureSDR/FutureSDR/tree/main/book/src (flowgraph, scheduler, custom_schedulers, stream_buffers, custom_blocks)
- API docs: https://docs.rs/futuresdr
- Old API: https://docs.rs/futuresdr/0.0.37/futuresdr/runtime/struct.WorkIo.html
- Blog: https://www.futuresdr.org/blog/ (project-updates, benchmarking, sync-vs-async, red-slab, better-flowgraph-interaction)
- Issues: https://github.com/FutureSDR/FutureSDR/issues/212, /issues/200, /issues/195
- MobiCom'23 demo paper: https://doi.org/10.1145/3570361.3614084
- qsdr: https://daniestevez.github.io/qsdr/sdr_runtimes.html