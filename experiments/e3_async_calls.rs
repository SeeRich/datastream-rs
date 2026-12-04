//! # E3: sync vs async processor call overhead
//!
//! Plan: `docs/research/04-design-synthesis-and-experiment-plan.md` §3.3, under the ground rules
//! of §3.0. Measurement matrix: `experiments/run_e3.sh`.
//!
//! ## Question
//!
//! What does an `AsyncProcessor` cost when its future is immediately ready, and where can async
//! stages live: at the head of a pipe followed by a fused sync tail (decision D6), fused with
//! other async stages in a round-robin "domain" (proposal B), or behind a ring hop?
//!
//! ## Hypotheses (from the plan)
//!
//! - **H1:** an RPITIT `async fn process`, polled inline by a monomorphized driver, costs at most
//!   2 ns/block more than a sync dyn call. The trait declares
//!   `-> impl Future<Output = ..> + Send + 'a`, and a generic driver over it satisfies a
//!   `spawn<F: Future + Send + 'static>` bound on stable 1.100 with no return-type notation.
//!   The compile half is [`spawnable_head_driver`]: this file only builds if it holds.
//! - **H2:** a boxed future per call (async_trait style) costs 20-40 ns and one allocation per
//!   block per stage.
//! - **H3:** an async head plus a sync dyn tail is within 3 ns/block of an all-sync segment. An
//!   async stage that returns Pending every 64th block adds at most 1 ns/block amortized.
//! - **H4:** B's domain model (async stages as futures boxed once, polled round-robin through
//!   local queues, batch 32) costs 5-10 ns/stage: cheaper than a queue hop, dearer than a fused
//!   sync stage.
//! - **H5:** an async head behind one ring hop (thread, thread waker) costs one hop plus at most
//!   3 ns.
//!
//! ## Variants (`--variant`)
//!
//! Every variant runs S stages (`--stages`) of the same processor, `Work`, between one source and
//! one sink. The source clones blocks from a pre-built pool (`SharedBlock` refcount bump, no
//! allocation) and the sink checks each block's identity. The sink is not counted as a stage.
//!
//! | variant | what runs |
//! |---|---|
//! | `harness` | source -> dyn sink, no stage. The fixed per-block cost of the harness, to subtract |
//! | `sync-dyn` | S sync stages, each a `Box<dyn Down>` node with a v0.2-style `Emitter` (D1 segment, no locks) |
//! | `sync-static` | S sync stages as a monomorphized `SStage<P, SStage<P, ..>>`: the floor |
//! | `async-static` | S async stages chained in one async fn: the whole segment is one future |
//! | `async-head` | one async head (RPITIT, driven by a monomorphized driver future boxed once) + S-1 sync dyn stages; `--driver poll`: the head's future is instead polled per block from a plain loop |
//! | `async-dyn-boxed` | S async stages behind `dyn`, one `Pin<Box<dyn Future>>` per call (async_trait style) |
//! | `async-domain` | S async stages as futures boxed once, polled round-robin in topological order, `Rc<RefCell<VecDeque>>` edges (each edge is its writer's emitter buffer: one push and one pop per block per stage), `--batch` blocks per poll |
//! | `async-pipe` | producer thread -> `ring02` (the unmodified v0.2 ring) -> consumer thread: async head, `block_on` per block with a reused thread waker, + S-1 sync dyn stages |
//! | `sync-pipe` | the same hop with a sync dyn head |
//!
//! ## Flags
//!
//! ```text
//! --variant V   --stages S (1)   --payload u64|4k|64k (u64)   --work forward|read (forward)
//! --pending-every N (0)   --batch 32   --numblocks N (2000000)   --count-allocs   --force
//! added: --emit buffer|inline (buffer)   --driver future|poll (future)   --depth 1024
//!        --wait block|spin (block)   --pool-mib 64   --warmup N (default min(numblocks/10, 200000))
//! ```
//!
//! - `--work forward`: each stage counts the block and forwards it untouched. `read`: each stage
//!   also reads every byte (`bench::sum`, the vetted kernel; for u64, the value) into a checksum.
//! - `--payload`: `u64` is a 64-entry pool of `SharedBlock<u64>` (everything stays in L1: pure
//!   call overhead). `4k` / `64k` are `Vec<u64>` blocks from a `--pool-mib` (64 MiB) pool, well
//!   above L3, so the first read of each block comes from DRAM.
//! - `--pending-every N` (async variants only): every N-th block, each async stage awaits a
//!   yield-once future that calls `wake_by_ref` and returns Pending. Single-thread drivers poll
//!   with `Waker::noop()` and re-poll at once; the pipe parks on its thread waker (the token is
//!   already set, so `park` returns at once); the domain's per-task waker sets the task's flag.
//!   Pending every 64th block is also the cost of a cooperative budget yield every 64 blocks.
//! - `--emit buffer|inline` (`async-head`, `async-pipe`): where an async head's output goes.
//!   `buffer` is the API sketch's `AsyncEmitter` (§4.1): outputs go into a head buffer that the
//!   driver runs through the fused tail after the future completes. Forwarding a block the head
//!   only borrowed (from a ring slot) must then clone it, a refcount round trip. `inline`
//!   (proposal A's shape) calls the fused tail inside the poll, with no buffer and no clone.
//! - `--driver future|poll` (`async-head`): `future` runs the head through one long-lived driver
//!   future (`head_loop`, boxed once), the shape a `Pipe` spawns. `poll` creates each block's
//!   `process` future on the stack and polls it from a plain loop until Ready, the per-block
//!   shape `async-pipe` uses, on one thread. A non-blocking executor cannot use `poll` (the
//!   future cannot outlive the call); it shows what the RPITIT future costs when LLVM inlines its
//!   poll into the caller, which it does not do inside the driver future (see the codegen note).
//! - `--batch` (`async-domain`): blocks per task poll, and the depth of the source's local edge.
//! - `--depth`, `--wait` (pipes): ring capacity, and the v0.2 `WaitStrategy` (`block` is the
//!   library default `Block { batch: 64, timeout: 1ms }`; `spin` busy-waits both threads).
//! - `--count-allocs` is accepted for the plan's CLI but no longer needed: allocations are always
//!   counted (see the deviations).
//!
//! ## Output: exactly one line per run
//!
//! ```text
//! exp=e3 variant=async-head stages=4 payload=u64 work=forward pending_every=0 emit=buffer
//!   driver=future batch=- wait=- blocks=N warmup=W pool_mib=- metric=<ns_stage> ns_stage=
//!   ns_block= mblk_s= gbs= cpu_ns_block= allocs_per_block= pendings= polls_per_block=
//!   sink_owned= load1=
//! ```
//!
//! - `metric` = `ns_stage` = timed wall time / (blocks x S); for `harness` (S = 0) it is
//!   `ns_block`. `interleave.sh` picks the median run by `metric`.
//! - `ns_block` = wall time per block. H1, H3 and H5 are stated per block: compare `ns_block` of
//!   two rows with equal S. Net per-stage cost: (`ns_block` - `harness ns_block`) / S, for the
//!   single-thread variants at the same payload and work. (`sync-static` and `async-static` call
//!   their sink statically, not through `dyn`, so for them this slightly overstates the saving.)
//! - `cpu_ns_block`: CPU time of all threads per block (`/proc/self/stat`, 10 ms ticks, so +-2%
//!   on a 0.5 s run). It differs from `ns_block` only for the pipes, where it shows what the
//!   second thread costs.
//! - `allocs_per_block`: allocations per block on the thread that runs the stages (the consumer
//!   thread for the pipes), in the timed region only.
//! - `pendings`: Pending results the driver saw (warmup included; for the domain this includes
//!   every `Park` at the end of a task's batch); `polls_per_block`: task polls per block (domain
//!   only); `sink_owned`: fraction of blocks that reached the sink by value.
//!
//! How to read each hypothesis (same S, payload and work unless noted):
//! - H1: `async-head` vs `sync-dyn` at S = 1, `ns_block` delta <= 2 (adopt RPITIT at <= 3, use a
//!   poll-style trait above 5). `--emit buffer` minus `--emit inline` is the head buffer's own
//!   cost. `--driver poll` vs `--driver future` splits the delta: with `poll` LLVM inlines the
//!   `process` coroutine into the loop, with `future` it calls it out of line once per block, so
//!   their gap is driver shape and inlining, not the RPITIT trait. Report both rows; the gate is
//!   the `future` row, the shape a Pipe actually runs. `async-static` vs `sync-static` is *not*
//!   the state machine alone: an async stage can hand a block to the next async stage only
//!   through its emitter's buffer, so every async stage also pays a buffer push/pop, and LLVM
//!   compiles `sync-static`'s stages almost away (it equals `harness` in smoke runs). Read it as
//!   nested-`async fn` codegen plus a buffer per stage.
//! - H2: `async-dyn-boxed` vs `sync-dyn`: `ns_stage` delta 20-40, `allocs_per_block` = S.
//! - H3: `async-head` vs `sync-dyn` at S = 4 and 8: `ns_block` delta <= 3. `--pending-every 64`
//!   vs 0 on the same variant: delta <= 1 ns/block.
//! - H4: `async-domain` net per-stage cost, (`ns_block` - `harness ns_block`) / S at u64
//!   forward, 5-10; compare with `sync-dyn` (fused) and with the pipe hop. At 4k/64k `read`,
//!   `async-domain` vs the depth-first variants (`sync-dyn`, `async-head`, `async-static`) shows
//!   what breadth-first batches cost in cache locality (32 x 64 KiB does not fit in L2).
//! - H5: `async-pipe` vs `sync-pipe`, `ns_block` delta <= 3. With `--payload 4k --work read` the
//!   consumer is the bottleneck, so its per-block cost shows directly. With `u64 forward` the
//!   producer side of the ring may be the bottleneck and hide a consumer-side difference.
//! - Async group: offer it if `async-domain` costs <= 10 ns/stage (the H4 net cost above) and is
//!   >= 30 ns/block cheaper than `async-pipe` at 4 KiB (S = 1). At 4 KiB `read` both include the
//!   ~160 ns DRAM read of the block; `sync-dyn` in the same group is the no-framework reference.
//!   The pipe's wall time hides the producer's share of the hop, which runs on another core and
//!   overlaps the read; `cpu_ns_block` shows it. State which of the two the decision used.
//!
//! ## Correctness checks (any failure exits non-zero and prints no result line)
//!
//! - The sink compares every block's pointer with the pool entry the source sent at that position
//!   (`SharedBlock::ptr_eq`, no payload read), so a lost, duplicated or reordered block panics.
//! - Every stage counts its blocks (= warmup + timed); with `read`, every stage's checksum must
//!   equal the checksum computed independently from the pool.
//! - The number of sync and async stages must match the variant (the head of `async-head` is the
//!   only async stage, and so on).
//! - With `--pending-every N`, each async stage must have yielded exactly blocks / N times, and
//!   the driver must have seen exactly that many Pending results (the domain: exactly that many
//!   plus its counted `Park`s), so the Pending path really ran.
//! - Ownership: blocks reach the sink by value in every single-thread variant, by reference in
//!   `sync-pipe` and `async-pipe --emit inline` (read in place from the ring slot), and by value
//!   in `async-pipe --emit buffer` (the clone the head buffer forces).
//! - Every variant except `async-dyn-boxed` must allocate nothing per block (< 0.01 per block),
//!   since "no allocation per block" is part of the claim being tested.
//!
//! Stage counters and checksums are checked after the run, so the optimizer cannot delete them,
//! and each source block passes through `black_box`, so the sink's identity check cannot be
//! folded away. Each 4k/64k read passes its block through `black_box` too, so LLVM can never
//! merge the S identical `bench::sum` calls of a static chain into one (it could once it sees
//! that `sum` only reads, with one codegen unit or LTO). For u64, LLVM may still merge work
//! across statically fused stages (load the value once for all S stages, keep the counters in
//! registers): that is what static fusion buys.
//!
//! In `experiments/run_e3.sh` a failed check does not stop the matrix: the run is listed under
//! `# FAILED` after its group and at the end, and the script exits non-zero.
//!
//! ## Deviations from the plan, with reasons
//!
//! 1. **Local copies of `Input`, `Emitter`, `Downstream` and `Processor`.** v0.2's constructors
//!    are private (plan fact 4), so the sync stages use local copies of the same shape (`In`,
//!    `Em`, `Down`, `SProc`). `SProc::process` is generic over the emitter only so the static
//!    floor can reuse the same processor body; the dyn variants instantiate it with `Em`, the
//!    v0.2 emitter over `&mut [Box<dyn Down>]`, which is the same code as v0.2. There is no
//!    per-stage or per-batch lock in any variant: E3 measures call overhead, and locking is E2's
//!    question (D1).
//! 2. **Allocations are counted always, per thread.** The plan wanted a shared counter behind
//!    `--count-allocs`, single-threaded variants only. A const thread-local counter shares no
//!    cache line, so it is always on (one TLS increment per allocation, nothing per free), it is
//!    reported on every row (the pipes report their consumer thread), and it backs the
//!    zero-allocation check above. `--count-allocs` is accepted and does nothing.
//! 3. **Added `harness`**, so per-stage costs can be stated net of the source and sink.
//! 4. **Added `--emit buffer|inline`.** The sketch's buffered `AsyncEmitter` forces a refcount
//!    clone when an async head forwards a block it borrowed from a ring. That decides part of
//!    the `AsyncEmitter` design, so both shapes are measured.
//! 5. **`async-head` is driven by one long-lived driver future** (`head_loop`, monomorphized per
//!    processor, boxed once, polled with `Waker::noop()`), the shape a `Pipe` would spawn. It is
//!    the same function [`spawnable_head_driver`] passes through the `spawn` bound.
//!    `async-pipe` calls `block_on` per block as the plan says, because ring02's subscriber
//!    callback is synchronous.
//! 6. **Every row is a `metric=` line; there are no `bench::report` rows.** E3's quantity is time
//!    per stage and per block, also for the pipes and at 4k/64k. One unit keeps the medians and
//!    the comparison table consistent. Mblk/s and GB/s are printed as extra fields.
//! 7. **`--stages` for `sync-static` and `async-static` is 1, 4 or 8** (the plan's set), because
//!    each depth is a separate monomorphized type. Other variants accept any S >= 1.
//! 8. **Unspecified details, decided here.** In a pipe the consumer thread runs all S stages (head
//!    plus S-1 tail) and the producer runs none. Pipe timing is taken on the consumer thread from
//!    block `warmup` to the last block, so thread spawn is excluded. The domain's source tops its
//!    local edge up to `--batch` blocks each round, which bounds the edge. Every domain task is
//!    polled once to its first Park during setup, and the domain is drained after warmup, so the
//!    timed region starts with empty edges. Each run starts with a warmup (default
//!    numblocks / 10, at most 200k blocks) through the same structures.
//! 9. **Added `--depth`, `--wait`, `--pool-mib`, `--warmup`.**
//! 10. **The head buffer is a `VecDeque` drained with `pop_front`, not a `Vec` drained with
//!     `drain(..)`.** `Vec::drain` added an out-of-line `Drain::drop` call per stage per block,
//!     which a head buffer does not need.
//! 11. **In `async-domain` each edge is its writer's emitter buffer** (`Edge::q` holds the
//!     writing kernel's `AEm`). A kernel holds its output edge for a whole batch, also across a
//!     Pending inside `process`, and sets the reader's flag once per batch; a reader whose input
//!     is held stops its batch there. So a block costs one push and one pop per stage, as in B's
//!     `LocalEdge` (B's own estimate: "non-atomic push + pop ... about 2-4 ns"), instead of a push
//!     and pop into a private buffer plus a second push and pop onto the edge.
//! 12. **Added `--driver poll` for `async-head`**, a control for H1: the same RPITIT future polled
//!     per block from a plain loop (`async-pipe`'s per-block shape) instead of through the boxed
//!     driver future. It is also `async-pipe`'s single-thread counterpart.
//!
//! No row runs more than 2 threads, so no row is oversubscribed on this 8-core machine.
//!
//! ## Codegen note (rustc 1.100.1, default release profile, `-C target-cpu=native`)
//!
//! The plan's optional objdump check, whether the `async-static` state machine is inlined into
//! its driver, comes out **no, only partly**. LLVM inlines some `apush` levels into others (for
//! S = 4, `segment` calls one `apush` poll that contains three stages and calls the last stage's
//! `apush` out of line), but every `Work::process` coroutine stays a separate resume function
//! called out of line, once per stage per block, with drop-glue calls next to it. `async-head`'s
//! driver inlines `head_loop` but still calls `process`'s poll out of line. `#[inline]` on the
//! `async fn` did not change this. By contrast, LLVM inlines the same `process` coroutine into
//! `async-head --driver poll`'s loop, into `async-pipe`'s `on_block` and into the domain's
//! `kernel`, so these variants differ in inlining as well as in structure. This is the default release profile (16 codegen units, no
//! LTO); `experiments/run_e3.sh` can run a second build through `BIN=`. To repeat the check:
//! `objdump -d --no-show-raw-insn -C target/release/examples/e3_async_calls | grep -A200
//! 'segment::<u64, e3_async_calls::AStage<e3_async_calls::Work<u64, false, false>, e3_async_calls::Sink<u64>>>::{closure#0}>:' | grep -w call`.
//! The `bench::sum` read kernel has no `vpgather` (plan §3.0 step 3).

use std::alloc::{GlobalAlloc, Layout};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::hint::black_box;
use std::marker::PhantomData;
use std::ops::{ControlFlow, Deref};
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use datastream_rs::SharedBlock;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), make_pool

#[path = "../src/ring.rs"]
#[allow(dead_code)]
mod ring02; // the unmodified v0.2 ring, for the pipe variants

// ------------------------------------------------------------------------------------------------
// Allocator: mimalloc plus a per-thread allocation counter.
// ------------------------------------------------------------------------------------------------

struct CountingAlloc;

thread_local! {
    // const-initialized and without Drop: no lazy init and no destructor, so it is safe to touch
    // from inside the allocator, on any thread, at any time.
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

#[inline(always)]
fn count_alloc() {
    ALLOCS.with(|c| c.set(c.get() + 1));
}

/// Allocations made so far by the calling thread.
fn allocs() -> u64 {
    ALLOCS.with(|c| c.get())
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_alloc();
        unsafe { mimalloc::MiMalloc.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_alloc();
        unsafe { mimalloc::MiMalloc.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_alloc();
        unsafe { mimalloc::MiMalloc.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { mimalloc::MiMalloc.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

// ------------------------------------------------------------------------------------------------
// Helpers from the plan's §3.0 snippet.
// ------------------------------------------------------------------------------------------------

/// 1-minute load average. Exits with status 2 above 1.5 unless `force`.
fn check_load(force: bool) -> f64 {
    let l: f64 = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .unwrap_or(f64::NAN);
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
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark()
    }
}
fn thread_waker() -> Waker {
    Arc::new(ThreadWaker(std::thread::current())).into()
}

/// Polls `fut` to completion with `Waker::noop()`, re-polling at once after each Pending.
#[inline(always)]
fn poll_noop<F: Future>(fut: F, pendings: &mut u64) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(fut);
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        *pendings += 1;
    }
}

/// Returns Pending once after waking its task: `--pending-every`.
struct YieldOnce(bool);
impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Timed region: wall time, process CPU time, and this thread's allocations.
struct Meter {
    t: Instant,
    cpu: f64,
    allocs: u64,
}
struct Measured {
    elapsed: Duration,
    cpu: f64,
    allocs: u64,
}
impl Meter {
    fn start() -> Self {
        let cpu = cpu_secs(); // allocates a String: before the allocation snapshot
        let allocs = allocs();
        Self {
            t: Instant::now(),
            cpu,
            allocs,
        }
    }
    fn stop(self) -> Measured {
        let elapsed = self.t.elapsed();
        let allocs = allocs() - self.allocs;
        let cpu = cpu_secs() - self.cpu;
        Measured {
            elapsed,
            cpu,
            allocs,
        }
    }
}

// ------------------------------------------------------------------------------------------------
// Payloads, source and sink.
// ------------------------------------------------------------------------------------------------

trait Payload: Send + Sync + 'static {
    /// What `--work read` reads: every byte of the block.
    fn read(&self) -> u64;
}
impl Payload for u64 {
    #[inline]
    fn read(&self) -> u64 {
        *self
    }
}
impl Payload for Vec<u64> {
    #[inline]
    fn read(&self) -> u64 {
        // `sum` only reads memory, so once LLVM can see that (one codegen unit, or LTO) it may
        // merge the identical calls of statically fused stages into one. `black_box` keeps one
        // full read per stage in every variant.
        bench::sum(black_box(self))
    }
}

type Pool<T> = Arc<Vec<SharedBlock<T>>>;

/// Cycles through the pool, handing out each block by value (a refcount bump, no allocation).
struct Src<T> {
    pool: Pool<T>,
    idx: usize,
}
impl<T> Src<T> {
    fn new(pool: &Pool<T>) -> Self {
        Self {
            pool: Arc::clone(pool),
            idx: 0,
        }
    }
    #[inline(always)]
    fn next(&mut self) -> SharedBlock<T> {
        let block = self.pool[self.idx].clone();
        self.idx += 1;
        if self.idx == self.pool.len() {
            self.idx = 0;
        }
        black_box(block)
    }
}

/// Checks that every block is the one the source sent at that position.
struct Sink<T> {
    pool: Pool<T>,
    idx: usize,
    n: u64,
    owned: u64,
}
impl<T> Sink<T> {
    fn new(pool: &Pool<T>) -> Self {
        Self {
            pool: Arc::clone(pool),
            idx: 0,
            n: 0,
            owned: 0,
        }
    }
}

#[cold]
#[inline(never)]
fn sink_mismatch(n: u64) -> ! {
    panic!("sink: block {n} is not the block the source sent at that position (lost, duplicated or reordered)")
}

// ------------------------------------------------------------------------------------------------
// Sync stages: local copies of v0.2's Input / Emitter / Downstream / Processor.
// ------------------------------------------------------------------------------------------------

/// v0.2's `Input`: a block received by value or borrowed (fan-out, or read in place from a ring).
enum In<'a, T> {
    Owned(SharedBlock<T>),
    Borrowed(&'a SharedBlock<T>),
}
impl<T> In<'_, T> {
    #[inline]
    fn block(&self) -> &SharedBlock<T> {
        match self {
            In::Owned(b) => b,
            In::Borrowed(b) => b,
        }
    }
    #[inline]
    fn into_shared(self) -> SharedBlock<T> {
        match self {
            In::Owned(b) => b,
            In::Borrowed(b) => b.clone(),
        }
    }
}
impl<T> Deref for In<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        self.block()
    }
}

/// v0.2's sealed `Downstream`, plus `report` to collect counters after the run.
trait Down<T>: Send {
    fn push(&mut self, input: In<'_, T>);
    fn report(&self, stats: &mut Vec<Stat>);
}

/// Where a sync processor's output goes: `Em` (dyn outputs, v0.2) or `Next` (static chain).
trait Emit<T> {
    fn emit_shared(&mut self, block: SharedBlock<T>);
    fn forward(&mut self, input: In<'_, T>);
}

/// v0.2's `Emitter`.
struct Em<'a, T> {
    outs: &'a mut [Box<dyn Down<T>>],
}
impl<T> Emit<T> for Em<'_, T> {
    #[inline]
    fn emit_shared(&mut self, block: SharedBlock<T>) {
        if let Some((last, rest)) = self.outs.split_last_mut() {
            for out in rest {
                out.push(In::Borrowed(&block));
            }
            last.push(In::Owned(block));
        }
    }
    #[inline]
    fn forward(&mut self, input: In<'_, T>) {
        match input {
            In::Owned(block) => self.emit_shared(block),
            In::Borrowed(block) => {
                for out in self.outs.iter_mut() {
                    out.push(In::Borrowed(block));
                }
            }
        }
    }
}

/// Static emitter: the next stage is a concrete type, so the call can be inlined.
struct Next<'a, D>(&'a mut D);
impl<T, D: Down<T>> Emit<T> for Next<'_, D> {
    #[inline]
    fn emit_shared(&mut self, block: SharedBlock<T>) {
        self.0.push(In::Owned(block))
    }
    #[inline]
    fn forward(&mut self, input: In<'_, T>) {
        self.0.push(input)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Counters {
    n: u64,
    acc: u64,
    yields: u64,
}
trait Report {
    fn counters(&self) -> Counters;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    SyncStage,
    AsyncStage,
    Sink,
}
#[derive(Clone, Copy, Debug)]
struct Stat {
    role: Role,
    c: Counters,
    owned: u64,
}
impl Stat {
    fn stage(role: Role, c: Counters) -> Self {
        Self { role, c, owned: 0 }
    }
}

/// The v0.2 `Processor` shape (see deviation 1).
trait SProc: Report + Send + 'static {
    type In: Payload;
    type Out: Payload;
    fn process<E: Emit<Self::Out>>(&mut self, input: In<'_, Self::In>, out: &mut E);
}

/// A stage in a dyn segment (D1): `Box<dyn Down>` outputs, no lock.
struct Node<P: SProc> {
    p: P,
    outs: Vec<Box<dyn Down<P::Out>>>,
}
impl<P: SProc> Down<P::In> for Node<P> {
    #[inline]
    fn push(&mut self, input: In<'_, P::In>) {
        let mut out = Em {
            outs: self.outs.as_mut_slice(),
        };
        self.p.process(input, &mut out);
    }
    fn report(&self, stats: &mut Vec<Stat>) {
        stats.push(Stat::stage(Role::SyncStage, self.p.counters()));
        for out in &self.outs {
            out.report(stats);
        }
    }
}

/// A stage in a monomorphized static chain.
struct SStage<P, D> {
    p: P,
    next: D,
}
impl<P, D> SStage<P, D> {
    fn new(p: P, next: D) -> Self {
        Self { p, next }
    }
}
impl<T: Payload, P: SProc<In = T, Out = T>, D: Down<T>> Down<T> for SStage<P, D> {
    #[inline]
    fn push(&mut self, input: In<'_, T>) {
        self.p.process(input, &mut Next(&mut self.next));
    }
    fn report(&self, stats: &mut Vec<Stat>) {
        stats.push(Stat::stage(Role::SyncStage, self.p.counters()));
        self.next.report(stats);
    }
}

impl<T: Payload> Down<T> for Sink<T> {
    #[inline]
    fn push(&mut self, input: In<'_, T>) {
        if !input.block().ptr_eq(&self.pool[self.idx]) {
            sink_mismatch(self.n);
        }
        if let In::Owned(_) = input {
            self.owned += 1;
        }
        self.idx += 1;
        if self.idx == self.pool.len() {
            self.idx = 0;
        }
        self.n += 1;
    }
    fn report(&self, stats: &mut Vec<Stat>) {
        stats.push(Stat {
            role: Role::Sink,
            c: Counters {
                n: self.n,
                ..Counters::default()
            },
            owned: self.owned,
        });
    }
}

/// S dyn `Node`s in front of `tail`.
fn dyn_chain<T: Payload, const READ: bool>(
    stages: usize,
    tail: Box<dyn Down<T>>,
) -> Box<dyn Down<T>> {
    let mut chain = tail;
    for _ in 0..stages {
        chain = Box::new(Node {
            p: Work::<T, READ, false>::new(0),
            outs: vec![chain],
        });
    }
    chain
}

/// `nest!(SStage, mk, sink; x x x)` = `SStage::new(mk, SStage::new(mk, SStage::new(mk, sink)))`.
macro_rules! nest {
    ($stage:ident, $mk:expr, $sink:expr;) => { $sink };
    ($stage:ident, $mk:expr, $sink:expr; x $($rest:tt)*) => {
        $stage::new($mk, nest!($stage, $mk, $sink; $($rest)*))
    };
}

// ------------------------------------------------------------------------------------------------
// Async stages: the trait under test, exactly the API sketch's shape.
// ------------------------------------------------------------------------------------------------

/// The sketch's `Reason`. No processor fails in this experiment; the type keeps the trait's shape.
#[allow(dead_code)]
#[derive(Clone, Debug)]
struct Reason(Arc<dyn std::error::Error + Send + Sync>);

#[cold]
#[inline(never)]
fn processor_failed(e: Reason) -> ! {
    panic!("processor failed: {}", e.0)
}

/// The API sketch's `AsyncProcessor` (§4.1), implemented below with `async fn`.
trait AProc: Report + Send + 'static {
    type In: Payload;
    type Out: Payload;
    fn process<'a>(
        &'a mut self,
        input: In<'a, Self::In>,
        out: &'a mut AEm<Self::Out>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a;
}

/// The output side of an async processor (the sketch's `AsyncEmitter`), in one of two shapes:
/// a head buffer the driver runs through the fused tail `outs` after the future completes
/// (`buffer`, the sketch), or direct calls into `outs` from inside the poll (`inline`).
/// Async stages inside `async-static`, `async-dyn-boxed` and `async-domain` have no `outs`:
/// their chain or domain pops `buf` into the next stage.
///
/// `buf` is a ring (`VecDeque`) drained with `pop_front`: `Vec::drain` cost an out-of-line
/// `Drain::drop` call per stage per block, which is not inherent to a head buffer.
struct AEm<T> {
    buf: VecDeque<SharedBlock<T>>,
    outs: Vec<Box<dyn Down<T>>>,
    inline: bool,
}
impl<T> AEm<T> {
    fn buffered() -> Self {
        Self::with_tail(Vec::new(), false)
    }
    /// A buffer with no tail, sized up front: a domain edge (`Edge`).
    fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: VecDeque::with_capacity(capacity),
            outs: Vec::new(),
            inline: false,
        }
    }
    fn with_tail(outs: Vec<Box<dyn Down<T>>>, inline: bool) -> Self {
        Self {
            buf: VecDeque::with_capacity(16),
            outs,
            inline,
        }
    }
    #[inline]
    fn forward(&mut self, input: In<'_, T>) {
        if self.inline {
            Em {
                outs: self.outs.as_mut_slice(),
            }
            .forward(input)
        } else {
            self.buf.push_back(input.into_shared())
        }
    }
    /// Runs buffered outputs through the fused tail: what the pipe does between polls.
    #[inline]
    fn flush(&mut self) {
        while let Some(block) = self.buf.pop_front() {
            Em {
                outs: self.outs.as_mut_slice(),
            }
            .emit_shared(block);
        }
    }
    fn report(&self, stats: &mut Vec<Stat>) {
        for out in &self.outs {
            out.report(stats);
        }
    }
}

/// The processor every variant runs: count, optionally read every byte, forward.
struct Work<T, const READ: bool, const PEND: bool> {
    c: Counters,
    every: u64,
    countdown: u64,
    _t: PhantomData<fn() -> T>,
}
impl<T, const READ: bool, const PEND: bool> Work<T, READ, PEND> {
    fn new(every: u64) -> Self {
        assert_eq!(PEND, every > 0);
        Self {
            c: Counters::default(),
            every,
            countdown: if every == 0 { u64::MAX } else { every },
            _t: PhantomData,
        }
    }
}
impl<T, const READ: bool, const PEND: bool> Report for Work<T, READ, PEND> {
    fn counters(&self) -> Counters {
        self.c
    }
}
impl<T: Payload, const READ: bool, const PEND: bool> SProc for Work<T, READ, PEND> {
    type In = T;
    type Out = T;
    #[inline]
    fn process<E: Emit<T>>(&mut self, input: In<'_, T>, out: &mut E) {
        self.c.n += 1;
        if READ {
            self.c.acc = self.c.acc.wrapping_add(input.read());
        }
        out.forward(input);
    }
}
impl<T: Payload, const READ: bool, const PEND: bool> AProc for Work<T, READ, PEND> {
    type In = T;
    type Out = T;
    async fn process<'a>(
        &'a mut self,
        input: In<'a, T>,
        out: &'a mut AEm<T>,
    ) -> Result<(), Reason> {
        self.c.n += 1;
        if READ {
            self.c.acc = self.c.acc.wrapping_add(input.read());
        }
        if PEND {
            self.countdown -= 1;
            if self.countdown == 0 {
                self.countdown = self.every;
                self.c.yields += 1;
                YieldOnce(false).await;
            }
        }
        out.forward(input);
        Ok(())
    }
}

/// H1's compile check: `spawn` stands for any executor's bound.
fn spawn<F: Future + Send + 'static>(f: F) -> F {
    f
}

/// The async head's driver loop, monomorphized per processor.
async fn head_loop<P: AProc>(
    p: &mut P,
    em: &mut AEm<P::Out>,
    src: &mut Src<P::In>,
    n: u64,
) -> Result<(), Reason> {
    for _ in 0..n {
        p.process(In::Owned(src.next()), em).await?;
        em.flush();
    }
    Ok(())
}

/// H1, compile half: for a *generic* `P: AProc`, the driver future is `Send + 'static`, with no
/// return-type notation, because the trait's RPITIT declares `+ Send`. If that ever stops
/// holding, this function stops compiling. `async-head` runs exactly this future.
fn spawnable_head_driver<P: AProc>(
    mut p: P,
    mut em: AEm<P::Out>,
    mut src: Src<P::In>,
    n: u64,
) -> impl Future<Output = (P, AEm<P::Out>, Src<P::In>)> + Send + 'static {
    spawn(async move {
        if let Err(e) = head_loop(&mut p, &mut em, &mut src, n).await {
            processor_failed(e);
        }
        (p, em, src)
    })
}

/// An async chain link: the static async segment.
trait ADown<T>: Send {
    fn apush<'a>(
        &'a mut self,
        input: In<'a, T>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a;
    fn areport(&self, stats: &mut Vec<Stat>);
}
struct AStage<P: AProc, D> {
    p: P,
    em: AEm<P::Out>,
    next: D,
}
impl<P: AProc, D> AStage<P, D> {
    fn new(p: P, next: D) -> Self {
        Self {
            p,
            em: AEm::buffered(),
            next,
        }
    }
}
impl<T: Payload, P: AProc<In = T, Out = T>, D: ADown<T>> ADown<T> for AStage<P, D> {
    async fn apush<'a>(&'a mut self, input: In<'a, T>) -> Result<(), Reason> {
        self.p.process(input, &mut self.em).await?;
        while let Some(block) = self.em.buf.pop_front() {
            self.next.apush(In::Owned(block)).await?;
        }
        Ok(())
    }
    fn areport(&self, stats: &mut Vec<Stat>) {
        stats.push(Stat::stage(Role::AsyncStage, self.p.counters()));
        self.next.areport(stats);
    }
}
impl<T: Payload> ADown<T> for Sink<T> {
    async fn apush<'a>(&'a mut self, input: In<'a, T>) -> Result<(), Reason> {
        Down::push(self, input);
        Ok(())
    }
    fn areport(&self, stats: &mut Vec<Stat>) {
        Down::report(self, stats);
    }
}

/// The whole static async segment as one future.
async fn segment<T: Payload, D: ADown<T>>(
    chain: &mut D,
    src: &mut Src<T>,
    n: u64,
) -> Result<(), Reason> {
    for _ in 0..n {
        chain.apush(In::Owned(src.next())).await?;
    }
    Ok(())
}

/// async_trait style: a dyn-compatible async trait returning a boxed future per call.
trait DynAProc<T>: Send {
    fn process_boxed<'a>(
        &'a mut self,
        input: In<'a, T>,
        out: &'a mut AEm<T>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Reason>> + Send + 'a>>;
    fn counters_dyn(&self) -> Counters;
}
impl<T: Payload, P: AProc<In = T, Out = T>> DynAProc<T> for P {
    fn process_boxed<'a>(
        &'a mut self,
        input: In<'a, T>,
        out: &'a mut AEm<T>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Reason>> + Send + 'a>> {
        Box::pin(self.process(input, out))
    }
    fn counters_dyn(&self) -> Counters {
        self.counters()
    }
}
struct BoxedStage<T> {
    p: Box<dyn DynAProc<T>>,
    em: AEm<T>,
}
/// Depth-first through the boxed stages, like the sync chain.
fn run_boxed_chain<T>(
    stages: &mut [BoxedStage<T>],
    sink: &mut dyn Down<T>,
    input: In<'_, T>,
    pendings: &mut u64,
) {
    let Some((first, rest)) = stages.split_first_mut() else {
        sink.push(input);
        return;
    };
    if let Err(e) = poll_noop(first.p.process_boxed(input, &mut first.em), pendings) {
        processor_failed(e);
    }
    while let Some(block) = first.em.buf.pop_front() {
        run_boxed_chain(rest, sink, In::Owned(block), pendings);
    }
}

// ------------------------------------------------------------------------------------------------
// async-domain: B's "Kernels on Domains", reduced to one thread.
// ------------------------------------------------------------------------------------------------

/// A task's "poll me" flag. Its Waker sets it, and so does a push onto the task's input edge.
struct Flag(AtomicBool);
impl Flag {
    #[inline]
    fn set(&self) {
        self.0.store(true, Ordering::Relaxed)
    }
    #[inline]
    fn take(&self) -> bool {
        let set = self.0.load(Ordering::Relaxed);
        if set {
            self.0.store(false, Ordering::Relaxed);
        }
        set
    }
}
impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.set()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.set()
    }
}

/// B's `LocalEdge`, as the plan specifies it: an `Rc<RefCell<..>>` around a `VecDeque`, plus the
/// reader's flag. The deque is the writing kernel's emitter buffer (`AEm::buf`), so a kernel's
/// output goes straight onto its output edge: one push and one pop per block per stage, as in
/// B's LocalEdge, not a push/pop into a private buffer followed by a second push/pop.
struct Edge<T> {
    q: RefCell<AEm<T>>,
    closed: Cell<bool>,
    reader: Arc<Flag>,
}

thread_local! {
    /// Pending results returned by `Park` on this thread, so the domain's Pending count can be
    /// split exactly into parks and `--pending-every` yields.
    static PARKS: Cell<u64> = const { Cell::new(0) };
}

/// Returns Pending once without waking: the domain polls the task again once its flag is set.
struct Park(bool);
impl Future for Park {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            PARKS.with(|c| c.set(c.get() + 1));
            Poll::Pending
        }
    }
}

/// One kernel task: up to `batch` blocks per poll, then back to the domain.
///
/// The kernel holds its output edge for the whole batch, also across a Pending inside `process`,
/// and sets the reader's flag once at the end: the reader sees the batch when the kernel is done
/// with it, as with B's publish at the end of `work()`. A reader whose input is held this way
/// (its writer is suspended mid-batch) stops its own batch there and waits for its flag.
async fn kernel<T: Payload, P: AProc<In = T, Out = T>>(
    mut p: P,
    input: Rc<Edge<T>>,
    output: Rc<Edge<T>>,
    me: Arc<Flag>,
    batch: usize,
    stats: Rc<RefCell<Vec<Stat>>>,
) {
    loop {
        let mut n = 0;
        {
            let mut out = output.q.borrow_mut();
            while n < batch {
                let next = match input.q.try_borrow_mut() {
                    Ok(mut q) => q.buf.pop_front(),
                    Err(_) => None, // the writer is suspended mid-batch
                };
                let Some(block) = next else { break };
                if let Err(e) = p.process(In::Owned(block), &mut out).await {
                    processor_failed(e);
                }
                n += 1;
            }
        }
        if n > 0 {
            output.reader.set();
        }
        if n == batch {
            me.set(); // input may be left: run again next round
        } else if input.closed.get() && input.q.borrow().buf.is_empty() {
            output.closed.set(true);
            output.reader.set();
            stats
                .borrow_mut()
                .push(Stat::stage(Role::AsyncStage, p.counters()));
            return;
        }
        Park(false).await;
    }
}

struct Domain<T: Payload> {
    tasks: Vec<Pin<Box<dyn Future<Output = ()>>>>,
    flags: Vec<Arc<Flag>>,
    wakers: Vec<Waker>,
    done: Vec<bool>,
    /// `edges[i]` feeds task i; `edges[S]` feeds the sink.
    edges: Vec<Rc<Edge<T>>>,
    sink: Box<dyn Down<T>>,
    src: Src<T>,
    batch: usize,
    pushed: u64,
    sunk: u64,
    polls: u64,
    pendings: u64,
}
impl<T: Payload> Domain<T> {
    /// One round: the source tops edge 0 up to `batch` blocks (at most `limit` in total), every
    /// flagged task is polled once in topological order, and the sink drains the last edge.
    fn round(&mut self, limit: u64) {
        let s = self.tasks.len();
        let head = &self.edges[0];
        let before = self.pushed;
        {
            // No kernel writes edge 0, and its reader holds it only inside one pop.
            let q = &mut head.q.borrow_mut().buf;
            while q.len() < self.batch && self.pushed < limit {
                q.push_back(self.src.next());
                self.pushed += 1;
            }
        }
        let mut progress = self.pushed != before;
        if progress {
            head.reader.set();
        }
        for i in 0..s {
            if self.done[i] || !self.flags[i].take() {
                continue;
            }
            progress = true;
            self.polls += 1;
            let mut cx = Context::from_waker(&self.wakers[i]);
            match self.tasks[i].as_mut().poll(&mut cx) {
                Poll::Ready(()) => self.done[i] = true,
                Poll::Pending => self.pendings += 1,
            }
        }
        // The last kernel may be suspended mid-batch, holding the sink's edge: drain next round.
        if let Ok(mut em) = self.edges[s].q.try_borrow_mut() {
            while let Some(block) = em.buf.pop_front() {
                self.sink.push(In::Owned(block));
                self.sunk += 1;
                progress = true;
            }
        }
        assert!(progress, "async-domain stalled: no task was ready");
    }
}

// ------------------------------------------------------------------------------------------------
// Pipes: producer thread -> ring02 -> consumer thread running the head and its tail.
// ------------------------------------------------------------------------------------------------

trait PipeHead<T>: Send + 'static {
    fn on_block(&mut self, item: &SharedBlock<T>, cx: &mut Context<'_>);
    fn finish(self) -> (Vec<Stat>, u64);
}

/// `sync-pipe`: the head is a dyn node read in place from the ring slot, as in v0.2's
/// `run_subscriber` (minus its per-batch lock).
struct SyncHead<T> {
    chain: Vec<Box<dyn Down<T>>>,
}
impl<T: Payload> PipeHead<T> for SyncHead<T> {
    #[inline]
    fn on_block(&mut self, item: &SharedBlock<T>, _: &mut Context<'_>) {
        Em {
            outs: self.chain.as_mut_slice(),
        }
        .forward(In::Borrowed(item));
    }
    fn finish(self) -> (Vec<Stat>, u64) {
        let mut stats = Vec::new();
        for c in &self.chain {
            c.report(&mut stats);
        }
        (stats, 0)
    }
}

/// `async-pipe`: `block_on` per block with a reused thread waker, then the tail.
struct AsyncHead<P: AProc> {
    p: P,
    em: AEm<P::Out>,
    pendings: u64,
}
impl<T: Payload, P: AProc<In = T, Out = T>> PipeHead<T> for AsyncHead<P> {
    #[inline]
    fn on_block(&mut self, item: &SharedBlock<T>, cx: &mut Context<'_>) {
        let result = {
            let mut fut = pin!(self.p.process(In::Borrowed(item), &mut self.em));
            loop {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(r) => break r,
                    Poll::Pending => {
                        self.pendings += 1;
                        std::thread::park();
                    }
                }
            }
        };
        if let Err(e) = result {
            processor_failed(e);
        }
        self.em.flush();
    }
    fn finish(self) -> (Vec<Stat>, u64) {
        let mut stats = vec![Stat::stage(Role::AsyncStage, self.p.counters())];
        self.em.report(&mut stats);
        (stats, self.pendings)
    }
}

// ------------------------------------------------------------------------------------------------
// Runners. Each runs `w` warmup blocks, then times `n` blocks, through the same structures.
// ------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Variant {
    Harness,
    SyncDyn,
    SyncStatic,
    AsyncStatic,
    AsyncHead,
    AsyncDynBoxed,
    AsyncDomain,
    AsyncPipe,
    SyncPipe,
}
impl Variant {
    fn is_async(self) -> bool {
        matches!(
            self,
            Variant::AsyncStatic
                | Variant::AsyncHead
                | Variant::AsyncDynBoxed
                | Variant::AsyncDomain
                | Variant::AsyncPipe
        )
    }
    fn uses_emit(self) -> bool {
        matches!(self, Variant::AsyncHead | Variant::AsyncPipe)
    }
    fn is_pipe(self) -> bool {
        matches!(self, Variant::AsyncPipe | Variant::SyncPipe)
    }
    fn is_static(self) -> bool {
        matches!(self, Variant::SyncStatic | Variant::AsyncStatic)
    }
    /// (sync stages, async stages) for S stages.
    fn roles(self, s: usize) -> (usize, usize) {
        match self {
            Variant::Harness => (0, 0),
            Variant::SyncDyn | Variant::SyncStatic | Variant::SyncPipe => (s, 0),
            Variant::AsyncHead | Variant::AsyncPipe => (s - 1, 1),
            Variant::AsyncStatic | Variant::AsyncDynBoxed | Variant::AsyncDomain => (0, s),
        }
    }
    fn name(self) -> String {
        self.to_possible_value().unwrap().get_name().to_string()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PayloadKind {
    U64,
    #[value(name = "4k")]
    K4,
    #[value(name = "64k")]
    K64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum WorkKind {
    Forward,
    Read,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum EmitKind {
    Buffer,
    Inline,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum WaitKind {
    Block,
    Spin,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DriverKind {
    Future,
    Poll,
}

struct Cfg {
    variant: Variant,
    s: usize,
    w: u64,
    n: u64,
    total: u64,
    every: u64,
    batch: usize,
    inline: bool,
    depth: usize,
    wait: WaitKind,
    driver: DriverKind,
}

struct Outcome {
    m: Measured,
    stats: Vec<Stat>,
    /// Pending results the driver saw (for the domain: every task poll that returned Pending).
    pendings: u64,
    polls: u64,
    /// async-domain: how many of `pendings` were `Park`s (the rest are `--pending-every` yields).
    parks: u64,
}

fn run_sync_dyn<T: Payload, const READ: bool>(cfg: &Cfg, pool: &Pool<T>, stages: usize) -> Outcome {
    let mut head: Vec<Box<dyn Down<T>>> =
        vec![dyn_chain::<T, READ>(stages, Box::new(Sink::new(pool)))];
    let mut src = Src::new(pool);
    for _ in 0..cfg.w {
        Em {
            outs: head.as_mut_slice(),
        }
        .forward(In::Owned(src.next()));
    }
    let meter = Meter::start();
    for _ in 0..cfg.n {
        Em {
            outs: head.as_mut_slice(),
        }
        .forward(In::Owned(src.next()));
    }
    let m = meter.stop();
    let mut stats = Vec::new();
    head[0].report(&mut stats);
    Outcome {
        m,
        stats,
        pendings: 0,
        polls: 0,
        parks: 0,
    }
}

fn run_sync_static<T: Payload, D: Down<T>>(cfg: &Cfg, pool: &Pool<T>, mut chain: D) -> Outcome {
    let mut src = Src::new(pool);
    for _ in 0..cfg.w {
        chain.push(In::Owned(src.next()));
    }
    let meter = Meter::start();
    for _ in 0..cfg.n {
        chain.push(In::Owned(src.next()));
    }
    let m = meter.stop();
    let mut stats = Vec::new();
    chain.report(&mut stats);
    Outcome {
        m,
        stats,
        pendings: 0,
        polls: 0,
        parks: 0,
    }
}

fn run_async_static<T: Payload, D: ADown<T>>(cfg: &Cfg, pool: &Pool<T>, mut chain: D) -> Outcome {
    let mut src = Src::new(pool);
    let mut pendings = 0;
    if let Err(e) = poll_noop(segment(&mut chain, &mut src, cfg.w), &mut pendings) {
        processor_failed(e);
    }
    let meter = Meter::start();
    if let Err(e) = poll_noop(segment(&mut chain, &mut src, cfg.n), &mut pendings) {
        processor_failed(e);
    }
    let m = meter.stop();
    let mut stats = Vec::new();
    chain.areport(&mut stats);
    Outcome {
        m,
        stats,
        pendings,
        polls: 0,
        parks: 0,
    }
}

/// `async-head --driver poll`: a plain loop polls each block's `process` future in place (pinned
/// on the stack, `Waker::noop()`, re-polled at once after Pending), then flushes the head buffer.
/// The same per-block shape as `async-pipe`'s `on_block`, on one thread. It is not a design a
/// non-blocking executor can use (the future cannot outlive the call), but it shows what the
/// RPITIT future itself costs when LLVM can inline its poll into the caller.
fn run_async_head_poll<T: Payload, P: AProc<In = T, Out = T>>(
    cfg: &Cfg,
    pool: &Pool<T>,
    mut head: P,
    tail: Box<dyn Down<T>>,
) -> Outcome {
    let mut em = AEm::with_tail(vec![tail], cfg.inline);
    let mut src = Src::new(pool);
    let mut pendings = 0;
    for _ in 0..cfg.w {
        poll_head(&mut head, &mut em, src.next(), &mut pendings);
    }
    let meter = Meter::start();
    for _ in 0..cfg.n {
        poll_head(&mut head, &mut em, src.next(), &mut pendings);
    }
    let m = meter.stop();
    let mut stats = vec![Stat::stage(Role::AsyncStage, head.counters())];
    em.report(&mut stats);
    Outcome {
        m,
        stats,
        pendings,
        polls: 0,
        parks: 0,
    }
}

#[inline(always)]
fn poll_head<P: AProc>(
    p: &mut P,
    em: &mut AEm<P::Out>,
    block: SharedBlock<P::In>,
    pendings: &mut u64,
) {
    if let Err(e) = poll_noop(p.process(In::Owned(block), em), pendings) {
        processor_failed(e);
    }
    em.flush();
}

fn run_async_head<T: Payload, P: AProc<In = T, Out = T>>(
    cfg: &Cfg,
    pool: &Pool<T>,
    head: P,
    tail: Box<dyn Down<T>>,
) -> Outcome {
    type Driver<P, T> = Pin<Box<dyn Future<Output = (P, AEm<T>, Src<T>)> + Send>>;
    let em = AEm::with_tail(vec![tail], cfg.inline);
    let mut pendings = 0;
    // The driver future is boxed once per run, as a Pipe would box it once at spawn.
    let warmup: Driver<P, T> = Box::pin(spawnable_head_driver(head, em, Src::new(pool), cfg.w));
    let (head, em, src) = poll_noop(warmup, &mut pendings);
    let timed: Driver<P, T> = Box::pin(spawnable_head_driver(head, em, src, cfg.n));
    let meter = Meter::start();
    let (head, em, _src) = poll_noop(timed, &mut pendings);
    let m = meter.stop();
    let mut stats = vec![Stat::stage(Role::AsyncStage, head.counters())];
    em.report(&mut stats);
    Outcome {
        m,
        stats,
        pendings,
        polls: 0,
        parks: 0,
    }
}

fn run_async_boxed<T: Payload, const READ: bool, const PEND: bool>(
    cfg: &Cfg,
    pool: &Pool<T>,
) -> Outcome {
    let mut stages: Vec<BoxedStage<T>> = (0..cfg.s)
        .map(|_| BoxedStage {
            p: Box::new(Work::<T, READ, PEND>::new(cfg.every)),
            em: AEm::buffered(),
        })
        .collect();
    let mut sink: Box<dyn Down<T>> = Box::new(Sink::new(pool));
    let mut src = Src::new(pool);
    let mut pendings = 0;
    for _ in 0..cfg.w {
        run_boxed_chain(
            &mut stages,
            sink.as_mut(),
            In::Owned(src.next()),
            &mut pendings,
        );
    }
    let meter = Meter::start();
    for _ in 0..cfg.n {
        run_boxed_chain(
            &mut stages,
            sink.as_mut(),
            In::Owned(src.next()),
            &mut pendings,
        );
    }
    let m = meter.stop();
    let mut stats: Vec<Stat> = stages
        .iter()
        .map(|st| Stat::stage(Role::AsyncStage, st.p.counters_dyn()))
        .collect();
    sink.report(&mut stats);
    Outcome {
        m,
        stats,
        pendings,
        polls: 0,
        parks: 0,
    }
}

fn run_async_domain<T: Payload, const READ: bool, const PEND: bool>(
    cfg: &Cfg,
    pool: &Pool<T>,
) -> Outcome {
    let s = cfg.s;
    // Every flag starts set, so each task runs once up to its first Park.
    let flags: Vec<Arc<Flag>> = (0..=s)
        .map(|_| Arc::new(Flag(AtomicBool::new(true))))
        .collect();
    let edges: Vec<Rc<Edge<T>>> = flags
        .iter()
        .map(|f| {
            Rc::new(Edge {
                q: RefCell::new(AEm::with_capacity(4 * cfg.batch + 64)),
                closed: Cell::new(false),
                reader: Arc::clone(f),
            })
        })
        .collect();
    let stats = Rc::new(RefCell::new(Vec::new()));
    let tasks = (0..s)
        .map(|i| {
            Box::pin(kernel(
                Work::<T, READ, PEND>::new(cfg.every),
                Rc::clone(&edges[i]),
                Rc::clone(&edges[i + 1]),
                Arc::clone(&flags[i]),
                cfg.batch,
                Rc::clone(&stats),
            )) as Pin<Box<dyn Future<Output = ()>>>
        })
        .collect();
    let wakers = flags[..s]
        .iter()
        .map(|f| Waker::from(Arc::clone(f)))
        .collect();
    let mut d = Domain {
        tasks,
        flags,
        wakers,
        done: vec![false; s],
        edges,
        sink: Box::new(Sink::new(pool)),
        src: Src::new(pool),
        batch: cfg.batch,
        pushed: 0,
        sunk: 0,
        polls: 0,
        pendings: 0,
    };
    let parks_before = PARKS.with(|c| c.get());
    // Setup: every task runs once to its first Park.
    d.round(0);
    // Warmup, drained completely, so the timed region starts with empty edges.
    while d.sunk < cfg.w {
        d.round(cfg.w);
    }
    let meter = Meter::start();
    while d.sunk < cfg.total {
        d.round(cfg.total);
    }
    let m = meter.stop();
    d.edges[0].closed.set(true);
    d.edges[0].reader.set();
    while d.done.iter().any(|done| !done) {
        d.round(cfg.total);
    }
    let mut all = stats.borrow().clone();
    d.sink.report(&mut all);
    Outcome {
        m,
        stats: all,
        pendings: d.pendings,
        polls: d.polls,
        parks: PARKS.with(|c| c.get()) - parks_before,
    }
}

fn run_pipe<T: Payload, H: PipeHead<T>>(cfg: &Cfg, pool: &Pool<T>, mut head: H) -> Outcome {
    let wait = match cfg.wait {
        WaitKind::Block => ring02::WaitStrategy::default(),
        WaitKind::Spin => ring02::WaitStrategy::Spin,
    };
    let (mut producer, mut subs) = ring02::ring::<SharedBlock<T>>(cfg.depth, 1, wait);
    let mut sub = subs.pop().expect("one subscriber");
    let ready = Arc::new(Barrier::new(2));
    let (w, total) = (cfg.w, cfg.total);
    let consumer = {
        let ready = Arc::clone(&ready);
        std::thread::Builder::new()
            .name("e3-consumer".into())
            .spawn(move || {
                let waker = thread_waker(); // created once, on this thread
                let mut cx = Context::from_waker(&waker);
                ready.wait();
                let mut seen = 0u64;
                let mut meter = None;
                sub.run(
                    || (),
                    |_, item| {
                        if seen == w {
                            meter = Some(Meter::start());
                        }
                        head.on_block(item, &mut cx);
                        seen += 1;
                        ControlFlow::Continue(())
                    },
                );
                let m = meter.expect("the consumer saw no timed block").stop();
                drop(sub);
                assert_eq!(seen, total, "the consumer saw {seen} of {total} blocks");
                let (stats, pendings) = head.finish();
                (m, stats, pendings)
            })
            .expect("failed to spawn the consumer thread")
    };
    ready.wait();
    let mut src = Src::new(pool);
    for _ in 0..total {
        if producer.push(src.next()).is_err() {
            break; // the consumer is gone; its panic is re-raised below
        }
    }
    drop(producer);
    let (m, stats, pendings) = consumer
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    Outcome {
        m,
        stats,
        pendings,
        polls: 0,
        parks: 0,
    }
}

fn run_variant<T: Payload, const READ: bool, const PEND: bool>(
    cfg: &Cfg,
    pool: &Pool<T>,
) -> Outcome {
    let work = || Work::<T, READ, PEND>::new(cfg.every);
    let sync_work = || Work::<T, READ, false>::new(0);
    let sink = || Sink::new(pool);
    match cfg.variant {
        Variant::Harness => run_sync_dyn::<T, READ>(cfg, pool, 0),
        Variant::SyncDyn => run_sync_dyn::<T, READ>(cfg, pool, cfg.s),
        Variant::SyncStatic => match cfg.s {
            1 => run_sync_static(cfg, pool, nest!(SStage, sync_work(), sink(); x)),
            4 => run_sync_static(cfg, pool, nest!(SStage, sync_work(), sink(); x x x x)),
            8 => run_sync_static(
                cfg,
                pool,
                nest!(SStage, sync_work(), sink(); x x x x x x x x),
            ),
            _ => unreachable!("validated"),
        },
        Variant::AsyncStatic => match cfg.s {
            1 => run_async_static(cfg, pool, nest!(AStage, work(), sink(); x)),
            4 => run_async_static(cfg, pool, nest!(AStage, work(), sink(); x x x x)),
            8 => run_async_static(cfg, pool, nest!(AStage, work(), sink(); x x x x x x x x)),
            _ => unreachable!("validated"),
        },
        Variant::AsyncHead if cfg.driver == DriverKind::Poll => run_async_head_poll(
            cfg,
            pool,
            work(),
            dyn_chain::<T, READ>(cfg.s - 1, Box::new(sink())),
        ),
        Variant::AsyncHead => run_async_head(
            cfg,
            pool,
            work(),
            dyn_chain::<T, READ>(cfg.s - 1, Box::new(sink())),
        ),
        Variant::AsyncDynBoxed => run_async_boxed::<T, READ, PEND>(cfg, pool),
        Variant::AsyncDomain => run_async_domain::<T, READ, PEND>(cfg, pool),
        Variant::AsyncPipe => run_pipe(
            cfg,
            pool,
            AsyncHead {
                p: work(),
                em: AEm::with_tail(
                    vec![dyn_chain::<T, READ>(cfg.s - 1, Box::new(sink()))],
                    cfg.inline,
                ),
                pendings: 0,
            },
        ),
        Variant::SyncPipe => run_pipe(
            cfg,
            pool,
            SyncHead {
                chain: vec![dyn_chain::<T, READ>(cfg.s, Box::new(sink()))],
            },
        ),
    }
}

/// What every stage's checksum must be after `total` blocks from the start of the pool.
fn expected_acc<T: Payload>(pool: &[SharedBlock<T>], total: u64) -> u64 {
    let vals: Vec<u64> = pool.iter().map(|b| b.read()).collect();
    let add = |a: u64, v: &u64| a.wrapping_add(*v);
    let len = vals.len() as u64;
    let cycle = vals.iter().fold(0, add);
    let rest = vals[..(total % len) as usize].iter().fold(0, add);
    cycle.wrapping_mul(total / len).wrapping_add(rest)
}

fn run_payload<T: Payload>(
    cfg: &Cfg,
    pool: Vec<SharedBlock<T>>,
    read: bool,
) -> (Outcome, Option<u64>) {
    let pool = Arc::new(pool);
    let expected = read.then(|| expected_acc(&pool, cfg.total));
    let out = match (read, cfg.every > 0) {
        (false, false) => run_variant::<T, false, false>(cfg, &pool),
        (false, true) => run_variant::<T, false, true>(cfg, &pool),
        (true, false) => run_variant::<T, true, false>(cfg, &pool),
        (true, true) => run_variant::<T, true, true>(cfg, &pool),
    };
    (out, expected)
}

// ------------------------------------------------------------------------------------------------
// Verification and the result line.
// ------------------------------------------------------------------------------------------------

fn ensure(ok: bool, what: impl FnOnce() -> String) {
    if !ok {
        eprintln!("exp=e3 CHECK FAILED: {}", what());
        std::process::exit(1);
    }
}

fn verify(cfg: &Cfg, out: &Outcome, expected_acc: Option<u64>) {
    let total = cfg.total;
    let (mut sync_stages, mut async_stages, mut yields) = (0, 0, 0);
    let mut sinks = Vec::new();
    for (i, st) in out.stats.iter().enumerate() {
        match st.role {
            Role::Sink => {
                sinks.push(*st);
                continue;
            }
            Role::SyncStage => sync_stages += 1,
            Role::AsyncStage => async_stages += 1,
        }
        ensure(st.c.n == total, || {
            format!("stage {i} ({:?}) saw {} of {total} blocks", st.role, st.c.n)
        });
        if let Some(want) = expected_acc {
            ensure(st.c.acc == want, || {
                format!("stage {i} checksum {:#x}, expected {want:#x}", st.c.acc)
            });
        }
        let want_yields = match st.role {
            Role::AsyncStage if cfg.every > 0 => total / cfg.every,
            _ => 0,
        };
        ensure(st.c.yields == want_yields, || {
            format!(
                "stage {i} yielded {} times, expected {want_yields}",
                st.c.yields
            )
        });
        yields += st.c.yields;
    }
    let (want_sync, want_async) = cfg.variant.roles(cfg.s);
    ensure(
        sync_stages == want_sync && async_stages == want_async,
        || {
            format!(
            "found {sync_stages} sync + {async_stages} async stages, expected {want_sync} + {want_async}"
        )
        },
    );
    ensure(sinks.len() == 1, || format!("found {} sinks", sinks.len()));
    let sink = sinks[0];
    ensure(sink.c.n == total, || {
        format!("the sink saw {} of {total} blocks", sink.c.n)
    });
    let want_owned = match cfg.variant {
        Variant::SyncPipe => 0,
        Variant::AsyncPipe if cfg.inline => 0,
        _ => total,
    };
    ensure(sink.owned == want_owned, || {
        format!(
            "{} of {total} blocks reached the sink by value, expected {want_owned}",
            sink.owned
        )
    });
    match cfg.variant {
        Variant::AsyncStatic | Variant::AsyncHead | Variant::AsyncDynBoxed | Variant::AsyncPipe => {
            ensure(out.pendings == yields, || {
                format!(
                    "the driver saw {} Pending, the stages yielded {yields} times",
                    out.pendings
                )
            })
        }
        Variant::AsyncDomain => ensure(out.pendings == yields + out.parks, || {
            format!(
                "the domain saw {} Pending, the stages parked {} and yielded {yields} times",
                out.pendings, out.parks
            )
        }),
        _ => ensure(out.pendings == 0, || {
            format!("{} Pending in a sync variant", out.pendings)
        }),
    }
    if cfg.variant != Variant::AsyncDynBoxed {
        let per_block = out.m.allocs as f64 / cfg.n as f64;
        ensure(per_block < 0.01, || {
            format!("{per_block:.3} allocations per block in a variant that must not allocate")
        });
    }
}

// ------------------------------------------------------------------------------------------------
// CLI.
// ------------------------------------------------------------------------------------------------

/// E3: sync vs async processor call overhead. See the doc comment at the top of the file.
#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_enum, default_value_t = Variant::SyncDyn)]
    variant: Variant,
    /// Stages between source and sink (static variants: 1, 4 or 8; ignored by harness)
    #[arg(long, default_value_t = 1)]
    stages: usize,
    #[arg(long, value_enum, default_value_t = PayloadKind::U64)]
    payload: PayloadKind,
    #[arg(long, value_enum, default_value_t = WorkKind::Forward)]
    work: WorkKind,
    /// Async variants: every async stage returns Pending once every N blocks (0 = never)
    #[arg(long, default_value_t = 0)]
    pending_every: u64,
    /// async-domain: blocks per task poll
    #[arg(long, default_value_t = 32)]
    batch: usize,
    /// Timed blocks
    #[arg(long, default_value_t = 2_000_000)]
    numblocks: u64,
    /// Untimed blocks first (default: min(numblocks / 10, 200000))
    #[arg(long)]
    warmup: Option<u64>,
    /// async-head, async-pipe: buffer = the sketch's head buffer; inline = call the tail in the poll
    #[arg(long, value_enum, default_value_t = EmitKind::Buffer)]
    emit: EmitKind,
    /// async-head: future = one driver future boxed once (a Pipe's shape); poll = poll each
    /// block's future in place from a plain loop (async-pipe's per-block shape, one thread)
    #[arg(long, value_enum, default_value_t = DriverKind::Future)]
    driver: DriverKind,
    /// Pipes: ring capacity in blocks
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Pipes: v0.2 wait strategy for both threads (block = the library default)
    #[arg(long, value_enum, default_value_t = WaitKind::Block)]
    wait: WaitKind,
    /// 4k/64k payloads: pool size in MiB (keep it well above L3)
    #[arg(long, default_value_t = 64)]
    pool_mib: usize,
    /// Accepted for the plan's CLI; allocations are always counted
    #[arg(long)]
    count_allocs: bool,
    /// Measure even if the machine is busy
    #[arg(long)]
    force: bool,
}

fn validate(a: &Args) -> Result<(), String> {
    if a.numblocks == 0 {
        return Err("--numblocks must be at least 1".into());
    }
    if a.variant.is_static() && ![1, 4, 8].contains(&a.stages) {
        return Err(format!(
            "--variant {} supports --stages 1, 4 or 8",
            a.variant.name()
        ));
    }
    if a.variant != Variant::Harness && a.stages == 0 {
        return Err("--stages must be at least 1 (use --variant harness for none)".into());
    }
    if a.pending_every > 0 && !a.variant.is_async() {
        return Err(format!(
            "--pending-every applies to async variants, not {}",
            a.variant.name()
        ));
    }
    if a.batch == 0 {
        return Err("--batch must be at least 1".into());
    }
    if a.depth < 2 {
        return Err("--depth must be at least 2".into());
    }
    Ok(())
}

fn main() {
    let args = Args::parse();
    let load1 = check_load(args.force);
    if let Err(e) = validate(&args) {
        eprintln!("e3_async_calls: {e}");
        std::process::exit(2);
    }
    let _ = args.count_allocs; // always on: see deviation 2
    let s = if args.variant == Variant::Harness {
        0
    } else {
        args.stages
    };
    let w = args.warmup.unwrap_or((args.numblocks / 10).min(200_000));
    let cfg = Cfg {
        variant: args.variant,
        s,
        w,
        n: args.numblocks,
        total: w + args.numblocks,
        every: args.pending_every,
        batch: args.batch,
        inline: args.emit == EmitKind::Inline,
        depth: args.depth,
        wait: args.wait,
        driver: args.driver,
    };
    let read = args.work == WorkKind::Read;
    let vec_pool = |bytes: usize| -> Vec<SharedBlock<Vec<u64>>> {
        bench::make_pool(args.pool_mib << 20, bytes)
            .into_iter()
            .map(SharedBlock::new)
            .collect()
    };
    let (out, expected, block_bytes) = match args.payload {
        PayloadKind::U64 => {
            let pool = (0..64u64).map(SharedBlock::new).collect();
            let (o, e) = run_payload::<u64>(&cfg, pool, read);
            (o, e, 8)
        }
        PayloadKind::K4 => {
            let (o, e) = run_payload(&cfg, vec_pool(4096), read);
            (o, e, 4096)
        }
        PayloadKind::K64 => {
            let (o, e) = run_payload(&cfg, vec_pool(65536), read);
            (o, e, 65536)
        }
    };
    verify(&cfg, &out, expected);

    let n = cfg.n as f64;
    let secs = out.m.elapsed.as_secs_f64();
    let ns_block = secs * 1e9 / n;
    let ns_stage = ns_block / s.max(1) as f64;
    let mblk_s = n / secs / 1e6;
    let na = "-".to_string();
    println!(
        "exp=e3 variant={} stages={s} payload={} work={} pending_every={} emit={} driver={} \
         batch={} wait={} \
         blocks={} warmup={w} pool_mib={} metric={ns_stage:.3} ns_stage={ns_stage:.3} \
         ns_block={ns_block:.2} \
         mblk_s={mblk_s:.2} gbs={:.2} cpu_ns_block={:.1} allocs_per_block={:.3} pendings={} \
         polls_per_block={:.3} sink_owned={:.2} load1={load1:.2}",
        args.variant.name(),
        args.payload.to_possible_value().unwrap().get_name(),
        args.work.to_possible_value().unwrap().get_name(),
        args.pending_every,
        if args.variant.uses_emit() {
            args.emit
                .to_possible_value()
                .unwrap()
                .get_name()
                .to_string()
        } else {
            na.clone()
        },
        if args.variant == Variant::AsyncHead {
            args.driver
                .to_possible_value()
                .unwrap()
                .get_name()
                .to_string()
        } else {
            na.clone()
        },
        if args.variant == Variant::AsyncDomain {
            args.batch.to_string()
        } else {
            na.clone()
        },
        if args.variant.is_pipe() {
            format!(
                "{}/{}",
                args.wait.to_possible_value().unwrap().get_name(),
                args.depth
            )
        } else {
            na.clone()
        },
        cfg.n,
        if args.payload == PayloadKind::U64 {
            na.clone()
        } else {
            args.pool_mib.to_string()
        },
        mblk_s * block_bytes as f64 / 1e3,
        out.m.cpu * 1e9 / n,
        out.m.allocs as f64 / n,
        out.pendings,
        out.polls as f64 / cfg.total as f64,
        out.stats
            .iter()
            .find(|st| st.role == Role::Sink)
            .map_or(0.0, |st| st.owned as f64 / cfg.total as f64),
    );
}
