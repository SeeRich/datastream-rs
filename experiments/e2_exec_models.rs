//! # E2: execution models
//!
//! Plan: `docs/research/04-design-synthesis-and-experiment-plan.md`, section 3.2 (ground rules in
//! 3.0). Measurement script: `experiments/run_e2.sh`.
//!
//! ## Question
//!
//! Which unit of execution should `datastream_rs::flow` use: a fused segment (v0.2), a segment
//! without per-stage locks, a stage per thread, a task per stage (FutureSDR), or a segment per
//! tokio task?
//!
//! ## Hypotheses (from the plan)
//!
//! - **H1:** a stage tree owned by the segment, with one lock per batch, costs at most 5 ns/stage
//!   for u64 pass-through, against 12.5 for v0.2's `DataStream` chain. A static `Chain<A, B>` costs
//!   at most 2 ns. Decision D1: adopt if `segment` saves at least 6 ns/stage over `v02-fused`;
//!   keep one `Arc<Mutex>` per node if it saves less than 4. Add an opt-in static `seal()` if
//!   `segment-static` beats `segment` by more than 3 ns/stage.
//! - **H2:** with S = 4 stages that each read every byte, the fused segment delivers at least 2x
//!   the GB/s per busy core of stage-per-thread at every block size, and stays within 25% of
//!   stage-per-thread's absolute throughput at 4-16 KiB while using 1 core instead of S + 1.
//! - **H3:** task-per-stage on tokio (mpsc between stages) reaches at most 50% of stage-per-thread
//!   at 4 KiB and at most 80% at 64 KiB. If confirmed it is rejected as the default.
//! - **H4:** a fused segment run as one tokio task fed by one mpsc channel is within 10% of the
//!   same segment on a thread at 16 KiB and above, and within 20% at 4 KiB. If it holds, tokio may
//!   run compute segments; otherwise sync segments default to Threads.
//! - **H5:** with a mutating stage (`xor`), v0.2 stage-per-thread copies every block at each
//!   thread boundary, while owned delivery makes no copies and is at least 30% faster at 64 KiB.
//!   If confirmed, `take()` on single-subscriber queues is a v1 must-have.
//!
//! ## Topology
//!
//! Every model runs the same linear chain of S identical stages. The source is always the main
//! thread. Threaded models put a queue between the source and the first group, and between
//! consecutive groups, so stage-per-thread uses S + 1 threads (as H2 assumes):
//!
//! ```text
//! fused:      source -> [s1 -> s2 -> ... -> sS]                          (1 thread)
//! threaded:   source -> Q -> [group 1] -> Q -> [group 2] ... -> [group K] (K + 1 threads)
//! ```
//!
//! ## Models (`--model`)
//!
//! | model            | unit                                    | queue           | per-block locks         |
//! |------------------|-----------------------------------------|-----------------|-------------------------|
//! | `v02-fused`      | v0.2 `DataStream` chain on the source   | none            | one per stage (v0.2)    |
//! | `segment`        | local `Box<dyn Down>` stage tree        | none            | one per `--batch` blocks|
//! | `segment-static` | monomorphized `SNode<A, SNode<B, ..>>`  | none            | one per `--batch` blocks|
//! | `v02-threads`    | v0.2 `ThreadedBuffer` between K groups  | v0.2 ring       | one per stage (v0.2)    |
//! | `ring-threads`   | local segments on K threads             | v0.2 ring (raw) | one per ring batch      |
//! | `tokio-tasks`    | one tokio task per stage (K = S)        | tokio mpsc      | one per recv batch      |
//! | `tokio-segment`  | K fused groups, one tokio task each     | tokio mpsc      | one per recv batch      |
//! | `mpsc-threads`   | K fused groups, one std thread each     | tokio mpsc      | one per recv batch      |
//!
//! - `v02-*` use only the public v0.2 API (`DataStream`, `ThreadedBuffer`, `Processor`).
//!   `v02-threads` needs a pass-through head `DataStream` on the source thread, because the public
//!   API can only feed a `ThreadedBuffer` from an upstream stage (as `throughput_monitor` does).
//! - `ring-threads` drives the unmodified v0.2 ring (`#[path = "../src/ring.rs"]`) directly, with
//!   the same lock-per-batch subscriber loop as v0.2's `run_subscriber`. `--deliver take` hands the
//!   block to the group *owned* (the single-subscriber `take()` of ring v3, decision D3);
//!   `--deliver borrow` hands it borrowed, exactly as v0.2 does (so a mutating stage copies).
//! - `tokio-*` source thread uses `blocking_send`. Each task loops: `recv_many(limit = --batch)`,
//!   take the segment lock once, push the batch through the fused group, release, then
//!   `send().await` the group's outputs (the D4 stash: never await inside the call chain).
//! - `mpsc-threads` runs that same group future, channels and source on K dedicated threads (the
//!   plan's `block_on` with a thread-unparking Waker) instead of tokio workers; default K = 1.
//!   It is H4's control: against `tokio-segment` only the executor differs, whereas against
//!   `ring-threads --segments 1` the queue differs too.
//!
//! ## Workloads (`--work`, all stages do the same work)
//!
//! - `forward`: data untouched (`Emitter::forward`).
//! - `read`: `bench::sum` over the block (the vetted read kernel), checked, then forwarded.
//! - `xor`: `into_writable`, XOR every word with a per-stage key, emit. A copy is counted when
//!   the data pointer changes across `into_writable`.
//! - `heavy`: `--passes P` multiply/xorshift rounds per word (compute-bound), checked, forwarded.
//!
//! `--payload u64 --work forward` replicates `examples/chain_overhead.rs` (one `SharedBlock<u64>`
//! per push, cloned from a 1024-entry pool).
//!
//! ## Sources (`--source`)
//!
//! - `pool`: pre-built blocks from a rotating pool of `--pool-mib` (64 MiB, above L3), never
//!   written; the source keeps a handle to each block.
//! - `recycle`: `throughput_monitor`'s recycling source: the producer writes every byte into the
//!   oldest buffer once nobody else holds it, and keeps a handle to each block. In fused models the
//!   same buffer comes back immediately, so it stays in cache (that is a real benefit of fusion).
//! - `owned`: a finite FIFO pool of buffers whose `Drop` returns them to the pool (a minimal D10
//!   `Buf`). The source keeps no handle, so the first mutating stage can take the block without a
//!   copy. Sized at max(`--pool-mib`, S x (queue capacity + 2 x `--batch`) + 256 buffers): FIFO
//!   reuse through at least 64 MiB keeps reads in DRAM, and the pool can hold every queue full,
//!   so it never throttles the source (`pool_waits=` reports how often the source found it empty;
//!   it must stay near 0) and the source cannot deadlock on a buffer pinned in a ring slot. The
//!   size depends only on the configuration (S >= K), so every model gets the same pool.
//! - `auto` (default): `owned` for `--work xor`, `pool` otherwise.
//!
//! ## Flags
//!
//! ```text
//! --model v02-fused|segment|segment-static|v02-threads|ring-threads|tokio-tasks|tokio-segment|
//!         mpsc-threads
//! --stages S (4)  --segments K  --work forward|read|xor|heavy (read)  --passes 4
//! --payload block|u64  --blocksize B (4096)  --numblocks N (1000000)  --secs T (0 = no limit)
//! --depth 1024  --batch 64  --workers W (tokio; default min(K, cores))  --deliver take|borrow
//! --source auto|pool|recycle|owned  --pool-mib 64  --force
//! ```
//!
//! `--secs T` stops the source after T seconds (the clock is read every ~4 MiB of payload, at most
//! every 4096 blocks; the reported time is the real elapsed time), so a run takes
//! about T seconds whatever the model's speed; `--numblocks` is then only a cap. All checks use the
//! number of blocks actually pushed (`n=` in the output).
//!
//! ## Output (exactly one line per process)
//!
//! - Block payload: `bench::report` (`unique=` GB/s is the primary metric, higher is better),
//!   followed by `exp=e2 variant=<model> work= stages= segments= source= deliver= batch= workers=
//!   passes= threads= cpu= gbs_per_core= copies_per_block= ns_block= n= secs= pool_blocks= load1=
//!   [oversub]`. `deliver=` is the effective delivery after a queue: `inline` (fused), `borrow`,
//!   `take` or `owned` (mpsc). `source=recycle` also prints `allocations=`, `source=owned` prints
//!   `pool_waits=`. (`src=` earlier in the line is `bench::report`'s Mblk/s.) `batch=` applies to
//!   `segment`, `segment-static` and the mpsc models; ring models drain whatever is published.
//!   - `cpu=` is busy cores: process CPU seconds over wall time, for the streaming window only.
//!   - `gbs_per_core=` is unique GB/s divided by `cpu=` (H2's efficiency metric).
//!   - `eff=`/`ceiling=` are filled only for `--work read --source pool` (single-core DRAM read
//!     ceiling over the same pool), otherwise `n/a`.
//!   - `oversub` marks rows with more runnable pipeline threads (source + stage threads or tokio
//!     workers) than the 8 physical cores. Treat those rows with suspicion.
//! - u64 payload: `exp=e2 variant=<model> payload=u64 ... depth= metric=<ns_stage> ns_stage=
//!   ns_block= mblk_s= ...` (lower is better). `ns_stage` = wall time / (blocks x S), as in
//!   `chain_overhead`; the marginal per-stage cost for H1 is `(ns_block(S=32) - ns_block(S=8)) / 24`.
//!
//! ## Correctness checks (any failure panics, exit status 101)
//!
//! Every stage of every model verifies, per block: the sequence tag (order, no loss or
//! duplication), and for `read`/`xor`/`heavy` the checksum of the data it saw against the closed
//! form (every word of a block holds one value, so the expected sum is `words x value`, with the
//! XOR prefix of earlier stages for `xor`). After the run: the expected number of stages reported
//! (S, plus the v0.2 head stage for `v02-threads`); every one saw exactly `n` blocks with zero
//! failures; total copies equal the model's expected ownership behaviour exactly (xor: 0 for owned
//! delivery with the owned source, 1 when the source keeps a handle, K for borrowed delivery); with
//! `--source owned`, every pooled buffer came back to the pool exactly once after the pipeline was
//! dropped. Checksums are `black_box`ed, and so is the block passed to the pure read and heavy
//! kernels, so an inlined static chain cannot merge S identical calls on one block into one.
//!
//! ## Deviations from the plan (and why)
//!
//! 1. **Copies per block in v0.2 stage-per-thread are K (= S by default), not S - 1.** The plan's
//!    H2 counts S + 1 cores for stage-per-thread (the source on its own thread) while H5 counts
//!    S - 1 copies (the first stage on the source thread). These conflict; I used H2's topology,
//!    so every group, including the first, receives its blocks borrowed from a ring.
//! 2. **Added `--source owned` (and `auto`, the default).** With the plan's `pool`/`recycle`
//!    sources the source keeps a handle to every block, so the first mutating stage copies in
//!    *every* model, which would hide most of H5's owned-vs-copied difference. The pool is sized to
//!    hold every queue full (see Sources): a smaller one throttled only the owned-delivery models
//!    (tokio-tasks waited on the free list for ~90% of its blocks at 64 KiB in a smoke run).
//! 3. **Added the `ring-threads` model (`--deliver take|borrow`).** The plan compares
//!    `v02-threads` (copies) with the tokio mpsc variants (owned) for H5, which also changes the
//!    executor and the queue. `ring-threads` keeps the v0.2 ring and threads and changes one thing
//!    at a time: vs `v02-threads` it removes the per-stage locks; take vs borrow isolates the copy.
//! 4. **`tokio-tasks` is `tokio-segment` with K = S**: the same code, by definition of the two.
//!    Tasks drain with `recv_many(limit = --batch)`; `--batch 1` gives one `recv` per block.
//! 5. **`segment-static` takes the same per-batch lock as `segment`**, so the two differ only in
//!    dispatch. It supports S in {1, 2, 4, 8, 16, 32} (one monomorphized type per depth).
//! 6. **Block contents:** every word of a block holds one value (pool index, buffer id or sequence
//!    number), so each stage can check every block in closed form. `recycle` therefore fills a
//!    block with one value instead of `seed + j` (same bytes written).
//! 7. **XOR keys** are chosen so that their XOR over all S stages is 0: recycled buffers then hold
//!    their original contents after a full trip whether or not a model copied. With S = 1 the key
//!    is 0 (still a full read-modify-write; `black_box`ed so it cannot be elided).
//! 8. **u64 forward stages do bookkeeping** (count + sequence check, about one load, compare and
//!    two adds per stage), so a pass-through cannot be optimized away and loss is detected.
//!    `chain_overhead`'s `Forward` does none, so absolute ns/stage will not match its 12.5 ns
//!    exactly; compare models inside E2.
//! 9. **`--secs` (fixed-time runs) added**, so the measurement script's duration is predictable
//!    although models differ in throughput by more than 10x.
//! 10. **`cpu=` uses `clock_gettime(CLOCK_PROCESS_CPUTIME_ID)`** (ns resolution, includes exited
//!     threads) instead of `/proc/self/stat` (10 ms ticks, about +-2% of a 0.5 s run).
//! 11. **`--deliver`** and **`--source owned`** are new flags; `--workers` defaults to min(K, cores)
//!     (one worker per task) rather than tokio's default of one per logical CPU.
//! 12. **The measurement matrix is reduced** from the plan's full cross product (about 220
//!     configurations) to the decision-relevant rows, to fit 10 minutes at 5 rounds; see
//!     `experiments/run_e2.sh`. It adds 64 KiB rows at `--depth 64` (D7's 4 MiB queues), because
//!     the default 1024 slots are 64 MiB per queue at that block size.
//! 13. **Added the `mpsc-threads` model** (H4's control, see Models): the plan's H4 compares a
//!     tokio task fed by mpsc with "the same segment on a thread", and only a thread fed by the
//!     same mpsc channel changes nothing but the executor.

// The library leaves the global allocator to the application; every benchmark uses mimalloc.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), make_pool, single_core_ceiling, report

#[path = "../src/ring.rs"]
#[allow(dead_code)]
mod ring02; // the unmodified v0.2 ring, for `ring-threads`

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::future::Future;
use std::hint::black_box;
use std::marker::PhantomData;
use std::ops::{ControlFlow, Deref, Range};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use parking_lot::Mutex;

use datastream_rs::{
    DataStream, Emitter, Input, Processor, SharedBlock, ThreadedBuffer, Upstream, WritableBlock,
};

// ===================================== CLI =====================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Model {
    #[value(name = "v02-fused")]
    V02Fused,
    #[value(name = "segment")]
    Segment,
    #[value(name = "segment-static")]
    SegmentStatic,
    #[value(name = "v02-threads")]
    V02Threads,
    #[value(name = "ring-threads")]
    RingThreads,
    #[value(name = "tokio-tasks")]
    TokioTasks,
    #[value(name = "tokio-segment")]
    TokioSegment,
    #[value(name = "mpsc-threads")]
    MpscThreads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Work {
    Forward,
    Read,
    Xor,
    Heavy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PayloadKind {
    Block,
    U64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SourceKind {
    /// `owned` for `--work xor`, `pool` otherwise
    Auto,
    /// Pre-built blocks from a rotating pool, never written; the source keeps a handle
    Pool,
    /// The producer writes every byte into a recycled buffer; the source keeps a handle
    Recycle,
    /// A FIFO pool of buffers returned on drop; the source keeps no handle
    Owned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Deliver {
    /// The single subscriber takes the block out of the ring slot (owned delivery)
    Take,
    /// The block is lent from the ring slot, as in v0.2 (a mutating stage copies)
    Borrow,
}

#[derive(Parser, Debug)]
#[command(about = "E2: execution models (see the doc comment at the top of the source)")]
struct Args {
    /// Execution model
    #[arg(long, value_enum)]
    model: Model,
    /// Number of stages S in the chain
    #[arg(long, default_value_t = 4)]
    stages: usize,
    /// Number of fused groups K (threaded models). Default: S for v02-threads, ring-threads and
    /// tokio-tasks; 1 for tokio-segment and mpsc-threads; must be 1 for fused models
    #[arg(long)]
    segments: Option<usize>,
    /// What every stage does
    #[arg(long, value_enum, default_value_t = Work::Read)]
    work: Work,
    /// For --work heavy: arithmetic rounds per word
    #[arg(long, default_value_t = 4)]
    passes: u32,
    /// `block`: Vec<u64> blocks of --blocksize bytes; `u64`: one u64 per block (forward only)
    #[arg(long, value_enum, default_value_t = PayloadKind::Block)]
    payload: PayloadKind,
    /// Block size in bytes (rounded down to a multiple of 8)
    #[arg(long, default_value_t = 4096)]
    blocksize: usize,
    /// Number of blocks to push (an upper bound when --secs is set)
    #[arg(long, default_value_t = 1_000_000)]
    numblocks: u64,
    /// Stop pushing after this many seconds (0 = push all --numblocks)
    #[arg(long, default_value_t = 0.0)]
    secs: f64,
    /// Queue capacity in blocks (v0.2 ring rounds up to a power of two; mpsc capacity)
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Blocks per segment-lock acquisition (segment, segment-static) and per recv (tokio-*)
    #[arg(long, default_value_t = 64)]
    batch: usize,
    /// Tokio worker threads (default: min(K, available cores))
    #[arg(long)]
    workers: Option<usize>,
    /// Block source
    #[arg(long, value_enum, default_value_t = SourceKind::Auto)]
    source: SourceKind,
    /// Size of the source's buffer pool in MiB (keep it well above L3 for DRAM reads)
    #[arg(long, default_value_t = 64)]
    pool_mib: usize,
    /// For ring-threads: owned (take) or borrowed delivery from the ring
    #[arg(long, value_enum, default_value_t = Deliver::Take)]
    deliver: Deliver,
    /// Measure even if the machine looks busy
    #[arg(long)]
    force: bool,
}

fn vname<E: ValueEnum>(e: &E) -> String {
    e.to_possible_value()
        .map(|v| v.get_name().to_string())
        .unwrap_or_default()
}

fn fail(msg: &str) -> ! {
    eprintln!("e2_exec_models: {msg}");
    std::process::exit(2);
}

// ===================================== helpers (pasted from the plan's snippet) ==============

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

#[repr(C)]
struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

extern "C" {
    fn clock_gettime(clock: i32, ts: *mut Timespec) -> i32;
}

/// CPU seconds used by this process so far, all threads including exited ones (ns resolution).
fn cpu_secs() -> f64 {
    const CLOCK_PROCESS_CPUTIME_ID: i32 = 2;
    let mut ts = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec; this clock id exists on Linux.
    let rc = unsafe { clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_PROCESS_CPUTIME_ID) failed");
    ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9
}

/// The streaming window: wall time and process CPU time between `start` and `stop`.
struct Clock {
    t0: Instant,
    c0: f64,
    deadline: Option<Instant>,
}

impl Clock {
    fn start(secs: f64) -> Self {
        let c0 = cpu_secs();
        let t0 = Instant::now();
        let deadline = (secs > 0.0).then(|| t0 + Duration::from_secs_f64(secs));
        Self { t0, c0, deadline }
    }

    fn stop(&self) -> (Duration, f64) {
        let elapsed = self.t0.elapsed();
        (elapsed, cpu_secs() - self.c0)
    }
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

// ===================================== kernels =====================================

/// Reads and rewrites every word; returns the sum of the words as they were read.
#[inline(never)]
fn xor_sum(data: &mut [u64], key: u64) -> u64 {
    let mut acc = 0u64;
    for w in data.iter_mut() {
        acc = acc.wrapping_add(*w);
        *w ^= key;
    }
    acc
}

#[inline(always)]
fn mix(mut x: u64, passes: u32) -> u64 {
    for _ in 0..passes {
        x = (x ^ (x >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    }
    x
}

/// Compute-bound stand-in: `passes` multiply/xorshift rounds per word.
#[inline(never)]
fn heavy(data: &[u64], passes: u32) -> u64 {
    data.iter()
        .fold(0u64, |a, &x| a.wrapping_add(mix(x, passes)))
}

/// Writes every word of a block (the `recycle` source's producer work).
#[inline(never)]
fn fill(data: &mut [u64], value: u64) {
    for x in data.iter_mut() {
        *x = value;
    }
}

// ===================================== payloads =====================================

/// Where pooled buffers go when their last handle drops (`--source owned`).
static HOME: OnceLock<crossbeam_channel::Sender<(u64, Vec<u64>)>> = OnceLock::new();

/// A block: every word of `data` holds `val` (before any xor stage). `seq` is the sequence tag
/// the stages check (pool index for `--source pool`, push number otherwise).
struct Buf {
    seq: u64,
    val: u64,
    data: Vec<u64>,
    /// Returned to `HOME` on drop. Copies made by `into_writable` are never pooled.
    pooled: bool,
}

impl Clone for Buf {
    fn clone(&self) -> Self {
        Buf {
            seq: self.seq,
            val: self.val,
            data: self.data.clone(),
            pooled: false,
        }
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        if self.pooled {
            if let Some(home) = HOME.get() {
                let _ = home.try_send((self.val, std::mem::take(&mut self.data)));
            }
        }
    }
}

trait Payload: Clone + Send + Sync + 'static {
    /// The sequence tag stages check.
    fn tag(&self) -> u64;
}

impl Payload for Buf {
    #[inline(always)]
    fn tag(&self) -> u64 {
        self.seq
    }
}

impl Payload for u64 {
    #[inline(always)]
    fn tag(&self) -> u64 {
        *self
    }
}

// ===================================== stages =====================================

#[derive(Clone, Copy, Debug, Default)]
struct Stats {
    blocks: u64,
    bad: u64,
    copies: u64,
    sum: u64,
}

/// Per-stage bookkeeping: block count, sequence check, checksum check.
struct Chk {
    st: Stats,
    next_tag: u64,
    wrap: u64,
}

impl Chk {
    fn new(wrap: u64) -> Self {
        Self {
            st: Stats::default(),
            next_tag: 0,
            wrap,
        }
    }

    #[inline(always)]
    fn tag(&mut self, tag: u64) {
        self.st.blocks += 1;
        self.st.bad += (tag != self.next_tag) as u64;
        self.next_tag += 1;
        if self.next_tag == self.wrap {
            self.next_tag = 0;
        }
    }

    #[inline(always)]
    fn expect(&mut self, got: u64, want: u64) {
        self.st.sum = self.st.sum.wrapping_add(got);
        self.st.bad += (got != want) as u64;
    }
}

/// The input a stage receives: v0.2's `Input` or the local `In`.
trait InputLike<T>: Deref<Target = T> {
    fn into_writable(self) -> WritableBlock<T>;
}

/// The output side of a stage: v0.2's `Emitter` or a local emitter.
trait EmitLike<T, I> {
    fn forward(&mut self, input: I);
    fn emit_writable(&mut self, block: WritableBlock<T>);
}

/// One processing step, written once and run by every model: v0.2 models through the `V02`
/// adapter (a `datastream_rs::Processor`), local models through `Node` (dyn) or `SNode` (static).
trait Stage: Send + 'static {
    type T: Payload;
    fn step<I: InputLike<Self::T>, E: EmitLike<Self::T, I>>(&mut self, input: I, out: &mut E);
    fn stats(&self) -> Stats;
}

struct Fwd<T> {
    c: Chk,
    _t: PhantomData<fn() -> T>,
}

impl<T> Fwd<T> {
    fn new(wrap: u64) -> Self {
        Self {
            c: Chk::new(wrap),
            _t: PhantomData,
        }
    }
}

impl<T: Payload> Stage for Fwd<T> {
    type T = T;
    #[inline]
    fn step<I: InputLike<Self::T>, E: EmitLike<Self::T, I>>(&mut self, input: I, out: &mut E) {
        self.c.tag(input.tag());
        out.forward(input);
    }
    fn stats(&self) -> Stats {
        self.c.st
    }
}

struct Rd {
    c: Chk,
    words: u64,
}

impl Stage for Rd {
    type T = Buf;
    #[inline]
    fn step<I: InputLike<Self::T>, E: EmitLike<Self::T, I>>(&mut self, input: I, out: &mut E) {
        self.c.tag(input.seq);
        // black_box: `sum` is pure, so in an inlined static chain LLVM could otherwise merge the
        // S identical calls on one block into one (checked: it does not today).
        let s = bench::sum(black_box(&input.data));
        self.c.expect(s, self.words.wrapping_mul(input.val));
        out.forward(input);
    }
    fn stats(&self) -> Stats {
        self.c.st
    }
}

struct Xr {
    c: Chk,
    words: u64,
    key: u64,
    /// XOR of the keys of every earlier stage: what this stage's input words must hold.
    prefix: u64,
}

impl Stage for Xr {
    type T = Buf;
    #[inline]
    fn step<I: InputLike<Self::T>, E: EmitLike<Self::T, I>>(&mut self, input: I, out: &mut E) {
        self.c.tag(input.seq);
        let before = input.data.as_ptr();
        let mut w = input.into_writable();
        self.c.st.copies += (w.data.as_ptr() != before) as u64;
        let s = xor_sum(&mut w.data, self.key);
        let want = self.words.wrapping_mul(w.val ^ self.prefix);
        self.c.expect(s, want);
        out.emit_writable(w);
    }
    fn stats(&self) -> Stats {
        self.c.st
    }
}

struct Hv {
    c: Chk,
    words: u64,
    passes: u32,
}

impl Stage for Hv {
    type T = Buf;
    #[inline]
    fn step<I: InputLike<Self::T>, E: EmitLike<Self::T, I>>(&mut self, input: I, out: &mut E) {
        self.c.tag(input.seq);
        let s = heavy(black_box(&input.data), self.passes);
        let want = self.words.wrapping_mul(mix(input.val, self.passes));
        self.c.expect(s, want);
        out.forward(input);
    }
    fn stats(&self) -> Stats {
        self.c.st
    }
}

// ----- v0.2 adapter -----

impl<T: Clone> InputLike<T> for Input<'_, T> {
    #[inline(always)]
    fn into_writable(self) -> WritableBlock<T> {
        Input::into_writable(self)
    }
}

impl<'b, T> EmitLike<T, Input<'b, T>> for Emitter<'_, T> {
    #[inline(always)]
    fn forward(&mut self, input: Input<'b, T>) {
        Emitter::forward(self, input)
    }
    #[inline(always)]
    fn emit_writable(&mut self, block: WritableBlock<T>) {
        Emitter::emit_writable(self, block)
    }
}

/// A local `Stage` as a v0.2 `Processor`.
struct V02<S>(S);

impl<S: Stage> Processor for V02<S> {
    type In = S::T;
    type Out = S::T;
    fn process(&mut self, input: Input<'_, S::T>, out: &mut Emitter<'_, S::T>) {
        self.0.step(input, out);
    }
}

// ----- local segment: the plan's ~80-line Emitter/Down -----

/// Input of a local stage: owned or borrowed, like v0.2's private `InputRepr`.
enum In<'a, T> {
    Owned(SharedBlock<T>),
    Borrowed(&'a SharedBlock<T>),
}

impl<T> Deref for In<'_, T> {
    type Target = T;
    #[inline(always)]
    fn deref(&self) -> &T {
        match self {
            In::Owned(b) => b,
            In::Borrowed(b) => b,
        }
    }
}

impl<T> In<'_, T> {
    #[inline(always)]
    fn into_shared(self) -> SharedBlock<T> {
        match self {
            In::Owned(b) => b,
            In::Borrowed(b) => b.clone(),
        }
    }
}

impl<T: Clone> InputLike<T> for In<'_, T> {
    #[inline(always)]
    fn into_writable(self) -> WritableBlock<T> {
        self.into_shared().into_writable()
    }
}

/// Something a local stage sends blocks to.
trait Down<T>: Send {
    fn push(&mut self, input: In<'_, T>);
    fn finish(&mut self) {}
    /// Moves blocks collected at a group's tail (tokio models) into `into`. One call per batch.
    fn drain(&mut self, _into: &mut Vec<SharedBlock<T>>) {}
    fn stats(&self, _out: &mut Vec<Stats>) {}
}

/// v0.2 `Emitter` semantics over local outputs: the last output gets the block by value.
struct DynEmit<'a, T> {
    outs: &'a mut [Box<dyn Down<T>>],
}

impl<T> DynEmit<'_, T> {
    #[inline(always)]
    fn emit_shared(&mut self, block: SharedBlock<T>) {
        if let Some((last, rest)) = self.outs.split_last_mut() {
            for o in rest {
                o.push(In::Borrowed(&block));
            }
            last.push(In::Owned(block));
        }
    }
}

impl<'b, T> EmitLike<T, In<'b, T>> for DynEmit<'_, T> {
    #[inline(always)]
    fn forward(&mut self, input: In<'b, T>) {
        match input {
            In::Owned(b) => self.emit_shared(b),
            In::Borrowed(b) => {
                for o in self.outs.iter_mut() {
                    o.push(In::Borrowed(b));
                }
            }
        }
    }
    #[inline(always)]
    fn emit_writable(&mut self, block: WritableBlock<T>) {
        if !self.outs.is_empty() {
            self.emit_shared(block.freeze());
        }
    }
}

/// A stage in a segment-owned tree. No lock of its own: the segment holds one lock per batch.
struct Node<S: Stage> {
    s: S,
    outs: Vec<Box<dyn Down<S::T>>>,
}

impl<S: Stage> Down<S::T> for Node<S> {
    fn push(&mut self, input: In<'_, S::T>) {
        self.s.step(
            input,
            &mut DynEmit {
                outs: &mut self.outs,
            },
        );
    }
    fn finish(&mut self) {
        for o in self.outs.iter_mut() {
            o.finish();
        }
    }
    fn drain(&mut self, into: &mut Vec<SharedBlock<S::T>>) {
        for o in self.outs.iter_mut() {
            o.drain(into);
        }
    }
    fn stats(&self, out: &mut Vec<Stats>) {
        out.push(self.s.stats());
        for o in self.outs.iter() {
            o.stats(out);
        }
    }
}

/// Builds a linear dyn chain of `stages`, ending in `tail` (a queue writer) if given.
fn build_dyn<S: Stage>(stages: Vec<S>, tail: Option<Box<dyn Down<S::T>>>) -> Box<dyn Down<S::T>> {
    let mut next = tail;
    for s in stages.into_iter().rev() {
        next = Some(Box::new(Node {
            s,
            outs: next.into_iter().collect(),
        }));
    }
    next.expect("a group has at least one stage")
}

// ----- static chain (segment-static) -----

trait SDown<T>: Send {
    const CONNECTED: bool = true;
    fn push(&mut self, input: In<'_, T>);
    fn stats(&self, out: &mut Vec<Stats>);
}

struct End;

impl<T> SDown<T> for End {
    const CONNECTED: bool = false;
    #[inline(always)]
    fn push(&mut self, _input: In<'_, T>) {}
    fn stats(&self, _out: &mut Vec<Stats>) {}
}

struct SNode<S, D> {
    s: S,
    next: D,
}

struct Next<'a, D>(&'a mut D);

impl<'b, T, D: SDown<T>> EmitLike<T, In<'b, T>> for Next<'_, D> {
    #[inline(always)]
    fn forward(&mut self, input: In<'b, T>) {
        self.0.push(input);
    }
    #[inline(always)]
    fn emit_writable(&mut self, block: WritableBlock<T>) {
        if D::CONNECTED {
            self.0.push(In::Owned(block.freeze()));
        }
    }
}

impl<S: Stage, D: SDown<S::T>> SDown<S::T> for SNode<S, D> {
    #[inline(always)]
    fn push(&mut self, input: In<'_, S::T>) {
        self.s.step(input, &mut Next(&mut self.next));
    }
    fn stats(&self, out: &mut Vec<Stats>) {
        out.push(self.s.stats());
        self.next.stats(out);
    }
}

trait BuildChain<S: Stage>: SDown<S::T> + Sized {
    fn build(make: &dyn Fn(usize) -> S, index: usize) -> Self;
}

impl<S: Stage> BuildChain<S> for End {
    fn build(_make: &dyn Fn(usize) -> S, _index: usize) -> Self {
        End
    }
}

impl<S: Stage, D: BuildChain<S>> BuildChain<S> for SNode<S, D> {
    fn build(make: &dyn Fn(usize) -> S, index: usize) -> Self {
        let s = make(index);
        SNode {
            s,
            next: D::build(make, index + 1),
        }
    }
}

/// `chain_ty!(S; x x x)` is `SNode<S, SNode<S, SNode<S, End>>>`: one stage per token.
macro_rules! chain_ty {
    ($s:ty;) => { End };
    ($s:ty; $_head:tt $($rest:tt)*) => { SNode<$s, chain_ty!($s; $($rest)*)> };
}

// ----- queue ends for the threaded models -----

/// A v0.2 ring slot that its single subscriber can take the block out of (ring v3's `take()`).
struct Slot<T>(UnsafeCell<Option<SharedBlock<T>>>);

// SAFETY: every ring built for `ring-threads` has exactly one subscriber. Under the v0.2 ring
// protocol (src/ring.rs, "Safety argument") a published slot is accessed only by that
// subscriber until its cursor moves past it; the producer writes or empties the slot only after
// loading that cursor with Acquire. So the subscriber's access through the UnsafeCell never races.
unsafe impl<T: Send + Sync> Sync for Slot<T> {}

impl<T> Slot<T> {
    fn new(block: SharedBlock<T>) -> Self {
        Self(UnsafeCell::new(Some(block)))
    }

    /// # Safety
    /// The caller is the ring's only subscriber, inside the read callback for this slot.
    #[inline(always)]
    unsafe fn take(&self) -> SharedBlock<T> {
        (*self.0.get()).take().expect("ring slot taken twice")
    }

    /// # Safety
    /// As for `take`.
    #[inline(always)]
    unsafe fn get(&self) -> &SharedBlock<T> {
        (*self.0.get()).as_ref().expect("ring slot already taken")
    }
}

/// The tail of a `ring-threads` group: writes into the next group's ring.
struct RingOut<T> {
    prod: Option<ring02::Producer<Slot<T>>>,
}

impl<T: Payload> Down<T> for RingOut<T> {
    fn push(&mut self, input: In<'_, T>) {
        let prod = self.prod.as_mut().expect("push after finish");
        if prod.push(Slot::new(input.into_shared())).is_err() {
            panic!("ring-threads: the downstream group thread has exited");
        }
    }
    fn finish(&mut self) {
        self.prod = None; // closes the ring
    }
}

/// The tail of a tokio group: collects outputs for the task to `send().await` after the batch.
struct Outbox<T>(Vec<SharedBlock<T>>);

impl<T: Payload> Down<T> for Outbox<T> {
    fn push(&mut self, input: In<'_, T>) {
        self.0.push(input.into_shared());
    }
    fn drain(&mut self, into: &mut Vec<SharedBlock<T>>) {
        into.append(&mut self.0);
    }
}

// ===================================== sources =====================================

trait Source<T> {
    fn next(&mut self, n: u64) -> SharedBlock<T>;
}

enum BufSrc {
    Pool {
        blocks: Vec<SharedBlock<Buf>>,
        i: usize,
    },
    Recycle {
        words: usize,
        pushed: VecDeque<SharedBlock<Buf>>,
        allocations: u64,
    },
    Owned {
        free: crossbeam_channel::Receiver<(u64, Vec<u64>)>,
        count: usize,
        /// Times the source found the pool empty and had to wait for a buffer to come back.
        waits: u64,
    },
}

impl BufSrc {
    fn new_owned(count: usize, words: usize) -> Self {
        let (tx, rx) = crossbeam_channel::bounded(count);
        for id in 0..count as u64 {
            tx.send((id, vec![id; words])).unwrap();
        }
        if HOME.set(tx).is_err() {
            panic!("owned pool initialized twice");
        }
        BufSrc::Owned {
            free: rx,
            count,
            waits: 0,
        }
    }
}

impl Source<Buf> for BufSrc {
    #[inline]
    fn next(&mut self, n: u64) -> SharedBlock<Buf> {
        match self {
            BufSrc::Pool { blocks, i } => {
                let b = blocks[*i].clone();
                *i += 1;
                if *i == blocks.len() {
                    *i = 0;
                }
                b
            }
            BufSrc::Recycle {
                words,
                pushed,
                allocations,
            } => {
                // As in throughput_monitor: reuse the oldest block once ours is the only handle.
                let reused = pushed.pop_front().map(SharedBlock::try_into_writable);
                let block = match reused {
                    Some(Ok(mut w)) => {
                        w.seq = n;
                        w.val = n;
                        fill(&mut w.data, n);
                        w.freeze()
                    }
                    other => {
                        if let Some(Err(busy)) = other {
                            pushed.push_front(busy);
                        }
                        *allocations += 1;
                        let mut data = Vec::with_capacity(*words);
                        data.resize(*words, 0);
                        fill(&mut data, n);
                        SharedBlock::new(Buf {
                            seq: n,
                            val: n,
                            data,
                            pooled: false,
                        })
                    }
                };
                pushed.push_back(block.clone());
                block
            }
            BufSrc::Owned { free, waits, .. } => {
                // try_recv first: the timeout path reads the clock, which the hot path must not.
                let (val, data) = match free.try_recv() {
                    Ok(buffer) => buffer,
                    Err(_) => {
                        *waits += 1;
                        free.recv_timeout(Duration::from_secs(10)).expect(
                            "owned pool starved for 10 s: a stage probably died holding buffers",
                        )
                    }
                };
                SharedBlock::new(Buf {
                    seq: n,
                    val,
                    data,
                    pooled: true,
                })
            }
        }
    }
}

/// `--payload u64`: clones of 1024 pre-built `SharedBlock<u64>`, as `chain_overhead` clones one.
struct U64Src {
    blocks: Vec<SharedBlock<u64>>,
    i: usize,
}

const U64_POOL: usize = 1024;

impl Source<u64> for U64Src {
    #[inline]
    fn next(&mut self, _n: u64) -> SharedBlock<u64> {
        let b = self.blocks[self.i].clone();
        self.i += 1;
        if self.i == self.blocks.len() {
            self.i = 0;
        }
        b
    }
}

// ===================================== models =====================================

struct Ctx {
    model: Model,
    s: usize,
    k: usize,
    n_max: u64,
    secs: f64,
    check_every: u64,
    batch: usize,
    depth: usize,
    workers: usize,
    deliver: Deliver,
    wrap: u64,
}

struct Outcome {
    pushed: u64,
    elapsed: Duration,
    cpu: f64,
    /// Every stage in chain order (for v02-threads, the head stage first).
    stats: Vec<Stats>,
}

/// Group g of K covers stages `groups(s, k)[g]` (as even as possible).
fn groups(s: usize, k: usize) -> Vec<Range<usize>> {
    (0..k).map(|g| (g * s / k)..((g + 1) * s / k)).collect()
}

/// Calls `push(start, end)` for consecutive ranges of block numbers until `n_max` blocks or the
/// deadline. The clock is read once per chunk (about 4 MiB of payload). Returns blocks pushed.
fn drive(ctx: &Ctx, clock: &Clock, mut push: impl FnMut(u64, u64)) -> u64 {
    let chunk = ctx.check_every.max(ctx.batch as u64);
    let mut n = 0;
    while n < ctx.n_max {
        let end = (n + chunk).min(ctx.n_max);
        push(n, end);
        n = end;
        if clock.deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
    }
    n
}

fn run_v02_fused<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    let stages: Vec<DataStream<V02<S>>> =
        (0..ctx.s).map(|i| DataStream::new(V02(make(i)))).collect();
    for pair in stages.windows(2) {
        pair[0].connect(&pair[1]);
    }
    let first = &stages[0];
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        for n in a..b {
            first.push_shared(src.next(n));
        }
    });
    first.finish();
    let (elapsed, cpu) = clock.stop();
    let stats = stages.iter().map(|d| d.processor().0.stats()).collect();
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

fn run_segment<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    let seg: Mutex<Box<dyn Down<S::T>>> =
        Mutex::new(build_dyn((0..ctx.s).map(make).collect(), None));
    let batch = ctx.batch as u64;
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        let mut n = a;
        while n < b {
            let e = (n + batch).min(b);
            let mut g = seg.lock(); // one lock per batch
            for i in n..e {
                g.push(In::Owned(src.next(i)));
            }
            drop(g);
            n = e;
        }
    });
    seg.lock().finish();
    let (elapsed, cpu) = clock.stop();
    let mut stats = Vec::new();
    seg.lock().stats(&mut stats);
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

fn run_static<S: Stage, C: BuildChain<S>>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    let seg = Mutex::new(C::build(make, 0));
    let batch = ctx.batch as u64;
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        let mut n = a;
        while n < b {
            let e = (n + batch).min(b);
            let mut g = seg.lock(); // one lock per batch, as in `segment`
            for i in n..e {
                g.push(In::Owned(src.next(i)));
            }
            drop(g);
            n = e;
        }
    });
    let (elapsed, cpu) = clock.stop();
    let mut stats = Vec::new();
    seg.lock().stats(&mut stats);
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

fn run_static_dispatch<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    match ctx.s {
        1 => run_static::<S, chain_ty!(S; x)>(ctx, make, src),
        2 => run_static::<S, chain_ty!(S; x x)>(ctx, make, src),
        4 => run_static::<S, chain_ty!(S; x x x x)>(ctx, make, src),
        8 => run_static::<S, chain_ty!(S; x x x x x x x x)>(ctx, make, src),
        16 => run_static::<S, chain_ty!(S; x x x x x x x x x x x x x x x x)>(ctx, make, src),
        32 => run_static::<
            S,
            chain_ty!(S; x x x x x x x x x x x x x x x x x x x x x x x x x x x x x x x x),
        >(ctx, make, src),
        s => fail(&format!(
            "segment-static supports --stages 1, 2, 4, 8, 16 or 32 (got {s})"
        )),
    }
}

fn run_v02_threads<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    // The public API feeds a ThreadedBuffer only from an upstream stage: a pass-through head on
    // the source thread, exactly as in throughput_monitor.
    let head = DataStream::new(V02(Fwd::<S::T>::new(ctx.wrap)));
    let stages: Vec<DataStream<V02<S>>> =
        (0..ctx.s).map(|i| DataStream::new(V02(make(i)))).collect();
    let mut buffers = Vec::new();
    for r in groups(ctx.s, ctx.k) {
        let tb = if r.start == 0 {
            ThreadedBuffer::new(&head, ctx.depth)
        } else {
            ThreadedBuffer::new(&stages[r.start - 1], ctx.depth)
        };
        tb.connect(&stages[r.start]);
        for i in r.start + 1..r.end {
            stages[i - 1].connect(&stages[i]);
        }
        buffers.push(tb);
    }
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        for n in a..b {
            head.push_shared(src.next(n));
        }
    });
    head.finish();
    for tb in &buffers {
        tb.join();
    }
    let (elapsed, cpu) = clock.stop();
    let mut stats = vec![head.processor().0.stats()];
    stats.extend(stages.iter().map(|d| d.processor().0.stats()));
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

/// One `ring-threads` group: v0.2's `run_subscriber` loop (one segment lock per available batch),
/// with owned or borrowed delivery.
fn ring_group<T: Payload>(
    mut sub: ring02::Subscriber<Slot<T>>,
    seg: Box<dyn Down<T>>,
    deliver: Deliver,
) -> Vec<Stats> {
    let seg = Mutex::new(seg);
    sub.run(
        || seg.lock(),
        |g, slot| {
            // SAFETY: this ring has exactly one subscriber (this thread) and the ring calls us
            // only for a published slot that our cursor has not yet passed.
            let input = match deliver {
                Deliver::Take => In::Owned(unsafe { slot.take() }),
                Deliver::Borrow => In::Borrowed(unsafe { slot.get() }),
            };
            g.push(input);
            ControlFlow::Continue(())
        },
    );
    drop(sub);
    let mut g = seg.lock();
    g.finish();
    let mut stats = Vec::new();
    g.stats(&mut stats);
    stats
}

fn run_ring_threads<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    let wait = ring02::WaitStrategy::default(); // same as v0.2's ThreadedBuffer default
    let (mut prod, subs) = ring02::ring::<Slot<S::T>>(ctx.depth, 1, wait);
    let mut next_sub = subs.into_iter().next();
    let mut handles = Vec::new();
    for (g, r) in groups(ctx.s, ctx.k).into_iter().enumerate() {
        let sub = next_sub.take().expect("one subscriber per ring");
        let tail: Option<Box<dyn Down<S::T>>> = if g + 1 < ctx.k {
            let (p, s) = ring02::ring::<Slot<S::T>>(ctx.depth, 1, wait);
            next_sub = s.into_iter().next();
            Some(Box::new(RingOut { prod: Some(p) }))
        } else {
            None
        };
        let seg = build_dyn(r.map(make).collect(), tail);
        let deliver = ctx.deliver;
        handles.push(
            std::thread::Builder::new()
                .name(format!("e2-ring-{g}"))
                .spawn(move || ring_group(sub, seg, deliver))
                .expect("spawn group thread"),
        );
    }
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        for n in a..b {
            if prod.push(Slot::new(src.next(n))).is_err() {
                panic!("ring-threads: the first group thread has exited");
            }
        }
    });
    drop(prod); // closes the first ring; each group closes the next one as it finishes
    let mut stats = Vec::new();
    for h in handles {
        stats.extend(h.join().expect("a ring-threads group panicked"));
    }
    let (elapsed, cpu) = clock.stop();
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

/// One tokio group: receive a batch, run it through the fused group under one segment lock,
/// then send the outputs (the stash of D4: never await inside the call chain).
async fn tokio_group<T: Payload>(
    mut rx: tokio::sync::mpsc::Receiver<SharedBlock<T>>,
    tx: Option<tokio::sync::mpsc::Sender<SharedBlock<T>>>,
    seg: Box<dyn Down<T>>,
    batch: usize,
) -> Vec<Stats> {
    let seg = Mutex::new(seg);
    let mut inbox = Vec::with_capacity(batch);
    let mut outbox = Vec::with_capacity(batch);
    while rx.recv_many(&mut inbox, batch).await > 0 {
        {
            let mut g = seg.lock();
            for b in inbox.drain(..) {
                g.push(In::Owned(b));
            }
            g.drain(&mut outbox);
        }
        if let Some(tx) = &tx {
            for b in outbox.drain(..) {
                if tx.send(b).await.is_err() {
                    panic!("tokio: the downstream task has exited");
                }
            }
        }
    }
    let mut g = seg.lock();
    g.finish();
    let mut stats = Vec::new();
    g.stats(&mut stats);
    stats
    // `tx` drops here and closes the next group's channel.
}

/// A Waker that unparks a thread (the plan's helper snippet, section 3.0).
struct ThreadWaker(std::thread::Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark()
    }
}

/// Runs a future to completion on the current thread, parking while it is pending (the plan's
/// `block_on` helper). `mpsc-threads` drives `tokio_group` with it on a dedicated thread.
fn block_on<F: Future>(f: F) -> F::Output {
    let w: Waker = Arc::new(ThreadWaker(std::thread::current())).into();
    let mut cx = Context::from_waker(&w);
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
        std::thread::park();
    }
}

/// `tokio-tasks`, `tokio-segment` and `mpsc-threads`: the same groups, channels and group loop
/// (`tokio_group`); only the executor differs (tokio workers, or one dedicated thread per group).
fn run_mpsc<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    let rt = (ctx.model != Model::MpscThreads).then(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(ctx.workers)
            .thread_name("e2-tokio")
            .build()
            .expect("tokio runtime")
    });
    let (tx0, rx0) = tokio::sync::mpsc::channel::<SharedBlock<S::T>>(ctx.depth);
    let mut next_rx = Some(rx0);
    let mut tasks = Vec::new();
    let mut threads = Vec::new();
    for (g, r) in groups(ctx.s, ctx.k).into_iter().enumerate() {
        let rx = next_rx.take().expect("one receiver per channel");
        let tx = (g + 1 < ctx.k).then(|| {
            let (tx, rx2) = tokio::sync::mpsc::channel(ctx.depth);
            next_rx = Some(rx2);
            tx
        });
        let tail = tx
            .as_ref()
            .map(|_| Box::new(Outbox(Vec::new())) as Box<dyn Down<S::T>>);
        let seg = build_dyn(r.map(make).collect(), tail);
        let group = tokio_group(rx, tx, seg, ctx.batch);
        match &rt {
            Some(rt) => tasks.push(rt.spawn(group)),
            None => threads.push(
                std::thread::Builder::new()
                    .name(format!("e2-mpsc-{g}"))
                    .spawn(move || block_on(group))
                    .expect("spawn group thread"),
            ),
        }
    }
    let clock = Clock::start(ctx.secs);
    let pushed = drive(ctx, &clock, |a, b| {
        for n in a..b {
            if tx0.blocking_send(src.next(n)).is_err() {
                panic!("mpsc: the first group has exited");
            }
        }
    });
    drop(tx0);
    let mut stats = Vec::new();
    match &rt {
        Some(rt) => rt.block_on(async {
            for h in tasks {
                stats.extend(h.await.expect("a tokio group task panicked"));
            }
        }),
        None => {
            for h in threads {
                stats.extend(h.join().expect("an mpsc-threads group panicked"));
            }
        }
    }
    let (elapsed, cpu) = clock.stop();
    drop(rt);
    Outcome {
        pushed,
        elapsed,
        cpu,
        stats,
    }
}

fn run_model<S: Stage>(
    ctx: &Ctx,
    make: &dyn Fn(usize) -> S,
    src: &mut impl Source<S::T>,
) -> Outcome {
    match ctx.model {
        Model::V02Fused => run_v02_fused(ctx, make, src),
        Model::Segment => run_segment(ctx, make, src),
        Model::SegmentStatic => run_static_dispatch(ctx, make, src),
        Model::V02Threads => run_v02_threads(ctx, make, src),
        Model::RingThreads => run_ring_threads(ctx, make, src),
        Model::TokioTasks | Model::TokioSegment | Model::MpscThreads => run_mpsc(ctx, make, src),
    }
}

// ===================================== checks and output =====================================

/// Panics unless every stage saw every block, in order, with correct contents.
fn verify(model: Model, s: usize, out: &Outcome) -> u64 {
    assert!(out.pushed > 0, "no blocks were pushed");
    // Every stage reports, plus v02-threads' pass-through head: a model that lost or skipped a
    // stage would otherwise pass every per-stage check.
    let stages = s + (model == Model::V02Threads) as usize;
    assert_eq!(
        out.stats.len(),
        stages,
        "{}: {} stages reported, expected {stages}",
        vname(&model),
        out.stats.len()
    );
    let mut copies = 0;
    let mut sum = 0u64;
    for (i, st) in out.stats.iter().enumerate() {
        assert_eq!(
            st.blocks,
            out.pushed,
            "{}: stage {i} saw {} blocks, {} were pushed",
            vname(&model),
            st.blocks,
            out.pushed
        );
        assert_eq!(
            st.bad,
            0,
            "{}: stage {i} saw {} blocks out of order or with wrong contents",
            vname(&model),
            st.bad
        );
        copies += st.copies;
        sum = sum.wrapping_add(st.sum);
    }
    black_box(sum);
    copies
}

/// Copies per block each model must make for `xor` (ownership check).
fn expected_copies(model: Model, deliver: Deliver, src: SourceKind, k: usize) -> u64 {
    let borrowed =
        model == Model::V02Threads || (model == Model::RingThreads && deliver == Deliver::Borrow);
    if borrowed {
        k as u64 // the first stage of every group gets the block borrowed from a ring slot
    } else if src == SourceKind::Owned {
        0
    } else {
        1 // the source keeps a handle, so the first stage copies
    }
}

fn delivery_name(model: Model, deliver: Deliver) -> &'static str {
    match model {
        Model::V02Fused | Model::Segment | Model::SegmentStatic => "inline",
        Model::V02Threads => "borrow",
        Model::RingThreads => match deliver {
            Deliver::Take => "take",
            Deliver::Borrow => "borrow",
        },
        Model::TokioTasks | Model::TokioSegment | Model::MpscThreads => "owned",
    }
}

fn main() {
    let args = Args::parse();
    let load1 = check_load(args.force);
    let cores = std::thread::available_parallelism().map_or(8, |n| n.get());
    const PHYSICAL_CORES: usize = 8; // i9-9900K: label rows with more runnable threads `oversub`

    // ----- validate and resolve -----
    let s = args.stages;
    if s == 0 {
        fail("--stages must be at least 1");
    }
    if args.batch == 0 || args.depth == 0 {
        fail("--batch and --depth must be at least 1");
    }
    if !(args.secs >= 0.0) {
        fail("--secs must be >= 0");
    }
    let fused = matches!(
        args.model,
        Model::V02Fused | Model::Segment | Model::SegmentStatic
    );
    let k = match (args.model, args.segments) {
        (_, Some(0)) => fail("--segments must be at least 1"),
        (m, Some(k)) if k > s => fail(&format!("--segments {k} exceeds --stages {s} ({m:?})")),
        (_, Some(k)) if fused && k != 1 => fail("fused models have exactly one segment"),
        (Model::TokioTasks, Some(k)) if k != s => {
            fail("tokio-tasks is one task per stage (K = S); use tokio-segment for K < S")
        }
        (_, Some(k)) => k,
        (Model::V02Threads | Model::RingThreads | Model::TokioTasks, None) => s,
        (_, None) => 1,
    };
    let tokio = matches!(args.model, Model::TokioTasks | Model::TokioSegment);
    let workers = if tokio {
        let w = args.workers.unwrap_or(k.min(cores));
        if w == 0 {
            fail("--workers must be at least 1");
        }
        w
    } else {
        0
    };
    let threads = match args.model {
        Model::V02Fused | Model::Segment | Model::SegmentStatic => 1,
        Model::V02Threads | Model::RingThreads | Model::MpscThreads => k + 1,
        Model::TokioTasks | Model::TokioSegment => workers.min(k) + 1,
    };
    let oversub = if threads > PHYSICAL_CORES {
        " oversub"
    } else {
        ""
    };
    let payload_bytes = match args.payload {
        PayloadKind::U64 => 8,
        PayloadKind::Block => (args.blocksize / 8).max(1) * 8,
    };
    let check_every = ((4usize << 20) / payload_bytes)
        .clamp(1, 4096)
        .next_power_of_two() as u64;
    let mut ctx = Ctx {
        model: args.model,
        s,
        k,
        n_max: args.numblocks,
        secs: args.secs,
        check_every,
        batch: args.batch,
        depth: args.depth,
        workers,
        deliver: args.deliver,
        wrap: u64::MAX,
    };
    let model = vname(&args.model);
    let deliver = delivery_name(args.model, args.deliver);

    match args.payload {
        // ----- u64 payload: per-stage overhead (H1), replicates chain_overhead -----
        PayloadKind::U64 => {
            if args.work != Work::Forward {
                fail("--payload u64 supports only --work forward");
            }
            ctx.wrap = U64_POOL as u64;
            let mut src = U64Src {
                blocks: (0..U64_POOL as u64).map(SharedBlock::new).collect(),
                i: 0,
            };
            let wrap = ctx.wrap;
            let out = run_model(&ctx, &|_| Fwd::<u64>::new(wrap), &mut src);
            let copies = verify(args.model, s, &out);
            assert_eq!(copies, 0, "forward stages never copy");
            let secs = out.elapsed.as_secs_f64();
            let ns_block = secs * 1e9 / out.pushed as f64;
            let ns_stage = ns_block / s as f64;
            println!(
                "exp=e2 variant={model} payload=u64 work=forward stages={s} segments={k} \
                 deliver={deliver} batch={} depth={} workers={workers} metric={ns_stage:.3} \
                 ns_stage={ns_stage:.3} ns_block={ns_block:.2} mblk_s={:.2} n={} secs={secs:.3} \
                 threads={threads} cpu={:.2} load1={load1:.2}{oversub}",
                args.batch,
                args.depth,
                out.pushed as f64 / secs / 1e6,
                out.pushed,
                out.cpu / secs,
            );
        }

        // ----- block payload: throughput rows (H2-H5) -----
        PayloadKind::Block => {
            let words = payload_bytes / 8;
            let src_kind = match args.source {
                SourceKind::Auto if args.work == Work::Xor => SourceKind::Owned,
                SourceKind::Auto => SourceKind::Pool,
                other => other,
            };
            let pool_bytes = args.pool_mib << 20;
            let cap = args.depth.max(2).next_power_of_two();
            let (mut src, pool_blocks, ceiling) = match src_kind {
                SourceKind::Pool => {
                    let raw = bench::make_pool(pool_bytes, payload_bytes);
                    let ceiling =
                        (args.work == Work::Read).then(|| bench::single_core_ceiling(&raw));
                    let blocks: Vec<SharedBlock<Buf>> = raw
                        .into_iter()
                        .enumerate()
                        .map(|(i, data)| {
                            SharedBlock::new(Buf {
                                seq: i as u64,
                                val: i as u64,
                                data,
                                pooled: false,
                            })
                        })
                        .collect();
                    ctx.wrap = blocks.len() as u64;
                    let n = blocks.len();
                    (BufSrc::Pool { blocks, i: 0 }, n, ceiling)
                }
                SourceKind::Recycle => (
                    BufSrc::Recycle {
                        words,
                        pushed: VecDeque::new(),
                        allocations: 0,
                    },
                    0,
                    None,
                ),
                SourceKind::Owned => {
                    // The pool must never be what limits the source, in any model: otherwise the
                    // source waits on the free list (one futex wake per returned buffer, paid by
                    // the last stage) in the models whose queues hold pooled buffers (take, mpsc)
                    // but not in those that copy, which biases H5. So it holds every queue full
                    // (K queues of `cap` slots; a borrowed ring slot pins its buffer until the
                    // producer reclaims it) plus each group's in-flight batches (mpsc inbox and
                    // outbox), plus slack. `pool_waits=` in the output must stay near 0.
                    // Sized from S (>= K), not K, so every model of one configuration gets the
                    // same pool and memory footprint.
                    let in_flight = s * (cap + 2 * args.batch) + 256;
                    let count = (pool_bytes / payload_bytes).max(in_flight);
                    (BufSrc::new_owned(count, words), count, None)
                }
                SourceKind::Auto => unreachable!(),
            };
            let wrap = ctx.wrap;
            let w = words as u64;
            let out = match args.work {
                Work::Forward => run_model(&ctx, &|_| Fwd::<Buf>::new(wrap), &mut src),
                Work::Read => run_model(
                    &ctx,
                    &|_| Rd {
                        c: Chk::new(wrap),
                        words: w,
                    },
                    &mut src,
                ),
                Work::Heavy => {
                    let passes = args.passes;
                    run_model(
                        &ctx,
                        &|_| Hv {
                            c: Chk::new(wrap),
                            words: w,
                            passes,
                        },
                        &mut src,
                    )
                }
                Work::Xor => {
                    // Keys XOR to 0 over the chain, so a buffer holds its original contents
                    // after a full trip whether or not it was copied on the way.
                    let mut keys: Vec<u64> = (0..s as u64).map(|i| splitmix(i + 1) | 1).collect();
                    keys[s - 1] = keys[..s - 1].iter().fold(0, |a, k| a ^ k);
                    let keys = black_box(keys);
                    let prefix: Vec<u64> = keys
                        .iter()
                        .scan(0u64, |p, k| {
                            let before = *p;
                            *p ^= k;
                            Some(before)
                        })
                        .collect();
                    run_model(
                        &ctx,
                        &|i| Xr {
                            c: Chk::new(wrap),
                            words: w,
                            key: keys[i],
                            prefix: prefix[i],
                        },
                        &mut src,
                    )
                }
            };

            // ----- checks -----
            let copies = verify(args.model, s, &out);
            let expected = if args.work == Work::Xor {
                expected_copies(args.model, args.deliver, src_kind, k)
            } else {
                0
            };
            assert_eq!(
                copies,
                expected * out.pushed,
                "{model}: ownership check failed: {copies} copies for {} blocks, expected {expected} per block",
                out.pushed
            );
            let src_name = match &src {
                BufSrc::Recycle { allocations, .. } => format!("recycle allocations={allocations}"),
                BufSrc::Owned { waits, .. } => format!("owned pool_waits={waits}"),
                _ => vname(&src_kind),
            };
            if let BufSrc::Owned { free, count, .. } = &src {
                // The pipeline is gone: every pooled buffer must be home, exactly once.
                assert_eq!(
                    free.len(),
                    *count,
                    "{model}: {} of {count} pooled buffers did not come back",
                    *count - free.len().min(*count)
                );
            }

            // ----- report -----
            let secs = out.elapsed.as_secs_f64();
            let unique = out.pushed as f64 * payload_bytes as f64 / secs / 1e9;
            let busy = out.cpu / secs;
            let tag = format!(
                "exp=e2 variant={model} work={} stages={s} segments={k} source={src_name} \
                 deliver={deliver} batch={} workers={workers} passes={} threads={threads} \
                 cpu={busy:.2} gbs_per_core={:.2} copies_per_block={:.2} ns_block={:.1} n={} \
                 secs={secs:.3} pool_blocks={pool_blocks} load1={load1:.2}{oversub}",
                vname(&args.work),
                args.batch,
                if args.work == Work::Heavy {
                    args.passes
                } else {
                    0
                },
                unique / busy.max(1e-9),
                copies as f64 / out.pushed as f64,
                secs * 1e9 / out.pushed as f64,
                out.pushed,
            );
            bench::report(
                1,
                payload_bytes,
                args.depth,
                out.pushed as usize,
                out.elapsed,
                ceiling,
                &tag,
            );
        }
    }
}
