//! # E6: simulated FPGA backend and block pools
//!
//! Plan: `docs/research/04-design-synthesis-and-experiment-plan.md`, section 3.6 (decides D9, D10).
//! Measurement matrix: `experiments/run_e6.sh`.
//!
//! ## Question
//!
//! Is "a `Device` trait, a framework driver (`DeviceStage<D>`), and finite pools of owned buffers
//! (`Buf` in a `BlockPool`)" sufficient and efficient for an accelerator? And do `Buf` pools beat
//! v0.2's allocate-per-block and recycle sources?
//!
//! ## Hypotheses
//!
//! - **H1, Little's law.** Device throughput = min(G, W x J x B / L, host limit) within 10%.
//!   64 KiB blocks, W = 8, L = 5 us, G = 10 GB/s give at least 9 GB/s. 4 KiB blocks need at least
//!   16 blocks per job to reach 50% of G.
//! - **H2, ownership: zero violations.** No host write to a buffer the device owns, no buffer
//!   reused before its job completes, no double free. This includes `--abort-after`, which drops
//!   the pipe while jobs are in flight.
//! - **H3, BYOB.** A source writing straight into lent DMA buffers beats one writing into host
//!   memory that the driver then copies, by at least 20%, when the device is faster than 10 GB/s.
//! - **H4, host cost.** At most 1 us of host CPU per job (submit, complete, forward), for both the
//!   thread and the tokio driver.
//! - **H5, trait sufficiency.** The SimFpga glue (`Device` + `BlockAlloc` impls) is at most 300
//!   lines and needs nothing beyond the sketch's public traits. The binary counts the non-blank,
//!   non-comment lines between the `H5 GLUE` markers in this (rustfmt-formatted) file and prints
//!   `glue_lines=`. `glue_test_lines=` counts the lines in that region tagged `// [test]`: owner-tag
//!   hooks, statistics, the checksum scaffolding and the injected bugs, which a production driver
//!   would not have. Judge H5 on `glue_lines - glue_test_lines`. Trait gaps found while writing
//!   the glue are listed under deviations 9, 10, 16 and 17.
//! - **H6, CPU pools.** 4 KiB blocks broadcast to 4 consumers through v0.2 `ThreadedBuffer`: a pool
//!   of `Buf`s (returned to the pool by `Drop`, inside v0.2's `SharedBlock`) is at least v0.2
//!   recycle (20.9 GB/s) and at least 15% above alloc (17.1 GB/s).
//!
//! ## Modes and variants
//!
//! `--mode device` and `--mode cpu` run four threads joined by two local SPSC edges (bounded queues
//! with waker-based waiting):
//!
//! ```text
//!  source ──edge A──▶ driver pipe: DeviceStage<SimFpga> (device) | CpuStage (cpu) ──edge B──▶ sink
//!  alloc from a pool,               │ descriptor ring + doorbell        ▲ completion counter +
//!  fill every word                  ▼                                   │ "IRQ" (AtomicWaker)
//!                           SimFpga engine thread: timing model + out = !in pass + checks
//! ```
//!
//! - `device`: the generic `DeviceStage<D: Device>` driver drives `SimFpga`. Each job carries J
//!   blocks (scatter-gather). The engine completes job k at
//!   `max(doorbell_k + L, end_{k-1} + J*B/G)` and runs its data pass so that it ends then. The pass
//!   reads every input word (checking it against the checksum recorded at submit) and writes
//!   `out = !in` into a D2H buffer.
//!   - `--byob on`: the source allocates from the device's DMA pool (`--h2d-bufs`), so submit is
//!     zero-copy.
//!   - `--byob off`: the source allocates from a host (non-DMA) pool of the same size. The device
//!     glue copies each block into a DMA staging buffer inside `submit` (a bounce buffer), on the
//!     driver thread, and rings the doorbell as soon as a job is full (deviation 17).
//!   - `--driver thread`: the pipe runs on its own thread (spin `--spin-us`, then park on a thread
//!     waker).
//!   - `--driver tokio`: the same pipe runs as a tokio task (`poll_fn`) on a 1-worker runtime, with
//!     the same spin before a real `Pending`.
//! - `cpu`: the same transform as a fused CPU stage on the driver pipe. It is the baseline for the
//!   device path. The thread layout, edges and pools are the same as `device`, minus the engine.
//! - `pool` (H6): the public `ThreadedBuffer::broadcast`, `--consumers` threads each reading every
//!   byte with `bench::sum`. `--source`:
//!   - `alloc`: a new `Vec<u64>` per block (the same code as `throughput_monitor --source alloc`).
//!   - `recycle`: the v0.2 trick of `try_into_writable` on the oldest pushed clone (same code as
//!     `throughput_monitor --source recycle`).
//!   - `pool`: a `Buf` from a `BlockPool` with `--freelist chan` (crossbeam channel, FIFO) or
//!     `mutex` (parking_lot `Mutex<Vec>`, LIFO).
//!   - Every source writes every word with the same pattern, and every consumer checks every
//!     block's checksum.
//!   - NOTE: `--source pool` here is a `Buf` pool. It is not `throughput_monitor`'s pre-built
//!     read-only `pool` source.
//!
//! ## Flags
//!
//! ```text
//! --mode device|cpu|pool (device)   --window W (8)   --latency-us L (5)   --dev-gbps G (10; 0 = unthrottled)
//! --blocks-per-job J (1)   --byob on|off (on)   --driver thread|tokio (thread)   --h2d-bufs P (32)
//! --d2h-bufs P (32)   --blocksize B (4096)   --numblocks N (200000)   --consumers C (4, pool mode)
//! --depth D (1024, pool-mode ring depth)   --abort-after N (0)   --source alloc|recycle|pool (pool)
//! --freelist chan|mutex (chan)   --pool-bufs N (0 = ring capacity + 64; pool mode)
//! --poison off|edge|full (edge)   --spin-us S (50)   --inject none|early-release|skip-quiesce|host-write
//! --owner-tags on|off (on)   --force (skip the load check)
//! ```
//!
//! ## Reading the output (exactly one result line per process on stdout; diagnostics go to stderr)
//!
//! - **Throughput rows** (`device`, `cpu`, `pool`) use `bench::report`. `unique=` is the delivered
//!   GB/s and is the primary metric.
//!   - In `device` rows, `ceiling=` is the prediction min(G, W*J*B/L, host limit) and `eff=` is
//!     unique / prediction, so H1 holds when eff >= 90%. `depth=` holds the window W.
//!   - `predicted` (= `ceiling`): min(dev_pred, host_limit). `ratio`: unique / predicted.
//!     - `dev_pred`: min(G, eng_pass_gbps, W*J*B/L). The simulator's pass speed is the whole
//!       device term when G = 0, and otherwise caps G when the simulator cannot reach it.
//!     - `host_limit`: avg_bpj*B / host_us_per_job.
//!     - `dev_ratio`: unique / dev_pred. `host_limit` comes from the driver's own measured busy
//!       time, so when it is the smaller term, `ratio` and `eff` sit near 100% by construction
//!       (the driver was busy all along). Read H1 (Little's law, device bandwidth) on `dev_ratio`,
//!       and the host cost on H4's `host_us_per_job`.
//!   - `turnaround_us` (H1 diagnostic): mean doorbell(k+W) minus completion(k), measured by the
//!     engine. When the window is the limit, this is the host's round trip: notice the completion,
//!     retire, forward, resubmit, ring. `little_rt` = W*avg_bpj*B / (L + turnaround) is Little's law
//!     with that round trip added. If unique is close to little_rt but well under predicted, the gap
//!     is host latency, not host throughput.
//!   - `host_us_per_job` (H4): driver time in steps that did work (submit, complete, forward,
//!     bounce copy), per job. It includes about 20-40 ns of `Instant` overhead per step.
//!     `host_us_per_block` is the same divided by avg_bpj.
//!   - Variant suffixes name the debug aids: `-notags` = `--owner-tags off`, `-poisonoff` /
//!     `-poisonfull` = `--poison off|full` (no suffix: tags on, edge poison, the default).
//!     `-notags-poisonoff` rows carry no debug instrumentation at all (production-equivalent).
//!   - `drv_cpu_us_per_job`: the driver thread's on-CPU time per job, including its spinning.
//!   - `copy_us_per_job`: bounce copies (byob off). `avg_bpj`: the J actually achieved.
//!   - `max_in_flight`: jobs, never above W. `h2d_stalls`, `d2h_stalls`, `src_stalls`: times a pool
//!     was found empty (episodes).
//!   - `eng_pass_gbps`: the simulated card's raw XOR-pass speed. `eng_late_us`: mean lateness of a
//!     completion against the model. When it is clearly above 0, the simulator itself was the
//!     limit and the row does not test the driver.
//!   - `cpu`: process cores. `host_cpu`: cores excluding the engine thread.
//!   - `violations` and `bad` must be 0, otherwise the process exits 1.
//! - **Abort rows** (`--abort-after N`) print
//!   `exp=e6 variant=abort-... metric=<abort_ok> abort_ok=1 violations=0 ...`. `abort_ok=1` means:
//!   - the card still held rung jobs when the pipe was dropped (`on_card_jobs` > 0, sampled at
//!     the start of `quiesce()`), so the abort path really had buffers to take back from it;
//!   - `quiesce()` returned, and the card ran or cancelled every job it was given
//!     (`eng_jobs + cancelled_jobs == jobs`);
//!   - no ownership violation and no bad block;
//!   - every pool got every buffer back (`leaks=0`);
//!   - the sink saw exactly the blocks the driver forwarded.
//! - **Self-test rows** (`--inject ...`) deliberately break the glue. They exit 0 only if the
//!   checkers caught the bug (`selftest=pass`), which shows that `violations=0` elsewhere means
//!   something.
//!
//! ## Deviations from the plan, with reasons
//!
//! 1. **Submissions use a descriptor ring and a doorbell counter, not
//!    `crossbeam_channel::bounded(window)`.** The host writes job descriptors into W slots and
//!    publishes them with one Release store per flush. A channel would allocate or wake per job and
//!    blur H4. The ring is also how DMA engines work. Completions are an in-order counter plus an
//!    `AtomicWaker` "IRQ", as planned. The window is enforced by `poll_ready` and checked through
//!    `max_in_flight`.
//! 2. **Transform: `out = in XOR !0`.** XOR with all ones makes the output checksum a closed form
//!    (-n - sum(in)), so the sink checks every output word without a reference copy. The engine
//!    computes the input checksum in the same single pass and compares it with the one recorded at
//!    submit.
//! 3. **The input checksum "taken at submit" is not computed by reading the buffer.** That would add
//!    a host read pass and distort H4. The source writes a closed-form pattern, and the glue records
//!    the expected checksum for the k-th submitted block through a closure. That closure is test
//!    scaffolding standing in for a CRC that the card records.
//! 4. **The engine times its data pass to end at the model completion time.** It uses an EWMA of
//!    its own pass speed, so the simulated card matches its model and H1 tests the driver rather
//!    than the simulator. The previous completion is max(model time, actual pass end), so spin
//!    overshoot does not accumulate. If the pass cannot keep up, `eng_late_us` shows it.
//! 5. **Poison defaults to `edge`** (the first and last 64 B of a returned buffer), not a full
//!    overwrite. A full overwrite adds a write pass per buffer, which would dominate H4 and H6.
//!    Every reader checksums every word, so any read of a returned buffer still fails.
//!    `--poison full|off` is available.
//! 6. **The pool-mode pool must be larger than the ring.** The default is ring capacity + 64
//!    buffers, and a smaller pool is refused. v0.2's ring drops blocks only on the producer's thread
//!    (reclaim or overwrite), so the producer can wait for a buffer that only it can free: a
//!    deadlock. Finding for D10 and section 2.4: `PoolTooSmall` must count the queue's full
//!    capacity behind an in-place ring, unless subscribers release.
//! 7. **With `--byob off` the source writes into a host (non-DMA) pool of the same size** rather
//!    than fresh heap allocations. The only difference from `--byob on` is then the bounce copy,
//!    which is the claim H3 makes.
//! 8. **The two free lists differ in waking and order.**
//!    - `mutex` keeps the waiter inside the lock, so no extra fence is needed on release, and it is
//!      LIFO.
//!    - `chan` uses an `AtomicWaker` plus an armed flag plus a SeqCst fence per release, and it is
//!      FIFO.
//!    - So the two also differ in cache reuse, and the comparison covers the whole design choice.
//! 9. **`try_run` uses `Waker::noop()`, as in the sketch.** The device and the pools detect it with
//!    `will_wake` so they do not arm IRQs needlessly. Finding for H5: a `try_complete`/`try_ready`
//!    pair would make that explicit.
//! 10. **`J > 1`: the device packs consecutive submits into one job, and `flush()` launches a partial
//!     job.** So J is a maximum: `avg_bpj` reports what was achieved, and the prediction uses it for
//!     the host limit.
//! 11. **Abort and self-test rows print a `metric=` line.** `run_e6.sh` runs them in a plain loop
//!     where every run must pass, because they are gates, not comparisons. A median of pass/fail
//!     means nothing.
//! 12. **Simplifications to the sketch's API.**
//!     - `Reason` is a `String`, and `Device::executor()` is omitted; the driver is chosen by
//!       `--driver`.
//!     - Ownership tags are a debug hook on `Buf` (`to_device`, `from_device`) that the sketch does
//!       not have. A real framework would have them under `cfg(debug_assertions)`.
//!     - Edges are local SPSC queues, not ring v3. This experiment is about devices and pools, not
//!       queues; the pools are the credits, so the edges are deep (256).
//! 13. **The engine spins on one core** to hit microsecond timings, standing in for hardware.
//!     `host_cpu=` excludes it.
//! 14. **Flags added beyond the plan:** `--depth`, `--pool-bufs`, `--poison`, `--spin-us`,
//!     `--inject`, `--owner-tags`. `--handle header` (the stretch goal) is not implemented.
//! 15. **The injected-bug modes contain the races they inject.** They are self-tests of the
//!     checkers only, never measurements.
//! 16. **`--owner-tags off` is an addition.** The plan asserts owner tags on every transition. That
//!     costs about 4 atomic RMWs per block, plus a check per write and per engine job, and it is
//!     debug instrumentation that a release build would compile out.
//!     - The H6 decision should be made on the production-equivalent pool (`--owner-tags off
//!       --poison off`, variant `pool-*-notags-poisonoff`), with the instrumented pool shown next
//!       to it.
//!     - Tags default to on, and the H2 gate and the self-tests always run with them. Checksums,
//!       block counts, ordering and the leak check run in every mode.
//!     - Trait gaps found while writing the glue (H5 findings), beyond 9 and 10:
//!       - `poll_ready` cannot see the next input, so a device that needs a per-input resource (a
//!         bounce buffer for host-memory input) must reserve one speculatively.
//!       - `quiesce()` is synchronous, so the tokio driver blocks its worker for up to one job on
//!         abort.
//!       - Nothing in the sketch lets the glue tag ownership. The hooks used here are additions.
//! 17. **With `--byob off` the glue rings the doorbell as soon as a job is full**, inside `submit`,
//!     instead of waiting for the framework's once-per-batch `flush()`. A bounce copy costs
//!     microseconds, so holding finished jobs back until the whole batch is copied left the card
//!     idle (smoke: about 6 jobs per doorbell and a 15 us turnaround at 64 KiB, G = 0), which
//!     charged a batching artifact to the copy and inflated the H3 gain. With byob on, submits are
//!     cheap and the once-per-batch doorbell stays. H5 finding: the framework's flush policy should
//!     bound how long a finished job waits (by count or time), or the trait should say that a
//!     device may ring early.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), report

use std::alloc::{alloc, dealloc, Layout};
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use atomic_waker::AtomicWaker;
use clap::{Parser, ValueEnum};
use crossbeam_channel::{TryRecvError, TrySendError};
use crossbeam_utils::CachePadded;
use parking_lot::Mutex;

use datastream_rs::{
    BufferOptions, DataStream, Emitter, Input, Processor, SharedBlock, ThreadedBuffer, Upstream,
    WritableBlock,
};

/// Physical cores on the benchmark machine (i9-9900K). Rows with more runnable threads are
/// labelled `oversub`.
const PHYSICAL_CORES: usize = 8;
/// Edge capacity in blocks. Pools are the credits; edges only need to never be the limit.
const EDGE_CAP: usize = 256;
/// Progress units (submits plus forwards) per pipe poll before a cooperative yield.
const BUDGET: usize = 256;

// ============================== CLI ==============================

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    Device,
    Cpu,
    Pool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum OnOff {
    On,
    Off,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Driver {
    Thread,
    Tokio,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Source {
    Alloc,
    Recycle,
    Pool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum FreeKind {
    Chan,
    Mutex,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Poison {
    Off,
    Edge,
    Full,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Inject {
    #[value(name = "none")]
    NoBug,
    /// The glue drops its reference to an input at submit instead of at completion.
    EarlyRelease,
    /// The glue's quiesce() releases buffers without waiting for the engine (use with --abort-after).
    SkipQuiesce,
    /// The source writes into a block after handing it downstream.
    HostWrite,
}

#[derive(Parser, Debug)]
#[command(about = "E6: simulated FPGA backend and block pools (see the doc comment)")]
struct Args {
    #[arg(long, value_enum, default_value_t = Mode::Device)]
    mode: Mode,
    /// Jobs in flight on the device (descriptor ring size)
    #[arg(long, default_value_t = 8)]
    window: usize,
    /// Device latency from doorbell to completion, in microseconds
    #[arg(long, default_value_t = 5.0)]
    latency_us: f64,
    /// Device bandwidth in GB/s (0 = unthrottled: the engine's own XOR-pass speed)
    #[arg(long, default_value_t = 10.0)]
    dev_gbps: f64,
    /// Blocks per device job (scatter-gather); flush() may launch a partial job
    #[arg(long, default_value_t = 1)]
    blocks_per_job: usize,
    /// on: the source writes into lent DMA buffers; off: host buffers, bounce-copied at submit
    #[arg(long, value_enum, default_value_t = OnOff::On)]
    byob: OnOff,
    #[arg(long, value_enum, default_value_t = Driver::Thread)]
    driver: Driver,
    /// Input buffers (DMA pool for byob on; host pool plus as many staging buffers for byob off)
    #[arg(long, default_value_t = 32)]
    h2d_bufs: usize,
    /// Output (device-to-host) buffers
    #[arg(long, default_value_t = 32)]
    d2h_bufs: usize,
    /// Block size in bytes (rounded down to a multiple of 8)
    #[arg(long, default_value_t = 4096)]
    blocksize: usize,
    #[arg(long, default_value_t = 200_000)]
    numblocks: usize,
    /// Pool mode: broadcast consumers, each reading every byte
    #[arg(long, default_value_t = 4)]
    consumers: usize,
    /// Pool mode: ThreadedBuffer depth (ring capacity, rounded up to a power of two)
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Device mode: drop the pipe after this many submitted blocks, with jobs in flight (0 = off)
    #[arg(long, default_value_t = 0)]
    abort_after: usize,
    /// Pool mode: where blocks come from
    #[arg(long, value_enum, default_value_t = Source::Pool)]
    source: Source,
    #[arg(long, value_enum, default_value_t = FreeKind::Chan)]
    freelist: FreeKind,
    /// Pool mode: buffers in the Buf pool (0 = ring capacity + 64; must exceed the ring capacity)
    #[arg(long, default_value_t = 0)]
    pool_bufs: usize,
    /// What a buffer returned to its pool is overwritten with
    #[arg(long, value_enum, default_value_t = Poison::Edge)]
    poison: Poison,
    /// Spin this long before parking (driver, source, sink, pool waits)
    #[arg(long, default_value_t = 50)]
    spin_us: u64,
    /// Deliberately break the glue to check that the checkers catch it
    #[arg(long, value_enum, default_value_t = Inject::NoBug)]
    inject: Inject,
    /// Owner tags (debug instrumentation): off skips every tag transition and check, as a
    /// release build of the framework would; checksums still run
    #[arg(long, value_enum, default_value_t = OnOff::On)]
    owner_tags: OnOff,
    /// Measure even if the machine looks busy
    #[arg(long)]
    force: bool,
}

// ============================== Helpers (pasted from the plan's snippet) ==============================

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

/// On-CPU time of the calling thread in ns (schedstat; falls back to utime + stime at 10 ms).
fn thread_cpu_ns() -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/thread-self/schedstat") {
        if let Some(v) = s.split_whitespace().next().and_then(|x| x.parse().ok()) {
            return v;
        }
    }
    let s = std::fs::read_to_string("/proc/thread-self/stat").unwrap_or_default();
    let Some(close) = s.rfind(')') else { return 0 };
    let f: Vec<&str> = s[close + 2..].split_whitespace().collect();
    let tick = |i: usize| f.get(i).and_then(|x| x.parse::<u64>().ok()).unwrap_or(0);
    (tick(11) + tick(12)) * 10_000_000
}

/// A Waker that unparks a thread, so sync code waits through the same protocol as async code.
struct ThreadWaker(thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark()
    }
}
fn thread_waker() -> Waker {
    Arc::new(ThreadWaker(thread::current())).into()
}

/// True when polled from `try_run` (the sketch's `Waker::noop()`): nothing should be armed.
fn is_noop(cx: &Context<'_>) -> bool {
    cx.waker().will_wake(Waker::noop())
}

fn ns(d: Duration) -> u64 {
    d.as_nanos() as u64
}

// ============================== Correctness bookkeeping ==============================

static VIOLATIONS: AtomicU64 = AtomicU64::new(0);
/// `--owner-tags`: set once in main, before any thread starts.
static OWNER_TAGS: AtomicBool = AtomicBool::new(true);

fn tags_on() -> bool {
    OWNER_TAGS.load(Ordering::Relaxed)
}

fn violation(msg: std::fmt::Arguments<'_>) {
    let n = VIOLATIONS.fetch_add(1, Ordering::Relaxed);
    if n < 5 {
        eprintln!("e6: VIOLATION: {msg}");
    }
}

/// Owner tags, one per pooled buffer, checked on every transition.
const POOL: u8 = 0;
const HOST: u8 = 1;
const DEVICE: u8 = 2;

fn owner_name(o: u8) -> &'static str {
    match o {
        POOL => "pool",
        HOST => "host",
        DEVICE => "device",
        _ => "?",
    }
}

fn transition(tag: &AtomicU8, from: u8, to: u8, what: &str) -> bool {
    if !tags_on() {
        return true;
    }
    match tag.compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => true,
        Err(actual) => {
            violation(format_args!(
                "{what}: buffer should be owned by {} but is owned by {}",
                owner_name(from),
                owner_name(actual)
            ));
            false
        }
    }
}

/// Test pattern: word j of block k is seed(k) + j, so every checksum has a closed form.
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;
fn seed(k: u64) -> u64 {
    k.wrapping_add(1).wrapping_mul(GOLDEN)
}
/// Wrapping sum of block k's input words.
fn expect_in(k: u64, words: usize) -> u64 {
    let n = words as u64;
    n.wrapping_mul(seed(k)).wrapping_add(n * (n - 1) / 2)
}
/// Wrapping sum of block k's output words: sum(!x) = sum(-1 - x) = -n - sum(x).
fn expect_out(k: u64, words: usize) -> u64 {
    (words as u64)
        .wrapping_neg()
        .wrapping_sub(expect_in(k, words))
}

/// Writes every word of a block (the same kernel as `throughput_monitor`).
#[inline(never)]
fn fill(block: &mut [u64], seed: u64) {
    for (j, x) in block.iter_mut().enumerate() {
        *x = seed.wrapping_add(j as u64);
    }
}

/// The device transform: out = !in, returning the wrapping sum of the input (one pass).
#[inline(never)]
fn xform(input: &[u64], out: &mut [u64]) -> u64 {
    let mut s = 0u64;
    for (o, &x) in out.iter_mut().zip(input) {
        s = s.wrapping_add(x);
        *o = !x;
    }
    s
}

// ============================== Waiting: one Waker protocol ==============================

/// A single waiter slot: the waiting side arms it, then rechecks its condition; the other side
/// changes the condition, then notifies. SeqCst fences on both sides make the pair race-free.
struct Waiter {
    armed: AtomicBool,
    waker: AtomicWaker,
}

impl Waiter {
    fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            waker: AtomicWaker::new(),
        }
    }

    fn arm(&self, w: &Waker) {
        self.waker.register(w);
        self.armed.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }

    fn notify(&self) {
        fence(Ordering::SeqCst);
        if self.armed.load(Ordering::Relaxed) && self.armed.swap(false, Ordering::AcqRel) {
            self.waker.wake();
        }
    }
}

// ============================== Edges (SPSC, waker-capable) ==============================

struct EdgeShared {
    data: CachePadded<Waiter>,
    space: CachePadded<Waiter>,
}

struct EdgeTx<T> {
    tx: Option<crossbeam_channel::Sender<T>>,
    sh: Arc<EdgeShared>,
}

struct EdgeRx<T> {
    rx: Option<crossbeam_channel::Receiver<T>>,
    sh: Arc<EdgeShared>,
}

enum PushErr<T> {
    Full(T),
    Closed(T),
}

fn edge<T>(cap: usize) -> (EdgeTx<T>, EdgeRx<T>) {
    let (tx, rx) = crossbeam_channel::bounded(cap);
    let sh = Arc::new(EdgeShared {
        data: CachePadded::new(Waiter::new()),
        space: CachePadded::new(Waiter::new()),
    });
    (
        EdgeTx {
            tx: Some(tx),
            sh: Arc::clone(&sh),
        },
        EdgeRx { rx: Some(rx), sh },
    )
}

impl<T> EdgeTx<T> {
    /// Pushes without notifying; call `notify` once per batch.
    fn try_push(&self, v: T) -> Result<(), PushErr<T>> {
        match self.tx.as_ref().unwrap().try_send(v) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(v)) => Err(PushErr::Full(v)),
            Err(TrySendError::Disconnected(v)) => Err(PushErr::Closed(v)),
        }
    }

    /// `try_push`; when full and polled with a real waker, arms the space waiter and retries once.
    fn poll_push(&self, v: T, cx: &Context<'_>) -> Result<(), PushErr<T>> {
        match self.try_push(v) {
            Err(PushErr::Full(v)) if !is_noop(cx) => {
                self.sh.space.arm(cx.waker());
                self.try_push(v)
            }
            r => r,
        }
    }

    fn notify(&self) {
        self.sh.data.notify();
    }

    /// For plain threads: spin, then park until there is room. Err if the receiver is gone.
    fn push_blocking(&self, mut v: T, spin: Duration) -> Result<(), T> {
        let mut since: Option<Instant> = None;
        let mut waker: Option<Waker> = None;
        loop {
            match self.try_push(v) {
                Ok(()) => {
                    self.notify();
                    return Ok(());
                }
                Err(PushErr::Closed(x)) => return Err(x),
                Err(PushErr::Full(x)) => v = x,
            }
            if since.get_or_insert_with(Instant::now).elapsed() < spin {
                std::hint::spin_loop();
                continue;
            }
            self.sh.space.arm(waker.get_or_insert_with(thread_waker));
            match self.try_push(v) {
                Ok(()) => {
                    self.notify();
                    return Ok(());
                }
                Err(PushErr::Closed(x)) => return Err(x),
                Err(PushErr::Full(x)) => {
                    v = x;
                    thread::park();
                }
            }
        }
    }
}

impl<T> Drop for EdgeTx<T> {
    fn drop(&mut self) {
        drop(self.tx.take()); // disconnect first, then wake the receiver to see it
        self.sh.data.notify();
    }
}

impl<T> EdgeRx<T> {
    /// Pops without notifying; call `notify` once per batch.
    fn try_pop(&self) -> Result<T, TryRecvError> {
        self.rx.as_ref().unwrap().try_recv()
    }

    /// `try_pop`; when empty and polled with a real waker, arms the data waiter and retries once.
    fn poll_pop(&self, cx: &Context<'_>) -> Result<T, TryRecvError> {
        match self.try_pop() {
            Err(TryRecvError::Empty) if !is_noop(cx) => {
                self.sh.data.arm(cx.waker());
                self.try_pop()
            }
            r => r,
        }
    }

    fn notify(&self) {
        self.sh.space.notify();
    }

    /// For plain threads: spin, then park until a block arrives. None once the sender is gone.
    fn pop_blocking(&self, spin: Duration) -> Option<T> {
        let mut since: Option<Instant> = None;
        let mut waker: Option<Waker> = None;
        loop {
            match self.try_pop() {
                Ok(v) => {
                    self.notify();
                    return Some(v);
                }
                Err(TryRecvError::Disconnected) => return None,
                Err(TryRecvError::Empty) => {}
            }
            if since.get_or_insert_with(Instant::now).elapsed() < spin {
                std::hint::spin_loop();
                continue;
            }
            self.sh.data.arm(waker.get_or_insert_with(thread_waker));
            match self.try_pop() {
                Ok(v) => {
                    self.notify();
                    return Some(v);
                }
                Err(TryRecvError::Disconnected) => return None,
                Err(TryRecvError::Empty) => thread::park(),
            }
        }
    }
}

impl<T> Drop for EdgeRx<T> {
    fn drop(&mut self) {
        // Return queued blocks (and their pool credits) now, not when the sender also goes away.
        if let Some(rx) = self.rx.take() {
            while rx.try_recv().is_ok() {}
        }
        self.sh.space.notify();
    }
}

// ============================== Pools: Buf, BlockAlloc, BlockPool (sketch section 4.6) ==============================

#[derive(Clone, Copy)]
struct RawMem {
    ptr: NonNull<u8>,
    dma_addr: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MemKind {
    Host,
    HostDma,
}

/// Memory provider for a pool. Unsafe to implement: `alloc` must return `bytes` of valid memory
/// that stays valid until `free`.
unsafe trait BlockAlloc: Send + Sync + 'static {
    fn alloc(&self, bytes: usize) -> Option<RawMem>;
    /// # Safety
    /// `mem` must come from `alloc(bytes)` on this allocator and not be used afterwards.
    unsafe fn free(&self, mem: RawMem, bytes: usize);
    fn kind(&self) -> MemKind;
}

fn page_layout(bytes: usize) -> Layout {
    Layout::from_size_align(bytes.max(8), 4096).expect("block layout")
}
fn page_alloc(bytes: usize) -> Option<NonNull<u8>> {
    // SAFETY: the layout has non-zero size.
    NonNull::new(unsafe { alloc(page_layout(bytes)) })
}
/// # Safety
/// `p` must come from `page_alloc(bytes)`.
unsafe fn page_free(p: NonNull<u8>, bytes: usize) {
    dealloc(p.as_ptr(), page_layout(bytes));
}

/// Plain page-aligned host memory (no DMA address).
struct HostAlloc;
unsafe impl BlockAlloc for HostAlloc {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        Some(RawMem {
            ptr: page_alloc(bytes)?,
            dma_addr: None,
        })
    }
    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        page_free(mem.ptr, bytes)
    }
    fn kind(&self) -> MemKind {
        MemKind::Host
    }
}

const POISON: u64 = 0xDEAD_BEEF_0BAD_F00D;

enum FreeList {
    /// FIFO; Buf::drop wakes an AtomicWaker if the armed flag is set.
    Chan {
        tx: crossbeam_channel::Sender<u32>,
        rx: crossbeam_channel::Receiver<u32>,
        waiter: Waiter,
    },
    /// LIFO; the waiter lives inside the lock, so release needs no extra fence.
    Mutex(Mutex<MutexFree>),
}

struct MutexFree {
    free: Vec<u32>,
    waiter: Option<Waker>,
}

/// Aligned to 128 so the Arc's reference counts do not share a line with these fields.
#[repr(align(128))]
struct PoolShared {
    name: &'static str,
    block_bytes: usize,
    kind: MemKind,
    mems: Box<[RawMem]>,
    owner: Box<[AtomicU8]>,
    free: FreeList,
    alloc: Box<dyn BlockAlloc>,
    poison: Poison,
    stalls: AtomicU64,
    /// Set while the (single) allocating party finds the pool empty; counts stall episodes.
    streak: AtomicBool,
}

// SAFETY: the raw pointers in `mems` are owned by the pool and only handed out through `Buf`,
// whose access is governed by the owner tags.
unsafe impl Send for PoolShared {}
unsafe impl Sync for PoolShared {}

impl PoolShared {
    fn pop(&self) -> Option<u32> {
        match &self.free {
            FreeList::Chan { rx, .. } => rx.try_recv().ok(),
            FreeList::Mutex(m) => m.lock().free.pop(),
        }
    }

    fn push(&self, idx: u32) {
        match &self.free {
            FreeList::Chan { tx, waiter, .. } => {
                tx.try_send(idx)
                    .expect("the free list has room for every buffer");
                waiter.notify();
            }
            FreeList::Mutex(m) => {
                let w = {
                    let mut g = m.lock();
                    g.free.push(idx);
                    g.waiter.take()
                };
                if let Some(w) = w {
                    w.wake();
                }
            }
        }
    }

    fn words_mut(&self, idx: u32) -> &mut [u64] {
        // SAFETY: called only by the party that owns the buffer (setup, or release before the
        // buffer is back on the free list).
        unsafe {
            std::slice::from_raw_parts_mut(
                self.mems[idx as usize].ptr.as_ptr() as *mut u64,
                self.block_bytes / 8,
            )
        }
    }

    fn apply_poison(&self, idx: u32, mode: Poison) {
        let w = self.words_mut(idx);
        match mode {
            Poison::Off => {}
            Poison::Edge => {
                let k = w.len().min(8);
                w[..k].fill(POISON);
                let len = w.len();
                w[len - k..].fill(POISON);
            }
            Poison::Full => w.fill(POISON),
        }
    }

    /// Buf::drop: the buffer goes back to the pool (one credit).
    fn release(&self, idx: u32) {
        if !tags_on() {
            self.apply_poison(idx, self.poison);
            self.push(idx);
            return;
        }
        let tag = &self.owner[idx as usize];
        match tag.load(Ordering::Acquire) {
            HOST => {
                self.apply_poison(idx, self.poison);
                if !transition(tag, HOST, POOL, "release") {
                    return;
                }
            }
            DEVICE => {
                violation(format_args!(
                    "{}: buffer {idx} returned to the pool while the device owns it",
                    self.name
                ));
                // Return it anyway (no poison: the device may still be reading it), so an
                // injected bug shows up in the checkers instead of hanging the run.
                tag.store(POOL, Ordering::Release);
            }
            _ => {
                violation(format_args!("{}: buffer {idx} freed twice", self.name));
                return;
            }
        }
        self.push(idx);
    }
}

impl Drop for PoolShared {
    fn drop(&mut self) {
        for m in self.mems.iter() {
            // SAFETY: every Buf holds an Arc to this pool, so none is alive any more.
            unsafe { self.alloc.free(*m, self.block_bytes) };
        }
    }
}

/// A fixed-capacity byte block from a pool. Drop returns the memory to the pool, so a buffer can
/// never return while any reader or a device still holds it.
struct Buf {
    ptr: NonNull<u8>,
    len: usize,
    idx: u32,
    home: Arc<PoolShared>,
}

// SAFETY: a Buf is the unique handle to its memory while it exists; shared access goes through
// `&Buf` (read-only) inside SharedBlock.
unsafe impl Send for Buf {}
unsafe impl Sync for Buf {}

impl Buf {
    fn dma_addr(&self) -> Option<u64> {
        self.home.mems[self.idx as usize].dma_addr
    }

    fn as_words(&self) -> &[u64] {
        // SAFETY: pool memory is 4 KiB aligned, `len` is a multiple of 8, and the Buf keeps it alive.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr() as *const u64, self.len / 8) }
    }

    fn as_words_mut(&mut self) -> &mut [u64] {
        let o = self.owner().load(Ordering::Relaxed);
        if o != HOST && tags_on() {
            violation(format_args!(
                "host write to a buffer owned by {}",
                owner_name(o)
            ));
        }
        // SAFETY: as above, and `&mut self` makes this the only access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr() as *mut u64, self.len / 8) }
    }

    /// Debug hook (not in the sketch): the owner tag the device glue and the engine check.
    fn owner(&self) -> &AtomicU8 {
        &self.home.owner[self.idx as usize]
    }

    fn to_device(&self) {
        transition(self.owner(), HOST, DEVICE, "submit");
    }

    fn from_device(&self) {
        transition(self.owner(), DEVICE, HOST, "complete");
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        self.home.release(self.idx);
    }
}

#[derive(Clone)]
struct BlockPool {
    sh: Arc<PoolShared>,
}

impl BlockPool {
    /// Host memory.
    fn new(name: &'static str, count: usize, bytes: usize, fl: FreeKind, poison: Poison) -> Self {
        Self::with_alloc(name, count, bytes, HostAlloc, fl, poison)
    }

    fn with_alloc(
        name: &'static str,
        count: usize,
        bytes: usize,
        a: impl BlockAlloc,
        fl: FreeKind,
        poison: Poison,
    ) -> Self {
        assert!(count > 0 && count < u32::MAX as usize && bytes % 8 == 0 && bytes > 0);
        let mems: Box<[RawMem]> = (0..count)
            .map(|_| a.alloc(bytes).expect("pool allocation failed"))
            .collect();
        let free = match fl {
            FreeKind::Chan => {
                let (tx, rx) = crossbeam_channel::bounded(count);
                for i in 0..count as u32 {
                    tx.send(i).unwrap();
                }
                FreeList::Chan {
                    tx,
                    rx,
                    waiter: Waiter::new(),
                }
            }
            FreeKind::Mutex => FreeList::Mutex(Mutex::new(MutexFree {
                free: (0..count as u32).rev().collect(),
                waiter: None,
            })),
        };
        let sh = Arc::new(PoolShared {
            name,
            block_bytes: bytes,
            kind: a.kind(),
            mems,
            owner: (0..count).map(|_| AtomicU8::new(POOL)).collect(),
            free,
            alloc: Box::new(a),
            poison,
            stalls: AtomicU64::new(0),
            streak: AtomicBool::new(false),
        });
        for i in 0..count as u32 {
            sh.words_mut(i).fill(POISON); // prefault outside the timed region
        }
        Self { sh }
    }

    fn try_alloc(&self) -> Option<WritableBlock<Buf>> {
        let sh = &self.sh;
        match sh.pop() {
            Some(idx) => {
                if sh.streak.load(Ordering::Relaxed) {
                    sh.streak.store(false, Ordering::Relaxed);
                }
                transition(&sh.owner[idx as usize], POOL, HOST, "alloc");
                Some(WritableBlock::new(Buf {
                    ptr: sh.mems[idx as usize].ptr,
                    len: sh.block_bytes,
                    idx,
                    home: Arc::clone(sh),
                }))
            }
            None => {
                if !sh.streak.load(Ordering::Relaxed) {
                    sh.streak.store(true, Ordering::Relaxed);
                    sh.stalls.fetch_add(1, Ordering::Relaxed);
                }
                None
            }
        }
    }

    fn poll_alloc(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<Buf>> {
        if let Some(b) = self.try_alloc() {
            return Poll::Ready(b);
        }
        if is_noop(cx) {
            return Poll::Pending;
        }
        match &self.sh.free {
            FreeList::Chan { waiter, .. } => waiter.arm(cx.waker()),
            FreeList::Mutex(m) => {
                let mut g = m.lock();
                if g.free.is_empty() {
                    g.waiter = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            }
        }
        match self.try_alloc() {
            Some(b) => Poll::Ready(b),
            None => Poll::Pending,
        }
    }

    /// For plain threads: spin, then park until a buffer comes back.
    fn alloc_blocking(&self, spin: Duration) -> WritableBlock<Buf> {
        if let Some(b) = self.try_alloc() {
            return b;
        }
        let since = Instant::now();
        let mut waker: Option<Waker> = None;
        loop {
            if let Some(b) = self.try_alloc() {
                return b;
            }
            if since.elapsed() < spin {
                std::hint::spin_loop();
                continue;
            }
            let w = waker.get_or_insert_with(thread_waker);
            if let Poll::Ready(b) = self.poll_alloc(&mut Context::from_waker(w)) {
                return b;
            }
            thread::park();
        }
    }

    fn available(&self) -> usize {
        match &self.sh.free {
            FreeList::Chan { rx, .. } => rx.len(),
            FreeList::Mutex(m) => m.lock().free.len(),
        }
    }

    fn capacity(&self) -> usize {
        self.sh.mems.len()
    }

    fn stalls(&self) -> u64 {
        self.sh.stalls.load(Ordering::Relaxed)
    }

    fn kind(&self) -> MemKind {
        self.sh.kind
    }
}

// ============================== Device trait and framework driver (sketch section 4.7) ==============================

type Reason = String;

/// What an accelerator backend implements (local copy of the sketch). The framework's
/// DeviceStage owns the loop: it submits while input is available and `poll_ready` allows, calls
/// `flush()` once per batch, and forwards completions in order. The device keeps every
/// SharedBlock it was given until the job completes.
trait Device: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;
    /// Maximum jobs in flight (descriptor ring size). The driver never exceeds it.
    fn window(&self) -> usize;
    /// Ready when the next submit can proceed: a descriptor slot and an output credit are free.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Reason>>;
    fn submit(&mut self, input: SharedBlock<Self::In>) -> Result<(), Reason>;
    /// Doorbell for everything submitted since the last flush.
    fn flush(&mut self) {}
    /// Oldest completion, in submission order. The device's IRQ thread wakes `cx`.
    fn poll_complete(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<SharedBlock<Self::Out>, Reason>>;
    /// Abort path: returns only once the device no longer touches any buffer it was given.
    fn quiesce(&mut self);
}

enum Step {
    Progress(usize),
    Idle,
    Done,
}

/// One segment and its head, as an executor sees it.
trait RunPipe: Send + 'static {
    /// Does up to `budget` units of work. Polled with `Waker::noop()` this is `try_run` and arms
    /// nothing; polled with a real waker it arms everything it would wait for, then rechecks.
    fn step(&mut self, cx: &mut Context<'_>, budget: usize) -> Step;
}

/// The shared poll loop of both executors: run while there is progress (cooperative yield after
/// BUDGET), spin `spin` with try_run, then register the real waker, recheck, and return Pending.
fn poll_run<P: RunPipe>(p: &mut P, cx: &mut Context<'_>, spin: Duration) -> Poll<()> {
    let mut done = 0usize;
    let mut idle_since: Option<Instant> = None;
    loop {
        let step = p.step(&mut Context::from_waker(Waker::noop()), BUDGET);
        match step {
            Step::Done => return Poll::Ready(()),
            Step::Progress(n) => {
                done += n;
                idle_since = None;
                if done >= BUDGET {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
            }
            Step::Idle => {
                if idle_since.get_or_insert_with(Instant::now).elapsed() < spin {
                    std::hint::spin_loop();
                    continue;
                }
                match p.step(cx, BUDGET) {
                    Step::Done => return Poll::Ready(()),
                    Step::Progress(n) => {
                        done += n;
                        idle_since = None;
                    }
                    Step::Idle => return Poll::Pending,
                }
            }
        }
    }
}

/// Threads executor: the pipe on this thread; wakers unpark it.
fn run_on_thread<P: RunPipe>(mut p: P, spin: Duration) {
    let w = thread_waker();
    let mut cx = Context::from_waker(&w);
    while poll_run(&mut p, &mut cx, spin).is_pending() {
        thread::park();
    }
    drop(p); // the abort path (quiesce) runs here
}

/// Tokio executor: the same pipe as a task on a 1-worker runtime.
fn run_on_tokio<P: RunPipe>(p: P, spin: Duration) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("e6-tokio")
        .build()
        .expect("tokio runtime");
    let task = rt.spawn(async move {
        let mut p = p;
        std::future::poll_fn(|cx| poll_run(&mut p, cx, spin)).await;
        drop(p); // quiesce blocks this worker for at most one job: a finding, not a bug
    });
    rt.block_on(task).expect("driver task panicked");
}

fn spawn_driver<P: RunPipe>(p: P, driver: Driver, spin: Duration) -> JoinHandle<()> {
    thread::Builder::new()
        .name("e6-driver".into())
        .spawn(move || match driver {
            Driver::Thread => run_on_thread(p, spin),
            Driver::Tokio => run_on_tokio(p, spin),
        })
        .expect("spawn driver")
}

#[derive(Default, Clone, Debug)]
struct StageReport {
    submitted: u64,
    forwarded: u64,
    busy_ns: u64,
    busy_steps: u64,
    drv_cpu_ns: u64,
    aborted: bool,
    abort_inflight: u64,
    quiesce_ns: u64,
    /// Abort: from the abort decision (the last submit, just before its doorbell) to the start of
    /// quiesce(): how long the card kept running unattended after the pipe decided to stop.
    abort_to_quiesce_ns: u64,
}

/// The framework's generic device driver (pipe head). A device author writes none of this.
struct DeviceStage<D: Device> {
    dev: D,
    input: EdgeRx<SharedBlock<D::In>>,
    output: EdgeTx<SharedBlock<D::Out>>,
    stash: Option<SharedBlock<D::Out>>,
    /// Blocks submitted and not yet returned by poll_complete.
    in_flight: u64,
    input_done: bool,
    abort_after: u64,
    abort_now: bool,
    abort_at: Option<Instant>,
    cpu0: Option<u64>,
    rep: StageReport,
    report: Arc<Mutex<StageReport>>,
}

impl<D: Device> DeviceStage<D> {
    fn new(
        dev: D,
        input: EdgeRx<SharedBlock<D::In>>,
        output: EdgeTx<SharedBlock<D::Out>>,
        abort_after: u64,
        report: Arc<Mutex<StageReport>>,
    ) -> Self {
        assert!(
            dev.window() > 0,
            "a device needs a window of at least one job"
        );
        Self {
            dev,
            input,
            output,
            stash: None,
            in_flight: 0,
            input_done: false,
            abort_after,
            abort_now: false,
            abort_at: None,
            cpu0: None,
            rep: StageReport::default(),
            report,
        }
    }

    fn finish_cpu(&mut self) {
        if let Some(c) = self.cpu0 {
            self.rep.drv_cpu_ns = thread_cpu_ns().saturating_sub(c);
        }
    }
}

impl<D: Device> RunPipe for DeviceStage<D> {
    fn step(&mut self, cx: &mut Context<'_>, budget: usize) -> Step {
        if self.cpu0.is_none() {
            self.cpu0 = Some(thread_cpu_ns());
        }
        let t0 = Instant::now();
        let mut progress = 0usize;
        let (mut pushed, mut popped) = (false, false);
        loop {
            let before = progress;
            // 1. Completions go downstream in order; a full output stashes one block.
            loop {
                if let Some(b) = self.stash.take() {
                    match self.output.poll_push(b, cx) {
                        Ok(()) => {
                            progress += 1;
                            pushed = true;
                            self.rep.forwarded += 1;
                        }
                        Err(PushErr::Full(b)) => {
                            self.stash = Some(b);
                            break;
                        }
                        Err(PushErr::Closed(_)) => {
                            progress += 1; // downstream gone: the block is dropped
                            self.rep.forwarded += 1;
                        }
                    }
                }
                if self.in_flight == 0 || progress >= budget {
                    break;
                }
                match self.dev.poll_complete(cx) {
                    Poll::Ready(Ok(b)) => {
                        self.in_flight -= 1;
                        self.stash = Some(b);
                    }
                    Poll::Ready(Err(e)) => panic!("device failed: {e}"),
                    Poll::Pending => break,
                }
            }
            // 2. Inputs go to the device while it is ready; one doorbell per batch.
            let mut submitted = 0;
            while !self.input_done && !self.abort_now && progress < budget {
                match self.dev.poll_ready(cx) {
                    Poll::Pending => break,
                    Poll::Ready(Err(e)) => panic!("device failed: {e}"),
                    Poll::Ready(Ok(())) => {}
                }
                match self.input.poll_pop(cx) {
                    Ok(b) => {
                        self.dev
                            .submit(b)
                            .unwrap_or_else(|e| panic!("submit failed: {e}"));
                        submitted += 1;
                        progress += 1;
                        popped = true;
                        self.in_flight += 1;
                        self.rep.submitted += 1;
                        if self.abort_after > 0 && self.rep.submitted >= self.abort_after {
                            self.abort_now = true;
                            self.abort_at = Some(Instant::now());
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => self.input_done = true,
                }
            }
            if submitted > 0 {
                self.dev.flush();
            }
            if progress == before || progress >= budget || self.abort_now {
                break;
            }
        }
        if pushed {
            self.output.notify();
        }
        if popped {
            self.input.notify();
        }
        if progress > 0 {
            self.rep.busy_ns += ns(t0.elapsed());
            self.rep.busy_steps += 1;
        }
        if self.abort_now {
            self.rep.aborted = true;
            self.rep.abort_inflight = self.in_flight;
            // No finish_cpu() here: its /proc read takes tens of microseconds, enough for the card
            // to finish its last jobs before quiesce() runs. Abort rows do not report CPU time.
            return Step::Done; // the executor drops the pipe with jobs in flight
        }
        if self.input_done && self.in_flight == 0 && self.stash.is_none() {
            self.finish_cpu();
            return Step::Done;
        }
        if progress > 0 {
            Step::Progress(progress)
        } else {
            Step::Idle
        }
    }
}

impl<D: Device> Drop for DeviceStage<D> {
    fn drop(&mut self) {
        // Framework abort contract: the device may still be using buffers it was given. Nothing
        // it holds may go back to a pool before quiesce() returns.
        let t = Instant::now();
        if let Some(a) = self.abort_at {
            self.rep.abort_to_quiesce_ns = ns(t - a);
        }
        self.dev.quiesce();
        self.rep.quiesce_ns = ns(t.elapsed());
        *self.report.lock() = self.rep.clone();
    }
}

/// `--mode cpu`: the same transform as a fused CPU stage on the pipe (the baseline).
struct CpuStage {
    input: EdgeRx<SharedBlock<Buf>>,
    output: EdgeTx<SharedBlock<Buf>>,
    pool: BlockPool,
    credit: Option<WritableBlock<Buf>>,
    stash: Option<SharedBlock<Buf>>,
    words: usize,
    k: u64,
    input_done: bool,
    cpu0: Option<u64>,
    rep: StageReport,
    report: Arc<Mutex<StageReport>>,
}

impl RunPipe for CpuStage {
    fn step(&mut self, cx: &mut Context<'_>, budget: usize) -> Step {
        if self.cpu0.is_none() {
            self.cpu0 = Some(thread_cpu_ns());
        }
        let t0 = Instant::now();
        let mut progress = 0usize;
        let (mut pushed, mut popped) = (false, false);
        while progress < budget {
            if let Some(b) = self.stash.take() {
                match self.output.poll_push(b, cx) {
                    Ok(()) => {
                        progress += 1;
                        pushed = true;
                        self.rep.forwarded += 1;
                    }
                    Err(PushErr::Full(b)) => {
                        self.stash = Some(b);
                        break;
                    }
                    Err(PushErr::Closed(_)) => self.rep.forwarded += 1,
                }
            }
            if self.input_done {
                break;
            }
            if self.credit.is_none() {
                match self.pool.poll_alloc(cx) {
                    Poll::Ready(b) => self.credit = Some(b),
                    Poll::Pending => break,
                }
            }
            match self.input.poll_pop(cx) {
                Ok(inp) => {
                    let mut out = self.credit.take().expect("credit reserved above");
                    if xform(inp.as_words(), out.as_words_mut()) != expect_in(self.k, self.words) {
                        violation(format_args!("cpu stage: input block {} corrupted", self.k));
                    }
                    drop(inp);
                    self.k += 1;
                    progress += 1;
                    popped = true;
                    self.rep.submitted += 1;
                    self.stash = Some(out.freeze());
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => self.input_done = true,
            }
        }
        if pushed {
            self.output.notify();
        }
        if popped {
            self.input.notify();
        }
        if progress > 0 {
            self.rep.busy_ns += ns(t0.elapsed());
            self.rep.busy_steps += 1;
        }
        if self.input_done && self.stash.is_none() {
            if let Some(c) = self.cpu0 {
                self.rep.drv_cpu_ns = thread_cpu_ns().saturating_sub(c);
            }
            return Step::Done;
        }
        if progress > 0 {
            Step::Progress(progress)
        } else {
            Step::Idle
        }
    }
}

impl Drop for CpuStage {
    fn drop(&mut self) {
        *self.report.lock() = self.rep.clone();
    }
}

// ============================== Simulated card: registers and engine (hardware, not glue) ==============================

/// The card's registers: doorbell (job tail written by the host), completion index (written by
/// the card), an interrupt line, and control bits. Engine statistics ride along.
struct HwShared {
    doorbell: CachePadded<AtomicU64>,
    completed: CachePadded<AtomicU64>,
    irq: CachePadded<Waiter>,
    abort: AtomicBool,
    exit: AtomicBool,
    jobs: AtomicU64,
    cancelled: AtomicU64,
    late_ns: AtomicU64,
    pass_ns: AtomicU64,
    pass_bytes: AtomicU64,
    /// Sum and count of doorbell(k + W) - completion(k): the host's round trip when the window
    /// is the limit (a freed descriptor slot is reused by the job W later).
    turn_ns: AtomicU64,
    turn_n: AtomicU64,
    cpu_ns: AtomicU64,
}

impl HwShared {
    fn new() -> Self {
        Self {
            doorbell: CachePadded::new(AtomicU64::new(0)),
            completed: CachePadded::new(AtomicU64::new(0)),
            irq: CachePadded::new(Waiter::new()),
            abort: AtomicBool::new(false),
            exit: AtomicBool::new(false),
            jobs: AtomicU64::new(0),
            cancelled: AtomicU64::new(0),
            late_ns: AtomicU64::new(0),
            pass_ns: AtomicU64::new(0),
            pass_bytes: AtomicU64::new(0),
            turn_ns: AtomicU64::new(0),
            turn_n: AtomicU64::new(0),
            cpu_ns: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct SimCfg {
    window: usize,
    j: usize,
    latency: Duration,
    gbps: f64,
    inject: Inject,
}

/// Spins until `t`. With `cancellable`, gives up (false) once abort or exit is raised.
fn spin_until(hw: &HwShared, t: Instant, cancellable: bool) -> bool {
    while Instant::now() < t {
        if cancellable && (hw.abort.load(Ordering::Relaxed) || hw.exit.load(Ordering::Relaxed)) {
            return false;
        }
        std::hint::spin_loop();
    }
    true
}

fn check_tags(b: &BlockDesc, when: &str) {
    if !tags_on() {
        return;
    }
    for (tag, what) in [(b.src_tag, "input"), (b.dst_tag, "output")] {
        // SAFETY: tags live in the PoolShared, which outlives the engine (the host keeps the pool
        // handles until after the device is dropped).
        let o = unsafe { (*tag).load(Ordering::Acquire) };
        if o != DEVICE {
            violation(format_args!(
                "device: {what} buffer owned by {} at job {when}",
                owner_name(o)
            ));
        }
    }
}

/// One job. Returns false if it was cancelled before the card touched its buffers.
fn run_job(
    hw: &HwShared,
    slot: &JobSlot,
    cfg: &SimCfg,
    prev_end: &mut Option<Instant>,
    ns_per_byte: &mut f64,
) -> bool {
    let bytes = slot.bytes.max(1);
    let service = if cfg.gbps > 0.0 {
        Duration::from_nanos((bytes as f64 / cfg.gbps) as u64)
    } else {
        Duration::ZERO
    };
    let after_prev = prev_end.map_or(slot.doorbell + service, |p| p + service);
    let due = (slot.doorbell + cfg.latency).max(after_prev);
    // Start the data pass so it ends at `due`; the ownership checks then cover almost the whole
    // time the card owns the buffers.
    let est = Duration::from_nanos((bytes as f64 * *ns_per_byte * 1.25) as u64);
    let start_at = due.checked_sub(est).unwrap_or(due);
    if !spin_until(hw, start_at, true) {
        return false;
    }
    let t = Instant::now();
    for b in &slot.blocks {
        check_tags(b, "start");
    }
    for b in &slot.blocks {
        // SAFETY: the host gave these buffers to the card (tags checked above) and keeps them
        // alive and untouched until it sees this job's completion. (The --inject modes break
        // that on purpose.)
        let (src, dst) = unsafe {
            (
                std::slice::from_raw_parts(b.src as *const u64, b.words),
                std::slice::from_raw_parts_mut(b.dst as *mut u64, b.words),
            )
        };
        if xform(src, dst) != b.expect {
            violation(format_args!(
                "device: input changed while the device owned it (checksum)"
            ));
        }
    }
    for b in &slot.blocks {
        check_tags(b, "end");
    }
    let pass = t.elapsed();
    *ns_per_byte = 0.8 * *ns_per_byte + 0.2 * (ns(pass) as f64 / bytes as f64);
    hw.pass_ns.fetch_add(ns(pass), Ordering::Relaxed);
    hw.pass_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    *prev_end = Some(due.max(t + pass));
    spin_until(hw, due, true);
    hw.late_ns.fetch_add(
        ns(Instant::now().saturating_duration_since(due)),
        Ordering::Relaxed,
    );
    hw.jobs.fetch_add(1, Ordering::Relaxed);
    true
}

fn engine_main(hw: Arc<HwShared>, desc: Arc<DescRing>, cfg: SimCfg) {
    let w = cfg.window as u64;
    let mut next = 0u64;
    let mut prev_end: Option<Instant> = None;
    let mut ns_per_byte = 0.05f64;
    let mut idle = Instant::now();
    let mut cpu_first: Option<u64> = None;
    let mut done_at: Vec<Option<Instant>> = vec![None; cfg.window];
    loop {
        if hw.exit.load(Ordering::Acquire) {
            break;
        }
        if next >= hw.doorbell.load(Ordering::Acquire) {
            if idle.elapsed() > Duration::from_millis(2) {
                thread::sleep(Duration::from_micros(20));
            } else {
                std::hint::spin_loop();
            }
            continue;
        }
        cpu_first.get_or_insert_with(thread_cpu_ns);
        // SAFETY: the host wrote this slot before ringing the doorbell (Release/Acquire) and does
        // not reuse it before `completed` passes this job.
        let idx = (next % w) as usize;
        let slot = unsafe { &*desc.slots[idx].get() };
        if let Some(d) = done_at[idx] {
            hw.turn_ns.fetch_add(
                ns(slot.doorbell.saturating_duration_since(d)),
                Ordering::Relaxed,
            );
            hw.turn_n.fetch_add(1, Ordering::Relaxed);
        }
        let ran = !hw.abort.load(Ordering::Acquire)
            && run_job(&hw, slot, &cfg, &mut prev_end, &mut ns_per_byte);
        if !ran {
            hw.cancelled.fetch_add(1, Ordering::Relaxed);
        }
        next += 1;
        idle = Instant::now();
        done_at[idx] = Some(idle);
        hw.completed.store(next, Ordering::Release);
        hw.irq.notify();
    }
    if let Some(c) = cpu_first {
        hw.cpu_ns
            .store(thread_cpu_ns().saturating_sub(c), Ordering::Relaxed);
    }
}

#[derive(Default, Clone, Debug)]
struct DevStats {
    jobs: u64,
    blocks: u64,
    doorbells: u64,
    max_in_flight: u64,
    copy_ns: u64,
    bounces: u64,
    /// Jobs rung but not yet completed by the card when quiesce() began: on an abort, the
    /// buffers the card still owned at the moment the pipe was dropped.
    on_card_at_quiesce: u64,
}

// ===== H5 GLUE BEGIN =====
// Everything between the markers is what a device author writes for SimFpga: the DMA allocator,
// the descriptor format, and the Device impl. The engine above is the (simulated) hardware.

/// DMA memory for the simulated card: page-aligned host memory whose bus address is its virtual
/// address (an identity IOMMU).
struct SimDmaAlloc;
unsafe impl BlockAlloc for SimDmaAlloc {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        let ptr = page_alloc(bytes)?;
        Some(RawMem {
            ptr,
            dma_addr: Some(ptr.as_ptr() as u64),
        })
    }
    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        page_free(mem.ptr, bytes)
    }
    fn kind(&self) -> MemKind {
        MemKind::HostDma
    }
}

/// One scatter-gather entry of a job descriptor.
struct BlockDesc {
    src: u64,
    dst: u64,
    words: usize,
    /// Input checksum recorded at submit; the card verifies it during its pass.
    expect: u64, // [test]
    src_tag: *const AtomicU8, // [test]
    dst_tag: *const AtomicU8, // [test]
}

struct JobSlot {
    blocks: Vec<BlockDesc>,
    bytes: usize,
    doorbell: Instant,
}

/// The descriptor ring shared with the card: W job slots.
struct DescRing {
    slots: Box<[UnsafeCell<JobSlot>]>,
}
// SAFETY: slot k is written by the host only while the card cannot read it (before the doorbell
// covers it, and after `completed` has passed the job that last used it).
unsafe impl Send for DescRing {}
unsafe impl Sync for DescRing {}

/// What the host keeps per job: the blocks themselves, so no buffer can return to a pool while
/// the card uses it.
struct HostJob {
    inputs: Vec<SharedBlock<Buf>>,
    outputs: Vec<WritableBlock<Buf>>,
}

impl HostJob {
    fn new(j: usize) -> Self {
        Self {
            inputs: Vec::with_capacity(j),
            outputs: Vec::with_capacity(j),
        }
    }
}

struct SimFpga {
    cfg: SimCfg,
    hw: Arc<HwShared>,
    desc: Arc<DescRing>,
    engine: Option<JoinHandle<()>>,
    d2h: BlockPool,
    /// byob off: inputs in host memory are copied into these DMA staging buffers.
    staging: Option<BlockPool>,
    out_credit: Option<WritableBlock<Buf>>,
    staging_credit: Option<WritableBlock<Buf>>,
    open: HostJob,
    open_len: usize,
    /// Closed jobs not yet retired, oldest first (ids retired..closed).
    jobs: VecDeque<HostJob>,
    spare: Vec<HostJob>,
    ready: VecDeque<SharedBlock<Buf>>,
    closed: u64,
    flushed: u64,
    retired: u64,
    seq: u64, // [test]
    /// Scaffolding: the input checksum of the k-th submitted block.
    expect: Box<dyn Fn(u64) -> u64 + Send>, // [test]
    stats: DevStats, // [test]
    stats_out: Arc<Mutex<DevStats>>, // [test]
    quiesced: bool,
}

impl SimFpga {
    fn new(
        cfg: SimCfg,
        d2h: BlockPool,
        staging: Option<BlockPool>,
        expect: Box<dyn Fn(u64) -> u64 + Send>, // [test]
        stats_out: Arc<Mutex<DevStats>>,        // [test]
    ) -> Self {
        assert_eq!(
            d2h.kind(),
            MemKind::HostDma,
            "the card writes only DMA memory"
        );
        let hw = Arc::new(HwShared::new());
        let desc = Arc::new(DescRing {
            slots: (0..cfg.window)
                .map(|_| {
                    UnsafeCell::new(JobSlot {
                        blocks: Vec::with_capacity(cfg.j),
                        bytes: 0,
                        doorbell: Instant::now(),
                    })
                })
                .collect(),
        });
        let (h, d) = (Arc::clone(&hw), Arc::clone(&desc));
        let engine = thread::Builder::new()
            .name("e6-simfpga".into())
            .spawn(move || engine_main(h, d, cfg))
            .expect("spawn engine");
        Self {
            cfg,
            hw,
            desc,
            engine: Some(engine),
            d2h,
            staging,
            out_credit: None,
            staging_credit: None,
            open: HostJob::new(cfg.j),
            open_len: 0,
            jobs: VecDeque::new(),
            spare: Vec::new(),
            ready: VecDeque::new(),
            closed: 0,
            flushed: 0,
            retired: 0,
            seq: 0,                     // [test]
            expect,                     // [test]
            stats: DevStats::default(), // [test]
            stats_out,                  // [test]
            quiesced: false,
        }
    }

    fn slot(&self, id: u64) -> *mut JobSlot {
        self.desc.slots[(id % self.cfg.window as u64) as usize].get()
    }

    fn slots_busy(&self) -> u64 {
        self.closed - self.hw.completed.load(Ordering::Acquire)
    }

    fn close_job(&mut self) {
        let fresh = self.spare.pop().unwrap_or_else(|| HostJob::new(self.cfg.j));
        self.jobs
            .push_back(std::mem::replace(&mut self.open, fresh));
        self.closed += 1;
        self.open_len = 0;
        self.stats.jobs += 1; // [test]
    }

    /// Takes back every job the card has completed; outputs queue up for poll_complete.
    fn retire(&mut self) -> bool {
        let done = self.hw.completed.load(Ordering::Acquire);
        while self.retired < done {
            let mut job = self.jobs.pop_front().expect("completion of an unknown job");
            for b in job.inputs.drain(..) {
                b.from_device(); // [test] dropping it returns the buffer to its pool
            }
            for b in job.outputs.drain(..) {
                b.from_device(); // [test]
                self.ready.push_back(b.freeze());
            }
            self.spare.push(job);
            self.retired += 1;
        }
        !self.ready.is_empty()
    }
}

impl Device for SimFpga {
    type In = Buf;
    type Out = Buf;

    fn window(&self) -> usize {
        self.cfg.window
    }

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Reason>> {
        if self.quiesced {
            return Poll::Ready(Err("device quiesced".into()));
        }
        // A descriptor slot: the open job has room, or a new job fits in the window.
        let w = self.cfg.window as u64;
        if self.open_len == 0 && self.slots_busy() >= w {
            if is_noop(cx) {
                return Poll::Pending;
            }
            self.hw.irq.arm(cx.waker());
            if self.slots_busy() >= w {
                return Poll::Pending;
            }
        }
        // An output credit, and a staging buffer when inputs arrive in host memory.
        if self.out_credit.is_none() {
            match self.d2h.poll_alloc(cx) {
                Poll::Ready(b) => self.out_credit = Some(b),
                Poll::Pending => return Poll::Pending,
            }
        }
        if self.staging.is_some() && self.staging_credit.is_none() {
            match self.staging.as_ref().unwrap().poll_alloc(cx) {
                Poll::Ready(b) => self.staging_credit = Some(b),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }

    fn submit(&mut self, input: SharedBlock<Buf>) -> Result<(), Reason> {
        let out = self.out_credit.take().ok_or("submit without poll_ready")?;
        let input = if input.dma_addr().is_some() {
            input
        } else {
            // Bounce: the card reads only DMA memory. The host buffer goes back to its pool
            // when the original `input` drops at the end of submit.
            let mut stage = self.staging_credit.take().ok_or("no staging buffer")?;
            let t = Instant::now(); // [test]
            stage.as_words_mut().copy_from_slice(input.as_words());
            self.stats.copy_ns += ns(t.elapsed()); // [test]
            self.stats.bounces += 1; // [test]
            stage.freeze()
        };
        input.to_device(); // [test]
        out.to_device(); // [test]

        // SAFETY: the open job's slot is free: poll_ready admitted the job only when fewer than
        // W jobs were busy, and the card reads it only after the doorbell covers it.
        let slot = unsafe { &mut *self.slot(self.closed) };
        if self.open_len == 0 {
            slot.blocks.clear();
            slot.bytes = 0;
        }
        slot.blocks.push(BlockDesc {
            src: input.dma_addr().ok_or("input not in DMA memory")?,
            dst: out.dma_addr().ok_or("output not in DMA memory")?,
            words: out.as_words().len(),
            expect: (self.expect)(self.seq), // [test]
            src_tag: input.owner(),          // [test]
            dst_tag: out.owner(),            // [test]
        });
        slot.bytes += out.len;
        self.seq += 1; // [test]
        self.open_len += 1;
        self.stats.blocks += 1; // [test]
        if self.cfg.inject != Inject::EarlyRelease {
            // [test]
            self.open.inputs.push(input);
        } // [test] else the injected bug: the input's buffer returns to its pool right here
        self.open.outputs.push(out);
        if self.open_len == self.cfg.j {
            self.close_job();
            if self.staging.is_some() {
                self.flush(); // a bounce copy costs far more than a doorbell: ring each job now
            }
        }
        Ok(())
    }

    fn flush(&mut self) {
        if self.open_len > 0 {
            self.close_job();
        }
        if self.closed == self.flushed {
            return;
        }
        let now = Instant::now();
        for id in self.flushed..self.closed {
            // SAFETY: as in submit; these slots are not yet covered by the doorbell.
            unsafe { (*self.slot(id)).doorbell = now };
        }
        self.hw.doorbell.store(self.closed, Ordering::Release);
        self.flushed = self.closed;
        self.stats.doorbells += 1; // [test]
        self.stats.max_in_flight = self.stats.max_in_flight.max(self.slots_busy());
        // [test]
    }

    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<Buf>, Reason>> {
        if let Some(b) = self.ready.pop_front() {
            return Poll::Ready(Ok(b));
        }
        if !self.retire() {
            if is_noop(cx) {
                return Poll::Pending;
            }
            self.hw.irq.arm(cx.waker());
            if !self.retire() {
                return Poll::Pending;
            }
        }
        Poll::Ready(Ok(self.ready.pop_front().expect("retire queued an output")))
    }

    fn quiesce(&mut self) {
        if self.quiesced {
            return;
        }
        self.quiesced = true;
        self.stats.on_card_at_quiesce = self.flushed - self.hw.completed.load(Ordering::Acquire); // [test]
        if self.cfg.inject != Inject::SkipQuiesce {
            // [test]
            // Stop the card at a job boundary and wait until it no longer touches any buffer.
            self.hw.abort.store(true, Ordering::SeqCst);
            let t = Instant::now();
            while self.hw.completed.load(Ordering::Acquire) < self.flushed {
                assert!(
                    t.elapsed() < Duration::from_secs(5),
                    "quiesce: card did not stop"
                );
                thread::yield_now();
            }
            for job in self.jobs.iter().chain(std::iter::once(&self.open)) {
                // [test]
                job.inputs.iter().for_each(|b| b.from_device()); // [test]
                job.outputs.iter().for_each(|b| b.from_device()); // [test]
            } // [test]
        } // [test] else the injected bug: buffers go back below while jobs may still be running
        self.jobs.clear();
        self.open = HostJob::new(self.cfg.j);
        self.open_len = 0;
        self.ready.clear();
        self.out_credit = None;
        self.staging_credit = None;
        *self.stats_out.lock() = self.stats.clone(); // [test]
    }
}

impl Drop for SimFpga {
    fn drop(&mut self) {
        self.quiesce();
        self.hw.exit.store(true, Ordering::Release);
        if let Some(h) = self.engine.take() {
            h.join().expect("card engine panicked");
        }
    }
}
// ===== H5 GLUE END =====

/// Non-blank, non-comment lines between the H5 markers in this file (rustfmt-formatted), and how
/// many of them are tagged `[test]`: checks and statistics a production driver would not have.
fn glue_lines() -> (usize, usize) {
    let (mut inside, mut all, mut test) = (false, 0, 0);
    for line in include_str!("e6_device_backend.rs").lines() {
        let t = line.trim();
        match t {
            "// ===== H5 GLUE BEGIN =====" => inside = true,
            "// ===== H5 GLUE END =====" => inside = false,
            _ if inside && !t.is_empty() && !t.starts_with("//") => {
                all += 1;
                test += t.contains("// [test]") as usize;
            }
            _ => {}
        }
    }
    (all, test)
}

// ============================== --mode device | cpu ==============================

/// Variant suffix for the debug aids, so rows that differ only in them get distinct names:
/// `-notags` (owner tags off) and `-poisonoff` / `-poisonfull` (poison not the default edge).
/// `-notags-poisonoff` is the production-equivalent configuration.
fn debug_suffix(a: &Args) -> String {
    let mut s = String::new();
    if a.owner_tags == OnOff::Off {
        s.push_str("-notags");
    }
    match a.poison {
        Poison::Edge => {}
        Poison::Off => s.push_str("-poisonoff"),
        Poison::Full => s.push_str("-poisonfull"),
    }
    s
}

struct SinkResult {
    count: u64,
    bad: u64,
    t_end: Option<Instant>,
}

fn run_stream_mode(a: &Args, load1: f64) -> i32 {
    let words = (a.blocksize / 8).max(1);
    let bytes = words * 8;
    let n = a.numblocks as u64;
    let spin = Duration::from_micros(a.spin_us);
    let device = a.mode == Mode::Device;
    let byob = a.byob == OnOff::On;
    let (fl, po) = (a.freelist, a.poison);
    let mut abort_after = a.abort_after as u64;
    if device && a.inject == Inject::SkipQuiesce && abort_after == 0 {
        abort_after = (n / 2).max(1);
    }
    if device
        && (a.d2h_bufs < a.window * a.blocks_per_job || a.h2d_bufs < a.window * a.blocks_per_job)
    {
        eprintln!(
            "e6: warning: pools ({} h2d, {} d2h) smaller than window x J = {}: pools, not the window, \
             bound the work in flight",
            a.h2d_bufs,
            a.d2h_bufs,
            a.window * a.blocks_per_job
        );
    }

    // Pools (setup, untimed). byob on: the source writes into the card's DMA pool.
    let src_pool = if device && byob {
        BlockPool::with_alloc("h2d", a.h2d_bufs, bytes, SimDmaAlloc, fl, po)
    } else {
        BlockPool::new("host-in", a.h2d_bufs, bytes, fl, po)
    };
    let staging = (device && !byob)
        .then(|| BlockPool::with_alloc("h2d-staging", a.h2d_bufs, bytes, SimDmaAlloc, fl, po));
    let out_pool = if device {
        BlockPool::with_alloc("d2h", a.d2h_bufs, bytes, SimDmaAlloc, fl, po)
    } else {
        BlockPool::new("host-out", a.d2h_bufs, bytes, fl, po)
    };
    let (tx_a, rx_a) = edge::<SharedBlock<Buf>>(EDGE_CAP);
    let (tx_b, rx_b) = edge::<SharedBlock<Buf>>(EDGE_CAP);
    let start = Arc::new(AtomicBool::new(false));
    let report = Arc::new(Mutex::new(StageReport::default()));
    let dev_stats = Arc::new(Mutex::new(DevStats::default()));

    let sink = {
        let start = Arc::clone(&start);
        thread::Builder::new()
            .name("e6-sink".into())
            .spawn(move || {
                while !start.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                let mut r = SinkResult {
                    count: 0,
                    bad: 0,
                    t_end: None,
                };
                while let Some(b) = rx_b.pop_blocking(spin) {
                    let w = b.as_words();
                    if w.len() != words || bench::sum(w) != expect_out(r.count, words) {
                        if r.bad < 3 {
                            eprintln!("e6: sink: output block {} is wrong", r.count);
                        }
                        r.bad += 1;
                    }
                    r.count += 1;
                    if r.count == n {
                        r.t_end = Some(Instant::now());
                    }
                }
                r
            })
            .expect("spawn sink")
    };

    let source = {
        let (pool, start) = (src_pool.clone(), Arc::clone(&start));
        let host_write = a.inject == Inject::HostWrite;
        thread::Builder::new()
            .name("e6-source".into())
            .spawn(move || {
                while !start.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                let mut produced = 0u64;
                let mut prev = 0usize;
                for k in 0..n {
                    let mut w = pool.alloc_blocking(spin);
                    let words = w.as_words_mut();
                    fill(words, seed(k));
                    let ptr = words.as_mut_ptr() as usize;
                    if tx_a.push_blocking(w.freeze(), spin).is_err() {
                        break; // the pipe was dropped (abort)
                    }
                    produced += 1;
                    if host_write && k % 8 == 7 && prev != 0 {
                        // Injected bug: write into a block already handed downstream.
                        // SAFETY: none; this is the bug the checkers must catch.
                        unsafe { std::ptr::write_volatile(prev as *mut u64, 0xBAD) };
                    }
                    prev = ptr;
                }
                drop(tx_a);
                produced
            })
            .expect("spawn source")
    };

    let mut hw: Option<Arc<HwShared>> = None;
    let driver = if device {
        let cfg = SimCfg {
            window: a.window,
            j: a.blocks_per_job,
            latency: Duration::from_nanos((a.latency_us * 1e3) as u64),
            gbps: a.dev_gbps,
            inject: a.inject,
        };
        let dev = SimFpga::new(
            cfg,
            out_pool.clone(),
            staging.clone(),
            Box::new(move |k| expect_in(k, words)),
            Arc::clone(&dev_stats),
        );
        hw = Some(Arc::clone(&dev.hw));
        let stage = DeviceStage::new(dev, rx_a, tx_b, abort_after, Arc::clone(&report));
        spawn_driver(stage, a.driver, spin)
    } else {
        let stage = CpuStage {
            input: rx_a,
            output: tx_b,
            pool: out_pool.clone(),
            credit: None,
            stash: None,
            words,
            k: 0,
            input_done: false,
            cpu0: None,
            rep: StageReport::default(),
            report: Arc::clone(&report),
        };
        spawn_driver(stage, a.driver, spin)
    };

    thread::sleep(Duration::from_millis(5)); // let every thread reach its wait (untimed)
    let cpu0 = cpu_secs();
    let t0 = Instant::now();
    start.store(true, Ordering::Release);
    let sr = sink.join().expect("sink panicked");
    let produced = source.join().expect("source panicked");
    driver.join().expect("driver panicked");
    let wall = t0.elapsed();
    let cpu = (cpu_secs() - cpu0) / wall.as_secs_f64();

    // Every Buf is gone now: each pool must have every buffer back.
    let pools: Vec<&BlockPool> = [&src_pool, &out_pool]
        .into_iter()
        .chain(staging.iter())
        .collect();
    let leaks: usize = pools.iter().map(|p| p.capacity() - p.available()).sum();
    let rep = report.lock().clone();
    let ds = dev_stats.lock().clone();
    let violations = VIOLATIONS.load(Ordering::Relaxed);
    let l =
        |f: fn(&HwShared) -> &AtomicU64| hw.as_ref().map_or(0, |h| f(h).load(Ordering::Relaxed));
    let (eng_jobs, cancelled, late_ns) = (l(|h| &h.jobs), l(|h| &h.cancelled), l(|h| &h.late_ns));
    let (pass_ns, pass_bytes, eng_cpu_ns) =
        (l(|h| &h.pass_ns), l(|h| &h.pass_bytes), l(|h| &h.cpu_ns));
    let (turn_ns, turn_n) = (l(|h| &h.turn_ns), l(|h| &h.turn_n));
    let driver_s = match a.driver {
        Driver::Thread => "thread",
        Driver::Tokio => "tokio",
    };
    let byob_s = if byob { "on" } else { "off" };
    let notags = debug_suffix(a);
    let params = format!(
        "J={} W={} L_us={} G={} bs={} numblocks={n} spin_us={} h2d_bufs={} d2h_bufs={} freelist={:?} \
         poison={:?} owner_tags={:?}",
        a.blocks_per_job, a.window, a.latency_us, a.dev_gbps, bytes, a.spin_us, a.h2d_bufs,
        a.d2h_bufs, fl, po, a.owner_tags
    )
    .to_lowercase();

    if a.inject != Inject::NoBug {
        let detected = violations + sr.bad > 0;
        println!(
            "exp=e6 variant=selftest-{}{notags} mode=device metric={} selftest={} violations={violations} \
             bad={} delivered={} {params} load1={load1:.2}",
            a.inject.to_possible_value().expect("named").get_name(),
            detected as u8,
            if detected { "pass" } else { "FAIL" },
            sr.bad,
            sr.count
        );
        return if detected { 0 } else { 1 };
    }

    if rep.aborted {
        // The card must still have owned buffers when the pipe was dropped (otherwise quiesce had
        // nothing to do and the gate would pass vacuously), and it must have run or cancelled
        // every job it was given.
        let abort_ok = rep.abort_inflight > 0
            && ds.on_card_at_quiesce > 0
            && eng_jobs + cancelled == ds.jobs
            && violations == 0
            && sr.bad == 0
            && leaks == 0
            && sr.count == rep.forwarded
            && sr.count < n;
        println!(
            "exp=e6 variant=abort-{driver_s}-byob-{byob_s}{notags} mode=device metric={} abort_ok={} \
             violations={violations} bad={} leaks={leaks} abort_after={abort_after} \
             abort_inflight_blocks={} on_card_jobs={} abort_to_quiesce_us={:.1} quiesce_us={:.1} \
             submitted={} delivered={} \
             produced={produced} jobs={} eng_jobs={eng_jobs} cancelled_jobs={cancelled} {params} \
             load1={load1:.2}",
            abort_ok as u8,
            abort_ok as u8,
            sr.bad,
            rep.abort_inflight,
            ds.on_card_at_quiesce,
            rep.abort_to_quiesce_ns as f64 / 1e3,
            rep.quiesce_ns as f64 / 1e3,
            rep.submitted,
            sr.count,
            ds.jobs
        );
        return if abort_ok { 0 } else { 1 };
    }

    let mut ok = true;
    let mut fail = |cond: bool, what: String| {
        if !cond {
            eprintln!("e6: FAILED: {what}");
            ok = false;
        }
    };
    fail(
        sr.count == n,
        format!("sink got {} of {n} blocks", sr.count),
    );
    fail(sr.bad == 0, format!("{} wrong output blocks", sr.bad));
    fail(
        violations == 0,
        format!("{violations} ownership violations"),
    );
    fail(
        leaks == 0,
        format!("{leaks} buffers never returned to their pool"),
    );
    fail(produced == n, format!("source produced {produced} of {n}"));
    if device {
        fail(
            ds.max_in_flight <= a.window as u64,
            format!("{} jobs in flight > window {}", ds.max_in_flight, a.window),
        );
        fail(
            eng_jobs == ds.jobs,
            format!("card ran {eng_jobs} of {} jobs", ds.jobs),
        );
    }
    let elapsed = sr.t_end.map_or(wall, |t| t - t0);
    let jobs = if device { ds.jobs.max(1) } else { n.max(1) } as f64;
    let host_us = rep.busy_ns as f64 / jobs / 1e3;
    let drv_cpu_us = rep.drv_cpu_ns as f64 / jobs / 1e3;
    let measured = (n as f64 * bytes as f64) / elapsed.as_secs_f64() / 1e9;

    if !device {
        let tag = format!(
            "exp=e6 variant=cpu-{driver_s}{notags} mode=cpu driver={driver_s} host_us_per_job={host_us:.3} \
             drv_cpu_us_per_job={drv_cpu_us:.3} src_stalls={} d2h_stalls={} cpu={cpu:.2} \
             violations={violations} bad={} {params} load1={load1:.2}",
            src_pool.stalls(),
            out_pool.stalls(),
            sr.bad
        );
        bench::report(1, bytes, a.window, n as usize, elapsed, None, &tag);
        return if ok { 0 } else { 1 };
    }

    // Prediction (H1): min(device bandwidth, Little's law, host limit). The device bandwidth is
    // --dev-gbps, capped by the simulator's own pass speed (the whole device term when G = 0).
    let bpj = ds.blocks as f64 / jobs;
    let eng_gbps = if pass_ns > 0 {
        pass_bytes as f64 / pass_ns as f64
    } else {
        f64::INFINITY
    };
    let g = if a.dev_gbps > 0.0 {
        a.dev_gbps
    } else {
        f64::INFINITY
    };
    let window_bytes = (a.window * a.blocks_per_job * bytes) as f64;
    let little = if a.latency_us > 0.0 {
        window_bytes / (a.latency_us * 1e3)
    } else {
        f64::INFINITY
    };
    let dev_pred = g.min(eng_gbps).min(little);
    let host_limit = if host_us > 0.0 {
        bpj * bytes as f64 / (host_us * 1e3)
    } else {
        f64::INFINITY
    };
    let predicted = dev_pred.min(host_limit);
    // Little's law with the measured host round trip added to the latency (diagnostic for H1).
    let turn_us = turn_ns as f64 / turn_n.max(1) as f64 / 1e3;
    let little_rt = (a.window as f64 * bpj * bytes as f64) / ((a.latency_us + turn_us) * 1e3);
    let eng_cpu = eng_cpu_ns as f64 / 1e9 / wall.as_secs_f64();
    let h2d_stalls = staging.as_ref().unwrap_or(&src_pool).stalls();
    let (glue, glue_test) = glue_lines();
    let tag = format!(
        "exp=e6 variant=device-{driver_s}-byob-{byob_s}{notags} mode=device driver={driver_s} byob={byob_s} \
         predicted={predicted:.2} dev_pred={dev_pred:.2} host_limit={host_limit:.2} ratio={:.3} \
         dev_ratio={:.3} \
         little_rt={little_rt:.2} turnaround_us={turn_us:.3} host_us_per_job={host_us:.3} \
         host_us_per_block={:.3} drv_cpu_us_per_job={drv_cpu_us:.3} copy_us_per_job={:.3} \
         avg_bpj={bpj:.2} max_in_flight={} h2d_stalls={h2d_stalls} d2h_stalls={} src_stalls={} \
         doorbells_per_job={:.2} eng_pass_gbps={:.1} eng_late_us={:.3} cpu={cpu:.2} host_cpu={:.2} \
         violations={violations} bad={} glue_lines={glue} glue_test_lines={glue_test} {params} \
         load1={load1:.2}",
        measured / predicted,
        measured / dev_pred,
        host_us / bpj.max(1.0),
        ds.copy_ns as f64 / jobs / 1e3,
        ds.max_in_flight,
        out_pool.stalls(),
        if byob { 0 } else { src_pool.stalls() },
        ds.doorbells as f64 / jobs,
        if pass_ns > 0 { eng_gbps } else { 0.0 },
        late_ns as f64 / eng_jobs.max(1) as f64 / 1e3,
        cpu - eng_cpu,
        sr.bad,
    );
    bench::report(
        1,
        bytes,
        a.window,
        n as usize,
        elapsed,
        Some(predicted),
        &tag,
    );
    if ok {
        0
    } else {
        1
    }
}

// ============================== --mode pool (H6) ==============================

trait Words: Send + Sync + 'static {
    fn words(&self) -> &[u64];
}
impl Words for Vec<u64> {
    fn words(&self) -> &[u64] {
        self
    }
}
impl Words for Buf {
    fn words(&self) -> &[u64] {
        self.as_words()
    }
}

struct Forward<P>(PhantomData<fn() -> P>);
impl<P: Words> Processor for Forward<P> {
    type In = P;
    type Out = P;
    fn process(&mut self, input: Input<'_, P>, out: &mut Emitter<'_, P>) {
        out.forward(input);
    }
}

/// A broadcast consumer: reads every byte and checks every block's checksum, in order.
struct Reader<P> {
    words: usize,
    blocks: u64,
    bad: u64,
    _p: PhantomData<fn() -> P>,
}
impl<P: Words> Processor for Reader<P> {
    type In = P;
    type Out = ();
    fn process(&mut self, input: Input<'_, P>, _out: &mut Emitter<'_, ()>) {
        let w = input.words();
        if w.len() != self.words || bench::sum(w) != expect_in(self.blocks, self.words) {
            self.bad += 1;
        }
        self.blocks += 1;
    }
}

/// Runs one broadcast; returns (elapsed, process cores, per-reader (blocks, bad)).
fn broadcast<P: Words>(
    a: &Args,
    words: usize,
    mut next: impl FnMut(u64) -> SharedBlock<P>,
) -> (Duration, f64, Vec<(u64, u64)>) {
    let options = BufferOptions {
        depth: a.depth,
        ..Default::default()
    };
    let source = DataStream::new(Forward::<P>(PhantomData));
    let buffers = ThreadedBuffer::broadcast(&source, a.consumers, options);
    let readers: Vec<_> = buffers
        .iter()
        .map(|b| {
            let r = DataStream::new(Reader::<P> {
                words,
                blocks: 0,
                bad: 0,
                _p: PhantomData,
            });
            b.connect(&r);
            r
        })
        .collect();
    let cpu0 = cpu_secs();
    let t0 = Instant::now();
    for k in 0..a.numblocks as u64 {
        source.push_shared(next(k));
    }
    source.finish();
    for b in &buffers {
        b.join();
    }
    let elapsed = t0.elapsed();
    let cpu = (cpu_secs() - cpu0) / elapsed.as_secs_f64();
    let res = readers
        .iter()
        .map(|r| {
            let p = r.processor();
            (p.blocks, p.bad)
        })
        .collect();
    (elapsed, cpu, res) // dropping `source` drops the ring and the blocks still in it
}

/// The `throughput_monitor --source alloc` allocation: one write pass, through `extend`.
fn alloc_block(words: usize, k: u64) -> Vec<u64> {
    let seed = seed(k);
    let mut v = Vec::with_capacity(words);
    v.extend((0..words as u64).map(|j| seed.wrapping_add(j)));
    v
}

fn run_pool_mode(a: &Args, load1: f64) -> i32 {
    let words = (a.blocksize / 8).max(1);
    let bytes = words * 8;
    let n = a.numblocks as u64;
    let spin = Duration::from_micros(a.spin_us);
    let ring_cap = a.depth.max(2).next_power_of_two();
    let pool_bufs = if a.pool_bufs == 0 {
        ring_cap + 64
    } else {
        a.pool_bufs
    };
    let mut extra = String::new();
    let mut leaks = 0usize;
    let (elapsed, cpu, res) = match a.source {
        Source::Alloc => broadcast(a, words, |k| SharedBlock::new(alloc_block(words, k))),
        Source::Recycle => {
            // throughput_monitor's recycle: reuse the oldest block once ours is the only handle.
            let mut pushed: VecDeque<SharedBlock<Vec<u64>>> = VecDeque::new();
            let mut allocations = 0usize;
            let r = broadcast(a, words, |k| {
                let block = match pushed.pop_front().map(SharedBlock::try_into_writable) {
                    Some(Ok(mut buffer)) => {
                        fill(&mut buffer, seed(k));
                        buffer.freeze()
                    }
                    Some(Err(busy)) => {
                        pushed.push_front(busy);
                        allocations += 1;
                        SharedBlock::new(alloc_block(words, k))
                    }
                    None => {
                        allocations += 1;
                        SharedBlock::new(alloc_block(words, k))
                    }
                };
                pushed.push_back(block.clone());
                block
            });
            extra = format!("allocations={allocations}");
            r
        }
        Source::Pool => {
            if pool_bufs <= ring_cap {
                eprintln!(
                    "e6: --pool-bufs {pool_bufs} must exceed the ring capacity {ring_cap}: v0.2's ring \
                     frees blocks only on the producer's thread, so a smaller pool can deadlock"
                );
                return 2;
            }
            let pool = BlockPool::new("cpu-pool", pool_bufs, bytes, a.freelist, a.poison);
            let r = broadcast(a, words, |k| {
                let mut w = pool.alloc_blocking(spin);
                fill(w.as_words_mut(), seed(k));
                w.freeze()
            });
            leaks = pool.capacity() - pool.available();
            extra = format!(
                "freelist={:?} pool_bufs={pool_bufs} stalls={}",
                a.freelist,
                pool.stalls()
            )
            .to_lowercase();
            r
        }
    };
    let violations = VIOLATIONS.load(Ordering::Relaxed);
    let mut ok = violations == 0 && leaks == 0;
    let mut bad_total = 0;
    for (i, &(blocks, bad)) in res.iter().enumerate() {
        if blocks != n || bad != 0 {
            eprintln!("e6: FAILED: consumer {i} saw {blocks} of {n} blocks, {bad} wrong");
            ok = false;
        }
        bad_total += bad;
    }
    if leaks != 0 {
        eprintln!("e6: FAILED: {leaks} buffers never returned to the pool");
    }
    // Owner tags and poison exist only in the Buf pool; the alloc and recycle sources have neither.
    let (variant, aids) = match a.source {
        Source::Alloc => ("alloc".to_string(), String::new()),
        Source::Recycle => ("recycle".to_string(), String::new()),
        Source::Pool => (
            format!("pool-{:?}{}", a.freelist, debug_suffix(a)),
            format!(" poison={:?} owner_tags={:?}", a.poison, a.owner_tags),
        ),
    };
    let oversub = if a.consumers + 1 > PHYSICAL_CORES {
        " oversub"
    } else {
        ""
    };
    let tag = format!(
        "exp=e6 variant={variant} mode=pool source={:?} {extra}{aids} numblocks={n} spin_us={} \
         cpu={cpu:.2} violations={violations} bad={bad_total} leaks={leaks}{oversub} load1={load1:.2}",
        a.source, a.spin_us
    )
    .to_lowercase();
    bench::report(a.consumers, bytes, a.depth, n as usize, elapsed, None, &tag);
    if ok {
        0
    } else {
        1
    }
}

fn main() {
    let a = Args::parse();
    assert!(a.blocksize >= 8, "--blocksize must be at least 8");
    assert!(a.window >= 1 && a.blocks_per_job >= 1 && a.numblocks >= 1 && a.consumers >= 1);
    if !is_noop(&Context::from_waker(Waker::noop())) {
        eprintln!("e6: warning: Waker::noop() not recognised; try_run will arm wakers needlessly");
    }
    OWNER_TAGS.store(a.owner_tags == OnOff::On, Ordering::Relaxed);
    let load1 = check_load(a.force);
    let code = match a.mode {
        Mode::Pool => run_pool_mode(&a, load1),
        Mode::Device | Mode::Cpu => run_stream_mode(&a, load1),
    };
    std::process::exit(code);
}
