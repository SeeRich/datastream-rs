//! # E5: Backpressure
//!
//! Plan: `docs/research/04-design-synthesis-and-experiment-plan.md` §3.5 (ground rules §3.0;
//! semantics §2.4; decisions D4, D7, D11).
//!
//! **Question.** Does the design bound memory and latency for every kind of producer and every
//! block size, and should the high-water mark (HWM) be in bytes or in blocks?
//!
//! ## Hypotheses
//! - **H1, the bound.** With a slow consumer, peak in-flight bytes stay within the bound computed
//!   from the configuration (queue bound + stash + the blocks in the producer's hands). With an
//!   amplification factor of k the stash holds at most k blocks. This holds for thread and tokio
//!   task producers, which run the same driver and edge code. It must hold in 100% of runs.
//! - **H2, blocks vs bytes, uniform sizes** (v0.2 public API as a proxy): `ThreadedBuffer` with
//!   depth = 4 MiB / block size (floor 64, cap 1024) matches depth 1024 within 3% at 4/16/64 KiB
//!   with 1 and 4 readers. Under a bursty reader, peak in-flight memory at 64 KiB drops from up to
//!   64 MiB to at most 4 MiB, and p99 latency drops in proportion.
//! - **H3, mixed sizes.** With 4 KiB and 64 KiB blocks alternating, a 1024-slot count limit lets
//!   peak memory reach at least 8x that of a 4 MiB byte limit.
//! - **H4, hysteresis.** Waking the producer at low water (50% free) instead of as soon as its
//!   block fits cuts producer wakeups per second by at least 10x, with at most 2% change in
//!   throughput, for thread and task producers.
//! - **H5, tee.** A slow `Lossy { capacity: 64 }` tap costs the main path at most 5% at 64 KiB
//!   and 10% at 4 KiB, with delivered + dropped = produced. A slow lockstep subscriber paces the
//!   producer (sanity check).
//! - **H6, pools.** With pool >= queue floor + stash + held blocks nothing deadlocks; with a
//!   smaller pool a watchdog reports starvation within 100 ms.
//!
//! ## Modes (`--mode`)
//! - `proxy` (H2): the v0.2 public API, copied from `throughput_monitor`: `DataStream<Forward>`
//!   -> `ThreadedBuffer::broadcast` -> readers that read every byte. Depth comes from `--hwm`
//!   (`blocks:N` -> N; `bytes:B` -> B / largest block, clamped to [--min-slots, --max-slots]).
//!   Peak memory = peak bytes of live `Payload`s (a global counter, decremented in `Drop`).
//! - `bound` (H1, H3), `hysteresis` (H4), `tap` (H5), `pool` (H6): a deliberately simple local
//!   edge, `parking_lot::Mutex<EdgeState>` with lockstep broadcast cursors, `try_push`,
//!   `poll_ready` (producer) and `poll_recv` (consumers). Every wait goes through a `Waker`: a
//!   thread waker for threads, the task's waker for the tokio producer, so one code path serves
//!   both. It tests semantics, not speed; E1 measures speed.
//!
//! ## The local edge and the driver (what H1 checks)
//! - A block counts as in flight from `try_push` until the slowest lockstep subscriber releases
//!   it *after processing* (§2.4). Admission: `Blocks(n)`: fewer than n blocks queued.
//!   `Bytes(b)`: fewer than `--max-slots` blocks and (fewer than `--min-slots` blocks, or
//!   bytes + len <= b). An empty queue admits anything, so oversized blocks never deadlock.
//! - Producer wake (H4): `--wake every` wakes the waiting producer as soon as it can make
//!   progress (its stashed block fits, or the queue has room again), at the granularity consumers
//!   release (every `--batch` blocks, modelling ring v3's cursor store every 16 items);
//!   `--wake low-water --low-water f` also requires the queue to be at most (1 - f) full. So the
//!   wakeup reduction is bounded by about f x slots / batch: 32x for 1024 slots, 2x for the 64
//!   slots of a 4 MiB queue of 64 KiB blocks (the matrix also runs `--batch 1`).
//! - Subscriber wake: once `--wake-batch` blocks are pending (capped at half a block-count HWM)
//!   or half a byte HWM's bytes are pending, when the producer is about to wait ("publish before
//!   waiting"), and on close.
//! - Driver (D4 + the `Source` contract of §4.1): an input is taken only when the stash is empty
//!   and the queue has room (desired_size > 0) and, in pool mode, the pool holds credits for the
//!   k outputs. The fused amplifier emits k blocks per input; an output that does not fit goes to
//!   the stash, and so does every later output of that input (FIFO). The driver never waits in
//!   the middle of an input.
//! - Bound checked after every local-edge run (`h1=ok|VIOLATED`, exit 3 if violated):
//!   `peak <= queue_bound + k*max_block (stash, incl. the block in hand) + [k>1]*max_block
//!   (the amplifier's input) + subscribers*held*max_block + [lossy]*tap_capacity*max_block`,
//!   plus `qpeak <= queue_bound` and `stash_peak <= k`. `peak` is the true peak of live payload
//!   bytes (every block the producer created and nobody has dropped yet), not the edge's own
//!   accounting, so it also catches blocks leaking out of the accounting.
//!
//! ## Flags
//! ```text
//! --mode proxy|bound|hysteresis|tap|pool   --producer thread|task   --hwm blocks:N|bytes:B (bytes:4MiB)
//! --sizes 4096|16384|65536|mixed|A,B,...   --consumers N (1)        --numblocks N (inputs)
//! --consumer-delay-us D   consumer 0 spins D us per block (the lockstep pace-setter)
//! --burst-ms M --burst-period-ms P (20)    consumer 0 runs P ms, then stalls M ms, repeatedly
//! --amplify K (1)   --wake low-water|every   --low-water 0.5   --batch 16   --wake-batch 64
//! --min-slots 64 --max-slots 1024          (byte HWM floor and cap, D7)
//! --tap none|lockstep|lossy --tap-capacity 64 --tap-delay-us 20
//! --pool P --held H --pool-wait publish|silent --watchdog-ms 50
//! --source alloc|recycle (proxy only)      --budget 64 (task producer: inputs per poll)
//! --driver correct|greedy (greedy = negative control that ignores the stash rule)
//! --fault none|corrupt|drop (self-test: flips a bit in / drops the middle block; must exit 101)
//! --force
//! ```
//!
//! ## Reading the output (exactly one result line per run)
//! - Throughput rows (`proxy` without delay or burst, `hysteresis`, `tap`) use `bench::report`:
//!   primary metric `unique=` GB/s, tag `exp=e5 variant=...` followed by `peak_mib`, `p99_us`,
//!   `pwakes_per_s`, `tap_delivered`/`tap_dropped`, ... For a tap row, unique= is the main path.
//! - Other rows: `exp=e5 variant=... metric=<primary> key=value ...`. The primary metric is
//!   `p99_us` for proxy rows with a slow or bursty reader, `peak_mib` for `bound`, and
//!   `detect_ms` (0 if not starved) for `pool`.
//! - `peak_mib`: true peak of live payload bytes. `bound_mib`: the H1 bound (for proxy: the ring
//!   capacity plus one block, informational only). `qpeak_mib`/`qpeak_blocks`: the edge's own
//!   accounting. `pstalls`: producer waits on the queue; `pwakes`: wakes delivered to the
//!   producer; `pool_waits`: producer waits on the pool; `cwakes`: subscriber wakeups.
//!   `p50_us`/`p99_us`/`pmax_us`/`mean_us`: creation-to-consumer-0 latency, from a timestamp in
//!   word 1 of every 64th block. `rule_plan`: the plan's pool rule (min_slots + amplify + held);
//!   `rule_wb`: the same with the wake batch instead of the floor. `tap_paced`: main-path rate
//!   over the tap's own rate (~1 when the tap paces the producer, >> 1 when it does not).
//! - Exit codes: 0 ok; 101 a correctness check failed (lost, duplicated, reordered or corrupt
//!   block, count mismatch, payload leak, pool buffer lost); 3 H1 violated; 4 H6 violated
//!   (starvation although the pool satisfies `rule_plan`); 5 hang (no progress for 3 s).
//!
//! ## Correctness checks (every mode)
//! Each block carries its sequence number in word 0, a timestamp or pattern in word 1, and
//! `seq + j` in word j. Every consumer reads every byte with `bench::sum` and checks order, size
//! and checksum (word 1 excluded) of every block; delivered counts must equal produced (lossy
//! tap: delivered + dropped = produced, delivered strictly increasing). At the end every payload
//! must have been dropped (live counter back to 0) and, in pool mode, every buffer must be back
//! in the pool exactly once.
//!
//! ## Deviations from the plan, with reasons
//! 1. `--seconds T` is replaced by `--numblocks N`: exact counts make the delivery checks exact,
//!    and the run script needs predictable run times (0.3-1 s each).
//! 2. "Bursty reader" was undefined. Here consumer 0 runs `--burst-period-ms`, then sleeps
//!    `--burst-ms`, repeatedly. `--consumer-delay-us` also applies to consumer 0 only: in a
//!    lockstep broadcast the slowest subscriber sets the pace, the others run at full speed.
//! 3. `--source` applies to `proxy` only (and `recycle` needs uniform sizes). The local-edge
//!    modes always allocate (or take pool buffers): a recycling source keeps finished buffers in
//!    its own deque, which is not in-flight memory and would make the H1 check meaningless.
//! 4. The plan's "HWM + one batch + the stash" is checked with a tighter, fully itemized bound
//!    (above). The "one batch" term is zero here: consumers drop their clones before releasing,
//!    and the edge drops popped blocks under its lock, so no block is alive outside the queue
//!    accounting except the itemized ones. A tighter bound is a stricter test of H1.
//! 5. The pool free list is a `Mutex<Vec>` plus a waiter slot instead of a crossbeam-channel:
//!    registering the waiter must be atomic with the emptiness check, or a returned buffer can
//!    be missed (a lost wakeup that would look like starvation). Pool speed is E6's job.
//! 6. H6's "queue floor" term. The plan's rule uses the floor (`--min-slots`); the mechanism
//!    that can actually starve here is a parked subscriber that waits for `--wake-batch`
//!    pending blocks while the producer waits on an empty pool without publishing
//!    (`--pool-wait silent`). `--pool-wait publish` follows §2.4 / proposal C §3.2(d) ("an empty
//!    pool is treated like a full queue": wake subscribers before waiting). Both are measured,
//!    and the line reports `rule_plan` (min_slots + k + held) and `rule_wb` (wake_batch + k +
//!    held), so varying `--wake-batch` against `--min-slots` shows which term really matters.
//! 7. The watchdog declares starvation when the producer is waiting on the empty pool and no
//!    consumer has made progress for `--watchdog-ms`; it then aborts the run cleanly (close,
//!    drain, verify the delivered prefix), so a starving run still prints exactly one line.
//!    `detect_ms` is measured from the last observed progress (5 ms polling).
//! 8. The latency timestamp is written only into the blocks that are sampled (every 64th),
//!    which gives the same samples without an `Instant::now()` per block on the producer.
//! 9. The task producer runs on a current-thread tokio runtime as one spawned task that yields
//!    every `--budget` inputs; consumers are always threads (H1 and H4 concern producers).
//! 10. `proxy` rows report no ceiling (`eff=n/a`): `throughput_monitor`'s producer-alone
//!     ceiling would add ~0.3 s per run and is not decision-relevant here.
//! 11. The lossy tap is the same mutex edge with a block-count HWM, so its cost on the producer
//!     is an upper bound for ring v3's SPSC `try_push`. The main path is the mutex edge too, so
//!     its per-block cost is also higher than ring v3's: read H5's percentages as indicative.
//! 12. Subscriber wake cap in bytes (not in the plan): §4.3's defaults (wake_batch 64, min_slots
//!     64) make a 4 MiB queue of 64 KiB blocks wake its subscribers only when completely full,
//!     which serialized producer and consumers in smoke runs. v0.2 caps its wake batch at half
//!     the capacity (`Ring::wake_batch`); the byte equivalent is half the byte HWM, computed from
//!     a cumulative byte count kept with each queued block (ring v3's "cumulative byte count").
//! 13. The driver reads only while desired_size > 0 and the stash is empty (proposal C §3.2(b),
//!     §4.1's `Source` contract), not only "while the stash is empty" (D4). Both bound the stash
//!     by k; the gate also keeps the producer from creating a block it cannot queue. Use
//!     `--amplify` values that do not divide the slot count (the matrix uses 5): with k = 4 and
//!     1024 slots every input fits exactly and the stash is never exercised.
//! 14. Extra flags beyond the plan: `--numblocks`, `--burst-period-ms`, `--batch`,
//!     `--wake-batch`, `--min-slots`, `--max-slots`, `--pool-wait`, `--budget`,
//!     `--watchdog-ms`, `--driver` (a negative control: it keeps reading while the stash is
//!     non-empty, so H1 must report VIOLATED, which shows the check is not vacuous) and
//!     `--fault` (shows the delivery checks are live: a corrupted or dropped block fails the run).

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), report

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use parking_lot::Mutex;

use datastream_rs::{
    BufferOptions, DataStream, Emitter, Input, Processor, SharedBlock, ThreadedBuffer, Upstream,
    WaitStrategy,
};

/// Every 64th block carries a timestamp in word 1 and is sampled for latency.
const SAMPLE_EVERY: u64 = 64;
/// No progress for this long in any mode is a hang (exit 5).
const HANG_MS: u64 = 3000;
const MIB: f64 = (1 << 20) as f64;

// ===================================== CLI =====================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    Proxy,
    Bound,
    Hysteresis,
    Tap,
    Pool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ProducerKind {
    Thread,
    Task,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum WakeArg {
    LowWater,
    Every,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum TapKind {
    None,
    Lockstep,
    Lossy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SourceKind {
    Alloc,
    Recycle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PoolWait {
    /// Wake parked subscribers before waiting on an empty pool (§2.4: like a full queue)
    Publish,
    /// Wait on the pool without waking anyone
    Silent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum DriverKind {
    Correct,
    /// Negative control: keeps taking input while the stash is non-empty
    Greedy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Fault {
    None,
    /// Flip one bit in the middle block (the checksum check must fail)
    Corrupt,
    /// Never deliver the middle block (the order / count checks must fail)
    Drop,
}

#[derive(Clone, Copy, Debug)]
enum Hwm {
    Blocks(usize),
    Bytes(usize),
}

impl Hwm {
    fn short(&self) -> String {
        match *self {
            Hwm::Blocks(n) => format!("blk{n}"),
            Hwm::Bytes(b) if b >= 1 << 20 && b % (1 << 20) == 0 => format!("{}MiB", b >> 20),
            Hwm::Bytes(b) if b >= 1 << 10 && b % (1 << 10) == 0 => format!("{}KiB", b >> 10),
            Hwm::Bytes(b) => format!("{b}B"),
        }
    }
}

impl fmt::Display for Hwm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Hwm::Blocks(n) => write!(f, "blocks:{n}"),
            Hwm::Bytes(b) => write!(f, "bytes:{b}"),
        }
    }
}

fn parse_size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, suffix) = s.split_at(split);
    let n: usize = num.parse().map_err(|e| format!("{s:?}: {e}"))?;
    let mult = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1 << 10,
        "m" | "mib" => 1 << 20,
        "g" | "gib" => 1 << 30,
        other => return Err(format!("unknown size suffix {other:?}")),
    };
    Ok(n * mult)
}

fn parse_hwm(s: &str) -> Result<Hwm, String> {
    match s.split_once(':') {
        Some(("blocks", n)) => Ok(Hwm::Blocks(parse_size(n)?.max(1))),
        Some(("bytes", b)) => Ok(Hwm::Bytes(parse_size(b)?.max(1))),
        _ => Err(format!("{s:?}: expected blocks:N or bytes:B")),
    }
}

/// Block sizes in bytes, cycled by input sequence number.
#[derive(Clone, Debug)]
struct Sizes {
    bytes: Vec<usize>,
    label: String,
}

impl Sizes {
    fn words(&self) -> Arc<[usize]> {
        self.bytes.iter().map(|b| b / 8).collect()
    }
    fn max_bytes(&self) -> usize {
        *self.bytes.iter().max().unwrap()
    }
    fn avg_bytes(&self) -> usize {
        self.bytes.iter().sum::<usize>() / self.bytes.len()
    }
    fn uniform(&self) -> bool {
        self.bytes.iter().all(|&b| b == self.bytes[0])
    }
}

fn parse_sizes(s: &str) -> Result<Sizes, String> {
    let list = if s == "mixed" { "4096,65536" } else { s };
    let bytes = list
        .split(',')
        .map(parse_size)
        .collect::<Result<Vec<_>, _>>()?;
    // At least 3 words: word 0 = seq, word 1 = timestamp, word 2 = what `--fault corrupt` flips.
    if bytes.is_empty() || bytes.iter().any(|&b| b < 24 || b % 8 != 0) {
        return Err(format!(
            "{s:?}: sizes must be multiples of 8 and at least 24 bytes"
        ));
    }
    Ok(Sizes {
        bytes,
        label: s.replace(',', "+"),
    })
}

#[derive(Parser, Debug, Clone)]
#[command(about = "E5: backpressure (bound, bytes vs blocks, hysteresis, tee, pools)")]
struct Args {
    /// Which hypothesis to exercise (see the file's doc comment)
    #[arg(long, value_enum, default_value_t = Mode::Bound)]
    mode: Mode,
    /// Producer kind (local-edge modes): a thread, or a tokio task, on the same driver code
    #[arg(long, value_enum, default_value_t = ProducerKind::Thread)]
    producer: ProducerKind,
    /// High-water mark of the edge: blocks:N or bytes:B (suffixes K, M, G, KiB, MiB, GiB)
    #[arg(long, value_parser = parse_hwm, default_value = "bytes:4MiB")]
    hwm: Hwm,
    /// Block sizes in bytes, cycled per input; "mixed" = 4096,65536
    #[arg(long, value_parser = parse_sizes, default_value = "4096")]
    sizes: Sizes,
    /// Main (lockstep) consumers; consumer 0 is the slow / bursty one
    #[arg(long, default_value_t = 1)]
    consumers: usize,
    /// Consumer 0 spins this long per block
    #[arg(long, default_value_t = 0)]
    consumer_delay_us: u64,
    /// Consumer 0 stalls this long after every --burst-period-ms of running
    #[arg(long, default_value_t = 0)]
    burst_ms: u64,
    /// Running time between consumer 0's stalls
    #[arg(long, default_value_t = 20)]
    burst_period_ms: u64,
    /// Fused stage in front of the edge: emits this many blocks per input
    #[arg(long, default_value_t = 1)]
    amplify: u64,
    /// When a waiting producer is woken
    #[arg(long, value_enum, default_value_t = WakeArg::LowWater)]
    wake: WakeArg,
    /// For --wake low-water: the fraction of the HWM that must be free
    #[arg(long, default_value_t = 0.5)]
    low_water: f64,
    /// Second subscriber of the producer's output
    #[arg(long, value_enum, default_value_t = TapKind::None)]
    tap: TapKind,
    /// Lossy tap queue capacity in blocks
    #[arg(long, default_value_t = 64)]
    tap_capacity: usize,
    /// Tap consumer spins this long per block
    #[arg(long, default_value_t = 20)]
    tap_delay_us: u64,
    /// Pool mode: number of buffers in the pool
    #[arg(long, default_value_t = 0)]
    pool: usize,
    /// Each main consumer keeps its last H blocks after releasing them
    #[arg(long, default_value_t = 0)]
    held: usize,
    /// Pool mode: does the producer wake subscribers before waiting on an empty pool?
    #[arg(long, value_enum, default_value_t = PoolWait::Publish)]
    pool_wait: PoolWait,
    /// Number of inputs the producer takes (outputs = inputs x amplify)
    #[arg(long, default_value_t = 100_000)]
    numblocks: u64,
    /// Proxy mode: allocate every block, or reuse buffers once every reader is done
    #[arg(long, value_enum, default_value_t = SourceKind::Alloc)]
    source: SourceKind,
    /// Byte HWM: never full below this many blocks (also the proxy depth floor)
    #[arg(long, default_value_t = 64)]
    min_slots: usize,
    /// Byte HWM: never more than this many blocks (also the proxy depth cap)
    #[arg(long, default_value_t = 1024)]
    max_slots: usize,
    /// Wake a parked subscriber once this many blocks are pending
    #[arg(long, default_value_t = 64)]
    wake_batch: usize,
    /// Consumers take and release up to this many blocks per lock
    #[arg(long, default_value_t = 16)]
    batch: usize,
    /// Task producer: inputs per poll before a cooperative yield
    #[arg(long, default_value_t = 64)]
    budget: usize,
    /// Pool mode: starvation = producer waiting on the pool with no progress for this long
    #[arg(long, default_value_t = 50)]
    watchdog_ms: u64,
    /// Driver variant; greedy is a negative control for the H1 check
    #[arg(long, value_enum, default_value_t = DriverKind::Correct)]
    driver: DriverKind,
    /// Self-test of the checks: the run must then fail with exit status 101
    #[arg(long, value_enum, default_value_t = Fault::None)]
    fault: Fault,
    /// Measure even if the machine is busy
    #[arg(long)]
    force: bool,
}

// ============================ helpers (pasted from §3.0) ============================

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

/// Latency samples in ns (every 64th block); percentiles at the end.
#[derive(Default)]
struct Samples(Vec<u64>);
impl Samples {
    fn add(&mut self, ns: u64) {
        self.0.push(ns)
    }
    fn pct(&mut self, p: f64) -> u64 {
        self.0.sort_unstable();
        self.0
            .get(((self.0.len().max(1) - 1) as f64 * p) as usize)
            .copied()
            .unwrap_or(0)
    }
}

static EPOCH: OnceLock<Instant> = OnceLock::new();
fn now_ns() -> u64 {
    EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

fn spin_for(d: Duration) {
    let t = Instant::now();
    while t.elapsed() < d {
        std::hint::spin_loop();
    }
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / MIB
}

/// An enum value as it appears on the command line.
fn lc(x: impl fmt::Debug) -> String {
    format!("{x:?}").to_lowercase()
}

// ============================ payload, tracking, checks ============================

/// Bytes and blocks of every `Payload` created and not yet dropped.
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static LIVE_BLOCKS: AtomicUsize = AtomicUsize::new(0);

/// A block payload whose creation and drop are counted. Pooled payloads return their buffer.
struct Payload {
    data: Vec<u64>,
    home: Option<Arc<Pool>>,
}

impl Payload {
    fn new(data: Vec<u64>, home: Option<Arc<Pool>>, tracker: &mut Tracker) -> Self {
        tracker.add(data.len() * 8);
        Self { data, home }
    }
    fn byte_len(&self) -> usize {
        self.data.len() * 8
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        LIVE_BYTES.fetch_sub(self.byte_len(), Relaxed);
        LIVE_BLOCKS.fetch_sub(1, Relaxed);
        if let Some(pool) = self.home.take() {
            pool.give_back(std::mem::take(&mut self.data));
        }
    }
}

/// Peak of the live counters. Only the producer creates payloads, so the global maximum is
/// always reached right after one of its increments, and tracking it there is exact.
#[derive(Default)]
struct Tracker {
    peak_bytes: usize,
    peak_blocks: usize,
}

impl Tracker {
    fn add(&mut self, bytes: usize) {
        let b = LIVE_BYTES.fetch_add(bytes, Relaxed) + bytes;
        let n = LIVE_BLOCKS.fetch_add(1, Relaxed) + 1;
        self.peak_bytes = self.peak_bytes.max(b);
        self.peak_blocks = self.peak_blocks.max(n);
    }
}

/// Fills a block with `seq + j` in word j (word 0 = the sequence number).
#[inline(never)]
fn fill(block: &mut [u64], seq: u64) {
    for (j, x) in block.iter_mut().enumerate() {
        *x = seq.wrapping_add(j as u64);
    }
}

/// A fresh block for output `seq`: allocated (or a pool buffer), every word written.
fn make_data(mut data: Vec<u64>, words: usize, seq: u64) -> Vec<u64> {
    data.clear();
    data.extend((0..words as u64).map(|j| seq.wrapping_add(j)));
    stamp(&mut data, seq);
    data
}

/// `--fault`: the output sequence number to corrupt or drop (u64::MAX = none).
static CORRUPT_AT: AtomicU64 = AtomicU64::new(u64::MAX);
static DROP_AT: AtomicU64 = AtomicU64::new(u64::MAX);

/// Timestamp for sampled blocks, plus the `--fault corrupt` self-test.
fn stamp(data: &mut [u64], seq: u64) {
    if seq % SAMPLE_EVERY == 0 {
        data[1] = now_ns();
    }
    if seq == CORRUPT_AT.load(Relaxed) {
        data[2] ^= 1 << 7;
    }
}

/// Sum of a block's words except word 1 (which may hold a timestamp).
fn expected_sum(seq: u64, words: usize) -> u64 {
    let w = words as u64;
    (w - 1).wrapping_mul(seq).wrapping_add(w * (w - 1) / 2 - 1)
}

/// Per-consumer verification, latency sampling and slowness.
struct Checker {
    who: String,
    words: Arc<[usize]>,
    k: u64,
    contiguous: bool,
    next: u64,
    count: u64,
    bytes: u64,
    samples: Option<Samples>,
    delay: Option<Duration>,
    burst: Option<(Duration, Duration)>,
    last_burst: Instant,
}

impl Checker {
    fn new(who: String, words: Arc<[usize]>, k: u64, contiguous: bool) -> Self {
        Self {
            who,
            words,
            k,
            contiguous,
            next: 0,
            count: 0,
            bytes: 0,
            samples: None,
            delay: None,
            burst: None,
            last_burst: Instant::now(),
        }
    }

    /// Consumer 0: samples latency and carries the configured slowness.
    fn slow(mut self, a: &Args) -> Self {
        self.samples = Some(Samples::default());
        self.delay = (a.consumer_delay_us > 0).then(|| Duration::from_micros(a.consumer_delay_us));
        self.burst = (a.burst_ms > 0).then(|| {
            (
                Duration::from_millis(a.burst_ms),
                Duration::from_millis(a.burst_period_ms),
            )
        });
        self
    }

    fn with_delay_us(mut self, us: u64) -> Self {
        self.delay = (us > 0).then(|| Duration::from_micros(us));
        self
    }

    fn on_block(&mut self, b: &[u64]) {
        let seq = b[0];
        if self.contiguous {
            if seq != self.next {
                panic!(
                    "{}: expected block {} but got {} (lost, duplicated or reordered)",
                    self.who, self.next, seq
                );
            }
        } else if seq < self.next {
            panic!(
                "{}: block {} after {} (reordered or duplicated)",
                self.who, seq, self.next
            );
        }
        let words = self.words[((seq / self.k) % self.words.len() as u64) as usize];
        if b.len() != words {
            panic!(
                "{}: block {} has {} words, expected {}",
                self.who,
                seq,
                b.len(),
                words
            );
        }
        let got = bench::sum(b).wrapping_sub(b[1]);
        if got != expected_sum(seq, words) {
            panic!("{}: checksum mismatch in block {}", self.who, seq);
        }
        self.next = seq + 1;
        self.count += 1;
        self.bytes += (words * 8) as u64;
        if seq % SAMPLE_EVERY == 0 {
            if let Some(s) = &mut self.samples {
                s.add(now_ns().saturating_sub(b[1]));
            }
        }
        if let Some(d) = self.delay {
            spin_for(d);
        }
        if let Some((stall, period)) = self.burst {
            if self.count % 16 == 0 && self.last_burst.elapsed() >= period {
                thread::sleep(stall);
                self.last_burst = Instant::now();
            }
        }
    }

    /// (p50, p99, max, mean) in microseconds. The mean is reported because p99 under a bursty
    /// reader mostly says whether more than 1% of the blocks were caught by a stall.
    fn latency_us(&mut self) -> (f64, f64, f64, f64) {
        match &mut self.samples {
            Some(s) if !s.0.is_empty() => (
                s.pct(0.50) as f64 / 1e3,
                s.pct(0.99) as f64 / 1e3,
                s.pct(1.0) as f64 / 1e3,
                s.0.iter().sum::<u64>() as f64 / s.0.len() as f64 / 1e3,
            ),
            _ => (0.0, 0.0, 0.0, 0.0),
        }
    }
}

// ================================ the local edge ================================

#[derive(Clone, Copy, Debug)]
struct QueueCfg {
    hwm: Hwm,
    min_slots: usize,
    max_slots: usize,
    wake_batch: usize,
    /// None = wake the producer as soon as its block fits.
    low_water: Option<f64>,
}

impl QueueCfg {
    /// Most bytes the admission rule can ever let into the queue.
    fn bound_bytes(&self, max_block: usize) -> usize {
        match self.hwm {
            Hwm::Blocks(n) => n.max(1) * max_block,
            Hwm::Bytes(b) => b
                .max(self.min_slots.max(1) * max_block)
                .min(self.max_slots.max(1) * max_block),
        }
    }
    fn bound_blocks(&self) -> usize {
        match self.hwm {
            Hwm::Blocks(n) => n.max(1),
            Hwm::Bytes(_) => self.max_slots.max(1),
        }
    }
    /// Subscriber wake threshold in blocks, capped at half a block-count queue (v0.2's rule:
    /// a sleeper can never have more pending blocks than the queue holds).
    fn wake_batch_eff(&self) -> u64 {
        match self.hwm {
            Hwm::Blocks(n) => self.wake_batch.clamp(1, (n / 2).max(1)) as u64,
            Hwm::Bytes(_) => self.wake_batch.max(1) as u64,
        }
    }
    /// The same cap for a byte queue: a sleeper is also woken once half the HWM is pending.
    /// Without it a 4 MiB queue of 64 KiB blocks (64 slots) wakes subscribers only when full.
    fn wake_bytes(&self) -> u64 {
        match self.hwm {
            Hwm::Blocks(_) => u64::MAX,
            Hwm::Bytes(b) => (b as u64 / 2).max(1),
        }
    }
}

struct EdgeState {
    /// Every block published and not yet released by all subscribers, with its byte length and
    /// the cumulative bytes pushed before it.
    q: VecDeque<(SharedBlock<Payload>, usize, u64)>,
    /// Cumulative bytes ever pushed.
    cum: u64,
    /// Sequence number of `q[0]`.
    head: u64,
    bytes: usize,
    /// Per subscriber: every block below this has been processed and dropped by it.
    released: Vec<u64>,
    /// Parked subscribers.
    cons: Vec<Option<Waker>>,
    parked: usize,
    prod: Option<Waker>,
    /// What the waiting producer needs: 0 = room (desired_size > 0), else a block of this size.
    prod_want: usize,
    closed: bool,
    qpeak_bytes: usize,
    qpeak_blocks: usize,
    pstalls: u64,
    pwakes: u64,
    cwakes: u64,
}

impl EdgeState {
    fn fits(&self, cfg: &QueueCfg, len: usize) -> bool {
        let n = self.q.len();
        n == 0
            || match cfg.hwm {
                Hwm::Blocks(cap) => n < cap,
                Hwm::Bytes(b) => n < cfg.max_slots && (n < cfg.min_slots || self.bytes + len <= b),
            }
    }

    /// desired_size > 0.
    fn has_room(&self, cfg: &QueueCfg) -> bool {
        let n = self.q.len();
        n == 0
            || match cfg.hwm {
                Hwm::Blocks(cap) => n < cap,
                Hwm::Bytes(b) => n < cfg.max_slots && (n < cfg.min_slots || self.bytes < b),
            }
    }

    fn ready_for(&self, cfg: &QueueCfg, want: usize) -> bool {
        if want == 0 {
            self.has_room(cfg)
        } else {
            self.fits(cfg, want)
        }
    }

    fn below_low_water(&self, cfg: &QueueCfg) -> bool {
        let Some(lw) = cfg.low_water else {
            return true;
        };
        let keep = 1.0 - lw;
        let n = self.q.len() as f64;
        match cfg.hwm {
            Hwm::Blocks(cap) => n <= keep * cap as f64,
            Hwm::Bytes(b) => {
                self.bytes as f64 <= keep * b as f64 && n <= keep * cfg.max_slots as f64
            }
        }
    }

    /// Takes the wakers of parked subscribers with at least `min_blocks` blocks or `min_bytes`
    /// bytes pending. (A parked subscriber has released everything it took.)
    fn take_parked(&mut self, min_blocks: u64, min_bytes: u64, out: &mut Vec<Waker>) {
        if self.parked == 0 {
            return;
        }
        let tail = self.head + self.q.len() as u64;
        for i in 0..self.cons.len() {
            if self.cons[i].is_none() {
                continue;
            }
            let r = self.released[i];
            let pending_bytes = if r < tail {
                self.cum - self.q[(r - self.head) as usize].2
            } else {
                0
            };
            if tail - r >= min_blocks || pending_bytes >= min_bytes {
                out.push(self.cons[i].take().unwrap());
                self.parked -= 1;
                self.cwakes += 1;
            }
        }
    }
}

/// Lockstep broadcast edge: every subscriber sees every block; a block leaves the queue (and
/// the accounting) once the slowest subscriber has processed and released it.
struct Edge {
    cfg: QueueCfg,
    st: Mutex<EdgeState>,
}

#[derive(Debug, Default)]
struct EdgeReport {
    qpeak_bytes: usize,
    qpeak_blocks: usize,
    pstalls: u64,
    pwakes: u64,
    cwakes: u64,
}

impl Edge {
    fn new(cfg: QueueCfg, subscribers: usize) -> Self {
        Self {
            cfg,
            st: Mutex::new(EdgeState {
                q: VecDeque::new(),
                cum: 0,
                head: 0,
                bytes: 0,
                released: vec![0; subscribers],
                cons: (0..subscribers).map(|_| None).collect(),
                parked: 0,
                prod: None,
                prod_want: 0,
                closed: false,
                qpeak_bytes: 0,
                qpeak_blocks: 0,
                pstalls: 0,
                pwakes: 0,
                cwakes: 0,
            }),
        }
    }

    /// Never waits. Returns the block if it does not fit; otherwise whether the queue still has
    /// room. Only the producer adds blocks, so room it has seen stays room until its next push.
    fn try_push(&self, b: SharedBlock<Payload>) -> Result<bool, SharedBlock<Payload>> {
        let len = b.byte_len();
        let mut wakes = Vec::new();
        let room;
        {
            let mut g = self.st.lock();
            let s = &mut *g;
            if !s.fits(&self.cfg, len) {
                return Err(b);
            }
            s.q.push_back((b, len, s.cum));
            s.cum += len as u64;
            s.bytes += len;
            s.qpeak_bytes = s.qpeak_bytes.max(s.bytes);
            s.qpeak_blocks = s.qpeak_blocks.max(s.q.len());
            s.take_parked(self.cfg.wake_batch_eff(), self.cfg.wake_bytes(), &mut wakes);
            room = s.has_room(&self.cfg);
        }
        wakes.into_iter().for_each(Waker::wake);
        Ok(room)
    }

    /// Ready once the queue has room (`want == 0`) or a block of `want` bytes fits. Otherwise
    /// registers the producer's waker, wakes every parked subscriber with pending blocks
    /// ("publish before waiting"), and returns Pending. The check and the registration happen
    /// under the same lock as the consumers' release, so no wakeup can be lost.
    fn poll_ready(&self, cx: &mut Context<'_>, want: usize) -> Poll<()> {
        let mut wakes = Vec::new();
        {
            let mut g = self.st.lock();
            let s = &mut *g;
            if s.ready_for(&self.cfg, want) {
                // The producer is the only registrant and it is running: drop a stale
                // registration so no consumer wakes it (and counts a pwake) for nothing.
                s.prod = None;
                return Poll::Ready(());
            }
            match &s.prod {
                Some(w) if w.will_wake(cx.waker()) => {}
                _ => s.prod = Some(cx.waker().clone()),
            }
            s.prod_want = want;
            s.pstalls += 1;
            s.take_parked(1, u64::MAX, &mut wakes);
        }
        wakes.into_iter().for_each(Waker::wake);
        Poll::Pending
    }

    /// Wakes every parked subscriber with pending blocks (the producer is about to wait).
    fn publish_wake(&self) {
        let mut wakes = Vec::new();
        self.st.lock().take_parked(1, u64::MAX, &mut wakes);
        wakes.into_iter().for_each(Waker::wake);
    }

    /// Releases everything below `pos` for subscriber `idx`, then clones up to `max` blocks
    /// starting at `pos` into `out`. Ready(None) once the edge is closed and drained.
    fn poll_recv(
        &self,
        idx: usize,
        pos: u64,
        max: usize,
        out: &mut Vec<SharedBlock<Payload>>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<usize>> {
        let mut wake_prod = None;
        let res;
        {
            let mut g = self.st.lock();
            let s = &mut *g;
            if s.released[idx] < pos {
                s.released[idx] = pos;
                let min = *s.released.iter().min().unwrap();
                while s.head < min {
                    // Dropped under the lock: the accounting and the memory go down together.
                    let (b, len, _) = s.q.pop_front().unwrap();
                    s.bytes -= len;
                    s.head += 1;
                    drop(b);
                }
                if s.prod.is_some()
                    && s.ready_for(&self.cfg, s.prod_want)
                    && s.below_low_water(&self.cfg)
                {
                    wake_prod = s.prod.take();
                    s.pwakes += 1;
                }
            }
            let tail = s.head + s.q.len() as u64;
            if tail > pos {
                let n = ((tail - pos) as usize).min(max);
                let start = (pos - s.head) as usize;
                out.extend(s.q.range(start..start + n).map(|(b, _, _)| b.clone()));
                res = Poll::Ready(Some(n));
            } else if s.closed {
                res = Poll::Ready(None);
            } else {
                match &s.cons[idx] {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    Some(_) => s.cons[idx] = Some(cx.waker().clone()),
                    None => {
                        s.cons[idx] = Some(cx.waker().clone());
                        s.parked += 1;
                    }
                }
                res = Poll::Pending;
            }
        }
        if let Some(w) = wake_prod {
            w.wake();
        }
        res
    }

    fn close(&self) {
        let mut wakes = Vec::new();
        {
            let mut g = self.st.lock();
            g.closed = true;
            g.take_parked(0, 0, &mut wakes);
        }
        wakes.into_iter().for_each(Waker::wake);
    }

    fn report(&self) -> EdgeReport {
        let s = self.st.lock();
        assert!(
            s.q.is_empty(),
            "edge still holds {} blocks at the end",
            s.q.len()
        );
        EdgeReport {
            qpeak_bytes: s.qpeak_bytes,
            qpeak_blocks: s.qpeak_blocks,
            pstalls: s.pstalls,
            pwakes: s.pwakes,
            cwakes: s.cwakes,
        }
    }
}

// ==================================== the pool ====================================

/// A finite set of buffers. A payload taken from it returns its buffer in `Drop`.
struct Pool {
    st: Mutex<PoolState>,
    capacity: usize,
}

struct PoolState {
    free: Vec<Vec<u64>>,
    waiter: Option<Waker>,
}

impl Pool {
    fn new(count: usize, words: usize) -> Self {
        Self {
            st: Mutex::new(PoolState {
                free: (0..count).map(|_| vec![0u64; words]).collect(),
                waiter: None,
            }),
            capacity: count,
        }
    }

    fn poll_take(&self, cx: &mut Context<'_>) -> Poll<Vec<u64>> {
        let mut s = self.st.lock();
        if let Some(b) = s.free.pop() {
            // The producer is the only waiter and it is running: a stale registration would
            // make the watchdog believe it is still waiting on the pool (a false starvation).
            s.waiter = None;
            return Poll::Ready(b);
        }
        match &s.waiter {
            Some(w) if w.will_wake(cx.waker()) => {}
            _ => s.waiter = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    fn give_back(&self, buf: Vec<u64>) {
        let waiter = {
            let mut s = self.st.lock();
            s.free.push(buf);
            s.waiter.take()
        };
        if let Some(w) = waiter {
            w.wake();
        }
    }

    fn has_waiter(&self) -> bool {
        self.st.lock().waiter.is_some()
    }

    fn wake_waiter(&self) {
        let w = self.st.lock().waiter.take();
        if let Some(w) = w {
            w.wake();
        }
    }

    fn available(&self) -> usize {
        self.st.lock().free.len()
    }
}

// ================================ consumers ================================

#[derive(Default)]
struct Control {
    abort: AtomicBool,
    done: AtomicBool,
    starved: AtomicBool,
    detect_ms: AtomicU64,
    /// Consumer batches processed (watchdog progress signal).
    progress: AtomicU64,
}

struct ConsumerResult {
    chk: Checker,
    finished: Instant,
}

/// Takes up to `batch` blocks, processes them, drops them, then releases them in the next call.
/// With `held > 0`, keeps the last `held` blocks alive past their release.
fn consume(
    edge: Arc<Edge>,
    idx: usize,
    mut chk: Checker,
    batch: usize,
    held: usize,
    ctl: Arc<Control>,
) -> ConsumerResult {
    let waker = thread_waker();
    let mut cx = Context::from_waker(&waker);
    let mut pos = 0u64;
    let mut buf = Vec::with_capacity(batch);
    let mut window: VecDeque<SharedBlock<Payload>> = VecDeque::with_capacity(held + 1);
    loop {
        match edge.poll_recv(idx, pos, batch, &mut buf, &mut cx) {
            Poll::Ready(Some(n)) => {
                for b in buf.drain(..) {
                    chk.on_block(&b.data);
                    if held > 0 {
                        window.push_back(b);
                        if window.len() > held {
                            window.pop_front();
                        }
                    }
                }
                pos += n as u64;
                ctl.progress.fetch_add(1, Relaxed);
            }
            Poll::Ready(None) => break,
            Poll::Pending => thread::park(),
        }
    }
    let finished = Instant::now();
    drop(window);
    ConsumerResult { chk, finished }
}

/// Starvation detector (pool mode) and hang detector (every local-edge mode).
fn watchdog(ctl: Arc<Control>, pool: Option<Arc<Pool>>, starve: Duration) {
    let mut last = u64::MAX;
    let mut since = Instant::now();
    while !ctl.done.load(Relaxed) {
        thread::sleep(Duration::from_millis(5));
        let p = ctl.progress.load(Relaxed);
        if p != last {
            last = p;
            since = Instant::now();
            continue;
        }
        let idle = since.elapsed();
        if let Some(pool) = &pool {
            if idle >= starve && pool.has_waiter() && !ctl.abort.load(Relaxed) {
                ctl.detect_ms.store(idle.as_millis() as u64, Relaxed);
                ctl.starved.store(true, Relaxed);
                ctl.abort.store(true, Relaxed);
                pool.wake_waiter();
            }
        }
        if idle >= Duration::from_millis(HANG_MS) {
            eprintln!(
                "e5: HANG: no consumer progress for {} ms (lost wakeup or deadlock)",
                idle.as_millis()
            );
            std::process::exit(5);
        }
    }
}

// ================================ the producer ================================

/// Source + fused amplifier + edge writer with a stash, driven by `poll_run`. The same code
/// runs on a thread (thread waker + park) and in a tokio task.
struct Driver {
    edge: Arc<Edge>,
    tap: Option<Arc<Edge>>,
    pool: Option<Arc<Pool>>,
    pool_wait: PoolWait,
    ctl: Arc<Control>,
    words: Arc<[usize]>,
    k: u64,
    total_in: u64,
    next_in: u64,
    next_out: u64,
    stash: VecDeque<SharedBlock<Payload>>,
    stash_peak: usize,
    /// The queue is known to have room (saves the gate's lock after a successful push).
    room: bool,
    /// Pool credits for the next input's outputs.
    reserve: Vec<Vec<u64>>,
    /// Some(cap): negative control, keeps reading while up to `cap` blocks are stashed.
    greedy_cap: Option<usize>,
    tracker: Tracker,
    pool_waits: u64,
    tap_dropped: u64,
    yields: u64,
}

impl Driver {
    fn poll_run(&mut self, cx: &mut Context<'_>, budget: usize) -> Poll<()> {
        let mut taken = 0usize;
        loop {
            if self.ctl.abort.load(Relaxed) {
                self.finish();
                return Poll::Ready(());
            }
            // 1. The stash goes first, in order.
            while let Some(b) = self.stash.pop_front() {
                match self.edge.try_push(b) {
                    Ok(room) => self.room = room,
                    Err(b) => {
                        let want = b.byte_len();
                        self.stash.push_front(b);
                        self.room = false;
                        if let Some(cap) = self.greedy_cap {
                            if self.next_in < self.total_in && self.stash.len() < cap {
                                break;
                            }
                        }
                        match self.edge.poll_ready(cx, want) {
                            Poll::Ready(()) => continue,
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                }
            }
            if self.next_in == self.total_in {
                self.finish();
                return Poll::Ready(());
            }
            if taken >= budget {
                self.yields += 1;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            // 2. The gate: read only while the queue has room (desired_size > 0).
            if self.greedy_cap.is_none() && !self.room {
                match self.edge.poll_ready(cx, 0) {
                    Poll::Ready(()) => self.room = true,
                    Poll::Pending => return Poll::Pending,
                }
            }
            // 3. Pool credits for all k outputs, so the fused stage never waits mid-input.
            if self.pool.is_some() {
                while (self.reserve.len() as u64) < self.k {
                    let r = self.pool.as_ref().unwrap().poll_take(cx);
                    match r {
                        Poll::Ready(buf) => self.reserve.push(buf),
                        Poll::Pending => {
                            self.pool_waits += 1;
                            if self.pool_wait == PoolWait::Publish {
                                self.edge.publish_wake();
                            }
                            return Poll::Pending;
                        }
                    }
                }
            }
            // 4. One input through the fused amplifier.
            taken += 1;
            self.process_input();
        }
    }

    fn process_input(&mut self) {
        let seq_in = self.next_in;
        self.next_in += 1;
        let words = self.words[(seq_in % self.words.len() as u64) as usize];
        if self.k == 1 {
            let b = self.make_block(words);
            self.emit(b);
        } else {
            // The amplifier's input: a block from the source, alive while its outputs are made.
            let mut data = Vec::with_capacity(words);
            data.extend((0..words as u64).map(|j| seq_in.wrapping_add(j)));
            let input = SharedBlock::new(Payload::new(data, None, &mut self.tracker));
            for _ in 0..self.k {
                let b = self.make_block(words);
                self.emit(b);
            }
            std::hint::black_box(&input.data[0]);
        }
    }

    fn make_block(&mut self, words: usize) -> SharedBlock<Payload> {
        let seq = self.next_out;
        self.next_out += 1;
        let buf = match self.pool {
            Some(_) => self.reserve.pop().expect("pool credit reserved"),
            None => Vec::with_capacity(words),
        };
        let data = make_data(buf, words, seq);
        SharedBlock::new(Payload::new(data, self.pool.clone(), &mut self.tracker))
    }

    fn emit(&mut self, b: SharedBlock<Payload>) {
        if b.data[0] == DROP_AT.load(Relaxed) {
            return; // --fault drop
        }
        if let Some(tap) = &self.tap {
            if tap.try_push(b.clone()).is_err() {
                self.tap_dropped += 1;
            }
        }
        if self.stash.is_empty() {
            match self.edge.try_push(b) {
                Ok(room) => self.room = room,
                Err(b) => {
                    self.stash.push_back(b);
                    self.room = false;
                }
            }
        } else {
            self.stash.push_back(b);
        }
        self.stash_peak = self.stash_peak.max(self.stash.len());
    }

    fn finish(&mut self) {
        self.stash.clear();
        if let Some(pool) = &self.pool {
            for buf in self.reserve.drain(..) {
                pool.give_back(buf);
            }
        }
        self.edge.close();
        if let Some(tap) = &self.tap {
            tap.close();
        }
    }
}

// ================================ local-edge modes ================================

fn variant(a: &Args) -> String {
    let mut v = format!("{}.", lc(a.mode));
    if a.mode == Mode::Proxy {
        v += &lc(a.source);
    } else {
        v += &lc(a.producer);
    }
    v += &format!(".{}.s{}.c{}", a.hwm.short(), a.sizes.label, a.consumers);
    if a.amplify > 1 {
        v += &format!(".k{}", a.amplify);
    }
    if a.consumer_delay_us > 0 {
        v += &format!(".d{}us", a.consumer_delay_us);
    }
    if a.burst_ms > 0 {
        v += &format!(".burst{}of{}ms", a.burst_ms, a.burst_period_ms);
    }
    if a.mode != Mode::Proxy {
        v += &match a.wake {
            WakeArg::Every => ".every".to_string(),
            WakeArg::LowWater => format!(".lw{}", a.low_water),
        };
    }
    if a.tap != TapKind::None || a.mode == Mode::Tap {
        v += &format!(".tap-{}", lc(a.tap));
        if a.tap == TapKind::Lossy {
            v += &format!("{}", a.tap_capacity);
        }
    }
    if a.mode == Mode::Pool {
        v += &format!(".p{}.h{}.{}", a.pool, a.held, lc(a.pool_wait));
    } else if a.held > 0 {
        v += &format!(".H{}", a.held);
    }
    if a.wake_batch != 64 {
        v += &format!(".wb{}", a.wake_batch);
    }
    if a.min_slots != 64 {
        v += &format!(".min{}", a.min_slots);
    }
    if a.max_slots != 1024 {
        v += &format!(".max{}", a.max_slots);
    }
    if a.batch != 16 {
        v += &format!(".b{}", a.batch);
    }
    if a.driver == DriverKind::Greedy {
        v += ".greedy";
    }
    v
}

fn run_local(a: &Args, load1: f64) -> i32 {
    let words = a.sizes.words();
    let max_block = a.sizes.max_bytes();
    let k = a.amplify.max(1);
    let total_out = a.numblocks * k;
    let cfg = QueueCfg {
        hwm: a.hwm,
        min_slots: a.min_slots,
        max_slots: a.max_slots,
        wake_batch: a.wake_batch,
        low_water: match a.wake {
            WakeArg::Every => None,
            WakeArg::LowWater => Some(a.low_water.clamp(0.0, 1.0)),
        },
    };
    let lockstep_tap = a.tap == TapKind::Lockstep;
    let main_subs = a.consumers + lockstep_tap as usize;
    let edge = Arc::new(Edge::new(cfg, main_subs));
    let tap_edge = (a.tap == TapKind::Lossy).then(|| {
        Arc::new(Edge::new(
            QueueCfg {
                hwm: Hwm::Blocks(a.tap_capacity.max(1)),
                low_water: None,
                ..cfg
            },
            1,
        ))
    });
    let pool = (a.mode == Mode::Pool).then(|| Arc::new(Pool::new(a.pool, max_block / 8)));
    let ctl = Arc::new(Control::default());

    // Consumers start first and park; only the streaming is timed.
    let mut main = Vec::new();
    for i in 0..a.consumers {
        let mut chk = Checker::new(format!("consumer {i}"), words.clone(), k, true);
        if i == 0 {
            chk = chk.slow(a);
        }
        let (e, c, batch, held) = (edge.clone(), ctl.clone(), a.batch.max(1), a.held);
        main.push(
            thread::Builder::new()
                .name(format!("e5-consumer-{i}"))
                .spawn(move || consume(e, i, chk, batch, held, c))
                .unwrap(),
        );
    }
    let tap_thread = match a.tap {
        TapKind::None => None,
        TapKind::Lockstep => {
            let chk = Checker::new("lockstep tap".into(), words.clone(), k, true)
                .with_delay_us(a.tap_delay_us);
            let (e, c, batch, held, idx) = (
                edge.clone(),
                ctl.clone(),
                a.batch.max(1),
                a.held,
                a.consumers,
            );
            Some(
                thread::Builder::new()
                    .name("e5-tap".into())
                    .spawn(move || consume(e, idx, chk, batch, held, c))
                    .unwrap(),
            )
        }
        TapKind::Lossy => {
            let chk = Checker::new("lossy tap".into(), words.clone(), k, false)
                .with_delay_us(a.tap_delay_us);
            let (e, c, batch) = (tap_edge.clone().unwrap(), ctl.clone(), a.batch.max(1));
            Some(
                thread::Builder::new()
                    .name("e5-tap".into())
                    .spawn(move || consume(e, 0, chk, batch, 0, c))
                    .unwrap(),
            )
        }
    };

    let greedy_cap = (a.driver == DriverKind::Greedy)
        .then(|| (4 * cfg.bound_bytes(max_block) / max_block).max(4096));
    let mut driver = Driver {
        edge: edge.clone(),
        tap: tap_edge.clone(),
        pool: pool.clone(),
        pool_wait: a.pool_wait,
        ctl: ctl.clone(),
        words: words.clone(),
        k,
        total_in: a.numblocks,
        next_in: 0,
        next_out: 0,
        stash: VecDeque::new(),
        stash_peak: 0,
        room: true,
        reserve: Vec::new(),
        greedy_cap,
        tracker: Tracker::default(),
        pool_waits: 0,
        tap_dropped: 0,
        yields: 0,
    };
    let rt = (a.producer == ProducerKind::Task).then(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("tokio runtime")
    });
    let wd = {
        let (c, p, starve) = (
            ctl.clone(),
            pool.clone(),
            Duration::from_millis(a.watchdog_ms),
        );
        thread::Builder::new()
            .name("e5-watchdog".into())
            .spawn(move || watchdog(c, p, starve))
            .unwrap()
    };

    let start = Instant::now();
    let driver = match rt {
        None => {
            let w = thread_waker();
            let mut cx = Context::from_waker(&w);
            while driver.poll_run(&mut cx, usize::MAX).is_pending() {
                thread::park();
            }
            driver
        }
        Some(rt) => {
            let budget = a.budget.max(1);
            rt.block_on(async move {
                tokio::spawn(async move {
                    poll_fn(|cx| driver.poll_run(cx, budget)).await;
                    driver
                })
                .await
                .expect("producer task panicked")
            })
        }
    };
    let mut results: Vec<ConsumerResult> = main.into_iter().map(|h| h.join().unwrap()).collect();
    let tap_result = tap_thread.map(|h| h.join().unwrap());
    ctl.done.store(true, Relaxed);
    wd.join().unwrap();
    let elapsed = results.iter().map(|r| r.finished).max().unwrap() - start;

    // ---- correctness ----
    let aborted = ctl.abort.load(Relaxed);
    let starved = ctl.starved.load(Relaxed);
    assert!(aborted == starved, "aborted without a starvation report");
    assert!(driver.stash.is_empty(), "stash not empty at the end");
    if !aborted {
        assert_eq!(
            driver.next_out, total_out,
            "producer emitted the wrong number of blocks"
        );
        for r in &results {
            assert_eq!(
                r.chk.count, total_out,
                "{} received {} of {} blocks",
                r.chk.who, r.chk.count, total_out
            );
        }
    }
    let mut tap_delivered = 0;
    let mut tap_secs = 0.0;
    if let Some(t) = &tap_result {
        tap_delivered = t.chk.count;
        tap_secs = (t.finished - start).as_secs_f64();
        if !aborted {
            match a.tap {
                TapKind::Lockstep => assert_eq!(t.chk.count, total_out, "lockstep tap lost blocks"),
                TapKind::Lossy => assert_eq!(
                    t.chk.count + driver.tap_dropped,
                    total_out,
                    "lossy tap: delivered + dropped != produced"
                ),
                TapKind::None => {}
            }
        }
    }
    let es = edge.report();
    if let Some(t) = &tap_edge {
        t.report();
    }

    // ---- H1: the bound ----
    let queue_bound = cfg.bound_bytes(max_block);
    let stash_bound = k as usize * max_block;
    let input_bound = if k > 1 { max_block } else { 0 };
    let held_bound = main_subs * a.held * max_block;
    let tap_bound = if a.tap == TapKind::Lossy {
        a.tap_capacity.max(1) * max_block
    } else {
        0
    };
    let bound = queue_bound + stash_bound + input_bound + held_bound + tap_bound;
    let peak = driver.tracker.peak_bytes;
    let mut h1_why = Vec::new();
    if peak > bound {
        h1_why.push("peak>bound");
    }
    if es.qpeak_bytes > queue_bound || es.qpeak_blocks > cfg.bound_blocks() {
        h1_why.push("queue>admission");
    }
    if driver.stash_peak as u64 > k {
        h1_why.push("stash>k");
    }
    let h1 = if h1_why.is_empty() {
        "ok".to_string()
    } else {
        format!("VIOLATED({})", h1_why.join(","))
    };

    // ---- ownership: every payload dropped, every pool buffer back exactly once ----
    let (peak_blocks, pool_waits, tap_dropped, yields, stash_peak, next_out) = (
        driver.tracker.peak_blocks,
        driver.pool_waits,
        driver.tap_dropped,
        driver.yields,
        driver.stash_peak,
        driver.next_out,
    );
    drop(driver);
    drop(edge);
    drop(tap_edge);
    assert_eq!(LIVE_BLOCKS.load(Relaxed), 0, "payloads leaked");
    assert_eq!(LIVE_BYTES.load(Relaxed), 0, "payload bytes leaked");
    if let Some(p) = &pool {
        assert_eq!(
            p.available(),
            p.capacity,
            "pool buffers lost or returned twice"
        );
    }

    // ---- report ----
    let secs = elapsed.as_secs_f64();
    let delivered_bytes = results[0].chk.bytes;
    let gbs = delivered_bytes as f64 / secs / 1e9;
    let (p50, p99, pmax, pmean) = results[0].chk.latency_us();
    let threads = 1 + a.consumers + tap_result.is_some() as usize;
    let rule_plan = a.min_slots + k as usize + a.held;
    let rule_wb = a.wake_batch + k as usize + a.held;
    let mut kv = format!(
        "mode={} producer={} hwm={} sizes={} consumers={} amplify={k} delay_us={} burst_ms={} \
         burst_period_ms={} held={} numblocks={} driver={} \
         wake={} batch={} wake_batch={} min_slots={} max_slots={} blocks={} delivered={} gbs={gbs:.2} \
         peak_mib={:.2} bound_mib={:.2} qpeak_mib={:.2} qpeak_blocks={} peak_blocks={peak_blocks} \
         stash_peak={stash_peak} h1={h1} pstalls={} pwakes={} pwakes_per_s={:.0} cwakes={} \
         p50_us={p50:.1} p99_us={p99:.1} pmax_us={pmax:.1} mean_us={pmean:.1} threads={threads}{} \
         load1={load1:.2}",
        lc(a.mode),
        lc(a.producer),
        a.hwm,
        a.sizes.label,
        a.consumers,
        a.consumer_delay_us,
        a.burst_ms,
        a.burst_period_ms,
        a.held,
        a.numblocks,
        lc(a.driver),
        match cfg.low_water {
            None => "every".to_string(),
            Some(lw) => format!("low-water:{lw}"),
        },
        a.batch,
        cfg.wake_batch_eff(),
        a.min_slots,
        a.max_slots,
        next_out,
        results[0].chk.count,
        mib(peak),
        mib(bound),
        mib(es.qpeak_bytes),
        es.qpeak_blocks,
        es.pstalls,
        es.pwakes,
        es.pwakes as f64 / secs,
        es.cwakes,
        if threads > 8 { " oversub" } else { "" },
    );
    if a.producer == ProducerKind::Task {
        kv += &format!(" budget={} yields={yields}", a.budget.max(1));
    }
    if a.tap != TapKind::None {
        // Main-path rate over the tap's own rate: ~1 when the tap paces the producer (lockstep),
        // >> 1 when it does not (lossy).
        let paced = (total_out as f64 / secs) / (tap_delivered.max(1) as f64 / tap_secs);
        kv += &format!(
            " tap={} tap_capacity={} tap_delay_us={} tap_delivered={tap_delivered} \
             tap_dropped={tap_dropped} tap_paced={paced:.2}",
            lc(a.tap),
            a.tap_capacity,
            a.tap_delay_us
        );
    }
    let mut code = if h1_why.is_empty() { 0 } else { 3 };
    let v = variant(a);
    match a.mode {
        Mode::Bound => println!("exp=e5 variant={v} metric={:.2} {kv}", mib(peak)),
        Mode::Hysteresis | Mode::Tap => {
            let depth = match cfg.hwm {
                Hwm::Blocks(n) => n,
                Hwm::Bytes(b) => (b / a.sizes.avg_bytes()).clamp(a.min_slots, a.max_slots),
            };
            bench::report(
                a.consumers,
                a.sizes.avg_bytes(),
                depth,
                total_out as usize,
                elapsed,
                None,
                &format!("exp=e5 variant={v} {kv}"),
            );
        }
        Mode::Pool => {
            let detect = ctl.detect_ms.load(Relaxed);
            let rule_ok = a.pool >= rule_plan;
            let h6 = match (starved, rule_ok) {
                (true, true) => "VIOLATED",
                (true, false) => "ok-detected",
                (false, true) => "ok",
                (false, false) => "no-starvation",
            };
            if starved && rule_ok && code == 0 {
                code = 4;
            }
            println!(
                "exp=e5 variant={v} metric={detect} starved={} detect_ms={detect} pool={} held={} \
                 pool_wait={} rule_plan={rule_plan} rule_wb={rule_wb} rule_ok={} h6={h6} \
                 pool_waits={pool_waits} {kv}",
                starved as u8,
                a.pool,
                a.held,
                lc(a.pool_wait),
                rule_ok as u8,
            );
        }
        Mode::Proxy => unreachable!(),
    }
    code
}

// ================================ proxy mode (v0.2 API) ================================

struct Forward;

impl Processor for Forward {
    type In = Payload;
    type Out = Payload;

    fn process(&mut self, input: Input<'_, Payload>, out: &mut Emitter<'_, Payload>) {
        out.forward(input);
    }
}

struct Reader {
    chk: Checker,
}

impl Processor for Reader {
    type In = Payload;
    type Out = ();

    fn process(&mut self, input: Input<'_, Payload>, _out: &mut Emitter<'_, ()>) {
        self.chk.on_block(&input.data);
    }
}

/// `throughput_monitor`'s `alloc` and `recycle` sources, with tracked payloads.
struct ProxySource {
    kind: SourceKind,
    words: Arc<[usize]>,
    seq: u64,
    pushed: VecDeque<SharedBlock<Payload>>,
    allocations: usize,
    tracker: Tracker,
}

impl ProxySource {
    fn alloc(&mut self, words: usize, seq: u64) -> SharedBlock<Payload> {
        self.allocations += 1;
        let data = make_data(Vec::with_capacity(words), words, seq);
        SharedBlock::new(Payload::new(data, None, &mut self.tracker))
    }

    fn next(&mut self) -> SharedBlock<Payload> {
        let seq = self.seq;
        self.seq += 1;
        let words = self.words[(seq % self.words.len() as u64) as usize];
        match self.kind {
            SourceKind::Alloc => self.alloc(words, seq),
            SourceKind::Recycle => {
                // The oldest block is reusable once ours is the only handle left.
                let reused = self.pushed.pop_front().map(SharedBlock::try_into_writable);
                let block = match reused {
                    Some(Ok(mut buffer)) => {
                        fill(&mut buffer.data, seq);
                        stamp(&mut buffer.data, seq);
                        buffer.freeze()
                    }
                    Some(Err(busy)) => {
                        self.pushed.push_front(busy);
                        self.alloc(words, seq)
                    }
                    None => self.alloc(words, seq),
                };
                self.pushed.push_back(block.clone());
                block
            }
        }
    }
}

fn run_proxy(a: &Args, load1: f64) -> i32 {
    let words = a.sizes.words();
    let max_block = a.sizes.max_bytes();
    let depth_req = match a.hwm {
        Hwm::Blocks(n) => n,
        Hwm::Bytes(b) => (b / max_block).clamp(a.min_slots.max(1), a.max_slots.max(1)),
    };
    let depth = depth_req.max(2).next_power_of_two();

    let source = DataStream::new(Forward);
    let buffers = ThreadedBuffer::broadcast(
        &source,
        a.consumers,
        BufferOptions {
            depth: depth_req,
            wait: WaitStrategy::default(),
        },
    );
    let readers: Vec<DataStream<Reader>> = (0..a.consumers)
        .map(|i| {
            let mut chk = Checker::new(format!("reader {i}"), words.clone(), 1, true);
            if i == 0 {
                chk = chk.slow(a);
            }
            let reader = DataStream::new(Reader { chk });
            buffers[i].connect(&reader);
            reader
        })
        .collect();
    let mut src = ProxySource {
        kind: a.source,
        words: words.clone(),
        seq: 0,
        pushed: VecDeque::new(),
        allocations: 0,
        tracker: Tracker::default(),
    };

    let start = Instant::now();
    for _ in 0..a.numblocks {
        let block = src.next();
        if block.data[0] != DROP_AT.load(Relaxed) {
            source.push_shared(block);
        }
    }
    source.finish();
    for b in &buffers {
        b.join();
    }
    let elapsed = start.elapsed();

    let mut delivered_bytes = 0;
    let mut lat = (0.0, 0.0, 0.0, 0.0);
    for (i, r) in readers.iter().enumerate() {
        let mut r = r.processor();
        assert_eq!(
            r.chk.count, a.numblocks,
            "{} received {} of {} blocks",
            r.chk.who, r.chk.count, a.numblocks
        );
        if i == 0 {
            delivered_bytes = r.chk.bytes;
            lat = r.chk.latency_us();
        }
    }
    let (peak, peak_blocks, allocations) = (
        src.tracker.peak_bytes,
        src.tracker.peak_blocks,
        src.allocations,
    );
    drop(source);
    drop(buffers);
    drop(readers);
    drop(src);
    assert_eq!(LIVE_BLOCKS.load(Relaxed), 0, "payloads leaked");
    assert_eq!(LIVE_BYTES.load(Relaxed), 0, "payload bytes leaked");

    let secs = elapsed.as_secs_f64();
    let gbs = delivered_bytes as f64 / secs / 1e9;
    let (p50, p99, pmax, pmean) = lat;
    let threads = 1 + a.consumers;
    let ring_bound = (depth + 1) * max_block;
    let kv = format!(
        "mode=proxy source={} hwm={} depth={depth} sizes={} consumers={} delay_us={} burst_ms={} \
         burst_period_ms={} numblocks={} gbs={gbs:.2} peak_mib={:.2} bound_mib={:.2} peak_blocks={peak_blocks} \
         allocations={allocations} p50_us={p50:.1} p99_us={p99:.1} pmax_us={pmax:.1} mean_us={pmean:.1} \
         threads={threads}{} load1={load1:.2}",
        lc(a.source),
        a.hwm,
        a.sizes.label,
        a.consumers,
        a.consumer_delay_us,
        a.burst_ms,
        a.burst_period_ms,
        a.numblocks,
        mib(peak),
        mib(ring_bound),
        if threads > 8 { " oversub" } else { "" },
    );
    let v = variant(a);
    if a.consumer_delay_us == 0 && a.burst_ms == 0 {
        bench::report(
            a.consumers,
            a.sizes.avg_bytes(),
            depth,
            a.numblocks as usize,
            elapsed,
            None,
            &format!("exp=e5 variant={v} {kv}"),
        );
    } else {
        println!("exp=e5 variant={v} metric={p99:.1} {kv}");
    }
    0
}

// ==================================== main ====================================

fn main() {
    let a = Args::parse();
    EPOCH.get_or_init(Instant::now);
    // A failed check in any thread ends the process at once (status 101), so a broken variant
    // can neither hang the run script nor print a result line.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        std::process::exit(101);
    }));
    let usage = |msg: &str| -> ! {
        eprintln!("e5: {msg}");
        std::process::exit(64);
    };
    if a.consumers == 0 {
        usage("--consumers must be at least 1");
    }
    match a.mode {
        Mode::Proxy => {
            if a.producer != ProducerKind::Thread {
                usage("proxy mode drives the v0.2 API from a thread only");
            }
            if a.tap != TapKind::None || a.amplify != 1 || a.pool != 0 || a.held != 0 {
                usage("proxy mode supports neither --tap, --amplify, --pool nor --held");
            }
            if a.source == SourceKind::Recycle && !a.sizes.uniform() {
                usage("--source recycle needs uniform block sizes");
            }
        }
        _ => {
            if a.source != SourceKind::Alloc {
                usage("--source applies to proxy mode only");
            }
            if (a.mode == Mode::Pool) != (a.pool > 0) {
                usage("--pool P (> 0) is required in pool mode and only there");
            }
        }
    }
    let middle = a.numblocks * a.amplify.max(1) / 2;
    match a.fault {
        Fault::None => {}
        Fault::Corrupt => CORRUPT_AT.store(middle, Relaxed),
        Fault::Drop => DROP_AT.store(middle, Relaxed),
    }
    let load1 = check_load(a.force);
    let code = match a.mode {
        Mode::Proxy => run_proxy(&a, load1),
        _ => run_local(&a, load1),
    };
    std::process::exit(code);
}
