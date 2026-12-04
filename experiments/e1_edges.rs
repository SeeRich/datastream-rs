//! # E1: Edges
//!
//! Plan: `docs/research/04-design-synthesis-and-experiment-plan.md`, §3.1 (ground rules §3.0).
//! Run the matrix with `experiments/run_e1.sh` (it never builds; build first with
//! `RUSTFLAGS="-C target-cpu=native" cargo build --release --example e1_edges`).
//!
//! **Question.** Can one Waker-capable queue serve sync and async endpoints at v0.2 cost, and is
//! writing our own queue still justified?
//!
//! ## Hypotheses
//!
//! - **H1** Waker support (an `AtomicWaker` per cursor, a producer waker, the try/poll split)
//!   costs ≤ 3% of transport and ≤ 1% of real-read throughput versus `ring02`, thread to thread.
//! - **H2** Batched publish (one SeqCst `published` store and one sleeper check per 16 pushes)
//!   raises 1-consumer transport ≥ 15% over `ring3`, and 4 KiB × 4 with `--source recycle` ≥ 5%.
//! - **H3** Consumer-side producer wakes (wake once the cursors pass `wake_at`, low water 25%)
//!   replace v0.2's blind 20 µs sleeps: producer waits per second fall ≥ 10× at equal throughput.
//! - **H4** Off-the-shelf channels lose on fan-out: crossbeam with one channel per consumer is
//!   ≥ 30% slower on 4-consumer transport, tokio mpsc ≥ 2× slower; tokio broadcast is lossy and
//!   is only a reference for the cost of cloning on receive.
//! - **H5** Tokio-task consumers on ring v3 reach ≥ 90% of thread consumers on reads at 16 and
//!   64 KiB, ≥ 80% at 4 KiB, and ≥ 90% at 4 KiB with a 1–5 µs spin before returning Pending.
//! - **H6** Idle cost: ring v3 thread consumers match `ring02` under `Block` (~2% of a core for 4
//!   subscribers); tokio-task consumers cost about 0.
//!
//! ## Variants (`--edge`)
//!
//! - `ring02`: `src/ring.rs` through `#[path]`, unchanged, `WaitStrategy::Block { batch:
//!   --wake-batch, timeout: --park-timeout-us }`. Dropping the producer ends the stream.
//! - `ring3`: the local `ring3` module below, a copy of the v0.2 ring with the H1 changes. It
//!   publishes on every push.
//! - `ring3-batch`: `ring3` writing without publishing, `publish()` every `--publish-every`
//!   writes and before any wait (spin, park, Pending, cooperative yield, end of stream).
//! - `ring3-bytes`: `ring3-batch` plus byte accounting kept by the producer only (a cumulative
//!   byte count per slot, checked against `--hwm-bytes` on every write). `--hwm-bytes 0` makes
//!   the limit unbounded but keeps every accounting step, so it measures the pure overhead.
//! - `xbeam`: one `crossbeam_channel::bounded(depth)` per consumer; the producer sends a clone
//!   to each (the last one gets the original).
//! - `tokio-mpsc`: one `tokio::sync::mpsc::channel(depth)` per consumer, same cloning.
//! - `tokio-bcast`: one `tokio::sync::broadcast::channel(depth)`. Lossy: rows carry `lossy` and
//!   `lagged=` (blocks skipped by consumers).
//!
//! Endpoints: `--consumer thread|task` (task: `ring3*`, `tokio-mpsc`, `tokio-bcast`) and
//! `--producer thread|task` (task: `ring3*`, `tokio-mpsc`). A thread producer is the main
//! thread. Tasks run on a multi-thread tokio runtime with `--workers` threads (default
//! consumers + 1) named `e1-worker`.
//!
//! - Thread consumer on `ring3*`: `run_blocking`, i.e. `try_batch` while busy, crossbeam
//!   `Backoff` spin/yield when empty (as v0.2), then `poll_batch`'s waiting half (register a
//!   thread Waker, recheck) and park. The per-block closure is inlined into the read loop as in
//!   v0.2's `Subscriber::run` (checked in the disassembly: the loop calls only `bench::sum`).
//! - Task consumer on `ring3*`: a `poll_fn` loop calling `try_batch` until `--budget` blocks are
//!   done, then `wake_by_ref` + Pending (cooperative yield). On Empty it keeps calling
//!   `try_batch` for up to `--spin-us`, then falls back to `poll_batch` (registers, rechecks).
//! - Thread producer on `ring3*`: `try_write`; when full it publishes, spins/yields with the same
//!   crossbeam `Backoff` as v0.2's `producer_wait`, then `poll_ready` with a thread Waker and
//!   park. Task producer: `try_write`, stash on Full, `poll_ready(cx)` → Pending; yields after
//!   `--budget` writes.
//!
//! ## Flags
//!
//! ```text
//! --edge --consumer --producer --consumers N (4) --blocksize B (4096) --numblocks N (1000000)
//! --depth D (1024) --source pool|recycle --noread --pool-mib 64 --publish-every 16
//! --hwm-bytes 0 --wake-batch 64 --low-water 0.25 --spin-us 0 --budget 128
//! --workers W (consumers+1) --idle-ms 0 --force
//! additions: --park-timeout-us 1000 --pwake min|own --timeout-s 120
//! ```
//!
//! `--source pool` cycles pre-built blocks from a `--pool-mib` pool (keep it ≫ L3 so reads come
//! from DRAM); `recycle` writes every word of every block into a buffer reused once every
//! consumer is done with it (as `throughput_monitor --source recycle`). `--noread` skips
//! reading the payload (transport only). `--idle-ms T` streams `--numblocks`, flushes, then
//! measures the whole process's CPU while the queue sits empty for T ms.
//!
//! ## Output (exactly one line on stdout per run; diagnostics go to stderr)
//!
//! Throughput rows use `bench::report`: `consumers= block= depth= src=Mblk/s unique=GB/s
//! aggregate= ceiling= eff=` followed by the tag `exp=e1 variant=<edge> consumer= producer=
//! mode=read|noread source= ...`. `unique=` is the primary metric (`interleave.sh` picks
//! medians by it). Tag fields:
//!
//! - `blocks=`, `pool_mib=` (pool source), `wake_batch=` (ring02, ring3*), `low_water=`
//!   (ring3*), and `budget= workers= spin_us=` for task endpoints: with `bench::report`'s
//!   fields, enough to rerun the row from its line alone.
//! - `pwaits=` times the producer blocked. Thread producer: voluntary context switches of the
//!   producer thread during streaming (from `/proc/thread-self/status`), which counts v0.2's
//!   blind sleeps, ring3 parks and channel blocks the same way. Task producer: Pending returns
//!   (for tokio-mpsc these include tokio's coop-budget yields, as for its task consumers).
//!   `pwaits_per_s=` is the same per second of streaming (H3).
//! - `cwakes=` times consumers blocked, summed. Thread consumers: voluntary context switches.
//!   Task consumers: real Pending returns (after registering a Waker; for tokio channels this
//!   also counts tokio's own coop yields). `yields=` counts our cooperative budget yields.
//! - `invol=` involuntary context switches of producer and consumer threads (task endpoints:
//!   of the `e1-worker` threads). High values mean preemption: check load and `oversub`.
//! - `pcpu=` producer CPU in cores (thread producer; with a task producer and thread consumers,
//!   the workers' CPU). `ccpu=` consumer CPU in cores (thread consumers summed, or the workers).
//! - ring3 only: `pparks=` poll_ready Pending count, `pwoken=` consumer-side producer wakes,
//!   `cwoken=` producer-side consumer wakes, `ptimeouts=` producer safety-net park timeouts
//!   (always 0 in a printed row: non-zero means a lost wakeup or a > 100 ms stall, and fails
//!   the run), `pwake=`.
//! - `oversub` when busy threads exceed the physical cores; `lossy` for tokio-bcast; `load1=`.
//!
//! Idle rows (`--idle-ms`) are `exp=e1 mode=idle variant=... metric=<idle_cores> idle_cores=
//! idle_wakes_per_s= ...`: process CPU seconds over wall seconds during the idle window, and
//! voluntary context switches per second of all threads.
//!
//! ## Correctness checks (any failure: message on stderr, no result line, exit status 1)
//!
//! - Every consumer sees exactly `--numblocks` blocks (tokio-bcast: received + lagged).
//! - Per block, against the consumer's own expected sequence number: read mode checks the
//!   `bench::sum` of the block (pool block i sums to words·i; recycled block k to
//!   words·k + words(words-1)/2); noread mode checks the block's address against the pool
//!   (pool) or its first word (recycle). This catches loss, duplication, reordering and torn or
//!   stale buffers. tokio-bcast resynchronises after each `Lagged(n)`.
//! - Ownership at teardown: once the queue and every consumer are gone, every block the source
//!   still holds (pool, or recycle's in-flight list) must be its only handle.
//! - `ring3-bytes`: the producer's cumulative byte count equals blocks × block size; with
//!   `--hwm-bytes > 0`, no consumer ever lags by more than max(hwm, one block).
//! - ring3's thread producer: no park may run into its 100 ms safety timeout (`ptimeouts=0`).
//! - A watchdog exits with status 3 after `--timeout-s` (a hang is a failure, not a slow row).
//! - Hidden `--inject-fault` swaps two pool blocks after the expectations are fixed; every
//!   variant must then exit with status 1 (a self-test that the checks fire).
//!
//! ## Deviations from the plan (and why)
//!
//! 1. **Producer wake rule (`--pwake min`, default).** Plan (d): a consumer wakes the producer
//!    once *its own* cursor ≥ `wake_at`. With N > 1 lockstep consumers the fastest one would then
//!    wake the producer while the slowest still blocks it, costing up to N−1 premature wakeups
//!    per wait and biasing H3 against ring3. Default: when the consumer's own cursor has passed
//!    `wake_at`, it also checks (slow path only, after a SeqCst fence) that the *minimum* cursor
//!    has, at most once per producer wait (an epoch counter) on its hot path and always before it
//!    sleeps or leaves. The hot path is still one Acquire (plain) load of `producer_waiting` per
//!    cursor store. `--pwake own` is the literal plan rule, for comparison.
//! 2. **Wait counters from the kernel.** `ring02` is included unmodified and cannot be
//!    instrumented, so `pwaits`/`cwakes` for thread endpoints are voluntary context switches,
//!    which count blind sleeps, parks and channel blocks uniformly. ring3 also reports its own
//!    slow-path counters.
//! 3. **`--park-timeout-us` (added, default 1000 = v0.2's `Block` timeout).** It sets ring02's
//!    `Block` timeout and ring3 thread consumers' park timeout; `0` (ring3 only) parks with no
//!    timeout. v0.2's ~2% idle cost comes from that 1 ms timeout, which the waker protocol makes
//!    unnecessary (the producer flushes before it waits or idles), so H6 gets one extra row.
//! 4. **Producer safety net.** ring3's thread producer parks with a 100 ms timeout instead of
//!    hanging on a lost wakeup; any expiry (`ptimeouts=`) fails the run's checks, because the
//!    safety net would otherwise hide a protocol bug as a slow row.
//! 5. **When the producer starts waiting it wakes every sleeper with ≥ 1 pending block** (not
//!    only ≥ `wake_batch`): part of "publish before waiting", otherwise a consumer sleeping on
//!    fewer than `wake_batch` blocks could leave a waiting producer and itself both asleep.
//! 6. **Byte limit enforced, not only counted.** `--hwm-bytes > 0` works (admission by bytes,
//!    hysteresis by bytes, an oversized block is admitted into an empty queue) so the accounting
//!    can be checked; the matrix measures only `--hwm-bytes 0`, as planned.
//! 7. **Idle CPU from `/proc/self/task/*/schedstat` (ns).** The plan's `cpu_secs()` reads
//!    `/proc/self/stat`, whose 10 ms ticks cannot resolve ~0.02 cores over 1 s.
//! 8. **Start gate.** Consumers report ready (thread running, or task polled once) before the
//!    clock starts, so thread spawn and runtime start-up are not timed. The clock stops after
//!    every consumer has drained and exited, as in `throughput_monitor`.
//! 9. **Not in E1:** spare cursor slots, producer-mediated join, release/acquire and `take()`
//!    (E4/E2 scope). `experiments/common.rs` is not created: §3.0's snippet is the canonical
//!    copy, every experiment pastes it, and an uncompiled file would rot. The snippet is pasted
//!    here with the changes above.
//! 10. `tokio-bcast` also accepts `--consumer task`, and `--spin-us` is rejected unless the
//!     consumers are ring3 tasks, so rows cannot be mislabelled.
//! 11. **ring3's thread producer spins before it parks.** Plan (c) goes straight from Full to
//!     `poll_ready`. v0.2's producer spins/yields with crossbeam `Backoff` before each blind
//!     sleep, so ring3 keeps that spin and replaces only the sleep: H3 then isolates the blind
//!     sleep versus the consumer-side wake, instead of also removing the spin phase.
//! 12. **Task producers yield after `--budget` writes** (publishing first), like task consumers,
//!     so a producer task cannot starve consumer tasks that share its worker.
//! 13. **Run script.** `--numblocks` is sized per row (8 GiB of payload per read run; transport
//!     counts per edge and consumer count, from smoke rates) so a run streams for ~0.3–1 s,
//!     instead of the 1M default. It adds a validity-gate group (`throughput_monitor` vs
//!     `ring02`, interleaved, when that binary is built), `--pwake own` rows in the 4 KiB × 4 and
//!     64 KiB × 4 read groups, an idle row with `--park-timeout-us 0`, a task-consumer row with
//!     `--workers 4` (no spare worker) in the 4 KiB × 4 read group, and task-producer rows with
//!     `--workers 1` in the async-producer group. Reason for the last two: tokio wakes a parked
//!     worker on every cooperative yield (`wake_by_ref` during poll), so the plan's default
//!     consumers + 1 workers adds a futex wake per `--budget` blocks whenever a worker is idle
//!     (always, with a thread producer); the extra rows show how much of a gap that explains.
//! 14. **Idle settle.** The idle window starts 50 ms after streaming ends, so it measures
//!     steady-state idling, not the consumers draining the last `--depth` blocks.
//! 15. **AtomicWaker re-registration.** Plan (a) says a sync consumer registers once; with
//!     `atomic-waker`, `wake()` takes the Waker, so each sleep re-registers (one `Arc` clone of
//!     the thread Waker, on the sleep path only).

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), make_pool, single_core_ceiling, report

#[path = "../src/ring.rs"]
#[allow(dead_code)]
mod ring02; // the unmodified v0.2 ring

use std::collections::VecDeque;
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use crossbeam_utils::Backoff;
use datastream_rs::SharedBlock;
use tokio::runtime::Runtime;

type Block = Vec<u64>;
type Item = SharedBlock<Block>;

const WORKER: &str = "e1-worker";
/// ring3's thread producer parks at most this long; an expiry is counted (`ptimeouts=`).
const PRODUCER_SAFETY: Duration = Duration::from_millis(100);
/// Idle mode: pause between the end of streaming and the start of the idle window.
const IDLE_SETTLE: Duration = Duration::from_millis(50);

// =====================================================================================
// ring v3: the v0.2 ring plus Wakers, the try/poll split, batched publish, producer wakes
// =====================================================================================

/// A copy of `src/ring.rs` (v0.2) with the H1–H3 changes. The slot protocol (sequence numbers,
/// `published`, cursors stored every 16 items and before waiting, `reclaim`) is unchanged, so
/// the safety argument in `src/ring.rs` carries over. What changes:
///
/// - `Cursor` holds an `AtomicWaker` instead of a `Thread`; a sleeping subscriber registers a
///   Waker (a thread Waker for sync consumers), so threads and tasks share one protocol.
/// - Subscriber: `try_batch` (never registers), `poll_batch` (registers, sets `sleeping`,
///   increments `sleepers`, rechecks), `run_blocking` built on both.
/// - Producer: `try_write` (no publish, returns Full instead of waiting), `publish` (v0.2's
///   per-push tail in v0.2's order: SeqCst store, sleeper check, then `reclaim` every 16 items),
///   `poll_ready(cx)` (publishes, flushes, sets `wake_at` and `producer_waiting`, registers,
///   rechecks), `seal`. Publishing after every write therefore runs exactly v0.2's push, so
///   `ring3` vs `ring02` isolates the Waker changes (H1).
/// - Consumer-side producer wake: after each cursor store a consumer does one load of
///   `producer_waiting`; the slow path wakes the producer once the cursors pass `wake_at`.
///
/// Lost-wakeup argument for the producer waker: the producer stores `wake_at`, `epoch`, then
/// `producer_waiting = true`, issues a SeqCst fence and re-reads every cursor. A consumer stores
/// its cursor and, before it can sleep or leave, issues a SeqCst fence and reads
/// `producer_waiting`. By the fence rule one of them sees the other: either the producer sees
/// the room and does not wait, or the last consumer to pass `wake_at` sees the flag. Consumers
/// that pass `wake_at` while streaming see the flag at a later cursor store at the latest
/// (hot path, no fence), and in any case before they sleep: a waiting producer has published
/// everything, so every consumer eventually catches up and goes through its sleep path.
mod ring3 {
    use std::cell::UnsafeCell;
    use std::ops::ControlFlow;
    use std::sync::atomic::{fence, AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use atomic_waker::AtomicWaker;
    use crossbeam_utils::{Backoff, CachePadded};

    pub const GONE: usize = usize::MAX;
    /// As v0.2: subscribers store their cursor every 16 items and before waiting.
    const RELEASE_EVERY: usize = 16;

    /// Payload size for byte accounting (`ring3-bytes`).
    pub trait ByteLen {
        fn byte_len(&self) -> usize;
    }

    struct Slot<T>(UnsafeCell<Option<T>>);

    struct Cursor {
        next: AtomicUsize,
        sleeping: AtomicBool,
        waker: AtomicWaker,
    }

    /// Written by the producer only on its slow path; read by consumers after cursor stores.
    struct ProducerWait {
        waiting: AtomicBool,
        wake_at: AtomicUsize,
        epoch: AtomicUsize,
        waker: AtomicWaker,
    }

    /// Slow-path counters only.
    #[derive(Default)]
    struct Counters {
        producer_woken: AtomicUsize,
        consumer_woken: AtomicUsize,
    }

    struct Ring<T> {
        slots: Box<[CachePadded<Slot<T>>]>,
        mask: usize,
        release_mask: usize,
        wake_batch: usize,
        own_cursor_wake: bool,
        closed: AtomicBool,
        published: CachePadded<AtomicUsize>,
        sleepers: CachePadded<AtomicUsize>,
        pw: CachePadded<ProducerWait>,
        cursors: Box<[CachePadded<Cursor>]>,
        counters: CachePadded<Counters>,
    }

    // SAFETY: as v0.2: items are moved in by the producer (T: Send) and read through `&T` by
    // several subscriber threads at once (T: Sync); slot access follows the v0.2 protocol.
    unsafe impl<T: Send + Sync> Sync for Ring<T> {}

    impl<T> Ring<T> {
        fn min_cursor(&self) -> usize {
            self.cursors
                .iter()
                .map(|c| c.next.load(Ordering::Acquire))
                .min()
                .unwrap_or(GONE)
        }

        /// Wakes sleeping subscribers that have at least `batch` items waiting (as v0.2).
        fn wake(&self, published: usize, batch: usize) {
            for cursor in self.cursors.iter() {
                if !cursor.sleeping.load(Ordering::Relaxed) {
                    continue;
                }
                let next = cursor.next.load(Ordering::Relaxed);
                if next != GONE
                    && published.saturating_sub(next) >= batch
                    && cursor.sleeping.swap(false, Ordering::SeqCst)
                {
                    self.counters.consumer_woken.fetch_add(1, Ordering::Relaxed);
                    cursor.waker.wake();
                }
            }
        }
    }

    pub struct Config {
        pub capacity: usize,
        pub subscribers: usize,
        pub wake_batch: usize,
        pub low_water: f64,
        /// 0: no byte limit (accounting still runs when `BYTES`).
        pub hwm_bytes: usize,
        /// The plan's literal rule: a consumer wakes the producer on its own cursor alone.
        pub own_cursor_wake: bool,
    }

    pub fn ring<T, const BYTES: bool>(cfg: &Config) -> (Producer<T, BYTES>, Vec<Subscriber<T>>) {
        let capacity = cfg.capacity.max(2).next_power_of_two();
        let ring = Arc::new(Ring {
            slots: (0..capacity)
                .map(|_| CachePadded::new(Slot(UnsafeCell::new(None))))
                .collect(),
            mask: capacity - 1,
            release_mask: RELEASE_EVERY.min(capacity / 2) - 1,
            wake_batch: cfg.wake_batch.clamp(1, capacity / 2),
            own_cursor_wake: cfg.own_cursor_wake,
            closed: AtomicBool::new(false),
            published: CachePadded::new(AtomicUsize::new(0)),
            sleepers: CachePadded::new(AtomicUsize::new(0)),
            pw: CachePadded::new(ProducerWait {
                waiting: AtomicBool::new(false),
                wake_at: AtomicUsize::new(0),
                epoch: AtomicUsize::new(0),
                waker: AtomicWaker::new(),
            }),
            cursors: (0..cfg.subscribers)
                .map(|_| {
                    CachePadded::new(Cursor {
                        next: AtomicUsize::new(0),
                        sleeping: AtomicBool::new(false),
                        waker: AtomicWaker::new(),
                    })
                })
                .collect(),
            counters: CachePadded::new(Counters::default()),
        });
        let subs = (0..cfg.subscribers)
            .map(|index| Subscriber {
                ring: Arc::clone(&ring),
                index,
                next: 0,
                registered: false,
                checked_epoch: 0,
                pending: 0,
                max_lag: 0,
            })
            .collect();
        let low_water = cfg.low_water.clamp(0.0, 1.0);
        let hwm = if BYTES && cfg.hwm_bytes > 0 {
            cfg.hwm_bytes
        } else {
            usize::MAX
        };
        let producer = Producer {
            ring,
            next: 0,
            published: 0,
            min_cursor: 0,
            reclaimed: 0,
            reclaim_due: RELEASE_EVERY.min(capacity / 2),
            sealed: false,
            need_slots: ((capacity as f64 * low_water).round() as usize).clamp(1, capacity),
            cum: if BYTES {
                vec![0; capacity].into_boxed_slice()
            } else {
                Box::new([])
            },
            pushed_bytes: 0,
            hwm,
            low_target: if hwm == usize::MAX {
                usize::MAX
            } else {
                ((1.0 - low_water) * hwm as f64) as usize
            },
            pending: 0,
        };
        (producer, subs)
    }

    pub enum PushError<T> {
        Full(T),
        Closed(T),
    }

    /// Every subscriber has gone away.
    #[derive(Debug)]
    pub struct Closed;

    enum Room {
        Yes,
        Full,
        Closed,
    }

    pub struct Producer<T, const BYTES: bool> {
        ring: Arc<Ring<T>>,
        next: usize,
        /// The last value stored to `ring.published`.
        published: usize,
        /// Cached minimum cursor; refreshed by `reclaim` (every 16 items, in `publish`) and
        /// when full.
        min_cursor: usize,
        reclaimed: usize,
        /// `publish` reclaims once `next` reaches this (every `RELEASE_EVERY` items, as v0.2).
        reclaim_due: usize,
        sealed: bool,
        /// Free slots required before a consumer wakes a waiting producer (low water).
        need_slots: usize,
        /// `BYTES`: `cum[s & mask]` = bytes pushed before item `s`, for `s` in `[next-cap, next)`.
        cum: Box<[usize]>,
        pushed_bytes: usize,
        hwm: usize,
        /// In-flight bytes at which a consumer wakes a producer waiting on the byte limit.
        low_target: usize,
        /// poll_ready returned Pending.
        pending: u64,
    }

    impl<T: ByteLen, const BYTES: bool> Producer<T, BYTES> {
        /// Writes `value` without publishing it. Never waits.
        #[inline]
        pub fn try_write(&mut self, value: T) -> Result<(), PushError<T>> {
            let seq = self.next;
            let mask = self.ring.mask;
            let bytes = if BYTES { value.byte_len() } else { 0 };
            if seq >= self.min_cursor.saturating_add(mask + 1) || (BYTES && self.over_hwm(bytes)) {
                match self.refresh(bytes) {
                    Room::Yes => {}
                    Room::Full => return Err(PushError::Full(value)),
                    Room::Closed => return Err(PushError::Closed(value)),
                }
            }
            // SAFETY: every active subscriber is past item `seq - capacity` (checked with
            // Acquire loads), so nobody holds a reference into this slot (v0.2 argument).
            unsafe { *self.ring.slots[seq & mask].0.get() = Some(value) };
            if BYTES {
                self.cum[seq & mask] = self.pushed_bytes;
                self.pushed_bytes += bytes;
            }
            self.next = seq + 1;
            self.reclaimed = self.reclaimed.max(self.next.saturating_sub(mask + 1));
            // No reclaim here: v0.2 publishes first and reclaims after, so `publish` does it.
            Ok(())
        }
    }

    impl<T, const BYTES: bool> Producer<T, BYTES> {
        #[inline]
        fn in_flight_bytes(&self) -> usize {
            let released = if self.min_cursor >= self.next {
                self.pushed_bytes
            } else {
                self.cum[self.min_cursor & self.ring.mask]
            };
            self.pushed_bytes - released
        }

        /// A block that does not fit under the limit; an empty queue admits anything.
        #[inline]
        fn over_hwm(&self, bytes: usize) -> bool {
            let in_flight = self.in_flight_bytes();
            in_flight != 0 && in_flight.saturating_add(bytes) > self.hwm
        }

        fn refresh(&mut self, bytes: usize) -> Room {
            let min = self.ring.min_cursor();
            if min == GONE {
                return Room::Closed;
            }
            self.min_cursor = min;
            let capacity = self.ring.mask + 1;
            if self.next >= min + capacity || (BYTES && self.over_hwm(bytes)) {
                Room::Full
            } else {
                Room::Yes
            }
        }

        /// As v0.2: drops every item all subscribers are done with.
        fn reclaim(&mut self) {
            let ring = &*self.ring;
            let min = ring.min_cursor();
            if min == GONE {
                return;
            }
            self.min_cursor = min;
            while self.reclaimed < min {
                // SAFETY: every active subscriber is past this item (Acquire loads above).
                unsafe { *ring.slots[self.reclaimed & ring.mask].0.get() = None };
                self.reclaimed += 1;
            }
        }

        /// Makes every written item visible and wakes sleepers with ≥ `wake_batch` pending,
        /// then reclaims once at least `RELEASE_EVERY` items were written since the last
        /// reclaim. Exactly v0.2's per-push sequence (publish, wake check, reclaim every 16), in
        /// the same order, but callable once per batch. Publishing every push reclaims at the
        /// same sequence numbers as v0.2 (`next & release_mask == 0`).
        #[inline]
        pub fn publish(&mut self) {
            if self.published != self.next {
                self.published = self.next;
                let ring = &*self.ring;
                // SeqCst pairs with the subscriber's sleeping/sleepers/published sequence.
                ring.published.store(self.next, Ordering::SeqCst);
                if ring.sleepers.load(Ordering::SeqCst) > 0 {
                    ring.wake(self.next, ring.wake_batch);
                }
                if self.next >= self.reclaim_due {
                    self.reclaim_due = (self.next | ring.release_mask) + 1;
                    self.reclaim();
                }
            }
        }

        #[inline]
        pub fn unpublished(&self) -> usize {
            self.next - self.published
        }

        /// Publishes and wakes every sleeper with anything pending (before waiting or idling).
        pub fn flush(&mut self) {
            self.publish();
            self.ring.wake(self.next, 1);
        }

        /// Ready once a block of `bytes` fits. Publishes and flushes first; otherwise sets
        /// `wake_at` (low-water hysteresis), registers `cx`, and rechecks before Pending.
        pub fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
            bytes: usize,
        ) -> Poll<Result<(), Closed>> {
            self.flush();
            match self.refresh(bytes) {
                Room::Yes => return Poll::Ready(Ok(())),
                Room::Closed => return Poll::Ready(Err(Closed)),
                Room::Full => {}
            }
            let wake_at = self.wake_at(bytes);
            let pw = &self.ring.pw;
            pw.waker.register(cx.waker());
            pw.wake_at.store(wake_at, Ordering::Relaxed);
            pw.epoch.store(
                pw.epoch.load(Ordering::Relaxed).wrapping_add(1),
                Ordering::Relaxed,
            );
            pw.waiting.store(true, Ordering::SeqCst); // Release: wake_at/epoch before the flag
            fence(Ordering::SeqCst);
            match self.refresh(bytes) {
                Room::Full => {
                    self.pending += 1;
                    Poll::Pending
                }
                room => {
                    // A consumer may have swapped the flag and woken us already: harmless.
                    self.ring.pw.waiting.store(false, Ordering::Relaxed);
                    Poll::Ready(match room {
                        Room::Closed => Err(Closed),
                        _ => Ok(()),
                    })
                }
            }
        }

        /// The cursor value at which the binding limit has `low_water` of room again.
        fn wake_at(&self, bytes: usize) -> usize {
            let cap = self.ring.mask + 1;
            let mut at = 0;
            if self.next >= self.min_cursor + cap {
                at = self.next - cap + self.need_slots;
            }
            if BYTES && self.over_hwm(bytes) {
                let target = self.low_target.min(self.hwm.saturating_sub(bytes));
                let mut s = self.min_cursor + 1;
                while s < self.next && self.pushed_bytes - self.cum[s & self.ring.mask] > target {
                    s += 1;
                }
                at = at.max(s);
            }
            at
        }

        /// Ends the stream: publishes the rest, closes, wakes every sleeper.
        pub fn seal(&mut self) {
            if self.sealed {
                return;
            }
            self.sealed = true;
            self.publish();
            self.ring.closed.store(true, Ordering::SeqCst);
            // `wake` loads `sleeping` with Relaxed: the fence makes this store/load pair a full
            // Dekker with the subscriber's sleeping store, fence, closed load (v0.2 relies on
            // x86 here; a missed wake would hang a consumer parked with no timeout).
            fence(Ordering::SeqCst);
            self.ring.wake(self.next, 0);
        }

        pub fn pushed_bytes(&self) -> usize {
            self.pushed_bytes
        }
        pub fn pending(&self) -> u64 {
            self.pending
        }
        pub fn producer_woken(&self) -> usize {
            self.ring.counters.producer_woken.load(Ordering::Relaxed)
        }
        pub fn consumer_woken(&self) -> usize {
            self.ring.counters.consumer_woken.load(Ordering::Relaxed)
        }
    }

    impl<T, const BYTES: bool> Drop for Producer<T, BYTES> {
        fn drop(&mut self) {
            self.seal();
        }
    }

    pub enum Batch {
        Items(usize),
        Empty,
        Closed,
    }

    pub struct Subscriber<T> {
        ring: Arc<Ring<T>>,
        index: usize,
        next: usize,
        /// Counted in `sleepers` with `sleeping` set; undone on the next call.
        registered: bool,
        checked_epoch: usize,
        pending: u64,
        max_lag: usize,
    }

    /// One load of `producer_waiting` after each cursor store (plan note (d)).
    #[inline(always)]
    fn after_store<T>(ring: &Ring<T>, next: usize, checked: &mut usize) {
        if ring.pw.waiting.load(Ordering::Acquire) {
            producer_wake_check(ring, next, checked, false);
        }
    }

    #[cold]
    #[inline(never)]
    fn producer_wake_check<T>(ring: &Ring<T>, next: usize, checked: &mut usize, sleeping: bool) {
        let pw = &ring.pw;
        let epoch = pw.epoch.load(Ordering::Relaxed);
        if !sleeping && epoch == *checked {
            return;
        }
        let wake_at = pw.wake_at.load(Ordering::Relaxed);
        if next < wake_at {
            return;
        }
        *checked = epoch;
        if !ring.own_cursor_wake {
            if !sleeping {
                fence(Ordering::SeqCst); // the sleep path has fenced already
            }
            if ring.min_cursor() < wake_at {
                return; // a slower consumer will wake it when it passes wake_at
            }
        }
        if pw.waiting.swap(false, Ordering::SeqCst) {
            ring.counters.producer_woken.fetch_add(1, Ordering::Relaxed);
            pw.waker.wake();
        }
    }

    impl<T> Subscriber<T> {
        /// Calls `f` on up to `max` available items. Never registers a Waker.
        #[inline]
        pub fn try_batch(&mut self, max: usize, mut f: impl FnMut(&T) -> ControlFlow<()>) -> Batch {
            if self.registered {
                self.unregister();
            }
            let ring = &*self.ring;
            let start = self.next;
            let available = ring.published.load(Ordering::Acquire);
            if available == start {
                if ring.closed.load(Ordering::Acquire)
                    && ring.published.load(Ordering::Acquire) == start
                {
                    return Batch::Closed;
                }
                return Batch::Empty;
            }
            self.max_lag = self.max_lag.max(available - start);
            let end = if available - start > max {
                start + max
            } else {
                available
            };
            let cursor = &ring.cursors[self.index];
            let mut next = start;
            while next < end {
                // SAFETY: `next < published` (Acquire), so the slot is written, and the producer
                // will not overwrite it until our cursor moves past `next` (v0.2 argument).
                let flow = unsafe {
                    f((*ring.slots[next & ring.mask].0.get())
                        .as_ref()
                        .unwrap_unchecked())
                };
                next += 1;
                if flow.is_break() {
                    break;
                }
                if next & ring.release_mask == 0 {
                    cursor.next.store(next, Ordering::Release);
                    after_store(ring, next, &mut self.checked_epoch);
                }
            }
            self.next = next;
            cursor.next.store(next, Ordering::Release);
            after_store(ring, next, &mut self.checked_epoch);
            Batch::Items(next - start)
        }

        /// `try_batch`, but when empty registers `cx`, sets `sleeping`, increments `sleepers`,
        /// checks the producer waker, and rechecks before returning Pending.
        pub fn poll_batch(
            &mut self,
            cx: &mut Context<'_>,
            max: usize,
            mut f: impl FnMut(&T) -> ControlFlow<()>,
        ) -> Poll<Batch> {
            match self.try_batch(max, &mut f) {
                Batch::Empty => {}
                b => return Poll::Ready(b),
            }
            if self.poll_wait(cx).is_pending() {
                return Poll::Pending;
            }
            match self.try_batch(max, f) {
                Batch::Empty => {
                    // Unreachable (published moved or closed was seen); stay live regardless.
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                b => Poll::Ready(b),
            }
        }

        /// The waiting half of `poll_batch`, for a caller that just saw `Batch::Empty`:
        /// registers `cx`, sets `sleeping`, increments `sleepers`, checks the producer waker,
        /// and rechecks. Pending: sleep until woken. Ready: items or the end arrived meanwhile;
        /// the next `try_batch` takes them (and undoes the registration).
        #[cold]
        #[inline(never)]
        fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
            let ring = &*self.ring;
            let cursor = &ring.cursors[self.index];
            cursor.waker.register(cx.waker());
            cursor.sleeping.store(true, Ordering::SeqCst);
            ring.sleepers.fetch_add(1, Ordering::SeqCst);
            self.registered = true;
            fence(Ordering::SeqCst);
            if ring.pw.waiting.load(Ordering::Relaxed) {
                producer_wake_check(ring, self.next, &mut self.checked_epoch, true);
            }
            if ring.published.load(Ordering::SeqCst) == self.next
                && !ring.closed.load(Ordering::SeqCst)
            {
                self.pending += 1;
                return Poll::Pending;
            }
            Poll::Ready(())
        }

        /// Thread loop: `try_batch` while busy, crossbeam `Backoff` when empty (as v0.2), then
        /// `poll_batch`'s waiting half with `waker` (which must unpark this thread) and park.
        ///
        /// `try_batch` has exactly one call site here, so the per-item closure is inlined into
        /// the read loop as in v0.2's `Subscriber::run`. (Calling `poll_batch(.., &mut f)` here
        /// too instantiated the closure at three sites and LLVM outlined it: one extra call per
        /// item that `ring02` does not pay, which biases H1.)
        pub fn run_blocking(
            &mut self,
            waker: &Waker,
            park_timeout: Option<Duration>,
            mut f: impl FnMut(&T) -> ControlFlow<()>,
        ) {
            let mut cx = Context::from_waker(waker);
            let backoff = Backoff::new();
            loop {
                match self.try_batch(usize::MAX, &mut f) {
                    Batch::Items(_) => backoff.reset(),
                    Batch::Closed => return,
                    Batch::Empty => {
                        if !backoff.is_completed() {
                            backoff.snooze();
                        } else if self.poll_wait(&mut cx).is_pending() {
                            match park_timeout {
                                Some(t) => std::thread::park_timeout(t),
                                None => std::thread::park(),
                            }
                        }
                    }
                }
            }
        }

        #[cold]
        #[inline(never)]
        fn unregister(&mut self) {
            self.registered = false;
            let ring = &*self.ring;
            ring.sleepers.fetch_sub(1, Ordering::SeqCst);
            ring.cursors[self.index]
                .sleeping
                .store(false, Ordering::Relaxed);
        }

        /// Real Pending returns from `poll_batch`.
        pub fn pending(&self) -> u64 {
            self.pending
        }
        /// Largest backlog (published − next) seen at the start of a batch, in items.
        pub fn max_lag(&self) -> usize {
            self.max_lag
        }
    }

    impl<T> Drop for Subscriber<T> {
        fn drop(&mut self) {
            if self.registered {
                self.unregister();
            }
            let ring = &*self.ring;
            // Done reading: stop holding the producer back, and wake it if it waits on us.
            ring.cursors[self.index].next.store(GONE, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            if ring.pw.waiting.swap(false, Ordering::SeqCst) {
                ring.pw.waker.wake();
            }
        }
    }
}

impl ring3::ByteLen for Item {
    #[inline]
    fn byte_len(&self) -> usize {
        self.len() * std::mem::size_of::<u64>()
    }
}

// =====================================================================================
// Helpers (the §3.0 snippet, adapted; see deviations 2 and 7)
// =====================================================================================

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

/// Wraps a future and counts how often it returned Pending.
async fn counted<F: Future>(fut: F, pending: &mut u64) -> F::Output {
    let mut fut = pin!(fut);
    std::future::poll_fn(|cx| {
        let r = fut.as_mut().poll(cx);
        if r.is_pending() {
            *pending += 1;
        }
        r
    })
    .await
}

/// Kernel per-thread counters: voluntary / involuntary context switches, CPU time (ns).
#[derive(Clone, Copy, Debug, Default)]
struct ThreadStats {
    vol: u64,
    invol: u64,
    cpu_ns: u64,
}

impl ThreadStats {
    fn read(dir: &std::path::Path) -> Self {
        let status = std::fs::read_to_string(dir.join("status")).unwrap_or_default();
        let field = |key: &str| {
            status
                .lines()
                .find_map(|l| l.strip_prefix(key))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        };
        let cpu_ns = std::fs::read_to_string(dir.join("schedstat"))
            .ok()
            .and_then(|s| s.split_whitespace().next()?.parse().ok())
            .unwrap_or(0);
        Self {
            vol: field("voluntary_ctxt_switches:"),
            invol: field("nonvoluntary_ctxt_switches:"),
            cpu_ns,
        }
    }
    fn current() -> Self {
        Self::read(std::path::Path::new("/proc/thread-self"))
    }
    fn since(self, earlier: Self) -> Self {
        Self {
            vol: self.vol.saturating_sub(earlier.vol),
            invol: self.invol.saturating_sub(earlier.invol),
            cpu_ns: self.cpu_ns.saturating_sub(earlier.cpu_ns),
        }
    }
    fn add(self, o: Self) -> Self {
        Self {
            vol: self.vol + o.vol,
            invol: self.invol + o.invol,
            cpu_ns: self.cpu_ns + o.cpu_ns,
        }
    }
}

/// Sum over this process's threads (only those named `name`, if given).
fn threads_stats(name: Option<&str>) -> ThreadStats {
    let mut total = ThreadStats::default();
    if let Ok(dir) = std::fs::read_dir("/proc/self/task") {
        for entry in dir.flatten() {
            let path = entry.path();
            if let Some(name) = name {
                let comm = std::fs::read_to_string(path.join("comm")).unwrap_or_default();
                if comm.trim_end() != name {
                    continue;
                }
            }
            total = total.add(ThreadStats::read(&path));
        }
    }
    total
}

fn physical_cores() -> usize {
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("cpu cores"))
                .and_then(|v| v.trim_start_matches([' ', '\t', ':']).trim().parse().ok())
        })
        .unwrap_or_else(|| thread::available_parallelism().map_or(1, |n| (n.get() / 2).max(1)))
}

fn start_watchdog(secs: u64) {
    if secs == 0 {
        return;
    }
    thread::Builder::new()
        .name("e1-watchdog".into())
        .spawn(move || {
            thread::sleep(Duration::from_secs(secs));
            eprintln!("e1: CHECK FAILED: watchdog: run exceeded {secs} s (hang?)");
            std::process::exit(3);
        })
        .expect("spawn watchdog");
}

fn fail(msg: &str) -> ! {
    eprintln!("e1: CHECK FAILED: {msg}");
    std::process::exit(1);
}

// =====================================================================================
// CLI
// =====================================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Edge {
    #[value(name = "ring02")]
    Ring02,
    #[value(name = "ring3")]
    Ring3,
    #[value(name = "ring3-batch")]
    Ring3Batch,
    #[value(name = "ring3-bytes")]
    Ring3Bytes,
    #[value(name = "xbeam")]
    Xbeam,
    #[value(name = "tokio-mpsc")]
    TokioMpsc,
    #[value(name = "tokio-bcast")]
    TokioBcast,
}

impl Edge {
    fn name(self) -> &'static str {
        match self {
            Edge::Ring02 => "ring02",
            Edge::Ring3 => "ring3",
            Edge::Ring3Batch => "ring3-batch",
            Edge::Ring3Bytes => "ring3-bytes",
            Edge::Xbeam => "xbeam",
            Edge::TokioMpsc => "tokio-mpsc",
            Edge::TokioBcast => "tokio-bcast",
        }
    }
    fn is_ring3(self) -> bool {
        matches!(self, Edge::Ring3 | Edge::Ring3Batch | Edge::Ring3Bytes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Endpoint {
    Thread,
    Task,
}

impl Endpoint {
    fn name(self) -> &'static str {
        match self {
            Endpoint::Thread => "thread",
            Endpoint::Task => "task",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SourceKind {
    /// Pre-built blocks cycled from a pool (never written)
    Pool,
    /// Every word written into a buffer reused once every consumer is done with it
    Recycle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PWake {
    /// Wake the producer once the minimum cursor passes wake_at (default; deviation 1)
    Min,
    /// Wake the producer once the waking consumer's own cursor passes wake_at (plan text)
    Own,
}

#[derive(Parser, Debug)]
#[command(about = "E1: edges (see the doc comment at the top of experiments/e1_edges.rs)")]
struct Args {
    /// Queue under test
    #[arg(long, value_enum, default_value_t = Edge::Ring3)]
    edge: Edge,
    /// Consumers run as OS threads or as tokio tasks
    #[arg(long, value_enum, default_value_t = Endpoint::Thread)]
    consumer: Endpoint,
    /// The producer runs on the main thread or as a tokio task
    #[arg(long, value_enum, default_value_t = Endpoint::Thread)]
    producer: Endpoint,
    /// Number of consumers; every block goes to all of them
    #[arg(long, default_value_t = 4)]
    consumers: usize,
    /// Block size in bytes (rounded down to a multiple of 8)
    #[arg(long, default_value_t = 4096)]
    blocksize: usize,
    /// Blocks to stream
    #[arg(long, default_value_t = 1_000_000)]
    numblocks: u64,
    /// Queue capacity in blocks (per consumer for xbeam and tokio-mpsc)
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Where blocks come from
    #[arg(long, value_enum, default_value_t = SourceKind::Pool)]
    source: SourceKind,
    /// Do not read the payload (transport only)
    #[arg(long)]
    noread: bool,
    /// Pool size for --source pool, in MiB (keep it well above L3)
    #[arg(long, default_value_t = 64)]
    pool_mib: usize,
    /// ring3-batch / ring3-bytes: publish once per this many writes
    #[arg(long, default_value_t = 16)]
    publish_every: usize,
    /// ring3-bytes: in-flight byte limit (0 = unbounded, accounting still runs)
    #[arg(long, default_value_t = 0)]
    hwm_bytes: usize,
    /// Wake a sleeping consumer once this many blocks wait for it (ring02, ring3*)
    #[arg(long, default_value_t = 64)]
    wake_batch: usize,
    /// ring3*: wake a waiting producer once this fraction of the queue is free
    #[arg(long, default_value_t = 0.25)]
    low_water: f64,
    /// ring3* task consumers: keep polling this long (µs) on Empty before registering
    #[arg(long, default_value_t = 0.0)]
    spin_us: f64,
    /// Task endpoints: blocks per poll before a cooperative yield
    #[arg(long, default_value_t = 128)]
    budget: usize,
    /// Tokio worker threads (default: consumers + 1)
    #[arg(long)]
    workers: Option<usize>,
    /// Measure idle CPU for this many ms after streaming (0 = throughput run)
    #[arg(long, default_value_t = 0)]
    idle_ms: u64,
    /// Measure even if load1 > 1.5
    #[arg(long)]
    force: bool,
    /// Consumer park timeout in µs (ring02 Block timeout; ring3 thread consumers, 0 = none)
    #[arg(long, default_value_t = 1000)]
    park_timeout_us: u64,
    /// ring3*: which cursor decides when a consumer wakes the waiting producer
    #[arg(long, value_enum, default_value_t = PWake::Min)]
    pwake: PWake,
    /// Exit with status 3 if the run takes longer than this (0 = never)
    #[arg(long, default_value_t = 120)]
    timeout_s: u64,
    /// Self-test of the checks: swap two pool blocks after the expectations are fixed, so every
    /// variant must fail with exit status 1 (pool source only)
    #[arg(long, hide = true)]
    inject_fault: bool,
}

impl Args {
    fn validate(&self) -> Result<(), String> {
        if self.consumers == 0 || self.numblocks == 0 || self.blocksize < 8 || self.depth < 2 {
            return Err(
                "need --consumers ≥ 1, --numblocks ≥ 1, --blocksize ≥ 8, --depth ≥ 2".into(),
            );
        }
        if self.publish_every == 0 || self.budget == 0 || !(0.0..=1.0).contains(&self.low_water) {
            return Err("need --publish-every ≥ 1, --budget ≥ 1, 0 ≤ --low-water ≤ 1".into());
        }
        if self.consumer == Endpoint::Task && matches!(self.edge, Edge::Ring02 | Edge::Xbeam) {
            return Err(format!(
                "--consumer task is not available for {}",
                self.edge.name()
            ));
        }
        if self.producer == Endpoint::Task
            && !(self.edge.is_ring3() || self.edge == Edge::TokioMpsc)
        {
            return Err(format!(
                "--producer task is not available for {}",
                self.edge.name()
            ));
        }
        if self.idle_ms > 0 && self.producer == Endpoint::Task {
            return Err("--idle-ms needs --producer thread".into());
        }
        if self.edge == Edge::Ring02 && self.park_timeout_us == 0 {
            return Err(
                "ring02 needs --park-timeout-us > 0 (v0.2 Block always has a timeout)".into(),
            );
        }
        if self.hwm_bytes > 0 && self.edge != Edge::Ring3Bytes {
            return Err("--hwm-bytes applies to ring3-bytes only".into());
        }
        if self.spin_us > 0.0 && !(self.edge.is_ring3() && self.consumer == Endpoint::Task) {
            return Err("--spin-us applies to ring3* task consumers only".into());
        }
        if self.workers == Some(0) {
            return Err("--workers must be ≥ 1".into());
        }
        Ok(())
    }

    fn workers(&self) -> usize {
        self.workers.unwrap_or(self.consumers + 1)
    }

    /// Busy threads while streaming: compared with the physical cores for the `oversub` label.
    fn busy_threads(&self) -> usize {
        let producer_thread = usize::from(self.producer == Endpoint::Thread);
        match self.consumer {
            Endpoint::Thread => self.consumers + 1,
            Endpoint::Task => {
                let tasks = self.consumers + usize::from(self.producer == Endpoint::Task);
                tasks.min(self.workers()) + producer_thread
            }
        }
    }

    fn park_timeout(&self) -> Option<Duration> {
        (self.park_timeout_us > 0).then(|| Duration::from_micros(self.park_timeout_us))
    }
}

// =====================================================================================
// Block source and per-consumer checks
// =====================================================================================

/// Writes every word of a block (as `throughput_monitor`): word j of block k is k + j.
#[inline(never)]
fn fill(block: &mut [u64], seed: u64) {
    for (j, x) in block.iter_mut().enumerate() {
        *x = seed.wrapping_add(j as u64);
    }
}

struct Source {
    kind: SourceKind,
    words: usize,
    pool: Vec<Item>,
    idx: usize,
    /// Recycle: every block pushed and not yet reused, oldest first.
    pushed: VecDeque<Item>,
    allocations: usize,
}

impl Source {
    fn new(kind: SourceKind, words: usize, pool_bytes: usize) -> Self {
        let pool = if kind == SourceKind::Pool {
            bench::make_pool(pool_bytes, words * 8)
                .into_iter()
                .map(SharedBlock::new)
                .collect()
        } else {
            Vec::new()
        };
        Self {
            kind,
            words,
            pool,
            idx: 0,
            pushed: VecDeque::new(),
            allocations: 0,
        }
    }

    fn allocate(&mut self, seed: u64) -> Block {
        self.allocations += 1;
        let mut block = Vec::with_capacity(self.words);
        block.extend((0..self.words as u64).map(|j| seed.wrapping_add(j)));
        block
    }

    /// Block number `k` (0-based) of the stream.
    #[inline]
    fn next(&mut self, k: u64) -> Item {
        match self.kind {
            SourceKind::Pool => {
                let b = self.pool[self.idx].clone();
                self.idx += 1;
                if self.idx == self.pool.len() {
                    self.idx = 0;
                }
                b
            }
            SourceKind::Recycle => {
                // The oldest block is reusable once ours is the only handle left.
                let block = match self.pushed.pop_front().map(SharedBlock::try_into_writable) {
                    Some(Ok(mut buffer)) => {
                        fill(&mut buffer, k);
                        buffer.freeze()
                    }
                    Some(Err(busy)) => {
                        self.pushed.push_front(busy);
                        SharedBlock::new(self.allocate(k))
                    }
                    None => SharedBlock::new(self.allocate(k)),
                };
                self.pushed.push_back(block.clone());
                block
            }
        }
    }

    /// Ownership check after teardown: how many held blocks are still shared with someone.
    fn still_shared(&mut self) -> usize {
        std::mem::take(&mut self.pool)
            .into_iter()
            .chain(std::mem::take(&mut self.pushed))
            .filter_map(|b| b.try_into_writable().err())
            .count()
    }
}

/// How fast the recycle source makes blocks with nothing downstream, in GB/s (best of 3); the
/// ceiling for `--source recycle` rows (as `throughput_monitor`'s `producer_alone`).
fn producer_alone(words: usize) -> f64 {
    const HELD: usize = 32;
    let count = ((1usize << 30) / (words * 8)).max(4 * HELD);
    let mut best = Duration::MAX;
    for _ in 0..3 {
        let mut src = Source::new(SourceKind::Recycle, words, 0);
        let mut in_flight = VecDeque::with_capacity(HELD + 1);
        let t = Instant::now();
        for k in 0..count as u64 {
            in_flight.push_back(src.next(k));
            if in_flight.len() > HELD {
                in_flight.pop_front();
            }
        }
        best = best.min(t.elapsed());
    }
    (count * words * 8) as f64 / best.as_secs_f64() / 1e9
}

/// Per-consumer verification against the consumer's own expected sequence number.
struct Checker {
    kind: SourceKind,
    read: bool,
    words: u64,
    /// words·(words−1)/2: the sum of the `j` terms of a recycled block.
    tri: u64,
    /// Address of each pool block's payload header (noread, pool).
    addrs: Arc<Vec<usize>>,
    pool_len: usize,
    count: u64,
    idx: usize,
    errors: u64,
    first_error: Option<u64>,
    lagged: u64,
}

impl Checker {
    fn new(src: &Source, read: bool, addrs: &Arc<Vec<usize>>) -> Self {
        let words = src.words as u64;
        Self {
            kind: src.kind,
            read,
            words,
            tri: words.wrapping_mul(words.wrapping_sub(1)) / 2,
            addrs: Arc::clone(addrs),
            pool_len: if src.kind == SourceKind::Pool {
                src.pool.len()
            } else {
                usize::MAX
            },
            count: 0,
            idx: 0,
            errors: 0,
            first_error: None,
            lagged: 0,
        }
    }

    #[inline(always)]
    fn consume(&mut self, b: &Item) {
        let k = self.count;
        let ok = if self.read {
            let s = bench::sum(b);
            match self.kind {
                SourceKind::Pool => s == self.words.wrapping_mul(self.idx as u64),
                SourceKind::Recycle => s == self.words.wrapping_mul(k).wrapping_add(self.tri),
            }
        } else {
            match self.kind {
                SourceKind::Pool => (&**b as *const Block as usize) == self.addrs[self.idx],
                SourceKind::Recycle => b.first() == Some(&k),
            }
        };
        if !ok {
            self.error(k);
        }
        self.count = k + 1;
        self.idx += 1;
        if self.idx == self.pool_len {
            self.idx = 0;
        }
    }

    #[cold]
    #[inline(never)]
    fn error(&mut self, k: u64) {
        self.errors += 1;
        self.first_error.get_or_insert(k);
    }

    /// tokio-bcast `Lagged(n)`: the next block received is `n` further on.
    fn skip(&mut self, n: u64) {
        self.lagged += n;
        self.count += n;
        if self.kind == SourceKind::Pool {
            self.idx = ((self.idx as u64 + n) % self.pool_len as u64) as usize;
        }
    }
}

// =====================================================================================
// Harness plumbing
// =====================================================================================

struct ConsumerResult {
    chk: Checker,
    /// Thread: voluntary context switches. Task: real Pending returns.
    waits: u64,
    invol: u64,
    cpu_ns: u64,
    yields: u64,
    max_lag: usize,
}

struct IdleResult {
    wall: f64,
    cpu_ns: u64,
    vol: u64,
}

struct ProducerResult {
    src: Source,
    /// Thread: voluntary context switches during streaming. Task: Pending returns.
    waits: u64,
    invol: u64,
    cpu_ns: Option<u64>,
    failed: Option<&'static str>,
    pushed_bytes: Option<usize>,
    idle: Option<IdleResult>,
    /// ring3 thread producer: parks that ran into the 100 ms safety timeout.
    safety_timeouts: u64,
    /// Edge-specific tag fields.
    extra: String,
}

impl ProducerResult {
    fn new(src: Source) -> Self {
        Self {
            src,
            waits: 0,
            invol: 0,
            cpu_ns: None,
            failed: None,
            pushed_bytes: None,
            idle: None,
            safety_timeouts: 0,
            extra: String::new(),
        }
    }
    fn thread_stats(&mut self, d: ThreadStats) {
        self.waits = d.vol;
        self.invol = d.invol;
        self.cpu_ns = Some(d.cpu_ns);
    }
}

struct Outcome {
    elapsed: Duration,
    consumers: Vec<ConsumerResult>,
    producer: ProducerResult,
    /// CPU and switches of the tokio workers over the timed region.
    workers: Option<ThreadStats>,
}

enum Handle {
    Thread(thread::JoinHandle<ConsumerResult>),
    Task(tokio::task::JoinHandle<ConsumerResult>),
}

/// Spawns a consumer thread that reports ready, runs `body` and measures its own counters.
fn spawn_thread<F>(ready: &Arc<AtomicUsize>, body: F) -> Handle
where
    F: FnOnce() -> (Checker, usize) + Send + 'static,
{
    let ready = Arc::clone(ready);
    let handle = thread::Builder::new()
        .name("e1-consumer".into())
        .spawn(move || {
            let t0 = ThreadStats::current();
            ready.fetch_add(1, Ordering::Release);
            let (chk, max_lag) = body();
            let d = ThreadStats::current().since(t0);
            ConsumerResult {
                chk,
                waits: d.vol,
                invol: d.invol,
                cpu_ns: d.cpu_ns,
                yields: 0,
                max_lag,
            }
        })
        .expect("spawn consumer thread");
    Handle::Thread(handle)
}

fn wait_ready(ready: &AtomicUsize, n: usize) {
    while ready.load(Ordering::Acquire) < n {
        thread::yield_now();
    }
}

fn join_all(handles: Vec<Handle>, rt: Option<&Runtime>) -> Vec<ConsumerResult> {
    handles
        .into_iter()
        .map(|h| match h {
            Handle::Thread(j) => j.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
            Handle::Task(j) => rt
                .expect("runtime")
                .block_on(j)
                .unwrap_or_else(|e| fail(&format!("consumer task failed: {e}"))),
        })
        .collect()
}

/// The queue sits empty for `ms`: process CPU and voluntary switches over that window. It
/// starts after `IDLE_SETTLE`, so consumers have drained the last blocks (up to `--depth` of
/// them) and finished their spin phase: the window measures steady-state idling only.
fn idle_window(ms: u64) -> IdleResult {
    thread::sleep(IDLE_SETTLE);
    let t0 = threads_stats(None);
    let w0 = Instant::now();
    thread::sleep(Duration::from_millis(ms));
    let t1 = threads_stats(None);
    let d = t1.since(t0);
    IdleResult {
        wall: w0.elapsed().as_secs_f64(),
        cpu_ns: d.cpu_ns,
        vol: d.vol,
    }
}

struct Ctx<'a> {
    a: &'a Args,
    read: bool,
    addrs: Arc<Vec<usize>>,
    rt: Option<&'a Runtime>,
}

impl Ctx<'_> {
    fn checker(&self, src: &Source) -> Checker {
        Checker::new(src, self.read, &self.addrs)
    }
    fn workers_now(&self) -> Option<ThreadStats> {
        self.rt.map(|_| threads_stats(Some(WORKER)))
    }
}

// =====================================================================================
// Edge runners
// =====================================================================================

fn run_ring02(cx: &Ctx, mut src: Source) -> Outcome {
    let a = cx.a;
    let wait = ring02::WaitStrategy::Block {
        batch: a.wake_batch,
        timeout: Duration::from_micros(a.park_timeout_us),
    };
    let (mut producer, subs) = ring02::ring::<Item>(a.depth, a.consumers, wait);
    let ready = Arc::new(AtomicUsize::new(0));
    let handles: Vec<Handle> = subs
        .into_iter()
        .map(|mut sub| {
            let mut chk = cx.checker(&src);
            spawn_thread(&ready, move || {
                sub.run(
                    || (),
                    |_, b| {
                        chk.consume(b);
                        ControlFlow::Continue(())
                    },
                );
                drop(sub);
                (chk, 0)
            })
        })
        .collect();
    wait_ready(&ready, a.consumers);

    let p0 = ThreadStats::current();
    let start = Instant::now();
    let mut failed = None;
    for k in 0..a.numblocks {
        if producer.push(src.next(k)).is_err() {
            failed = Some("ring02: every consumer is gone");
            break;
        }
    }
    let pd = ThreadStats::current().since(p0);
    let idle = (a.idle_ms > 0).then(|| {
        producer.flush();
        idle_window(a.idle_ms)
    });
    drop(producer);
    let consumers = join_all(handles, None);
    let elapsed = start.elapsed();

    let mut pr = ProducerResult::new(src);
    pr.thread_stats(pd);
    pr.failed = failed;
    pr.idle = idle;
    pr.extra = format!("park_timeout_us={}", a.park_timeout_us);
    Outcome {
        elapsed,
        consumers,
        producer: pr,
        workers: None,
    }
}

#[inline(always)]
fn r3_push<const B: bool>(
    p: &mut ring3::Producer<Item, B>,
    b: Item,
    cx: &mut Context<'_>,
    timeouts: &mut u64,
) -> bool {
    match p.try_write(b) {
        Ok(()) => true,
        Err(ring3::PushError::Full(b)) => r3_push_slow(p, b, cx, timeouts),
        Err(ring3::PushError::Closed(_)) => false,
    }
}

/// Full: publish, spin/yield with v0.2's `Backoff`, then `poll_ready` and park on the Waker.
#[inline(never)]
fn r3_push_slow<const B: bool>(
    p: &mut ring3::Producer<Item, B>,
    mut b: Item,
    cx: &mut Context<'_>,
    timeouts: &mut u64,
) -> bool {
    use ring3::ByteLen;
    p.publish();
    let backoff = Backoff::new();
    loop {
        if backoff.is_completed() {
            match p.poll_ready(cx, b.byte_len()) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(_)) => return false,
                Poll::Pending => {
                    let t = Instant::now();
                    thread::park_timeout(PRODUCER_SAFETY);
                    if t.elapsed() >= PRODUCER_SAFETY {
                        *timeouts += 1;
                    }
                }
            }
        } else {
            backoff.snooze();
        }
        match p.try_write(b) {
            Ok(()) => return true,
            Err(ring3::PushError::Full(x)) => b = x,
            Err(ring3::PushError::Closed(_)) => return false,
        }
    }
}

fn r3_extra<const B: bool>(
    a: &Args,
    p: &ring3::Producer<Item, B>,
    publish_every: usize,
    timeouts: u64,
) -> String {
    let mut s = format!(
        "publish_every={publish_every} pparks={} pwoken={} cwoken={} ptimeouts={timeouts} pwake={}",
        p.pending(),
        p.producer_woken(),
        p.consumer_woken(),
        match a.pwake {
            PWake::Min => "min",
            PWake::Own => "own",
        }
    );
    if B {
        s += &format!(" hwm_bytes={}", a.hwm_bytes);
    }
    s
}

/// The ring3 producer as a task: write, stash on Full, `poll_ready(cx)`, yield after `budget`.
struct R3TaskProducer<const B: bool> {
    p: ring3::Producer<Item, B>,
    src: Source,
    n: u64,
    k: u64,
    stash: Option<Item>,
    publish_every: usize,
    budget: usize,
    yields: u64,
    failed: bool,
}

impl<const B: bool> R3TaskProducer<B> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        use ring3::ByteLen;
        let mut done = 0;
        loop {
            let b = match self.stash.take() {
                Some(b) => b,
                None if self.k == self.n => {
                    self.p.seal();
                    return Poll::Ready(());
                }
                None => {
                    let b = self.src.next(self.k);
                    self.k += 1;
                    b
                }
            };
            match self.p.try_write(b) {
                Ok(()) => {
                    if self.p.unpublished() >= self.publish_every {
                        self.p.publish();
                    }
                    done += 1;
                    if done >= self.budget {
                        self.p.publish(); // publish before any wait, including a yield
                        self.yields += 1;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                }
                Err(ring3::PushError::Full(b)) => {
                    let bytes = b.byte_len();
                    self.stash = Some(b);
                    match self.p.poll_ready(cx, bytes) {
                        Poll::Ready(Ok(())) => {}
                        Poll::Ready(Err(_)) => {
                            self.failed = true;
                            return Poll::Ready(());
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Err(ring3::PushError::Closed(_)) => {
                    self.failed = true;
                    return Poll::Ready(());
                }
            }
        }
    }
}

/// The ring3 consumer as a task (plan "Task consumer").
async fn r3_task_consumer(
    mut sub: ring3::Subscriber<Item>,
    mut chk: Checker,
    budget: usize,
    spin: Duration,
    ready: Arc<AtomicUsize>,
) -> ConsumerResult {
    ready.fetch_add(1, Ordering::Release);
    let mut yields = 0u64;
    std::future::poll_fn(|cx| {
        let mut done = 0usize;
        let mut spin_start: Option<Instant> = None;
        loop {
            let batch = match sub.try_batch(budget - done, |b| {
                chk.consume(b);
                ControlFlow::Continue(())
            }) {
                ring3::Batch::Empty => {
                    if !spin.is_zero() {
                        let now = Instant::now();
                        if now.duration_since(*spin_start.get_or_insert(now)) < spin {
                            std::hint::spin_loop();
                            continue;
                        }
                    }
                    match sub.poll_batch(cx, budget - done, |b| {
                        chk.consume(b);
                        ControlFlow::Continue(())
                    }) {
                        Poll::Ready(b) => b,
                        Poll::Pending => return Poll::Pending,
                    }
                }
                b => b,
            };
            match batch {
                ring3::Batch::Items(n) => {
                    done += n;
                    spin_start = None;
                    if done >= budget {
                        yields += 1;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                }
                ring3::Batch::Closed => return Poll::Ready(()),
                ring3::Batch::Empty => {}
            }
        }
    })
    .await;
    let waits = sub.pending();
    let max_lag = sub.max_lag();
    drop(sub);
    ConsumerResult {
        chk,
        waits,
        invol: 0,
        cpu_ns: 0,
        yields,
        max_lag,
    }
}

fn run_ring3<const B: bool>(cx: &Ctx, src: Source) -> Outcome {
    let a = cx.a;
    let cfg = ring3::Config {
        capacity: a.depth,
        subscribers: a.consumers,
        wake_batch: a.wake_batch,
        low_water: a.low_water,
        hwm_bytes: a.hwm_bytes,
        own_cursor_wake: a.pwake == PWake::Own,
    };
    let (mut producer, subs) = ring3::ring::<Item, B>(&cfg);
    let publish_every = if a.edge == Edge::Ring3 {
        1
    } else {
        a.publish_every
    };
    let ready = Arc::new(AtomicUsize::new(0));
    let spin = Duration::from_nanos((a.spin_us * 1000.0) as u64);
    let park_timeout = a.park_timeout();
    let handles: Vec<Handle> =
        subs.into_iter()
            .map(|mut sub| {
                let mut chk = cx.checker(&src);
                match a.consumer {
                    Endpoint::Thread => spawn_thread(&ready, move || {
                        let waker = thread_waker();
                        sub.run_blocking(&waker, park_timeout, |b| {
                            chk.consume(b);
                            ControlFlow::Continue(())
                        });
                        let max_lag = sub.max_lag();
                        drop(sub);
                        (chk, max_lag)
                    }),
                    Endpoint::Task => Handle::Task(cx.rt.expect("runtime").spawn(
                        r3_task_consumer(sub, chk, a.budget, spin, Arc::clone(&ready)),
                    )),
                }
            })
            .collect();
    wait_ready(&ready, a.consumers);

    let waker = thread_waker();
    let w0 = cx.workers_now();
    let p0 = ThreadStats::current(); // read outside the timed region, as for every edge
    let start = Instant::now();
    let pr = match a.producer {
        Endpoint::Thread => {
            let mut src = src;
            let mut wcx = Context::from_waker(&waker);
            let mut timeouts = 0u64;
            let mut failed = None;
            for k in 0..a.numblocks {
                if !r3_push(&mut producer, src.next(k), &mut wcx, &mut timeouts) {
                    failed = Some("ring3: every consumer is gone");
                    break;
                }
                if producer.unpublished() >= publish_every {
                    producer.publish();
                }
            }
            let pd = ThreadStats::current().since(p0);
            let idle = (a.idle_ms > 0).then(|| {
                producer.flush();
                idle_window(a.idle_ms)
            });
            producer.seal();
            let mut pr = ProducerResult::new(src);
            pr.thread_stats(pd);
            pr.failed = failed;
            pr.idle = idle;
            pr.pushed_bytes = B.then(|| producer.pushed_bytes());
            pr.safety_timeouts = timeouts;
            pr.extra = r3_extra(a, &producer, publish_every, timeouts);
            if a.consumer == Endpoint::Thread {
                pr.extra += &format!(" park_timeout_us={}", a.park_timeout_us);
            }
            drop(producer);
            pr
        }
        Endpoint::Task => {
            let rt = cx.rt.expect("runtime");
            let mut st = R3TaskProducer {
                p: producer,
                src,
                n: a.numblocks,
                k: 0,
                stash: None,
                publish_every,
                budget: a.budget,
                yields: 0,
                failed: false,
            };
            let st = rt
                .block_on(rt.spawn(async move {
                    std::future::poll_fn(|cx| st.poll(cx)).await;
                    st
                }))
                .unwrap_or_else(|e| fail(&format!("producer task failed: {e}")));
            let extra = format!(
                "{} pyields={}",
                r3_extra(a, &st.p, publish_every, 0),
                st.yields
            );
            let R3TaskProducer { p, src, failed, .. } = st;
            let mut pr = ProducerResult::new(src);
            pr.waits = p.pending();
            pr.failed = failed.then_some("ring3: every consumer is gone");
            pr.pushed_bytes = B.then(|| p.pushed_bytes());
            pr.extra = extra;
            drop(p);
            pr
        }
    };
    let consumers = join_all(handles, cx.rt);
    let elapsed = start.elapsed();
    let workers = w0.map(|w0| threads_stats(Some(WORKER)).since(w0));
    Outcome {
        elapsed,
        consumers,
        producer: pr,
        workers,
    }
}

/// Sends a clone to every channel but the last, which gets the original.
fn run_xbeam(cx: &Ctx, mut src: Source) -> Outcome {
    let a = cx.a;
    let (txs, rxs): (Vec<_>, Vec<_>) = (0..a.consumers)
        .map(|_| crossbeam_channel::bounded::<Item>(a.depth))
        .unzip();
    let ready = Arc::new(AtomicUsize::new(0));
    let handles: Vec<Handle> = rxs
        .into_iter()
        .map(|rx| {
            let mut chk = cx.checker(&src);
            spawn_thread(&ready, move || {
                for b in rx.iter() {
                    chk.consume(&b);
                }
                (chk, 0)
            })
        })
        .collect();
    wait_ready(&ready, a.consumers);

    let p0 = ThreadStats::current();
    let start = Instant::now();
    let mut failed = None;
    let (last, rest) = txs.split_last().expect("one consumer");
    'outer: for k in 0..a.numblocks {
        let b = src.next(k);
        for tx in rest {
            if tx.send(b.clone()).is_err() {
                failed = Some("xbeam: a consumer is gone");
                break 'outer;
            }
        }
        if last.send(b).is_err() {
            failed = Some("xbeam: a consumer is gone");
            break;
        }
    }
    let pd = ThreadStats::current().since(p0);
    let idle = (a.idle_ms > 0).then(|| idle_window(a.idle_ms));
    drop(txs);
    let consumers = join_all(handles, None);
    let elapsed = start.elapsed();
    let mut pr = ProducerResult::new(src);
    pr.thread_stats(pd);
    pr.failed = failed;
    pr.idle = idle;
    Outcome {
        elapsed,
        consumers,
        producer: pr,
        workers: None,
    }
}

fn run_tokio_mpsc(cx: &Ctx, src: Source) -> Outcome {
    use tokio::sync::mpsc;
    let a = cx.a;
    let (txs, rxs): (Vec<_>, Vec<_>) = (0..a.consumers)
        .map(|_| mpsc::channel::<Item>(a.depth))
        .unzip();
    let ready = Arc::new(AtomicUsize::new(0));
    let handles: Vec<Handle> = rxs
        .into_iter()
        .map(|mut rx| {
            let mut chk = cx.checker(&src);
            match a.consumer {
                Endpoint::Thread => spawn_thread(&ready, move || {
                    while let Some(b) = rx.blocking_recv() {
                        chk.consume(&b);
                    }
                    (chk, 0)
                }),
                Endpoint::Task => {
                    let ready = Arc::clone(&ready);
                    Handle::Task(cx.rt.expect("runtime").spawn(async move {
                        ready.fetch_add(1, Ordering::Release);
                        let mut waits = 0u64;
                        while let Some(b) = counted(rx.recv(), &mut waits).await {
                            chk.consume(&b);
                        }
                        ConsumerResult {
                            chk,
                            waits,
                            invol: 0,
                            cpu_ns: 0,
                            yields: 0,
                            max_lag: 0,
                        }
                    }))
                }
            }
        })
        .collect();
    wait_ready(&ready, a.consumers);

    let w0 = cx.workers_now();
    let p0 = ThreadStats::current(); // read outside the timed region, as for every edge
    let start = Instant::now();
    let pr = match a.producer {
        Endpoint::Thread => {
            let mut src = src;
            let mut failed = None;
            let (last, rest) = txs.split_last().expect("one consumer");
            'outer: for k in 0..a.numblocks {
                let b = src.next(k);
                for tx in rest {
                    if tx.blocking_send(b.clone()).is_err() {
                        failed = Some("tokio-mpsc: a consumer is gone");
                        break 'outer;
                    }
                }
                if last.blocking_send(b).is_err() {
                    failed = Some("tokio-mpsc: a consumer is gone");
                    break;
                }
            }
            let pd = ThreadStats::current().since(p0);
            let idle = (a.idle_ms > 0).then(|| idle_window(a.idle_ms));
            drop(txs);
            let mut pr = ProducerResult::new(src);
            pr.thread_stats(pd);
            pr.failed = failed;
            pr.idle = idle;
            pr
        }
        Endpoint::Task => {
            let rt = cx.rt.expect("runtime");
            let n = a.numblocks;
            rt.block_on(rt.spawn(async move {
                let mut src = src;
                let mut waits = 0u64;
                let mut failed = None;
                let (last, rest) = txs.split_last().expect("one consumer");
                'outer: for k in 0..n {
                    let b = src.next(k);
                    for tx in rest {
                        if counted(tx.send(b.clone()), &mut waits).await.is_err() {
                            failed = Some("tokio-mpsc: a consumer is gone");
                            break 'outer;
                        }
                    }
                    if counted(last.send(b), &mut waits).await.is_err() {
                        failed = Some("tokio-mpsc: a consumer is gone");
                        break;
                    }
                }
                drop(txs);
                let mut pr = ProducerResult::new(src);
                pr.waits = waits;
                pr.failed = failed;
                pr
            }))
            .unwrap_or_else(|e| fail(&format!("producer task failed: {e}")))
        }
    };
    let consumers = join_all(handles, cx.rt);
    let elapsed = start.elapsed();
    let workers = w0.map(|w0| threads_stats(Some(WORKER)).since(w0));
    Outcome {
        elapsed,
        consumers,
        producer: pr,
        workers,
    }
}

fn run_tokio_bcast(cx: &Ctx, mut src: Source) -> Outcome {
    use tokio::sync::broadcast::{self, error::RecvError};
    let a = cx.a;
    let (tx, rx0) = broadcast::channel::<Item>(a.depth);
    let mut rxs = vec![rx0];
    rxs.extend((1..a.consumers).map(|_| tx.subscribe()));
    let ready = Arc::new(AtomicUsize::new(0));
    let handles: Vec<Handle> = rxs
        .into_iter()
        .map(|mut rx| {
            let mut chk = cx.checker(&src);
            match a.consumer {
                Endpoint::Thread => spawn_thread(&ready, move || {
                    loop {
                        match rx.blocking_recv() {
                            Ok(b) => chk.consume(&b),
                            Err(RecvError::Lagged(n)) => chk.skip(n),
                            Err(RecvError::Closed) => break,
                        }
                    }
                    (chk, 0)
                }),
                Endpoint::Task => {
                    let ready = Arc::clone(&ready);
                    Handle::Task(cx.rt.expect("runtime").spawn(async move {
                        ready.fetch_add(1, Ordering::Release);
                        let mut waits = 0u64;
                        loop {
                            match counted(rx.recv(), &mut waits).await {
                                Ok(b) => chk.consume(&b),
                                Err(RecvError::Lagged(n)) => chk.skip(n),
                                Err(RecvError::Closed) => break,
                            }
                        }
                        ConsumerResult {
                            chk,
                            waits,
                            invol: 0,
                            cpu_ns: 0,
                            yields: 0,
                            max_lag: 0,
                        }
                    }))
                }
            }
        })
        .collect();
    wait_ready(&ready, a.consumers);

    let w0 = cx.workers_now();
    let p0 = ThreadStats::current();
    let start = Instant::now();
    let mut failed = None;
    for k in 0..a.numblocks {
        if tx.send(src.next(k)).is_err() {
            failed = Some("tokio-bcast: every consumer is gone");
            break;
        }
    }
    let pd = ThreadStats::current().since(p0);
    let idle = (a.idle_ms > 0).then(|| idle_window(a.idle_ms));
    drop(tx);
    let consumers = join_all(handles, cx.rt);
    let elapsed = start.elapsed();
    let workers = w0.map(|w0| threads_stats(Some(WORKER)).since(w0));
    let mut pr = ProducerResult::new(src);
    pr.thread_stats(pd);
    pr.failed = failed;
    pr.idle = idle;
    pr.extra = format!(
        "lagged={} lossy",
        consumers.iter().map(|c| c.chk.lagged).sum::<u64>()
    );
    Outcome {
        elapsed,
        consumers,
        producer: pr,
        workers,
    }
}

// =====================================================================================
// Verification and report
// =====================================================================================

fn verify(a: &Args, out: &mut Outcome, block_bytes: usize) -> Vec<String> {
    let mut f = Vec::new();
    if let Some(why) = out.producer.failed {
        f.push(format!("producer stopped early: {why}"));
    }
    if out.consumers.len() != a.consumers {
        f.push(format!(
            "{} of {} consumers reported",
            out.consumers.len(),
            a.consumers
        ));
    }
    for (i, c) in out.consumers.iter().enumerate() {
        let chk = &c.chk;
        if chk.count != a.numblocks {
            f.push(format!(
                "consumer {i}: accounted for {} of {} blocks (lagged {})",
                chk.count, a.numblocks, chk.lagged
            ));
        }
        if chk.errors > 0 {
            f.push(format!(
                "consumer {i}: {} blocks failed the content/sequence check, first at block {}",
                chk.errors,
                chk.first_error.unwrap_or(0)
            ));
        }
        if a.edge != Edge::TokioBcast && chk.lagged > 0 {
            f.push(format!(
                "consumer {i}: lossless edge skipped {} blocks",
                chk.lagged
            ));
        }
        if a.edge == Edge::Ring3Bytes && a.hwm_bytes > 0 {
            let lag = c.max_lag * block_bytes;
            let limit = a.hwm_bytes.max(block_bytes);
            if lag > limit {
                f.push(format!(
                    "consumer {i}: lagged {lag} bytes, over the {limit}-byte limit"
                ));
            }
        }
    }
    if out.producer.safety_timeouts > 0 {
        // The run completed only because the producer's park timed out: a lost wakeup in the
        // ring3 protocol (or a > 100 ms stall), so the row's throughput is not trustworthy.
        f.push(format!(
            "ring3 producer: {} park(s) ran into the {} ms safety timeout (lost wakeup?)",
            out.producer.safety_timeouts,
            PRODUCER_SAFETY.as_millis()
        ));
    }
    if let Some(pb) = out.producer.pushed_bytes {
        let want = a.numblocks as usize * block_bytes;
        if pb != want {
            f.push(format!(
                "byte accounting: producer counted {pb} bytes, pushed {want}"
            ));
        }
    }
    let shared = out.producer.src.still_shared();
    if shared > 0 {
        f.push(format!(
            "ownership: {shared} source blocks still shared after the queue and consumers are gone"
        ));
    }
    f
}

fn main() {
    let a = Args::parse();
    if let Err(e) = a.validate() {
        eprintln!("e1: {e}");
        std::process::exit(2);
    }
    let load1 = check_load(a.force);
    start_watchdog(a.timeout_s);

    let words = (a.blocksize / 8).max(1);
    let block_bytes = words * 8;
    let src = Source::new(a.source, words, a.pool_mib << 20);
    let read = !a.noread;
    let ceiling = match a.source {
        SourceKind::Pool => read.then(|| {
            let slices: Vec<&[u64]> = src.pool.iter().map(|b| b.as_slice()).collect();
            bench::single_core_ceiling(&slices)
        }),
        SourceKind::Recycle => Some(producer_alone(words)),
    };
    let addrs = Arc::new(
        src.pool
            .iter()
            .map(|b| &**b as *const Block as usize)
            .collect::<Vec<_>>(),
    );
    let mut src = src;
    if a.inject_fault && src.pool.len() > 2 {
        src.pool.swap(1, 2); // the producer now sends blocks 2 and 1 where 1 and 2 are expected
    }
    let rt = (a.consumer == Endpoint::Task || a.producer == Endpoint::Task).then(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(a.workers())
            .thread_name(WORKER)
            .enable_all()
            .build()
            .expect("tokio runtime")
    });
    let cx = Ctx {
        a: &a,
        read,
        addrs,
        rt: rt.as_ref(),
    };

    let mut out = match a.edge {
        Edge::Ring02 => run_ring02(&cx, src),
        Edge::Ring3 | Edge::Ring3Batch => run_ring3::<false>(&cx, src),
        Edge::Ring3Bytes => run_ring3::<true>(&cx, src),
        Edge::Xbeam => run_xbeam(&cx, src),
        Edge::TokioMpsc => run_tokio_mpsc(&cx, src),
        Edge::TokioBcast => run_tokio_bcast(&cx, src),
    };

    let failures = verify(&a, &mut out, block_bytes);
    if !failures.is_empty() {
        for f in &failures {
            eprintln!("e1: CHECK FAILED: {f}");
        }
        std::process::exit(1);
    }

    let oversub = if a.busy_threads() > physical_cores() {
        " oversub"
    } else {
        ""
    };
    let ids = format!(
        "exp=e1 variant={} consumer={} producer={}",
        a.edge.name(),
        a.consumer.name(),
        a.producer.name()
    );
    // Every parameter a row depends on that `bench::report` does not print, so a line alone
    // is enough to rerun it.
    let mut repro = format!(" blocks={}", a.numblocks);
    if a.source == SourceKind::Pool {
        repro += &format!(" pool_mib={}", a.pool_mib);
    }
    if a.edge == Edge::Ring02 || a.edge.is_ring3() {
        repro += &format!(" wake_batch={}", a.wake_batch);
    }
    if a.edge.is_ring3() {
        repro += &format!(" low_water={}", a.low_water);
    }
    let mut task_fields = String::new();
    if a.consumer == Endpoint::Task || a.producer == Endpoint::Task {
        task_fields = format!(" budget={} workers={}", a.budget, a.workers());
        if a.consumer == Endpoint::Task && a.edge.is_ring3() {
            task_fields = format!(" spin_us={}{task_fields}", a.spin_us);
        }
    }

    if let Some(idle) = &out.producer.idle {
        let cores = idle.cpu_ns as f64 / 1e9 / idle.wall;
        let extra = if out.producer.extra.is_empty() {
            String::new()
        } else {
            format!(" {}", out.producer.extra)
        };
        println!(
            "{ids} mode=idle consumers={} metric={cores:.4} idle_cores={cores:.4} \
             idle_wakes_per_s={:.0} idle_ms={}{repro}{extra}{task_fields} load1={load1:.2}{oversub}",
            a.consumers,
            idle.vol as f64 / idle.wall,
            a.idle_ms,
        );
        return;
    }

    let secs = out.elapsed.as_secs_f64();
    let cons_waits: u64 = out.consumers.iter().map(|c| c.waits).sum();
    let yields: u64 = out.consumers.iter().map(|c| c.yields).sum();
    let mut invol = out.producer.invol + out.consumers.iter().map(|c| c.invol).sum::<u64>();
    let cons_cpu_ns: u64 = out.consumers.iter().map(|c| c.cpu_ns).sum();
    if let Some(w) = out.workers {
        invol += w.invol;
    }
    let pcpu = match (out.producer.cpu_ns, a.consumer, out.workers) {
        (Some(ns), _, _) => format!("{:.2}", ns as f64 / 1e9 / secs),
        (None, Endpoint::Thread, Some(w)) => format!("{:.2}", w.cpu_ns as f64 / 1e9 / secs),
        _ => "na".to_string(),
    };
    let ccpu = match (a.consumer, out.workers) {
        (Endpoint::Task, Some(w)) => w.cpu_ns as f64 / 1e9 / secs,
        _ => cons_cpu_ns as f64 / 1e9 / secs,
    };
    let mut tag = format!(
        "{ids} mode={} source={}{repro}{task_fields} pwaits={} pwaits_per_s={:.0} cwakes={cons_waits}",
        if read { "read" } else { "noread" },
        match a.source {
            SourceKind::Pool => "pool",
            SourceKind::Recycle => "recycle",
        },
        out.producer.waits,
        out.producer.waits as f64 / secs,
    );
    if a.consumer == Endpoint::Task {
        tag += &format!(" yields={yields}");
    }
    tag += &format!(" invol={invol} pcpu={pcpu} ccpu={ccpu:.2}");
    if !out.producer.extra.is_empty() {
        tag += " ";
        tag += &out.producer.extra;
    }
    if a.edge == Edge::Ring3Bytes {
        let max_lag = out.consumers.iter().map(|c| c.max_lag).max().unwrap_or(0);
        tag += &format!(" max_lag={max_lag}");
    }
    if a.source == SourceKind::Recycle {
        tag += &format!(" allocations={}", out.producer.src.allocations);
    }
    tag += &format!(" load1={load1:.2}{oversub}");
    bench::report(
        a.consumers,
        block_bytes,
        a.depth,
        a.numblocks as usize,
        out.elapsed,
        ceiling,
        &tag,
    );
}
