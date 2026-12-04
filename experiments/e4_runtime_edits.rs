//! E4: runtime edits. Hot-path cost, correctness and latency (plan section 3.4).
//!
//! # Question
//!
//! Can every v1 edit kind be exact (no loss, duplication or reordering, and an exact switch point)
//! while costing nothing per block when no edit is pending?
//!
//! # Hypotheses
//!
//! - **H1, cost.** A segment driver that does one Relaxed load of `ctl_pending` (here
//!   `editor_waiting`) per batch is within 1% of one that does not. 8 or 16 spare cursor slots
//!   (`GONE`) cost at most 2% of transport at 4 KiB with 1/4/8 consumers; with a live bitmask scan,
//!   at most 1%.
//! - **H2, correctness.** Zero violations over at least 10^5 random edits per kind, at full load:
//!   `fused` (insert/remove an X in the middle of the inlet's segment, Drain and Discard), `head`
//!   (insert/remove X at the head of a subscriber pipe's segment), `tap` (producer-mediated join
//!   into a `GONE` slot), and the stretch kinds `handoff` / `unhandoff` (cursor handoff to X on a
//!   new thread, and its in-band inverse `End::Handoff`). A second subscriber C must see every
//!   block throughout.
//! - **H3, latency under load** (4 KiB, 4 subscribers): p99 < 50 us for `fused` and `head`,
//!   < 20 us for `tap`, < 1 ms for `handoff` (includes a thread spawn); an editor holds a segment
//!   lock for at most 5 us; throughput during a storm of 100 edits/s is >= 95% of steady state.
//!
//! # Topology (stress, latency, storm)
//!
//! ```text
//!  producer thread: Source -> [inlet segment: id x S (+ fused X) -> QueueWriter] -> ring E
//!      ring E (local copy of src/ring.rs, --depth slots, --spare GONE slots)
//!        ├─ B: pipe thread, [B segment: (head X) + id x S -> BCheck]   <- head edits, handoff
//!        ├─ C0..C(n-2): plain subscribers, check every block            (--consumers n in total)
//!        └─ tap: joined into a spare slot under the inlet lock, hosted by the tap-runner thread
//!  handoff: B releases its E cursor at a batch boundary; X (new thread) reads E and writes E2
//!           (--e2-depth); B reads E2. unhandoff: X flushes, parks E's reader in E2's handoff slot
//!           and seals E2; B drains E2, takes the reader back and resumes E where X stopped.
//! ```
//!
//! Every segment is `parking_lot::Mutex<Seg { chain: Vec<Box<dyn Stage>>, term, input_seq }>` plus
//! a cache-padded `editor_waiting` flag. Drivers lock once per `--batch` blocks; with `--ctl on`
//! they load the flag (Relaxed) at the end of the batch and unlock with `unlock_fair` when it is
//! set. The editor sets the flag, locks, clears the flag, edits, unlocks.
//!
//! Blocks are `Vec<u64>` (`--blocksize`): word 0 = block sequence number, word 1 = word 0 ^ K. The
//! queue writer stamps each item with its ring position (`QItem { pos, blk }`). Checks:
//! - X records first/last/count/contiguity of what it saw. At removal: first == insert
//!   `switch_seq`, last == removal `switch_seq` - 1, count == difference, no breaks (G1-G3).
//! - B: ring positions contiguous, except exactly the positions a head `Discard` dropped (G1, G2,
//!   G4 via the final count).
//! - every C: ring positions contiguous; block seqs contiguous except exactly the blocks a fused
//!   `Discard` dropped (those never reached the queue, for anyone); word 1 integrity.
//! - tap: first ring position == its `switch_seq` (= `writer.next` at the join), then contiguous.
//! - at the end: every reader saw every position up to the producer's final count.
//! Any failure increments `violations`; the process prints its line and exits 1.
//!
//! # Modes (`--mode`)
//!
//! - `cost-segment` (H1a): one thread drives an inlet-style segment (`--stages` dyn identity
//!   stages + a checking sink) with one lock per `--batch`. `--ctl off|on|nolock`, `--payload
//!   u64|block` (block: `--blocksize` from a 64 MiB pool, the sink reads every byte with
//!   `bench::sum`). Monomorphized per `--ctl`, so `off` has no flag code at all; every variant
//!   calls the same never-inlined batch body, so only the per-batch wrapper differs.
//! - `cost-spare` (H1b): producer thread -> ring -> `--consumers` threads, pool source, no stage
//!   lock. `--ring local|v02`, `--spare 0|8|16|64`, `--bitmask`, `--read`.
//! - `stress` (H2): the topology above, `--kinds` at `--rate` (0 = back to back) until every kind
//!   has `--edits` edits.
//! - `latency` (H3): the same, exactly one kind, paced by `--rate`; primary metric = p99 latency.
//! - `storm` (H3): fixed `--numblocks` streamed while `--kinds` are edited at `--rate` (100 = the
//!   plan's storm); `--kinds none` is the steady-state reference with the same threads.
//!
//! # Flags
//!
//! Plan flags: `--mode --kinds fused,head,tap,handoff,unhandoff --edits N (100000, per kind)
//! --rate R (0 = max) --seconds T (cap) --seed S --consumers 4 --blocksize 4096 --batch 64
//! --spare 8 --bitmask --force`. Extra: `--numblocks --depth 1024 --stages 4 --payload u64|block
//! --ctl on|off|nolock|defer --ring local|v02 --read --noread --hold 2 --dwell 256 --pool-mib 64
//! --e2-depth 64 --timeout-s 300`. `--kinds` also accepts `none` and `all`. Hidden: `--inject
//! drain-drop|drain-reorder|tap-late|handoff-skip|switch-off` runs with a deliberate protocol bug
//! and must exit 1 (a self-test of the checkers).
//!
//! # Output (exactly one result line per process)
//!
//! - cost-segment, block payload; cost-spare; storm: `bench::report` rows (`unique=` is the
//!   primary metric) with tag `exp=e4 variant=... mode=... load1=... [oversub]`.
//! - cost-segment, u64 payload: `exp=e4 variant=ctl-on mode=cost-segment payload=u64 ...
//!   metric=<Mblk/s> ns_block=...`.
//! - latency: `exp=e4 variant=<kind> mode=latency metric=<p99_us> p50_us= p99_us= max_us=
//!   hold_p99_us= hold_max_us= ...` (handoff also prints `unhandoff_*` and `spawn_*`, tap also
//!   `detach_*`). Lower is better here.
//! - stress: `exp=e4 variant=stress ... metric=<violations> violations=0 edits_target=
//!   target_met=1 <kind>_edits=
//!   fused_discards= head_discards= c_gaps= no_slot= <kind>_p99_us= hold_max_us= mblk_s= ...`.
//! - `violations=` must be 0 everywhere; a non-zero value also exits with status 1, and the first
//!   20 messages go to stderr. `oversub` marks rows with more runnable spinning threads than the
//!   8 physical cores. Exit status 2: load too high (no `--force`); 3: watchdog timeout.
//!
//! # How to read the results (`experiments/run_e4.sh` runs the matrix)
//!
//! - **H2:** every stress row must show `violations=0` with each `<kind>_edits=` >= 10^5. Any
//!   violation is a hard stop for that protocol. `fused_discards`/`head_discards` > 0 show that
//!   Discard was exercised; `c_gaps` (normally == `fused_discards`) shows each C skipped exactly
//!   the registered blocks and nothing else.
//! - **H3:** latency rows: `metric=` (p99, us) against 50 (fused, head), 20 (tap), 1000
//!   (handoff), and `hold_max_us` against 5. The ctl group shows what the edit point needs: `off`
//!   is the no-flag baseline, `on` the plan, `defer` the refinement (deviation 13). Storm: the
//!   `unique=` of `variant=storm` (rate 100) divided by `variant=steady` should be >= 0.95.
//! - **H1a:** `ctl-on` vs `ctl-off` within 1% (u64: `metric=` Mblk/s; block: `unique=`). `nolock`
//!   shows what the lock itself costs per batch (D1's budget), not part of the hypothesis.
//! - **H1b:** `spare8`/`spare16` vs `spare0` within 2%, the `-mask` rows within 1%; `v02` vs
//!   `spare0` is the cost of the local ring copy itself (deviation 1) and should be ~0.
//! - Treat a difference as real only if it exceeds max(3%, 2x spread) (plan 3.0); a 1% target is
//!   below that noise floor, so "within 1%" means "no difference resolvable", and the medians decide.
//!
//! # Deviations from the plan, and why
//!
//! 1. **Re-registerable wakers in the local ring.** v0.2's cursor holds a set-once
//!    `OnceLock<Thread>`. After a handoff (the cursor moves to X's thread) or when a spare slot is
//!    reused by another thread, the producer would keep unparking the first thread and the new
//!    reader would only wake on its 1 ms timeout. The plan's "the handoff needs no ring change" is
//!    therefore not quite true; the local ring uses an `AtomicWaker` per cursor (as ring v3 will),
//!    re-registered on the sleep path only. `--mode cost-spare --ring v02` runs the unmodified
//!    ring so any cost of the local copy itself is visible.
//! 2. **Stash at a full queue (D4) in the inlet segment.** The local producer gets `try_push` and
//!    a lock-free `wait_room`; the inlet driver stashes, finishes the batch, unlocks and waits
//!    outside the lock. With v0.2's blocking push under the segment lock, fused/tap edit latency
//!    would measure ring backpressure instead of the edit protocol.
//! 3. **Ring positions are stamped into items** (`QItem.pos`). A fused X that holds or discards
//!    blocks decouples ring positions from block numbers; a tap's `switch_seq` is a ring position
//!    (`writer.next`), so the tap is checked against the stamp, not word 0.
//! 4. **X holds back 0..=`--hold` blocks** (random per insert) and emits them from `drain()`. A
//!    pure identity X makes Drain and Discard indistinguishable and never tests that Drain's
//!    output precedes the next block (G2). `--hold 0` restores the plan's pure identity. The loss
//!    a Discard causes is registered and checked exactly. Stages are 1-in, 0-or-1-out (`Option`)
//!    plus `drain()`; that is all identity/hold stages need.
//! 5. **C sees every block except registered fused Discards**: a fused X sits upstream of the
//!    queue, so a Discard removes those blocks for every subscriber. C is never affected by head
//!    edits or handoffs. Runs without `fused` check "every block" literally (`c_gaps=0`;
//!    `c_gaps` is the number of registered discards each C skipped, and all Cs must agree).
//! 6. **`storm` is a mode of its own** (the plan lists "Mblk/s during a storm" as a metric but has
//!    no mode), and **`latency` takes exactly one kind**, so every process has one primary metric
//!    that `interleave.sh` can take a median of.
//! 7. **`handoff` and `unhandoff` are one toggle.** A handoff can only be undone by an unhandoff
//!    (10^5 handoffs without undo would chain 10^5 threads). Either name enables the pair, and
//!    both counts must reach `--edits`. `--edits` is per kind, as H2 says.
//! 8. **Taps run on one pre-spawned tap-runner thread**, one tap at a time; tap latency is the
//!    producer-mediated join (inlet lock + slot claim), which is what the 20 us target can mean.
//!    A handoff does spawn a thread per edit, and its latency runs from before the spawn until B
//!    has switched (the `Edit` resolving). Unhandoff latency runs until X has sealed E2; B drains
//!    E2 asynchronously, and the editor waits (untimed) until B is back on E before the next
//!    handoff.
//! 9. **Latency and hold are recorded for every edit**, not every 64th: edits are rare. Latency
//!    runs from before the editor asks for the lock until after it has released it; hold runs from
//!    acquiring the lock until just before releasing it (a release that has to wake a parked
//!    driver costs a futex wake, after the lock is already free).
//! 10. **cost-segment** models the inlet segment (`push_batch`: blocks made outside the lock, one
//!     lock per batch), adds a `nolock` reference row, and reads 4 KiB payloads in place
//!     (borrowed, no refcount traffic) so that the only difference between rows is the flag.
//!     **cost-spare** adds `--ring v02` and `--read`; its transport has no v0.2 stage lock, so it
//!     is faster than `throughput_monitor --noread`.
//! 11. **`--ctl off` also works in stress/latency/storm** (plain unlock, flag ignored). It shows
//!     what the flag plus `unlock_fair` buy: without them the editor relies on parking_lot's
//!     eventual fairness (about 0.5 ms).
//! 12. **A watchdog** (`--timeout-s`) exits with status 3 instead of hanging an unattended run.
//! 13. **`--ctl defer`** (graph modes; not in the plan). `unlock_fair` hands the lock only to a
//!     waiter that is already parked; parking_lot spins for a while first, and an editor that is
//!     still spinning can lose to the driver's immediate re-lock and wait another full batch.
//!     `defer` = `on` plus: after `unlock_fair` the driver waits (at most 20 us, cold path only)
//!     until the editor has taken the lock. It tests whether the H3 target needs this refinement.
//!     It costs nothing when no editor waits.
//! 14. **Dwell** (`--dwell`, default 256 blocks). Each inserted X, tap or handoff stays for a
//!     random 0..=dwell blocks (by the producer's block count) before it may be removed. With
//!     back-to-back edits and no dwell, an X would be removed right after insertion and see no
//!     traffic, and the checks would test nothing (the fault-injection self-test, hidden
//!     `--inject`, caught this). Latency is unaffected: it is measured per edit.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../examples/common/mod.rs"]
mod bench; // sum (the vetted read kernel), make_pool, single_core_ceiling, report

#[path = "../src/ring.rs"]
#[allow(dead_code)]
mod ring02; // the unmodified v0.2 ring: reference for cost-spare

use std::collections::VecDeque;
use std::hint::black_box;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Barrier};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use crossbeam_utils::{Backoff, CachePadded};
use parking_lot::{Mutex, MutexGuard};

use datastream_rs::{SharedBlock, WaitStrategy};

use ring4::Step;

// =====================================================================================
// Local ring: a copy of src/ring.rs (non-test code) plus what E4 needs
// =====================================================================================

/// Copy of the v0.2 ring with: spare cursor slots initialised to `GONE`, an optional live-cursor
/// bitmask, `Producer::subscribe` (producer-mediated join), `try_push` + `wait_room` (stash
/// support), `Subscriber::try_batch` (bounded batches that end at a boundary), `position`, a
/// `handoff` slot for `End::Handoff`, and re-registerable wakers (deviation 1). The safety
/// argument of src/ring.rs carries over unchanged; see the comments on `subscribe` for the join.
mod ring4 {
    use std::cell::UnsafeCell;
    use std::ops::ControlFlow;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Wake, Waker};
    use std::thread::{self, Thread, ThreadId};
    use std::time::Duration;

    use atomic_waker::AtomicWaker;
    use crossbeam_utils::{Backoff, CachePadded};
    use datastream_rs::WaitStrategy;

    pub const GONE: usize = usize::MAX;
    const RELEASE_EVERY: usize = 16;

    struct SlotCell<T>(UnsafeCell<T>);

    impl<T> SlotCell<T> {
        fn new(value: T) -> Self {
            Self(UnsafeCell::new(value))
        }
        /// # Safety
        /// No other access to this cell may be in progress.
        #[inline]
        unsafe fn write(&self, value: T) {
            *self.0.get() = value;
        }
        /// # Safety
        /// No write to this cell may be in progress or happen while `f` runs.
        #[inline]
        unsafe fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
            f(&*self.0.get())
        }
    }

    struct ThreadWaker(Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark()
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark()
        }
    }

    struct Cursor {
        next: AtomicUsize,
        sleeping: AtomicBool,
        /// Replaces v0.2's `OnceLock<Thread>`: whoever reads through this cursor now registers here.
        waker: AtomicWaker,
    }

    pub struct Ring<T> {
        slots: Box<[CachePadded<SlotCell<Option<T>>>]>,
        mask: usize,
        release_mask: usize,
        published: CachePadded<AtomicUsize>,
        cursors: Box<[CachePadded<Cursor>]>,
        /// One bit per cursor slot that is live. Maintained and scanned only when `use_mask`.
        live: Box<[CachePadded<AtomicU64>]>,
        use_mask: bool,
        sleepers: CachePadded<AtomicUsize>,
        closed: AtomicBool,
        wait: WaitStrategy,
        wake_batch: usize,
        /// `End::Handoff`: a reader of another ring that travels in band with this ring's seal.
        /// Set before the producer is dropped, so a subscriber that sees `closed` finds it here.
        pub handoff: parking_lot::Mutex<Option<Subscriber<T>>>,
    }

    // SAFETY: as in src/ring.rs: items are moved in by the producer (T: Send) and read through
    // `&T` by several subscriber threads at once (T: Sync).
    unsafe impl<T: Send + Sync> Sync for Ring<T> {}
    unsafe impl<T: Send + Sync> Send for Ring<T> {}

    impl<T> Ring<T> {
        #[inline]
        fn for_each_live(&self, mut f: impl FnMut(&Cursor)) {
            if self.use_mask {
                for (w, word) in self.live.iter().enumerate() {
                    let mut bits = word.load(Ordering::Acquire);
                    while bits != 0 {
                        let i = w * 64 + bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        f(&self.cursors[i]);
                    }
                }
            } else {
                for c in self.cursors.iter() {
                    f(c);
                }
            }
        }

        #[inline]
        fn min_cursor(&self) -> usize {
            let mut min = GONE;
            self.for_each_live(|c| min = min.min(c.next.load(Ordering::Acquire)));
            min
        }

        fn wake(&self, published: usize, batch: usize) {
            self.for_each_live(|cursor| {
                if !cursor.sleeping.load(Ordering::Relaxed) {
                    return;
                }
                let next = cursor.next.load(Ordering::Relaxed);
                if next != GONE
                    && published.saturating_sub(next) >= batch
                    && cursor.sleeping.swap(false, Ordering::SeqCst)
                {
                    cursor.waker.wake();
                }
            });
        }

        fn capacity(&self) -> usize {
            self.mask + 1
        }
    }

    /// `subscribers` live cursors starting at 0, plus `spare` cursors parked at `GONE`.
    pub fn ring<T>(
        capacity: usize,
        subscribers: usize,
        spare: usize,
        use_mask: bool,
        wait: WaitStrategy,
    ) -> (Producer<T>, Vec<Subscriber<T>>) {
        let capacity = capacity.max(2).next_power_of_two();
        let slots = subscribers + spare;
        let words = slots.div_ceil(64).max(1);
        let live = (0..words)
            .map(|w| {
                let bits = (w * 64..((w + 1) * 64).min(subscribers))
                    .fold(0u64, |b, i| b | 1 << (i - w * 64));
                CachePadded::new(AtomicU64::new(bits))
            })
            .collect();
        let ring = Arc::new(Ring {
            slots: (0..capacity)
                .map(|_| CachePadded::new(SlotCell::new(None)))
                .collect(),
            mask: capacity - 1,
            release_mask: RELEASE_EVERY.min(capacity / 2) - 1,
            wake_batch: match wait {
                WaitStrategy::Block { batch, .. } => batch.clamp(1, capacity / 2),
                _ => 1,
            },
            published: CachePadded::new(AtomicUsize::new(0)),
            cursors: (0..slots)
                .map(|i| {
                    CachePadded::new(Cursor {
                        next: AtomicUsize::new(if i < subscribers { 0 } else { GONE }),
                        sleeping: AtomicBool::new(false),
                        waker: AtomicWaker::new(),
                    })
                })
                .collect(),
            live,
            use_mask,
            sleepers: CachePadded::new(AtomicUsize::new(0)),
            closed: AtomicBool::new(false),
            wait,
            handoff: parking_lot::Mutex::new(None),
        });
        let subs = (0..subscribers)
            .map(|index| Subscriber {
                ring: Arc::clone(&ring),
                index,
                next: 0,
                waker: None,
            })
            .collect();
        (
            Producer {
                ring,
                next: 0,
                min_cursor: 0,
                reclaimed: 0,
            },
            subs,
        )
    }

    pub struct Producer<T> {
        ring: Arc<Ring<T>>,
        next: usize,
        min_cursor: usize,
        reclaimed: usize,
    }

    impl<T> Producer<T> {
        /// v0.2 `push`, unchanged: waits while the ring is full.
        pub fn push(&mut self, value: T) -> Result<(), T> {
            let ring = &*self.ring;
            let seq = self.next;
            let capacity = ring.mask + 1;
            if seq >= self.min_cursor.saturating_add(capacity) {
                let backoff = Backoff::new();
                loop {
                    self.min_cursor = ring.min_cursor();
                    if self.min_cursor == GONE {
                        return Err(value);
                    }
                    if seq < self.min_cursor + capacity {
                        break;
                    }
                    producer_wait(ring.wait, &backoff);
                }
            }
            self.write(seq, value);
            Ok(())
        }

        /// Writes `value` if there is room now; gives it back if the ring is full (or every
        /// subscriber has gone). Never waits, so it can run under a segment lock.
        #[inline]
        pub fn try_push(&mut self, value: T) -> Result<(), T> {
            let ring = &*self.ring;
            let seq = self.next;
            let capacity = ring.mask + 1;
            if seq >= self.min_cursor.saturating_add(capacity) {
                let min = ring.min_cursor();
                if min == GONE || seq >= min + capacity {
                    return Err(value);
                }
                self.min_cursor = min;
            }
            self.write(seq, value);
            Ok(())
        }

        #[inline]
        fn write(&mut self, seq: usize, value: T) {
            let ring = &*self.ring;
            let capacity = ring.mask + 1;
            // SAFETY: every active subscriber is past item `seq - capacity` (checked by the caller
            // with Acquire loads), so nobody holds a reference into this slot.
            unsafe { ring.slots[seq & ring.mask].write(Some(value)) };
            self.next = seq + 1;
            self.reclaimed = self.reclaimed.max(self.next.saturating_sub(capacity));
            if let WaitStrategy::Block { .. } = ring.wait {
                ring.published.store(self.next, Ordering::SeqCst);
                if ring.sleepers.load(Ordering::SeqCst) > 0 {
                    ring.wake(self.next, ring.wake_batch);
                }
            } else {
                ring.published.store(self.next, Ordering::Release);
            }
            if self.next & ring.release_mask == 0 {
                self.reclaim();
            }
        }

        fn reclaim(&mut self) {
            let ring = &*self.ring;
            let min = ring.min_cursor();
            if min == GONE {
                return;
            }
            self.min_cursor = min;
            while self.reclaimed < min {
                // SAFETY: as in src/ring.rs.
                unsafe { ring.slots[self.reclaimed & ring.mask].write(None) };
                self.reclaimed += 1;
            }
        }

        pub fn flush(&self) {
            if matches!(self.ring.wait, WaitStrategy::Block { .. }) {
                self.ring.wake(self.next, 0);
            }
        }

        /// Seals the ring (`End::Close`) without dropping the producer. Drop does the same again.
        pub fn close(&self) {
            self.ring.closed.store(true, Ordering::SeqCst);
            self.ring.wake(self.next, 0);
        }

        /// The position the next item will be written at (`writer.next`).
        pub fn next_seq(&self) -> usize {
            self.next
        }

        pub fn ring(&self) -> &Ring<T> {
            &self.ring
        }

        pub fn waiter(&self) -> RoomWaiter<T> {
            RoomWaiter(Arc::clone(&self.ring))
        }

        /// Producer-mediated join: claims a `GONE` cursor slot with cursor = `next`.
        ///
        /// Call only while holding the producer's segment lock, so no write is in progress and
        /// the producer's next scan of the cursors happens after this store. Sound because the
        /// cached `min_cursor` <= every cursor <= `published` == `next`: the joiner never reads a
        /// slot below `next`, and no slot at or above `next` can be overwritten or reclaimed
        /// before the joiner's cursor passes it. A concurrent lock-free `wait_room` scan that
        /// misses the new cursor computes the same minimum, for the same reason.
        pub fn subscribe(&mut self) -> Option<Subscriber<T>> {
            let ring = &*self.ring;
            let index = ring
                .cursors
                .iter()
                .position(|c| c.next.load(Ordering::Acquire) == GONE)?;
            ring.cursors[index].next.store(self.next, Ordering::SeqCst);
            if ring.use_mask {
                ring.live[index / 64].fetch_or(1 << (index % 64), Ordering::SeqCst);
            }
            Some(Subscriber {
                ring: Arc::clone(&self.ring),
                index,
                next: self.next,
                waker: None,
            })
        }
    }

    impl<T> Drop for Producer<T> {
        fn drop(&mut self) {
            self.ring.closed.store(true, Ordering::SeqCst);
            self.ring.wake(self.next, 0);
        }
    }

    /// Waits for room without access to the producer, i.e. without holding its segment lock.
    pub struct RoomWaiter<T>(Arc<Ring<T>>);

    impl<T> RoomWaiter<T> {
        /// Returns once position `seq` can be written; false if every subscriber has gone.
        pub fn wait_room(&self, seq: usize) -> bool {
            let ring = &*self.0;
            let backoff = Backoff::new();
            loop {
                let min = ring.min_cursor();
                if min == GONE {
                    return false;
                }
                if seq < min + ring.capacity() {
                    return true;
                }
                producer_wait(ring.wait, &backoff);
            }
        }
    }

    fn producer_wait(wait: WaitStrategy, backoff: &Backoff) {
        match wait {
            WaitStrategy::Spin => std::hint::spin_loop(),
            WaitStrategy::Yield => backoff.snooze(),
            WaitStrategy::Block { .. } | WaitStrategy::Sleep(_) => {
                if backoff.is_completed() {
                    thread::sleep(Duration::from_micros(20));
                } else {
                    backoff.snooze();
                }
            }
        }
    }

    pub enum Step<C> {
        /// At least one item was handed to `f`; `C` is what `begin` returned.
        Items(C),
        Empty,
        Closed,
    }

    pub struct Subscriber<T> {
        ring: Arc<Ring<T>>,
        index: usize,
        next: usize,
        waker: Option<(ThreadId, Waker)>,
    }

    impl<T> Subscriber<T> {
        /// v0.2 `run`, unchanged apart from the waker registration in `wait`.
        pub fn run<C>(
            &mut self,
            mut begin_batch: impl FnMut() -> C,
            mut f: impl FnMut(&mut C, &T) -> ControlFlow<()>,
        ) {
            let ring = &*self.ring;
            let cursor = &ring.cursors[self.index];
            let backoff = Backoff::new();
            loop {
                let available = ring.published.load(Ordering::Acquire);
                if available == self.next {
                    if ring.closed.load(Ordering::Acquire)
                        && ring.published.load(Ordering::Acquire) == self.next
                    {
                        return;
                    }
                    wait_on(ring, self.index, self.next, &mut self.waker, &backoff);
                    continue;
                }
                backoff.reset();
                let mut ctx = begin_batch();
                while self.next < available {
                    // SAFETY: as in src/ring.rs.
                    let flow = unsafe {
                        ring.slots[self.next & ring.mask]
                            .read(|slot| f(&mut ctx, slot.as_ref().unwrap_unchecked()))
                    };
                    self.next += 1;
                    if flow.is_break() {
                        cursor.next.store(self.next, Ordering::Release);
                        return;
                    }
                    if self.next & ring.release_mask == 0 {
                        cursor.next.store(self.next, Ordering::Release);
                    }
                }
                cursor.next.store(self.next, Ordering::Release);
            }
        }

        /// Hands up to `max` available items to `f`, never waiting. `begin` runs only if there is
        /// at least one item (take the segment lock there); its value comes back with the count
        /// so the caller decides how to unlock. `f` returning Break ends the batch after that
        /// item. The cursor is stored before returning, so a batch end is a clean boundary.
        #[inline]
        pub fn try_batch<C>(
            &mut self,
            max: usize,
            begin: impl FnOnce() -> C,
            mut f: impl FnMut(&mut C, &T) -> ControlFlow<()>,
        ) -> Step<C> {
            let ring = &*self.ring;
            let available = ring.published.load(Ordering::Acquire);
            if available == self.next {
                if ring.closed.load(Ordering::Acquire)
                    && ring.published.load(Ordering::Acquire) == self.next
                {
                    return Step::Closed;
                }
                return Step::Empty;
            }
            let end = available.min(self.next.saturating_add(max));
            let cursor = &ring.cursors[self.index];
            let mut ctx = begin();
            while self.next < end {
                // SAFETY: `next < published` (Acquire), and the producer does not overwrite the
                // slot until our cursor moves past it.
                let flow = unsafe {
                    ring.slots[self.next & ring.mask]
                        .read(|slot| f(&mut ctx, slot.as_ref().unwrap_unchecked()))
                };
                self.next += 1;
                if flow.is_break() {
                    break;
                }
                if self.next & ring.release_mask == 0 {
                    cursor.next.store(self.next, Ordering::Release);
                }
            }
            cursor.next.store(self.next, Ordering::Release);
            Step::Items(ctx)
        }

        /// One waiting step (spin, or park until the producer wakes this cursor).
        pub fn wait(&mut self, backoff: &Backoff) {
            wait_on(&self.ring, self.index, self.next, &mut self.waker, backoff);
        }

        /// The next position this subscriber will read; every position below it is released.
        pub fn position(&self) -> usize {
            self.next
        }

        pub fn ring(&self) -> &Ring<T> {
            &self.ring
        }
    }

    fn wait_on<T>(
        ring: &Ring<T>,
        index: usize,
        next: usize,
        waker: &mut Option<(ThreadId, Waker)>,
        backoff: &Backoff,
    ) {
        match ring.wait {
            WaitStrategy::Spin => std::hint::spin_loop(),
            WaitStrategy::Yield => backoff.snooze(),
            WaitStrategy::Sleep(d) => thread::sleep(d),
            WaitStrategy::Block { timeout, .. } => {
                if !backoff.is_completed() {
                    backoff.snooze();
                    return;
                }
                let cursor = &ring.cursors[index];
                let me = thread::current();
                if !matches!(waker, Some((id, _)) if *id == me.id()) {
                    let id = me.id();
                    *waker = Some((id, Waker::from(Arc::new(ThreadWaker(me)))));
                }
                // Register before `sleeping`, so a producer that sees `sleeping` finds our waker.
                cursor.waker.register(&waker.as_ref().unwrap().1);
                cursor.sleeping.store(true, Ordering::SeqCst);
                ring.sleepers.fetch_add(1, Ordering::SeqCst);
                if ring.published.load(Ordering::SeqCst) == next
                    && !ring.closed.load(Ordering::SeqCst)
                {
                    thread::park_timeout(timeout);
                }
                ring.sleepers.fetch_sub(1, Ordering::SeqCst);
                cursor.sleeping.store(false, Ordering::Relaxed);
            }
        }
    }

    impl<T> Drop for Subscriber<T> {
        fn drop(&mut self) {
            let ring = &*self.ring;
            // Clear the live bit first, then free the slot: a joiner claims a slot only after
            // seeing GONE, so its own bit can never be cleared by a stale leave.
            if ring.use_mask {
                ring.live[self.index / 64]
                    .fetch_and(!(1u64 << (self.index % 64)), Ordering::SeqCst);
            }
            ring.cursors[self.index].next.store(GONE, Ordering::Release);
        }
    }
}

// =====================================================================================
// Helpers (pasted from the plan's snippet, only what is used)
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

/// Latency samples in ns.
#[derive(Default)]
struct Samples(Vec<u64>);

impl Samples {
    fn add(&mut self, d: Duration) {
        self.0.push(d.as_nanos() as u64)
    }
    fn pct(&mut self, p: f64) -> u64 {
        self.0.sort_unstable();
        self.0
            .get(((self.0.len().max(1) - 1) as f64 * p) as usize)
            .copied()
            .unwrap_or(0)
    }
    fn max(&self) -> u64 {
        self.0.iter().copied().max().unwrap_or(0)
    }
    /// `name_p50_us= name_p99_us= name_max_us=`
    fn fields(&mut self, name: &str) -> String {
        format!(
            "{name}_p50_us={:.2} {name}_p99_us={:.2} {name}_max_us={:.2}",
            us(self.pct(0.5)),
            us(self.pct(0.99)),
            us(self.max())
        )
    }
}

fn us(ns: u64) -> f64 {
    ns as f64 / 1000.0
}

struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

struct Violations {
    count: AtomicU64,
    msgs: Mutex<Vec<String>>,
}

impl Violations {
    #[cold]
    fn add(&self, msg: String) {
        if self.count.fetch_add(1, Ordering::Relaxed) < 20 {
            self.msgs.lock().push(msg);
        }
    }
    fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

static VIOL: Violations = Violations {
    count: AtomicU64::new(0),
    msgs: parking_lot::const_mutex(Vec::new()),
};

/// Block numbers dropped by a fused `Discard`, ascending. Written under the inlet lock before any
/// later block is published, so a reader that sees the gap also sees its registration.
static FUSED_DISCARDS: Mutex<Vec<u64>> = parking_lot::const_mutex(Vec::new());

macro_rules! violation {
    ($($t:tt)*) => { VIOL.add(format!($($t)*)) };
}

fn exit_on_violations() {
    let n = VIOL.count();
    if n > 0 {
        for m in VIOL.msgs.lock().iter() {
            eprintln!("VIOLATION: {m}");
        }
        eprintln!("exp=e4: {n} violation(s)");
        std::process::exit(1);
    }
}

// =====================================================================================
// Stages and segments
// =====================================================================================

type Blk = SharedBlock<Vec<u64>>;
/// Word 1 of every block is word 0 ^ K.
const K: u64 = 0x9E37_79B9_7F4A_7C15;

/// What travels through ring E (and E2): the writer stamps the ring position.
#[derive(Clone)]
struct QItem {
    pos: u64,
    blk: Blk,
}

/// The sequence number an X checks: block number in the inlet segment, ring position after it.
trait HasSeq {
    fn seq(&self) -> u64;
}
impl HasSeq for u64 {
    fn seq(&self) -> u64 {
        *self
    }
}
impl HasSeq for Blk {
    fn seq(&self) -> u64 {
        self[0]
    }
}
impl HasSeq for QItem {
    fn seq(&self) -> u64 {
        self.pos
    }
}

/// A block as a stage receives it: borrowed in place from a ring slot, or owned.
enum In<'a, T> {
    Borrowed(&'a T),
    Owned(T),
}

impl<T: Clone> In<'_, T> {
    #[inline]
    fn get(&self) -> &T {
        match self {
            In::Borrowed(t) => t,
            In::Owned(t) => t,
        }
    }
    #[inline]
    fn into_owned(self) -> T {
        match self {
            In::Borrowed(t) => t.clone(),
            In::Owned(t) => t,
        }
    }
}

/// A T -> T stage: one input, zero or one output; `drain` emits held state (Drain / finish).
trait Stage<T>: Send {
    fn process<'a>(&mut self, x: In<'a, T>) -> Option<In<'a, T>>;
    fn drain(&mut self, _out: &mut Vec<T>) {}
    fn report(&self) -> Option<XReport> {
        None
    }
    fn count(&self) -> u64 {
        0
    }
}

/// Pass-through that counts blocks (so it does a little work, like a stats stage).
struct Identity {
    n: u64,
}

impl<T> Stage<T> for Identity {
    #[inline]
    fn process<'a>(&mut self, x: In<'a, T>) -> Option<In<'a, T>> {
        self.n += 1;
        Some(x)
    }
    fn count(&self) -> u64 {
        self.n
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct XReport {
    first: Option<u64>,
    last: u64,
    count: u64,
    /// Inputs that did not follow the previous one.
    broken: u64,
}

/// The inserted processor: identity that holds back up to `hold` blocks (deviation 4) and records
/// what it saw.
struct XStage<T> {
    hold: usize,
    held: VecDeque<T>,
    rep: XReport,
}

impl<T> XStage<T> {
    fn new(hold: usize) -> Self {
        Self {
            hold,
            held: VecDeque::with_capacity(hold + 1),
            rep: XReport::default(),
        }
    }
}

impl<T: Clone + HasSeq + Send> Stage<T> for XStage<T> {
    fn process<'a>(&mut self, x: In<'a, T>) -> Option<In<'a, T>> {
        let s = x.get().seq();
        if self.rep.first.is_none() {
            self.rep.first = Some(s);
        } else if s != self.rep.last + 1 {
            self.rep.broken += 1;
        }
        self.rep.last = s;
        self.rep.count += 1;
        if self.hold == 0 {
            return Some(x);
        }
        self.held.push_back(x.into_owned());
        if self.held.len() > self.hold {
            self.held.pop_front().map(In::Owned)
        } else {
            None
        }
    }
    fn drain(&mut self, out: &mut Vec<T>) {
        out.extend(self.held.drain(..));
    }
    fn report(&self) -> Option<XReport> {
        Some(self.rep)
    }
}

/// Where a segment's chain ends: a queue writer or a checking sink.
trait Terminal<T>: Send {
    fn push(&mut self, x: In<'_, T>);
}

struct Seg<T, Term> {
    chain: Vec<Box<dyn Stage<T>>>,
    term: Term,
    /// Blocks that have entered this segment: the `switch_seq` of fused and head edits.
    input_seq: u64,
}

impl<T: Clone + 'static, Term: Terminal<T>> Seg<T, Term> {
    fn new(stages: usize, term: Term) -> Self {
        let mut chain: Vec<Box<dyn Stage<T>>> = Vec::with_capacity(stages + 1);
        for _ in 0..stages {
            chain.push(Box::new(Identity { n: 0 }));
        }
        Self {
            chain,
            term,
            input_seq: 0,
        }
    }

    #[inline]
    fn push(&mut self, x: In<'_, T>) {
        self.input_seq += 1;
        self.run_from(0, x);
    }

    /// Depth-first through `chain[start..]`, then the terminal.
    #[inline]
    fn run_from(&mut self, start: usize, mut x: In<'_, T>) {
        for stage in self.chain[start..].iter_mut() {
            match stage.process(x) {
                Some(y) => x = y,
                None => return,
            }
        }
        self.term.push(x);
    }

    /// End of stream: each stage's held state flows on through the rest, in chain order.
    fn finish(&mut self) {
        let mut out = Vec::new();
        for i in 0..self.chain.len() {
            self.chain[i].drain(&mut out);
            for t in out.drain(..) {
                self.run_from(i + 1, In::Owned(t));
            }
        }
    }
}

/// A segment plus the edit hook (D1): one lock per batch, a flag the editor raises while waiting.
struct Shared<S> {
    lock: Mutex<S>,
    editor_waiting: CachePadded<AtomicBool>,
}

impl<S> Shared<S> {
    fn new(s: S) -> Self {
        Self {
            lock: Mutex::new(s),
            editor_waiting: CachePadded::new(AtomicBool::new(false)),
        }
    }

    /// End of a driver batch. With `ctl`: one Relaxed load; if an editor waits, hand it the lock.
    #[inline(always)]
    fn end_batch(&self, g: MutexGuard<'_, S>, ctl: bool) {
        if ctl && self.editor_waiting.load(Ordering::Relaxed) {
            MutexGuard::unlock_fair(g);
        } else {
            drop(g);
        }
    }

    /// End of a batch in the graph modes, per `--ctl`.
    #[inline]
    fn end_batch_graph(&self, g: MutexGuard<'_, S>, ctl: Ctl) {
        match ctl {
            Ctl::Off => drop(g),
            Ctl::On | Ctl::Nolock => self.end_batch(g, true),
            Ctl::Defer => {
                if self.editor_waiting.load(Ordering::Relaxed) {
                    MutexGuard::unlock_fair(g);
                    // unlock_fair only hands the lock to a waiter that has already parked; one that
                    // is still spinning would lose to our next lock(). The editor clears the flag
                    // once it holds the lock.
                    let t = Instant::now();
                    while self.editor_waiting.load(Ordering::Relaxed)
                        && t.elapsed() < Duration::from_micros(20)
                    {
                        std::hint::spin_loop();
                    }
                } else {
                    drop(g);
                }
            }
        }
    }

    /// Returns the guard and when it was acquired.
    fn editor_lock(&self) -> (MutexGuard<'_, S>, Instant) {
        self.editor_waiting.store(true, Ordering::Relaxed);
        let g = self.lock.lock();
        self.editor_waiting.store(false, Ordering::Relaxed);
        (g, Instant::now())
    }
}

// =====================================================================================
// Mode cost-segment (H1a)
// =====================================================================================

const CTL_OFF: u8 = 0;
const CTL_ON: u8 = 1;
const CTL_NOLOCK: u8 = 2;

#[derive(Default)]
struct SumTerm {
    expect: u64,
    bad: u64,
    sum: u64,
}

impl Terminal<u64> for SumTerm {
    #[inline]
    fn push(&mut self, x: In<'_, u64>) {
        let v = *x.get();
        if v != self.expect {
            self.bad += 1;
        }
        self.expect = v + 1;
        self.sum = self.sum.wrapping_add(v);
    }
}

struct ReadTerm {
    expect_idx: u64,
    len: u64,
    bad: u64,
    x: u64,
    n: u64,
}

impl Terminal<Blk> for ReadTerm {
    #[inline]
    fn push(&mut self, b: In<'_, Blk>) {
        let b = b.get();
        // make_pool fills block i with the value i.
        if b[0] != self.expect_idx {
            self.bad += 1;
        }
        self.expect_idx += 1;
        if self.expect_idx == self.len {
            self.expect_idx = 0;
        }
        self.x ^= bench::sum(b);
        self.n += 1;
    }
}

/// One batch of the u64 segment: blocks `seq..end`. Shared by every `--ctl` variant and never
/// inlined, so the per-block code is byte-identical across variants and only the per-batch
/// wrapper (lock, flag, unlock) differs. Separately monomorphized inner loops differed by far more
/// than the 1% H1a target (smoke: `nolock` swung from 25% faster to 10% slower than `off` with
/// one escape change), which would have swamped the variable under test.
#[inline(never)]
fn seg_batch_u64(seg: &mut Seg<u64, SumTerm>, mut seq: u64, end: u64) -> u64 {
    while seq < end {
        seg.push(In::Owned(seq));
        seq += 1;
    }
    seq
}

/// One batch of the block segment (see `seg_batch_u64`): `count` pool blocks from `idx`.
#[inline(never)]
fn seg_batch_block(
    seg: &mut Seg<Blk, ReadTerm>,
    pool: &[Blk],
    mut idx: usize,
    count: u64,
) -> usize {
    for _ in 0..count {
        seg.push(In::Borrowed(&pool[idx]));
        idx += 1;
        if idx == pool.len() {
            idx = 0;
        }
    }
    idx
}

fn cost_seg_u64<const CTL: u8>(stages: usize, n: u64, batch: u64) -> (Duration, Seg<u64, SumTerm>) {
    let mut sh = Shared::new(Seg::new(stages, SumTerm::default()));
    // The segment escapes in every variant, as a real (Arc-shared) one does.
    black_box(&mut sh);
    let start = Instant::now();
    let mut seq = 0u64;
    while seq < n {
        let end = (seq + batch).min(n);
        if CTL == CTL_NOLOCK {
            seq = seg_batch_u64(sh.lock.get_mut(), seq, end);
        } else {
            let mut g = sh.lock.lock();
            seq = seg_batch_u64(&mut g, seq, end);
            sh.end_batch(g, CTL == CTL_ON);
        }
    }
    (start.elapsed(), sh.lock.into_inner())
}

fn cost_seg_block<const CTL: u8>(
    stages: usize,
    n: u64,
    batch: u64,
    pool: &[Blk],
) -> (Duration, Seg<Blk, ReadTerm>) {
    let term = ReadTerm {
        expect_idx: 0,
        len: pool.len() as u64,
        bad: 0,
        x: 0,
        n: 0,
    };
    let mut sh = Shared::new(Seg::new(stages, term));
    black_box(&mut sh); // as in cost_seg_u64
    let mut idx = 0usize;
    let start = Instant::now();
    let mut seq = 0u64;
    while seq < n {
        let count = batch.min(n - seq);
        if CTL == CTL_NOLOCK {
            idx = seg_batch_block(sh.lock.get_mut(), pool, idx, count);
        } else {
            let mut g = sh.lock.lock();
            idx = seg_batch_block(&mut g, pool, idx, count);
            sh.end_batch(g, CTL == CTL_ON);
        }
        seq += count;
    }
    (start.elapsed(), sh.lock.into_inner())
}

fn check_stage_counts<T, Term>(seg: &Seg<T, Term>, n: u64) {
    for (i, s) in seg.chain.iter().enumerate() {
        if s.count() != n {
            violation!("stage {i} saw {} of {n} blocks", s.count());
        }
    }
}

fn run_cost_segment(args: &Args, load1: f64) {
    let variant = match args.ctl {
        Ctl::Off => "ctl-off",
        Ctl::On => "ctl-on",
        Ctl::Nolock => "nolock",
        Ctl::Defer => unreachable!(),
    };
    let batch = args.batch.max(1) as u64;
    let s = args.stages;
    match args.payload {
        Payload::U64 => {
            let n = args.numblocks.unwrap_or(50_000_000) as u64;
            let (el, seg) = match args.ctl {
                Ctl::Off => cost_seg_u64::<CTL_OFF>(s, n, batch),
                Ctl::On => cost_seg_u64::<CTL_ON>(s, n, batch),
                Ctl::Nolock => cost_seg_u64::<CTL_NOLOCK>(s, n, batch),
                Ctl::Defer => unreachable!(),
            };
            check_stage_counts(&seg, n);
            let want = if n == 0 {
                0
            } else {
                (n as u128 * (n as u128 - 1) / 2) as u64
            };
            if seg.term.bad != 0 || seg.term.sum != want {
                violation!(
                    "u64 sink: {} out of order, sum {} != {want}",
                    seg.term.bad,
                    seg.term.sum
                );
            }
            black_box(seg.term.sum);
            let secs = el.as_secs_f64();
            println!(
                "exp=e4 variant={variant} mode=cost-segment payload=u64 batch={batch} stages={s} \
                 metric={:.2} mblk_s={:.2} ns_block={:.3} blocks={n} secs={secs:.3} violations={} \
                 load1={load1:.2}",
                n as f64 / secs / 1e6,
                n as f64 / secs / 1e6,
                secs * 1e9 / n as f64,
                VIOL.count()
            );
        }
        Payload::Block => {
            let words = (args.blocksize / 8).max(1);
            let pool: Vec<Blk> = bench::make_pool(args.pool_mib << 20, words * 8)
                .into_iter()
                .map(SharedBlock::new)
                .collect();
            let slices: Vec<&[u64]> = pool.iter().map(|b| b.as_slice()).collect();
            let ceiling = bench::single_core_ceiling(&slices);
            let n = args.numblocks.unwrap_or(3_000_000) as u64;
            let (el, seg) = match args.ctl {
                Ctl::Off => cost_seg_block::<CTL_OFF>(s, n, batch, &pool),
                Ctl::On => cost_seg_block::<CTL_ON>(s, n, batch, &pool),
                Ctl::Nolock => cost_seg_block::<CTL_NOLOCK>(s, n, batch, &pool),
                Ctl::Defer => unreachable!(),
            };
            check_stage_counts(&seg, n);
            if seg.term.bad != 0 || seg.term.n != n {
                violation!(
                    "block sink: {} wrong blocks, saw {} of {n}",
                    seg.term.bad,
                    seg.term.n
                );
            }
            black_box(seg.term.x);
            bench::report(
                1,
                words * 8,
                0,
                n as usize,
                el,
                Some(ceiling),
                &format!(
                    "exp=e4 variant={variant} mode=cost-segment payload=block batch={batch} \
                     stages={s} blocks={n} pool_mib={} violations={} load1={load1:.2}",
                    args.pool_mib,
                    VIOL.count()
                ),
            );
        }
    }
    exit_on_violations();
}

// =====================================================================================
// Mode cost-spare (H1b)
// =====================================================================================

/// Producer thread pushes `n` pool blocks one at a time (v0.2 `push`); every consumer checks it
/// gets exactly the pool sequence by pointer (no touch of block memory unless `read`).
macro_rules! transport {
    ($mk:expr, $pool:expr, $n:expr, $consumers:expr, $read:expr) => {{
        let (mut prod, subs) = $mk;
        let pool: &[Blk] = $pool;
        let n: usize = $n;
        let read: bool = $read;
        let barrier = Barrier::new($consumers + 1);
        thread::scope(|s| {
            let handles: Vec<_> = subs
                .into_iter()
                .map(|mut sub| {
                    let barrier = &barrier;
                    s.spawn(move || {
                        barrier.wait();
                        let (mut got, mut bad, mut x, mut idx) = (0usize, 0usize, 0u64, 0usize);
                        sub.run(
                            || (),
                            |_, b: &Blk| {
                                if !b.ptr_eq(&pool[idx]) {
                                    bad += 1;
                                }
                                idx += 1;
                                if idx == pool.len() {
                                    idx = 0;
                                }
                                got += 1;
                                if read {
                                    x ^= bench::sum(b);
                                }
                                ControlFlow::Continue(())
                            },
                        );
                        (got, bad, x)
                    })
                })
                .collect();
            barrier.wait();
            let start = Instant::now();
            let mut idx = 0;
            for _ in 0..n {
                if prod.push(pool[idx].clone()).is_err() {
                    panic!("every subscriber has gone");
                }
                idx += 1;
                if idx == pool.len() {
                    idx = 0;
                }
            }
            prod.flush();
            drop(prod);
            for (i, h) in handles.into_iter().enumerate() {
                let (got, bad, x) = h.join().unwrap();
                black_box(x);
                if got != n || bad != 0 {
                    violation!("consumer {i}: {got} of {n} blocks, {bad} out of sequence");
                }
            }
            start.elapsed()
        })
    }};
}

fn run_cost_spare(args: &Args, load1: f64) {
    let words = (args.blocksize / 8).max(1);
    let pool: Vec<Blk> = bench::make_pool(args.pool_mib << 20, words * 8)
        .into_iter()
        .map(SharedBlock::new)
        .collect();
    let ceiling = args.read.then(|| {
        let slices: Vec<&[u64]> = pool.iter().map(|b| b.as_slice()).collect();
        bench::single_core_ceiling(&slices)
    });
    let n = args.numblocks.unwrap_or(8_000_000);
    let c = args.consumers.max(1);
    let elapsed = match args.ring {
        RingKind::V02 => transport!(
            ring02::ring::<Blk>(args.depth, c, ring02::WaitStrategy::default()),
            &pool,
            n,
            c,
            args.read
        ),
        RingKind::Local => transport!(
            ring4::ring::<Blk>(
                args.depth,
                c,
                args.spare,
                args.bitmask,
                WaitStrategy::default()
            ),
            &pool,
            n,
            c,
            args.read
        ),
    };
    let variant = match args.ring {
        RingKind::V02 => "v02".to_string(),
        RingKind::Local => format!(
            "spare{}{}",
            args.spare,
            if args.bitmask { "-mask" } else { "" }
        ),
    };
    let (spare, mask) = match args.ring {
        RingKind::V02 => (0, false),
        RingKind::Local => (args.spare, args.bitmask),
    };
    bench::report(
        c,
        words * 8,
        args.depth,
        n,
        elapsed,
        ceiling,
        &format!(
            "exp=e4 variant={variant} mode=cost-spare ring={:?} spare={spare} bitmask={} {} \
             blocks={n} pool_mib={} violations={} load1={load1:.2}{}",
            args.ring,
            mask as u8,
            if args.read { "read" } else { "noread" },
            args.pool_mib,
            VIOL.count(),
            if c + 1 > 8 { " oversub" } else { "" }
        )
        .to_lowercase(),
    );
    exit_on_violations();
}

// =====================================================================================
// The editable graph (stress, latency, storm)
// =====================================================================================

/// Recycled blocks from a pool of `pool.len()` buffers (64 MiB by default, so readers stream from
/// DRAM): the oldest buffer is reused once every reader is done with it. Only words 0 and 1 are
/// written per block.
struct Source {
    inflight: VecDeque<Blk>,
    fresh: Vec<Vec<u64>>,
    words: usize,
    seq: u64,
    allocations: u64,
}

impl Source {
    fn new(pool: Vec<Vec<u64>>, words: usize) -> Self {
        Self {
            inflight: VecDeque::with_capacity(pool.len() + 1),
            fresh: pool,
            words,
            seq: 0,
            allocations: 0,
        }
    }

    #[inline]
    fn next(&mut self) -> Blk {
        let s = self.seq;
        self.seq += 1;
        let mut buf = match self.fresh.pop() {
            Some(b) => b,
            None => match self.inflight.pop_front().unwrap().try_into_writable() {
                Ok(w) => w.into_inner(),
                Err(_busy) => {
                    self.allocations += 1;
                    vec![0u64; self.words]
                }
            },
        };
        buf[0] = s;
        buf[1] = s ^ K;
        let b = SharedBlock::new(buf);
        self.inflight.push_back(b.clone());
        b
    }
}

/// Terminal of the inlet segment: writes into ring E, stashing when it is full (D4).
struct QueueWriter {
    prod: ring4::Producer<QItem>,
    stash: VecDeque<QItem>,
}

impl QueueWriter {
    /// Moves stashed items into the ring while there is room. True once the stash is empty.
    fn flush_stash(&mut self) -> bool {
        while let Some(it) = self.stash.pop_front() {
            if it.pos != self.prod.next_seq() as u64 {
                violation!(
                    "stash: item stamped {} lands at {}",
                    it.pos,
                    self.prod.next_seq()
                );
            }
            if let Err(it) = self.prod.try_push(it) {
                self.stash.push_front(it);
                return false;
            }
        }
        true
    }
}

impl Terminal<Blk> for QueueWriter {
    #[inline]
    fn push(&mut self, x: In<'_, Blk>) {
        // Stashed items land in order right after `next`, so their position is known now.
        let pos = (self.prod.next_seq() + self.stash.len()) as u64;
        let it = QItem {
            pos,
            blk: x.into_owned(),
        };
        if !self.stash.is_empty() {
            self.stash.push_back(it);
        } else if let Err(it) = self.prod.try_push(it) {
            self.stash.push_back(it);
        }
    }
}

/// B's terminal: ring positions must be contiguous except where a head Discard dropped items.
struct BCheck {
    expect: u64,
    /// Positions dropped by head Discards, ascending (written by the editor under B's lock).
    gaps: VecDeque<u64>,
    read: bool,
    x: u64,
    n: u64,
}

impl BCheck {
    #[cold]
    fn gap(&mut self, pos: u64) {
        if pos < self.expect {
            violation!(
                "B: position {pos} after {} (duplicate or reorder)",
                self.expect - 1
            );
            return;
        }
        for missing in self.expect..pos {
            if self.gaps.front() == Some(&missing) {
                self.gaps.pop_front();
            } else {
                violation!("B: lost position {missing}");
            }
        }
    }
}

impl Terminal<QItem> for BCheck {
    #[inline]
    fn push(&mut self, it: In<'_, QItem>) {
        let it = it.get();
        if it.pos != self.expect {
            self.gap(it.pos);
        }
        self.expect = it.pos + 1;
        self.n += 1;
        let b = &it.blk;
        if b[1] != b[0] ^ K {
            violation!("B: corrupt block at position {}", it.pos);
        }
        if self.read {
            self.x ^= bench::sum(b);
        }
    }
}

/// A plain subscriber of E (C0, C1, ...): sees every position, every block except registered
/// fused Discards.
struct CCheck {
    id: usize,
    expect_pos: u64,
    expect_seq: u64,
    reg_idx: usize,
    read: bool,
    x: u64,
    n: u64,
    gaps_accepted: u64,
}

impl CCheck {
    #[inline]
    fn check(&mut self, it: &QItem) {
        if it.pos != self.expect_pos {
            violation!(
                "C{}: position {} where {} was due",
                self.id,
                it.pos,
                self.expect_pos
            );
        }
        self.expect_pos = it.pos + 1;
        let b = &it.blk;
        let s = b[0];
        if b[1] != s ^ K {
            violation!("C{}: corrupt block at position {}", self.id, it.pos);
        }
        if s != self.expect_seq {
            self.seq_gap(s);
        }
        self.expect_seq = s + 1;
        self.n += 1;
        if self.read {
            self.x ^= bench::sum(b);
        }
    }

    #[cold]
    fn seq_gap(&mut self, s: u64) {
        if s < self.expect_seq {
            violation!(
                "C{}: block {s} after {} (duplicate or reorder)",
                self.id,
                self.expect_seq - 1
            );
            return;
        }
        let reg = FUSED_DISCARDS.lock();
        for missing in self.expect_seq..s {
            if reg.get(self.reg_idx) == Some(&missing) {
                self.reg_idx += 1;
                self.gaps_accepted += 1;
            } else {
                violation!("C{}: lost block {missing}", self.id);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Fused,
    Head,
    Tap,
    /// handoff and unhandoff (one toggle, deviation 7)
    Async,
}

fn parse_kinds(s: &str) -> Vec<Kind> {
    let mut v = Vec::new();
    for k in s.split(',').map(str::trim).filter(|k| !k.is_empty()) {
        let ks: &[Kind] = match k {
            "none" => &[],
            "all" => &[Kind::Fused, Kind::Head, Kind::Tap, Kind::Async],
            "fused" => &[Kind::Fused],
            "head" => &[Kind::Head],
            "tap" => &[Kind::Tap],
            "handoff" | "unhandoff" => &[Kind::Async],
            other => {
                eprintln!(
                    "unknown kind {other:?} (fused, head, tap, handoff, unhandoff, all, none)"
                );
                std::process::exit(64);
            }
        };
        for &k in ks {
            if !v.contains(&k) {
                v.push(k);
            }
        }
    }
    v
}

fn kinds_name(kinds: &[Kind]) -> String {
    if kinds.is_empty() {
        return "none".into();
    }
    kinds
        .iter()
        .map(|k| match k {
            Kind::Fused => "fused",
            Kind::Head => "head",
            Kind::Tap => "tap",
            Kind::Async => "handoff",
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[derive(Clone, Copy)]
struct Cfg {
    batch: usize,
    ctl: Ctl,
    hold: usize,
    e2_depth: usize,
    wait: WaitStrategy,
    inject: Inject,
}

/// Deliberate protocol bugs (hidden `--inject`), to show that the checkers catch each class of
/// fault. Every one of them must make the run report violations and exit 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Inject {
    None,
    /// fused remove(Drain) drops X's held blocks without registering them (loss)
    DrainDrop,
    /// head remove(Drain) emits X's held blocks newest first (reorder)
    DrainReorder,
    /// the tap is joined one position late (switch_seq != first block seen)
    TapLate,
    /// X after a handoff silently skips the first block it reads (loss on B's route)
    HandoffSkip,
    /// fused insert reports switch_seq + 1 (inexact switch point)
    SwitchOff,
}

type InletSeg = Shared<Seg<Blk, QueueWriter>>;
type BSeg = Shared<Seg<QItem, BCheck>>;
type Bind = (ring4::Subscriber<QItem>, ring4::Producer<QItem>);

struct HandoffReq {
    bind: SyncSender<Bind>,
    reply: SyncSender<u64>,
}

/// Pipe-level control of B (not the segment lock): a pending handoff.
struct BCtl {
    pending: CachePadded<AtomicBool>,
    req: Mutex<Option<HandoffReq>>,
    /// B reads E itself (not handed off, not draining E2).
    on_e: AtomicBool,
}

#[derive(Default)]
struct XCtl {
    pending: CachePadded<AtomicBool>,
    reply: Mutex<Option<SyncSender<(u64, XReport)>>>,
}

struct TapJob {
    sub: ring4::Subscriber<QItem>,
    switch: u64,
    reply: SyncSender<TapReport>,
}

#[derive(Default)]
struct TapReport {
    first: Option<u64>,
    count: u64,
    broken: u64,
}

/// The inlet: generates blocks outside the lock, one lock per batch, stashes at a full queue and
/// waits for room outside the lock (D4). Runs until `stop`, then finishes and closes E.
fn inlet_driver(
    inlet: &InletSeg,
    mut source: Source,
    cfg: Cfg,
    stop: &AtomicBool,
    produced: &AtomicU64,
) -> (u64, u64, u64) {
    let waiter = inlet.lock.lock().term.prod.waiter();
    let mut pending: VecDeque<Blk> = VecDeque::with_capacity(cfg.batch);
    let mut wait_for: Option<usize> = None;
    loop {
        if let Some(seq) = wait_for.take() {
            if !waiter.wait_room(seq) {
                violation!("inlet: every subscriber of E has gone");
                break;
            }
        }
        if stop.load(Ordering::Relaxed) {
            if pending.is_empty() {
                break;
            }
        } else {
            while pending.len() < cfg.batch {
                pending.push_back(source.next());
            }
        }
        let mut g = inlet.lock.lock();
        if g.term.flush_stash() {
            for _ in 0..cfg.batch {
                let Some(b) = pending.pop_front() else { break };
                g.push(In::Owned(b));
                if !g.term.stash.is_empty() {
                    break; // finish this input block, then stop reading
                }
            }
        }
        if !g.term.stash.is_empty() {
            wait_for = Some(g.term.prod.next_seq());
        }
        inlet.end_batch_graph(g, cfg.ctl);
        produced.store(source.seq, Ordering::Relaxed);
    }
    let mut g = inlet.lock.lock();
    g.finish();
    while !g.term.flush_stash() {
        let seq = g.term.prod.next_seq();
        drop(g);
        let room = waiter.wait_room(seq);
        g = inlet.lock.lock();
        if !room {
            violation!(
                "inlet: every subscriber of E left with {} blocks stashed",
                g.term.stash.len()
            );
            g.term.stash.clear();
        }
    }
    let written = g.term.prod.next_seq() as u64;
    g.term.prod.close();
    (source.seq, written, source.allocations)
}

/// B's pipe: reads E (or E2 while handed off) in batches under its segment lock; handles a
/// handoff request at a batch boundary; resumes E from E2's in-band handoff.
fn b_pipe(sub: ring4::Subscriber<QItem>, seg: &BSeg, ctl: &BCtl, cfg: Cfg) {
    enum BIn {
        E(ring4::Subscriber<QItem>),
        E2(ring4::Subscriber<QItem>),
        Done,
    }
    let mut input = BIn::E(sub);
    let backoff = Backoff::new();
    loop {
        if ctl.pending.load(Ordering::Relaxed) && matches!(input, BIn::E(_)) {
            if let Some(req) = ctl.req.lock().take() {
                ctl.pending.store(false, Ordering::Relaxed);
                let BIn::E(esub) = std::mem::replace(&mut input, BIn::Done) else {
                    unreachable!()
                };
                let p = esub.position() as u64;
                let (e2p, mut e2s) = ring4::ring::<QItem>(cfg.e2_depth, 1, 0, false, cfg.wait);
                ctl.on_e.store(false, Ordering::Release);
                req.bind
                    .send((esub, e2p))
                    .expect("X thread is waiting for its input");
                input = BIn::E2(e2s.pop().unwrap());
                let _ = req.reply.send(p);
            }
        }
        let sub = match &mut input {
            BIn::E(s) | BIn::E2(s) => s,
            BIn::Done => unreachable!(),
        };
        match sub.try_batch(
            cfg.batch,
            || seg.lock.lock(),
            |g, it| {
                g.push(In::Borrowed(it));
                ControlFlow::Continue(())
            },
        ) {
            Step::Items(g) => {
                seg.end_batch_graph(g, cfg.ctl);
                backoff.reset();
            }
            Step::Empty => sub.wait(&backoff),
            Step::Closed => {
                let BIn::E2(e2) = std::mem::replace(&mut input, BIn::Done) else {
                    break; // E itself ended: end of stream
                };
                let back = e2.ring().handoff.lock().take();
                match back {
                    Some(esub) => {
                        input = BIn::E(esub);
                        ctl.on_e.store(true, Ordering::Release);
                        backoff.reset();
                    }
                    None => break, // X saw E end and closed E2 normally
                }
            }
        }
    }
    seg.lock.lock().finish();
}

/// X after a handoff: reads E at B's old cursor, writes E2. On request (unhandoff) it flushes,
/// parks E's reader in E2's handoff slot and seals E2 (`End::Handoff`), all in band.
fn x_pipe(bind: Receiver<Bind>, ctl: Arc<XCtl>, hold: usize, batch: usize, inject: Inject) {
    let Ok((mut esub, mut e2p)) = bind.recv() else {
        return;
    };
    let mut x = XStage::<QItem>::new(hold);
    let mut skip = inject == Inject::HandoffSkip;
    let mut stash: VecDeque<QItem> = VecDeque::new();
    let waiter = e2p.waiter();
    let backoff = Backoff::new();
    let unhandoff = loop {
        while let Some(it) = stash.pop_front() {
            if let Err(it) = e2p.try_push(it) {
                stash.push_front(it);
                break;
            }
        }
        if !stash.is_empty() {
            if !waiter.wait_room(e2p.next_seq()) {
                violation!("X: B left E2 while X was running");
                break false;
            }
            continue;
        }
        if ctl.pending.load(Ordering::Acquire) {
            break true;
        }
        match esub.try_batch(
            batch,
            || (),
            |_, it| {
                if skip {
                    skip = false;
                    return ControlFlow::Continue(());
                }
                if let Some(y) = x.process(In::Borrowed(it)) {
                    let y = y.into_owned();
                    if !stash.is_empty() {
                        stash.push_back(y);
                    } else if let Err(y) = e2p.try_push(y) {
                        stash.push_back(y);
                    }
                }
                if stash.is_empty() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            },
        ) {
            Step::Items(_) => backoff.reset(),
            Step::Empty => esub.wait(&backoff),
            Step::Closed => break false,
        }
    };
    // Drain: the stash, then X's held state, in order (B is draining E2, so waiting is fine).
    let mut held = Vec::new();
    x.drain(&mut held);
    for it in stash.drain(..).chain(held) {
        if e2p.push(it).is_err() {
            violation!("X: B left E2 during the drain");
            break;
        }
    }
    let q = esub.position() as u64;
    let rep = x.report().unwrap();
    if unhandoff {
        *e2p.ring().handoff.lock() = Some(esub);
        let reply = ctl.reply.lock().take();
        drop(e2p); // seal E2 after X's last output
        if let Some(r) = reply {
            let _ = r.send((q, rep));
        }
    } else {
        drop(esub);
        drop(e2p);
    }
}

/// Hosts one tap at a time (deviation 8): checks it sees exactly the positions from its
/// `switch_seq` on; leaves (cursor -> GONE) when asked.
fn tap_runner(rx: Receiver<TapJob>, stop: &AtomicBool, batch: usize) {
    while let Ok(TapJob {
        mut sub,
        switch,
        reply,
    }) = rx.recv()
    {
        let mut rep = TapReport::default();
        let mut expect = switch;
        let backoff = Backoff::new();
        loop {
            if stop.load(Ordering::Acquire) {
                break;
            }
            match sub.try_batch(
                batch,
                || (),
                |_, it| {
                    if rep.first.is_none() {
                        rep.first = Some(it.pos);
                    }
                    if it.pos != expect {
                        rep.broken += 1;
                    }
                    expect = it.pos + 1;
                    rep.count += 1;
                    ControlFlow::Continue(())
                },
            ) {
                Step::Items(_) => backoff.reset(),
                Step::Empty => sub.wait(&backoff),
                Step::Closed => break,
            }
        }
        drop(sub); // detach
        stop.store(false, Ordering::Release);
        let _ = reply.send(rep);
    }
}

#[derive(Default)]
struct KindStats {
    edits: u64,
    lat: Samples,
    hold: Samples,
}

#[derive(Default)]
struct EditorOut {
    fused: KindStats,
    head: KindStats,
    tap: KindStats,
    tap_detach: Samples,
    handoff: KindStats,
    unhandoff: KindStats,
    spawn: Samples,
    fused_discards: u64,
    head_discards: u64,
    no_slot: u64,
}

fn check_x(what: &str, r: XReport, s_in: u64, s_out: u64) {
    let want = s_out.wrapping_sub(s_in);
    let ok = s_out >= s_in
        && r.count == want
        && r.broken == 0
        && (want == 0 || (r.first == Some(s_in) && r.last == s_out - 1));
    if !ok {
        violation!(
            "{what} X: switch {s_in}..{s_out}, saw first={:?} last={} count={} breaks={}",
            r.first,
            r.last,
            r.count,
            r.broken
        );
    }
}

struct Editor {
    kinds: Vec<Kind>,
    target: u64,
    rate: f64,
    seconds: Option<f64>,
    /// storm mode: edit until the producer has made this many blocks
    storm_blocks: Option<u64>,
    rng: XorShift,
    cfg: Cfg,
    inlet: Arc<InletSeg>,
    bseg: Arc<BSeg>,
    bctl: Arc<BCtl>,
    b_thread: Thread,
    tap_tx: Option<SyncSender<TapJob>>,
    tap_stop: Arc<CachePadded<AtomicBool>>,
    tap_thread: Thread,
    produced: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    fused: Option<(usize, u64)>,
    head: Option<u64>,
    tap: Option<(u64, Receiver<TapReport>)>,
    xpipe: Option<(u64, Arc<XCtl>, JoinHandle<()>)>,
    out: EditorOut,
    /// Most blocks an inserted X / tap / handoff stays before it may be removed.
    dwell: u64,
    /// Per kind: producer block count at which the active edit's removal is due.
    due: [u64; 4],
}

enum Pick {
    Kind(Kind),
    /// Kinds remain, but every active one is still in its dwell.
    Wait,
    Done,
}

impl Editor {
    fn run(mut self, barrier: &Barrier) -> EditorOut {
        barrier.wait();
        let start = Instant::now();
        let interval = (self.rate > 0.0).then(|| Duration::from_secs_f64(1.0 / self.rate));
        let mut next_at = start;
        'edits: loop {
            if self.finished(start) {
                break;
            }
            if self.kinds.is_empty() {
                thread::sleep(Duration::from_micros(500));
                continue;
            }
            if let Some(iv) = interval {
                next_at += iv;
                loop {
                    let now = Instant::now();
                    if now >= next_at {
                        break;
                    }
                    if self.finished(start) {
                        break 'edits;
                    }
                    thread::sleep((next_at - now).min(Duration::from_millis(1)));
                }
            }
            let kind = loop {
                match self.pick() {
                    Pick::Kind(k) => break k,
                    Pick::Done => break 'edits,
                    Pick::Wait if self.finished(start) => break 'edits,
                    Pick::Wait => thread::yield_now(),
                }
            };
            self.edit(kind, false);
            if self.active(kind) {
                let dwell = self.rng.below(self.dwell + 1);
                self.due[kind as usize] = self.produced.load(Ordering::Relaxed) + dwell;
            }
        }
        // Leave the original topology, checking every X still in place.
        if self.fused.is_some() {
            self.edit(Kind::Fused, true);
        }
        if self.head.is_some() {
            self.edit(Kind::Head, true);
        }
        if self.tap.is_some() {
            self.edit(Kind::Tap, true);
        }
        if self.xpipe.is_some() {
            self.edit(Kind::Async, true);
        }
        self.stop.store(true, Ordering::Release);
        self.tap_tx = None; // ends the tap runner
        self.out
    }

    fn done(&self, k: Kind) -> bool {
        let o = &self.out;
        match k {
            Kind::Fused => o.fused.edits >= self.target,
            Kind::Head => o.head.edits >= self.target,
            Kind::Tap => o.tap.edits >= self.target,
            Kind::Async => o.handoff.edits >= self.target && o.unhandoff.edits >= self.target,
        }
    }

    fn finished(&self, start: Instant) -> bool {
        if let Some(s) = self.seconds {
            if start.elapsed().as_secs_f64() >= s {
                return true;
            }
        }
        match self.storm_blocks {
            Some(n) => self.produced.load(Ordering::Relaxed) >= n,
            None => self.kinds.iter().all(|&k| self.done(k)),
        }
    }

    fn active(&self, k: Kind) -> bool {
        match k {
            Kind::Fused => self.fused.is_some(),
            Kind::Head => self.head.is_some(),
            Kind::Tap => self.tap.is_some(),
            Kind::Async => self.xpipe.is_some(),
        }
    }

    /// Picks a random kind that still needs edits and whose next edit is due. An active X, tap or
    /// handoff becomes removable only once the producer has made its random dwell of blocks, so
    /// every one of them sees traffic (and some see none: the dwell can be 0).
    fn pick(&mut self) -> Pick {
        let clock = self.produced.load(Ordering::Relaxed);
        let mut ready = [Kind::Fused; 4];
        let (mut n, mut open) = (0, 0);
        for &k in &self.kinds {
            if self.storm_blocks.is_some() || !self.done(k) {
                open += 1;
                if !self.active(k) || clock >= self.due[k as usize] {
                    ready[n] = k;
                    n += 1;
                }
            }
        }
        if n > 0 {
            Pick::Kind(ready[self.rng.below(n as u64) as usize])
        } else if open > 0 {
            Pick::Wait
        } else {
            Pick::Done
        }
    }

    fn edit(&mut self, kind: Kind, cleanup: bool) {
        match kind {
            Kind::Fused if self.fused.is_none() => self.fused_insert(),
            Kind::Fused => self.fused_remove(cleanup),
            Kind::Head if self.head.is_none() => self.head_insert(),
            Kind::Head => self.head_remove(cleanup),
            Kind::Tap if self.tap.is_none() => self.tap_attach(),
            Kind::Tap => self.tap_detach(),
            Kind::Async if self.xpipe.is_none() => self.handoff(),
            Kind::Async => self.unhandoff(),
        }
    }

    fn new_x<T: Clone + HasSeq + Send + 'static>(&mut self) -> Box<dyn Stage<T>> {
        let hold = self.rng.below(self.cfg.hold as u64 + 1) as usize;
        Box::new(XStage::<T>::new(hold))
    }

    fn fused_insert(&mut self) {
        let x = self.new_x::<Blk>();
        let t0 = Instant::now();
        let (mut g, t1) = self.inlet.editor_lock();
        let pos = self.rng.below(g.chain.len() as u64 + 1) as usize;
        g.chain.insert(pos, x);
        let switch = g.input_seq + (self.cfg.inject == Inject::SwitchOff) as u64;
        let (t2, t3) = unlock_timed(g);
        self.fused = Some((pos, switch));
        record(&mut self.out.fused, t3 - t0, Some(t2 - t1));
    }

    fn fused_remove(&mut self, cleanup: bool) {
        let (pos, s_in) = self.fused.take().unwrap();
        let discard = !cleanup && self.rng.below(2) == 1;
        let mut held = Vec::with_capacity(self.cfg.hold + 1); // no allocation under the lock
        let t0 = Instant::now();
        let (mut g, t1) = self.inlet.editor_lock();
        let mut x = g.chain.remove(pos);
        x.drain(&mut held);
        let s_out = g.input_seq;
        if discard {
            FUSED_DISCARDS.lock().extend(held.iter().map(HasSeq::seq));
        } else if self.cfg.inject == Inject::DrainDrop {
            held.clear();
        } else {
            for b in held.drain(..) {
                g.run_from(pos, In::Owned(b)); // chain[pos..] now holds what followed X
            }
        }
        let (t2, t3) = unlock_timed(g);
        if discard {
            self.out.fused_discards += held.len() as u64;
        }
        drop(held);
        check_x("fused", x.report().unwrap(), s_in, s_out);
        drop(x);
        record(&mut self.out.fused, t3 - t0, Some(t2 - t1));
    }

    fn head_insert(&mut self) {
        let x = self.new_x::<QItem>();
        let t0 = Instant::now();
        let (mut g, t1) = self.bseg.editor_lock();
        g.chain.insert(0, x);
        let switch = g.input_seq;
        let (t2, t3) = unlock_timed(g);
        self.head = Some(switch);
        record(&mut self.out.head, t3 - t0, Some(t2 - t1));
    }

    fn head_remove(&mut self, cleanup: bool) {
        let s_in = self.head.take().unwrap();
        let discard = !cleanup && self.rng.below(2) == 1;
        let mut held = Vec::with_capacity(self.cfg.hold + 1); // no allocation under the lock
        let t0 = Instant::now();
        let (mut g, t1) = self.bseg.editor_lock();
        let mut x = g.chain.remove(0);
        x.drain(&mut held);
        let s_out = g.input_seq;
        if discard {
            g.term.gaps.extend(held.iter().map(|q| q.pos));
        } else {
            if self.cfg.inject == Inject::DrainReorder {
                held.reverse();
            }
            for q in held.drain(..) {
                g.run_from(0, In::Owned(q));
            }
        }
        let (t2, t3) = unlock_timed(g);
        if discard {
            self.out.head_discards += held.len() as u64;
        }
        drop(held);
        check_x("head", x.report().unwrap(), s_in, s_out);
        drop(x);
        record(&mut self.out.head, t3 - t0, Some(t2 - t1));
    }

    fn tap_attach(&mut self) {
        let t0 = Instant::now();
        let (mut g, t1) = self.inlet.editor_lock();
        let sub = g.term.prod.subscribe();
        let (t2, t3) = unlock_timed(g);
        let Some(sub) = sub else {
            self.out.no_slot += 1;
            return;
        };
        let switch = sub.position() as u64 + (self.cfg.inject == Inject::TapLate) as u64;
        let (reply, rx) = sync_channel(1);
        self.tap_tx
            .as_ref()
            .unwrap()
            .send(TapJob { sub, switch, reply })
            .expect("tap runner alive");
        self.tap = Some((switch, rx));
        record(&mut self.out.tap, t3 - t0, Some(t2 - t1));
    }

    fn tap_detach(&mut self) {
        let (switch, rx) = self.tap.take().unwrap();
        let t0 = Instant::now();
        self.tap_stop.store(true, Ordering::Release);
        self.tap_thread.unpark();
        let rep = rx.recv().expect("tap runner replies");
        self.out.tap_detach.add(t0.elapsed());
        self.out.tap.edits += 1;
        if rep.broken != 0 || (rep.count > 0 && rep.first != Some(switch)) {
            violation!(
                "tap joined at {switch}: first={:?} count={} breaks={}",
                rep.first,
                rep.count,
                rep.broken
            );
        }
    }

    fn handoff(&mut self) {
        // Not part of the edit: B must be back on E after the previous unhandoff.
        while !self.bctl.on_e.load(Ordering::Acquire) {
            thread::yield_now();
        }
        let hold = self.rng.below(self.cfg.hold as u64 + 1) as usize;
        let (batch, inject) = (self.cfg.batch, self.cfg.inject);
        let t0 = Instant::now();
        let (bind_tx, bind_rx) = sync_channel(1);
        let xctl = Arc::new(XCtl::default());
        let xc = Arc::clone(&xctl);
        let h = thread::Builder::new()
            .name("e4-x".into())
            .spawn(move || x_pipe(bind_rx, xc, hold, batch, inject))
            .expect("spawn X");
        self.out.spawn.add(t0.elapsed());
        let (reply_tx, reply_rx) = sync_channel(1);
        *self.bctl.req.lock() = Some(HandoffReq {
            bind: bind_tx,
            reply: reply_tx,
        });
        self.bctl.pending.store(true, Ordering::Release);
        self.b_thread.unpark();
        let p = reply_rx.recv().expect("B replies to a handoff");
        record(&mut self.out.handoff, t0.elapsed(), None);
        self.xpipe = Some((p, xctl, h));
    }

    fn unhandoff(&mut self) {
        let (p, xctl, h) = self.xpipe.take().unwrap();
        let t0 = Instant::now();
        let (tx, rx) = sync_channel(1);
        *xctl.reply.lock() = Some(tx);
        xctl.pending.store(true, Ordering::Release);
        h.thread().unpark();
        let (q, rep) = rx.recv().expect("X replies to an unhandoff");
        record(&mut self.out.unhandoff, t0.elapsed(), None);
        h.join().expect("X thread panicked");
        check_x("handoff", rep, p, q);
    }
}

/// Releases an editor's guard. Returns (time just before the release, time after it): the hold
/// ends at the first, the edit at the second. When the driver has parked on the lock, the release
/// includes a futex wake of several us; the lock is already free by then (parking_lot clears it
/// before unparking), so it is part of the edit latency but not of the hold time.
fn unlock_timed<S>(g: MutexGuard<'_, S>) -> (Instant, Instant) {
    let before = Instant::now();
    drop(g);
    (before, Instant::now())
}

fn record(k: &mut KindStats, lat: Duration, hold: Option<Duration>) {
    k.edits += 1;
    k.lat.add(lat);
    if let Some(h) = hold {
        k.hold.add(h);
    }
}

struct GraphResult {
    elapsed: Duration,
    produced: u64,
    written: u64,
    allocations: u64,
    out: EditorOut,
    c_gaps: u64,
    ceiling: Option<f64>,
}

fn run_graph(args: &Args, kinds: &[Kind]) -> GraphResult {
    let words = (args.blocksize / 8).max(2);
    let read = !args.noread;
    let wait = WaitStrategy::default();
    let cfg = Cfg {
        batch: args.batch.max(1),
        ctl: args.ctl,
        hold: args.hold,
        e2_depth: args.e2_depth,
        wait,
        inject: args.inject,
    };

    // ---- setup (untimed)
    if kinds.contains(&Kind::Fused) {
        // The registry grows under the inlet lock (fused Discard); reserve it so that no
        // reallocation copy of a large registry lands inside an editor's hold time.
        let cap = (args.edits / 2).saturating_mul(args.hold as u64 + 1);
        FUSED_DISCARDS.lock().reserve(cap.min(1 << 22) as usize);
    }
    let pool = bench::make_pool(args.pool_mib << 20, words * 8);
    let ceiling = (args.mode == Mode::Storm && read).then(|| bench::single_core_ceiling(&pool));
    let source = Source::new(pool, words);
    let (prod, mut subs) =
        ring4::ring::<QItem>(args.depth, args.consumers, args.spare, args.bitmask, wait);
    let inlet = Arc::new(Shared::new(Seg::new(
        args.stages,
        QueueWriter {
            prod,
            stash: VecDeque::new(),
        },
    )));
    let bseg = Arc::new(Shared::new(Seg::new(
        args.stages,
        BCheck {
            expect: 0,
            gaps: VecDeque::new(),
            read,
            x: 0,
            n: 0,
        },
    )));
    let bctl = Arc::new(BCtl {
        pending: CachePadded::new(AtomicBool::new(false)),
        req: Mutex::new(None),
        on_e: AtomicBool::new(true),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let produced = Arc::new(AtomicU64::new(0));
    let tap_stop = Arc::new(CachePadded::new(AtomicBool::new(false)));
    // producer + B + C's + editor + main
    let barrier = Arc::new(Barrier::new(args.consumers + 3));

    let bsub = subs.remove(0);

    let (tap_tx, tap_rx) = sync_channel::<TapJob>(1);
    let tap_h = {
        let stop = Arc::clone(&tap_stop);
        let batch = cfg.batch;
        thread::Builder::new()
            .name("e4-tap".into())
            .spawn(move || tap_runner(tap_rx, &stop, batch))
            .unwrap()
    };
    let b_h = {
        let (seg, ctl, barrier) = (Arc::clone(&bseg), Arc::clone(&bctl), Arc::clone(&barrier));
        thread::Builder::new()
            .name("e4-b".into())
            .spawn(move || {
                barrier.wait();
                b_pipe(bsub, &seg, &ctl, cfg)
            })
            .unwrap()
    };
    let c_hs: Vec<JoinHandle<CCheck>> = subs
        .into_iter()
        .enumerate()
        .map(|(id, mut sub)| {
            let barrier = Arc::clone(&barrier);
            thread::Builder::new()
                .name(format!("e4-c{id}"))
                .spawn(move || {
                    let mut c = CCheck {
                        id,
                        expect_pos: 0,
                        expect_seq: 0,
                        reg_idx: 0,
                        read,
                        x: 0,
                        n: 0,
                        gaps_accepted: 0,
                    };
                    barrier.wait();
                    sub.run(
                        || (),
                        |_, it| {
                            c.check(it);
                            ControlFlow::Continue(())
                        },
                    );
                    c
                })
                .unwrap()
        })
        .collect();
    let prod_h = {
        let (inlet, stop, produced, barrier) = (
            Arc::clone(&inlet),
            Arc::clone(&stop),
            Arc::clone(&produced),
            Arc::clone(&barrier),
        );
        thread::Builder::new()
            .name("e4-producer".into())
            .spawn(move || {
                barrier.wait();
                inlet_driver(&inlet, source, cfg, &stop, &produced)
            })
            .unwrap()
    };
    let editor = Editor {
        kinds: kinds.to_vec(),
        target: args.edits,
        rate: args.rate,
        seconds: args.seconds,
        storm_blocks: (args.mode == Mode::Storm)
            .then(|| args.numblocks.unwrap_or(3_000_000) as u64),
        rng: XorShift::new(args.seed),
        cfg,
        inlet: Arc::clone(&inlet),
        bseg: Arc::clone(&bseg),
        bctl: Arc::clone(&bctl),
        b_thread: b_h.thread().clone(),
        tap_tx: Some(tap_tx),
        tap_stop: Arc::clone(&tap_stop),
        tap_thread: tap_h.thread().clone(),
        produced: Arc::clone(&produced),
        stop: Arc::clone(&stop),
        fused: None,
        head: None,
        tap: None,
        xpipe: None,
        out: EditorOut::default(),
        dwell: args.dwell,
        due: [0; 4],
    };
    let ed_h = {
        let barrier = Arc::clone(&barrier);
        thread::Builder::new()
            .name("e4-editor".into())
            .spawn(move || editor.run(&barrier))
            .unwrap()
    };

    // ---- timed: from the start barrier until every reader has seen the end of the stream
    barrier.wait();
    let start = Instant::now();
    let (n_produced, written, allocations) = prod_h.join().expect("producer panicked");
    b_h.join().expect("B panicked");
    let cs: Vec<CCheck> = c_hs
        .into_iter()
        .map(|h| h.join().expect("C panicked"))
        .collect();
    let elapsed = start.elapsed();
    let out = ed_h.join().expect("editor panicked");
    tap_h.join().expect("tap runner panicked");

    // ---- final checks: every reader saw the whole stream
    let reg = FUSED_DISCARDS.lock();
    if reg.len() as u64 != out.fused_discards {
        violation!(
            "{} blocks registered as discarded, editor discarded {}",
            reg.len(),
            out.fused_discards
        );
    }
    // Every C reads the same stream, so each must have skipped the same registered discards.
    let c_gaps = cs[0].gaps_accepted;
    for c in &cs {
        black_box(c.x);
        if c.gaps_accepted != c_gaps {
            violation!(
                "C{} skipped {} discarded blocks, C0 {c_gaps}",
                c.id,
                c.gaps_accepted
            );
        }
        if c.expect_pos != written {
            violation!(
                "C{}: saw positions up to {} of {written}",
                c.id,
                c.expect_pos
            );
        }
        let tail = &reg[c.reg_idx.min(reg.len())..];
        if tail.len() as u64 != n_produced.saturating_sub(c.expect_seq)
            || !tail.iter().copied().eq(c.expect_seq..n_produced)
        {
            violation!(
                "C{}: last block seen {}, {} produced, {} unconsumed registered discards",
                c.id,
                c.expect_seq,
                n_produced,
                tail.len()
            );
        }
    }
    drop(reg);
    let b = bseg.lock.lock();
    black_box(b.term.x);
    if b.term.gaps.len() as u64 != written.saturating_sub(b.term.expect)
        || !b.term.gaps.iter().copied().eq(b.term.expect..written)
    {
        violation!(
            "B: saw positions up to {} of {written}, {} unconsumed head discards",
            b.term.expect,
            b.term.gaps.len()
        );
    }
    drop(b);
    GraphResult {
        elapsed,
        produced: n_produced,
        written,
        allocations,
        out,
        c_gaps,
        ceiling,
    }
}

fn run_graph_mode(args: &Args, load1: f64) {
    let kinds = parse_kinds(&args.kinds);
    if args.consumers < 2 {
        eprintln!("--consumers must be at least 2 (B and C)");
        std::process::exit(64);
    }
    if kinds.contains(&Kind::Tap) && args.spare == 0 {
        eprintln!("kind tap needs --spare >= 1");
        std::process::exit(64);
    }
    if args.mode == Mode::Latency && kinds.len() != 1 {
        eprintln!("--mode latency takes exactly one kind (one primary metric per process)");
        std::process::exit(64);
    }
    if args.mode == Mode::Stress && kinds.is_empty() {
        eprintln!("--mode stress needs at least one kind (use --mode storm --kinds none)");
        std::process::exit(64);
    }
    let mut r = run_graph(args, &kinds);
    let secs = r.elapsed.as_secs_f64();
    let mblk = r.written as f64 / secs / 1e6;
    // Spinning threads: producer + consumers, the tap reader and X when present, and the editor
    // when it edits back to back.
    let runnable = 1
        + args.consumers
        + kinds.contains(&Kind::Tap) as usize
        + kinds.contains(&Kind::Async) as usize
        + (args.rate == 0.0 && !kinds.is_empty()) as usize;
    let oversub = if runnable > 8 { " oversub" } else { "" };
    let o = &mut r.out;
    let common = format!(
        "ctl={} consumers={} block={} depth={} e2_depth={} pool_mib={} batch={} spare={} \
         bitmask={} hold={} stages={} rate={} dwell={} seed={} {}",
        format!("{:?}", args.ctl).to_lowercase(),
        args.consumers,
        (args.blocksize / 8).max(2) * 8,
        args.depth,
        args.e2_depth,
        args.pool_mib,
        args.batch,
        args.spare,
        args.bitmask as u8,
        args.hold,
        args.stages,
        args.rate,
        args.dwell,
        args.seed,
        if args.noread { "noread" } else { "read" },
    );
    let kname = kinds_name(&kinds);
    match args.mode {
        Mode::Latency => {
            let (name, ks) = match kinds[0] {
                Kind::Fused => ("fused", &mut o.fused),
                Kind::Head => ("head", &mut o.head),
                Kind::Tap => ("tap", &mut o.tap),
                Kind::Async => ("handoff", &mut o.handoff),
            };
            let p99 = us(ks.lat.pct(0.99));
            let mut extra = String::new();
            if !ks.hold.0.is_empty() {
                extra = format!(
                    " hold_p99_us={:.2} hold_max_us={:.2}",
                    us(ks.hold.pct(0.99)),
                    us(ks.hold.max())
                );
            }
            let main = format!(
                "p50_us={:.2} p99_us={p99:.2} max_us={:.2}{extra} edits={}",
                us(ks.lat.pct(0.5)),
                us(ks.lat.max()),
                ks.edits
            );
            let more = match kinds[0] {
                Kind::Tap => format!(" {}", o.tap_detach.fields("detach")),
                Kind::Async => format!(
                    " unhandoff_edits={} {} {}",
                    o.unhandoff.edits,
                    o.unhandoff.lat.fields("unhandoff"),
                    o.spawn.fields("spawn")
                ),
                _ => String::new(),
            };
            println!(
                "exp=e4 variant={name} mode=latency metric={p99:.2} {main}{more} violations={} \
                 fused_discards={} head_discards={} mblk_s={mblk:.2} blocks={} secs={secs:.3} \
                 {common} load1={load1:.2}{oversub}",
                VIOL.count(),
                o.fused_discards,
                o.head_discards,
                r.written,
            );
        }
        Mode::Stress => {
            let mut lat = String::new();
            for (name, ks) in [
                ("fused", &mut o.fused),
                ("head", &mut o.head),
                ("tap", &mut o.tap),
                ("handoff", &mut o.handoff),
                ("unhandoff", &mut o.unhandoff),
            ] {
                if ks.edits > 0 && !ks.lat.0.is_empty() {
                    lat += &format!(" {name}_p99_us={:.2}", us(ks.lat.pct(0.99)));
                }
            }
            let hold_max = [&o.fused.hold, &o.head.hold, &o.tap.hold]
                .iter()
                .map(|s| s.max())
                .max()
                .unwrap_or(0);
            println!(
                "exp=e4 variant=stress mode=stress kinds={kname} metric={v} violations={v} \
                 edits_target={} target_met={} \
                 fused_edits={} head_edits={} tap_edits={} handoff_edits={} unhandoff_edits={} \
                 fused_discards={} head_discards={} c_gaps={} no_slot={}{lat} \
                 hold_max_us={:.2} mblk_s={mblk:.2} \
                 blocks={} produced={} allocations={} secs={secs:.3} {common} \
                 load1={load1:.2}{oversub}",
                args.edits,
                // H2 needs every requested kind at --edits; a --seconds cap can stop short.
                kinds.iter().all(|k| match k {
                    Kind::Fused => o.fused.edits >= args.edits,
                    Kind::Head => o.head.edits >= args.edits,
                    Kind::Tap => o.tap.edits >= args.edits,
                    Kind::Async => {
                        o.handoff.edits >= args.edits && o.unhandoff.edits >= args.edits
                    }
                }) as u8,
                o.fused.edits,
                o.head.edits,
                o.tap.edits,
                o.handoff.edits,
                o.unhandoff.edits,
                o.fused_discards,
                o.head_discards,
                r.c_gaps,
                o.no_slot,
                us(hold_max),
                r.written,
                r.produced,
                r.allocations,
                v = VIOL.count(),
            );
        }
        Mode::Storm => {
            let mut lat = String::new();
            for (name, ks) in [
                ("fused", &mut o.fused),
                ("head", &mut o.head),
                ("tap", &mut o.tap),
                ("handoff", &mut o.handoff),
            ] {
                if !ks.lat.0.is_empty() {
                    lat += &format!(" {name}_p99_us={:.2}", us(ks.lat.pct(0.99)));
                }
            }
            let edits =
                o.fused.edits + o.head.edits + o.tap.edits + o.handoff.edits + o.unhandoff.edits;
            bench::report(
                args.consumers,
                (args.blocksize / 8).max(2) * 8,
                args.depth,
                r.written as usize,
                r.elapsed,
                r.ceiling,
                &format!(
                    "exp=e4 variant={} mode=storm kinds={kname} edits={edits}{lat} violations={} \
                     blocks={} allocations={} {common} load1={load1:.2}{oversub}",
                    if kinds.is_empty() { "steady" } else { "storm" },
                    VIOL.count(),
                    r.written,
                    r.allocations,
                ),
            );
        }
        _ => unreachable!(),
    }
    exit_on_violations();
}

// =====================================================================================
// CLI
// =====================================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    CostSegment,
    CostSpare,
    Stress,
    Latency,
    Storm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Ctl {
    Off,
    On,
    /// cost-segment only: no lock at all (reference)
    Nolock,
    /// graph modes only: `on`, and after `unlock_fair` the driver waits (at most 20 us) until the
    /// editor has taken the lock instead of barging back in (deviation 13)
    Defer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Payload {
    U64,
    Block,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum RingKind {
    Local,
    V02,
}

#[derive(Parser, Debug)]
#[command(about = "E4: runtime edits: hot-path cost, correctness and latency")]
struct Args {
    #[arg(long, value_enum)]
    mode: Mode,
    /// Edit kinds: fused,head,tap,handoff,unhandoff (handoff = unhandoff = the pair), all, none
    #[arg(long, default_value = "fused,head,tap")]
    kinds: String,
    /// Edits per kind (stress, latency)
    #[arg(long, default_value_t = 100_000)]
    edits: u64,
    /// Edits per second over all kinds; 0 = back to back
    #[arg(long, default_value_t = 0.0)]
    rate: f64,
    /// Stop editing after this many seconds even if --edits is not reached
    #[arg(long)]
    seconds: Option<f64>,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Subscribers of the queue (graph modes: B plus consumers-1 checkers; cost-spare: readers)
    #[arg(long, default_value_t = 4)]
    consumers: usize,
    #[arg(long, default_value_t = 4096)]
    blocksize: usize,
    /// Blocks per segment lock (driver batch / pipe budget)
    #[arg(long, default_value_t = 64)]
    batch: usize,
    /// Spare cursor slots (GONE) for taps
    #[arg(long, default_value_t = 8)]
    spare: usize,
    /// Scan only live cursors through a bitmask
    #[arg(long)]
    bitmask: bool,
    /// Measure even if load1 > 1.5
    #[arg(long)]
    force: bool,
    /// Blocks per run (cost modes, storm)
    #[arg(long)]
    numblocks: Option<usize>,
    /// Ring capacity in blocks
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Identity stages per segment
    #[arg(long, default_value_t = 4)]
    stages: usize,
    /// cost-segment payload
    #[arg(long, value_enum, default_value_t = Payload::Block)]
    payload: Payload,
    /// The per-batch editor flag: on (Relaxed load + unlock_fair), off, nolock (cost-segment only)
    #[arg(long, value_enum, default_value_t = Ctl::On)]
    ctl: Ctl,
    /// cost-spare ring: the local copy or the unmodified v0.2 ring
    #[arg(long, value_enum, default_value_t = RingKind::Local)]
    ring: RingKind,
    /// cost-spare: consumers read every byte
    #[arg(long)]
    read: bool,
    /// Graph modes: subscribers do not read the payload
    #[arg(long)]
    noread: bool,
    /// Most blocks an inserted X holds back (random 0..=hold per insert)
    #[arg(long, default_value_t = 2)]
    hold: usize,
    #[arg(long, default_value_t = 64)]
    pool_mib: usize,
    /// Capacity of X's output queue after a handoff
    #[arg(long, default_value_t = 64)]
    e2_depth: usize,
    /// Watchdog: exit with status 3 after this many seconds
    #[arg(long, default_value_t = 300)]
    timeout_s: u64,
    /// Most blocks an inserted X, tap or handoff stays before it may be removed (random 0..=N)
    #[arg(long, default_value_t = 256)]
    dwell: u64,
    /// Self-test of the checkers: run with a deliberate protocol bug (must report violations)
    #[arg(long, value_enum, default_value_t = Inject::None, hide = true)]
    inject: Inject,
}

fn main() {
    let args = Args::parse();
    let load1 = check_load(args.force);
    let timeout = args.timeout_s;
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(timeout));
        eprintln!("exp=e4: watchdog: still running after {timeout} s, giving up");
        std::process::exit(3);
    });
    if args.ctl == Ctl::Nolock && args.mode != Mode::CostSegment {
        eprintln!("--ctl nolock is only meaningful for --mode cost-segment");
        std::process::exit(64);
    }
    if args.ctl == Ctl::Defer && matches!(args.mode, Mode::CostSegment | Mode::CostSpare) {
        eprintln!("--ctl defer is for the graph modes (in cost-segment no editor ever waits)");
        std::process::exit(64);
    }
    match args.mode {
        Mode::CostSegment => run_cost_segment(&args, load1),
        Mode::CostSpare => run_cost_spare(&args, load1),
        Mode::Stress | Mode::Latency | Mode::Storm => run_graph_mode(&args, load1),
    }
}
