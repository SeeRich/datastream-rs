//! Ring v3: the one queue type of a flowgraph, placed only at the boundaries between pipes.
//!
//! It is the v0.2 broadcast ring (`src/ring.rs`: one producer, a fixed array of subscriber
//! cursors, items written once and read in place by every subscriber, prompt reclaim) plus:
//!
//! - **Wakers instead of threads.** Every cursor has an `AtomicWaker` and the producer has one,
//!   so a thread (through a waker that unparks it) and an async task wait through the same
//!   protocol. Waker and park work happens only on slow paths: `try_batch` and `try_push` never
//!   touch a waker.
//! - **Batched, mostly unfenced publish.** `Writer::try_push` writes a slot without
//!   publishing it; `Writer::publish` makes everything written visible with one Release store,
//!   and pays for a fenced check for sleeping subscribers only when one may need it (see
//!   [Publishing](#publishing)). The writer also publishes every `RELEASE_EVERY` pushes.
//! - **Consumers wake the producer, with hysteresis.** A producer that finds no room registers a
//!   waker and a target position (`wake_at`, chosen so that at least `low_water` of the high-water
//!   mark is free once the slowest cursor reaches it), and names the slowest cursor as the
//!   `blocker`. Only the blocker checks the flag on its fast path. This replaces v0.2's blind
//!   20 µs sleeps.
//! - **A byte high-water mark.** The producer alone keeps a cumulative byte count per slot, so
//!   bytes in flight (published but not yet passed by the slowest cursor) cost one subtraction.
//! - **Owned delivery.** When a queue has exactly one live subscriber, that subscriber takes each
//!   block out of its slot and passes it on by value (`Input::owned`), so a mutating stage after
//!   the queue does not copy (v0.2 always copied there).
//! - **Ends.** `Writer::seal` with [`End::Close`] (subscribers drain, then see the end) or
//!   [`End::Abort`] (subscribers stop at once). A queue whose subscribers have all left reports
//!   [`FlowError::Cancelled`] to its producer, with every reason a subscriber gave.
//! - **Spare cursor slots and producer-mediated subscribe.** `Writer::subscribe` claims a
//!   `GONE` cursor slot positioned at the producer's next sequence number, for runtime taps.
//!
//! # Safety argument
//!
//! Sequence numbers increase forever; item `s` lives in slot `s & mask`. Everything in
//! `src/ring.rs`'s argument carries over unchanged:
//!
//! - **Publish.** The producer writes slot `s`, then (now or in a later `Writer::publish`)
//!   stores `published > s` (Release; SeqCst in `Writer::flush`). A subscriber reads slot `s`
//!   only after loading `published > s` (Acquire), so the write happens-before the read.
//!   Batching only delays the store.
//! - **Cursors.** A subscriber stores `cursor = s + 1` (Release, every `RELEASE_EVERY` items, at
//!   the end of every batch and before waiting) only once it is done with item `s` and every item
//!   before it. A lagging cursor only holds the producer back.
//! - **Overwrite and reclaim.** The producer writes slot `s & mask` (item `s - capacity`) only if
//!   `s < min_cursor + capacity`, where `min_cursor` was loaded (Acquire) from every cursor, and
//!   empties a slot early only below `min_cursor`. So every read of the old item happens-before
//!   the write. The cached `min_cursor` is never above the true minimum: cursors only increase,
//!   except that a departing subscriber stores `GONE` (removing itself), and a joining subscriber
//!   starts at the producer's `next` (see below).
//!
//! New in v3:
//!
//! - **Owned delivery (take).** A subscriber takes (writes `None` into) slot `s` only when it
//!   loaded `published > s` *before* loading `live == 1` (both Acquire). The slot is then its
//!   alone: the producer does not touch it until this cursor passes `s`; every other subscriber
//!   that could have read item `s` has left, and its `GONE` store and `live` decrement (Release,
//!   after its last read) happen-before our `live` load; and any subscriber that joins later
//!   starts at or after the `next` the producer had when it joined. A join increments `live`
//!   before the producer publishes anything at or after that position, so if we saw
//!   `published > s` for such an item, the same Acquire chain shows us `live >= 2` and we read in
//!   place instead.
//! - **Owned runs and reclaim.** While a subscriber takes items it records where its current run
//!   of takes began (`Cursor::owned_from`, Relaxed, stored before the first take of the run and
//!   reset to `GONE` before the first in-place read after it). Its cursor's Release store
//!   publishes that value, so a producer that loads the cursor (Acquire) and then `owned_from`
//!   sees the run that covers every item below the cursor back to `owned_from`, or a later value
//!   (`GONE`, or a run starting at or after that cursor), which only makes it do more work. The
//!   producer reads `owned_from` only when it saw exactly one live cursor; a second subscriber
//!   can join only through `&mut Writer` (below), and a departed one's items are not in a run
//!   (the remaining subscriber starts taking only once it sees `live == 1`). Reclaim then
//!   empties only the slots below `owned_from` and advances `reclaimed` past the taken ones
//!   without touching them. Every slot below `reclaimed` is therefore empty, and
//!   `Writer::try_push` writes such a slot without reading or dropping its old value: no
//!   item is leaked, and the producer never pulls in a cache line that the subscriber last
//!   wrote. The loom models `owned_run_reclaim_drops_each_item_once`,
//!   `tap_joins_during_owned_run` and `departure_starts_owned_run_drops_each_item_once` count
//!   drops to check this.
//! - **Producer-mediated subscribe.** `Writer::subscribe` needs `&mut Writer`, so it is ordered
//!   with every push (by program order, or by the lock the caller holds while editing the
//!   producer's segment in phase B2). It publishes everything written, so `published == next`,
//!   then stores `cursor = next` into a slot that holds `GONE` (Acquire load: the departed
//!   subscriber's reads happen-before the claim). The joiner reads nothing below `next`, and the
//!   producer's cached `min_cursor <= published == next` stays a lower bound, so the next
//!   overwrite check (which rescans every cursor after the claim) cannot overwrite an item the
//!   joiner will read.
//! - **Long-lived borrows for async heads.** `Reader::item` returns a reference into slot
//!   `next` that borrows the reader. The cursor cannot move past `next` while it lives (only
//!   `&mut self` methods move it), so the producer cannot overwrite or empty that slot.
//!
//! # Waker protocol (lost-wakeup freedom)
//!
//! Both directions are the eventcount pattern: *register, then recheck, then sleep*, with a
//! store-buffering (Dekker) pair on each side so that at least one side sees the other.
//!
//! - **Subscriber parks.** It registers its waker, stores `wake_at`, increments `sleepers` and
//!   then sets `sleeping` (SeqCst RMWs), then rechecks `published` and `state` (SeqCst). On its
//!   fenced paths the producer stores `published` or `state` and then, after a SeqCst fence (or
//!   with a SeqCst store), loads `sleepers` (SeqCst). Either the subscriber's recheck sees the
//!   new item, or the producer sees the sleeper, and with it `sleeping` and `wake_at`. Which
//!   publishes take the fenced path is the subject of [Publishing](#publishing). Exactly one
//!   side clears `sleeping` (swap) and only that side decrements `sleepers`, after the clear;
//!   since the increment precedes the set, the count never underflows (the opposite order lost
//!   a wakeup in the loom model `subscribe_races_overwrite_check`).
//! - **Producer waits.** It registers its waker, stores `wake_at` and `blocker`, sets `waiting`
//!   (SeqCst), then rescans every cursor (SeqCst loads). A subscriber checks `waiting` (Acquire)
//!   after its cursor stores. On slow paths (going idle, parking, leaving) it executes a SeqCst
//!   fence between its last cursor store and that check, which forms the Dekker pair with the
//!   producer: either the rescan sees the cursor, or the subscriber sees `waiting`. On the fast
//!   path there is no fence: a subscriber that keeps reading sees the flag at a later cursor
//!   store, and one that stops reading goes through a slow path. The blocker always has items
//!   to read (the producer publishes and wakes every sleeper before it waits), so it keeps
//!   reading until it passes `wake_at`. If the rescan finds a different slowest cursor, the
//!   producer stores the new `blocker` (SeqCst) and rescans again, which forms the same pair on
//!   `blocker`: either the rescan sees the new blocker's cursor, or that subscriber's fenced
//!   check sees itself named. (Naming it after the rescan without rechecking lost a wakeup when
//!   the new blocker had already read the old name and gone idle.)
//!
//! # Publishing
//!
//! A SeqCst store (or any fence) on every publish costs the producer a store-buffer drain: after
//! a writing source fills a 4 KiB block, that waits for every one of the block's cache-line
//! writes to complete. So `Writer::publish` stores `published` with Release only, then loads
//! `eager` and `sleepers` (Relaxed; read-mostly lines) and takes the fenced path above only if
//! either is non-zero:
//!
//! - **Eager subscribers** have a wake batch of 1 (outlets, async heads, Tokio tasks by
//!   default), or park without a timeout whatever their batch (every Tokio task:
//!   `Reader::set_no_timeout`). While at least one is live, every publish is fenced, so they
//!   get the full Dekker guarantee: woken as soon as their batch is waiting, with no lost
//!   wakeups. The batch counts from the cursor where they parked (`wake_at` is cursor +
//!   batch), not from any boundary of the producer's: one that parks partway through a burst
//!   waits for its own batch, a flush or the seal. A reader counts itself in `eager` when it
//!   is created (through `queue` or `Writer::subscribe`, both ordered before the producer's
//!   later publishes) or when it is made eager, which must happen before the producer
//!   publishes to it concurrently (executors do it in `spawn`, before any inlet can push).
//! - **Lazy subscribers** (wake batch above 1 and a park timeout: threads) are woken only once
//!   a batch is waiting anyway, or by `Writer::flush`. An unfenced publish may miss one that
//!   is parking at that moment (its `sleepers` increment not yet visible while our `published`
//!   store is still in the store buffer). It is then woken by a later publish once that sees
//!   the sleeper, its next flush or seal (always fenced), or at the latest by its own park
//!   timeout, the same bound a partial batch already has. Pipes flush their output queues
//!   whenever they go idle, so a lazy subscriber of a pipe never waits past its producer's
//!   idling; an inlet's subscribers wait at most until the next push, flush or close, or
//!   their park timeout. So a waiter without a timeout must be eager, or it could sleep on a
//!   full batch until the producer's next publish. The loom models
//!   `lazy_subscriber_woken_by_flush_after_unfenced_publishes`,
//!   `eager_subscriber_beside_lazy_one_needs_no_flush`,
//!   `no_timeout_subscriber_is_woken_by_the_publish_that_fills_its_batch` and
//!   `no_timeout_subscriber_parked_at_p_is_woken_by_the_publish_of_p_plus_batch` cover both
//!   kinds.
//!
//! loom treats SeqCst accesses as AcqRel, so under `--cfg loom` every SeqCst store/load pair
//! above also gets the `fence(SeqCst)` loom does model (`sync::sc_load_fence`, placed right
//! before the SeqCst loads of the pair); in normal builds that helper is empty because the
//! SeqCst accesses already provide the ordering. A recheck through Acquire loads after a SeqCst
//! store gets no fence from it in either build, so loom checks such a pair the way the hardware
//! runs it: it needs a real `fence(SeqCst)`.

use std::ops::ControlFlow;
use std::task::{Context, Poll, Waker};

use crossbeam_utils::CachePadded;

use super::{ByteLen, End, FlowError, Reason};
use crate::datablock::SharedBlock;
use crate::datastream::Input;

use self::sync::{
    fence, sc_load_fence, Arc, AtomicBool, AtomicU64, AtomicUsize, AtomicWaker, Mutex, SlotCell,
};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst};

/// Synchronization primitives, swapped for loom's under `--cfg loom` (the segment lock's bias
/// protocol uses the atomics too, so its loom model runs the real code).
#[cfg(not(loom))]
pub(crate) mod sync {
    pub(crate) use std::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicUsize};
    pub(super) use std::sync::Arc;
    use std::task::Waker;

    /// Placed right before a group of SeqCst loads that must not be reordered before this
    /// thread's earlier SeqCst store or RMW (one half of a Dekker pair). SeqCst accesses are
    /// already ordered among themselves, so this is empty here; under loom, which models SeqCst
    /// accesses as release/acquire, it is the SeqCst fence that gives the loads that order.
    ///
    /// The fence belongs to the *loads*: a recheck through Acquire (or Relaxed) loads after a
    /// SeqCst store is not ordered by anything in production, so it needs a real
    /// `fence(SeqCst)` (see `Writer::register_producer`). Under loom it gets no fence from here
    /// either, so the model sees the same reordering the hardware may do (store buffering on
    /// POWER, RISC-V, or AArch64 with RCpc acquire loads).
    #[inline(always)]
    pub(super) fn sc_load_fence() {}

    pub(super) struct AtomicWaker(atomic_waker::AtomicWaker);
    impl AtomicWaker {
        pub(super) fn new() -> Self {
            Self(atomic_waker::AtomicWaker::new())
        }
        #[inline]
        pub(super) fn register(&self, waker: &Waker) {
            self.0.register(waker)
        }
        #[inline]
        pub(super) fn wake(&self) {
            self.0.wake()
        }
    }

    pub(super) struct Mutex<T>(parking_lot::Mutex<T>);
    impl<T> Mutex<T> {
        pub(super) fn new(value: T) -> Self {
            Self(parking_lot::Mutex::new(value))
        }
        pub(super) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            f(&mut self.0.lock())
        }
    }

    pub(super) struct SlotCell<T>(std::cell::UnsafeCell<T>);
    impl<T> SlotCell<T> {
        pub(super) fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }
        /// # Safety
        /// No write to this cell may be in progress or happen while `f` runs.
        #[inline]
        pub(super) unsafe fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
            f(&*self.0.get())
        }
        /// # Safety
        /// No other access to this cell may be in progress or happen while `f` runs.
        #[inline]
        pub(super) unsafe fn with_mut<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            f(&mut *self.0.get())
        }
        /// # Safety
        /// No write to this cell may happen while the returned reference lives.
        #[inline]
        pub(super) unsafe fn get(&self) -> &T {
            &*self.0.get()
        }
    }
}

#[cfg(loom)]
pub(crate) mod sync {
    pub(crate) use loom::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicUsize};
    pub(super) use loom::sync::Arc;
    use std::task::Waker;

    /// See the non-loom `sc_load_fence`.
    pub(super) fn sc_load_fence() {
        loom::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
    }

    /// loom's own `AtomicWaker` needs its `futures` feature, which this crate does not enable.
    /// A mutex-guarded slot has the same contract (a `wake` that happens after `register` sees
    /// the registered waker), and loom tracks it.
    pub(super) struct AtomicWaker(loom::sync::Mutex<Option<Waker>>);
    impl AtomicWaker {
        pub(super) fn new() -> Self {
            Self(loom::sync::Mutex::new(None))
        }
        pub(super) fn register(&self, waker: &Waker) {
            let mut slot = self.0.lock().unwrap();
            if !slot.as_ref().is_some_and(|w| w.will_wake(waker)) {
                *slot = Some(waker.clone());
            }
        }
        pub(super) fn wake(&self) {
            let waker = self.0.lock().unwrap().take();
            if let Some(w) = waker {
                w.wake();
            }
        }
    }

    pub(super) struct Mutex<T>(loom::sync::Mutex<T>);
    impl<T> Mutex<T> {
        pub(super) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }
        pub(super) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            f(&mut self.0.lock().unwrap())
        }
    }

    /// loom's UnsafeCell records each access and fails the model on a conflicting one.
    pub(super) struct SlotCell<T>(loom::cell::UnsafeCell<T>);
    impl<T> SlotCell<T> {
        pub(super) fn new(value: T) -> Self {
            Self(loom::cell::UnsafeCell::new(value))
        }
        pub(super) unsafe fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
            self.0.with(|p| f(&*p))
        }
        pub(super) unsafe fn with_mut<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            self.0.with_mut(|p| f(&mut *p))
        }
        /// Not tracked for the reference's whole lifetime under loom; the models use the
        /// closure-based accessors.
        pub(super) unsafe fn get(&self) -> &T {
            self.0.with(|p| &*p)
        }
    }
}

/// Test-only interleaving points inside [`Writer::poll_ready`], so a test can run another
/// party's steps exactly there (on the producer's thread, deterministically). Empty outside
/// tests.
mod hooks {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[allow(dead_code)]
    pub(super) enum Point {
        /// The first scan named a blocker; the waiting flag is not set yet.
        BeforeFlag,
        /// A recheck found no room; the producer is about to act on the slowest cursor.
        Rescanned,
    }

    #[cfg(test)]
    pub(super) type Hook = Option<Box<dyn FnMut(Point)>>;

    #[cfg(all(test, not(loom)))]
    thread_local! {
        pub(super) static HOOK: std::cell::RefCell<Hook> = const { std::cell::RefCell::new(None) };
    }
    #[cfg(all(test, loom))]
    loom::thread_local! {
        pub(super) static HOOK: std::cell::RefCell<Hook> = std::cell::RefCell::new(None);
    }

    #[inline(always)]
    pub(super) fn at(_point: Point) {
        #[cfg(test)]
        {
            let hook = HOOK.with(|h| h.borrow_mut().take());
            if let Some(mut f) = hook {
                f(_point);
                HOOK.with(|h| *h.borrow_mut() = Some(f));
            }
        }
    }
}

// ===================================================================================== config

/// Configuration of a queue: the only place a flowgraph buffers blocks.
///
/// `Queue::bytes(4 MiB)` (the default) bounds memory and latency independently of block size;
/// `Queue::blocks(n)` bounds the block count, like v0.2's `BufferOptions::depth`. The bound is
/// hard: a producer that finds the queue full waits (never inside a processor call: see
/// [`crate::flow::segment`]). Defaults are provisional and decided by experiments E1/E4/E5.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Queue {
    /// The high-water mark: how much may be in flight (published and not yet passed by the
    /// slowest subscriber, so a block being processed still counts).
    pub hwm: Hwm,
    /// Ring capacity in blocks for [`Hwm::Bytes`] (rounded up to a power of two). Default 1024.
    pub max_slots: usize,
    /// For [`Hwm::Bytes`]: the queue never counts as full below this many blocks, which keeps
    /// batching alive with large blocks. Default 64.
    pub min_slots: usize,
    /// A parked thread subscriber is woken once this many blocks are waiting for it, when the
    /// producer flushes or ends, or at its park timeout. (The publish that fills a batch skips
    /// its fence for thread subscribers, so it may miss one that is parking at that moment;
    /// a later publish, the flush or the timeout then wakes it.) Subscribers without a park
    /// timeout (outlets, Tokio tasks) are woken exactly. Capped so it is always reachable.
    /// Default 64.
    pub wake_batch: usize,
    /// A waiting producer is woken once this fraction of the high-water mark is free again.
    /// Default 0.5.
    pub low_water: f32,
    /// Extra cursor slots for subscribers that join while the graph runs (phase B2 taps).
    /// Each costs one cursor load per producer refresh. Default 8.
    pub spare_subscribers: usize,
    /// Deliver blocks by value when the queue has exactly one live subscriber, so a mutating
    /// stage after the queue takes the data without copying. Default true.
    pub owned_delivery: bool,
    /// How [`Graph::subscribe`](super::Graph::subscribe) and
    /// [`Graph::outlet`](super::Graph::outlet) subscribe to this queue (default
    /// [`TeePolicy::Lockstep`]); [`Graph::subscribe_with`](super::Graph::subscribe_with) and
    /// [`Graph::outlet_with`](super::Graph::outlet_with) choose per subscription. A queue needs
    /// at least one lockstep subscriber.
    pub tee: TeePolicy,
}

/// The unit of a queue's high-water mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hwm {
    /// At most this many blocks in flight. The ring has the next power of two slots.
    Blocks(usize),
    /// About this many bytes in flight (per [`ByteLen`]), with at most `max_slots` blocks and
    /// room for `min_slots` blocks whatever their size. A block is admitted while fewer than
    /// `min_slots` blocks, or fewer than this many bytes, are in flight. So a queue holds up to
    /// the larger of this mark plus one block and `min_slots` blocks (64 by default: with
    /// 256 KiB blocks, 16 MiB under a 1 MiB mark). The floor keeps wake batches reachable;
    /// for a strict byte bound with large blocks lower it with
    /// [`Queue::slots`](Queue::slots)`(1, max)`, which bounds the queue by the mark plus one
    /// block. A block larger than the whole mark is admitted into an empty queue, so it never
    /// deadlocks.
    Bytes(usize),
}

impl Queue {
    /// The default byte high-water mark: 4 MiB.
    pub const DEFAULT_BYTES: usize = 4 << 20;

    /// A queue bounded by bytes in flight.
    pub const fn bytes(hwm: usize) -> Self {
        Self {
            hwm: Hwm::Bytes(hwm),
            max_slots: 1024,
            min_slots: 64,
            wake_batch: 64,
            low_water: 0.5,
            spare_subscribers: 8,
            owned_delivery: true,
            tee: TeePolicy::Lockstep,
        }
    }

    /// A queue bounded by blocks in flight.
    pub const fn blocks(n: usize) -> Self {
        let mut q = Self::bytes(Self::DEFAULT_BYTES);
        q.hwm = Hwm::Blocks(n);
        q
    }

    /// Sets the number of spare cursor slots for runtime subscribers.
    pub const fn spare(mut self, n: usize) -> Self {
        self.spare_subscribers = n;
        self
    }

    /// Sets the wake batch for parked thread subscribers.
    pub const fn wake_batch(mut self, n: usize) -> Self {
        self.wake_batch = n;
        self
    }

    /// Sets the fraction of the high-water mark that must be free before a waiting producer is
    /// woken (clamped to 0..=1).
    pub const fn low_water(mut self, fraction: f32) -> Self {
        self.low_water = fraction;
        self
    }

    /// Sets `min_slots` and `max_slots` for byte-bounded queues.
    pub const fn slots(mut self, min: usize, max: usize) -> Self {
        self.min_slots = min;
        self.max_slots = max;
        self
    }

    /// Turns owned delivery to a single subscriber on or off.
    pub const fn owned_delivery(mut self, on: bool) -> Self {
        self.owned_delivery = on;
        self
    }

    /// Sets the policy of the queue's plain subscriptions (see [`Queue::tee`](Self::tee)).
    pub const fn tee(mut self, tee: TeePolicy) -> Self {
        self.tee = tee;
        self
    }
}

impl Default for Queue {
    /// `Queue::bytes(4 MiB)`. Provisional: experiment E5 decides.
    fn default() -> Self {
        Queue::bytes(Self::DEFAULT_BYTES)
    }
}

/// How a subscriber shares a queue with the others.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TeePolicy {
    /// Every subscriber sees every block; the slowest one sets the pace (bounded memory).
    #[default]
    Lockstep,
    /// A lossy tap (decision D11): the subscriber reads a side queue of its own, bounded by
    /// `capacity`, which the producer fills with non-waiting pushes. A block that does not fit
    /// is dropped for this subscriber only and counted ([`EdgeStats::dropped`]). The tap never
    /// slows the producer and does not count towards its backpressure, nor does it keep the
    /// producer alive: a queue needs at least one lockstep subscriber, and once the lockstep
    /// ones have gone the producer is cancelled whatever its taps do.
    ///
    /// A byte capacity is respected exactly (up to one block, as for [`Hwm::Bytes`]): the
    /// side queue has no `min_slots` floor. Once the side queue is full the tap rechecks its
    /// reader's progress every 8 blocks (the blocks in between are dropped), and behind an
    /// inlet it makes the blocks it delivered visible every 8 blocks, at
    /// [`Inlet::flush`](super::Inlet::flush) and at the end, rather than after every push.
    Lossy {
        /// The side queue's high-water mark.
        capacity: Hwm,
    },
}

/// What a lossy tap ([`TeePolicy::Lossy`]) received, as its producer counted it: readable while
/// the graph runs ([`GraphHandle::edge_stats`](super::GraphHandle::edge_stats)) and after it
/// ends ([`Report::edge`](super::Report::edge)).
///
/// Every block written to the tapped queue from the tap's `switch_seq` on (from the start for a
/// tap built with the graph) is counted exactly once, in one of the two fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EdgeStats {
    /// Blocks put into the tap's side queue. The tap reads each of them unless it stops early.
    pub delivered: u64,
    /// Blocks the side queue had no room for.
    pub dropped: u64,
}

/// What a queue observed, readable while it runs and after it ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    /// Most bytes in flight at once, as the producer saw it (an upper bound on the true value).
    pub peak_bytes: usize,
    /// Most blocks in flight at once, as the producer saw it.
    pub peak_blocks: usize,
    /// Times the producer registered a waker because the queue was full.
    pub producer_waits: u64,
    /// Times the producer woke a parked subscriber.
    pub subscriber_wakes: u64,
}

// ===================================================================================== shared

const GONE: usize = usize::MAX;

const OPEN: usize = 0;
const CLOSED: usize = 1;
const ABORTED: usize = 2;

/// Subscribers store their cursor, and the producer publishes and reclaims, once per this many
/// items (capped at half the ring). Same value and reasoning as v0.2 (`src/ring.rs`).
const RELEASE_EVERY: usize = 16;
const _: () = assert!(RELEASE_EVERY.is_power_of_two());

struct Cursor {
    next: AtomicUsize,
    /// Where this subscriber's current run of owned delivery began (`GONE`: it reads in place).
    /// Every item from here up to the cursor was taken out of its slot, so the producer neither
    /// empties those slots nor drops their old value when it overwrites them. Stored (Relaxed)
    /// before the first take of a run and set back to `GONE` before the first in-place read
    /// after it; the cursor's Release store publishes it.
    owned_from: AtomicUsize,
    sleeping: AtomicBool,
    /// Wake this sleeper once `published >= wake_at`.
    wake_at: AtomicUsize,
    waker: AtomicWaker,
    /// Tests only: the cursor position of a park whose recheck found nothing new, until the
    /// registration is cancelled (`GONE` otherwise). See [`Writer::test_parked_at`].
    #[cfg(test)]
    parked_at: AtomicUsize,
}

struct ProducerWait {
    waiting: AtomicBool,
    /// Set by [`Writer::register_producer`]: the producer waits on something else (a buffer
    /// pool) and must be woken when the last subscriber leaves. Cleared by that wake.
    registered: AtomicBool,
    /// Position the blocker's cursor must reach before it wakes the producer.
    wake_at: AtomicUsize,
    /// Index of the slowest cursor when the producer started waiting.
    blocker: AtomicUsize,
    waker: AtomicWaker,
}

struct StatsCell {
    producer_waits: AtomicU64,
    subscriber_wakes: AtomicU64,
    peak_bytes: AtomicUsize,
    peak_blocks: AtomicUsize,
}

/// One ring slot: the block it holds, if any, on a cache line of its own.
type Slot<T> = CachePadded<SlotCell<Option<SharedBlock<T>>>>;

struct Shared<T> {
    slots: Box<[Slot<T>]>,
    mask: usize,
    /// `release_every - 1`.
    release_mask: usize,
    published: CachePadded<AtomicUsize>,
    cursors: Box<[CachePadded<Cursor>]>,
    sleepers: CachePadded<AtomicUsize>,
    /// Live (claimed and not departed) subscribers.
    live: CachePadded<AtomicUsize>,
    state: AtomicUsize,
    /// Live *eager* subscribers: a wake batch of 1, or parked without a timeout (tasks), so the
    /// producer must check for them with a fence on every publish. See "Publishing" in the
    /// module docs.
    eager: AtomicUsize,
    owned_delivery: bool,
    wake_batch: usize,
    producer: CachePadded<ProducerWait>,
    abort: Mutex<Option<Reason>>,
    /// Reasons given by subscribers that left; combined into the cancel reason.
    left: Mutex<Vec<Reason>>,
    stats: Arc<StatsCell>,
    /// A package the producer leaves for the sole subscriber before closing (an async head
    /// removed at runtime hands its input subscription back this way).
    handoff: Mutex<Option<Box<dyn std::any::Any + Send>>>,
}

// SAFETY: blocks are moved in by the producer (`SharedBlock<T>: Send` for `T: Send + Sync`) and
// read through `&SharedBlock<T>` by several subscriber threads at once (`Sync`). Slot access
// follows the protocol in the module docs.
unsafe impl<T: Send + Sync> Sync for Shared<T> {}
unsafe impl<T: Send + Sync> Send for Shared<T> {}

impl<T> Shared<T> {
    #[inline]
    fn capacity(&self) -> usize {
        self.mask + 1
    }

    fn min_cursor(&self) -> usize {
        self.cursors
            .iter()
            .map(|c| c.next.load(Acquire))
            .min()
            .unwrap_or(GONE)
    }

    /// The slowest cursor, and with exactly one live subscriber the position from which it took
    /// every item out of its slot (`GONE` otherwise). See `Cursor::owned_from`.
    fn min_cursor_owned(&self) -> (usize, usize) {
        let mut min = GONE;
        let mut live = 0;
        let mut only = 0;
        for (i, c) in self.cursors.iter().enumerate() {
            let n = c.next.load(Acquire);
            if n != GONE {
                live += 1;
                only = i;
                min = min.min(n);
            }
        }
        // Loaded after the Acquire load of that cursor: at least as recent as the value it had
        // when it stored the cursor we saw (see `Cursor::owned_from`).
        let taken_from = match live {
            1 if self.owned_delivery => self.cursors[only].owned_from.load(Relaxed),
            _ => GONE,
        };
        (min, taken_from)
    }

    /// The slowest cursor and its index, with SeqCst loads (the producer's half of the
    /// waiting Dekker pair).
    fn min_cursor_sc(&self) -> (usize, usize) {
        let mut best = (GONE, 0);
        for (i, c) in self.cursors.iter().enumerate() {
            let n = c.next.load(SeqCst);
            if n < best.0 {
                best = (n, i);
            }
        }
        best
    }

    /// Wakes sleeping subscribers: those whose `wake_at` is reached, or with `flush` every one
    /// that has at least one item waiting.
    fn wake_subscribers(&self, published: usize, flush: bool) {
        for c in self.cursors.iter() {
            // SeqCst (a plain load on x86): the subscriber's flag swap precedes its recheck of
            // `published` in the SeqCst order, so a SeqCst load here, after our store of
            // `published`, is guaranteed to see the flag if that recheck missed our store. A
            // Relaxed load is not covered by that argument.
            if !c.sleeping.load(SeqCst) {
                continue;
            }
            let next = c.next.load(Relaxed);
            if next == GONE || next >= published {
                continue;
            }
            if !flush && published < c.wake_at.load(Relaxed) {
                continue;
            }
            self.wake_cursor(c);
        }
    }

    fn wake_all(&self) {
        if self.sleepers.load(SeqCst) == 0 {
            return;
        }
        for c in self.cursors.iter() {
            // SeqCst: see `wake_subscribers`.
            if c.sleeping.load(SeqCst) {
                self.wake_cursor(c);
            }
        }
    }

    #[inline]
    fn wake_cursor(&self, c: &Cursor) {
        if c.sleeping.swap(false, AcqRel) {
            self.sleepers.fetch_sub(1, AcqRel);
            self.stats.subscriber_wakes.fetch_add(1, Relaxed);
            c.waker.wake();
        }
    }

    fn abort_reason(&self) -> Reason {
        self.abort
            .with(|r| r.clone())
            .unwrap_or_else(|| Reason::msg("aborted"))
    }

    fn cancel_reason(&self) -> Reason {
        Reason::composite(self.left.with(|l| l.clone()))
    }

    fn wake_producer(&self) {
        let p = &self.producer;
        if p.waiting.load(Acquire) && p.waiting.swap(false, AcqRel) {
            p.waker.wake();
        }
    }
}

#[cfg(test)]
impl<T> Writer<T> {
    /// Tests only: every live subscriber is parked at `pos` and committed to it: registered,
    /// its recheck found nothing new, and this writer has not woken it since. This is a
    /// snapshot. If nothing but that wake polls it again (a sync pipe or async head run as a
    /// Tokio task with no spin and no spin hint, whose task nothing else wakes), a no-timeout
    /// subscriber is then woken by the publish of `pos` plus its wake batch (its batch counts
    /// from where it parks: `wake_at` is cursor + batch). A subscriber polled again some other
    /// way (a merge head going on to its other inputs after registering, a spinning `try_run`,
    /// a thread's park timeout, another wake of its task) unregisters and reads on, and
    /// nothing orders that before these loads, so it may still read as parked here; the graph
    /// test that uses this hook has none of these. Its flag and cursor alone would not tell:
    /// between its registration and its recheck a publish still lets it read on and park
    /// further along, where one batch more no longer wakes it.
    ///
    /// The subscriber's Release store of `parked_at` follows its recheck of `published`; seen
    /// here (Acquire), that recheck and its stores of `wake_at` and the flag happen before any
    /// publish the caller makes next, so the recheck missed it and the fenced publish sees
    /// the flag and `wake_at`.
    ///
    /// The flag is loaded first: a subscriber polled again cancels its marker before it
    /// clears the flag and re-registers, so a flag seen set by a later registration also
    /// shows that cancellation, and an earlier park's marker cannot pass for this one (the
    /// loom model `test_parked_at_never_passes_an_earlier_parks_marker` fails with the
    /// marker loaded first).
    pub(crate) fn test_parked_at(&self, pos: usize) -> bool {
        self.shared.cursors.iter().all(|c| {
            c.next.load(Acquire) == GONE
                || (c.sleeping.load(SeqCst) && c.parked_at.load(Acquire) == pos)
        })
    }

    /// Tests only: the live subscribers counted eager (see "Publishing" in the module docs).
    #[cfg(not(loom))]
    pub(crate) fn test_eager(&self) -> usize {
        self.shared.eager.load(SeqCst)
    }
}

/// Ring slots of a queue configured by `cfg` (a power of two).
pub(crate) fn slot_capacity(cfg: &Queue) -> usize {
    match cfg.hwm {
        Hwm::Blocks(n) => n.max(1).max(2).next_power_of_two(),
        Hwm::Bytes(_) => cfg.max_slots.max(2).next_power_of_two(),
    }
}

/// The wake batch subscribers of a queue configured by `cfg` start with (capped so it is
/// always reachable).
pub(crate) fn effective_wake_batch(cfg: &Queue) -> usize {
    let capacity = slot_capacity(cfg);
    let min_slots = match cfg.hwm {
        Hwm::Blocks(n) => n.max(1),
        Hwm::Bytes(_) => cfg.min_slots.clamp(1, capacity),
    };
    cfg.wake_batch
        .clamp(1, (capacity / 2).min(min_slots).max(1))
}

/// Creates a queue with `subscribers` initial subscribers (plus the configured spare slots).
pub(crate) fn queue<T>(cfg: &Queue, subscribers: usize) -> (Writer<T>, Vec<Reader<T>>) {
    make_queue(cfg, subscribers, effective_wake_batch(cfg))
}

/// The side queue of a lossy tap ([`TeePolicy::Lossy`]): one subscriber, no spare slots, and
/// no `min_slots` floor, so a byte capacity is respected. Its wake batch is not capped by the
/// (absent) floor: a byte limit may fill the queue before a parked thread subscriber's batch
/// is reached, so the tap's producer flushes the side queue when a push first finds it full.
pub(crate) fn lossy_queue<T>(capacity: Hwm, wake_batch: usize) -> (Writer<T>, Reader<T>) {
    let mut cfg = Queue::bytes(Queue::DEFAULT_BYTES);
    cfg.hwm = capacity;
    cfg.min_slots = 1;
    cfg.spare_subscribers = 0;
    let slots = slot_capacity(&cfg);
    let wake_batch = match capacity {
        Hwm::Blocks(n) => wake_batch.clamp(1, (slots / 2).min(n.max(1)).max(1)),
        Hwm::Bytes(_) => wake_batch.clamp(1, (slots / 2).max(1)),
    };
    let (w, mut r) = make_queue(&cfg, 1, wake_batch);
    (w, r.pop().expect("one subscriber"))
}

fn make_queue<T>(
    cfg: &Queue,
    subscribers: usize,
    wake_batch: usize,
) -> (Writer<T>, Vec<Reader<T>>) {
    let (capacity, limit, min_slots, hwm_bytes) = match cfg.hwm {
        Hwm::Blocks(n) => {
            let n = n.max(1);
            let cap = n.max(2).next_power_of_two();
            (cap, n, n, u64::MAX)
        }
        Hwm::Bytes(b) => {
            let cap = cfg.max_slots.max(2).next_power_of_two();
            (cap, cap, cfg.min_slots.clamp(1, cap), b.max(1) as u64)
        }
    };
    let stats = Arc::new(StatsCell {
        producer_waits: AtomicU64::new(0),
        subscriber_wakes: AtomicU64::new(0),
        peak_bytes: AtomicUsize::new(0),
        peak_blocks: AtomicUsize::new(0),
    });
    let total = subscribers + cfg.spare_subscribers;
    let shared = Arc::new(Shared {
        slots: (0..capacity)
            .map(|_| CachePadded::new(SlotCell::new(None)))
            .collect(),
        mask: capacity - 1,
        release_mask: RELEASE_EVERY.min(capacity / 2) - 1,
        published: CachePadded::new(AtomicUsize::new(0)),
        cursors: (0..total)
            .map(|i| {
                CachePadded::new(Cursor {
                    next: AtomicUsize::new(if i < subscribers { 0 } else { GONE }),
                    owned_from: AtomicUsize::new(GONE),
                    sleeping: AtomicBool::new(false),
                    wake_at: AtomicUsize::new(0),
                    waker: AtomicWaker::new(),
                    #[cfg(test)]
                    parked_at: AtomicUsize::new(GONE),
                })
            })
            .collect(),
        sleepers: CachePadded::new(AtomicUsize::new(0)),
        live: CachePadded::new(AtomicUsize::new(subscribers)),
        state: AtomicUsize::new(OPEN),
        eager: AtomicUsize::new(0),
        owned_delivery: cfg.owned_delivery,
        wake_batch,
        producer: CachePadded::new(ProducerWait {
            waiting: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            wake_at: AtomicUsize::new(0),
            blocker: AtomicUsize::new(usize::MAX),
            waker: AtomicWaker::new(),
        }),
        abort: Mutex::new(None),
        left: Mutex::new(Vec::new()),
        stats,
        handoff: Mutex::new(None),
    });
    let readers = (0..subscribers)
        .map(|index| Reader::new(Arc::clone(&shared), index, 0))
        .collect();
    let writer = Writer {
        shared,
        next: 0,
        published: 0,
        min_cursor: 0,
        reclaimed: 0,
        cum: vec![0; capacity].into_boxed_slice(),
        total: 0,
        limit,
        cfg_limit: limit,
        min_slots,
        hwm_bytes,
        low_water: cfg.low_water.clamp(0.0, 1.0),
        peak_blocks: 0,
        peak_bytes: 0,
        armed: false,
        cancelled: false,
        sealed: false,
    };
    (writer, readers)
}

/// A handle for reading a queue's statistics while it runs and after it ends.
#[derive(Clone)]
pub(crate) struct StatsHandle(Arc<StatsCell>);

impl StatsHandle {
    pub(crate) fn snapshot(&self) -> QueueStats {
        QueueStats {
            peak_bytes: self.0.peak_bytes.load(Relaxed),
            peak_blocks: self.0.peak_blocks.load(Relaxed),
            producer_waits: self.0.producer_waits.load(Relaxed),
            subscriber_wakes: self.0.subscriber_wakes.load(Relaxed),
        }
    }
}

// ===================================================================================== writer

/// Why [`Writer::try_push`] did not take a block.
pub(crate) enum PushError<T> {
    /// No room right now; wait with [`Writer::poll_ready`].
    Full(SharedBlock<T>),
    /// Sealed, or cancelled (every subscriber left). The block is given back.
    Closed(#[allow(dead_code)] SharedBlock<T>, FlowError),
}

/// The producer end of a queue. Exactly one exists per queue; it is not `Clone`, and every
/// method takes `&mut self`, which is what makes slot writes exclusive.
///
/// Aligned to 128 bytes (two cache lines, the unit of Intel's adjacent-line prefetcher): the
/// producer writes it on every push, and wherever it is allocated it must not share a line with
/// state another thread writes (a subscriber's reader or segment lock).
#[repr(align(128))]
pub(crate) struct Writer<T> {
    shared: Arc<Shared<T>>,
    /// Next sequence number to write.
    next: usize,
    /// Last value stored into `shared.published`.
    published: usize,
    /// Cached slowest cursor; never above the true minimum.
    min_cursor: usize,
    /// Slots of all items below this have been emptied (or overwritten).
    reclaimed: usize,
    /// `cum[s & mask]` = bytes pushed before item `s` (producer-private).
    cum: Box<[u64]>,
    /// Bytes pushed so far.
    total: u64,
    /// Block limit; 0 once sealed or cancelled, which routes every push to the slow path.
    limit: usize,
    cfg_limit: usize,
    /// The byte limit applies only at or above this many blocks in flight.
    min_slots: usize,
    /// `u64::MAX` for block-bounded queues.
    hwm_bytes: u64,
    low_water: f32,
    peak_blocks: usize,
    peak_bytes: u64,
    /// A waiting registration may be outstanding.
    armed: bool,
    cancelled: bool,
    sealed: bool,
}

impl<T> Writer<T> {
    #[inline]
    fn bytes_in_flight(&self, min: usize) -> u64 {
        if min >= self.next {
            0
        } else {
            self.total - self.cum[min & self.shared.mask]
        }
    }

    /// Whether one more block fits if the slowest cursor is at `min` (`min <= next`).
    #[inline]
    fn room_at(&self, min: usize) -> bool {
        let count = self.next - min;
        count < self.limit && (count < self.min_slots || self.bytes_in_flight(min) < self.hwm_bytes)
    }

    /// The next sequence number this writer will use (the `switch_seq` of a subscribe).
    pub(crate) fn position(&self) -> u64 {
        self.next as u64
    }

    /// The fastest-path question: is there room according to the cached cursor?
    #[inline]
    pub(crate) fn has_room_cached(&self) -> bool {
        self.room_at(self.min_cursor)
    }

    /// Whether one more block fits now, reloading the slowest cursor if the cached one says
    /// no. Never waits and never touches a waker. Fails once sealed or cancelled.
    #[inline]
    pub(crate) fn room(&mut self) -> Result<bool, FlowError> {
        if self.room_at(self.min_cursor) {
            return Ok(true);
        }
        self.refresh()?;
        Ok(self.room_at(self.min_cursor))
    }

    /// Publishes and drops every block all subscribers have passed, now rather than at the
    /// next reclaim point (every 16 pushes). A producer that is about to wait for a buffer
    /// pool calls this: blocks read in place stay in their slots until the producer reclaims
    /// them, and a producer that waits does not push.
    pub(crate) fn reclaim_passed(&mut self) {
        if !self.sealed && !self.cancelled {
            self.reclaim();
        }
    }

    /// Sealed by [`seal`](Self::seal) (not merely cancelled).
    pub(crate) fn is_sealed(&self) -> bool {
        self.sealed
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.sealed || self.cancelled
    }

    /// Every subscriber left (noticed at a push, a reclaim or a wait); not sealed.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Why the subscribers left (their reasons combined).
    pub(crate) fn cancel_reason(&self) -> Reason {
        self.shared.cancel_reason()
    }

    /// Registers `waker` to be woken when the last subscriber leaves (or a waiting
    /// [`poll_ready`](Self::poll_ready) is satisfied), without arming a wait for room. A producer
    /// that waits on something else (a buffer pool) calls this, then [`reclaim_passed`]
    /// (Self::reclaim_passed), which notices a departure that happened before.
    pub(crate) fn register_producer(&self, waker: &Waker) {
        let p = &self.shared.producer;
        p.waker.register(waker);
        // Dekker pair with a departing subscriber's cursor store, fence and swap of
        // `registered`: either it sees the flag (and wakes the waker registered above), or the
        // reclaim that follows sees its cursor gone. A real fence, not `sc_load_fence`: that
        // recheck (`reclaim` -> `min_cursor_owned`) loads the cursors with Acquire, which a
        // SeqCst store alone does not keep from being satisfied before the store is visible.
        // Once per pool wait.
        p.registered.store(true, SeqCst);
        fence(SeqCst);
    }

    pub(crate) fn stats(&self) -> StatsHandle {
        StatsHandle(Arc::clone(&self.shared.stats))
    }

    /// Writes `block` into the next slot without publishing it (see [`publish`](Self::publish)).
    /// Never waits and never touches a waker.
    ///
    /// Always inlined: it is the queue leaf's per-block work, and with three callers (the leaf's
    /// push and drain, a lossy tap's side queue) LLVM stopped inlining it into the leaf's push,
    /// which cost the single-subscriber transport row a third of its rate.
    #[inline(always)]
    pub(crate) fn try_push(&mut self, block: SharedBlock<T>) -> Result<(), PushError<T>>
    where
        T: ByteLen,
    {
        if !self.room_at(self.min_cursor) {
            if let Err(e) = self.refresh() {
                return Err(PushError::Closed(block, e));
            }
            if !self.room_at(self.min_cursor) {
                return Err(PushError::Full(block));
            }
        }
        let seq = self.next;
        let mask = self.shared.mask;
        let bytes = block.byte_len() as u64;
        // SAFETY: `room_at(min_cursor)` means `seq - min_cursor < limit <= capacity`, and
        // `min_cursor` is at most every live cursor (Acquire loads), so every subscriber is past
        // item `seq - capacity` and nobody holds a reference into this slot. Subscribers that
        // join later start at or after `next`. `&mut self` makes this the only writer.
        // Below `reclaimed` the old item was dropped or taken, so its slot is empty and is
        // written without reading it (the subscriber that took it may still hold the line).
        unsafe {
            self.shared.slots[seq & mask].with_mut(|s| {
                if seq.wrapping_sub(mask + 1) < self.reclaimed || seq <= mask {
                    std::ptr::write(s, Some(block))
                } else {
                    *s = Some(block)
                }
            })
        };
        self.cum[seq & mask] = self.total;
        self.total += bytes;
        self.next = seq + 1;
        // That write dropped item `seq - capacity` if its slot still held it.
        self.reclaimed = self
            .reclaimed
            .max(self.next.saturating_sub(self.shared.capacity()));
        if self.next & self.shared.release_mask == 0 {
            self.reclaim();
        }
        Ok(())
    }

    /// Makes every written block visible, waking parked subscribers whose wake batch is
    /// reached. Nothing if nothing is new.
    ///
    /// Cheap unless someone sleeps: one Release store plus two loads of read-mostly lines. The
    /// fenced sleeper check (a `SeqCst` fence, then waking whoever's batch is reached) runs only
    /// while the queue has an eager subscriber (wake batch 1, or no park timeout) or the
    /// producer sees a sleeper. A lazy subscriber (larger batch, with a park timeout) that
    /// registers while this runs may be missed here; it is seen at a later publish, flush or
    /// seal, or re-polls on its own at its park timeout (see "Publishing" in the module docs).
    #[inline]
    pub(crate) fn publish(&mut self) {
        if self.next != self.published {
            let shared = &*self.shared;
            self.published = self.next;
            shared.published.store(self.next, Release);
            if shared.eager.load(Relaxed) != 0 || shared.sleepers.load(Relaxed) != 0 {
                self.wake_check();
            }
        }
    }

    /// The fenced half of [`publish`](Self::publish): the producer side of the subscriber-park
    /// Dekker pair (store `published`, fence, load `sleepers`).
    #[cold]
    fn wake_check(&self) {
        let shared = &*self.shared;
        fence(SeqCst);
        if shared.sleepers.load(SeqCst) > 0 {
            shared.wake_subscribers(self.next, false);
        }
    }

    /// Publishes and wakes every parked subscriber that has at least one block waiting. Called
    /// before the producer goes idle or waits, so nobody sleeps on a partial batch. Always
    /// fenced, so it also catches any subscriber a cheap [`publish`](Self::publish) missed.
    pub(crate) fn flush(&mut self) {
        let shared = &*self.shared;
        self.published = self.next;
        shared.published.store(self.next, SeqCst);
        sc_load_fence();
        if shared.sleepers.load(SeqCst) > 0 {
            shared.wake_subscribers(self.next, true);
        }
    }

    /// Records the in-flight peak as the producer sees it, right before `min_cursor` changes.
    /// In-flight only grows between refreshes, so this captures the maximum of the producer's
    /// view, which admission keeps within the high-water mark.
    fn note_peak(&mut self) {
        let blocks = self.next - self.min_cursor;
        let bytes = self.bytes_in_flight(self.min_cursor);
        if blocks > self.peak_blocks {
            self.peak_blocks = blocks;
            self.shared.stats.peak_blocks.store(blocks, Relaxed);
        }
        if bytes > self.peak_bytes {
            self.peak_bytes = bytes;
            self.shared.stats.peak_bytes.store(bytes as usize, Relaxed);
        }
    }

    /// Reloads the slowest cursor. Fails once sealed or cancelled.
    fn refresh(&mut self) -> Result<(), FlowError> {
        if self.armed {
            self.disarm();
        }
        if self.sealed {
            return Err(FlowError::Closed);
        }
        if self.cancelled {
            return Err(FlowError::Cancelled(self.shared.cancel_reason()));
        }
        self.note_peak();
        let min = self.shared.min_cursor();
        if min == GONE {
            self.cancel();
            return Err(FlowError::Cancelled(self.shared.cancel_reason()));
        }
        self.min_cursor = min;
        Ok(())
    }

    /// Every subscriber left (the caller loaded every cursor as `GONE`): later pushes fail.
    /// The blocks still in slots stay until [`release_cancelled`](Self::release_cancelled) (or
    /// until the queue is dropped): the producer may have found the cancel inside a runtime
    /// edit, which must not drop blocks (their drop may run user code or return them to a
    /// pool) while it holds the segment.
    fn cancel(&mut self) {
        self.cancelled = true;
        self.limit = 0;
    }

    /// Once cancelled: drops the blocks still in slots now (nobody reads them any more), so a
    /// producer that waits for a buffer pool gets them back without pushing again. Idempotent;
    /// nothing before the cancel. The producer calls it when it learns of the cancel outside a
    /// runtime edit, and before it waits for a pool.
    pub(crate) fn release_cancelled(&mut self) {
        if !self.cancelled {
            return;
        }
        while self.reclaimed < self.next {
            // SAFETY: `cancelled` is set only after every cursor was loaded as `GONE` (Acquire,
            // or SeqCst in `poll_ready`) after its subscriber's last access to any slot
            // (`Reader::drop` stores `GONE` with Release after it stopped reading), and no
            // subscriber can join: subscribing goes through `&mut self` and fails once
            // `cancelled` is set. A slot the last subscriber took its block from holds `None`.
            // Items below `reclaimed` were dropped or overwritten already; `&mut self` makes
            // this the only writer.
            unsafe { self.shared.slots[self.reclaimed & self.shared.mask].with_mut(|s| *s = None) };
            self.reclaimed += 1;
        }
    }

    /// Every `RELEASE_EVERY` pushes: publish, then drop every block all subscribers are done
    /// with (so memory in flight follows how far they lag, not the capacity). Blocks the only
    /// subscriber took out of their slots (owned delivery) need no drop and are not touched.
    fn reclaim(&mut self) {
        self.publish();
        self.note_peak();
        let (min, taken_from) = self.shared.min_cursor_owned();
        if min == GONE {
            self.cancel();
            return;
        }
        self.min_cursor = min;
        let empty_to = min.min(taken_from.max(self.reclaimed));
        while self.reclaimed < empty_to {
            // SAFETY: every live subscriber is past this item (Acquire loads above), the same
            // condition that allows overwriting its slot. Items below `next - capacity` were
            // already overwritten, and `reclaimed` never points below them.
            unsafe { self.shared.slots[self.reclaimed & self.shared.mask].with_mut(|s| *s = None) };
            self.reclaimed += 1;
        }
        // The rest, `[taken_from, min)`, was taken by the only subscriber: its slots are empty
        // (the take happened before the cursor store we loaded with Acquire).
        self.reclaimed = self.reclaimed.max(min);
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.shared.producer.waiting.store(false, Relaxed);
    }

    /// The position the slowest cursor must reach for `low_water` of the mark to be free.
    fn wake_target(&self) -> usize {
        let lw = self.low_water;
        let limit = self.cfg_limit;
        let free_blocks = ((limit as f32 * lw).ceil() as usize).clamp(1, limit);
        let mut target = self.next.saturating_sub(limit - free_blocks);
        if self.hwm_bytes != u64::MAX {
            let goal = (self.hwm_bytes as f64 * (1.0 - lw as f64)) as u64;
            // Smallest m with bytes_in_flight(m) <= goal, or with fewer than min_slots blocks.
            let mut lo = self.min_cursor;
            let mut hi = (self.next + 1).saturating_sub(self.min_slots).max(lo);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if self.bytes_in_flight(mid) <= goal {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            target = target.max(lo);
        }
        target.clamp(self.min_cursor + 1, self.next)
    }

    /// Ready once a push would not find the queue full. With `cx`, a full queue registers the
    /// waker and a hysteresis target first (consumers wake the producer once the slowest cursor
    /// passes it); without, it only rechecks (the spin path). Publishes and flushes before
    /// reporting Pending, so subscribers never sleep on blocks the producer holds back.
    pub(crate) fn poll_ready(
        &mut self,
        cx: Option<&mut Context<'_>>,
    ) -> Poll<Result<(), FlowError>> {
        if self.room_at(self.min_cursor) {
            return Poll::Ready(Ok(()));
        }
        if let Err(e) = self.refresh() {
            return Poll::Ready(Err(e));
        }
        if self.room_at(self.min_cursor) {
            return Poll::Ready(Ok(()));
        }
        self.flush();
        let Some(cx) = cx else {
            return Poll::Pending;
        };
        let target = self.wake_target();
        let shared = &*self.shared;
        let p = &shared.producer;
        p.waker.register(cx.waker());
        p.wake_at.store(target, Relaxed);
        let (_, mut blocker) = shared.min_cursor_sc();
        p.blocker.store(blocker, Relaxed);
        hooks::at(hooks::Point::BeforeFlag);
        // Swap rather than store: see `Reader::register`.
        p.waiting.swap(true, SeqCst);
        self.armed = true;
        // Recheck after registering. If the slowest cursor changed since the scan above, name
        // the new one and recheck again, until the named blocker is the slowest. Storing the
        // name (SeqCst) before the rescan pairs with the fence a subscriber executes before it
        // reads `blocker` on its idle path: either the rescan sees that subscriber's cursor, or
        // the subscriber sees itself named. Without the second recheck, a subscriber that read
        // the old name and went idle past the target left the producer waiting forever (loom
        // model `producer_wait_blocker_changes_between_scans`). Terminates: cursors only move
        // forward, and not past `next`, while we are here.
        loop {
            // Orders the rescan after the swap of `waiting` (first pass) or the store of
            // `blocker` (later passes).
            sc_load_fence();
            let (min, slowest) = shared.min_cursor_sc();
            if min == GONE || min >= target || self.room_at(min) {
                self.disarm();
                if min == GONE {
                    self.cancel();
                    return Poll::Ready(Err(FlowError::Cancelled(self.shared.cancel_reason())));
                }
                self.min_cursor = min;
                return Poll::Ready(Ok(()));
            }
            hooks::at(hooks::Point::Rescanned);
            if slowest == blocker {
                break;
            }
            blocker = slowest;
            p.blocker.store(blocker, SeqCst);
        }
        shared.stats.producer_waits.fetch_add(1, Relaxed);
        Poll::Pending
    }

    /// How much more fits before the queue is full: bytes for [`Hwm::Bytes`], blocks for
    /// [`Hwm::Blocks`]. Positive means a push would not find the queue full; zero or negative
    /// means it would. Scans every cursor (no caching), so it is accurate but not free.
    pub(crate) fn desired_size(&self) -> isize {
        if self.sealed || self.cancelled {
            return 0;
        }
        let min = self.shared.min_cursor();
        if min == GONE {
            return 0;
        }
        let min = min.min(self.next);
        let count = self.next - min;
        if self.hwm_bytes == u64::MAX {
            return self.limit as isize - count as isize;
        }
        let raw = self.hwm_bytes as i128 - self.bytes_in_flight(min) as i128;
        let raw = raw.clamp(isize::MIN as i128, isize::MAX as i128) as isize;
        if self.room_at(min) {
            raw.max(1)
        } else {
            raw.min(0)
        }
    }

    /// Ends the stream. Everything written is published first. Idempotent.
    ///
    /// A producer task parked in [`poll_ready`](Self::poll_ready) is woken: the seal may come
    /// from an editor (a stop), and the task must see the end. (A producer that seals its own
    /// queue only gets a spurious wake.)
    pub(crate) fn seal(&mut self, end: End) {
        if self.sealed {
            return;
        }
        if self.armed {
            self.armed = false;
            let p = &self.shared.producer;
            if p.waiting.swap(false, AcqRel) {
                p.waker.wake();
            }
        }
        self.note_peak();
        self.sealed = true;
        self.limit = 0;
        let shared = &*self.shared;
        self.published = self.next;
        shared.published.store(self.next, SeqCst);
        match end {
            End::Close => shared.state.store(CLOSED, SeqCst),
            End::Abort(reason) => {
                shared.abort.with(|r| *r = Some(reason));
                shared.state.store(ABORTED, SeqCst);
            }
        }
        sc_load_fence();
        shared.wake_all();
    }

    /// Adds a subscriber that sees exactly the blocks from [`position`](Self::position) on.
    /// `None` if the queue has ended or every cursor slot is in use. Producer-mediated: see the
    /// module docs for why this is sound only through `&mut Writer`.
    pub(crate) fn subscribe(&mut self) -> Option<Reader<T>> {
        if self.sealed || self.cancelled {
            return None;
        }
        self.publish();
        let shared = &*self.shared;
        let index = shared
            .cursors
            .iter()
            .position(|c| c.next.load(Acquire) == GONE)?;
        let c = &shared.cursors[index];
        // A departed subscriber unregistered before storing GONE; this only guards the count.
        if c.sleeping.swap(false, AcqRel) {
            shared.sleepers.fetch_sub(1, AcqRel);
        }
        c.owned_from.store(GONE, Relaxed);
        c.next.store(self.next, SeqCst);
        shared.live.fetch_add(1, AcqRel);
        Some(Reader::new(Arc::clone(&self.shared), index, self.next))
    }

    /// Leaves a package for the subscriber to take with [`Reader::take_handoff`] once it has
    /// read the end, and closes the queue. Returns the package if nobody can take it: every
    /// subscriber has left (before, or while this ran; a subscriber that leaves after it drops
    /// the package itself, see `Reader::drop`). Exactly one side ends up with it.
    pub(crate) fn seal_handoff(
        &mut self,
        pkg: Box<dyn std::any::Any + Send>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        if self.sealed || self.cancelled {
            return Some(pkg);
        }
        self.shared.handoff.with(|h| *h = Some(pkg));
        // The seal stores the state (SeqCst) and fences; the load of `live` below pairs with a
        // departing subscriber's decrement, fence and state load: either it sees the package
        // published, or this sees it gone (or both, and the mutex picks one taker).
        self.seal(End::Close);
        if self.shared.live.load(SeqCst) == 0 {
            return self.shared.handoff.with(Option::take);
        }
        None
    }
}

impl<T> Drop for Writer<T> {
    fn drop(&mut self) {
        if !self.sealed {
            self.seal(End::Abort(Reason::msg(
                "queue producer dropped before closing",
            )));
        }
    }
}

// ===================================================================================== reader

/// What [`Reader::try_batch`] found.
#[derive(Debug)]
pub(crate) enum Batch {
    /// This many items were passed to the callback.
    Items(usize),
    /// Nothing to read right now.
    Empty,
    /// The stream ended and everything before the end was read (or, for an abort, dropped).
    Ended(End),
}

/// One subscriber of a queue. Reads every block in order, in place (or by value when it is the
/// only subscriber). Dropping it leaves the queue: the producer stops waiting for it, and once
/// every subscriber has left the producer is told the stream was cancelled.
///
/// Aligned to 128 bytes for the same reason as [`Writer`]: its owner writes it on every batch.
#[repr(align(128))]
pub(crate) struct Reader<T> {
    shared: Arc<Shared<T>>,
    index: usize,
    next: usize,
    /// Threshold for parked waits: wake once this many items are waiting.
    wake_batch: usize,
    /// Parks without a timeout backstop (a task on an async executor): eager whatever its wake
    /// batch (see "Publishing" in the module docs).
    no_timeout: bool,
    /// A sleep registration may be outstanding.
    registered: bool,
    /// The cursor position at which we last executed the idle fence.
    fenced: usize,
    /// In a run of owned delivery (`Cursor::owned_from` is not `GONE`).
    owning: bool,
}

impl<T> Reader<T> {
    fn new(shared: Arc<Shared<T>>, index: usize, next: usize) -> Self {
        let wake_batch = shared.wake_batch;
        if wake_batch == 1 {
            shared.eager.fetch_add(1, SeqCst);
        }
        Self {
            shared,
            index,
            next,
            wake_batch,
            no_timeout: false,
            registered: false,
            fenced: usize::MAX,
            owning: false,
        }
    }

    /// Starts or ends a run of owned delivery at the cursor (see `Cursor::owned_from`). Must
    /// run before the first take of a run and before the first in-place read after one.
    #[inline]
    fn set_owning(&mut self, owned: bool) {
        if owned != self.owning {
            self.owning = owned;
            let from = if owned { self.next } else { GONE };
            self.shared.cursors[self.index]
                .owned_from
                .store(from, Relaxed);
        }
    }

    /// Sequence number of the next block this subscriber will read.
    pub(crate) fn position(&self) -> u64 {
        self.next as u64
    }

    /// The wake batch and no-timeout mark, to give another subscriber the same wait mode.
    pub(crate) fn wait_mode(&self) -> (usize, bool) {
        (self.wake_batch, self.no_timeout)
    }

    /// Counts one more eager subscriber until the credit is dropped, so every publish is
    /// fenced while this reader changes hands (and wait modes) under a running producer: a
    /// switch to eager made while the producer publishes could otherwise miss one wakeup.
    pub(crate) fn eager_credit(&self) -> EagerCredit
    where
        T: Send + Sync + 'static,
    {
        self.shared.eager.fetch_add(1, SeqCst);
        EagerCredit(Box::new(Arc::clone(&self.shared)))
    }

    /// The package the producer left before closing, once this reader has seen the end.
    pub(crate) fn take_handoff(&mut self) -> Option<Box<dyn std::any::Any + Send>> {
        self.shared.handoff.with(Option::take)
    }

    /// The wake batch used when this subscriber parks. Threads (which also have a park timeout)
    /// keep the queue's batch; executors without timeouts must use 1 or mark the subscriber
    /// with [`set_no_timeout`](Self::set_no_timeout). Either makes it *eager*: the producer
    /// then checks for sleepers with a fence on every publish. Becoming eager must happen
    /// before the producer can publish to this subscriber concurrently (in practice: before
    /// the graph's inlets exist, which is when executors and outlets set it); see "Publishing"
    /// in the module docs.
    pub(crate) fn set_wake_batch(&mut self, n: usize) {
        self.set_wait(n, self.no_timeout);
    }

    /// Marks a subscriber that parks without a timeout backstop (a task): it stays eager with
    /// any wake batch, so the publish that fills its batch always wakes it. See
    /// [`set_wake_batch`](Self::set_wake_batch) for when to call it.
    pub(crate) fn set_no_timeout(&mut self, on: bool) {
        self.set_wait(self.wake_batch, on);
    }

    /// Sets both at once, so a subscriber that stays eager is never counted as lazy in between
    /// (a producer that saw it lazy just then could miss its next park).
    pub(crate) fn set_wait(&mut self, wake_batch: usize, no_timeout: bool) {
        let was = self.is_eager();
        self.wake_batch = wake_batch.max(1);
        self.no_timeout = no_timeout;
        match (was, self.is_eager()) {
            (false, true) => {
                self.shared.eager.fetch_add(1, SeqCst);
            }
            (true, false) => {
                self.shared.eager.fetch_sub(1, SeqCst);
            }
            _ => {}
        }
    }

    /// Counted in `Shared::eager`: every publish is fenced while it lives.
    #[inline]
    fn is_eager(&self) -> bool {
        self.wake_batch == 1 || self.no_timeout
    }

    #[inline]
    fn store_cursor(&self) {
        let shared = &*self.shared;
        shared.cursors[self.index].next.store(self.next, Release);
        if shared.producer.waiting.load(Acquire) {
            self.wake_producer_if_blocker();
        }
    }

    #[cold]
    fn wake_producer_if_blocker(&self) {
        let p = &self.shared.producer;
        if p.blocker.load(Relaxed) == self.index
            && self.next >= p.wake_at.load(Relaxed)
            && p.waiting.swap(false, AcqRel)
        {
            p.waker.wake();
        }
    }

    /// The slow-path half of the producer-wait Dekker pair: once per cursor position, fence and
    /// check whether the producer waits on us.
    fn idle_check_producer(&mut self) {
        if self.fenced != self.next {
            self.fenced = self.next;
            fence(SeqCst);
            if self.shared.producer.waiting.load(Acquire) {
                self.wake_producer_if_blocker();
            }
        }
    }

    fn register(&mut self, waker: &Waker) {
        let shared = &*self.shared;
        let c = &shared.cursors[self.index];
        c.waker.register(waker);
        c.wake_at
            .store(self.next.saturating_add(self.wake_batch), Relaxed);
        // Count first, flag second: the producer decrements `sleepers` only after clearing a
        // flag it saw set, so the count never drops below the number of set flags (the other
        // order lets a wake decrement before our increment and underflow it; loom found it).
        shared.sleepers.fetch_add(1, SeqCst);
        // A swap, not a store: as an RMW it is ordered after any clearing swap by the producer
        // that it races with. The C++ model already implies that order for a plain store
        // (the clearing swap read the older value), but loom cannot deduce it; the cost is
        // the same on x86 and this is the slow path.
        c.sleeping.swap(true, SeqCst);
        self.registered = true;
    }

    fn unregister(&mut self) {
        self.registered = false;
        let shared = &*self.shared;
        #[cfg(test)]
        shared.cursors[self.index].parked_at.store(GONE, Relaxed);
        if shared.cursors[self.index].sleeping.swap(false, AcqRel) {
            shared.sleepers.fetch_sub(1, AcqRel);
        }
    }

    /// The end of the stream, if it has been reached. Rechecks `published` after seeing a
    /// close, because the producer publishes before it seals.
    fn ended(&self, state: usize) -> Option<End> {
        match state {
            OPEN => None,
            CLOSED if self.shared.published.load(Acquire) == self.next => Some(End::Close),
            CLOSED => None,
            _ => Some(End::Abort(self.shared.abort_reason())),
        }
    }

    /// Calls `f` on up to `max` blocks in order. Returns early after a block for which `f`
    /// breaks. Never waits and never touches a waker. `f` gets each block borrowed in place, or
    /// by value when this is the queue's only live subscriber (owned delivery).
    #[inline]
    pub(crate) fn try_batch(
        &mut self,
        max: usize,
        mut f: impl FnMut(Input<'_, T>) -> ControlFlow<()>,
    ) -> Batch {
        if self.registered {
            self.unregister();
        }
        let shared = &*self.shared;
        let avail = shared.published.load(Acquire);
        let state = shared.state.load(Acquire);
        if avail == self.next || state == ABORTED {
            if let Some(end) = self.ended(state) {
                return Batch::Ended(end);
            }
            if avail == self.next {
                self.idle_check_producer();
                return Batch::Empty;
            }
        }
        // `published` was loaded before `live`: see "Owned delivery" in the module docs.
        let owned = shared.owned_delivery && shared.live.load(Acquire) == 1;
        self.set_owning(owned);
        let shared = &*self.shared;
        let end = avail.min(self.next.saturating_add(max.max(1)));
        let start = self.next;
        let mask = shared.mask;
        while self.next < end {
            let slot = &shared.slots[self.next & mask];
            let flow = if owned {
                // SAFETY: `next < published` (Acquire), so the slot is written, and the producer
                // will not touch it until our cursor passes `next`. We are the only live
                // subscriber and later joiners start after `published` (module docs), so nobody
                // else reads this slot.
                match unsafe { slot.with_mut(|s| s.take()) } {
                    Some(block) => f(Input::owned(block)),
                    // Unreachable by the protocol (each item is taken once); skip rather than
                    // assume.
                    None => {
                        debug_assert!(false, "flow queue: slot taken twice");
                        ControlFlow::Continue(())
                    }
                }
            } else {
                // SAFETY: `next < published` (Acquire), so the slot is written, and the producer
                // will not overwrite or empty it until our cursor moves past `next`.
                unsafe { slot.read(|s| f(Input::borrowed(s.as_ref().unwrap_unchecked()))) }
            };
            self.next += 1;
            if flow.is_break() {
                break;
            }
            if self.next & shared.release_mask == 0 {
                self.store_cursor();
            }
        }
        self.store_cursor();
        Batch::Items(self.next - start)
    }

    /// Like [`try_batch`](Self::try_batch), but when nothing is available it registers `cx`,
    /// rechecks, and returns Pending. Never returns `Batch::Empty`.
    pub(crate) fn poll_batch(
        &mut self,
        cx: &mut Context<'_>,
        max: usize,
        mut f: impl FnMut(Input<'_, T>) -> ControlFlow<()>,
    ) -> Poll<Batch> {
        match self.try_batch(max, &mut f) {
            Batch::Empty => {}
            other => return Poll::Ready(other),
        }
        if self.recheck_after_register(cx) {
            return Poll::Ready(self.try_batch(max, f));
        }
        Poll::Pending
    }

    /// Registers `cx`, then rechecks; true (with the registration cancelled) if something
    /// arrived or the stream ended meanwhile.
    fn recheck_after_register(&mut self, cx: &mut Context<'_>) -> bool {
        self.register(cx.waker());
        let shared = &*self.shared;
        // Orders the recheck after the swap of `sleeping` in `register`.
        sc_load_fence();
        if shared.published.load(SeqCst) != self.next || shared.state.load(SeqCst) != OPEN {
            self.unregister();
            return true;
        }
        self.idle_check_producer();
        // Committed to sleep at `next` (`wake_at` stored, recheck past). The caller returns
        // Pending; a merge head may still read its other inputs, and a spinning Tokio task or
        // a thread on its park timeout polls again without a wake. Release: see
        // `Writer::test_parked_at`.
        #[cfg(test)]
        self.shared.cursors[self.index]
            .parked_at
            .store(self.next, Release);
        false
    }

    /// For heads that keep a block across awaits: Ready once a block is available at the
    /// cursor (`Ok`) or the stream has ended (`Err`). With `cx`, registers it before Pending.
    pub(crate) fn poll_item(&mut self, cx: Option<&mut Context<'_>>) -> Poll<Result<(), End>> {
        if self.registered {
            self.unregister();
        }
        let shared = &*self.shared;
        let avail = shared.published.load(Acquire);
        let state = shared.state.load(Acquire);
        if state == ABORTED || avail == self.next {
            if let Some(end) = self.ended(state) {
                return Poll::Ready(Err(end));
            }
        }
        if avail != self.next {
            return Poll::Ready(Ok(()));
        }
        self.store_cursor();
        let Some(cx) = cx else {
            self.idle_check_producer();
            return Poll::Pending;
        };
        if !self.recheck_after_register(cx) {
            return Poll::Pending;
        }
        // Something arrived or the stream ended while registering.
        let avail = self.shared.published.load(Acquire);
        match self.ended(self.shared.state.load(Acquire)) {
            Some(end) if avail == self.next || matches!(end, End::Abort(_)) => {
                Poll::Ready(Err(end))
            }
            _ => Poll::Ready(Ok(())),
        }
    }

    /// The block at the cursor, after [`poll_item`](Self::poll_item) returned `Ready(Ok)`.
    /// Borrowed in place (the borrow keeps the cursor, and so the producer, off this slot), or
    /// taken by value when this is the only live subscriber. Call [`advance`](Self::advance)
    /// once done with it.
    pub(crate) fn item(&mut self) -> Input<'_, T> {
        let shared = &*self.shared;
        let avail = shared.published.load(Acquire);
        assert!(
            avail > self.next,
            "flow queue: item() without an available block"
        );
        let owned = shared.owned_delivery && shared.live.load(Acquire) == 1;
        self.set_owning(owned);
        let shared = &*self.shared;
        let slot = &shared.slots[self.next & shared.mask];
        if owned {
            // SAFETY: as in `try_batch` (owned branch). The returned value is owned, so the slot
            // is not borrowed afterwards; `advance` must still be called to move the cursor.
            let block = unsafe { slot.with_mut(|s| s.take()) };
            // A block taken earlier and not yet advanced past (the caller dropped the input)
            // would leave None here; treat it as a protocol error.
            Input::owned(block.expect("flow queue: item() called twice without advance()"))
        } else {
            // SAFETY: `next < published` (Acquire), and the cursor stays at or below `next`
            // while the returned borrow of `self` lives (only `&mut self` methods move it), so
            // the producer neither overwrites nor empties this slot meanwhile.
            let block = unsafe { slot.get() };
            Input::borrowed(block.as_ref().expect("flow queue: item() on an empty slot"))
        }
    }

    /// Moves past the block returned by [`item`](Self::item).
    pub(crate) fn advance(&mut self) {
        self.next += 1;
        if self.next & self.shared.release_mask == 0 {
            self.store_cursor();
        }
    }

    /// True once the producer has aborted the stream. A peek: reads nothing, registers
    /// nothing (for a consumer that is not reading, like a device stage with a full window).
    pub(crate) fn is_aborted(&self) -> bool {
        self.shared.state.load(Acquire) == ABORTED
    }

    /// Leaves the queue, recording why (combined into the producer's cancel reason).
    pub(crate) fn leave(self, reason: Reason) {
        self.shared.left.with(|l| l.push(reason));
        drop(self);
    }
}

/// See [`Reader::eager_credit`].
pub(crate) struct EagerCredit(Box<dyn CountEager>);
trait CountEager: Send + Sync {
    fn release(&self);
}
impl<T: Send + Sync> CountEager for Arc<Shared<T>> {
    fn release(&self) {
        self.eager.fetch_sub(1, SeqCst);
    }
}
impl Drop for EagerCredit {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        if self.registered {
            self.unregister();
        }
        let shared = &*self.shared;
        if self.is_eager() {
            shared.eager.fetch_sub(1, AcqRel);
        }
        // Done reading: stop holding the producer back (also runs if a stage panics).
        shared.cursors[self.index].next.store(GONE, Release);
        let last = shared.live.fetch_sub(1, SeqCst) == 1;
        // A departure may free room or cancel the stream: wake a waiting producer either way.
        fence(SeqCst);
        if !last {
            shared.wake_producer();
            return;
        }
        // The last subscriber left. A package left for it (`Writer::seal_handoff`) that it did
        // not take can never be taken now: drop it (exactly once, through the mutex). Pairs
        // with the producer's seal and load of `live`.
        if shared.state.load(SeqCst) != OPEN {
            drop(shared.handoff.with(Option::take));
        }
        // Wake the producer if it waits for room, or if it waits for a buffer pool (it
        // registered with `Writer::register_producer` and must learn of the cancel). Not
        // otherwise: a stale waker would get a spurious wake.
        let p = &shared.producer;
        let waiting = p.waiting.swap(false, AcqRel);
        if p.registered.swap(false, AcqRel) | waiting {
            p.waker.wake();
        }
    }
}

// ===================================================================================== tests

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize as StdAtomicUsize;
    use std::task::Wake;
    use std::thread;
    use std::time::Duration;

    struct ThreadWaker(thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.unpark()
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.unpark()
        }
    }
    fn thread_waker() -> Waker {
        std::sync::Arc::new(ThreadWaker(thread::current())).into()
    }

    /// Reads everything through the parking path (poll_batch + park, no timeout).
    fn drain_parking(mut r: Reader<u64>) -> Vec<u64> {
        let waker = thread_waker();
        let mut cx = Context::from_waker(&waker);
        let mut seen = Vec::new();
        loop {
            match r.poll_batch(&mut cx, 64, |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {
                Poll::Ready(Batch::Items(_)) => {}
                Poll::Ready(Batch::Ended(_)) => return seen,
                Poll::Ready(Batch::Empty) => unreachable!(),
                Poll::Pending => thread::park(),
            }
        }
    }

    /// Pushes through the waiting path (poll_ready + park, no timeout).
    fn push_parking(w: &mut Writer<u64>, x: u64) -> Result<(), FlowError> {
        let waker = thread_waker();
        let mut cx = Context::from_waker(&waker);
        let mut block = SharedBlock::new(x);
        loop {
            match w.try_push(block) {
                Ok(()) => return Ok(()),
                Err(PushError::Closed(_, e)) => return Err(e),
                Err(PushError::Full(b)) => block = b,
            }
            match w.poll_ready(Some(&mut cx)) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Pending => thread::park(),
            }
        }
    }

    #[test]
    fn every_subscriber_sees_every_item_in_order_with_parking_on_both_sides() {
        // Miri: interpreted pushes are ~10^4x slower; 1000 items still wrap every ring 15+ times.
        const N: u64 = if cfg!(miri) { 1_000 } else { 20_000 };
        for (depth, wake_batch) in [(2, 1), (16, 4), (64, 64)] {
            let cfg = Queue::blocks(depth).wake_batch(wake_batch);
            let (mut w, readers) = queue::<u64>(&cfg, 3);
            let handles: Vec<_> = readers
                .into_iter()
                .map(|r| thread::spawn(move || drain_parking(r)))
                .collect();
            for i in 0..N {
                push_parking(&mut w, i).unwrap();
                if i % 7 == 0 {
                    w.publish();
                }
            }
            w.seal(End::Close);
            for h in handles {
                assert_eq!(h.join().unwrap(), (0..N).collect::<Vec<_>>());
            }
            assert!(w.stats().snapshot().peak_blocks <= depth);
        }
    }

    #[test]
    fn single_subscriber_gets_blocks_by_value() {
        let (mut w, mut readers) = queue::<Vec<u8>>(&Queue::blocks(4), 1);
        let block = vec![7u8; 4096];
        let ptr = block.as_ptr();
        w.try_push(SharedBlock::new(block)).ok().unwrap();
        w.publish();
        let mut r = readers.pop().unwrap();
        let mut got = None;
        r.try_batch(1, |input| {
            let buf = input.into_writable(); // no copy: we hold the only handle
            got = Some(buf.as_ptr());
            ControlFlow::Continue(())
        });
        assert_eq!(got, Some(ptr));
    }

    #[test]
    fn two_subscribers_read_in_place_until_one_leaves() {
        let (mut w, mut readers) = queue::<Vec<u8>>(&Queue::blocks(8), 2);
        let mut b = readers.pop().unwrap();
        let mut a = readers.pop().unwrap();
        for i in 0..4u8 {
            w.try_push(SharedBlock::new(vec![i; 8])).ok().unwrap();
        }
        w.publish();
        let mut a_owned = Vec::new();
        a.try_batch(2, |input| {
            a_owned.push(input.into_shared().try_into_writable().is_ok());
            ControlFlow::Continue(())
        });
        assert_eq!(a_owned, vec![false, false], "shared while b is subscribed");
        drop(b.try_batch(4, |_| ControlFlow::Continue(())));
        drop(b);
        let mut owned_after = Vec::new();
        a.try_batch(2, |input| {
            owned_after.push(input.into_shared().try_into_writable().is_ok());
            ControlFlow::Continue(())
        });
        assert_eq!(
            owned_after,
            vec![true, true],
            "sole subscriber takes blocks"
        );
    }

    #[test]
    fn byte_mark_bounds_bytes_in_flight_with_mixed_sizes() {
        // 64 KiB mark, floor of 2 blocks; mix 4 KiB and 32 KiB blocks.
        let cfg = Queue::bytes(64 << 10).slots(2, 1024);
        let (mut w, mut readers) = queue::<Vec<u8>>(&cfg, 1);
        let mut r = readers.pop().unwrap();
        let sizes = [4096usize, 32768, 4096, 32768, 4096, 4096, 32768];
        let mut pushed = 0;
        for &s in sizes.iter().cycle().take(200) {
            if w.try_push(SharedBlock::new(vec![0u8; s])).is_err() {
                break;
            }
            pushed += 1;
        }
        assert!((2..200).contains(&pushed));
        let st = w.stats().snapshot();
        assert!(w.desired_size() <= 0);
        // At most the mark plus one block beyond it.
        let in_flight: usize = sizes.iter().cycle().take(pushed).sum();
        assert!(in_flight < (64 << 10) + 32768, "in flight {in_flight}");
        w.seal(End::Close);
        assert!(st.peak_bytes <= (64 << 10) + 32768);
        let mut n = 0;
        while let Batch::Items(k) = r.try_batch(64, |_| ControlFlow::Continue(())) {
            n += k;
        }
        assert_eq!(n, pushed);
    }

    #[test]
    fn oversized_block_enters_an_empty_queue() {
        let (mut w, mut readers) = queue::<Vec<u8>>(&Queue::bytes(1000).slots(1, 8), 1);
        assert!(w.try_push(SharedBlock::new(vec![0; 5000])).is_ok());
        assert!(matches!(
            w.try_push(SharedBlock::new(vec![0; 1])),
            Err(PushError::Full(_))
        ));
        w.publish();
        let mut r = readers.pop().unwrap();
        assert!(matches!(
            r.try_batch(8, |_| ControlFlow::Continue(())),
            Batch::Items(1)
        ));
        assert!(w.try_push(SharedBlock::new(vec![0; 1])).is_ok());
    }

    #[test]
    fn desired_size_counts_blocks_or_bytes() {
        let (mut w, _r) = queue::<Vec<u8>>(&Queue::blocks(4), 1);
        assert_eq!(w.desired_size(), 4);
        w.try_push(SharedBlock::new(vec![0; 10])).ok().unwrap();
        assert_eq!(w.desired_size(), 3);
        let (mut w, _r) = queue::<Vec<u8>>(&Queue::bytes(100).slots(1, 8), 1);
        w.try_push(SharedBlock::new(vec![0; 30])).ok().unwrap();
        assert_eq!(w.desired_size(), 70);
        w.try_push(SharedBlock::new(vec![0; 80])).ok().unwrap();
        assert!(w.desired_size() <= 0);
    }

    #[test]
    fn close_drains_and_abort_stops_at_once() {
        let (mut w, mut readers) = queue::<u64>(&Queue::blocks(8), 2);
        for i in 0..5 {
            w.try_push(SharedBlock::new(i)).ok().unwrap();
        }
        w.seal(End::Close);
        let mut r = readers.pop().unwrap();
        let mut n = 0;
        loop {
            match r.try_batch(2, |_| ControlFlow::Continue(())) {
                Batch::Items(k) => n += k,
                Batch::Ended(End::Close) => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(n, 5);

        let (mut w, mut readers) = queue::<u64>(&Queue::blocks(8), 1);
        for i in 0..5 {
            w.try_push(SharedBlock::new(i)).ok().unwrap();
        }
        w.seal(End::Abort(Reason::msg("stop")));
        let mut r = readers.pop().unwrap();
        match r.try_batch(8, |_| ControlFlow::Continue(())) {
            Batch::Ended(End::Abort(reason)) => assert_eq!(reason.to_string(), "stop"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn producer_is_cancelled_once_every_subscriber_left_with_their_reasons() {
        let (mut w, mut readers) = queue::<u64>(&Queue::blocks(4), 2);
        readers.pop().unwrap().leave(Reason::msg("a done"));
        w.try_push(SharedBlock::new(1)).ok().unwrap();
        readers.pop().unwrap().leave(Reason::msg("b done"));
        // Full or not, the next refresh notices; at most a ring's worth is accepted first.
        let mut err = None;
        for i in 0..16 {
            if let Err(PushError::Closed(_, e)) = w.try_push(SharedBlock::new(i)) {
                err = Some(e);
                break;
            }
        }
        match err {
            Some(FlowError::Cancelled(r)) => assert_eq!(r.to_string(), "a done; b done"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn subscribe_joins_at_the_producer_position_and_reuses_gone_slots() {
        let (mut w, mut readers) = queue::<u64>(&Queue::blocks(4).spare(1), 1);
        let mut first = readers.pop().unwrap();
        for i in 0..3 {
            w.try_push(SharedBlock::new(i)).ok().unwrap();
        }
        let mut tap = w.subscribe().expect("spare slot");
        assert_eq!(tap.position(), 3);
        assert!(w.subscribe().is_none(), "no slot left");
        for i in 3..6 {
            push_parking_bg(&mut w, &mut first, i);
        }
        w.publish();
        let mut seen = Vec::new();
        tap.try_batch(16, |x| {
            seen.push(*x);
            ControlFlow::Continue(())
        });
        assert_eq!(seen, vec![3, 4, 5]);
        assert_eq!(tap.position(), 6);
        drop(tap);
        let again = w.subscribe().expect("departed slot is reusable");
        assert_eq!(again.position(), 6);
    }

    /// Pushes `x`, letting `r` read whenever the queue is full (single-threaded).
    fn push_parking_bg(w: &mut Writer<u64>, r: &mut Reader<u64>, x: u64) {
        let mut b = SharedBlock::new(x);
        loop {
            match w.try_push(b) {
                Ok(()) => return,
                Err(PushError::Full(back)) => {
                    b = back;
                    w.publish();
                    r.try_batch(64, |_| ControlFlow::Continue(()));
                }
                Err(PushError::Closed(..)) => panic!("closed"),
            }
        }
    }

    #[test]
    fn waiting_producer_is_woken_by_consumers_not_by_timeouts() {
        // The producer parks without a timeout: if consumers did not wake it, this would hang.
        let cfg = Queue::blocks(8).low_water(0.5);
        let (mut w, readers) = queue::<u64>(&cfg, 2);
        // Miri: an interpreted push costs ms of virtual time; 50 us would not make the
        // consumers slower than the producer there.
        let per_item = Duration::from_micros(if cfg!(miri) { 10_000 } else { 50 });
        let handles: Vec<_> = readers
            .into_iter()
            .map(|mut r| {
                thread::spawn(move || {
                    let mut n = 0u64;
                    loop {
                        match r.try_batch(3, |_| {
                            thread::sleep(per_item);
                            ControlFlow::Continue(())
                        }) {
                            Batch::Items(k) => n += k as u64,
                            Batch::Empty => thread::yield_now(),
                            Batch::Ended(_) => return n,
                        }
                    }
                })
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let producer = thread::spawn(move || {
            for i in 0..500 {
                push_parking(&mut w, i).unwrap();
            }
            w.seal(End::Close);
            tx.send(w.stats().snapshot()).unwrap();
        });
        let stats = rx
            // Miri: interpreted code is orders of magnitude slower than native.
            .recv_timeout(Duration::from_secs(if cfg!(miri) { 2000 } else { 20 }))
            .expect("producer hung: a consumer failed to wake it");
        producer.join().unwrap();
        for h in handles {
            assert_eq!(h.join().unwrap(), 500);
        }
        assert!(stats.producer_waits > 0);
        // Hysteresis: far fewer waits than blocks.
        assert!(stats.producer_waits < 250, "{stats:?}");
    }

    #[test]
    fn async_item_api_keeps_the_block_until_advance() {
        let (mut w, mut readers) = queue::<u64>(&Queue::blocks(2), 2);
        let mut r = readers.pop().unwrap();
        let _other = readers.pop().unwrap();
        w.try_push(SharedBlock::new(10)).ok().unwrap();
        w.try_push(SharedBlock::new(11)).ok().unwrap();
        w.publish();
        assert!(matches!(r.poll_item(None), Poll::Ready(Ok(()))));
        assert_eq!(*r.item(), 10);
        r.advance();
        assert_eq!(*r.item(), 11);
        r.advance();
        assert!(r.poll_item(None).is_pending());
        w.seal(End::Close);
        assert!(matches!(r.poll_item(None), Poll::Ready(Err(End::Close))));
    }

    #[test]
    fn items_are_dropped_exactly_once() {
        let item = std::sync::Arc::new(());
        for subs in [1, 3] {
            {
                let (mut w, readers) = queue::<std::sync::Arc<()>>(&Queue::blocks(4), subs);
                let handles: Vec<_> = readers
                    .into_iter()
                    .map(|mut r| {
                        thread::spawn(move || loop {
                            match r.try_batch(8, |_| ControlFlow::Continue(())) {
                                Batch::Ended(_) => return,
                                _ => thread::yield_now(),
                            }
                        })
                    })
                    .collect();
                for _ in 0..200 {
                    let mut b = SharedBlock::new(std::sync::Arc::clone(&item));
                    loop {
                        match w.try_push(b) {
                            Ok(()) => break,
                            Err(PushError::Full(back)) => {
                                b = back;
                                w.publish();
                                thread::yield_now();
                            }
                            Err(PushError::Closed(..)) => panic!(),
                        }
                    }
                }
                w.seal(End::Close);
                for h in handles {
                    h.join().unwrap();
                }
            }
            assert_eq!(
                std::sync::Arc::strong_count(&item),
                1,
                "leaked or double-dropped"
            );
        }
    }

    /// The producer's first scan names subscriber `a` as its blocker; `a` then reads everything
    /// and goes idle before the waiting flag is set; the recheck finds `b` slowest; `b` reads
    /// everything and goes idle having read the old name. Before the fix, the producer then named
    /// `b` and waited, and nobody woke it (both subscribers idle past the target). Now it
    /// rechecks after naming `b`, sees it past the target, and does not wait.
    #[test]
    fn producer_wait_survives_the_blocker_changing_between_scans() {
        use std::cell::RefCell;
        use std::rc::Rc;
        let cfg = Queue::blocks(2)
            .spare(0)
            .owned_delivery(false)
            .low_water(1.0);
        let (mut w, mut readers) = queue::<u64>(&cfg, 2);
        let b = Rc::new(RefCell::new(readers.pop().unwrap()));
        let a = Rc::new(RefCell::new(readers.pop().unwrap()));
        w.try_push(SharedBlock::new(0)).ok().unwrap();
        w.try_push(SharedBlock::new(1)).ok().unwrap();
        w.publish();
        // Reads everything available, then takes the idle path (fence, check the flag).
        fn catch_up(r: &RefCell<Reader<u64>>) {
            let mut r = r.borrow_mut();
            while let Batch::Items(_) = r.try_batch(64, |_| ControlFlow::Continue(())) {}
        }
        let woken = std::sync::Arc::new(StdAtomicUsize::new(0));
        struct Count(std::sync::Arc<StdAtomicUsize>);
        impl Wake for Count {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        let waker: Waker = std::sync::Arc::new(Count(woken.clone())).into();
        let mut cx = Context::from_waker(&waker);
        let (ha, hb) = (Rc::clone(&a), Rc::clone(&b));
        let mut step = 0;
        hooks::HOOK.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |point| {
                match (step, point) {
                    (0, hooks::Point::BeforeFlag) => catch_up(&ha),
                    (1, hooks::Point::Rescanned) => catch_up(&hb),
                    _ => {}
                }
                step += 1;
            }))
        });
        let ready = w.poll_ready(Some(&mut cx));
        hooks::HOOK.with(|h| *h.borrow_mut() = None);
        assert_eq!(a.borrow().position(), 2);
        assert_eq!(b.borrow().position(), 2);
        // Both subscribers are idle past the target. Waiting now is only correct if someone
        // already woke us.
        assert!(
            ready.is_ready() || woken.load(Relaxed) > 0,
            "producer waits but every subscriber is idle past its target: lost wakeup"
        );
        assert!(w.try_push(SharedBlock::new(2)).is_ok());
    }

    /// `eager` counts each live reader with a wake batch of 1 or no park timeout exactly once,
    /// through every switch and its drop (a stale count would leave publishes fenced for
    /// nothing, or worse, unfenced while an eager reader parks).
    #[test]
    fn eager_count_follows_wake_batch_and_no_timeout() {
        let (w, mut readers) = queue::<u64>(&Queue::blocks(64).wake_batch(8), 2);
        let eager = |w: &Writer<u64>| w.shared.eager.load(Relaxed);
        let mut b = readers.pop().unwrap();
        let mut a = readers.pop().unwrap();
        assert_eq!(eager(&w), 0);
        a.set_wake_batch(1);
        assert_eq!(eager(&w), 1);
        a.set_no_timeout(true);
        assert_eq!(eager(&w), 1, "already eager");
        a.set_wake_batch(4);
        assert_eq!(
            eager(&w),
            1,
            "no timeout keeps it eager with a larger batch"
        );
        a.set_no_timeout(false);
        assert_eq!(eager(&w), 0);
        b.set_wait(4, true);
        assert_eq!(eager(&w), 1);
        a.set_wake_batch(1);
        assert_eq!(eager(&w), 2);
        drop(a);
        assert_eq!(eager(&w), 1);
        b.leave(Reason::msg("done"));
        assert_eq!(eager(&w), 0);
        let (w, readers) = queue::<u64>(&Queue::blocks(2), 3);
        assert_eq!(
            eager(&w),
            3,
            "a queue whose batch is capped at 1 starts eager"
        );
        drop(readers);
        assert_eq!(eager(&w), 0);
    }

    #[test]
    fn wake_batch_wakes_after_a_batch_and_flush_wakes_early() {
        let cfg = Queue::blocks(64).wake_batch(8);
        let (mut w, mut readers) = queue::<u64>(&cfg, 1);
        let mut r = readers.pop().unwrap();
        let woken = std::sync::Arc::new(StdAtomicUsize::new(0));
        struct Count(std::sync::Arc<StdAtomicUsize>);
        impl Wake for Count {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        let waker: Waker = std::sync::Arc::new(Count(woken.clone())).into();
        let mut cx = Context::from_waker(&waker);
        assert!(r
            .poll_batch(&mut cx, 64, |_| ControlFlow::Continue(()))
            .is_pending());
        for i in 0..7 {
            w.try_push(SharedBlock::new(i)).ok().unwrap();
            w.publish();
        }
        assert_eq!(woken.load(Relaxed), 0, "below the batch");
        w.flush();
        assert_eq!(woken.load(Relaxed), 1, "flush wakes a partial batch");
        r.try_batch(64, |_| ControlFlow::Continue(()));
        assert!(r
            .poll_batch(&mut cx, 64, |_| ControlFlow::Continue(()))
            .is_pending());
        for i in 0..8 {
            w.try_push(SharedBlock::new(i)).ok().unwrap();
            w.publish();
        }
        assert_eq!(woken.load(Relaxed), 2, "a full batch wakes");
        assert_eq!(w.stats().snapshot().subscriber_wakes, 2);
    }
}

/// Exhaustive interleaving checks (within a preemption bound). Run with:
/// `RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom cargo test --release --features flow --lib flow::queue::loom`
#[cfg(all(test, loom))]
mod loom {
    use super::*;
    use ::loom::thread;
    use std::future::{poll_fn, Future};

    /// Polls `f` on the current loom thread, parking between polls; the waker unparks it. A
    /// lost wakeup leaves every thread parked, which loom reports as a deadlock.
    fn block_on<F: Future>(f: F) -> F::Output {
        struct Unpark(thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &std::sync::Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(std::sync::Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut f = std::pin::pin!(f);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
            thread::park();
        }
    }

    fn model(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut builder = ::loom::model::Builder::new();
        builder.preemption_bound = Some(preemptions);
        builder.max_branches = 100_000;
        builder.check(f);
    }

    /// Spins (yielding to loom) until the block fits, then pushes and publishes.
    fn push_spin<T: ByteLen>(w: &mut Writer<T>, x: T) {
        let mut b = SharedBlock::new(x);
        loop {
            match w.try_push(b) {
                Ok(()) => {
                    w.publish();
                    return;
                }
                Err(PushError::Full(back)) => {
                    b = back;
                    thread::yield_now();
                }
                Err(PushError::Closed(..)) => panic!("closed"),
            }
        }
    }

    /// Pushes through the waiting path: poll_ready with a loom-tracked waker, no spinning.
    /// loom reports a deadlock if a consumer never wakes the producer.
    fn push_wait(w: &mut Writer<usize>, x: usize) {
        let mut b = Some(SharedBlock::new(x));
        block_on(poll_fn(|cx| loop {
            match w.try_push(b.take().unwrap()) {
                Ok(()) => return Poll::Ready(()),
                Err(PushError::Full(back)) => b = Some(back),
                Err(PushError::Closed(..)) => panic!("closed"),
            }
            match w.poll_ready(Some(cx)) {
                Poll::Ready(Ok(())) => continue,
                Poll::Ready(Err(e)) => panic!("{e}"),
                Poll::Pending => return Poll::Pending,
            }
        }));
        w.publish();
    }

    fn read_spin(mut r: Reader<usize>) -> Vec<usize> {
        let mut seen = Vec::new();
        loop {
            match r.try_batch(8, |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {
                Batch::Items(_) => {}
                Batch::Empty => thread::yield_now(),
                Batch::Ended(_) => return seen,
            }
        }
    }

    /// Reads `n` items through the parking path, without waiting for the end, and hands the
    /// reader back (so the model decides when it leaves).
    fn read_park_n(mut r: Reader<usize>, n: usize) -> (Vec<usize>, Reader<usize>) {
        let mut seen = Vec::new();
        block_on(poll_fn(|cx| loop {
            if seen.len() == n {
                return Poll::Ready(());
            }
            match r.poll_batch(cx, n - seen.len(), |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {
                Poll::Ready(Batch::Items(_)) => {}
                Poll::Ready(other) => panic!("{other:?}"),
                Poll::Pending => return Poll::Pending,
            }
        }));
        (seen, r)
    }

    /// An item that counts its drops, to check that every item is dropped exactly once even
    /// when the producer skips the slots an owning subscriber emptied (`Cursor::owned_from`) and
    /// writes over them without reading them.
    struct Counted(usize, Arc<AtomicUsize>);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.1.fetch_add(1, Relaxed);
        }
    }
    impl ByteLen for Counted {
        fn byte_len(&self) -> usize {
            1
        }
    }

    /// Reads (spinning) until the end, recording each item's value; owned items are dropped
    /// here, borrowed ones stay in their slots for the producer to drop.
    fn read_spin_counted(mut r: Reader<Counted>) -> Vec<usize> {
        let mut seen = Vec::new();
        loop {
            match r.try_batch(8, |x| {
                seen.push(x.0);
                ControlFlow::Continue(())
            }) {
                Batch::Items(_) => {}
                Batch::Empty => thread::yield_now(),
                Batch::Ended(_) => return seen,
            }
        }
    }

    /// Reads whatever is available without waiting; true once the end was seen.
    fn drain_counted(r: &mut Reader<Counted>, seen: &mut Vec<usize>) -> bool {
        loop {
            match r.try_batch(8, |x| {
                seen.push(x.0);
                ControlFlow::Continue(())
            }) {
                Batch::Items(_) => {}
                Batch::Empty => return false,
                Batch::Ended(_) => return true,
            }
        }
    }

    /// Reads through the parking path: loom reports a deadlock on a lost wakeup.
    fn read_park(mut r: Reader<usize>) -> Vec<usize> {
        let mut seen = Vec::new();
        block_on(poll_fn(|cx| loop {
            match r.poll_batch(cx, 8, |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {
                Poll::Ready(Batch::Items(_)) => {}
                Poll::Ready(Batch::Ended(_)) => return Poll::Ready(()),
                Poll::Ready(Batch::Empty) => unreachable!(),
                Poll::Pending => return Poll::Pending,
            }
        }));
        seen
    }

    /// Capacity 2 with 3 items: the producer overwrites a slot the subscriber may still be
    /// reading, and loom fails the model if that read and write ever overlap.
    #[test]
    fn wraparound_overwrite_vs_read() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0).owned_delivery(false);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_spin(r));
            for i in 0..3 {
                push_spin(&mut w, i);
            }
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// The same with owned delivery: the subscriber writes (takes) the slot it reads.
    #[test]
    fn wraparound_owned_take_vs_overwrite() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_spin(r));
            for i in 0..3 {
                push_spin(&mut w, i);
            }
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// A subscriber parks (registers, rechecks, sleeps) while the producer publishes items one
    /// by one with a wake batch of 1, then closes. A lost wakeup leaves it asleep forever.
    #[test]
    fn subscriber_park_no_lost_wakeup() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(1);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_park(r));
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1]);
        });
    }

    /// With a wake batch larger than what is pushed, only the flush (before going idle) wakes
    /// the subscriber; without it the model deadlocks.
    #[test]
    fn subscriber_park_woken_by_flush() {
        model(3, || {
            let cfg = Queue::blocks(8).spare(0).wake_batch(4);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            let h = thread::spawn(move || {
                let mut got = 0;
                block_on(poll_fn(|cx| {
                    match r.poll_batch(cx, 8, |_| {
                        got += 1;
                        ControlFlow::Break(())
                    }) {
                        Poll::Ready(Batch::Items(_)) => Poll::Ready(()),
                        Poll::Ready(other) => panic!("{other:?}"),
                        Poll::Pending => Poll::Pending,
                    }
                }));
                (got, r)
            });
            push_spin(&mut w, 7);
            w.flush();
            let (got, r) = h.join().unwrap();
            assert_eq!(got, 1);
            drop(r);
        });
    }

    /// The producer waits for room (registers, rechecks, sleeps) while the subscriber frees
    /// slots; the subscriber must wake it. Capacity 2, low water 50%: the producer waits for
    /// the cursor to pass `wake_at`.
    #[test]
    fn producer_wait_no_lost_wakeup() {
        model(2, || {
            let cfg = Queue::blocks(2).spare(0).owned_delivery(false);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_spin(r));
            for i in 0..4 {
                push_wait(&mut w, i);
            }
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2, 3]);
        });
    }

    /// Both sides park: a subscriber that sleeps waiting for data, and a producer that sleeps
    /// waiting for room. Any lost wakeup in either direction deadlocks the model.
    #[test]
    fn both_sides_park() {
        model(2, || {
            let cfg = Queue::blocks(2).spare(0).wake_batch(1);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_park(r));
            for i in 0..3 {
                push_wait(&mut w, i);
            }
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// A departing subscriber must wake a producer waiting on it (here the producer waits for
    /// room that only the departure frees), and the producer then sees the cancellation.
    #[test]
    fn departure_wakes_waiting_producer() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            let h = thread::spawn(move || drop(r));
            let mut b = Some(SharedBlock::new(2));
            let cancelled = block_on(poll_fn(|cx| loop {
                match w.try_push(b.take().unwrap()) {
                    Ok(()) => return Poll::Ready(false),
                    Err(PushError::Full(back)) => b = Some(back),
                    Err(PushError::Closed(..)) => return Poll::Ready(true),
                }
                match w.poll_ready(Some(cx)) {
                    Poll::Ready(Ok(())) => continue,
                    Poll::Ready(Err(_)) => return Poll::Ready(true),
                    Poll::Pending => return Poll::Pending,
                }
            }));
            h.join().unwrap();
            assert!(cancelled);
        });
    }

    /// A producer that waits on something other than room (a buffer pool) registers its waker
    /// without arming a wait, then rechecks with a reclaim: the last subscriber's departure
    /// must wake it (or the recheck must see it), and the producer then sees the cancellation.
    /// A lost wakeup leaves the producer parked, which loom reports as a deadlock. (The
    /// producer runs on the spawned thread: a wake that arrives after it stopped waiting is
    /// allowed, and must not land on a thread blocked in `join`.)
    #[test]
    fn departure_wakes_registered_producer() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            push_spin(&mut w, 0);
            let h = thread::spawn(move || {
                block_on(poll_fn(|cx| {
                    w.register_producer(cx.waker());
                    w.reclaim_passed();
                    if w.is_cancelled() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }))
            });
            drop(r);
            h.join().unwrap();
        });
    }

    /// `seal_handoff` races the last subscriber's departure: exactly one side ends up with the
    /// package (the producer gets it back, or the departing subscriber drops it), so it is
    /// dropped exactly once and never stranded in the queue.
    #[test]
    fn handoff_never_strands() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let drops = Arc::new(AtomicUsize::new(0));
            let h = thread::spawn(move || drop(r));
            let pkg: Box<dyn std::any::Any + Send> = Box::new(Counted(0, Arc::clone(&drops)));
            drop(w.seal_handoff(pkg));
            h.join().unwrap();
            assert_eq!(drops.load(Relaxed), 1, "dropped exactly once");
            assert!(
                w.shared.handoff.with(|h| h.is_none()),
                "stranded in the queue"
            );
        });
    }

    /// The subscriber reads the end but does not take the package (it was not waiting for
    /// one), then leaves, racing `seal_handoff`'s check of `live`: the package is still dropped
    /// exactly once (by the producer, which gets it back, or by the departing subscriber) and
    /// never stranded. The M2 regression model for `Reader::drop`'s drop of an untaken package:
    /// without it, the interleaving where the producer sees the subscriber still live strands
    /// the package (it is never dropped).
    #[test]
    fn handoff_left_untaken_by_the_subscriber() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            let drops = Arc::new(AtomicUsize::new(0));
            let h = thread::spawn(move || {
                let mut seen = Vec::new();
                while !drain_usize(&mut r, &mut seen) {
                    thread::yield_now();
                }
                drop(r);
                seen
            });
            push_spin(&mut w, 7);
            let pkg: Box<dyn std::any::Any + Send> = Box::new(Counted(0, Arc::clone(&drops)));
            drop(w.seal_handoff(pkg));
            assert_eq!(h.join().unwrap(), vec![7]);
            assert_eq!(drops.load(Relaxed), 1, "dropped exactly once");
            assert!(
                w.shared.handoff.with(|h| h.is_none()),
                "stranded in the queue"
            );
        });
    }

    /// The same race when the subscriber reads the end and takes the package first: the
    /// producer never also gets it back. A sanity model for the take-back in `seal_handoff`
    /// (it must not steal a taken package), not a regression model for M2: the code before M2
    /// passes it too, because it never gave anything back (see
    /// `handoff_left_untaken_by_the_subscriber` and `handoff_never_strands`).
    #[test]
    fn handoff_taken_by_the_subscriber() {
        model(3, || {
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            let drops = Arc::new(AtomicUsize::new(0));
            let h = thread::spawn(move || {
                let mut seen = Vec::new();
                while !drain_usize(&mut r, &mut seen) {
                    thread::yield_now();
                }
                r.take_handoff().is_some()
            });
            push_spin(&mut w, 7);
            let pkg: Box<dyn std::any::Any + Send> = Box::new(Counted(0, Arc::clone(&drops)));
            let back = w.seal_handoff(pkg).is_some();
            let taken = h.join().unwrap();
            assert!(taken && !back, "taken {taken}, back {back}");
            assert_eq!(drops.load(Relaxed), 1);
        });
    }

    /// Reads whatever is available without waiting; true once the end was seen.
    fn drain_usize(r: &mut Reader<usize>, seen: &mut Vec<usize>) -> bool {
        loop {
            match r.try_batch(8, |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {
                Batch::Items(_) => {}
                Batch::Empty => return false,
                Batch::Ended(_) => return true,
            }
        }
    }

    /// A producer-mediated subscribe from another thread (an "editor" holding the producer's
    /// lock, as phase B2 will) races the producer's overwrite checks. The joiner must see
    /// exactly the blocks from its start position, and loom checks every slot access for races
    /// (capacity 2 forces overwrites). The main thread is the producer and also keeps the first
    /// subscriber current, so only the joiner can make the producer wait; two threads and
    /// parking (no spinning) keep the model small.
    #[test]
    fn subscribe_races_overwrite_check() {
        fn drain(r: &mut Reader<usize>, seen: &mut Vec<usize>) -> bool {
            loop {
                match r.try_batch(8, |x| {
                    seen.push(*x);
                    ControlFlow::Continue(())
                }) {
                    Batch::Items(_) => {}
                    Batch::Empty => return false,
                    Batch::Ended(_) => return true,
                }
            }
        }
        model(2, || {
            let cfg = Queue::blocks(2)
                .spare(1)
                .owned_delivery(false)
                .wake_batch(1);
            let (w, mut readers) = queue::<usize>(&cfg, 1);
            let mut first = readers.pop().unwrap();
            let w = Arc::new(::loom::sync::Mutex::new(w));
            let editor = {
                let w = Arc::clone(&w);
                thread::spawn(move || {
                    let tap = w.lock().unwrap().subscribe();
                    match tap {
                        Some(tap) => {
                            let start = tap.position() as usize;
                            (start, read_park(tap))
                        }
                        // Subscribed after the end: nothing to see.
                        None => (3, Vec::new()),
                    }
                })
            };
            let mut seen = Vec::new();
            for i in 0..3 {
                drain(&mut first, &mut seen);
                let mut b = Some(SharedBlock::new(i));
                block_on(poll_fn(|cx| {
                    let mut g = w.lock().unwrap();
                    loop {
                        match g.try_push(b.take().unwrap()) {
                            Ok(()) => {
                                g.publish();
                                return Poll::Ready(());
                            }
                            Err(PushError::Full(back)) => b = Some(back),
                            Err(PushError::Closed(..)) => panic!("closed"),
                        }
                        match g.poll_ready(Some(cx)) {
                            Poll::Ready(Ok(())) => continue,
                            Poll::Ready(Err(e)) => panic!("{e}"),
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                }));
            }
            w.lock().unwrap().seal(End::Close);
            assert!(drain(&mut first, &mut seen));
            assert_eq!(seen, vec![0, 1, 2]);
            let (start, tapped) = editor.join().unwrap();
            assert_eq!(tapped, (start..3).collect::<Vec<_>>());
        });
    }

    /// The producer names subscriber `a` as its blocker; `a` then reads everything and goes idle
    /// before the waiting flag is set (run on the producer's thread through the test hook, so
    /// the model stays at two threads); `b`, on its own thread, reads everything and parks
    /// while the producer sets the flag, rescans, finds `b` slowest and names it. Whatever `b`
    /// read for the blocker name, the SeqCst store of the new name plus the rescan must pair
    /// with `b`'s fenced idle check: either the producer sees `b` past the target or `b` wakes
    /// it. Naming `b` without that recheck deadlocked here (both parked).
    #[test]
    fn producer_wait_blocker_changes_between_scans() {
        use std::cell::RefCell;
        use std::rc::Rc;
        fn catch_up(r: &RefCell<Reader<usize>>) -> Vec<usize> {
            let mut seen = Vec::new();
            let mut r = r.borrow_mut();
            while let Batch::Items(_) = r.try_batch(8, |x| {
                seen.push(*x);
                ControlFlow::Continue(())
            }) {}
            seen
        }
        model(3, || {
            let cfg = Queue::blocks(2)
                .spare(0)
                .owned_delivery(false)
                .wake_batch(1)
                .low_water(1.0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 2);
            let b = readers.pop().unwrap();
            let a = Rc::new(RefCell::new(readers.pop().unwrap()));
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            let hb = thread::spawn(move || read_park(b));
            let a_seen = Rc::new(RefCell::new(Vec::new()));
            let (ha, hseen) = (Rc::clone(&a), Rc::clone(&a_seen));
            let mut fired = false;
            hooks::HOOK.with(|h| {
                *h.borrow_mut() = Some(Box::new(move |point| {
                    if !fired && point == hooks::Point::BeforeFlag {
                        fired = true;
                        hseen.borrow_mut().extend(catch_up(&ha));
                    }
                }))
            });
            push_wait(&mut w, 2);
            hooks::HOOK.with(|h| *h.borrow_mut() = None);
            w.seal(End::Close);
            a_seen.borrow_mut().extend(catch_up(&a));
            assert_eq!(*a_seen.borrow(), vec![0, 1, 2]);
            assert_eq!(hb.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// Owned delivery while the other subscriber departs: the remaining subscriber may start
    /// taking blocks only after the departed one's last read (loom checks the slot accesses).
    #[test]
    fn owned_take_after_departure() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0);
            let (mut w, mut readers) = queue::<usize>(&cfg, 2);
            let stay = readers.pop().unwrap();
            let mut quit = readers.pop().unwrap();
            for i in 0..3 {
                push_spin(&mut w, i);
            }
            let q = thread::spawn(move || {
                quit.try_batch(1, |_| ControlFlow::Continue(()));
                drop(quit);
            });
            let s = thread::spawn(move || read_spin(stay));
            q.join().unwrap();
            w.seal(End::Close);
            assert_eq!(s.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// A lazy subscriber (wake batch above 1, no eager subscriber) parks while the producer
    /// publishes with plain Release stores, whose Relaxed sleeper check may miss it. The
    /// producer's flush is fenced, pairs with the park, and must wake it with everything
    /// published. (A full batch published unfenced may legitimately be missed until the next
    /// publish, flush, seal or park timeout, so only the flush is required here.)
    #[test]
    fn lazy_subscriber_woken_by_flush_after_unfenced_publishes() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(2);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_park_n(r, 2));
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            w.flush();
            let (seen, r) = h.join().unwrap();
            assert_eq!(seen, vec![0, 1]);
            drop(r);
        });
    }

    /// An eager subscriber (wake batch 1) beside a lazy one: every publish must take the fenced
    /// path, so the eager subscriber is woken for each item with no flush; the lazy one sees
    /// the seal. A publish that skipped the fence would deadlock the eager reader's join.
    #[test]
    fn eager_subscriber_beside_lazy_one_needs_no_flush() {
        model(2, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(4);
            let (mut w, mut readers) = queue::<usize>(&cfg, 2);
            let mut eager = readers.pop().unwrap();
            eager.set_wake_batch(1);
            let lazy = readers.pop().unwrap();
            let he = thread::spawn(move || read_park_n(eager, 2));
            let hl = thread::spawn(move || read_park(lazy));
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            let (seen, eager) = he.join().unwrap();
            assert_eq!(seen, vec![0, 1]);
            drop(eager);
            w.seal(End::Close);
            assert_eq!(hl.join().unwrap(), vec![0, 1]);
        });
    }

    /// A subscriber that parks without a timeout (a Tokio task with a wake batch above 1) must
    /// be woken by the publish that fills its batch, with no flush: wherever it parks (at 0 or
    /// after reading item 0), three pushes fill its batch of 2. Counted as lazy, an unfenced
    /// publish could miss it while it parks and it would sleep forever (loom: deadlock), which
    /// is why `set_no_timeout` keeps it eager.
    #[test]
    fn no_timeout_subscriber_is_woken_by_the_publish_that_fills_its_batch() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(2);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            r.set_no_timeout(true);
            assert_eq!(r.wake_batch, 2);
            let h = thread::spawn(move || read_park_n(r, 2));
            for i in 0..3 {
                push_spin(&mut w, i);
            }
            let (seen, r) = h.join().unwrap();
            assert_eq!(seen, vec![0, 1]);
            drop(r);
            drop(w);
        });
    }

    /// What the graph test
    /// `tokio_task_with_a_wake_batch_is_woken_by_the_push_that_fills_it` waits for before each
    /// burst is precondition enough: a no-timeout subscriber seen parked at 0 by
    /// `test_parked_at` is woken by exactly one batch of pushes (2), with no flush. Without
    /// that wait it may read item 0 first and park at 1, where its batch is not filled until
    /// item 2 (by design; the model above pushes a third item for that), and loom reports a
    /// deadlock; it does too if the wait only checks the flag and cursor, which are set before
    /// the recheck.
    #[test]
    fn no_timeout_subscriber_parked_at_p_is_woken_by_the_publish_of_p_plus_batch() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(2);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            r.set_no_timeout(true);
            let h = thread::spawn(move || read_park_n(r, 2));
            while !w.test_parked_at(0) {
                thread::yield_now();
            }
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            let (seen, r) = h.join().unwrap();
            assert_eq!(seen, vec![0, 1]);
            drop(r);
            drop(w);
        });
    }

    /// The stale-marker half of `Writer::test_parked_at`'s argument: the subscriber parks at
    /// 0, the batch 0..2 wakes it, and it parks again at 2. Meanwhile `test_parked_at(0)` must
    /// never pass on the old marker together with the new registration's flag (it can with
    /// the marker loaded before the flag), and `test_parked_at(2)` must be precondition
    /// enough for the second batch.
    #[test]
    fn test_parked_at_never_passes_an_earlier_parks_marker() {
        model(3, || {
            let cfg = Queue::blocks(4).spare(0).wake_batch(2);
            let (mut w, mut readers) = queue::<usize>(&cfg, 1);
            let mut r = readers.pop().unwrap();
            r.set_no_timeout(true);
            let h = thread::spawn(move || read_park_n(r, 4));
            while !w.test_parked_at(0) {
                thread::yield_now();
            }
            push_spin(&mut w, 0);
            push_spin(&mut w, 1);
            loop {
                assert!(!w.test_parked_at(0), "an earlier park's marker passed");
                if w.test_parked_at(2) {
                    break;
                }
                thread::yield_now();
            }
            push_spin(&mut w, 2);
            push_spin(&mut w, 3);
            let (seen, r) = h.join().unwrap();
            assert_eq!(seen, vec![0, 1, 2, 3]);
            drop(r);
            drop(w);
        });
    }

    /// The only subscriber takes every item (owned delivery) while the producer, at capacity 2,
    /// reclaims (skipping the taken run) and writes over the emptied slots without reading
    /// them. loom checks those writes against the takes; the count checks no item is leaked
    /// (written over while still in its slot) or dropped twice.
    #[test]
    fn owned_run_reclaim_drops_each_item_once() {
        model(3, || {
            let drops = Arc::new(AtomicUsize::new(0));
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<Counted>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_spin_counted(r));
            for i in 0..4 {
                push_spin(&mut w, Counted(i, Arc::clone(&drops)));
            }
            w.seal(End::Close);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2, 3]);
            drop(w);
            assert_eq!(drops.load(Relaxed), 4);
        });
    }

    /// A tap joins (producer-mediated) while the first subscriber is in an owned run: from then
    /// on both read in place and the producer must drop the items itself again. The first
    /// subscriber's run ends at the join (it sees `live == 2` for every later item); items it
    /// took before stay skipped. Every item is dropped exactly once.
    #[test]
    fn tap_joins_during_owned_run() {
        model(2, || {
            let drops = Arc::new(AtomicUsize::new(0));
            let cfg = Queue::blocks(2).spare(1);
            let (mut w, mut readers) = queue::<Counted>(&cfg, 1);
            let r = readers.pop().unwrap();
            let h = thread::spawn(move || read_spin_counted(r));
            for i in 0..3 {
                push_spin(&mut w, Counted(i, Arc::clone(&drops)));
            }
            let mut tap = w.subscribe().expect("a spare cursor slot");
            assert_eq!(tap.position(), 3);
            let mut tapped = Vec::new();
            for i in 3..5 {
                drain_counted(&mut tap, &mut tapped);
                push_spin(&mut w, Counted(i, Arc::clone(&drops)));
            }
            w.seal(End::Close);
            while !drain_counted(&mut tap, &mut tapped) {
                thread::yield_now();
            }
            assert_eq!(tapped, vec![3, 4]);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2, 3, 4]);
            drop(tap);
            drop(w);
            assert_eq!(drops.load(Relaxed), 5);
        });
    }

    /// The other subscriber departs (on the producer's thread, keeping the model at two
    /// threads) while the remaining one reads: it starts an owned run only once it sees the
    /// departure, concurrently with the producer's reclaims and overwrites at capacity 2, which
    /// must skip exactly the items that run took. Every item is dropped exactly once.
    #[test]
    fn departure_starts_owned_run_drops_each_item_once() {
        model(3, || {
            let drops = Arc::new(AtomicUsize::new(0));
            let cfg = Queue::blocks(2).spare(0);
            let (mut w, mut readers) = queue::<Counted>(&cfg, 2);
            let stay = readers.pop().unwrap();
            let mut quit = readers.pop().unwrap();
            push_spin(&mut w, Counted(0, Arc::clone(&drops)));
            push_spin(&mut w, Counted(1, Arc::clone(&drops)));
            let s = thread::spawn(move || read_spin_counted(stay));
            quit.try_batch(1, |_| ControlFlow::Continue(()));
            drop(quit);
            for i in 2..4 {
                push_spin(&mut w, Counted(i, Arc::clone(&drops)));
            }
            w.seal(End::Close);
            assert_eq!(s.join().unwrap(), vec![0, 1, 2, 3]);
            drop(w);
            assert_eq!(drops.load(Relaxed), 4);
        });
    }

    // ---- the segment lock's revocable bias (`segment::Bias`), with the real protocol code: a
    // SeqCst fence stands in for membarrier on both sides.

    use crate::flow::segment::{Bias, Own, RawLock};

    /// The segment mutex in the model: a spin lock whose protected data is a loom cell, so two
    /// parties touching the segment at once fail the model.
    struct SpinLock {
        locked: AtomicBool,
        data: SlotCell<u64>,
    }

    impl SpinLock {
        fn new() -> Self {
            Self {
                locked: AtomicBool::new(false),
                data: SlotCell::new(0),
            }
        }

        /// Adds `n` to the protected value and returns it.
        ///
        /// # Safety
        /// The caller owns the lock (or, for an inlet, the segment through the bias).
        unsafe fn add(&self, n: u64) -> u64 {
            // SAFETY: per this function's contract, nobody else accesses the cell.
            unsafe {
                self.data.with_mut(|d| {
                    *d += n;
                    *d
                })
            }
        }
    }

    // SAFETY: CAS with Acquire / store with Release give mutual exclusion; no owner thread.
    unsafe impl RawLock for SpinLock {
        fn lock(&self) {
            while !self.try_lock() {
                thread::yield_now();
            }
        }
        fn try_lock(&self) -> bool {
            self.locked
                .compare_exchange(false, true, Acquire, Relaxed)
                .is_ok()
        }
        unsafe fn unlock_fair(&self) {
            self.locked.store(false, Release);
        }
    }

    /// The inlet's ownership loop (`Inlet::own_blocking` without wakers): after it finds an
    /// editor it waits on the flags alone, with its window closed, until the editor is done.
    fn inlet_own(b: &Bias, l: &SpinLock) {
        loop {
            match b.try_own(false, l) {
                Own::Owned => return,
                Own::Busy => {
                    while b.busy() {
                        thread::yield_now();
                    }
                }
                Own::Stopped => panic!("stopped"),
            }
        }
    }

    /// An inlet pushes twice (each push writes the segment inside its window) and then stays
    /// idle while holding the bias, which used to deadlock an editor. The editor must get the
    /// segment anyway, never during a push, and each must see the other's writes.
    #[test]
    fn bias_editor_takes_the_segment_from_an_idle_inlet() {
        model(2, || {
            let b = Arc::new(Bias::new());
            let l = Arc::new(SpinLock::new());
            let (bi, li) = (Arc::clone(&b), Arc::clone(&l));
            let inlet = thread::spawn(move || {
                for _ in 0..2 {
                    inlet_own(&bi, &li);
                    // SAFETY: owned: window open, lock held, no editor.
                    unsafe { li.add(1) };
                    bi.exit();
                }
            });
            b.editor_acquire(&*l);
            // SAFETY: the editor owns the lock.
            let seen = unsafe { l.add(100) };
            assert!((100..=102).contains(&seen), "{seen}");
            // SAFETY: acquired above.
            unsafe { b.editor_release(&*l) };
            inlet.join().unwrap();
            // The inlet may still hold the bias: take the segment once more to read it.
            b.editor_acquire(&*l);
            // SAFETY: as above.
            assert_eq!(unsafe { l.add(0) }, 102);
            // SAFETY: acquired above.
            unsafe { b.editor_release(&*l) };
        });
    }

    /// The inlet lets go of the bias (a flush) while an editor takes it over: exactly one of
    /// them unlocks (a double unlock would let two parties in at once), and the inlet's next
    /// push takes the lock back after the editor.
    #[test]
    fn bias_let_go_races_takeover() {
        model(3, || {
            let b = Arc::new(Bias::new());
            let l = Arc::new(SpinLock::new());
            inlet_own(&b, &l);
            b.exit();
            let (be, le) = (Arc::clone(&b), Arc::clone(&l));
            let editor = thread::spawn(move || {
                be.editor_acquire(&*le);
                // SAFETY: the editor owns the lock.
                unsafe { le.add(1) };
                // SAFETY: acquired above.
                unsafe { be.editor_release(&*le) };
            });
            b.let_go(&*l);
            inlet_own(&b, &l);
            // SAFETY: owned.
            unsafe { l.add(10) };
            b.exit();
            editor.join().unwrap();
            b.editor_acquire(&*l);
            // SAFETY: the editor owns the lock.
            assert_eq!(unsafe { l.add(0) }, 11);
            // SAFETY: acquired above.
            unsafe { b.editor_release(&*l) };
        });
    }
}
