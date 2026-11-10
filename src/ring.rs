//! Single-producer, multi-subscriber broadcast ring (Disruptor-style).
//!
//! Every subscriber sees every item, in order. Items are written once and read in place by all
//! subscribers, so fan-out costs one write per item regardless of the number of subscribers, and
//! readers borrow items without touching any reference count.
//!
//! # Safety argument
//!
//! Sequence numbers increase forever; item `s` lives in slot `s & mask`.
//!
//! - `published` is the number of items written. The producer writes slot `s`, then stores
//!   `published = s + 1` (Release or SeqCst). A subscriber reads slot `s` only after loading
//!   `published > s` (Acquire), so the write happens-before the read.
//! - Each subscriber's cursor is the number of items it has finished with. It stores
//!   `cursor = s + 1` (Release) only after it is done with the `&T` for item `s` and every item
//!   before it. It may lag behind: it is stored every `RELEASE_EVERY` items and before waiting,
//!   which only delays the producer, never lets it overwrite a slot early.
//! - The producer overwrites slot `s & mask` (item `s - cap`) only after loading every active
//!   cursor (Acquire) and seeing all of them `> s - cap`, so every read of the old item
//!   happens-before the overwrite.
//! - A subscriber that goes away sets its cursor to `usize::MAX` after its last read, which
//!   removes it from the minimum.
//!
//! So a slot is never written while a reader holds a reference into it, and never read before
//! it is written.

use std::ops::ControlFlow;
use std::sync::OnceLock;
use std::thread::{self, Thread};
use std::time::Duration;

use crossbeam_utils::{Backoff, CachePadded};

use self::sync::{spin, Arc, AtomicBool, AtomicUsize, Ordering, SlotCell};

/// Synchronization primitives, swapped for loom's under `--cfg loom` so the model tests can
/// explore every interleaving. The std versions compile to plain atomics and pointer accesses.
#[cfg(not(loom))]
mod sync {
    pub(super) use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    pub(super) use std::sync::Arc;

    #[inline]
    pub(super) fn spin(backoff: Option<&crossbeam_utils::Backoff>) {
        match backoff {
            Some(b) => b.snooze(),
            None => std::hint::spin_loop(),
        }
    }

    pub(super) struct SlotCell<T>(std::cell::UnsafeCell<T>);

    impl<T> SlotCell<T> {
        pub(super) fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }

        /// # Safety
        /// No other access to this cell may be in progress.
        #[inline]
        pub(super) unsafe fn write(&self, value: T) {
            *self.0.get() = value;
        }

        /// # Safety
        /// No write to this cell may be in progress or happen while `f` runs.
        #[inline]
        pub(super) unsafe fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
            f(&*self.0.get())
        }
    }
}

#[cfg(loom)]
mod sync {
    pub(super) use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    pub(super) use loom::sync::Arc;

    pub(super) fn spin(_backoff: Option<&crossbeam_utils::Backoff>) {
        loom::thread::yield_now();
    }

    /// loom's UnsafeCell records each access and fails the model on a conflicting one.
    pub(super) struct SlotCell<T>(loom::cell::UnsafeCell<T>);

    impl<T> SlotCell<T> {
        pub(super) fn new(value: T) -> Self {
            Self(loom::cell::UnsafeCell::new(value))
        }

        pub(super) unsafe fn write(&self, value: T) {
            self.0.with_mut(|p| *p = value);
        }

        pub(super) unsafe fn read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
            self.0.with(|p| f(&*p))
        }
    }
}

/// How a thread waits when it has nothing to do: a subscriber with no new items, or the
/// producer when the ring is full.
///
/// Measured on an i9-9900K with 4 KiB blocks, 1–4 broadcast consumers that read every byte, all
/// four strategies reach the same throughput (~85% of one core's read speed). They differ in
/// what they cost when the pipeline is idle or the consumers are cheap:
///
/// | strategy          | idle CPU, 4 subscribers | transport, 4 subscribers |
/// |-------------------|-------------------------|--------------------------|
/// | `Spin`            | 4 cores                 | 16 M blocks/s            |
/// | `Yield`           | 4 cores                 | 16 M blocks/s            |
/// | `Block` (default) | ~2% of a core           | 9 M blocks/s             |
/// | `Sleep(1ms)`      | ~2% of a core           | 1 M blocks/s             |
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitStrategy {
    /// Busy-spin. Lowest latency, but it burns a core per waiting thread even when idle, and
    /// slows whatever runs on the sibling hyperthread.
    Spin,
    /// Spin briefly, then yield to the scheduler between checks. Still burns a core when idle.
    Yield,
    /// Spin briefly, then sleep until the producer wakes this thread. The producer only wakes a
    /// sleeper once at least `batch` items are waiting for it, so subscribers drain in bursts
    /// instead of paying for a wakeup per item. If the stream pauses with fewer than `batch`
    /// items pending, the sleeper wakes on its own after at most `timeout`.
    Block { batch: usize, timeout: Duration },
    /// Sleep for a fixed interval whenever there is nothing to do. Caps throughput at roughly
    /// `depth` blocks per interval when consumers are cheap.
    Sleep(Duration),
}

impl Default for WaitStrategy {
    fn default() -> Self {
        WaitStrategy::Block {
            batch: 64,
            timeout: Duration::from_millis(1),
        }
    }
}

const GONE: usize = usize::MAX;

struct Cursor {
    next: AtomicUsize,
    sleeping: AtomicBool,
    thread: OnceLock<Thread>,
}

/// Subscribers publish their cursor once per this many items (and always before waiting),
/// capped at half the ring.
///
/// The producer polls the cursors while the ring is full, which is most of the time when
/// subscribers do real work. Storing the cursor after every item then means almost every store
/// has to take the cache line back from the producer, and the stall shows up at the next locked
/// instruction in the subscriber. Measured with 4 KiB blocks: +4% with 2–4 subscribers, +16%
/// with 8. Anything from 8 to 32 performs the same.
const RELEASE_EVERY: usize = 16;
const _: () = assert!(RELEASE_EVERY.is_power_of_two());

struct Ring<T> {
    slots: Box<[CachePadded<SlotCell<Option<T>>>]>,
    mask: usize,
    /// `release_every - 1`; `release_every` is a power of two.
    release_mask: usize,
    published: CachePadded<AtomicUsize>,
    cursors: Box<[CachePadded<Cursor>]>,
    sleepers: CachePadded<AtomicUsize>,
    closed: AtomicBool,
    wait: WaitStrategy,
}

// SAFETY: items are moved in by the producer (T: Send) and read through `&T` by several
// subscriber threads at once (T: Sync). Slot access follows the protocol in the module docs.
unsafe impl<T: Send + Sync> Sync for Ring<T> {}
unsafe impl<T: Send + Sync> Send for Ring<T> {}

impl<T> Ring<T> {
    fn min_cursor(&self) -> usize {
        self.cursors
            .iter()
            .map(|c| c.next.load(Ordering::Acquire))
            .min()
            .unwrap_or(GONE)
    }

    /// Wakes sleeping subscribers that have at least `batch` items waiting (or all of them).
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
                if let Some(t) = cursor.thread.get() {
                    t.unpark();
                }
            }
        }
    }
}

/// Creates a ring with room for `capacity` items (rounded up to a power of two) and a fixed set
/// of `subscribers`.
pub(crate) fn ring<T>(
    capacity: usize,
    subscribers: usize,
    wait: WaitStrategy,
) -> (Producer<T>, Vec<Subscriber<T>>) {
    let capacity = capacity.max(2).next_power_of_two();
    let ring = Arc::new(Ring {
        slots: (0..capacity)
            .map(|_| CachePadded::new(SlotCell::new(None)))
            .collect(),
        mask: capacity - 1,
        release_mask: RELEASE_EVERY.min(capacity / 2) - 1,
        published: CachePadded::new(AtomicUsize::new(0)),
        cursors: (0..subscribers)
            .map(|_| {
                CachePadded::new(Cursor {
                    next: AtomicUsize::new(0),
                    sleeping: AtomicBool::new(false),
                    thread: OnceLock::new(),
                })
            })
            .collect(),
        sleepers: CachePadded::new(AtomicUsize::new(0)),
        closed: AtomicBool::new(false),
        wait,
    });
    let subs = (0..subscribers)
        .map(|index| Subscriber {
            ring: Arc::clone(&ring),
            index,
            next: 0,
        })
        .collect();
    (
        Producer {
            ring,
            next: 0,
            min_cursor: 0,
        },
        subs,
    )
}

pub(crate) struct Producer<T> {
    ring: Arc<Ring<T>>,
    next: usize,
    min_cursor: usize,
}

impl<T> Producer<T> {
    /// Publishes `value` to every subscriber, waiting while the ring is full.
    /// Returns the value back if every subscriber has gone away.
    pub(crate) fn push(&mut self, value: T) -> Result<(), T> {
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

        // SAFETY: every active subscriber is past item `seq - capacity` (checked above, with
        // Acquire loads), so nobody holds a reference into this slot.
        unsafe { ring.slots[seq & ring.mask].write(Some(value)) };
        self.next = seq + 1;

        if let WaitStrategy::Block { batch, .. } = ring.wait {
            // SeqCst pairs with the subscriber's sleeping/sleepers/published sequence: either it
            // sees this item before parking, or we see it as a sleeper here.
            ring.published.store(self.next, Ordering::SeqCst);
            if ring.sleepers.load(Ordering::SeqCst) > 0 {
                ring.wake(self.next, batch.max(1));
            }
        } else {
            ring.published.store(self.next, Ordering::Release);
        }
        Ok(())
    }

    /// Wakes every sleeping subscriber regardless of batch size, e.g. after the last item.
    pub(crate) fn flush(&self) {
        if matches!(self.ring.wait, WaitStrategy::Block { .. }) {
            self.ring.wake(self.next, 0);
        }
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.ring.closed.store(true, Ordering::SeqCst);
        self.ring.wake(self.next, 0);
    }
}

fn producer_wait(wait: WaitStrategy, backoff: &Backoff) {
    match wait {
        WaitStrategy::Spin => spin(None),
        WaitStrategy::Yield => spin(Some(backoff)),
        WaitStrategy::Block { .. } | WaitStrategy::Sleep(_) => {
            if backoff.is_completed() {
                thread::sleep(Duration::from_micros(20));
            } else {
                spin(Some(backoff));
            }
        }
    }
}

pub(crate) struct Subscriber<T> {
    ring: Arc<Ring<T>>,
    index: usize,
    next: usize,
}

impl<T> Subscriber<T> {
    /// Calls `f` on each item in order, waiting when none are available. Returns when `f`
    /// breaks, or when the producer is gone and every published item has been seen.
    ///
    /// `begin_batch` is called whenever items become available, and its result is passed to `f`
    /// for each item in that batch, then dropped before waiting again. Use it to take a lock
    /// once per batch instead of once per item. The `&T` passed to `f` cannot outlive the call,
    /// which is what makes releasing a slot once `f` has returned for it sound.
    pub(crate) fn run<C>(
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
                self.wait(&backoff);
                continue;
            }
            backoff.reset();
            let mut ctx = begin_batch();
            while self.next < available {
                // SAFETY: `next < published` (Acquire), so the slot is written, and the producer
                // will not overwrite it until our cursor moves past `next`.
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

    fn wait(&self, backoff: &Backoff) {
        let ring = &*self.ring;
        match ring.wait {
            WaitStrategy::Spin => spin(None),
            WaitStrategy::Yield => spin(Some(backoff)),
            WaitStrategy::Sleep(d) => thread::sleep(d),
            WaitStrategy::Block { timeout, .. } => {
                if !backoff.is_completed() {
                    spin(Some(backoff));
                    return;
                }
                let cursor = &ring.cursors[self.index];
                cursor.thread.get_or_init(thread::current);
                cursor.sleeping.store(true, Ordering::SeqCst);
                ring.sleepers.fetch_add(1, Ordering::SeqCst);
                if ring.published.load(Ordering::SeqCst) == self.next
                    && !ring.closed.load(Ordering::SeqCst)
                {
                    thread::park_timeout(timeout);
                }
                ring.sleepers.fetch_sub(1, Ordering::SeqCst);
                cursor.sleeping.store(false, Ordering::Relaxed);
            }
        }
    }
}

impl<T> Drop for Subscriber<T> {
    fn drop(&mut self) {
        // Done reading: stop holding the producer back (also runs if a stage panics).
        self.ring.cursors[self.index]
            .next
            .store(GONE, Ordering::Release);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    fn strategies() -> [WaitStrategy; 4] {
        [
            WaitStrategy::Spin,
            WaitStrategy::Yield,
            WaitStrategy::Sleep(Duration::from_micros(50)),
            WaitStrategy::Block {
                batch: 8,
                timeout: Duration::from_millis(1),
            },
        ]
    }

    #[test]
    fn every_subscriber_sees_every_item_in_order() {
        for wait in strategies() {
            let (mut producer, subs) = ring::<u64>(16, 4, wait);
            let handles: Vec<_> = subs
                .into_iter()
                .map(|mut s| {
                    thread::spawn(move || {
                        let mut seen = Vec::new();
                        s.run(
                            || (),
                            |_, &x| {
                                seen.push(x);
                                ControlFlow::Continue(())
                            },
                        );
                        seen
                    })
                })
                .collect();
            for i in 0..50_000 {
                producer.push(i).unwrap();
            }
            drop(producer);
            let expected: Vec<u64> = (0..50_000).collect();
            for h in handles {
                assert_eq!(h.join().unwrap(), expected, "{wait:?}");
            }
        }
    }

    #[test]
    fn departed_subscriber_does_not_block_the_producer() {
        let (mut producer, mut subs) = ring::<u64>(4, 2, WaitStrategy::Yield);
        drop(subs.pop());
        let mut s = subs.pop().unwrap();
        let h = thread::spawn(move || {
            let mut n = 0;
            s.run(
                || (),
                |_, _| {
                    n += 1;
                    ControlFlow::Continue(())
                },
            );
            n
        });
        for i in 0..1000 {
            producer.push(i).unwrap();
        }
        drop(producer);
        assert_eq!(h.join().unwrap(), 1000);
    }

    #[test]
    fn push_fails_once_all_subscribers_are_gone() {
        let (mut producer, subs) = ring::<u64>(4, 2, WaitStrategy::Yield);
        drop(subs);
        for i in 0..4 {
            // Fits in the ring without waiting.
            producer.push(i).unwrap();
        }
        assert_eq!(producer.push(99), Err(99));
    }

    #[test]
    fn items_are_dropped_exactly_once() {
        let item = Arc::new(());
        {
            let (mut producer, subs) = ring::<Arc<()>>(4, 3, WaitStrategy::Yield);
            let handles: Vec<_> = subs
                .into_iter()
                .map(|mut s| thread::spawn(move || s.run(|| (), |_, _| ControlFlow::Continue(()))))
                .collect();
            for _ in 0..100 {
                producer.push(Arc::clone(&item)).unwrap();
            }
            drop(producer);
            for h in handles {
                h.join().unwrap();
            }
        }
        assert_eq!(
            Arc::strong_count(&item),
            1,
            "leaked or double-dropped items"
        );
    }
}

/// Exhaustive interleaving checks (within a preemption bound). Run with:
/// `RUSTFLAGS="--cfg loom" cargo test --release --lib ring::loom_tests`
#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;

    /// Spin-waiting threads make the state space grow fast, so each model sets its own bound.
    fn model(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(preemptions);
        builder.max_branches = 100_000;
        builder.check(f);
    }

    fn collect(mut s: Subscriber<usize>) -> Vec<usize> {
        let mut seen = Vec::new();
        s.run(
            || (),
            |_, &x| {
                seen.push(x);
                ControlFlow::Continue(())
            },
        );
        seen
    }

    /// Capacity 2 with 3 items forces the producer to overwrite a slot the subscriber may still
    /// be reading: loom fails the model if that read and write ever overlap.
    #[test]
    fn wraparound_one_subscriber() {
        model(3, || {
            let (mut producer, mut subs) = ring::<usize>(2, 1, WaitStrategy::Spin);
            let sub = subs.pop().unwrap();
            let h = loom::thread::spawn(move || collect(sub));
            for i in 0..3 {
                producer.push(i).unwrap();
            }
            drop(producer);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// Capacity 4 releases slots in pairs, so the cursor lags the items actually read. The
    /// producer must still never overwrite a slot whose item has not been released.
    #[test]
    fn lagging_cursor_wraparound() {
        model(1, || {
            let (mut producer, mut subs) = ring::<usize>(4, 1, WaitStrategy::Spin);
            assert_eq!(producer.ring.release_mask, 1);
            let sub = subs.pop().unwrap();
            let h = loom::thread::spawn(move || collect(sub));
            // Item 6 reuses item 2's slot, which needs the cursor released past a pair.
            for i in 0..7 {
                producer.push(i).unwrap();
            }
            drop(producer);
            assert_eq!(h.join().unwrap(), (0..7).collect::<Vec<_>>());
        });
    }

    /// A subscriber that is already gone must be ignored by the producer's minimum, while the
    /// remaining one still races the overwrite.
    #[test]
    fn departed_subscriber_is_ignored() {
        model(3, || {
            let (mut producer, mut subs) = ring::<usize>(2, 2, WaitStrategy::Spin);
            let live = subs.pop().unwrap();
            drop(subs);
            let h = loom::thread::spawn(move || collect(live));
            for i in 0..3 {
                producer.push(i).unwrap();
            }
            drop(producer);
            assert_eq!(h.join().unwrap(), vec![0, 1, 2]);
        });
    }

    /// A subscriber that leaves right after reading must not race the producer's overwrite of
    /// the slot it just read. Once it is gone, pushes fail instead of blocking.
    #[test]
    fn subscriber_leaves_early() {
        model(3, || {
            let (mut producer, mut subs) = ring::<usize>(2, 1, WaitStrategy::Spin);
            let mut quitter = subs.pop().unwrap();
            let h = loom::thread::spawn(move || {
                let mut first = None;
                quitter.run(
                    || (),
                    |_, &x| {
                        first = Some(x);
                        ControlFlow::Break(())
                    },
                );
                first
            });
            producer.push(0).unwrap();
            producer.push(1).unwrap();
            // Fits once the quitter has moved past item 0, fails once it is gone; never hangs.
            let _ = producer.push(2);
            drop(producer);
            assert_eq!(h.join().unwrap(), Some(0));
        });
    }
}
