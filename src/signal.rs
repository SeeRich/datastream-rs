//! [`Signal`]: lets one thread sleep until others make progress, without lost wakeups.

use std::sync::PoisonError;

#[cfg(loom)]
use loom::{
    sync::atomic::{fence, AtomicBool, Ordering},
    sync::Mutex,
    thread::{self, Thread},
};
#[cfg(not(loom))]
use std::{
    sync::atomic::{fence, AtomicBool, Ordering},
    sync::Mutex,
    thread::{self, Thread},
};

/// A wakeup channel for a single waiting thread (which thread that is may change over time).
///
/// The protocol: whoever makes the condition true first publishes it and then calls
/// [`notify`](Self::notify); the waiter announces itself in `sleeping` and then checks the
/// condition once more before it parks. Each side has a `SeqCst` fence between its write and its
/// read, so at least one of them sees the other: either the waiter sees the condition, or the
/// notifier sees `sleeping`. That is why parking needs no timeout.
#[derive(Default)]
pub(crate) struct Signal {
    sleeping: AtomicBool,
    thread: Mutex<Option<Thread>>,
}

impl Signal {
    /// Wakes the waiter if it is asleep. Call it after publishing the change it waits for.
    #[inline]
    pub(crate) fn notify(&self) {
        fence(Ordering::SeqCst);
        self.notify_after_fence();
    }

    /// Like [`notify`](Self::notify), for a caller that has published several changes and then
    /// issued one `SeqCst` fence for all of them. The fence is most of the cost.
    #[inline]
    pub(crate) fn notify_after_fence(&self) {
        if self.sleeping.load(Ordering::Relaxed) {
            self.wake();
        }
    }

    #[cold]
    fn wake(&self) {
        if self.sleeping.swap(false, Ordering::AcqRel) {
            let thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(thread) = &*thread {
                thread.unpark();
            }
        }
    }

    /// Returns once `ready` does. Spins briefly first, then sleeps between checks.
    pub(crate) fn wait_until(&self, mut ready: impl FnMut() -> bool) {
        #[cfg(not(loom))]
        {
            let backoff = crossbeam_utils::Backoff::new();
            while !backoff.is_completed() {
                if ready() {
                    return;
                }
                backoff.snooze();
            }
        }
        *self.thread.lock().unwrap_or_else(PoisonError::into_inner) = Some(thread::current());
        loop {
            // A store would do, but loom does not know that a store cannot land in the middle of the
            // swap in `wake`.
            self.sleeping.swap(true, Ordering::Relaxed);
            fence(Ordering::SeqCst);
            if ready() {
                self.sleeping.store(false, Ordering::Relaxed);
                return;
            }
            // `park` may return early; `sleeping` says whether somebody really woke us.
            while self.sleeping.load(Ordering::Acquire) {
                thread::park();
            }
        }
    }
}

/// Tries every interleaving: `RUSTFLAGS="--cfg loom" cargo test --release --lib signal`
#[cfg(all(test, loom))]
mod tests {
    use super::*;
    use loom::sync::atomic::AtomicUsize;
    use loom::sync::Arc;

    /// A lost wakeup leaves the waiter asleep forever, which loom reports as a deadlock.
    fn check(notifications: usize, waits: usize) {
        loom::model(move || {
            let signal = Arc::new(Signal::default());
            let count = Arc::new(AtomicUsize::new(0));
            {
                // Not joined: in loom, an `unpark` that comes late would disturb the `join`.
                let (signal, count) = (signal.clone(), count.clone());
                loom::thread::spawn(move || {
                    for _ in 0..notifications {
                        count.fetch_add(1, Ordering::Release);
                        signal.notify();
                    }
                });
            }
            for target in 1..=waits {
                let target = target * notifications / waits;
                signal.wait_until(|| count.load(Ordering::Acquire) >= target);
            }
        });
    }

    #[test]
    fn one_notification_is_not_lost() {
        check(1, 1);
    }

    #[test]
    fn a_waiter_that_sleeps_twice_is_woken_twice() {
        check(2, 2);
    }

    #[test]
    fn the_last_of_two_notifications_is_not_lost() {
        check(2, 1);
    }
}
