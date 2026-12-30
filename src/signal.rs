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

/// Wakes one waiting thread.
///
/// The notifier publishes a change, then looks for a sleeper. The waiter announces its sleep, then
/// looks for the change. Fences in between make sure that at least one sees the other, so no
/// timeout is needed.
#[derive(Default)]
pub(crate) struct Signal {
    sleeping: AtomicBool,
    thread: Mutex<Option<Thread>>,
}

impl Signal {
    /// Wakes the waiter if it is asleep. Call it after publishing the change.
    #[inline]
    pub(crate) fn notify(&self) {
        fence(Ordering::SeqCst);
        self.notify_after_fence();
    }

    /// [`notify`](Self::notify) without the fence, which several changes can share. It is most of
    /// the cost.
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

    /// Returns once `ready` does. Spins briefly before it sleeps.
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
            // A store would do, but loom would let it land in the middle of the swap in `wake`.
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
