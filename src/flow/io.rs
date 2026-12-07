//! The edges of a running graph: inlets (where the application pushes blocks in), outlets
//! (where it takes blocks out), and the [`RunningGraph`] that owns them until taken.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::device::{Device, DeviceStats};
use super::edit::{GraphCore, GraphHandle};
use super::graph::{AsyncRef, DeviceRef, EdgeRef, InletRef, NodeRef, OutletRef, QueueRef};
use super::pipe::{block_on_poll, panic_message, Completion, Idle, ThreadWake};
use super::pool::{BlockPool, Buf, Registration, WaitKey};
use super::queue::{Batch, EdgeStats, Reader};
use super::segment::{
    heavy_barrier_available, release_grave, AnySeg, AsyncProcessor, Own, SegCtl, SegRef, HELD,
    STOPPED,
};
use super::{End, FlowError, Item, QueueStats, Reason};
use crate::{Processor, SharedBlock, WaitStrategy, WritableBlock};

/// A push that could not happen because the stream has ended. Carries the block back when it
/// was not consumed.
pub struct Closed<T> {
    /// The block, if it was not consumed.
    pub block: Option<SharedBlock<T>>,
    /// Why the stream ended.
    pub reason: FlowError,
}

impl<T> fmt::Debug for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Closed")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.reason.fmt(f)
    }
}

impl<T> std::error::Error for Closed<T> {}

/// Why [`Inlet::try_push`] did not push.
pub enum TryPushError<T> {
    /// Downstream is at its high-water mark; the block is handed back.
    Full(SharedBlock<T>),
    /// The stream has ended.
    Closed(Closed<T>),
}

impl<T> fmt::Debug for TryPushError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryPushError::Full(_) => f.write_str("Full(..)"),
            TryPushError::Closed(c) => f.debug_tuple("Closed").field(c).finish(),
        }
    }
}

// ===================================================================================== inlet

/// Where the application pushes blocks into a graph.
///
/// The processors fused directly after an inlet run inline, on the pushing thread. Pushing
/// never blocks inside that call chain; a full queue downstream holds the block in a small
/// stash instead, and the *next* push waits until the stash has drained (blocking pushes park
/// the thread, [`send`](Self::send) awaits). So the memory beyond a queue's high-water mark is
/// at most the blocks produced from one input block.
///
/// Every push makes its blocks visible to the consumers at once: a running consumer sees them
/// immediately, a parked one is woken once its wake batch is waiting
/// ([`Queue::wake_batch`](super::Queue::wake_batch); 1 for outlets and, by default, Tokio
/// tasks, which are then woken by every push). A thread consumer parked on a partial batch sees
/// the rest when its park timeout expires (1 ms by default) or at [`flush`](Self::flush): call
/// that (or [`flush_async`](Self::flush_async) in a task) after a burst when latency matters. (So may a thread consumer that is parking just as
/// the push that fills its batch publishes: thread consumers are woken without a fence.)
///
/// The inlet keeps its segment's lock between pushes instead of taking it for each one, so a
/// push costs no locked instruction of its own. The lock is a *revocable bias*: a runtime edit
/// ([`GraphHandle`]) takes it from an idle inlet without the inlet's help,
/// also when the edit is made by the pushing thread itself, and a push in progress finishes
/// first (see the costs table in the [module docs](super)). The inlet also lets go before it
/// waits, at [`flush`](Self::flush) and at the end.
///
/// Dropping an inlet closes it (and so blocks until its stash drains); in async code call
/// [`close_async`](Self::close_async) instead. Dropping it while its thread panics aborts the
/// stream instead, and so does dropping it inside a runtime edit of its own segment (see
/// [`GraphHandle::with_processor`]).
///
/// An inlet made by [`Graph::inlet_with_pool`](super::Graph::inlet_with_pool) also hands out
/// the blocks its producer fills: [`alloc_blocking`](Inlet::alloc_blocking),
/// [`alloc_async`](Inlet::alloc_async), [`poll_alloc`](Inlet::poll_alloc),
/// [`try_alloc`](Inlet::try_alloc).
pub struct Inlet<T: Item> {
    seg: SegRef<T>,
    ctl: Arc<SegCtl>,
    completion: Arc<Completion>,
    name: String,
    wait: WaitStrategy,
    /// Reported to the completion already.
    done: bool,
    /// Editors use membarrier, so the push window needs only a compiler fence (see
    /// [`Bias`](super::segment::Bias)).
    heavy: bool,
    waker: Option<(std::thread::ThreadId, Waker)>,
    /// The pool of an inlet built by `Graph::inlet_with_pool`.
    pool: Option<BlockPool>,
    /// The inlet's entry in its pool's waiter list (so a task that polls `poll_alloc` with a
    /// new waker each time still holds one), forgotten when the inlet drops.
    pool_wait: WaitKey,
    /// `Sink::poll_close` ran `finish`, which left a stash (it is polled until that drains).
    #[cfg_attr(not(feature = "futures"), allow(dead_code))]
    close_started: bool,
}

impl<T: Item> Inlet<T> {
    pub(crate) fn new(
        seg: SegRef<T>,
        completion: Arc<Completion>,
        name: String,
        pool: Option<BlockPool>,
    ) -> Self {
        let ctl = Arc::clone(&seg.lock().ctl);
        Self {
            seg,
            ctl,
            completion,
            name,
            wait: WaitStrategy::default(),
            done: false,
            heavy: heavy_barrier_available(),
            waker: None,
            pool,
            pool_wait: WaitKey::default(),
            close_started: false,
        }
    }

    /// How blocking pushes wait for room: parked until the consumers free it (the default),
    /// or spinning/yielding/sleeping.
    pub fn set_wait(&mut self, wait: WaitStrategy) {
        self.wait = wait;
    }

    /// Tests only: every subscriber of the queues this inlet feeds directly is parked at
    /// `pos`, committed to it (see `Writer::test_parked_at`), so a test can start a burst on
    /// parked consumers instead of hoping a sleep was long enough. Panics if the inlet feeds
    /// no queue directly, or has ended.
    #[cfg(all(test, not(loom)))]
    #[cfg_attr(not(feature = "tokio"), allow(dead_code))] // Its one user needs tokio.
    pub(crate) fn test_parked_at(&mut self, pos: u64) -> bool {
        self.test_queues(pos).0
    }

    /// Tests only: the eager subscribers of the queues this inlet feeds directly (see
    /// `Writer::test_eager`). Panics like [`test_parked_at`](Self::test_parked_at).
    #[cfg(all(test, not(loom)))]
    #[cfg_attr(not(feature = "tokio"), allow(dead_code))] // Its one user needs tokio.
    pub(crate) fn test_eager_subscribers(&mut self) -> usize {
        self.test_queues(0).1
    }

    #[cfg(all(test, not(loom)))]
    fn test_queues(&mut self, pos: u64) -> (bool, usize) {
        self.own_blocking().expect("the inlet has ended");
        // SAFETY: owned (see `own_blocking`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let answer = seg.test_parked_at(pos as usize);
        self.ctl.bias.exit();
        answer.expect("the inlet feeds no queue directly")
    }

    /// Pushes a new block. Waits (parks the thread) first if the previous push left blocks
    /// stashed at a full queue. Costs no lock, and no fence unless a consumer is parked or has
    /// a wake batch of 1 (see the costs table in the [module docs](super)). Blocking: inside a
    /// task use [`send`](Self::send) (on a current-thread runtime a wait here never ends).
    pub fn push(&mut self, value: T) -> Result<(), Closed<T>> {
        self.push_shared(SharedBlock::new(value))
    }

    /// Pushes an existing block (shared, not copied). Waits like [`push`](Self::push).
    #[inline]
    pub fn push_shared(&mut self, block: SharedBlock<T>) -> Result<(), Closed<T>> {
        if let Err(reason) = self.check() {
            return Err(Closed {
                block: Some(block),
                reason,
            });
        }
        if self.ctl.bias.enter(self.heavy) != HELD {
            if let Err(reason) = self.own_push_slow() {
                return Err(Closed {
                    block: Some(block),
                    reason,
                });
            }
        }
        // SAFETY: the inlet owns the segment (push window open, lock held, no editor).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        // The segment's queue leaves publish each block as they write it (`publish_each`).
        let r = catch_unwind(AssertUnwindSafe(|| seg.push_shared(block)));
        self.ctl.bias.exit();
        match r {
            Ok(()) => Ok(()),
            Err(payload) => Err(Closed {
                block: None,
                reason: self.panicked(&*payload),
            }),
        }
    }

    /// Pushes several new blocks. Waits between blocks only when a queue downstream fills up.
    pub fn push_batch(&mut self, values: impl IntoIterator<Item = T>) -> Result<(), Closed<T>> {
        self.push_shared_batch(values.into_iter().map(SharedBlock::new))
    }

    /// [`push_batch`](Self::push_batch) for existing blocks.
    pub fn push_shared_batch(
        &mut self,
        blocks: impl IntoIterator<Item = SharedBlock<T>>,
    ) -> Result<(), Closed<T>> {
        let mut blocks = blocks.into_iter().peekable();
        while blocks.peek().is_some() {
            if let Err(reason) = self.check() {
                return Err(Closed {
                    block: blocks.next(),
                    reason,
                });
            }
            if self.ctl.bias.enter(self.heavy) != HELD {
                if let Err(reason) = self.own_push_slow() {
                    return Err(Closed {
                        block: blocks.next(),
                        reason,
                    });
                }
            }
            // SAFETY: the inlet owns the segment (push window open, lock held, no editor).
            let seg = unsafe { &mut *self.seg.data_ptr() };
            let ctl = &*self.ctl;
            let r = catch_unwind(AssertUnwindSafe(|| {
                for b in blocks.by_ref() {
                    seg.push_shared(b);
                    // A stash, an editor or a stop ends the window (the same single load as
                    // the stash check alone).
                    if ctl.flags() != HELD {
                        break;
                    }
                }
            }));
            self.ctl.bias.exit();
            if let Err(payload) = r {
                return Err(Closed {
                    block: None,
                    reason: self.panicked(&*payload),
                });
            }
        }
        Ok(())
    }

    /// Pushes only if that does not take downstream past its high-water mark (and nothing is
    /// stashed). Never waits: also reports `Full` while a runtime edit holds the segment.
    /// Checks every queue the inlet's segment writes.
    pub fn try_push(&mut self, block: SharedBlock<T>) -> Result<(), TryPushError<T>> {
        if let Err(reason) = self.check() {
            return Err(TryPushError::Closed(Closed {
                block: Some(block),
                reason,
            }));
        }
        match self.poll_own(None) {
            Poll::Pending => return Err(TryPushError::Full(block)),
            Poll::Ready(Err(reason)) => {
                return Err(TryPushError::Closed(Closed {
                    block: Some(block),
                    reason,
                }))
            }
            Poll::Ready(Ok(())) => {}
        }
        // SAFETY: owned (see `poll_own`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        if !seg.try_ready(None) {
            self.ctl.bias.exit();
            return match self.check() {
                Err(reason) => Err(TryPushError::Closed(Closed {
                    block: Some(block),
                    reason,
                })),
                Ok(()) => Err(TryPushError::Full(block)),
            };
        }
        let r = catch_unwind(AssertUnwindSafe(|| seg.push_shared(block)));
        self.ctl.bias.exit();
        r.map_err(|payload| {
            TryPushError::Closed(Closed {
                block: None,
                reason: self.panicked(&*payload),
            })
        })
    }

    /// Waits until downstream has room, then pushes without waiting (WHATWG `ready` +
    /// `write`). Never blocks the thread (except for the few microseconds a runtime edit may
    /// hold the segment between the two).
    pub async fn send(&mut self, value: T) -> Result<(), Closed<T>> {
        self.send_shared(SharedBlock::new(value)).await
    }

    /// [`send`](Self::send) for an existing block (shared, not copied), such as one filled
    /// from the inlet's pool ([`alloc_async`](Inlet::alloc_async), then `freeze`). On an
    /// ended stream the block comes back in the error.
    pub async fn send_shared(&mut self, block: SharedBlock<T>) -> Result<(), Closed<T>> {
        if let Err(reason) = std::future::poll_fn(|cx| self.poll_ready(cx)).await {
            return Err(Closed {
                block: Some(block),
                reason,
            });
        }
        self.push_now(block)
    }

    /// Ready once a push would not exceed any high-water mark downstream and nothing is
    /// stashed; registers `cx` with the full queues otherwise. Errors once the stream ended.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        self.check()?;
        match self.poll_own(Some(cx.waker())) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        // SAFETY: owned (see `poll_own`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let ready = seg.try_ready(Some(cx.waker()));
        self.ctl.bias.exit();
        self.check()?;
        if ready {
            Poll::Ready(Ok(()))
        } else {
            // The task may sleep for long: let go of the segment meanwhile. A stop (or any
            // edit) wakes it too: see `park_ready`.
            self.park_ready(cx.waker())
        }
    }

    /// Before an async wait (Pending): lets go of the segment, and registers `waker` with the
    /// segment's driver slot, which every editor wakes when it releases the segment, so that a
    /// [`GraphHandle::stop`] that seals the queues (or drops what the task waits for) is seen.
    /// Rechecks for a stop after registering: Ready with the stop's error if one came first.
    fn park_ready<R>(&mut self, waker: &Waker) -> Poll<Result<R, FlowError>> {
        self.ctl.driver.register(waker);
        self.ctl.bias.let_go(&*self.seg);
        if self
            .ctl
            .bias
            .flags
            .load(std::sync::atomic::Ordering::Acquire)
            & STOPPED
            != 0
        {
            return Poll::Ready(Err(self.ctl.stop_error()));
        }
        Poll::Pending
    }

    /// Before a wait the segment does not end by itself (a buffer pool): registers `waker` with
    /// the driver slot, which every editor wakes when it releases the segment, then rechecks
    /// for a stop that came first.
    fn watch_stop(&self, waker: &Waker) -> Result<(), FlowError> {
        self.ctl.driver.register(waker);
        if self
            .ctl
            .bias
            .flags
            .load(std::sync::atomic::Ordering::Acquire)
            & STOPPED
            != 0
        {
            return Err(self.ctl.stop_error());
        }
        Ok(())
    }

    /// How much more downstream takes before it is full: the smallest over the queues the
    /// inlet's segment writes, in each queue's unit (bytes or blocks); `isize::MAX` if it writes
    /// none. Zero or negative means the next push will wait. Locks the segment (waiting while a
    /// runtime edit holds it) and scans the queues' cursors.
    pub fn desired_size(&self) -> isize {
        // From inside an edit of its own segment the lock below is the editor's: never ours.
        self.ctl.assert_not_editor();
        // Through `&self` the inlet cannot use the lock it may hold (another `&self` call may
        // run at the same time), so it gives the bias up and locks normally; the next push
        // takes it again.
        if self.ctl.flags() & HELD != 0
            && self
                .ctl
                .bias
                .flags
                .fetch_and(!HELD, std::sync::atomic::Ordering::AcqRel)
                & HELD
                != 0
        {
            // SAFETY: clearing HELD made this call the owner of the lock the inlet took, and no
            // `&mut self` access (which could be inside a push) runs while `&self` is borrowed.
            unsafe { self.seg.force_unlock_fair() };
        }
        self.seg.lock().desired_size()
    }

    /// Ends the stream normally: drains stashed blocks (waiting for room), runs `finish` on
    /// the inlet's processors in order and closes the queues after them, so every block already
    /// pushed is delivered. Blocks the thread: inside a task use
    /// [`close_async`](Self::close_async). Fails with the stop's error if a
    /// [`GraphHandle::stop`] came first, or ended the wait for stashed blocks (an abort drops
    /// them; a drain still delivers them, then closes the queues).
    pub fn close(mut self) -> Result<(), FlowError> {
        self.close_inner()
    }

    /// [`close`](Self::close) without blocking the thread.
    pub async fn close_async(mut self) -> Result<(), FlowError> {
        if self.done {
            return Err(FlowError::Closed);
        }
        if let Some(result) = std::future::poll_fn(|cx| self.poll_close_start(cx.waker())).await {
            return result;
        }
        std::future::poll_fn(|cx| self.poll_closed(cx.waker())).await
    }

    /// Ends the stream at once: queued and stashed blocks are dropped and downstream stops
    /// with [`FlowError::Aborted`]. `finish` does not run. After a drain stop
    /// ([`GraphHandle::stop`]) that is still pushing this inlet's stashed blocks, the abort
    /// takes over from it for this inlet's segment.
    pub fn abort(mut self, reason: Reason) {
        self.abort_inner(reason);
    }

    /// Makes every block pushed so far visible and wakes the consumers that are parked waiting
    /// for a full wake batch ([`Queue::wake_batch`](super::Queue::wake_batch)), so they see
    /// those blocks now rather than when the batch fills or their park timeout expires. Pushes
    /// publish but do not wake such consumers (an inlet cannot tell when its producer pauses);
    /// call this after the last push of a burst when latency matters. Also lets go of the
    /// segment lock the inlet keeps between pushes.
    ///
    /// A push into a full queue returns with its block held in the inlet's stash (see the
    /// [type docs](Self)); `flush` first waits (parking the thread, per
    /// [`set_wait`](Self::set_wait)) until such blocks are in their queues, so a producer that
    /// pushes and then waits for its consumer (a request and its answer) never waits on a
    /// block it holds back. It waits only while a queue downstream is full, and while a
    /// runtime edit holds the segment. Blocking: inside a task use
    /// [`flush_async`](Self::flush_async) (or `Sink::poll_flush` with feature `futures`), the
    /// same without blocking (on a current-thread runtime a wait here never ends if the
    /// consumer runs on that runtime).
    pub fn flush(&mut self) {
        if self.done {
            return;
        }
        if self.ctl.stashed() {
            // The wait below would be for this thread's own edit.
            self.ctl.assert_not_editor();
            let timeout = self.park_timeout();
            if block_on_poll(|cx| self.poll_drained(Some(cx.waker())), timeout).is_err() {
                return;
            }
        }
        if self.own_blocking().is_err() {
            return;
        }
        // SAFETY: owned (see `own_blocking`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        seg.flush();
        self.ctl.bias.let_go(&*self.seg);
    }

    /// [`flush`](Self::flush) without blocking the thread: awaits until the blocks a push left
    /// in the stash are in their queues, then publishes and wakes parked consumers. Errors
    /// once the stream has ended (a stop may have ended the wait).
    pub async fn flush_async(&mut self) -> Result<(), FlowError> {
        std::future::poll_fn(|cx| self.poll_flushed(cx)).await
    }

    /// The poll form of [`flush_async`](Self::flush_async) (`Sink::poll_flush`).
    fn poll_flushed(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        self.check()?;
        if self.ctl.stashed() {
            match self.poll_drained(Some(cx.waker())) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(r) => r?,
            }
        }
        match self.poll_own(Some(cx.waker())) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(r) => r?,
        }
        // SAFETY: owned (see `poll_own`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        seg.flush();
        self.ctl.bias.let_go(&*self.seg);
        Poll::Ready(self.check())
    }

    /// How long a blocking wait parks between checks.
    fn park_timeout(&self) -> Duration {
        match self.wait {
            WaitStrategy::Block { timeout, .. } => timeout,
            _ => Duration::from_millis(1),
        }
    }

    // ---- internals: owning the segment
    //
    // The inlet owns its segment while its push window is open, it holds the lock (HELD) and
    // no editor waits (see `segment::Bias`). The lock may be released on another thread than
    // the one that took it (the inlet is `Send`): parking_lot's raw mutex has no owner.

    /// The slow path of a push: takes the lock or waits for an editor (backing off like an
    /// idle pipe thread), then waits for a stash to drain (D4). Returns owning the segment, or
    /// with the window closed on error.
    #[cold]
    #[inline(never)]
    fn own_push_slow(&mut self) -> Result<(), FlowError> {
        let mut idle = Idle::new();
        loop {
            let waker = idle.parks().then(|| self.thread_waker());
            match self.poll_own(waker.as_ref()) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Pending => {
                    self.wait_editor(&mut idle);
                    continue;
                }
            }
            if !self.ctl.stashed() {
                return Ok(());
            }
            // D4: no new input while a queue leaf holds a stash. Wait with the same backoff as
            // an idle pipe thread (exponential spin, a few yields, then parking with a waker
            // for `WaitStrategy::Block`), so a producer that outruns its consumers does not
            // poll their cursors back to back.
            // SAFETY: owned (see `poll_own`).
            let seg = unsafe { &mut *self.seg.data_ptr() };
            if seg.try_drain(waker.as_ref()) || seg.cancelled() {
                if let Err(e) = self.check() {
                    self.ctl.bias.exit();
                    return Err(e);
                }
                return Ok(());
            }
            // Before waiting: an editor may take the segment meanwhile. A parked thread also
            // waits on the driver slot, which every editor wakes when it releases the segment:
            // a stop seals nothing while a stash is pending (a drain stop pushes it later), so
            // only that wake ends the park before its timeout. Registered while the segment is
            // still owned, so no editor can come in between.
            if let Some(w) = &waker {
                self.ctl.driver.register(w);
            }
            self.ctl.bias.let_go(&*self.seg);
            idle.wait(self.wait);
        }
    }

    /// Makes the inlet the segment's owner (window open) if no editor is at work. Pending while
    /// one is, with `waker` (if any) registered to be woken when it finishes.
    fn poll_own(&mut self, waker: Option<&Waker>) -> Poll<Result<(), FlowError>> {
        loop {
            match self.ctl.bias.try_own(self.heavy, &*self.seg) {
                Own::Owned => return Poll::Ready(Ok(())),
                Own::Stopped => return Poll::Ready(Err(self.ctl.stop_error())),
                Own::Busy => {
                    let Some(w) = waker else {
                        return Poll::Pending;
                    };
                    self.ctl.driver.register(w);
                    if self.ctl.bias.busy() {
                        return Poll::Pending;
                    }
                }
            }
        }
    }

    /// [`poll_own`](Self::poll_own), waiting (with the inlet's backoff) while an editor works.
    fn own_blocking(&mut self) -> Result<(), FlowError> {
        let mut idle = Idle::new();
        loop {
            let waker = idle.parks().then(|| self.thread_waker());
            match self.poll_own(waker.as_ref()) {
                Poll::Ready(r) => return r,
                Poll::Pending => self.wait_editor(&mut idle),
            }
        }
    }

    /// After [`poll_own`](Self::poll_own) found an editor at work: waits with the inlet's
    /// backoff until it is done, reading only the flags. The push window stays closed
    /// meanwhile, so retries never hold up the editor's handshake (which waits for a closed
    /// window).
    fn wait_editor(&mut self, idle: &mut Idle) {
        self.ctl.assert_not_editor();
        loop {
            idle.wait(self.wait);
            if !self.ctl.bias.busy() {
                return;
            }
            if idle.parks() {
                // Registered before the last check ahead of parking: the editor wakes it when
                // it releases the segment.
                let w = self.thread_waker();
                self.ctl.driver.register(&w);
                if !self.ctl.bias.busy() {
                    return;
                }
            }
        }
    }

    /// Aborts the segment and reports the part, in one hold of the segment: a stop that asks
    /// for it meanwhile finds the part reported (the abort first), never an aborted segment
    /// left unreported, which a drain stop would report as a success.
    fn abort_inner(&mut self, reason: Reason) {
        if self.done {
            return;
        }
        if self.own_blocking().is_err() {
            // Stopped first.
            return self.abort_stopped(reason.clone(), FlowError::Aborted(reason));
        }
        // SAFETY: owned (see `own_blocking`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        match catch_unwind(AssertUnwindSafe(|| seg.abort(reason.clone()))) {
            Ok(()) => self.report_owned(Err(FlowError::Aborted(reason))),
            Err(payload) => {
                self.panicked_owned(&*payload);
            }
        }
    }

    /// The segment was stopped before the inlet could end its part, so the stop reports it.
    /// An abort stop has done so already. A drain stop still pushes the stashed blocks and
    /// reports once they are in: the inlet's abort (or panic) takes over from it instead,
    /// aborting the segment as `stop(Abort)` would (stashed blocks dropped, queues aborted) and
    /// reporting `error`. Takes the segment as an editor does: the inlet cannot own a stopped
    /// segment.
    fn abort_stopped(&mut self, reason: Reason, error: FlowError) {
        self.done = true;
        if !self.ctl.stopped_by_drain()
            || self.ctl.reported.load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let ctl = &*self.ctl;
        let completion = &*self.completion;
        let mut grave = AnySeg::graveyard(&*self.seg);
        AnySeg::with_locked(&*self.seg, ctl, &mut |s| {
            if ctl.reported.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            ctl.stop(Some(reason.clone()));
            let _ = catch_unwind(AssertUnwindSafe(|| s.abort(reason.clone())));
            let states =
                catch_unwind(AssertUnwindSafe(|| s.collect(&mut *grave))).unwrap_or_default();
            completion.finish(Err(error.clone()), states);
        });
        release_grave(grave);
    }

    #[inline]
    fn check(&self) -> Result<(), FlowError> {
        if self.done {
            Err(FlowError::Closed)
        } else if self.ctl.cancelled() {
            Err(FlowError::Cancelled(self.ctl.cancel_reason()))
        } else {
            Ok(())
        }
    }

    /// Pushes without waiting for a stash to drain (after `poll_ready`, and for
    /// `Sink::start_send`); waits only while an editor holds the segment.
    #[inline]
    fn push_now(&mut self, block: SharedBlock<T>) -> Result<(), Closed<T>> {
        if let Err(reason) = self.own_blocking() {
            return Err(Closed {
                block: Some(block),
                reason,
            });
        }
        // SAFETY: owned (see `own_blocking`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let r = catch_unwind(AssertUnwindSafe(|| seg.push_shared(block)));
        self.ctl.bias.exit();
        match r {
            Ok(()) => Ok(()),
            Err(payload) => Err(Closed {
                block: None,
                reason: self.panicked(&*payload),
            }),
        }
    }

    /// A push panicked (the inlet has closed its window since): aborts the segment and reports
    /// the panic, or lets it take over a drain stop that took the segment in between.
    #[cold]
    fn panicked(&mut self, payload: &(dyn Any + Send)) -> FlowError {
        if self.own_blocking().is_ok() {
            self.panicked_owned(payload)
        } else {
            // A stop took the segment after the panicking push.
            let e = self.panic_error(payload);
            self.abort_stopped(e.clone().into_reason(), e.clone());
            e
        }
    }

    /// [`panicked`](Self::panicked) while the inlet still owns the segment: aborts it and
    /// reports the panic before letting go, so a stop that asked for the segment meanwhile
    /// finds the part reported.
    #[cold]
    fn panicked_owned(&mut self, payload: &(dyn Any + Send)) -> FlowError {
        let e = self.panic_error(payload);
        // SAFETY: owned (this function's contract).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let reason = e.clone().into_reason();
        let _ = catch_unwind(AssertUnwindSafe(|| seg.abort(reason)));
        self.report_owned(Err(e.clone()));
        e
    }

    fn panic_error(&self, payload: &(dyn Any + Send)) -> FlowError {
        let node = self
            .ctl
            .panicked_node()
            .map(|id| self.ctl.node_name(id))
            .unwrap_or_else(|| self.name.clone());
        FlowError::Panicked {
            node,
            message: panic_message(payload),
        }
    }

    fn thread_waker(&mut self) -> Waker {
        let me = std::thread::current();
        match &self.waker {
            Some((id, w)) if *id == me.id() => w.clone(),
            _ => {
                let w = Waker::from(Arc::new(ThreadWake(me.clone())));
                self.waker = Some((me.id(), w.clone()));
                w
            }
        }
    }

    /// Ready once nothing is stashed (or every queue downstream has been cancelled): `Ok`; or
    /// with the stop's error once the segment was stopped (a stop may have dropped the stash).
    /// Lets go of the segment lock before reporting Pending: the caller is about to wait.
    fn poll_drained(&mut self, waker: Option<&Waker>) -> Poll<Result<(), FlowError>> {
        match self.poll_own(waker) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        // SAFETY: owned (see `poll_own`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let drained = seg.try_drain(waker) || seg.cancelled();
        self.ctl.bias.exit();
        if drained {
            Poll::Ready(Ok(()))
        } else if let Some(w) = waker {
            self.park_ready(w)
        } else {
            self.ctl.bias.let_go(&*self.seg);
            Poll::Pending
        }
    }

    fn close_inner(&mut self) -> Result<(), FlowError> {
        if self.done {
            return Err(FlowError::Closed);
        }
        if let Err(e) = self.own_blocking() {
            // A stop came first (it reports this part).
            self.done = true;
            return Err(e);
        }
        if let Some(result) = self.close_owned() {
            return result;
        }
        // The wait below would be for this thread's own edit (`own_blocking` checked already;
        // cheap).
        self.ctl.assert_not_editor();
        let timeout = self.park_timeout();
        block_on_poll(|cx| self.poll_closed(cx.waker()), timeout)
    }

    /// The first step of a close without blocking: owns the segment (Pending while an editor
    /// holds it), then [`close_owned`](Self::close_owned). `Some` once the close has ended
    /// (with the stop's error if a stop came first: the stop reports the part then).
    fn poll_close_start(&mut self, waker: &Waker) -> Poll<Option<Result<(), FlowError>>> {
        match self.poll_own(Some(waker)) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => {
                self.done = true;
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(Ok(())) => Poll::Ready(self.close_owned()),
        }
    }

    /// Runs `finish` down the tree while the inlet owns its segment. If that left nothing
    /// stashed (every queue is sealed behind its last block), reports the close in the same
    /// hold and returns its result, so a stop that asks for the segment meanwhile finds the
    /// part reported; a `finish` that panicked fails the inlet the same way. Otherwise closes
    /// the push window and returns `None`: the close ends once the stash has drained
    /// ([`poll_closed`](Self::poll_closed)).
    fn close_owned(&mut self) -> Option<Result<(), FlowError>> {
        // SAFETY: owned (this function's contract).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        match catch_unwind(AssertUnwindSafe(|| seg.finish_stashed())) {
            Ok(false) => {
                let result = self.closed_result();
                self.report_owned(result.clone());
                Some(result)
            }
            Ok(true) => {
                self.ctl.bias.exit();
                None
            }
            Err(payload) => Some(Err(self.panicked_owned(&*payload))),
        }
    }

    /// The end of a close whose `finish` left a stash: Ready once the stash has drained (or
    /// every queue downstream has been cancelled), reporting the close in the same hold of the
    /// segment (its result); or with the stop's error once a stop took the segment. A stop
    /// then reports the part: an abort drops the stash, a drain still delivers it and closes
    /// the queues. Lets go of the segment before reporting Pending.
    fn poll_closed(&mut self, waker: &Waker) -> Poll<Result<(), FlowError>> {
        let r = match self.poll_own(Some(waker)) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {
                // SAFETY: owned (see `poll_own`).
                let seg = unsafe { &mut *self.seg.data_ptr() };
                if seg.try_drain(Some(waker)) || seg.cancelled() {
                    let result = self.closed_result();
                    self.report_owned(result.clone());
                    return Poll::Ready(result);
                }
                self.ctl.bias.exit();
                self.park_ready(waker)
            }
        };
        if r.is_ready() {
            // Stopped: the stop reports the part.
            self.done = true;
        }
        r
    }

    /// A close's result: `Ok`, or `Cancelled` if every consumer downstream had gone.
    fn closed_result(&self) -> Result<(), FlowError> {
        match self.ctl.cancelled() {
            true => Err(FlowError::Cancelled(self.ctl.cancel_reason())),
            false => Ok(()),
        }
    }

    /// Reports the inlet's part with `result`, collecting its processors' states, and lets go
    /// of the segment. The inlet owns its segment (window open), in the same hold in which it
    /// ended the stream (an abort, a panic, a close once nothing is stashed): a stop that asks
    /// for the segment meanwhile finds the part reported, and never an ended segment whose
    /// end nobody reports (a drain stop would report it as a success).
    ///
    /// Once a stop has taken the segment the inlet never owns it again, and only editors
    /// report it: an abort stop at once, a drain stop once the stashed blocks are in their
    /// queues (or the inlet's own abort or panic, see [`abort_stopped`](Self::abort_stopped)).
    /// So exactly one party reports, always with the states, and a drain is never cut short by
    /// an inlet that reports first.
    fn report_owned(&mut self, result: Result<(), FlowError>) {
        self.done = true;
        // Owned, so not stopped: no editor has reported (they report only stopped segments).
        if self
            .ctl
            .reported
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.ctl.bias.let_go(&*self.seg);
            return;
        }
        // SAFETY: owned (see `own_blocking`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        seg.flush();
        let collected = catch_unwind(AssertUnwindSafe(|| seg.collect()));
        self.ctl.bias.let_go(&*self.seg);
        let states = match collected {
            Ok((states, tree)) => {
                tree.release();
                states
            }
            Err(_) => Vec::new(),
        };
        self.completion.finish(result, states);
    }
}

impl Inlet<Buf> {
    /// The pool this inlet's blocks come from (`None` for an inlet made by
    /// [`Graph::inlet`](super::Graph::inlet)).
    pub fn pool(&self) -> Option<&BlockPool> {
        self.pool.as_ref()
    }

    fn pool_or_panic(&self) -> BlockPool {
        self.pool
            .clone()
            .expect("Inlet::alloc: the inlet has no pool (build it with Graph::inlet_with_pool)")
    }

    /// A free block from the inlet's pool, or `None` if every block is out (or the stream has
    /// ended). Never waits. When the pool is empty it first makes every block the inlet pushed
    /// visible and drops the blocks every subscriber has passed (see
    /// [`alloc_blocking`](Self::alloc_blocking)), then tries once more.
    ///
    /// Panics if the inlet has no pool.
    pub fn try_alloc(&mut self) -> Option<WritableBlock<Buf>> {
        let pool = self.pool_or_panic();
        if let Some(block) = pool.try_take() {
            return Some(block);
        }
        pool.note_wait();
        if self.check().is_err() {
            return None;
        }
        if let Poll::Ready(Err(_)) = self.release_blocks(None) {
            return None;
        }
        // Releasing may have found the stream cancelled (its last consumer left).
        if self.check().is_err() {
            return None;
        }
        pool.try_take()
    }

    /// A free block from the inlet's pool, waiting (per [`set_wait`](Inlet::set_wait)) while
    /// every block is out. Errors once the stream has ended.
    ///
    /// Before it waits the inlet flushes ([`flush`](Inlet::flush): every block it pushed is
    /// visible and parked consumers are woken), drops the blocks every subscriber of its queues
    /// has passed (in-place queues keep them in their slots until the producer writes again),
    /// pushes stashed blocks if there is room, and lets go of its segment lock. So its
    /// consumers never wait on blocks the waiting producer holds back (E5), and a pool that
    /// passes [`BuildError::PoolTooSmall`](super::BuildError::PoolTooSmall) always refills
    /// (within what that check counts, which it states).
    ///
    /// Panics if the inlet has no pool.
    pub fn alloc_blocking(&mut self) -> Result<WritableBlock<Buf>, FlowError> {
        let pool = self.pool_or_panic();
        if let Some(block) = pool.try_take() {
            return Ok(block);
        }
        pool.note_wait();
        // This call's entry in the pool (the inlet's, if a `poll_alloc` left one), removed
        // whichever way the call ends.
        let mut entry = Registration::new(&pool, std::mem::take(&mut self.pool_wait));
        let mut idle = Idle::new();
        loop {
            self.check()?;
            let waker = idle.parks().then(|| self.thread_waker());
            match self.release_blocks(waker.as_ref()) {
                Poll::Ready(Err(e)) => return Err(e),
                // An editor holds the segment: it wakes the waker when it is done.
                Poll::Pending => self.ctl.assert_not_editor(),
                Poll::Ready(Ok(())) => {}
            }
            // Releasing may have found the stream cancelled (its last consumer left; that
            // departure wakes the waker registered with the queues).
            self.check()?;
            let ready = match &waker {
                Some(w) => pool.poll_take(&mut Context::from_waker(w), Some(&mut entry.key)),
                None => pool.try_take().map_or(Poll::Pending, Poll::Ready),
            };
            if let Poll::Ready(block) = ready {
                return Ok(block);
            }
            if let Some(w) = &waker {
                // Only a returning block wakes the pool's waiters: a stop must end the park too
                // (as `poll_alloc` does through `park_ready`).
                self.watch_stop(w)?;
            }
            idle.wait(self.wait);
        }
    }

    /// A free block from the inlet's pool, or `Pending` with `cx` registered to be woken when
    /// one may be free (as [`alloc_blocking`](Self::alloc_blocking) prepares before it
    /// waits). Errors once the stream has ended.
    ///
    /// The inlet keeps one registration in its pool, updated when it is polled again with
    /// another waker. One left when the caller stops polling lasts until a returning block
    /// wakes it or the inlet drops ([`alloc_async`](Self::alloc_async) removes it when its
    /// future is dropped).
    ///
    /// Panics if the inlet has no pool.
    pub fn poll_alloc(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<WritableBlock<Buf>, FlowError>> {
        let pool = self.pool_or_panic();
        if let Some(block) = pool.try_take() {
            return Poll::Ready(Ok(block));
        }
        self.check()?;
        if let Poll::Ready(Err(e)) = self.release_blocks(Some(cx.waker())) {
            return Poll::Ready(Err(e));
        }
        // Releasing may have found the stream cancelled (its last consumer left).
        self.check()?;
        match pool.poll_take(cx, Some(&mut self.pool_wait)) {
            Poll::Ready(block) => Poll::Ready(Ok(block)),
            Poll::Pending => {
                pool.note_wait();
                // Only a returning block wakes the pool's waiters: a stop must wake the task
                // too (`park_ready`). A departure of the last consumer wakes it through the
                // queues (`release_blocks` registered it there).
                match self.park_ready::<()>(cx.waker()) {
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    _ => Poll::Pending,
                }
            }
        }
    }

    /// A free block from the inlet's pool, awaiting one while every block is out (see
    /// [`poll_alloc`](Self::poll_alloc)). The future removes the inlet's registration in the
    /// pool when it is dropped, also before it completes (a `select!` or a timeout).
    ///
    /// Panics if the inlet has no pool.
    pub async fn alloc_async(&mut self) -> Result<WritableBlock<Buf>, FlowError> {
        let wait = AllocWait(self);
        std::future::poll_fn(|cx| wait.0.poll_alloc(cx)).await
    }

    /// Before waiting for the pool: flush, drop passed blocks from in-place queue slots, push
    /// stashed blocks if there is room (registering `waker` on the full queues if not), and
    /// let go of the segment. Pending (with `waker` registered) while an editor holds the
    /// segment; never waits.
    fn release_blocks(&mut self, waker: Option<&Waker>) -> Poll<Result<(), FlowError>> {
        match self.poll_own(waker) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        // SAFETY: owned (see `poll_own`).
        let seg = unsafe { &mut *self.seg.data_ptr() };
        let r = catch_unwind(AssertUnwindSafe(|| {
            if seg.stashed() {
                seg.try_drain(waker);
            }
            seg.reclaim(waker);
            seg.flush();
        }));
        self.ctl.bias.let_go(&*self.seg);
        match r {
            Ok(()) => Poll::Ready(Ok(())),
            Err(payload) => Poll::Ready(Err(self.panicked(&*payload))),
        }
    }
}

/// [`Inlet::alloc_async`]'s hold on its inlet: removes the inlet's registration in its pool
/// when the future ends or is dropped.
struct AllocWait<'a>(&'a mut Inlet<Buf>);

impl Drop for AllocWait<'_> {
    fn drop(&mut self) {
        let inlet = &mut *self.0;
        if let Some(pool) = &inlet.pool {
            pool.forget(&mut inlet.pool_wait);
        }
    }
}

/// An inlet whose block type is erased, as [`RunningGraph`] keeps the untaken ones.
pub(crate) trait ErasedInlet: Send {
    /// Ends the stream with an abort (see [`Inlet::abort`]).
    fn abort_erased(&mut self, reason: Reason);
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send>;
}

impl<T: Item> ErasedInlet for Inlet<T> {
    fn abort_erased(&mut self, reason: Reason) {
        self.abort_inner(reason);
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

impl<T: Item> Drop for Inlet<T> {
    fn drop(&mut self) {
        if let Some(pool) = &self.pool {
            pool.forget(&mut self.pool_wait);
        }
        if self.done {
            return;
        }
        if self.ctl.is_editor() {
            // Dropped by the editor of its own segment inside the edit (a `with_processor`
            // closure that owned it, also while a blocking call's panic unwinds it): closing
            // or aborting here would wait for that edit, i.e. for itself. The edit aborts it
            // once it has released the segment. Never panics here.
            self.hand_to_editor();
            return;
        }
        if std::thread::panicking() {
            // The producing thread is unwinding: what it pushed is not a complete stream, so
            // downstream must not run `finish` and report success on it. Closing would also
            // wait for stashed blocks to drain, which can hang the unwind (for example on an
            // outlet the same thread held and will never read).
            self.abort_inner(Reason::msg(
                "the inlet was dropped while its thread panicked",
            ));
        } else {
            let _ = self.close_inner();
        }
    }
}

impl<T: Item> Inlet<T> {
    /// See [`SegCtl::adopt_orphan`]: moves what the inlet needs to end its part into a new
    /// inlet the edit aborts.
    #[cold]
    fn hand_to_editor(&mut self) {
        self.done = true;
        let orphan = Inlet {
            seg: Arc::clone(&self.seg),
            ctl: Arc::clone(&self.ctl),
            completion: Arc::clone(&self.completion),
            name: std::mem::take(&mut self.name),
            wait: self.wait,
            done: false,
            heavy: self.heavy,
            waker: None,
            pool: self.pool.take(),
            pool_wait: WaitKey::default(),
            close_started: self.close_started,
        };
        self.ctl.adopt_orphan(
            Box::new(orphan),
            Reason::msg("the inlet was dropped inside a runtime edit of its own segment"),
        );
    }
}

impl<T: Item> fmt::Debug for Inlet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inlet")
            .field("name", &self.name)
            .field("done", &self.done)
            .finish()
    }
}

#[cfg(feature = "futures")]
impl<T: Item> futures_sink::Sink<T> for Inlet<T> {
    type Error = FlowError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        Inlet::poll_ready(self.get_mut(), cx)
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), FlowError> {
        self.get_mut()
            .push_now(SharedBlock::new(item))
            .map_err(|c| c.reason)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        // Flushed means: nothing left in a stash, and every consumer that is parked on a
        // partial wake batch woken, so it sees what was sent. (Publishing alone does not wake
        // it; with `Sink::send` it would otherwise wait for its park timeout, or forever on an
        // executor without one.)
        self.get_mut().poll_flushed(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(Ok(()));
        }
        if !this.close_started {
            match this.poll_close_start(cx.waker()) {
                Poll::Pending => return Poll::Pending,
                // Closed (reported), a stop came first (it reports this part), or `finish`
                // panicked (reported).
                Poll::Ready(Some(result)) => return Poll::Ready(result),
                // `finish` left a stash: polled until it drains.
                Poll::Ready(None) => this.close_started = true,
            }
        }
        this.poll_closed(cx.waker())
    }
}

// ===================================================================================== outlet

/// Where the application takes blocks out of a graph: a subscriber of a queue.
///
/// Blocks arrive in order. When the outlet is the queue's only subscriber they are moved out
/// of the queue (no reference count touched); otherwise each is a shared reference. Dropping
/// the outlet leaves the queue; once every subscriber of a queue has left, its producer is
/// cancelled.
pub struct Outlet<T: Item> {
    reader: Option<Reader<T>>,
    end: Option<End>,
}

impl<T: Item> Outlet<T> {
    pub(crate) fn new(mut reader: Reader<T>) -> Self {
        reader.set_wake_batch(1);
        Self {
            reader: Some(reader),
            end: None,
        }
    }

    /// The next block, waiting (parking the thread) until one arrives. `Err(Closed)` once the
    /// stream closed and every block was received; `Err(Aborted)` if it was aborted. Blocking:
    /// inside a task use [`next`](Self::next).
    pub fn recv(&mut self) -> Result<SharedBlock<T>, FlowError> {
        block_on_poll(|cx| self.poll_recv(cx), Duration::from_millis(10))
    }

    /// The next block if one is waiting (`Ok(None)` if not). Never waits.
    pub fn try_recv(&mut self) -> Result<Option<SharedBlock<T>>, FlowError> {
        if let Some(end) = &self.end {
            return Err(end_error(end));
        }
        let Some(reader) = self.reader.as_mut() else {
            return Err(FlowError::Closed);
        };
        let mut got = None;
        match reader.try_batch(1, |input| {
            got = Some(input.into_shared());
            std::ops::ControlFlow::Break(())
        }) {
            Batch::Items(_) => Ok(got),
            Batch::Empty => Ok(None),
            Batch::Ended(end) => {
                let e = end_error(&end);
                self.end = Some(end);
                self.reader = None;
                Err(e)
            }
        }
    }

    /// The next block: `None` once the stream closed, `Some(Err)` if it was aborted.
    pub async fn next(&mut self) -> Option<Result<SharedBlock<T>, FlowError>> {
        std::future::poll_fn(|cx| self.poll_next_item(cx)).await
    }

    /// The poll form of [`recv`](Self::recv).
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<T>, FlowError>> {
        match self.try_recv() {
            Ok(Some(b)) => return Poll::Ready(Ok(b)),
            Err(e) => return Poll::Ready(Err(e)),
            Ok(None) => {}
        }
        let Some(reader) = self.reader.as_mut() else {
            return Poll::Ready(Err(FlowError::Closed));
        };
        let mut got = None;
        match reader.poll_batch(cx, 1, |input| {
            got = Some(input.into_shared());
            std::ops::ControlFlow::Break(())
        }) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Batch::Items(_)) => Poll::Ready(Ok(got.expect("one item"))),
            Poll::Ready(Batch::Empty) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Batch::Ended(end)) => {
                let e = end_error(&end);
                self.end = Some(end);
                self.reader = None;
                Poll::Ready(Err(e))
            }
        }
    }

    fn poll_next_item(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<SharedBlock<T>, FlowError>>> {
        match self.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(b)) => Poll::Ready(Some(Ok(b))),
            Poll::Ready(Err(FlowError::Closed)) => Poll::Ready(None),
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
        }
    }

    /// How the stream ended, once it has.
    pub fn end(&self) -> Option<&End> {
        self.end.as_ref()
    }

    /// Leaves the queue now, giving a reason (combined into the producer's cancel reason).
    pub fn cancel(mut self, reason: Reason) {
        if let Some(r) = self.reader.take() {
            r.leave(reason);
        }
    }
}

fn end_error(end: &End) -> FlowError {
    match end {
        End::Close => FlowError::Closed,
        End::Abort(r) => FlowError::Aborted(r.clone()),
    }
}

impl<T: Item> Drop for Outlet<T> {
    fn drop(&mut self) {
        if let Some(r) = self.reader.take() {
            r.leave(Reason::msg("outlet dropped"));
        }
    }
}

impl<T: Item> fmt::Debug for Outlet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Outlet").field("end", &self.end).finish()
    }
}

#[cfg(feature = "futures")]
impl<T: Item> futures_core::Stream for Outlet<T> {
    type Item = Result<SharedBlock<T>, FlowError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_next_item(cx)
    }
}

// ===================================================================================== running

/// A started graph. Take its inlets and outlets, then [`wait`](Self::wait) (or `.await`) for
/// it to end. Inlets and outlets not taken by then are closed and dropped.
pub struct RunningGraph {
    pub(crate) inlets: HashMap<u64, Box<dyn ErasedInlet>>,
    pub(crate) outlets: HashMap<u64, Box<dyn Any + Send>>,
    pub(crate) completion: Arc<Completion>,
    pub(crate) core: Arc<GraphCore>,
}

impl RunningGraph {
    /// Takes the inlet. Panics if it was taken already or belongs to another graph.
    pub fn inlet<T: Item>(&mut self, inlet: InletRef<T>) -> Inlet<T> {
        let any = self
            .inlets
            .remove(&inlet.id())
            .expect("inlet already taken or from another graph");
        *any.into_any().downcast::<Inlet<T>>().expect("inlet type")
    }

    /// Takes the outlet. Panics if it was taken already or belongs to another graph.
    pub fn outlet<T: Item>(&mut self, outlet: OutletRef<T>) -> Outlet<T> {
        let any = self
            .outlets
            .remove(&outlet.id())
            .expect("outlet already taken or from another graph");
        *any.downcast::<Outlet<T>>().expect("outlet type")
    }

    /// A cloneable handle for editing the graph while it runs (see [`GraphHandle`]); it
    /// outlives `wait`'s borrow.
    pub fn handle(&self) -> GraphHandle {
        GraphHandle::new(Arc::clone(&self.core))
    }

    /// True once every pipe and inlet has finished.
    pub fn is_finished(&self) -> bool {
        self.completion.is_done()
    }

    /// Blocks until every pipe and inlet has finished. `Ok` with the final processor states
    /// and queue statistics, or the most significant error (a panic or processor error over
    /// an abort over a cancellation).
    ///
    /// Inlets and outlets not taken are closed and dropped first. One you took must be closed
    /// (or dropped) by then, or this waits for it forever; an outlet you took and still hold
    /// must keep being drained (by another thread), or backpressure stops the graph. Do not
    /// call this on an async runtime's thread: `.await` the graph instead.
    pub fn wait(mut self) -> Result<Report, FlowError> {
        self.release_endpoints();
        self.completion.wait();
        Report::from_completion(&self.completion)
    }

    fn release_endpoints(&mut self) {
        // Closes untaken inlets (an inlet closes on drop) and leaves untaken outlets.
        self.inlets.clear();
        self.outlets.clear();
    }
}

impl IntoFuture for RunningGraph {
    type Output = Result<Report, FlowError>;
    type IntoFuture = WaitGraph;

    fn into_future(mut self) -> WaitGraph {
        self.release_endpoints();
        WaitGraph {
            completion: Arc::clone(&self.completion),
            key: None,
        }
    }
}

/// The future of a running graph's end (`running_graph.await`).
pub struct WaitGraph {
    completion: Arc<Completion>,
    /// This future's entry among the completion's waiters.
    key: Option<u64>,
}

impl Future for WaitGraph {
    type Output = Result<Report, FlowError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.completion.poll_done(cx, &mut this.key) {
            Poll::Ready(()) => Poll::Ready(Report::from_completion(&this.completion)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for WaitGraph {
    fn drop(&mut self) {
        self.completion.forget(&mut self.key);
    }
}

/// What a finished graph leaves behind: each processor's (and device's) final state, each
/// queue's statistics, each lossy tap's counts and each device's statistics.
pub struct Report {
    states: HashMap<u64, Box<dyn Any + Send>>,
    queues: HashMap<u64, QueueStats>,
    edges: HashMap<u64, EdgeStats>,
    devices: HashMap<u64, DeviceStats>,
}

impl Report {
    pub(crate) fn from_completion(c: &Completion) -> Result<Report, FlowError> {
        let outcome = c.take();
        match outcome.error {
            Some(e) => Err(e),
            None => Ok(Report {
                states: outcome.states,
                queues: outcome.queues,
                edges: outcome.taps,
                devices: outcome.devices,
            }),
        }
    }

    /// A lossy tap's counts ([`TeePolicy::Lossy`](super::TeePolicy::Lossy)): blocks delivered
    /// to its side queue and blocks dropped because it was full. `None` for an edge that is
    /// not a lossy tap. Includes taps attached at runtime (by the edge of the subscription
    /// they were attached with).
    pub fn edge<T>(&self, edge: &EdgeRef<T>) -> Option<EdgeStats> {
        self.edges.get(&edge.id()).copied()
    }

    /// A device's statistics (jobs, blocks, flushes, most jobs and blocks in flight).
    pub fn device<D: Device>(&self, device: &DeviceRef<D>) -> Option<DeviceStats> {
        self.devices.get(&device.id()).copied()
    }

    /// Moves a device out of the report (`None` if taken already, or if its stage could not
    /// hand it back: a panic, or jobs still in flight when it stopped).
    pub fn take_device<D: Device>(&mut self, device: DeviceRef<D>) -> Option<D> {
        self.states
            .remove(&device.id())
            .and_then(|b| b.downcast::<D>().ok())
            .map(|b| *b)
    }

    /// Moves a processor out of the report (`None` if taken already, or if it was lost to a
    /// panic). Includes processors inserted at runtime (by the handle the edit returned).
    pub fn take<P: Processor>(&mut self, node: NodeRef<P>) -> Option<P> {
        self.states
            .remove(&node.id())
            .and_then(|b| b.downcast::<P>().ok())
            .map(|b| *b)
    }

    /// Moves an async processor out of the report.
    pub fn take_async<P: AsyncProcessor>(&mut self, node: AsyncRef<P>) -> Option<P> {
        self.states
            .remove(&node.id())
            .and_then(|b| b.downcast::<P>().ok())
            .map(|b| *b)
    }

    /// A queue's statistics (peak bytes and blocks in flight, producer waits, subscriber
    /// wakes).
    pub fn queue<T>(&self, queue: QueueRef<T>) -> Option<QueueStats> {
        self.queues.get(&queue.id()).copied()
    }
}

impl fmt::Debug for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Report")
            .field("processors", &self.states.len())
            .field("queues", &self.queues)
            .field("edges", &self.edges)
            .field("devices", &self.devices)
            .finish()
    }
}
