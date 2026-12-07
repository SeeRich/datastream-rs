//! Pipes: the unit an executor runs.
//!
//! A pipe is a fused segment plus the *head* that feeds it: a queue subscription (a sync
//! processor reading a queue), an async processor (reading a queue, with the sync processors
//! after it fused into its tail; its `process` future for each block is polled in place, under
//! the tail's lock, so what it emits runs through the tail at once), a merge (several queues
//! read in a fair round-robin, one batch per input per turn) or a device stage (see
//! [`device`](super::device)). Inlets are one more kind of head: their segment runs inline on
//! the thread that pushes, so they need no pipe (see [`Inlet`](super::Inlet)).
//!
//! The executor-facing surface is three methods. [`Pipe::try_run`] never registers a waker
//! (spin executors), [`Pipe::poll_run`] registers the context's waker before reporting
//! [`Step::Wait`] (async executors), and [`Pipe::run_blocking`] drives the pipe to completion
//! on the current thread (thread executors). Each call processes at most `budget` input
//! blocks under one segment lock and costs one virtual call to the head.
//!
//! A pipe reports its result exactly once: when it finishes, when a processor panics (caught
//! once per call), or when it is dropped unfinished (an executor shutting down), so
//! `RunningGraph::wait` never hangs on a pipe that cannot run any more.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::mem::MaybeUninit;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};

use super::device::{DeviceCell, DeviceStats};
use super::queue::{Batch, EdgeStats, Reader, StatsHandle};
use super::segment::{
    release, AsyncEmitter, AsyncProcessor, Ctl, Handback, HandbackReq, LeafKind, LeafOp, SegCtl,
    SegRef, Segment, TapCell, HEADOP, INTERRUPT, LOCKREQ_MASK, STASH_MASK, STOPPED,
};
use super::{End, FlowError, Input, Item, QueueStats, Reason};
use crate::WaitStrategy;

/// Identifies a pipe within its graph (its head node's id).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PipeId(pub u64);

/// What one call to [`Pipe::try_run`] or [`Pipe::poll_run`] achieved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// The budget ran out with more input possibly waiting. Call again soon (an async
    /// executor wakes its own task and returns `Pending`, to let other tasks run).
    Yield,
    /// Nothing to do: no input, or downstream full. From `poll_run` the context's waker is
    /// registered and will be woken when that changes; from `try_run` nothing is registered.
    Wait,
    /// The pipe has finished and reported its result. Do not call it again.
    Done,
}

/// The unit an [`Executor`](super::Executor) runs: a fused segment and its head.
///
/// Send it anywhere; run it from one thread or task at a time. Dropping an unfinished pipe
/// aborts its downstream, cancels its upstream and reports the pipe as failed.
pub struct Pipe {
    id: PipeId,
    name: String,
    head: Option<Box<dyn Head>>,
    completion: Arc<Completion>,
    blocking: bool,
    reactor: Option<&'static str>,
    /// The last run call processed at least one input block.
    progressed: bool,
}

impl Pipe {
    pub(crate) fn new(
        id: PipeId,
        name: String,
        head: Box<dyn Head>,
        completion: Arc<Completion>,
        blocking: bool,
        reactor: Option<&'static str>,
    ) -> Self {
        Self {
            id,
            name,
            head: Some(head),
            completion,
            blocking,
            reactor,
            progressed: false,
        }
    }

    /// The pipe's id (its head node's).
    pub fn id(&self) -> PipeId {
        self.id
    }

    /// The head node's name (thread names, error reports).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The graph marked a node of this pipe as making blocking calls
    /// ([`Graph::blocking`](super::Graph::blocking)): run it on a thread of its own (Tokio
    /// executors use `spawn_blocking`).
    pub fn is_blocking(&self) -> bool {
        self.blocking
    }

    /// The async runtime whose timers or I/O this pipe's processors use, if any
    /// ([`AsyncProcessor::REACTOR`]).
    pub fn reactor(&self) -> Option<&'static str> {
        self.reactor
    }

    /// The wake batch the pipe's queue subscription uses when it parks: the producer wakes it
    /// once this many blocks are waiting (or when the producer goes idle). Executors with a park
    /// timeout keep the queue's (the default); executors without one must use 1, so a
    /// trickling producer never leaves blocks waiting, and because only a batch of 1 makes the
    /// subscription *eager*: every publish to its queue then checks for sleepers with a fence.
    /// A larger batch skips that fence, so the publish that fills the batch may miss a
    /// subscriber that is parking at that moment, which then relies on a later publish, a
    /// flush or its park timeout. Call this in [`Executor::spawn`](super::Executor::spawn),
    /// before the graph's producers start; a switch to 1 made while the producer publishes may
    /// miss one wakeup until the producer's next publish, flush or close. An executor without
    /// a park timeout that wants larger batches calls [`set_no_timeout`](Self::set_no_timeout)
    /// first instead.
    pub fn set_wake_batch(&mut self, n: usize) {
        if let Some(head) = &mut self.head {
            head.set_wake_batch(n.max(1));
        }
    }

    /// Marks the pipe's subscription as parking without a timeout backstop (an executor whose
    /// tasks wait only for their waker, like the in-crate [`Tokio`](super::Tokio) executor).
    /// That keeps it *eager* with any wake batch: every publish to its queue checks for
    /// sleepers with a fence, so the publish that fills its batch always wakes it, and such an
    /// executor may then use a wake batch above 1 ([`set_wake_batch`](Self::set_wake_batch))
    /// to be woken less often. Call it in [`Executor::spawn`](super::Executor::spawn), before
    /// the graph's producers start and before `set_wake_batch`, so the subscription is never
    /// counted lazy in between. It cannot be undone.
    pub fn set_no_timeout(&mut self) {
        if let Some(head) = &mut self.head {
            head.set_no_timeout();
        }
    }

    /// How long the pipe would like its executor to keep calling [`try_run`](Self::try_run)
    /// after it reported [`Step::Wait`], before it registers a waker and parks: a device stage
    /// with jobs in flight returns its device's spin budget ([`Device::spin`]), since parking on
    /// every completion costs a wakeup round trip per job (E6). `None`: no preference.
    ///
    /// [`Device::spin`]: super::Device::spin
    pub fn spin_hint(&self) -> Option<Duration> {
        self.head.as_ref().and_then(|h| h.spin_hint())
    }

    /// Runs up to `budget` input blocks without registering any waker. Never waits.
    pub fn try_run(&mut self, budget: usize) -> Step {
        let mut cx = Context::from_waker(try_waker());
        self.step(&mut cx, budget)
    }

    /// Runs up to `budget` input blocks. Before returning [`Step::Wait`] it registers `cx`
    /// where it is blocked (input queue or a full output queue). Never waits.
    pub fn poll_run(&mut self, cx: &mut Context<'_>, budget: usize) -> Step {
        self.step(cx, budget)
    }

    /// Runs the pipe to completion on the current thread. When idle it spins, yields, sleeps
    /// or parks per `wait`; parked threads are woken by the producer (input) or the consumers
    /// (output room), or by the timeout of [`WaitStrategy::Block`].
    pub fn run_blocking(&mut self, wait: WaitStrategy, budget: usize) {
        let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut idle = Idle::new();
        loop {
            let step = match wait {
                WaitStrategy::Block { .. } if idle.parks() => self.poll_run(&mut cx, budget),
                _ => self.try_run(budget),
            };
            match step {
                Step::Done => return,
                Step::Yield => idle.reset(),
                Step::Wait => {
                    if self.progressed {
                        idle.reset();
                    }
                    match self.spin_hint() {
                        Some(spin) if !spin.is_zero() => idle.wait_spinning(wait, spin),
                        _ => idle.wait(wait),
                    }
                }
            }
        }
    }

    fn step(&mut self, cx: &mut Context<'_>, budget: usize) -> Step {
        let Some(head) = self.head.as_mut() else {
            return Step::Done;
        };
        let budget = budget.max(1);
        match catch_unwind(AssertUnwindSafe(|| head.poll(cx, budget))) {
            Ok(HeadStep::Yield) => {
                self.progressed = true;
                Step::Yield
            }
            Ok(HeadStep::Wait { progressed }) => {
                self.progressed = progressed;
                Step::Wait
            }
            Ok(HeadStep::Done(result)) => {
                self.complete(result);
                Step::Done
            }
            Err(payload) => {
                let error = FlowError::Panicked {
                    node: head.panicked_node().unwrap_or_else(|| self.name.clone()),
                    message: panic_message(&*payload),
                };
                let _ = catch_unwind(AssertUnwindSafe(|| head.fail(&error)));
                self.complete(Err(error));
                Step::Done
            }
        }
    }

    fn complete(&mut self, result: Result<(), FlowError>) {
        if let Some(mut head) = self.head.take() {
            let states = catch_unwind(AssertUnwindSafe(|| head.collect())).unwrap_or_default();
            // A processor's Drop may panic too; the result must still be reported.
            let _ = catch_unwind(AssertUnwindSafe(move || drop(head)));
            // Before `finish`: the topology may forget this pipe's segment from now on.
            self.completion.pipe_done(self.id.0);
            self.completion.finish(result, states);
        }
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        if let Some(head) = self.head.as_mut() {
            let error = FlowError::Aborted(Reason::msg(format!(
                "pipe {} was dropped before it finished",
                self.name
            )));
            let _ = catch_unwind(AssertUnwindSafe(|| head.fail(&error)));
            self.complete(Err(error));
        }
    }
}

impl std::fmt::Debug for Pipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pipe")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("blocking", &self.blocking)
            .field("reactor", &self.reactor)
            .finish()
    }
}

pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

/// How an idle pipe thread backs off: spin, then yield, then park (for
/// [`WaitStrategy::Block`]). Any progress resets it (see [`Pipe::run_blocking`]), so a pipe
/// that is merely faster than its producer keeps spinning on a hot queue instead of parking
/// and paying for a futex wake on every block, while a pipe whose input really went quiet
/// parks after a few microseconds of spinning and four yields.
pub(crate) struct Idle {
    step: u32,
    yields: u32,
    parks: bool,
    /// When the pipe went idle, for [`wait_spinning`](Self::wait_spinning).
    since: Option<Instant>,
}

/// Spin steps before yielding: step `k` spins `2^min(k, 6)` pauses, so 7 steps are 127
/// pauses (crossbeam's `Backoff` uses the same schedule).
const SPIN_STEPS: u32 = 7;
/// `yield_now` calls before a [`WaitStrategy::Block`] pipe parks.
const YIELDS: u32 = 4;

impl Idle {
    pub(crate) fn new() -> Self {
        Self {
            step: 0,
            yields: 0,
            parks: false,
            since: None,
        }
    }

    #[inline]
    fn reset(&mut self) {
        self.step = 0;
        self.yields = 0;
        self.parks = false;
        self.since = None;
    }

    /// [`wait`](Self::wait), after spinning (no yield, no park) for up to `spin` since the
    /// pipe went idle: for a pipe that expects its input soon (a device with jobs in flight).
    pub(crate) fn wait_spinning(&mut self, wait: WaitStrategy, spin: Duration) {
        let since = *self.since.get_or_insert_with(Instant::now);
        if !self.parks && since.elapsed() < spin {
            std::hint::spin_loop();
        } else {
            self.wait(wait);
        }
    }

    #[inline]
    pub(crate) fn parks(&self) -> bool {
        self.parks
    }

    pub(crate) fn wait(&mut self, wait: WaitStrategy) {
        match wait {
            WaitStrategy::Spin => std::hint::spin_loop(),
            WaitStrategy::Sleep(d) => std::thread::sleep(d),
            WaitStrategy::Yield => {
                if self.step < SPIN_STEPS {
                    self.spin();
                } else {
                    std::thread::yield_now();
                }
            }
            WaitStrategy::Block { timeout, .. } => {
                if self.parks {
                    std::thread::park_timeout(timeout);
                } else if self.step < SPIN_STEPS {
                    self.spin();
                } else if self.yields < YIELDS {
                    self.yields += 1;
                    std::thread::yield_now();
                } else {
                    self.parks = true;
                }
            }
        }
    }

    #[inline]
    fn spin(&mut self) {
        for _ in 0..1u32 << self.step.min(6) {
            std::hint::spin_loop();
        }
        self.step += 1;
    }
}

/// Wakes a parked thread.
pub(crate) struct ThreadWake(pub(crate) std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// A waker that does nothing, recognisable by its data pointer (the address of a static):
/// heads polled with it run in "try" mode and register nothing. It allocates nothing, so leak
/// checkers have nothing to report.
pub(crate) fn try_waker() -> &'static Waker {
    static ID: u8 = 0;
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
    fn clone(data: *const ()) -> RawWaker {
        RawWaker::new(data, &VTABLE)
    }
    fn noop(_: *const ()) {}
    static WAKER: OnceLock<Waker> = OnceLock::new();
    WAKER.get_or_init(|| {
        // SAFETY: the vtable's functions are no-ops (clone hands out the same static pointer),
        // so the RawWaker contract (thread safety, clone/wake/drop consistency) holds
        // trivially.
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::addr_of!(ID).cast(), &VTABLE)) }
    })
}

/// True for the context `try_run` polls with: never register wakers there.
#[inline]
pub(crate) fn is_try(cx: &Context<'_>) -> bool {
    std::ptr::eq(cx.waker().data(), try_waker().data())
}

/// Blocks the current thread until `poll` is ready, parking between polls.
pub(crate) fn block_on_poll<R>(
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<R>,
    timeout: Duration,
) -> R {
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(r) = poll(&mut cx) {
            return r;
        }
        std::thread::park_timeout(timeout);
    }
}

// ===================================================================================== heads

pub(crate) enum HeadStep {
    Yield,
    /// Nothing more to do now; `progressed` if this call processed input before running out.
    Wait {
        progressed: bool,
    },
    Done(Result<(), FlowError>),
}

/// What feeds a segment: a queue subscription, an async processor, a merge of several
/// subscriptions, or a device. Internal, so that new kinds of head do not change `Pipe`.
pub(crate) trait Head: Send {
    /// Runs up to `budget` input blocks (see [`Pipe::poll_run`]; `is_try(cx)` means register
    /// nothing).
    fn poll(&mut self, cx: &mut Context<'_>, budget: usize) -> HeadStep;
    /// After a panic or when dropped unfinished: abort downstream, cancel upstream.
    fn fail(&mut self, error: &FlowError);
    /// The node a caught panic came from.
    fn panicked_node(&self) -> Option<String>;
    /// Final processor states, once finished.
    fn collect(&mut self) -> Vec<(u64, Box<dyn Any + Send>)>;
    fn set_wake_batch(&mut self, n: usize);
    /// The head's subscription parks without a timeout: keep it eager (see
    /// [`Pipe::set_no_timeout`]).
    fn set_no_timeout(&mut self);
    /// See [`Pipe::spin_hint`].
    fn spin_hint(&self) -> Option<Duration> {
        None
    }
    // Implemented by SubHead, AsyncHead, MergeHead and DeviceStage (`device.rs`). Runtime edits
    // need nothing here: a subscription head's reader lives inside its segment (so editors move
    // it under the segment lock), and an async head takes requests through its tail's `SegCtl`
    // mailbox.
}

/// A sync processor (and its fused descendants) reading a queue. The subscription itself lives
/// in the segment ([`Segment::head`]), under the segment lock, so editors can move it.
pub(crate) struct SubHead<T: Item> {
    seg: SegRef<T>,
    ctl: Arc<SegCtl>,
    /// Blocks were pushed since the last flush.
    dirty: bool,
}

impl<T: Item> SubHead<T> {
    pub(crate) fn new(seg: SegRef<T>) -> Self {
        let ctl = Arc::clone(&seg.lock().ctl);
        Self {
            seg,
            ctl,
            dirty: false,
        }
    }

    /// Before reporting Wait from `poll_run`: editors that change what the head reads (or stop
    /// it) wake this.
    #[inline]
    fn register(&self, cx: &Context<'_>, try_mode: bool) {
        if !try_mode {
            self.ctl.driver.register(cx.waker());
        }
    }
}

/// Switches a subscription head back to the subscription an async head hands back (see
/// `GraphHandle::remove_async`), resolving the removal.
fn take_handback<T: Item>(seg: &mut Segment<T>, hb: Handback<T>) {
    let Handback {
        mut reader,
        state,
        done,
        credit,
    } = hb;
    if let Some(old) = &seg.head {
        let (wake_batch, no_timeout) = old.wait_mode();
        reader.set_wait(wake_batch, no_timeout);
    }
    let pos = reader.position();
    seg.input_seq = pos;
    drop(seg.head.replace(reader));
    // The reader has its new owner's wait mode: publishes need no extra fence any more.
    drop(credit);
    done.complete(Ok((state.unwrap_or_else(|| Box::new(())), pos)));
}

impl<T: Item> Head for SubHead<T> {
    fn poll(&mut self, cx: &mut Context<'_>, budget: usize) -> HeadStep {
        let try_mode = is_try(cx);
        let mut seg = self.seg.lock();
        let mut done = 0;
        loop {
            let flags = seg.ctl.flags();
            if flags & (LOCKREQ_MASK | STOPPED) != 0 {
                if flags & STOPPED != 0 {
                    let reason = seg.ctl.stop_reason();
                    seg.abort(reason.clone());
                    let reader = seg.head.take();
                    release(seg);
                    if let Some(r) = reader {
                        r.leave(reason.clone());
                    }
                    return HeadStep::Done(Err(FlowError::Aborted(reason)));
                }
                // An editor waits for the segment: hand it over now, between two blocks.
                MutexGuard::unlocked_fair(&mut seg, std::hint::spin_loop);
                continue;
            }
            if seg.finishing {
                // finish() ran; queue leaves seal once their stash drains.
                let drained = seg.try_drain((!try_mode).then(|| cx.waker())) || seg.cancelled();
                if drained {
                    seg.flush();
                    seg.head = None;
                } else {
                    self.register(cx, try_mode);
                }
                release(seg);
                return if drained {
                    HeadStep::Done(Ok(()))
                } else {
                    HeadStep::Wait {
                        progressed: done > 0,
                    }
                };
            }
            // D4: no new input while a queue leaf holds a stash.
            if seg.stashed() && !seg.try_drain((!try_mode).then(|| cx.waker())) && !seg.cancelled()
            {
                // The blocked queue was flushed by its writer; flush the others too.
                if self.dirty {
                    self.dirty = false;
                    seg.flush();
                }
                self.register(cx, try_mode);
                release(seg);
                return HeadStep::Wait {
                    progressed: done > 0,
                };
            }
            if seg.cancelled() {
                let reason = seg.ctl.cancel_reason();
                seg.cancel_taps();
                let reader = seg.head.take();
                release(seg);
                if let Some(r) = reader {
                    r.leave(reason.clone());
                }
                return HeadStep::Done(Err(FlowError::Cancelled(reason)));
            }
            if seg.head.is_none() {
                release(seg);
                return HeadStep::Done(Ok(()));
            }
            let want = budget - done;
            let batch = match seg.pull(None, want) {
                Poll::Ready(Batch::Empty) => {
                    // Going idle: make sure downstream sleepers see what we pushed.
                    if self.dirty {
                        self.dirty = false;
                        seg.flush();
                    }
                    if try_mode {
                        release(seg);
                        return HeadStep::Wait {
                            progressed: done > 0,
                        };
                    }
                    self.ctl.driver.register(cx.waker());
                    match seg.pull(Some(cx), want) {
                        Poll::Ready(b) => b,
                        Poll::Pending => {
                            release(seg);
                            return HeadStep::Wait {
                                progressed: done > 0,
                            };
                        }
                    }
                }
                Poll::Ready(other) => other,
                Poll::Pending => unreachable!("pull without a context never pends"),
            };
            match batch {
                Batch::Items(n) => {
                    done += n;
                    self.dirty = true;
                    seg.publish();
                    if done >= budget {
                        release(seg);
                        return HeadStep::Yield;
                    }
                }
                Batch::Empty => {}
                Batch::Ended(End::Close) => {
                    // An async head removed at runtime hands its input back behind its last
                    // block (see `GraphHandle::remove_async`).
                    if let Some(pkg) = seg.head.as_mut().and_then(Reader::take_handoff) {
                        if let Ok(hb) = pkg.downcast::<Handback<T>>() {
                            take_handback(&mut seg, *hb);
                            continue;
                        }
                    }
                    seg.finish();
                    seg.finishing = true;
                }
                Batch::Ended(End::Abort(reason)) => {
                    seg.abort(reason.clone());
                    seg.head = None;
                    release(seg);
                    return HeadStep::Done(Err(FlowError::Aborted(reason)));
                }
            }
        }
    }

    fn fail(&mut self, error: &FlowError) {
        let reason = error.clone().into_reason();
        let reader = {
            let mut seg = self.seg.lock();
            seg.abort(reason.clone());
            seg.head.take()
        };
        if let Some(r) = reader {
            r.leave(reason);
        }
    }

    fn panicked_node(&self) -> Option<String> {
        self.ctl.panicked_node().map(|id| self.ctl.node_name(id))
    }

    fn collect(&mut self) -> Vec<(u64, Box<dyn Any + Send>)> {
        let (states, tree) = self.seg.lock().collect();
        tree.release();
        states
    }

    fn set_wake_batch(&mut self, n: usize) {
        if let Some(r) = &mut self.seg.lock().head {
            r.set_wake_batch(n);
        }
    }

    fn set_no_timeout(&mut self) {
        if let Some(r) = &mut self.seg.lock().head {
            r.set_no_timeout(true);
        }
    }
}

/// The `process` future of an async head, in a heap slot of its own so that it never moves
/// while it lives (it is polled pinned in place).
struct FutSlot<F> {
    fut: MaybeUninit<F>,
    live: bool,
}

impl<F> FutSlot<F> {
    fn new() -> Box<Self> {
        Box::new(Self {
            fut: MaybeUninit::uninit(),
            live: false,
        })
    }

    #[inline]
    fn put(&mut self, fut: F) {
        debug_assert!(!self.live);
        self.fut.write(fut);
        self.live = true;
    }

    /// Drops the future in place, if there is one. A panicking drop leaks the rest of it
    /// rather than dropping it twice.
    #[inline]
    fn clear(&mut self) {
        if self.live {
            self.live = false;
            // SAFETY: it was initialized (`live`), and `live` is cleared first.
            unsafe { self.fut.assume_init_drop() };
        }
    }
}

impl<F: Future> FutSlot<F> {
    #[inline]
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<F::Output> {
        debug_assert!(self.live);
        // SAFETY: `live` means `fut` is initialized. The slot is a heap allocation that is
        // never moved out of its box, and the future is dropped in place (`clear`), so it is
        // never moved between being pinned here and being dropped.
        unsafe { Pin::new_unchecked(self.fut.assume_init_mut()) }.poll(cx)
    }
}

impl<F> Drop for FutSlot<F> {
    fn drop(&mut self) {
        self.clear();
    }
}

type BoxFut = Pin<Box<dyn Future<Output = Result<(), Reason>> + Send>>;

/// What an async head does besides running `process` on its input.
enum Stage {
    /// Reading input and running `process`.
    Run,
    /// The input closed: `finish` runs, then the tail finishes.
    Finish(BoxFut),
    /// Removed at runtime with a drain: `finish` runs, then the handback.
    HandbackFinish(BoxFut, HandbackReq),
    /// The tail finished: wait for its stashes to drain, then report.
    Closing,
    /// Wait for the tail's stashes to drain, then hand the input back.
    Handback(HandbackReq),
}

/// Builds the `process` future of `P` with the lifetimes an async head lends it. A fn item
/// (zero-sized, called directly), so the future's type can be a type parameter of the head.
fn process_future<P: AsyncProcessor>(
    p: &'static mut P,
    input: Input<'static, P::In>,
    out: &'static mut AsyncEmitter<P::Out>,
) -> impl Future<Output = Result<(), Reason>> + Send + 'static {
    p.process(input, out)
}

/// The head of a pipe that starts with async processor `p` reading `reader`, with the sync
/// processors after it fused into `tail`.
pub(crate) fn async_head<P: AsyncProcessor>(
    p: P,
    id: u64,
    name: String,
    reader: Reader<P::In>,
    tail: SegRef<P::Out>,
) -> Box<dyn Head> {
    Box::new(AsyncHead::new(
        p,
        id,
        name,
        reader,
        tail,
        process_future::<P>,
    ))
}

/// An async processor reading a queue, with its sync tail fused behind it.
///
/// The pipe's poll drives the processor directly: it keeps the `process` future of the block
/// at the cursor in a slot allocated once (`FutSlot`) and polls it in place, with the tail's
/// segment lock held for the whole poll, so the processor's emits run through the tail at once
/// (no buffer, no reference count for a forwarded input). The lock is released whenever the
/// future (or the pipe) has to wait. The processor, the reader and the emitter live in boxes of
/// their own, which the future borrows with the lifetimes `'static` stands in for: they are
/// freed only after the future has been dropped, and the head touches none of them while a
/// future that borrows them lives.
pub(crate) struct AsyncHead<P: AsyncProcessor, M, F> {
    make: M,
    slot: Box<FutSlot<F>>,
    stage: Stage,
    /// `None` once handed back or reported.
    p: Option<NonNull<P>>,
    reader: Option<NonNull<Reader<P::In>>>,
    out: NonNull<AsyncEmitter<P::Out>>,
    tail: SegRef<P::Out>,
    ctl: Arc<SegCtl>,
    id: u64,
    name: String,
    /// The processor's final state, once finished.
    state: Option<Box<dyn Any + Send>>,
    wake_batch: usize,
    no_timeout: bool,
    /// The tail's `input_seq` at its last idle flush.
    flushed: u64,
}

// SAFETY: the head owns the processor, the reader and the emitter (boxes it frees itself), and
// the future that borrows them; all are `Send` (`P: Send`, `Reader` and `AsyncEmitter` are
// `Send`, and `F: Send`). The pointers are never shared outside the head and its future, and
// the pipe runs the head from one thread at a time.
unsafe impl<P, M, F> Send for AsyncHead<P, M, F>
where
    P: AsyncProcessor,
    M: Send,
    F: Send,
{
}

impl<P, M, F> AsyncHead<P, M, F>
where
    P: AsyncProcessor,
    M: Fn(&'static mut P, Input<'static, P::In>, &'static mut AsyncEmitter<P::Out>) -> F + Send,
    F: Future<Output = Result<(), Reason>> + Send,
{
    fn new(
        p: P,
        id: u64,
        name: String,
        mut reader: Reader<P::In>,
        tail: SegRef<P::Out>,
        make: M,
    ) -> Self {
        // Eager from the start, before any producer publishes: the pipe parks on it with the
        // executor's wait mode only later (see `Reader::set_wait`).
        reader.set_wake_batch(1);
        let ctl = Arc::clone(&tail.lock().ctl);
        let out = AsyncEmitter::new(Arc::clone(&tail));
        let flushed = tail.lock().input_seq;
        Self {
            make,
            slot: FutSlot::new(),
            stage: Stage::Run,
            p: Some(NonNull::from(Box::leak(Box::new(p)))),
            reader: Some(NonNull::from(Box::leak(Box::new(reader)))),
            out: NonNull::from(Box::leak(Box::new(out))),
            tail,
            ctl,
            id,
            name,
            state: None,
            wake_batch: 1,
            no_timeout: false,
            flushed,
        }
    }

    /// The reader, while no future borrows it.
    ///
    /// # Safety
    /// No `process` or `finish` future is alive (they borrow the reader's current block), and
    /// the reader has not been handed back.
    #[inline]
    unsafe fn reader_mut(&mut self) -> &mut Reader<P::In> {
        // SAFETY: per the contract, nothing else references the reader's box now.
        unsafe { self.reader.expect("reader present").as_mut() }
    }

    /// Starts `process` on the block at the cursor (which `poll_item` found available).
    #[inline]
    fn start_block(&mut self) {
        // SAFETY: no future is alive (the slot is empty and the stage is `Run`), so the head
        // holds the only references to the processor, the reader and the emitter. The future
        // gets them with `'static` standing in for "until the future is dropped": it is
        // dropped (`FutSlot::clear`) before any of the boxes is freed or touched again, and
        // the cursor does not move past the borrowed block until then.
        let (p, input, out) = unsafe {
            let p: &'static mut P = &mut *self.p.expect("processor present").as_ptr();
            let reader: &'static mut Reader<P::In> =
                &mut *self.reader.expect("reader present").as_ptr();
            let out: &'static mut AsyncEmitter<P::Out> = &mut *self.out.as_ptr();
            (p, reader.item(), out)
        };
        self.slot.put((self.make)(p, input, out));
    }

    /// The processor's `finish` future (boxed: it runs once).
    fn finish_future(&mut self) -> BoxFut {
        // SAFETY: as in `start_block`: no other future is alive; the boxed future is dropped
        // (the stage changes, `fail`, `Drop`) before the processor or the emitter is freed.
        let (p, out) = unsafe {
            let p: &'static mut P = &mut *self.p.expect("processor present").as_ptr();
            let out: &'static mut AsyncEmitter<P::Out> = &mut *self.out.as_ptr();
            (p, out)
        };
        Box::pin(p.finish(out))
    }

    /// Takes the processor out (no future may be alive).
    fn take_processor(&mut self) -> Option<Box<dyn Any + Send>> {
        // SAFETY: the pointer came from `Box::leak` and is taken (`Option::take`) once; no
        // future borrows the processor any more (the callers dropped them).
        self.p
            .take()
            .map(|p| unsafe { Box::from_raw(p.as_ptr()) } as Box<dyn Any + Send>)
    }

    /// Takes the reader out (no future may be alive).
    fn take_reader(&mut self) -> Option<Reader<P::In>> {
        // SAFETY: as in `take_processor`.
        self.reader
            .take()
            .map(|r| *unsafe { Box::from_raw(r.as_ptr()) })
    }

    /// Drops whatever future is alive (with the tail locked by the caller, so a future's
    /// destructor may still use its emitter).
    fn drop_futures(&mut self) {
        self.slot.clear();
        self.stage = Stage::Run;
    }

    /// Before the pipe waits: publish what entered the tail and wake its parked consumers.
    #[inline]
    fn idle(&mut self, seg: &mut Segment<P::Out>) {
        seg.publish();
        if seg.input_seq != self.flushed {
            self.flushed = seg.input_seq;
            seg.flush();
        }
    }

    /// Ends the pipe with `result` (the futures are gone): the processor's state is kept for
    /// the report, the input left with `leave` (a reason) or dropped.
    fn end(
        &mut self,
        seg: MutexGuard<'_, Segment<P::Out>>,
        result: Result<(), FlowError>,
        leave: Option<Reason>,
    ) -> HeadStep {
        self.drop_futures();
        release(seg);
        let reader = self.take_reader();
        match (reader, leave) {
            (Some(r), Some(reason)) => r.leave(reason),
            (r, _) => drop(r),
        }
        self.state = self.take_processor();
        // A removal requested from now on fails with `Closed`.
        self.ctl.close_headops();
        HeadStep::Done(result)
    }

    /// `process` or `finish` returned an error: downstream ends with it (not with the generic
    /// abort its queues' writers would seal when dropped), upstream is cancelled with it.
    fn processor_failed(
        &mut self,
        mut seg: MutexGuard<'_, Segment<P::Out>>,
        error: Reason,
    ) -> HeadStep {
        self.drop_futures();
        let e = FlowError::Processor {
            node: self.name.clone(),
            error,
        };
        let reason = e.clone().into_reason();
        seg.abort(reason.clone());
        self.end(seg, Err(e), Some(reason))
    }

    /// Hands the input subscription and the processor back behind the last block (a runtime
    /// removal; see `GraphHandle::remove_async`).
    fn hand_back(
        &mut self,
        mut seg: MutexGuard<'_, Segment<P::Out>>,
        req: HandbackReq,
    ) -> HeadStep {
        self.drop_futures();
        let HandbackReq { queue, done, .. } = req;
        let reader = self.take_reader().expect("reader present");
        let credit = reader.eager_credit();
        let pkg = Handback {
            reader,
            state: self.take_processor(),
            done,
            credit,
        };
        seg.publish();
        let mut op = Ctl::Leaf(LeafOp {
            queue,
            kind: LeafKind::Handoff(Some(Box::new(pkg))),
            result: None,
        });
        seg.edit(&mut op);
        seg.mark_finished();
        release(seg);
        self.ctl.close_headops();
        // Nobody could take the package (the subscriber left): end like a cancel. The input
        // leaves (cancelling upstream), the processor is dropped and the removal resolves with
        // `EditError::Closed` (the `Completer` is dropped unused), all outside the lock.
        if let Ctl::Leaf(LeafOp {
            kind: LeafKind::Handoff(Some(pkg)),
            ..
        }) = op
        {
            if let Ok(hb) = pkg.downcast::<Handback<P::In>>() {
                let Handback {
                    reader,
                    state,
                    done,
                    credit,
                } = *hb;
                reader.leave(Reason::msg(
                    "the subscriber of a removed async node left before taking its input back",
                ));
                drop((state, credit, done));
            }
        }
        HeadStep::Done(Ok(()))
    }
}

impl<P, M, F> Head for AsyncHead<P, M, F>
where
    P: AsyncProcessor,
    M: Fn(&'static mut P, Input<'static, P::In>, &'static mut AsyncEmitter<P::Out>) -> F + Send,
    F: Future<Output = Result<(), Reason>> + Send,
{
    fn poll(&mut self, cx: &mut Context<'_>, budget: usize) -> HeadStep {
        let try_mode = is_try(cx);
        let mut done = 0;
        let tail = Arc::clone(&self.tail);
        let mut seg = tail.lock();
        loop {
            // One load sees a stop, an editor, a head operation and a stash.
            let flags = seg.ctl.flags();
            if flags & (LOCKREQ_MASK | STOPPED) != 0 {
                if flags & STOPPED != 0 {
                    // Cancels a pending `process` or `finish` (dropped under the lock).
                    self.drop_futures();
                    let reason = seg.ctl.stop_reason();
                    seg.abort(reason.clone());
                    return self.end(seg, Err(FlowError::Aborted(reason.clone())), Some(reason));
                }
                // An editor waits for the tail: hand it over (between two polls of the
                // processor, never inside one).
                seg.publish();
                MutexGuard::unlocked_fair(&mut seg, std::hint::spin_loop);
                continue;
            }

            // The block in flight first.
            if self.slot.live {
                match self.slot.poll(cx) {
                    Poll::Pending => {
                        self.idle(&mut seg);
                        if !try_mode {
                            // A stop wakes this too, and cancels the future.
                            self.ctl.driver.register(cx.waker());
                            if self.ctl.flags() & STOPPED != 0 {
                                continue;
                            }
                        }
                        release(seg);
                        return HeadStep::Wait {
                            progressed: done > 0,
                        };
                    }
                    Poll::Ready(result) => {
                        self.slot.clear();
                        // SAFETY: the future that borrowed the block is gone.
                        unsafe { self.reader_mut() }.advance();
                        done += 1;
                        if let Err(error) = result {
                            return self.processor_failed(seg, error);
                        }
                        if done >= budget {
                            seg.publish();
                            release(seg);
                            return HeadStep::Yield;
                        }
                    }
                }
            }

            match &mut self.stage {
                Stage::Run => {}
                Stage::Finish(fut) | Stage::HandbackFinish(fut, _) => match fut.as_mut().poll(cx) {
                    Poll::Pending => {
                        self.idle(&mut seg);
                        if !try_mode {
                            self.ctl.driver.register(cx.waker());
                            if self.ctl.flags() & STOPPED != 0 {
                                continue;
                            }
                        }
                        release(seg);
                        return HeadStep::Wait {
                            progressed: done > 0,
                        };
                    }
                    Poll::Ready(Err(error)) => return self.processor_failed(seg, error),
                    Poll::Ready(Ok(())) => {
                        self.stage = match std::mem::replace(&mut self.stage, Stage::Run) {
                            Stage::HandbackFinish(_, req) => Stage::Handback(req),
                            _ => {
                                seg.finish();
                                Stage::Closing
                            }
                        };
                        continue;
                    }
                },
                Stage::Closing | Stage::Handback(_) => {
                    let waker = (!try_mode).then(|| cx.waker());
                    if !(seg.try_drain(waker) || seg.cancelled()) {
                        self.idle(&mut seg);
                        if !try_mode {
                            self.ctl.driver.register(cx.waker());
                        }
                        release(seg);
                        return HeadStep::Wait {
                            progressed: done > 0,
                        };
                    }
                    return match std::mem::replace(&mut self.stage, Stage::Run) {
                        Stage::Handback(req) => self.hand_back(seg, req),
                        _ => {
                            seg.flush();
                            self.end(seg, Ok(()), None)
                        }
                    };
                }
            }

            // Between two blocks (the block that just completed may have stashed).
            let flags = seg.ctl.flags();
            if flags & (HEADOP | STASH_MASK) != 0 {
                if flags & HEADOP != 0 {
                    if let Some(op) = self.ctl.take_headop() {
                        if let Ok(req) = op.downcast::<HandbackReq>() {
                            // Removed at runtime, between two blocks.
                            self.stage = if req.drain {
                                Stage::HandbackFinish(self.finish_future(), *req)
                            } else {
                                Stage::Handback(*req)
                            };
                            continue;
                        }
                    }
                }
                // D4: no new input while the tail holds a stash.
                let waker = (!try_mode).then(|| cx.waker());
                if flags & STASH_MASK != 0 && !(seg.try_drain(waker) || seg.cancelled()) {
                    self.idle(&mut seg);
                    if !try_mode {
                        self.ctl.driver.register(cx.waker());
                    }
                    release(seg);
                    return HeadStep::Wait {
                        progressed: done > 0,
                    };
                }
            }
            if seg.cancelled() {
                let reason = seg.ctl.cancel_reason();
                seg.cancel_taps();
                return self.end(seg, Err(FlowError::Cancelled(reason.clone())), Some(reason));
            }

            // The next block.
            // SAFETY: no future is alive here (the slot is empty, the stage is `Run`).
            let reader = unsafe { self.reader_mut() };
            let next = match reader.poll_item(None) {
                Poll::Pending => {
                    // Going idle: make what entered the tail visible and wake its consumers.
                    self.idle(&mut seg);
                    if try_mode {
                        release(seg);
                        return HeadStep::Wait {
                            progressed: done > 0,
                        };
                    }
                    // Editors that stop or remove this head wake it; check again after
                    // registering.
                    self.ctl.driver.register(cx.waker());
                    if self.ctl.flags() & (HEADOP | STOPPED | LOCKREQ_MASK) != 0 {
                        continue;
                    }
                    let (wake_batch, no_timeout) = (self.wake_batch, self.no_timeout);
                    // SAFETY: as above.
                    let reader = unsafe { self.reader_mut() };
                    // Both at once: a reader that stays eager is never counted as lazy in
                    // between.
                    reader.set_wait(wake_batch, no_timeout);
                    match reader.poll_item(Some(cx)) {
                        Poll::Pending => {
                            release(seg);
                            return HeadStep::Wait {
                                progressed: done > 0,
                            };
                        }
                        Poll::Ready(r) => r,
                    }
                }
                Poll::Ready(r) => r,
            };
            match next {
                Ok(()) => self.start_block(),
                Err(End::Close) => self.stage = Stage::Finish(self.finish_future()),
                Err(End::Abort(reason)) => {
                    seg.abort(reason.clone());
                    return self.end(seg, Err(FlowError::Aborted(reason)), None);
                }
            }
        }
    }

    fn fail(&mut self, error: &FlowError) {
        let reason = error.clone().into_reason();
        {
            // A panic inside a poll released the lock while unwinding; the futures' destructors
            // run under it (they may still touch their emitter).
            let tail = Arc::clone(&self.tail);
            let mut seg = tail.lock();
            let _ = catch_unwind(AssertUnwindSafe(|| self.drop_futures()));
            seg.abort(reason.clone());
        }
        if let Some(r) = self.take_reader() {
            r.leave(reason);
        }
        self.state = self.take_processor();
        self.ctl.close_headops();
    }

    fn panicked_node(&self) -> Option<String> {
        Some(
            self.ctl
                .panicked_node()
                .map(|id| self.ctl.node_name(id))
                .unwrap_or_else(|| self.name.clone()),
        )
    }

    fn collect(&mut self) -> Vec<(u64, Box<dyn Any + Send>)> {
        let (mut states, tree) = self.tail.lock().collect();
        tree.release();
        if let Some(s) = self.state.take() {
            states.push((self.id, s));
        }
        states
    }

    fn set_wake_batch(&mut self, n: usize) {
        self.wake_batch = n;
    }

    fn set_no_timeout(&mut self) {
        self.no_timeout = true;
    }
}

impl<P: AsyncProcessor, M, F> Drop for AsyncHead<P, M, F> {
    fn drop(&mut self) {
        // The futures first: they borrow the boxes freed below.
        self.slot.clear();
        self.stage = Stage::Run;
        // SAFETY: each pointer came from `Box::leak`, is still owned (not taken), and nothing
        // borrows it any more.
        unsafe {
            if let Some(r) = self.reader.take() {
                drop(Box::from_raw(r.as_ptr()));
            }
            if let Some(p) = self.p.take() {
                drop(Box::from_raw(p.as_ptr()));
            }
            drop(Box::from_raw(self.out.as_ptr()));
        }
    }
}

// ===================================================================================== merge

/// Several queue subscriptions feeding one segment ([`Graph::merge`](super::Graph::merge)): a
/// fair round-robin, one batch per input per turn. The merged stream closes once every input
/// has closed and aborts as soon as one input aborts.
///
/// The subscriptions live in the head, not in the segment: runtime edits do not move them
/// (inserts at a merge's subscriptions, detaching one and removing the merge are not
/// supported). On an executor without a park timeout every subscription is eager (set in
/// `spawn`, before the producers start), and the head registers on every live input, each
/// with a recheck, before it reports `Wait`.
pub(crate) struct MergeHead<T: Item> {
    seg: SegRef<T>,
    ctl: Arc<SegCtl>,
    /// `None` once that input has closed.
    inputs: Vec<Option<Reader<T>>>,
    open: usize,
    /// The input the next turn starts with.
    next: usize,
    /// Blocks were pushed since the last flush.
    dirty: bool,
}

/// What one input's batch did to a merge.
enum Taken {
    Items(usize),
    Empty,
    Closed,
    Aborted(Reason),
}

impl<T: Item> MergeHead<T> {
    pub(crate) fn new(seg: SegRef<T>, inputs: Vec<Reader<T>>) -> Self {
        let ctl = Arc::clone(&seg.lock().ctl);
        let open = inputs.len();
        Self {
            seg,
            ctl,
            inputs: inputs.into_iter().map(Some).collect(),
            open,
            next: 0,
            dirty: false,
        }
    }

    /// Reads up to `want` blocks of input `i` into the segment (registering `cx` and
    /// rechecking if there are none, when given).
    fn take(
        &mut self,
        seg: &mut Segment<T>,
        i: usize,
        cx: Option<&mut Context<'_>>,
        want: usize,
    ) -> Option<Taken> {
        let r = self.inputs[i].as_mut()?;
        let taken = match seg.pull_from(r, cx, want) {
            Poll::Pending | Poll::Ready(Batch::Empty) => Taken::Empty,
            Poll::Ready(Batch::Items(n)) => Taken::Items(n),
            Poll::Ready(Batch::Ended(End::Close)) => {
                self.inputs[i] = None;
                self.open -= 1;
                Taken::Closed
            }
            Poll::Ready(Batch::Ended(End::Abort(reason))) => {
                self.inputs[i] = None;
                self.open -= 1;
                Taken::Aborted(reason)
            }
        };
        Some(taken)
    }

    /// Leaves every input that is still open.
    fn leave_all(&mut self, reason: &Reason) {
        for r in self.inputs.iter_mut().filter_map(Option::take) {
            r.leave(reason.clone());
        }
        self.open = 0;
    }

    fn register(&self, cx: &Context<'_>, try_mode: bool) {
        if !try_mode {
            self.ctl.driver.register(cx.waker());
        }
    }
}

impl<T: Item> Head for MergeHead<T> {
    fn poll(&mut self, cx: &mut Context<'_>, budget: usize) -> HeadStep {
        let try_mode = is_try(cx);
        let seg_ref = Arc::clone(&self.seg);
        let mut seg = seg_ref.lock();
        let mut done = 0;
        loop {
            let flags = seg.ctl.flags();
            if flags & (LOCKREQ_MASK | STOPPED) != 0 {
                if flags & STOPPED != 0 {
                    let reason = seg.ctl.stop_reason();
                    seg.abort(reason.clone());
                    release(seg);
                    self.leave_all(&reason);
                    return HeadStep::Done(Err(FlowError::Aborted(reason)));
                }
                MutexGuard::unlocked_fair(&mut seg, std::hint::spin_loop);
                continue;
            }
            if seg.finishing {
                let drained = seg.try_drain((!try_mode).then(|| cx.waker())) || seg.cancelled();
                if drained {
                    seg.flush();
                } else {
                    self.register(cx, try_mode);
                }
                release(seg);
                return if drained {
                    HeadStep::Done(Ok(()))
                } else {
                    HeadStep::Wait {
                        progressed: done > 0,
                    }
                };
            }
            // D4: no new input while a queue leaf holds a stash.
            if seg.stashed() && !seg.try_drain((!try_mode).then(|| cx.waker())) && !seg.cancelled()
            {
                if self.dirty {
                    self.dirty = false;
                    seg.flush();
                }
                self.register(cx, try_mode);
                release(seg);
                return HeadStep::Wait {
                    progressed: done > 0,
                };
            }
            if seg.cancelled() {
                let reason = seg.ctl.cancel_reason();
                seg.cancel_taps();
                release(seg);
                self.leave_all(&reason);
                return HeadStep::Done(Err(FlowError::Cancelled(reason)));
            }
            if self.open == 0 {
                seg.finish();
                seg.finishing = true;
                continue;
            }

            // One turn: a batch from each open input, starting where the last turn stopped.
            let n = self.inputs.len();
            let chunk = ((budget - done) / self.open).max(1);
            let mut moved = false;
            let mut got = 0;
            let mut k = 0;
            while k < n {
                let i = (self.next + k) % n;
                k += 1;
                let want = chunk.min(budget - done);
                match self.take(&mut seg, i, None, want) {
                    None | Some(Taken::Empty) => {}
                    Some(Taken::Items(m)) => {
                        got += m;
                        done += m;
                    }
                    Some(Taken::Closed) => moved = true,
                    Some(Taken::Aborted(reason)) => {
                        seg.abort(reason.clone());
                        release(seg);
                        self.leave_all(&reason);
                        return HeadStep::Done(Err(FlowError::Aborted(reason)));
                    }
                }
                if done >= budget || seg.ctl.flags() & INTERRUPT != 0 {
                    break;
                }
            }
            self.next = (self.next + k) % n;
            if got > 0 {
                self.dirty = true;
                seg.publish();
                if done >= budget {
                    release(seg);
                    return HeadStep::Yield;
                }
                continue;
            }
            if moved || seg.ctl.flags() & INTERRUPT != 0 {
                continue;
            }

            // Nothing anywhere: going idle.
            if self.dirty {
                self.dirty = false;
                seg.flush();
            }
            if try_mode {
                release(seg);
                return HeadStep::Wait {
                    progressed: done > 0,
                };
            }
            self.ctl.driver.register(cx.waker());
            if seg.ctl.flags() & (LOCKREQ_MASK | STOPPED) != 0 {
                continue;
            }
            // Register on every open input, each followed by a recheck: whichever producer
            // publishes next wakes the pipe.
            let mut woke = false;
            for i in 0..n {
                let want = budget - done;
                match self.take(&mut seg, i, Some(&mut *cx), want) {
                    None | Some(Taken::Empty) => {}
                    Some(Taken::Items(m)) => {
                        done += m;
                        self.dirty = true;
                        seg.publish();
                        woke = true;
                        break;
                    }
                    Some(Taken::Closed) => {
                        woke = true;
                        break;
                    }
                    Some(Taken::Aborted(reason)) => {
                        seg.abort(reason.clone());
                        release(seg);
                        self.leave_all(&reason);
                        return HeadStep::Done(Err(FlowError::Aborted(reason)));
                    }
                }
            }
            if woke {
                if done >= budget {
                    release(seg);
                    return HeadStep::Yield;
                }
                continue;
            }
            release(seg);
            return HeadStep::Wait {
                progressed: done > 0,
            };
        }
    }

    fn fail(&mut self, error: &FlowError) {
        let reason = error.clone().into_reason();
        self.seg.lock().abort(reason.clone());
        self.leave_all(&reason);
    }

    fn panicked_node(&self) -> Option<String> {
        self.ctl.panicked_node().map(|id| self.ctl.node_name(id))
    }

    fn collect(&mut self) -> Vec<(u64, Box<dyn Any + Send>)> {
        let (states, tree) = self.seg.lock().collect();
        tree.release();
        states
    }

    fn set_wake_batch(&mut self, n: usize) {
        for r in self.inputs.iter_mut().flatten() {
            r.set_wake_batch(n);
        }
    }

    fn set_no_timeout(&mut self) {
        for r in self.inputs.iter_mut().flatten() {
            r.set_no_timeout(true);
        }
    }
}

// ===================================================================================== completion

/// Where every part of a running graph (pipes and inlets) reports how it ended.
pub(crate) struct Completion {
    inner: Mutex<CompletionInner>,
    cond: Condvar,
}

struct CompletionInner {
    remaining: usize,
    /// (rank, error): the most significant error is the graph's result.
    errors: Vec<(u8, FlowError)>,
    states: HashMap<u64, Box<dyn Any + Send>>,
    queues: Vec<(u64, StatsHandle)>,
    /// Lossy taps, by subscription edge.
    taps: Vec<(u64, Arc<TapCell>)>,
    /// Device stages, by device node.
    devices: Vec<(u64, Arc<DeviceCell>)>,
    /// Tasks waiting for the end, by key: each waiter (`WaitGraph`, `EditFuture`) holds one
    /// entry, updated when it is polled again with another waker, and forgets it when dropped.
    wakers: Vec<(u64, Waker)>,
    /// The last key handed out.
    last_key: u64,
    /// Pipes that finished since the topology last looked (`take_finished_pipes`), by id.
    finished_pipes: Vec<u64>,
}

/// Everything a finished graph reports (see [`Completion::take`]).
pub(crate) struct Outcome {
    pub(crate) error: Option<FlowError>,
    pub(crate) states: HashMap<u64, Box<dyn Any + Send>>,
    pub(crate) queues: HashMap<u64, QueueStats>,
    pub(crate) taps: HashMap<u64, EdgeStats>,
    pub(crate) devices: HashMap<u64, DeviceStats>,
}

impl Completion {
    pub(crate) fn new(parts: usize, queues: Vec<(u64, StatsHandle)>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(CompletionInner {
                remaining: parts,
                errors: Vec::new(),
                states: HashMap::new(),
                queues,
                taps: Vec::new(),
                devices: Vec::new(),
                wakers: Vec::new(),
                last_key: 0,
                finished_pipes: Vec::new(),
            }),
            cond: Condvar::new(),
        })
    }

    /// A lossy tap, so the report has its counts.
    pub(crate) fn add_tap(&self, edge: u64, cell: Arc<TapCell>) {
        self.inner.lock().taps.push((edge, cell));
    }

    /// A device stage, so the report has its statistics.
    pub(crate) fn add_device(&self, node: u64, cell: Arc<DeviceCell>) {
        self.inner.lock().devices.push((node, cell));
    }

    /// Pipe `id` finished (its segment reported; see `GraphHandle`'s topology pruning).
    pub(crate) fn pipe_done(&self, id: u64) {
        self.inner.lock().finished_pipes.push(id);
    }

    /// The pipes that finished since the last call.
    pub(crate) fn take_finished_pipes(&self) -> Vec<u64> {
        std::mem::take(&mut self.inner.lock().finished_pipes)
    }

    /// One part finished. Call exactly once per part.
    pub(crate) fn finish(
        &self,
        result: Result<(), FlowError>,
        states: Vec<(u64, Box<dyn Any + Send>)>,
    ) {
        let wakers = {
            let mut inner = self.inner.lock();
            if let Err(e) = result {
                let rank = match &e {
                    FlowError::Panicked { .. } | FlowError::Processor { .. } => 3,
                    FlowError::Aborted(_) => 2,
                    FlowError::Closed => 1,
                    FlowError::Cancelled(_) => 0,
                };
                inner.errors.push((rank, e));
            }
            inner.states.extend(states);
            inner.remaining = inner.remaining.saturating_sub(1);
            if inner.remaining > 0 {
                return;
            }
            std::mem::take(&mut inner.wakers)
        };
        self.cond.notify_all();
        for (_, w) in wakers {
            w.wake();
        }
    }

    pub(crate) fn is_done(&self) -> bool {
        self.inner.lock().remaining == 0
    }

    /// Parts added at runtime (pipes an edit spawns). False if the graph already finished.
    pub(crate) fn add_parts(&self, n: usize) -> bool {
        let mut inner = self.inner.lock();
        if inner.remaining == 0 {
            return false;
        }
        inner.remaining += n;
        true
    }

    /// A queue added at runtime, so the report has its statistics.
    pub(crate) fn add_queue(&self, id: u64, stats: StatsHandle) {
        self.inner.lock().queues.push((id, stats));
    }

    pub(crate) fn wait(&self) {
        let mut inner = self.inner.lock();
        while inner.remaining > 0 {
            self.cond.wait(&mut inner);
        }
    }

    /// [`wait`](Self::wait) for at most `timeout`; true if the graph finished.
    pub(crate) fn wait_timeout(&self, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut inner = self.inner.lock();
        while inner.remaining > 0 {
            if self.cond.wait_until(&mut inner, deadline).timed_out() {
                return inner.remaining == 0;
            }
        }
        true
    }

    /// Ready once the graph finished; otherwise registers `cx`'s waker in `key`'s entry
    /// (assigned on first use), replacing the waker it held. Each waiter keeps its own key, so
    /// polling it with a new waker each time (as some executors and combinators do) never adds
    /// entries. Only the end drains the list, and every poll after it is Ready.
    pub(crate) fn poll_done(&self, cx: &mut Context<'_>, key: &mut Option<u64>) -> Poll<()> {
        let mut inner = self.inner.lock();
        if inner.remaining == 0 {
            return Poll::Ready(());
        }
        let inner = &mut *inner;
        if let Some(k) = *key {
            if let Some((_, w)) = inner.wakers.iter_mut().find(|(e, _)| *e == k) {
                if !w.will_wake(cx.waker()) {
                    w.clone_from(cx.waker());
                }
                return Poll::Pending;
            }
        }
        inner.last_key += 1;
        *key = Some(inner.last_key);
        inner.wakers.push((inner.last_key, cx.waker().clone()));
        Poll::Pending
    }

    /// Removes `key`'s entry, if the end has not drained it already (a waiter dropped before
    /// the graph finished).
    pub(crate) fn forget(&self, key: &mut Option<u64>) {
        if let Some(k) = key.take() {
            self.inner.lock().wakers.retain(|(e, _)| *e != k);
        }
    }

    /// Tests only: the entries among the waiters.
    #[cfg(all(test, not(loom)))]
    pub(crate) fn test_waiters(&self) -> usize {
        self.inner.lock().wakers.len()
    }

    /// The graph's result: the most significant error (a panic or processor error over an
    /// abort over a cancel), the earliest of those; plus final states and statistics.
    pub(crate) fn take(&self) -> Outcome {
        let mut inner = self.inner.lock();
        let mut best: Option<(u8, FlowError)> = None;
        for (rank, e) in inner.errors.drain(..) {
            if best.as_ref().is_none_or(|(r, _)| rank > *r) {
                best = Some((rank, e));
            }
        }
        Outcome {
            error: best.map(|(_, e)| e),
            states: std::mem::take(&mut inner.states),
            queues: inner
                .queues
                .iter()
                .map(|(id, h)| (*id, h.snapshot()))
                .collect(),
            taps: inner
                .taps
                .iter()
                .map(|(id, c)| (*id, c.snapshot()))
                .collect(),
            devices: inner
                .devices
                .iter()
                .map(|(id, c)| (*id, c.snapshot()))
                .collect(),
        }
    }
}
