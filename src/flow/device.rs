//! Accelerator backends (phase B3): the [`Device`] trait and the framework-owned device stage.
//!
//! A [`Device`] is an accelerator (an FPGA, a GPU queue, a DSP, a crypto engine) seen as a
//! window of jobs in flight. [`Graph::add_device`](super::Graph::add_device) puts one in a graph:
//! it subscribes to a queue like a processor, and the sync processors connected after it run in
//! its pipe (its *tail*). The framework owns the loop that drives it (the device stage, decision
//! D9, as measured in experiment E6):
//!
//! - **Completions first.** Each step first forwards completions, in submission order, into the
//!   tail. While a queue in the tail is full (a stash, D4) it stops asking for them, so the
//!   device holds its outputs (and their buffers) and backpressure reaches it.
//! - **Submit while ready.** It then reads input (no more than the window has room for) and
//!   submits block by block while [`poll_ready`](Device::poll_ready) allows and the window is
//!   not full: at most [`window`](Device::window) jobs of at most
//!   [`blocks_per_job`](Device::blocks_per_job) blocks each are in flight.
//! - **One doorbell per step.** [`flush`](Device::flush) runs once per step that submitted
//!   anything, and closes the open (partial) job. A device that wants a full job started as soon
//!   as it fills may start it from `submit` (E6 amendment 2).
//! - **Ownership.** The stage keeps every input block it submitted until that block's
//!   completion: the device may read it (by DMA, say) until then without holding a reference of
//!   its own. On an abnormal end (an abort, a stop, an error, a cancellation, a panic, the pipe
//!   dropped) it calls [`poll_quiesce`](Device::poll_quiesce) (or [`quiesce`](Device::quiesce)
//!   where it cannot wait) *before* it releases any block, so no buffer goes back to its pool
//!   while the device may still touch it. If quiescing panics, or never reports that the
//!   device is idle (the stage is dropped first), the stage *leaks* the input blocks still in
//!   flight rather than free memory the device may still be using: their memory, and their
//!   capacity in a [`BlockPool`](super::BlockPool), is lost for the life of the process (or
//!   pool), and a bounded pool may then run short for later allocations.
//! - **Spin before park.** While jobs are in flight the pipe asks its executor to keep polling
//!   for up to [`spin`](Device::spin) before it parks ([`Pipe::spin_hint`](super::Pipe::spin_hint)):
//!   parking on every wait cost E6 35% at 4 KiB jobs. Spinning polls with a *probe* context
//!   ([`is_probe`]): a device should not arm its interrupt then (E6 amendment 1).
//!
//! # Sizing
//!
//! - **Window.** From Little's law with the host round trip included:
//!   `window >= G * (L + t_rt) / (J * B)` for a card of throughput `G` and latency `L`, `J`
//!   blocks of `B` bytes per job, and a round trip `t_rt` of 0.6 to 1.9 us measured in E6 while
//!   the driver spins (3.5 to 3.8 us when it parks). E6 found the formula optimistic for small
//!   jobs by up to a quarter, so leave a margin.
//! - **Jobs.** Pack consecutive blocks into one job (scatter-gather): at least 32 KiB per job is
//!   the starting point (a 10 GB/s, 5 us card reached 47% of its rate with 4 KiB jobs, 91.5% with
//!   four blocks per job and 99.7% with eight).
//! - **Buffers.** Lend the device's input pool to the producers ([`Graph::inlet_with_pool`],
//!   "bring your own buffer"): E6 measured 2.15x over bounce copies at 4 KiB. A pool feeding a
//!   device must also cover the window: see `BuildError::PoolTooSmall`.
//!
//! [`Graph::inlet_with_pool`]: super::Graph::inlet_with_pool
//!
//! # Example
//!
//! A device that does its work on `submit` (a real one would start a DMA job there and
//! complete it from its interrupt):
//!
//! ```
//! use std::collections::VecDeque;
//! use std::task::{Context, Poll};
//!
//! use datastream_rs::flow::{Device, Graph, Queue, Reason, Runtime, SharedBlock};
//!
//! #[derive(Default)]
//! struct Negate {
//!     done: VecDeque<SharedBlock<i64>>,
//! }
//!
//! impl Device for Negate {
//!     type In = i64;
//!     type Out = i64;
//!     fn window(&self) -> usize {
//!         4
//!     }
//!     fn poll_ready(&mut self, _: &mut Context<'_>, _next: &SharedBlock<i64>) -> Poll<Result<(), Reason>> {
//!         Poll::Ready(Ok(()))
//!     }
//!     fn submit(&mut self, input: &SharedBlock<i64>) -> Result<(), Reason> {
//!         self.done.push_back(SharedBlock::new(-**input));
//!         Ok(())
//!     }
//!     fn poll_complete(&mut self, _: &mut Context<'_>) -> Poll<Result<SharedBlock<i64>, Reason>> {
//!         match self.done.pop_front() {
//!             Some(b) => Poll::Ready(Ok(b)),
//!             None => Poll::Pending, // a real device registers the waker with its interrupt
//!         }
//!     }
//!     fn quiesce(&mut self) {
//!         self.done.clear();
//!     }
//! }
//!
//! let mut g = Graph::new();
//! let inlet = g.inlet::<i64>();
//! let q = g.queue(inlet, Queue::blocks(16));
//! let dev = g.add_device(Negate::default());
//! g.subscribe(q, dev);
//! let back = g.queue(dev, Queue::blocks(16));
//! let out = g.outlet(back);
//!
//! let mut running = g.start(&Runtime::new()).unwrap();
//! let mut tx = running.inlet(inlet);
//! let mut rx = running.outlet(out);
//! let consumer = std::thread::spawn(move || {
//!     let mut sum = 0;
//!     while let Ok(b) = rx.recv() {
//!         sum += *b;
//!     }
//!     sum
//! });
//! for i in 1..=100 {
//!     tx.push(i).unwrap();
//! }
//! tx.close().unwrap();
//! assert_eq!(consumer.join().unwrap(), -5050);
//! let mut report = running.wait().unwrap();
//! assert!(report.device(&dev).unwrap().max_jobs_in_flight <= 4);
//! assert!(report.take_device(dev).is_some());
//! ```

use std::any::Any;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use parking_lot::MutexGuard;

use super::exec::ExecRef;
use super::pipe::{is_try, Head, HeadStep};
use super::queue::{Batch, Reader};
use super::segment::{release, SegCtl, SegRef, Segment, INTERRUPT, LOCKREQ_MASK, STOPPED};
use super::{End, FlowError, Input, Item, Reason};
use crate::SharedBlock;

/// What an accelerator backend implements. The framework's device stage owns the loop (see the
/// [module docs](self)); the device only answers these calls, from the stage's pipe, one at a
/// time.
///
/// Every input block yields exactly one output block, in submission order.
pub trait Device: Send + 'static {
    /// The block type it reads.
    type In: Item;
    /// The block type it produces.
    type Out: Item;

    /// Most jobs in flight (the descriptor ring's size). The stage never exceeds it; a job
    /// counts from its first block's `submit` until its last block's completion.
    fn window(&self) -> usize;

    /// Most blocks per job (default 1). The stage puts consecutive blocks into the open job
    /// until it holds this many, or until [`flush`](Self::flush) closes it.
    fn blocks_per_job(&self) -> usize {
        1
    }

    /// Ready when `next` can be submitted: a descriptor slot is free and whatever `next`
    /// needs is reserved (an output buffer, or a staging buffer when `next` lives in host
    /// memory). Seeing the block lets a device reserve per-input resources only when they are
    /// needed (E6 amendment 3). On `Pending` it arranges for `cx` to be woken, except with a
    /// probe context ([`is_probe`]). An error ends the graph as a processor error.
    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        next: &SharedBlock<Self::In>,
    ) -> Poll<Result<(), Reason>>;

    /// Adds `input` to the open job, after `poll_ready` said yes. The stage keeps the block
    /// until its completion and releases it only then (or, on an abnormal end, after
    /// [`quiesce`](Self::quiesce)), so the device may read it until then without a reference
    /// of its own. The device may start the job here once it is full. An error ends the
    /// graph as a processor error (the block counts as not submitted).
    fn submit(&mut self, input: &SharedBlock<Self::In>) -> Result<(), Reason>;

    /// The doorbell: starts everything submitted since the last flush, including a partial
    /// job. Called once per driver step that submitted anything.
    fn flush(&mut self) {}

    /// The oldest submitted block's output, once the device no longer touches that input
    /// block. On `Pending` it arranges for `cx` to be woken (from its interrupt or completion
    /// thread), except with a probe context ([`is_probe`]). An error ends the graph as a
    /// processor error.
    fn poll_complete(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<SharedBlock<Self::Out>, Reason>>;

    /// The abort path: returns only once the device no longer touches any block it was given
    /// (cancelling or draining its jobs). Called before the stage releases any block, on any
    /// abnormal end, when the stage cannot wait ([`poll_quiesce`](Self::poll_quiesce) is
    /// preferred where it can).
    ///
    /// If it panics, the stage leaks the input blocks still in flight (and their pool
    /// capacity) instead of releasing them: see "Ownership" in the [module docs](self).
    fn quiesce(&mut self);

    /// [`quiesce`](Self::quiesce) without blocking the executor (E6 amendment 4): `Ready` once
    /// the device no longer touches any block it was given, otherwise `Pending` with `cx` woken
    /// when that changes (not woken with a probe context). The default calls `quiesce`. If it
    /// panics, or the stage is dropped while it is still `Pending`, the input blocks in flight
    /// are leaked (see [`quiesce`](Self::quiesce)).
    fn poll_quiesce(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let _ = cx;
        self.quiesce();
        Poll::Ready(())
    }

    /// The executor for this device's pipe (its interrupt thread, a pinned core). `None` (the
    /// default) means the graph's default executor. An explicit
    /// [`Graph::place`](super::Graph::place) wins over this.
    fn executor(&self) -> Option<ExecRef> {
        None
    }

    /// How long the stage keeps polling (with a probe context) before it parks while jobs are
    /// in flight. Default 20 us; zero never spins.
    fn spin(&self) -> Duration {
        Duration::from_micros(20)
    }

    /// The node's default name in error reports.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

/// True for the context a device stage probes with while it spins
/// ([`Pipe::try_run`](super::Pipe::try_run)): a device must not arm its interrupt (or register
/// anything) for it, and the stage polls again soon with a real waker before it parks.
#[inline]
pub fn is_probe(cx: &Context<'_>) -> bool {
    is_try(cx)
}

/// What a device stage did ([`Report::device`](super::Report::device),
/// [`GraphHandle::device_stats`](super::GraphHandle::device_stats)).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeviceStats {
    /// Jobs started (closed by `flush` or by filling up).
    pub jobs: u64,
    /// Blocks completed and forwarded.
    pub blocks: u64,
    /// Doorbells rung (`flush` calls).
    pub flushes: u64,
    /// Most jobs in flight at once (never above the window).
    pub max_jobs_in_flight: usize,
    /// Most blocks in flight at once.
    pub max_blocks_in_flight: usize,
}

/// A device stage's statistics: written by its pipe (Relaxed, at job granularity), read by
/// anyone.
#[derive(Default)]
pub(crate) struct DeviceCell {
    jobs: AtomicU64,
    blocks: AtomicU64,
    flushes: AtomicU64,
    max_jobs: AtomicUsize,
    max_blocks: AtomicUsize,
}

impl DeviceCell {
    pub(crate) fn snapshot(&self) -> DeviceStats {
        DeviceStats {
            jobs: self.jobs.load(Relaxed),
            blocks: self.blocks.load(Relaxed),
            flushes: self.flushes.load(Relaxed),
            max_jobs_in_flight: self.max_jobs.load(Relaxed),
            max_blocks_in_flight: self.max_blocks.load(Relaxed),
        }
    }
}

/// Where a device stage is in its life.
enum State {
    Run,
    /// The input ended and every completion was forwarded; the tail finished: wait for its
    /// stashes to drain, then report.
    Closing,
    /// An abnormal end: quiesce the device, then release the blocks and report.
    Quiesce(Result<(), FlowError>),
}

/// Whether the device was quiesced (see `Drop`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Quiesced {
    No,
    /// `poll_quiesce` returned `Pending`: in progress.
    Pending,
    /// Inside a quiesce call, or a call that never returned (it panicked): the blocks in
    /// flight are leaked rather than released.
    Started,
    Yes,
}

/// The framework's driver for a [`Device`]: the head of the device's pipe (see the
/// [module docs](self)).
pub(crate) struct DeviceStage<D: Device> {
    dev: Option<D>,
    reader: Option<Reader<D::In>>,
    tail: SegRef<D::Out>,
    ctl: Arc<SegCtl>,
    /// Submitted, not yet completed, oldest first: kept so they outlive the device's use.
    inflight: VecDeque<SharedBlock<D::In>>,
    /// Read from the queue, not yet submitted (no more than the window has room for).
    ready: VecDeque<SharedBlock<D::In>>,
    /// Blocks still in flight of each closed job, oldest first.
    jobs: VecDeque<usize>,
    /// Blocks in the open job.
    open: usize,
    window: usize,
    per_job: usize,
    /// Something was submitted since the last flush.
    unflushed: bool,
    input_closed: bool,
    state: State,
    quiesced: Quiesced,
    stats: Arc<DeviceCell>,
    jobs_started: u64,
    blocks_done: u64,
    flushes: u64,
    max_jobs: usize,
    max_blocks: usize,
    /// The tail's `input_seq` at its last idle flush.
    flushed: u64,
    id: u64,
    name: String,
    wake_batch: Option<usize>,
    no_timeout: bool,
}

impl<D: Device> DeviceStage<D> {
    pub(crate) fn new(
        dev: D,
        id: u64,
        name: String,
        reader: Reader<D::In>,
        tail: SegRef<D::Out>,
        stats: Arc<DeviceCell>,
    ) -> Self {
        let window = dev.window().max(1);
        let per_job = dev.blocks_per_job().max(1);
        let (ctl, flushed) = {
            let seg = tail.lock();
            (Arc::clone(&seg.ctl), seg.input_seq)
        };
        Self {
            dev: Some(dev),
            reader: Some(reader),
            tail,
            ctl,
            inflight: VecDeque::with_capacity(window * per_job),
            ready: VecDeque::with_capacity(window * per_job),
            jobs: VecDeque::with_capacity(window),
            open: 0,
            window,
            per_job,
            unflushed: false,
            input_closed: false,
            state: State::Run,
            quiesced: Quiesced::No,
            stats,
            jobs_started: 0,
            blocks_done: 0,
            flushes: 0,
            max_jobs: 0,
            max_blocks: 0,
            flushed,
            id,
            name,
            wake_batch: None,
            no_timeout: false,
        }
    }

    /// Blocks that may be submitted now without exceeding the window.
    #[inline]
    fn room(&self) -> usize {
        let open_job = usize::from(self.open > 0);
        let free_jobs = self.window.saturating_sub(self.jobs.len() + open_job);
        let in_open = if self.open > 0 {
            self.per_job - self.open
        } else {
            0
        };
        free_jobs * self.per_job + in_open
    }

    /// The open job is complete (full, or flushed).
    fn close_job(&mut self) {
        if self.open == 0 {
            return;
        }
        self.jobs.push_back(self.open);
        self.open = 0;
        self.jobs_started += 1;
        self.stats.jobs.store(self.jobs_started, Relaxed);
    }

    /// Records the in-flight peaks after a submit.
    #[inline]
    fn note_in_flight(&mut self) {
        let jobs = self.jobs.len() + usize::from(self.open > 0);
        debug_assert!(jobs <= self.window, "device stage exceeded its window");
        if jobs > self.max_jobs {
            self.max_jobs = jobs;
            self.stats.max_jobs.store(jobs, Relaxed);
        }
        if self.inflight.len() > self.max_blocks {
            self.max_blocks = self.inflight.len();
            self.stats.max_blocks.store(self.max_blocks, Relaxed);
        }
    }

    /// The oldest block in flight completed: release it.
    #[inline]
    fn completed(&mut self) {
        drop(self.inflight.pop_front());
        match self.jobs.front_mut() {
            Some(left) => {
                *left -= 1;
                if *left == 0 {
                    self.jobs.pop_front();
                }
            }
            // A device that completes blocks of the job it has not been told to start yet.
            None => self.open = self.open.saturating_sub(1),
        }
        self.blocks_done += 1;
        self.stats.blocks.store(self.blocks_done, Relaxed);
    }

    /// Leaves the input queue (with a reason for its producer's cancel report), or drops it.
    fn leave_input(&mut self, reason: Option<Reason>) {
        match (self.reader.take(), reason) {
            (Some(r), Some(reason)) => r.leave(reason),
            (r, _) => drop(r),
        }
    }

    /// An abnormal end: abort the tail with `error` and quiesce before reporting it.
    fn abnormal(&mut self, seg: &mut Segment<D::Out>, error: FlowError, leave: bool) {
        let reason = error.clone().into_reason();
        seg.abort(reason.clone());
        self.leave_input(leave.then_some(reason));
        self.state = State::Quiesce(Err(error));
    }

    fn device_failed(&mut self, seg: &mut Segment<D::Out>, error: Reason) {
        let e = FlowError::Processor {
            node: self.name.clone(),
            error,
        };
        self.abnormal(seg, e, true);
    }

    /// Before the pipe waits: publish what entered the tail and wake its parked consumers.
    #[inline]
    fn idle(&mut self, seg: &mut Segment<D::Out>) {
        seg.publish();
        if seg.input_seq != self.flushed {
            self.flushed = seg.input_seq;
            seg.flush();
        }
    }

    /// Quiesces the device on the calling thread (where the stage cannot wait).
    fn quiesce_now(&mut self) {
        if !matches!(self.quiesced, Quiesced::No | Quiesced::Pending) {
            return;
        }
        if let Some(dev) = self.dev.as_mut() {
            self.quiesced = Quiesced::Started;
            dev.quiesce();
            self.quiesced = Quiesced::Yes;
        }
    }

    /// Reads input into `ready` (at most `want` blocks). `None` if the input ended with an
    /// abort (handled).
    fn read(
        &mut self,
        seg: &mut Segment<D::Out>,
        cx: Option<&mut Context<'_>>,
        want: usize,
    ) -> Option<bool> {
        let reader = self.reader.as_mut()?;
        let ready = &mut self.ready;
        let mut take = |input: Input<'_, D::In>| {
            ready.push_back(input.into_shared());
            std::ops::ControlFlow::Continue(())
        };
        let batch = match cx {
            None => reader.try_batch(want, &mut take),
            Some(cx) => match reader.poll_batch(cx, want, &mut take) {
                Poll::Ready(b) => b,
                Poll::Pending => Batch::Empty,
            },
        };
        match batch {
            Batch::Items(_) => Some(true),
            Batch::Empty => Some(false),
            Batch::Ended(End::Close) => {
                self.input_closed = true;
                // Everything was read: the subscription is done.
                self.reader = None;
                Some(true)
            }
            Batch::Ended(End::Abort(reason)) => {
                self.reader = None;
                self.abnormal(seg, FlowError::Aborted(reason), false);
                None
            }
        }
    }
}

impl<D: Device> Head for DeviceStage<D> {
    fn poll(&mut self, cx: &mut Context<'_>, budget: usize) -> HeadStep {
        let try_mode = is_try(cx);
        let tail = Arc::clone(&self.tail);
        let mut seg = tail.lock();
        let mut done = 0;
        let mut submitted = 0;
        loop {
            let flags = seg.ctl.flags();
            if flags & STOPPED != 0 && !matches!(self.state, State::Quiesce(_)) {
                let reason = seg.ctl.stop_reason();
                self.abnormal(&mut seg, FlowError::Aborted(reason), true);
            } else if flags & LOCKREQ_MASK != 0 {
                // An editor waits for the tail: hand it over between two steps.
                seg.publish();
                MutexGuard::unlocked_fair(&mut seg, std::hint::spin_loop);
                continue;
            }
            match self.state {
                State::Run => {}
                State::Quiesce(_) => {
                    if matches!(self.quiesced, Quiesced::No | Quiesced::Pending) {
                        let dev = self.dev.as_mut().expect("device present");
                        self.quiesced = Quiesced::Started;
                        if dev.poll_quiesce(cx).is_pending() {
                            self.quiesced = Quiesced::Pending;
                            self.idle(&mut seg);
                            release(seg);
                            return HeadStep::Wait {
                                progressed: done > 0,
                            };
                        }
                        self.quiesced = Quiesced::Yes;
                    }
                    // The device no longer touches anything: release the blocks.
                    self.inflight.clear();
                    self.ready.clear();
                    self.leave_input(None);
                    let State::Quiesce(result) = std::mem::replace(&mut self.state, State::Run)
                    else {
                        unreachable!()
                    };
                    release(seg);
                    return HeadStep::Done(result);
                }
                State::Closing => {
                    let drained = seg.try_drain((!try_mode).then(|| cx.waker())) || seg.cancelled();
                    if drained {
                        seg.flush();
                    } else if !try_mode {
                        self.ctl.driver.register(cx.waker());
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
            }
            // D4: while the tail holds a stash, the device keeps its outputs.
            if seg.stashed() && !seg.try_drain((!try_mode).then(|| cx.waker())) && !seg.cancelled()
            {
                self.idle(&mut seg);
                if !try_mode {
                    self.ctl.driver.register(cx.waker());
                }
                release(seg);
                return HeadStep::Wait {
                    progressed: done > 0,
                };
            }
            if seg.cancelled() {
                let reason = seg.ctl.cancel_reason();
                // Lossy taps end cleanly (they saw every block); the abort below seals the rest.
                seg.cancel_taps();
                self.abnormal(&mut seg, FlowError::Cancelled(reason), true);
                continue;
            }

            let mut progress = false;
            // 1. Completions first, in order.
            let mut failed = None;
            while !self.inflight.is_empty() {
                let dev = self.dev.as_mut().expect("device present");
                match dev.poll_complete(cx) {
                    Poll::Ready(Ok(out)) => {
                        self.completed();
                        seg.push_shared(out);
                        done += 1;
                        progress = true;
                        if seg.ctl.flags() & INTERRUPT != 0 {
                            break;
                        }
                    }
                    Poll::Ready(Err(error)) => {
                        failed = Some(error);
                        break;
                    }
                    Poll::Pending => break,
                }
            }
            if let Some(error) = failed {
                self.device_failed(&mut seg, error);
                continue;
            }
            if seg.ctl.flags() & INTERRUPT != 0 {
                seg.publish();
                continue;
            }

            // 2. Input, as much as the window has room for.
            if !self.input_closed {
                let want = self
                    .room()
                    .saturating_sub(self.ready.len())
                    .min(budget.saturating_sub(submitted));
                if want > 0 {
                    match self.read(&mut seg, None, want) {
                        None => continue,
                        Some(got) => progress |= got,
                    }
                }
            }

            // 3. Submit while the device is ready and the window has room.
            while !self.ready.is_empty() && self.room() > 0 {
                let dev = self.dev.as_mut().expect("device present");
                let next = self.ready.front().expect("checked");
                match dev.poll_ready(cx, next) {
                    Poll::Ready(Ok(())) => {
                        if let Err(error) = dev.submit(next) {
                            failed = Some(error);
                            break;
                        }
                        let block = self.ready.pop_front().expect("checked");
                        self.inflight.push_back(block);
                        self.open += 1;
                        self.unflushed = true;
                        self.note_in_flight();
                        if self.open == self.per_job {
                            self.close_job();
                        }
                        submitted += 1;
                        progress = true;
                    }
                    Poll::Ready(Err(error)) => {
                        failed = Some(error);
                        break;
                    }
                    Poll::Pending => break,
                }
            }
            if self.unflushed {
                // One doorbell per step; it starts the partial job too.
                self.unflushed = false;
                self.dev.as_mut().expect("device present").flush();
                self.close_job();
                self.flushes += 1;
                self.stats.flushes.store(self.flushes, Relaxed);
            }
            if let Some(error) = failed {
                self.device_failed(&mut seg, error);
                continue;
            }

            // 4. The end: the input closed and every block came back.
            if self.input_closed && self.ready.is_empty() && self.inflight.is_empty() {
                seg.finish();
                self.state = State::Closing;
                continue;
            }
            if done >= budget || submitted >= budget {
                seg.publish();
                release(seg);
                return HeadStep::Yield;
            }
            if progress {
                continue;
            }

            // 5. Nothing moved. An input abort is seen even while the window is full (a
            // peek; the stage is not registered on its input then, so it sees the abort at
            // its next wakeup: a completion, an edit, or a thread executor's park timeout).
            if !self.input_closed
                && self.reader.as_ref().is_some_and(Reader::is_aborted)
                && self.read(&mut seg, None, 1).is_none()
            {
                continue;
            }
            // The device calls above registered `cx` (unless probing); register the editors'
            // waker, and the input if more could be submitted.
            self.idle(&mut seg);
            if try_mode {
                release(seg);
                return HeadStep::Wait {
                    progressed: done > 0,
                };
            }
            self.ctl.driver.register(cx.waker());
            if seg.ctl.flags() & (STOPPED | LOCKREQ_MASK) != 0 {
                continue;
            }
            if !self.input_closed && self.ready.is_empty() && self.room() > 0 {
                if let Some(r) = self.reader.as_mut() {
                    let wake_batch = self.wake_batch.unwrap_or(r.wait_mode().0);
                    r.set_wait(wake_batch, self.no_timeout);
                }
                let want = self.room().min(budget.saturating_sub(submitted)).max(1);
                match self.read(&mut seg, Some(&mut *cx), want) {
                    None => continue,
                    Some(true) => continue,
                    Some(false) => {}
                }
            }
            release(seg);
            return HeadStep::Wait {
                progressed: done > 0,
            };
        }
    }

    fn fail(&mut self, error: &FlowError) {
        let reason = error.clone().into_reason();
        // A panic inside a poll released the lock while unwinding.
        self.tail.lock().abort(reason.clone());
        // Nothing may go back to a pool before the device is quiet: blocks in flight are
        // released only if the quiesce completed here (or before). Otherwise (a quiesce that
        // panicked, now or earlier) they stay for `Drop`, which leaks them. Blocks in `ready`
        // were never submitted.
        self.quiesce_now();
        if self.quiesced == Quiesced::Yes {
            self.inflight.clear();
        }
        self.ready.clear();
        self.leave_input(Some(reason));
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
        if self.inflight.is_empty() {
            if let Some(dev) = self.dev.take() {
                states.push((self.id, Box::new(dev) as Box<dyn Any + Send>));
            }
        }
        states
    }

    fn set_wake_batch(&mut self, n: usize) {
        self.wake_batch = Some(n);
        if let Some(r) = self.reader.as_mut() {
            r.set_wake_batch(n);
        }
    }

    fn set_no_timeout(&mut self) {
        self.no_timeout = true;
        if let Some(r) = self.reader.as_mut() {
            r.set_no_timeout(true);
        }
    }

    fn spin_hint(&self) -> Option<Duration> {
        match (&self.dev, self.inflight.is_empty()) {
            (Some(dev), false) => Some(dev.spin()),
            _ => None,
        }
    }
}

impl<D: Device> Drop for DeviceStage<D> {
    fn drop(&mut self) {
        if self.inflight.is_empty() {
            return;
        }
        // Released only once the device is known to be quiet: if quiescing panics (or did
        // before), the blocks are leaked instead of going back to their pool.
        let blocks = std::mem::ManuallyDrop::new(std::mem::take(&mut self.inflight));
        if matches!(self.quiesced, Quiesced::No | Quiesced::Pending) {
            self.quiesce_now();
        }
        if self.quiesced == Quiesced::Yes {
            drop(std::mem::ManuallyDrop::into_inner(blocks));
        }
    }
}
