//! Runtime edits: changing a running graph ([`GraphHandle`]).
//!
//! A [`GraphHandle`] (from [`RunningGraph::handle`](super::RunningGraph::handle); `Clone`,
//! `Send + Sync`) edits the graph while it runs, under full load, while it is stalled on
//! backpressure, and while it is idle:
//!
//! | operation | where | how |
//! |---|---|---|
//! | [`insert`](GraphHandle::insert) | a fused edge, a subscription (at the head of the subscriber's pipe), a queue's input ([`QueueRef::input`](super::QueueRef::input)) | spliced into the segment tree under its lock |
//! | [`insert_async`](GraphHandle::insert_async) | a subscription | the subscriber's cursor is handed to the async processor's new pipe, which feeds the subscriber through a new queue |
//! | [`attach`](GraphHandle::attach) | a queue with a spare cursor slot (lockstep), or any queue (lossy) | a [`Fragment`] joins as a new subscriber: producer-mediated and lockstep, or behind a lossy tap spliced around the queue's writer ([`TeePolicy::Lossy`]) |
//! | [`remove`](GraphHandle::remove) / [`remove_async`](GraphHandle::remove_async) | a node | its outputs are spliced into its parent / its cursor is handed back behind its last block |
//! | [`detach`](GraphHandle::detach) | a subscription | the subscriber leaves and finishes |
//! | [`with_processor`](GraphHandle::with_processor) | a node | a closure runs on the processor under its segment's lock, on the caller's thread |
//! | [`stop`](GraphHandle::stop) | the graph | drain or abort everything |
//!
//! Every topology edit and every stop returns an [`Edit`]: [`wait`](Edit::wait) for it, or
//! `.await` it ([`with_processor`](GraphHandle::with_processor) runs synchronously and returns
//! its closure's result). Validation errors (a gone edge, an unsupported position) resolve it
//! at once, like edits that apply before the call returns; an async removal and a stop resolve
//! later. It resolves to
//! [`Applied`], which carries the edit's `switch_seq`: the sequence number, in the numbering of
//! the edited position's input (a subscription's queue positions, a queue's write positions,
//! an inlet's push count), of the first block that takes the new path.
//!
//! # Guarantees
//!
//! - **G1, exactly once:** every block is delivered exactly once on each path, across an edit.
//! - **G2, order:** blocks keep their order on every path.
//! - **G3, clean cut:** an inserted node sees exactly the blocks from `switch_seq` on; a
//!   removed one exactly those before it; a tap exactly those written from it on.
//! - **G4, no spurious end:** an edit never closes or aborts a stream (a detached subscriber
//!   finishes as if its input had closed).
//! - **G5, backpressure:** no queue ever holds more than its high-water mark because of an
//!   edit (a new queue has its own mark).
//! - **G6, type safety:** typed handles make a wrong block type a compile error (an insert of
//!   a processor of another type, a removal of a node whose input and output types differ);
//!   [`insert_dyn`](GraphHandle::insert_dyn) checks [`TypeId`]s first and
//!   leaves the graph untouched on a mismatch.
//! - **G7, liveness:** an edit completes while its target segment runs, waits for room or
//!   input, or sits idle, also on an inlet's segment when the editing thread is the pushing
//!   thread. Edits apply between two input blocks, never inside a processor call.
//!
//! Topology edits on one graph are serialized (by its topology lock);
//! [`with_processor`](GraphHandle::with_processor) and [`stop`](GraphHandle::stop) are
//! serialized per segment (with each other and with topology edits of the same segment), so a
//! `with_processor` on one segment may run while a topology edit or a stop works on another.
//! An edit racing the graph's end reports
//! [`EditError::Closed`] (or [`EditError::Gone`] for a node or edge already removed; the
//! nodes of a removed, detached or otherwise unreachable pipe are forgotten once it has
//! finished, and report `Gone` from then on). While a
//! [`remove_async`](GraphHandle::remove_async) hands an input back, structural edits of the
//! subscriber's pipe report [`EditError::Busy`].
//!
//! A processor of the wrong block type does not compile:
//!
//! ```compile_fail
//! use datastream_rs::flow::{Emitter, Graph, Input, Processor, Runtime};
//!
//! struct Narrow;
//! impl Processor for Narrow {
//!     type In = u32;
//!     type Out = u32;
//!     fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
//!         out.forward(input);
//!     }
//! }
//! struct Sink;
//! impl Processor for Sink {
//!     type In = u64;
//!     type Out = ();
//!     fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {}
//! }
//!
//! let mut g = Graph::new();
//! let inlet = g.inlet::<u64>();
//! let sink = g.add(Sink);
//! let edge = g.connect(inlet, sink); // EdgeRef<u64>
//! let running = g.start(&Runtime::new()).unwrap();
//! let _ = running.handle().insert(&edge, Narrow); // error: Narrow takes u32
//! ```
//!
//! An insert on an inline segment, by the pushing thread itself:
//!
//! ```
//! use datastream_rs::flow::{Emitter, Graph, Input, Processor, Runtime};
//!
//! struct AddTen;
//! impl Processor for AddTen {
//!     type In = u64;
//!     type Out = u64;
//!     fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
//!         out.emit(*input + 10);
//!     }
//! }
//! #[derive(Default)]
//! struct Collect(Vec<u64>);
//! impl Processor for Collect {
//!     type In = u64;
//!     type Out = ();
//!     fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
//!         self.0.push(*input);
//!     }
//! }
//!
//! let mut g = Graph::new();
//! let inlet = g.inlet::<u64>();
//! let sink = g.add(Collect::default());
//! let edge = g.connect(inlet, sink);
//! let mut running = g.start(&Runtime::new()).unwrap();
//! let mut tx = running.inlet(inlet);
//! let handle = running.handle();
//! tx.push(1).unwrap();
//! let added = handle.insert(&edge, AddTen).wait().unwrap();
//! assert_eq!(added.switch_seq, 1); // the second push is the first one through AddTen
//! tx.push(2).unwrap();
//! tx.close().unwrap();
//! let mut report = running.wait().unwrap();
//! assert_eq!(report.take(sink).unwrap().0, vec![1, 12]);
//! assert!(report.take(added.value).is_some());
//! ```

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::{Future, IntoFuture};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::Ordering::AcqRel;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::device::{Device, DeviceCell, DeviceStats};
use super::exec::{ExecRef, Runtime, SpawnError};
use super::graph::{
    short_type_name, AsyncRef, Attach, BuildError, DeviceRef, EdgeRef, Fragment, NodeRef, QueueRef,
};
use super::pipe::{async_head, panic_message, Completion, Pipe, PipeId, ThreadWake};
use super::queue::{self, EagerCredit, EdgeStats, Hwm, Queue, TeePolicy};
use super::segment::{
    release_grave, AnySeg, AsyncProcessor, Child, Ctl, Find, HandbackReq, LeafKind, LeafOp, Node,
    QueueTx, Remove, SegCtl, SegOps, Segment, Splice, States, TapCell, Tee, Untap, Wrap,
};
use super::{next_id, ByteLen, FlowError, Item, Reason};
use crate::datastream::Downstream;
use crate::Processor;

// ===================================================================================== public types

/// An edge's id without its block type (for [`GraphHandle::insert_dyn`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeId(pub u64);

impl<T> From<EdgeRef<T>> for EdgeId {
    fn from(e: EdgeRef<T>) -> Self {
        EdgeId(e.id())
    }
}

/// A node's id without its processor type (what [`GraphHandle::insert_dyn`] returns).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u64);

/// How a node leaves the graph ([`GraphHandle::remove`], [`GraphHandle::remove_async`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    /// Run the processor's `finish` first: what it emits there goes downstream.
    Drain,
    /// Take it out as it is.
    Discard,
}

/// How [`GraphHandle::stop`] ends the graph.
#[derive(Clone, Debug)]
pub enum Stop {
    /// Like closing every inlet: queued blocks are delivered and `finish` runs downstream.
    /// Pushes after the stop fail with [`FlowError::Closed`].
    Drain,
    /// Like an abort everywhere at once: queued blocks are dropped, `finish` does not run, and
    /// the graph ends with [`FlowError::Aborted`].
    Abort(Reason),
}

/// The result of an applied edit.
#[derive(Debug)]
pub struct Applied<R> {
    /// What the edit produced: a handle to an inserted node, a removed processor, a new edge.
    pub value: R,
    /// The sequence number of the first block on the new path (see the [module docs](self)).
    pub switch_seq: u64,
    /// From the call to the edit taking effect.
    pub latency: Duration,
}

impl<R> Applied<R> {
    fn map<S>(self, f: impl FnOnce(R) -> S) -> Applied<S> {
        Applied {
            value: f(self.value),
            switch_seq: self.switch_seq,
            latency: self.latency,
        }
    }
}

/// Why an edit was not applied.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum EditError {
    /// A type-erased processor's block type does not match the edge's.
    TypeMismatch {
        /// The edge's block type.
        expected: &'static str,
        /// The processor's.
        found: &'static str,
    },
    /// This kind of edit is not supported at that position (the message says which).
    Unsupported(&'static str),
    /// The queue has no spare cursor slot for a new subscriber ([`Queue::spare`]).
    NoSpareSlot,
    /// The node or edge is no longer part of the graph.
    Gone,
    /// The part of the graph the edit targets has finished (or the whole graph has).
    Closed,
    /// [`Edit::wait_timeout`] ran out; the edit may still apply.
    Timeout,
    /// The executor refused the new pipe.
    Spawn(SpawnError),
    /// The fragment cannot be built.
    Build(BuildError),
    /// A processor panicked during the edit (in `finish`, for a draining removal).
    Panicked(String),
    /// Another edit is still completing there: a [`remove_async`](GraphHandle::remove_async)
    /// in front of the subscriber is handing its input back. Retry once it has resolved.
    Busy,
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EditError::TypeMismatch { expected, found } => {
                write!(
                    f,
                    "type mismatch: the edge carries {expected}, the processor takes {found}"
                )
            }
            EditError::Unsupported(what) => write!(f, "unsupported edit: {what}"),
            EditError::NoSpareSlot => f.write_str("the queue has no spare subscriber slot"),
            EditError::Gone => f.write_str("the node or edge is no longer in the graph"),
            EditError::Closed => f.write_str("the target has finished"),
            EditError::Timeout => f.write_str("the edit did not complete in time"),
            EditError::Spawn(e) => write!(f, "the executor refused the new pipe: {e}"),
            EditError::Build(e) => write!(f, "invalid fragment: {e}"),
            EditError::Panicked(m) => write!(f, "a processor panicked during the edit: {m}"),
            EditError::Busy => f.write_str("another edit is still completing there"),
        }
    }
}

impl std::error::Error for EditError {}

/// A type-erased processor for [`GraphHandle::insert_dyn`]: its block type is checked against
/// the edge's when it is inserted.
pub struct DynProcessor {
    ty: Ty,
    name: &'static str,
    build: Box<dyn FnOnce(u64, Arc<SegCtl>) -> Box<dyn Any + Send> + Send>,
}

impl DynProcessor {
    /// Erases `p`'s type. Inserted processors take and emit the edge's block type.
    pub fn new<T: Item, P: Processor<In = T, Out = T>>(p: P) -> Self {
        Self {
            ty: Ty::of::<T>(),
            name: short_type_name::<P>(),
            build: Box::new(move |id, ctl| {
                let node: Box<dyn Wrap<T>> =
                    Box::new(Node::new(p, id, ctl, Vec::with_capacity(1), 1, false));
                Box::new(Some(node)) as Box<dyn Any + Send>
            }),
        }
    }

    /// The block type it takes and emits.
    pub fn block_type(&self) -> &'static str {
        self.ty.name
    }
}

impl fmt::Debug for DynProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynProcessor")
            .field("name", &self.name)
            .field("block", &self.ty.name)
            .finish()
    }
}

// ===================================================================================== Edit

/// An edit in flight. Most edits are applied before the call returns; a few (an async
/// removal, a stop) complete later. Wait for it with [`wait`](Self::wait), or `.await` it.
#[must_use = "an edit applies whether or not it is waited for, but its result says whether it did"]
pub struct Edit<R> {
    inner: Inner<R>,
}

enum Inner<R> {
    Done(Option<Result<Applied<R>, EditError>>),
    Slot(Arc<EditSlot>),
    Graph {
        completion: Arc<Completion>,
        value: Option<R>,
        t0: Instant,
        /// The graph's drain-stopped inline segments whose stashes have not drained yet:
        /// whoever waits for (or polls) a stop's edit pushes them, or a helper thread once a
        /// stop's edit is dropped unwaited.
        drain: Arc<DrainState>,
    },
}

/// The inline segments that drain stops finished and whose stashed blocks still have to go
/// into their queues before their part reports. One per graph, shared by every stop: each
/// segment is listed once however many stops name it, and at most one helper thread drives
/// the list.
#[derive(Default)]
pub(crate) struct DrainState {
    list: Mutex<DrainList>,
}

#[derive(Default)]
struct DrainList {
    segs: Vec<DrainSeg>,
    /// A helper thread drives `segs`; it clears this (under the lock) when it sees them all
    /// done, so a stop that finds it set leaves its segments to that thread.
    helper: bool,
}

/// An inline segment that `stop(Stop::Drain)` finished, whose stashed blocks still have to go
/// into their queues before its part reports.
///
/// From the stop on, only editors report the segment (its inlet can no longer own it): this
/// drain once the stash has drained, or an abort that takes it over first (`stop(Abort)`,
/// or the inlet's own abort or panic), which a drain sees as `SegCtl::reported`.
struct DrainSeg {
    seg: Arc<dyn AnySeg>,
    ctl: Arc<SegCtl>,
    /// A processor's `finish` panicked (the message).
    failed: Option<String>,
    /// Receives the segment's tree when it reports, to be dropped after the locks
    /// (`AnySeg::graveyard`, allocated with the entry).
    grave: Option<Box<dyn Any + Send>>,
}

/// A segment [`drive_drain`] is done with: its report (`None` if an abort reported it), made
/// under the segment's lock, and its tree. [`settle`] delivers the report and drops the tree
/// once the driver holds neither the segment nor the graph's drain list: dropping the tree may
/// run a block's or a stage's `Drop`, which may use the handle (stop the graph, and drop the
/// stop's edit, which takes the drain list), and the report wakes waiting tasks.
struct Drained {
    report: Option<(Result<(), FlowError>, States)>,
    grave: Box<dyn Any + Send>,
    /// Kept until the tree has been dropped.
    _entry: DrainSeg,
}

/// Pushes what the stopped inline segments in `drain` still hold, with `waker` registered on
/// queues that are still full. Each segment whose stash has drained (or that an abort has
/// reported) leaves the list for `done`, which the caller hands to [`settle`] after it has
/// released the drain list. True once the list is empty.
///
/// After a stop the inlets of these segments never wait on their queues' producer slots
/// again (every inlet call returns the stop's error), so `waker` may take them.
fn drive_drain(drain: &mut Vec<DrainSeg>, waker: Option<&Waker>, done: &mut Vec<Drained>) -> bool {
    let mut i = 0;
    while i < drain.len() {
        let d = &mut drain[i];
        let mut finished = false;
        let mut report = None;
        let mut grave = d.grave.take().unwrap_or_else(|| d.seg.graveyard());
        d.seg.with_locked(&d.ctl, &mut |s| {
            // Reported already: an abort took the segment over after the stop.
            if d.ctl.reported.load(std::sync::atomic::Ordering::Acquire) {
                finished = true;
                return;
            }
            if !(s.try_drain(waker) || s.cancelled()) {
                return;
            }
            finished = true;
            d.ctl
                .reported
                .store(true, std::sync::atomic::Ordering::Release);
            s.flush();
            let states =
                catch_unwind(AssertUnwindSafe(|| s.collect(&mut *grave))).unwrap_or_default();
            let result = match (&d.failed, s.cancelled()) {
                (Some(m), _) => Err(FlowError::Panicked {
                    node: "stop(Drain)".to_string(),
                    message: m.clone(),
                }),
                (None, true) => Err(FlowError::Cancelled(d.ctl.cancel_reason())),
                (None, false) => Ok(()),
            };
            report = Some((result, states));
        });
        if finished {
            done.push(Drained {
                report,
                grave,
                _entry: drain.remove(i),
            });
        } else {
            d.grave = Some(grave);
            i += 1;
        }
    }
    drain.is_empty()
}

/// Delivers what [`drive_drain`] finished: every segment's report, then the drops of their
/// trees. Call it holding no segment and not the drain list.
fn settle(completion: &Completion, mut done: Vec<Drained>) {
    for d in &mut done {
        if let Some((result, states)) = d.report.take() {
            completion.finish(result, states);
        }
    }
    for d in done {
        release_grave(d.grave);
    }
}

/// [`drive_drain`] under the drain list's lock, then [`settle`] after it.
fn drive_drain_once(drain: &DrainState, completion: &Completion, waker: Option<&Waker>) -> bool {
    let mut done = Vec::new();
    let empty = drive_drain(&mut drain.list.lock().segs, waker, &mut done);
    settle(completion, done);
    empty
}

/// How long a thread driving a drain parks between tries at most. The tries are woken by the
/// full queues' consumers (the thread's waker is registered there); this only bounds a missed
/// wake.
const DRAIN_PARK: Duration = Duration::from_millis(10);

/// [`drive_drain`] until done, parking the thread between tries (woken by the queues that
/// were full); false if `deadline` passed first.
fn drain_blocking(drain: &DrainState, completion: &Completion, deadline: Option<Instant>) -> bool {
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    while !drive_drain_once(drain, completion, Some(&waker)) {
        let mut park = DRAIN_PARK;
        if let Some(d) = deadline {
            let left = d.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            park = park.min(left);
        }
        std::thread::park_timeout(park);
    }
    true
}

/// A stop's edit was dropped unwaited: makes sure a helper thread drives the drain (one per
/// graph), or drives it here if none can be spawned.
fn drain_in_background(drain: &Arc<DrainState>, completion: &Arc<Completion>) {
    {
        let mut list = drain.list.lock();
        if list.segs.is_empty() || list.helper {
            return;
        }
        list.helper = true;
    }
    let (d, c) = (Arc::clone(drain), Arc::clone(completion));
    let spawned = std::thread::Builder::new()
        .name("flow:stop-drain".into())
        .spawn(move || {
            let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
            loop {
                let mut done = Vec::new();
                let empty = {
                    let mut list = d.list.lock();
                    let empty = drive_drain(&mut list.segs, Some(&waker), &mut done);
                    if empty {
                        // Under the lock: a stop that lists a segment after this sees the flag
                        // clear and starts another helper.
                        list.helper = false;
                    }
                    empty
                };
                settle(&c, done);
                if empty {
                    return;
                }
                std::thread::park_timeout(DRAIN_PARK);
            }
        });
    if spawned.is_err() {
        drain.list.lock().helper = false;
        drain_blocking(drain, completion, None);
    }
}

impl<R: 'static> Edit<R> {
    fn done(result: Result<Applied<R>, EditError>) -> Self {
        Self {
            inner: Inner::Done(Some(result)),
        }
    }

    /// True once the edit has completed (applied or failed).
    pub fn is_done(&self) -> bool {
        match &self.inner {
            Inner::Done(_) => true,
            Inner::Slot(slot) => slot.state.lock().result.is_some(),
            Inner::Graph {
                completion, drain, ..
            } => drive_drain_once(drain, completion, None) && completion.is_done(),
        }
    }

    /// Blocks until the edit completes. Do not call it on an async runtime's thread: `.await`
    /// the edit instead.
    pub fn wait(mut self) -> Result<Applied<R>, EditError> {
        self.wait_until(None)
    }

    /// [`wait`](Self::wait) for at most `timeout`: [`EditError::Timeout`] if it has not
    /// completed by then (it may still apply; wait again). The result is returned once.
    pub fn wait_timeout(&mut self, timeout: Duration) -> Result<Applied<R>, EditError> {
        self.wait_until(Some(Instant::now() + timeout))
    }

    fn wait_until(&mut self, deadline: Option<Instant>) -> Result<Applied<R>, EditError> {
        match &mut self.inner {
            Inner::Done(r) => r.take().unwrap_or(Err(EditError::Gone)),
            Inner::Slot(slot) => {
                let mut state = slot.state.lock();
                loop {
                    if let Some(r) = state.result.take() {
                        return convert(r);
                    }
                    match deadline {
                        None => slot.cond.wait(&mut state),
                        Some(d) => {
                            if slot.cond.wait_until(&mut state, d).timed_out()
                                && state.result.is_none()
                            {
                                return Err(EditError::Timeout);
                            }
                        }
                    }
                }
            }
            Inner::Graph {
                completion,
                value,
                t0,
                drain,
            } => {
                if !drain_blocking(drain, completion, deadline) {
                    return Err(EditError::Timeout);
                }
                let finished = match deadline {
                    None => {
                        completion.wait();
                        true
                    }
                    Some(d) => completion.wait_timeout(d.saturating_duration_since(Instant::now())),
                };
                if !finished {
                    return Err(EditError::Timeout);
                }
                let value = value.take().ok_or(EditError::Gone)?;
                Ok(Applied {
                    value,
                    switch_seq: 0,
                    latency: t0.elapsed(),
                })
            }
        }
    }
}

fn convert<R: 'static>(
    r: Result<(Box<dyn Any + Send>, u64, Duration), EditError>,
) -> Result<Applied<R>, EditError> {
    let (value, switch_seq, latency) = r?;
    let value = value.downcast::<R>().map_err(|_| EditError::TypeMismatch {
        expected: std::any::type_name::<R>(),
        found: "another type",
    })?;
    Ok(Applied {
        value: *value,
        switch_seq,
        latency,
    })
}

impl<R> fmt::Debug for Edit<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &self.inner {
            Inner::Done(_) => "done",
            Inner::Slot(_) => "pending",
            Inner::Graph { .. } => "until the graph ends",
        };
        f.debug_struct("Edit").field("state", &state).finish()
    }
}

impl<R: 'static> IntoFuture for Edit<R> {
    type Output = Result<Applied<R>, EditError>;
    type IntoFuture = EditFuture<R>;

    fn into_future(self) -> EditFuture<R> {
        EditFuture {
            edit: self,
            key: None,
        }
    }
}

/// The future of an [`Edit`] (`edit.await`).
pub struct EditFuture<R> {
    edit: Edit<R>,
    /// For a stop: this future's entry among the graph completion's waiters.
    key: Option<u64>,
}

// The value is only ever moved out whole, never pinned in place.
impl<R> Unpin for EditFuture<R> {}

impl<R: 'static> Future for EditFuture<R> {
    type Output = Result<Applied<R>, EditError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.edit.inner {
            Inner::Done(r) => Poll::Ready(r.take().unwrap_or(Err(EditError::Gone))),
            Inner::Slot(slot) => {
                let mut state = slot.state.lock();
                match state.result.take() {
                    Some(r) => Poll::Ready(convert(r)),
                    None => {
                        state.waker = Some(cx.waker().clone());
                        Poll::Pending
                    }
                }
            }
            Inner::Graph {
                completion, drain, ..
            } => {
                // A drain stop: push the stopped inlets' stashes without blocking the task. Any
                // inlet task parked on those queues was woken by the stop (it now sees the
                // stop), so the queues' producer slots may take this task's waker.
                drive_drain_once(drain, completion, Some(cx.waker()));
                #[cfg(all(test, not(loom)))]
                hooks::after_drain_try();
                // With stashes left, the full queues wake this task when room appears, unless
                // another driver (a helper thread, another waiter) has taken their producer
                // slots since. That driver is then the one woken, and the graph's end wakes this
                // task through its entry once that driver has finished the drain (if it gives
                // up first, see `GraphHandle::stop`). It may also have ended the graph since
                // this task's try, before the entry was registered: the end is checked either
                // way. Once the graph has ended every stopped segment has reported, so
                // `wait_until` finds the drain list done and returns at once.
                match completion.poll_done(cx, &mut this.key) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(()) => Poll::Ready(this.edit.wait_until(None)),
                }
            }
        }
    }
}

impl<R> Drop for Edit<R> {
    fn drop(&mut self) {
        // A drain stop nobody waits for still has to drain: on a helper thread (it may wait
        // for consumers that run on the dropping thread), or here if none can be spawned.
        if let Inner::Graph {
            completion, drain, ..
        } = &self.inner
        {
            drain_in_background(drain, completion);
        }
    }
}

impl<R> Drop for EditFuture<R> {
    fn drop(&mut self) {
        if let Inner::Graph { completion, .. } = &self.edit.inner {
            completion.forget(&mut self.key);
        }
    }
}

/// Tests only: a hook between a drain stop future's try at the drain and its check for the
/// graph's end, where another driver may end the graph.
#[cfg(all(test, not(loom)))]
pub(crate) mod hooks {
    use std::cell::RefCell;

    thread_local! {
        pub(crate) static AFTER_DRAIN_TRY: RefCell<Option<Box<dyn FnMut()>>> =
            const { RefCell::new(None) };
    }

    pub(super) fn after_drain_try() {
        let hook = AFTER_DRAIN_TRY.with(|h| h.borrow_mut().take());
        if let Some(mut f) = hook {
            f();
            AFTER_DRAIN_TRY.with(|h| *h.borrow_mut() = Some(f));
        }
    }
}

impl<R> fmt::Debug for EditFuture<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.edit.fmt(f)
    }
}

type SlotResult = Result<(Box<dyn Any + Send>, u64, Duration), EditError>;

/// Where an edit that completes later (on another thread) leaves its result.
pub(crate) struct EditSlot {
    state: Mutex<SlotState>,
    cond: Condvar,
    t0: Instant,
    /// Resolved (the result may have been taken since).
    done: std::sync::atomic::AtomicBool,
}

struct SlotState {
    result: Option<SlotResult>,
    waker: Option<Waker>,
}

impl EditSlot {
    fn new(t0: Instant) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SlotState {
                result: None,
                waker: None,
            }),
            cond: Condvar::new(),
            t0,
            done: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Resolved (applied or failed).
    fn is_resolved(&self) -> bool {
        self.done.load(std::sync::atomic::Ordering::Acquire)
    }

    fn set(&self, r: Result<(Box<dyn Any + Send>, u64), EditError>) {
        let latency = self.t0.elapsed();
        let waker = {
            let mut state = self.state.lock();
            state.result = Some(r.map(|(v, seq)| (v, seq, latency)));
            self.done.store(true, std::sync::atomic::Ordering::Release);
            state.waker.take()
        };
        self.cond.notify_all();
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// Resolves a pending edit exactly once: with a value, or (when dropped unused, e.g. inside a
/// package nobody took) with [`EditError::Closed`].
pub(crate) struct Completer(Option<Arc<EditSlot>>);

impl Completer {
    fn new(slot: &Arc<EditSlot>) -> Self {
        Self(Some(Arc::clone(slot)))
    }

    /// The value (boxed) and the edit's `switch_seq`.
    pub(crate) fn complete(mut self, r: Result<(Box<dyn Any + Send>, u64), EditError>) {
        if let Some(slot) = self.0.take() {
            slot.set(r);
        }
    }
}

impl Drop for Completer {
    fn drop(&mut self) {
        if let Some(slot) = self.0.take() {
            slot.set(Err(EditError::Closed));
        }
    }
}

// ===================================================================================== topology

/// A block type, by id (for checks) and name (for messages).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Ty {
    pub(crate) id: TypeId,
    pub(crate) name: &'static str,
}

impl Ty {
    pub(crate) fn of<T: 'static>() -> Self {
        Self {
            id: TypeId::of::<T>(),
            name: std::any::type_name::<T>(),
        }
    }

    pub(crate) fn short(&self) -> &'static str {
        let base = self.name.split('<').next().unwrap_or(self.name);
        base.rsplit("::").next().unwrap_or(base)
    }
}

impl PartialEq for Ty {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NodeKind {
    Sync,
    Async,
    Inlet,
    Entry,
    Outlet,
    Merge,
    Device,
}

impl NodeKind {
    fn as_str(self) -> &'static str {
        match self {
            NodeKind::Sync => "sync",
            NodeKind::Async => "async",
            NodeKind::Inlet => "inlet",
            NodeKind::Entry => "entry",
            NodeKind::Outlet => "outlet",
            NodeKind::Merge => "merge",
            NodeKind::Device => "device",
        }
    }
}

pub(crate) struct NodeInfo {
    pub(crate) name: String,
    pub(crate) kind: NodeKind,
    /// The segment it runs in (keyed by the segment's head node id; 0 for outlets).
    pub(crate) seg: u64,
    pub(crate) ty_in: Option<Ty>,
    pub(crate) ty_out: Option<Ty>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EdgeKind {
    Fused,
    Sub,
    QueueIn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Node(u64),
    Queue(u64),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct EdgeInfo {
    pub(crate) kind: EdgeKind,
    pub(crate) from: Endpoint,
    pub(crate) to: Endpoint,
    pub(crate) ty: Ty,
}

pub(crate) struct QueueInfo {
    pub(crate) producer: u64,
    /// The segment its writer is in.
    pub(crate) seg: u64,
    pub(crate) cfg: Queue,
    pub(crate) ty: Ty,
    /// Builds a lossy tap of this queue (`make_tap::<T>`).
    pub(crate) tap: MakeTap,
}

/// Builds a lossy tap of a queue of some block type `T` ([`make_tap`]).
pub(crate) type MakeTap = fn(Hwm, usize, u64, Arc<TapCell>, &Arc<SegCtl>) -> Tap;

/// A lossy tap made before the producer's segment is locked: nothing is allocated under the
/// lock.
pub(crate) struct Tap {
    /// `Option<Box<dyn Wrap<T>>>`: the tap, spliced around the queue's leaf.
    wrap: Box<dyn Any + Send>,
    /// The side queue's `Reader<T>`, read by the attached fragment's entry.
    reader: Box<dyn Any + Send>,
    /// Keeps every publish to the side queue fenced until the entry's pipe has its wait mode.
    credit: EagerCredit,
}

/// A lossy tap of a queue of `T` with side queue capacity `capacity` (see [`Tap`]).
pub(crate) fn make_tap<T: Item + ByteLen>(
    capacity: Hwm,
    wake_batch: usize,
    queue: u64,
    stats: Arc<TapCell>,
    ctl: &Arc<SegCtl>,
) -> Tap {
    let (w, r) = queue::lossy_queue::<T>(capacity, wake_batch);
    let credit = r.eager_credit();
    let tee: Box<dyn Wrap<T>> = Box::new(Tee::new(w, queue, stats, ctl));
    Tap {
        wrap: Box::new(Some(tee)),
        reader: Box::new(r),
        credit,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SegKind {
    Inline,
    Pipe,
    Tail,
}

pub(crate) struct SegInfo {
    pub(crate) kind: SegKind,
    pub(crate) seg: Arc<dyn AnySeg>,
    pub(crate) ctl: Arc<SegCtl>,
    pub(crate) exec: Option<String>,
    /// Being removed (an async head's handback is pending) or detached.
    pub(crate) closing: bool,
    /// A subscriber's segment while a `remove_async` in front of it is handing its input
    /// back (until the removal resolves): its input is about to change, so structural edits
    /// there report [`EditError::Busy`].
    pub(crate) pending: Option<Arc<EditSlot>>,
}

/// The running graph as edits see it: every node, edge, queue and segment by global id.
pub(crate) struct Topo {
    pub(crate) nodes: BTreeMap<u64, NodeInfo>,
    pub(crate) edges: BTreeMap<u64, EdgeInfo>,
    pub(crate) queues: BTreeMap<u64, QueueInfo>,
    pub(crate) segs: HashMap<u64, SegInfo>,
    /// Every lossy tap's counters, by subscription edge.
    pub(crate) taps: HashMap<u64, Arc<TapCell>>,
    /// Every device stage's counters, by node.
    pub(crate) devices: HashMap<u64, Arc<DeviceCell>>,
    /// Pipes that finished and whose segments are still known (see [`Topo::prune`]).
    pub(crate) finished: HashSet<u64>,
}

impl Topo {
    fn edge(&self, id: u64) -> Result<EdgeInfo, EditError> {
        self.edges.get(&id).copied().ok_or(EditError::Gone)
    }

    fn node(&self, id: u64) -> Result<&NodeInfo, EditError> {
        self.nodes.get(&id).ok_or(EditError::Gone)
    }

    /// Segment `id` for a structural edit: not closing, and no handback pending.
    fn seg(&self, id: u64) -> Result<&SegInfo, EditError> {
        let s = self.seg_any(id)?;
        match &s.pending {
            Some(slot) if !slot.is_resolved() => Err(EditError::Busy),
            _ => Ok(s),
        }
    }

    /// Segment `id` if it is not closing (for edits that do not change its tree or input).
    fn seg_any(&self, id: u64) -> Result<&SegInfo, EditError> {
        match self.segs.get(&id) {
            Some(s) if !s.closing => Ok(s),
            Some(_) => Err(EditError::Closed),
            None => Err(EditError::Gone),
        }
    }

    /// Forgets the segments of pipes that finished and can no longer be reached by an edit:
    /// removed or detached ones (`closing`), and those no live producer feeds any more (every
    /// queue they subscribe to lost its producer), in cascade. Their nodes and every edge
    /// touching those go too. A queue they wrote goes once nothing subscribes to it any more:
    /// a downstream pipe still draining it keeps its subscription edge (and so its handle)
    /// until it finishes itself. The forgotten `SegInfo`s go to `garbage`, to be dropped after
    /// the topology's lock is released. Lossy taps' and devices' counters stay (they are
    /// small, and `edge_stats`/`device_stats` still answer for them).
    ///
    /// A finished pipe that a live producer still feeds stays in `finished` until that
    /// producer is forgotten; it is looked at again only when another pipe finishes (the only
    /// event that can make it prunable), not at every edit.
    fn prune(&mut self, finished: Vec<u64>, garbage: &mut Vec<SegInfo>) {
        self.finished.extend(finished);
        loop {
            let mut forgot = false;
            let candidates: Vec<u64> = self.finished.iter().copied().collect();
            for id in candidates {
                let Some(info) = self.segs.get(&id) else {
                    self.finished.remove(&id);
                    continue;
                };
                if info.kind == SegKind::Inline {
                    self.finished.remove(&id);
                    continue;
                }
                // Fed: subscribed to a queue whose producer's segment is still known.
                let fed = self.edges.values().any(|e| {
                    e.kind == EdgeKind::Sub
                        && matches!(e.to, Endpoint::Node(n)
                            if self.nodes.get(&n).is_some_and(|ni| ni.seg == id))
                        && matches!(e.from, Endpoint::Queue(q)
                            if self.queues.get(&q).is_some_and(|qi| self.segs.contains_key(&qi.seg)))
                });
                if !info.closing && fed {
                    continue;
                }
                self.finished.remove(&id);
                garbage.extend(self.segs.remove(&id));
                let nodes: Vec<u64> = self
                    .nodes
                    .iter()
                    .filter(|(_, n)| n.seg == id)
                    .map(|(nid, _)| *nid)
                    .collect();
                for n in &nodes {
                    self.nodes.remove(n);
                }
                let touches = |e: &Endpoint| matches!(e, Endpoint::Node(n) if nodes.contains(n));
                self.edges
                    .retain(|_, e| !touches(&e.from) && !touches(&e.to));
                forgot = true;
            }
            // Queues whose producer is forgotten and that nobody subscribes to any more.
            let edges = &self.edges;
            let segs = &self.segs;
            self.queues.retain(|qid, qi| {
                segs.contains_key(&qi.seg)
                    || edges.values().any(|e| e.from == Endpoint::Queue(*qid))
            });
            if !forgot {
                return;
            }
        }
    }

    /// The node an edge from `a` hangs below in its segment's tree: `a` itself for a sync
    /// node, the segment's roots (`None`) for an inlet, an async head or a fragment's entry.
    fn parent_of(&self, a: u64) -> Option<u64> {
        match self.nodes.get(&a).map(|n| n.kind) {
            Some(NodeKind::Sync) => Some(a),
            _ => None,
        }
    }

    fn edges_where(&self, f: impl Fn(&EdgeInfo) -> bool) -> Vec<u64> {
        self.edges
            .iter()
            .filter(|(_, e)| f(e))
            .map(|(id, _)| *id)
            .collect()
    }

    fn set_producer(&mut self, to: Endpoint, producer: u64) {
        if let Endpoint::Queue(q) = to {
            if let Some(qi) = self.queues.get_mut(&q) {
                qi.producer = producer;
            }
        }
    }

    fn add_edge(&mut self, kind: EdgeKind, from: Endpoint, to: Endpoint, ty: Ty) -> u64 {
        let id = next_id();
        self.edges.insert(id, EdgeInfo { kind, from, to, ty });
        id
    }

    fn merge(&mut self, other: Topo) {
        self.nodes.extend(other.nodes);
        self.edges.extend(other.edges);
        self.queues.extend(other.queues);
        self.segs.extend(other.segs);
        self.taps.extend(other.taps);
        self.devices.extend(other.devices);
    }

    /// Takes node `id` out of the topology after its removal from the tree (see
    /// [`GraphHandle::remove`] for which edge ids survive).
    fn unlink(&mut self, id: u64, e_in: u64, outs: &[u64]) {
        let ein = self.edges[&e_in];
        match (ein.kind, ein.from) {
            (EdgeKind::Sub, _) => {
                // Exactly one fused output (checked): the subscription now feeds its target.
                if let Some(eo) = self.edges.remove(&outs[0]) {
                    if let Some(e) = self.edges.get_mut(&e_in) {
                        e.to = eo.to;
                    }
                }
            }
            (_, Endpoint::Node(a)) => {
                let single = match outs {
                    [o] => Some((*o, self.edges[o])),
                    _ => None,
                };
                match single {
                    Some((o, eo)) if eo.kind == EdgeKind::Fused => {
                        self.edges.remove(&o);
                        if let Some(e) = self.edges.get_mut(&e_in) {
                            e.to = eo.to;
                        }
                    }
                    _ => {
                        self.edges.remove(&e_in);
                        for o in outs {
                            if let Some(e) = self.edges.get_mut(o) {
                                e.from = Endpoint::Node(a);
                                let to = e.to;
                                if e.kind == EdgeKind::QueueIn {
                                    self.set_producer(to, a);
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        self.nodes.remove(&id);
    }
}

/// What a [`GraphHandle`] shares.
pub(crate) struct GraphCore {
    pub(crate) completion: Arc<Completion>,
    pub(crate) rt: Runtime,
    /// The topology; also serializes edits.
    pub(crate) topo: Mutex<Topo>,
    /// Drain stops still pushing stashed blocks (see [`GraphHandle::stop`]).
    pub(crate) drain: Arc<DrainState>,
}

impl GraphCore {
    /// Locks the topology, first forgetting the segments of pipes that finished and can no
    /// longer be edited ([`Topo::prune`]). What it forgets is dropped after the lock.
    fn lock_topo(&self) -> TopoGuard<'_> {
        let mut topo = self.topo.lock();
        let mut garbage = Vec::new();
        let finished = self.completion.take_finished_pipes();
        // Only a pipe finishing can make a pipe prunable (see `Topo::prune`).
        if !finished.is_empty() {
            topo.prune(finished, &mut garbage);
        }
        TopoGuard { topo, garbage }
    }
}

/// The locked topology, plus what pruning took out of it. Fields drop in order: the lock is
/// released before the garbage is dropped.
struct TopoGuard<'a> {
    topo: parking_lot::MutexGuard<'a, Topo>,
    #[allow(dead_code)] // Only dropped.
    garbage: Vec<SegInfo>,
}

impl std::ops::Deref for TopoGuard<'_> {
    type Target = Topo;
    fn deref(&self) -> &Topo {
        &self.topo
    }
}

impl std::ops::DerefMut for TopoGuard<'_> {
    fn deref_mut(&mut self) -> &mut Topo {
        &mut self.topo
    }
}

/// A node of a [`Topology`].
#[derive(Clone, Debug)]
pub struct NodeView {
    /// Its id ([`NodeRef::id`] and friends).
    pub id: u64,
    /// The processor's short type name and its id (`Name#id`).
    pub name: String,
    /// `sync`, `async`, `inlet`, `entry`, `outlet`, `merge` or `device`.
    pub kind: &'static str,
    /// The segment (pipe or inline segment) it runs in, by its head's id; 0 for outlets.
    pub segment: u64,
    /// Block type it takes (`-` for inlets and entries).
    pub input: &'static str,
    /// Block type it emits (`-` for outlets).
    pub output: &'static str,
    /// The executor its pipe runs on (`None` for inline segments, outlets, and pipes an edit
    /// spawned).
    pub executor: Option<String>,
}

/// A queue of a [`Topology`].
#[derive(Clone, Debug)]
pub struct QueueView {
    /// Its id ([`QueueRef::id`]).
    pub id: u64,
    /// The node whose output it is.
    pub producer: u64,
    /// Its subscriptions (lockstep and lossy).
    pub subscribers: usize,
    /// The block type it carries (short name).
    pub block: &'static str,
    /// Its configuration.
    pub config: Queue,
}

/// An edge of a [`Topology`].
#[derive(Clone, Debug)]
pub struct EdgeView {
    /// Its id ([`EdgeRef::id`]).
    pub id: u64,
    /// `fused`, `subscription`, `lossy-tap` (a lossy subscription) or `queue-input`.
    pub kind: &'static str,
    /// `#id` of a node, or `q#id` of a queue.
    pub from: String,
    /// `#id` of a node, or `q#id` of a queue.
    pub to: String,
    /// The block type it carries (short name).
    pub block: &'static str,
}

/// A snapshot of a running graph's topology ([`GraphHandle::describe`]). Its `Display` lists
/// nodes, queues and edges one per line.
#[derive(Clone, Debug)]
pub struct Topology {
    /// Every node, by id.
    pub nodes: Vec<NodeView>,
    /// Every queue, by id.
    pub queues: Vec<QueueView>,
    /// Every edge, by id.
    pub edges: Vec<EdgeView>,
}

impl fmt::Display for Topology {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "nodes:")?;
        for n in &self.nodes {
            writeln!(
                f,
                "  #{:<6} {:<7} {:<32} {} -> {}  (segment #{}{})",
                n.id,
                n.kind,
                n.name,
                n.input,
                n.output,
                n.segment,
                n.executor
                    .as_deref()
                    .map(|e| format!(" on {e:?}"))
                    .unwrap_or_default()
            )?;
        }
        writeln!(f, "queues:")?;
        for q in &self.queues {
            writeln!(
                f,
                "  q#{:<5} after #{} carrying {}, {} subscriber(s), {:?}",
                q.id, q.producer, q.block, q.subscribers, q.config.hwm
            )?;
        }
        writeln!(f, "edges:")?;
        for e in &self.edges {
            writeln!(
                f,
                "  e#{:<5} {:<12} {} -> {} ({})",
                e.id, e.kind, e.from, e.to, e.block
            )?;
        }
        Ok(())
    }
}

// ===================================================================================== handle

/// Edits a running graph. Cloneable, `Send + Sync`; outlives the [`RunningGraph`]'s
/// `wait` borrow. See the [module docs](self) for what each edit does and guarantees.
///
/// Calling the handle from inside a processor of the segment being edited deadlocks (the
/// processor runs under that segment's lock); so does editing from a
/// [`with_processor`](Self::with_processor) closure.
///
/// [`RunningGraph`]: super::RunningGraph
#[derive(Clone)]
pub struct GraphHandle {
    core: Arc<GraphCore>,
}

/// Runs `f` with segment `info` locked for an editor; `Closed` if the segment has finished,
/// `Panicked` if a processor panics in `f`.
fn locked<R>(
    info: &SegInfo,
    f: impl FnOnce(&mut dyn SegOps) -> Result<R, EditError>,
) -> Result<R, EditError> {
    let mut f = Some(f);
    let mut out = None;
    info.seg.with_locked(&info.ctl, &mut |s| {
        let f = f.take().expect("called once");
        out = Some(if s.is_finished() {
            Err(EditError::Closed)
        } else {
            match catch_unwind(AssertUnwindSafe(|| f(s))) {
                Ok(r) => r,
                Err(payload) => Err(EditError::Panicked(panic_message(&*payload))),
            }
        });
    });
    out.unwrap_or(Err(EditError::Closed))
}

/// The sequence number the next block written to queue `q` gets (its leaf is in `s`).
fn leaf_position(s: &mut dyn SegOps, q: u64) -> u64 {
    let mut op = Ctl::Leaf(LeafOp {
        queue: q,
        kind: LeafKind::Position(0),
        result: None,
    });
    s.edit(&mut op);
    match op {
        Ctl::Leaf(LeafOp {
            kind: LeafKind::Position(p),
            ..
        }) => p,
        _ => 0,
    }
}

fn mismatch<T>() -> EditError {
    EditError::TypeMismatch {
        expected: std::any::type_name::<T>(),
        found: "another block type",
    }
}

impl GraphHandle {
    pub(crate) fn new(core: Arc<GraphCore>) -> Self {
        Self { core }
    }

    /// True once every pipe and inlet has finished.
    pub fn is_finished(&self) -> bool {
        self.core.completion.is_done()
    }

    /// Tests: the control block of the segment that runs `n`.
    #[cfg(test)]
    pub(crate) fn segment_ctl<P: Processor>(&self, n: &NodeRef<P>) -> Arc<SegCtl> {
        let topo = self.core.lock_topo();
        let node = topo.node(n.id()).expect("a live node");
        Arc::clone(&topo.seg_any(node.seg).expect("its segment").ctl)
    }

    fn check_open(&self) -> Result<(), EditError> {
        if self.core.completion.is_done() {
            Err(EditError::Closed)
        } else {
            Ok(())
        }
    }

    /// Inserts `p` at edge `at`: on a fused edge between its two ends; on a subscription at the
    /// head of the subscriber's pipe (before the subscriber; not for async subscribers or
    /// outlets); on a queue's input ([`QueueRef::input`]) before the queue's writer. The edge
    /// keeps its source side (a subscription and a queue's input keep their queue side) and a
    /// new fused edge joins `p` to the other side.
    ///
    /// Applied before it returns (`switch_seq`: the first block `p` sees). The node's final
    /// state is in the graph's [`Report`](super::Report) under the returned handle.
    pub fn insert<T: Item, P: Processor<In = T, Out = T>>(
        &self,
        at: &EdgeRef<T>,
        p: P,
    ) -> Edit<NodeRef<P>> {
        Edit::done(
            self.insert_node(at.id(), DynProcessor::new(p))
                .map(|applied| applied.map(|id| NodeRef::new(id.0))),
        )
    }

    /// [`insert`](Self::insert) for a type-erased processor: the block types are checked first
    /// ([`EditError::TypeMismatch`], leaving the graph untouched).
    pub fn insert_dyn(&self, at: EdgeId, p: DynProcessor) -> Edit<NodeId> {
        Edit::done(self.insert_node(at.0, p))
    }

    fn insert_node(&self, at: u64, p: DynProcessor) -> Result<Applied<NodeId>, EditError> {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let edge = topo.edge(at)?;
        if p.ty != edge.ty {
            return Err(EditError::TypeMismatch {
                expected: edge.ty.name,
                found: p.ty.name,
            });
        }
        // Where the node goes: the segment, the parent in its tree, the child it wraps.
        let (seg_id, parent, child, leaf, head_kind) = match (edge.kind, edge.from, edge.to) {
            (EdgeKind::Fused, Endpoint::Node(a), Endpoint::Node(b)) => (
                topo.node(b)?.seg,
                topo.parent_of(a),
                Some(Child::Node(b)),
                None,
                None,
            ),
            (EdgeKind::Sub, Endpoint::Queue(_), Endpoint::Node(b)) => {
                let nb = topo.node(b)?;
                if !matches!(nb.kind, NodeKind::Sync | NodeKind::Entry) {
                    return Err(EditError::Unsupported(
                        "insert at the subscription of an async node, a merge, a device or an outlet (use insert_async before an async node's queue)",
                    ));
                }
                (nb.seg, None, None, None, Some(nb.kind))
            }
            (EdgeKind::QueueIn, Endpoint::Node(a), Endpoint::Queue(q)) => {
                let qi = topo.queues.get(&q).ok_or(EditError::Gone)?;
                (
                    qi.seg,
                    topo.parent_of(a),
                    Some(Child::Queue(q)),
                    Some(q),
                    None,
                )
            }
            _ => return Err(EditError::Gone),
        };
        let info = topo.seg(seg_id)?;
        let id = next_id();
        let name = format!("{}#{id}", p.name);
        // Built (and allocated) before the segment is locked.
        let node = (p.build)(id, Arc::clone(&info.ctl));
        let mut op = Ctl::Splice(Splice {
            parent,
            child,
            node,
            result: None,
        });
        let switch_seq = locked(info, |s| {
            let seq = match leaf {
                Some(q) => leaf_position(s, q),
                None => s.input_seq(),
            };
            s.edit(&mut op);
            Ok(seq)
        })?;
        let Ctl::Splice(splice) = op else {
            unreachable!()
        };
        splice.result.unwrap_or(Err(EditError::Gone))?;
        info.ctl.add_name(id, name.clone());

        topo.nodes.insert(
            id,
            NodeInfo {
                name,
                kind: NodeKind::Sync,
                seg: seg_id,
                ty_in: Some(edge.ty),
                ty_out: Some(edge.ty),
            },
        );
        let me = Endpoint::Node(id);
        match (edge.kind, head_kind) {
            (EdgeKind::Sub, Some(NodeKind::Entry)) => {
                // Wrapped every root: the entry's outputs now come from the new node.
                let Endpoint::Node(entry) = edge.to else {
                    unreachable!()
                };
                for e in topo.edges_where(|e| e.from == Endpoint::Node(entry)) {
                    if let Some(e) = topo.edges.get_mut(&e) {
                        e.from = me;
                    }
                }
                topo.add_edge(EdgeKind::Fused, Endpoint::Node(entry), me, edge.ty);
            }
            (EdgeKind::Fused, _) | (EdgeKind::Sub, _) => {
                let old_to = edge.to;
                if let Some(e) = topo.edges.get_mut(&at) {
                    e.to = me;
                }
                topo.add_edge(EdgeKind::Fused, me, old_to, edge.ty);
            }
            (EdgeKind::QueueIn, _) => {
                let old_from = edge.from;
                if let Some(e) = topo.edges.get_mut(&at) {
                    e.from = me;
                }
                topo.set_producer(edge.to, id);
                topo.add_edge(EdgeKind::Fused, old_from, me, edge.ty);
            }
        }
        Ok(Applied {
            value: NodeId(id),
            switch_seq,
            latency: t0.elapsed(),
        })
    }

    /// Inserts async processor `p` at subscription `at`, before the subscriber: the
    /// subscriber's cursor moves to `p`'s new pipe (on executor `on`), which feeds the
    /// subscriber through a new queue configured by `q`. `switch_seq` is the first block (in
    /// the subscribed queue's numbering) that `p` processes; the subscriber sees every block
    /// before it directly, then `p`'s output. Only subscriptions of sync nodes (or fragment
    /// entries) qualify; fused edges report [`EditError::Unsupported`].
    ///
    /// Edge ids: `at` keeps naming the subscriber's subscription, which now reads `p`'s queue
    /// (so `insert(&at, ..)` still inserts before the subscriber, and `detach(&at)` detaches
    /// it); `p` reads the subscribed queue through a new subscription edge (see
    /// [`describe`](Self::describe)). [`remove_async`](Self::remove_async) restores `at` to
    /// the subscribed queue. Until then the subscriber's input is `p`'s queue, so the
    /// `switch_seq` of later edits in the subscriber's pipe count that queue's blocks, from 0
    /// at this insert.
    ///
    /// If the executor refuses the pipe ([`EditError::Spawn`]) the subscription is lost and
    /// the subscriber ends with an abort.
    pub fn insert_async<T, P>(
        &self,
        at: &EdgeRef<T>,
        p: P,
        q: Queue,
        on: &ExecRef,
    ) -> Edit<AsyncRef<P>>
    where
        T: Item + ByteLen,
        P: AsyncProcessor<In = T, Out = T>,
    {
        Edit::done(self.insert_async_inner(at, p, q, on))
    }

    fn insert_async_inner<T, P>(
        &self,
        at: &EdgeRef<T>,
        p: P,
        q: Queue,
        on: &ExecRef,
    ) -> Result<Applied<AsyncRef<P>>, EditError>
    where
        T: Item + ByteLen,
        P: AsyncProcessor<In = T, Out = T>,
    {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let edge = topo.edge(at.id())?;
        let (EdgeKind::Sub, Endpoint::Node(b)) = (edge.kind, edge.to) else {
            return Err(EditError::Unsupported(
                "insert_async works on subscription edges (an async processor reads a queue)",
            ));
        };
        let nb = topo.node(b)?;
        if !matches!(nb.kind, NodeKind::Sync | NodeKind::Entry) {
            return Err(EditError::Unsupported(
                "insert_async before an async node or an outlet",
            ));
        }
        if let Some(r) = P::REACTOR {
            if on.caps().reactor != Some(r) {
                return Err(EditError::Unsupported(
                    "the executor does not provide the reactor the processor needs",
                ));
            }
        }
        let b_seg = nb.seg;
        let info = topo.seg(b_seg)?;

        // Before locking: the new queue, and the async head's tail writing it.
        let (q2, p_id) = (next_id(), next_id());
        let (w2, mut r2) = queue::queue::<T>(&q, 1);
        let r2 = r2.pop().expect("one reader");
        let stats2 = w2.stats();
        let name = format!("{}#{p_id}", p.name().rsplit("::").next().unwrap_or("async"));
        let tail_ctl = SegCtl::new(1, false, false, HashMap::new());
        let leaf: Box<dyn Downstream<T>> = Box::new(QueueTx::new(w2, Arc::clone(&tail_ctl), q2));
        let tail = Arc::new(Mutex::new(Segment::new(
            vec![leaf],
            Arc::clone(&tail_ctl),
            1,
        )));

        // Under the subscriber's lock, between two of its blocks: swap its cursor for the new
        // queue's, which waits the same way.
        let mut r2 = Some(r2);
        let (reader, credit, switch_seq) = locked(info, |s| {
            let seg = s
                .as_any()
                .downcast_mut::<Segment<T>>()
                .ok_or_else(mismatch::<T>)?;
            let Some(old) = seg.head.as_ref() else {
                return Err(EditError::Closed);
            };
            let mut r2 = r2.take().expect("called once");
            let (wake_batch, no_timeout) = old.wait_mode();
            r2.set_wait(wake_batch, no_timeout);
            // Every publish of the subscribed queue is fenced until the cursor's new owner has
            // its wait mode (it becomes eager).
            let credit = old.eager_credit();
            let switch_seq = old.position();
            let reader = seg.head.replace(r2).expect("checked");
            seg.input_seq = 0;
            Ok((reader, credit, switch_seq))
        })?;

        let completion = Arc::clone(&self.core.completion);
        if !completion.add_parts(1) {
            return Err(EditError::Closed);
        }
        completion.add_queue(q2, stats2);
        let head = async_head(p, p_id, name.clone(), reader, Arc::clone(&tail));
        let pipe = Pipe::new(
            PipeId(p_id),
            name.clone(),
            head,
            completion,
            false,
            P::REACTOR,
        );
        on.spawn(pipe).map_err(EditError::Spawn)?;
        drop(credit);

        topo.nodes.insert(
            p_id,
            NodeInfo {
                name,
                kind: NodeKind::Async,
                seg: p_id,
                ty_in: Some(edge.ty),
                ty_out: Some(edge.ty),
            },
        );
        topo.segs.insert(
            p_id,
            SegInfo {
                kind: SegKind::Tail,
                seg: tail,
                ctl: tail_ctl,
                exec: None,
                closing: false,
                pending: None,
            },
        );
        topo.queues.insert(
            q2,
            QueueInfo {
                producer: p_id,
                seg: p_id,
                cfg: q,
                ty: edge.ty,
                tap: make_tap::<T>,
            },
        );
        // `at` stays the subscriber's subscription, now of the new queue; the async node
        // subscribes to the original queue through a new edge.
        if let Some(e) = topo.edges.get_mut(&at.id()) {
            e.from = Endpoint::Queue(q2);
        }
        topo.edges.insert(
            q2,
            EdgeInfo {
                kind: EdgeKind::QueueIn,
                from: Endpoint::Node(p_id),
                to: Endpoint::Queue(q2),
                ty: edge.ty,
            },
        );
        topo.add_edge(EdgeKind::Sub, edge.from, Endpoint::Node(p_id), edge.ty);
        Ok(Applied {
            value: AsyncRef::new(p_id),
            switch_seq,
            latency: t0.elapsed(),
        })
    }

    /// Attaches fragment `f` to queue `q` as a new subscriber. Its pipes report to this
    /// graph: their final states are in its [`Report`](super::Report). Resolves to the new
    /// subscription edge.
    ///
    /// - [`TeePolicy::Lockstep`]: producer-mediated, on a spare cursor slot
    ///   ([`EditError::NoSpareSlot`] if there is none). The fragment sees exactly the blocks
    ///   written from `switch_seq` on and sets the pace like any other subscriber.
    /// - [`TeePolicy::Lossy`]: a tap is spliced around the queue's writer (no cursor slot
    ///   needed) and feeds the fragment through a side queue of the given capacity. It is
    ///   offered exactly the blocks written from `switch_seq` on; those that do not fit are
    ///   dropped and counted, and it never slows the producer. Its counts:
    ///   [`edge_stats`](Self::edge_stats) while it runs, [`Report::edge`](super::Report::edge)
    ///   after (`delivered + dropped` = blocks written since `switch_seq`).
    pub fn attach<T: Item>(
        &self,
        q: &QueueRef<T>,
        f: Fragment<T>,
        tee: TeePolicy,
    ) -> Edit<EdgeRef<T>> {
        Edit::done(self.attach_inner(q, f, tee))
    }

    fn attach_inner<T: Item>(
        &self,
        q: &QueueRef<T>,
        f: Fragment<T>,
        tee: TeePolicy,
    ) -> Result<Applied<EdgeRef<T>>, EditError> {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let qi = topo.queues.get(&q.id()).ok_or(EditError::Gone)?;
        if qi.ty != Ty::of::<T>() {
            return Err(mismatch::<T>());
        }
        let entry = f.entry().id();
        let graph = f.into_graph();
        if graph.has_endpoints() {
            return Err(EditError::Unsupported(
                "a fragment has no inlets or outlets",
            ));
        }
        let info = topo.seg(qi.seg)?;
        let mut tap_cell = None;
        let (reader, switch_seq, credit) = match tee {
            TeePolicy::Lockstep => locked(info, |s| {
                let mut op = Ctl::Leaf(LeafOp {
                    queue: q.id(),
                    kind: LeafKind::Subscribe(None),
                    result: None,
                });
                s.edit(&mut op);
                let Ctl::Leaf(leaf) = op else { unreachable!() };
                leaf.result.unwrap_or(Err(EditError::Gone))?;
                match leaf.kind {
                    LeafKind::Subscribe(Some(sub)) => Ok(sub),
                    _ => Err(EditError::Gone),
                }
            })?,
            TeePolicy::Lossy { capacity } => {
                // Built before the lock; the side reader is eager (credit) before the tap can
                // publish to it.
                let cell = Arc::new(TapCell::default());
                let tap = (qi.tap)(
                    capacity,
                    qi.cfg.wake_batch,
                    q.id(),
                    Arc::clone(&cell),
                    &info.ctl,
                );
                let mut op = Ctl::Splice(Splice {
                    parent: topo.parent_of(qi.producer),
                    child: Some(Child::Queue(q.id())),
                    node: tap.wrap,
                    result: None,
                });
                let switch_seq = locked(info, |s| {
                    let seq = leaf_position(s, q.id());
                    s.edit(&mut op);
                    Ok(seq)
                })?;
                let Ctl::Splice(splice) = op else {
                    unreachable!()
                };
                splice.result.unwrap_or(Err(EditError::Gone))?;
                tap_cell = Some(cell);
                (tap.reader, switch_seq, tap.credit)
            }
        };
        let built = graph
            .build(
                &self.core.rt,
                Some(Attach {
                    completion: Arc::clone(&self.core.completion),
                    reader: Some(reader),
                }),
            )
            .map_err(|e| match e {
                // The graph ended meanwhile (its completion refuses new parts).
                BuildError::Spawn(_) if self.core.completion.is_done() => EditError::Closed,
                BuildError::Spawn(e) => EditError::Spawn(e),
                other => EditError::Build(other),
            })?;
        // The entry's pipe has its wait mode now.
        drop(credit);
        topo.merge(built.topo);
        let edge = topo.add_edge(
            EdgeKind::Sub,
            Endpoint::Queue(q.id()),
            Endpoint::Node(entry),
            Ty::of::<T>(),
        );
        if let Some(cell) = tap_cell {
            self.core.completion.add_tap(edge, Arc::clone(&cell));
            topo.taps.insert(edge, cell);
        }
        Ok(Applied {
            value: EdgeRef::new(edge),
            switch_seq,
            latency: t0.elapsed(),
        })
    }

    /// Removes sync node `n` (whose input and output block types match): its outputs are
    /// spliced into its parent, after its `finish` ran for [`Removal::Drain`]. Resolves to the
    /// processor. `switch_seq` is the first input block of its segment it does not see.
    ///
    /// Edge ids: with a single fused output, the edge into `n` survives and now ends where that
    /// output did; with a single queue output, that queue's input edge survives (now from
    /// `n`'s parent); otherwise the edge into `n` goes and `n`'s outputs now leave its parent.
    /// A pipe's head can be removed only if it has exactly one fused output; a node with
    /// several fused parents not at all.
    ///
    /// Only nodes whose input and output block types match can be removed (their outputs take
    /// their place); anything else does not compile:
    ///
    /// ```compile_fail
    /// use datastream_rs::flow::{Emitter, Graph, Input, Processor, Removal, Runtime};
    ///
    /// struct Narrow;
    /// impl Processor for Narrow {
    ///     type In = u64;
    ///     type Out = u32;
    ///     fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u32>) {
    ///         out.emit(*input as u32);
    ///     }
    /// }
    /// struct Sink;
    /// impl Processor for Sink {
    ///     type In = u32;
    ///     type Out = ();
    ///     fn process(&mut self, _: Input<'_, u32>, _: &mut Emitter<'_, ()>) {}
    /// }
    ///
    /// let mut g = Graph::new();
    /// let inlet = g.inlet::<u64>();
    /// let narrow = g.add(Narrow);
    /// let sink = g.add(Sink);
    /// g.connect(inlet, narrow);
    /// g.connect(narrow, sink);
    /// let running = g.start(&Runtime::new()).unwrap();
    /// let _ = running.handle().remove(&narrow, Removal::Drain); // error: u64 -> u32
    /// ```
    pub fn remove<T: Item, P: Processor<In = T, Out = T>>(
        &self,
        n: &NodeRef<P>,
        how: Removal,
    ) -> Edit<P> {
        Edit::done(self.remove_inner::<T, P>(n.id(), how))
    }

    fn remove_inner<T: Item, P: Processor<In = T, Out = T>>(
        &self,
        id: u64,
        how: Removal,
    ) -> Result<Applied<P>, EditError> {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let node = topo.node(id)?;
        if node.kind != NodeKind::Sync {
            return Err(EditError::Unsupported(
                "remove takes sync nodes (remove_async takes async ones)",
            ));
        }
        let seg_id = node.seg;
        let ins = topo.edges_where(|e| e.to == Endpoint::Node(id));
        let [e_in] = ins[..] else {
            return Err(EditError::Unsupported(
                "removing a node with several fused parents",
            ));
        };
        let ein = topo.edges[&e_in];
        let outs = topo.edges_where(|e| e.from == Endpoint::Node(id));
        if ein.kind == EdgeKind::Sub
            && !(outs.len() == 1 && topo.edges[&outs[0]].kind == EdgeKind::Fused)
        {
            return Err(EditError::Unsupported(
                "removing a pipe's head needs exactly one fused output",
            ));
        }
        let info = topo.seg(seg_id)?;
        let mut op = Ctl::Remove(Remove {
            target: id,
            drain: how == Removal::Drain,
            outs: Some(Box::new(None::<Vec<Box<dyn Downstream<P::In>>>>)),
            shell: Box::new(None::<Box<dyn Downstream<P::In>>>),
            result: None,
        });
        let switch_seq = locked(info, |s| {
            let seq = s.input_seq();
            s.edit(&mut op);
            Ok(seq)
        })?;
        let Ctl::Remove(removed) = op else {
            unreachable!()
        };
        let result = removed.result.unwrap_or(Err(EditError::Gone));
        let shell = removed
            .shell
            .downcast::<Option<Box<dyn Downstream<P::In>>>>()
            .ok()
            .and_then(|b| *b);
        let Some(mut shell) = shell else {
            // Not taken out: the graph is unchanged.
            return Err(result.err().unwrap_or(EditError::Gone));
        };
        // Outside the lock: move the processor out of its shell, drop the shell.
        let mut collect = Ctl::Collect(Vec::new());
        shell.control(&mut collect);
        drop(shell);
        let value = match collect {
            Ctl::Collect(states) => states
                .into_iter()
                .find(|(sid, _)| *sid == id)
                .and_then(|(_, s)| s.downcast::<P>().ok())
                .map(|b| *b),
            _ => None,
        };
        topo.unlink(id, e_in, &outs);
        result?;
        Ok(Applied {
            value: value.ok_or(EditError::Gone)?,
            switch_seq,
            latency: t0.elapsed(),
        })
    }

    /// Removes async node `n` that [`insert_async`](Self::insert_async) put before a
    /// subscriber (or any async node whose only output is a queue with exactly one sync
    /// subscriber, and which feeds nothing else): between two of its blocks it runs `finish`
    /// (for [`Removal::Drain`]), flushes, and hands its input cursor back behind its last block;
    /// the subscriber reads every block `n` emitted, then continues on the cursor. Resolves to
    /// the processor once the subscriber has switched (`switch_seq`: the first block, in the
    /// subscribed queue's numbering, the subscriber reads directly again).
    ///
    /// Until it resolves, structural edits in the subscriber's pipe (insert, attach at its
    /// queues, remove, detach, insert_async) report [`EditError::Busy`]. If the subscriber
    /// ends before it takes its input back (it fails, or is stopped), the removal resolves
    /// with [`EditError::Closed`] and the input leaves its queue. Like [`remove`](Self::remove)
    /// it takes only nodes whose input and output block types match (checked at compile time).
    pub fn remove_async<T: Item, P: AsyncProcessor<In = T, Out = T>>(
        &self,
        n: &AsyncRef<P>,
        how: Removal,
    ) -> Edit<P> {
        match self.remove_async_inner(n.id(), how) {
            Ok(slot) => Edit {
                inner: Inner::Slot(slot),
            },
            Err(e) => Edit::done(Err(e)),
        }
    }

    fn remove_async_inner(&self, id: u64, how: Removal) -> Result<Arc<EditSlot>, EditError> {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let node = topo.node(id)?;
        if node.kind != NodeKind::Async {
            return Err(EditError::Unsupported("remove_async takes async nodes"));
        }
        let unsupported = EditError::Unsupported(
            "remove_async needs a single output queue with one sync subscriber and nothing else after the async node",
        );
        let outs = topo.edges_where(|e| e.from == Endpoint::Node(id));
        let [out] = outs[..] else {
            return Err(unsupported);
        };
        let (EdgeKind::QueueIn, Endpoint::Queue(q2)) = (topo.edges[&out].kind, topo.edges[&out].to)
        else {
            return Err(unsupported);
        };
        if topo.nodes.iter().any(|(nid, n)| n.seg == id && *nid != id) {
            return Err(unsupported);
        }
        let subs = topo.edges_where(|e| e.from == Endpoint::Queue(q2));
        let [sub] = subs[..] else {
            return Err(unsupported);
        };
        let Endpoint::Node(b) = topo.edges[&sub].to else {
            return Err(unsupported);
        };
        let nb = topo.node(b)?;
        if !matches!(nb.kind, NodeKind::Sync | NodeKind::Entry) {
            return Err(unsupported);
        }
        let b_seg = nb.seg;
        // The subscriber's input changes when it takes the handback: refused while another
        // handback to it is pending.
        topo.seg(b_seg)?;
        let ins = topo.edges_where(|e| e.to == Endpoint::Node(id));
        let [e_in] = ins[..] else {
            return Err(EditError::Gone);
        };
        let info = topo.seg(id)?;
        let slot = EditSlot::new(t0);
        let req = HandbackReq {
            queue: q2,
            drain: how == Removal::Drain,
            done: Completer::new(&slot),
        };
        if info.ctl.post_headop(Box::new(req)).is_err() {
            return Err(EditError::Closed);
        }
        // The topology reflects the result already; the segment is closing meanwhile, and
        // the subscriber's is busy until it has taken its input back.
        if let Some(s) = topo.segs.get_mut(&id) {
            s.closing = true;
        }
        if let Some(s) = topo.segs.get_mut(&b_seg) {
            s.pending = Some(Arc::clone(&slot));
        }
        // The subscriber's subscription (`sub`, the edge `insert_async` was given) reads the
        // original queue again; the async node's own subscription (`e_in`) goes.
        let from = topo.edges[&e_in].from;
        topo.edges.remove(&out);
        topo.edges.remove(&e_in);
        topo.queues.remove(&q2);
        topo.nodes.remove(&id);
        if let Some(e) = topo.edges.get_mut(&sub) {
            e.from = from;
        }
        Ok(slot)
    }

    /// Ends subscription `e`: the subscriber leaves the queue (from `switch_seq` on it sees
    /// nothing more) and finishes as if its input had closed: `finish` runs down its pipe and
    /// its output queues close behind their last block. Sync subscribers and fragment entries
    /// only. Detaching a lossy tap ([`TeePolicy::Lossy`]) also takes the tap out of the
    /// producer's segment (its side queue is closed and freed); its counts stay available
    /// ([`edge_stats`](Self::edge_stats), the [`Report`](super::Report)).
    pub fn detach<T: Item>(&self, e: &EdgeRef<T>) -> Edit<()> {
        Edit::done(self.detach_inner::<T>(e.id()))
    }

    fn detach_inner<T: Item>(&self, id: u64) -> Result<Applied<()>, EditError> {
        let t0 = Instant::now();
        let mut topo = self.core.lock_topo();
        self.check_open()?;
        let edge = topo.edge(id)?;
        let (EdgeKind::Sub, Endpoint::Node(b)) = (edge.kind, edge.to) else {
            return Err(EditError::Unsupported("detach takes subscription edges"));
        };
        let nb = topo.node(b)?;
        if !matches!(nb.kind, NodeKind::Sync | NodeKind::Entry) {
            return Err(EditError::Unsupported(
                "detaching an async node or an outlet (drop the outlet instead)",
            ));
        }
        let seg_id = nb.seg;
        let info = topo.seg(seg_id)?;
        let switch_seq = locked(info, |s| {
            let seg = s
                .as_any()
                .downcast_mut::<Segment<T>>()
                .ok_or_else(mismatch::<T>)?;
            let reader = seg.head.take().ok_or(EditError::Closed)?;
            let pos = reader.position();
            reader.leave(Reason::msg("subscriber detached"));
            seg.finish();
            seg.finishing = true;
            Ok(pos)
        })?;
        topo.edges.remove(&id);
        if let Some(s) = topo.segs.get_mut(&seg_id) {
            s.closing = true;
        }
        // A lossy tap: take it out of the producer's segment, so detached taps neither stay
        // in the block path nor keep their side queues. Best effort: a producer that has
        // finished (or is being removed) drops the tap with its segment.
        let tap = match (edge.from, topo.taps.get(&id)) {
            (Endpoint::Queue(q), Some(cell)) => Some((q, Arc::as_ptr(cell) as usize)),
            _ => None,
        };
        let mut shell = None;
        if let Some((q, tap)) = tap {
            let producer = topo.queues.get(&q).map(|qi| qi.seg);
            if let Some(info) = producer.and_then(|seg| topo.seg_any(seg).ok()) {
                let mut op = Ctl::Untap(Untap {
                    tap,
                    inner: Box::new(None::<Box<dyn Downstream<T>>>),
                    shell: Box::new(None::<Box<dyn Downstream<T>>>),
                    done: false,
                });
                let _ = locked(info, |s| {
                    s.edit(&mut op);
                    Ok(())
                });
                if let Ctl::Untap(u) = op {
                    shell = Some(u.shell);
                }
            }
        }
        // The tap's shell (and its side queue) is dropped after the segment lock, here.
        drop(shell);
        Ok(Applied {
            value: (),
            switch_seq,
            latency: t0.elapsed(),
        })
    }

    /// Runs `f` on node `n`'s processor under its segment's lock, on the calling thread, between
    /// two of the segment's blocks. A panic in `f` propagates to the caller (after the lock is
    /// released).
    ///
    /// `f` runs with the node's segment locked: do not call the handle from `f`, and do not
    /// use (push to, flush, close, abort, allocate from, or ask the
    /// [`desired_size`](super::Inlet::desired_size) of) an inlet whose segment contains the
    /// node: the inlet would wait for this edit, i.e. for itself. A blocking inlet call that
    /// finds itself in that position panics instead of hanging (the panic propagates out of
    /// `with_processor`); an async one (`send`, `poll_ready`, `flush_async`) cannot tell, and
    /// waits forever. An inlet dropped inside `f` (one `f` owned, also while such a panic
    /// unwinds, as `close` and `abort` consume theirs) cannot close there: its stream is
    /// aborted once `f` has returned and the segment is released.
    pub fn with_processor<P: Processor, R>(
        &self,
        n: &NodeRef<P>,
        f: impl FnOnce(&mut P) -> R,
    ) -> Result<R, EditError> {
        let (seg, ctl) = {
            let topo = self.core.lock_topo();
            self.check_open()?;
            let node = topo.node(n.id())?;
            if node.kind != NodeKind::Sync {
                return Err(EditError::Gone);
            }
            // Not a structural edit: allowed while a handback to the segment is pending.
            let info = topo.seg_any(node.seg)?;
            (Arc::clone(&info.seg), Arc::clone(&info.ctl))
        };
        let mut f = Some(f);
        let mut out: Option<Result<R, EditError>> = None;
        let mut panic = None;
        seg.with_locked(&ctl, &mut |s| {
            if s.is_finished() {
                out = Some(Err(EditError::Closed));
                return;
            }
            let mut op = Ctl::Find(Find {
                id: n.id(),
                found: None,
            });
            s.edit(&mut op);
            let Ctl::Find(Find {
                found: Some(mut ptr),
                ..
            }) = op
            else {
                out = Some(Err(EditError::Gone));
                return;
            };
            // SAFETY: the pointer was taken from the live tree under this lock, which is still
            // held, and nothing changes the tree (or reaches the processor) meanwhile; `f` gets
            // the only reference, which does not outlive this closure.
            let any = unsafe { ptr.as_mut() };
            let Some(p) = any.downcast_mut::<P>() else {
                out = Some(Err(mismatch::<P>()));
                return;
            };
            let f = f.take().expect("called once");
            match catch_unwind(AssertUnwindSafe(|| f(p))) {
                Ok(r) => out = Some(Ok(r)),
                Err(payload) => panic = Some(payload),
            }
        });
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
        out.unwrap_or(Err(EditError::Gone))
    }

    /// Stops the graph. [`Stop::Drain`] finishes every inlet's segment (later pushes fail with
    /// [`FlowError::Closed`]), pushes their stashed blocks into the queues as room appears, and
    /// lets the close travel downstream; [`Stop::Abort`] aborts every segment at once. Resolves
    /// when the whole graph has ended (its result:
    /// [`RunningGraph::wait`](super::RunningGraph::wait)).
    ///
    /// The call itself never waits for room: stashed blocks are pushed by whoever waits for the
    /// returned edit ([`Edit::wait`] parks the thread, `.await` the task, both woken by the
    /// full queues), or by a helper thread if the edit is dropped unwaited (one per graph,
    /// however many stops are dropped; it ends once the stashes have drained). So
    /// `handle.stop(Stop::Drain).await` is fine inside a task, also on a current-thread
    /// runtime. Producers waiting on an inlet of the graph (tasks and threads, for room, a
    /// stash or a pool block) are woken by the stop and get its error.
    ///
    /// The waiters of a graph's drain stops share the full queues' producer slots: each try at
    /// the drain takes them over, so room wakes only the waiter that tried last, and that
    /// waiter pushes the stashes for all of them. A thread in [`Edit::wait`] keeps trying
    /// (it parks for at most 10 ms between tries), and so does the helper thread. But if the
    /// last waiter is an edit that stopped waiting while it is still alive (its
    /// [`Edit::wait_timeout`] expired, or its task stopped polling it), a task awaiting another
    /// drain stop of the graph waits until that edit is waited again or dropped (dropping it
    /// hands the drain to the helper thread).
    ///
    /// After a drain stop an inlet's calls fail with [`FlowError::Closed`], also a `close`
    /// that was waiting for its stash (the stop still delivers those blocks, then closes the
    /// queues and reports the inlet's part). An [`Inlet::abort`](super::Inlet::abort) (or a
    /// producer thread's panic) after a drain stop, before the stop has reported that inlet's
    /// part, turns the part into an abort: its stashed blocks are dropped and its queues
    /// aborted. A queue the stop has already closed behind its last block stays closed, so
    /// downstream may see a clean end while the graph's result is the abort.
    ///
    /// What a stop discards (an inline segment's stage tree with the blocks left in its
    /// queues, stashes, the slots of a queue every subscriber left) is dropped after the stop,
    /// or whoever drives its drain, has let go of the segment and of the graph's list of
    /// draining segments, not while it holds them, so a block's or a stage's `Drop` may use
    /// the handle, also to stop the graph (and drop the returned edit). A stage's own `finish`
    /// still runs inside the drain stop's edit.
    pub fn stop(&self, how: Stop) -> Edit<()> {
        let t0 = Instant::now();
        let segs: Vec<(SegKind, Arc<dyn AnySeg>, Arc<SegCtl>)> = {
            let topo = self.core.lock_topo();
            topo.segs
                .values()
                .map(|s| (s.kind, Arc::clone(&s.seg), Arc::clone(&s.ctl)))
                .collect()
        };
        let completion = Arc::clone(&self.core.completion);
        match how {
            Stop::Abort(reason) => {
                for (kind, seg, ctl) in &segs {
                    let inline = *kind == SegKind::Inline;
                    let mut grave = inline.then(|| seg.graveyard());
                    seg.with_locked(ctl, &mut |s| {
                        ctl.stop(Some(reason.clone()));
                        let _ = catch_unwind(AssertUnwindSafe(|| s.abort(reason.clone())));
                        // Only editors report an inline segment once it is stopped (its inlet
                        // can no longer own it): this abort, unless the inlet reported before
                        // the stop, or an earlier abort did.
                        if let Some(grave) = grave.as_mut() {
                            if !ctl.reported.swap(true, AcqRel) {
                                let states =
                                    catch_unwind(AssertUnwindSafe(|| s.collect(&mut **grave)))
                                        .unwrap_or_default();
                                completion.finish(Err(FlowError::Aborted(reason.clone())), states);
                            }
                        }
                    });
                    // The tree (and the blocks in its queues) is dropped after the lock.
                    if let Some(grave) = grave {
                        release_grave(grave);
                    }
                }
            }
            Stop::Drain => {
                let mut listed = Vec::new();
                for (kind, seg, ctl) in &segs {
                    if *kind != SegKind::Inline {
                        continue;
                    }
                    let mut failed = None;
                    let mut list = false;
                    seg.with_locked(ctl, &mut |s| {
                        if ctl.reported.load(std::sync::atomic::Ordering::Acquire) {
                            return;
                        }
                        // Stopped before: by a drain, which listed it already (an abort has
                        // reported it). Releasing the segment wakes its inlet (a parked task or
                        // thread), which then sees the stop.
                        if ctl.stop(None) {
                            return;
                        }
                        if let Err(p) = catch_unwind(AssertUnwindSafe(|| s.finish())) {
                            failed = Some(panic_message(&*p));
                        }
                        list = true;
                    });
                    if list {
                        listed.push(DrainSeg {
                            seg: Arc::clone(seg),
                            ctl: Arc::clone(ctl),
                            failed,
                            grave: Some(seg.graveyard()),
                        });
                    }
                }
                // Segments with nothing stashed report now (after the list's lock: see `settle`).
                let mut done = Vec::new();
                {
                    let mut list = self.core.drain.list.lock();
                    list.segs.extend(listed);
                    drive_drain(&mut list.segs, None, &mut done);
                }
                settle(&completion, done);
            }
        }
        Edit {
            inner: Inner::Graph {
                completion,
                value: Some(()),
                t0,
                drain: Arc::clone(&self.core.drain),
            },
        }
    }

    /// A lossy tap's counts so far ([`TeePolicy::Lossy`]): blocks delivered to its side
    /// queue and blocks dropped. `None` for an edge that is not a lossy tap. Read without
    /// stopping the producer (each count is exact; the two are not read at one instant).
    pub fn edge_stats<T>(&self, edge: &EdgeRef<T>) -> Option<EdgeStats> {
        self.core
            .topo
            .lock()
            .taps
            .get(&edge.id())
            .map(|c| c.snapshot())
    }

    /// A device stage's statistics so far.
    pub fn device_stats<D: Device>(&self, device: &DeviceRef<D>) -> Option<DeviceStats> {
        self.core
            .topo
            .lock()
            .devices
            .get(&device.id())
            .map(|c| c.snapshot())
    }

    /// A snapshot of the graph's current topology.
    pub fn describe(&self) -> Topology {
        let topo = self.core.lock_topo();
        let end = |e: Endpoint| match e {
            Endpoint::Node(id) => format!("#{id}"),
            Endpoint::Queue(id) => format!("q#{id}"),
        };
        Topology {
            nodes: topo
                .nodes
                .iter()
                .map(|(id, n)| NodeView {
                    id: *id,
                    name: n.name.clone(),
                    kind: n.kind.as_str(),
                    segment: n.seg,
                    input: n.ty_in.map_or("-", |t| t.short()),
                    output: n.ty_out.map_or("-", |t| t.short()),
                    executor: topo.segs.get(&n.seg).and_then(|s| s.exec.clone()),
                })
                .collect(),
            queues: topo
                .queues
                .iter()
                .map(|(id, q)| QueueView {
                    id: *id,
                    producer: q.producer,
                    subscribers: topo
                        .edges
                        .values()
                        .filter(|e| e.from == Endpoint::Queue(*id))
                        .count(),
                    block: q.ty.short(),
                    config: q.cfg,
                })
                .collect(),
            edges: topo
                .edges
                .iter()
                .map(|(id, e)| EdgeView {
                    id: *id,
                    kind: match e.kind {
                        EdgeKind::Fused => "fused",
                        EdgeKind::Sub if topo.taps.contains_key(id) => "lossy-tap",
                        EdgeKind::Sub => "subscription",
                        EdgeKind::QueueIn => "queue-input",
                    },
                    from: end(e.from),
                    to: end(e.to),
                    block: e.ty.short(),
                })
                .collect(),
        }
    }
}

impl fmt::Debug for GraphHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphHandle")
            .field("finished", &self.is_finished())
            .finish()
    }
}
