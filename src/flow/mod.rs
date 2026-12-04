//! Flowgraphs: typed DAGs of synchronous and async processors, fused where possible, joined
//! by bounded queues where needed, and run by pluggable executors (feature `flow`).
//!
//! # The model
//!
//! A [`Graph`](crate::flow::Graph) holds these kinds of node, added by value and returned as `Copy` handles that
//! carry their block types (a wrong connection does not compile):
//!
//! - **processors** ([`Graph::add`](crate::flow::Graph::add)): v0.2 [`Processor`]s, unchanged;
//! - **async processors** ([`Graph::add_async`](crate::flow::Graph::add_async)): [`AsyncProcessor`](crate::flow::AsyncProcessor)s, whose `process` may
//!   await (I/O, timers, other services);
//! - **devices** ([`Graph::add_device`](crate::flow::Graph::add_device)): accelerators behind the [`Device`](crate::flow::Device) trait, driven by a
//!   framework-owned stage that keeps a window of jobs in flight (see [`device`](crate::flow::device));
//! - **merges** ([`Graph::merge`](crate::flow::Graph::merge)): several queues read as one stream;
//! - **inlets and outlets** ([`Graph::inlet`](crate::flow::Graph::inlet), [`Graph::outlet`](crate::flow::Graph::outlet)): where the application pushes
//!   blocks in and takes them out. [`Graph::inlet_with_pool`](crate::flow::Graph::inlet_with_pool) makes an inlet whose producer
//!   fills blocks from a [`BlockPool`](crate::flow::BlockPool) ("bring your own buffer", see [`pool`](crate::flow::pool)).
//!
//! and two kinds of edge:
//!
//! - **fused** ([`Graph::connect`](crate::flow::Graph::connect)): the child runs inside the parent's call, depth-first, on
//!   the same thread. No queue, no copy, no lock per stage. Async processors and devices cannot
//!   be the target of a fused edge (it does not compile): they always read a queue.
//! - **queue** ([`Graph::queue`](crate::flow::Graph::queue) + [`Graph::subscribe`](crate::flow::Graph::subscribe)): a bounded broadcast ring. Every
//!   lockstep subscriber sees every block in order; the slowest sets the pace. A *lossy tap*
//!   ([`TeePolicy::Lossy`](crate::flow::TeePolicy::Lossy), [`Graph::subscribe_with`](crate::flow::Graph::subscribe_with)) instead gets a side queue of its own
//!   that takes what fits and drops (and counts, [`EdgeStats`](crate::flow::EdgeStats)) the rest, so it never slows
//!   the producer. Queues are the only place blocks are buffered, and the only place threads
//!   or tasks meet.
//!
//! [`Graph::start`](crate::flow::Graph::start) cuts the graph at its queues into **segments**: trees of fused processors.
//! A segment headed by a queue subscription, an async processor, a device or a merge becomes a
//! [`Pipe`](crate::flow::Pipe), which an [`Executor`](crate::flow::Executor) runs ([`Threads`](crate::flow::Threads) by default, [`Tokio`](crate::flow::Tokio) with feature
//! `tokio`, or your own; [`Graph::place`](crate::flow::Graph::place) picks one by name from the [`Runtime`](crate::flow::Runtime), and a device
//! may name its own with [`Device::executor`](crate::flow::Device::executor)). A segment after an inlet has no pipe: it runs
//! inline on the thread that pushes. A sync processor subscribed to several queues reads them
//! through an implicit merge.
//!
//! ```text
//!  inlet ──fused──▶ AddOne ──queue──┬──▶ [pipe] Scale ──fused──▶ Sink      (thread)
//!                                   └──▶ [pipe] async Upload ──fused──▶ Log  (tokio task)
//! ```
//!
//! # Backpressure (WHATWG streams semantics)
//!
//! Every queue has a high-water mark in bytes ([`Queue::bytes`](crate::flow::Queue::bytes), the default, 4 MiB) or blocks
//! ([`Queue::blocks`](crate::flow::Queue::blocks)). Nothing ever blocks inside a processor call: when a queue is full, the
//! stage writing it keeps the block in a small *stash*, and the segment stops taking input
//! until the stash drains. So memory beyond a queue's mark is bounded by the blocks one input
//! block produces. A byte mark is not a strict byte bound on its own: a queue always admits
//! its `min_slots` blocks (64 by default) whatever their size, so it holds up to the larger of
//! the mark plus one block and `min_slots` blocks; for large blocks lower the floor
//! ([`Queue::slots`](crate::flow::Queue::slots)`(1, max)`) to get mark plus one block. Producers see the queues' state as [`Inlet::desired_size`](crate::flow::Inlet::desired_size) /
//! [`AsyncEmitter::desired_size`](crate::flow::AsyncEmitter::desired_size) and wait on it with [`Inlet::send`](crate::flow::Inlet::send), [`Inlet::poll_ready`](crate::flow::Inlet::poll_ready) or
//! [`AsyncEmitter::ready`](crate::flow::AsyncEmitter::ready); blocking [`Inlet::push`](crate::flow::Inlet::push) parks the thread instead. Wakers are only
//! touched on slow paths: a waiting producer is woken by the consumers once the slowest has
//! freed `low_water` of the mark, and a parked consumer once a batch is waiting.
//!
//! # Ends
//!
//! - **Close** ([`Inlet::close`](crate::flow::Inlet::close)) travels downstream behind the data: every queued block is
//!   delivered, then each processor's `finish` runs, in topological order.
//! - **Abort** ([`Inlet::abort`](crate::flow::Inlet::abort), a failing processor, a panic) travels downstream at once:
//!   queued blocks are dropped and `finish` does not run.
//! - **Cancel** travels upstream: once every subscriber of a queue has left (outlets dropped or
//!   cancelled, pipes that failed or were themselves cancelled), its producer stops, and its
//!   pushes fail with [`FlowError::Cancelled`](crate::flow::FlowError::Cancelled) carrying every subscriber's reason. A segment
//!   only stops when all the queues it writes are cancelled and none of its processors is a
//!   sink.
//! - **Panics** in processors are caught once per batch, attributed to the processor, and
//!   reported as [`FlowError::Panicked`](crate::flow::FlowError::Panicked) after aborting downstream and cancelling upstream: a
//!   graph never hangs on a dead pipe. [`RunningGraph::wait`](crate::flow::RunningGraph::wait) returns the final processor
//!   states and queue statistics ([`Report`](crate::flow::Report)), or the most significant error.
//!
//! # Example
//!
//! ```
//! use datastream_rs::flow::{Emitter, Graph, Input, Processor, Queue, Runtime};
//!
//! struct AddOne;
//! impl Processor for AddOne {
//!     type In = u64;
//!     type Out = u64;
//!     fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
//!         let mut b = input.into_writable(); // no copy: the only holder
//!         *b += 1;
//!         out.emit_writable(b);
//!     }
//! }
//!
//! #[derive(Default)]
//! struct Sum(u64);
//! impl Processor for Sum {
//!     type In = u64;
//!     type Out = ();
//!     fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
//!         self.0 += *input;
//!     }
//! }
//!
//! let mut g = Graph::new();
//! let inlet = g.inlet::<u64>();
//! let add = g.add(AddOne);
//! g.connect(inlet, add); // fused: runs on the pushing thread
//! let q = g.queue(add, Queue::blocks(64));
//! let sum = g.add(Sum::default());
//! g.subscribe(q, sum); // its own pipe, on the default thread executor
//!
//! let mut running = g.start(&Runtime::new()).unwrap();
//! let mut tx = running.inlet(inlet);
//! for i in 0..100 {
//!     tx.push(i).unwrap(); // waits if the queue is full
//! }
//! tx.close().unwrap(); // drains, then finish() runs downstream
//! let mut report = running.wait().unwrap();
//! assert_eq!(report.take(sum).unwrap().0, (1..=100).sum::<u64>());
//! ```
//!
//! Async processors read queues; a fused edge into one does not compile:
//!
//! ```compile_fail
//! use datastream_rs::flow::{AsyncEmitter, AsyncProcessor, Graph, Input, Reason};
//!
//! struct Upload;
//! impl AsyncProcessor for Upload {
//!     type In = u64;
//!     type Out = u64;
//!     async fn process(&mut self, input: Input<'_, u64>, out: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
//!         out.forward(input);
//!         Ok(())
//!     }
//! }
//!
//! let mut g = Graph::new();
//! let inlet = g.inlet::<u64>();
//! let upload = g.add_async(Upload);
//! g.connect(inlet, upload); // error: `AsyncRef<Upload>` is not `FusedInput`
//! ```
//!
//! # Runtime edits
//!
//! A running graph changes through its [`GraphHandle`](crate::flow::GraphHandle)
//! ([`RunningGraph::handle`](crate::flow::RunningGraph::handle)): insert and
//! remove processors on fused edges, at a pipe's head and before a queue's writer; put an async
//! processor before a subscriber and take it out again; attach a
//! [`Fragment`](crate::flow::Fragment) to a queue and
//! detach subscribers; run code on a processor; stop the graph. Edits are exact (no block lost,
//! duplicated or reordered, and each reports the sequence number where it took effect), keep
//! every high-water mark, are type-checked, and complete while the graph runs at full load,
//! waits on backpressure or sits idle. See [`edit`](crate::flow::edit) for the guarantees
//! (G1-G7).
//!
//! # Costs
//!
//! | operation | cost |
//! |---|---|
//! | fused stage | one virtual call; no lock, no atomic, no allocation |
//! | segment batch | one uncontended lock per `budget` input blocks, and one Relaxed load per input block (stashes, editors and stops share that word) |
//! | inlet push | no lock and no locked instruction: the inlet keeps its segment's lock between pushes as a revocable bias, and marks each push with a Relaxed store, a compiler fence and a Release store (a SeqCst fence instead of the compiler fence where `membarrier` is unavailable) |
//! | runtime edit | nothing per block while none is pending; an editor of an inline segment pays one `membarrier` system call (a few microseconds) to take the lock from its inlet, an editor of a pipe one lock handover at the pipe's next block. Every edit also locks the segment's editor mutex, and on release wakes the segment's driver and any pending [`AsyncEmitter::interrupted`](crate::flow::AsyncEmitter::interrupted) futures |
//! | drain stop | stashed blocks that do not fit at once are pushed by whoever waits for the stop's edit, or by one helper thread per graph if it is dropped: each try is an edit (above), woken by the full queues' consumers, at the latest every 10 ms |
//! | queue push | one slot write (without reading the old slot once its item was dropped or taken) and one cursor scan every 16 blocks |
//! | queue publish | a Release store and two read-mostly loads; a SeqCst fence only while an eager subscriber (wake batch 1, or a Tokio task) is live or one is parked |
//! | queue read | in place (no reference count) or by value with one subscriber |
//! | pipe step | one virtual call per batch; wakers only when idle or full |
//! | idle thread pipe | spins a few microseconds and yields four times before parking; progress restarts that |
//! | async head | the `process` future of each block polled in place (no allocation, no boxing per block); what it emits runs through the tail at once, under the tail's lock (one lock per `process` call that emits). About 20-25 ns per block more than a sync head when `process` completes at once (`flow_chain --head async` against `--head sync`) |
//! | merge | one pipe for all inputs: a fair round-robin, one batch per input per turn under one lock; the same per-block cost as a subscription head |
//! | lossy tap | on the producer, per block written to the tapped queue: a room check on the side queue (the reader's cursor reloaded at most every 8 blocks while it is full), then one reference-count increment and a slot write if the block fits, or a drop count if not; no lock, no wait. Measured at 4 KiB (`lossy_tap_cost` in `tests/flow_features.rs`, medians over a 28 ns untapped push): about 6-9 ns per dropped block and 27-30 ns per delivered one, most of it a second consumer's cache traffic |
//! | device stage | per step: completions first, reads up to the window's room, one `flush` (doorbell); spins up to [`Device::spin`](crate::flow::Device::spin) before parking while jobs are in flight |
//! | inlet pool alloc | a pop from the pool's LIFO free list under one short uncontended lock (see [`pool`](crate::flow::pool)); the flush, reclaim and lock release that keep consumers going run only when the pool is empty |
//!
//! # Simplifications in this phase
//!
//! - Fan-in across pipes goes through a merge ([`Graph::merge`](crate::flow::Graph::merge), implicit for a sync node
//!   subscribed to several queues). An async processor or a device subscribed to several
//!   queues is refused ([`BuildError::FanInAcrossPipes`](crate::flow::BuildError::FanInAcrossPipes)): merge them, put a queue after the
//!   merge and subscribe to that. A merge's inputs are fixed once it starts (no runtime edit
//!   adds or removes one), and a node with a queue input and a fused input is refused.
//! - Pull-based sources (producers run by an executor) do not exist yet: inlets are the only
//!   entry points.
//! - Runtime edits do not cover everything yet: removing a node with several fused parents
//!   (fan-in) or a pipe head with other than one fused output; inserting at the subscription
//!   of an async node, a merge, a device or an outlet; detaching an async node, a device or an
//!   outlet; fragments with inlets or outlets. These report
//!   [`EditError::Unsupported`](crate::flow::EditError::Unsupported) (removing a node whose
//!   block types differ does not compile). If the executor refuses an `insert_async` pipe,
//!   that subscriber is lost (it ends with an abort). An async head checks for a pending
//!   `remove_async` only between input blocks (a long `process` can race its wait against
//!   [`AsyncEmitter::interrupted`](crate::flow::AsyncEmitter::interrupted)); meanwhile
//!   structural edits of the subscriber's pipe report
//!   [`EditError::Busy`](crate::flow::EditError::Busy).
//! - There is no debug-mode check that catches a blocking call ([`Inlet::push`](crate::flow::Inlet::push),
//!   [`Inlet::flush`](crate::flow::Inlet::flush) while a push left a block stashed,
//!   [`Inlet::close`](crate::flow::Inlet::close) or dropping an inlet,
//!   [`Inlet::alloc_blocking`](crate::flow::Inlet::alloc_blocking), [`Outlet::recv`](crate::flow::Outlet::recv),
//!   [`RunningGraph::wait`](crate::flow::RunningGraph::wait), [`Edit::wait`](crate::flow::Edit::wait)) made on an
//!   async runtime's thread, where it can deadlock (on a current-thread runtime it always
//!   does if what it waits for runs on that runtime). Tokio's blocking-pool threads look the
//!   same as its workers from inside, so such a check would also trip on legitimate
//!   `spawn_blocking` callers. Use the async forms there: `send`, `flush_async`, `close_async`,
//!   `alloc_async`, `Outlet::next` or `Stream`, `.await` on the graph and on edits.
//!   ([`Inlet::desired_size`](crate::flow::Inlet::desired_size) waits only while a runtime edit
//!   holds the segment.)
//! - Missing API: an `AsyncEmitter<Buf>::alloc` (an async head has no pool of its own; use a
//!   pool the processor owns), and `futures::Sink<SharedBlock<T>>` for inlets (a second `Sink`
//!   impl would make `SinkExt::close(&mut inlet)` ambiguous; use
//!   [`Inlet::send_shared`](crate::flow::Inlet::send_shared)).
//! - A lossy tap is counted per block offered to it: a block the tap's side queue cannot hold
//!   is dropped for the tap only. A tap's side queue counts blocks or bytes like any queue,
//!   with no `min_slots` floor, and adds nothing to the producer's backpressure. A full tap
//!   rechecks its reader every 8 blocks, and a tap behind an inlet publishes every 8 blocks
//!   (and at `Inlet::flush` and the end), so its reader may see the tail of a burst late.
//!   Removing a tap means detaching its subscriber: the tap is taken out of the producer's
//!   segment then (unless that segment has finished, or is being removed itself).
//! - A device stage is single-input (one queue) and forwards completions in submission order;
//!   devices that complete out of order reorder inside [`Device::poll_complete`](crate::flow::Device::poll_complete). With its
//!   window full the stage waits on the device only, so it sees an abort of its input queue at
//!   the next completion (or, on a thread, at its park timeout), not at once;
//!   [`GraphHandle::stop`](crate::flow::GraphHandle::stop) reaches it at once.
//!   [`BuildError::PoolTooSmall`](crate::flow::BuildError::PoolTooSmall) counts what the first queues after each pooled inlet can
//!   hold (and the taps and devices on them), summed over the inlets that share a pool. It
//!   does not count blocks forwarded further or taps attached at runtime, and it assumes each
//!   queue's consumers drain it on their own: a consumer that couples two inlets sharing a
//!   pool (a zip) can let one inlet's queue fill to its mark while the other inlet waits on
//!   the pool.
//! - A segment that writes queues stops when all of them are cancelled unless one of its
//!   processors has no outputs (a sink); a processor with side effects and only queue outputs
//!   stops too.
//! - Queue statistics are as the producer saw them (upper bounds within the mark).

// Every public item is documented, and the docs link only to items that exist in the public
// documentation, so `cargo doc` and the `missing_docs` lint stay clean. Without feature
// `tokio` the links to the `Tokio` executor cannot resolve, so broken links are allowed
// there and denied in the `tokio` build, which has every item.
#![deny(missing_docs, rustdoc::private_intra_doc_links)]
#![cfg_attr(feature = "tokio", deny(rustdoc::broken_intra_doc_links))]
#![cfg_attr(not(feature = "tokio"), allow(rustdoc::broken_intra_doc_links))]

use std::fmt;
use std::sync::Arc;

pub mod device;
pub mod edit;
pub mod exec;
pub mod graph;
pub mod io;
pub mod pipe;
pub mod pool;
pub mod queue;
pub mod segment;

#[cfg(all(test, not(loom)))]
mod tests;

pub use crate::{Emitter, Input, Processor, SharedBlock, WaitStrategy, WritableBlock};
pub use device::{is_probe, Device, DeviceStats};
pub use edit::{
    Applied, DynProcessor, EdgeId, EdgeView, Edit, EditError, EditFuture, GraphHandle, NodeId,
    NodeView, QueueView, Removal, Stop, Topology,
};
#[cfg(feature = "tokio")]
pub use exec::Tokio;
pub use exec::{Caps, ExecRef, Executor, Runtime, SpawnError, Threads};
pub use graph::{
    AsyncRef, BuildError, DeviceRef, EdgeRef, EntryRef, Fragment, FusedInput, Graph, HasOutput,
    InletRef, MergeRef, NodeHandle, NodeRef, OutletRef, QueueInput, QueueRef,
};
pub use io::{Closed, Inlet, Outlet, Report, RunningGraph, TryPushError, WaitGraph};
pub use pipe::{Pipe, PipeId, Step};
pub use pool::{
    Alloc, BlockAlloc, BlockPool, Buf, HeapAlloc, MemKind, PoolAllocError, PoolStats, RawMem,
    MAX_BLOCKS,
};
pub use queue::{EdgeStats, Hwm, Queue, QueueStats, TeePolicy};
pub use segment::{AsyncEmitter, AsyncProcessor};

/// Anything that can travel through a flowgraph: blocks are shared between threads.
pub trait Item: Send + Sync + 'static {}
impl<T: Send + Sync + 'static> Item for T {}

/// The size of a block in bytes, for queues with a byte high-water mark ([`Hwm::Bytes`]) and for
/// the byte statistics every queue keeps.
///
/// Every type that travels through a queue implements it. Implementations exist for vectors,
/// boxed slices, arrays, strings and primitives; for your own block type, one line is enough:
/// `impl ByteLen for Frame { fn byte_len(&self) -> usize { self.samples.len() * 4 } }`.
///
/// Called once per block by the queue's producer, so keep it trivial.
pub trait ByteLen {
    /// Bytes this block counts for against a byte high-water mark.
    fn byte_len(&self) -> usize;
}

impl<T> ByteLen for Vec<T> {
    #[inline]
    fn byte_len(&self) -> usize {
        std::mem::size_of_val(self.as_slice())
    }
}
impl<T> ByteLen for Box<[T]> {
    #[inline]
    fn byte_len(&self) -> usize {
        std::mem::size_of_val(&**self)
    }
}
impl<T, const N: usize> ByteLen for [T; N] {
    #[inline]
    fn byte_len(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}
impl<T: ByteLen + ?Sized> ByteLen for Arc<T> {
    #[inline]
    fn byte_len(&self) -> usize {
        (**self).byte_len()
    }
}
impl ByteLen for String {
    #[inline]
    fn byte_len(&self) -> usize {
        self.len()
    }
}
impl ByteLen for Box<str> {
    #[inline]
    fn byte_len(&self) -> usize {
        self.len()
    }
}
macro_rules! byte_len_by_size {
    ($($t:ty),*) => {$(
        impl ByteLen for $t {
            #[inline]
            fn byte_len(&self) -> usize {
                std::mem::size_of::<$t>()
            }
        }
    )*};
}
byte_len_by_size!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64
);

/// Why a stream ended early: an error shared by everyone who needs to see it.
#[derive(Clone)]
pub struct Reason(pub Arc<dyn std::error::Error + Send + Sync>);

impl Reason {
    /// Wraps an error.
    pub fn new(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Arc::new(error))
    }

    /// A reason that is just a message.
    pub fn msg(message: impl Into<String>) -> Self {
        Self(Arc::new(Message(message.into())))
    }

    /// One reason standing for several, e.g. every subscriber that left a queue.
    pub(crate) fn composite(mut reasons: Vec<Reason>) -> Self {
        match reasons.len() {
            0 => Self::msg("every subscriber left"),
            1 => reasons.pop().unwrap(),
            _ => Self(Arc::new(Composite(reasons))),
        }
    }
}

impl fmt::Debug for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Reason({})", self.0)
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug)]
struct Message(String);
impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Message {}

#[derive(Debug)]
struct Composite(Vec<Reason>);
impl fmt::Display for Composite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, r) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{r}")?;
        }
        Ok(())
    }
}
impl std::error::Error for Composite {}

/// How a stream ends, travelling downstream through a queue.
#[derive(Clone, Debug)]
pub enum End {
    /// Every block already queued is delivered, then `finish` runs downstream.
    Close,
    /// Queued blocks are dropped and downstream stops at once.
    Abort(Reason),
}

/// Why a flowgraph, or one of its endpoints, stopped.
#[derive(Clone, Debug)]
pub enum FlowError {
    /// Pushed after close, or the graph has stopped.
    Closed,
    /// Every lockstep subscriber downstream has gone, so nobody reads what is pushed. The reason
    /// combines what each subscriber gave when it left.
    Cancelled(Reason),
    /// The stream was aborted upstream.
    Aborted(Reason),
    /// An [`AsyncProcessor`] returned an error.
    Processor {
        /// The node's name.
        node: String,
        /// What `process` or `finish` returned.
        error: Reason,
    },
    /// A processor panicked. The panic is caught once per batch; the pipe aborts downstream and
    /// cancels upstream instead of hanging.
    Panicked {
        /// The innermost processor the panic unwound through.
        node: String,
        /// The panic payload, if it was a string.
        message: String,
    },
}

impl fmt::Display for FlowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlowError::Closed => f.write_str("the stream is closed"),
            FlowError::Cancelled(r) => write!(f, "cancelled downstream: {r}"),
            FlowError::Aborted(r) => write!(f, "aborted upstream: {r}"),
            FlowError::Processor { node, error } => write!(f, "processor {node} failed: {error}"),
            FlowError::Panicked { node, message } => {
                write!(f, "processor {node} panicked: {message}")
            }
        }
    }
}

impl std::error::Error for FlowError {}

impl FlowError {
    /// The error as a [`Reason`], for passing it on as an abort or cancel reason.
    pub fn into_reason(self) -> Reason {
        match self {
            FlowError::Cancelled(r) | FlowError::Aborted(r) => r,
            other => Reason::new(other),
        }
    }
}

/// Unique ids for graph elements. Global, so handles from different builders never collide
/// (phase B2 fragments are built separately and attached later).
pub(crate) fn next_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}
