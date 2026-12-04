//! The typed graph builder.
//!
//! Nodes are added by value and come back as small `Copy` handles that carry their block
//! types, so a wrong connection does not compile. Two kinds of edge exist:
//!
//! - [`Graph::connect`] is a **fused** edge: the child runs inside the parent's call, on the
//!   same thread, with no queue. Async nodes cannot be connected this way (it does not
//!   compile): they always read from a queue.
//! - [`Graph::queue`] puts a **queue** after a node, and [`Graph::subscribe`] /
//!   [`Graph::outlet`] read from it. Every subscriber sees every block (lockstep tee); the
//!   slowest sets the pace. [`Graph::subscribe_with`] / [`Graph::outlet_with`] can make a
//!   subscription a lossy tap instead ([`TeePolicy::Lossy`]), and [`Graph::merge`] joins
//!   several queues into one stream.
//!
//! Devices ([`Graph::add_device`], see [`device`](super::device)) subscribe to a queue like a
//! processor and head a pipe of their own. [`Graph::inlet_with_pool`] makes an inlet whose
//! producer writes into blocks from a [`BlockPool`].
//!
//! [`Graph::start`] validates the graph, cuts it into segments at the queues (each segment
//! becomes one pipe, or runs inline on its inlet's thread), places each pipe on an executor of
//! the [`Runtime`] and starts it. It keeps what runtime edits need (each segment, the edges and
//! their block types) in the [`GraphHandle`](super::GraphHandle). A [`Fragment`] is a graph
//! fed by a queue subscription instead of an inlet, attached to a running graph by
//! [`GraphHandle::attach`](super::GraphHandle::attach).

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use parking_lot::Mutex;

use super::device::{Device, DeviceCell, DeviceStage};
use super::edit::{
    make_tap, EdgeInfo, EdgeKind, Endpoint, GraphCore, MakeTap, NodeInfo, NodeKind, QueueInfo,
    SegInfo, SegKind, Topo, Ty,
};
use super::exec::{ExecRef, Runtime, SpawnError};
use super::io::{ErasedInlet, Inlet, Outlet, RunningGraph};
use super::pipe::{async_head, Completion, Head, MergeHead, Pipe, PipeId, SubHead};
use super::pool::{BlockPool, Buf};
use super::queue::{self, Hwm, Queue, Reader, StatsHandle, TeePolicy, Writer};
use super::segment::{AnySeg, AsyncProcessor, FanIn, Node, QueueTx, SegCtl, Segment, TapCell, Tee};
use super::{next_id, ByteLen, Item, Reason};
use crate::datastream::Downstream;
use crate::Processor;

mod sealed {
    pub trait Sealed {}
}

// ===================================================================================== handles

macro_rules! handle {
    ($(#[$m:meta])* $name:ident<$t:ident>) => {
        $(#[$m])*
        pub struct $name<$t> {
            id: u64,
            _t: PhantomData<fn() -> $t>,
        }
        impl<$t> $name<$t> {
            pub(crate) fn new(id: u64) -> Self {
                Self { id, _t: PhantomData }
            }
            /// The element's id: unique across all graphs of the process.
            pub fn id(&self) -> u64 {
                self.id
            }
        }
        impl<$t> Clone for $name<$t> {
            fn clone(&self) -> Self {
                *self
            }
        }
        impl<$t> Copy for $name<$t> {}
        impl<$t> PartialEq for $name<$t> {
            fn eq(&self, other: &Self) -> bool {
                self.id == other.id
            }
        }
        impl<$t> Eq for $name<$t> {}
        impl<$t> std::hash::Hash for $name<$t> {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.id.hash(state)
            }
        }
        impl<$t> fmt::Debug for $name<$t> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({})"), self.id)
            }
        }
        impl<$t> sealed::Sealed for $name<$t> {}
    };
}

handle!(
    /// A synchronous processor node ([`Graph::add`]).
    NodeRef<P>
);
handle!(
    /// An async processor node ([`Graph::add_async`]). It reads a queue; it cannot be the
    /// target of a fused [`Graph::connect`].
    AsyncRef<P>
);
handle!(
    /// Where the application pushes `T` blocks in ([`Graph::inlet`]).
    InletRef<T>
);
handle!(
    /// Where the application takes `T` blocks out ([`Graph::outlet`]).
    OutletRef<T>
);
handle!(
    /// A queue of `T` blocks ([`Graph::queue`]).
    QueueRef<T>
);
handle!(
    /// An edge carrying `T` blocks: fused ([`Graph::connect`]), a subscription
    /// ([`Graph::subscribe`]), or a queue's input ([`QueueRef::input`]). Runtime edits refer to
    /// edges by it ([`GraphHandle::insert`](super::GraphHandle::insert)), so its block type is
    /// checked at compile time.
    EdgeRef<T>
);
handle!(
    /// Where a [`Fragment`] receives the blocks of the queue it is attached to.
    EntryRef<T>
);
handle!(
    /// Several queues read as one stream ([`Graph::merge`]). Connect sync processors to it
    /// (they run in the merge's pipe), or put a queue after it.
    MergeRef<T>
);
handle!(
    /// A device stage ([`Graph::add_device`]): subscribe it to a queue; sync processors
    /// connected after it run in its pipe.
    DeviceRef<D>
);

impl<T> QueueRef<T> {
    /// The edge into the queue (from its producer): inserting there puts a processor before
    /// the queue's writer. Its id is the queue's.
    pub fn input(&self) -> EdgeRef<T> {
        EdgeRef::new(self.id)
    }
}

impl<T> OutletRef<T> {
    /// The outlet's subscription edge (for [`Report::edge`](super::Report::edge) when the
    /// outlet is a lossy tap). Its id is the outlet's.
    pub fn edge(&self) -> EdgeRef<T> {
        EdgeRef::new(self.id)
    }
}

/// A handle that produces `Out` blocks: a node, an async node or an inlet.
pub trait HasOutput: Copy + sealed::Sealed {
    /// The block type it produces.
    type Out: Item;
    #[doc(hidden)]
    fn node_id(&self) -> u64;
}

/// A handle that can be the target of a fused [`Graph::connect`]: only sync nodes.
pub trait FusedInput: Copy + sealed::Sealed {
    /// The block type it consumes.
    type In: Item;
    #[doc(hidden)]
    fn node_id(&self) -> u64;
}

/// A handle that can [`subscribe`](Graph::subscribe) to a queue: sync and async nodes.
pub trait QueueInput: Copy + sealed::Sealed {
    /// The block type it consumes.
    type In: Item;
    #[doc(hidden)]
    fn node_id(&self) -> u64;
}

/// Any node handle, for [`Graph::place`], [`Graph::blocking`] and [`Graph::name`].
pub trait NodeHandle: Copy + sealed::Sealed {
    #[doc(hidden)]
    fn node_id(&self) -> u64;
}

impl<P: Processor> HasOutput for NodeRef<P> {
    type Out = P::Out;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: Processor> FusedInput for NodeRef<P> {
    type In = P::In;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: Processor> QueueInput for NodeRef<P> {
    type In = P::In;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: Processor> NodeHandle for NodeRef<P> {
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: AsyncProcessor> HasOutput for AsyncRef<P> {
    type Out = P::Out;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: AsyncProcessor> QueueInput for AsyncRef<P> {
    type In = P::In;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<P: AsyncProcessor> NodeHandle for AsyncRef<P> {
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> HasOutput for InletRef<T> {
    type Out = T;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> NodeHandle for InletRef<T> {
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> HasOutput for EntryRef<T> {
    type Out = T;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> NodeHandle for EntryRef<T> {
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> HasOutput for MergeRef<T> {
    type Out = T;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<T: Item> NodeHandle for MergeRef<T> {
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<D: Device> HasOutput for DeviceRef<D> {
    type Out = D::Out;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<D: Device> QueueInput for DeviceRef<D> {
    type In = D::In;
    fn node_id(&self) -> u64 {
        self.id
    }
}
impl<D: Device> NodeHandle for DeviceRef<D> {
    fn node_id(&self) -> u64 {
        self.id
    }
}

// ===================================================================================== errors

/// Why [`Graph::start`] refused a graph.
#[derive(Clone, Debug)]
pub enum BuildError {
    /// The graph has a cycle through these nodes.
    Cycle(Vec<String>),
    /// A node, inlet or queue is missing its input or its consumers.
    Unconnected(String),
    /// A node has inputs from more than one pipe that cannot be joined: fused inputs from
    /// different segments, a fused input plus a queue, an async node or a device subscribed
    /// to several queues, or a merge reading one queue twice. Queues are joined with
    /// [`Graph::merge`] (a sync node subscribed to several queues gets one implicitly).
    FanInAcrossPipes(String),
    /// A pipe cannot go where it was placed: unknown executor, conflicting placements in one
    /// pipe, or an executor without the capabilities it needs.
    Placement(String),
    /// A handle from another graph was used with this one.
    ForeignHandle(u64),
    /// An executor refused a pipe. The graph was stopped.
    Spawn(SpawnError),
    /// A buffer pool lent to inlets ([`Graph::inlet_with_pool`]) has fewer blocks than the
    /// graph can hold out of it at once, so a producer could wait for a block that only its
    /// own progress would free. `need` is the sum, over every inlet whose pool is that pool
    /// (clones of one [`BlockPool`] share its blocks), of
    ///
    /// `1` (the block being filled)
    /// `+` for each queue the inlet's segment writes: its full slot capacity if its blocks
    /// are read in place (several lockstep subscribers, or owned delivery off: passed blocks
    /// stay in their slots until the producer pushes again, E6), else its effective wake
    /// batch (E5's throughput guard)
    /// `+` each lossy tap's capacity in blocks of the pool's size
    /// `+` `window x blocks_per_job` for each device subscribed to those queues.
    ///
    /// Not counted: blocks forwarded beyond the first queues (into later queues, or held by
    /// processors), and taps attached at runtime; size the pool for them too. A queue counted
    /// by its wake batch is assumed to be drained by its consumers on their own: when inlets
    /// share a pool and a consumer waits on one inlet's stream while another inlet's queue
    /// fills (a zip of the two), that queue holds up to its high-water mark of the pool's
    /// blocks, so size the pool for the full marks then.
    PoolTooSmall {
        /// The inlet's name; for a pool several inlets share, all their names (`a and b`).
        inlet: String,
        /// Blocks in the pool.
        capacity: usize,
        /// Blocks the graph can hold (see above).
        need: usize,
    },
}

/// `a`, `a and b`, `a, b and c`.
fn join_names(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BuildError::Cycle(nodes) => {
                write!(f, "the graph has a cycle through {}", nodes.join(", "))
            }
            BuildError::Unconnected(what) => write!(f, "unconnected: {what}"),
            BuildError::FanInAcrossPipes(what) => write!(f, "fan-in across pipes: {what}"),
            BuildError::Placement(what) => write!(f, "placement: {what}"),
            BuildError::ForeignHandle(id) => write!(f, "handle {id} belongs to another graph"),
            BuildError::Spawn(e) => e.fmt(f),
            BuildError::PoolTooSmall {
                inlet,
                capacity,
                need,
            } => write!(
                f,
                "the pool of {inlet} has {capacity} blocks, but the graph can hold {need} of them at once"
            ),
        }
    }
}

impl std::error::Error for BuildError {}

// ===================================================================================== specs

type AnyBox = Box<dyn Any + Send>;

/// Builds a sync node once its children exist.
trait SyncFactory: Send {
    /// The node with `children` (each a boxed `Box<dyn Downstream<P::Out>>`), as one link
    /// (a boxed `Box<dyn Downstream<P::In>>`) per fused parent.
    fn build(
        self: Box<Self>,
        id: u64,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        parents: usize,
        has_writers: bool,
    ) -> Vec<AnyBox>;

    /// The node at the root of a segment that reads `reader` (a boxed `Reader<P::In>`).
    fn sub_head(
        self: Box<Self>,
        id: u64,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        has_writers: bool,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>);
}

struct SyncF<P>(P);

fn downcast_children<T: Item>(children: Vec<AnyBox>) -> Vec<Box<dyn Downstream<T>>> {
    children
        .into_iter()
        .map(|c| {
            *c.downcast::<Box<dyn Downstream<T>>>()
                .expect("child block type")
        })
        .collect()
}

impl<P: Processor> SyncFactory for SyncF<P> {
    fn build(
        self: Box<Self>,
        id: u64,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        parents: usize,
        has_writers: bool,
    ) -> Vec<AnyBox> {
        let outs = downcast_children::<P::Out>(children);
        let node = Node::new(self.0, id, ctl, outs, parents, has_writers);
        if parents <= 1 {
            vec![Box::new(Box::new(node) as Box<dyn Downstream<P::In>>)]
        } else {
            FanIn::links(node, parents)
                .into_iter()
                .map(|l| Box::new(Box::new(l) as Box<dyn Downstream<P::In>>) as AnyBox)
                .collect()
        }
    }

    fn sub_head(
        self: Box<Self>,
        id: u64,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        has_writers: bool,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>) {
        let root = self
            .build(id, Arc::clone(&ctl), children, 1, has_writers)
            .pop()
            .expect("one link");
        let root = *root
            .downcast::<Box<dyn Downstream<P::In>>>()
            .expect("root type");
        let reader = *reader.downcast::<Reader<P::In>>().expect("reader type");
        let seg = Arc::new(Mutex::new(
            Segment::new(vec![root], ctl, writers).with_head(reader),
        ));
        (Box::new(SubHead::new(Arc::clone(&seg))), seg)
    }
}

trait AsyncFactory: Send {
    fn head(
        self: Box<Self>,
        id: u64,
        name: String,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>);
}

struct AsyncF<P>(P);

impl<P: AsyncProcessor> AsyncFactory for AsyncF<P> {
    fn head(
        self: Box<Self>,
        id: u64,
        name: String,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>) {
        let roots = downcast_children::<P::Out>(children);
        let reader = *reader.downcast::<Reader<P::In>>().expect("reader type");
        let tail = Arc::new(Mutex::new(Segment::new(roots, ctl, writers)));
        let head = async_head(self.0, id, name, reader, Arc::clone(&tail));
        (head, tail)
    }
}

/// Builds a merge head: its readers (boxed `Reader<T>`s) feed the segment whose roots are the
/// merge's children.
trait MergeFactory: Send {
    fn head(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        readers: Vec<AnyBox>,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>);
}

struct MergeF<T>(PhantomData<fn() -> T>);

impl<T: Item> MergeFactory for MergeF<T> {
    fn head(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        readers: Vec<AnyBox>,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>) {
        let roots = downcast_children::<T>(children);
        let readers = readers
            .into_iter()
            .map(|r| *r.downcast::<Reader<T>>().expect("reader type"))
            .collect();
        let seg = Arc::new(Mutex::new(Segment::new(roots, ctl, writers)));
        (Box::new(MergeHead::new(Arc::clone(&seg), readers)), seg)
    }
}

/// A merge factory for block type `T` (kept per node for the implicit merge of a sync node
/// subscribed to several queues).
type MakeMerge = fn() -> Box<dyn MergeFactory>;

fn make_merge<T: Item>() -> Box<dyn MergeFactory> {
    Box::new(MergeF::<T>(PhantomData))
}

/// Builds a device stage.
trait DeviceFactory: Send {
    #[allow(clippy::too_many_arguments)]
    fn head(
        self: Box<Self>,
        id: u64,
        name: String,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
        stats: Arc<DeviceCell>,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>);
}

struct DeviceF<D>(D);

impl<D: Device> DeviceFactory for DeviceF<D> {
    fn head(
        self: Box<Self>,
        id: u64,
        name: String,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
        stats: Arc<DeviceCell>,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>) {
        let roots = downcast_children::<D::Out>(children);
        let reader = *reader.downcast::<Reader<D::In>>().expect("reader type");
        let tail = Arc::new(Mutex::new(Segment::new(roots, ctl, writers)));
        let stage = DeviceStage::new(self.0, id, name, reader, Arc::clone(&tail), stats);
        (Box::new(stage), tail)
    }
}

trait InletFactory: Send {
    fn inlet(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        completion: Arc<Completion>,
        name: String,
    ) -> (Box<dyn ErasedInlet>, Arc<dyn AnySeg>);
}

struct InletF<T> {
    /// The pool of an inlet built by `inlet_with_pool` (`T` is `Buf` then).
    pool: Option<BlockPool>,
    _t: PhantomData<fn() -> T>,
}

impl<T: Item> InletFactory for InletF<T> {
    fn inlet(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        completion: Arc<Completion>,
        name: String,
    ) -> (Box<dyn ErasedInlet>, Arc<dyn AnySeg>) {
        let roots = downcast_children::<T>(children);
        let seg = Arc::new(Mutex::new(Segment::new(roots, ctl, writers)));
        (
            Box::new(Inlet::new(Arc::clone(&seg), completion, name, self.pool)),
            seg,
        )
    }
}

/// Builds a fragment's entry: a subscription head whose segment's roots are the entry's
/// children (the entry itself is not a processor).
trait EntryFactory: Send {
    fn head(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>);
}

struct EntryF<T>(PhantomData<fn() -> T>);

impl<T: Item> EntryFactory for EntryF<T> {
    fn head(
        self: Box<Self>,
        ctl: Arc<SegCtl>,
        children: Vec<AnyBox>,
        writers: usize,
        reader: AnyBox,
    ) -> (Box<dyn Head>, Arc<dyn AnySeg>) {
        let roots = downcast_children::<T>(children);
        let reader = *reader.downcast::<Reader<T>>().expect("reader type");
        let seg = Arc::new(Mutex::new(
            Segment::new(roots, ctl, writers).with_head(reader),
        ));
        (Box::new(SubHead::new(Arc::clone(&seg))), seg)
    }
}

type MakeQueue = fn(&Queue, usize) -> (AnyBox, Vec<AnyBox>, StatsHandle);
type MakeLeaf = fn(AnyBox, Arc<SegCtl>, u64) -> AnyBox;
type MakeOutlet = fn(AnyBox) -> AnyBox;
/// A lossy tap's side queue: its writer and its reader (boxed `Writer<T>`, `Reader<T>`).
type MakeSide = fn(Hwm, usize) -> (AnyBox, AnyBox);
/// Wraps a queue leaf (a boxed `Box<dyn Downstream<T>>`) with a lossy tap writing the given
/// side queue.
type MakeTee = fn(AnyBox, AnyBox, u64, Arc<TapCell>, &Arc<SegCtl>) -> AnyBox;

fn make_side<T: Item + ByteLen>(capacity: Hwm, wake_batch: usize) -> (AnyBox, AnyBox) {
    let (w, r) = queue::lossy_queue::<T>(capacity, wake_batch);
    (Box::new(w), Box::new(r))
}

fn make_tee<T: Item + ByteLen>(
    leaf: AnyBox,
    side: AnyBox,
    queue: u64,
    stats: Arc<TapCell>,
    ctl: &Arc<SegCtl>,
) -> AnyBox {
    let leaf = *leaf
        .downcast::<Box<dyn Downstream<T>>>()
        .expect("leaf type");
    let side = *side.downcast::<Writer<T>>().expect("writer type");
    let tee = Tee::new(side, queue, stats, ctl).around(leaf);
    Box::new(Box::new(tee) as Box<dyn Downstream<T>>)
}

fn make_queue<T: Item + ByteLen>(cfg: &Queue, subs: usize) -> (AnyBox, Vec<AnyBox>, StatsHandle) {
    let (w, readers) = queue::queue::<T>(cfg, subs);
    let stats = w.stats();
    (
        Box::new(w),
        readers.into_iter().map(|r| Box::new(r) as AnyBox).collect(),
        stats,
    )
}

fn make_leaf<T: Item + ByteLen>(w: AnyBox, ctl: Arc<SegCtl>, queue: u64) -> AnyBox {
    let w = *w.downcast::<Writer<T>>().expect("writer type");
    Box::new(Box::new(QueueTx::new(w, ctl, queue)) as Box<dyn Downstream<T>>)
}

fn make_outlet<T: Item>(r: AnyBox) -> AnyBox {
    Box::new(Outlet::new(
        *r.downcast::<Reader<T>>().expect("reader type"),
    ))
}

enum Kind {
    Sync(Box<dyn SyncFactory>),
    Async(Box<dyn AsyncFactory>),
    Inlet(Box<dyn InletFactory>),
    Entry(Box<dyn EntryFactory>),
    Merge(Box<dyn MergeFactory>),
    Device(Box<dyn DeviceFactory>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KindTag {
    Sync,
    Async,
    Inlet,
    Entry,
    Merge,
    Device,
}

#[derive(Clone, Copy)]
enum Out {
    Fused(usize),
    Queue(usize),
}

struct NodeSpec {
    id: u64,
    name: String,
    tag: KindTag,
    kind: Option<Kind>,
    fused_in: Vec<usize>,
    queue_in: Vec<usize>,
    /// In declaration order: the last one gets each block by value.
    outs: Vec<Out>,
    place: Option<String>,
    blocking: bool,
    reactor: Option<&'static str>,
    ty_in: Option<Ty>,
    ty_out: Option<Ty>,
    /// A device's own executor ([`Device::executor`]), used unless the pipe is placed.
    exec: Option<ExecRef>,
    /// For a sync node subscribed to several queues: the merge it gets.
    merge: Option<MakeMerge>,
    /// An inlet's pool, for `PoolTooSmall`.
    pool: Option<PoolGeom>,
    /// Blocks a device can hold at once (`window x blocks_per_job`), for `PoolTooSmall`.
    hold: usize,
}

/// What `PoolTooSmall` needs to know of an inlet's pool.
#[derive(Clone, Copy)]
struct PoolGeom {
    /// The pool's identity ([`BlockPool::id`]): inlets whose pools are clones of one pool share
    /// its blocks, so their needs add up.
    id: usize,
    capacity: usize,
    block_bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sub {
    Node(usize),
    Outlet(usize),
}

struct QueueSpec {
    id: u64,
    from: usize,
    cfg: Queue,
    subs: Vec<Sub>,
    /// Each subscription's policy (parallel to `subs`).
    tees: Vec<TeePolicy>,
    /// Each subscription's edge id (parallel to `subs`).
    sub_edges: Vec<u64>,
    make: MakeQueue,
    leaf: MakeLeaf,
    side: MakeSide,
    tee: MakeTee,
    /// A lossy tap attached at runtime.
    tap: MakeTap,
    ty: Ty,
}

impl QueueSpec {
    fn lockstep_subs(&self) -> usize {
        self.tees
            .iter()
            .filter(|t| **t == TeePolicy::Lockstep)
            .count()
    }
}

struct OutletSpec {
    id: u64,
    queue: usize,
    make: MakeOutlet,
}

/// An edge as declared (indices into the graph's node, queue and outlet lists).
#[derive(Clone, Copy)]
enum SpecEnd {
    Node(usize),
    Queue(usize),
    Outlet(usize),
}

struct EdgeSpec {
    id: u64,
    kind: EdgeKind,
    from: SpecEnd,
    to: SpecEnd,
    ty: Ty,
}

/// What `start` needs to attach a fragment to a running graph.
pub(crate) struct Attach {
    pub(crate) completion: Arc<Completion>,
    /// The entry's subscription (a boxed `Reader<T>`).
    pub(crate) reader: Option<AnyBox>,
}

/// What [`Graph::build`] produced.
pub(crate) struct Built {
    pub(crate) inlets: HashMap<u64, Box<dyn ErasedInlet>>,
    pub(crate) outlets: HashMap<u64, Box<dyn Any + Send>>,
    pub(crate) completion: Arc<Completion>,
    pub(crate) topo: Topo,
}

// ===================================================================================== graph

/// A flowgraph under construction. See the [module docs](super) for the model.
///
/// Building allocates; nothing runs until [`start`](Self::start). Mistakes that the types
/// cannot catch (cycles, unconnected nodes, fan-in across pipes, impossible placements,
/// handles from another graph) are reported by `start`.
pub struct Graph {
    nodes: Vec<NodeSpec>,
    node_index: HashMap<u64, usize>,
    queues: Vec<QueueSpec>,
    queue_index: HashMap<u64, usize>,
    outlets: Vec<OutletSpec>,
    edges: Vec<EdgeSpec>,
    error: Option<BuildError>,
}

impl Default for Graph {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn short_type_name<T: ?Sized>() -> &'static str {
    let full = std::any::type_name::<T>();
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base)
}

impl Graph {
    /// An empty graph.
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            node_index: HashMap::new(),
            queues: Vec::new(),
            queue_index: HashMap::new(),
            outlets: Vec::new(),
            edges: Vec::new(),
            error: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_node(
        &mut self,
        name: String,
        tag: KindTag,
        kind: Kind,
        reactor: Option<&'static str>,
        ty_in: Option<Ty>,
        ty_out: Option<Ty>,
    ) -> u64 {
        let id = next_id();
        self.node_index.insert(id, self.nodes.len());
        self.nodes.push(NodeSpec {
            id,
            name: format!("{name}#{id}"),
            tag,
            kind: Some(kind),
            fused_in: Vec::new(),
            queue_in: Vec::new(),
            outs: Vec::new(),
            place: None,
            blocking: false,
            reactor,
            ty_in,
            ty_out,
            exec: None,
            merge: None,
            pool: None,
            hold: 0,
        });
        id
    }

    fn node(&mut self, id: u64) -> Option<usize> {
        let i = self.node_index.get(&id).copied();
        if i.is_none() && self.error.is_none() {
            self.error = Some(BuildError::ForeignHandle(id));
        }
        i
    }

    fn queue_at(&mut self, id: u64) -> Option<usize> {
        let i = self.queue_index.get(&id).copied();
        if i.is_none() && self.error.is_none() {
            self.error = Some(BuildError::ForeignHandle(id));
        }
        i
    }

    /// Adds a synchronous processor. It runs fused into whatever feeds it: inline after an
    /// inlet, or in the pipe of the queue subscription or async node it descends from.
    pub fn add<P: Processor>(&mut self, p: P) -> NodeRef<P> {
        let name = short_type_name::<P>().to_string();
        NodeRef::new(self.push_node(
            name,
            KindTag::Sync,
            Kind::Sync(Box::new(SyncF(p))),
            None,
            Some(Ty::of::<P::In>()),
            Some(Ty::of::<P::Out>()),
        ))
    }

    /// Adds an async processor. It heads its own pipe: [`subscribe`](Self::subscribe) it to a
    /// queue; sync nodes [`connect`](Self::connect)ed after it run in the same task.
    pub fn add_async<P: AsyncProcessor>(&mut self, p: P) -> AsyncRef<P> {
        let name = p.name().rsplit("::").next().unwrap_or("async").to_string();
        AsyncRef::new(self.push_node(
            name,
            KindTag::Async,
            Kind::Async(Box::new(AsyncF(p))),
            P::REACTOR,
            Some(Ty::of::<P::In>()),
            Some(Ty::of::<P::Out>()),
        ))
    }

    /// Adds an inlet: where the application pushes `T` blocks in (take it from the
    /// [`RunningGraph`] after starting). Nodes connected to it run inline on the pushing
    /// thread.
    pub fn inlet<T: Item>(&mut self) -> InletRef<T> {
        let name = format!("inlet<{}>", short_type_name::<T>());
        InletRef::new(self.push_node(
            name,
            KindTag::Inlet,
            Kind::Inlet(Box::new(InletF::<T> {
                pool: None,
                _t: PhantomData,
            })),
            None,
            None,
            Some(Ty::of::<T>()),
        ))
    }

    /// Adds an inlet whose producer fills blocks from `pool` ("bring your own buffer"): the
    /// [`Inlet`] allocates with [`Inlet::alloc_blocking`], [`Inlet::alloc_async`],
    /// [`Inlet::poll_alloc`] or [`Inlet::try_alloc`], and pushes the frozen block. A device's
    /// input pool lent this way lets the device read the producer's buffers directly.
    ///
    /// Before it waits for the pool the inlet makes everything it pushed visible (and lets
    /// go of its segment), so its consumers never sleep on blocks it holds back (E5).
    /// [`start`](Self::start) refuses a pool too small for what the graph can hold out of it
    /// ([`BuildError::PoolTooSmall`], which states the rule).
    pub fn inlet_with_pool(&mut self, pool: BlockPool) -> InletRef<Buf> {
        let geometry = PoolGeom {
            id: pool.id(),
            capacity: pool.capacity(),
            block_bytes: pool.block_bytes(),
        };
        let id = self.push_node(
            "inlet<Buf>".to_string(),
            KindTag::Inlet,
            Kind::Inlet(Box::new(InletF::<Buf> {
                pool: Some(pool),
                _t: PhantomData,
            })),
            None,
            None,
            Some(Ty::of::<Buf>()),
        );
        if let Some(i) = self.node_index.get(&id) {
            self.nodes[*i].pool = Some(geometry);
        }
        InletRef::new(id)
    }

    /// Joins several queues into one stream: the processors connected to the returned handle
    /// run in one pipe that reads every input (a fair round-robin, one batch per input per
    /// turn). The merged stream closes once every input has closed, and aborts as soon as one
    /// input aborts. Each input queue sees the merge as one lockstep subscriber.
    ///
    /// A sync node subscribed to several queues is merged this way implicitly.
    pub fn merge<T: Item>(&mut self, queues: &[QueueRef<T>]) -> MergeRef<T> {
        let name = format!("merge<{}>", short_type_name::<T>());
        let id = self.push_node(
            name,
            KindTag::Merge,
            Kind::Merge(make_merge::<T>()),
            None,
            Some(Ty::of::<T>()),
            Some(Ty::of::<T>()),
        );
        let merged = MergeRef::new(id);
        for q in queues {
            self.subscribe_edge(q.id, id, TeePolicy::Lockstep, Ty::of::<T>());
        }
        merged
    }

    /// Adds a device ([`Device`]): subscribe it to a queue; the sync processors connected
    /// after it run in its pipe, which the framework's device stage drives (see
    /// [`device`](super::device)). The pipe runs on [`Device::executor`] unless
    /// [`place`](Self::place)d.
    pub fn add_device<D: Device>(&mut self, dev: D) -> DeviceRef<D> {
        let name = dev
            .name()
            .rsplit("::")
            .next()
            .unwrap_or("device")
            .to_string();
        let exec = dev.executor();
        let hold = dev.window().max(1) * dev.blocks_per_job().max(1);
        let id = self.push_node(
            name,
            KindTag::Device,
            Kind::Device(Box::new(DeviceF(dev))),
            None,
            Some(Ty::of::<D::In>()),
            Some(Ty::of::<D::Out>()),
        );
        if let Some(i) = self.node_index.get(&id) {
            self.nodes[*i].exec = exec;
            self.nodes[*i].hold = hold;
        }
        DeviceRef::new(id)
    }

    /// A fused edge: `to` runs inside `from`'s call, on the same thread, with no queue. A node
    /// fed by several fused edges must have all of them in one segment, and runs `finish` once
    /// all of them have finished.
    pub fn connect<F, I>(&mut self, from: F, to: I) -> EdgeRef<F::Out>
    where
        F: HasOutput,
        I: FusedInput<In = F::Out>,
    {
        let edge = EdgeRef::new(next_id());
        if let (Some(a), Some(b)) = (self.node(from.node_id()), self.node(to.node_id())) {
            self.nodes[a].outs.push(Out::Fused(b));
            self.nodes[b].fused_in.push(a);
            self.edges.push(EdgeSpec {
                id: edge.id,
                kind: EdgeKind::Fused,
                from: SpecEnd::Node(a),
                to: SpecEnd::Node(b),
                ty: Ty::of::<F::Out>(),
            });
        }
        edge
    }

    /// Puts a queue after `from`. Subscribe nodes to it, or attach outlets.
    pub fn queue<F>(&mut self, from: F, cfg: Queue) -> QueueRef<F::Out>
    where
        F: HasOutput,
        F::Out: ByteLen,
    {
        let id = next_id();
        if let Some(a) = self.node(from.node_id()) {
            let q = self.queues.len();
            self.queue_index.insert(id, q);
            self.queues.push(QueueSpec {
                id,
                from: a,
                cfg,
                subs: Vec::new(),
                tees: Vec::new(),
                sub_edges: Vec::new(),
                make: make_queue::<F::Out>,
                leaf: make_leaf::<F::Out>,
                side: make_side::<F::Out>,
                tee: make_tee::<F::Out>,
                tap: make_tap::<F::Out>,
                ty: Ty::of::<F::Out>(),
            });
            self.nodes[a].outs.push(Out::Queue(q));
            self.edges.push(EdgeSpec {
                id,
                kind: EdgeKind::QueueIn,
                from: SpecEnd::Node(a),
                to: SpecEnd::Queue(q),
                ty: Ty::of::<F::Out>(),
            });
        }
        QueueRef::new(id)
    }

    /// Subscribes a node to a queue: it sees every block, in order, and heads a pipe of its
    /// own (with its fused descendants). The subscription uses the queue's
    /// [`tee`](Queue::tee) policy (lockstep by default). A sync node subscribed to several
    /// queues reads them through an implicit [`merge`](Self::merge).
    pub fn subscribe<I: QueueInput>(&mut self, queue: QueueRef<I::In>, to: I) -> EdgeRef<I::In> {
        let tee = self
            .queue_index
            .get(&queue.id)
            .map_or(TeePolicy::Lockstep, |&q| self.queues[q].cfg.tee);
        self.subscribe_with(queue, to, tee)
    }

    /// [`subscribe`](Self::subscribe) with a policy of its own: [`TeePolicy::Lossy`] makes the
    /// subscription a lossy tap that never slows the producer (its counts:
    /// [`Report::edge`](super::Report::edge)).
    pub fn subscribe_with<I: QueueInput>(
        &mut self,
        queue: QueueRef<I::In>,
        to: I,
        tee: TeePolicy,
    ) -> EdgeRef<I::In> {
        let node = to.node_id();
        let edge = self.subscribe_edge(queue.id, node, tee, Ty::of::<I::In>());
        if let Some(&b) = self.node_index.get(&node) {
            self.nodes[b].merge = Some(make_merge::<I::In>);
        }
        EdgeRef::new(edge)
    }

    /// Adds a subscription edge from queue `queue` to node `node`; returns its id.
    fn subscribe_edge(&mut self, queue: u64, node: u64, tee: TeePolicy, ty: Ty) -> u64 {
        let edge = next_id();
        if let (Some(q), Some(b)) = (self.queue_at(queue), self.node(node)) {
            self.queues[q].subs.push(Sub::Node(b));
            self.queues[q].tees.push(tee);
            self.queues[q].sub_edges.push(edge);
            self.nodes[b].queue_in.push(q);
            self.edges.push(EdgeSpec {
                id: edge,
                kind: EdgeKind::Sub,
                from: SpecEnd::Queue(q),
                to: SpecEnd::Node(b),
                ty,
            });
        }
        edge
    }

    /// Attaches an outlet to a queue: the application takes blocks from it (take it from the
    /// [`RunningGraph`] after starting). It uses the queue's [`tee`](Queue::tee) policy.
    pub fn outlet<T: Item>(&mut self, queue: QueueRef<T>) -> OutletRef<T> {
        let tee = self
            .queue_index
            .get(&queue.id)
            .map_or(TeePolicy::Lockstep, |&q| self.queues[q].cfg.tee);
        self.outlet_with(queue, tee)
    }

    /// [`outlet`](Self::outlet) with a policy of its own. A lossy outlet's counts are under
    /// [`OutletRef::edge`].
    pub fn outlet_with<T: Item>(&mut self, queue: QueueRef<T>, tee: TeePolicy) -> OutletRef<T> {
        let id = next_id();
        if let Some(q) = self.queue_at(queue.id) {
            let o = self.outlets.len();
            self.outlets.push(OutletSpec {
                id,
                queue: q,
                make: make_outlet::<T>,
            });
            self.queues[q].subs.push(Sub::Outlet(o));
            self.queues[q].tees.push(tee);
            // The outlet's edge has the outlet's id (`OutletRef::edge`).
            self.queues[q].sub_edges.push(id);
            self.edges.push(EdgeSpec {
                id,
                kind: EdgeKind::Sub,
                from: SpecEnd::Queue(q),
                to: SpecEnd::Outlet(o),
                ty: Ty::of::<T>(),
            });
        }
        OutletRef::new(id)
    }

    /// Runs the pipe containing `node` on the runtime's executor called `executor`. Every
    /// placement within one pipe must agree; inline segments (after an inlet) cannot be placed.
    pub fn place(&mut self, node: impl NodeHandle, executor: &str) -> &mut Self {
        if let Some(i) = self.node(node.node_id()) {
            self.nodes[i].place = Some(executor.to_string());
        }
        self
    }

    /// Marks `node` as making blocking calls: its pipe needs an executor with
    /// `Caps::may_block`, and Tokio runs it with `spawn_blocking`.
    pub fn blocking(&mut self, node: impl NodeHandle) -> &mut Self {
        if let Some(i) = self.node(node.node_id()) {
            self.nodes[i].blocking = true;
        }
        self
    }

    /// Names a node for error reports and thread names (default: its type name and id).
    pub fn name(&mut self, node: impl NodeHandle, name: &str) -> &mut Self {
        if let Some(i) = self.node(node.node_id()) {
            self.nodes[i].name = name.to_string();
        }
        self
    }

    /// Validates the graph, builds its segments, and starts every pipe on its executor.
    pub fn start(self, rt: &Runtime) -> Result<RunningGraph, BuildError> {
        let built = self.build(rt, None)?;
        let core = Arc::new(GraphCore {
            completion: Arc::clone(&built.completion),
            rt: rt.clone(),
            topo: Mutex::new(built.topo),
            drain: Default::default(),
        });
        Ok(RunningGraph {
            inlets: built.inlets,
            outlets: built.outlets,
            completion: built.completion,
            core,
        })
    }

    /// Whether the graph has inlets or outlets (a fragment may have neither).
    pub(crate) fn has_endpoints(&self) -> bool {
        !self.outlets.is_empty() || self.nodes.iter().any(|n| n.tag == KindTag::Inlet)
    }

    /// Validates, builds and spawns. With `attach`, the graph is a fragment: its pipes report
    /// to the running graph's completion and its entry reads the given subscription.
    pub(crate) fn build(
        mut self,
        rt: &Runtime,
        mut attach: Option<Attach>,
    ) -> Result<Built, BuildError> {
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        self.add_implicit_merges();
        let order = self.topological_order()?;
        self.validate()?;

        // Segments: every node belongs to the segment of its head.
        let n = self.nodes.len();
        let mut head_of = vec![usize::MAX; n];
        for &i in &order {
            let node = &self.nodes[i];
            let is_head = node.tag != KindTag::Sync || !node.queue_in.is_empty();
            if is_head {
                head_of[i] = i;
                continue;
            }
            let heads: HashSet<usize> = node.fused_in.iter().map(|&p| head_of[p]).collect();
            if heads.len() != 1 {
                return Err(BuildError::FanInAcrossPipes(format!(
                    "{} has fused inputs from {} different pipes (put a queue after each and \
                     merge them with Graph::merge)",
                    node.name,
                    heads.len()
                )));
            }
            head_of[i] = *heads.iter().next().unwrap();
        }
        let heads: Vec<usize> = (0..n).filter(|&i| head_of[i] == i).collect();
        self.check_pools(&head_of)?;

        // Placement, checked before anything is built.
        let mut exec_of: HashMap<usize, (ExecRef, String)> = HashMap::new();
        for &h in &heads {
            let members: Vec<usize> = (0..n).filter(|&i| head_of[i] == h).collect();
            let places: HashSet<&str> = members
                .iter()
                .filter_map(|&i| self.nodes[i].place.as_deref())
                .collect();
            let head = &self.nodes[h];
            if head.tag == KindTag::Inlet {
                if !places.is_empty() {
                    return Err(BuildError::Placement(format!(
                        "the nodes after {} run inline on the pushing thread and cannot be placed",
                        head.name
                    )));
                }
                continue;
            }
            if places.len() > 1 {
                return Err(BuildError::Placement(format!(
                    "the pipe headed by {} is placed on several executors: {:?}",
                    head.name, places
                )));
            }
            let (exec, name) = match (places.iter().next().copied(), &head.exec) {
                (None, Some(own)) => (own.clone(), "device".to_string()),
                (place, _) => {
                    let name = place.unwrap_or(Runtime::DEFAULT);
                    let exec = rt.get(name).ok_or_else(|| {
                        BuildError::Placement(format!(
                            "no executor named {name:?} for {}",
                            head.name
                        ))
                    })?;
                    (exec, name.to_string())
                }
            };
            let caps = exec.caps();
            if members.iter().any(|&i| self.nodes[i].blocking) && !caps.may_block {
                return Err(BuildError::Placement(format!(
                    "the pipe headed by {} makes blocking calls but executor {name:?} may not block",
                    head.name
                )));
            }
            if let Some(r) = head.reactor {
                if caps.reactor != Some(r) {
                    return Err(BuildError::Placement(format!(
                        "{} needs the {r} reactor but executor {name:?} provides {:?}",
                        head.name, caps.reactor
                    )));
                }
            }
            exec_of.insert(h, (exec, name));
        }

        // Queues: one ring per queue for its lockstep subscribers, one side queue per lossy
        // tap. `readers[q][k]` is subscription `k`'s reader, whichever ring it reads.
        let mut writers: Vec<Option<AnyBox>> = Vec::with_capacity(self.queues.len());
        let mut readers: Vec<Vec<Option<AnyBox>>> = Vec::with_capacity(self.queues.len());
        let mut sides: Vec<Vec<(AnyBox, Arc<TapCell>)>> = Vec::with_capacity(self.queues.len());
        let mut stats = Vec::with_capacity(self.queues.len());
        let mut taps: HashMap<u64, Arc<TapCell>> = HashMap::new();
        for q in &self.queues {
            let (w, rs, s) = (q.make)(&q.cfg, q.lockstep_subs());
            let mut main = rs.into_iter();
            let mut rs = Vec::with_capacity(q.subs.len());
            let mut qs = Vec::new();
            for (k, tee) in q.tees.iter().enumerate() {
                match *tee {
                    TeePolicy::Lossy { capacity } => {
                        let (sw, sr) = (q.side)(capacity, q.cfg.wake_batch);
                        let cell = Arc::new(TapCell::default());
                        taps.insert(q.sub_edges[k], Arc::clone(&cell));
                        qs.push((sw, cell));
                        rs.push(Some(sr));
                    }
                    _ => rs.push(Some(
                        main.next().expect("one reader per lockstep subscriber"),
                    )),
                }
            }
            writers.push(Some(w));
            readers.push(rs);
            sides.push(qs);
            stats.push((q.id, s));
        }
        let completion = match &attach {
            None => Completion::new(heads.len(), stats),
            Some(a) => {
                if !a.completion.add_parts(heads.len()) {
                    return Err(BuildError::Spawn(SpawnError(
                        "the graph has finished".to_string(),
                    )));
                }
                for (id, s) in stats {
                    a.completion.add_queue(id, s);
                }
                Arc::clone(&a.completion)
            }
        };
        for (edge, cell) in &taps {
            completion.add_tap(*edge, Arc::clone(cell));
        }

        // Segment controls.
        let mut ctls: HashMap<usize, Arc<SegCtl>> = HashMap::new();
        let mut seg_writers: HashMap<usize, usize> = HashMap::new();
        let mut blocking_of: HashMap<usize, bool> = HashMap::new();
        for &h in &heads {
            let members: Vec<usize> = (0..n).filter(|&i| head_of[i] == h).collect();
            blocking_of.insert(h, members.iter().any(|&i| self.nodes[i].blocking));
            let writers = members
                .iter()
                .map(|&i| {
                    self.nodes[i]
                        .outs
                        .iter()
                        .filter(|o| matches!(o, Out::Queue(_)))
                        .count()
                })
                .sum::<usize>();
            let has_sink = members.iter().any(|&i| {
                !matches!(
                    self.nodes[i].tag,
                    KindTag::Inlet | KindTag::Entry | KindTag::Merge
                ) && self.nodes[i].outs.is_empty()
            });
            let names = members
                .iter()
                .map(|&i| (self.nodes[i].id, self.nodes[i].name.clone()))
                .collect();
            let inline = self.nodes[h].tag == KindTag::Inlet;
            ctls.insert(h, SegCtl::new(writers, has_sink, inline, names));
            seg_writers.insert(h, writers);
        }

        // Build bottom-up: children before parents. Each segment is also kept for runtime
        // edits (`GraphHandle`), with the topology below.
        let mut links: Vec<Vec<AnyBox>> = (0..n).map(|_| Vec::new()).collect();
        let mut has_writers = vec![false; n];
        let mut inlets: HashMap<u64, Box<dyn ErasedInlet>> = HashMap::new();
        let mut outlets: HashMap<u64, Box<dyn Any + Send>> = HashMap::new();
        let mut segs: HashMap<u64, SegInfo> = HashMap::new();
        let mut devices: HashMap<u64, Arc<DeviceCell>> = HashMap::new();
        let mut pipes: Vec<(Pipe, ExecRef)> = Vec::new();
        for &i in order.iter().rev() {
            let h = head_of[i];
            let ctl = Arc::clone(&ctls[&h]);
            let mut children = Vec::with_capacity(self.nodes[i].outs.len());
            let mut writes = false;
            for out in self.nodes[i].outs.clone() {
                match out {
                    Out::Fused(c) => {
                        writes |= has_writers[c];
                        children.push(links[c].pop().expect("one link per fused parent"));
                    }
                    Out::Queue(q) => {
                        writes = true;
                        let w = writers[q].take().expect("one writer per queue");
                        let qid = self.queues[q].id;
                        let mut leaf = (self.queues[q].leaf)(w, Arc::clone(&ctl), qid);
                        for (side, cell) in sides[q].drain(..) {
                            leaf = (self.queues[q].tee)(leaf, side, qid, cell, &ctl);
                        }
                        children.push(leaf);
                    }
                }
            }
            has_writers[i] = writes;
            let (id, name) = (self.nodes[i].id, self.nodes[i].name.clone());
            let parents = self.nodes[i].fused_in.len();
            let reactor = self.nodes[i].reactor;
            let kind = self.nodes[i].kind.take().expect("built once");
            let mut take_reader = |q: usize| {
                let pos = self.queues[q]
                    .subs
                    .iter()
                    .position(|s| *s == Sub::Node(i))
                    .expect("subscription");
                readers[q][pos].take().expect("one reader per subscription")
            };
            let mut inputs: Vec<AnyBox> = self.nodes[i]
                .queue_in
                .clone()
                .into_iter()
                .map(&mut take_reader)
                .collect();
            let reader = (!inputs.is_empty()).then(|| inputs.remove(0));
            let seg_info = |kind: SegKind, seg: Arc<dyn AnySeg>, ctl: &Arc<SegCtl>| SegInfo {
                kind,
                seg,
                ctl: Arc::clone(ctl),
                exec: exec_of.get(&h).map(|(_, name)| name.clone()),
                closing: false,
                pending: None,
            };
            let pipe = |head: Box<dyn Head>, name: String, reactor| {
                Pipe::new(
                    PipeId(id),
                    name,
                    head,
                    Arc::clone(&completion),
                    blocking_of[&h],
                    reactor,
                )
            };
            match kind {
                Kind::Sync(f) if h != i => {
                    links[i] = f.build(id, ctl, children, parents, writes);
                }
                Kind::Sync(f) => {
                    let r = reader.expect("a subscription head reads a queue");
                    let (head, seg) =
                        f.sub_head(id, Arc::clone(&ctl), children, writes, seg_writers[&h], r);
                    segs.insert(id, seg_info(SegKind::Pipe, seg, &ctl));
                    pipes.push((pipe(head, name, None), exec_of[&h].0.clone()));
                }
                Kind::Async(f) => {
                    let r = reader.expect("an async node reads a queue");
                    let (head, seg) = f.head(
                        id,
                        name.clone(),
                        Arc::clone(&ctl),
                        children,
                        seg_writers[&h],
                        r,
                    );
                    segs.insert(id, seg_info(SegKind::Tail, seg, &ctl));
                    pipes.push((pipe(head, name, reactor), exec_of[&h].0.clone()));
                }
                Kind::Merge(f) => {
                    let mut all = Vec::with_capacity(inputs.len() + 1);
                    all.extend(reader);
                    all.append(&mut inputs);
                    let (head, seg) = f.head(Arc::clone(&ctl), children, seg_writers[&h], all);
                    segs.insert(id, seg_info(SegKind::Pipe, seg, &ctl));
                    pipes.push((pipe(head, name, None), exec_of[&h].0.clone()));
                }
                Kind::Device(f) => {
                    let r = reader.expect("a device reads a queue");
                    let cell = Arc::new(DeviceCell::default());
                    completion.add_device(id, Arc::clone(&cell));
                    devices.insert(id, Arc::clone(&cell));
                    let (head, seg) = f.head(
                        id,
                        name.clone(),
                        Arc::clone(&ctl),
                        children,
                        seg_writers[&h],
                        r,
                        cell,
                    );
                    segs.insert(id, seg_info(SegKind::Tail, seg, &ctl));
                    pipes.push((pipe(head, name, None), exec_of[&h].0.clone()));
                }
                Kind::Inlet(f) => {
                    let (inlet, seg) = f.inlet(
                        Arc::clone(&ctl),
                        children,
                        seg_writers[&h],
                        Arc::clone(&completion),
                        name,
                    );
                    segs.insert(id, seg_info(SegKind::Inline, seg, &ctl));
                    inlets.insert(id, inlet);
                }
                Kind::Entry(f) => {
                    let r = attach
                        .as_mut()
                        .and_then(|a| a.reader.take())
                        .expect("a fragment's entry reads the subscription it was attached by");
                    let (head, seg) = f.head(Arc::clone(&ctl), children, seg_writers[&h], r);
                    segs.insert(id, seg_info(SegKind::Pipe, seg, &ctl));
                    pipes.push((pipe(head, name, None), exec_of[&h].0.clone()));
                }
            }
        }
        for o in &self.outlets {
            let pos = self.queues[o.queue]
                .subs
                .iter()
                .position(|s| matches!(s, Sub::Outlet(x) if self.outlets[*x].id == o.id))
                .expect("outlet subscription");
            let r = readers[o.queue][pos].take().expect("one reader per outlet");
            outlets.insert(o.id, (o.make)(r));
        }
        let mut topo = self.topology(&head_of, segs);
        topo.taps = taps;
        topo.devices = devices;

        let mut pipes = pipes.into_iter();
        for (pipe, exec) in pipes.by_ref() {
            if let Err(e) = exec.spawn(pipe) {
                // Stop what already runs with an abort, not a close: the graph never started,
                // so no processor may `finish` (dropping an inlet would close it). The pipes not
                // spawned yet abort their outputs when dropped.
                let reason = Reason::msg(format!("the graph failed to start: {e}"));
                for inlet in inlets.values_mut() {
                    inlet.abort_erased(reason.clone());
                }
                drop(pipes);
                drop(inlets);
                drop(outlets);
                return Err(BuildError::Spawn(e));
            }
        }
        Ok(Built {
            inlets,
            outlets,
            completion,
            topo,
        })
    }

    /// Gives every sync node subscribed to several queues a merge of them: the merge takes
    /// over the subscriptions (and their edge ids) and feeds the node through a fused edge.
    fn add_implicit_merges(&mut self) {
        for b in 0..self.nodes.len() {
            let node = &self.nodes[b];
            if node.tag != KindTag::Sync || node.queue_in.len() < 2 || !node.fused_in.is_empty() {
                continue;
            }
            let Some(make) = node.merge else {
                continue;
            };
            let (ty, place) = (node.ty_in, node.place.clone());
            let name = format!("merge<{}>", ty.map_or("?", |t| t.short()));
            self.push_node(name, KindTag::Merge, Kind::Merge(make()), None, ty, ty);
            let m = self.nodes.len() - 1;
            let queue_in = std::mem::take(&mut self.nodes[b].queue_in);
            for &q in &queue_in {
                for sub in self.queues[q].subs.iter_mut() {
                    if *sub == Sub::Node(b) {
                        *sub = Sub::Node(m);
                    }
                }
            }
            for e in self.edges.iter_mut() {
                if e.kind == EdgeKind::Sub && matches!(e.to, SpecEnd::Node(x) if x == b) {
                    e.to = SpecEnd::Node(m);
                }
            }
            let merge = &mut self.nodes[m];
            merge.queue_in = queue_in;
            merge.outs.push(Out::Fused(b));
            merge.place = place;
            self.nodes[b].fused_in.push(m);
            self.edges.push(EdgeSpec {
                id: next_id(),
                kind: EdgeKind::Fused,
                from: SpecEnd::Node(m),
                to: SpecEnd::Node(b),
                ty: ty.unwrap_or(Ty::of::<()>()),
            });
        }
    }

    /// `BuildError::PoolTooSmall`: every pool must cover what the first queues of the inlets
    /// that share it (and the taps and devices on them) can hold out of it at once.
    fn check_pools(&self, head_of: &[usize]) -> Result<(), BuildError> {
        // By pool, in the order of each pool's first inlet: (geometry, inlet names, need).
        let mut pools: Vec<(PoolGeom, Vec<String>, usize)> = Vec::new();
        for (i, node) in self.nodes.iter().enumerate() {
            let Some(pool) = node.pool else {
                continue;
            };
            let need = self.pool_need(i, pool.block_bytes, head_of);
            match pools.iter_mut().find(|(p, ..)| p.id == pool.id) {
                Some((_, inlets, total)) => {
                    inlets.push(node.name.clone());
                    *total += need;
                }
                None => pools.push((pool, vec![node.name.clone()], need)),
            }
        }
        for (pool, inlets, need) in pools {
            if pool.capacity < need {
                return Err(BuildError::PoolTooSmall {
                    inlet: join_names(&inlets),
                    capacity: pool.capacity,
                    need,
                });
            }
        }
        Ok(())
    }

    /// The blocks of a pool of `block_bytes` blocks the pooled inlet `inlet` (a node index)
    /// can hold at once: the one it fills, plus what the first queues its segment writes (and
    /// the taps and devices on them) hold (see `BuildError::PoolTooSmall`).
    fn pool_need(&self, inlet: usize, block_bytes: usize, head_of: &[usize]) -> usize {
        let mut need = 1usize;
        for (m, member) in self.nodes.iter().enumerate() {
            if head_of[m] != inlet {
                continue;
            }
            for out in &member.outs {
                let Out::Queue(q) = *out else {
                    continue;
                };
                let q = &self.queues[q];
                let in_place = q.lockstep_subs() >= 2 || !q.cfg.owned_delivery;
                need += if in_place {
                    queue::slot_capacity(&q.cfg)
                } else {
                    queue::effective_wake_batch(&q.cfg)
                };
                for (k, tee) in q.tees.iter().enumerate() {
                    match *tee {
                        TeePolicy::Lossy { capacity } => {
                            need += match capacity {
                                Hwm::Blocks(n) => n.max(1),
                                Hwm::Bytes(b) => b.max(1).div_ceil(block_bytes.max(1)),
                            };
                        }
                        _ => {
                            if let Sub::Node(d) = q.subs[k] {
                                need += self.nodes[d].hold;
                            }
                        }
                    }
                }
            }
        }
        need
    }

    /// The topology runtime edits work on: every node, edge and queue by global id.
    fn topology(&self, head_of: &[usize], segs: HashMap<u64, SegInfo>) -> Topo {
        let mut nodes = BTreeMap::new();
        for (i, node) in self.nodes.iter().enumerate() {
            let kind = match node.tag {
                KindTag::Sync => NodeKind::Sync,
                KindTag::Async => NodeKind::Async,
                KindTag::Inlet => NodeKind::Inlet,
                KindTag::Entry => NodeKind::Entry,
                KindTag::Merge => NodeKind::Merge,
                KindTag::Device => NodeKind::Device,
            };
            nodes.insert(
                node.id,
                NodeInfo {
                    name: node.name.clone(),
                    kind,
                    seg: self.nodes[head_of[i]].id,
                    ty_in: node.ty_in,
                    ty_out: node.ty_out,
                },
            );
        }
        for o in &self.outlets {
            let ty = self.queues[o.queue].ty;
            nodes.insert(
                o.id,
                NodeInfo {
                    name: format!("outlet<{}>#{}", ty.short(), o.id),
                    kind: NodeKind::Outlet,
                    seg: 0,
                    ty_in: Some(ty),
                    ty_out: None,
                },
            );
        }
        let end = |e: SpecEnd| match e {
            SpecEnd::Node(i) => Endpoint::Node(self.nodes[i].id),
            SpecEnd::Queue(q) => Endpoint::Queue(self.queues[q].id),
            SpecEnd::Outlet(o) => Endpoint::Node(self.outlets[o].id),
        };
        let edges = self
            .edges
            .iter()
            .map(|e| {
                (
                    e.id,
                    EdgeInfo {
                        kind: e.kind,
                        from: end(e.from),
                        to: end(e.to),
                        ty: e.ty,
                    },
                )
            })
            .collect();
        let queues = self
            .queues
            .iter()
            .map(|q| {
                (
                    q.id,
                    QueueInfo {
                        producer: self.nodes[q.from].id,
                        seg: self.nodes[head_of[q.from]].id,
                        cfg: q.cfg,
                        ty: q.ty,
                        tap: q.tap,
                    },
                )
            })
            .collect();
        Topo {
            nodes,
            edges,
            queues,
            segs,
            taps: HashMap::new(),
            devices: HashMap::new(),
            finished: Default::default(),
        }
    }

    /// Kahn's algorithm over fused and queue edges; reports the nodes left on a cycle.
    fn topological_order(&self) -> Result<Vec<usize>, BuildError> {
        let n = self.nodes.len();
        let mut indegree = vec![0usize; n];
        let succ = |i: usize| -> Vec<usize> {
            let mut s = Vec::new();
            for out in &self.nodes[i].outs {
                match *out {
                    Out::Fused(c) => s.push(c),
                    Out::Queue(q) => {
                        s.extend(self.queues[q].subs.iter().filter_map(|sub| match sub {
                            Sub::Node(b) => Some(*b),
                            Sub::Outlet(_) => None,
                        }))
                    }
                }
            }
            s
        };
        for i in 0..n {
            for c in succ(i) {
                indegree[c] += 1;
            }
        }
        let mut ready: VecDeque<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
        let mut order = Vec::with_capacity(n);
        while let Some(i) = ready.pop_front() {
            order.push(i);
            for c in succ(i) {
                indegree[c] -= 1;
                if indegree[c] == 0 {
                    ready.push_back(c);
                }
            }
        }
        if order.len() < n {
            let on_cycle = (0..n)
                .filter(|&i| indegree[i] > 0)
                .map(|i| self.nodes[i].name.clone())
                .collect();
            return Err(BuildError::Cycle(on_cycle));
        }
        Ok(order)
    }

    fn validate(&self) -> Result<(), BuildError> {
        for node in &self.nodes {
            let inputs = node.fused_in.len() + node.queue_in.len();
            match node.tag {
                KindTag::Inlet | KindTag::Entry => {
                    if node.outs.is_empty() {
                        return Err(BuildError::Unconnected(format!(
                            "{} feeds nothing",
                            node.name
                        )));
                    }
                }
                KindTag::Merge => {
                    if node.queue_in.is_empty() {
                        return Err(BuildError::Unconnected(format!(
                            "{} merges no queue",
                            node.name
                        )));
                    }
                    if node.outs.is_empty() {
                        return Err(BuildError::Unconnected(format!(
                            "{} feeds nothing",
                            node.name
                        )));
                    }
                    let distinct: HashSet<usize> = node.queue_in.iter().copied().collect();
                    if distinct.len() < node.queue_in.len() {
                        return Err(BuildError::FanInAcrossPipes(format!(
                            "{} reads the same queue twice",
                            node.name
                        )));
                    }
                }
                KindTag::Sync | KindTag::Async | KindTag::Device => {
                    if inputs == 0 {
                        return Err(BuildError::Unconnected(format!(
                            "{} has no input",
                            node.name
                        )));
                    }
                    if node.queue_in.len() > 1 {
                        let hint = match node.tag {
                            KindTag::Sync => "",
                            _ => {
                                " (merge them with Graph::merge, put a queue after the merge and \
                                 subscribe to that)"
                            }
                        };
                        return Err(BuildError::FanInAcrossPipes(format!(
                            "{} subscribes to {} queues{hint}",
                            node.name,
                            node.queue_in.len()
                        )));
                    }
                    if !node.queue_in.is_empty() && !node.fused_in.is_empty() {
                        return Err(BuildError::FanInAcrossPipes(format!(
                            "{} has both a queue and a fused input",
                            node.name
                        )));
                    }
                }
            }
        }
        for q in &self.queues {
            if q.subs.is_empty() {
                return Err(BuildError::Unconnected(format!(
                    "the queue after {} has no subscribers",
                    self.nodes[q.from].name
                )));
            }
            if q.lockstep_subs() == 0 {
                return Err(BuildError::Unconnected(format!(
                    "the queue after {} has only lossy subscribers (a queue needs a lockstep \
                     subscriber to set its pace)",
                    self.nodes[q.from].name
                )));
            }
        }
        Ok(())
    }
}

impl fmt::Debug for Graph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Graph")
            .field(
                "nodes",
                &self.nodes.iter().map(|n| &n.name).collect::<Vec<_>>(),
            )
            .field("queues", &self.queues.len())
            .field("outlets", &self.outlets.len())
            .finish()
    }
}

// ===================================================================================== fragment

/// A graph to attach to a running one ([`GraphHandle::attach`](super::GraphHandle::attach)):
/// fed by a new subscription of one of its queues instead of by an inlet.
///
/// Build it like a [`Graph`] (it dereferences to one), starting from its
/// [`entry`](Self::entry): connect sync processors to the entry, put queues after them, and so
/// on. A fragment has no inlets or outlets; its processors' final states arrive in the running
/// graph's [`Report`](super::Report), and its handles can be edited later through the running
/// graph's handle (ids are unique across all graphs).
pub struct Fragment<T: Item> {
    graph: Graph,
    entry: EntryRef<T>,
}

impl<T: Item> Fragment<T> {
    /// An empty fragment receiving `T` blocks.
    pub fn new() -> Self {
        let mut graph = Graph::new();
        let name = format!("entry<{}>", short_type_name::<T>());
        let id = graph.push_node(
            name,
            KindTag::Entry,
            Kind::Entry(Box::new(EntryF::<T>(PhantomData))),
            None,
            None,
            Some(Ty::of::<T>()),
        );
        Self {
            graph,
            entry: EntryRef::new(id),
        }
    }

    /// Where the attached queue's blocks enter: connect the fragment's first processors to it.
    /// The processors connected to it run in the fragment's first pipe.
    pub fn entry(&self) -> EntryRef<T> {
        self.entry
    }

    pub(crate) fn into_graph(self) -> Graph {
        self.graph
    }
}

impl<T: Item> Default for Fragment<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Item> Deref for Fragment<T> {
    type Target = Graph;
    fn deref(&self) -> &Graph {
        &self.graph
    }
}

impl<T: Item> DerefMut for Fragment<T> {
    fn deref_mut(&mut self) -> &mut Graph {
        &mut self.graph
    }
}

impl<T: Item> fmt::Debug for Fragment<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fragment")
            .field("entry", &self.entry)
            .field("graph", &self.graph)
            .finish()
    }
}
