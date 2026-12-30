//! [`Pipeline`]: builds the graph, runs it, and edits it while it runs.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::Ordering::*;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};

use crate::block::Block;
use crate::queue::{queue, End, Queue, QueueStats};
use crate::stage::{Output, Source, Stage};
use crate::tree::{
    Body, Counters, Edge, Failure, Hooks, InletBody, InletObject, Link, NodeId, SourceBody,
    SourceObject, StageBody, StageObject, Tree, TreeNode,
};
use crate::unit::{lock, Core, Paused, StageCode, State, Unit};

/// Handle to a stage in a [`Pipeline`].
pub struct Node<S> {
    id: NodeId,
    object: PhantomData<fn() -> S>,
}

/// Handle to a source in a [`Pipeline`].
pub struct SourceNode<S> {
    id: NodeId,
    object: PhantomData<fn() -> S>,
}

macro_rules! handle {
    ($name:ident) => {
        impl<S> $name<S> {
            /// Identifies the node, for example in a [`Snapshot`].
            pub fn id(&self) -> NodeId {
                self.id
            }
        }
        impl<S> Clone for $name<S> {
            fn clone(&self) -> Self {
                *self
            }
        }
        impl<S> Copy for $name<S> {}
        impl<S> fmt::Debug for $name<S> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_tuple(stringify!($name)).field(&self.id).finish()
            }
        }
    };
}
handle!(Node);
handle!(SourceNode);

mod sealed {
    use super::*;

    pub trait Handle {
        fn id(&self) -> NodeId;
    }
    impl<S> Handle for Node<S> {
        fn id(&self) -> NodeId {
            self.id
        }
    }
    impl<S> Handle for SourceNode<S> {
        fn id(&self) -> NodeId {
            self.id
        }
    }
    impl<T: Send + Sync + 'static> Handle for Inlet<T> {
        fn id(&self) -> NodeId {
            self.unit.root
        }
    }

    /// A node that can be removed.
    pub trait Remove: Handle {
        type Object;
        fn remove(&self, pipeline: &Pipeline) -> Result<Self::Object, EditError>;
    }
    impl<S: Stage> Remove for Node<S> {
        type Object = S;
        fn remove(&self, pipeline: &Pipeline) -> Result<S, EditError> {
            pipeline.remove_stage(self.id)
        }
    }
    impl<S: Source> Remove for SourceNode<S> {
        type Object = S;
        fn remove(&self, pipeline: &Pipeline) -> Result<S, EditError> {
            let object = pipeline.remove_first(self.id, |body: SourceBody<S>| body.node)?;
            Ok(object.0)
        }
    }
    impl<T: Send + Sync + 'static> Remove for Inlet<T> {
        type Object = ();
        fn remove(&self, pipeline: &Pipeline) -> Result<(), EditError> {
            pipeline.remove_first(self.unit.root, |body: InletBody<T>| body.node)?;
            Ok(())
        }
    }

    /// A node with an object of the user's in it.
    pub trait Access: Handle {
        type Object: 'static;
        fn get(node: &mut dyn Any) -> Option<&mut Self::Object>;
    }
    impl<S: Stage> Access for Node<S> {
        type Object = S;
        fn get(node: &mut dyn Any) -> Option<&mut S> {
            Some(&mut node.downcast_mut::<TreeNode<StageObject<S>>>()?.object.0)
        }
    }
    impl<S: Source> Access for SourceNode<S> {
        type Object = S;
        fn get(node: &mut dyn Any) -> Option<&mut S> {
            Some(&mut node.downcast_mut::<TreeNode<SourceObject<S>>>()?.object.0)
        }
    }
}
use sealed::{Access, Handle, Remove};

/// Anything blocks can come from: a [`SourceNode`], a [`Node`], or an [`Inlet`].
pub trait Upstream: Handle {
    /// The data in the blocks it produces.
    type Out: Send + Sync + 'static;
}
impl<S: Stage> Upstream for Node<S> {
    type Out = S::Out;
}
impl<S: Source> Upstream for SourceNode<S> {
    type Out = S::Out;
}
impl<T: Send + Sync + 'static> Upstream for Inlet<T> {
    type Out = T;
}

/// Why an edit was refused. The graph is unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EditError {
    /// The node was removed, or belongs to another pipeline.
    UnknownNode,
    /// The two nodes are already connected (or would be connected twice after the edit).
    AlreadyConnected(String, String),
    /// There is no such connection.
    NotConnected(String, String),
    /// The connection would close a loop.
    Cycle(String, String),
    /// The stage runs inline, so it can have only one upstream.
    InlineFanIn(String),
    /// The stage to insert already has connections of its own.
    NotFresh(String),
    /// Removing the stage would connect neighbours of different types. Use
    /// [`Pipeline::replace`], or disconnect it first.
    TypeMismatch(String),
    /// The node's stream has already ended.
    Ended(String),
    /// Stage code cannot edit or wait for the pipeline it runs in. Do it from another thread.
    CalledFromStage,
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownNode => write!(f, "the node is not part of this pipeline"),
            Self::AlreadyConnected(a, b) => write!(f, "'{a}' and '{b}' are already connected"),
            Self::NotConnected(a, b) => write!(f, "'{a}' and '{b}' are not connected"),
            Self::Cycle(a, b) => write!(f, "connecting '{a}' to '{b}' would close a loop"),
            Self::InlineFanIn(a) => write!(f, "'{a}' runs inline and can have only one upstream"),
            Self::NotFresh(a) => write!(f, "'{a}' already has connections"),
            Self::TypeMismatch(a) => write!(
                f,
                "removing '{a}' would connect neighbours of different types"
            ),
            Self::Ended(a) => write!(f, "the stream of '{a}' has already ended"),
            Self::CalledFromStage => write!(f, "stage code cannot edit or wait for its pipeline"),
        }
    }
}

impl std::error::Error for EditError {}

/// A source or stage failed: it returned an error or panicked.
#[derive(Clone)]
pub struct PipelineError(Arc<Failure>);

impl PipelineError {
    /// The name of the stage that failed.
    pub fn stage(&self) -> &str {
        &self.0.stage
    }

    /// What it returned.
    pub fn error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        &*self.0.error
    }
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stage '{}' failed: {}", self.stage(), self.0.error)
    }
}

impl fmt::Debug for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PipelineError({self})")
    }
}

impl std::error::Error for PipelineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error())
    }
}

/// A graph of sources and stages, and the threads that run it.
///
/// The same methods build the graph and change it while it runs. An edit takes effect between two
/// blocks: it pauses the thread it concerns (its upstreams just see a queue filling up), changes
/// the connections, and lets it continue. No block is lost, duplicated or reordered.
///
/// All methods take `&self`, so a pipeline can be shared with a control thread or a GUI. Edits
/// wait for the stage they concern to finish its current block, and one another.
///
/// Stage code cannot edit the pipeline it runs in, because it would wait for itself, but it may
/// call [`stop`](Self::stop) and [`snapshot`](Self::snapshot). It may use another pipeline, as long
/// as that one's stages do not edit the first in return.
///
/// A pipeline runs once. Dropping it stops it and waits for its threads, except in its own stage
/// code, where it is only stopped.
pub struct Pipeline {
    core: Arc<Core>,
    graph: Mutex<Graph>,
    /// The nodes after the last edit. Unlike `graph`, this is never locked for long, so
    /// [`snapshot`](Self::snapshot) works at any time and anywhere.
    view: Mutex<Nodes>,
}

type Nodes = BTreeMap<NodeId, Entry>;

struct Graph {
    core: Arc<Core>,
    nodes: Nodes,
    started: bool,
    threads: Vec<JoinHandle<()>>,
}

#[derive(Clone)]
struct Entry {
    name: Arc<str>,
    kind: Kind,
    /// The unit whose tree holds this node.
    unit: Arc<Unit>,
    counters: Arc<Counters>,
    edges: Vec<EdgeEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Source,
    Inlet,
    /// Runs on its own thread.
    Stage,
    /// Runs on its upstream's thread.
    Inline,
}

#[derive(Clone)]
struct EdgeEntry {
    to: NodeId,
    /// `None` if the downstream stage runs inline.
    queue: Option<Arc<QueueStats>>,
}

impl EdgeEntry {
    /// The options of the queue, or the default for a connection that has none.
    fn options(&self) -> Queue {
        self.queue
            .as_ref()
            .map_or_else(Queue::default, |stats| stats.options)
    }
}

/// The locked graph during an edit. Afterwards, this updates the view and wakes `wait`, because an
/// edit can leave a stage without anything to wait for.
struct Edit<'a> {
    graph: MutexGuard<'a, Graph>,
    view: &'a Mutex<Nodes>,
}

impl std::ops::Deref for Edit<'_> {
    type Target = Graph;
    fn deref(&self) -> &Graph {
        &self.graph
    }
}

impl std::ops::DerefMut for Edit<'_> {
    fn deref_mut(&mut self) -> &mut Graph {
        &mut self.graph
    }
}

impl Drop for Edit<'_> {
    fn drop(&mut self) {
        let nodes = self.graph.nodes.clone();
        drop(std::mem::replace(&mut *lock(self.view), nodes));
        self.graph.core.event();
    }
}

/// An edge that was taken out of `from`, and what is needed to put another in its place.
struct Gap {
    from: NodeId,
    index: usize,
    queue: Queue,
}

/// A stage taken out of the graph.
struct Extracted<S: Stage> {
    stage: S,
    edges: Vec<Edge<S::Out>>,
    entries: Vec<EdgeEntry>,
    gaps: Vec<Gap>,
}

impl Default for Pipeline {
    fn default() -> Self {
        Self::new()
    }
}

impl Pipeline {
    /// Creates an empty pipeline.
    pub fn new() -> Self {
        let core = Arc::<Core>::default();
        let graph = Graph {
            core: Arc::clone(&core),
            nodes: Nodes::new(),
            started: false,
            threads: Vec::new(),
        };
        Self {
            core,
            graph: Mutex::new(graph),
            view: Mutex::default(),
        }
    }

    /// Adds a source. It gets its own thread, which starts with the pipeline, or as soon as the
    /// source is connected if the pipeline already runs.
    ///
    /// # Panics
    /// This, and the other methods that add a node, panic in stage code of the same pipeline.
    pub fn source<S: Source>(&self, name: &str, source: S) -> SourceNode<S> {
        let id = NodeId::next();
        let (name, counters) = (Arc::<str>::from(name), Arc::<Counters>::default());
        let body = SourceBody {
            node: TreeNode::new(id, name.clone(), SourceObject(source), counters.clone()),
            stop: Arc::clone(&self.core.stop),
        };
        let unit = Unit::new(id, name.clone(), Box::new(body));
        self.add(id, name, Kind::Source, unit, counters);
        SourceNode {
            id,
            object: PhantomData,
        }
    }

    /// Adds a stage that runs on its own thread. It may have several upstreams.
    pub fn stage<S: Stage>(&self, name: &str, stage: S) -> Node<S> {
        self.add_stage(name, stage, Kind::Stage)
    }

    /// Adds a stage that runs on the thread of its upstream, as a direct call without a queue.
    /// That is cheaper than a thread for light work. It can have only one upstream. If it relies on
    /// [`Stage::idle`], do not connect it directly to an [`Inlet`].
    pub fn inline_stage<S: Stage>(&self, name: &str, stage: S) -> Node<S> {
        self.add_stage(name, stage, Kind::Inline)
    }

    fn add_stage<S: Stage>(&self, name: &str, stage: S, kind: Kind) -> Node<S> {
        let id = NodeId::next();
        let (name, counters) = (Arc::<str>::from(name), Arc::<Counters>::default());
        let node = TreeNode::new(id, name.clone(), StageObject(stage), counters.clone());
        let unit = Unit::new(id, name.clone(), Box::new(StageBody::new(node)));
        self.add(id, name, kind, unit, counters);
        Node {
            id,
            object: PhantomData,
        }
    }

    /// Adds an entry point for blocks pushed by application threads. Connect it like a source. Its
    /// stream ends, and [`wait`](Self::wait) can return, when the [`Inlet`] is dropped.
    pub fn inlet<T: Send + Sync + 'static>(&self, name: &str) -> Inlet<T> {
        let id = NodeId::next();
        let (name, counters) = (Arc::<str>::from(name), Arc::<Counters>::default());
        let object = InletObject(PhantomData::<fn() -> T>);
        let node = TreeNode::new(id, name.clone(), object, counters.clone());
        let unit = Unit::new(id, name.clone(), Box::new(InletBody { node }));
        unit.set_state(State::Running);
        self.add(id, name, Kind::Inlet, unit.clone(), counters);
        Inlet {
            unit,
            core: Arc::clone(&self.core),
            data: PhantomData,
        }
    }

    fn add(
        &self,
        id: NodeId,
        name: Arc<str>,
        kind: Kind,
        unit: Arc<Unit>,
        counters: Arc<Counters>,
    ) {
        let mut graph = self.edit().expect("stage code cannot edit its pipeline");
        if graph.started && kind == Kind::Stage {
            graph.spawn(&unit);
        }
        let entry = Entry {
            name,
            kind,
            unit,
            counters,
            edges: Vec::new(),
        };
        graph.nodes.insert(id, entry);
    }

    fn lock_graph(&self) -> Result<MutexGuard<'_, Graph>, EditError> {
        if self.core.in_stage_code() {
            return Err(EditError::CalledFromStage);
        }
        Ok(lock(&self.graph))
    }

    fn edit(&self) -> Result<Edit<'_>, EditError> {
        Ok(Edit {
            graph: self.lock_graph()?,
            view: &self.view,
        })
    }

    /// Sends the blocks of `from` to `to`, in addition to wherever they go already.
    ///
    /// The types are checked at compile time:
    ///
    /// ```compile_fail
    /// # use datastream_rs::*;
    /// let p = Pipeline::new();
    /// let numbers = p.stage("numbers", map(|x: Block<u32>| *x));
    /// let text = p.stage("text", map(|s: Block<String>| s));
    /// p.connect(&numbers, &text); // u32 is not String
    /// ```
    pub fn connect<A, B>(&self, from: &A, to: &Node<B>) -> Result<(), EditError>
    where
        A: Upstream,
        B: Stage<In = A::Out>,
    {
        self.connect_with(from, to, Queue::default())
    }

    /// [`connect`](Self::connect) with a queue other than the default. The queue is ignored if
    /// `to` runs inline.
    pub fn connect_with<A, B>(&self, from: &A, to: &Node<B>, queue: Queue) -> Result<(), EditError>
    where
        A: Upstream,
        B: Stage<In = A::Out>,
    {
        let mut graph = self.edit()?;
        let (from, to) = (from.id(), to.id);
        graph.entry(from)?;
        graph.entry(to)?;
        if graph.connected(from, to) {
            return Err(EditError::AlreadyConnected(
                graph.name(from),
                graph.name(to),
            ));
        }
        if graph.reaches(to, from) {
            return Err(EditError::Cycle(graph.name(from), graph.name(to)));
        }
        if graph.nodes[&to].kind == Kind::Inline && !graph.upstreams(to).is_empty() {
            return Err(EditError::InlineFanIn(graph.name(to)));
        }
        let mut upstream = graph.pause(from)?;
        let mut target = graph.pause(to)?;
        let index = graph.nodes[&from].edges.len();
        graph.attach::<A::Out>(&mut upstream, from, index, to, &mut target, queue);
        drop((upstream, target));
        // A source added while the pipeline runs starts now, when its blocks have somewhere to go.
        let unit = Arc::clone(&graph.nodes[&from].unit);
        if graph.started
            && unit.state() == State::New
            && graph.nodes[&unit.root].kind == Kind::Source
        {
            graph.spawn(&unit);
        }
        Ok(())
    }

    /// Removes a connection. Blocks already on their way still arrive.
    ///
    /// Without any upstream, `to` idles until it is connected again or the pipeline ends. But once
    /// the stream of one of its upstreams has ended, it ends together with the last connection it
    /// has left, so connect a new upstream before you disconnect the last old one.
    ///
    /// A source without connections keeps running, and its blocks are discarded. To end it, use
    /// [`remove`](Self::remove).
    pub fn disconnect<A, B>(&self, from: &A, to: &Node<B>) -> Result<(), EditError>
    where
        A: Upstream,
        B: Stage<In = A::Out>,
    {
        let mut graph = self.edit()?;
        let (from, to) = (from.id(), to.id);
        graph.check_connected(from, to)?;
        let mut upstream = graph.pause_ended(from);
        let (_, edge, _) = graph.take_edge::<A::Out>(&mut upstream, from, to);
        graph.release(edge);
        Ok(())
    }

    /// Puts `stage`, which must not have any connections yet, between two connected nodes. Both new
    /// connections have the kind of [`Queue`] the old one had.
    pub fn insert<A, S, B>(&self, from: &A, stage: &Node<S>, to: &Node<B>) -> Result<(), EditError>
    where
        A: Upstream,
        S: Stage<In = A::Out, Out = A::Out>,
        B: Stage<In = A::Out>,
    {
        let mut graph = self.edit()?;
        let (from, new, to) = (from.id(), stage.id, to.id);
        graph.check_connected(from, to)?;
        graph.check_fresh(new)?;
        let mut upstream = graph.pause(from)?;
        let mut target = graph.pause(new)?;
        let (index, edge, entry) = graph.take_edge::<A::Out>(&mut upstream, from, to);
        let queue = entry.options();
        graph.append(&mut target, new, vec![edge], vec![entry]);
        graph.attach::<A::Out>(&mut upstream, from, index, new, &mut target, queue);
        Ok(())
    }

    /// Takes a node out and returns the stage or source in it.
    ///
    /// The upstreams of a stage are connected to its downstreams instead, so if it sits between
    /// others, its input and output types must be the same. Such a connection is lossy if one of
    /// the two it replaces was. Blocks already queued for the stage are processed first, on the
    /// calling thread, then [`Stage::finish`] pushes whatever it still holds. Before the pipeline is
    /// started, all of that has to fit into the queues behind the stage.
    ///
    /// Removing a source or an [`Inlet`] is not the end of the stream for the stages behind it. They
    /// idle until they are connected again or the pipeline ends.
    pub fn remove<N: Remove>(&self, node: &N) -> Result<N::Object, EditError> {
        node.remove(self)
    }

    fn remove_stage<S: Stage>(&self, id: NodeId) -> Result<S, EditError> {
        let mut graph = self.edit()?;
        graph.entry(id)?;
        let (upstreams, edges) = (graph.upstreams(id), graph.nodes[&id].edges.clone());
        if !upstreams.is_empty() && !edges.is_empty() {
            if TypeId::of::<S::In>() != TypeId::of::<S::Out>() {
                return Err(EditError::TypeMismatch(graph.name(id)));
            }
            for edge in &edges {
                if upstreams.len() > 1 && edge.queue.is_none() {
                    return Err(EditError::InlineFanIn(graph.name(edge.to)));
                }
                for &from in &upstreams {
                    if graph.connected(from, edge.to) {
                        let (from, to) = (graph.name(from), graph.name(edge.to));
                        return Err(EditError::AlreadyConnected(from, to));
                    }
                }
            }
        }
        let mut paused = graph.pause_all(&upstreams);
        let own = graph.pause_behind(&upstreams, id);
        let Extracted {
            stage,
            edges,
            entries,
            gaps,
        } = graph.extract::<S>(&mut paused, own, id);
        if gaps.is_empty() {
            edges.into_iter().for_each(|edge| graph.release(edge));
            return Ok(stage);
        }
        // The types are equal unless there are no edges, and then any type will do.
        let edges = (Box::new(edges) as Box<dyn Any>)
            .downcast::<Vec<Edge<S::In>>>()
            .map_or_else(|_| Vec::new(), |edges| *edges);
        let lossy = gaps.iter().any(|gap| gap.queue.lossy);
        for (offset, (edge, entry)) in edges.into_iter().zip(entries).enumerate() {
            let queue = entry.options();
            if gaps.len() == 1 && (entry.queue.is_none() || queue.lossy || !lossy) {
                let upstream = paused.unit(&graph, gaps[0].from);
                let index = gaps[0].index + offset;
                graph.splice(upstream, gaps[0].from, index, vec![edge], vec![entry]);
                continue;
            }
            // Several upstreams cannot share a queue, and a queue cannot become lossy, so there are
            // new ones. The old one ends while the downstream is paused, so the downstream will
            // empty it before it looks at the others.
            let mut target = graph.pause_ended(entry.to);
            for gap in &gaps {
                let upstream = paused.unit(&graph, gap.from);
                let lossy = queue.lossy || gap.queue.lossy;
                let queue = Queue { lossy, ..queue };
                let index = gap.index + offset;
                graph.attach::<S::In>(upstream, gap.from, index, entry.to, &mut target, queue);
            }
            graph.release(edge);
        }
        Ok(stage)
    }

    /// Removes a node that cannot have an upstream: a source or an inlet.
    fn remove_first<B: Body, H: Hooks>(
        &self,
        id: NodeId,
        node: fn(B) -> TreeNode<H>,
    ) -> Result<H, EditError> {
        let mut graph = self.edit()?;
        let name = Arc::clone(&graph.entry(id)?.name);
        let mut body = graph.pause_ended(id).retire();
        if let Err(failure) = self.core.run_here(&name, || body.tree().finish_own()) {
            self.core.give_up(&name, &mut *body, failure);
        }
        graph.nodes.remove(&id);
        let body = (body as Box<dyn Any>).downcast::<B>();
        let node = node(*body.expect("the handle has the node's type"));
        let edges = node.out.edges;
        edges.into_iter().for_each(|edge| graph.release(edge));
        Ok(node.object)
    }

    /// Puts `new`, which must not have any connections yet, in the place of `old`, and returns
    /// `old`'s stage. `old` first processes everything queued for it, as in
    /// [`remove`](Self::remove). Like `insert`, this needs a stream that has not ended yet.
    pub fn replace<A, B>(&self, old: &Node<A>, new: &Node<B>) -> Result<A, EditError>
    where
        A: Stage,
        B: Stage<In = A::In, Out = A::Out>,
    {
        let mut graph = self.edit()?;
        let (old, new) = (old.id, new.id);
        graph.entry(old)?;
        graph.check_fresh(new)?;
        let upstreams = graph.upstreams(old);
        if old == new {
            return Err(EditError::NotFresh(graph.name(new)));
        }
        if upstreams.len() > 1 && graph.nodes[&new].kind == Kind::Inline {
            return Err(EditError::InlineFanIn(graph.name(new)));
        }
        let mut target = graph.pause(new)?;
        let mut paused = graph.pause_all(&upstreams);
        let own = graph.pause_behind(&upstreams, old);
        if graph.nodes[&old].unit.state() == State::Ended {
            return Err(EditError::Ended(graph.name(old)));
        }
        let extracted = graph.extract::<A>(&mut paused, own, old);
        graph.append(&mut target, new, extracted.edges, extracted.entries);
        for gap in extracted.gaps {
            let upstream = paused.unit(&graph, gap.from);
            graph.attach::<A::In>(upstream, gap.from, gap.index, new, &mut target, gap.queue);
        }
        Ok(extracted.stage)
    }

    /// Runs `f` on a source or stage between two blocks, for example to change a parameter or to
    /// read a result. Also works before the start and after the end.
    pub fn with<N: Access, R>(
        &self,
        node: &N,
        f: impl FnOnce(&mut N::Object) -> R,
    ) -> Result<R, EditError> {
        let graph = self.lock_graph()?;
        let mut paused = graph.entry(node.id())?.unit.pause();
        let object = paused
            .body()
            .tree()
            .find(node.id())
            .and_then(N::get)
            .expect("the graph and the trees agree");
        let _marker = StageCode::enter(&self.core);
        Ok(f(object))
    }

    /// Starts every thread. Does nothing if that has happened before: a pipeline runs once, so
    /// build a new one to run again.
    ///
    /// If a thread cannot be started, that is a failure of its stage, which [`wait`](Self::wait)
    /// reports.
    ///
    /// # Panics
    /// In stage code of this pipeline.
    pub fn start(&self) {
        let graph = self.lock_graph();
        let mut graph = graph.expect("stage code cannot start its pipeline");
        if std::mem::replace(&mut graph.started, true) {
            return;
        }
        let units: Vec<_> = graph
            .nodes
            .values()
            .filter(|entry| matches!(entry.kind, Kind::Source | Kind::Stage))
            .map(|entry| Arc::clone(&entry.unit))
            .collect();
        for unit in units {
            graph.spawn(&unit);
        }
    }

    /// Asks every source to stop. Returns at once; blocks already in the pipeline are still
    /// processed. Use [`wait`](Self::wait) to wait for the end. May be called from stage code.
    pub fn stop(&self) {
        self.core.stop();
    }

    /// Waits until the stream has ended everywhere: every source has finished, every [`Inlet`]
    /// was dropped, and everything in flight was processed. Returns the first failure, if any.
    /// Returns at once if the pipeline has not been started.
    ///
    /// # Panics
    /// In stage code of this pipeline, which would wait for itself.
    pub fn wait(&self) -> Result<(), PipelineError> {
        assert!(
            !self.core.in_stage_code(),
            "stage code cannot wait for its pipeline"
        );
        let threads = loop {
            let seen = self.core.event_count();
            if let Some(threads) = self.settle() {
                break threads;
            }
            self.core.wait_for_event_after(seen);
        };
        for thread in threads {
            thread.join().expect("stage panics are caught");
        }
        self.core
            .failure()
            .map_or(Ok(()), |f| Err(PipelineError(f)))
    }

    /// Ends whatever will not end by itself. Once nothing is running, returns the threads to
    /// join. That has to happen under the same lock: a stage added in between would never end.
    fn settle(&self) -> Option<Vec<JoinHandle<()>>> {
        let mut graph = lock(&self.graph);
        if !graph.started {
            return Some(Vec::new());
        }
        let running = |kinds: &[Kind]| -> Vec<(NodeId, Arc<Unit>)> {
            graph
                .nodes
                .iter()
                .filter(|(_, entry)| kinds.contains(&entry.kind))
                .filter(|(_, entry)| entry.unit.state() == State::Running)
                .map(|(id, entry)| (*id, Arc::clone(&entry.unit)))
                .collect()
        };
        if self.core.stop.load(Acquire) {
            for (_, unit) in running(&[Kind::Inlet]) {
                finish_without_thread(&unit, &self.core);
            }
        }
        if running(&[Kind::Source, Kind::Inlet]).is_empty() {
            // Edits can leave a stage without an upstream. Nothing will feed it any more.
            for (&id, entry) in &graph.nodes {
                match (entry.kind, entry.unit.state()) {
                    _ if !graph.upstreams(id).is_empty() => {}
                    (Kind::Stage, State::Running) => entry.unit.pause().body().end(),
                    (Kind::Inline, State::New) => finish_without_thread(&entry.unit, &self.core),
                    _ => {}
                }
            }
        }
        if !running(&[Kind::Source, Kind::Inlet, Kind::Stage]).is_empty() {
            return None;
        }
        Some(std::mem::take(&mut graph.threads))
    }

    /// The graph after the last edit, with the counters as they are now, for monitoring. Does not
    /// pause anything or wait for anything, and stage code may call it, too.
    pub fn snapshot(&self) -> Snapshot {
        let nodes = lock(&self.view);
        let info = |(id, entry): (&NodeId, &Entry)| NodeInfo {
            id: *id,
            name: entry.name.to_string(),
            thread: entry.unit.name.to_string(),
            blocks_in: entry.counters.received.load(Relaxed),
            blocks_out: entry.counters.pushed.load(Relaxed),
            edges: entry
                .edges
                .iter()
                .map(|edge| EdgeInfo {
                    to: edge.to,
                    name: nodes[&edge.to].name.to_string(),
                    queue: edge.queue.as_deref().map(QueueInfo::new),
                })
                .collect(),
        };
        Snapshot {
            nodes: nodes.iter().map(info).collect(),
        }
    }
}

impl Drop for Pipeline {
    fn drop(&mut self) {
        self.stop();
        if !self.core.in_stage_code() {
            let _ = self.wait();
        }
    }
}

/// Paused units, for edits that need several at once.
struct PausedSet(Vec<Paused>);

impl PausedSet {
    /// The paused unit that holds this node.
    fn unit(&mut self, graph: &Graph, id: NodeId) -> &mut Paused {
        let root = graph.nodes[&id].unit.root;
        self.0
            .iter_mut()
            .find(|paused| paused.unit.root == root)
            .expect("paused by the caller")
    }
}

impl Graph {
    /// Pauses a stage whose upstreams are paused already. `None` if it is inline below one of them
    /// and so paused with it.
    fn pause_behind(&self, upstreams: &[NodeId], id: NodeId) -> Option<Paused> {
        let paused_already = self.nodes[&id].kind == Kind::Inline && !upstreams.is_empty();
        (!paused_already).then(|| self.pause_ended(id))
    }

    /// Takes a stage out of the graph, after it has processed everything queued for it. It has to be
    /// paused before it loses its inputs, or it might take that for the end of the stream.
    fn extract<S: Stage>(
        &mut self,
        upstreams: &mut PausedSet,
        own: Option<Paused>,
        id: NodeId,
    ) -> Extracted<S> {
        let mut gaps = Vec::new();
        let mut body = own.map(|mut paused| paused.retire());
        for from in self.upstreams(id) {
            let upstream = upstreams.unit(self, from);
            let (index, mut edge, entry) = self.take_edge::<S::In>(upstream, from, id);
            let queue = entry.options();
            gaps.push(Gap { from, index, queue });
            edge.link.close(End::Detached);
            if let Link::Inline(node) = edge.link {
                body = Some(node.into_body());
            }
        }
        let entry = self.nodes.remove(&id).expect("checked by the caller");
        let body = body.expect("a stage has a body of its own or an upstream's");
        let mut body = (body as Box<dyn Any>)
            .downcast::<StageBody<S>>()
            .expect("the handle has the stage's type");
        let result = self.core.run_here(&entry.name, || {
            body.drain()?;
            body.node.finish_own()
        });
        if let Err(failure) = result {
            self.core.give_up(&entry.name, &mut *body, failure);
        }
        Extracted {
            stage: body.node.object.0,
            edges: body.node.out.edges,
            entries: entry.edges,
            gaps,
        }
    }

    fn entry(&self, id: NodeId) -> Result<&Entry, EditError> {
        self.nodes.get(&id).ok_or(EditError::UnknownNode)
    }

    fn name(&self, id: NodeId) -> String {
        self.nodes[&id].name.to_string()
    }

    fn connected(&self, from: NodeId, to: NodeId) -> bool {
        self.nodes[&from].edges.iter().any(|edge| edge.to == to)
    }

    fn check_connected(&self, from: NodeId, to: NodeId) -> Result<(), EditError> {
        self.entry(from)?;
        self.entry(to)?;
        if self.connected(from, to) {
            Ok(())
        } else {
            Err(EditError::NotConnected(self.name(from), self.name(to)))
        }
    }

    fn check_fresh(&self, id: NodeId) -> Result<(), EditError> {
        if self.entry(id)?.edges.is_empty() && self.upstreams(id).is_empty() {
            Ok(())
        } else {
            Err(EditError::NotFresh(self.name(id)))
        }
    }

    fn upstreams(&self, id: NodeId) -> Vec<NodeId> {
        let feeds = |entry: &Entry| entry.edges.iter().any(|edge| edge.to == id);
        self.nodes
            .iter()
            .filter(|(_, entry)| feeds(entry))
            .map(|(from, _)| *from)
            .collect()
    }

    fn reaches(&self, from: NodeId, to: NodeId) -> bool {
        let (mut seen, mut next) = (BTreeSet::new(), vec![from]);
        while let Some(id) = next.pop() {
            if id == to {
                return true;
            }
            if seen.insert(id) {
                next.extend(self.nodes[&id].edges.iter().map(|edge| edge.to));
            }
        }
        false
    }

    /// Pauses the unit that holds `id`, unless its stream has ended.
    fn pause(&self, id: NodeId) -> Result<Paused, EditError> {
        let paused = self.pause_ended(id);
        if paused.unit.state() == State::Ended {
            return Err(EditError::Ended(self.name(id)));
        }
        Ok(paused)
    }

    /// Pauses the unit that holds `id`, whether or not its stream has ended.
    fn pause_ended(&self, id: NodeId) -> Paused {
        self.nodes[&id].unit.pause()
    }

    /// Pauses the units that hold these nodes, upstream first: a unit only gets to the end of its
    /// batch while everything downstream of it still takes blocks.
    fn pause_all(&self, ids: &[NodeId]) -> PausedSet {
        let mut roots: Vec<NodeId> = ids.iter().map(|id| self.nodes[id].unit.root).collect();
        roots.sort();
        roots.dedup();
        let mut paused = Vec::new();
        while !roots.is_empty() {
            let first = (0..roots.len())
                .find(|&i| {
                    let mut others = roots.iter().filter(|&&other| other != roots[i]);
                    !others.any(|&other| self.reaches(other, roots[i]))
                })
                .expect("the graph has no loops");
            paused.push(self.pause_ended(roots.swap_remove(first)));
        }
        PausedSet(paused)
    }

    fn spawn(&mut self, unit: &Arc<Unit>) {
        // The threads of removed stages. They would keep their stacks until they are joined.
        self.threads.retain(|thread| !thread.is_finished());
        unit.set_state(State::Running);
        let thread = thread::Builder::new()
            .name(unit.name.replace('\0', " "))
            .spawn({
                let (unit, core) = (Arc::clone(unit), Arc::clone(&self.core));
                move || unit.run(&core)
            });
        match thread {
            Ok(thread) => self.threads.push(thread),
            Err(error) => {
                unit.with_slot(|body, state| {
                    let failure = Failure {
                        stage: Arc::clone(&unit.name),
                        error: format!("its thread did not start: {error}").into(),
                    };
                    self.core.give_up(&unit.name, body, Box::new(failure));
                    *state = State::Ended;
                });
                self.core.event();
            }
        }
    }

    /// Notes that `id`, and the inline stages below it, are now part of `unit`'s tree.
    fn rehost(&mut self, id: NodeId, unit: &Arc<Unit>) {
        let entry = self.nodes.get_mut(&id).expect("edges lead to known nodes");
        entry.unit = Arc::clone(unit);
        let inline = entry.edges.iter().filter(|edge| edge.queue.is_none());
        for id in inline.map(|edge| edge.to).collect::<Vec<_>>() {
            self.rehost(id, unit);
        }
    }

    /// Connects `from` to `to` at a position among `from`'s edges. Both are paused.
    fn attach<T: Send + Sync + 'static>(
        &mut self,
        upstream: &mut Paused,
        from: NodeId,
        index: usize,
        to: NodeId,
        target: &mut Paused,
        options: Queue,
    ) {
        let (link, stats) = if self.nodes[&to].kind == Kind::Inline {
            let node = target.retire().into_receiver();
            let node = node.downcast().expect("types are checked by `connect`");
            (Link::Inline(*node), None)
        } else {
            let (tx, rx) = queue::<T>(options, Arc::clone(&target.unit.signal));
            let stats = Arc::clone(tx.stats());
            if target.unit.state() != State::Ended {
                target.body().add_input(Box::new(rx));
            } // Otherwise nobody will read it. It closes here, and what is sent gets discarded.
            (Link::Queue(tx), Some(stats))
        };
        let (edge, entry) = (Edge { to, link }, EdgeEntry { to, queue: stats });
        self.splice(upstream, from, index, vec![edge], vec![entry]);
    }

    /// Takes the edge from `from` to `to` out of `from`, which is paused.
    fn take_edge<T: Send + Sync + 'static>(
        &mut self,
        upstream: &mut Paused,
        from: NodeId,
        to: NodeId,
    ) -> (usize, Edge<T>, EdgeEntry) {
        let entries = &mut self.nodes.get_mut(&from).expect("checked").edges;
        let index = entries
            .iter()
            .position(|edge| edge.to == to)
            .expect("checked by the caller");
        let entry = entries.remove(index);
        // Both lists change together, so an edge has the same position in both.
        let edge = output::<T>(upstream, from).edges.remove(index);
        debug_assert_eq!(edge.to, to);
        (index, edge, entry)
    }

    /// Puts existing edges among those of `from`, which is paused.
    fn splice<T: Send + Sync + 'static>(
        &mut self,
        upstream: &mut Paused,
        from: NodeId,
        index: usize,
        edges: Vec<Edge<T>>,
        entries: Vec<EdgeEntry>,
    ) {
        for entry in entries.iter().filter(|entry| entry.queue.is_none()) {
            self.rehost(entry.to, &upstream.unit);
        }
        output::<T>(upstream, from)
            .edges
            .splice(index..index, edges);
        let from = self.nodes.get_mut(&from).expect("checked by the caller");
        from.edges.splice(index..index, entries);
        if upstream.unit.state() == State::Ended {
            // Its thread will not end the new edges any more.
            let unit = Arc::clone(&upstream.unit);
            self.core.finish(&unit.name, upstream.body());
        }
    }

    fn append<T: Send + Sync + 'static>(
        &mut self,
        unit: &mut Paused,
        id: NodeId,
        edges: Vec<Edge<T>>,
        entries: Vec<EdgeEntry>,
    ) {
        let index = self.nodes[&id].edges.len();
        self.splice(unit, id, index, edges, entries);
    }

    /// Lets go of an edge: ends its queue as detached, or gives its inline stage a unit of its own.
    fn release<T: Send + Sync + 'static>(&mut self, edge: Edge<T>) {
        let Edge { to, mut link } = edge;
        link.close(End::Detached);
        if let Link::Inline(node) = link {
            let done = node.is_done();
            let unit = Unit::new(to, Arc::clone(&self.nodes[&to].name), node.into_body());
            if done {
                unit.set_state(State::Ended);
            }
            self.rehost(to, &unit);
        }
    }
}

/// The output of a node in a paused unit.
fn output<T: Send + Sync + 'static>(paused: &mut Paused, id: NodeId) -> &mut Output<T> {
    let output = paused.body().tree().output(id);
    let output = output.expect("the graph and the trees agree");
    output.downcast_mut().expect("handles carry the right type")
}

/// Lets application threads push blocks into a pipeline. Made by [`Pipeline::inlet`].
///
/// Pushing runs inline stages connected to the inlet on the calling thread and waits while a
/// queue is full. Dropping the inlet ends its stream, and so does [`Pipeline::remove`], which also
/// takes it out of the graph.
pub struct Inlet<T: Send + Sync + 'static> {
    unit: Arc<Unit>,
    core: Arc<Core>,
    data: PhantomData<fn(T)>,
}

/// The pipeline has stopped or the [`Inlet`] was removed, so it takes no more blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stopped;

impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the pipeline has stopped")
    }
}

impl std::error::Error for Stopped {}

impl<T: Send + Sync + 'static> Inlet<T> {
    /// Identifies the node, for example in a [`Snapshot`].
    pub fn id(&self) -> NodeId {
        self.unit.root
    }

    /// Sends a value or a [`Block`] into the pipeline.
    ///
    /// Before the pipeline starts nothing takes blocks out of the queues, so do not push more
    /// than they hold.
    pub fn push(&self, block: impl Into<Block<T>>) -> Result<(), Stopped> {
        if self.core.stop.load(Acquire) {
            return Err(Stopped);
        }
        let block = block.into();
        let (name, core) = (&self.unit.name, &self.core);
        let pushed = self.unit.with_slot(|body, state| {
            let inlet = (body as &mut dyn Any).downcast_mut::<InletBody<T>>();
            let inlet = inlet.expect("an inlet's unit holds its body");
            let result = core.run_here(name, || inlet.push(block));
            result.map_err(|failure| {
                core.give_up(name, body, failure);
                *state = State::Ended;
            })
        });
        if let Some(Err(())) = pushed {
            core.event();
        }
        pushed.and_then(Result::ok).ok_or(Stopped)
    }
}

impl<T: Send + Sync + 'static> Drop for Inlet<T> {
    fn drop(&mut self) {
        finish_without_thread(&self.unit, &self.core);
    }
}

/// Ends a unit that no thread runs: an inlet, or an inline stage without an upstream.
fn finish_without_thread(unit: &Unit, core: &Core) {
    unit.with_slot(|body, state| {
        *state = State::Ended;
        core.finish(&unit.name, body);
    });
    core.event();
}

/// A picture of a [`Pipeline`]. `Display` prints it as text.
#[derive(Clone, Debug)]
pub struct Snapshot {
    /// Every node, in the order they were added.
    pub nodes: Vec<NodeInfo>,
}

impl Snapshot {
    /// The node behind a handle, by its `id()`.
    pub fn node(&self, id: NodeId) -> Option<&NodeInfo> {
        self.nodes.iter().find(|node| node.id == id)
    }
}

/// One source, stage or inlet in a [`Snapshot`].
#[derive(Clone, Debug)]
pub struct NodeInfo {
    /// The same as `id()` of its handle.
    pub id: NodeId,
    /// The name it was added with.
    pub name: String,
    /// The node whose thread it runs on: itself, or the one it runs inline below.
    pub thread: String,
    /// Blocks received so far.
    pub blocks_in: u64,
    /// Blocks pushed so far.
    pub blocks_out: u64,
    /// Where its blocks go.
    pub edges: Vec<EdgeInfo>,
}

/// One connection in a [`Snapshot`].
#[derive(Clone, Debug)]
pub struct EdgeInfo {
    /// The downstream stage.
    pub to: NodeId,
    /// Its name.
    pub name: String,
    /// The queue in between, unless the downstream stage runs inline.
    pub queue: Option<QueueInfo>,
}

/// The state of a queue in a [`Snapshot`].
#[derive(Clone, Copy, Debug)]
pub struct QueueInfo {
    /// Blocks waiting in it, including those the stage is working on.
    pub queued: usize,
    /// How many it can hold.
    pub capacity: usize,
    /// Whether it drops blocks when it is full.
    pub lossy: bool,
    /// Blocks dropped so far.
    pub dropped: u64,
}

impl QueueInfo {
    fn new(stats: &QueueStats) -> Self {
        let taken = stats.taken.load(Relaxed);
        let queued = stats.sent.load(Relaxed).saturating_sub(taken) as usize;
        Self {
            queued: queued.min(stats.options.capacity),
            capacity: stats.options.capacity,
            lossy: stats.options.lossy,
            dropped: stats.dropped.load(Relaxed),
        }
    }
}

impl fmt::Display for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for node in &self.nodes {
            write!(
                f,
                "{}: in {} out {}",
                node.name, node.blocks_in, node.blocks_out
            )?;
            if node.thread != node.name {
                write!(f, " (inline on {})", node.thread)?;
            }
            writeln!(f)?;
            for edge in &node.edges {
                write!(f, "  -> {}", edge.name)?;
                if let Some(q) = &edge.queue {
                    write!(f, " [{}/{}]", q.queued, q.capacity)?;
                    if q.dropped > 0 {
                        write!(f, " dropped {}", q.dropped)?;
                    }
                }
                writeln!(f)?;
            }
        }
        Ok(())
    }
}
