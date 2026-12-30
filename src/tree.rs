//! The nodes that run on one thread: a source or threaded stage plus the inline stages below it,
//! which get blocks by a plain call. Edits reach into a paused tree by [`NodeId`].

use std::any::Any;
use std::sync::atomic::{fence, AtomicBool, AtomicU64, Ordering::*};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::block::Block;
use crate::queue::{End, Rx, Tx, BATCH};
use crate::stage::{Error, Flow, Output, Result, Source, Stage};
use crate::unit::Blame;

/// A stage that is slower than this per block hands on each result at once.
const SLOW: Duration = Duration::from_micros(1);

/// Identifies a source, stage or inlet. Unique within the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u64);

impl NodeId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Relaxed))
    }
}

/// A stage that returned an error or panicked.
pub(crate) struct Failure {
    pub(crate) stage: Arc<str>,
    pub(crate) error: Error,
}

/// Boxed, so that success is just a null pointer.
pub(crate) type Fallible<T = ()> = std::result::Result<T, Box<Failure>>;

pub(crate) struct Edge<T> {
    pub(crate) to: NodeId,
    pub(crate) link: Link<T>,
}

pub(crate) enum Link<T> {
    /// To a stage on the same thread.
    Inline(Box<dyn Receiver<T>>),
    /// To a stage on its own thread.
    Queue(Tx<T>),
    /// The stream has ended.
    Closed,
}

/// Counters of one node, readable from any thread.
#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) received: AtomicU64,
    pub(crate) pushed: AtomicU64,
}

/// Type-independent access to a node and the inline stages below it.
pub(crate) trait Tree: Any + Send {
    /// The [`TreeNode`] with this id.
    fn find(&mut self, id: NodeId) -> Option<&mut dyn Any>;
    /// The [`Output`] of the node with this id.
    fn output(&mut self, id: NodeId) -> Option<&mut dyn Any>;
    /// Makes everything pushed so far visible downstream.
    fn flush(&mut self);
    /// Runs the `idle` hooks.
    fn idle(&mut self) -> Fallible;
    /// Runs the `finish` hook of the root, once. The stream goes on downstream.
    fn finish_own(&mut self) -> Fallible;
    /// Ends the stream here and downstream.
    fn finish(&mut self) -> Fallible;
    /// Ends the outgoing streams without running hooks.
    fn close(&mut self);
    /// True if the stream of the root has ended.
    fn is_done(&self) -> bool;
}

/// A [`Tree`] whose root takes blocks of `T`.
pub(crate) trait Receiver<T>: Tree {
    fn receive(&mut self, block: Block<T>) -> Fallible;
    /// Makes this inline stage a root.
    fn into_body(self: Box<Self>) -> Box<dyn Body>;
}

/// The hooks shared by sources, stages and inlets.
pub(crate) trait Hooks: Send + 'static {
    type Out: Send + Sync + 'static;
    fn finish(&mut self, out: &mut Output<Self::Out>) -> Result;
    fn idle(&mut self, out: &mut Output<Self::Out>) -> Result;
}

pub(crate) struct SourceObject<S>(pub(crate) S);
pub(crate) struct StageObject<S>(pub(crate) S);
pub(crate) struct InletObject<T>(pub(crate) std::marker::PhantomData<fn() -> T>);

impl<S: Source> Hooks for SourceObject<S> {
    type Out = S::Out;
    fn finish(&mut self, out: &mut Output<S::Out>) -> Result {
        self.0.finish(out)
    }
    fn idle(&mut self, _: &mut Output<S::Out>) -> Result {
        Ok(())
    }
}

impl<S: Stage> Hooks for StageObject<S> {
    type Out = S::Out;
    fn finish(&mut self, out: &mut Output<S::Out>) -> Result {
        self.0.finish(out)
    }
    fn idle(&mut self, out: &mut Output<S::Out>) -> Result {
        self.0.idle(out)
    }
}

impl<T: Send + Sync + 'static> Hooks for InletObject<T> {
    type Out = T;
    fn finish(&mut self, _: &mut Output<T>) -> Result {
        Ok(())
    }
    fn idle(&mut self, _: &mut Output<T>) -> Result {
        Ok(())
    }
}

pub(crate) struct TreeNode<O: Hooks> {
    pub(crate) id: NodeId,
    pub(crate) name: Arc<str>,
    pub(crate) object: O,
    pub(crate) out: Output<O::Out>,
    received: u64,
    counters: Arc<Counters>,
    /// The stream has ended or failed. No more hooks are called.
    done: bool,
}

impl<O: Hooks> TreeNode<O> {
    pub(crate) fn new(id: NodeId, name: Arc<str>, object: O, counters: Arc<Counters>) -> Self {
        Self {
            id,
            name,
            object,
            out: Output::new(),
            received: 0,
            counters,
            done: false,
        }
    }

    /// Runs a hook. Returns its failure, or that of an inline stage below.
    #[inline]
    fn hook<T>(&mut self, f: impl FnOnce(&mut O, &mut Output<O::Out>) -> Result<T>) -> Fallible<T> {
        let blame = Blame(&self.name);
        let result = f(&mut self.object, &mut self.out);
        std::mem::forget(blame);
        match (result, self.out.failure.take()) {
            (Ok(value), None) => Ok(value),
            (Ok(_), Some(failure)) => Err(failure),
            (Err(error), _) => Err(Box::new(Failure {
                stage: Arc::clone(&self.name),
                error,
            })),
        }
    }
}

impl<O: Hooks> Tree for TreeNode<O> {
    fn find(&mut self, id: NodeId) -> Option<&mut dyn Any> {
        if self.id == id {
            return Some(self);
        }
        self.out.inline().find_map(|node| node.find(id))
    }

    fn output(&mut self, id: NodeId) -> Option<&mut dyn Any> {
        if self.id == id {
            return Some(&mut self.out);
        }
        self.out.inline().find_map(|node| node.output(id))
    }

    fn flush(&mut self) {
        self.counters.received.store(self.received, Relaxed);
        self.counters.pushed.store(self.out.pushed, Relaxed);
        let mut news = false;
        for edge in &mut self.out.edges {
            match &mut edge.link {
                Link::Queue(tx) => news |= tx.publish(),
                Link::Inline(node) => node.flush(),
                Link::Closed => {}
            }
        }
        if news {
            // One for all queues, because it is the expensive part.
            fence(SeqCst);
            for edge in &self.out.edges {
                if let Link::Queue(tx) = &edge.link {
                    tx.wake();
                }
            }
        }
    }

    fn idle(&mut self) -> Fallible {
        if !self.done {
            self.hook(|object, out| object.idle(out))?;
        }
        self.out.inline().try_for_each(|node| node.idle())
    }

    fn finish_own(&mut self) -> Fallible {
        if !std::mem::replace(&mut self.done, true) {
            self.hook(|object, out| object.finish(out))?;
        }
        self.flush();
        Ok(())
    }

    fn finish(&mut self) -> Fallible {
        self.finish_own()?;
        self.out
            .edges
            .iter_mut()
            .try_for_each(|edge| edge.link.finish())
    }

    fn close(&mut self) {
        self.done = true;
        self.flush();
        for edge in &mut self.out.edges {
            match &mut edge.link {
                Link::Inline(node) => node.close(),
                link => link.close(End::Finished),
            }
        }
    }

    fn is_done(&self) -> bool {
        self.done
    }
}

impl<S: Stage> Receiver<S::In> for TreeNode<StageObject<S>> {
    #[inline]
    fn receive(&mut self, block: Block<S::In>) -> Fallible {
        if self.done {
            return Ok(()); // Its stream has ended, or it has failed.
        }
        self.received += 1;
        self.hook(|stage, out| stage.0.process(block, out))
    }

    fn into_body(self: Box<Self>) -> Box<dyn Body> {
        Box::new(StageBody::new(*self))
    }
}

impl<T: 'static> Link<T> {
    /// Ends the stream for what comes after this link.
    pub(crate) fn finish(&mut self) -> Fallible {
        if let Link::Inline(node) = self {
            return node.finish();
        }
        self.close(End::Finished);
        Ok(())
    }

    /// Closes a queue. Leaves other links alone.
    pub(crate) fn close(&mut self, end: End) {
        if matches!(self, Link::Queue(_)) {
            if let Link::Queue(tx) = std::mem::replace(self, Link::Closed) {
                tx.close(end);
            }
        }
    }
}

impl<T> Output<T> {
    fn inline(&mut self) -> impl Iterator<Item = &mut Box<dyn Receiver<T>>> {
        self.edges
            .iter_mut()
            .filter_map(|edge| match &mut edge.link {
                Link::Inline(node) => Some(node),
                _ => None,
            })
    }
}

/// What [`Body::step`] achieved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Call it again.
    Progress,
    /// Nothing to do until [`Body::is_ready`].
    Idle,
    /// The stream has ended and all hooks have run.
    Ended,
}

/// What one thread runs: a tree and, for a stage, its input queues.
pub(crate) trait Body: Any + Send {
    fn tree(&mut self) -> &mut dyn Tree;
    /// Does one batch of work.
    fn step(&mut self) -> Fallible<Step>;
    /// True if `step` has something to do.
    fn is_ready(&self) -> bool;
    /// Discards what is queued.
    fn drop_inputs(&mut self) {}
    /// Adds an input queue, an `Rx<In>`.
    fn add_input(&mut self, _rx: Box<dyn Any>) {
        unreachable!("only stages have inputs");
    }
    /// Says that there will be no more inputs, so the stage can end.
    fn end(&mut self) {
        unreachable!("only stages have inputs");
    }
    /// Makes this an inline stage: a `Box<dyn Receiver<In>>`.
    fn into_receiver(self: Box<Self>) -> Box<dyn Any> {
        unreachable!("only stages run inline");
    }
}

pub(crate) struct SourceBody<S: Source> {
    pub(crate) node: TreeNode<SourceObject<S>>,
    pub(crate) stop: Arc<AtomicBool>,
}

impl<S: Source> Body for SourceBody<S> {
    fn tree(&mut self) -> &mut dyn Tree {
        &mut self.node
    }

    fn step(&mut self) -> Fallible<Step> {
        let pushed = self.node.out.pushed;
        let flow = match self.stop.load(Relaxed) {
            true => Flow::End,
            false => self.node.hook(|source, out| source.0.produce(out))?,
        };
        match flow {
            Flow::Continue => {
                if self.node.out.pushed == pushed {
                    self.node.idle()?; // A pause in the stream.
                }
                self.node.flush();
                Ok(Step::Progress)
            }
            Flow::End => {
                self.node.finish()?;
                Ok(Step::Ended)
            }
        }
    }

    fn is_ready(&self) -> bool {
        true
    }
}

pub(crate) struct StageBody<S: Stage> {
    pub(crate) node: TreeNode<StageObject<S>>,
    /// Oldest first.
    pub(crate) inputs: Vec<Rx<S::In>>,
    /// The input to start with.
    turn: usize,
    /// Blocks to take from an input at a time.
    batch: usize,
    /// Ends with its last input: the stream of one has ended, or there will be no more.
    finished: bool,
}

impl<S: Stage> StageBody<S> {
    pub(crate) fn new(node: TreeNode<StageObject<S>>) -> Self {
        Self {
            node,
            inputs: Vec::new(),
            turn: 0,
            batch: BATCH,
            finished: false,
        }
    }

    /// Processes what is left in the inputs, which are closed, and drops them.
    pub(crate) fn drain(&mut self) -> Fallible {
        for mut input in self.inputs.drain(..) {
            input.drain(usize::MAX, |block| self.node.receive(block))?;
        }
        Ok(())
    }
}

impl<S: Stage> Body for StageBody<S> {
    fn tree(&mut self) -> &mut dyn Tree {
        &mut self.node
    }

    fn step(&mut self) -> Fallible<Step> {
        let Self {
            node,
            inputs,
            turn,
            batch,
            finished,
        } = self;
        let start = Instant::now();
        let mut taken = 0;
        // Closed inputs first, oldest first. That keeps the order when an edit moves a stream to a new
        // queue.
        for input in inputs.iter_mut().filter(|input| input.is_closed()) {
            taken = input.drain(*batch, |block| node.receive(block))?;
            if taken > 0 {
                break;
            }
        }
        if taken == 0 {
            *turn += 1;
            for i in 0..inputs.len() {
                let input = (*turn + i) % inputs.len();
                taken += inputs[input].drain(*batch, |block| node.receive(block))?;
            }
        }
        if taken > 0 {
            node.flush();
            let slow = start.elapsed() > SLOW * taken as u32;
            *batch = if slow { 1 } else { BATCH };
            return Ok(Step::Progress);
        }
        inputs.retain(|input| {
            let end = input.ended();
            *finished |= end == Some(End::Finished);
            end.is_none()
        });
        if inputs.is_empty() && *finished {
            node.finish()?;
            return Ok(Step::Ended);
        }
        node.idle()?;
        node.flush();
        Ok(Step::Idle)
    }

    fn is_ready(&self) -> bool {
        self.inputs.iter().any(Rx::is_ready)
    }

    fn drop_inputs(&mut self) {
        self.inputs.clear();
    }

    fn add_input(&mut self, rx: Box<dyn Any>) {
        let rx = rx.downcast().expect("types are checked by `connect`");
        self.inputs.push(*rx);
    }

    fn end(&mut self) {
        self.finished = true;
    }

    fn into_receiver(self: Box<Self>) -> Box<dyn Any> {
        let receiver: Box<dyn Receiver<S::In>> = Box::new(self.node);
        Box::new(receiver)
    }
}

/// The body of an [`Inlet`](crate::Inlet). It has no thread, because pushes run on the caller's.
pub(crate) struct InletBody<T: Send + Sync + 'static> {
    pub(crate) node: TreeNode<InletObject<T>>,
}

impl<T: Send + Sync + 'static> InletBody<T> {
    pub(crate) fn push(&mut self, block: Block<T>) -> Fallible {
        self.node.hook(|_, out| {
            out.push(block);
            Ok(())
        })?;
        self.node.flush();
        Ok(())
    }
}

impl<T: Send + Sync + 'static> Body for InletBody<T> {
    fn tree(&mut self) -> &mut dyn Tree {
        &mut self.node
    }

    fn step(&mut self) -> Fallible<Step> {
        Ok(Step::Idle)
    }

    fn is_ready(&self) -> bool {
        false
    }
}
