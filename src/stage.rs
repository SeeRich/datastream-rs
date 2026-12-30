//! What you implement: [`Source`] and [`Stage`], and the [`Output`] they push into.

use std::marker::PhantomData;

use crate::block::Block;
use crate::tree::{Edge, Failure, Fallible, Link};

/// Any error a stage wants to report. `?` converts most error types into it.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The result type of [`Source`] and [`Stage`] methods.
pub type Result<T = (), E = Error> = std::result::Result<T, E>;

/// Returned by [`Source::produce`]: keep going, or end the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    /// Call `produce` again.
    Continue,
    /// There is no more data.
    End,
}

/// Where blocks come from. Every source runs on its own thread.
pub trait Source: Send + 'static {
    /// The data in the blocks this source produces.
    type Out: Send + Sync + 'static;

    /// Pushes zero or more blocks. Called in a loop until it returns [`Flow::End`].
    ///
    /// It may block, for example on a socket, but should return at least every 100 ms or so
    /// (use a read timeout): stopping and editing the pipeline take effect between calls.
    fn produce(&mut self, out: &mut Output<Self::Out>) -> Result<Flow>;

    /// Called once when the stream ends, the pipeline stops, or the source is taken out of it, to
    /// push whatever is left.
    fn finish(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }
}

/// One processing step. A stage that only consumes uses `type Out = ();`.
pub trait Stage: Send + 'static {
    /// The data in the blocks this stage receives.
    type In: Send + Sync + 'static;
    /// The data in the blocks this stage produces.
    type Out: Send + Sync + 'static;

    /// Handles one block and pushes zero or more.
    fn process(&mut self, block: Block<Self::In>, out: &mut Output<Self::Out>) -> Result;

    /// Called once when the stream ends or the stage is taken out of the pipeline, after the
    /// last `process`, to push whatever is left. Not called after a failure of this stage.
    fn finish(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }

    /// Called when there is nothing left to process for now. Stages that hold work in flight (on a
    /// GPU, or in a partial batch) push it here, so a pause in the stream does not leave data stuck.
    ///
    /// More precisely: before the thread goes to sleep, or, for stages that run inline on a source's
    /// thread, when [`Source::produce`] returns without having pushed anything. A stage that runs
    /// inline below an [`Inlet`](crate::Inlet) never gets this call, because nobody can tell when
    /// the next push will come. Give a stage that needs it a thread of its own.
    fn idle(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }
}

/// For graphs whose nodes are only known at run time.
impl<S: Source + ?Sized> Source for Box<S> {
    type Out = S::Out;

    fn produce(&mut self, out: &mut Output<S::Out>) -> Result<Flow> {
        (**self).produce(out)
    }

    fn finish(&mut self, out: &mut Output<S::Out>) -> Result {
        (**self).finish(out)
    }
}

/// For graphs whose nodes are only known at run time.
///
/// ```
/// use datastream_rs::{map, Block, Node, Pipeline, Stage};
///
/// type Filter = Box<dyn Stage<In = f32, Out = f32>>;
///
/// fn build(name: &str) -> Option<Filter> {
///     match name {
///         "negate" => Some(Box::new(map(|x: Block<f32>| -*x))),
///         "square" => Some(Box::new(map(|x: Block<f32>| *x * *x))),
///         _ => None,
///     }
/// }
///
/// let pipeline = Pipeline::new();
/// let filters: Vec<Node<Filter>> = ["negate", "square"]
///     .iter()
///     .map(|name| pipeline.stage(name, build(name).unwrap()))
///     .collect();
/// ```
impl<S: Stage + ?Sized> Stage for Box<S> {
    type In = S::In;
    type Out = S::Out;

    fn process(&mut self, block: Block<S::In>, out: &mut Output<S::Out>) -> Result {
        (**self).process(block, out)
    }

    fn finish(&mut self, out: &mut Output<S::Out>) -> Result {
        (**self).finish(out)
    }

    fn idle(&mut self, out: &mut Output<S::Out>) -> Result {
        (**self).idle(out)
    }
}

/// Where a source or stage pushes its blocks. Every connected downstream stage gets each block.
pub struct Output<T> {
    pub(crate) edges: Vec<Edge<T>>,
    pub(crate) pushed: u64,
    /// The first failure of a stage running inline below this output.
    pub(crate) failure: Option<Box<Failure>>,
}

impl<T: Send + Sync + 'static> Output<T> {
    pub(crate) fn new() -> Self {
        Self {
            edges: Vec::new(),
            pushed: 0,
            failure: None,
        }
    }

    /// Sends a value or a [`Block`] downstream. Waits while a downstream queue is full. With
    /// nothing connected the block is discarded.
    #[inline]
    pub fn push(&mut self, block: impl Into<Block<T>>) {
        self.pushed += 1;
        let Some((last, rest)) = self.edges.split_last_mut() else {
            return;
        };
        if self.failure.is_some() {
            return;
        }
        let block = block.into();
        for edge in rest {
            if let Err(failure) = edge.push(block.clone()) {
                self.failure = Some(failure);
                return;
            }
        }
        // The last one gets our handle, so a single consumer can modify the block for free.
        if let Err(failure) = last.push(block) {
            self.failure = Some(failure);
        }
    }

    /// False when nothing is connected, so a stage can skip work nobody will see.
    pub fn is_connected(&self) -> bool {
        !self.edges.is_empty()
    }
}

impl<T: Send + Sync + 'static> Edge<T> {
    #[inline]
    fn push(&mut self, block: Block<T>) -> Fallible {
        match &mut self.link {
            Link::Queue(tx) => {
                tx.push(block);
                Ok(())
            }
            Link::Inline(node) => node.receive(block),
            Link::Closed => Ok(()),
        }
    }
}

/// See [`source_fn`].
pub struct SourceFn<T, F>(F, PhantomData<fn() -> T>);

/// Makes a [`Source`] from a closure that is called like [`Source::produce`].
///
/// ```
/// use datastream_rs::{source_fn, Flow, Output};
///
/// let mut n = 0u64;
/// let counter = source_fn(move |out: &mut Output<u64>| {
///     out.push(n);
///     n += 1;
///     Ok(if n < 100 { Flow::Continue } else { Flow::End })
/// });
/// ```
pub fn source_fn<T, F>(f: F) -> SourceFn<T, F>
where
    T: Send + Sync + 'static,
    F: FnMut(&mut Output<T>) -> Result<Flow> + Send + 'static,
{
    SourceFn(f, PhantomData)
}

impl<T, F> Source for SourceFn<T, F>
where
    T: Send + Sync + 'static,
    F: FnMut(&mut Output<T>) -> Result<Flow> + Send + 'static,
{
    type Out = T;

    fn produce(&mut self, out: &mut Output<T>) -> Result<Flow> {
        (self.0)(out)
    }
}

/// See [`map`].
pub struct Map<I, O, R, F>(F, PhantomData<fn(I) -> (O, R)>);

/// Makes a [`Stage`] from a closure that turns each block into one new value or block.
pub fn map<I, O, R, F>(f: F) -> Map<I, O, R, F>
where
    I: Send + Sync + 'static,
    O: Send + Sync + 'static,
    R: Into<Block<O>> + 'static,
    F: FnMut(Block<I>) -> R + Send + 'static,
{
    Map(f, PhantomData)
}

impl<I, O, R, F> Stage for Map<I, O, R, F>
where
    I: Send + Sync + 'static,
    O: Send + Sync + 'static,
    R: Into<Block<O>> + 'static,
    F: FnMut(Block<I>) -> R + Send + 'static,
{
    type In = I;
    type Out = O;

    fn process(&mut self, block: Block<I>, out: &mut Output<O>) -> Result {
        out.push((self.0)(block));
        Ok(())
    }
}

/// See [`sink`].
pub struct Sink<T, F>(F, PhantomData<fn(T)>);

/// Makes a consuming [`Stage`] from a closure.
pub fn sink<T, F>(f: F) -> Sink<T, F>
where
    T: Send + Sync + 'static,
    F: FnMut(Block<T>) -> Result + Send + 'static,
{
    Sink(f, PhantomData)
}

impl<T, F> Stage for Sink<T, F>
where
    T: Send + Sync + 'static,
    F: FnMut(Block<T>) -> Result + Send + 'static,
{
    type In = T;
    type Out = ();

    fn process(&mut self, block: Block<T>, _out: &mut Output<()>) -> Result {
        (self.0)(block)
    }
}
