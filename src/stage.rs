//! What you implement: [`Source`] and [`Stage`], and the [`Output`] they push into.

use std::marker::PhantomData;

use crate::block::Block;
use crate::tree::{Edge, Failure, Fallible, Link};

/// Any error. `?` converts most types into it.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// What [`Source`] and [`Stage`] methods return.
pub type Result<T = (), E = Error> = std::result::Result<T, E>;

/// Returned by [`Source::produce`]: keep going, or end the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    /// Call `produce` again.
    Continue,
    /// There is no more data.
    End,
}

/// Produces blocks on its own thread.
pub trait Source: Send + 'static {
    /// The data in the blocks it produces.
    type Out: Send + Sync + 'static;

    /// Pushes any number of blocks. It is called until it returns [`Flow::End`]. It may block, but
    /// for 100 ms at most, because stops and edits wait for it.
    fn produce(&mut self, out: &mut Output<Self::Out>) -> Result<Flow>;

    /// Called once at the end.
    fn finish(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }
}

/// Processes blocks. `Out` is `()` if it only consumes.
pub trait Stage: Send + 'static {
    /// The data in the blocks it receives.
    type In: Send + Sync + 'static;
    /// The data in the blocks it produces.
    type Out: Send + Sync + 'static;

    /// Handles one block and pushes any number.
    fn process(&mut self, block: Block<Self::In>, out: &mut Output<Self::Out>) -> Result;

    /// Called once at the end, to push what is left.
    fn finish(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }

    /// Called when the stream pauses, to push work in flight. Inline stages below an
    /// [`Inlet`](crate::Inlet) do not get this call.
    fn idle(&mut self, _out: &mut Output<Self::Out>) -> Result {
        Ok(())
    }
}

/// For sources that are only known at run time.
impl<S: Source + ?Sized> Source for Box<S> {
    type Out = S::Out;

    fn produce(&mut self, out: &mut Output<S::Out>) -> Result<Flow> {
        (**self).produce(out)
    }

    fn finish(&mut self, out: &mut Output<S::Out>) -> Result {
        (**self).finish(out)
    }
}

/// For stages that are only known at run time, as `Box<dyn Stage<In = X, Out = Y>>`.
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

/// Where a source or stage pushes its blocks. Every connected stage gets each one.
pub struct Output<T> {
    pub(crate) edges: Vec<Edge<T>>,
    pub(crate) pushed: u64,
    /// The first failure of an inline stage below.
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

    /// Sends a value or a [`Block`] downstream. Waits while a queue is full.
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
        // The last one gets our handle, so that a single consumer can write without a copy.
        if let Err(failure) = last.push(block) {
            self.failure = Some(failure);
        }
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

/// Makes a [`Source`] from a closure like [`Source::produce`].
pub fn source_fn<T, F>(f: F) -> impl Source<Out = T>
where
    T: Send + Sync + 'static,
    F: FnMut(&mut Output<T>) -> Result<Flow> + Send + 'static,
{
    SourceFn(f, PhantomData)
}

struct SourceFn<T, F>(F, PhantomData<fn() -> T>);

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

/// Makes a [`Stage`] from a closure that turns a block into a new value or block.
pub fn map<I, O, R, F>(f: F) -> impl Stage<In = I, Out = O>
where
    I: Send + Sync + 'static,
    O: Send + Sync + 'static,
    R: Into<Block<O>> + 'static,
    F: FnMut(Block<I>) -> R + Send + 'static,
{
    Map(f, PhantomData)
}

struct Map<I, O, R, F>(F, PhantomData<fn(I) -> (O, R)>);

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

/// Makes a [`Stage`] from a closure that only consumes blocks.
pub fn sink<T, F>(f: F) -> impl Stage<In = T, Out = ()>
where
    T: Send + Sync + 'static,
    F: FnMut(Block<T>) -> Result + Send + 'static,
{
    Sink(f, PhantomData)
}

struct Sink<T, F>(F, PhantomData<fn(T)>);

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
