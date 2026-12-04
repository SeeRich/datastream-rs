//! Stages, connections, and thread boundaries.
//!
//! A [`Processor`] does the work. Wrapping it in a [`DataStream`] makes it a stage you can push
//! into and connect from. A [`ThreadedBuffer`] moves everything downstream of it onto its own
//! thread. Connections are type-checked at compile time: a stage producing `T` can only feed a
//! stage that consumes `T`.

use std::fmt;
use std::ops::{ControlFlow, Deref};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use log::{debug, warn};
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};

use crate::datablock::{SharedBlock, WritableBlock};
use crate::ring::{self, Producer, Subscriber, WaitStrategy};

/// One processing step.
///
/// `process` is called once per input block and may emit any number of output blocks: zero for a
/// sink or filter, one for a transform, several for a splitter. `finish` is called exactly once
/// when the stream ends, after the last `process`, so stages can flush buffered state.
///
/// A sink with no output uses `type Out = ();`.
pub trait Processor: Send + 'static {
    type In: Send + Sync + 'static;
    type Out: Send + Sync + 'static;

    fn process(&mut self, input: Input<'_, Self::In>, out: &mut Emitter<'_, Self::Out>);

    fn finish(&mut self, _out: &mut Emitter<'_, Self::Out>) {}

    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

/// The block a [`Processor`] receives.
///
/// Read the data through `Deref`. To pass the block on unchanged, use [`Emitter::forward`]. To
/// modify it, use [`into_writable`](Self::into_writable), which avoids a copy when no other
/// stage holds the block.
///
/// When a stage fans out to several outputs, all but the last receive a borrowed block, which
/// costs no reference-count traffic. The last receives it by value, so a modifying stage at the
/// end of a chain can take the data over without copying.
pub struct Input<'a, T>(InputRepr<'a, T>);

enum InputRepr<'a, T> {
    Owned(SharedBlock<T>),
    Borrowed(&'a SharedBlock<T>),
}

impl<'a, T> Input<'a, T> {
    pub(crate) fn owned(block: SharedBlock<T>) -> Self {
        Self(InputRepr::Owned(block))
    }

    pub(crate) fn borrowed(block: &'a SharedBlock<T>) -> Self {
        Self(InputRepr::Borrowed(block))
    }

    pub fn block(&self) -> &SharedBlock<T> {
        match &self.0 {
            InputRepr::Owned(b) => b,
            InputRepr::Borrowed(b) => b,
        }
    }

    /// A handle to the block, for keeping it past the end of `process`.
    pub fn into_shared(self) -> SharedBlock<T> {
        match self.0 {
            InputRepr::Owned(b) => b,
            InputRepr::Borrowed(b) => b.clone(),
        }
    }

    /// Takes the data for modification, copying only if another stage still holds the block.
    pub fn into_writable(self) -> WritableBlock<T>
    where
        T: Clone,
    {
        self.into_shared().into_writable()
    }
}

impl<T> Deref for Input<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.block()
    }
}

/// Sends a [`Processor`]'s output to every connected downstream stage.
pub struct Emitter<'a, T> {
    outputs: &'a mut [Box<dyn Downstream<T>>],
}

impl<'a, T> Emitter<'a, T> {
    /// For the `flow` module, which drives v0.2 processors from its own stage tree.
    #[cfg_attr(not(feature = "flow"), allow(dead_code))]
    pub(crate) fn new(outputs: &'a mut [Box<dyn Downstream<T>>]) -> Self {
        Self { outputs }
    }
}

impl<T> Emitter<'_, T> {
    pub fn emit(&mut self, value: T) {
        if !self.outputs.is_empty() {
            self.emit_shared(SharedBlock::new(value));
        }
    }

    pub fn emit_writable(&mut self, block: WritableBlock<T>) {
        if !self.outputs.is_empty() {
            self.emit_shared(block.freeze());
        }
    }

    pub fn emit_shared(&mut self, block: SharedBlock<T>) {
        if let Some((last, rest)) = self.outputs.split_last_mut() {
            for output in rest {
                output.push(Input::borrowed(&block));
            }
            last.push(Input::owned(block));
        }
    }

    /// Passes an input through unchanged. Neither the data nor the reference count is touched.
    pub fn forward(&mut self, input: Input<'_, T>) {
        match input.0 {
            InputRepr::Owned(block) => self.emit_shared(block),
            InputRepr::Borrowed(block) => {
                for output in self.outputs.iter_mut() {
                    output.push(Input::borrowed(block));
                }
            }
        }
    }

    /// False when nothing is connected, so a stage can skip producing output nobody will read.
    pub fn is_connected(&self) -> bool {
        !self.outputs.is_empty()
    }
}

mod sealed {
    use super::Input;

    /// Something a stage can send blocks to. Implemented by stages and thread-buffer inputs.
    pub trait Downstream<T>: Send {
        fn push(&mut self, input: Input<'_, T>);
        fn finish(&mut self);
        /// Out-of-band control used only by the `flow` module's stage tree (publishing queue
        /// writers, draining stashes, runtime edits). v0.2 stages never receive it.
        fn control(&mut self, _op: &mut dyn std::any::Any) {}
    }

    pub trait Sealed<T> {
        fn add_output(&self, output: Box<dyn Downstream<T>>);
    }
}
pub(crate) use sealed::Downstream;
use sealed::Sealed;

/// Anything that produces `T` blocks and can feed downstream stages:
/// a [`DataStream`] or a [`ThreadedBuffer`].
pub trait Upstream<T: Send + Sync + 'static>: Sealed<T> {
    /// Sends this source's output to `downstream`, in addition to any existing outputs.
    fn connect<P: Processor<In = T>>(&self, downstream: &DataStream<P>) {
        downstream.inner.lock().upstreams += 1;
        self.add_output(Box::new(downstream.clone()));
    }
}

/// A [`Processor`] wrapped as a pipeline stage.
///
/// Cloning gives another handle to the same stage. Pushing into the first stage of a chain
/// runs every downstream stage on the calling thread, up to the next [`ThreadedBuffer`].
pub struct DataStream<P: Processor> {
    inner: Arc<Mutex<Stage<P>>>,
}

struct Stage<P: Processor> {
    processor: P,
    outputs: Vec<Box<dyn Downstream<P::Out>>>,
    upstreams: usize,
    finished_upstreams: usize,
    finished: bool,
}

impl<P: Processor> Stage<P> {
    fn process(&mut self, input: Input<'_, P::In>) {
        let mut out = Emitter {
            outputs: self.outputs.as_mut_slice(),
        };
        self.processor.process(input, &mut out);
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        // With fan-in, wait until every upstream has finished.
        self.finished_upstreams += 1;
        if self.finished_upstreams < self.upstreams {
            return;
        }
        self.finished = true;
        let mut out = Emitter {
            outputs: self.outputs.as_mut_slice(),
        };
        self.processor.finish(&mut out);
        for output in self.outputs.iter_mut() {
            output.finish();
        }
    }
}

impl<P: Processor> DataStream<P> {
    pub fn new(processor: P) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Stage {
                processor,
                outputs: Vec::new(),
                upstreams: 0,
                finished_upstreams: 0,
                finished: false,
            })),
        }
    }

    /// Pushes a new value into this stage.
    pub fn push(&self, value: P::In) {
        self.push_shared(SharedBlock::new(value));
    }

    /// Pushes an existing block into this stage.
    pub fn push_shared(&self, block: SharedBlock<P::In>) {
        self.inner.lock().process(Input::owned(block));
    }

    /// Ends the stream: calls `finish` on this stage and then on everything downstream.
    /// Call it on the source stage once there is no more data.
    pub fn finish(&self) {
        self.inner.lock().finish();
    }

    /// Locks the stage and gives access to its processor, for example to read results.
    pub fn processor(&self) -> MappedMutexGuard<'_, P> {
        MutexGuard::map(self.inner.lock(), |stage| &mut stage.processor)
    }
}

impl<P: Processor> Clone for DataStream<P> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<P: Processor> fmt::Debug for DataStream<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataStream")
            .field("processor", &std::any::type_name::<P>())
            .finish()
    }
}

impl<P: Processor> Downstream<P::In> for DataStream<P> {
    fn push(&mut self, input: Input<'_, P::In>) {
        self.inner.lock().process(input);
    }

    fn finish(&mut self) {
        self.inner.lock().finish();
    }
}

impl<P: Processor> Sealed<P::Out> for DataStream<P> {
    fn add_output(&self, output: Box<dyn Downstream<P::Out>>) {
        self.inner.lock().outputs.push(output);
    }
}

impl<P: Processor> Upstream<P::Out> for DataStream<P> {}

/// What travels through a thread buffer.
enum Msg<T> {
    Data(SharedBlock<T>),
    Eof,
}

type Outputs<T> = Arc<Mutex<Vec<Box<dyn Downstream<T>>>>>;

/// Settings for a [`ThreadedBuffer`].
#[derive(Clone, Copy, Debug)]
pub struct BufferOptions {
    /// Queue capacity in blocks (rounded up to a power of two): how far the slowest consumer
    /// may fall behind before the producer waits.
    ///
    /// The default suits most pipelines; there is no need to size it to the block size. Blocks
    /// are dropped as soon as every consumer has passed them, so memory in flight follows how far
    /// consumers actually lag, not this capacity.
    ///
    /// When the machine has more runnable threads than cores, broadcast throughput can drop
    /// sharply: each trip around the queue can cost a scheduler time slice. A deeper queue makes
    /// fewer trips, but reserving cores for the pipeline is the real fix.
    pub depth: usize,
    /// How idle threads wait for work.
    pub wait: WaitStrategy,
}

impl Default for BufferOptions {
    fn default() -> Self {
        Self {
            depth: 1024,
            wait: WaitStrategy::default(),
        }
    }
}

/// A bounded queue plus a thread. Everything connected downstream of it runs on that thread.
///
/// When the queue is full, the upstream side waits, so a slow branch applies backpressure.
/// The thread exits after `finish` reaches it, or when the upstream is dropped; either way it
/// calls `finish` downstream first.
///
/// To fan the same blocks out to several threads, prefer [`broadcast`](Self::broadcast) over
/// several separate buffers: every block is written once into a shared ring and all
/// subscriber threads read it in place.
pub struct ThreadedBuffer<T: Send + Sync + 'static> {
    outputs: Outputs<T>,
    handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl<T: Send + Sync + 'static> ThreadedBuffer<T> {
    /// Attaches a new buffer to `upstream`. `depth` is the queue capacity in blocks.
    pub fn new(upstream: &impl Upstream<T>, depth: usize) -> Self {
        Self::with_options(
            upstream,
            BufferOptions {
                depth,
                ..Default::default()
            },
        )
    }

    pub fn with_options(upstream: &impl Upstream<T>, options: BufferOptions) -> Self {
        Self::broadcast(upstream, 1, options)
            .pop()
            .expect("one subscriber requested")
    }

    /// Attaches `subscribers` threads to `upstream`, each receiving every block.
    ///
    /// Blocks are written once into a shared ring and read in place, so the cost on the upstream
    /// side does not grow with the number of subscribers, and readers touch no reference counts.
    /// The slowest subscriber sets the pace for all of them.
    pub fn broadcast(
        upstream: &impl Upstream<T>,
        subscribers: usize,
        options: BufferOptions,
    ) -> Vec<Self> {
        let (producer, subs) = ring::ring(options.depth, subscribers, options.wait);
        let buffers = subs
            .into_iter()
            .map(|sub| {
                let outputs: Outputs<T> = Arc::new(Mutex::new(Vec::new()));
                let thread_outputs = Arc::clone(&outputs);
                let handle = thread::Builder::new()
                    .name("datastream-buffer".into())
                    .spawn(move || run_subscriber(sub, thread_outputs))
                    .expect("failed to spawn ThreadedBuffer thread");
                Self {
                    outputs,
                    handle: Arc::new(Mutex::new(Some(handle))),
                }
            })
            .collect();
        upstream.add_output(Box::new(BufferInput {
            producer,
            warned: false,
        }));
        buffers
    }

    /// Waits for the buffer's thread to exit. Re-raises a panic from a downstream stage.
    pub fn join(&self) {
        let handle = self.handle.lock().take();
        if let Some(handle) = handle {
            if let Err(panic) = handle.join() {
                std::panic::resume_unwind(panic);
            }
            debug!("ThreadedBuffer joined");
        }
    }
}

fn run_subscriber<T>(mut sub: Subscriber<Msg<T>>, outputs: Outputs<T>) {
    let shared_outputs = &*outputs;
    let mut ended = false;
    sub.run(
        // One lock per batch of blocks, not per block.
        || shared_outputs.lock(),
        |outputs, msg| match msg {
            Msg::Data(block) => {
                Emitter {
                    outputs: outputs.as_mut_slice(),
                }
                .forward(Input::borrowed(block));
                ControlFlow::Continue(())
            }
            Msg::Eof => {
                ended = true;
                ControlFlow::Break(())
            }
        },
    );
    drop(sub);
    if !ended {
        debug!("ThreadedBuffer: upstream dropped without finish");
    }
    for output in outputs.lock().iter_mut() {
        output.finish();
    }
}

/// The upstream end of a [`ThreadedBuffer`] (or of a whole broadcast group).
struct BufferInput<T> {
    producer: Producer<Msg<T>>,
    warned: bool,
}

impl<T> BufferInput<T> {
    fn send(&mut self, msg: Msg<T>) {
        if self.producer.push(msg).is_err() && !self.warned {
            warn!("ThreadedBuffer threads have exited; dropping blocks");
            self.warned = true;
        }
    }
}

impl<T: Send + Sync> Downstream<T> for BufferInput<T> {
    fn push(&mut self, input: Input<'_, T>) {
        self.send(Msg::Data(input.into_shared()));
    }

    fn finish(&mut self) {
        self.send(Msg::Eof);
        self.producer.flush();
    }
}

impl<T: Send + Sync + 'static> Clone for ThreadedBuffer<T> {
    fn clone(&self) -> Self {
        Self {
            outputs: Arc::clone(&self.outputs),
            handle: Arc::clone(&self.handle),
        }
    }
}

impl<T: Send + Sync + 'static> Sealed<T> for ThreadedBuffer<T> {
    fn add_output(&self, output: Box<dyn Downstream<T>>) {
        self.outputs.lock().push(output);
    }
}

impl<T: Send + Sync + 'static> Upstream<T> for ThreadedBuffer<T> {}

// Compile-time check: handles can be shared across threads.
const _: fn() = || {
    struct Probe;
    impl Processor for Probe {
        type In = u32;
        type Out = u64;
        fn process(&mut self, _: Input<'_, u32>, _: &mut Emitter<'_, u64>) {}
    }
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DataStream<Probe>>();
    assert_send_sync::<ThreadedBuffer<u64>>();
};
