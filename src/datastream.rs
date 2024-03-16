use std::fmt;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use log::{debug, trace};
use parking_lot::Mutex;
use rtrb::RingBuffer;

use crate::datablock::SharedBlock;

pub trait DataBlockProcessable<Input: Send + Clone, Output: Send + Clone>: Send + Sync {
    fn process_block(&mut self, sb: &SharedBlock<Input>) -> SharedBlock<Output>;

    fn get_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

impl<Input: Send + Clone, Output: Send + Clone> fmt::Debug
    for dyn DataBlockProcessable<Input, Output>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.get_name();
        write!(f, "{}", name)
    }
}

type Callback<T> = Box<dyn FnMut(&T) + Send>;

// Action struct used to connect dataflow between DataStreams
#[derive(Clone)]
pub struct Action<T> {
    callbacks: Arc<Mutex<Vec<Callback<T>>>>,
}

impl<T: 'static> Default for Action<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> Action<T> {
    pub fn new() -> Self {
        Self {
            callbacks: Arc::new(Mutex::new(vec![])),
        }
    }

    pub fn connect(&mut self, callback: Box<dyn FnMut(&T) + Send>) {
        self.callbacks.lock().push(Box::new(callback));
    }

    pub fn trigger(&self, value: &T) {
        let mut callbacks = self.callbacks.lock();
        for callback in callbacks.iter_mut() {
            callback(value);
        }
    }
}

pub trait Actionable<T> {
    fn connect(&mut self, callback: Box<dyn FnMut(&T) + Send>);
}

pub trait DataBlockStreamable<Input: Send + Clone, Output: Send + Clone> {
    fn push_block(&self, sb: &SharedBlock<Input>);
}

// Utility function used to connect something actionable
pub fn connect<UOut: Send + Clone + 'static, DOut: Send + Clone + 'static>(
    upstream: &mut dyn Actionable<SharedBlock<UOut>>,
    downstream: DataStream<UOut, DOut>,
) -> DataStream<UOut, DOut> {
    let ds = downstream.clone();
    upstream.connect(Box::new(move |block: &SharedBlock<UOut>| {
        ds.push_block(block);
    }));
    downstream
}

#[derive(Clone)]
pub struct DataStream<Input: Send + Clone, Output: Send + Clone> {
    processor: Arc<Mutex<dyn DataBlockProcessable<Input, Output>>>,
    pub action: Arc<Mutex<Action<SharedBlock<Output>>>>,
}

impl<Input: Send + Clone, Output: Send + Clone> fmt::Debug for DataStream<Input, Output> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DataStream {{ processor: {:p} }}", self.processor)
    }
}

impl<Input: Send + Clone, Output: Send + Clone + 'static> DataStream<Input, Output> {
    pub fn new(
        processor: Arc<Mutex<dyn DataBlockProcessable<Input, Output>>>,
    ) -> DataStream<Input, Output> {
        DataStream {
            processor: processor.clone(),
            action: Arc::new(Mutex::new(Action::new())),
        }
    }
}

impl<Input: Send + Clone, Output: Send + Clone + 'static> DataBlockStreamable<Input, Output>
    for DataStream<Input, Output>
{
    fn push_block(&self, sb: &SharedBlock<Input>) {
        // Let the processor process the data block and then pass the output to the action
        let mut guard = self.processor.lock();
        let output = guard.process_block(sb);
        self.action.lock().trigger(&output);
    }
}

impl<Input: Send + Clone, Output: Send + Clone + 'static> Actionable<SharedBlock<Output>>
    for DataStream<Input, Output>
{
    fn connect(&mut self, callback: Box<dyn FnMut(&SharedBlock<Output>) + Send>) {
        self.action.lock().connect(callback);
    }
}

impl<Input: Send + Clone, Output: Send + Clone> Drop for DataStream<Input, Output> {
    fn drop(&mut self) {
        if cfg!(debug_assertions) {
            trace!("Drop: {:?}", self.processor.lock())
        }
    }
}

#[derive(Clone)]
pub struct DataStreamThreadedBuffer<Input: Send + Clone + Sync + 'static> {
    handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
    action: Action<SharedBlock<Input>>,
}

impl<Input: Send + Clone + Sync + 'static> DataStreamThreadedBuffer<Input> {
    pub fn new<T: Send + Clone + 'static>(
        upstream: DataStream<T, Input>,
        // downstream: DataStream<Common, Output>,
        max_blocks: usize,
    ) -> DataStreamThreadedBuffer<Input> {
        // Create ring buffer
        let (mut producer, mut consumer) = RingBuffer::new(max_blocks);

        // Create action
        let action = Action::<SharedBlock<Input>>::new();
        let act = action.clone();

        // Connect to the upstream action
        upstream.action.lock().connect(Box::new(move |block| {
            while producer.push(block.clone()).is_err() {
                trace!("DataStreamThreadedBuffer: waiting to push block...")
            }
        }));

        // Spawn the thread that will receive blocks and push them downstream
        let handle = Some(thread::spawn(move || {
            loop {
                // See if we have a block to process
                if consumer.peek().is_err() {
                    thread::sleep(Duration::from_millis(1));
                    continue;
                };

                let sb: SharedBlock<Input> = consumer.pop().unwrap();
                act.trigger(&sb);

                if sb.is_eof() {
                    debug!("DataStreamThreadedBuffer - EOF received");
                    break;
                }
            }
        }));

        DataStreamThreadedBuffer {
            handle: Arc::new(Mutex::new(handle)),
            action,
        }
    }

    pub fn join(&self) {
        if let Some(handle) = self.handle.lock().take() {
            handle
                .join()
                .expect("DataStreamThreadedBuffer::join - join failed");
            debug!("DataStreamThreadedBuffer - joined");
        }
    }
}

impl<Input: Send + Clone + Sync + 'static> Actionable<SharedBlock<Input>>
    for DataStreamThreadedBuffer<Input>
{
    fn connect(&mut self, callback: Box<dyn FnMut(&SharedBlock<Input>) + Send>) {
        self.action.connect(callback);
    }
}

// impl<Input: Send + Clone + Sync + 'static> Drop for DataStreamThreadedBuffer<Input> {
//     fn drop(&mut self) {
//         self.join();
//     }
// }

assert_impl_all!(DataStream<u32, u64>: Send, Sync, Clone);
