use std::fmt;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use log::{debug, trace, warn};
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

pub trait DataBlockStreamable<Input: Send + Clone, Output: Send + Clone> {
    fn push_block(&self, sb: &SharedBlock<Input>);
}

// Utility function used to connect two DataStreams
pub fn connect<
    Input1: Send + Clone,
    Output1: Send + Clone + 'static,
    Output2: Send + Clone + 'static,
>(
    upstream: &mut DataStream<Input1, Output1>,
    downstream: DataStream<Output1, Output2>,
) -> DataStream<Output1, Output2> {
    let ds = downstream.clone();
    upstream
        .action
        .lock()
        .connect(Box::new(move |block: &SharedBlock<Output1>| {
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

impl<Input: Send + Clone, Output: Send + Clone> Drop for DataStream<Input, Output> {
    fn drop(&mut self) {
        if cfg!(debug_assertions) {
            trace!("Drop: {:?}", self.processor.lock())
        }
    }
}

pub struct DataStreamThreadedBuffer {
    handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
}

impl DataStreamThreadedBuffer {
    pub fn new<
        Input: Send + Clone + 'static,
        Common: Send + Clone + Sync + 'static,
        Output: Send + Clone + 'static,
    >(
        upstream: DataStream<Input, Common>,
        downstream: DataStream<Common, Output>,
        max_blocks: usize,
    ) -> DataStreamThreadedBuffer {
        // Create ring buffer
        let (mut producer, mut consumer) = RingBuffer::new(max_blocks);

        // Connect to the upstream action
        upstream
            .action
            .lock()
            .connect(Box::new(move |block: &SharedBlock<Common>| {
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

                let sb: SharedBlock<Common> = consumer.pop().unwrap();
                downstream.push_block(&sb.clone());

                if sb.is_eof() {
                    debug!("DataStreamThreadedBuffer - EOF received");
                    break;
                }
            }
        }));

        DataStreamThreadedBuffer {
            handle: Arc::new(Mutex::new(handle)),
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

impl Drop for DataStreamThreadedBuffer {
    fn drop(&mut self) {
        self.join();
    }
}

assert_impl_all!(DataStream<u32, u64>: Send, Sync, Clone);
