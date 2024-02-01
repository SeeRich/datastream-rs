use std::fmt;
use std::ops::DerefMut;
use std::option::Option;
use std::sync::{Arc, Mutex};
use std::thread;

use crossbeam_channel::{bounded, Receiver, Sender};

use crate::datablock::{NullBlock, SharedBlock};

pub trait DataBlockConnectable {
    fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>>;
}

pub trait DataBlockProcessable: Send {
    fn process_block(&mut self, data_block: &SharedBlock) -> Option<SharedBlock>;

    fn get_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

impl fmt::Debug for dyn DataBlockProcessable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.get_name();
        write!(f, "{}", name)
    }
}

pub trait DataBlockStreamable: DataBlockProcessable {
    fn push_block(&self, block: &SharedBlock);
}

pub struct DataStream {
    processor: Arc<Mutex<dyn DataBlockProcessable>>,
    downstream: Option<Arc<Mutex<DataStream>>>,
}

impl DataStream {
    pub fn new(processor: Arc<Mutex<dyn DataBlockProcessable>>) -> DataStream {
        DataStream {
            processor: processor.clone(),
            downstream: None,
        }
    }

    pub fn connect(
        upstream: &mut Arc<Mutex<DataStream>>,
        downstream: DataStream,
    ) -> Arc<Mutex<DataStream>> {
        return upstream.lock().unwrap().deref_mut().connect(downstream);
    }
}

impl DataBlockConnectable for DataStream {
    fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>> {
        self.downstream = Some(Arc::new(Mutex::new(downstream)));
        return self.downstream.as_mut().unwrap().clone();
    }
}

impl DataBlockStreamable for DataStream {
    fn push_block(&self, block: &SharedBlock) {
        if let Some(ref ds) = self.downstream {
            let mut guard = ds.lock().expect("Lock is poisoned");
            // Let the downstream DataStream process the data block.
            if let Some(ref processed) = guard.process_block(block) {
                // Push the processed/transformed block downstream
                guard.push_block(processed);
            } else {
                // Push the original block downstream
                guard.push_block(block);
            }
        }
    }
}

impl DataBlockProcessable for DataStream {
    fn process_block(&mut self, data_block: &SharedBlock) -> Option<SharedBlock> {
        let mut guard = self.processor.lock().expect("Lock is poisoned");
        guard.process_block(data_block)
    }
}

impl Drop for DataStream {
    fn drop(&mut self) {
        if cfg!(debug_assertions) {
            println!(
                "Drop: {:?}",
                self.processor
                    .lock()
                    .expect("DataStream::drop mutex is poisoned")
            )
        }
    }
}

pub struct DataStreamThreadedBuffer {
    sender: Sender<SharedBlock>,
    receiver: Receiver<SharedBlock>,
    thread_handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
    downstream: Option<Arc<Mutex<DataStream>>>,
}

impl DataStreamThreadedBuffer {
    pub fn new(max_blocks: usize) -> DataStreamThreadedBuffer {
        let (s, r) = bounded(max_blocks);
        DataStreamThreadedBuffer {
            sender: s,
            receiver: r,
            thread_handle: Arc::new(Mutex::new(None)),
            downstream: None,
        }
    }

    fn run(
        downstream: Arc<Mutex<DataStream>>,
        handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
        receiver: Receiver<SharedBlock>,
    ) {
        // println!("DataStreamThreadedBuffer::creating thread");
        *handle.lock().expect("Thread handle mutex is poisoned") =
            Some(thread::spawn(move || loop {
                let result = receiver.recv();
                if result.is_err() {
                    println!("DataStreamThreadedBuffer::recv block result error");
                    break;
                }
                let block = result.unwrap();
                let mut guard = downstream.lock().expect("Lock is poisoned");
                if let Some(ref processed_block) = guard.process_block(&block) {
                    guard.push_block(processed_block);
                } else {
                    guard.push_block(&block);
                }

                if block.is_type::<NullBlock>() {
                    break;
                }
            }));
    }
}

impl DataBlockConnectable for DataStreamThreadedBuffer {
    fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>> {
        self.downstream = Some(Arc::new(Mutex::new(downstream)));

        // Start the thread for processing blocks
        DataStreamThreadedBuffer::run(
            self.downstream.as_mut().unwrap().clone(),
            self.thread_handle.clone(),
            self.receiver.clone(),
        );

        return self.downstream.as_mut().unwrap().clone();
    }
}

impl DataBlockStreamable for DataStreamThreadedBuffer {
    fn push_block(&self, block: &SharedBlock) {
        if let Err(_err) = self.sender.send(block.clone()) {
            println!("DataStreamThreadedBuffer: failed to push_block...")
        }
    }
}

impl DataBlockProcessable for DataStreamThreadedBuffer {
    fn process_block(&mut self, _data_block: &SharedBlock) -> Option<SharedBlock> {
        // No processing
        None
    }
}

impl Drop for DataStreamThreadedBuffer {
    fn drop(&mut self) {
        if cfg!(debug_assertions) {
            println!("DataStreamThreadedBuffer::drop");
        }
        let mut lock = self
            .thread_handle
            .lock()
            .expect("DataStreamThreadedBuffer::drop - poisoned mutex");
        if let Some(th) = lock.take() {
            th.join()
                .expect("DataStreamThreadedBuffer::drop - join failed");
        }
    }
}
