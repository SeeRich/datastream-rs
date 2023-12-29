// use std::any::{Any, TypeId};
// use std::fmt;
// use std::ops::DerefMut;
// use std::option::Option;
// use std::sync::{Arc, Mutex};
// use std::thread;

// use crossbeam_channel::{bounded, Receiver, Sender};

// use crate::lock::{ReadOnly, SharedLock};

// #[derive(Clone)]
// pub struct NullBlock {}

// #[derive(Clone)]
// pub struct EopBlock {}

// struct SharedBlock {
//     data: ReadOnly<Box<dyn Any>>,
// }

// unsafe impl Sync for SharedBlock {}
// unsafe impl Send for SharedBlock {}

// impl SharedBlock {
//     pub fn get_as<T: Any>(&self) -> Option<&T> {
//         let ro_val = self.data.read().unwrap();
//         if let Ok(string) = ro_val.downcast::<T>() {
            
//         }
//         if let Some(val) = ro_val.downcast_ref::<T>() {
//             return Some(val);
//         } else {
//             println!("Not a string...");
//         }
//         if let Some(value) = self.data.read().unwrap().downcast_ref::<T>() {
//             Some(value)
//         } else {
//             None
//         }
//     }

//     pub fn is_end_of_processing(&self) -> bool {
//         self.get_as::<EopBlock>().is_some()
//     }
// }

// fn extract_specific_type<T>(shared_block: &SharedBlock) -> Option<T>
// where
//     T: 'static,
// {
//     // Acquire a read lock
//     let data_guard = shared_block.data.read().ok()?; // Handle potential lock poisoning

//     // Attempt to downcast to the specific type
//     data_guard.downcast_ref::<T>().cloned()
// }

// pub struct WritableBlock {
//     pub data: SharedLock<Box<dyn Any>>,
// }

// impl WritableBlock {
//     pub fn new() -> WritableBlock {
//         WritableBlock {
//             data: SharedLock::new(Box::new(NullBlock {})),
//         }
//     }

//     pub fn set_end_of_processing(&mut self, is_eop: bool) {
//         self.data = SharedLock::new(Box::new(EopBlock {}));
//     }

//     pub fn set_data<T: Any>(&mut self, data: T) {
//         self.data = SharedLock::new(Box::new(data));
//     }

//     pub fn get_as_data_block<T: Any + Clone + Send + Sync>(
//         &mut self,
//     ) -> Result<SharedBlock, String> {
//         let binding = self.data.read_only();
//         let ro_val = binding
//             .read()
//             .map_err(|err| format!("Failed to acquire read lock: {}", err))?;
//         if (&*ro_val).type_id() == TypeId::of::<T>() {
//             return Ok(SharedBlock {
//                 data: self.data.read_only().clone(),
//             });
//         } else {
//             return Err(format!("Failed to cast block to requested type"));
//         }
//     }
// }

// pub trait DataBlockConnectable {
//     fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>>;
// }

// pub trait DataBlockProcessable: Send {
//     fn process_block(&mut self, data_block: &SharedBlock) -> Option<SharedBlock>;

//     fn get_name(&self) -> &'static str {
//         return std::any::type_name::<Self>();
//     }
// }

// impl fmt::Debug for dyn DataBlockProcessable {
//     fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
//         let name = self.get_name();
//         write!(f, "{}", name)
//     }
// }

// pub trait DataBlockStreamable: DataBlockProcessable {
//     fn push_block(&self, block: &SharedBlock);
// }

// pub struct DataStream {
//     processor: Arc<Mutex<dyn DataBlockProcessable>>,
//     downstream: Option<Arc<Mutex<DataStream>>>,
// }

// impl DataStream {
//     pub fn new(processor: Arc<Mutex<dyn DataBlockProcessable>>) -> DataStream {
//         DataStream {
//             processor: processor.clone(),
//             downstream: None,
//         }
//     }

//     pub fn connect(
//         upstream: &mut Arc<Mutex<DataStream>>,
//         downstream: DataStream,
//     ) -> Arc<Mutex<DataStream>> {
//         return upstream.lock().unwrap().deref_mut().connect(downstream);
//     }
// }

// impl DataBlockConnectable for DataStream {
//     fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>> {
//         self.downstream = Some(Arc::new(Mutex::new(downstream)));
//         return self.downstream.as_mut().unwrap().clone();
//     }
// }

// impl DataBlockStreamable for DataStream {
//     fn push_block(&self, block: &SharedBlock) {
//         if let Some(ref ds) = self.downstream {
//             let mut guard = ds.lock().expect("Lock is poisoned");
//             // Let the downstream DataStream process the data block.
//             if let Some(ref processed) = guard.process_block(block) {
//                 // Push the processed/transformed block downstream
//                 guard.push_block(processed);
//             } else {
//                 // Push the original block downstream
//                 guard.push_block(block);
//             }
//         }
//     }
// }

// impl DataBlockProcessable for DataStream {
//     fn process_block(&mut self, data_block: &SharedBlock) -> Option<SharedBlock> {
//         let mut guard = self.processor.lock().expect("Lock is poisoned");
//         return guard.process_block(data_block);
//     }
// }

// impl Drop for DataStream {
//     fn drop(&mut self) {
//         if cfg!(debug_assertions) {
//             println!(
//                 "Drop: {:?}",
//                 self.processor
//                     .lock()
//                     .expect("DataStream::drop mutex is poisoned")
//             )
//         }
//     }
// }

// pub struct DataStreamThreadedBuffer {
//     sender: Sender<SharedBlock>,
//     receiver: Receiver<SharedBlock>,
//     thread_handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
//     downstream: Option<Arc<Mutex<DataStream>>>,
// }

// impl DataStreamThreadedBuffer {
//     pub fn new(max_blocks: usize) -> DataStreamThreadedBuffer {
//         let (s, r) = bounded(max_blocks);
//         DataStreamThreadedBuffer {
//             sender: s,
//             receiver: r,
//             thread_handle: Arc::new(Mutex::new(None)),
//             downstream: None,
//         }
//     }

//     fn run(
//         downstream: Arc<Mutex<DataStream>>,
//         handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
//         receiver: Receiver<SharedBlock>,
//     ) {
//         // println!("DataStreamThreadedBuffer::creating thread");
//         *handle.lock().expect("Thread handle mutex is poisoned") =
//             Some(thread::spawn(move || loop {
//                 let result = receiver.recv();
//                 if result.is_err() {
//                     println!("DataStreamThreadedBuffer::recv block result error");
//                     break;
//                 }
//                 let block = result.unwrap();
//                 let mut guard = downstream.lock().expect("Lock is poisoned");
//                 if let Some(ref processed_block) = guard.process_block(&block) {
//                     guard.push_block(&processed_block);
//                 } else {
//                     guard.push_block(&block);
//                 }

//                 if block.is_end_of_processing() {
//                     println!("DataStreamThreadedBuffer::eop");
//                     break;
//                 }
//             }));
//     }
// }

// impl DataBlockConnectable for DataStreamThreadedBuffer {
//     fn connect(&mut self, downstream: DataStream) -> Arc<Mutex<DataStream>> {
//         self.downstream = Some(Arc::new(Mutex::new(downstream)));

//         // Start the thread for processing blocks
//         DataStreamThreadedBuffer::run(
//             self.downstream.as_mut().unwrap().clone(),
//             self.thread_handle.clone(),
//             self.receiver.clone(),
//         );

//         return self.downstream.as_mut().unwrap().clone();
//     }
// }

// impl DataBlockStreamable for DataStreamThreadedBuffer {
//     fn push_block(&self, block: &SharedBlock) {
//         if let Err(_err) = self.sender.send(SharedBlock {
//             data: block.data.clone(),
//         }) {
//             println!("DataStreamThreadedBuffer: failed to push_block...")
//         }
//     }
// }

// impl DataBlockProcessable for DataStreamThreadedBuffer {
//     fn process_block(&mut self, _data_block: &SharedBlock) -> Option<SharedBlock> {
//         // No processing
//         None
//     }
// }

// impl Drop for DataStreamThreadedBuffer {
//     fn drop(&mut self) {
//         println!("DataStreamThreadedBuffer::drop");
//         let mut lock = self
//             .thread_handle
//             .lock()
//             .expect("DataStreamThreadedBuffer::drop - poisoned mutex");
//         if let Some(th) = lock.take() {
//             th.join()
//                 .expect("DataStreamThreadedBuffer::drop - join failed");
//         }
//     }
// }
