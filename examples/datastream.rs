// use std::sync::{Arc, Mutex};
// use std::time::{Duration, Instant};

// use datastream_rs::{
//     datablock::{NullBlock, SharedBlock},
//     datastream::{
//         DataBlockConnectable, DataBlockProcessable, DataBlockStreamable, DataStream,
//         DataStreamThreadedBuffer,
//     },
//     utilities,
// };

// pub struct ReadOnlyDataStream {
//     throughput_blocks: usize,
// }

// impl DataBlockProcessable for ReadOnlyDataStream {
//     fn process_block(&mut self, db: &SharedBlock) -> Option<SharedBlock> {
//         if db.is_type::<NullBlock>() {
//             return None;
//         }

//         if let Ok(_) = db.read::<Vec<u8>>() {
//             self.throughput_blocks += 1;
//         }

//         return Some(db.clone());
//     }
// }

// impl ReadOnlyDataStream {
//     fn new() -> Arc<Mutex<dyn DataBlockProcessable>> {
//         return Arc::new(Mutex::new(ReadOnlyDataStream {
//             throughput_blocks: 0,
//         }));
//     }
// }

// pub struct ThroughputMonitor {
//     throughput_blocks: usize,
//     throughput_bytes: usize,
//     start_time: Instant,
// }

// impl DataBlockProcessable for ThroughputMonitor {
//     fn process_block(&mut self, db: &SharedBlock) -> Option<SharedBlock> {
//         if db.is_type::<NullBlock>() {
//             return None;
//         }

//         self.throughput_blocks += 1;

//         if let Ok(val) = db.read::<Vec<u8>>() {
//             self.throughput_bytes += val.len();
//         }

//         self.process_throughput();

//         return None;
//     }
// }

// impl ThroughputMonitor {
//     fn new() -> Arc<Mutex<dyn DataBlockProcessable>> {
//         return Arc::new(Mutex::new(ThroughputMonitor {
//             throughput_blocks: 0,
//             throughput_bytes: 0,
//             start_time: Instant::now(),
//         }));
//     }

//     fn process_throughput(&mut self) {
//         let elapsed = self.start_time.elapsed();
//         if elapsed > Duration::from_millis(1000) {
//             println!("{}", utilities::pretty_bytes(self.throughput_bytes as f64));
//             self.start_time = Instant::now();
//             self.throughput_bytes = 0;
//         }
//     }
// }

// impl Drop for ThroughputMonitor {
//     fn drop(&mut self) {
//         println!(
//             "ThroughputMonitor - processed {} blocks",
//             self.throughput_blocks
//         );
//     }
// }

// fn main() {
//     let num_streams = 5;
//     let num_blocks = 10000000;

//     let mut buf = DataStreamThreadedBuffer::new(100);
//     let mut ds = buf.connect(DataStream::new(ReadOnlyDataStream::new()));
//     for _ in 1..=num_streams - 1 {
//         ds = DataStream::connect(&mut ds, DataStream::new(ReadOnlyDataStream::new()));
//     }

//     // Connect throughput monitor
//     DataStream::connect(&mut ds, DataStream::new(ThroughputMonitor::new()));

//     for _ in 1..=num_blocks {
//         let vec = vec![1u8; 16384];
//         // Create a new writable block and push it into the thread buffer
//         let db = SharedBlock::new::<Vec<u8>>(vec);
//         buf.push_block(&db);
//     }

//     // Push a end of processing block into the thread buffer
//     let eop = SharedBlock::new(NullBlock {});
//     buf.push_block(&eop);

//     println!("Example Exiting...");
// }

fn main() {
    println!("Example Exiting...");
}
