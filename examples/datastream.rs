use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datastream_rs::{
    datastream::{
        DataBlock, DataBlockConnectable, DataBlockProcessable, DataBlockStreamable, DataStream,
        DataStreamThreadedBuffer, NullBlock, WritableDataBlock,
    },
    utilities,
};

pub struct ReadOnlyDataStream {
    throughput_blocks: usize,
}

impl DataBlockProcessable for ReadOnlyDataStream {
    fn process_block(&mut self, db: &DataBlock) -> Option<DataBlock> {
        if db.is_end_of_processing() {
            return None;
        }

        if let Some(&ref _data) = db.get_as::<Vec<u8>>() {
            self.throughput_blocks += 1;
        }

        return Some(db.clone());
    }
}

impl ReadOnlyDataStream {
    fn new() -> Arc<Mutex<dyn DataBlockProcessable>> {
        return Arc::new(Mutex::new(ReadOnlyDataStream {
            throughput_blocks: 0,
        }));
    }
}

pub struct ThroughputMonitor {
    throughput_blocks: usize,
    throughput_bytes: usize,
    start_time: Instant,
}

impl DataBlockProcessable for ThroughputMonitor {
    fn process_block(&mut self, db: &DataBlock) -> Option<DataBlock> {
        if db.is_end_of_processing() {
            return None;
        }

        self.throughput_blocks += 1;

        if let Some(&ref data) = db.get_as::<Vec<u8>>() {
            self.throughput_bytes += data.len();
        }

        self.process_throughput();

        return None;
    }
}

impl ThroughputMonitor {
    fn new() -> Arc<Mutex<dyn DataBlockProcessable>> {
        return Arc::new(Mutex::new(ThroughputMonitor {
            throughput_blocks: 0,
            throughput_bytes: 0,
            start_time: Instant::now(),
        }));
    }

    fn process_throughput(&mut self) {
        let elapsed = self.start_time.elapsed();
        if elapsed > Duration::from_millis(1000) {
            println!("{}", utilities::pretty_bytes(self.throughput_bytes as f64));
            self.start_time = Instant::now();
            self.throughput_bytes = 0;
        }
    }
}

impl Drop for ThroughputMonitor {
    fn drop(&mut self) {
        println!(
            "ThroughputMonitor - processed {} blocks",
            self.throughput_blocks
        );
    }
}

fn main() {
    let num_streams = 30;
    let num_blocks = 10000000;

    let mut buf = DataStreamThreadedBuffer::new(100);
    let mut ds = buf.connect(DataStream::new(ReadOnlyDataStream::new()));
    for _ in 1..=num_streams - 1 {
        ds = DataStream::connect(&mut ds, DataStream::new(ReadOnlyDataStream::new()));
    }

    // Connect throughput monitor
    DataStream::connect(&mut ds, DataStream::new(ThroughputMonitor::new()));

    for _ in 1..=num_blocks {
        let vec = vec![1u8; 16384];
        // Create a new writable block and push it into the thread buffer
        let mut wb = WritableDataBlock::new();
        wb.set_data(vec);
        buf.push_block(&wb.get_as_data_block::<Vec<u8>>());
    }

    // Push a end of processing block into the thread buffer
    let mut eop = WritableDataBlock::new();
    eop.set_end_of_processing(true);
    buf.push_block(&eop.get_as_data_block::<NullBlock>());

    println!("Program Exiting...");
}
