use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use env_logger::Builder;
use parking_lot::Mutex;

use datastream_rs::{
    datablock::{DataBlockEvent, SharedBlock},
    datastream::{
        connect, DataBlockProcessable, DataBlockStreamable, DataStream, DataStreamThreadedBuffer,
    },
    utilities,
};

/// Example program used to measure datastream throughput
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// The number of blocks to process
    #[clap(short, long, default_value_t = 10000000)]
    numblocks: usize,
    /// The number of elements to process in each block
    #[clap(short, long, default_value_t = 16384)]
    blocksize: usize,
}

type Input = Vec<u8>;
type Output = Vec<u8>;

pub struct ReadOnlyDataStream {
    throughput_blocks: usize,
}

impl DataBlockProcessable<Input, Output> for ReadOnlyDataStream {
    fn process_block(&mut self, sb: &SharedBlock<Input>) -> SharedBlock<Output> {
        if sb.is_eof() || !sb.has_data() {
            return sb.clone();
        }

        self.throughput_blocks += 1;

        sb.clone()
    }
}

impl ReadOnlyDataStream {
    fn create() -> Arc<Mutex<dyn DataBlockProcessable<Input, Output>>> {
        Arc::new(Mutex::new(ReadOnlyDataStream {
            throughput_blocks: 0,
        }))
    }
}

pub struct ThroughputMonitor {
    throughput_blocks: usize,
    throughput_bytes: usize,
    start_time: Instant,
}

impl DataBlockProcessable<Input, Output> for ThroughputMonitor {
    fn process_block(&mut self, sb: &SharedBlock<Input>) -> SharedBlock<Output> {
        if sb.is_eof() || !sb.has_data() {
            return sb.clone();
        }

        self.throughput_blocks += 1;

        let data = sb.read();
        let val = data.data.as_ref().unwrap();
        self.throughput_bytes += val.len();

        self.process_throughput();

        sb.clone()
    }
}

impl ThroughputMonitor {
    fn create() -> Arc<Mutex<dyn DataBlockProcessable<Input, Output>>> {
        Arc::new(Mutex::new(ThroughputMonitor {
            throughput_blocks: 0,
            throughput_bytes: 0,
            start_time: Instant::now(),
        }))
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
    // Setup logging
    Builder::from_default_env().init();

    // Parse args
    let args = Args::parse();
    let num_blocks = args.numblocks;
    let num_elements = args.blocksize;

    log::info!(
        "Processing {} blocks of {} elements",
        num_blocks,
        num_elements
    );

    // Create parent datastream
    let input = DataStream::new(ReadOnlyDataStream::create());

    // Add a thread buffer directly after input
    let mut buf1 = DataStreamThreadedBuffer::new(input.clone(), 500);

    // Create a chain of datastreams
    let mut ds = connect(&mut buf1, DataStream::new(ReadOnlyDataStream::create()));
    ds = connect(&mut ds, DataStream::new(ReadOnlyDataStream::create()));
    ds = connect(&mut ds, DataStream::new(ReadOnlyDataStream::create()));

    // Add a another thread buffer
    let mut buf2 = DataStreamThreadedBuffer::new(ds.clone(), 500);

    // Create a chain of datastreams
    ds = connect(&mut buf2, DataStream::new(ReadOnlyDataStream::create()));
    ds = connect(&mut ds, DataStream::new(ReadOnlyDataStream::create()));
    ds = connect(&mut ds, DataStream::new(ReadOnlyDataStream::create()));

    // Connect throughput monitor
    connect(&mut ds, DataStream::new(ThroughputMonitor::create()));

    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || {
        r.store(false, Ordering::SeqCst);
    })
    .expect("Error setting Ctrl-C handler");

    println!("Press Ctrl-C to stop");
    // Create a new block and push it into the thread buffer
    let vec = vec![1u8; num_elements];
    let db = SharedBlock::<Vec<u8>>::new(vec);
    for _ in 1..=num_blocks {
        if !running.load(Ordering::SeqCst) {
            break;
        }
        input.push_block(&db);
    }

    // Push a end of processing block into the thread buffer
    input.push_block(&SharedBlock::new_event(DataBlockEvent::Eof));

    // Wait for the thread buffer to finish processing
    buf1.join();
    buf2.join();

    println!("Example Exiting...");
}
