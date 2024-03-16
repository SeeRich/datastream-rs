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
    /// The number of cores to fan out blocks to
    #[clap(short, long, default_value_t = 4)]
    numcores: usize,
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
    total_bytes: usize,
    start_time: Instant,
}

impl DataBlockProcessable<Input, Output> for ThroughputMonitor {
    fn process_block(&mut self, sb: &SharedBlock<Input>) -> SharedBlock<Output> {
        if sb.is_eof() || !sb.has_data() {
            return sb.clone();
        }

        self.throughput_blocks += 1;

        if let Some(data) = sb.data() {
            self.throughput_bytes += data.len();
            self.total_bytes += data.len();
        }

        self.process_throughput();

        sb.clone()
    }
}

impl ThroughputMonitor {
    fn create() -> Arc<Mutex<ThroughputMonitor>> {
        Arc::new(Mutex::new(ThroughputMonitor {
            throughput_blocks: 0,
            throughput_bytes: 0,
            total_bytes: 0,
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

    pub fn throughput(&self) -> usize {
        self.total_bytes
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
    let num_cores = args.numcores;

    log::info!(
        "Processing {} blocks of {} elements with {}/{} cores",
        num_blocks,
        num_elements,
        num_cores,
        num_cpus::get()
    );

    // Create parent datastream
    let input = DataStream::new(ReadOnlyDataStream::create());

    // Now add a few (threaded) branches off the serial datastreams
    let mut throughput_monitors = Vec::new();
    // Vector for storing threaded buffers
    let mut thread_buffers = Vec::new();
    for _ in 1..=num_cores {
        let mut parallel_buf = DataStreamThreadedBuffer::new(input.clone(), 1000);
        thread_buffers.push(parallel_buf.clone());
        // Connect a throughput monitor and store in vec
        let tpm = ThroughputMonitor::create();
        throughput_monitors.push(tpm.clone());
        let _ = connect(&mut parallel_buf, DataStream::new(tpm.clone()));
    }

    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || {
        r.store(false, Ordering::SeqCst);
    })
    .expect("Error setting Ctrl-C handler");

    log::info!("Starting to push blocks...");
    println!("Press Ctrl-C to stop");
    // Create a new block and push it into the thread buffer
    let vec = vec![1u8; num_elements];
    let db = SharedBlock::<Vec<u8>>::new(vec);

    let start_time = Instant::now();
    for _ in 1..=num_blocks {
        if !running.load(Ordering::SeqCst) {
            break;
        }
        input.push_block(&db);
    }

    log::info!("Finished pushing blocks, pushing EOF...");

    // Push a end of processing block into the thread buffer
    input.push_block(&SharedBlock::new_event(DataBlockEvent::Eof));

    // Wait for the thread buffers to finish processing
    for tb in thread_buffers {
        tb.join();
    }

    // Calculate the final throughput
    let mut total_throughput = 0;
    for tpm in throughput_monitors {
        total_throughput += tpm.lock().throughput();
    }

    // Calculate total throughput per second
    let elapsed = start_time.elapsed().as_secs_f64();
    let throughput_per_s = total_throughput as f64 / elapsed;
    println!(
        "Total throughput: {}",
        utilities::pretty_bytes(throughput_per_s)
    );

    println!("Example Exiting...");
}
