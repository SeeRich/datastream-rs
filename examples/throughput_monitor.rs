//! Broadcast throughput benchmark.
//!
//! One producer pushes blocks from a rotating pool (larger than L3) and fans every block out to N
//! consumer threads. Each consumer reads every byte. Reported numbers:
//!
//! - `src`: blocks per second leaving the producer
//! - `unique`: distinct bytes per second (src × block size). This is the number to compare
//!   against the DRAM roofline
//! - `aggregate`: bytes per second summed over all consumers. It can exceed DRAM bandwidth
//!   because followers read blocks the first consumer already pulled into L3
//! - `eff`: unique / single-core read ceiling. With broadcast every consumer reads every byte,
//!   so one core's read speed is the upper bound
//!
//! Run with: `RUSTFLAGS="-C target-cpu=native" cargo run --release --example throughput_monitor`
mod common;

use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};

use datastream_rs::{
    BufferOptions, DataStream, Emitter, Input, Processor, SharedBlock, ThreadedBuffer, Upstream,
    WaitStrategy,
};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Wait {
    Spin,
    Yield,
    Block,
    Sleep,
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Number of blocks to push
    #[clap(short, long, default_value_t = 1_000_000)]
    numblocks: usize,
    /// Block size in bytes (rounded down to a multiple of 8)
    #[clap(short, long, default_value_t = 4096)]
    blocksize: usize,
    /// Number of consumer threads; every block is broadcast to all of them
    #[clap(short, long, default_value_t = 4)]
    consumers: usize,
    /// Buffer depth, in blocks (rounded up to a power of two)
    #[clap(short, long, default_value_t = 1024)]
    depth: usize,
    /// How idle threads wait (default: the library default)
    #[clap(short, long, value_enum)]
    wait: Option<Wait>,
    /// For --wait block: wake a sleeping consumer once this many blocks are waiting for it
    #[clap(long, default_value_t = 64)]
    batch: usize,
    /// For --wait block: longest a consumer sleeps without a wakeup; for --wait sleep: the nap length
    #[clap(long, default_value_t = 1000)]
    sleep_us: u64,
    /// Give each consumer its own buffer instead of sharing one broadcast ring
    #[clap(long)]
    separate: bool,
    /// Size of the rotating block pool in MiB (keep it well above L3 so reads come from DRAM)
    #[clap(long, default_value_t = 64)]
    pool_mib: usize,
    /// Skip reading the payload, which measures pure per-block transport overhead
    #[clap(long)]
    noread: bool,
}

type Block = Vec<u64>;

struct Forward;

impl Processor for Forward {
    type In = Block;
    type Out = Block;

    fn process(&mut self, input: Input<'_, Block>, out: &mut Emitter<'_, Block>) {
        out.forward(input);
    }
}

struct Reader {
    read: bool,
    blocks: usize,
    checksum: u64,
}

impl Processor for Reader {
    type In = Block;
    type Out = ();

    fn process(&mut self, input: Input<'_, Block>, _out: &mut Emitter<'_, ()>) {
        self.blocks += 1;
        if self.read {
            self.checksum ^= common::sum(&input);
        }
    }
}

fn main() {
    let args = Args::parse();
    let pool: Vec<SharedBlock<Block>> = common::make_pool(args.pool_mib << 20, args.blocksize)
        .into_iter()
        .map(SharedBlock::new)
        .collect();
    let block_bytes = pool[0].len() * 8;
    let ceiling = (!args.noread).then(|| {
        let slices: Vec<&[u64]> = pool.iter().map(|b| b.as_slice()).collect();
        common::single_core_ceiling(&slices)
    });

    let nap = Duration::from_micros(args.sleep_us);
    let options = BufferOptions {
        depth: args.depth,
        wait: match args.wait {
            None => WaitStrategy::default(),
            Some(Wait::Spin) => WaitStrategy::Spin,
            Some(Wait::Yield) => WaitStrategy::Yield,
            Some(Wait::Block) => WaitStrategy::Block {
                batch: args.batch,
                timeout: nap,
            },
            Some(Wait::Sleep) => WaitStrategy::Sleep(nap),
        },
    };

    let source = DataStream::new(Forward);
    let buffers = if args.separate {
        (0..args.consumers)
            .map(|_| ThreadedBuffer::with_options(&source, options))
            .collect()
    } else {
        ThreadedBuffer::broadcast(&source, args.consumers, options)
    };
    let mut readers = Vec::new();
    for buffer in &buffers {
        let reader = DataStream::new(Reader {
            read: !args.noread,
            blocks: 0,
            checksum: 0,
        });
        buffer.connect(&reader);
        readers.push(reader);
    }

    let start = Instant::now();
    for i in 0..args.numblocks {
        source.push_shared(pool[i % pool.len()].clone());
    }
    source.finish();
    for buffer in &buffers {
        buffer.join();
    }
    let elapsed = start.elapsed();

    for reader in &readers {
        let r = reader.processor();
        assert_eq!(r.blocks, args.numblocks, "a consumer missed blocks");
        std::hint::black_box(r.checksum);
    }
    common::report(
        args.consumers,
        block_bytes,
        args.depth,
        args.numblocks,
        elapsed,
        ceiling,
        &format!(
            "{} {:?}",
            if args.separate {
                "separate"
            } else {
                "broadcast"
            },
            options.wait
        ),
    );
}
