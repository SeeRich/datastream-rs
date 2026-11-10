//! Broadcast throughput benchmark.
//!
//! One producer pushes blocks and fans every block out to N consumer threads. Each consumer
//! reads every byte. `--source` picks where blocks come from:
//!
//! - `pool` (default): pre-built blocks from a rotating pool larger than L3, never written. This
//!   isolates the consumer side: reads come from DRAM and the producer does almost nothing.
//! - `alloc`: the producer allocates a new block and writes every byte, like a source that
//!   produces fresh data.
//! - `recycle`: like `alloc`, but the producer reuses a block's buffer once every consumer is
//!   done with it (via `SharedBlock::try_into_writable`), so steady state allocates nothing.
//!
//! Reported numbers:
//!
//! - `src`: blocks per second leaving the producer
//! - `unique`: distinct bytes per second (src × block size)
//! - `aggregate`: bytes per second summed over all consumers. It can exceed DRAM bandwidth
//!   because followers read blocks that are already in L3
//! - `ceiling` / `eff`: the upper bound and unique as a fraction of it. For `pool` the bound is
//!   one core's read speed (every consumer reads every byte). For `alloc` and `recycle` it is
//!   the producer's speed alone: the same allocate-and-write loop with nothing downstream
//!
//! Run with: `RUSTFLAGS="-C target-cpu=native" cargo run --release --example throughput_monitor`

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod common;

use std::collections::VecDeque;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Source {
    /// Pre-built blocks from a pool larger than L3, never written
    Pool,
    /// Allocate every block and write every byte
    Alloc,
    /// Write every byte into a buffer reused once all consumers are done with it
    Recycle,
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
    /// Where blocks come from
    #[clap(short, long, value_enum, default_value_t = Source::Pool)]
    source: Source,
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
    /// For --source pool: size of the rotating pool in MiB (keep it well above L3 so reads come
    /// from DRAM)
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

/// Writes every word of a block, standing in for a source producing data.
#[inline(never)]
fn fill(block: &mut [u64], seed: u64) {
    for (j, x) in block.iter_mut().enumerate() {
        *x = seed.wrapping_add(j as u64);
    }
}

/// Produces the blocks to push, according to `--source`.
struct Blocks {
    source: Source,
    words: usize,
    pool: Vec<SharedBlock<Block>>,
    /// For `recycle`: every block pushed and not yet reused, oldest first.
    pushed: VecDeque<SharedBlock<Block>>,
    seq: u64,
    allocations: usize,
}

impl Blocks {
    fn new(source: Source, words: usize, pool_bytes: usize) -> Self {
        let pool = if source == Source::Pool {
            common::make_pool(pool_bytes, words * 8)
                .into_iter()
                .map(SharedBlock::new)
                .collect()
        } else {
            Vec::new()
        };
        Self {
            source,
            words,
            pool,
            pushed: VecDeque::new(),
            seq: 0,
            allocations: 0,
        }
    }

    fn allocate(&mut self) -> Block {
        self.allocations += 1;
        let mut block = Vec::with_capacity(self.words);
        let seed = self.seq;
        block.extend((0..self.words as u64).map(|j| seed.wrapping_add(j)));
        block
    }

    fn next(&mut self) -> SharedBlock<Block> {
        self.seq += 1;
        match self.source {
            Source::Pool => self.pool[self.seq as usize % self.pool.len()].clone(),
            Source::Alloc => SharedBlock::new(self.allocate()),
            Source::Recycle => {
                // The oldest block becomes reusable once the ring has overwritten its slot and
                // every consumer is past it, i.e. once ours is the only handle left.
                let reused = self.pushed.pop_front().map(SharedBlock::try_into_writable);
                let block = match reused {
                    Some(Ok(mut buffer)) => {
                        fill(&mut buffer, self.seq);
                        buffer.freeze()
                    }
                    Some(Err(busy)) => {
                        self.pushed.push_front(busy);
                        SharedBlock::new(self.allocate())
                    }
                    None => SharedBlock::new(self.allocate()),
                };
                self.pushed.push_back(block.clone());
                block
            }
        }
    }
}

/// How fast the producer can make blocks with nothing downstream, in GB/s (best of 3). Each
/// block is kept for `HELD` more blocks, about as long as the ring keeps a block when consumers
/// keep up (it frees blocks every 16 pushes once every consumer has passed them).
fn producer_alone(source: Source, words: usize) -> f64 {
    const HELD: usize = 32;
    let count = ((1usize << 30) / (words * 8)).max(4 * HELD);
    let mut best = Duration::MAX;
    for _ in 0..3 {
        let mut blocks = Blocks::new(source, words, 0);
        let mut in_flight = VecDeque::with_capacity(HELD + 1);
        let t = Instant::now();
        for _ in 0..count {
            in_flight.push_back(blocks.next());
            if in_flight.len() > HELD {
                in_flight.pop_front();
            }
        }
        best = best.min(t.elapsed());
    }
    (count * words * 8) as f64 / best.as_secs_f64() / 1e9
}

fn main() {
    let args = Args::parse();
    let words = (args.blocksize / 8).max(1);
    let block_bytes = words * 8;
    let mut blocks = Blocks::new(args.source, words, args.pool_mib << 20);
    let ceiling = match args.source {
        Source::Pool => (!args.noread).then(|| {
            let slices: Vec<&[u64]> = blocks.pool.iter().map(|b| b.as_slice()).collect();
            common::single_core_ceiling(&slices)
        }),
        Source::Alloc | Source::Recycle => Some(producer_alone(args.source, words)),
    };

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
    for _ in 0..args.numblocks {
        source.push_shared(blocks.next());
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
    let source_tag = match args.source {
        Source::Pool => "source=pool".to_string(),
        Source::Alloc => "source=alloc".to_string(),
        Source::Recycle => format!("source=recycle allocations={}", blocks.allocations),
    };
    common::report(
        args.consumers,
        block_bytes,
        args.depth,
        args.numblocks,
        elapsed,
        ceiling,
        &format!(
            "{} {:?} {source_tag}",
            if args.separate {
                "separate"
            } else {
                "broadcast"
            },
            options.wait
        ),
    );
}
