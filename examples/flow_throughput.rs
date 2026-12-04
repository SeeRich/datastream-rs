//! Broadcast throughput through a flowgraph queue (the `flow` counterpart of
//! `throughput_monitor`).
//!
//! An inlet pushes blocks into one queue; `--consumers` subscriber pipes each read every byte
//! with the same read kernel as `throughput_monitor`, on the executor picked by `--exec`. The
//! flags and the result line match `throughput_monitor`, plus:
//!
//! - `--exec threads|tokio`: one thread per pipe, or tasks on a Tokio runtime with one worker
//!   per consumer
//! - `--hwm`: the queue's high-water mark, in blocks (`1024`) or bytes (`4MiB`, `512KiB`);
//!   default `--depth` blocks
//! - `--no-owned`: turn off owned delivery to a single subscriber
//!
//! Run with: `RUSTFLAGS="-C target-cpu=native" cargo run --release --features tokio --example flow_throughput`

// The library leaves the global allocator to the application (see `throughput_monitor`).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "common/mod.rs"]
mod common;

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};

use datastream_rs::flow::{
    Emitter, Graph, Input, Processor, Queue, Runtime, SharedBlock, Threads, Tokio, WaitStrategy,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Exec {
    Threads,
    Tokio,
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
    /// Number of consumer pipes; every block is broadcast to all of them
    #[clap(short, long, default_value_t = 4)]
    consumers: usize,
    /// Queue depth in blocks when --hwm is not given
    #[clap(short, long, default_value_t = 1024)]
    depth: usize,
    /// Where blocks come from
    #[clap(short, long, value_enum, default_value_t = Source::Pool)]
    source: Source,
    /// How idle threads wait (threads executor and the producer; default: the library default)
    #[clap(short, long, value_enum)]
    wait: Option<Wait>,
    /// Wake a parked thread consumer once this many blocks are waiting (the queue's wake batch)
    #[clap(long, default_value_t = 64)]
    batch: usize,
    /// For --wait block: longest a consumer sleeps without a wakeup; for --wait sleep: the nap
    #[clap(long, default_value_t = 1000)]
    sleep_us: u64,
    /// For --source pool: size of the rotating pool in MiB
    #[clap(long, default_value_t = 64)]
    pool_mib: usize,
    /// Skip reading the payload, which measures pure per-block transport overhead
    #[clap(long)]
    noread: bool,
    /// Executor for the consumer pipes
    #[clap(long, value_enum, default_value_t = Exec::Threads)]
    exec: Exec,
    /// Queue high-water mark: blocks (`1024`) or bytes (`4MiB`, `512KiB`, `65536B`)
    #[clap(long)]
    hwm: Option<String>,
    /// Turn off owned delivery when there is a single consumer
    #[clap(long)]
    no_owned: bool,
    /// Input blocks per segment lock in the consumer pipes
    #[clap(long, default_value_t = 64)]
    budget: usize,
    /// For --exec tokio: try_run attempts before an idle task parks
    #[clap(long, default_value_t = 0)]
    spin: u32,
}

type Block = Vec<u64>;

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

/// Produces the blocks to push, according to `--source` (same as `throughput_monitor`).
struct Blocks {
    source: Source,
    words: usize,
    pool: Vec<SharedBlock<Block>>,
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

/// How fast the producer can make blocks with nothing downstream, in GB/s (best of 3).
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

/// `1024` → blocks; `4MiB`, `512KiB`, `65536B` → bytes.
fn parse_hwm(s: &str, depth: usize) -> (Queue, String) {
    let lower = s.trim().to_ascii_lowercase();
    let bytes = [("mib", 1usize << 20), ("kib", 1 << 10), ("b", 1)]
        .iter()
        .find_map(|(suffix, unit)| {
            lower
                .strip_suffix(suffix)
                .and_then(|n| n.trim().parse::<usize>().ok())
                .map(|n| n * unit)
        });
    match bytes {
        Some(b) => (Queue::bytes(b), format!("{b}B")),
        None => {
            let n = lower.parse::<usize>().unwrap_or(depth);
            (Queue::blocks(n), format!("{n}blk"))
        }
    }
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
    let wait = match args.wait {
        None => WaitStrategy::default(),
        Some(Wait::Spin) => WaitStrategy::Spin,
        Some(Wait::Yield) => WaitStrategy::Yield,
        Some(Wait::Block) => WaitStrategy::Block {
            batch: args.batch,
            timeout: nap,
        },
        Some(Wait::Sleep) => WaitStrategy::Sleep(nap),
    };
    let (queue, hwm_tag) = match &args.hwm {
        Some(s) => parse_hwm(s, args.depth),
        None => (Queue::blocks(args.depth), format!("{}blk", args.depth)),
    };
    let queue = queue.wake_batch(args.batch).owned_delivery(!args.no_owned);
    let depth = match queue.hwm {
        datastream_rs::flow::Hwm::Blocks(n) => n,
        datastream_rs::flow::Hwm::Bytes(b) => (b / block_bytes).max(1),
    };

    let mut g = Graph::new();
    let inlet = g.inlet::<Block>();
    let q = g.queue(inlet, queue);
    let readers: Vec<_> = (0..args.consumers)
        .map(|_| {
            let r = g.add(Reader {
                read: !args.noread,
                blocks: 0,
                checksum: 0,
            });
            g.subscribe(q, r);
            r
        })
        .collect();

    // Keep the Tokio runtime alive until the graph has finished.
    let tokio_rt;
    let runtime = match args.exec {
        Exec::Threads => {
            Runtime::new().with(Runtime::DEFAULT, Threads::new(wait).budget(args.budget))
        }
        Exec::Tokio => {
            tokio_rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(args.consumers.max(1))
                .enable_all()
                .build()
                .expect("tokio runtime");
            Runtime::new().with(
                Runtime::DEFAULT,
                Tokio::new(tokio_rt.handle().clone())
                    .budget(args.budget)
                    .spin(args.spin),
            )
        }
    };
    let mut running = g.start(&runtime).expect("valid graph");
    let mut tx = running.inlet(inlet);
    tx.set_wait(wait);

    let start = Instant::now();
    for _ in 0..args.numblocks {
        tx.push_shared(blocks.next()).expect("consumers alive");
    }
    tx.close().expect("close");
    let mut report = running.wait().expect("graph result");
    let elapsed = start.elapsed();

    for r in readers {
        let r = report.take(r).expect("reader state");
        assert_eq!(r.blocks, args.numblocks, "a consumer missed blocks");
        std::hint::black_box(r.checksum);
    }
    let stats = report.queue(q).expect("queue stats");
    let source_tag = match args.source {
        Source::Pool => "source=pool".to_string(),
        Source::Alloc => "source=alloc".to_string(),
        Source::Recycle => format!("source=recycle allocations={}", blocks.allocations),
    };
    common::report(
        args.consumers,
        block_bytes,
        depth,
        args.numblocks,
        elapsed,
        ceiling,
        &format!(
            "flow exec={:?} hwm={hwm_tag} {wait:?} {source_tag} owned={} waits={} wakes={}",
            args.exec, !args.no_owned, stats.producer_waits, stats.subscriber_wakes
        )
        .to_lowercase(),
    );
}
