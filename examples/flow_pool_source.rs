//! A writing source fed by a `BlockPool` (decision D10, measured on the real pool).
//!
//! Same graph and result line as `flow_throughput --source recycle`: an inlet pushes blocks
//! into one queue and `--consumers` subscriber pipes each read every byte with the shared read
//! kernel. The difference is where the producer's blocks come from: here the inlet is built
//! with `Graph::inlet_with_pool` and the producer fills blocks lent by a `flow::BlockPool`
//! (`Inlet::alloc_blocking`, then `push_shared`), so a block returns to the pool when its last
//! reader drops it. `flow_throughput --source recycle` instead reuses its own blocks in push
//! order once their reference count is back to one, and `--source alloc` allocates each one.
//!
//! E6 measured a mutex free list 19.8% slower than recycling at 4 KiB x 4 and concluded that
//! pools serve device and DMA memory while CPU sources keep recycling (§7 item 2 of
//! docs/ARCHITECTURE_EXPERIMENTS.md). This example measures the pool that was built.
//!
//! Run with: `RUSTFLAGS="-C target-cpu=native" cargo run --release --features flow --example flow_pool_source`

// The library leaves the global allocator to the application (see `throughput_monitor`).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "common/mod.rs"]
mod common;

use std::time::Instant;

use clap::Parser;

use datastream_rs::flow::{
    BlockPool, Buf, Emitter, Graph, Input, Processor, Queue, Runtime, Threads, WaitStrategy,
};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Number of blocks to push
    #[clap(short, long, default_value_t = 1_000_000)]
    numblocks: usize,
    /// Block size in bytes (a multiple of 8)
    #[clap(short, long, default_value_t = 4096)]
    blocksize: usize,
    /// Number of subscriber pipes
    #[clap(short, long, default_value_t = 4)]
    consumers: usize,
    /// The queue's high-water mark in blocks (as `flow_throughput --depth`)
    #[clap(short, long, default_value_t = 1024)]
    depth: usize,
    /// Blocks in the pool; 0 = the queue's slot capacity plus 256
    #[clap(long, default_value_t = 0)]
    pool: usize,
    /// Wake batch of the subscribers (as `flow_throughput --batch`)
    #[clap(long, default_value_t = 64)]
    batch: usize,
    /// Blocks a pipe handles per turn (as `flow_throughput --budget`)
    #[clap(long, default_value_t = 64)]
    budget: usize,
}

struct Reader {
    blocks: usize,
    checksum: u64,
}

impl Processor for Reader {
    type In = Buf;
    type Out = ();

    fn process(&mut self, input: Input<'_, Buf>, _out: &mut Emitter<'_, ()>) {
        self.blocks += 1;
        self.checksum ^= common::sum(input.as_words());
    }
}

/// Writes every word of a block, standing in for a source producing data (as in
/// `flow_throughput`).
#[inline(never)]
fn fill(block: &mut [u64], seed: u64) {
    for (j, x) in block.iter_mut().enumerate() {
        *x = seed.wrapping_add(j as u64);
    }
}

fn main() {
    let args = Args::parse();
    let words = (args.blocksize / 8).max(1);
    let block_bytes = words * 8;
    let wait = WaitStrategy::default();
    let queue = Queue::blocks(args.depth)
        .wake_batch(args.batch)
        .owned_delivery(true);
    let pool_blocks = if args.pool == 0 {
        args.depth.next_power_of_two() + 256
    } else {
        args.pool
    };
    let pool = BlockPool::new(pool_blocks, block_bytes);

    let mut g = Graph::new();
    let inlet = g.inlet_with_pool(pool.clone());
    let q = g.queue(inlet, queue);
    let readers: Vec<_> = (0..args.consumers)
        .map(|_| {
            let r = g.add(Reader {
                blocks: 0,
                checksum: 0,
            });
            g.subscribe(q, r);
            r
        })
        .collect();
    let runtime = Runtime::new().with(Runtime::DEFAULT, Threads::new(wait).budget(args.budget));
    let mut running = g
        .start(&runtime)
        .unwrap_or_else(|e| panic!("graph refused (try a larger --pool): {e}"));
    let mut tx = running.inlet(inlet);
    tx.set_wait(wait);

    let start = Instant::now();
    for seq in 0..args.numblocks as u64 {
        let mut b = tx.alloc_blocking().expect("consumers alive");
        fill(b.as_words_mut(), seq);
        tx.push_shared(b.freeze()).expect("consumers alive");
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
    let ps = pool.stats();
    common::report(
        args.consumers,
        block_bytes,
        args.depth,
        args.numblocks,
        elapsed,
        None,
        &format!(
            "flow exec=threads hwm={}blk {wait:?} source=blockpool pool={pool_blocks} pool_waits={} \
             min_available={} owned=true waits={} wakes={}",
            args.depth, ps.waits, ps.min_available, stats.producer_waits, stats.subscriber_wakes
        )
        .to_lowercase(),
    );
}
