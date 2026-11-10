//! Per-stage overhead of a synchronous (single-threaded) chain of pass-through stages.
//!
//! Run with: `cargo run --release --example chain_overhead -- --stages 8`

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::Instant;

use clap::Parser;

use datastream_rs::{DataStream, Emitter, Input, Processor, SharedBlock, Upstream};

#[derive(Parser, Debug)]
struct Args {
    /// Number of chained stages
    #[clap(short, long, default_value_t = 8)]
    stages: usize,
    /// Number of blocks to push
    #[clap(short, long, default_value_t = 5_000_000)]
    numblocks: usize,
}

struct Forward;

impl Processor for Forward {
    type In = u64;
    type Out = u64;

    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.forward(input);
    }
}

fn main() {
    let args = Args::parse();
    let stages: Vec<_> = (0..args.stages).map(|_| DataStream::new(Forward)).collect();
    for pair in stages.windows(2) {
        pair[0].connect(&pair[1]);
    }

    let block = SharedBlock::new(0u64);
    let start = Instant::now();
    for _ in 0..args.numblocks {
        stages[0].push_shared(block.clone());
    }
    let ns = start.elapsed().as_nanos() as f64 / (args.numblocks * args.stages) as f64;
    println!("stages={:<2} {ns:6.1} ns/block/stage", args.stages);
}
