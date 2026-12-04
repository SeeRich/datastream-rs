//! Per-stage overhead of fused synchronous stages in a flowgraph (the `flow` counterpart of
//! `chain_overhead`): an inlet feeding `--stages` pass-through stages, all running inline on
//! the pushing thread under one segment lock per `--batch` blocks.
//!
//! With `--head sync` or `--head async` the stages run in a pipe instead: inlet -> queue ->
//! a pass-through head (a sync subscription, or an async processor whose `process` completes
//! at once) -> `--stages - 1` fused pass-through stages, on a thread of their own. The time is
//! then end to end (until the pipe has finished), per block and stage as before.
//!
//! Run with: `cargo run --release --features flow --example flow_chain -- --stages 8`
//! (`-- --stages 8 --head async` for the async head driver).

// The library leaves the global allocator to the application (see `chain_overhead`).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::Instant;

use clap::Parser;

use datastream_rs::flow::{Emitter, Graph, Input, Processor, Runtime, SharedBlock};

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum Head {
    /// Every stage inline on the pushing thread (the default).
    Inline,
    /// inlet -> queue -> sync pass-through head -> fused stages.
    Sync,
    /// inlet -> queue -> async pass-through head -> fused stages.
    Async,
}

#[derive(Parser, Debug)]
struct Args {
    /// Number of fused stages
    #[clap(short, long, default_value_t = 8)]
    stages: usize,
    /// Number of blocks to push
    #[clap(short, long, default_value_t = 5_000_000)]
    numblocks: usize,
    /// Blocks per inlet push (one segment lock each); 1 pushes block by block like
    /// `chain_overhead`
    #[clap(short, long, default_value_t = 64)]
    batch: usize,
    /// What heads the stages: inline after the inlet, or a queue subscription (sync or async)
    #[clap(long, value_enum, default_value_t = Head::Inline)]
    head: Head,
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
    let stages = args.stages.max(1);
    let batch = args.batch.max(1);
    if args.head != Head::Inline {
        return piped::run(&args, stages, batch);
    }

    // The block every push clones. Allocated before the graph so that its place on the heap does
    // not depend on the graph's allocations: placed just after them, one spot (identical code,
    // reached by spelling the arguments differently) ran the 8-stage chain 25% slower.
    let block = SharedBlock::new(0u64);
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let mut prev = g.add(Forward);
    g.connect(inlet, prev);
    for _ in 1..stages {
        let next = g.add(Forward);
        g.connect(prev, next);
        prev = next;
    }
    let mut running = g.start(&Runtime::new()).expect("valid graph");
    let mut tx = running.inlet(inlet);

    let start = Instant::now();
    let mut left = args.numblocks;
    while left > 0 {
        let n = left.min(batch);
        if n == 1 {
            tx.push_shared(block.clone()).expect("open");
        } else {
            tx.push_shared_batch(std::iter::repeat_n(block.clone(), n))
                .expect("open");
        }
        left -= n;
    }
    let elapsed = start.elapsed();
    tx.close().expect("close");
    running.wait().expect("graph result");

    let ns = elapsed.as_nanos() as f64 / (args.numblocks.max(1) * stages) as f64;
    println!("stages={stages:<2} {ns:6.1} ns/block/stage batch={batch} flow");
}

/// The `--head sync|async` modes, in a module of their own (and so, in practice, a codegen unit
/// of their own): the inline mode's code and its layout stay as they were.
mod piped {
    use std::time::Instant;

    use datastream_rs::flow::{
        AsyncEmitter, AsyncProcessor, ByteLen, Emitter, Graph, Input, Processor, Queue, Reason,
        Runtime, SharedBlock,
    };

    use super::{Args, Head};

    /// The payload of the piped modes: a `u64` in a newtype of its own, so that none of their
    /// code shares an instantiation with the inline mode's `u64` stages (a shared
    /// `Emitter<u64>::forward` changed LLVM's inlining there and cost the inline mode 1.3 ns per
    /// stage).
    #[derive(Clone, Copy)]
    #[repr(transparent)]
    struct Word(u64);

    impl ByteLen for Word {
        fn byte_len(&self) -> usize {
            8
        }
    }

    struct PipeForward;

    impl Processor for PipeForward {
        type In = Word;
        type Out = Word;

        fn process(&mut self, input: Input<'_, Word>, out: &mut Emitter<'_, Word>) {
            out.forward(input);
        }
    }

    struct AsyncForward;

    impl AsyncProcessor for AsyncForward {
        type In = Word;
        type Out = Word;

        async fn process(
            &mut self,
            input: Input<'_, Word>,
            out: &mut AsyncEmitter<Word>,
        ) -> Result<(), Reason> {
            out.forward(input);
            Ok(())
        }
    }

    /// `--head sync|async`: the stages in a pipe behind a queue, timed end to end.
    pub(crate) fn run(args: &Args, stages: usize, batch: usize) {
        // Allocated before the graph, as in the inline mode.
        let block = SharedBlock::new(Word(0));
        let mut g = Graph::new();
        let inlet = g.inlet::<Word>();
        let q = g.queue(inlet, Queue::default());
        let mut prev = match args.head {
            Head::Sync => {
                let head = g.add(PipeForward);
                g.subscribe(q, head);
                Tail::Sync(head)
            }
            _ => {
                let head = g.add_async(AsyncForward);
                g.subscribe(q, head);
                Tail::Async(head)
            }
        };
        for _ in 1..stages {
            let next = g.add(PipeForward);
            match prev {
                Tail::Sync(p) => g.connect(p, next),
                Tail::Async(p) => g.connect(p, next),
            };
            prev = Tail::Sync(next);
        }
        let mut running = g.start(&Runtime::new()).expect("valid graph");
        let mut tx = running.inlet(inlet);

        let start = Instant::now();
        let mut left = args.numblocks;
        while left > 0 {
            let n = left.min(batch);
            if n == 1 {
                tx.push_shared(block.clone()).expect("open");
            } else {
                tx.push_shared_batch(std::iter::repeat_n(block.clone(), n))
                    .expect("open");
            }
            left -= n;
        }
        tx.close().expect("close");
        running.wait().expect("graph result");
        let elapsed = start.elapsed();

        let ns = elapsed.as_nanos() as f64 / (args.numblocks.max(1) * stages) as f64;
        let head = match args.head {
            Head::Sync => "sync",
            _ => "async",
        };
        println!("stages={stages:<2} {ns:6.1} ns/block/stage batch={batch} flow head={head}");
    }

    #[derive(Clone, Copy)]
    enum Tail {
        Sync(datastream_rs::flow::NodeRef<PipeForward>),
        Async(datastream_rs::flow::AsyncRef<AsyncForward>),
    }
}
