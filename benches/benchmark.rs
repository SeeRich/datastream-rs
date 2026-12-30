//! Measures what the library itself costs. The C++ library has the same benchmark.
//!
//!     cargo bench -- [--quick] [filter]
//!
//! Each line shows the median of several runs and, in brackets, the slowest and the fastest.

use std::sync::mpsc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use datastream_rs::{sink, Block, Flow, Output, Pipeline, Queue, Result, Source, Stage};

type Words = Vec<u64>;

struct Config {
    rounds: usize,
    duration: Duration,
    filter: String,
}

/// Runs a measurement a few times and prints a line.
fn report(config: &Config, name: &str, unit: &str, measure: impl Fn() -> f64) {
    if !name.contains(&config.filter) {
        return;
    }
    let mut results: Vec<f64> = (0..config.rounds).map(|_| measure()).collect();
    results.sort_by(f64::total_cmp);
    let (low, high) = (results[0], results[results.len() - 1]);
    let median = results[results.len() / 2];
    println!("{name:<44} {median:9.2} {unit:<9} [{low:.2} .. {high:.2}]");
}

/// Pushes the same few blocks over and over, so that only the transport costs anything.
struct Resend {
    blocks: Vec<Block<Words>>,
    blocks_per_call: usize,
    next: usize,
}

impl Resend {
    fn new(bytes: usize, blocks_per_call: usize) -> Self {
        Self {
            blocks: (0..64).map(|_| Block::new(vec![1; bytes / 8])).collect(),
            blocks_per_call,
            next: 0,
        }
    }
}

impl Source for Resend {
    type Out = Words;

    fn produce(&mut self, out: &mut Output<Words>) -> Result<Flow> {
        for _ in 0..self.blocks_per_call {
            out.push(self.blocks[self.next % self.blocks.len()].clone());
            self.next += 1;
        }
        Ok(Flow::Continue)
    }
}

/// Allocates and fills every block, like a source that reads from a device.
struct Fill {
    bytes: usize,
    next: u64,
}

impl Source for Fill {
    type Out = Words;

    fn produce(&mut self, out: &mut Output<Words>) -> Result<Flow> {
        self.next += 1;
        out.push(vec![self.next; self.bytes / 8]);
        Ok(Flow::Continue)
    }
}

struct Forward;

impl Stage for Forward {
    type In = Words;
    type Out = Words;

    fn process(&mut self, block: Block<Words>, out: &mut Output<Words>) -> Result {
        out.push(block);
        Ok(())
    }
}

/// Reads every word of a block, or only its size.
struct Read {
    payload: bool,
    sum: u64,
}

impl Stage for Read {
    type In = Words;
    type Out = ();

    fn process(&mut self, block: Block<Words>, _: &mut Output<()>) -> Result {
        self.sum = self.sum.wrapping_add(match self.payload {
            true => block.iter().fold(0, |sum, x| sum.wrapping_add(*x)),
            false => block.len() as u64,
        });
        Ok(())
    }
}

/// Changes every word of a block.
struct Increment;

impl Stage for Increment {
    type In = Words;
    type Out = Words;

    fn process(&mut self, mut block: Block<Words>, out: &mut Output<Words>) -> Result {
        block.make_mut().iter_mut().for_each(|x| *x += 1);
        out.push(block);
        Ok(())
    }
}

/// Runs a pipeline for a while and returns how many blocks per second its first node pushed.
fn blocks_per_second(config: &Config, pipeline: &Pipeline) -> f64 {
    pipeline.start();
    sleep(config.duration / 5);
    let start = Instant::now();
    let before = pipeline.snapshot().nodes[0].blocks_out;
    sleep(config.duration);
    let blocks = pipeline.snapshot().nodes[0].blocks_out - before;
    let rate = blocks as f64 / start.elapsed().as_secs_f64();
    pipeline.stop();
    pipeline.wait().unwrap();
    rate
}

/// One source and `consumers` sinks, each on its own thread.
fn fan_out(
    config: &Config,
    source: impl Source<Out = Words>,
    consumers: usize,
    payload: bool,
) -> f64 {
    let pipeline = Pipeline::new();
    let source = pipeline.source("source", source);
    for _ in 0..consumers {
        let read = pipeline.stage("sink", Read { payload, sum: 0 });
        pipeline.connect(&source, &read).unwrap();
    }
    let rate = blocks_per_second(config, &pipeline);
    std::hint::black_box(&pipeline);
    rate
}

/// A chain of forwarding stages, inline or each on its own thread.
fn chain(config: &Config, length: usize, inline: bool) -> f64 {
    let pipeline = Pipeline::new();
    let source = pipeline.source("source", Resend::new(64, 1));
    let mut previous = pipeline.inline_stage("first", Forward);
    pipeline.connect(&source, &previous).unwrap();
    for _ in 0..length {
        let next = match inline {
            true => pipeline.inline_stage("stage", Forward),
            false => pipeline.stage("stage", Forward),
        };
        pipeline.connect(&previous, &next).unwrap();
        previous = next;
    }
    blocks_per_second(config, &pipeline)
}

/// The time from pushing a block into an idle pipeline until a stage on another thread has it.
fn wake_up_microseconds(config: &Config) -> f64 {
    let pipeline = Pipeline::new();
    let input = pipeline.inlet::<Instant>("in");
    let (delays, received) = mpsc::channel();
    let sink = pipeline.stage(
        "sink",
        sink(move |sent: Block<Instant>| Ok(delays.send(sent.elapsed().as_secs_f64() * 1e6)?)),
    );
    pipeline.connect(&input, &sink).unwrap();
    pipeline.start();
    let start = Instant::now();
    while start.elapsed() < config.duration {
        sleep(Duration::from_micros(500));
        input.push(Instant::now()).unwrap();
    }
    drop(input);
    pipeline.wait().unwrap();
    let mut delays: Vec<f64> = received.try_iter().collect();
    delays.sort_by(f64::total_cmp);
    delays[delays.len() / 2]
}

/// The time to insert a stage into a pipeline running at full speed and remove it again.
fn edit_microseconds(config: &Config, inline: bool) -> f64 {
    let pipeline = Pipeline::new();
    let source = pipeline.source("source", Resend::new(64, 1));
    let read = Read {
        payload: false,
        sum: 0,
    };
    let sink = pipeline.stage("sink", read);
    pipeline
        .connect_with(&source, &sink, Queue::default())
        .unwrap();
    pipeline.start();
    let mut edits = 0;
    let start = Instant::now();
    while start.elapsed() < config.duration {
        let stage = match inline {
            true => pipeline.inline_stage("stage", Forward),
            false => pipeline.stage("stage", Forward),
        };
        pipeline.insert(&source, &stage, &sink).unwrap();
        pipeline.remove(&stage).unwrap();
        edits += 2;
    }
    start.elapsed().as_secs_f64() * 1e6 / f64::from(edits)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // `cargo bench` adds `--bench`. `cargo test` does not, and only wants to see that this runs.
    let quick = args.iter().any(|arg| arg == "--quick") || !args.iter().any(|arg| arg == "--bench");
    let filter = args.into_iter().find(|arg| !arg.starts_with("--"));
    let config = Config {
        rounds: if quick { 1 } else { 5 },
        duration: Duration::from_millis(if quick { 20 } else { 300 }),
        filter: filter.unwrap_or_default(),
    };
    let config = &config;
    let gb = |blocks: f64, kib: usize| blocks * (kib * 1024) as f64 / 1e9;

    for consumers in [1, 4, 8] {
        for per_call in [1, 16] {
            let name = format!("transport x{per_call}, {consumers} consumers");
            report(config, &name, "Mblock/s", || {
                fan_out(config, Resend::new(64, per_call), consumers, false) / 1e6
            });
        }
    }
    for kib in [4, 64] {
        for consumers in [1, 4, 8] {
            report(
                config,
                &format!("read {kib} KiB, {consumers} consumers"),
                "GB/s",
                || {
                    gb(
                        fan_out(config, Resend::new(kib * 1024, 1), consumers, true),
                        kib,
                    )
                },
            );
        }
    }
    for kib in [4, 64] {
        for consumers in [1, 4] {
            let name = format!("write and read {kib} KiB, {consumers} consumers");
            report(config, &name, "GB/s", || {
                let source = Fill {
                    bytes: kib * 1024,
                    next: 0,
                };
                gb(fan_out(config, source, consumers, true), kib)
            });
        }
    }
    for kib in [4, 64] {
        let name = format!("write, change on another thread {kib} KiB");
        report(config, &name, "GB/s", || {
            let pipeline = Pipeline::new();
            let source = Fill {
                bytes: kib * 1024,
                next: 0,
            };
            let source = pipeline.source("source", source);
            let change = pipeline.stage("change", Increment);
            pipeline.connect(&source, &change).unwrap();
            gb(blocks_per_second(config, &pipeline), kib)
        });
    }
    report(config, "one more inline stage", "ns", || {
        (1e9 / chain(config, 16, true) - 1e9 / chain(config, 0, true)) / 16.0
    });
    report(config, "chain of 4 threaded stages", "Mblock/s", || {
        chain(config, 4, false) / 1e6
    });
    report(config, "wake a sleeping stage", "us", || {
        wake_up_microseconds(config)
    });
    report(config, "one edit, inline stage", "us", || {
        edit_microseconds(config, true)
    });
    report(config, "one edit, threaded stage", "us", || {
        edit_microseconds(config, false)
    });
}
