//! Like `stream_minimal`, but runs until Ctrl-C, then calls `finish` so every stage can flush.
//! Run with `RUST_LOG=info`.

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use env_logger::Builder;
use log::info;

use datastream_rs::{DataStream, Emitter, Input, Processor, Upstream};

pub struct PlusX {
    x: u32,
    blocks: usize,
}

impl PlusX {
    fn new(x: u32) -> Self {
        Self { x, blocks: 0 }
    }
}

impl Processor for PlusX {
    type In = u32;
    type Out = u32;

    fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
        self.blocks += 1;
        let mut block = input.into_writable();
        *block += self.x;
        out.emit_writable(block);
    }

    // Called once, after the last block. No per-block EOF checks needed.
    fn finish(&mut self, _out: &mut Emitter<'_, u32>) {
        info!("PlusX({}) - finished after {} blocks", self.x, self.blocks);
    }
}

fn main() {
    Builder::from_default_env().init();

    let ds1 = DataStream::new(PlusX::new(1));
    let ds2 = DataStream::new(PlusX::new(2));
    let ds3 = DataStream::new(PlusX::new(3));
    let ds4 = DataStream::new(PlusX::new(4));
    ds1.connect(&ds2);
    ds2.connect(&ds3);
    ds3.connect(&ds4);

    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || r.store(false, Ordering::SeqCst))
        .expect("Error setting Ctrl-C handler");

    println!("Press Ctrl-C to stop");
    while running.load(Ordering::SeqCst) {
        ds1.push(1);
    }
    ds1.finish();

    info!("stream_continuous exiting...");
}
