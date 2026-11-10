//! A chain of four stages, each adding a constant. Run with `RUST_LOG=info`.

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use env_logger::Builder;
use log::info;

use datastream_rs::{DataStream, Emitter, Input, Processor, Upstream};

pub struct PlusX(u32);

impl Processor for PlusX {
    type In = u32;
    type Out = u32;

    fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
        let mut block = input.into_writable(); // zero-copy: this stage is the only holder
        info!("PlusX({}) - input: {}", self.0, *block);
        *block += self.0;
        out.emit_writable(block);
    }
}

fn main() {
    Builder::from_default_env().init();

    let ds1 = DataStream::new(PlusX(1));
    let ds2 = DataStream::new(PlusX(2));
    let ds3 = DataStream::new(PlusX(3));
    let ds4 = DataStream::new(PlusX(4));
    ds1.connect(&ds2);
    ds2.connect(&ds3);
    ds3.connect(&ds4);

    ds1.push(1);
    ds1.finish();

    info!("stream_minimal exiting...");
}
