//! Block basics: reading, modifying, and when a modification copies.

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use env_logger::Builder;
use log::info;

use datastream_rs::{SharedBlock, WritableBlock};

fn read_only(block: &SharedBlock<u64>) {
    info!("Read only: {}", **block);
}

fn add_one(block: SharedBlock<u64>) -> SharedBlock<u64> {
    let mut writable = block.into_writable(); // copies only if someone else holds `block`
    *writable += 1;
    writable.freeze()
}

fn main() {
    Builder::from_default_env().init();

    let original = WritableBlock::new(45u64).freeze();

    // `original` is still alive, so this modification has to copy.
    let modified = add_one(original.clone());
    info!("original = {}, modified = {}", *original, *modified);

    // Nobody else holds `modified`, so this takes the data over without copying.
    let again = add_one(modified);
    read_only(&again);

    // Vec payload: the heap buffer is reused when the block is uniquely owned.
    let samples = SharedBlock::new(vec![0u8; 4096]);
    let before = samples.as_ptr();
    let mut writable = samples.into_writable();
    writable[0] = 1;
    info!("zero-copy modify: {}", before == writable.as_ptr());
}
