use env_logger::Builder;
use log::info;

use datastream_rs::datablock::{SharedBlock, WritableBlock};

fn example_readonly(sb: SharedBlock<u64>) -> SharedBlock<u64> {
    let db = sb.read();
    if let Some(data) = &db.data {
        info!("Read Only: {}", data);
    }
    sb.clone()
}

fn example_modify(sb: SharedBlock<u64>) -> SharedBlock<u64> {
    let wb = sb.to_writable();
    let mut db = wb.write();
    if let Some(mut data) = &mut db.data {
        data += 1;
        info!("Modify: {}", data);
    }
    wb.to_readable()
}

fn main() {
    // Setup logging
    Builder::from_default_env().init();

    let int_block = WritableBlock::<u64>::new(45);

    // Write/modify example
    let modified_block = example_modify(int_block.to_readable());

    // Read example
    example_readonly(modified_block);
}
