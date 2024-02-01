use datastream_rs::datablock::{NullBlock, SharedBlock, WritableBlock};

fn example_readonly(block: SharedBlock) -> SharedBlock {
    if let Ok(val) = block.read::<u64>() {
        println!("Read Only: {}", val);
    } else {
        println!("Failed example_readonly");
    }
    block
}

fn example_modify(block: SharedBlock) -> SharedBlock {
    if let Ok(int_block) = block.to_writable::<u64>() {
        if let Ok(mut val) = int_block.write::<u64>() {
            *val += 1;
            return int_block.to_readable();
        }
    }

    println!("Failed example_modify");
    SharedBlock::new(NullBlock {})
}

fn main() {
    let int_block = WritableBlock::new::<u64>(45);

    // Write/modify example
    let modified_block = example_modify(int_block.to_readable());

    // Read example
    example_readonly(modified_block);
}
