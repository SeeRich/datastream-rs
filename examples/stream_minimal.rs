use std::sync::Arc;

use datastream_rs::datastream::connect;
use env_logger::Builder;
use log::info;
use parking_lot::Mutex;

use datastream_rs::{
    datablock::SharedBlock,
    datastream::{DataBlockProcessable, DataBlockStreamable, DataStream},
};

pub struct PlusXDataStream {
    x: u32,
}

impl PlusXDataStream {
    pub fn create(x: u32) -> Arc<Mutex<dyn DataBlockProcessable<u32, u32>>> {
        Arc::new(Mutex::new(PlusXDataStream { x }))
    }
}

impl DataBlockProcessable<u32, u32> for PlusXDataStream {
    fn process_block(&mut self, sb: &SharedBlock<u32>) -> SharedBlock<u32> {
        let wb = sb.to_writable();
        let mut db = wb.write();
        if let Some(mut data) = &mut db.data {
            info!("PlusXDataStream - input: {}", data);
            data += self.x;
            info!("PlusXDataStream - output: {}", data);
        }
        wb.to_readable()
    }
}

/// Create and connect a few DataStreams that will process data as it flows through
fn main() {
    // Setup logging
    Builder::from_default_env().init();

    let ds1 = DataStream::new(PlusXDataStream::create(1));
    let ds2 = DataStream::new(PlusXDataStream::create(2));
    let ds3 = DataStream::new(PlusXDataStream::create(3));
    let ds4 = DataStream::new(PlusXDataStream::create(4));
    connect(&mut ds1.clone(), ds2.clone());
    connect(&mut ds2.clone(), ds3.clone());
    connect(&mut ds3.clone(), ds4.clone());

    // Push a block of data into the first DataStream
    ds1.push_block(&SharedBlock::new(1));

    info!("stream_minimal exiting...");
}
