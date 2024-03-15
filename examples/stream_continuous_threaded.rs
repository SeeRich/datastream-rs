use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use datastream_rs::datablock::DataBlockEvent;
use datastream_rs::datastream::{connect, DataStreamThreadedBuffer};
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
        if sb.is_eof() || !sb.has_data() {
            // Handle cleanup or final processing here
            info!("PlusXDataStream - EOF");
            return sb.clone();
        }

        let wb = sb.to_writable(); // Performs a copy
        let mut db = wb.write();
        if let Some(mut data) = &mut db.data {
            info!("PlusXDataStream - input: {}", data);
            data += self.x;
            info!("PlusXDataStream - output: {}", data);
        }
        wb.to_readable()
    }
}

/// This example is similar to stream_minimal.rs, but it demonstrates a few additional features:
/// 1. This example will continuously process data through a chain of DataStreams until interrupted by the user
/// 2. When finished processing (interrupted by the user), we will push a final EOF block through the
///     DataStreams allowing them to clean up resources/perform any final processing.
///
/// Notice: the process_block function is now responsible for handling the EOF block.
fn main() {
    // Setup logging
    Builder::from_default_env().init();

    let ds1 = DataStream::new(PlusXDataStream::create(1));
    let ds2 = DataStream::new(PlusXDataStream::create(2));
    let ds3 = DataStream::new(PlusXDataStream::create(3));
    let ds4 = DataStream::new(PlusXDataStream::create(4));

    connect(&mut ds1.clone(), ds2.clone());
    println!("ds1 and ds2 connected");
    // Add a thread buffer between ds2 and ds3
    let tb = DataStreamThreadedBuffer::new(ds2.clone(), ds3.clone(), 100);
    println!("ds2 and ds3 connected");
    connect(&mut ds3.clone(), ds4.clone());

    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || {
        r.store(false, Ordering::SeqCst);
    })
    .expect("Error setting Ctrl-C handler");

    println!("Press Ctrl-C to stop");
    while running.load(Ordering::SeqCst) {
        // Push a block of data into the first DataStream
        ds1.push_block(&SharedBlock::new(1));
    }

    // Push the EOF block to signal the end of the data stream
    ds1.push_block(&SharedBlock::new_event(DataBlockEvent::Eof));

    // Wait for the threads to finish
    tb.join();

    info!("stream_continuous exiting...");
}
