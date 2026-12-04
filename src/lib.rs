//! A typed, block-based push pipeline.
//!
//! ```
//! use datastream_rs::{DataStream, Emitter, Input, Processor, Upstream};
//!
//! struct AddOne;
//! impl Processor for AddOne {
//!     type In = u32;
//!     type Out = u32;
//!     fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
//!         let mut block = input.into_writable(); // no copy: this stage is the only holder
//!         *block += 1;
//!         out.emit_writable(block);
//!     }
//! }
//!
//! #[derive(Default)]
//! struct Collect(Vec<u32>);
//! impl Processor for Collect {
//!     type In = u32;
//!     type Out = ();
//!     fn process(&mut self, input: Input<'_, u32>, _: &mut Emitter<'_, ()>) {
//!         self.0.push(*input);
//!     }
//! }
//!
//! let source = DataStream::new(AddOne);
//! let sink = DataStream::new(Collect::default());
//! source.connect(&sink); // compile error if the types don't line up
//!
//! for i in 0..3 {
//!     source.push(i);
//! }
//! source.finish();
//! assert_eq!(sink.processor().0, vec![1, 2, 3]);
//! ```

pub mod datablock;
pub mod datastream;
/// Flowgraphs (feature `flow`): typed DAGs of fused synchronous segments joined by
/// waker-capable queues, with sync and async processors, backpressure and pluggable
/// executors. See the module docs.
#[cfg(feature = "flow")]
pub mod flow;
mod ring;
pub mod utilities;

pub use datablock::{SharedBlock, WritableBlock};
pub use datastream::{
    BufferOptions, DataStream, Emitter, Input, Processor, ThreadedBuffer, Upstream,
};
pub use ring::WaitStrategy;
