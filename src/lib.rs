#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod block;
mod pipeline;
mod queue;
mod signal;
mod stage;
mod tree;
mod unit;

pub use block::Block;
pub use pipeline::{
    EdgeInfo, EditError, Inlet, Node, NodeInfo, Pipeline, PipelineError, QueueInfo, Snapshot,
    SourceNode, Stopped, Upstream,
};
pub use queue::Queue;
pub use stage::{
    map, sink, source_fn, Error, Flow, Map, Output, Result, Sink, Source, SourceFn, Stage,
};
pub use tree::NodeId;
