//! The smallest useful pipeline: a source, a stage and a sink, each on its own thread.
//!
//!     cargo run --release --example quickstart

use datastream_rs::{map, source_fn, Block, Flow, Output, Pipeline, Result, Stage};

/// A stage with state: adds up everything it receives.
#[derive(Default)]
struct Sum(f64);

impl Stage for Sum {
    type In = Vec<f32>;
    type Out = ();

    fn process(&mut self, block: Block<Vec<f32>>, _out: &mut Output<()>) -> Result {
        self.0 += block.iter().map(|&x| f64::from(x)).sum::<f64>();
        Ok(())
    }
}

fn main() -> Result {
    let pipeline = Pipeline::new();

    let mut blocks = 0;
    let ones = pipeline.source(
        "ones",
        source_fn(move |out: &mut Output<Vec<f32>>| {
            out.push(vec![1.0; 4096]);
            blocks += 1;
            Ok(if blocks < 10_000 {
                Flow::Continue
            } else {
                Flow::End
            })
        }),
    );
    let double = pipeline.stage(
        "double",
        map(|mut block: Block<Vec<f32>>| {
            // No copy: nobody else holds this block.
            block.make_mut().iter_mut().for_each(|x| *x *= 2.0);
            block
        }),
    );
    let sum = pipeline.stage("sum", Sum::default());

    pipeline.connect(&ones, &double)?;
    pipeline.connect(&double, &sum)?;
    pipeline.start();
    pipeline.wait()?;

    println!("sum = {}", pipeline.with(&sum, |sum| sum.0)?);
    print!("{}", pipeline.snapshot());
    Ok(())
}
