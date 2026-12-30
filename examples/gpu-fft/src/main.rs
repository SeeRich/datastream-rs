//! FFTs on the GPU as a pipeline stage: signal -> fft -> check.
//!
//!     cargo run --release -p gpu-fft
//!
//! The source makes blocks of complex samples, each transform holding one tone plus noise. The
//! FFT stage runs them through cubek-fft on wgpu, and the last stage checks that the strongest bin
//! is the one the tone was put in.
//!
//! What matters when a stage uses a GPU:
//! - Work goes there in large batches, here one block of 64 transforms per submission.
//! - Several submissions are in flight, so that the GPU computes one while the next is copied.
//!   The stage only waits when `IN_FLIGHT` are pending.
//! - Results therefore come out later than blocks go in. `idle` and `finish` push what is still in
//!   flight, so that nothing gets stuck when the stream pauses or ends.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use cubecl::bytes::Bytes;
use cubecl::client::Client;
use cubecl::prelude::*;
use cubecl::server::ServerError;
use cubecl::std::tensor::TensorHandle;
use cubecl::wgpu::{init_device, try_init_setup, AutoGraphicsApi, RuntimeOptions, WgpuDevice};
use cubek_fft::{cfft, FftMode};
use datastream_rs::{Block, Flow, Output, Pipeline, Queue, Result, Source, Stage};
use num_complex::Complex32;

/// Points per transform.
const SIZE: usize = 4096;
/// Transforms per block.
const BATCH: usize = 64;
const IN_FLIGHT: usize = 3;
const DURATION: Duration = Duration::from_secs(2);

/// `BATCH` transforms of `SIZE` samples each. cubek-fft wants real and imaginary parts apart.
struct Batch {
    /// The number of the first transform in this batch.
    first: usize,
    re: Bytes,
    im: Bytes,
}

/// The bin that the tone of a transform is in.
fn tone_bin(transform: usize) -> usize {
    transform * 37 % SIZE
}

/// Makes tones in noise. The batches are made up front, so that the source is not the bottleneck.
struct Signal {
    batches: Vec<Block<Batch>>,
    next: usize,
    end: Instant,
}

impl Signal {
    fn new() -> Self {
        // A small linear congruential generator is random enough for noise.
        let mut state = 1u32;
        let mut noise = move || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 8) as f32 / (1 << 24) as f32 - 0.5
        };
        // As many as it takes for `tone_bin` to repeat.
        let batches = (0..SIZE).step_by(BATCH).map(|first| {
            let samples = (0..SIZE * BATCH).map(|i| {
                let cycles = tone_bin(first + i / SIZE) * (i % SIZE) % SIZE;
                let phase = std::f32::consts::TAU * cycles as f32 / SIZE as f32;
                Complex32::from_polar(1.0, phase) + Complex32::new(noise(), noise())
            });
            let (re, im): (Vec<f32>, Vec<f32>) = samples.map(|x| (x.re, x.im)).unzip();
            Block::new(Batch {
                first,
                re: Bytes::from_elems(re),
                im: Bytes::from_elems(im),
            })
        });
        Self {
            batches: batches.collect(),
            next: 0,
            end: Instant::now() + DURATION,
        }
    }
}

impl Source for Signal {
    type Out = Batch;

    fn produce(&mut self, out: &mut Output<Batch>) -> Result<Flow> {
        out.push(self.batches[self.next % self.batches.len()].clone());
        self.next += 1;
        Ok(if Instant::now() < self.end {
            Flow::Continue
        } else {
            Flow::End
        })
    }
}

type Readback = Pin<Box<dyn Future<Output = std::result::Result<Vec<Bytes>, ServerError>> + Send>>;

struct Fft {
    gpu: &'static Client,
    /// Oldest first, with the `first` of its batch.
    pending: VecDeque<(usize, Readback)>,
}

impl Fft {
    /// Waits for the oldest submission and pushes its result.
    fn collect(&mut self, out: &mut Output<Batch>) -> Result {
        if let Some((first, readback)) = self.pending.pop_front() {
            let mut parts = pollster::block_on(readback)?;
            let (im, re) = (parts.pop(), parts.pop());
            let (re, im) = re.zip(im).ok_or("the GPU returned too few buffers")?;
            out.push(Batch { first, re, im });
        }
        Ok(())
    }
}

impl Stage for Fft {
    type In = Batch;
    type Out = Batch;

    fn process(&mut self, batch: Block<Batch>, out: &mut Output<Batch>) -> Result {
        if self.pending.len() == IN_FLIGHT {
            self.collect(out)?;
        }
        let float = f32::elem_type_native();
        let upload = |part: &Bytes| {
            let handle = self.gpu.create_from_slice(part);
            TensorHandle::new_contiguous(vec![BATCH, SIZE], handle, float)
        };
        let (re, im) = (upload(&batch.re), upload(&batch.im));
        let (re, im) = cfft(&self.gpu, re, im, 1, float, FftMode::Forward);
        // Submits everything recorded so far. The result is only waited for in `collect`.
        let readback = self.gpu.read_async(vec![re.handle, im.handle]);
        self.pending.push_back((batch.first, Box::pin(readback)));
        Ok(())
    }

    fn idle(&mut self, out: &mut Output<Batch>) -> Result {
        while !self.pending.is_empty() {
            self.collect(out)?;
        }
        Ok(())
    }

    fn finish(&mut self, out: &mut Output<Batch>) -> Result {
        self.idle(out)
    }
}

#[derive(Default)]
struct Check {
    transforms: usize,
    wrong: usize,
}

impl Stage for Check {
    type In = Batch;
    type Out = ();

    fn process(&mut self, spectra: Block<Batch>, _: &mut Output<()>) -> Result {
        let re: &[f32] = bytemuck::cast_slice(&spectra.re);
        let im: &[f32] = bytemuck::cast_slice(&spectra.im);
        for (i, (re, im)) in re.chunks_exact(SIZE).zip(im.chunks_exact(SIZE)).enumerate() {
            let power = re.iter().zip(im).map(|(re, im)| re * re + im * im);
            let peak = power.enumerate().max_by(|a, b| a.1.total_cmp(&b.1));
            let expected = tone_bin(spectra.first + i);
            self.wrong += usize::from(peak.is_none_or(|(bin, _)| bin != expected));
            self.transforms += 1;
        }
        Ok(())
    }
}

fn main() -> Result {
    let device = WgpuDevice::default();
    let setup = try_init_setup::<AutoGraphicsApi>(&device, RuntimeOptions::default())?;
    let info = setup.adapter.get_info();
    println!("running on {} ({:?})", info.name, info.backend);
    let gpu = cubecl::Device::Wgpu(init_device(setup, RuntimeOptions::default())).client();
    // Readbacks borrow the client while they are pending, so it lives as long as the program.
    let gpu = Box::leak(Box::new(gpu));

    let pipeline = Pipeline::new();
    let signal = pipeline.source("signal", Signal::new());
    let pending = VecDeque::new();
    let fft = pipeline.stage("fft", Fft { gpu, pending });
    let check = pipeline.stage("check", Check::default());
    pipeline.connect_with(&signal, &fft, Queue::blocking(4))?;
    pipeline.connect_with(&fft, &check, Queue::blocking(4))?;
    let start = Instant::now();
    pipeline.start();
    pipeline.wait()?;
    let seconds = start.elapsed().as_secs_f64();

    print!("{}", pipeline.snapshot());
    let (transforms, wrong) = pipeline.with(&check, |c| (c.transforms, c.wrong))?;
    let rate = (transforms * SIZE) as f64 / seconds / 1e6;
    println!("{transforms} transforms of {SIZE} points, {rate:.0} Msamples/s, {wrong} wrong");
    if transforms == 0 || wrong > 0 {
        return Err("the spectra are not right".into());
    }
    Ok(())
}
