//! Rewire a running pipeline from the keyboard, the way GNU Radio's GUI does.
//!
//!     cargo run --release --example live_edit             # type commands; `help` lists them
//!     cargo run --release --example live_edit -- --demo   # plays a scripted session
//!
//! A tone generator feeds a level meter in real time. Commands add, adjust, swap and remove filters
//! in between. The meter also checks that no block is lost or reordered by an edit.
//!
//! Which filters there are is only known at run time, so they are boxed: a `Box<dyn Stage>` is a
//! stage, too, and so is a box with a trait of your own that extends `Stage`.

use std::io::{BufRead, Write};
use std::time::{Duration, Instant};

use datastream_rs::{
    Block, EditError, Flow, Node, Output, Pipeline, Queue, Result, Source, SourceNode, Stage,
};

const SAMPLE_RATE: f64 = 48_000.0;
const BLOCK: usize = 480; // 10 ms

#[derive(Clone)]
struct Audio {
    seq: u64,
    samples: Vec<f32>,
}

/// A sine wave, produced at the speed it would be played.
struct Tone {
    frequency: f64,
    phase: f64,
    seq: u64,
    due: Instant,
}

impl Source for Tone {
    type Out = Audio;

    fn produce(&mut self, out: &mut Output<Audio>) -> Result<Flow> {
        std::thread::sleep(self.due.saturating_duration_since(Instant::now()));
        self.due += Duration::from_secs_f64(BLOCK as f64 / SAMPLE_RATE);
        let step = self.frequency / SAMPLE_RATE;
        let samples = (0..BLOCK).map(|_| {
            self.phase = (self.phase + step).fract();
            (self.phase * std::f64::consts::TAU).sin() as f32
        });
        out.push(Audio {
            seq: self.seq,
            samples: samples.collect(),
        });
        self.seq += 1;
        Ok(Flow::Continue)
    }
}

/// A stage that can go between the tone and the meter. All of them have one knob.
trait Filter: Stage<In = Audio, Out = Audio> {
    fn set(&mut self, value: f32);
}

/// Multiplies by a factor.
struct Gain(f32);

impl Filter for Gain {
    fn set(&mut self, value: f32) {
        self.0 = value;
    }
}

impl Stage for Gain {
    type In = Audio;
    type Out = Audio;

    fn process(&mut self, mut block: Block<Audio>, out: &mut Output<Audio>) -> Result {
        let samples = &mut block.make_mut().samples;
        samples.iter_mut().for_each(|x| *x *= self.0);
        out.push(block);
        Ok(())
    }
}

/// Limits the amplitude.
struct Clip(f32);

impl Filter for Clip {
    fn set(&mut self, value: f32) {
        self.0 = value.abs();
    }
}

impl Stage for Clip {
    type In = Audio;
    type Out = Audio;

    fn process(&mut self, mut block: Block<Audio>, out: &mut Output<Audio>) -> Result {
        let samples = &mut block.make_mut().samples;
        samples
            .iter_mut()
            .for_each(|x| *x = x.max(-self.0).min(self.0));
        out.push(block);
        Ok(())
    }
}

/// Keeps the level of the last block, and counts gaps in the sequence numbers.
#[derive(Default)]
struct Meter {
    blocks: u64,
    next: Option<u64>,
    gaps: u64,
    rms: f32,
    peak: f32,
}

impl Stage for Meter {
    type In = Audio;
    type Out = ();

    fn process(&mut self, block: Block<Audio>, _: &mut Output<()>) -> Result {
        self.gaps += u64::from(self.next.is_some_and(|next| next != block.seq));
        self.next = Some(block.seq + 1);
        self.blocks += 1;
        let power: f32 = block.samples.iter().map(|x| x * x).sum();
        self.rms = (power / block.samples.len() as f32).sqrt();
        self.peak = block.samples.iter().fold(0.0, |peak, x| peak.max(x.abs()));
        Ok(())
    }
}

fn build(kind: &str, value: f32) -> Result<Box<dyn Filter>> {
    let mut filter: Box<dyn Filter> = match kind {
        "gain" => Box::new(Gain(1.0)),
        "clip" => Box::new(Clip(1.0)),
        _ => return Err(format!("no such filter: '{kind}'. There are gain and clip.").into()),
    };
    filter.set(value);
    Ok(filter)
}

struct Session {
    pipeline: Pipeline,
    tone: SourceNode<Tone>,
    /// In the order the blocks pass through them.
    filters: Vec<(String, Node<Box<dyn Filter>>)>,
    meter: Node<Meter>,
    tap: Option<Node<Meter>>,
    added: usize,
}

const HELP: &str = "  \
  add gain <factor>                 put a filter in front of the meter
  add clip <limit>
  set <filter> <value>              turn its knob
  swap <filter> gain|clip <value>   put another one in its place
  remove <filter>                   take it out
  tone <hertz>                      change the frequency of the source
  tap                               add or remove a second meter behind the source, on a lossy queue
  show                              print the graph and the meter
  quit";

impl Session {
    fn new() -> std::result::Result<Self, EditError> {
        let pipeline = Pipeline::new();
        let tone = Tone {
            frequency: 1000.0,
            phase: 0.0,
            seq: 0,
            due: Instant::now(),
        };
        let tone = pipeline.source("tone", tone);
        let meter = pipeline.stage("meter", Meter::default());
        pipeline.connect(&tone, &meter)?;
        pipeline.start();
        Ok(Self {
            pipeline,
            tone,
            filters: Vec::new(),
            meter,
            tap: None,
            added: 0,
        })
    }

    fn position(&self, name: &str) -> Result<usize> {
        let position = self.filters.iter().position(|(n, _)| n == name);
        position.ok_or_else(|| format!("there is no filter '{name}'").into())
    }

    /// Adds a filter to the pipeline, without connecting it yet.
    fn new_filter(&mut self, kind: &str, value: &str) -> Result<(String, Node<Box<dyn Filter>>)> {
        let filter = build(kind, value.parse()?)?;
        self.added += 1;
        let name = format!("{kind}{}", self.added);
        // Work this light does not need a thread.
        let node = self.pipeline.inline_stage(&name, filter);
        Ok((name, node))
    }

    /// Runs one command. Returns false to quit.
    fn run(&mut self, line: &str) -> Result<bool> {
        match line.split_whitespace().collect::<Vec<_>>()[..] {
            ["add", kind, value] => {
                let (name, node) = self.new_filter(kind, value)?;
                match self.filters.last() {
                    Some((_, last)) => self.pipeline.insert(last, &node, &self.meter)?,
                    None => self.pipeline.insert(&self.tone, &node, &self.meter)?,
                }
                println!("added {name}");
                self.filters.push((name, node));
            }
            ["set", name, value] => {
                let (_, node) = &self.filters[self.position(name)?];
                let value = value.parse()?;
                self.pipeline.with(node, |filter| filter.set(value))?;
            }
            ["swap", name, kind, value] => {
                let position = self.position(name)?;
                let (name, node) = self.new_filter(kind, value)?;
                self.pipeline.replace(&self.filters[position].1, &node)?;
                println!("added {name}");
                self.filters[position] = (name, node);
            }
            ["remove", name] => {
                let (_, node) = self.filters.remove(self.position(name)?);
                self.pipeline.remove(&node)?;
            }
            ["tone", frequency] => {
                let frequency = frequency.parse()?;
                self.pipeline
                    .with(&self.tone, |tone| tone.frequency = frequency)?;
            }
            ["tap"] => {
                if let Some(tap) = self.tap.take() {
                    let tap = self.pipeline.remove(&tap)?;
                    println!("the tap saw {} blocks", tap.blocks);
                } else {
                    let tap = self.pipeline.stage("tap", Meter::default());
                    self.pipeline
                        .connect_with(&self.tone, &tap, Queue::lossy(8))?;
                    self.tap = Some(tap);
                }
            }
            ["show"] => {
                print!("{}", self.pipeline.snapshot());
                self.pipeline.with(&self.meter, |m| {
                    let Meter { rms, peak, .. } = m;
                    println!("level: rms {rms:.3} peak {peak:.3}, {} gaps", m.gaps);
                })?;
            }
            ["quit"] => return Ok(false),
            [] => {}
            _ => println!("{HELP}"),
        }
        Ok(true)
    }
}

fn main() -> Result {
    let mut session = Session::new()?;
    if std::env::args().any(|arg| arg == "--demo") {
        let script = "show;add gain 0.5;show;add clip 0.25;show;set gain1 2;tap;show;\
                      swap clip2 gain 3;show;remove gain1;tap;remove gain3;show;quit";
        for command in script.split(';') {
            std::thread::sleep(Duration::from_millis(100));
            println!("> {command}");
            session.run(command)?;
        }
    } else {
        println!("{HELP}");
        for line in prompt_lines() {
            match session.run(line?.trim()) {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => println!("{error}"),
            }
        }
    }
    session.pipeline.stop();
    session.pipeline.wait()?;
    let gaps = session.pipeline.with(&session.meter, |meter| meter.gaps)?;
    println!("done, {gaps} gaps");
    if gaps > 0 {
        return Err("an edit lost or reordered blocks".into());
    }
    Ok(())
}

fn prompt_lines() -> impl Iterator<Item = std::io::Result<String>> {
    let mut lines = std::io::stdin().lock().lines();
    std::iter::from_fn(move || {
        print!("> ");
        let _ = std::io::stdout().flush();
        lines.next()
    })
}
