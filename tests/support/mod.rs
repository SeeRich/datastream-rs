//! What the tests share.
#![allow(dead_code)] // Not every test file uses everything.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use datastream_rs::*;

/// Runs `test` on another thread, so a hang fails instead of stalling the suite.
pub fn within(seconds: u64, test: impl FnOnce() + Send + 'static) {
    let (done, finished) = mpsc::channel();
    let thread = thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(Duration::from_secs(seconds)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still running after {seconds} s"),
        _ => {
            if let Err(panic) = thread.join() {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

/// Waits until something becomes true.
pub fn until(mut condition: impl FnMut() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(10), "stalled");
        thread::yield_now();
    }
}

/// Waits until a counter moves.
pub fn progress(count: &AtomicU64) {
    let before = count.load(Relaxed);
    until(|| count.load(Relaxed) != before);
}

/// `first..end`, one number per block, then the end of the stream.
pub fn range(first: u64, end: u64) -> impl Source<Out = u64> {
    let mut numbers = first..end;
    source_fn(move |out: &mut Output<u64>| {
        numbers.by_ref().take(1).for_each(|n| out.push(n));
        Ok(match numbers.is_empty() {
            true => Flow::End,
            false => Flow::Continue,
        })
    })
}

/// Endless numbers from 0.
pub fn numbers() -> impl Source<Out = u64> {
    range(0, u64::MAX)
}

/// Keeps everything it receives.
#[derive(Default)]
pub struct Collect {
    pub seen: Vec<u64>,
    pub finished: usize,
    /// How long it takes per block.
    pub delay: Duration,
}

impl Collect {
    pub fn slow(delay: Duration) -> Self {
        Self {
            delay,
            ..Self::default()
        }
    }
}

impl Stage for Collect {
    type In = u64;
    type Out = ();
    fn process(&mut self, block: Block<u64>, _: &mut Output<()>) -> Result {
        assert_eq!(self.finished, 0, "a block after the end");
        if !self.delay.is_zero() {
            thread::sleep(self.delay);
        }
        self.seen.push(*block);
        Ok(())
    }
    fn finish(&mut self, _: &mut Output<()>) -> Result {
        self.finished += 1;
        Ok(())
    }
}

/// Passes blocks on, holding up to `hold` of them back until `idle` or `finish`.
pub struct Hold {
    pub hold: usize,
    pub held: VecDeque<Block<u64>>,
    pub until_idle: bool,
    pub finished: usize,
}

impl Hold {
    pub fn new(hold: usize) -> Self {
        Self {
            hold,
            held: VecDeque::new(),
            until_idle: false,
            finished: 0,
        }
    }

    /// Lets go of the blocks in `idle`, like a stage with work in flight.
    pub fn until_idle(hold: usize) -> Self {
        Self {
            until_idle: true,
            ..Self::new(hold)
        }
    }
}

impl Stage for Hold {
    type In = u64;
    type Out = u64;
    fn process(&mut self, block: Block<u64>, out: &mut Output<u64>) -> Result {
        assert_eq!(self.finished, 0, "a block after the end");
        self.held.push_back(block);
        if self.held.len() > self.hold {
            out.push(self.held.pop_front().unwrap());
        }
        Ok(())
    }
    fn finish(&mut self, out: &mut Output<u64>) -> Result {
        self.finished += 1;
        self.held.drain(..).for_each(|block| out.push(block));
        Ok(())
    }
    fn idle(&mut self, out: &mut Output<u64>) -> Result {
        if self.until_idle {
            self.held.drain(..).for_each(|block| out.push(block));
        }
        Ok(())
    }
}

/// Adds a stage with or without a thread of its own.
pub fn add<S: Stage>(pipeline: &Pipeline, inline: bool, name: &str, stage: S) -> Node<S> {
    match inline {
        true => pipeline.inline_stage(name, stage),
        false => pipeline.stage(name, stage),
    }
}
