//! Executors: what runs pipes.
//!
//! An [`Executor`] takes a [`Pipe`] and runs it to completion somehow: a thread per pipe
//! ([`Threads`], the default), tasks on a Tokio runtime ([`Tokio`], feature `tokio`), or
//! anything else that can call [`Pipe::try_run`], [`Pipe::poll_run`] or
//! [`Pipe::run_blocking`]. A [`Runtime`] is a set of named executors; `Graph::place` puts a
//! pipe on one of them by name, and `Graph::start` checks that each executor's [`Caps`] fit
//! the pipes placed on it.
//!
//! A device's pipe goes where [`Device::executor`](super::Device::executor) says (unless
//! placed); any executor can run it. While jobs are in flight its pipe asks to spin before it
//! parks ([`Pipe::spin_hint`]): [`Threads`] spins for that long, [`Tokio`] polls the pipe with
//! [`Pipe::try_run`] for that long before it returns `Pending`.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use super::pipe::Pipe;
#[cfg(feature = "tokio")]
use super::pipe::Step;
use crate::WaitStrategy;

/// What an executor can do, checked against the pipes placed on it at `Graph::start`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Caps {
    /// Pipes may make blocking calls (pipes marked with `Graph::blocking`).
    pub may_block: bool,
    /// The async runtime whose timers and I/O work inside this executor's pipes
    /// ([`AsyncProcessor::REACTOR`](super::AsyncProcessor::REACTOR)).
    pub reactor: Option<&'static str>,
}

/// Why an executor could not take a pipe. The pipe is dropped, which reports it as failed, so
/// the graph still ends.
#[derive(Clone, Debug)]
pub struct SpawnError(pub String);

impl fmt::Display for SpawnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "could not spawn pipe: {}", self.0)
    }
}

impl std::error::Error for SpawnError {}

/// Runs pipes. Implement it to add a backend (a thread pool, a pinned-core scheduler, another
/// async runtime): `spawn` must eventually drive the pipe until a run call returns
/// [`Done`](super::Step::Done), or drop it.
pub trait Executor: Send + Sync + 'static {
    /// What pipes placed here may rely on. Called once per pipe at `Graph::start`.
    fn caps(&self) -> Caps;
    /// Takes the pipe and runs it. Should not wait for it to finish.
    fn spawn(&self, pipe: Pipe) -> Result<(), SpawnError>;
}

/// A shared handle to an executor.
#[derive(Clone)]
pub struct ExecRef(pub Arc<dyn Executor>);

impl ExecRef {
    /// Shares an executor.
    pub fn new(exec: impl Executor) -> Self {
        Self(Arc::new(exec))
    }
    /// The executor's capabilities.
    pub fn caps(&self) -> Caps {
        self.0.caps()
    }
    /// Hands a pipe to the executor.
    pub fn spawn(&self, pipe: Pipe) -> Result<(), SpawnError> {
        self.0.spawn(pipe)
    }
}

impl fmt::Debug for ExecRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ExecRef").field(&self.caps()).finish()
    }
}

/// Named executors that graphs place their pipes on. `Runtime::new()` holds one executor,
/// `"default"`, a [`Threads`] executor; pipes without a placement go there.
#[derive(Clone, Debug)]
pub struct Runtime {
    executors: HashMap<String, ExecRef>,
}

impl Runtime {
    /// The executor pipes go to unless placed elsewhere.
    pub const DEFAULT: &'static str = "default";

    /// A runtime with one executor, `"default"`: [`Threads::default()`].
    pub fn new() -> Self {
        let mut rt = Self {
            executors: HashMap::new(),
        };
        rt.register(Self::DEFAULT, Threads::default());
        rt
    }

    /// Adds (or replaces) the executor called `name`. Register under
    /// [`DEFAULT`](Self::DEFAULT) to change where unplaced pipes go.
    pub fn register(&mut self, name: impl Into<String>, exec: impl Executor) -> &mut Self {
        self.executors.insert(name.into(), ExecRef::new(exec));
        self
    }

    /// Builder form of [`register`](Self::register).
    pub fn with(mut self, name: impl Into<String>, exec: impl Executor) -> Self {
        self.register(name, exec);
        self
    }

    /// The executor called `name`.
    pub fn get(&self, name: &str) -> Option<ExecRef> {
        self.executors.get(name).cloned()
    }

    /// The executor unplaced pipes go to.
    pub fn default_executor(&self) -> ExecRef {
        self.get(Self::DEFAULT)
            .unwrap_or_else(|| ExecRef::new(Threads::default()))
    }
}

impl Default for Runtime {
    fn default() -> Self {
        Self::new()
    }
}

/// One OS thread per pipe, running [`Pipe::run_blocking`]. An idle pipe backs off per `wait`;
/// with the default ([`WaitStrategy::Block`]) it spins for a few microseconds, yields four
/// times, then parks until woken, with a 1 ms timeout as a backstop for wake batches. Any
/// progress restarts the backoff, so a consumer that keeps up with its producer spins on the
/// hot queue rather than parking (and costing the producer a wake) after every block. Pipes
/// keep their queues' wake batch (`Queue::wake_batch`, 64 by default); a parked pipe sees a
/// partial batch when its producer flushes or goes idle, or at the timeout.
#[derive(Clone, Copy, Debug)]
pub struct Threads {
    /// How an idle pipe thread waits.
    pub wait: WaitStrategy,
    /// Input blocks per segment lock.
    pub budget: usize,
}

impl Default for Threads {
    fn default() -> Self {
        Self {
            wait: WaitStrategy::default(),
            budget: 64,
        }
    }
}

impl Threads {
    /// Threads that wait per `wait`, with the default budget (64).
    pub fn new(wait: WaitStrategy) -> Self {
        Self {
            wait,
            ..Self::default()
        }
    }
    /// Sets the input blocks per segment lock.
    pub fn budget(mut self, budget: usize) -> Self {
        self.budget = budget.max(1);
        self
    }
}

impl Executor for Threads {
    fn caps(&self) -> Caps {
        Caps {
            may_block: true,
            reactor: None,
        }
    }

    fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
        let (wait, budget) = (self.wait, self.budget);
        std::thread::Builder::new()
            .name(thread_name(pipe.name()))
            .spawn(move || pipe.run_blocking(wait, budget))
            .map(|_| ())
            .map_err(|e| SpawnError(e.to_string()))
    }
}

fn thread_name(name: &str) -> String {
    // Linux truncates thread names to 15 bytes; keep the informative end.
    let short = name.rsplit("::").next().unwrap_or(name);
    format!("flow:{short}")
}

/// Pipes as tasks on a Tokio runtime (feature `tokio`).
///
/// Each pipe becomes one task that calls [`Pipe::poll_run`]: after `budget` blocks it wakes
/// itself and returns `Pending` (cooperative yield); when idle it optionally spins `spin`
/// times with [`Pipe::try_run`] before parking on its waker (and for as long as
/// [`Pipe::spin_hint`] asks: a device stage with jobs in flight). Pipes marked blocking go to
/// `spawn_blocking` instead. Queue subscriptions use wake batch `wake_batch` (default 1:
/// tasks have no park timeout, so a larger batch could leave a trickle of blocks waiting
/// until the producer goes idle; a pipe producer flushes when it goes idle, but an inlet
/// cannot tell, so behind an inlet a larger batch needs [`Inlet::flush`](super::Inlet::flush)
/// after each burst, or blocks wait until the batch fills or the inlet closes). A task's
/// subscription is eager with any batch (every publish to its queue checks for sleepers with
/// a fence), so the push that fills its batch always wakes it. The batch counts from where the
/// task parked: a task still running when a burst begins reads part of it and parks inside
/// it, so even bursts of exactly `wake_batch` blocks can leave up to `wake_batch - 1` waiting
/// until further pushes fill its own batch, a flush or the close.
#[cfg(feature = "tokio")]
#[derive(Clone, Debug)]
pub struct Tokio {
    /// The runtime tasks are spawned on.
    pub handle: tokio::runtime::Handle,
    /// Input blocks per poll before the task yields (default 64).
    pub budget: usize,
    /// `try_run` attempts before an idle task parks (default 0).
    pub spin: u32,
    /// Wake batch of the pipes' queue subscriptions (default 1).
    pub wake_batch: usize,
}

#[cfg(feature = "tokio")]
impl Tokio {
    /// Tasks on the runtime behind `handle`, with the defaults above.
    pub fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            handle,
            budget: 64,
            spin: 0,
            wake_batch: 1,
        }
    }

    /// The runtime of the calling context. Panics outside a Tokio runtime.
    pub fn current() -> Self {
        Self::new(tokio::runtime::Handle::current())
    }

    /// Sets the input blocks per poll.
    pub fn budget(mut self, budget: usize) -> Self {
        self.budget = budget.max(1);
        self
    }

    /// Sets the spin attempts before parking.
    pub fn spin(mut self, spin: u32) -> Self {
        self.spin = spin;
        self
    }

    /// Sets the subscriptions' wake batch.
    pub fn wake_batch(mut self, n: usize) -> Self {
        self.wake_batch = n.max(1);
        self
    }
}

#[cfg(feature = "tokio")]
impl Executor for Tokio {
    fn caps(&self) -> Caps {
        Caps {
            may_block: true,
            reactor: Some("tokio"),
        }
    }

    fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
        let (budget, spin) = (self.budget, self.spin);
        if pipe.is_blocking() {
            pipe.set_wake_batch(self.wake_batch);
            self.handle
                .spawn_blocking(move || pipe.run_blocking(WaitStrategy::default(), budget));
            return Ok(());
        }
        // A task parks without a timeout: keep its subscription eager (every publish fenced)
        // even with a wake batch above 1, or the publish that fills a batch could miss it for
        // good. Set before the batch, so the subscription is never counted lazy in between.
        pipe.set_no_timeout();
        pipe.set_wake_batch(self.wake_batch);
        self.handle.spawn(std::future::poll_fn(move |cx| {
            use std::task::Poll;
            let step = match pipe.poll_run(cx, budget) {
                Step::Wait if spin > 0 || pipe.spin_hint().is_some() => {
                    let deadline = pipe.spin_hint().map(|d| std::time::Instant::now() + d);
                    let mut n = 0;
                    let step = loop {
                        std::hint::spin_loop();
                        let step = pipe.try_run(budget);
                        n += 1;
                        if step != Step::Wait
                            || (n >= spin
                                && deadline.is_none_or(|d| std::time::Instant::now() >= d))
                        {
                            break step;
                        }
                    };
                    // try_run cancels registrations: register again before parking.
                    match step {
                        Step::Wait => pipe.poll_run(cx, budget),
                        other => other,
                    }
                }
                step => step,
            };
            match step {
                Step::Done => Poll::Ready(()),
                Step::Yield => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Step::Wait => Poll::Pending,
            }
        }));
        Ok(())
    }
}
