//! [`Unit`]: one [`Body`] and the thread that runs it, and how an edit pauses that thread.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use crate::signal::Signal;
use crate::tree::{Body, Failure, Fallible, NodeId, Step};

/// Locks a mutex, ignoring poisoning: user code never runs while state is half updated.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

thread_local! {
    /// The pipelines whose stage code this thread runs. One can call into another.
    static RUNNING: RefCell<Vec<*const Core>> = const { RefCell::new(Vec::new()) };
    /// The innermost node whose hook a panic is unwinding.
    static BLAMED: Cell<Option<Arc<str>>> = const { Cell::new(None) };
}

// `try_with`, because an inlet in a thread-local variable may outlive ours.

/// Marks this thread as running stage code of a pipeline, until dropped.
pub(crate) struct StageCode(());

impl StageCode {
    pub(crate) fn enter(core: &Core) -> Self {
        let _ = RUNNING.try_with(|running| running.borrow_mut().push(core));
        Self(())
    }
}

impl Drop for StageCode {
    fn drop(&mut self) {
        let _ = RUNNING.try_with(|running| running.borrow_mut().pop());
    }
}

/// Remembers whose hook panicked. Forget it if the hook returns.
pub(crate) struct Blame<'a>(pub(crate) &'a Arc<str>);

impl Drop for Blame<'_> {
    #[cold]
    fn drop(&mut self) {
        let _ = BLAMED.try_with(|blamed| {
            let innermost = blamed.take().unwrap_or_else(|| Arc::clone(self.0));
            blamed.set(Some(innermost));
        });
    }
}

/// Runs stage code. A panic becomes a failure of the hook that panicked, or else of `name`.
fn guarded<R>(name: &Arc<str>, f: impl FnOnce() -> Fallible<R>) -> Fallible<R> {
    let blamed = || BLAMED.try_with(Cell::take).ok().flatten();
    blamed(); // Left behind if a stage caught another one's panic.
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        Err(Box::new(Failure {
            stage: blamed().unwrap_or_else(|| Arc::clone(name)),
            error: format!("panicked: {}", panic_message(&*panic)).into(),
        }))
    })
}

fn panic_message(panic: &(dyn Any + Send)) -> &str {
    if let Some(s) = panic.downcast_ref::<&str>() {
        s
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s
    } else {
        "unknown panic"
    }
}

/// State shared by all units of a pipeline.
#[derive(Default)]
pub(crate) struct Core {
    /// Tells sources and inlets to end.
    pub(crate) stop: Arc<AtomicBool>,
    events: Mutex<Events>,
    changed: Condvar,
}

#[derive(Default)]
struct Events {
    count: u64,
    failure: Option<Arc<Failure>>,
}

impl Core {
    /// Reports a change that `wait` may care about.
    pub(crate) fn event(&self) {
        lock(&self.events).count += 1;
        self.changed.notify_all();
    }

    pub(crate) fn event_count(&self) -> u64 {
        lock(&self.events).count
    }

    pub(crate) fn wait_for_event_after(&self, seen: u64) {
        let events = lock(&self.events);
        drop(
            self.changed
                .wait_while(events, |events| events.count == seen)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }

    pub(crate) fn stop(&self) {
        self.stop.store(true, Release);
        self.event();
    }

    /// Stops the pipeline. Only the first failure is kept.
    pub(crate) fn fail(&self, failure: Box<Failure>) {
        lock(&self.events)
            .failure
            .get_or_insert_with(|| Arc::from(failure));
        self.stop();
    }

    pub(crate) fn failure(&self) -> Option<Arc<Failure>> {
        lock(&self.events).failure.clone()
    }

    /// True if this thread runs stage code of this pipeline.
    pub(crate) fn in_stage_code(&self) -> bool {
        RUNNING
            .try_with(|running| running.borrow().contains(&std::ptr::from_ref(self)))
            .unwrap_or(false)
    }

    /// Runs stage code on a thread that is not its own.
    pub(crate) fn run_here<R>(
        &self,
        name: &Arc<str>,
        f: impl FnOnce() -> Fallible<R>,
    ) -> Fallible<R> {
        let _marker = StageCode::enter(self);
        guarded(name, f)
    }

    /// Ends the stream of a body without a thread.
    pub(crate) fn finish(&self, name: &Arc<str>, body: &mut dyn Body) {
        if let Err(failure) = self.run_here(name, || body.tree().finish()) {
            self.give_up(name, body, failure);
        }
    }

    /// Ends a body after a failure. No more hooks run, but dropping blocks may panic, too.
    pub(crate) fn give_up(&self, name: &Arc<str>, body: &mut dyn Body, failure: Box<Failure>) {
        self.fail(failure);
        let mut attempt = |f: fn(&mut dyn Body)| {
            self.run_here(name, || {
                f(body);
                Ok(())
            })
        };
        // Every attempt gets further than the one before.
        while attempt(|body| body.tree().close()).is_err() {}
        let _ = attempt(|body| body.drop_inputs());
    }
}

/// A [`Body`], and the means to run it on a thread or to borrow it for an edit.
///
/// The body is here whenever its thread is not running it, so building and editing are the same
/// code.
pub(crate) struct Unit {
    /// The root of the tree. It never changes.
    pub(crate) root: NodeId,
    pub(crate) name: Arc<str>,
    /// What the thread sleeps on.
    pub(crate) signal: Arc<Signal>,
    /// Mirrors `Slot::paused`, for a cheap check.
    pause: AtomicBool,
    slot: Mutex<Slot>,
    changed: Condvar,
}

struct Slot {
    body: Option<Box<dyn Body>>,
    /// An edit wants the body, or has it.
    paused: bool,
    state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum State {
    /// No thread yet.
    New,
    Running,
    /// The stream has ended, or an edit took the unit out.
    Ended,
}

impl Unit {
    pub(crate) fn new(root: NodeId, name: Arc<str>, body: Box<dyn Body>) -> Arc<Self> {
        Arc::new(Self {
            root,
            name,
            signal: Arc::default(),
            pause: AtomicBool::new(false),
            slot: Mutex::new(Slot {
                body: Some(body),
                paused: false,
                state: State::New,
            }),
            changed: Condvar::new(),
        })
    }

    pub(crate) fn state(&self) -> State {
        lock(&self.slot).state
    }

    pub(crate) fn set_state(&self, state: State) {
        lock(&self.slot).state = state;
    }

    /// Waits for the end of the batch and takes the body. Callers hold the graph lock, so there is
    /// one edit at a time.
    pub(crate) fn pause(self: &Arc<Self>) -> Paused {
        let mut slot = lock(&self.slot);
        slot.paused = true;
        if slot.body.is_none() {
            self.pause.store(true, Release);
            self.signal.notify();
        }
        let mut slot = self
            .changed
            .wait_while(slot, |slot| slot.body.is_none())
            .unwrap_or_else(PoisonError::into_inner);
        Paused {
            body: slot.body.take(),
            unit: Arc::clone(self),
        }
    }

    /// Waits until no edit has the body, and takes it. `None` if the edit ended this unit.
    fn resume(&self, slot: MutexGuard<'_, Slot>) -> Option<Box<dyn Body>> {
        let mut slot = self
            .changed
            .wait_while(slot, |slot| slot.paused)
            .unwrap_or_else(PoisonError::into_inner);
        match slot.state {
            State::Ended => None,
            _ => slot.body.take(),
        }
    }

    /// The thread function.
    pub(crate) fn run(&self, core: &Core) {
        let _marker = StageCode::enter(core);
        let Some(mut body) = self.resume(lock(&self.slot)) else {
            return;
        };
        let result = loop {
            if self.pause.load(Relaxed) {
                let mut slot = lock(&self.slot);
                slot.body = Some(body);
                self.changed.notify_all();
                match self.resume(slot) {
                    Some(back) => body = back,
                    None => return,
                }
            }
            match guarded(&self.name, || body.step()) {
                Ok(Step::Progress) => {}
                Ok(Step::Idle) => self
                    .signal
                    .wait_until(|| self.pause.load(Acquire) || body.is_ready()),
                Ok(Step::Ended) => break Ok(()),
                Err(failure) => break Err(failure),
            }
        };
        if let Err(failure) = result {
            core.give_up(&self.name, &mut *body, failure);
        }
        let mut slot = lock(&self.slot);
        slot.body = Some(body);
        slot.state = State::Ended;
        self.changed.notify_all();
        drop(slot);
        core.event();
    }

    /// Runs `f` in place, or returns `None` if the stream has ended. For units without a thread.
    pub(crate) fn with_slot<R>(&self, f: impl FnOnce(&mut dyn Body, &mut State) -> R) -> Option<R> {
        let mut slot = self
            .changed
            .wait_while(lock(&self.slot), |slot| slot.paused)
            .unwrap_or_else(PoisonError::into_inner);
        match &mut *slot {
            Slot {
                body: Some(body),
                state,
                ..
            } if *state != State::Ended => Some(f(&mut **body, state)),
            _ => None,
        }
    }
}

/// A body borrowed from its [`Unit`] until this is dropped.
pub(crate) struct Paused {
    pub(crate) unit: Arc<Unit>,
    body: Option<Box<dyn Body>>,
}

impl Paused {
    pub(crate) fn body(&mut self) -> &mut dyn Body {
        &mut **self.body.as_mut().expect("present until dropped")
    }

    /// Keeps the body for good and ends the unit.
    pub(crate) fn retire(&mut self) -> Box<dyn Body> {
        self.unit.set_state(State::Ended);
        self.body.take().expect("present until dropped")
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        let mut slot = lock(&self.unit.slot);
        slot.body = self.body.take();
        slot.paused = false;
        self.unit.pause.store(false, Release);
        self.unit.changed.notify_all();
    }
}
