#![cfg(all(feature = "flow", feature = "tokio"))]
//! Phase B3 features: device stages, merges, lossy taps and inlet pools ("bring your own
//! buffer").

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use datastream_rs::flow::{
    is_probe, AsyncEmitter, AsyncProcessor, BlockPool, Buf, BuildError, ByteLen, Caps, Device,
    Emitter, ExecRef, Executor, FlowError, Fragment, Graph, GraphHandle, Hwm, Inlet, Input, Pipe,
    Processor, Queue, Reason, Runtime, SharedBlock, SpawnError, Stop, TeePolicy, Tokio,
};
use datastream_rs::WaitStrategy;

// ===================================================================================== helpers

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

/// Runs `f` on a helper thread so a hang fails the test instead of stalling the suite.
fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK))
        .expect("did not finish in time")
}

/// Waits (yielding) until `cond` holds; the deadline is only a hang guard.
fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        thread::yield_now();
    }
}

fn tokio_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

/// Records every block's value.
#[derive(Default)]
struct Record(Vec<u64>);
impl Processor for Record {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.0.push(*input);
    }
}

/// Counts blocks.
#[derive(Default)]
struct Count(u64);
impl Processor for Count {
    type In = u64;
    type Out = ();
    fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.0 += 1;
    }
}

/// Checks that values arrive as 0, 1, 2, ... (a panic fails the graph).
#[derive(Default)]
struct InOrder {
    next: u64,
}
impl Processor for InOrder {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        assert_eq!(*input, self.next, "out of order");
        self.next += 1;
    }
}

/// Sends every value, then `u64::MAX` from `finish`.
struct Notify(mpsc::Sender<u64>);
impl Processor for Notify {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        let _ = self.0.send(*input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, ()>) {
        let _ = self.0.send(u64::MAX);
    }
}

/// Blocks on its first block until the gate opens (or its sender goes), then records.
struct Stall<T> {
    gate: Option<mpsc::Receiver<()>>,
    seen: Vec<T>,
}
impl<T: Send + Sync + Clone + 'static> Processor for Stall<T> {
    type In = T;
    type Out = ();
    fn process(&mut self, input: Input<'_, T>, _: &mut Emitter<'_, ()>) {
        if let Some(gate) = self.gate.take() {
            let _ = gate.recv();
        }
        self.seen.push((*input).clone());
    }
}

/// An executor that holds its pipes until [`Gate::open`], then runs each on a thread.
#[derive(Clone)]
struct Gate(Arc<Mutex<Option<Vec<Pipe>>>>);

impl Gate {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Some(Vec::new()))))
    }
    fn open(&self) {
        let pipes = self.0.lock().unwrap().take().expect("opened once");
        for mut pipe in pipes {
            thread::spawn(move || pipe.run_blocking(WaitStrategy::default(), 64));
        }
    }
}

impl Executor for Gate {
    fn caps(&self) -> Caps {
        Caps {
            may_block: true,
            reactor: None,
        }
    }
    fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
        match self.0.lock().unwrap().as_mut() {
            Some(held) => held.push(pipe),
            None => {
                thread::spawn(move || pipe.run_blocking(WaitStrategy::default(), 64));
            }
        }
        Ok(())
    }
}

// ===================================================================================== devices

/// Which input blocks the simulated device may still touch, and what went wrong.
#[derive(Default)]
struct Track {
    touching: Mutex<HashSet<u64>>,
    /// Input blocks released while the device could still touch them.
    violations: AtomicUsize,
    /// Input blocks released.
    dropped: AtomicUsize,
}

/// An input block that reports being released while its device may touch it.
struct Tracked {
    id: u64,
    track: Arc<Track>,
}
impl Drop for Tracked {
    fn drop(&mut self) {
        if self.track.touching.lock().unwrap().contains(&self.id) {
            self.track.violations.fetch_add(1, SeqCst);
        }
        self.track.dropped.fetch_add(1, SeqCst);
    }
}
impl ByteLen for Tracked {
    fn byte_len(&self) -> usize {
        8
    }
}

/// What the simulated device and its worker thread share.
#[derive(Default)]
struct Sim {
    track: Arc<Track>,
    /// Completed outputs, in order.
    done: Mutex<VecDeque<u64>>,
    waker: Mutex<Option<Waker>>,
    jobs_in_flight: AtomicUsize,
    max_jobs_in_flight: AtomicUsize,
    /// Jobs started, and blocks in each (checked against `blocks_per_job`).
    jobs: AtomicUsize,
    biggest_job: AtomicUsize,
    cancel: AtomicBool,
    quiesces: AtomicUsize,
    /// With `stall`: jobs the worker may complete.
    permits: AtomicUsize,
}

impl Sim {
    fn wake(&self) {
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }
    fn register(&self, cx: &Context<'_>) {
        if !is_probe(cx) {
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
        }
    }
}

/// A device simulated by a worker thread: jobs of up to `per_job` blocks complete in order
/// after `latency` (or, with `stall`, only as `permits` allow). The device touches each input
/// block from its `submit` until the worker finishes (or cancels) its job.
struct SimDevice {
    sim: Arc<Sim>,
    tx: Option<mpsc::Sender<Vec<u64>>>,
    worker: Option<thread::JoinHandle<()>>,
    open: Vec<u64>,
    window: usize,
    per_job: usize,
    exec: Option<ExecRef>,
}

impl SimDevice {
    fn new(
        window: usize,
        per_job: usize,
        latency: Duration,
        stall: bool,
        exec: Option<ExecRef>,
    ) -> (Self, Arc<Sim>) {
        let sim = Arc::new(Sim::default());
        let (tx, rx) = mpsc::channel::<Vec<u64>>();
        let s = Arc::clone(&sim);
        let worker = thread::spawn(move || {
            while let Ok(job) = rx.recv() {
                let until = Instant::now() + latency;
                loop {
                    if s.cancel.load(SeqCst) {
                        break;
                    }
                    if stall {
                        let p = s.permits.load(SeqCst);
                        if p > 0 && s.permits.compare_exchange(p, p - 1, SeqCst, SeqCst).is_ok() {
                            break;
                        }
                    } else if Instant::now() >= until {
                        break;
                    }
                    thread::yield_now();
                }
                let cancelled = s.cancel.load(SeqCst);
                {
                    let mut touching = s.track.touching.lock().unwrap();
                    for id in &job {
                        touching.remove(id);
                    }
                }
                // The job leaves the device before its outputs appear: the stage may start a
                // new one as soon as it has seen them.
                s.jobs_in_flight.fetch_sub(1, SeqCst);
                if !cancelled {
                    s.done.lock().unwrap().extend(job.iter().copied());
                }
                s.wake();
            }
        });
        let dev = Self {
            sim: Arc::clone(&sim),
            tx: Some(tx),
            worker: Some(worker),
            open: Vec::new(),
            window,
            per_job,
            exec,
        };
        (dev, sim)
    }

    fn start_job(&mut self) {
        let n = self.sim.jobs_in_flight.fetch_add(1, SeqCst) + 1;
        self.sim.max_jobs_in_flight.fetch_max(n, SeqCst);
        self.sim.jobs.fetch_add(1, SeqCst);
        self.sim.biggest_job.fetch_max(self.open.len(), SeqCst);
        let job = std::mem::take(&mut self.open);
        self.tx.as_ref().unwrap().send(job).unwrap();
    }

    /// Cancels everything: the open job is dropped, the worker cancels the rest.
    fn begin_quiesce(&mut self) {
        if !self.sim.cancel.swap(true, SeqCst) {
            self.sim.quiesces.fetch_add(1, SeqCst);
        }
        let mut touching = self.sim.track.touching.lock().unwrap();
        for id in self.open.drain(..) {
            touching.remove(&id);
        }
    }

    fn pop_done(&self) -> Option<SharedBlock<u64>> {
        self.sim
            .done
            .lock()
            .unwrap()
            .pop_front()
            .map(SharedBlock::new)
    }
}

impl Device for SimDevice {
    type In = Tracked;
    type Out = u64;

    fn window(&self) -> usize {
        self.window
    }

    fn blocks_per_job(&self) -> usize {
        self.per_job
    }

    fn poll_ready(
        &mut self,
        _cx: &mut Context<'_>,
        _next: &SharedBlock<Tracked>,
    ) -> Poll<Result<(), Reason>> {
        Poll::Ready(Ok(()))
    }

    fn submit(&mut self, input: &SharedBlock<Tracked>) -> Result<(), Reason> {
        self.sim.track.touching.lock().unwrap().insert(input.id);
        self.open.push(input.id);
        if self.open.len() == self.per_job {
            self.start_job();
        }
        Ok(())
    }

    fn flush(&mut self) {
        if !self.open.is_empty() {
            self.start_job();
        }
    }

    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<u64>, Reason>> {
        if let Some(b) = self.pop_done() {
            return Poll::Ready(Ok(b));
        }
        self.sim.register(cx);
        match self.pop_done() {
            Some(b) => Poll::Ready(Ok(b)),
            None => Poll::Pending,
        }
    }

    fn quiesce(&mut self) {
        self.begin_quiesce();
        while self.sim.jobs_in_flight.load(SeqCst) > 0 {
            thread::yield_now();
        }
        self.sim.done.lock().unwrap().clear();
    }

    fn poll_quiesce(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // Never blocks the executor (a Tokio worker, say): the worker thread wakes us.
        self.begin_quiesce();
        if self.sim.jobs_in_flight.load(SeqCst) > 0 {
            self.sim.register(cx);
            if self.sim.jobs_in_flight.load(SeqCst) > 0 {
                return Poll::Pending;
            }
        }
        self.sim.done.lock().unwrap().clear();
        Poll::Ready(())
    }

    fn executor(&self) -> Option<ExecRef> {
        self.exec.clone()
    }
}

impl Drop for SimDevice {
    fn drop(&mut self) {
        self.sim.cancel.store(true, SeqCst);
        drop(self.tx.take());
        if let Some(w) = self.worker.take() {
            let _ = w.join();
        }
    }
}

const WINDOW: usize = 4;
const PER_JOB: usize = 3;

/// inlet -> queue -> device (window 4, 3 blocks per job) -> fused in-order check.
fn device_in_order(exec: Option<ExecRef>, rt: Runtime) {
    const N: u64 = 3000;
    let (dev, sim) = SimDevice::new(WINDOW, PER_JOB, Duration::from_micros(5), false, exec);
    let track = Arc::clone(&sim.track);
    let mut g = Graph::new();
    let inlet = g.inlet::<Tracked>();
    let q = g.queue(inlet, Queue::blocks(32));
    let d = g.add_device(dev);
    g.subscribe(q, d);
    let check = g.add(InOrder::default());
    g.connect(d, check);
    let mut running = g.start(&rt).expect("valid graph");
    let mut tx = running.inlet(inlet);
    let handle = running.handle();
    for id in 0..N {
        tx.push(Tracked {
            id,
            track: Arc::clone(&track),
        })
        .unwrap();
    }
    tx.close().unwrap();
    let live = handle.device_stats(&d).expect("a device");
    assert!(live.max_jobs_in_flight <= WINDOW);
    drop(handle);
    let mut report = running.wait().expect("graph result");
    assert_eq!(
        report.take(check).unwrap().next,
        N,
        "every result, in order"
    );
    let stats = report.device(&d).expect("device stats");
    eprintln!("device: {stats:?}");
    assert_eq!(stats.blocks, N);
    assert!(
        (1..=WINDOW).contains(&stats.max_jobs_in_flight),
        "{stats:?}"
    );
    assert!(stats.max_blocks_in_flight <= WINDOW * PER_JOB, "{stats:?}");
    assert!(stats.jobs >= N / PER_JOB as u64, "{stats:?}");
    assert!(
        stats.flushes >= 1 && stats.flushes <= stats.jobs,
        "{stats:?}"
    );
    // The device's own view agrees: never more than the window, never more than a job's
    // blocks per job.
    assert!(sim.max_jobs_in_flight.load(SeqCst) <= WINDOW);
    assert!(sim.biggest_job.load(SeqCst) <= PER_JOB);
    assert_eq!(sim.jobs.load(SeqCst) as u64, stats.jobs);
    assert_eq!(track.violations.load(SeqCst), 0);
    assert_eq!(track.dropped.load(SeqCst) as u64, N);
    assert_eq!(sim.quiesces.load(SeqCst), 0);
    assert!(report.take_device(d).is_some());
}

#[test]
fn device_results_in_order_within_window_threads() {
    within(30, || device_in_order(None, Runtime::new()));
}

#[test]
fn device_results_in_order_within_window_tokio() {
    within(30, || {
        let tokio = tokio_rt();
        // The device names its executor (`Device::executor`); everything else is on threads.
        let exec = ExecRef::new(Tokio::new(tokio.handle().clone()));
        device_in_order(Some(exec), Runtime::new());
    });
}

/// Fills the window with jobs that do not complete, then ends the graph abnormally with
/// `end` (which may consume the inlet); the device must be quiesced before any of its blocks
/// is released.
fn device_abort_in_flight(
    tokio: bool,
    end: impl FnOnce(Inlet<Tracked>, &GraphHandle, &Sim) -> Option<Inlet<Tracked>>,
) {
    const PUSHED: u64 = 40;
    let rt_tokio = tokio.then(tokio_rt);
    let exec = rt_tokio
        .as_ref()
        .map(|rt| ExecRef::new(Tokio::new(rt.handle().clone())));
    let (dev, sim) = SimDevice::new(WINDOW, 2, Duration::ZERO, true, exec);
    let track = Arc::clone(&sim.track);
    let mut g = Graph::new();
    let inlet = g.inlet::<Tracked>();
    let q = g.queue(inlet, Queue::blocks(64));
    let d = g.add_device(dev);
    g.subscribe(q, d);
    let out = g.add(Count::default());
    g.connect(d, out);
    let mut running = g.start(&Runtime::new()).expect("valid graph");
    let mut tx = running.inlet(inlet);
    let handle = running.handle();
    for id in 0..PUSHED {
        tx.push(Tracked {
            id,
            track: Arc::clone(&track),
        })
        .unwrap();
    }
    wait_until("the window is full", || {
        sim.jobs_in_flight.load(SeqCst) == WINDOW
    });
    assert!(!track.touching.lock().unwrap().is_empty());
    let tx = end(tx, &handle, &sim);
    let result = running.wait();
    assert!(
        matches!(result, Err(FlowError::Aborted(_))),
        "{:?}",
        result.err()
    );
    // The queue (and the blocks still in it) goes with the last handle to the graph.
    drop(tx);
    drop(handle);
    assert_eq!(sim.quiesces.load(SeqCst), 1, "quiesced once");
    assert_eq!(
        track.violations.load(SeqCst),
        0,
        "a block was released while the device could touch it"
    );
    assert_eq!(
        track.dropped.load(SeqCst) as u64,
        PUSHED,
        "every block released"
    );
    drop(rt_tokio);
}

#[test]
fn device_abort_with_jobs_in_flight_quiesces_first_threads() {
    // The window stays full and nothing completes: the stage sees the input's abort at a park
    // timeout (a peek at its input), then quiesces.
    within(30, || {
        device_abort_in_flight(false, |tx, _, _| {
            tx.abort(Reason::msg("abort with jobs in flight"));
            None
        })
    });
}

#[test]
fn device_abort_with_jobs_in_flight_quiesces_first_tokio() {
    // A Tokio task has no park timeout: the abort is seen at the next completion, with the
    // rest of the window still in flight; `poll_quiesce` then waits without blocking the
    // worker.
    within(30, || {
        device_abort_in_flight(true, |tx, _, sim| {
            tx.abort(Reason::msg("abort with jobs in flight"));
            sim.permits.store(1, SeqCst);
            None
        })
    });
}

#[test]
fn device_stop_with_jobs_in_flight_quiesces_first() {
    for tokio in [false, true] {
        within(30, move || {
            device_abort_in_flight(tokio, |tx, handle, _| {
                handle
                    .stop(Stop::Abort(Reason::msg("stopped")))
                    .wait()
                    .unwrap();
                Some(tx)
            })
        });
    }
}

/// A device that reserves an output block from its own pool in `poll_ready` (a per-input
/// resource) and does its work at `submit`.
struct PooledOut {
    pool: BlockPool,
    reserved: Option<datastream_rs::WritableBlock<Buf>>,
    done: VecDeque<SharedBlock<Buf>>,
}

impl Device for PooledOut {
    type In = u64;
    type Out = Buf;
    fn window(&self) -> usize {
        8
    }
    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        _next: &SharedBlock<u64>,
    ) -> Poll<Result<(), Reason>> {
        if self.reserved.is_none() {
            match self.pool.poll_alloc(cx) {
                Poll::Ready(b) => self.reserved = Some(b),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }
    fn submit(&mut self, input: &SharedBlock<u64>) -> Result<(), Reason> {
        let mut b = self.reserved.take().expect("reserved by poll_ready");
        b.as_words_mut()[0] = **input;
        self.done.push_back(b.freeze());
        Ok(())
    }
    fn poll_complete(&mut self, _: &mut Context<'_>) -> Poll<Result<SharedBlock<Buf>, Reason>> {
        match self.done.pop_front() {
            Some(b) => Poll::Ready(Ok(b)),
            None => Poll::Pending,
        }
    }
    fn quiesce(&mut self) {
        self.done.clear();
    }
}

/// Checks pooled output blocks: word 0 counts up from 0.
#[derive(Default)]
struct CheckBuf {
    next: u64,
}
impl Processor for CheckBuf {
    type In = Buf;
    type Out = ();
    fn process(&mut self, input: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
        assert_eq!(input.as_words()[0], self.next, "out of order");
        self.next += 1;
    }
}

#[test]
fn device_output_pool_backpressure() {
    within(30, || {
        const N: u64 = 5000;
        let pool = BlockPool::new(3, 64);
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(16));
        let d = g.add_device(PooledOut {
            pool: pool.clone(),
            reserved: None,
            done: VecDeque::new(),
        });
        g.subscribe(q, d);
        let back = g.queue(d, Queue::blocks(2));
        let check = g.add(CheckBuf::default());
        g.subscribe(back, check);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        for i in 0..N {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(check).unwrap().next, N);
        assert!(report.device(&d).unwrap().max_jobs_in_flight <= 8);
        let dev = report.take_device(d).expect("device handed back");
        drop(dev);
        assert_eq!(pool.available(), 3, "every output credit returned");
        assert_eq!(pool.stats().allocated, N);
    });
}

/// A device fed straight from the producer's pool (BYOB).
struct ReadFirstWord {
    done: VecDeque<SharedBlock<u64>>,
}
impl Device for ReadFirstWord {
    type In = Buf;
    type Out = u64;
    fn window(&self) -> usize {
        2
    }
    fn blocks_per_job(&self) -> usize {
        2
    }
    fn poll_ready(
        &mut self,
        _: &mut Context<'_>,
        _: &SharedBlock<Buf>,
    ) -> Poll<Result<(), Reason>> {
        Poll::Ready(Ok(()))
    }
    fn submit(&mut self, input: &SharedBlock<Buf>) -> Result<(), Reason> {
        self.done.push_back(SharedBlock::new(input.as_words()[0]));
        Ok(())
    }
    fn poll_complete(&mut self, _: &mut Context<'_>) -> Poll<Result<SharedBlock<u64>, Reason>> {
        match self.done.pop_front() {
            Some(b) => Poll::Ready(Ok(b)),
            None => Poll::Pending,
        }
    }
    fn quiesce(&mut self) {
        self.done.clear();
    }
}

#[test]
fn byob_pool_into_device() {
    within(30, || {
        const N: u64 = 4000;
        // 1 (being filled) + 2 (queue: owned delivery, effective wake batch 2) + 2 x 2 (window
        // x blocks per job).
        let need = 7;
        let build = |blocks: usize| {
            let pool = BlockPool::new(blocks, 4096);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(4));
            let d = g.add_device(ReadFirstWord {
                done: VecDeque::new(),
            });
            g.subscribe(q, d);
            let check = g.add(InOrder::default());
            g.connect(d, check);
            (g.start(&Runtime::new()), inlet, check, pool)
        };
        match build(need - 1).0 {
            Err(BuildError::PoolTooSmall {
                capacity, need: n, ..
            }) => {
                assert_eq!((capacity, n), (need - 1, need));
            }
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("a pool below the window was accepted"),
        }
        let (running, inlet, check, pool) = build(need);
        let mut running = running.expect("a big enough pool");
        let mut tx = running.inlet(inlet);
        for i in 0..N {
            let mut b = tx.alloc_blocking().unwrap();
            b.as_words_mut()[0] = i;
            tx.push_shared(b.freeze()).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(check).unwrap().next, N);
        assert_eq!(pool.available(), need, "every credit returned");
        assert_eq!(pool.stats().allocated, N);
    });
}

// ===================================================================================== merge

#[test]
fn merge_round_robin_is_fair() {
    within(30, || {
        const N: u64 = 2000;
        let gate = Gate::new();
        let rt = Runtime::new().with("gate", gate.clone());
        let mut g = Graph::new();
        let a = g.inlet::<u64>();
        let b = g.inlet::<u64>();
        let qa = g.queue(a, Queue::blocks(4096));
        let qb = g.queue(b, Queue::blocks(4096));
        let m = g.merge(&[qa, qb]);
        let rec = g.add(Record::default());
        g.connect(m, rec);
        g.place(m, "gate");
        let mut running = g.start(&rt).unwrap();
        let mut ta = running.inlet(a);
        let mut tb = running.inlet(b);
        // Both inputs are full before the merge runs.
        for i in 0..N {
            ta.push(i).unwrap();
            tb.push(1_000_000 + i).unwrap();
        }
        ta.close().unwrap();
        tb.close().unwrap();
        gate.open();
        let mut report = running.wait().unwrap();
        let seen = report.take(rec).unwrap().0;
        assert_eq!(seen.len() as u64, 2 * N);
        let from_a: Vec<u64> = seen.iter().copied().filter(|&v| v < 1_000_000).collect();
        let from_b: Vec<u64> = seen.iter().copied().filter(|&v| v >= 1_000_000).collect();
        assert_eq!(from_a, (0..N).collect::<Vec<_>>(), "input order kept");
        assert_eq!(from_b, (1_000_000..1_000_000 + N).collect::<Vec<_>>());
        // While both have data, neither input gets more than a budget (64) in a row.
        let both = seen.len() - seen.iter().rev().take_while(|&&v| v >= 1_000_000).count();
        let mut run = 0;
        let mut last = None;
        for &v in &seen[..both.min(seen.len() - 64)] {
            let src = v >= 1_000_000;
            run = if last == Some(src) { run + 1 } else { 1 };
            last = Some(src);
            assert!(run <= 64, "one input ran {run} blocks in a row");
        }
        let first_half = &seen[..N as usize];
        let a_share = first_half.iter().filter(|&&v| v < 1_000_000).count() as u64;
        assert!(
            a_share.abs_diff(N / 2) <= 64,
            "unfair: {a_share} of the first {N} from one input"
        );
    });
}

#[test]
fn implicit_merge_of_a_node_subscribed_to_two_queues() {
    within(30, || {
        let mut g = Graph::new();
        let a = g.inlet::<u64>();
        let b = g.inlet::<u64>();
        let qa = g.queue(a, Queue::blocks(16));
        let qb = g.queue(b, Queue::blocks(16));
        let rec = g.add(Record::default());
        g.subscribe(qa, rec);
        g.subscribe(qb, rec);
        let mut running = g.start(&Runtime::new()).unwrap();
        let topo = running.handle().describe();
        assert_eq!(topo.nodes.iter().filter(|n| n.kind == "merge").count(), 1);
        let mut ta = running.inlet(a);
        let mut tb = running.inlet(b);
        let pa = thread::spawn(move || {
            for i in 0..5000 {
                ta.push(i).unwrap();
            }
            ta.close().unwrap();
        });
        for i in 0..5000 {
            tb.push(10_000 + i).unwrap();
        }
        tb.close().unwrap();
        pa.join().unwrap();
        let mut report = running.wait().unwrap();
        let seen = report.take(rec).unwrap().0;
        assert_eq!(seen.len(), 10_000);
        let a: Vec<u64> = seen.iter().copied().filter(|&v| v < 10_000).collect();
        assert_eq!(a, (0..5000).collect::<Vec<_>>());
    });
}

#[test]
fn merge_ends_only_after_every_input_closed() {
    within(30, || {
        let mut g = Graph::new();
        let a = g.inlet::<u64>();
        let b = g.inlet::<u64>();
        let qa = g.queue(a, Queue::blocks(16));
        let qb = g.queue(b, Queue::blocks(16));
        let m = g.merge(&[qa, qb]);
        let (stx, srx) = mpsc::channel();
        let n = g.add(Notify(stx));
        g.connect(m, n);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut ta = running.inlet(a);
        let mut tb = running.inlet(b);
        ta.push(1).unwrap();
        ta.close().unwrap();
        tb.push(2).unwrap();
        tb.flush();
        let got: HashSet<u64> = [srx.recv().unwrap(), srx.recv().unwrap()].into();
        assert_eq!(got, [1, 2].into());
        tb.push(3).unwrap();
        tb.flush();
        assert_eq!(srx.recv().unwrap(), 3);
        // One input is still open: nothing has finished.
        assert!(srx.try_recv().is_err());
        assert!(!running.is_finished());
        tb.close().unwrap();
        assert_eq!(srx.recv().unwrap(), u64::MAX, "finish ran once both closed");
        running.wait().unwrap();
    });
}

#[test]
fn merge_aborts_on_the_first_abort() {
    within(30, || {
        let mut g = Graph::new();
        let a = g.inlet::<u64>();
        let b = g.inlet::<u64>();
        let qa = g.queue(a, Queue::blocks(16));
        let qb = g.queue(b, Queue::blocks(16));
        let m = g.merge(&[qa, qb]);
        let c = g.add(Count::default());
        g.connect(m, c);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut ta = running.inlet(a);
        let mut tb = running.inlet(b);
        ta.push(1).unwrap();
        tb.push(2).unwrap();
        ta.abort(Reason::msg("input a failed"));
        // The merge leaves its other input: that producer is cancelled.
        let err = loop {
            if let Err(e) = tb.push(3) {
                break e.reason;
            }
        };
        assert!(matches!(err, FlowError::Cancelled(_)), "{err:?}");
        drop(tb);
        let result = running.wait();
        assert!(
            matches!(result, Err(FlowError::Aborted(_))),
            "{:?}",
            result.err()
        );
    });
}

/// Spins a little per block, recording (source, sequence).
#[derive(Default)]
struct Slow(Vec<u64>);
impl Processor for Slow {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        let until = Instant::now() + Duration::from_nanos(200);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        self.0.push(*input);
    }
}

#[test]
fn merge_under_backpressure_keeps_order_and_marks() {
    within(30, || {
        const PER: u64 = 4000;
        const SOURCES: u64 = 3;
        let mut g = Graph::new();
        let inlets: Vec<_> = (0..SOURCES).map(|_| g.inlet::<u64>()).collect();
        let queues: Vec<_> = inlets
            .iter()
            .map(|&i| g.queue(i, Queue::blocks(8)))
            .collect();
        let m = g.merge(&queues);
        let pass = g.add(Pass);
        g.connect(m, pass);
        let out = g.queue(pass, Queue::blocks(4));
        let slow = g.add(Slow::default());
        g.subscribe(out, slow);
        let mut running = g.start(&Runtime::new()).unwrap();
        let producers: Vec<_> = inlets
            .iter()
            .enumerate()
            .map(|(s, &i)| {
                let mut tx = running.inlet(i);
                thread::spawn(move || {
                    for k in 0..PER {
                        tx.push(s as u64 * 1_000_000 + k).unwrap();
                    }
                    tx.close().unwrap();
                })
            })
            .collect();
        for p in producers {
            p.join().unwrap();
        }
        let mut report = running.wait().unwrap();
        let seen = report.take(slow).unwrap().0;
        assert_eq!(seen.len() as u64, SOURCES * PER);
        for s in 0..SOURCES {
            let mine: Vec<u64> = seen
                .iter()
                .copied()
                .filter(|v| v / 1_000_000 == s)
                .map(|v| v % 1_000_000)
                .collect();
            assert_eq!(mine, (0..PER).collect::<Vec<_>>(), "source {s}");
        }
        assert!(report.queue(out).unwrap().peak_blocks <= 4);
        for q in queues {
            assert!(report.queue(q).unwrap().peak_blocks <= 8);
        }
    });
}

struct Pass;
impl Processor for Pass {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.forward(input);
    }
}

struct PassAsync;
impl AsyncProcessor for PassAsync {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        out.forward(input);
        Ok(())
    }
}

/// A device that never runs (for build errors).
struct Idle;
impl Device for Idle {
    type In = u64;
    type Out = u64;
    fn window(&self) -> usize {
        1
    }
    fn poll_ready(
        &mut self,
        _: &mut Context<'_>,
        _: &SharedBlock<u64>,
    ) -> Poll<Result<(), Reason>> {
        Poll::Ready(Ok(()))
    }
    fn submit(&mut self, _: &SharedBlock<u64>) -> Result<(), Reason> {
        Ok(())
    }
    fn poll_complete(&mut self, _: &mut Context<'_>) -> Poll<Result<SharedBlock<u64>, Reason>> {
        Poll::Pending
    }
    fn quiesce(&mut self) {}
}

fn expect_fan_in(g: Graph, hint: &str) {
    match g.start(&Runtime::new()) {
        Err(BuildError::FanInAcrossPipes(msg)) => {
            assert!(msg.contains(hint), "{msg:?} does not mention {hint:?}")
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("an unsupported fan-in was accepted"),
    }
}

#[test]
fn fan_in_that_needs_a_merge_is_refused_clearly() {
    // An async node subscribed to two queues.
    let mut g = Graph::new();
    let (a, b) = (g.inlet::<u64>(), g.inlet::<u64>());
    let (qa, qb) = (g.queue(a, Queue::blocks(4)), g.queue(b, Queue::blocks(4)));
    let up = g.add_async(PassAsync);
    g.subscribe(qa, up);
    g.subscribe(qb, up);
    let c = g.add(Count::default());
    g.connect(up, c);
    expect_fan_in(g, "Graph::merge");

    // A device subscribed to two queues.
    let mut g = Graph::new();
    let (a, b) = (g.inlet::<u64>(), g.inlet::<u64>());
    let (qa, qb) = (g.queue(a, Queue::blocks(4)), g.queue(b, Queue::blocks(4)));
    let d = g.add_device(Idle);
    g.subscribe(qa, d);
    g.subscribe(qb, d);
    let c = g.add(Count::default());
    g.connect(d, c);
    expect_fan_in(g, "Graph::merge");

    // A merge reading one queue twice.
    let mut g = Graph::new();
    let a = g.inlet::<u64>();
    let qa = g.queue(a, Queue::blocks(4));
    let m = g.merge(&[qa, qa]);
    let c = g.add(Count::default());
    g.connect(m, c);
    expect_fan_in(g, "twice");

    // Fused inputs from two pipes still point at the merge.
    let mut g = Graph::new();
    let (a, b) = (g.inlet::<u64>(), g.inlet::<u64>());
    let (qa, qb) = (g.queue(a, Queue::blocks(4)), g.queue(b, Queue::blocks(4)));
    let (pa, pb) = (g.add(Pass), g.add(Pass));
    g.subscribe(qa, pa);
    g.subscribe(qb, pb);
    let c = g.add(Count::default());
    g.connect(pa, c);
    g.connect(pb, c);
    expect_fan_in(g, "Graph::merge");
}

// ===================================================================================== lossy taps

#[test]
fn lossy_tap_never_slows_the_producer() {
    within(30, || {
        const N: u64 = 20_000;
        const CAP: usize = 8;
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(64));
        let count = g.add(Count::default());
        g.subscribe(q, count);
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let stalled = g.add(Stall::<u64> {
            gate: Some(gate_rx),
            seen: Vec::new(),
        });
        g.blocking(stalled);
        let tap = g.subscribe_with(
            q,
            stalled,
            TeePolicy::Lossy {
                capacity: Hwm::Blocks(CAP),
            },
        );
        // An outlet tap nobody reads until the end.
        let lossy_out = g.outlet_with(
            q,
            TeePolicy::Lossy {
                capacity: Hwm::Blocks(4),
            },
        );
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let mut rx = running.outlet(lossy_out);
        let handle = running.handle();
        for i in 0..N {
            tx.push(i).unwrap();
        }
        // Every block was offered to the stalled tap without waiting for it.
        let live = handle.edge_stats(&tap).expect("a lossy tap");
        assert_eq!(live.delivered + live.dropped, N);
        assert!(live.delivered <= CAP as u64, "{live:?}");
        assert!(live.dropped >= N - CAP as u64, "{live:?}");
        assert!(handle
            .describe()
            .edges
            .iter()
            .any(|e| e.kind == "lossy-tap"));
        gate_tx.send(()).unwrap();
        tx.close().unwrap();
        let mut got = 0;
        while rx.recv().is_ok() {
            got += 1;
        }
        let mut report = running.wait().unwrap();
        assert_eq!(
            report.take(count).unwrap().0,
            N,
            "the lockstep subscriber saw all"
        );
        let t = report.edge(&tap).unwrap();
        assert_eq!(t, live, "nothing was pushed after the live read");
        let s = report.take(stalled).unwrap();
        assert_eq!(s.seen.len() as u64, t.delivered);
        assert!(s.seen.windows(2).all(|w| w[0] < w[1]));
        let o = report.edge(&lossy_out.edge()).unwrap();
        assert_eq!(o.delivered + o.dropped, N);
        assert_eq!(got, o.delivered);
        assert!(report.edge(&q.input()).is_none(), "not a tap");
    });
}

#[test]
fn lossy_attach_counts_exactly_from_switch_seq() {
    within(30, || {
        const BEFORE: u64 = 1000;
        const TOTAL: u64 = 21_000;
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(64));
        let count = g.add(Count::default());
        g.subscribe(q, count);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let handle = running.handle();
        for i in 0..BEFORE {
            tx.push(i).unwrap();
        }
        let mut f = Fragment::<u64>::new();
        let rec = f.add(Record::default());
        let entry = f.entry();
        f.connect(entry, rec);
        let applied = handle
            .attach(
                &q,
                f,
                TeePolicy::Lossy {
                    capacity: Hwm::Blocks(16),
                },
            )
            .wait()
            .expect("attached");
        let edge = applied.value;
        let switch_seq = applied.switch_seq;
        assert!(
            switch_seq <= BEFORE && switch_seq + 1 >= BEFORE,
            "{switch_seq}"
        );
        for i in BEFORE..TOTAL {
            tx.push(i).unwrap();
        }
        let live = handle.edge_stats(&edge).expect("a lossy tap");
        assert_eq!(live.delivered + live.dropped, TOTAL - switch_seq);
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(count).unwrap().0, TOTAL);
        let t = report.edge(&edge).unwrap();
        assert_eq!(t.delivered + t.dropped, TOTAL - switch_seq, "{t:?}");
        let seen = report.take(rec).unwrap().0;
        assert_eq!(seen.len() as u64, t.delivered);
        assert!(seen.windows(2).all(|w| w[0] < w[1]), "in order");
        assert!(
            seen.iter().all(|&v| v >= switch_seq),
            "nothing before switch_seq"
        );
    });
}

#[test]
fn lossy_tap_respects_a_byte_capacity() {
    within(30, || {
        const N: u64 = 200;
        let mut g = Graph::new();
        let inlet = g.inlet::<Vec<u8>>();
        let q = g.queue(inlet, Queue::blocks(64));
        let sink = g.add(Stall::<Vec<u8>> {
            gate: None,
            seen: Vec::new(),
        });
        g.subscribe(q, sink);
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let stalled = g.add(Stall::<Vec<u8>> {
            gate: Some(gate_rx),
            seen: Vec::new(),
        });
        g.blocking(stalled);
        let tap = g.subscribe_with(
            q,
            stalled,
            TeePolicy::Lossy {
                capacity: Hwm::Bytes(4000),
            },
        );
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let handle = running.handle();
        for i in 0..N {
            tx.push(vec![i as u8; 1000]).unwrap();
        }
        let live = handle.edge_stats(&tap).unwrap();
        assert_eq!(live.delivered + live.dropped, N);
        // 4000 bytes, exceeded by at most one block (as for `Hwm::Bytes`).
        assert!(live.delivered <= 5, "{live:?}");
        gate_tx.send(()).unwrap();
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.edge(&tap).unwrap(), live);
        assert_eq!(
            report.take(stalled).unwrap().seen.len() as u64,
            live.delivered
        );
    });
}

/// Rough cost of a lossy tap per block at 4 KiB (run with `--release -- --ignored
/// --nocapture`): the producer's time per push with no tap, with a tap whose reader keeps up
/// (every block delivered) and with a tap nobody reads (every block dropped). Medians of
/// interleaved rounds.
#[test]
#[ignore]
fn lossy_tap_cost() {
    const N: u64 = 4_000_000;
    // 0: no tap, 1: delivering tap, 2: dropping tap.
    let run = |variant: u8| {
        let mut g = Graph::new();
        let inlet = g.inlet::<Buf>();
        let q = g.queue(inlet, Queue::blocks(1024));
        let c = g.add(Drop4k);
        g.subscribe(q, c);
        let lossy = TeePolicy::Lossy {
            capacity: Hwm::Blocks(256),
        };
        match variant {
            1 => {
                let t = g.add(Drop4k);
                g.subscribe_with(q, t, lossy);
            }
            2 => {
                g.outlet_with(q, lossy);
            }
            _ => {}
        }
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        // Distinct blocks, so that no reference count is shared by every push.
        let blocks: Vec<_> = (0..1024)
            .map(|_| SharedBlock::new(Buf::heap(4096)))
            .collect();
        let t0 = Instant::now();
        for i in 0..N as usize {
            tx.push_shared(blocks[i % blocks.len()].clone()).unwrap();
        }
        let dt = t0.elapsed();
        tx.close().unwrap();
        running.wait().unwrap();
        dt.as_nanos() as f64 / N as f64
    };
    let mut ns = [Vec::new(), Vec::new(), Vec::new()];
    for _ in 0..7 {
        for v in 0..3u8 {
            ns[v as usize].push(run(v));
        }
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        (v[v.len() / 2], v[0], v[v.len() - 1])
    };
    let (plain, p0, p1) = median(&mut ns[0]);
    let (deliver, d0, d1) = median(&mut ns[1]);
    let (dropping, x0, x1) = median(&mut ns[2]);
    println!(
        "lossy tap, ns per push (median [min-max]): plain {plain:.1} [{p0:.1}-{p1:.1}], \
         delivering {deliver:.1} [{d0:.1}-{d1:.1}], dropping {dropping:.1} [{x0:.1}-{x1:.1}]"
    );
}

struct Drop4k;
impl Processor for Drop4k {
    type In = Buf;
    type Out = ();
    fn process(&mut self, _: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {}
}

// ===================================================================================== pools

#[test]
fn pooled_inlet_end_to_end_returns_every_credit() {
    within(30, || {
        const N: u64 = 5000;
        let pool = BlockPool::new(32, 4096);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(8));
        let check = g.add(CheckBuf::default());
        g.subscribe(q, check);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        assert!(tx.pool().unwrap().ptr_eq(&pool));
        for i in 0..N {
            let mut b = if i % 2 == 0 {
                tx.alloc_blocking().unwrap()
            } else {
                loop {
                    if let Some(b) = tx.try_alloc() {
                        break b;
                    }
                    thread::yield_now();
                }
            };
            b.as_words_mut()[0] = i;
            tx.push_shared(b.freeze()).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(check).unwrap().next, N);
        assert_eq!(pool.available(), 32, "every credit returned");
        let st = pool.stats();
        assert_eq!(st.allocated, N);
        assert_eq!(st.returned, N);
    });
}

/// A pooled inlet whose pool is exactly the minimum `start` accepts; the producer must never
/// starve (it would hang the test).
fn smallest_pool(subscribers: usize, async_alloc: bool) {
    // Miri: interpreted blocks are ~10^4x slower; a few hundred pool cycles still starve-test.
    const N: u64 = if cfg!(miri) { 1_000 } else { 20_000 };
    let build = |blocks: usize| {
        let pool = BlockPool::new(blocks, 256);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(4));
        let checks: Vec<_> = (0..subscribers)
            .map(|_| {
                let c = g.add(CheckBuf::default());
                g.subscribe(q, c);
                c
            })
            .collect();
        (g, inlet, checks, pool)
    };
    // Owned delivery to one subscriber: 1 + the effective wake batch (2 for a 4-block queue).
    // Read in place by two: 1 + the slot capacity (4).
    let need = if subscribers == 1 { 3 } else { 5 };
    let (g, ..) = build(need - 1);
    match g.start(&Runtime::new()) {
        Err(BuildError::PoolTooSmall {
            capacity, need: n, ..
        }) => assert_eq!((capacity, n), (need - 1, need)),
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("a pool below the minimum was accepted"),
    }
    let (g, inlet, checks, pool) = build(need);
    let tokio = async_alloc.then(tokio_rt);
    let rt = match &tokio {
        Some(t) => Runtime::new().with(Runtime::DEFAULT, Tokio::new(t.handle().clone())),
        None => Runtime::new(),
    };
    let mut running = g.start(&rt).expect("the minimum is accepted");
    let mut tx = running.inlet(inlet);
    match &tokio {
        Some(t) => t.block_on(async {
            for i in 0..N {
                let mut b = tx.alloc_async().await.unwrap();
                b.as_words_mut()[0] = i;
                std::future::poll_fn(|cx| tx.poll_ready(cx)).await.unwrap();
                tx.push_shared(b.freeze()).unwrap();
            }
            tx.close_async().await.unwrap();
        }),
        None => {
            for i in 0..N {
                let mut b = tx.alloc_blocking().unwrap();
                b.as_words_mut()[0] = i;
                tx.push_shared(b.freeze()).unwrap();
            }
            tx.close().unwrap();
        }
    }
    let mut report = running.wait().unwrap();
    for c in checks {
        assert_eq!(report.take(c).unwrap().next, N);
    }
    assert_eq!(pool.available(), need, "every credit returned");
}

#[test]
fn smallest_pool_never_starves_owned_delivery() {
    within(30, || smallest_pool(1, false));
}

#[test]
fn smallest_pool_never_starves_in_place() {
    within(30, || smallest_pool(2, false));
}

#[test]
fn smallest_pool_never_starves_async() {
    within(30, || smallest_pool(1, true));
    within(30, || smallest_pool(2, true));
}

#[test]
fn pool_too_small_counts_lossy_taps() {
    let pool = BlockPool::new(6, 1000);
    let mut g = Graph::new();
    let inlet = g.inlet_with_pool(pool);
    let q = g.queue(inlet, Queue::blocks(4));
    let c = g.add(CheckBuf::default());
    g.subscribe(q, c);
    // 1 + 2 (owned delivery: the tap does not count as a lockstep subscriber) + 4 (4000 bytes
    // of 1000-byte blocks).
    let o = g.outlet_with(
        q,
        TeePolicy::Lossy {
            capacity: Hwm::Bytes(4000),
        },
    );
    let _ = o;
    match g.start(&Runtime::new()) {
        Err(BuildError::PoolTooSmall { capacity, need, .. }) => {
            assert_eq!((capacity, need), (6, 7))
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("accepted"),
    }
}

/// A slow consumer of a pooled queue: with a pool of exactly the minimum, the producer waits
/// for it but never starves.
#[test]
fn pooled_inlet_with_slow_consumer() {
    within(30, || {
        let pool = BlockPool::new(3, 64);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(4));
        let slow = g.add(SlowBuf::default());
        g.subscribe(q, slow);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        for i in 0..2000u64 {
            let mut b = tx.alloc_blocking().unwrap();
            b.as_words_mut()[0] = i;
            tx.push_shared(b.freeze()).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(slow).unwrap().0, 2000);
        assert_eq!(pool.available(), 3);
    });
}

#[derive(Default)]
struct SlowBuf(u64);
impl Processor for SlowBuf {
    type In = Buf;
    type Out = ();
    fn process(&mut self, input: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
        assert_eq!(input.as_words()[0], self.0);
        let until = Instant::now() + Duration::from_micros(2);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        self.0 += 1;
    }
}

// ===================================================================================== async head

/// Returns `Pending` once (waking itself at once), then `Ready`.
struct YieldOnce(bool);
impl std::future::Future for YieldOnce {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Holds its borrowed input across an await, then forwards it (borrowed: no copy).
struct HoldAcrossAwait;
impl AsyncProcessor for HoldAcrossAwait {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        let before = *input;
        YieldOnce(false).await;
        assert_eq!(*input, before, "the block changed under a pending future");
        out.forward(input);
        Ok(())
    }
}

#[test]
fn async_head_keeps_the_block_across_awaits() {
    for tokio in [false, true] {
        within(30, move || {
            const N: u64 = 5000;
            let rt_tokio = tokio.then(tokio_rt);
            let rt = match &rt_tokio {
                Some(t) => Runtime::new().with("tokio", Tokio::new(t.handle().clone())),
                None => Runtime::new(),
            };
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let hold = g.add_async(HoldAcrossAwait);
            g.subscribe(q, hold);
            // Two subscribers: the async head reads in place (borrowed) rather than by value.
            let other = g.add(Count::default());
            g.subscribe(q, other);
            let check = g.add(InOrder::default());
            g.connect(hold, check);
            if tokio {
                g.place(hold, "tokio");
            }
            let mut running = g.start(&rt).unwrap();
            let mut tx = running.inlet(inlet);
            for i in 0..N {
                tx.push(i).unwrap();
            }
            tx.close().unwrap();
            let mut report = running.wait().unwrap();
            assert_eq!(report.take(check).unwrap().next, N);
            assert_eq!(report.take(other).unwrap().0, N);
            assert!(report.take_async(hold).is_some());
        });
    }
}

/// Counts drops.
struct DropGuard(Arc<AtomicUsize>);
impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// Never completes its first block (holding it borrowed and a guard), until dropped.
struct Forever {
    entered: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}
impl AsyncProcessor for Forever {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        let _guard = DropGuard(Arc::clone(&self.drops));
        self.entered.fetch_add(1, SeqCst);
        let held = &*input;
        std::future::pending::<()>().await;
        let _ = held;
        out.forward(input);
        Ok(())
    }
}

#[test]
fn async_head_drops_a_pending_future_on_stop() {
    for tokio in [false, true] {
        within(30, move || {
            let rt_tokio = tokio.then(tokio_rt);
            let rt = match &rt_tokio {
                Some(t) => Runtime::new().with(Runtime::DEFAULT, Tokio::new(t.handle().clone())),
                None => Runtime::new(),
            };
            let (entered, drops) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let f = g.add_async(Forever {
                entered: Arc::clone(&entered),
                drops: Arc::clone(&drops),
            });
            g.subscribe(q, f);
            let c = g.add(Count::default());
            g.connect(f, c);
            let mut running = g.start(&rt).unwrap();
            let mut tx = running.inlet(inlet);
            let handle = running.handle();
            for i in 0..3 {
                tx.push(i).unwrap();
            }
            tx.flush();
            wait_until("the first block is in process", || {
                entered.load(SeqCst) == 1
            });
            assert_eq!(drops.load(SeqCst), 0);
            handle
                .stop(Stop::Abort(Reason::msg("stop")))
                .wait()
                .unwrap();
            let result = running.wait();
            assert!(
                matches!(result, Err(FlowError::Aborted(_))),
                "{:?}",
                result.err()
            );
            assert_eq!(drops.load(SeqCst), 1, "the pending future was dropped once");
            assert_eq!(entered.load(SeqCst), 1);
            drop(tx);
        });
    }
}

// ============================================================ adversarial-review regressions

/// Regression tests for the adversarial review of device stages, lossy taps, queue marks and
/// executors written outside the crate: each names its finding (`AC-n`, `Mn`, `FA-n`) and
/// fails without that finding's fix, or (`Sn`) pins down a property the review checked and
/// found sound. Waits are bounded and only guard against hangs.
mod review_fixes {
    use std::collections::{HashSet, VecDeque};
    use std::sync::atomic::{
        AtomicBool, AtomicU64, AtomicUsize,
        Ordering::{Acquire, Release, SeqCst},
    };
    use std::sync::{mpsc, Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use datastream_rs::flow::{
        is_probe, BlockAlloc, BlockPool, Buf, ByteLen, Caps, Device, Emitter, ExecRef, Executor,
        FlowError, Fragment, Graph, GraphHandle, HeapAlloc, Hwm, Input, MemKind, Pipe, Processor,
        Queue, RawMem, Reason, Runtime, SharedBlock, SpawnError, Step, Stop, TeePolicy, Tokio,
        TryPushError,
    };

    // ------------------------------------------------------------------------------- helpers

    /// Runs `f` on a helper thread; `None` if it did not finish within `secs`.
    fn try_within<T: Send + 'static>(
        secs: u64,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            let _ = tx.send(r);
        });
        match rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK)) {
            Ok(Ok(v)) => Some(v),
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => None,
        }
    }

    fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
        try_within(secs, f).expect("did not finish in time (hang)")
    }

    /// Polls `cond` until it holds (a hang guard: the condition is the synchronization).
    fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let t0 = Instant::now();
        while !cond() {
            assert!(
                t0.elapsed() < Duration::from_secs(20 * crate::MIRI_SLACK),
                "timed out waiting for {what}"
            );
            thread::yield_now();
        }
    }

    fn tokio_rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    }

    /// What one processor saw: a contiguous, ordered range or not.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct Seen {
        first: Option<u64>,
        last: Option<u64>,
        count: u64,
        breaks: u64,
    }
    impl Seen {
        fn see(&mut self, v: u64) {
            match self.last {
                None => self.first = Some(v),
                Some(l) if v != l.wrapping_add(1) => self.breaks += 1,
                Some(_) => {}
            }
            self.last = Some(v);
            self.count += 1;
        }
    }

    #[derive(Debug, Default)]
    struct SeqCheck {
        seen: Seen,
    }
    impl Processor for SeqCheck {
        type In = u64;
        type Out = ();
        fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            self.seen.see(*input);
        }
    }

    #[derive(Debug, Default)]
    struct Mark {
        seen: Seen,
    }
    impl Processor for Mark {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            self.seen.see(*input);
            out.forward(input);
        }
    }

    #[derive(Default)]
    struct CountU64(u64);
    impl Processor for CountU64 {
        type In = u64;
        type Out = ();
        fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    #[derive(Default)]
    struct CountBuf(u64);
    impl Processor for CountBuf {
        type In = Buf;
        type Out = ();
        fn process(&mut self, _: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    #[derive(Default)]
    struct CountVec(u64);
    impl Processor for CountVec {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, _: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    /// An executor that holds its pipes until [`Held::release`], then runs each on a thread.
    #[derive(Clone, Default)]
    struct Held(Arc<Mutex<(bool, Vec<Pipe>)>>);

    impl Held {
        fn release(&self) {
            let pipes = {
                let mut g = self.0.lock().unwrap();
                g.0 = true;
                std::mem::take(&mut g.1)
            };
            for mut pipe in pipes {
                thread::spawn(move || {
                    pipe.run_blocking(datastream_rs::WaitStrategy::default(), 64)
                });
            }
        }
    }

    impl Executor for Held {
        fn caps(&self) -> Caps {
            Caps {
                may_block: true,
                reactor: None,
            }
        }
        fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
            let mut g = self.0.lock().unwrap();
            if g.0 {
                thread::spawn(move || {
                    pipe.run_blocking(datastream_rs::WaitStrategy::default(), 64)
                });
            } else {
                g.1.push(pipe);
            }
            Ok(())
        }
    }

    // ---------------------------------------------------------------------------------- AC-4
    //
    // AC-4: a lossy tap whose producer is a pipe never ended when that pipe was cancelled (its
    // last lockstep subscriber left): the cancelled segment ended without sealing the tap's
    // side queue, so the tap's pipe, and `RunningGraph::wait`, waited forever.

    fn ac4_graph(runtime_tap: bool) {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q1 = g.queue(inlet, Queue::blocks(64));
        let fwd = g.add(Mark::default());
        g.subscribe(q1, fwd);
        let q2 = g.queue(fwd, Queue::blocks(64));
        let out = g.outlet(q2);
        let tap = TeePolicy::Lossy {
            capacity: Hwm::Blocks(1024),
        };
        if !runtime_tap {
            let check = g.add(SeqCheck::default());
            g.subscribe_with(q2, check, tap);
        }
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let rx = running.outlet(out);
        if runtime_tap {
            let mut f = Fragment::<u64>::new();
            let check = f.add(SeqCheck::default());
            let entry = f.entry();
            f.connect(entry, check);
            running.handle().attach(&q2, f, tap).wait().expect("attach");
        }
        for i in 0..10 {
            tx.push(i).unwrap();
        }
        // The only lockstep subscriber of q2 leaves; the cancel travels up to the inlet.
        drop(rx);
        let mut n = 10;
        let err = loop {
            match tx.push(n) {
                Ok(()) => n += 1,
                Err(c) => break c.reason,
            }
            assert!(n < 10_000_000, "the cancel never reached the inlet");
        };
        assert!(matches!(err, FlowError::Cancelled(_)), "{err:?}");
        let _ = tx.close();
        let ended = try_within(10, move || running.wait().map(|_| ()));
        assert!(
            ended.is_some(),
            "the graph never ended: the lossy tap's side queue was never closed after its \
             producer pipe was cancelled (tap {})",
            if runtime_tap {
                "attached at runtime"
            } else {
                "built with the graph"
            }
        );
    }

    #[test]
    fn ac4_lossy_tap_of_a_cancelled_pipe_ends() {
        ac4_graph(false);
    }

    #[test]
    fn ac4_runtime_lossy_tap_of_a_cancelled_pipe_ends() {
        ac4_graph(true);
    }

    // ---------------------------------------------------------------------------------- AC-8
    //
    // AC-8: a blocking `push` into a full queue left its block in the leaf's stash and
    // returned; `flush` only republished, so the stashed block stayed invisible until the next
    // push or close although the consumer had made room. `flush` now drains the stash.

    #[test]
    fn ac8_flush_makes_a_stashed_block_visible() {
        within(20, || {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(2));
            let outlet = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let mut tx = running.inlet(inlet);
            let mut rx = running.outlet(outlet);
            // Two blocks fill the queue; the third is stashed and push returns at once.
            for i in 0..3 {
                tx.push(i).unwrap();
            }
            // The consumer reads what the queue holds: there is room for the stashed block.
            assert_eq!(*rx.recv().unwrap(), 0);
            assert_eq!(*rx.recv().unwrap(), 1);
            tx.flush();
            let got = rx.try_recv().unwrap().map(|b| *b);
            assert_eq!(
                got,
                Some(2),
                "block 2 was pushed (Ok) and flushed, the queue has room, but the block is \
                 still in the inlet's stash"
            );
            tx.close().unwrap();
            drop(rx);
            let _ = running.wait();
        });
    }

    /// Which input blocks the device may still touch, and what was released too early.
    #[derive(Default)]
    struct Track {
        touching: Mutex<HashSet<u64>>,
        /// Input blocks released while the device could still touch them.
        violations: AtomicUsize,
        dropped: AtomicUsize,
    }

    /// An input block that reports being released while its device may touch it.
    struct Tracked {
        id: u64,
        track: Arc<Track>,
    }
    impl Drop for Tracked {
        fn drop(&mut self) {
            if self.track.touching.lock().unwrap().contains(&self.id) {
                self.track.violations.fetch_add(1, SeqCst);
            }
            self.track.dropped.fetch_add(1, SeqCst);
        }
    }
    impl ByteLen for Tracked {
        fn byte_len(&self) -> usize {
            8
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum QuiesceMode {
        /// Stops at once and gives every block back.
        Normal,
        /// The quiesce call panics (a dead card): the device never confirms that it stopped, so
        /// none of its blocks may be released.
        Panic,
        /// `poll_quiesce` is `Pending` once (the card is draining), then panics.
        PendingThenPanic,
    }

    /// What the test controls about a [`HoldDevice`].
    struct DevCtl {
        track: Arc<Track>,
        /// Completions the device may deliver.
        permits: AtomicUsize,
        /// `poll_complete` fails instead of completing.
        fail_complete: AtomicBool,
        quiesce: QuiesceMode,
        quiesce_calls: AtomicUsize,
        waker: Mutex<Option<Waker>>,
    }

    impl DevCtl {
        fn new(track: Arc<Track>, quiesce: QuiesceMode) -> Arc<Self> {
            Arc::new(Self {
                track,
                permits: AtomicUsize::new(0),
                fail_complete: AtomicBool::new(false),
                quiesce,
                quiesce_calls: AtomicUsize::new(0),
                waker: Mutex::new(None),
            })
        }
        fn wake(&self) {
            if let Some(w) = self.waker.lock().unwrap().take() {
                w.wake();
            }
        }
    }

    /// A device that touches each input from `submit` until it completes it (only as `permits`
    /// allow), checked by [`Tracked`]'s drop.
    struct HoldDevice {
        ctl: Arc<DevCtl>,
        submitted: VecDeque<u64>,
        window: usize,
        exec: Option<ExecRef>,
    }

    impl Device for HoldDevice {
        type In = Tracked;
        type Out = u64;
        fn window(&self) -> usize {
            self.window
        }
        fn poll_ready(
            &mut self,
            _: &mut Context<'_>,
            _: &SharedBlock<Tracked>,
        ) -> Poll<Result<(), Reason>> {
            Poll::Ready(Ok(()))
        }
        fn submit(&mut self, input: &SharedBlock<Tracked>) -> Result<(), Reason> {
            self.ctl.track.touching.lock().unwrap().insert(input.id);
            self.submitted.push_back(input.id);
            Ok(())
        }
        fn poll_complete(
            &mut self,
            cx: &mut Context<'_>,
        ) -> Poll<Result<SharedBlock<u64>, Reason>> {
            if self.ctl.fail_complete.load(SeqCst) && !self.submitted.is_empty() {
                return Poll::Ready(Err(Reason::msg("DMA error")));
            }
            let p = self.ctl.permits.load(SeqCst);
            if p > 0 && !self.submitted.is_empty() {
                self.ctl.permits.store(p - 1, SeqCst);
                let id = self.submitted.pop_front().unwrap();
                self.ctl.track.touching.lock().unwrap().remove(&id);
                return Poll::Ready(Ok(SharedBlock::new(id)));
            }
            if !is_probe(cx) {
                *self.ctl.waker.lock().unwrap() = Some(cx.waker().clone());
            }
            Poll::Pending
        }
        fn quiesce(&mut self) {
            self.ctl.quiesce_calls.fetch_add(1, SeqCst);
            match self.ctl.quiesce {
                QuiesceMode::Normal => {
                    let mut touching = self.ctl.track.touching.lock().unwrap();
                    for id in self.submitted.drain(..) {
                        touching.remove(&id);
                    }
                }
                QuiesceMode::Panic | QuiesceMode::PendingThenPanic => {
                    panic!("quiesce failed: the card did not stop")
                }
            }
        }
        fn poll_quiesce(&mut self, cx: &mut Context<'_>) -> Poll<()> {
            if self.ctl.quiesce == QuiesceMode::PendingThenPanic
                && self.ctl.quiesce_calls.fetch_add(1, SeqCst) == 0
            {
                // The card is still draining: come back when it says so.
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.quiesce();
            Poll::Ready(())
        }
        fn executor(&self) -> Option<ExecRef> {
            self.exec.clone()
        }
    }

    /// inlet -> queue -> HoldDevice (window 4) -> `tail`. Pushes 10 blocks and waits until the
    /// window is full, then runs `end`, then waits for the graph. Returns (graph result, track).
    fn device_with_full_window<P>(
        quiesce: QuiesceMode,
        tail: P,
        exec: Option<ExecRef>,
        end: impl FnOnce(&GraphHandle, &DevCtl),
    ) -> (Result<(), FlowError>, Arc<Track>, Arc<DevCtl>)
    where
        P: Processor<In = u64, Out = ()>,
    {
        const WINDOW: usize = 4;
        let track = Arc::new(Track::default());
        let ctl = DevCtl::new(Arc::clone(&track), quiesce);
        let dev = HoldDevice {
            ctl: Arc::clone(&ctl),
            submitted: VecDeque::new(),
            window: WINDOW,
            exec,
        };
        let mut g = Graph::new();
        let inlet = g.inlet::<Tracked>();
        let q = g.queue(inlet, Queue::blocks(16));
        let d = g.add_device(dev);
        g.subscribe(q, d);
        let t = g.add(tail);
        g.connect(d, t);
        let mut running = g.start(&Runtime::new()).expect("valid graph");
        let mut tx = running.inlet(inlet);
        let handle = running.handle();
        for id in 0..10 {
            tx.push(Tracked {
                id,
                track: Arc::clone(&track),
            })
            .unwrap();
        }
        wait_until("the window is full", || {
            track.touching.lock().unwrap().len() == WINDOW
        });
        end(&handle, &ctl);
        drop(tx);
        let result = running.wait().map(|_| ());
        drop(handle);
        (result, track, ctl)
    }

    /// Panics on the first block it sees.
    struct PanicTail;
    impl Processor for PanicTail {
        type In = u64;
        type Out = ();
        fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            panic!("tail processor panicked with jobs in flight");
        }
    }

    // ------------------------------------------------------------------------------------ M1
    //
    // M1: `DeviceStage::fail` released every in-flight input block after a panicking
    // `quiesce`/`poll_quiesce`, although the device never confirmed it had stopped: with
    // pooled DMA blocks the pool would hand those buffers out while the card may still use
    // them. They are now leaked instead, as the stage documents. A leak checker (the ASan
    // runs' LeakSanitizer) rightly reports that leak, so each scenario runs in a child process
    // (this test binary, re-run on the ignored child test) with leak detection off.

    const M1_CHILD: &str = "FLOW_TEST_M1_CHILD";

    /// Re-runs this test binary on the ignored test `test` of this module, alone in a process
    /// of its own with leak detection off, and fails with the tail of its output unless it
    /// passed.
    ///
    /// Miri cannot spawn processes; run a child directly there with
    /// `MIRIFLAGS="-Zmiri-env-set=FLOW_TEST_M1_CHILD=1 -Zmiri-ignore-leaks"` and
    /// `-- --exact review_fixes::<child> --ignored`.
    fn run_child(test: &str) {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("review_fixes::{test}"),
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(M1_CHILD, "1")
            .env("LSAN_OPTIONS", "detect_leaks=0")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "child test {test} failed ({}):\n{stdout}\n{stderr}",
            out.status
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "spawns a process; run the child test directly (see run_child)"
    )]
    fn m1_device_blocks_kept_after_quiesce_panicked_on_stop() {
        run_child("m1_child_quiesce_panicked_on_stop");
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "spawns a process; run the child test directly (see run_child)"
    )]
    fn m1_device_blocks_kept_after_poll_quiesce_pending_then_panic() {
        run_child("m1_child_poll_quiesce_pending_then_panic");
    }

    #[test]
    #[ignore = "child process of m1_device_blocks_kept_after_quiesce_panicked_on_stop"]
    fn m1_child_quiesce_panicked_on_stop() {
        if std::env::var_os(M1_CHILD).is_none() {
            return;
        }
        let (result, track, ctl) = within(20, || {
            device_with_full_window(
                QuiesceMode::Panic,
                CountU64::default(),
                None,
                |handle, _| {
                    handle
                        .stop(Stop::Abort(Reason::msg("stop with jobs in flight")))
                        .wait()
                        .unwrap();
                },
            )
        });
        assert!(
            matches!(result, Err(FlowError::Panicked { .. })),
            "{result:?}"
        );
        assert!(ctl.quiesce_calls.load(SeqCst) >= 1);
        assert_eq!(
            track.violations.load(SeqCst),
            0,
            "in-flight blocks were released although the device's quiesce never returned"
        );
    }

    /// M1, second path: `poll_quiesce` is `Pending` (the card is draining), then panics.
    #[test]
    #[ignore = "child process of m1_device_blocks_kept_after_poll_quiesce_pending_then_panic"]
    fn m1_child_poll_quiesce_pending_then_panic() {
        if std::env::var_os(M1_CHILD).is_none() {
            return;
        }
        let (result, track, _) = within(20, || {
            device_with_full_window(
                QuiesceMode::PendingThenPanic,
                CountU64::default(),
                None,
                |handle, _| {
                    handle
                        .stop(Stop::Abort(Reason::msg("stop with jobs in flight")))
                        .wait()
                        .unwrap();
                },
            )
        });
        assert!(
            matches!(result, Err(FlowError::Panicked { .. })),
            "{result:?}"
        );
        assert_eq!(
            track.violations.load(SeqCst),
            0,
            "in-flight blocks were released although the device's quiesce never completed"
        );
    }

    // ------------------------------------------------------------------------------------ S1
    //
    // S1 (sound): the other abnormal ends with jobs in flight quiesce before releasing
    // anything: a tail processor panicking on a completion, a device error from
    // `poll_complete`, and the Tokio runtime running the device stage being dropped.

    #[test]
    fn s1_device_quiesces_before_release_on_tail_panic_error_and_runtime_drop() {
        // A tail panic on the first completion, three blocks still on the card.
        let (result, track, ctl) = within(20, || {
            device_with_full_window(QuiesceMode::Normal, PanicTail, None, |_, ctl| {
                ctl.permits.store(1, SeqCst);
                ctl.wake();
            })
        });
        assert!(
            matches!(result, Err(FlowError::Panicked { .. })),
            "{result:?}"
        );
        assert_eq!(ctl.quiesce_calls.load(SeqCst), 1);
        assert_eq!(track.violations.load(SeqCst), 0);
        assert_eq!(track.dropped.load(SeqCst), 10);

        // A device error.
        let (result, track, ctl) = within(20, || {
            device_with_full_window(QuiesceMode::Normal, CountU64::default(), None, |_, ctl| {
                ctl.fail_complete.store(true, SeqCst);
                ctl.wake();
            })
        });
        assert!(
            matches!(result, Err(FlowError::Processor { .. })),
            "{result:?}"
        );
        assert_eq!(ctl.quiesce_calls.load(SeqCst), 1);
        assert_eq!(track.violations.load(SeqCst), 0);
        assert_eq!(track.dropped.load(SeqCst), 10);

        // The Tokio runtime running the device's pipe goes away mid-flight.
        let (result, track, ctl) = within(20, || {
            let rt = tokio_rt();
            let exec = ExecRef::new(Tokio::new(rt.handle().clone()));
            let rt = Mutex::new(Some(rt));
            device_with_full_window(
                QuiesceMode::Normal,
                CountU64::default(),
                Some(exec),
                move |_, _| {
                    drop(rt.lock().unwrap().take());
                },
            )
        });
        assert!(result.is_err(), "{result:?}");
        assert_eq!(ctl.quiesce_calls.load(SeqCst), 1);
        assert_eq!(track.violations.load(SeqCst), 0);
        assert_eq!(track.dropped.load(SeqCst), 10);
    }

    // ------------------------------------------------------------------------------------ S3
    //
    // S3 (sound): pooled blocks from a byte-tracking allocator travel through a pooled inlet,
    // a queue read in place by two lockstep subscribers plus a lossy tap, and a device that
    // reads them by address from another thread: the device never sees a reused block, every
    // block comes home, and the pool frees every byte exactly once.

    /// A `BlockAlloc` that tracks every byte: live allocations, frees (a double free or a free of
    /// unknown memory is counted), and a "poison" fill on free so that a stale reader sees garbage.
    #[derive(Clone, Default)]
    struct Ledger(Arc<Mutex<LedgerInner>>);
    #[derive(Default)]
    struct LedgerInner {
        live: std::collections::HashMap<usize, usize>,
        allocs: usize,
        bad_frees: usize,
    }
    // SAFETY: memory comes from `HeapAlloc`; only bookkeeping is added, and bad frees are not
    // forwarded.
    unsafe impl BlockAlloc for Ledger {
        fn alloc(&self, bytes: usize) -> Option<RawMem> {
            let mem = HeapAlloc.alloc(bytes)?;
            let mut l = self.0.lock().unwrap();
            l.live.insert(mem.ptr.as_ptr() as usize, bytes);
            l.allocs += 1;
            Some(RawMem {
                ptr: mem.ptr,
                dma_addr: Some(mem.ptr.as_ptr() as u64),
            })
        }
        unsafe fn free(&self, mem: RawMem, bytes: usize) {
            let mut l = self.0.lock().unwrap();
            if l.live.remove(&(mem.ptr.as_ptr() as usize)) != Some(bytes) {
                l.bad_frees += 1;
                return;
            }
            drop(l);
            // SAFETY: outstanding memory from `HeapAlloc.alloc(bytes)`, never used again.
            unsafe {
                mem.ptr.as_ptr().write_bytes(0xdd, bytes);
                HeapAlloc.free(mem, bytes)
            }
        }
        fn kind(&self) -> MemKind {
            MemKind::HostDma
        }
    }

    /// A device that reads each submitted pooled block's memory from a worker thread, by its
    /// device address, until it completes it, and checks the producer's stamp is still there
    /// (a block released and reused while the card reads it shows another stamp).
    struct StampCheck {
        jobs: mpsc::Sender<(u64, usize, u64)>,
        done: Arc<Mutex<VecDeque<u64>>>,
        waker: Arc<Mutex<Option<Waker>>>,
        in_flight: usize,
        worker: Option<thread::JoinHandle<()>>,
    }

    struct StampShared {
        bad: AtomicUsize,
    }

    impl StampCheck {
        fn new(shared: Arc<StampShared>) -> Self {
            let (jobs, rx) = mpsc::channel::<(u64, usize, u64)>();
            let done = Arc::new(Mutex::new(VecDeque::new()));
            let waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
            let (d, w) = (Arc::clone(&done), Arc::clone(&waker));
            let worker = thread::spawn(move || {
                while let Ok((addr, len, stamp)) = rx.recv() {
                    // Read the block a few times, as a slow DMA engine would.
                    for _ in 0..3 {
                        // SAFETY: the stage keeps the block (and so its memory) until this job's
                        // completion is delivered below; the device address is the CPU address.
                        let words =
                            unsafe { std::slice::from_raw_parts(addr as *const u64, len / 8) };
                        if words.iter().any(|&x| x != stamp) {
                            shared.bad.fetch_add(1, SeqCst);
                            break;
                        }
                        thread::yield_now();
                    }
                    d.lock().unwrap().push_back(stamp);
                    if let Some(w) = w.lock().unwrap().take() {
                        w.wake();
                    }
                }
            });
            Self {
                jobs,
                done,
                waker,
                in_flight: 0,
                worker: Some(worker),
            }
        }
    }

    impl Drop for StampCheck {
        fn drop(&mut self) {
            let (tx, _) = mpsc::channel();
            drop(std::mem::replace(&mut self.jobs, tx));
            if let Some(w) = self.worker.take() {
                let _ = w.join();
            }
        }
    }

    impl Device for StampCheck {
        type In = Buf;
        type Out = u64;
        fn window(&self) -> usize {
            4
        }
        fn poll_ready(
            &mut self,
            _: &mut Context<'_>,
            _: &SharedBlock<Buf>,
        ) -> Poll<Result<(), Reason>> {
            Poll::Ready(Ok(()))
        }
        fn submit(&mut self, input: &SharedBlock<Buf>) -> Result<(), Reason> {
            let addr = input
                .dma_addr()
                .ok_or_else(|| Reason::msg("not DMA memory"))?;
            self.jobs
                .send((addr, input.len(), input.as_words()[0]))
                .map_err(|_| Reason::msg("card gone"))?;
            self.in_flight += 1;
            Ok(())
        }
        fn poll_complete(
            &mut self,
            cx: &mut Context<'_>,
        ) -> Poll<Result<SharedBlock<u64>, Reason>> {
            if let Some(s) = self.done.lock().unwrap().pop_front() {
                self.in_flight -= 1;
                return Poll::Ready(Ok(SharedBlock::new(s)));
            }
            if !is_probe(cx) {
                *self.waker.lock().unwrap() = Some(cx.waker().clone());
            }
            match self.done.lock().unwrap().pop_front() {
                Some(s) => {
                    self.in_flight -= 1;
                    Poll::Ready(Ok(SharedBlock::new(s)))
                }
                None => Poll::Pending,
            }
        }
        fn quiesce(&mut self) {
            while self.in_flight > 0 {
                if self.done.lock().unwrap().pop_front().is_some() {
                    self.in_flight -= 1;
                } else {
                    thread::yield_now();
                }
            }
        }
    }

    #[test]
    fn s3_tracked_pool_blocks_through_queue_tap_and_device() {
        // Miri: interpreted blocks are ~10^4x slower; 500 still cycles the 48-block pool ~10x.
        const N: u64 = if cfg!(miri) { 500 } else { 5000 };
        let ledger = Ledger::default();
        let shared = Arc::new(StampShared {
            bad: AtomicUsize::new(0),
        });
        let (l2, s2) = (ledger.clone(), Arc::clone(&shared));
        within(60, move || {
            let pool = BlockPool::with_alloc(48, 1024, l2);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(16));
            let a = g.add(CountBuf::default());
            g.subscribe(q, a);
            let dev = g.add_device(StampCheck::new(s2));
            g.subscribe(q, dev);
            let c = g.add(CountU64::default());
            g.connect(dev, c);
            let tap = g.add(CountBuf::default());
            g.subscribe_with(
                q,
                tap,
                TeePolicy::Lossy {
                    capacity: Hwm::Blocks(4),
                },
            );
            let mut running = g.start(&Runtime::new()).expect("valid graph");
            let mut tx = running.inlet(inlet);
            for i in 0..N {
                let mut block = tx.alloc_blocking().unwrap();
                block.as_words_mut().fill(i + 1);
                tx.push_shared(block.freeze()).unwrap();
            }
            tx.close().unwrap();
            let mut report = running.wait().expect("graph result");
            assert_eq!(report.take(a).unwrap().0, N);
            assert_eq!(report.take(c).unwrap().0, N);
            assert_eq!(pool.available(), pool.capacity(), "every credit home");
            drop(report);
            drop(pool);
        });
        assert_eq!(shared.bad.load(SeqCst), 0, "the device read a reused block");
        let l = ledger.0.lock().unwrap();
        assert_eq!(l.allocs, 48);
        assert_eq!(
            l.bad_frees, 0,
            "a block was freed twice or with the wrong size"
        );
        assert!(l.live.is_empty(), "{} blocks never freed", l.live.len());
    }

    // ------------------------------------------------------------------------------------ S4
    //
    // S4 (sound): a lossy tap's byte capacity bounds what its side queue holds (no
    // `min_slots` floor there): with the tap's reader not running, a 64 KiB tap takes exactly
    // four 16 KiB blocks and drops the rest.

    #[test]
    fn s4_lossy_tap_byte_capacity_bounds_its_side_queue() {
        let (delivered, dropped) = within(30, || {
            let held = Held::default();
            let rt = Runtime::new().with("held", held.clone());
            let mut g = Graph::new();
            let inlet = g.inlet::<Vec<u8>>();
            let q = g.queue(inlet, Queue::blocks(16));
            let a = g.add(CountVec::default());
            g.subscribe(q, a);
            let mut running = g.start(&rt).expect("valid graph");
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let mut f = Fragment::<Vec<u8>>::new();
            let c = f.add(CountVec::default());
            let entry = f.entry();
            f.connect(entry, c);
            f.place(c, "held");
            let tee = TeePolicy::Lossy {
                capacity: Hwm::Bytes(64 << 10),
            };
            let e = handle.attach(&q, f, tee).wait().unwrap();
            for _ in 0..100 {
                tx.push(vec![0u8; 16 << 10]).unwrap();
            }
            let stats = handle.edge_stats(&e.value).unwrap();
            held.release();
            tx.close().unwrap();
            drop(handle);
            running.wait().unwrap();
            (stats.delivered, stats.dropped)
        });
        assert_eq!(delivered + dropped, 100);
        assert_eq!(delivered, 4, "a 64 KiB tap holds four 16 KiB blocks");
    }

    // ------------------------------------------------------------------------------------ M5
    //
    // M5 (documentation): a byte high-water mark admits a block while fewer than `min_slots`
    // blocks are in flight, so it is a memory bound only for blocks up to `mark / min_slots`;
    // `Hwm::Bytes` and the module docs claimed "at most one block over". The docs now give the
    // real bound (the larger of the mark plus one block and `min_slots` blocks) and say how to
    // get the strict one (`Queue::slots(1, max)`): both are pinned down here.

    /// How many `block`-byte blocks a never-read queue configured by `cfg` accepts.
    fn accepted_blocks(cfg: Queue, block: usize) -> usize {
        within(20, move || {
            let mut g = Graph::new();
            let inlet = g.inlet::<Vec<u8>>();
            let q = g.queue(inlet, cfg);
            let out = g.outlet(q); // never read: the consumer is stuck
            let mut running = g.start(&Runtime::new()).expect("valid graph");
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            let mut accepted = 0usize;
            loop {
                match tx.try_push(SharedBlock::new(vec![0u8; block])) {
                    Ok(()) => accepted += 1,
                    Err(TryPushError::Full(_)) => break,
                    Err(TryPushError::Closed(c)) => panic!("{c:?}"),
                }
                assert!(accepted < 2000);
            }
            drop(rx);
            drop(tx);
            let _ = running.wait();
            accepted
        })
    }

    #[test]
    fn m5_byte_mark_bound_is_the_documented_one() {
        const MARK: usize = 1 << 20;
        const BLOCK: usize = 256 << 10;
        // The default floor: 64 blocks whatever their size (16 MiB under a 1 MiB mark).
        let held = accepted_blocks(Queue::bytes(MARK), BLOCK) * BLOCK;
        assert!(
            held <= (MARK + BLOCK).max(64 * BLOCK),
            "{} KiB held",
            held >> 10
        );
        // Small blocks: the mark plus at most one block.
        let held = accepted_blocks(Queue::bytes(MARK), 4 << 10) * (4 << 10);
        assert!(held <= MARK + (4 << 10), "{} KiB held", held >> 10);
        // No floor: the mark plus at most one block, whatever the block size.
        let held = accepted_blocks(Queue::bytes(MARK).slots(1, 1024), BLOCK) * BLOCK;
        assert!(held <= MARK + BLOCK, "{} KiB held", held >> 10);
    }

    /// A device that never refuses a submit (no window of its own) and completes nothing until
    /// released: only the framework's device stage can keep it within its window.
    struct NoWindowOfItsOwn {
        window: usize,
        pending: VecDeque<SharedBlock<u64>>,
        shared: Arc<HoldShared>,
    }
    #[derive(Default)]
    struct HoldShared {
        released: AtomicBool,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        waker: Mutex<Option<Waker>>,
    }
    impl Device for NoWindowOfItsOwn {
        type In = u64;
        type Out = u64;
        fn window(&self) -> usize {
            self.window
        }
        fn poll_ready(
            &mut self,
            _: &mut Context<'_>,
            _: &SharedBlock<u64>,
        ) -> Poll<Result<(), Reason>> {
            Poll::Ready(Ok(()))
        }
        fn submit(&mut self, input: &SharedBlock<u64>) -> Result<(), Reason> {
            self.pending.push_back(SharedBlock::new(**input));
            let now = self.shared.in_flight.fetch_add(1, SeqCst) + 1;
            self.shared.max_in_flight.fetch_max(now, SeqCst);
            Ok(())
        }
        fn poll_complete(
            &mut self,
            cx: &mut Context<'_>,
        ) -> Poll<Result<SharedBlock<u64>, Reason>> {
            if !self.shared.released.load(SeqCst) {
                *self.shared.waker.lock().unwrap() = Some(cx.waker().clone());
                if !self.shared.released.load(SeqCst) {
                    return Poll::Pending;
                }
            }
            match self.pending.pop_front() {
                Some(b) => {
                    self.shared.in_flight.fetch_sub(1, SeqCst);
                    Poll::Ready(Ok(b))
                }
                None => Poll::Pending,
            }
        }
        fn quiesce(&mut self) {
            self.pending.clear();
        }
    }

    /// FA-1 (sound): the device stage alone keeps a device that never refuses within its
    /// window, however much input waits. (The SimFpga card also enforces its own window; a
    /// mutation of `DeviceStage::room` to ignore the window was nonetheless caught by
    /// `r2_device_window_is_never_exceeded` and the demo, through the stage's own counter.)
    #[test]
    fn fa1_stage_alone_keeps_a_device_within_its_window() {
        within(30, || {
            const N: u64 = 64;
            const WINDOW: usize = 3;
            let shared = Arc::new(HoldShared::default());
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let dev = g.add_device(NoWindowOfItsOwn {
                window: WINDOW,
                pending: VecDeque::new(),
                shared: Arc::clone(&shared),
            });
            g.subscribe(q, dev);
            let back = g.queue(dev, Queue::blocks(64));
            let out = g.outlet(back);
            let mut running = g.start(&Runtime::new()).unwrap();
            let mut tx = running.inlet(inlet);
            let mut rx = running.outlet(out);
            let pushed = Arc::new(AtomicU64::new(0));
            let producer = {
                let pushed = Arc::clone(&pushed);
                thread::spawn(move || {
                    for i in 0..N {
                        tx.push(i).unwrap();
                        pushed.store(i + 1, SeqCst);
                    }
                    tx.close().unwrap();
                })
            };
            wait_until("the window is full", || {
                shared.max_in_flight.load(SeqCst) >= WINDOW
            });
            wait_until("input backs up", || {
                pushed.load(SeqCst) >= WINDOW as u64 + 8
            });
            assert_eq!(shared.max_in_flight.load(SeqCst), WINDOW);
            shared.released.store(true, SeqCst);
            if let Some(w) = shared.waker.lock().unwrap().take() {
                w.wake();
            }
            let mut got = 0;
            while let Ok(b) = rx.recv() {
                assert_eq!(*b, got);
                got += 1;
            }
            producer.join().unwrap();
            assert_eq!(got, N);
            running.wait().unwrap();
            assert_eq!(shared.max_in_flight.load(SeqCst), WINDOW);
        });
    }

    // ---------------------------------------------------------------------------------- FA-8
    //
    // FA-8: `Pipe::set_no_timeout` was crate-private, so an executor written outside the crate
    // that parks without a timeout had to use a wake batch of 1. With it public (this test
    // does not compile without it), such an executor keeps its subscription eager with a
    // larger batch.

    /// One thread per pipe, parked with no timeout; eager subscription with a wake batch of 4.
    struct NoTimeoutBatch;
    impl Executor for NoTimeoutBatch {
        fn caps(&self) -> Caps {
            Caps {
                may_block: true,
                reactor: None,
            }
        }
        fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
            pipe.set_no_timeout();
            pipe.set_wake_batch(4);
            thread::Builder::new()
                .name("test:no-timeout-batch".into())
                .spawn(move || {
                    let waker = Waker::from(Arc::new(Unpark(thread::current())));
                    let mut cx = Context::from_waker(&waker);
                    loop {
                        match pipe.poll_run(&mut cx, 64) {
                            Step::Done => return,
                            Step::Yield => {}
                            Step::Wait => thread::park(),
                        }
                    }
                })
                .map(|_| ())
                .map_err(|e| SpawnError(e.to_string()))
        }
    }

    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    /// Counts into a shared counter (so the producer can wait for its consumer).
    struct Published {
        seen: Seen,
        count: Arc<AtomicU64>,
    }
    impl Processor for Published {
        type In = u64;
        type Out = ();
        fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            self.seen.see(*input);
            self.count.store(self.seen.count, Release);
        }
    }

    #[test]
    fn fa8_external_no_timeout_executor_with_a_wake_batch_above_one() {
        within(30, || {
            const N: u64 = 2_000;
            let rt = Runtime::new().with("nt", NoTimeoutBatch);
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(64));
            let count = Arc::new(AtomicU64::new(0));
            let sink = g.add(Published {
                seen: Seen::default(),
                count: Arc::clone(&count),
            });
            g.subscribe(q, sink);
            g.place(sink, "nt");
            let mut running = g.start(&rt).unwrap();
            let mut tx = running.inlet(inlet);
            // Bursts of 1 to 7 blocks, each ended by a flush (an idle producer wakes a parked
            // subscriber whatever its batch); the subscriber parks between bursts.
            let mut pushed = 0;
            for burst in 0..N / 4 {
                for _ in 0..burst % 7 + 1 {
                    tx.push(pushed).unwrap();
                    pushed += 1;
                }
                tx.flush();
                wait_until("the consumer to catch up", || count.load(Acquire) == pushed);
            }
            tx.close().unwrap();
            let mut report = running.wait().unwrap();
            let s = report.take(sink).unwrap().seen;
            assert_eq!((s.count, s.breaks), (pushed, 0), "{s:?}");
        });
    }

    // ------------------------------------------------------------------------------------ M6
    //
    // M6: detaching a lossy tap left the tap spliced around the queue's leaf, still owning
    // its side queue: the blocks it had delivered that its reader had not read stayed out of
    // the pool until the whole graph ended. Detach now takes the tap out.

    #[test]
    fn m6_detached_lossy_tap_gives_its_blocks_back() {
        let (after_detach, after_end, capacity) = within(30, || {
            const TAP: usize = 16;
            let held = Held::default();
            let rt = Runtime::new().with("held", held.clone());
            let pool = BlockPool::new(64, 4096);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(16));
            let a = g.add(CountBuf::default());
            g.subscribe(q, a);
            let mut running = g.start(&rt).expect("valid graph");
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            // A tap whose pipe has not run yet when it is detached: what it got is unread.
            let mut f = Fragment::<Buf>::new();
            let c = f.add(CountBuf::default());
            let entry = f.entry();
            f.connect(entry, c);
            f.place(c, "held");
            let tee = TeePolicy::Lossy {
                capacity: Hwm::Blocks(TAP),
            };
            let e = handle.attach(&q, f, tee).wait().unwrap();
            for _ in 0..40 {
                let block = tx.alloc_blocking().unwrap();
                tx.push_shared(block.freeze()).unwrap();
            }
            let stats = handle.edge_stats(&e.value).unwrap();
            assert_eq!(stats.delivered, TAP as u64, "the tap holds {TAP} blocks");
            handle.detach(&e.value).wait().unwrap();
            // Keep producing: the tap is gone.
            for _ in 0..200 {
                let block = tx.alloc_blocking().unwrap();
                tx.push_shared(block.freeze()).unwrap();
            }
            tx.flush();
            // The lockstep subscriber takes its blocks by value: every credit comes home once
            // it has caught up, unless the detached tap still holds some.
            let t0 = Instant::now();
            while pool.available() < pool.capacity() && t0.elapsed() < Duration::from_secs(10) {
                thread::yield_now();
            }
            let after_detach = pool.available();
            held.release();
            tx.close().unwrap();
            running.wait().unwrap();
            drop(handle);
            (after_detach, pool.available(), pool.capacity())
        });
        assert_eq!(after_end, capacity);
        assert_eq!(
            after_detach,
            capacity,
            "{} pool blocks stay in a detached tap's side queue while the graph runs",
            capacity - after_detach
        );
    }

    // ------------------------------------------------------------------ round 2: L-2
    //
    // L-2: `Inlet::flush` parks the thread until the stash drains (since AC-8), and there was
    // no async form: a task that sent a burst and flushed deadlocked a current-thread runtime
    // whose consumer ran on the same runtime. `flush_async` awaits the stash instead.

    /// Emits each input three times.
    struct Triple;
    impl Processor for Triple {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            let v = *input;
            out.emit(v);
            out.emit(v);
            out.emit(v);
        }
    }

    #[test]
    fn l2_flush_async_in_a_task_on_a_current_thread_runtime() {
        let done = try_within(20, || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let runtime = Runtime::new().with("rt", Tokio::new(rt.handle().clone()));
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let tri = g.add(Triple);
            g.connect(inlet, tri);
            let q = g.queue(tri, Queue::blocks(2));
            let sink = g.add(CountU64::default());
            g.subscribe(q, sink);
            g.place(sink, "rt");
            let mut running = g.start(&runtime).unwrap();
            let mut tx = running.inlet(inlet);
            rt.block_on(async move {
                // Three copies: two fit, the third is stashed (the sink task has not run).
                tx.send(1).await.unwrap();
                tx.flush_async().await.unwrap();
                tx.send(2).await.unwrap();
                tx.flush_async().await.unwrap();
                tx.close_async().await.unwrap();
            });
            let mut report = rt.block_on(async move { running.await }).unwrap();
            report.take(sink).unwrap().0
        });
        assert_eq!(
            done,
            Some(6),
            "L-2: flush_async in a task on a current-thread runtime did not finish (None)"
        );
    }
}
