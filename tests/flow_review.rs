#![cfg(feature = "flow")]
//! Regression tests from the phase B1 adversarial review of `datastream_rs::flow`.
//!
//! Most of these avoid every timeout-based backstop (thread executors and inlets park with a
//! 60 s timeout, outlets are polled with a waker that parks without one, or a single thread
//! drives everything), so a lost wakeup shows up as a hang (caught by `within`) instead of as
//! a 1 ms latency blip.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use datastream_rs::flow::{
    AsyncEmitter, AsyncProcessor, Caps, Emitter, Executor, FlowError, Graph, Input, Item, Outlet,
    Pipe, Processor, Queue, Reason, Report, RunningGraph, Runtime, SharedBlock, SpawnError, Step,
    Threads, WaitStrategy,
};

// ===================================================================================== helpers

/// Counts into a shared counter. Each waker built by [`new_waker`] is distinct (`will_wake` is
/// false between them), like the new waker some executors and combinators pass on every poll.
struct NewWake(Arc<AtomicUsize>);
impl Wake for NewWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

fn new_waker(wakes: &Arc<AtomicUsize>) -> Waker {
    Waker::from(Arc::new(NewWake(Arc::clone(wakes))))
}

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK))
        .expect("did not finish in time (lost wakeup or hang)")
}

fn wait(g: RunningGraph) -> Result<Report, FlowError> {
    within(30, move || g.wait())
}

/// Parks without a timeout backstop.
/// Under Miri, idle virtual time is skipped and `within` is stretched past 60 s, so a 60 s
/// backstop would hide a lost wakeup there; park with no practical timeout instead.
const LONG: WaitStrategy = WaitStrategy::Block {
    batch: 64,
    timeout: Duration::from_secs(if cfg!(miri) { 1 << 30 } else { 60 }),
};

fn no_timeout_runtime() -> Runtime {
    Runtime::new().with(Runtime::DEFAULT, Threads::new(LONG))
}

struct Unpark(thread::Thread);
impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// `Outlet::recv` without its 10 ms re-poll: parks until woken.
fn recv_no_timeout<T: Item>(rx: &mut Outlet<T>) -> Result<SharedBlock<T>, FlowError> {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match rx.poll_recv(&mut cx) {
            Poll::Ready(r) => return r,
            Poll::Pending => thread::park(),
        }
    }
}

type Log = Arc<Mutex<Vec<String>>>;

struct Forward;
impl Processor for Forward {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.forward(input);
    }
}

struct Expand(usize);
impl Processor for Expand {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        for k in 0..self.0 as u64 {
            out.emit(*input * 10 + k);
        }
    }
}

/// Busy-waits a few microseconds that vary per block and per instance, so the slowest of
/// several subscribers keeps changing.
struct Jitter {
    salt: u64,
    seen: Vec<u64>,
}
impl Processor for Jitter {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        let spins = ((*input ^ self.salt).wrapping_mul(0x9E37_79B9) >> 7) % 3000;
        for _ in 0..spins {
            std::hint::spin_loop();
        }
        self.seen.push(*input);
    }
}

#[derive(Default)]
struct Collect {
    seen: Vec<u64>,
    log: Option<Log>,
}
impl Processor for Collect {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.seen.push(*input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, ()>) {
        if let Some(log) = &self.log {
            log.lock().unwrap().push("finish".into());
        }
    }
}

struct YieldOnce(bool);
impl Future for YieldOnce {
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

/// Holds its input across an await before forwarding it (in place when the queue has other
/// subscribers).
struct AsyncHold;
impl AsyncProcessor for AsyncHold {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        let before = *input;
        YieldOnce(false).await;
        assert_eq!(*input, before, "the held block changed under us");
        out.forward(input);
        Ok(())
    }
}

// ===================================================================================== tests

/// Bug: an async processor whose `finish` failed returned without aborting its tail, so its
/// output queues were sealed by their writers' Drop with a generic "producer dropped" abort
/// and downstream never learnt why.
#[test]
fn async_finish_error_reaches_downstream_as_the_abort_reason() {
    struct FinishFails;
    impl AsyncProcessor for FinishFails {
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
        async fn finish(&mut self, _out: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
            Err(Reason::msg("finish failed"))
        }
    }
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(16));
    let ff = g.add_async(FinishFails);
    g.name(ff, "ff");
    g.subscribe(q, ff);
    let q2 = g.queue(ff, Queue::blocks(64));
    let out = g.outlet(q2);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    tx.push_batch(0..10).unwrap();
    tx.close().unwrap();
    let end = within(20, move || loop {
        match recv_no_timeout(&mut rx) {
            Ok(_) => {}
            Err(e) => return e,
        }
    });
    match end {
        FlowError::Aborted(r) => assert!(r.to_string().contains("finish failed"), "{r}"),
        other => panic!("{other:?}"),
    }
    match wait(running) {
        Err(FlowError::Processor { node, error }) => {
            assert_eq!(node, "ff");
            assert_eq!(error.to_string(), "finish failed");
        }
        other => panic!("{other:?}"),
    }
}

/// Bug: dropping an inlet while its thread panicked *closed* the stream: downstream ran
/// `finish` and the graph reported success on truncated data, and the close waited for the
/// stash to drain, which hung the unwind when the same thread held an undrained outlet.
#[test]
fn inlet_dropped_while_its_thread_panics_aborts_instead_of_closing() {
    let log: Log = Arc::default();
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(2));
    let sink = g.add(Collect {
        log: Some(Arc::clone(&log)),
        ..Collect::default()
    });
    g.subscribe(q, sink);
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let rx = running.outlet(out);
    let tx = running.inlet(inlet);
    let panicked = within(10, move || {
        thread::spawn(move || {
            let _rx = rx; // dropped after `tx`, never read
            let mut tx = tx;
            for i in 0..3 {
                tx.push(i).unwrap(); // the third block is stashed: the outlet does not read
            }
            panic!("producer failed");
        })
        .join()
        .is_err()
    });
    assert!(panicked);
    match wait(running) {
        Err(FlowError::Aborted(r)) => assert!(r.to_string().contains("panicked"), "{r}"),
        other => panic!("{other:?}"),
    }
    assert!(
        log.lock().unwrap().is_empty(),
        "finish ran on an aborted stream"
    );
}

/// Bug: `Sink::poll_flush` returned Ready without waking consumers parked on a partial wake
/// batch, so `SinkExt::send` left the block unseen until the consumer's park timeout (60 s
/// here; forever on an executor without one).
#[cfg(feature = "futures")]
#[test]
fn sink_flush_wakes_a_consumer_parked_on_a_partial_batch() {
    use futures::SinkExt;
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(64).wake_batch(64));
    let fwd = g.add(Forward);
    g.subscribe(q, fwd);
    let q2 = g.queue(fwd, Queue::blocks(64));
    let out = g.outlet(q2);
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    within(20, move || {
        futures::executor::block_on(async move {
            // Let the pipe thread go through its spins and park.
            thread::sleep(Duration::from_millis(50));
            for i in 0..5u64 {
                // `SinkExt::send` (poll_ready + start_send + poll_flush), not the inherent
                // `Inlet::send`, which publishes but does not flush.
                SinkExt::send(&mut tx, i).await.unwrap();
                assert_eq!(*rx.next().await.unwrap().unwrap(), i);
            }
            SinkExt::close(&mut tx).await.unwrap();
            assert!(rx.next().await.is_none());
        })
    });
    wait(running).unwrap();
}

/// The same request/response pattern through the blocking API, with `Inlet::flush`.
#[test]
fn inlet_flush_wakes_a_consumer_parked_on_a_partial_batch() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(64).wake_batch(64));
    let fwd = g.add(Forward);
    g.subscribe(q, fwd);
    let q2 = g.queue(fwd, Queue::blocks(64));
    let out = g.outlet(q2);
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.set_wait(LONG);
    let mut rx = running.outlet(out);
    within(20, move || {
        thread::sleep(Duration::from_millis(50));
        for i in 0..5u64 {
            tx.push(i).unwrap();
            tx.flush();
            assert_eq!(*recv_no_timeout(&mut rx).unwrap(), i);
        }
        tx.close().unwrap();
        assert!(matches!(recv_no_timeout(&mut rx), Err(FlowError::Closed)));
    });
    wait(running).unwrap();
}

/// Several subscribers that keep overtaking each other, a tiny queue and a producer that
/// waits for room, with no timeout anywhere: the producer's blocker hand-off must never lose
/// the wakeup (the loom model `producer_wait_blocker_changes_between_scans` checks the exact
/// interleaving; this checks the whole stack under real scheduling).
#[test]
fn overtaking_subscribers_wake_a_waiting_producer_without_timeouts() {
    // Miri: pushes and jitter spins are ~10^4x slower; 500 blocks still make the producer
    // wait on changing blockers.
    const N: u64 = if cfg!(miri) { 500 } else { 20_000 };
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4).wake_batch(2).low_water(0.75));
    let subs: Vec<_> = (0..3u64)
        .map(|salt| {
            let s = g.add(Jitter {
                salt,
                seen: Vec::new(),
            });
            g.subscribe(q, s);
            s
        })
        .collect();
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.set_wait(LONG);
    within(60, move || {
        for i in 0..N {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    for s in subs {
        assert_eq!(report.take(s).unwrap().seen, (0..N).collect::<Vec<_>>());
    }
}

/// A single thread drives everything (inlet, close, sync and async pipes) and only runs a pipe
/// after its waker fired. Any `Step::Wait` without a registered waker, or a wake that never
/// comes, leaves nothing runnable while work remains: a deterministic lost-wakeup detector.
#[test]
fn single_threaded_executor_runs_only_woken_pipes() {
    #[derive(Clone, Default)]
    struct Collector(Arc<Mutex<Vec<Pipe>>>);
    impl Executor for Collector {
        fn caps(&self) -> Caps {
            Caps::default()
        }
        fn spawn(&self, pipe: Pipe) -> Result<(), SpawnError> {
            self.0.lock().unwrap().push(pipe);
            Ok(())
        }
    }
    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Relaxed);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Relaxed);
        }
    }
    struct AsyncDouble(u64);
    impl AsyncProcessor for AsyncDouble {
        type In = u64;
        type Out = u64;
        async fn process(
            &mut self,
            input: Input<'_, u64>,
            out: &mut AsyncEmitter<u64>,
        ) -> Result<(), Reason> {
            self.0 += 1;
            if self.0.is_multiple_of(3) {
                YieldOnce(false).await;
            }
            if self.0.is_multiple_of(5) {
                out.send(SharedBlock::new(*input * 2))
                    .await
                    .map_err(|e| e.into_reason())?;
            } else {
                out.emit(*input * 2);
            }
            Ok(())
        }
    }

    for budget in [1, 3, 64] {
        let manual = Collector::default();
        let runtime = Runtime::new().with(Runtime::DEFAULT, manual.clone());
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let expand = g.add(Expand(3));
        g.connect(inlet, expand);
        let q = g.queue(expand, Queue::blocks(2));
        let double = g.add_async(AsyncDouble(0));
        g.subscribe(q, double);
        let side = g.add(Collect::default());
        g.subscribe(q, side);
        let q2 = g.queue(double, Queue::blocks(2));
        let fwd = g.add(Forward);
        g.subscribe(q2, fwd);
        let q3 = g.queue(fwd, Queue::blocks(3).wake_batch(2));
        let sink = g.add(Collect::default());
        g.subscribe(q3, sink);
        let mut running = g.start(&runtime).unwrap();
        let mut tx = Some(running.inlet(inlet));
        let mut pipes: Vec<(Option<Pipe>, Arc<Flag>)> =
            std::mem::take(&mut *manual.0.lock().unwrap())
                .into_iter()
                .map(|p| (Some(p), Arc::new(Flag(AtomicBool::new(true)))))
                .collect();
        assert_eq!(pipes.len(), 4);
        let inlet_flag = Arc::new(Flag(AtomicBool::new(true)));
        let inlet_waker = Waker::from(Arc::clone(&inlet_flag));
        const N: u64 = 300;
        let mut sent = 0;
        let mut closing = None;
        let mut closed = false;
        let mut rounds = 0u64;
        loop {
            rounds += 1;
            assert!(rounds < 1_000_000, "no progress");
            let mut ran = false;
            if !closed && inlet_flag.0.swap(false, Relaxed) {
                ran = true;
                let mut cx = Context::from_waker(&inlet_waker);
                while sent < N {
                    let tx = tx.as_mut().unwrap();
                    match tx.poll_ready(&mut cx) {
                        Poll::Ready(Ok(())) => {
                            tx.try_push(SharedBlock::new(sent)).unwrap();
                            sent += 1;
                        }
                        Poll::Ready(Err(e)) => panic!("{e}"),
                        Poll::Pending => break,
                    }
                }
                if sent == N {
                    let fut =
                        closing.get_or_insert_with(|| Box::pin(tx.take().unwrap().close_async()));
                    if let Poll::Ready(r) = fut.as_mut().poll(&mut cx) {
                        r.unwrap();
                        closed = true;
                    }
                }
            }
            for (pipe, flag) in pipes.iter_mut() {
                let Some(p) = pipe.as_mut() else { continue };
                if !flag.0.swap(false, Relaxed) {
                    continue;
                }
                ran = true;
                let waker = Waker::from(Arc::clone(flag));
                let mut cx = Context::from_waker(&waker);
                match p.poll_run(&mut cx, budget) {
                    Step::Done => *pipe = None,
                    Step::Yield => flag.0.store(true, Relaxed),
                    Step::Wait => {}
                }
            }
            if pipes.iter().all(|(p, _)| p.is_none()) && closed {
                break;
            }
            assert!(
                ran,
                "lost wakeup: nothing runnable with budget {budget}, sent {sent}, closed {closed}, \
                 pipes left {}",
                pipes.iter().filter(|(p, _)| p.is_some()).count()
            );
        }
        let mut report = wait(running).unwrap();
        let want: Vec<u64> = (0..N)
            .flat_map(|i| (0..3).map(move |k| i * 10 + k))
            .collect();
        assert_eq!(report.take(side).unwrap().seen, want);
        assert_eq!(
            report.take(sink).unwrap().seen,
            want.iter().map(|x| x * 2).collect::<Vec<_>>()
        );
    }
}

/// Everything on one Tokio worker thread: pipes must never block the thread they are polled
/// on, and yields must let the other tasks (producer, consumer) run.
#[cfg(feature = "tokio")]
#[test]
fn tokio_current_thread_runtime_runs_the_whole_graph() {
    use datastream_rs::flow::Tokio;
    within(30, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let runtime =
            Runtime::new().with(Runtime::DEFAULT, Tokio::new(rt.handle().clone()).budget(4));
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let e = g.add(Expand(2));
        g.connect(inlet, e);
        let q = g.queue(e, Queue::blocks(2));
        let hold = g.add_async(AsyncHold);
        g.subscribe(q, hold);
        let side = g.add(Collect::default());
        g.subscribe(q, side);
        let q2 = g.queue(hold, Queue::blocks(2));
        let fwd = g.add(Forward);
        g.subscribe(q2, fwd);
        let q3 = g.queue(fwd, Queue::blocks(2));
        let out = g.outlet(q3);
        let mut running = g.start(&runtime).unwrap();
        let mut tx = running.inlet(inlet);
        let mut rx = running.outlet(out);
        let got = rt.block_on(async move {
            let producer = tokio::spawn(async move {
                for i in 0..500 {
                    tx.send(i).await.unwrap();
                }
                tx.close_async().await.unwrap();
            });
            let mut got = Vec::new();
            while let Some(b) = rx.next().await {
                got.push(*b.unwrap());
            }
            producer.await.unwrap();
            got
        });
        let want: Vec<u64> = (0..500).flat_map(|i| [i * 10, i * 10 + 1]).collect();
        assert_eq!(got, want);
        let mut report = rt.block_on(async move { running.await }).unwrap();
        assert_eq!(report.take(side).unwrap().seen, want);
    });
}

/// A fused fan-in node that writes a queue: control operations (publish, flush, drain) reach
/// its queue leaf through exactly one of its parents' links, so pushes become visible at once.
#[test]
fn fan_in_node_publishes_its_queue_after_every_push() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(Forward);
    let b = g.add(Forward);
    let j = g.add(Forward);
    g.connect(inlet, a);
    g.connect(inlet, b);
    g.connect(a, j);
    g.connect(b, j);
    let q = g.queue(j, Queue::blocks(8));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    within(10, move || {
        for i in 0..20 {
            tx.push(i).unwrap();
            assert_eq!(*recv_no_timeout(&mut rx).unwrap(), i);
            assert_eq!(*recv_no_timeout(&mut rx).unwrap(), i);
        }
        tx.close().unwrap();
        assert!(matches!(recv_no_timeout(&mut rx), Err(FlowError::Closed)));
    });
    wait(running).unwrap();
}

/// Owned delivery switches on when the other subscriber leaves mid-stream; the remaining
/// one (an async head holding blocks across awaits) still sees every block intact, in order.
#[test]
fn owned_delivery_switches_on_mid_stream_without_losing_blocks() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8).wake_batch(1));
    let hold = g.add_async(AsyncHold);
    g.subscribe(q, hold);
    let sink = g.add(Collect::default());
    g.connect(hold, sink);
    let quitter = g.outlet(q);
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.set_wait(LONG);
    let mut rx = running.outlet(quitter);
    let reader = thread::spawn(move || {
        for i in 0..100 {
            assert_eq!(*recv_no_timeout(&mut rx).unwrap(), i);
        }
        rx.cancel(Reason::msg("seen enough"));
    });
    within(30, move || {
        for i in 0..5_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    reader.join().unwrap();
    let mut report = wait(running).unwrap();
    assert_eq!(
        report.take(sink).unwrap().seen,
        (0..5_000).collect::<Vec<_>>()
    );
}

/// A panic in `finish` (the close path of a pipe) is reported, not hung, and downstream is
/// aborted with it.
#[test]
fn panic_in_finish_of_a_pipe_is_reported() {
    struct PanicOnFinish;
    impl Processor for PanicOnFinish {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            out.forward(input);
        }
        fn finish(&mut self, _: &mut Emitter<'_, u64>) {
            panic!("finish exploded");
        }
    }
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let bad = g.add(PanicOnFinish);
    g.name(bad, "bad");
    g.subscribe(q, bad);
    let q2 = g.queue(bad, Queue::blocks(64));
    let out = g.outlet(q2);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    tx.push_batch(0..5).unwrap();
    tx.close().unwrap();
    let end = within(10, move || loop {
        if let Err(e) = recv_no_timeout(&mut rx) {
            return e;
        }
    });
    assert!(
        matches!(end, FlowError::Aborted(ref r) if r.to_string().contains("finish exploded")),
        "{end:?}"
    );
    match wait(running) {
        Err(FlowError::Panicked { node, message }) => {
            assert_eq!(node, "bad");
            assert!(message.contains("finish exploded"));
        }
        other => panic!("{other:?}"),
    }
}

/// A block far larger than a byte mark still passes through an empty queue, one at a time.
#[test]
fn oversized_blocks_pass_a_byte_mark_one_at_a_time() {
    struct Len(usize, usize);
    impl Processor for Len {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, input: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
            self.1 += input.len();
        }
    }
    let mut g = Graph::new();
    let inlet = g.inlet::<Vec<u8>>();
    let q = g.queue(inlet, Queue::bytes(1000).slots(1, 8).wake_batch(1));
    let sink = g.add(Len(0, 0));
    g.subscribe(q, sink);
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.set_wait(LONG);
    within(20, move || {
        for _ in 0..200 {
            tx.push(vec![0u8; 5000]).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    let stats = report.queue(q).unwrap();
    let Len(n, bytes) = report.take(sink).unwrap();
    assert_eq!((n, bytes), (200, 200 * 5000));
    assert_eq!(stats.peak_blocks, 1, "{stats:?}");
}

/// Counts live blocks, to check how much a graph holds at once.
struct Counted(Arc<AtomicUsize>);
impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}
impl datastream_rs::flow::ByteLen for Counted {
    fn byte_len(&self) -> usize {
        8
    }
}

/// An async head that emits one block per input never holds more than the queue's mark plus
/// one input's outputs plus the blocks it buffers before running them through its tail.
#[test]
fn async_head_output_is_bounded_with_a_slow_consumer() {
    const HWM: usize = 4;
    struct Emit(Arc<AtomicUsize>);
    impl AsyncProcessor for Emit {
        type In = u64;
        type Out = Counted;
        async fn process(
            &mut self,
            _input: Input<'_, u64>,
            out: &mut AsyncEmitter<Counted>,
        ) -> Result<(), Reason> {
            self.0.fetch_add(1, Relaxed);
            out.emit(Counted(Arc::clone(&self.0)));
            Ok(())
        }
    }
    struct Slow;
    impl Processor for Slow {
        type In = Counted;
        type Out = ();
        fn process(&mut self, _: Input<'_, Counted>, _: &mut Emitter<'_, ()>) {
            thread::sleep(Duration::from_micros(100));
        }
    }
    let live = Arc::new(AtomicUsize::new(0));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(1024));
    let emit = g.add_async(Emit(Arc::clone(&live)));
    g.subscribe(q, emit);
    let q2 = g.queue(emit, Queue::blocks(HWM).wake_batch(1));
    let slow = g.add(Slow);
    g.subscribe(q2, slow);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let live2 = Arc::clone(&live);
    let max_live = within(30, move || {
        tx.push_batch(0..1000).unwrap();
        let mut max_live = 0;
        for _ in 0..2000 {
            max_live = max_live.max(live2.load(Relaxed));
            thread::sleep(Duration::from_micros(50));
        }
        tx.close().unwrap();
        max_live
    });
    wait(running).unwrap();
    assert_eq!(live.load(Relaxed), 0);
    // The emitter buffers up to 64 blocks before it runs them through its tail (and checks
    // for a stash only between inputs), so that buffer is the overshoot.
    assert!(max_live <= HWM + 64 + 1, "max live {max_live}");
}

/// Bug: draining a stash made `Inlet::poll_ready` (and `AsyncEmitter::ready`) report Ready
/// even when the drain left the queue full, so the push that followed went straight back into
/// the stash (`try_push` after a Ready `poll_ready` failed with `Full`).
#[test]
fn poll_ready_after_a_stash_drains_still_requires_room() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let e = g.add(Expand(3));
    g.connect(inlet, e);
    let q = g.queue(e, Queue::blocks(2));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    tx.push(0).unwrap(); // two blocks in the queue, one stashed
    assert_eq!(*rx.try_recv().unwrap().unwrap(), 0);
    let mut cx = Context::from_waker(Waker::noop());
    // The stashed block takes the freed slot: the queue is full again.
    assert!(tx.poll_ready(&mut cx).is_pending());
    assert!(tx.desired_size() <= 0);
    assert!(matches!(
        tx.try_push(SharedBlock::new(1)),
        Err(datastream_rs::flow::TryPushError::Full(_))
    ));
    assert_eq!(*rx.try_recv().unwrap().unwrap(), 1);
    assert!(tx.poll_ready(&mut cx).is_ready());
    tx.try_push(SharedBlock::new(1)).unwrap();
    drop(rx);
    drop(tx);
    let _ = wait(running);
}

/// Bug: when an executor refused a pipe, `start` dropped the half-started graph, and dropping
/// its inlets *closed* them: inline processors ran `finish`, and the pipes already spawned
/// drained and finished normally, on a graph that never started. Now they are aborted.
#[test]
fn a_refused_spawn_aborts_what_already_started() {
    #[derive(Clone)]
    struct AcceptOnce {
        left: Arc<AtomicUsize>,
        done: mpsc::Sender<()>,
    }
    impl Executor for AcceptOnce {
        fn caps(&self) -> Caps {
            Caps::default()
        }
        fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
            if self.left.fetch_sub(1, Relaxed) == 0 {
                return Err(SpawnError("full".into()));
            }
            let done = self.done.clone();
            thread::spawn(move || {
                pipe.run_blocking(LONG, 64);
                let _ = done.send(());
            });
            Ok(())
        }
    }
    let log: Log = Arc::default();
    let logged = || Collect {
        log: Some(Arc::clone(&log)),
        ..Collect::default()
    };
    let (done_tx, done_rx) = mpsc::channel();
    let exec = AcceptOnce {
        left: Arc::new(AtomicUsize::new(1)),
        done: done_tx,
    };
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let inline = g.add(logged());
    g.connect(inlet, inline);
    let q = g.queue(inlet, Queue::blocks(4));
    let a = g.add(logged());
    g.subscribe(q, a);
    let b = g.add(logged());
    g.subscribe(q, b);
    match g.start(&Runtime::new().with(Runtime::DEFAULT, exec)) {
        Err(datastream_rs::flow::BuildError::Spawn(e)) => assert!(e.to_string().contains("full")),
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("started although a spawn failed"),
    }
    // The accepted pipe ends (aborted, not closed).
    done_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the spawned pipe did not end");
    assert!(
        log.lock().unwrap().is_empty(),
        "finish ran on a graph that failed to start: {:?}",
        log.lock().unwrap()
    );
}

/// A leaf sealed by `finish` is skipped by readiness checks: probing its sealed writer for
/// room reported Closed, marked the leaf dead, and turned a clean close into a cancellation.
#[cfg(feature = "futures")]
#[test]
fn readiness_checks_after_finish_do_not_cancel_a_clean_close() {
    use futures::Sink;
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let e = g.add(Expand(3));
    g.connect(inlet, e);
    let q = g.queue(e, Queue::blocks(2));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    tx.push(0).unwrap(); // two queued, one stashed
    let mut cx = Context::from_waker(Waker::noop());
    // `finish` runs; the queue leaf has a stash, so it seals once that drains.
    assert!(std::pin::Pin::new(&mut tx).poll_close(&mut cx).is_pending());
    assert_eq!(*rx.try_recv().unwrap().unwrap(), 0);
    // This drains the stash (sealing the queue) and must not then probe the sealed writer.
    let _ = tx.poll_ready(&mut cx);
    assert!(matches!(
        std::pin::Pin::new(&mut tx).poll_close(&mut cx),
        Poll::Ready(Ok(()))
    ));
    let rest: Vec<u64> = std::iter::from_fn(|| rx.try_recv().ok().flatten().map(|b| *b)).collect();
    assert_eq!(rest, vec![1, 2]);
    assert!(matches!(rx.try_recv(), Err(FlowError::Closed)));
    drop(tx);
    wait(running).unwrap();
}

/// Awaiting a running graph (`WaitGraph`) with a new waker on each poll keeps one entry among
/// the graph's waiters, so the end wakes only the last waker. Before, each poll added an entry
/// (they failed `will_wake` against each other), and the end woke all 20.
#[test]
fn awaiting_a_graph_with_new_wakers_keeps_one_waiter() {
    use std::future::IntoFuture;
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g.start(&no_timeout_runtime()).unwrap();
    let tx = running.inlet(inlet);
    let rx = running.outlet(out);
    let mut end = std::pin::pin!(running.into_future());
    let wakes: Vec<_> = (0..20).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    for c in &wakes {
        let w = new_waker(c);
        assert!(end.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    }
    // The inlet is the graph's one part: dropping it ends the graph on this thread.
    drop((tx, rx));
    let after = Arc::new(AtomicUsize::new(0));
    let w = new_waker(&after);
    let deadline = std::time::Instant::now() + Duration::from_secs(10 * MIRI_SLACK);
    while end.as_mut().poll(&mut Context::from_waker(&w)).is_pending() {
        assert!(
            std::time::Instant::now() < deadline,
            "the graph did not end"
        );
        thread::sleep(Duration::from_millis(1));
    }
    let woken: Vec<usize> = wakes.iter().map(|c| c.load(Relaxed)).collect();
    let mut last_once = vec![0; 20];
    last_once[19] = 1;
    assert_eq!(woken, last_once, "the end wakes only the last waker, once");
    assert_eq!(after.load(Relaxed), 0);
}
