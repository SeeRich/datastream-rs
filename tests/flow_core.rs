#![cfg(feature = "flow")]
//! Phase B1 behaviour of `datastream_rs::flow`: ordering, fan-out, backpressure, sync/async
//! mixes, executors, end propagation, cancellation, panics, byte marks and owned delivery.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use datastream_rs::flow::{
    AsyncEmitter, AsyncProcessor, BuildError, ByteLen, Emitter, End, FlowError, Graph, Input,
    Processor, Queue, Reason, Report, RunningGraph, Runtime, SharedBlock,
};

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

fn wait(g: RunningGraph) -> Result<Report, FlowError> {
    within(20, move || g.wait())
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

struct AddOne;
impl Processor for AddOne {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        let mut b = input.into_writable();
        *b += 1;
        out.emit_writable(b);
    }
}

/// Emits `n` copies of every input (for stash bounds).
struct Expand(usize);
impl Processor for Expand {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        for _ in 0..self.0 {
            out.emit(*input);
        }
    }
}

#[derive(Default)]
struct Collect {
    seen: Vec<u64>,
    finishes: usize,
    delay: Option<Duration>,
    log: Option<(Log, &'static str)>,
}

impl Collect {
    fn slow(d: Duration) -> Self {
        Self {
            delay: Some(d),
            ..Self::default()
        }
    }
    fn logged(log: &Log, name: &'static str) -> Self {
        Self {
            log: Some((Arc::clone(log), name)),
            ..Self::default()
        }
    }
}

impl Processor for Collect {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        if let Some(d) = self.delay {
            thread::sleep(d);
        }
        self.seen.push(*input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, ()>) {
        self.finishes += 1;
        if let Some((log, name)) = &self.log {
            log.lock()
                .unwrap()
                .push(format!("finish {name} after {}", self.seen.len()));
        }
    }
}

/// Forwards and logs its finish.
struct LoggedForward(Log, &'static str);
impl Processor for LoggedForward {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.forward(input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, u64>) {
        self.0.lock().unwrap().push(format!("finish {}", self.1));
    }
}

struct PanicAt(u64);
impl Processor for PanicAt {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        if *input == self.0 {
            panic!("boom at {}", self.0);
        }
        out.forward(input);
    }
}

/// An async stage that yields to the executor before forwarding (a stand-in for I/O).
struct AsyncDouble {
    calls: u64,
}
impl AsyncProcessor for AsyncDouble {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        self.calls += 1;
        if self.calls.is_multiple_of(7) {
            YieldOnce(false).await;
        }
        out.emit(*input * 2);
        Ok(())
    }
}

/// Uses Tokio's timer, so it must run on the Tokio executor.
struct TokioSleep;
impl AsyncProcessor for TokioSleep {
    type In = u64;
    type Out = u64;
    const REACTOR: Option<&'static str> = Some("tokio");
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        if input.is_multiple_of(50) {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        out.forward(input);
        Ok(())
    }
}

struct FailAt(u64);
impl AsyncProcessor for FailAt {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        if *input == self.0 {
            return Err(Reason::msg("bad block"));
        }
        out.forward(input);
        Ok(())
    }
}

struct YieldOnce(bool);
impl std::future::Future for YieldOnce {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            std::task::Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
}

fn tokio_rt(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

// ===================================================================================== tests

#[test]
fn queue_subscriber_sees_every_block_in_order() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(16));
    let sink = g.add(Collect::default());
    g.subscribe(q, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    within(20, move || {
        for i in 0..20_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    let sink = report.take(sink).unwrap();
    assert_eq!(sink.seen, (0..20_000).collect::<Vec<_>>());
    assert_eq!(sink.finishes, 1);
}

#[test]
fn fused_chain_after_inlet_runs_inline_and_finishes_in_order() {
    let log: Log = Arc::default();
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(AddOne);
    let b = g.add(LoggedForward(Arc::clone(&log), "b"));
    let sink = g.add(Collect::logged(&log, "sink"));
    g.connect(inlet, a);
    g.connect(a, b);
    g.connect(b, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.push_batch(0..100).unwrap();
    tx.close().unwrap();
    let mut report = wait(running).unwrap();
    assert_eq!(
        report.take(sink).unwrap().seen,
        (1..101).collect::<Vec<_>>()
    );
    assert_eq!(
        *log.lock().unwrap(),
        vec!["finish b", "finish sink after 100"]
    );
}

#[test]
fn fan_out_every_subscriber_sees_everything() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let sinks: Vec<_> = (0..3)
        .map(|_| {
            let s = g.add(Collect::default());
            g.subscribe(q, s);
            s
        })
        .collect();
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut rx = running.outlet(out);
    let reader = thread::spawn(move || {
        let mut got = Vec::new();
        loop {
            match rx.recv() {
                Ok(b) => got.push(*b),
                Err(FlowError::Closed) => return got,
                Err(e) => panic!("{e}"),
            }
        }
    });
    let mut tx = running.inlet(inlet);
    within(20, move || {
        for i in 0..5_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    for s in sinks {
        assert_eq!(report.take(s).unwrap().seen, (0..5_000).collect::<Vec<_>>());
    }
    assert_eq!(reader.join().unwrap(), (0..5_000).collect::<Vec<_>>());
}

/// Counts live blocks, to check how much the graph holds at once.
struct Counted(u64, Arc<AtomicUsize>);
impl Counted {
    fn new(v: u64, live: &Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Relaxed);
        Self(v, Arc::clone(live))
    }
}
impl Drop for Counted {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Relaxed);
    }
}
impl ByteLen for Counted {
    fn byte_len(&self) -> usize {
        8
    }
}

struct ExpandCounted(usize, Arc<AtomicUsize>);
impl Processor for ExpandCounted {
    type In = u64;
    type Out = Counted;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, Counted>) {
        for _ in 0..self.0 {
            out.emit(Counted::new(*input, &self.1));
        }
    }
}

struct SlowCounted(Duration, u64);
impl Processor for SlowCounted {
    type In = Counted;
    type Out = ();
    fn process(&mut self, input: Input<'_, Counted>, _: &mut Emitter<'_, ()>) {
        thread::sleep(self.0);
        self.1 += input.0;
    }
}

#[test]
fn backpressure_bounds_memory_with_a_slow_consumer() {
    const HWM: usize = 8;
    const FAN: usize = 4;
    let live = Arc::new(AtomicUsize::new(0));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let expand = g.add(ExpandCounted(FAN, Arc::clone(&live)));
    g.connect(inlet, expand);
    let q = g.queue(expand, Queue::blocks(HWM).wake_batch(1));
    // Miri: interpreted pushes are slow; 200 us is shorter than the producer's spin/yield
    // backoff there, so it never parks. 100 ms is not, and 50 inputs keep the run short.
    let (delay, inputs) = if cfg!(miri) {
        (100_000, 50)
    } else {
        (200, 200)
    };
    let slow = g.add(SlowCounted(Duration::from_micros(delay), 0));
    g.subscribe(q, slow);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let live2 = Arc::clone(&live);
    let max_live = within(30, move || {
        let mut max_live = 0;
        for i in 0..inputs {
            tx.push(i).unwrap();
            max_live = max_live.max(live2.load(Relaxed));
        }
        tx.close().unwrap();
        max_live
    });
    let report = wait(running).unwrap();
    let stats = report.queue(q).unwrap();
    // In flight per the queue never exceeds its mark; beyond it, at most one input's outputs
    // wait in the stash.
    assert!(stats.peak_blocks <= HWM, "{stats:?}");
    assert!(max_live <= HWM + FAN, "max live {max_live}");
    assert!(stats.producer_waits > 0, "{stats:?}");
    assert_eq!(live.load(Relaxed), 0);
}

#[test]
fn byte_mark_with_mixed_block_sizes() {
    const MARK: usize = 64 << 10;
    struct Slow(usize);
    impl Processor for Slow {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, input: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            thread::sleep(Duration::from_micros(50));
            self.0 += input.len();
        }
    }
    let mut g = Graph::new();
    let inlet = g.inlet::<Vec<u8>>();
    let q = g.queue(inlet, Queue::bytes(MARK).slots(2, 256).wake_batch(1));
    let sink = g.add(Slow(0));
    g.subscribe(q, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let sizes = [4 << 10, 8 << 10, 16 << 10, 64 << 10, 4 << 10, 4 << 10];
    let total: usize = within(30, move || {
        let mut total = 0;
        for i in 0..300 {
            let n = sizes[i % sizes.len()];
            total += n;
            tx.push(vec![0u8; n]).unwrap();
        }
        tx.close().unwrap();
        total
    });
    let mut report = wait(running).unwrap();
    let stats = report.queue(q).unwrap();
    assert_eq!(report.take(sink).unwrap().0, total);
    // Admitted while under the mark, so at most one (largest) block over it.
    assert!(stats.peak_bytes <= MARK + (64 << 10), "{stats:?}");
    assert!(stats.peak_bytes >= MARK / 2, "{stats:?}");
}

#[test]
fn single_subscriber_takes_blocks_by_value_without_copying() {
    struct CheckPtr(Arc<Mutex<Vec<usize>>>);
    impl Processor for CheckPtr {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, input: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            let mut b = input.into_writable(); // copies unless this is the only holder
            b[0] = 1;
            self.0.lock().unwrap().push(b.as_ptr() as usize);
        }
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut g = Graph::new();
    let inlet = g.inlet::<Vec<u8>>();
    let q = g.queue(inlet, Queue::blocks(4));
    let sink = g.add(CheckPtr(Arc::clone(&seen)));
    g.subscribe(q, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut sent = Vec::new();
    for _ in 0..50 {
        let v = vec![0u8; 4096];
        sent.push(v.as_ptr() as usize);
        tx.push(v).unwrap();
    }
    tx.close().unwrap();
    wait(running).unwrap();
    assert_eq!(*seen.lock().unwrap(), sent);
}

#[test]
fn sync_producer_async_consumer_with_a_sync_tail() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(32));
    let double = g.add_async(AsyncDouble { calls: 0 });
    g.subscribe(q, double);
    let add = g.add(AddOne);
    let sink = g.add(Collect::default());
    g.connect(double, add);
    g.connect(add, sink);
    // The default (thread) executor drives the async head too.
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    within(20, move || {
        for i in 0..3_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    let seen = report.take(sink).unwrap().seen;
    assert_eq!(seen, (0..3_000).map(|i| i * 2 + 1).collect::<Vec<_>>());
    assert_eq!(report.take_async(double).unwrap().calls, 3_000);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_executor_runs_sync_and_async_pipes() {
    use datastream_rs::flow::Tokio;
    let rt = tokio_rt(2);
    let runtime = Runtime::new().with("tokio", Tokio::new(rt.handle().clone()));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(16));
    let sleepy = g.add_async(TokioSleep);
    g.subscribe(q, sleepy);
    g.place(sleepy, "tokio");
    let q2 = g.queue(sleepy, Queue::blocks(16));
    let sink = g.add(Collect::default());
    g.subscribe(q2, sink);
    g.place(sink, "tokio");
    let mut running = g.start(&runtime).unwrap();
    let mut tx = running.inlet(inlet);
    within(20, move || {
        for i in 0..2_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    assert_eq!(
        report.take(sink).unwrap().seen,
        (0..2_000).collect::<Vec<_>>()
    );
}

#[cfg(feature = "tokio")]
#[test]
fn async_producer_and_async_outlet_with_sync_middle() {
    use datastream_rs::flow::Tokio;
    let rt = tokio_rt(2);
    let runtime = Runtime::new().with(Runtime::DEFAULT, Tokio::new(rt.handle().clone()));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let fwd = g.add(Forward);
    g.subscribe(q, fwd);
    let q2 = g.queue(fwd, Queue::blocks(4));
    let out = g.outlet(q2);
    let mut running = g.start(&runtime).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    let got = rt.block_on(async move {
        let producer = tokio::spawn(async move {
            for i in 0..2_000 {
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
    assert_eq!(got, (0..2_000).collect::<Vec<_>>());
    rt.block_on(async move { running.await }).unwrap();
}

#[cfg(feature = "tokio")]
#[test]
fn reactor_requirement_is_checked_at_start() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let sleepy = g.add_async(TokioSleep);
    g.subscribe(q, sleepy);
    let sink = g.add(Collect::default());
    g.connect(sleepy, sink);
    match g.start(&Runtime::new()) {
        Err(BuildError::Placement(msg)) => assert!(msg.contains("tokio"), "{msg}"),
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("started without a tokio executor"),
    }
}

#[test]
fn close_drains_queued_blocks_then_finishes_in_topological_order() {
    let log: Log = Arc::default();
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(64));
    let mid = g.add(LoggedForward(Arc::clone(&log), "mid"));
    g.subscribe(q, mid);
    let q2 = g.queue(mid, Queue::blocks(64));
    let sink = g.add(Collect {
        delay: Some(Duration::from_micros(100)),
        ..Collect::logged(&log, "sink")
    });
    g.subscribe(q2, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.push_batch(0..500).unwrap();
    tx.close().unwrap();
    let mut report = wait(running).unwrap();
    assert_eq!(report.take(sink).unwrap().seen.len(), 500);
    assert_eq!(
        *log.lock().unwrap(),
        vec!["finish mid", "finish sink after 500"]
    );
}

#[test]
fn abort_drops_queued_blocks_and_skips_finish() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(64));
    let sink = g.add(Collect::slow(Duration::from_millis(2)));
    g.subscribe(q, sink);
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut rx = running.outlet(out);
    let mut tx = running.inlet(inlet);
    tx.push_batch(0..60).unwrap();
    tx.abort(Reason::msg("operator stop"));
    match wait(running) {
        Err(FlowError::Aborted(r)) => assert_eq!(r.to_string(), "operator stop"),
        other => panic!("{other:?}"),
    }
    // The outlet ends with the abort, without necessarily seeing every block.
    loop {
        match rx.try_recv() {
            Ok(Some(_)) => {}
            Ok(None) => thread::sleep(Duration::from_millis(1)),
            Err(FlowError::Aborted(r)) => {
                assert_eq!(r.to_string(), "operator stop");
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

#[test]
fn abort_reaches_pipes_and_their_report_has_no_finish() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(64));
    let sink = g.add(Collect::slow(Duration::from_millis(1)));
    g.subscribe(q, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let handle = running.handle();
    let mut tx = running.inlet(inlet);
    tx.push_batch(0..50).unwrap();
    tx.abort(Reason::msg("stop"));
    within(20, move || {
        while !handle.is_finished() {
            thread::sleep(Duration::from_millis(1));
        }
    });
    assert!(matches!(wait(running), Err(FlowError::Aborted(_))));
}

#[test]
fn cancel_reaches_the_producer_once_every_subscriber_left() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let a = g.outlet(q);
    let b = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let ra = running.outlet(a);
    let mut rb = running.outlet(b);
    tx.push(1).unwrap();
    assert_eq!(*rb.recv().unwrap(), 1);
    ra.cancel(Reason::msg("a done"));
    tx.push(2).unwrap(); // b still reads
    rb.cancel(Reason::msg("b done"));
    let err = within(10, move || loop {
        match tx.push(3) {
            Ok(()) => thread::sleep(Duration::from_millis(1)),
            Err(c) => return c,
        }
    });
    match &err.reason {
        FlowError::Cancelled(r) => assert_eq!(r.to_string(), "a done; b done"),
        other => panic!("{other:?}"),
    }
    assert!(err.block.is_some(), "the block comes back");
    assert!(matches!(wait(running), Err(FlowError::Cancelled(_))));
}

#[test]
fn cancel_travels_upstream_through_a_pipe() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let fwd = g.add(Forward);
    g.subscribe(q, fwd);
    let q2 = g.queue(fwd, Queue::blocks(4));
    let out = g.outlet(q2);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    running.outlet(out).cancel(Reason::msg("viewer closed"));
    let err = within(10, move || loop {
        match tx.push(0) {
            Ok(()) => thread::sleep(Duration::from_millis(1)),
            Err(c) => return c.reason,
        }
    });
    match err {
        FlowError::Cancelled(r) => assert_eq!(r.to_string(), "viewer closed"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn panic_in_a_pipe_is_reported_not_hung() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let bad = g.add(PanicAt(100));
    g.name(bad, "bad");
    g.subscribe(q, bad);
    let sink = g.add(Collect::default());
    g.connect(bad, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let pushed = within(10, move || {
        let mut n = 0;
        // Pushes fail once the dead pipe has left the queue.
        while tx.push(n).is_ok() {
            n += 1;
        }
        n
    });
    assert!(pushed >= 100);
    match wait(running) {
        Err(FlowError::Panicked { node, message }) => {
            assert_eq!(node, "bad");
            assert!(message.contains("boom at 100"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn panic_in_an_inline_segment_fails_the_push() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let bad = g.add(PanicAt(3));
    g.name(bad, "inline-bad");
    g.connect(inlet, bad);
    let sink = g.add(Collect::default());
    g.connect(bad, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    for i in 0..3 {
        tx.push(i).unwrap();
    }
    match tx.push(3) {
        Err(c) => assert!(matches!(c.reason, FlowError::Panicked { .. })),
        Ok(()) => panic!("panic not reported"),
    }
    assert!(tx.push(4).is_err());
    drop(tx);
    match wait(running) {
        Err(FlowError::Panicked { node, .. }) => assert_eq!(node, "inline-bad"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn async_processor_error_stops_the_graph() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let fail = g.add_async(FailAt(10));
    g.name(fail, "fail");
    g.subscribe(q, fail);
    let sink = g.add(Collect::default());
    g.connect(fail, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    within(10, move || {
        let mut n = 0;
        while tx.push(n).is_ok() {
            n += 1;
        }
    });
    match wait(running) {
        Err(FlowError::Processor { node, error }) => {
            assert_eq!(node, "fail");
            assert_eq!(error.to_string(), "bad block");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn fan_in_within_a_segment_finishes_once_after_both_parents() {
    let log: Log = Arc::default();
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let left = g.add(LoggedForward(Arc::clone(&log), "left"));
    let right = g.add(AddOne);
    let join = g.add(Collect::logged(&log, "join"));
    g.connect(inlet, left);
    g.connect(inlet, right);
    g.connect(left, join);
    g.connect(right, join);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    tx.push_batch(0..10).unwrap();
    tx.close().unwrap();
    let mut report = wait(running).unwrap();
    let join = report.take(join).unwrap();
    assert_eq!(join.seen.len(), 20);
    assert_eq!(join.finishes, 1);
    assert_eq!(
        *log.lock().unwrap(),
        vec!["finish left", "finish join after 20"]
    );
}

#[test]
fn build_errors_are_reported() {
    // Cycle.
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(Forward);
    let b = g.add(Forward);
    g.connect(inlet, a);
    g.connect(a, b);
    g.connect(b, a);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::Cycle(_))
    ));

    // Unconnected node.
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(Collect::default());
    let _orphan = g.add(Collect::default());
    g.connect(inlet, a);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::Unconnected(_))
    ));

    // Fused fan-in across two pipes.
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let a = g.add(Forward);
    let b = g.add(Forward);
    g.subscribe(q, a);
    g.subscribe(q, b);
    let join = g.add(Collect::default());
    g.connect(a, join);
    g.connect(b, join);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::FanInAcrossPipes(_))
    ));

    // Unknown executor.
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let a = g.add(Collect::default());
    g.subscribe(q, a);
    g.place(a, "gpu");
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::Placement(_))
    ));

    // Handle from another graph.
    let mut other = Graph::new();
    let foreign = other.add(Collect::default());
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    g.connect(inlet, foreign);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::ForeignHandle(_))
    ));
}

#[test]
fn untaken_inlets_close_when_waiting() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let sink = g.add(Collect::default());
    g.subscribe(q, sink);
    let running = g.start(&Runtime::new()).unwrap();
    let mut report = wait(running).unwrap();
    let sink = report.take(sink).unwrap();
    assert!(sink.seen.is_empty());
    assert_eq!(sink.finishes, 1);
}

#[test]
fn expand_then_queue_keeps_order_across_stash_drains() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let e = g.add(Expand(3));
    g.connect(inlet, e);
    let q = g.queue(e, Queue::blocks(2).wake_batch(1));
    let sink = g.add(Collect::default());
    g.subscribe(q, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    within(20, move || {
        for i in 0..1_000 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    let want: Vec<u64> = (0..1_000).flat_map(|i| [i, i, i]).collect();
    assert_eq!(report.take(sink).unwrap().seen, want);
}

#[test]
fn try_push_reports_full_and_desired_size_tracks_room() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    assert_eq!(tx.desired_size(), 4);
    for i in 0..4 {
        tx.try_push(SharedBlock::new(i)).unwrap();
    }
    assert!(tx.desired_size() <= 0);
    assert!(matches!(
        tx.try_push(SharedBlock::new(9)),
        Err(datastream_rs::flow::TryPushError::Full(_))
    ));
    assert_eq!(*rx.recv().unwrap(), 0);
    assert_eq!(tx.desired_size(), 1);
    tx.try_push(SharedBlock::new(4)).unwrap();
    tx.close().unwrap();
    let rest: Vec<u64> = std::iter::from_fn(|| rx.recv().ok().map(|b| *b)).collect();
    assert_eq!(rest, vec![1, 2, 3, 4]);
    assert!(matches!(rx.end(), Some(End::Close)));
    wait(running).unwrap();
}

#[cfg(feature = "futures")]
#[test]
fn sink_and_stream_impls() {
    use futures::{SinkExt, StreamExt};
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let rx = running.outlet(out);
    let got = futures::executor::block_on(async move {
        let consumer = async move { rx.map(|b| *b.unwrap()).collect::<Vec<_>>().await };
        let producer = async move {
            for i in 0..500 {
                tx.send(i).await.unwrap();
            }
            SinkExt::close(&mut tx).await.unwrap();
        };
        let (got, ()) = futures::join!(consumer, producer);
        got
    });
    assert_eq!(got, (0..500).collect::<Vec<_>>());
    wait(running).unwrap();
}

/// An executor that only collects pipes, so the test can drive them by hand (R4: any backend
/// that can call `try_run`/`poll_run` can run a graph).
#[derive(Clone, Default)]
struct Manual(Arc<Mutex<Vec<datastream_rs::flow::Pipe>>>);

impl datastream_rs::flow::Executor for Manual {
    fn caps(&self) -> datastream_rs::flow::Caps {
        datastream_rs::flow::Caps::default()
    }
    fn spawn(
        &self,
        pipe: datastream_rs::flow::Pipe,
    ) -> Result<(), datastream_rs::flow::SpawnError> {
        self.0.lock().unwrap().push(pipe);
        Ok(())
    }
}

#[test]
fn custom_executor_drives_pipes_with_try_run() {
    use datastream_rs::flow::Step;
    let manual = Manual::default();
    let runtime = Runtime::new().with("manual", manual.clone());
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(8));
    let add = g.add(AddOne);
    g.subscribe(q, add);
    g.place(add, "manual");
    let q2 = g.queue(add, Queue::blocks(2));
    let sink = g.add(Collect::default());
    g.subscribe(q2, sink);
    g.place(sink, "manual");
    let mut running = g.start(&runtime).unwrap();
    let mut pipes = std::mem::take(&mut *manual.0.lock().unwrap());
    assert_eq!(pipes.len(), 2);
    let mut tx = running.inlet(inlet);
    let mut sent = 0;
    let mut steps = 0;
    loop {
        while sent < 50 && tx.try_push(SharedBlock::new(sent)).is_ok() {
            sent += 1;
        }
        if sent == 50 {
            break;
        }
        for p in &mut pipes {
            let step = p.try_run(3);
            assert_ne!(step, Step::Done);
            steps += 1;
        }
    }
    tx.close().unwrap();
    // Step every pipe each round (no short-circuit: the first may wait on the second).
    while pipes
        .iter_mut()
        .map(|p| p.try_run(3))
        .filter(|s| *s != Step::Done)
        .count()
        > 0
    {
        steps += 1;
        assert!(steps < 10_000, "pipes did not finish");
    }
    let mut report = wait(running).unwrap();
    assert_eq!(report.take(sink).unwrap().seen, (1..51).collect::<Vec<_>>());
    // The small second queue made the first pipe stash and resume.
    assert!(report.queue(q2).unwrap().peak_blocks <= 2);
}

#[test]
fn a_pipe_dropped_by_its_executor_is_reported() {
    #[derive(Clone)]
    struct Drop;
    impl datastream_rs::flow::Executor for Drop {
        fn caps(&self) -> datastream_rs::flow::Caps {
            datastream_rs::flow::Caps::default()
        }
        fn spawn(
            &self,
            pipe: datastream_rs::flow::Pipe,
        ) -> Result<(), datastream_rs::flow::SpawnError> {
            drop(pipe);
            Ok(())
        }
    }
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let sink = g.add(Collect::default());
    g.subscribe(q, sink);
    let mut running = g
        .start(&Runtime::new().with(Runtime::DEFAULT, Drop))
        .unwrap();
    let mut tx = running.inlet(inlet);
    let err = within(10, move || loop {
        if let Err(c) = tx.push(0) {
            return c.reason;
        }
    });
    assert!(matches!(err, FlowError::Cancelled(_)), "{err:?}");
    match wait(running) {
        Err(FlowError::Aborted(r)) => assert!(r.to_string().contains("dropped"), "{r}"),
        other => panic!("{other:?}"),
    }
}

/// Emits three blocks per input with `send().await`, which waits for room downstream.
struct AsyncTriple;
impl AsyncProcessor for AsyncTriple {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        for k in 0..3 {
            out.send(SharedBlock::new(*input * 3 + k))
                .await
                .map_err(|e| e.into_reason())?;
        }
        Ok(())
    }
}

#[test]
fn async_head_send_waits_for_room_in_its_tail_queue() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(4));
    let triple = g.add_async(AsyncTriple);
    g.subscribe(q, triple);
    let q2 = g.queue(triple, Queue::blocks(2).wake_batch(1));
    // Miri: interpreted sends are slow; 20 us is shorter than the head's spin/yield backoff
    // there, so it never parks. 100 ms is not, and 30 inputs keep the run short.
    let (delay, n) = if cfg!(miri) { (100_000, 30) } else { (20, 300) };
    let sink = g.add(Collect::slow(Duration::from_micros(delay)));
    g.subscribe(q2, sink);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    within(20, move || {
        tx.push_batch(0..n).unwrap();
        tx.close().unwrap();
    });
    let mut report = wait(running).unwrap();
    assert_eq!(
        report.take(sink).unwrap().seen,
        (0..3 * n).collect::<Vec<_>>()
    );
    let stats = report.queue(q2).unwrap();
    assert!(stats.peak_blocks <= 2, "{stats:?}");
    assert!(stats.producer_waits > 0, "{stats:?}");
}
