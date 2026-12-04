#![cfg(feature = "flow")]
//! Phase B2 runtime edits ([`GraphHandle`]): every edit kind at every position, the guarantees
//! G1-G7 of `datastream_rs::flow::edit`, edits racing the graph's end, Tokio, and a stress run.
//!
//! Every stream is the sequence `0, 1, 2, ...` pushed in order, so a block's value is its
//! push number and, behind a 1:1 chain, its queue position: [`Seen`] checks that a processor
//! saw exactly one contiguous range (G1 exactly once, G2 order), and the edit's `switch_seq`
//! must be where that range starts or ends (G3). No test waits on time: bounded waits only
//! guard against hangs.

use std::ops::Range;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use datastream_rs::flow::{
    AsyncEmitter, AsyncProcessor, DynProcessor, EdgeId, EditError, Emitter, FlowError, Fragment,
    Graph, GraphHandle, Inlet, Input, NodeRef, Processor, Queue, Reason, Removal, Report,
    RunningGraph, Runtime, SharedBlock, Stop, TeePolicy, TryPushError,
};

// ===================================================================================== helpers

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

const HANG: Duration = Duration::from_secs(30 * MIRI_SLACK);

/// Runs `f` on a helper thread so a hang fails the test instead of stalling the suite.
fn within<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("did not finish in time")
}

/// Polls `cond` until it holds (a hang guard: the condition is the synchronization).
fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let t0 = Instant::now();
    while !cond() {
        assert!(t0.elapsed() < HANG, "timed out waiting for {what}");
        thread::sleep(Duration::from_micros(50));
    }
}

fn wait(g: RunningGraph) -> Report {
    within(move || g.wait()).expect("the graph failed")
}

/// Smaller runs in debug builds.
fn scaled(release: u64) -> u64 {
    if cfg!(debug_assertions) {
        (release / 10).max(1)
    } else {
        release
    }
}

/// What one processor saw.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Seen {
    first: Option<u64>,
    last: Option<u64>,
    count: u64,
    /// Blocks that did not follow their predecessor (a loss, a duplicate or a reordering).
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

    /// Exactly the blocks of `r`, once each, in order.
    fn is(&self, r: Range<u64>) -> bool {
        if r.is_empty() {
            self.count == 0
        } else {
            self.first == Some(r.start)
                && self.last == Some(r.end - 1)
                && self.count == r.end - r.start
                && self.breaks == 0
        }
    }

    #[track_caller]
    fn assert_is(&self, r: Range<u64>, what: &str) {
        assert!(self.is(r.clone()), "{what}: saw {self:?}, expected {r:?}");
    }
}

/// Forwards and records (the node edits insert and remove).
#[derive(Debug, Default)]
struct Mark {
    seen: Seen,
    finishes: u32,
}
impl Processor for Mark {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        self.seen.see(*input);
        out.forward(input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, u64>) {
        self.finishes += 1;
    }
}

/// A sink that checks its stream.
#[derive(Debug, Default)]
struct SeqCheck {
    seen: Seen,
    finishes: u32,
}
impl Processor for SeqCheck {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.seen.see(*input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, ()>) {
        self.finishes += 1;
    }
}

/// Holds one block back: emits each block with the next one, the last one in `finish`.
#[derive(Debug, Default)]
struct Delay {
    held: Option<u64>,
}
impl Processor for Delay {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        if let Some(h) = self.held.replace(*input) {
            out.emit(h);
        }
    }
    fn finish(&mut self, out: &mut Emitter<'_, u64>) {
        if let Some(h) = self.held.take() {
            out.emit(h);
        }
    }
}

/// Blocks inside `process` until opened: a stall downstream.
struct Gate(Arc<AtomicBool>);
impl Processor for Gate {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        wait_until("the gate to open", || self.0.load(Acquire));
        out.forward(input);
    }
}

/// Another block type, for type mismatches.
struct Narrow;
impl Processor for Narrow {
    type In = u32;
    type Out = u32;
    fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
        out.forward(input);
    }
}

/// An async forwarder that records, yielding to the executor now and then.
#[derive(Debug, Default)]
struct AsyncMark {
    seen: Seen,
    finishes: u32,
}
impl AsyncProcessor for AsyncMark {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        self.seen.see(*input);
        if self.seen.count.is_multiple_of(5) {
            YieldOnce(false).await;
        }
        out.forward(input);
        Ok(())
    }
    async fn finish(&mut self, _: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
        self.finishes += 1;
        Ok(())
    }
}

/// An async forwarder whose first `process` call waits for a signal (an edit then has to
/// wait for the call to return).
struct AsyncHold {
    entered: Arc<AtomicBool>,
    gate: Option<tokio::sync::oneshot::Receiver<()>>,
    seen: Seen,
}
impl AsyncProcessor for AsyncHold {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        if let Some(gate) = self.gate.take() {
            self.entered.store(true, Release);
            let _ = gate.await;
        }
        self.seen.see(*input);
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

#[cfg(feature = "tokio")]
fn tokio_rt(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

/// A fragment that checks what it receives.
fn checker_fragment() -> (Fragment<u64>, NodeRef<SeqCheck>) {
    let mut f = Fragment::<u64>::new();
    let check = f.add(SeqCheck::default());
    let entry = f.entry();
    f.connect(entry, check);
    (f, check)
}

/// An inlet on its own thread, driven by commands: the test decides when it pushes, when it
/// sits idle (keeping its segment's bias) and when it closes.
struct Pusher {
    cmd: mpsc::Sender<Cmd>,
    done: mpsc::Receiver<u64>,
    pushed: Arc<AtomicU64>,
    thread: thread::JoinHandle<()>,
}

enum Cmd {
    Push(Range<u64>),
    Close,
}

impl Pusher {
    fn new(mut tx: Inlet<u64>) -> Self {
        let (cmd, rx) = mpsc::channel::<Cmd>();
        let (done_tx, done) = mpsc::channel();
        let pushed = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&pushed);
        let thread = thread::spawn(move || {
            for c in rx {
                match c {
                    Cmd::Push(r) => {
                        let end = r.end;
                        for i in r {
                            tx.push(i).expect("push");
                            count.store(i + 1, Release);
                        }
                        let _ = done_tx.send(end);
                    }
                    Cmd::Close => {
                        tx.close().expect("close");
                        let _ = done_tx.send(u64::MAX);
                        return;
                    }
                }
            }
        });
        Self {
            cmd,
            done,
            pushed,
            thread,
        }
    }

    /// Starts pushing `r` (returns at once).
    fn push(&self, r: Range<u64>) {
        self.cmd.send(Cmd::Push(r)).unwrap();
    }

    /// Pushes `r` and waits until the inlet is idle again.
    fn push_idle(&self, r: Range<u64>) {
        self.push(r);
        self.idle();
    }

    /// Waits for the last command to finish.
    fn idle(&self) {
        self.done
            .recv_timeout(HANG)
            .expect("the pusher stalled or failed");
    }

    /// Waits until `n` blocks were pushed.
    fn reached(&self, n: u64) {
        wait_until("pushes", || self.pushed.load(Acquire) >= n);
    }

    fn close(self) {
        self.cmd.send(Cmd::Close).unwrap();
        self.idle();
        self.thread.join().unwrap();
    }
}

// ===================================================================================== inline segment

#[test]
fn insert_on_the_inline_segment_while_its_inlet_idles_on_another_thread() {
    within(|| {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let a = g.add(Mark::default());
        let sink = g.add(SeqCheck::default());
        let e_in = g.connect(inlet, a);
        let e_out = g.connect(a, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let p = Pusher::new(running.inlet(inlet));
        // The inlet keeps its segment's lock between pushes: the editor takes it anyway.
        p.push_idle(0..100);
        let x = handle.insert(&e_out, Mark::default()).wait().unwrap();
        assert_eq!(x.switch_seq, 100);
        let y = handle.insert(&e_in, Mark::default()).wait().unwrap();
        assert_eq!(y.switch_seq, 100);
        p.push_idle(100..200);
        let removed = handle.remove(&x.value, Removal::Drain).wait().unwrap();
        assert_eq!(removed.switch_seq, 200);
        removed.value.seen.assert_is(100..200, "removed x");
        assert_eq!(removed.value.finishes, 1, "Drain runs finish");
        p.push_idle(200..300);
        p.close();
        let mut report = wait(running);
        report.take(sink).unwrap().seen.assert_is(0..300, "sink");
        report.take(a).unwrap().seen.assert_is(0..300, "a");
        report.take(y.value).unwrap().seen.assert_is(100..300, "y");
    });
}

#[test]
fn edits_on_the_pushing_thread_itself() {
    within(|| {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let a = g.add(Mark::default());
        let e_in = g.connect(inlet, a);
        // Small, so pushes stash and wait: edits then also meet a pending stash.
        let q = g.queue(a, Queue::blocks(2));
        let sink = g.add(SeqCheck::default());
        g.subscribe(q, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        let push = |tx: &mut Inlet<u64>, r: Range<u64>| r.for_each(|i| tx.push(i).unwrap());

        push(&mut tx, 0..10);
        let x = handle.insert(&e_in, Mark::default()).wait().unwrap();
        assert_eq!(x.switch_seq, 10);
        push(&mut tx, 10..20);
        let y = handle.insert(&q.input(), Mark::default()).wait().unwrap();
        assert_eq!(
            y.switch_seq, 20,
            "a queue input's switch_seq is its write position"
        );
        push(&mut tx, 20..30);
        assert_eq!(handle.with_processor(&a, |m| m.seen.count).unwrap(), 30);
        let rx = handle.remove(&x.value, Removal::Discard).wait().unwrap();
        assert_eq!(rx.switch_seq, 30);
        rx.value.seen.assert_is(10..30, "x");
        assert_eq!(rx.value.finishes, 0, "Discard skips finish");
        push(&mut tx, 30..40);
        let ry = handle.remove(&y.value, Removal::Drain).wait().unwrap();
        assert_eq!(ry.switch_seq, 40);
        ry.value.seen.assert_is(20..40, "y");
        // The queue's input edge survived the removal: insert there again.
        let z = handle.insert(&q.input(), Mark::default()).wait().unwrap();
        assert_eq!(z.switch_seq, 40);
        push(&mut tx, 40..50);
        tx.close().unwrap();
        let mut report = wait(running);
        report.take(sink).unwrap().seen.assert_is(0..50, "sink");
        report.take(a).unwrap().seen.assert_is(0..50, "a");
        report.take(z.value).unwrap().seen.assert_is(40..50, "z");
        assert!(report.queue(q).unwrap().peak_blocks <= 2, "G5");
    });
}

#[test]
fn inline_edits_race_pushes_under_load() {
    within(|| {
        // Miri: interpreted pushes and edits are slow; fewer blocks and rounds keep the race.
        let (n, max_rounds) = if cfg!(miri) {
            (2_000, 200)
        } else {
            (scaled(400_000), 2000)
        };
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let a = g.add(Mark::default());
        let sink = g.add(SeqCheck::default());
        let e_in = g.connect(inlet, a);
        let e_out = g.connect(a, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let p = Pusher::new(running.inlet(inlet));
        p.push(0..n);
        let mut edits = 0u64;
        let mut kept = Vec::new();
        for round in 0.. {
            if p.pushed.load(Acquire) >= n * 3 / 4 || round == max_rounds {
                break;
            }
            let at = if round % 2 == 0 { &e_out } else { &e_in };
            let x = handle.insert(at, Mark::default()).wait().unwrap();
            let how = if round % 3 == 0 {
                Removal::Discard
            } else {
                Removal::Drain
            };
            let r = handle.remove(&x.value, how).wait().unwrap();
            r.value
                .seen
                .assert_is(x.switch_seq..r.switch_seq, "inserted then removed");
            edits += 2;
            if round % 50 == 0 {
                kept.push(handle.insert(at, Mark::default()).wait().unwrap());
            }
        }
        assert!(edits > 0);
        p.idle();
        p.close();
        let mut report = wait(running);
        report.take(sink).unwrap().seen.assert_is(0..n, "sink");
        report.take(a).unwrap().seen.assert_is(0..n, "a");
        for k in kept {
            let s = k.switch_seq;
            report.take(k.value).unwrap().seen.assert_is(s..n, "kept");
        }
    });
}

#[test]
fn remove_drain_runs_finish_and_discard_drops_what_the_node_holds() {
    within(|| {
        for how in [Removal::Drain, Removal::Discard] {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let d = g.add(Delay::default());
            let sink = g.add(SeqCheck::default());
            g.connect(inlet, d);
            g.connect(d, sink);
            let mut running = g.start(&Runtime::new()).unwrap();
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            tx.push_batch(0..10).unwrap();
            let r = handle.remove(&d, how).wait().unwrap();
            assert_eq!(r.switch_seq, 10);
            tx.push_batch(10..20).unwrap();
            tx.close().unwrap();
            let seen = wait(running).take(sink).unwrap().seen;
            match how {
                Removal::Drain => {
                    assert_eq!(r.value.held, None, "finish emitted the held block");
                    seen.assert_is(0..20, "sink");
                }
                Removal::Discard => {
                    assert_eq!(r.value.held, Some(9), "the held block left with the node");
                    assert_eq!((seen.count, seen.breaks), (19, 1), "{seen:?}");
                }
            }
        }
    });
}

// ===================================================================================== pipes

/// `inlet -> a -> q -> b -> sink`, `b` heading a pipe.
struct PipeGraph {
    running: RunningGraph,
    handle: GraphHandle,
    pusher: Pusher,
    a: NodeRef<Mark>,
    b: NodeRef<Mark>,
    sink: NodeRef<SeqCheck>,
    q: datastream_rs::flow::QueueRef<u64>,
    sub_b: datastream_rs::flow::EdgeRef<u64>,
    e_b: datastream_rs::flow::EdgeRef<u64>,
}

fn pipe_graph(rt: &Runtime, q_cfg: Queue) -> PipeGraph {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(Mark::default());
    g.connect(inlet, a);
    let q = g.queue(a, q_cfg);
    let b = g.add(Mark::default());
    let sub_b = g.subscribe(q, b);
    let sink = g.add(SeqCheck::default());
    let e_b = g.connect(b, sink);
    let mut running = g.start(rt).unwrap();
    let handle = running.handle();
    let pusher = Pusher::new(running.inlet(inlet));
    PipeGraph {
        running,
        handle,
        pusher,
        a,
        b,
        sink,
        q,
        sub_b,
        e_b,
    }
}

impl PipeGraph {
    /// Closes, waits, and checks the fixed nodes saw `0..n`.
    fn finish(self, n: u64) -> Report {
        self.pusher.close();
        let mut report = wait(self.running);
        report.take(self.sink).unwrap().seen.assert_is(0..n, "sink");
        report.take(self.a).unwrap().seen.assert_is(0..n, "a");
        if let Some(b) = report.take(self.b) {
            b.seen.assert_is(0..n, "b");
        }
        report
    }
}

#[test]
fn insert_and_remove_at_a_subscription_head_and_a_pipe_edge_under_load() {
    within(|| {
        let n = scaled(400_000);
        let t = pipe_graph(&Runtime::new(), Queue::blocks(32));
        t.pusher.push(0..n);
        t.pusher.reached(n / 8);
        // At the head of b's pipe (the subscription keeps its queue side).
        let h = t.handle.insert(&t.sub_b, Mark::default()).wait().unwrap();
        // Between b and the sink.
        let f = t.handle.insert(&t.e_b, Mark::default()).wait().unwrap();
        t.pusher.reached(n / 4);
        let rh = t.handle.remove(&h.value, Removal::Drain).wait().unwrap();
        rh.value
            .seen
            .assert_is(h.switch_seq..rh.switch_seq, "head node");
        assert_eq!(rh.value.finishes, 1);
        let rf = t.handle.remove(&f.value, Removal::Discard).wait().unwrap();
        rf.value
            .seen
            .assert_is(f.switch_seq..rf.switch_seq, "fused node");
        // Both edges survived: insert there again and keep the nodes to the end.
        let h2 = t.handle.insert(&t.sub_b, Mark::default()).wait().unwrap();
        let f2 = t.handle.insert(&t.e_b, Mark::default()).wait().unwrap();
        t.pusher.idle();
        let q = t.q;
        let mut report = t.finish(n);
        let (s, v) = (h2.switch_seq, h2.value);
        report.take(v).unwrap().seen.assert_is(s..n, "head node 2");
        let (s, v) = (f2.switch_seq, f2.value);
        report.take(v).unwrap().seen.assert_is(s..n, "fused node 2");
        assert!(report.queue(q).unwrap().peak_blocks <= 32, "G5");
    });
}

#[test]
fn remove_a_pipe_head_built_with_the_graph() {
    within(|| {
        let n = scaled(200_000);
        let t = pipe_graph(&Runtime::new(), Queue::blocks(32));
        t.pusher.push(0..n);
        t.pusher.reached(n / 4);
        let r = t.handle.remove(&t.b, Removal::Drain).wait().unwrap();
        r.value.seen.assert_is(0..r.switch_seq, "b");
        // The subscription now leads to the sink, which heads the pipe: insert before it.
        let x = t.handle.insert(&t.sub_b, Mark::default()).wait().unwrap();
        t.pusher.idle();
        let mut report = t.finish(n);
        let s = x.switch_seq;
        report.take(x.value).unwrap().seen.assert_is(s..n, "x");
    });
}

#[test]
fn insert_at_a_queue_input_under_load() {
    within(|| {
        let n = scaled(400_000);
        let t = pipe_graph(&Runtime::new(), Queue::blocks(16));
        t.pusher.push(0..n);
        t.pusher.reached(n / 8);
        let x = t
            .handle
            .insert(&t.q.input(), Mark::default())
            .wait()
            .unwrap();
        t.pusher.reached(n / 4);
        let r = t.handle.remove(&x.value, Removal::Drain).wait().unwrap();
        r.value.seen.assert_is(x.switch_seq..r.switch_seq, "x");
        let y = t
            .handle
            .insert(&t.q.input(), Mark::default())
            .wait()
            .unwrap();
        t.pusher.idle();
        let mut report = t.finish(n);
        let s = y.switch_seq;
        report.take(y.value).unwrap().seen.assert_is(s..n, "y");
    });
}

#[test]
fn insert_async_then_remove_async_at_a_subscription() {
    within(|| {
        let n = scaled(200_000);
        let rt = Runtime::new();
        let exec = rt.default_executor();
        let t = pipe_graph(&rt, Queue::blocks(32));
        t.pusher.push(0..n);
        t.pusher.reached(n / 8);
        let w = t
            .handle
            .insert_async(&t.sub_b, AsyncMark::default(), Queue::blocks(8), &exec)
            .wait()
            .unwrap();
        let topo = t.handle.describe();
        assert_eq!(topo.queues.len(), 2, "a new queue feeds b:\n{topo}");
        t.pusher.reached(n / 4);
        let r = t
            .handle
            .remove_async(&w.value, Removal::Drain)
            .wait()
            .unwrap();
        r.value
            .seen
            .assert_is(w.switch_seq..r.switch_seq, "async node");
        assert_eq!(r.value.finishes, 1);
        assert_eq!(t.handle.describe().queues.len(), 1);
        // The subscription edge is b's again: hand it off once more, to the end.
        let w2 = t
            .handle
            .insert_async(&t.sub_b, AsyncMark::default(), Queue::blocks(8), &exec)
            .wait()
            .unwrap();
        t.pusher.idle();
        let mut report = t.finish(n);
        let s = w2.switch_seq;
        let w2 = report.take_async(w2.value).unwrap();
        w2.seen.assert_is(s..n, "async node 2");
        assert_eq!(w2.finishes, 1);
    });
}

#[test]
fn attach_and_detach_a_fragment() {
    within(|| {
        let n = scaled(200_000);
        let t = pipe_graph(&Runtime::new(), Queue::blocks(32).spare(2));
        t.pusher.push(0..n);
        t.pusher.reached(n / 8);
        let (f, check) = checker_fragment();
        let tap = t
            .handle
            .attach(&t.q, f, TeePolicy::Lockstep)
            .wait()
            .unwrap();
        let (f2, check2) = checker_fragment();
        let tap2 = t
            .handle
            .attach(&t.q, f2, TeePolicy::Lockstep)
            .wait()
            .unwrap();
        // Both spare slots taken.
        let (f3, _) = checker_fragment();
        assert!(matches!(
            t.handle.attach(&t.q, f3, TeePolicy::Lockstep).wait(),
            Err(EditError::NoSpareSlot)
        ));
        t.pusher.reached(n / 4);
        let d = t.handle.detach(&tap.value).wait().unwrap();
        // A detached slot is spare again.
        let (f4, check4) = checker_fragment();
        let tap4 = t
            .handle
            .attach(&t.q, f4, TeePolicy::Lockstep)
            .wait()
            .unwrap();
        t.pusher.idle();
        let mut report = t.finish(n);
        let c = report.take(check).unwrap();
        c.seen
            .assert_is(tap.switch_seq..d.switch_seq, "detached tap");
        assert_eq!(c.finishes, 1, "a detached subscriber finishes");
        let c2 = report.take(check2).unwrap();
        c2.seen.assert_is(tap2.switch_seq..n, "tap 2");
        let c4 = report.take(check4).unwrap();
        c4.seen.assert_is(tap4.switch_seq..n, "tap 4");
    });
}

#[test]
fn detach_a_subscriber_built_with_the_graph() {
    within(|| {
        let n = scaled(100_000);
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(16));
        let stay = g.add(SeqCheck::default());
        g.subscribe(q, stay);
        let leave = g.add(Mark::default());
        let sub = g.subscribe(q, leave);
        let after = g.add(SeqCheck::default());
        g.connect(leave, after);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let p = Pusher::new(running.inlet(inlet));
        p.push(0..n);
        p.reached(n / 4);
        let d = handle.detach(&sub).wait().unwrap();
        // The edge is gone.
        assert!(matches!(handle.detach(&sub).wait(), Err(EditError::Gone)));
        assert!(matches!(
            handle.insert(&sub, Mark::default()).wait(),
            Err(EditError::Gone)
        ));
        p.idle();
        p.close();
        let mut report = wait(running);
        report.take(stay).unwrap().seen.assert_is(0..n, "stay");
        let l = report.take(leave).unwrap();
        l.seen.assert_is(0..d.switch_seq, "detached");
        assert_eq!(l.finishes, 1);
        let a = report.take(after).unwrap();
        a.seen.assert_is(0..d.switch_seq, "after the detached node");
        assert_eq!(a.finishes, 1, "finish ran down the detached pipe (G4)");
    });
}

// ===================================================================================== errors, G6

#[test]
fn insert_dyn_with_the_wrong_block_type_leaves_the_graph_intact() {
    within(|| {
        // Room for every push: an inlet's last push may otherwise leave its block stashed in
        // the inline segment until the next push, and b would never catch up.
        let t = pipe_graph(&Runtime::new(), Queue::blocks(256));
        t.pusher.push_idle(0..100);
        let before = t.handle.describe().to_string();
        for at in [
            EdgeId::from(t.e_b),
            EdgeId::from(t.sub_b),
            EdgeId::from(t.q.input()),
        ] {
            match t.handle.insert_dyn(at, DynProcessor::new(Narrow)).wait() {
                Err(EditError::TypeMismatch { expected, found }) => {
                    assert!(expected.contains("u64"), "{expected}");
                    assert!(found.contains("u32"), "{found}");
                }
                other => panic!("expected a type mismatch, got {other:?}"),
            }
        }
        assert_eq!(t.handle.describe().to_string(), before);
        // A matching one goes in (once b's pipe has taken every block pushed so far).
        wait_until("b to catch up", || {
            t.handle.with_processor(&t.b, |m| m.seen.count).unwrap() == 100
        });
        let x = t
            .handle
            .insert_dyn(t.e_b.into(), DynProcessor::new(Mark::default()))
            .wait()
            .unwrap();
        assert_eq!(x.switch_seq, 100);
        t.pusher.push_idle(100..200);
        t.finish(200);
    });
}

#[test]
fn unsupported_gone_and_closed() {
    within(|| {
        let rt = Runtime::new();
        let exec = rt.default_executor();
        let t = pipe_graph(&rt, Queue::blocks(16).spare(0));
        t.pusher.push_idle(0..10);
        // An async processor reads a queue: not a fused edge.
        assert!(matches!(
            t.handle
                .insert_async(&t.e_b, AsyncMark::default(), Queue::blocks(4), &exec)
                .wait(),
            Err(EditError::Unsupported(_))
        ));
        assert!(matches!(
            t.handle.detach(&t.e_b).wait(),
            Err(EditError::Unsupported(_))
        ));
        let (f, _) = checker_fragment();
        assert!(matches!(
            t.handle.attach(&t.q, f, TeePolicy::Lockstep).wait(),
            Err(EditError::NoSpareSlot)
        ));
        let x = t.handle.insert(&t.e_b, Mark::default()).wait().unwrap();
        t.handle.remove(&x.value, Removal::Drain).wait().unwrap();
        assert!(matches!(
            t.handle.remove(&x.value, Removal::Drain).wait(),
            Err(EditError::Gone)
        ));
        assert!(matches!(
            t.handle.with_processor(&x.value, |_| ()),
            Err(EditError::Gone)
        ));
        let handle = t.handle.clone();
        let e_b = t.e_b;
        t.pusher.push_idle(10..20);
        t.finish(20);
        assert!(handle.is_finished());
        assert!(matches!(
            handle.insert(&e_b, Mark::default()).wait(),
            Err(EditError::Closed)
        ));
    });
}

#[test]
fn with_processor_runs_between_blocks_and_propagates_panics() {
    within(|| {
        // Room for every push: an inlet's last push may otherwise leave its block stashed in
        // the inline segment until the next push, and b would never catch up.
        let t = pipe_graph(&Runtime::new(), Queue::blocks(256));
        t.pusher.push_idle(0..100);
        assert_eq!(
            t.handle.with_processor(&t.a, |m| m.seen.count).unwrap(),
            100
        );
        wait_until("b to catch up", || {
            t.handle.with_processor(&t.b, |m| m.seen.count).unwrap() == 100
        });
        let h = t.handle.clone();
        let a = t.a;
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            h.with_processor(&a, |_| panic!("inside with_processor"))
        }));
        assert!(r.is_err());
        // The segment is unlocked again.
        t.pusher.push_idle(100..200);
        assert_eq!(
            t.handle.with_processor(&t.a, |m| m.seen.count).unwrap(),
            200
        );
        t.finish(200);
    });
}

#[test]
fn describe_follows_the_edits() {
    within(|| {
        let t = pipe_graph(&Runtime::new(), Queue::blocks(16));
        let before = t.handle.describe();
        assert_eq!(before.nodes.len(), 4, "inlet, a, b, sink:\n{before}");
        assert_eq!(before.queues.len(), 1);
        assert_eq!(before.queues[0].subscribers, 1);
        let x = t.handle.insert(&t.sub_b, Mark::default()).wait().unwrap();
        let mid = t.handle.describe();
        assert_eq!(mid.nodes.len(), 5, "{mid}");
        assert_eq!(mid.edges.len(), before.edges.len() + 1, "{mid}");
        let sub = mid.edges.iter().find(|e| e.id == t.sub_b.id()).unwrap();
        assert_eq!(sub.kind, "subscription");
        assert_eq!(sub.to, format!("#{}", x.value.id()), "{mid}");
        t.handle.remove(&x.value, Removal::Drain).wait().unwrap();
        let after = t.handle.describe();
        assert_eq!(after.to_string(), before.to_string());
        t.finish(0);
    });
}

// ===================================================================================== G5, G7: stalls

/// `inlet -> a -> b -> q1(4) -> [m1] -> q2(2) -> [gate] -> sink`: with the gate closed,
/// everything upstream fills and waits. Every edit must still complete (G7) and no queue may
/// exceed its mark (G5).
#[test]
fn edits_complete_while_the_graph_is_stalled_behind_full_queues() {
    within(|| {
        let n = 2_000;
        let rt = Runtime::new();
        let exec = rt.default_executor();
        let open = Arc::new(AtomicBool::new(false));
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let a = g.add(Mark::default());
        let b = g.add(Mark::default());
        g.connect(inlet, a);
        let e_ab = g.connect(a, b);
        let q1 = g.queue(b, Queue::blocks(4).spare(2));
        let m1 = g.add(Mark::default());
        let sub1 = g.subscribe(q1, m1);
        let q2 = g.queue(m1, Queue::blocks(2));
        let gate = g.add(Gate(Arc::clone(&open)));
        g.subscribe(q2, gate);
        let sink = g.add(SeqCheck::default());
        g.connect(gate, sink);
        let mut running = g.start(&rt).unwrap();
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        let (stalled_tx, stalled) = mpsc::channel();
        let pusher = thread::spawn(move || {
            let mut i = 0;
            loop {
                match tx.try_push(SharedBlock::new(i)) {
                    Ok(()) => i += 1,
                    Err(TryPushError::Full(_)) => break,
                    Err(TryPushError::Closed(c)) => panic!("{:?}", c.reason),
                }
            }
            // At the mark: this push stashes its block, the next one waits.
            tx.push(i).unwrap();
            i += 1;
            stalled_tx.send(i).unwrap();
            for j in i..n {
                tx.push(j).unwrap();
            }
            tx.close().unwrap();
        });
        let k = stalled.recv_timeout(HANG).unwrap();

        // The inline segment holds a stash and its inlet waits for room, or soon will (m1's
        // pipe may still take a few blocks before it stalls too).
        let x = handle.insert(&e_ab, Mark::default()).wait().unwrap();
        assert!(x.switch_seq >= k);
        let y = handle.insert(&q1.input(), Mark::default()).wait().unwrap();
        assert!(y.switch_seq >= x.switch_seq);
        // m1's pipe waits for room in q2.
        let z = handle.insert(&sub1, Mark::default()).wait().unwrap();
        let w = handle
            .insert_async(&sub1, AsyncMark::default(), Queue::blocks(2), &exec)
            .wait()
            .unwrap();
        let (f, check) = checker_fragment();
        let tap = handle.attach(&q1, f, TeePolicy::Lockstep).wait().unwrap();
        let removed = handle.remove(&x.value, Removal::Drain).wait().unwrap();
        let s = x.switch_seq;
        removed.value.seen.assert_is(s..removed.switch_seq, "x");

        open.store(true, Release);
        pusher.join().unwrap();
        let mut report = wait(running);
        report.take(sink).unwrap().seen.assert_is(0..n, "sink");
        report.take(a).unwrap().seen.assert_is(0..n, "a");
        report.take(b).unwrap().seen.assert_is(0..n, "b");
        report.take(m1).unwrap().seen.assert_is(0..n, "m1");
        let s = y.switch_seq;
        report.take(y.value).unwrap().seen.assert_is(s..n, "y");
        let s = z.switch_seq;
        report.take(z.value).unwrap().seen.assert_is(s..n, "z");
        let s = w.switch_seq;
        report
            .take_async(w.value)
            .unwrap()
            .seen
            .assert_is(s..n, "w");
        let s = tap.switch_seq;
        report.take(check).unwrap().seen.assert_is(s..n, "tap");
        assert!(report.queue(q1).unwrap().peak_blocks <= 4, "G5: q1");
        assert!(report.queue(q2).unwrap().peak_blocks <= 2, "G5: q2");
    });
}

/// An edit applies between two blocks, never inside a processor call: `remove_async` waits
/// while the async node is inside `process`, reports `Timeout` from `wait_timeout`, and then
/// completes once the call returns.
#[test]
fn remove_async_waits_for_the_processor_call_then_completes() {
    within(|| {
        let rt = Runtime::new();
        let exec = rt.default_executor();
        let t = pipe_graph(&rt, Queue::blocks(16));
        t.pusher.push_idle(0..10);
        // b has taken them all, so the async node's first block is 10 and the next pushes
        // fit in the queue while that block is held.
        wait_until("b to catch up", || {
            t.handle.with_processor(&t.b, |m| m.seen.count).unwrap() == 10
        });
        let entered = Arc::new(AtomicBool::new(false));
        let (go, gate) = tokio::sync::oneshot::channel();
        let hold = AsyncHold {
            entered: Arc::clone(&entered),
            gate: Some(gate),
            seen: Seen::default(),
        };
        let w = t
            .handle
            .insert_async(&t.sub_b, hold, Queue::blocks(4), &exec)
            .wait()
            .unwrap();
        assert_eq!(w.switch_seq, 10);
        t.pusher.push_idle(10..20);
        wait_until("the async node to take a block", || entered.load(Acquire));
        let mut edit = t.handle.remove_async(&w.value, Removal::Drain);
        assert!(matches!(
            edit.wait_timeout(Duration::from_millis(5)),
            Err(EditError::Timeout)
        ));
        assert!(!edit.is_done());
        go.send(()).unwrap();
        let r = edit.wait().unwrap();
        r.value
            .seen
            .assert_is(w.switch_seq..r.switch_seq, "async node");
        t.pusher.push_idle(20..30);
        t.finish(30);
    });
}

// ===================================================================================== the end

#[test]
fn edits_racing_close_report_closed_or_gone() {
    within(|| {
        let rounds = scaled(40);
        let n = scaled(20_000);
        let rt = Runtime::new();
        let exec = rt.default_executor();
        for round in 0..rounds {
            let t = pipe_graph(&rt, Queue::blocks(8).spare(1));
            // Pushes, then closes without waiting for the editor.
            t.pusher.push(0..n);
            let (handle, pusher) = (t.handle.clone(), t.pusher);
            let closer = thread::spawn(move || pusher.close());
            let mut applied = 0;
            for i in 0u64.. {
                let r: Result<(), EditError> = (|| {
                    match (i + round) % 5 {
                        0 => {
                            let x = handle.insert(&t.e_b, Mark::default()).wait()?;
                            handle.remove(&x.value, Removal::Drain).wait()?;
                        }
                        1 => {
                            let x = handle.insert(&t.sub_b, Mark::default()).wait()?;
                            handle.remove(&x.value, Removal::Discard).wait()?;
                        }
                        2 => {
                            let x = handle.insert(&t.q.input(), Mark::default()).wait()?;
                            handle.remove(&x.value, Removal::Drain).wait()?;
                        }
                        3 => {
                            let w = handle
                                .insert_async(
                                    &t.sub_b,
                                    AsyncMark::default(),
                                    Queue::blocks(4),
                                    &exec,
                                )
                                .wait()?;
                            handle.remove_async(&w.value, Removal::Drain).wait()?;
                        }
                        _ => {
                            let (f, _) = checker_fragment();
                            let e = handle.attach(&t.q, f, TeePolicy::Lockstep).wait()?;
                            handle.detach(&e.value).wait()?;
                        }
                    }
                    Ok(())
                })();
                match r {
                    Ok(()) => applied += 1,
                    Err(EditError::Closed) | Err(EditError::Gone) => break,
                    Err(e) => panic!("round {round}: unexpected {e:?}"),
                }
            }
            let _ = applied;
            closer.join().unwrap();
            let mut report = wait(t.running);
            report.take(t.sink).unwrap().seen.assert_is(0..n, "sink");
        }
    });
}

#[test]
fn edits_racing_abort_report_closed_or_gone() {
    within(|| {
        let rounds = scaled(40);
        let rt = Runtime::new();
        for round in 0..rounds {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let a = g.add(Mark::default());
            let e_in = g.connect(inlet, a);
            let q = g.queue(a, Queue::blocks(8));
            let b = g.add(Mark::default());
            let sub_b = g.subscribe(q, b);
            let sink = g.add(SeqCheck::default());
            g.connect(b, sink);
            let mut running = g.start(&rt).unwrap();
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let by_stop = round % 2 == 0;
            let h2 = handle.clone();
            let aborter = thread::spawn(move || {
                for i in 0..scaled(5_000) {
                    if tx.push(i).is_err() {
                        return;
                    }
                }
                if by_stop {
                    let _ = h2.stop(Stop::Abort(Reason::msg("stop"))).wait();
                } else {
                    tx.abort(Reason::msg("abort"));
                }
            });
            loop {
                let r: Result<(), EditError> = (|| {
                    let x = handle.insert(&e_in, Mark::default()).wait()?;
                    let y = handle.insert(&sub_b, Mark::default()).wait()?;
                    handle.remove(&x.value, Removal::Drain).wait()?;
                    handle.remove(&y.value, Removal::Discard).wait()?;
                    Ok(())
                })();
                match r {
                    Ok(()) => {}
                    Err(EditError::Closed) | Err(EditError::Gone) => break,
                    Err(e) => panic!("round {round}: unexpected {e:?}"),
                }
            }
            aborter.join().unwrap();
            match within(move || running.wait()) {
                Err(FlowError::Aborted(_)) => {}
                other => panic!("round {round}: expected an abort, got {other:?}"),
            }
        }
    });
}

#[test]
fn stop_drain_takes_the_segment_from_an_idle_inlet_and_delivers_everything() {
    within(|| {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let a = g.add(Mark::default());
        g.connect(inlet, a);
        let q = g.queue(a, Queue::blocks(4));
        let sink = g.add(SeqCheck::default());
        g.subscribe(q, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        let (idle_tx, idle) = mpsc::channel();
        let (go, go_rx) = mpsc::channel::<()>();
        let pusher = thread::spawn(move || {
            for i in 0..100 {
                tx.push(i).unwrap();
            }
            idle_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            // After the stop.
            let err = tx.push(100).unwrap_err();
            assert!(matches!(err.reason, FlowError::Closed), "{:?}", err.reason);
        });
        idle.recv_timeout(HANG).unwrap();
        let stopped = handle.stop(Stop::Drain).wait().unwrap();
        assert_eq!(stopped.switch_seq, 0);
        assert!(handle.is_finished());
        go.send(()).unwrap();
        pusher.join().unwrap();
        let mut report = wait(running);
        let s = report.take(sink).unwrap();
        s.seen.assert_is(0..100, "sink");
        assert_eq!(s.finishes, 1);
        assert_eq!(report.take(a).unwrap().finishes, 1);
    });
}

#[test]
fn stop_abort_ends_the_graph_with_aborted() {
    within(|| {
        let t = pipe_graph(&Runtime::new(), Queue::blocks(4));
        t.pusher.push_idle(0..50);
        let r = t.handle.stop(Stop::Abort(Reason::msg("enough"))).wait();
        assert!(r.is_ok(), "{r:?}");
        match within(move || t.running.wait()) {
            Err(FlowError::Aborted(reason)) => assert!(reason.to_string().contains("enough")),
            other => panic!("expected an abort, got {other:?}"),
        }
    });
}

// ===================================================================================== Tokio

#[cfg(feature = "tokio")]
#[test]
fn tokio_edits_while_the_inlet_task_idles() {
    use datastream_rs::flow::Tokio;
    let rt = tokio_rt(2);
    let runtime = Runtime::new().with(Runtime::DEFAULT, Tokio::new(rt.handle().clone()));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let a = g.add(Mark::default());
    let e_in = g.connect(inlet, a);
    let q = g.queue(a, Queue::blocks(8));
    let b = g.add(Mark::default());
    let sub_b = g.subscribe(q, b);
    let sink = g.add(SeqCheck::default());
    g.connect(b, sink);
    let mut running = g.start(&runtime).unwrap();
    let handle = running.handle();
    let mut tx = running.inlet(inlet);
    let (idle_tx, idle) = mpsc::channel();
    let (go, go_rx) = tokio::sync::oneshot::channel::<()>();
    let task = rt.spawn(async move {
        for i in 0..1000 {
            tx.send(i).await.unwrap();
        }
        idle_tx.send(()).unwrap();
        // Parked here, the inlet keeps its segment's bias.
        go_rx.await.unwrap();
        for i in 1000..2000 {
            tx.send(i).await.unwrap();
        }
        tx.close_async().await.unwrap();
    });
    idle.recv_timeout(HANG).unwrap();
    let x = within({
        let handle = handle.clone();
        move || handle.insert(&e_in, Mark::default()).wait().unwrap()
    });
    assert_eq!(x.switch_seq, 1000);
    // b's pipe (a Tokio task) idles waiting for input; the edit is awaited on Tokio.
    let y = rt
        .block_on(async {
            tokio::time::timeout(HANG, handle.insert(&sub_b, Mark::default())).await
        })
        .unwrap()
        .unwrap();
    go.send(()).unwrap();
    rt.block_on(task).unwrap();
    let mut report = wait(running);
    report.take(sink).unwrap().seen.assert_is(0..2000, "sink");
    report
        .take(x.value)
        .unwrap()
        .seen
        .assert_is(1000..2000, "x");
    let s = y.switch_seq;
    report.take(y.value).unwrap().seen.assert_is(s..2000, "y");
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_insert_and_insert_async_under_load() {
    use datastream_rs::flow::Tokio;
    let rt = tokio_rt(3);
    let runtime = Runtime::new().with(Runtime::DEFAULT, Tokio::new(rt.handle().clone()));
    let exec = runtime.default_executor();
    let n = scaled(200_000);
    let t = pipe_graph(&runtime, Queue::blocks(32));
    t.pusher.push(0..n);
    t.pusher.reached(n / 8);
    let h = t.handle.insert(&t.sub_b, Mark::default()).wait().unwrap();
    let f = t.handle.insert(&t.e_b, Mark::default()).wait().unwrap();
    let w = t
        .handle
        .insert_async(&t.sub_b, AsyncMark::default(), Queue::blocks(8), &exec)
        .wait()
        .unwrap();
    t.pusher.reached(n / 4);
    // Awaited on the runtime (IntoFuture), while the async node runs on it.
    let handle = t.handle.clone();
    let wv = w.value;
    let r = rt
        .block_on(async move {
            tokio::time::timeout(HANG, handle.remove_async(&wv, Removal::Drain)).await
        })
        .unwrap()
        .unwrap();
    r.value
        .seen
        .assert_is(w.switch_seq..r.switch_seq, "async node");
    let rf = t.handle.remove(&f.value, Removal::Drain).wait().unwrap();
    rf.value
        .seen
        .assert_is(f.switch_seq..rf.switch_seq, "fused node");
    t.pusher.idle();
    let mut report = within(move || t.finish(n));
    let s = h.switch_seq;
    report
        .take(h.value)
        .unwrap()
        .seen
        .assert_is(s..n, "head node");
}

// ===================================================================================== stress

/// Every edit kind, back to back from one editor thread, while an inlet pushes as fast as it
/// can into `inlet -> s0 -> q -> {b -> sink_b, c}`: fused (between b and sink_b), head (before
/// b), queue input (before q, on the inline segment), inline root (before s0), tap (attach /
/// detach a fragment on q) and handoff (insert_async / remove_async before c). About 2 s in
/// release builds. Every range must check out: 0 violations.
#[test]
fn stress_every_edit_kind_under_load() {
    within(|| {
        let budget = if cfg!(debug_assertions) {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(2)
        };
        let rt = Runtime::new();
        let exec = rt.default_executor();
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let s0 = g.add(Mark::default());
        let e_root = g.connect(inlet, s0);
        let q = g.queue(s0, Queue::blocks(64).spare(4));
        let b = g.add(Mark::default());
        let sub_b = g.subscribe(q, b);
        let sink_b = g.add(SeqCheck::default());
        let e_b = g.connect(b, sink_b);
        let c = g.add(SeqCheck::default());
        let sub_c = g.subscribe(q, c);
        let mut running = g.start(&rt).unwrap();
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let pusher = thread::spawn(move || {
            let mut i = 0u64;
            while !stop2.load(Relaxed) {
                tx.push(i).unwrap();
                i += 1;
            }
            tx.close().unwrap();
            i
        });

        let q_in = q.input();
        let mut violations = Vec::new();
        let mut edits = [0u64; 6];
        let mut taps = Vec::new();
        let t0 = Instant::now();
        let mut i = 0u64;
        while t0.elapsed() < budget {
            let how = if i.is_multiple_of(3) {
                Removal::Discard
            } else {
                Removal::Drain
            };
            let kind = (i % 6) as usize;
            let (name, ok) = match kind {
                0..=3 => {
                    let at = [&e_b, &sub_b, &q_in, &e_root][kind];
                    let x = handle.insert(at, Mark::default()).wait().unwrap();
                    let r = handle.remove(&x.value, how).wait().unwrap();
                    let fin = r.value.finishes == u32::from(how == Removal::Drain);
                    (
                        ["fused", "head", "queue-input", "root"][kind],
                        r.value.seen.is(x.switch_seq..r.switch_seq) && fin,
                    )
                }
                4 => {
                    let (f, check) = checker_fragment();
                    let e = handle.attach(&q, f, TeePolicy::Lockstep).wait().unwrap();
                    let d = handle.detach(&e.value).wait().unwrap();
                    taps.push((check, e.switch_seq..d.switch_seq));
                    ("tap", true)
                }
                _ => {
                    let w = handle
                        .insert_async(&sub_c, AsyncMark::default(), Queue::blocks(16), &exec)
                        .wait()
                        .unwrap();
                    let r = handle.remove_async(&w.value, how).wait().unwrap();
                    let fin = r.value.finishes == u32::from(how == Removal::Drain);
                    (
                        "handoff",
                        r.value.seen.is(w.switch_seq..r.switch_seq) && fin,
                    )
                }
            };
            edits[kind] += 1;
            if !ok {
                violations.push(format!("edit {i} ({name})"));
            }
            i += 1;
        }
        stop.store(true, Relaxed);
        let n = pusher.join().unwrap();
        let mut report = wait(running);
        for (what, seen) in [
            ("sink_b", report.take(sink_b).unwrap().seen),
            ("c", report.take(c).unwrap().seen),
            ("s0", report.take(s0).unwrap().seen),
            ("b", report.take(b).unwrap().seen),
        ] {
            if !seen.is(0..n) {
                violations.push(format!("{what}: {seen:?}, expected 0..{n}"));
            }
        }
        for (check, r) in taps {
            let t = report.take(check).unwrap();
            if !t.seen.is(r.clone()) || t.finishes != 1 {
                violations.push(format!("tap: {:?}, expected {r:?}", t.seen));
            }
        }
        if report.queue(q).unwrap().peak_blocks > 64 {
            violations.push("G5: q over its mark".into());
        }
        eprintln!(
            "stress: blocks={n} edits fused={} head={} queue-input={} root={} tap={} handoff={} violations={}",
            edits[0], edits[1], edits[2], edits[3], edits[4], edits[5], violations.len()
        );
        assert!(violations.is_empty(), "{violations:#?}");
    });
}

// ============================================================ adversarial-review regressions

/// Regression tests for the adversarial review of the runtime-edit protocol and the inlet:
/// each test names its finding (`AC-n`, `Mn`, `FA-n`) and fails without that finding's fix,
/// or (`Sn`) pins down a property the review checked and found sound. Waits are bounded and
/// only guard against hangs (a hang is what several of the defects produced); where an async
/// waiter must be parked before the trigger, the test polls it by hand with a waker that
/// records wakes, so the interleaving is deterministic.
#[cfg(feature = "tokio")]
mod review_fixes {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::future::Future;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::pin::pin;
    use std::sync::atomic::{
        AtomicBool, AtomicIsize, AtomicU64, AtomicU8, AtomicUsize,
        Ordering::{Acquire, Relaxed, Release, SeqCst},
    };
    use std::sync::{mpsc, Arc, Barrier};
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use datastream_rs::flow::{
        AsyncEmitter, AsyncProcessor, ByteLen, Caps, EditError, Emitter, ExecRef, Executor,
        FlowError, Fragment, Graph, Hwm, Inlet, Input, Outlet, Pipe, Processor, Queue, Reason,
        Removal, RunningGraph, Runtime, SharedBlock, SpawnError, Step, Stop, TeePolicy, Tokio,
        TryPushError,
    };

    // ------------------------------------------------------------------------------- helpers

    /// Counts live heap bytes, only while [`COUNTING`] is set (in a child process that runs a
    /// single measuring test: see [`run_child`]); otherwise it costs one relaxed load.
    struct CountingAlloc;
    static COUNTING: AtomicBool = AtomicBool::new(false);
    static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);

    fn count(delta: isize) {
        if COUNTING.load(Relaxed) {
            LIVE_BYTES.fetch_add(delta, Relaxed);
        }
    }

    // SAFETY: forwards every call to the system allocator unchanged; only counts sizes.
    unsafe impl GlobalAlloc for CountingAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            // SAFETY: forwarded with the caller's layout.
            let p = unsafe { System.alloc(layout) };
            if !p.is_null() {
                count(layout.size() as isize);
            }
            p
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            // SAFETY: forwarded with the caller's layout.
            let p = unsafe { System.alloc_zeroed(layout) };
            if !p.is_null() {
                count(layout.size() as isize);
            }
            p
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: forwarded; `ptr` came from this allocator (i.e. `System`) with `layout`.
            unsafe { System.dealloc(ptr, layout) };
            count(-(layout.size() as isize));
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            // SAFETY: forwarded; `ptr` came from `System` with `layout`.
            let p = unsafe { System.realloc(ptr, layout, new_size) };
            if !p.is_null() {
                count(new_size as isize - layout.size() as isize);
            }
            p
        }
    }

    #[global_allocator]
    static GLOBAL: CountingAlloc = CountingAlloc;

    /// Runs `f` on a helper thread; `None` if it did not finish within `secs` (the thread is
    /// left behind: a hang is the defect being caught).
    fn try_within<T: Send + 'static>(
        secs: u64,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let r = catch_unwind(AssertUnwindSafe(f));
            let _ = tx.send(r);
        });
        match rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK)) {
            Ok(Ok(v)) => Some(v),
            // A failed assertion inside `f`: fail the test with it.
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

    /// A waker that records that it was woken.
    #[derive(Default)]
    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Release);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Release);
        }
    }
    fn flag_waker() -> (Arc<Flag>, Waker) {
        let f = Arc::new(Flag::default());
        let w = Waker::from(Arc::clone(&f));
        (f, w)
    }

    fn tokio_rt(workers: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Re-runs this test binary on the ignored test `test` (a path inside this module), alone
    /// in a process of its own with `env` set, and fails with the tail of its stderr unless it
    /// succeeded. For what cannot share a process: a stack overflow aborts the whole process,
    /// and a heap measurement needs nothing else allocating.
    fn run_child(test: &str, env: &str, secs: u64) {
        use std::io::Read;
        use std::process::{Command, Stdio};
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("review_fixes::{test}"),
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(env, "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = child.stdout.take().unwrap();
        let mut err = child.stderr.take().unwrap();
        let out_reader = thread::spawn(move || {
            let mut s = String::new();
            let _ = out.read_to_string(&mut s);
            s
        });
        let err_reader = thread::spawn(move || {
            let mut s = String::new();
            let _ = err.read_to_string(&mut s);
            s
        });
        // Hang guard only: the child's exit status is the result.
        let t0 = Instant::now();
        let status = loop {
            if let Some(s) = child.try_wait().unwrap() {
                break Some(s);
            }
            if t0.elapsed() > Duration::from_secs(secs * crate::MIRI_SLACK) {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            thread::sleep(Duration::from_millis(5));
        };
        let stdout = out_reader.join().unwrap();
        let stderr = err_reader.join().unwrap();
        let tail = |s: &str| {
            let lines: Vec<&str> = s.lines().collect();
            lines[lines.len().saturating_sub(8)..].join("\n")
        };
        match status {
            Some(s) if s.success() && stdout.contains("1 passed") => {
                eprint!("{stderr}");
            }
            Some(s) => panic!(
                "child test {test} failed ({s}):\n{}\n{}",
                tail(&stdout),
                tail(&stderr)
            ),
            None => panic!(
                "child test {test} did not finish in {secs} s:\n{}",
                tail(&stderr)
            ),
        }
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

    /// Passes blocks on, recording what it saw.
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

    /// Emits each input three times.
    struct Triplicate;
    impl Processor for Triplicate {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            let v = *input;
            out.emit(v);
            out.emit(v);
            out.emit(v);
        }
    }

    struct AsyncPass;
    impl AsyncProcessor for AsyncPass {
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

    /// An async forwarder whose `finish` (a draining `remove_async`) waits for a signal.
    struct GatedFinish {
        entered: Arc<AtomicBool>,
        gate: Option<tokio::sync::oneshot::Receiver<()>>,
    }
    impl AsyncProcessor for GatedFinish {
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
        async fn finish(&mut self, _: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
            self.entered.store(true, Release);
            if let Some(g) = self.gate.take() {
                let _ = g.await;
            }
            Ok(())
        }
    }

    /// One thread per pipe, parked with no timeout between polls; wake batch 1 as `Pipe`
    /// requires of such an executor.
    struct NoTimeout;
    impl Executor for NoTimeout {
        fn caps(&self) -> Caps {
            Caps {
                may_block: true,
                reactor: None,
            }
        }
        fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
            pipe.set_wake_batch(1);
            thread::Builder::new()
                .name("test:no-timeout".into())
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

    /// An executor that refuses every pipe.
    struct Refuse;
    impl Executor for Refuse {
        fn caps(&self) -> Caps {
            Caps::default()
        }
        fn spawn(&self, _pipe: Pipe) -> Result<(), SpawnError> {
            Err(SpawnError("refused".into()))
        }
    }

    // ---------------------------------------------------------------------------------- AC-1
    //
    // AC-1: `GraphHandle::stop` did not wake an async producer parked on an inlet: its waker
    // sat on the full queue's producer slot, which `seal` disarmed without waking, and with
    // `Stop::Drain` the stop caller overwrote it with its own. On an executor without a park
    // timeout (Tokio) the producer task never ran again.

    /// `inlet -> queue(2) -> outlet` with the queue full (the outlet does not read) and
    /// `poll_ready` left Pending with a recording waker.
    fn parked_async_producer() -> (RunningGraph, Inlet<u64>, Outlet<u64>, Arc<Flag>, Waker) {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(2));
        let out = g.outlet(q);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let rx = running.outlet(out);
        let mut n = 0;
        loop {
            match tx.try_push(SharedBlock::new(n)) {
                Ok(()) => n += 1,
                Err(TryPushError::Full(_)) => break,
                Err(TryPushError::Closed(c)) => panic!("closed: {:?}", c.reason),
            }
            assert!(n < 100);
        }
        let (flag, waker) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(tx.poll_ready(&mut cx).is_pending(), "the queue is full");
        assert!(!flag.0.load(Acquire));
        (running, tx, rx, flag, waker)
    }

    #[test]
    fn ac1_stop_abort_wakes_a_producer_parked_in_poll_ready() {
        within(20, || {
            let (running, mut tx, rx, flag, waker) = parked_async_producer();
            let h = running.handle();
            let _stop = h.stop(Stop::Abort(Reason::msg("test stop")));
            assert!(
                flag.0.load(Acquire),
                "stop(Abort) did not wake the task parked in Inlet::poll_ready"
            );
            let mut cx = Context::from_waker(&waker);
            let after = tx.poll_ready(&mut cx);
            assert!(
                matches!(after, Poll::Ready(Err(FlowError::Aborted(_)))),
                "{after:?}"
            );
            drop(rx);
            drop(tx);
        });
    }

    #[test]
    fn ac1_stop_drain_wakes_a_producer_parked_in_poll_ready() {
        within(20, || {
            let (running, mut tx, rx, flag, waker) = parked_async_producer();
            let h = running.handle();
            let _stop = h.stop(Stop::Drain);
            assert!(
                flag.0.load(Acquire),
                "stop(Drain) did not wake the task parked in Inlet::poll_ready"
            );
            let mut cx = Context::from_waker(&waker);
            let after = tx.poll_ready(&mut cx);
            assert!(after.is_ready(), "{after:?}");
            drop(rx);
            drop(tx);
        });
    }

    /// End to end on Tokio: a task awaiting `send` on a full queue finishes after
    /// `stop(Abort)`. The task reports when its `send` first returned Pending, so it is parked
    /// before the stop.
    #[test]
    fn ac1_tokio_send_after_stop_abort_completes() {
        let rt = tokio_rt(2);
        let (running, mut tx, rx, _flag, _waker) = parked_async_producer();
        let h = running.handle();
        let parked = Arc::new(AtomicBool::new(false));
        let p2 = Arc::clone(&parked);
        let task = rt.spawn(async move {
            let mut send = pin!(tx.send(1000));
            std::future::poll_fn(|cx| {
                let p = send.as_mut().poll(cx);
                if p.is_pending() {
                    p2.store(true, Release);
                }
                p
            })
            .await
            .map_err(|c| c.reason)
        });
        wait_until("the task to park in send", || parked.load(Acquire));
        let _stop = h.stop(Stop::Abort(Reason::msg("test stop")));
        let done = rt.block_on(async { tokio::time::timeout(Duration::from_secs(10), task).await });
        drop(rx);
        let r = done
            .expect("the task awaiting Inlet::send never completed after stop(Abort)")
            .unwrap();
        assert!(matches!(r, Err(FlowError::Aborted(_))), "{r:?}");
    }

    // --------------------------------------------------------------------------------- AC-10
    //
    // AC-10: `close` returned `Ok` after a concurrent `stop(Abort)` dropped the blocks its
    // `finish` had left in a stash: the stop made the drain wait end, and the close took that
    // for a drained stash.

    #[test]
    fn ac10_close_async_reports_a_stop_that_dropped_its_stash() {
        within(20, || {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let tri = g.add(Triplicate);
            g.connect(inlet, tri);
            let q = g.queue(tri, Queue::blocks(2));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            let h = running.handle();
            // Two of the three copies fill the queue; the third stays in the leaf's stash.
            tx.push(7).unwrap();
            let (flag, waker) = flag_waker();
            let mut cx = Context::from_waker(&waker);
            let mut close = pin!(tx.close_async());
            assert!(
                close.as_mut().poll(&mut cx).is_pending(),
                "the stash cannot drain: nobody reads the queue"
            );
            let _stop = h.stop(Stop::Abort(Reason::msg("test stop")));
            assert!(flag.0.load(Acquire), "stop did not wake the closing task");
            let Poll::Ready(r) = close.as_mut().poll(&mut cx) else {
                panic!("close_async still pending after stop(Abort)");
            };
            assert!(
                matches!(r, Err(FlowError::Aborted(_))),
                "close_async reported {r:?} although the stop dropped its stashed block"
            );
            drop(rx);
            assert!(running.wait().is_err());
        });
    }

    // ---------------------------------------------------------------------------------- AC-5
    //
    // AC-5: `detach` of a subscriber while a `remove_async` in front of it was handing its input
    // back took the subscriber's current reader (the async node's output queue) and orphaned
    // the handback: the removal never resolved and the original reader's cursor held the
    // upstream queue for good. Now edits at that subscriber return `Busy` until the removal has
    // resolved.

    /// `inlet -> q -> check`, an async `GatedFinish` inserted in front of `check` and its
    /// draining removal started and parked in `finish`.
    #[allow(clippy::type_complexity)]
    fn pending_removal(
        runtime: &Runtime,
        before: u64,
    ) -> (
        RunningGraph,
        Inlet<u64>,
        datastream_rs::flow::GraphHandle,
        datastream_rs::flow::NodeRef<SeqCheck>,
        datastream_rs::flow::EdgeRef<u64>,
        datastream_rs::flow::Edit<GatedFinish>,
        tokio::sync::oneshot::Sender<()>,
        u64,
    ) {
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(16));
        let check = g.add(SeqCheck::default());
        let at = g.subscribe(q, check);
        let mut running = g.start(runtime).unwrap();
        let mut tx = running.inlet(inlet);
        let h = running.handle();
        let io = runtime.get("io").unwrap();
        for i in 0..before {
            tx.push(i).unwrap();
        }
        tx.flush();
        wait_until("the subscriber to see the first blocks", || {
            h.with_processor(&check, |c| c.seen.count).unwrap_or(0) == before
        });
        let entered = Arc::new(AtomicBool::new(false));
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        let p = h
            .insert_async(
                &at,
                GatedFinish {
                    entered: Arc::clone(&entered),
                    gate: Some(gate_rx),
                },
                Queue::blocks(16),
                &io,
            )
            .wait()
            .unwrap();
        for i in before..before + 5 {
            tx.push(i).unwrap();
        }
        tx.flush();
        wait_until(
            "the subscriber to see the blocks through the async node",
            || h.with_processor(&check, |c| c.seen.count).unwrap_or(0) == before + 5,
        );
        let removal = h.remove_async(&p.value, Removal::Drain);
        wait_until("the async node's finish to start", || entered.load(Acquire));
        (running, tx, h, check, at, removal, gate_tx, p.switch_seq)
    }

    #[test]
    fn ac5_detach_during_remove_async_is_busy_and_the_removal_resolves() {
        let rt = tokio_rt(2);
        let runtime = Runtime::new().with("io", Tokio::new(rt.handle().clone()));
        let (running, mut tx, h, _check, at, mut removal, gate, _) = pending_removal(&runtime, 8);
        // The subscriber is still being handed its input back: it cannot be detached yet.
        let detached = h.detach(&at).wait();
        assert!(
            matches!(detached, Err(EditError::Busy)),
            "detach during a pending remove_async: {detached:?}"
        );
        gate.send(()).unwrap();
        removal
            .wait_timeout(Duration::from_secs(10))
            .expect("the removal resolves");
        h.detach(&at)
            .wait()
            .expect("detach once the removal resolved");
        // Nobody reads q any more: pushing far past its mark ends with Cancelled.
        let pushed = within(10, move || {
            for i in 13..1000 {
                if let Err(c) = tx.push(i) {
                    return Some(c.reason);
                }
            }
            None
        });
        assert!(
            matches!(pushed, Some(FlowError::Cancelled(_))),
            "{pushed:?}"
        );
        let _ = within(10, move || running.wait().map(|_| ()));
    }

    // ---------------------------------------------------------------------------------- AC-6
    //
    // AC-6: an `insert` at the subscriber while a `remove_async` in front of it was pending
    // reported a `switch_seq` in the async node's output-queue numbering. Now it is `Busy`
    // until the removal resolves, and then reports `q`'s numbering.

    #[test]
    fn ac6_insert_during_remove_async_is_busy_then_numbers_in_the_subscribed_queue() {
        let rt = tokio_rt(2);
        let runtime = Runtime::new().with("io", Tokio::new(rt.handle().clone()));
        let (running, mut tx, h, check, at, mut removal, gate, switch) =
            pending_removal(&runtime, 10);
        assert_eq!(switch, 10);
        let busy = h.insert(&at, Mark::default()).wait();
        assert!(
            matches!(busy, Err(EditError::Busy)),
            "insert during a pending remove_async: {:?}",
            busy.map(|a| a.switch_seq)
        );
        gate.send(()).unwrap();
        removal
            .wait_timeout(Duration::from_secs(10))
            .expect("the removal resolves");
        let mark = h.insert(&at, Mark::default()).wait().unwrap();
        for i in 15..20 {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
        let mut report = within(20, move || running.wait()).expect("graph");
        let m = report.take(mark.value).unwrap();
        assert_eq!(
            m.seen.first,
            Some(mark.switch_seq),
            "insert at q's subscription reported switch_seq {} but the node's first block \
             was q's block {:?}",
            mark.switch_seq,
            m.seen.first
        );
        let c = report.take(check).unwrap();
        assert_eq!((c.seen.count, c.seen.breaks), (20, 0), "{:?}", c.seen);
    }

    // ---------------------------------------------------------------------------------- AC-7
    //
    // AC-7: detaching a lossy tap left its `Tee` spliced around the queue's leaf, and the next
    // lossy attach wrapped the dead tap: N attach + detach cycles nested N `Tee`s, every block
    // recursed N deep on the producer's thread, and the stack eventually overflowed (which
    // aborts the process). A stack overflow cannot be caught, so the scenario runs in a child
    // process (this test binary, re-run on the ignored child test).

    const AC7_CHILD: &str = "FLOW_TEST_AC7_CHILD";

    #[test]
    #[ignore = "child process of ac7_lossy_attach_detach_cycles_do_not_overflow_the_producer"]
    fn ac7_child_lossy_attach_detach_cycles() {
        if std::env::var_os(AC7_CHILD).is_none() {
            return;
        }
        let cycles: usize = if cfg!(miri) {
            // Miri: interpreted edits are slow, and it has no guard pages (the overflow is not
            // observable there); 200 cycles still cover the tap's splice-out path.
            200
        } else if cfg!(debug_assertions) {
            5_000
        } else {
            20_000
        };
        let rt = tokio_rt(2);
        let runtime = Runtime::new().with("io", Tokio::new(rt.handle().clone()));
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(64));
        let check = g.add(SeqCheck::default());
        g.subscribe(q, check);
        g.place(check, "io");
        let mut running = g.start(&runtime).unwrap();
        let tx = running.inlet(inlet);
        let h = running.handle();
        for _ in 0..cycles {
            let mut f = Fragment::<u64>::new();
            let c = f.add(SeqCheck::default());
            let e = f.entry();
            f.connect(e, c);
            f.place(c, "io");
            let tap = TeePolicy::Lossy {
                capacity: Hwm::Blocks(4),
            };
            let edge = h.attach(&q, f, tap).wait().unwrap().value;
            h.detach(&edge).wait().unwrap();
        }
        // A small stack: 5000 nested taps overflowed 256 KiB (and 20000 a 2 MiB thread).
        let n = 1_000u64;
        let producer = thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut tx = tx;
                for i in 0..n {
                    tx.push(i).unwrap();
                }
                tx.close().unwrap();
            })
            .unwrap();
        producer.join().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(check).unwrap().seen.count, n);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_AC7_CHILD=1"
    )]
    fn ac7_lossy_attach_detach_cycles_do_not_overflow_the_producer() {
        run_child("ac7_child_lossy_attach_detach_cycles", AC7_CHILD, 120);
    }

    // ---------------------------------------------------------------------------------- AC-9
    //
    // AC-9: the editors waiting for a segment were counted in an 8-bit field of the segment's
    // flags word; 256 concurrent editors (threads blocked in `with_processor` on one segment)
    // overflowed it into the head-op and held bits. Editors now queue on a per-segment mutex
    // first, so at most one is ever counted (and a debug assertion guards the field).

    #[test]
    fn ac9_hundreds_of_concurrent_editors_on_one_segment() {
        within(120, || {
            const EDITORS: usize = 300;
            const N: u64 = 5_000;
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let m = g.add(Mark::default());
            g.subscribe(q, m);
            let sink = g.add(SeqCheck::default());
            g.connect(m, sink);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let producer = thread::spawn(move || {
                for i in 0..N {
                    tx.push(i).unwrap();
                }
                tx
            });
            let started = Arc::new(Barrier::new(EDITORS));
            let asked = Arc::new(AtomicUsize::new(0));
            let editors: Vec<_> = (0..EDITORS)
                .map(|_| {
                    let (h, started, asked) = (h.clone(), Arc::clone(&started), Arc::clone(&asked));
                    thread::Builder::new()
                        .stack_size(256 << 10)
                        .spawn(move || {
                            started.wait();
                            asked.fetch_add(1, SeqCst);
                            h.with_processor(&m, |p| {
                                // The first editor in holds the segment until every other one
                                // has asked for it, so they all wait at once (the sleep only
                                // makes that likely; the test passes either way when fixed).
                                if asked.load(SeqCst) < EDITORS {
                                    while asked.load(SeqCst) < EDITORS {
                                        thread::yield_now();
                                    }
                                    thread::sleep(Duration::from_millis(50));
                                }
                                p.seen.count
                            })
                        })
                        .unwrap()
                })
                .collect();
            let mut last = 0;
            for e in editors {
                let seen = e.join().unwrap().expect("with_processor");
                last = last.max(seen);
            }
            assert!(last <= N);
            let tx = producer.join().unwrap();
            tx.close().unwrap();
            let mut report = running.wait().expect("the graph ends normally");
            let s = report.take(sink).unwrap().seen;
            assert_eq!((s.count, s.breaks), (N, 0), "{s:?}");
        });
    }

    // --------------------------------------------------------------------------------- AC-12
    //
    // AC-12: a `with_processor` closure that pushed on an inlet feeding the same (inline)
    // segment waited for the edit it was running in: a silent self-deadlock. It now panics
    // with a message saying so.

    #[test]
    fn ac12_pushing_on_its_own_inlet_from_with_processor_panics_instead_of_hanging() {
        within(20, || {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let m = g.add(Mark::default());
            g.connect(inlet, m); // inline: `m` runs on the producer's thread
            let q = g.queue(m, Queue::blocks(16));
            let sink = g.add(SeqCheck::default());
            g.subscribe(q, sink);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            tx.push(0).unwrap();
            let r = catch_unwind(AssertUnwindSafe(|| {
                h.with_processor(&m, |_| tx.push(1).map_err(|c| c.reason))
            }));
            let payload = r.expect_err("the push from inside the edit panics");
            let msg = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            assert!(msg.contains("inside an edit"), "{msg}");
            // The inlet and the segment are still usable.
            tx.push(1).unwrap();
            tx.close().unwrap();
            let mut report = running.wait().unwrap();
            let s = report.take(sink).unwrap().seen;
            assert_eq!((s.count, s.breaks), (2, 0), "{s:?}");
        });
    }

    // ---------------------------------------------------------------------------- edit storms
    //
    // Edits racing a trickling producer on executors WITHOUT a park timeout (a thread executor
    // that parks with no timeout, and Tokio), so that a lost wakeup anywhere in an edit path
    // (cursor handoff, handback, runtime subscribe, lossy tap) is a hang instead of a 1 ms
    // delay. Kind 3 (lossy attach + detach) used to overflow the stack (AC-7); kind 1 covers
    // the handback's wait-mode switch (AC-11).

    /// A sink that publishes how many blocks it saw (so the producer can wait for all of them).
    struct CountCheck {
        seen: Seen,
        count: Arc<AtomicU64>,
    }
    impl Processor for CountCheck {
        type In = u64;
        type Out = ();
        fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            self.seen.see(*input);
            self.count.store(self.seen.count, Release);
        }
    }

    #[derive(Default)]
    struct AsyncFwd {
        seen: Seen,
    }
    impl AsyncProcessor for AsyncFwd {
        type In = u64;
        type Out = u64;
        async fn process(
            &mut self,
            input: Input<'_, u64>,
            out: &mut AsyncEmitter<u64>,
        ) -> Result<(), Reason> {
            self.seen.see(*input);
            out.forward(input);
            Ok(())
        }
    }

    fn edit_storm(rt: Runtime, exec: &'static str, n: u64) {
        const KINDS: [u64; 4] = [0, 1, 2, 3];
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(8).spare(4));
        let count = Arc::new(AtomicU64::new(0));
        let check = g.add(CountCheck {
            seen: Seen::default(),
            count: Arc::clone(&count),
        });
        let at = g.subscribe(q, check);
        g.place(check, exec);
        let mut running = g.start(&rt).unwrap();
        let mut tx = running.inlet(inlet);
        let h = running.handle();
        let on = rt.get(exec).unwrap();
        let stop = Arc::new(AtomicBool::new(false));

        let c2 = Arc::clone(&count);
        let producer = thread::spawn(move || {
            for i in 0..n {
                tx.push(i).unwrap();
                // Trickle now and then: the consumer parks between blocks.
                if i % 97 == 0 {
                    for _ in 0..200 {
                        std::hint::spin_loop();
                    }
                    thread::yield_now();
                }
            }
            // The last push may have left its block in the leaf's stash (a full queue). Drain
            // it with `poll_ready`, parked with no timeout (a lost producer wakeup hangs
            // here), then wait (bounded) until every block arrived, and close.
            let waker = Waker::from(Arc::new(Unpark(thread::current())));
            let mut cx = Context::from_waker(&waker);
            loop {
                match tx.poll_ready(&mut cx) {
                    Poll::Ready(r) => break r.map_err(|_| u64::MAX - 1)?,
                    Poll::Pending => thread::park(),
                }
            }
            let t0 = Instant::now();
            while c2.load(Acquire) < n {
                if t0.elapsed() > Duration::from_secs(20 * crate::MIRI_SLACK) {
                    return Err(c2.load(Acquire));
                }
                thread::yield_now();
            }
            tx.close().map_err(|_| u64::MAX)?;
            Ok(())
        });

        let editor = {
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut k = 0u64;
                let mut fails = Vec::new();
                while !stop.load(Acquire) {
                    let r: Result<(), EditError> = (|| {
                        match KINDS[(k % KINDS.len() as u64) as usize] {
                            0 => {
                                let m = h.insert(&at, Mark::default()).wait()?.value;
                                h.remove(&m, Removal::Drain).wait()?;
                            }
                            1 => {
                                let a = h
                                    .insert_async(&at, AsyncFwd::default(), Queue::blocks(8), &on)
                                    .wait()?
                                    .value;
                                h.remove_async(&a, Removal::Drain).wait()?;
                            }
                            2 => {
                                let mut f = Fragment::<u64>::new();
                                let c = f.add(SeqCheck::default());
                                let e = f.entry();
                                f.connect(e, c);
                                f.place(c, exec);
                                let edge = h.attach(&q, f, TeePolicy::Lockstep).wait()?.value;
                                h.detach(&edge).wait()?;
                            }
                            _ => {
                                let mut f = Fragment::<u64>::new();
                                let c = f.add(SeqCheck::default());
                                let e = f.entry();
                                f.connect(e, c);
                                f.place(c, exec);
                                let tap = TeePolicy::Lossy {
                                    capacity: Hwm::Blocks(16),
                                };
                                let edge = h.attach(&q, f, tap).wait()?.value;
                                h.detach(&edge).wait()?;
                            }
                        }
                        Ok(())
                    })();
                    if let Err(e) = r {
                        if !matches!(e, EditError::Closed | EditError::Gone) {
                            fails.push((k, e));
                        }
                    }
                    k += 1;
                }
                (k, fails)
            })
        };
        let produced = within(60, move || producer.join().unwrap());
        stop.store(true, Release);
        let (edits, fails) = editor.join().unwrap();
        eprintln!("storm on {exec}: {n} blocks, {edits} edits");
        assert!(
            produced.is_ok(),
            "lost wakeup: the checker saw {produced:?} of {n} blocks and stalled ({edits} edits)"
        );
        assert!(fails.is_empty(), "edit failures: {fails:?}");
        let mut report = within(20, move || running.wait()).expect("graph");
        let c = report.take(check).unwrap();
        assert_eq!(c.seen.count, n);
        assert_eq!(c.seen.breaks, 0, "loss, duplicate or reorder: {:?}", c.seen);
        assert!(edits > 4, "too few edits ran: {edits}");
    }

    fn storm_len() -> u64 {
        if cfg!(debug_assertions) {
            20_000
        } else {
            200_000
        }
    }

    #[test]
    fn storm_edits_on_a_no_timeout_thread_executor() {
        edit_storm(Runtime::new().with("nt", NoTimeout), "nt", storm_len());
    }

    #[test]
    fn storm_edits_on_tokio() {
        let rt = tokio_rt(3);
        let runtime = Runtime::new().with("io", Tokio::new(rt.handle().clone()));
        // Miri: interpreted Tokio is slow; a shorter storm still races every edit kind.
        let n = if cfg!(miri) { 4_000 } else { storm_len() };
        edit_storm(runtime, "io", n);
    }

    // ------------------------------------------------------------------------------------ M2
    //
    // M2: a `remove_async` handback whose subscriber died before taking it stayed in the
    // handback queue's slot for good: the edit never resolved, and the original reader's live
    // cursor kept the upstream producer from being cancelled. Now the handback is taken back
    // and released: the edit resolves (`Closed`) and the producer learns its stream ended.

    /// Forwards every block; its `finish` emits `u64::MAX`.
    struct Poisoner;
    impl AsyncProcessor for Poisoner {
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
        async fn finish(&mut self, out: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
            out.emit(u64::MAX);
            Ok(())
        }
    }

    /// Counts blocks; panics on `u64::MAX`.
    #[derive(Default)]
    struct DiesOnMax(u64);
    impl Processor for DiesOnMax {
        type In = u64;
        type Out = ();
        fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            assert_ne!(
                *input,
                u64::MAX,
                "subscriber died before taking the handback"
            );
            self.0 += 1;
        }
    }

    #[test]
    fn m2_handback_to_a_dead_subscriber_is_resolved_and_released() {
        within(30, || {
            let rt = Runtime::new();
            let exec = rt.default_executor();
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(8));
            let b = g.add(DiesOnMax::default());
            let sub_b = g.subscribe(q, b);
            let mut running = g.start(&rt).expect("valid graph");
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let w = handle
                .insert_async(&sub_b, Poisoner, Queue::blocks(8), &exec)
                .wait()
                .unwrap();
            for i in 0..10 {
                tx.push(i).unwrap();
            }
            let mut edit = handle.remove_async(&w.value, Removal::Drain);
            let first = edit.wait_timeout(Duration::from_secs(10)).map(|_| ());
            assert!(
                matches!(first, Err(EditError::Closed)),
                "remove_async to a subscriber that died: {first:?}"
            );
            // The subscriber is dead: its original queue has no live subscriber, so the
            // producer is cancelled instead of filling the queue and waiting for good.
            let t0 = Instant::now();
            let mut i = 100u64;
            let end = loop {
                match tx.try_push(SharedBlock::new(i)) {
                    Ok(()) => i += 1,
                    Err(TryPushError::Closed(c)) => break c.reason,
                    Err(TryPushError::Full(_)) => {
                        assert!(
                            t0.elapsed() < Duration::from_secs(10),
                            "the producer was never cancelled: a cursor held by the stranded \
                             handback blocks it"
                        );
                        thread::yield_now();
                    }
                }
            };
            assert!(matches!(end, FlowError::Cancelled(_)), "{end:?}");
            drop(tx);
            assert!(running.wait().is_err(), "the subscriber panicked");
        });
    }

    // ------------------------------------------------------------------------------- M3 / M6
    //
    // M3: the topology never forgot a segment, so every runtime edit cycle (insert_async +
    // remove_async, attach + detach) kept its stage tree, queue writers and queues until the
    // graph ended. M6: a detached lossy tap stayed spliced around the queue's leaf with its
    // side queue. Finished segments are now pruned and detached taps taken out. Measured with
    // the counting allocator, in a child process that runs nothing else.

    const LEAK_CHILD: &str = "FLOW_TEST_LEAK_CHILD";

    /// Forwards every block.
    struct Fwd;
    impl AsyncProcessor for Fwd {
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

    #[derive(Default)]
    struct Count(u64);
    impl Processor for Count {
        type In = u64;
        type Out = ();
        fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    /// Live heap growth per call of `cycle`, after a warm-up, over `cycles` calls; waits
    /// (bounded) for the topology to forget what the cycles added before each reading.
    fn growth_per_cycle(
        cycles: usize,
        settled: impl Fn() -> bool,
        mut cycle: impl FnMut(),
    ) -> isize {
        for _ in 0..20 {
            cycle();
        }
        wait_until("the topology to forget finished segments", &settled);
        let before = LIVE_BYTES.load(SeqCst);
        for _ in 0..cycles {
            cycle();
        }
        wait_until("the topology to forget finished segments", &settled);
        (LIVE_BYTES.load(SeqCst) - before) / cycles as isize
    }

    #[test]
    #[ignore = "child process of m3_m6_edit_cycles_do_not_leak"]
    fn m3_m6_child_edit_cycles() {
        if std::env::var_os(LEAK_CHILD).is_none() {
            return;
        }
        COUNTING.store(true, SeqCst);
        let tokio = tokio_rt(2);
        let exec = ExecRef::new(Tokio::new(tokio.handle().clone()));
        // Every pipe on Tokio: no threads come and go between measurements.
        let rt = Runtime::new().with(Runtime::DEFAULT, Tokio::new(tokio.handle().clone()));
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(8).spare(2));
        let b = g.add(Count::default());
        let sub_b = g.subscribe(q, b);
        let mut running = g.start(&rt).expect("valid graph");
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        for i in 0..100 {
            tx.push(i).unwrap();
        }
        tx.flush();
        let base = handle.describe();
        // Miri: an interpreted edit cycle takes about a second; fewer cycles fit its time limit.
        let cycles = if cfg!(miri) { 80 } else { 200 };
        let settled = || {
            let t = handle.describe();
            t.nodes.len() == base.nodes.len()
                && t.queues.len() == base.queues.len()
                && t.edges.len() == base.edges.len()
        };
        let async_per_cycle = growth_per_cycle(cycles, settled, || {
            let w = handle
                .insert_async(&sub_b, Fwd, Queue::blocks(8), &exec)
                .wait()
                .unwrap();
            handle
                .remove_async(&w.value, Removal::Drain)
                .wait()
                .unwrap();
        });
        let attach_per_cycle = growth_per_cycle(cycles, settled, || {
            let mut f = Fragment::<u64>::new();
            let c = f.add(Count::default());
            let entry = f.entry();
            f.connect(entry, c);
            let e = handle.attach(&q, f, TeePolicy::Lockstep).wait().unwrap();
            handle.detach(&e.value).wait().unwrap();
        });
        let mut i = 0u64;
        let tap_per_cycle = growth_per_cycle(cycles, settled, || {
            let mut f = Fragment::<u64>::new();
            let c = f.add(Count::default());
            let entry = f.entry();
            f.connect(entry, c);
            let tee = TeePolicy::Lossy {
                capacity: Hwm::Bytes(64 << 10),
            };
            let e = handle.attach(&q, f, tee).wait().unwrap();
            handle.detach(&e.value).wait().unwrap();
            for _ in 0..20 {
                tx.push(i).unwrap();
                i += 1;
            }
        });
        eprintln!(
            "live heap growth per cycle: {async_per_cycle} B (insert_async + remove_async), \
             {attach_per_cycle} B (attach + detach), {tap_per_cycle} B (lossy attach + detach)"
        );
        tx.close().unwrap();
        drop(handle);
        running.wait().unwrap();
        drop(tokio);
        assert!(
            async_per_cycle < 256,
            "insert_async + remove_async leaks {async_per_cycle} bytes per cycle"
        );
        assert!(
            attach_per_cycle < 256,
            "attach + detach leaks {attach_per_cycle} bytes per cycle"
        );
        assert!(
            tap_per_cycle < 1024,
            "lossy attach + detach leaks {tap_per_cycle} bytes per cycle"
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_LEAK_CHILD=1"
    )]
    fn m3_m6_edit_cycles_do_not_leak() {
        run_child("m3_m6_child_edit_cycles", LEAK_CHILD, 120);
    }

    // ------------------------------------------------------------------------------------ S2
    //
    // S2 (sound): owned-run reclaim drops every item exactly once while subscribers join and
    // leave mid-run: lockstep fragments attached and detached, lossy taps attached and
    // detached, async stages inserted and removed at the only subscriber (cursor handoff and
    // handback), all under load.

    /// Records how often each item was dropped (0: leaked, 2+: dropped twice).
    struct DropLedger(Vec<AtomicU8>);
    impl DropLedger {
        fn new(n: usize) -> Arc<Self> {
            Arc::new(Self((0..n).map(|_| AtomicU8::new(0)).collect()))
        }
        fn check(&self) {
            let leaked = self.0.iter().filter(|c| c.load(SeqCst) == 0).count();
            let twice = self.0.iter().filter(|c| c.load(SeqCst) > 1).count();
            assert_eq!(
                (leaked, twice),
                (0, 0),
                "items leaked / dropped more than once"
            );
        }
    }

    struct Item {
        id: u64,
        ledger: Arc<DropLedger>,
    }
    impl Drop for Item {
        fn drop(&mut self) {
            self.ledger.0[self.id as usize].fetch_add(1, SeqCst);
        }
    }
    impl ByteLen for Item {
        fn byte_len(&self) -> usize {
            64
        }
    }

    struct PassItem;
    impl Processor for PassItem {
        type In = Item;
        type Out = Item;
        fn process(&mut self, input: Input<'_, Item>, out: &mut Emitter<'_, Item>) {
            out.forward(input);
        }
    }

    #[derive(Default)]
    struct SeqItem {
        next: u64,
    }
    impl Processor for SeqItem {
        type In = Item;
        type Out = ();
        fn process(&mut self, input: Input<'_, Item>, _: &mut Emitter<'_, ()>) {
            assert_eq!(input.id, self.next, "out of order");
            self.next += 1;
        }
    }

    #[derive(Default)]
    struct CountItem(u64);
    impl Processor for CountItem {
        type In = Item;
        type Out = ();
        fn process(&mut self, _: Input<'_, Item>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    struct FwdItem;
    impl AsyncProcessor for FwdItem {
        type In = Item;
        type Out = Item;
        async fn process(
            &mut self,
            input: Input<'_, Item>,
            out: &mut AsyncEmitter<Item>,
        ) -> Result<(), Reason> {
            if input.id.is_multiple_of(7) {
                YieldOnce(false).await;
            }
            out.forward(input);
            Ok(())
        }
    }

    /// Yields once (wakes itself), so the head polls the future again with the block held.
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

    #[test]
    fn s2_items_dropped_exactly_once_across_joins_leaves_and_handoffs() {
        let n: u64 = if cfg!(miri) {
            2_000 // Miri: interpreted pushes and edits are slow.
        } else if cfg!(debug_assertions) {
            10_000
        } else {
            30_000
        };
        let ledger = DropLedger::new(n as usize);
        let l2 = Arc::clone(&ledger);
        within(60, move || {
            let ledger = l2;
            let tokio = tokio_rt(2);
            let exec = ExecRef::new(Tokio::new(tokio.handle().clone()));
            let rt = Runtime::new();
            let mut g = Graph::new();
            let inlet = g.inlet::<Item>();
            let pass = g.add(PassItem);
            g.connect(inlet, pass);
            let q = g.queue(pass, Queue::blocks(16).spare(4));
            let b = g.add(PassItem);
            let sub_b = g.subscribe(q, b);
            let sink = g.add(SeqItem::default());
            g.connect(b, sink);
            let mut running = g.start(&rt).expect("valid graph");
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let stop = Arc::new(AtomicBool::new(false));
            let editor = {
                let (handle, stop) = (handle.clone(), Arc::clone(&stop));
                thread::spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(SeqCst) {
                        let r: Result<(), EditError> = (|| {
                            match i % 3 {
                                0 | 1 => {
                                    let mut f = Fragment::<Item>::new();
                                    let c = f.add(CountItem::default());
                                    let entry = f.entry();
                                    f.connect(entry, c);
                                    let tee = if i.is_multiple_of(3) {
                                        TeePolicy::Lockstep
                                    } else {
                                        TeePolicy::Lossy {
                                            capacity: Hwm::Bytes(4 << 10),
                                        }
                                    };
                                    let e = handle.attach(&q, f, tee).wait()?;
                                    thread::yield_now();
                                    handle.detach(&e.value).wait()?;
                                }
                                _ => {
                                    let w = handle
                                        .insert_async(&sub_b, FwdItem, Queue::blocks(8), &exec)
                                        .wait()?;
                                    thread::yield_now();
                                    handle.remove_async(&w.value, Removal::Drain).wait()?;
                                }
                            }
                            Ok(())
                        })();
                        match r {
                            Ok(()) => i += 1,
                            Err(e) => panic!("edit {i} failed: {e:?}"),
                        }
                    }
                    i
                })
            };
            for id in 0..n {
                tx.push(Item {
                    id,
                    ledger: Arc::clone(&ledger),
                })
                .unwrap();
            }
            stop.store(true, SeqCst);
            let edits = editor.join().unwrap();
            tx.close().unwrap();
            drop(handle);
            let mut report = running.wait().expect("graph result");
            assert_eq!(report.take(sink).unwrap().next, n);
            eprintln!("{edits} edit cycles during {n} pushes");
            drop(tokio);
        });
        ledger.check();
    }

    // ---------------------------------------------------------------------------------- FA-3
    //
    // FA-3: `stop(Stop::Drain)` blocked inside the call until the inlets' stashes drained.
    // Awaited from a task on a current-thread runtime whose consumer is a task of the same
    // runtime, it never returned. It no longer blocks: the drain is driven by whoever waits
    // for the returned edit (`.await` drives it from the task, between polls).

    #[derive(Default)]
    struct CountPass(u64);
    impl Processor for CountPass {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            self.0 += 1;
            out.forward(input);
        }
    }

    fn stop_drain_on_current_thread(triplicate: bool) -> u64 {
        within(20, move || {
            let tokio = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let rt = Runtime::new().with(Runtime::DEFAULT, Tokio::new(tokio.handle().clone()));
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = if triplicate {
                let tri = g.add(Triplicate);
                g.connect(inlet, tri);
                g.queue(tri, Queue::blocks(2))
            } else {
                let pass = g.add(CountPass::default());
                g.connect(inlet, pass);
                g.queue(pass, Queue::blocks(2))
            };
            let sink = g.add(Count::default());
            g.subscribe(q, sink); // a task on the same current-thread runtime
            let mut running = g.start(&rt).unwrap();
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let mut report = tokio.block_on(async move {
                // Room for one push: Triplicate's three outputs leave one stashed.
                tx.send(1).await.unwrap();
                handle.stop(Stop::Drain).await.unwrap();
                drop(tx);
                running.await.unwrap()
            });
            report.take(sink).unwrap().0
        })
    }

    #[test]
    fn fa3_stop_drain_awaited_on_a_current_thread_runtime_completes() {
        assert_eq!(
            stop_drain_on_current_thread(true),
            3,
            "every stashed copy delivered"
        );
    }

    #[test]
    fn fa3_control_without_a_stash() {
        assert_eq!(stop_drain_on_current_thread(false), 1);
    }

    // ---------------------------------------------------------------------------------- FA-6
    //
    // FA-6 (with FA-11: every edit returns an `Edit`): a refused `insert_async` resolves to
    // `EditError::Spawn` and the graph still ends.

    #[test]
    fn fa6_refused_insert_async_reports_spawn_and_the_graph_ends() {
        within(30, || {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let sink = g.add(Count::default());
            let e = g.subscribe(q, sink);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            for i in 0..100 {
                tx.push(i).unwrap();
            }
            let r = h
                .insert_async(&e, AsyncPass, Queue::blocks(4), &ExecRef::new(Refuse))
                .wait();
            assert!(matches!(r, Err(EditError::Spawn(_))), "{:?}", r.err());
            // The subscription is gone: pushes end with an error sooner or later.
            let ended = (0..10_000).any(|i| tx.push(i).is_err());
            assert!(
                ended,
                "the producer was never told its only subscriber left"
            );
            drop(tx);
            let result = running.wait();
            assert!(result.is_err(), "{:?}", result.ok());
        });
    }

    // ---------------------------------------------------------------------------------- FA-7
    //
    // FA-7: after `insert_async` at subscription `e`, `e` named the async node's subscription
    // and the subscriber could no longer be edited at its head or detached (`Unsupported`).
    // Now `e` keeps naming the subscriber's subscription (to the async node's queue).

    #[test]
    fn fa7_insert_async_keeps_the_subscription_handle_on_the_subscriber() {
        let tokio = tokio_rt(2);
        let rt = Runtime::new().with("io", Tokio::new(tokio.handle().clone()));
        within(30, move || {
            let io = rt.get("io").unwrap();
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let sink = g.add(SeqCheck::default());
            let e = g.subscribe(q, sink);
            // Keeps the stream going once `sink` (and with it the async node) has left.
            let other = g.add(SeqCheck::default());
            g.subscribe(q, other);
            let mut running = g.start(&rt).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let a = h
                .insert_async(&e, AsyncPass, Queue::blocks(16), &io)
                .wait()
                .unwrap();
            assert_eq!(a.switch_seq, 0);
            // `e` still reaches the subscriber: a node goes in at its head...
            let m = h
                .insert(&e, Mark::default())
                .wait()
                .expect("insert at the subscriber's head after insert_async");
            assert_eq!(m.switch_seq, 0);
            for i in 0..10 {
                tx.push(i).unwrap();
            }
            tx.flush();
            wait_until("the subscriber to see 10 blocks", || {
                h.with_processor(&sink, |p| p.seen.count).unwrap_or(0) == 10
            });
            for (what, s) in [
                (
                    "inserted node",
                    h.with_processor(&m.value, |p| p.seen).unwrap(),
                ),
                ("subscriber", h.with_processor(&sink, |p| p.seen).unwrap()),
            ] {
                assert_eq!(
                    (s.first, s.count, s.breaks),
                    (Some(0), 10, 0),
                    "{what}: {s:?}"
                );
            }
            // ...and it can be detached.
            let d = h.detach(&e).wait().expect("detach after insert_async");
            assert_eq!(d.switch_seq, 10);
            for i in 10..20 {
                tx.push(i).unwrap();
            }
            tx.flush();
            wait_until("the other subscriber to see 20 blocks", || {
                h.with_processor(&other, |p| p.seen.count).unwrap_or(0) == 20
            });
            assert!(
                h.with_processor(&sink, |p| p.seen).is_err(),
                "sink was detached"
            );
            tx.close().unwrap();
            // The async node, left without a subscriber, ends cancelled.
            match running.wait() {
                Ok(_) | Err(FlowError::Cancelled(_)) => {}
                Err(e) => panic!("{e:?}"),
            }
        });
    }

    // --------------------------------------------------------------------------------- FA-12
    //
    // FA-12: `AsyncEmitter::interrupted` was missing, so an async `process` waiting on
    // something slow held a draining `remove_async` (and a stop) until it returned.

    /// Waits in `process` on block 3 for something that never comes, unless interrupted.
    struct WaitsForever {
        entered: Arc<AtomicBool>,
    }
    impl AsyncProcessor for WaitsForever {
        type In = u64;
        type Out = u64;
        async fn process(
            &mut self,
            input: Input<'_, u64>,
            out: &mut AsyncEmitter<u64>,
        ) -> Result<(), Reason> {
            if *input == 3 {
                self.entered.store(true, Release);
                // Stands for a wait that never ends (a socket, a timer) raced against the
                // interruption.
                out.interrupted().await;
            }
            out.forward(input);
            Ok(())
        }
    }

    #[test]
    fn fa12_interrupted_lets_a_draining_remove_async_complete() {
        let tokio = tokio_rt(2);
        let rt = Runtime::new().with("io", Tokio::new(tokio.handle().clone()));
        within(30, move || {
            let io = rt.get("io").unwrap();
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let q = g.queue(inlet, Queue::blocks(16));
            let sink = g.add(SeqCheck::default());
            let e = g.subscribe(q, sink);
            let mut running = g.start(&rt).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let entered = Arc::new(AtomicBool::new(false));
            let w = h
                .insert_async(
                    &e,
                    WaitsForever {
                        entered: Arc::clone(&entered),
                    },
                    Queue::blocks(16),
                    &io,
                )
                .wait()
                .unwrap();
            for i in 0..10 {
                tx.push(i).unwrap();
            }
            tx.flush();
            wait_until("process to wait on block 3", || entered.load(Acquire));
            h.remove_async(&w.value, Removal::Drain)
                .wait_timeout(Duration::from_secs(10))
                .expect("the removal interrupts the waiting process");
            tx.close().unwrap();
            let mut report = running.wait().unwrap();
            let s = report.take(sink).unwrap().seen;
            assert_eq!((s.count, s.breaks), (10, 0), "{s:?}");
        });
    }

    // ================================================================= round 2 (B2/B3 fixes)
    //
    // Repros from the second audit of the fix pass (finding ids P-*, L-*, C-*). Each fails
    // without its fix; every body runs under a hang guard, and the ones that may abort the
    // process (C-1) or need the process to themselves (L-5) run in a child process.
    mod round2 {
        use super::*;
        use datastream_rs::flow::{GraphHandle, NodeRef, WaitStrategy};
        use std::any::Any;
        use std::sync::Mutex;

        fn panic_message(p: &(dyn Any + Send)) -> String {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default()
        }

        /// Reads the outlet to its end, under its own hang guard: the blocks and the end
        /// (`None`: no end came).
        fn read_to_end(mut rx: Outlet<u64>, secs: u64) -> Option<(Vec<u64>, FlowError)> {
            try_within(secs, move || {
                let mut got = Vec::new();
                loop {
                    match rx.recv() {
                        Ok(b) => got.push(*b),
                        Err(e) => return (got, e),
                    }
                }
            })
        }

        /// `inlet -> Triplicate (inline) -> queue(2) -> outlet`, one push: two copies fill the
        /// queue, the third is stashed.
        fn stashed_graph() -> (RunningGraph, Inlet<u64>, Outlet<u64>) {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let tri = g.add(Triplicate);
            g.connect(inlet, tri);
            let q = g.queue(tri, Queue::blocks(2));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            tx.push(7).unwrap();
            (running, tx, rx)
        }

        /// `inlet -> Mark (inline: it runs on the pushing thread) -> queue(cap) -> SeqCheck`.
        fn inline_graph(
            cap: usize,
        ) -> (
            RunningGraph,
            GraphHandle,
            Inlet<u64>,
            NodeRef<Mark>,
            NodeRef<SeqCheck>,
        ) {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let m = g.add(Mark::default());
            g.connect(inlet, m);
            let q = g.queue(m, Queue::blocks(cap));
            let sink = g.add(SeqCheck::default());
            g.subscribe(q, sink);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let tx = running.inlet(inlet);
            (running, h, tx, m, sink)
        }

        /// A sink that blocks inside `process` until its gate opens, then counts.
        struct GatedSink {
            gate: Arc<AtomicBool>,
            seen: Arc<AtomicU64>,
        }
        impl Processor for GatedSink {
            type In = u64;
            type Out = ();
            fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
                while !self.gate.load(Acquire) {
                    thread::sleep(Duration::from_millis(1));
                }
                self.seen.fetch_add(1, Relaxed);
            }
        }

        // ------------------------------------------------------------------- P-2 and L-1
        //
        // P-2 / L-1: once a drain stop held an inline segment, an inlet that closed or aborted
        // reported the segment's part itself although it could no longer own the segment, and
        // `drive_drain`, finding the part reported, stopped draining it: the stashed blocks
        // were lost, the queue (finishing behind its stash) never sealed, and its consumers
        // and `RunningGraph::wait` waited forever. Now only an editor reports a stopped
        // segment: the drain once the stash is pushed, or the inlet's abort, which takes the
        // drain over and aborts.

        /// `close_async` waiting for its stash when a drain stop arrives: the close ends with
        /// `Closed` (the stop came first) and the drain still delivers the stashed block.
        #[test]
        fn p2_stop_drain_racing_a_waiting_close_async_delivers_the_stash() {
            within(40, || {
                let mut g = Graph::new();
                let inlet = g.inlet::<u64>();
                let q = g.queue(inlet, Queue::blocks(1));
                let out = g.outlet(q);
                let mut running = g.start(&Runtime::new()).unwrap();
                let mut tx = running.inlet(inlet);
                let rx = running.outlet(out);
                let h = running.handle();
                tx.push(0).unwrap();
                tx.push(1).unwrap(); // the queue holds one block: this one is stashed
                let (_flag, waker) = flag_waker();
                let mut cx = Context::from_waker(&waker);
                let mut close = Box::pin(tx.close_async());
                assert!(
                    close.as_mut().poll(&mut cx).is_pending(),
                    "nobody reads yet"
                );
                let mut stop = h.stop(Stop::Drain);
                let t0 = Instant::now();
                let closed = loop {
                    if let Poll::Ready(r) = close.as_mut().poll(&mut cx) {
                        break r;
                    }
                    assert!(
                        t0.elapsed() < Duration::from_secs(10),
                        "close_async still pending after the stop"
                    );
                    thread::sleep(Duration::from_millis(1));
                };
                assert!(matches!(closed, Err(FlowError::Closed)), "{closed:?}");
                let stopper =
                    thread::spawn(move || stop.wait_timeout(Duration::from_secs(10)).is_ok());
                let read = read_to_end(rx, 10);
                assert!(
                    matches!(&read, Some((got, FlowError::Closed)) if *got == [0, 1]),
                    "P-2: the stashed block must be delivered and the queue closed behind it: \
                     {read:?} (None: no end came)"
                );
                assert!(stopper.join().unwrap(), "the drain stop resolves");
                drop(close);
                assert!(try_within(10, move || running.wait().map(|_| ())).is_some());
            });
        }

        /// A blocking `close` on a producer thread, a pipe consumer and a dropped stop (the
        /// documented background drain): the graph ends, every copy delivered.
        #[test]
        fn l1_blocking_close_racing_stop_drain_ends_the_graph() {
            within(40, || {
                let gate = Arc::new(AtomicBool::new(false));
                let seen = Arc::new(AtomicU64::new(0));
                let mut g = Graph::new();
                let inlet = g.inlet::<u64>();
                let tri = g.add(Triplicate);
                g.connect(inlet, tri);
                let q = g.queue(tri, Queue::blocks(2));
                let sink = g.add(GatedSink {
                    gate: Arc::clone(&gate),
                    seen: Arc::clone(&seen),
                });
                g.subscribe(q, sink);
                let mut running = g.start(&Runtime::new()).unwrap();
                let mut tx = running.inlet(inlet);
                let h = running.handle();
                let producer = thread::spawn(move || {
                    // Three copies: the sink holds the first inside `process`, the queue
                    // admits two, the third is stashed when close starts.
                    tx.push(1).unwrap();
                    tx.close()
                });
                thread::sleep(Duration::from_millis(300));
                assert!(!producer.is_finished(), "close waits for its stash");
                let stop = h.stop(Stop::Drain);
                let closed = try_within(10, move || producer.join().unwrap())
                    .expect("the stop ends the close's wait");
                assert!(matches!(closed, Err(FlowError::Closed)), "{closed:?}");
                gate.store(true, Release);
                drop(stop);
                let ended = try_within(10, move || running.wait().map(|_| ()));
                assert!(
                    ended.is_some(),
                    "L-1: RunningGraph::wait never returned after close raced stop(Drain)"
                );
                assert_eq!(seen.load(Relaxed), 3, "the drain delivers every copy");
            });
        }

        /// `Inlet::abort` after a drain stop that left a stash: the abort takes the drain over,
        /// so the consumer sees the stream end with the abort (it saw no end at all).
        #[test]
        fn p2b_inlet_abort_after_stop_drain_ends_the_stream_with_the_abort() {
            within(40, || {
                let (running, tx, rx) = stashed_graph();
                let h = running.handle();
                let mut stop = h.stop(Stop::Drain);
                tx.abort(Reason::msg("producer gave up"));
                let read = read_to_end(rx, 10);
                let Some((got, end)) = read else {
                    panic!("P-2: after stop(Drain) and Inlet::abort the outlet never saw an end");
                };
                assert!(got.len() <= 2 && got.iter().all(|&v| v == 7), "{got:?}");
                assert!(
                    matches!(&end, FlowError::Aborted(r) if r.to_string().contains("gave up")),
                    "{end:?}"
                );
                assert!(stop.wait_timeout(Duration::from_secs(10)).is_ok());
                let r = try_within(10, move || running.wait().map(|_| ())).expect("the graph ends");
                assert!(matches!(r, Err(FlowError::Aborted(_))), "{r:?}");
            });
        }

        // ------------------------------------------------------------------- P-3, L-6, C-3
        //
        // AC-12 makes a blocking inlet call from a `with_processor` closure on the inlet's own
        // segment panic instead of waiting for itself. `flush` with a stash (P-3) and
        // `desired_size` (L-6, C-3) took paths without the check and hung.

        #[test]
        fn p3_flush_with_a_stash_from_inside_with_processor_panics() {
            within(30, || {
                let mut g = Graph::new();
                let inlet = g.inlet::<u64>();
                let m = g.add(Mark::default());
                g.connect(inlet, m);
                let q = g.queue(m, Queue::blocks(1));
                let out = g.outlet(q);
                let mut running = g.start(&Runtime::new()).unwrap();
                let h = running.handle();
                let mut tx = running.inlet(inlet);
                let rx = running.outlet(out); // not read yet: the queue stays full
                tx.push(0).unwrap();
                tx.push(1).unwrap(); // stashed
                let r = try_within(10, {
                    let h = h.clone();
                    move || {
                        let r =
                            catch_unwind(AssertUnwindSafe(|| h.with_processor(&m, |_| tx.flush())));
                        (r.err().map(|p| panic_message(&*p)), tx)
                    }
                });
                let (msg, mut tx) = r.expect("P-3: flush with a stash inside the edit hung");
                let msg = msg.expect("flush with a stash inside the edit panics");
                assert!(msg.contains("inside an edit"), "{msg}");
                // The inlet and the segment still work.
                let reader = thread::spawn(move || read_to_end(rx, 10));
                tx.push(2).unwrap();
                tx.close().unwrap();
                let read = reader.join().unwrap();
                assert!(
                    matches!(&read, Some((got, FlowError::Closed)) if *got == [0, 1, 2]),
                    "{read:?}"
                );
                running.wait().unwrap();
            });
        }

        #[test]
        fn l6_c3_desired_size_from_inside_with_processor_panics() {
            let r = try_within(20, || {
                let (running, h, mut tx, m, sink) = inline_graph(8);
                tx.push(0).unwrap();
                let tx_ref = &tx;
                let r = catch_unwind(AssertUnwindSafe(|| {
                    h.with_processor(&m, |_| tx_ref.desired_size())
                }));
                let msg = r.err().map(|p| panic_message(&*p));
                tx.push(1).unwrap();
                tx.close().unwrap();
                let mut report = running.wait().unwrap();
                assert_eq!(report.take(sink).unwrap().seen.count, 2);
                msg
            });
            let msg = r
                .expect("L-6: desired_size from a with_processor closure on its segment hung")
                .expect("desired_size inside the edit panics");
            assert!(msg.contains("inside an edit"), "{msg}");
        }

        // ---------------------------------------------------------------------------- C-1
        //
        // C-1: the inlet calls that consume the inlet (`close`, `abort`), and any blocking
        // call on an inlet the closure owns, dropped the inlet while AC-12's panic unwound,
        // still inside the edit: its `Drop` waited for the segment, met the check again and
        // panicked during the unwind, aborting the process. The dropped inlet is now handed to
        // the edit, which aborts its segment once it has let go; the panic comes out of
        // `with_processor` and the graph ends with that abort.

        const C1_CHILD: &str = "FLOW_TEST_C1_CHILD";

        fn c1_body(f: impl FnOnce(&GraphHandle, &NodeRef<Mark>, Inlet<u64>)) {
            let (running, h, mut tx, m, sink) = inline_graph(16);
            tx.push(0).unwrap();
            let r = catch_unwind(AssertUnwindSafe(|| f(&h, &m, tx)));
            let msg = panic_message(&*r.expect_err("the inlet call inside the edit panics"));
            assert!(msg.contains("inside an edit"), "{msg}");
            let r = running.wait();
            assert!(
                matches!(&r, Err(FlowError::Aborted(why)) if why.to_string().contains("dropped")),
                "{:?}",
                r.map(|_| ())
            );
            // The edit's lock was let go: the node can still be reached (and is gone).
            assert!(h.with_processor(&sink, |p| p.seen.count).is_err());
        }

        #[test]
        #[ignore = "child process of c1_close_from_with_processor_on_its_own_inlet_panics"]
        fn c1_child_close() {
            if std::env::var_os(C1_CHILD).is_none() {
                return;
            }
            c1_body(|h, m, tx| {
                let _ = h.with_processor(m, move |_| tx.close());
            });
        }

        #[test]
        #[ignore = "child process of c1_abort_from_with_processor_on_its_own_inlet_panics"]
        fn c1_child_abort() {
            if std::env::var_os(C1_CHILD).is_none() {
                return;
            }
            c1_body(|h, m, tx| {
                let _ = h.with_processor(m, move |_| tx.abort(Reason::msg("from the edit")));
            });
        }

        #[test]
        #[ignore = "child process of c1_push_on_a_moved_inlet_from_with_processor_panics"]
        fn c1_child_moved_push() {
            if std::env::var_os(C1_CHILD).is_none() {
                return;
            }
            c1_body(|h, m, mut tx| {
                let _ = h.with_processor(m, move |_| tx.push(1).is_ok());
            });
        }

        #[test]
        #[cfg_attr(
            miri,
            ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_C1_CHILD=1"
        )]
        fn c1_close_from_with_processor_on_its_own_inlet_panics() {
            within(60, || run_child("round2::c1_child_close", C1_CHILD, 50));
        }

        #[test]
        #[cfg_attr(
            miri,
            ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_C1_CHILD=1"
        )]
        fn c1_abort_from_with_processor_on_its_own_inlet_panics() {
            within(60, || run_child("round2::c1_child_abort", C1_CHILD, 50));
        }

        #[test]
        #[cfg_attr(
            miri,
            ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_C1_CHILD=1"
        )]
        fn c1_push_on_a_moved_inlet_from_with_processor_panics() {
            within(60, || {
                run_child("round2::c1_child_moved_push", C1_CHILD, 50)
            });
        }

        // ---------------------------------------------------------------------------- P-5
        //
        // P-5: `AsyncEmitter::interrupted()` registered its poller in the pipe's single
        // driver waker slot. Polled from another task, it took the wake a stop sends to the
        // pipe: the pending `process` was never cancelled and the graph never ended.

        /// Waits forever in its first `process`, while a watcher task, spawned with the
        /// `interrupted()` future, polls it every 2 ms.
        struct WatchedWait {
            entered: Arc<AtomicBool>,
            ticks: Arc<AtomicUsize>,
        }
        impl AsyncProcessor for WatchedWait {
            type In = u64;
            type Out = u64;
            async fn process(
                &mut self,
                input: Input<'_, u64>,
                out: &mut AsyncEmitter<u64>,
            ) -> Result<(), Reason> {
                let intr = out.interrupted();
                let ticks = Arc::clone(&self.ticks);
                tokio::spawn(async move {
                    let mut intr = pin!(intr);
                    loop {
                        tokio::select! {
                            _ = &mut intr => break,
                            _ = tokio::time::sleep(Duration::from_millis(2)) => {
                                ticks.fetch_add(1, Relaxed);
                            }
                        }
                    }
                });
                self.entered.store(true, Release);
                std::future::pending::<()>().await;
                out.forward(input);
                Ok(())
            }
        }

        #[test]
        fn p5_stop_cancels_process_while_another_task_watches_interrupted() {
            let rt = tokio_rt(2);
            let runtime = Runtime::new().with("io", Tokio::new(rt.handle().clone()));
            let r = try_within(20, move || {
                let entered = Arc::new(AtomicBool::new(false));
                let ticks = Arc::new(AtomicUsize::new(0));
                let mut g = Graph::new();
                let inlet = g.inlet::<u64>();
                let q = g.queue(inlet, Queue::blocks(16));
                let a = g.add_async(WatchedWait {
                    entered: Arc::clone(&entered),
                    ticks: Arc::clone(&ticks),
                });
                g.subscribe(q, a);
                g.place(a, "io");
                let mut running = g.start(&runtime).unwrap();
                let h = running.handle();
                let mut tx = running.inlet(inlet);
                tx.push(1).unwrap();
                tx.flush();
                wait_until("process to wait", || entered.load(Acquire));
                // Let the watcher re-poll well after the pipe registered on going Pending.
                let t = ticks.load(Relaxed);
                wait_until("the watcher to re-poll", || ticks.load(Relaxed) >= t + 10);
                let _ = h.stop(Stop::Abort(Reason::msg("stop")));
                drop(tx);
                running.wait().map(|_| ())
            });
            let r = r.expect(
                "P-5: stop(Abort) did not cancel the pending process (the watcher of \
                 interrupted() took the pipe's wake)",
            );
            assert!(matches!(r, Err(FlowError::Aborted(_))), "{r:?}");
            drop(rt);
        }

        // ---------------------------------------------------------------------------- L-3
        //
        // L-3: pruning a finished, detached pipe removed every edge touching the queues it
        // wrote, including the subscription of a downstream pipe still draining them: that
        // pipe lost its input edge in `describe()`, and editing its subscription gave `Gone`.

        /// Counts, slowly: 200 ms a block.
        struct SlowCount(Arc<AtomicU64>);
        impl Processor for SlowCount {
            type In = u64;
            type Out = ();
            fn process(&mut self, _: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
                thread::sleep(Duration::from_millis(200));
                self.0.fetch_add(1, Relaxed);
            }
        }

        #[test]
        fn l3_pruning_a_finished_pipe_keeps_the_subscriptions_downstream() {
            within(60, || {
                let seen = Arc::new(AtomicU64::new(0));
                let mut g = Graph::new();
                let inlet = g.inlet::<u64>();
                let q1 = g.queue(inlet, Queue::blocks(64));
                let b = g.add(Mark::default());
                let b_sub = g.subscribe(q1, b);
                let q2 = g.queue(b, Queue::blocks(64));
                let c = g.add(SlowCount(Arc::clone(&seen)));
                let c_sub = g.subscribe(q2, c);
                let mut running = g.start(&Runtime::new()).unwrap();
                let mut tx = running.inlet(inlet);
                let h = running.handle();
                for i in 0..10 {
                    tx.push(i).unwrap();
                }
                tx.flush();
                wait_until("B to forward all 10 blocks", || {
                    h.with_processor(&b, |p| p.seen.count).unwrap_or(0) == 10
                });
                // Detach B: it finishes (q2 closes behind its blocks) and is forgotten.
                h.detach(&b_sub).wait().unwrap();
                wait_until("B to be forgotten", || {
                    matches!(h.with_processor(&b, |_| ()), Err(EditError::Gone))
                });
                let topo = h.describe();
                let c_input = topo.edges.iter().any(|e| e.to == format!("#{}", c.id()));
                let still_running = seen.load(Relaxed) < 10;
                let detached = h.detach(&c_sub).wait().map(|_| ());
                tx.close().unwrap();
                running.wait().unwrap();
                assert!(
                    still_running,
                    "C finished before B was pruned: inconclusive"
                );
                assert!(
                    c_input && detached.is_ok(),
                    "L-3: C still runs, but describe() shows its input edge: {c_input}, and \
                     detaching its subscription gave {detached:?}"
                );
            });
        }

        // ---------------------------------------------------------------------------- L-4
        //
        // L-4: a thread blocked in `push` waiting for its stash parked on the full queue's
        // producer slot only; `stop(Drain)` disarmed that slot without waking it and woke the
        // segment's driver slot, which the thread never registered, so it slept out its whole
        // `WaitStrategy::Block` timeout.

        #[test]
        fn l4_stop_drain_wakes_a_thread_blocked_in_push() {
            within(60, || {
                let (running, mut tx, rx) = stashed_graph();
                let h = running.handle();
                tx.set_wait(WaitStrategy::Block {
                    batch: 64,
                    timeout: Duration::from_secs(30),
                });
                let producer = thread::spawn(move || tx.push(8).map_err(|c| c.reason));
                thread::sleep(Duration::from_millis(300));
                assert!(!producer.is_finished(), "push waits for the stash");
                let stop = h.stop(Stop::Drain);
                let r = try_within(5, move || producer.join().unwrap()).expect(
                    "L-4: a thread blocked in push (Block, 30 s timeout) was not woken by \
                     stop(Drain) within 5 s",
                );
                assert!(matches!(r, Err(FlowError::Closed)), "{r:?}");
                drop(rx);
                drop(stop);
                assert!(try_within(10, move || running.wait().map(|_| ())).is_some());
            });
        }

        // ---------------------------------------------------------------------------- L-5
        //
        // L-5: every dropped `stop(Drain)` edit spawned its own helper thread polling the
        // stash every millisecond; repeated stops piled them up. A graph now has one helper,
        // woken by the queues.

        const L5_CHILD: &str = "FLOW_TEST_L5_CHILD";

        fn stop_drain_threads() -> usize {
            // Miri: interpreted threads are not in /proc (and isolation forbids reading it), so
            // under Miri the thread-count checks are vacuous: "at most one helper" is not
            // checked there, only (by Miri's own exit check) that no helper outlives the test.
            if cfg!(miri) {
                return 0;
            }
            std::fs::read_dir("/proc/self/task")
                .unwrap()
                .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
                .filter(|c| c.trim() == "flow:stop-drain")
                .count()
        }

        #[test]
        #[ignore = "child process of l5_repeated_dropped_stop_drains_share_one_helper"]
        fn l5_child_repeated_dropped_stop_drains() {
            if std::env::var_os(L5_CHILD).is_none() {
                return;
            }
            let (running, tx, mut rx) = stashed_graph();
            let h = running.handle();
            for _ in 0..20 {
                drop(h.stop(Stop::Drain));
            }
            thread::sleep(Duration::from_millis(100));
            let during = stop_drain_threads();
            assert!(
                during <= 1,
                "L-5: 20 dropped stops left {during} helper threads"
            );
            // The consumer reads: the helper delivers the stash, closes the queue and ends.
            let mut got = 0;
            while rx.recv().is_ok() {
                got += 1;
            }
            assert_eq!(got, 3);
            wait_until("the helper to end", || stop_drain_threads() == 0);
            drop(tx);
            running.wait().unwrap();
        }

        #[test]
        #[cfg_attr(
            miri,
            ignore = "spawns a process; run the child with -Zmiri-env-set=FLOW_TEST_L5_CHILD=1"
        )]
        fn l5_repeated_dropped_stop_drains_share_one_helper() {
            within(60, || {
                run_child(
                    "round2::l5_child_repeated_dropped_stop_drains",
                    L5_CHILD,
                    50,
                )
            });
        }

        // ---------------------------------------------------------------------- P-7, C-7
        //
        // P-7 / C-7: editors dropped user blocks inside their critical section (segment lock
        // and editor lock held): `Segment::collect` dropped the stage tree, with the blocks
        // still in its queues, and a cancel found while draining dropped the queue's slots
        // and the stash. A block whose `Drop` edits its own segment waited for itself. They
        // now drop after the edit has let go.

        /// A block that runs [`PROBE_HOOK`] when dropped.
        struct Probe;
        impl ByteLen for Probe {
            fn byte_len(&self) -> usize {
                8
            }
        }
        type Hook = Arc<dyn Fn() + Send + Sync>;
        static PROBE_HOOK: Mutex<Option<Hook>> = Mutex::new(None);
        static PROBE_LOCK: Mutex<()> = Mutex::new(());
        impl Drop for Probe {
            fn drop(&mut self) {
                let hook = PROBE_HOOK.lock().unwrap().clone();
                if let Some(f) = hook {
                    f();
                }
            }
        }

        struct ProbePass;
        impl Processor for ProbePass {
            type In = Probe;
            type Out = Probe;
            fn process(&mut self, input: Input<'_, Probe>, out: &mut Emitter<'_, Probe>) {
                out.forward(input);
            }
        }

        /// `inlet -> ProbePass (inline) -> queue(cap) -> outlet`, `pushes` blocks, then the
        /// outlet leaves (the queue holds the blocks alone), then `stop`. Every block dropped
        /// meanwhile runs an edit on the segment; the results.
        fn probe_stop(cap: usize, pushes: usize, stop: Stop) -> Vec<Result<(), EditError>> {
            let _serial = PROBE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let mut g = Graph::new();
            let inlet = g.inlet::<Probe>();
            let p = g.add(ProbePass);
            g.connect(inlet, p);
            let q = g.queue(p, Queue::blocks(cap));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            for _ in 0..pushes {
                assert!(tx.push(Probe).is_ok());
            }
            drop(rx);
            let results = Arc::new(Mutex::new(Vec::new()));
            *PROBE_HOOK.lock().unwrap() = Some(Arc::new({
                let (h, results) = (h.clone(), Arc::clone(&results));
                move || {
                    let r = h.with_processor(&p, |_| ());
                    results.lock().unwrap().push(r);
                }
            }));
            let r = h.stop(stop).wait_timeout(Duration::from_secs(10));
            *PROBE_HOOK.lock().unwrap() = None;
            assert!(r.is_ok(), "{:?}", r.map(|_| ()));
            drop(tx);
            let _ = running.wait();
            let results = results.lock().unwrap().drain(..).collect();
            results
        }

        #[test]
        fn p7_stop_abort_drops_the_queued_blocks_after_the_edit() {
            let r = try_within(20, || probe_stop(4, 2, Stop::Abort(Reason::msg("stop"))))
                .expect("P-7: a block dropped inside stop(Abort)'s edit waited for itself");
            assert_eq!(r.len(), 2, "{r:?}");
        }

        #[test]
        fn c7_stop_drain_drops_a_cancelled_queue_and_its_stash_after_the_edit() {
            // One block in the queue, one stashed; the drain finds the queue cancelled.
            let r = try_within(20, || probe_stop(1, 2, Stop::Drain))
                .expect("C-7: a block dropped inside stop(Drain)'s edit waited for itself");
            assert_eq!(r.len(), 2, "{r:?}");
        }
    }

    // ================================================================= round 3 (round-2 fix pass)
    //
    // Repros from the third audit, of the round-2 fix pass (finding ids A-*, B-*). Each fails
    // (or hangs into its guard) without its fix.
    mod round3 {
        use super::*;
        use datastream_rs::flow::GraphHandle;
        use std::sync::Mutex;

        // ------------------------------------------------------------------- A-1 / B-2
        //
        // A drain stop's driver (`stop` itself, `Edit::wait`/`poll`/`is_done`, the helper
        // thread of a dropped edit) dropped a reported segment's tree while it held the graph's
        // drain list (a non-reentrant mutex). A block whose `Drop` calls `stop` (a drain stop
        // takes the list; every stop's edit takes it when dropped, waited for or polled) then
        // deadlocked on its own thread, although `stop` documents that a block's `Drop` may use
        // the handle. `drive_drain` now hands the trees (and the reports) to `settle`, which
        // runs after the list is released.

        type Slot = Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>;
        /// A hook that runs once.
        type OnceSlot = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

        /// A block whose drop runs the hook in its slot (if armed).
        struct Bomb(Slot);
        impl ByteLen for Bomb {
            fn byte_len(&self) -> usize {
                8
            }
        }
        impl Drop for Bomb {
            fn drop(&mut self) {
                let hook = self.0.lock().unwrap().clone();
                if let Some(f) = hook {
                    f();
                }
            }
        }

        struct BombPass;
        impl Processor for BombPass {
            type In = Bomb;
            type Out = Bomb;
            fn process(&mut self, input: Input<'_, Bomb>, out: &mut Emitter<'_, Bomb>) {
                out.forward(input);
            }
        }

        /// `inlet -> BombPass (inline) -> queue(cap) -> outlet`, `pushes` blocks pushed.
        fn bomb_graph(
            slot: &Slot,
            cap: usize,
            pushes: usize,
        ) -> (RunningGraph, GraphHandle, Inlet<Bomb>, Outlet<Bomb>) {
            let mut g = Graph::new();
            let inlet = g.inlet::<Bomb>();
            let p = g.add(BombPass);
            g.connect(inlet, p);
            let q = g.queue(p, Queue::blocks(cap));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            for _ in 0..pushes {
                assert!(tx.push(Bomb(Arc::clone(slot))).is_ok());
            }
            (running, h, tx, rx)
        }

        /// Arms `slot`: each block dropped from now on calls `inner(handle)`; the counter
        /// counts the calls that returned.
        fn arm(slot: &Slot, h: &GraphHandle, inner: fn(&GraphHandle)) -> Arc<AtomicUsize> {
            let returned = Arc::new(AtomicUsize::new(0));
            *slot.lock().unwrap() = Some(Arc::new({
                let (h, returned) = (h.clone(), Arc::clone(&returned));
                move || {
                    inner(&h);
                    returned.fetch_add(1, SeqCst);
                }
            }));
            returned
        }

        fn inner_abort(h: &GraphHandle) {
            drop(h.stop(Stop::Abort(Reason::msg("stopped from a block's Drop"))));
        }

        fn inner_drain(h: &GraphHandle) {
            drop(h.stop(Stop::Drain));
        }

        /// Two blocks in a queue of 4, then the outlet leaves (the queue alone holds them),
        /// then `outer`: the stop reports the segment at once and drops the blocks, each of
        /// which calls `inner`. True if the outer stop resolved and both drops returned.
        fn bomb_stop(outer: Stop, inner: fn(&GraphHandle)) -> bool {
            let slot: Slot = Arc::new(Mutex::new(None));
            let (running, h, tx, rx) = bomb_graph(&slot, 4, 2);
            drop(rx);
            let returned = arm(&slot, &h, inner);
            let r = h.stop(outer).wait_timeout(Duration::from_secs(5));
            *slot.lock().unwrap() = None;
            drop(tx);
            let _ = running.wait();
            r.is_ok() && returned.load(SeqCst) == 2
        }

        /// Control: `stop(Abort)` drops what it discards outside every lock.
        #[test]
        fn a1_control_block_drop_calls_stop_after_stop_abort() {
            let ok = try_within(20, || {
                bomb_stop(Stop::Abort(Reason::msg("outer")), inner_abort)
            });
            assert_eq!(ok, Some(true));
        }

        #[test]
        fn a1_block_drop_calls_stop_abort_inside_stop_drain() {
            let ok = try_within(20, || bomb_stop(Stop::Drain, inner_abort));
            assert_eq!(
                ok,
                Some(true),
                "A-1: a block's Drop that calls GraphHandle::stop deadlocked on the graph's \
                 drain list (None: hang)"
            );
        }

        #[test]
        fn a1_block_drop_calls_stop_drain_inside_stop_drain() {
            let ok = try_within(20, || bomb_stop(Stop::Drain, inner_drain));
            assert_eq!(
                ok,
                Some(true),
                "A-1: a block's Drop that calls GraphHandle::stop(Drain) deadlocked on the \
                 graph's drain list (None: hang)"
            );
        }

        /// One block queued in a queue of 1, one stashed, the outlet gone: `stop(Drain)` finds
        /// the queue cancelled, reports the segment and drops the queue's block and the stash
        /// (from the queue's limbo); each calls `stop(Abort)` from its Drop.
        #[test]
        fn b2_a_block_dropped_by_a_drain_stop_may_stop_the_graph_from_its_drop() {
            let ok = try_within(20, || {
                let slot: Slot = Arc::new(Mutex::new(None));
                let (running, h, tx, rx) = bomb_graph(&slot, 1, 2);
                drop(rx);
                let returned = arm(&slot, &h, inner_abort);
                let r = h.stop(Stop::Drain).wait_timeout(Duration::from_secs(5));
                *slot.lock().unwrap() = None;
                drop(tx);
                let _ = running.wait();
                r.is_ok() && returned.load(SeqCst) == 2
            });
            assert_eq!(
                ok,
                Some(true),
                "B-2: a block dropped after stop(Drain)'s edit deadlocked calling \
                 GraphHandle::stop from its Drop (None: hang)"
            );
        }

        /// The other drivers of a drain: one block queued, one stashed, `stop(Drain)` (which
        /// cannot push the stash yet), then the outlet leaves. The edit's waiter (or, with
        /// `helper`, the helper thread of the dropped edit) finds the queue cancelled, reports
        /// the segment and drops its blocks, each of which calls `stop(Abort)` from its Drop.
        /// True if that driver finished, both drops returned, and a later stop resolves (a
        /// helper stuck on the drain list would block every later stop of the graph).
        fn bomb_drain_driven_later(helper: bool) -> bool {
            let slot: Slot = Arc::new(Mutex::new(None));
            let (running, h, tx, rx) = bomb_graph(&slot, 1, 2);
            let returned = arm(&slot, &h, inner_abort);
            let mut stop = h.stop(Stop::Drain);
            let leave = thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                drop(rx);
            });
            let driven = if helper {
                drop(stop);
                leave.join().unwrap();
                let t0 = Instant::now();
                while returned.load(SeqCst) < 2 && t0.elapsed() < Duration::from_secs(5) {
                    thread::sleep(Duration::from_millis(1));
                }
                true
            } else {
                let r = stop.wait_timeout(Duration::from_secs(5));
                leave.join().unwrap();
                r.is_ok()
            };
            let ok = driven && returned.load(SeqCst) == 2;
            *slot.lock().unwrap() = None;
            let later = h.stop(Stop::Drain).wait_timeout(Duration::from_secs(5));
            drop(tx);
            let _ = running.wait();
            ok && later.is_ok()
        }

        #[test]
        fn a1_block_dropped_by_a_drain_stop_s_waiter_may_stop_the_graph() {
            let ok = try_within(20, || bomb_drain_driven_later(false));
            assert_eq!(
                ok,
                Some(true),
                "A-1: Edit::wait dropped the drained tree holding the drain list (None: hang)"
            );
        }

        #[test]
        fn a1_block_dropped_by_the_drain_helper_may_stop_the_graph() {
            let ok = try_within(20, || bomb_drain_driven_later(true));
            assert_eq!(
                ok,
                Some(true),
                "A-1: the drain helper thread dropped the drained tree holding the drain list \
                 (false: the blocks' stops did not return; None: a later stop hung)"
            );
        }

        // ------------------------------------------------------------------- A-2 / B-3
        //
        // An inlet that ended its stream (an abort, a producer panic, a close) let go of its
        // segment and then took it again to report its part, which fails once a stop has taken
        // the segment (only editors report a stopped segment). A drain stop that asked for the
        // segment meanwhile found it ended but unreported: nothing stashed, so it reported the
        // part as a success, and `RunningGraph::wait` returned `Ok` although downstream saw the
        // abort (or the panic was lost); an abort stop reported an abort after a clean close.
        // The inlet now reports in the same hold of the segment in which it ends the stream.

        /// A block whose drop runs the hook in its slot once (if armed).
        struct Fuse(OnceSlot);
        impl ByteLen for Fuse {
            fn byte_len(&self) -> usize {
                8
            }
        }
        impl Drop for Fuse {
            fn drop(&mut self) {
                let hook = self.0.lock().unwrap().take();
                if let Some(f) = hook {
                    f();
                }
            }
        }

        /// Emits three new blocks per input (a queue of 2 stashes the third); panics after
        /// emitting them if `panic_on` is the input.
        struct Spread {
            slot: OnceSlot,
            panic_on: Option<u64>,
        }
        impl Processor for Spread {
            type In = u64;
            type Out = Fuse;
            fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, Fuse>) {
                for _ in 0..3 {
                    out.emit(Fuse(Arc::clone(&self.slot)));
                }
                if Some(*input) == self.panic_on {
                    panic!("producer-side stage failed");
                }
            }
        }

        /// `inlet -> Spread (inline) -> queue(2) -> outlet`. The stashed block's drop (inside
        /// the inlet's abort) starts a `stop(Drain)` on another thread and gives its editor
        /// time to ask for the segment. Returns the graph's result and what the outlet saw.
        fn abort_racing_drain(panic: bool) -> (Result<(), FlowError>, Vec<String>) {
            let slot: OnceSlot = Arc::new(Mutex::new(None));
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let sp = g.add(Spread {
                slot: Arc::clone(&slot),
                panic_on: panic.then_some(2),
            });
            g.connect(inlet, sp);
            let q = g.queue(sp, Queue::blocks(2));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let mut rx = running.outlet(out);
            if !panic {
                // Two blocks in the queue, the third stashed.
                tx.push(1).unwrap();
            }
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let stopper = thread::spawn(move || {
                go_rx.recv().unwrap();
                let mut e = h.stop(Stop::Drain);
                let _ = e.wait_timeout(Duration::from_secs(5));
            });
            let fired = Arc::new(AtomicBool::new(false));
            *slot.lock().unwrap() = Some(Box::new({
                let fired = Arc::clone(&fired);
                move || {
                    fired.store(true, SeqCst);
                    go_tx.send(()).unwrap();
                    // The stop's editor counts itself in LOCKREQ and waits for the window.
                    thread::sleep(Duration::from_millis(300));
                }
            }));
            if panic {
                // Two blocks queued, the third stashed; then the stage panics, and the inlet
                // aborts the segment (dropping the stash) before it reports the panic.
                assert!(tx.push(2).is_err());
                drop(tx);
            } else {
                tx.abort(Reason::msg("the producer gave up"));
            }
            assert!(
                fired.load(SeqCst),
                "the stashed block was dropped by the abort"
            );
            stopper.join().unwrap();
            let mut seen = Vec::new();
            loop {
                match rx.recv() {
                    Ok(_) => seen.push("block".to_string()),
                    Err(e) => {
                        seen.push(format!("{e:?}"));
                        break;
                    }
                }
            }
            drop(rx);
            (running.wait().map(|_| ()), seen)
        }

        #[test]
        fn a2_inlet_abort_racing_stop_drain_is_reported() {
            let (result, seen) = within(30, || abort_racing_drain(false));
            assert!(
                seen.last().is_some_and(|e| e.starts_with("Aborted")),
                "downstream saw the abort: {seen:?}"
            );
            assert!(
                matches!(result, Err(FlowError::Aborted(_))),
                "A-2: Inlet::abort was lost (the drain stop reported the part as {result:?}) \
                 although downstream saw {seen:?}"
            );
        }

        #[test]
        fn a2_producer_panic_racing_stop_drain_is_reported() {
            let (result, seen) = within(30, || abort_racing_drain(true));
            assert!(
                seen.last().is_some_and(|e| e.starts_with("Aborted")),
                "downstream saw the abort: {seen:?}"
            );
            assert!(
                matches!(result, Err(FlowError::Panicked { .. })),
                "A-2: a producer-side panic was lost (the drain stop reported the part as \
                 {result:?}) although downstream saw {seen:?}"
            );
        }

        // The same race with no hook and no sleep: a stopper thread calls `stop(Drain)` at a
        // swept offset while a processor on the inlet's segment panics. A round is wrong when
        // the outlet saw the stream aborted but `RunningGraph::wait` returned `Ok`; the other
        // outcomes are legitimate (the stop first: closed; the panic first: aborted, and an
        // error). Before the fix a few rounds in 20,000 went wrong.

        struct Boom;
        impl Processor for Boom {
            type In = u64;
            type Out = u64;
            fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
                if *input == 1 {
                    panic!("round3 stress boom");
                }
                out.emit(*input);
            }
        }

        /// `inlet -> Boom -> queue(1) -> outlet`, one block queued, then a push makes `Boom`
        /// panic while a stopper thread calls `stop(Drain)` after `spin` spins. Returns (the
        /// outlet's end, the graph's result).
        fn panic_vs_drain_once(spin: u32) -> (Option<FlowError>, Result<(), FlowError>) {
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let p = g.add(Boom);
            g.connect(inlet, p);
            let q = g.queue(p, Queue::blocks(1));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let mut rx = running.outlet(out);
            assert!(tx.push(0).is_ok());
            let go = Arc::new(AtomicBool::new(false));
            let stopper = thread::spawn({
                let go = Arc::clone(&go);
                move || {
                    while !go.load(SeqCst) {
                        std::hint::spin_loop();
                    }
                    for _ in 0..spin {
                        std::hint::spin_loop();
                    }
                    drop(h.stop(Stop::Drain));
                }
            });
            go.store(true, SeqCst);
            let _ = tx.push(1);
            drop(tx);
            stopper.join().unwrap();
            let end = loop {
                if let Err(e) = rx.recv() {
                    break Some(e);
                }
            };
            drop(rx);
            (end, running.wait().map(|_| ()))
        }

        #[test]
        fn b3_stress_processor_panic_raced_by_a_drain_stop_without_hooks() {
            static QUIET: std::sync::Once = std::sync::Once::new();
            QUIET.call_once(|| {
                let prev = std::panic::take_hook();
                std::panic::set_hook(Box::new(move |info| {
                    let quiet = info
                        .payload()
                        .downcast_ref::<&str>()
                        .is_some_and(|m| *m == "round3 stress boom");
                    if !quiet {
                        prev(info);
                    }
                }));
            });
            let (bad, rounds) = within(60, || {
                let (mut bad, mut rounds) = (0usize, 0usize);
                let t0 = Instant::now();
                while t0.elapsed() < Duration::from_secs(20) && rounds < 20_000 {
                    let spin = ((rounds as u32).wrapping_mul(2654435761) >> 12) % 4000;
                    let (end, result) = panic_vs_drain_once(spin);
                    rounds += 1;
                    if matches!(end, Some(FlowError::Aborted(_))) && result.is_ok() {
                        bad += 1;
                    }
                }
                (bad, rounds)
            });
            assert_eq!(
                bad, 0,
                "B-3: {bad} of {rounds} rounds saw the outlet aborted by the panic while \
                 RunningGraph::wait returned Ok"
            );
        }

        /// A pass-through whose `finish` runs the hook in its slot once (if armed).
        struct HookedFinish(OnceSlot);
        impl Processor for HookedFinish {
            type In = u64;
            type Out = u64;
            fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
                out.forward(input);
            }
            fn finish(&mut self, _: &mut Emitter<'_, u64>) {
                let hook = self.0.lock().unwrap().take();
                if let Some(f) = hook {
                    f();
                }
            }
        }

        /// `inlet -> HookedFinish (inline) -> queue(4) -> outlet`, one block pushed, then a
        /// close (`close_async` on a current-thread runtime with `async_close`). `finish`
        /// starts `stop(Abort)` on another thread and gives its editor time to ask for the
        /// segment. Returns the close's result, what the outlet saw and the graph's result.
        fn close_racing_stop_abort(
            async_close: bool,
        ) -> (Result<(), FlowError>, Vec<String>, Result<(), FlowError>) {
            let slot: OnceSlot = Arc::new(Mutex::new(None));
            let mut g = Graph::new();
            let inlet = g.inlet::<u64>();
            let p = g.add(HookedFinish(Arc::clone(&slot)));
            g.connect(inlet, p);
            let q = g.queue(p, Queue::blocks(4));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let h = running.handle();
            let mut tx = running.inlet(inlet);
            let mut rx = running.outlet(out);
            tx.push(1).unwrap();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let stopper = thread::spawn(move || {
                go_rx.recv().unwrap();
                let mut e = h.stop(Stop::Abort(Reason::msg("too late")));
                let _ = e.wait_timeout(Duration::from_secs(5));
            });
            *slot.lock().unwrap() = Some(Box::new(move || {
                go_tx.send(()).unwrap();
                thread::sleep(Duration::from_millis(300));
            }));
            let closed = if async_close {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(tx.close_async())
            } else {
                tx.close()
            };
            stopper.join().unwrap();
            let mut seen = Vec::new();
            loop {
                match rx.recv() {
                    Ok(b) => seen.push(b.to_string()),
                    Err(e) => {
                        seen.push(format!("{e:?}"));
                        break;
                    }
                }
            }
            drop(rx);
            (closed, seen, running.wait().map(|_| ()))
        }

        fn check_close_racing_stop_abort(async_close: bool) {
            let (closed, seen, result) = within(30, move || close_racing_stop_abort(async_close));
            assert!(closed.is_ok(), "{closed:?}");
            assert_eq!(seen, ["1", "Closed"], "the close sealed the queue first");
            assert!(
                result.is_ok(),
                "a stop(Abort) that came after the close had sealed every queue reported an \
                 abort ({result:?}) although the close returned Ok and downstream saw {seen:?}"
            );
        }

        #[test]
        fn a2_close_racing_stop_abort_reports_the_close() {
            check_close_racing_stop_abort(false);
        }

        #[test]
        fn a2_close_async_racing_stop_abort_reports_the_close() {
            check_close_racing_stop_abort(true);
        }
    }
}
