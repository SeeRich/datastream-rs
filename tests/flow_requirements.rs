#![cfg(all(feature = "flow", feature = "tokio"))]
//! The four requirements of the flowgraph design, tested: the combined example
//! (`examples/flow_demo`) at small sizes in both drive modes, then one focused test per
//! requirement.
//!
//! - R1: sync and async processors, producers and drivers.
//! - R2: backpressure (byte marks, pool credits, the device window, lossy taps).
//! - R3: a DAG built before start, plus processors inserted and removed while it runs.
//! - R4: extensible backends (Threads, Tokio, an executor and a device written outside the
//!   crate).
//!
//! Each focused test says, next to its assertions, how they would fail if the feature were
//! broken.

#[allow(dead_code)]
#[path = "../examples/flow_demo/main.rs"]
mod demo;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use datastream_rs::flow::{
    AsyncEmitter, AsyncProcessor, BlockPool, Buf, BuildError, Caps, DynProcessor, EditError,
    Emitter, Executor, FlowError, Fragment, Graph, Hwm, Input, Outlet, Pipe, Processor, Queue,
    Reason, Removal, Runtime, SharedBlock, SpawnError, Step, Stop, TeePolicy, Tokio,
};

use demo::procs::{
    block_crc, crc32c, crc32c_soft, fill, verify_output, Compress, Crc32, Mark, SeqCheck, Stamp,
    W_SEQ,
};
use demo::sim_fpga::{Inject, SimConfig, SimFpga};
use demo::{DemoConfig, KEY};

// ===================================================================================== helpers

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

/// Miri: interpreted blocks cost milliseconds each, so the long streams shrink by this factor
/// there (queue capacities stay the same, so producers still wrap the rings and wait).
const MIRI_SHRINK: u64 = if cfg!(miri) { 10 } else { 1 };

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
    let deadline = Instant::now() + Duration::from_secs(20 * MIRI_SLACK);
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

/// A card with no latency and no bandwidth limit (the data pass is the only cost).
fn fast_card(block: usize) -> SimConfig {
    SimConfig {
        window: 4,
        blocks_per_job: 2,
        latency: Duration::ZERO,
        gbps: 0.0,
        h2d_bufs: 32,
        d2h_bufs: 16,
        staging_bufs: 4,
        block,
        spin: Duration::from_micros(20),
        inject: Inject::None,
    }
}

/// Drains an outlet of device outputs on a thread, checking each against its producer.
fn drain_xor(mut outlet: Outlet<Buf>) -> thread::JoinHandle<(u64, Vec<String>)> {
    thread::spawn(move || {
        let (mut n, mut problems) = (0u64, Vec::new());
        loop {
            match outlet.recv() {
                Ok(b) => {
                    match verify_output(b.as_words(), KEY) {
                        Ok((_, idx, _)) if idx == n => {}
                        Ok((_, idx, _)) => problems.push(format!("block {idx} where {n} was due")),
                        Err(e) => problems.push(e),
                    }
                    n += 1;
                }
                Err(FlowError::Closed) => break,
                Err(e) => {
                    problems.push(format!("outlet ended with {e}"));
                    break;
                }
            }
        }
        (n, problems)
    })
}

// ===================================================================================== the demo

/// The combined example at test size: 2 x 5000 blocks of 2 KiB, a zero-latency card, small
/// queues (so the byte mark, the credits and the tap all come into play).
fn small_demo(async_drive: bool) -> DemoConfig {
    // Miri: interpreted blocks are slow: a tenth of them, of an eighth of the size (queues, tap
    // and pools keep their sizes in blocks; the edits still land mid-stream).
    let bs = if cfg!(miri) { 256 } else { 2048 };
    let mut cfg = DemoConfig::new(5_000 / MIRI_SHRINK, bs);
    cfg.async_drive = async_drive;
    cfg.net_gbps = 0.2; // 20 MB through a 0.2 GB/s link: SlowNet stays the slowest subscriber
    cfg.q_bytes = 128 * bs; // 128 blocks
    cfg.in_bytes = 32 * bs;
    cfg.tap_bytes = 8 * bs; // 8 blocks
    cfg.meter_work = Duration::from_micros(50);
    cfg.fpga.latency = Duration::ZERO;
    cfg.fpga.gbps = 0.0;
    cfg.size_pools();
    cfg
}

fn run_demo(async_drive: bool) {
    let cfg = small_demo(async_drive);
    let ev = within(120, move || demo::run(&cfg).expect("the demo ran"));
    let failed = ev.check();
    assert!(failed.is_empty(), "failed checks: {failed:#?}");
    // The edits really landed mid-stream, in script order, and Mark was removed after the
    // handoff (so its range spans both of its inputs).
    let (from, to) = ev.mark_range();
    assert!(0 < from && from <= ev.zip_insert.switch_seq && ev.zip_insert.switch_seq <= to);
    assert!(to < ev.total && ev.tap_attach.switch_seq < ev.total);
    assert!(to <= ev.zip_remove.switch_seq && ev.zip_remove.switch_seq < ev.total);
    assert!(ev.mark.blocks > 0 && ev.zip.blocks > 0);
    assert_eq!(ev.producers[0].blocks + ev.producers[1].blocks, ev.total);
}

#[test]
fn demo_sync_drive() {
    run_demo(false);
}

#[test]
fn demo_async_drive() {
    run_demo(true);
}

// ===================================================================================== R1

/// Multiplies by 3 (a sync processor, fused after the merge).
struct Triple;
impl Processor for Triple {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.emit(*input * 3);
    }
}

/// Returns `Pending` once (waking itself), counting it, then `Ready`.
struct YieldOnce<'a> {
    yielded: bool,
    count: &'a mut u64,
}
impl Future for YieldOnce<'_> {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            return Poll::Ready(());
        }
        self.yielded = true;
        *self.count += 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// An async processor that suspends once per block, then reads the block and emits it + 1.
#[derive(Default)]
struct Suspend {
    suspensions: u64,
    blocks: u64,
}
impl AsyncProcessor for Suspend {
    type In = u64;
    type Out = u64;
    async fn process(
        &mut self,
        input: Input<'_, u64>,
        out: &mut AsyncEmitter<u64>,
    ) -> Result<(), Reason> {
        YieldOnce {
            yielded: false,
            count: &mut self.suspensions,
        }
        .await;
        // Read after the suspension: the block must still be there.
        out.emit(*input + 1);
        self.blocks += 1;
        Ok(())
    }
}

/// Runs the R1 graph: a thread pushes 0.., a tokio task sends 1_000_000.., merged, tripled by
/// a sync processor, then +1 by an async one on Tokio. Returns each source's outputs and the
/// async processor's counts.
fn r1_run(async_drive: bool) -> (Vec<u64>, Vec<u64>, u64, u64) {
    const N: u64 = 3000 / MIRI_SHRINK;
    let tokio = tokio_rt();
    let rt = Runtime::new().with("io", Tokio::new(tokio.handle().clone()));
    let mut g = Graph::new();
    let a = g.inlet::<u64>();
    let b = g.inlet::<u64>();
    let qa = g.queue(a, Queue::blocks(64));
    let qb = g.queue(b, Queue::blocks(64));
    let m = g.merge(&[qa, qb]);
    let triple = g.add(Triple);
    g.connect(m, triple);
    let q = g.queue(triple, Queue::blocks(64));
    let susp = g.add_async(Suspend::default());
    g.subscribe(q, susp);
    g.place(susp, "io");
    // A second subscriber of q: blocks are read in place (borrowed from q's slots), so the
    // async head must keep a block's slot while its future is suspended.
    let count = g.add(Count::default());
    g.subscribe(q, count);
    let q2 = g.queue(susp, Queue::blocks(64));
    let out = g.outlet(q2);
    let mut running = g.start(&rt).unwrap();
    let mut ta = running.inlet(a);
    let mut tb = running.inlet(b);
    let mut outlet = running.outlet(out);

    let sync_producer = thread::spawn(move || {
        for i in 0..N {
            ta.push(i).unwrap();
        }
        ta.close().unwrap();
    });
    let async_producer = tokio.spawn(async move {
        for i in 0..N {
            tb.send_shared(SharedBlock::new(1_000_000 + i))
                .await
                .unwrap();
        }
        tb.close_async().await.unwrap();
    });
    let mut seen = Vec::new();
    let mut report = if async_drive {
        tokio.block_on(async {
            while let Some(b) = outlet.next().await {
                seen.push(*b.unwrap());
            }
            running.await.unwrap()
        })
    } else {
        while let Ok(b) = outlet.recv() {
            seen.push(*b);
        }
        running.wait().unwrap()
    };
    sync_producer.join().unwrap();
    tokio.block_on(async_producer).unwrap();
    let s = report.take_async(susp).unwrap();
    assert_eq!(report.take(count).unwrap().0, 2 * N);
    let (from_a, from_b) = seen.iter().partition(|&&v| v < 3_000_000);
    (from_a, from_b, s.suspensions, s.blocks)
}

/// R1: sync and async processors in one graph, fed by a thread producer (`push`) and a tokio
/// producer (`send_shared`), drained and waited for from sync code and from async code.
#[test]
fn r1_sync_and_async_processors_producers_and_drivers() {
    within(60, || {
        const N: u64 = 3000 / MIRI_SHRINK;
        let expect_a: Vec<u64> = (0..N).map(|i| 3 * i + 1).collect();
        let expect_b: Vec<u64> = (0..N).map(|i| 3 * (1_000_000 + i) + 1).collect();
        let mut results = Vec::new();
        for async_drive in [false, true] {
            let (a, b, suspensions, blocks) = r1_run(async_drive);
            // Fails if a block were lost, duplicated or reordered on the way through the
            // sync stage, the merge or the async head, or if the async head released a
            // block's slot while its future was suspended: q has two subscribers, so the head
            // reads blocks in place, and a slot reused by the producer meanwhile would give a
            // wrong value.
            assert_eq!(
                a, expect_a,
                "thread producer's blocks (async_drive={async_drive})"
            );
            assert_eq!(
                b, expect_b,
                "tokio producer's blocks (async_drive={async_drive})"
            );
            // Fails if `process` never really suspended (the async path untested) or if the
            // head dropped or restarted a pending future (more or fewer suspensions).
            assert_eq!((suspensions, blocks), (2 * N, 2 * N));
            results.push((a, b));
        }
        // Both drive modes give the same result (and neither hung: `within`).
        assert_eq!(results[0], results[1]);
    });
}

/// `Inlet::send_shared` (added for the demo's BYOB tokio producer): moves the block in
/// without a copy, and hands it back when the stream has ended.
#[test]
fn send_shared_delivers_the_block_itself_and_returns_it_when_closed() {
    within(30, || {
        let tokio = tokio_rt();
        let pool = BlockPool::new(4, 256);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(4));
        let out = g.outlet(q);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let mut rx = running.outlet(out);
        tokio.block_on(async {
            let mut b = tx.alloc_async().await.unwrap();
            b.as_words_mut()[0] = 7;
            let block = b.freeze();
            let addr = block.as_ptr();
            tx.send_shared(block).await.unwrap();
            let got = rx.next().await.unwrap().unwrap();
            // The same pooled buffer, not a copy.
            assert_eq!((got.as_ptr(), got.as_words()[0]), (addr, 7));
            assert!(got.is_pooled());
            drop(got);
            // Every subscriber gone: the producer is cancelled and gets its block back.
            rx.cancel(Reason::msg("done"));
            let block = tx.alloc_async().await.unwrap().freeze();
            let keep = block.clone();
            let err = loop {
                // The cancel reaches the producer at its next push at the latest.
                match tx.send_shared(block.clone()).await {
                    Ok(()) => continue,
                    Err(e) => break e,
                }
            };
            assert!(
                matches!(err.reason, FlowError::Cancelled(_)),
                "{:?}",
                err.reason
            );
            assert!(err.block.is_some_and(|b| b.ptr_eq(&keep)));
        });
        drop(tx);
        let _ = running.wait();
    });
}

// ===================================================================================== R2

/// Blocks on its first block until the gate opens, then counts.
struct Gated<T> {
    gate: Option<mpsc::Receiver<()>>,
    seen: u64,
    _t: std::marker::PhantomData<fn(T)>,
}
impl<T> Gated<T> {
    fn new(gate: mpsc::Receiver<()>) -> Self {
        Self {
            gate: Some(gate),
            seen: 0,
            _t: std::marker::PhantomData,
        }
    }
}
impl<T: Send + Sync + 'static> Processor for Gated<T> {
    type In = T;
    type Out = ();
    fn process(&mut self, _: Input<'_, T>, _: &mut Emitter<'_, ()>) {
        if let Some(gate) = self.gate.take() {
            let _ = gate.recv();
        }
        self.seen += 1;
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

/// R2a: a byte high-water mark bounds what a queue holds, whatever the block count.
#[test]
fn r2_byte_mark_bounds_a_queue() {
    within(30, || {
        const BLOCK: usize = 4096;
        const MARK: usize = 64 << 10; // 16 blocks
        let (gate_tx, gate_rx) = mpsc::channel();
        let mut g = Graph::new();
        let inlet = g.inlet::<Vec<u8>>();
        // No `min_slots` floor: the byte mark alone decides.
        let q = g.queue(inlet, Queue::bytes(MARK).slots(1, 1024));
        let sink = g.add(Gated::<Vec<u8>>::new(gate_rx));
        g.subscribe(q, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        // The consumer is stuck on its first block: push without waiting until refused.
        let mut accepted = 0;
        while tx.try_push(SharedBlock::new(vec![0u8; BLOCK])).is_ok() {
            accepted += 1;
            assert!(accepted <= 1000, "the queue never filled");
        }
        // Fails if the mark were ignored (no backpressure: never refused) or counted in
        // blocks (64 blocks with the default floor): exactly the mark, plus at most a block.
        assert!(
            accepted * BLOCK >= MARK && accepted * BLOCK <= MARK + BLOCK,
            "{accepted} blocks of {BLOCK} accepted under a {MARK}-byte mark"
        );
        gate_tx.send(()).unwrap();
        for _ in 0..200 {
            tx.push(vec![0u8; BLOCK]).unwrap(); // blocking: waits for room
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        let stats = report.queue(q).unwrap();
        assert!(
            stats.peak_bytes <= MARK + BLOCK,
            "peak {} over the bound",
            stats.peak_bytes
        );
        assert!(stats.peak_bytes >= MARK, "the mark was reached");
        assert_eq!(report.take(sink).unwrap().seen, accepted as u64 + 200);
    });
}

/// R2b: an empty pool is a full queue. Credits come back only when the last holder drops a
/// block, so a producer can never have more blocks out than the pool holds.
#[test]
fn r2_pool_credits_pace_the_producer() {
    within(30, || {
        const CREDITS: usize = 8;
        let pool = BlockPool::new(CREDITS, 256);
        let (gate_tx, gate_rx) = mpsc::channel();
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        // The queue could hold 64: the pool is the limit.
        let q = g.queue(inlet, Queue::blocks(64).wake_batch(4));
        let sink = g.add(Gated::<Buf>::new(gate_rx));
        g.subscribe(q, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let mut out = 0;
        while let Some(mut b) = tx.try_alloc() {
            b.as_words_mut()[0] = out as u64;
            tx.push_shared(b.freeze()).unwrap();
            out += 1;
            assert!(out <= 1000, "the pool never ran dry");
        }
        // Fails if pushed blocks did not keep their credit until the consumer dropped them
        // (the pool would keep handing out blocks, up to the queue's 64). The `try_alloc` that
        // found the pool empty counts as a wait.
        assert_eq!(out, CREDITS);
        assert_eq!(pool.available(), 0);
        gate_tx.send(()).unwrap();
        for _ in 0..500 {
            let b = tx.alloc_blocking().unwrap(); // waits for a credit to come back
            tx.push_shared(b.freeze()).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(report.take(sink).unwrap().seen, CREDITS as u64 + 500);
        let stats = pool.stats();
        assert_eq!(stats.min_available, 0);
        assert!(stats.waits >= 1);
        assert_eq!(pool.available(), CREDITS, "every credit came home");
    });
}

/// R2c: the device window. With the card stalled, the device stage fills exactly its window
/// and no more, however much input waits.
#[test]
fn r2_device_window_is_never_exceeded() {
    within(30, || {
        const N: u64 = 200;
        let mut card = fast_card(256);
        card.blocks_per_job = 1;
        let fpga = SimFpga::open(card);
        let window = fpga.config().window as u64;
        fpga.hold(true);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(fpga.h2d_pool());
        let q = g.queue(inlet, Queue::blocks(8));
        let dev = g.add_device(fpga.xor_stage(KEY));
        g.subscribe(q, dev);
        let back = g.queue(dev, Queue::blocks(8));
        let out = g.outlet(back);
        let mut running = g.start(&Runtime::new()).unwrap();
        let handle = running.handle();
        let mut tx = running.inlet(inlet);
        let drain = drain_xor(running.outlet(out));
        let pushed = Arc::new(AtomicU64::new(0));
        let producer = {
            let (fpga, pushed) = (fpga.clone(), Arc::clone(&pushed));
            thread::spawn(move || {
                for i in 0..N {
                    let mut b = tx.alloc_blocking().unwrap();
                    fpga.audit_alloc(&b);
                    fill(b.as_words_mut(), 0, i);
                    tx.push_shared(b.freeze()).unwrap();
                    pushed.store(i + 1, SeqCst);
                }
                tx.close().unwrap();
            })
        };
        wait_until("the window is full", || {
            fpga.stats().max_in_flight == window
        });
        // More input waits behind the window: the stage has more to submit, and must not.
        wait_until("input backs up", || pushed.load(SeqCst) >= window + 4);
        // The stage records its peaks just after each submit, in Relaxed counters, so one
        // snapshot may lag the card (Miri's weak-memory emulation shows it): let it catch up.
        wait_until("the stage records the full window", || {
            handle.device_stats(&dev).unwrap().max_jobs_in_flight as u64 >= window
        });
        let stalled = handle.device_stats(&dev).unwrap();
        assert_eq!(stalled.max_jobs_in_flight as u64, window, "{stalled:?}");
        assert_eq!(fpga.stats().max_in_flight, window);
        fpga.hold(false);
        producer.join().unwrap();
        let (n, problems) = drain.join().unwrap();
        let mut report = running.wait().unwrap();
        assert_eq!(n, N);
        assert!(problems.is_empty(), "{problems:?}");
        // Exactly the window: fails if the stage submitted past it while the card was stalled
        // (above) or if the test never saturated it (below).
        let stage = report.device(&dev).unwrap();
        assert_eq!(stage.max_jobs_in_flight as u64, window);
        drop(report.take_device(dev));
        let s = fpga.stats();
        assert_eq!(s.max_in_flight, window);
        assert_eq!(s.ownership_violations, 0, "{:?}", s.log);
    });
}

/// R2d: a lossy tap never slows its producer: with the tap's consumer stuck, the producer
/// still pushes everything; the tap's counts are exact.
#[test]
fn r2_lossy_tap_never_stalls_the_producer() {
    within(30, || {
        const N: u64 = 5000;
        let (gate_tx, gate_rx) = mpsc::channel();
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(16));
        let count = g.add(Count::default());
        g.subscribe(q, count);
        let stuck = g.add(Gated::<u64>::new(gate_rx));
        let tap = g.subscribe_with(
            q,
            stuck,
            TeePolicy::Lossy {
                capacity: Hwm::Blocks(4),
            },
        );
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        // Fails by hanging (caught by `within`) if the tap held the producer back: its
        // consumer does not move until every block has been pushed and the inlet closed.
        for i in 0..N {
            tx.push(i).unwrap();
        }
        tx.close().unwrap();
        gate_tx.send(()).unwrap();
        let mut report = running.wait().unwrap();
        let t = report.edge(&tap).unwrap();
        assert_eq!(t.delivered + t.dropped, N, "{t:?}");
        assert!(t.dropped > 0 && t.delivered < N / 10, "{t:?}");
        assert_eq!(report.take(stuck).unwrap().seen, t.delivered);
        assert_eq!(report.take(count).unwrap().0, N);
    });
}

// ===================================================================================== R3

/// A processor of the wrong block type, for the type check of `insert_dyn`.
struct U32Pass;
impl Processor for U32Pass {
    type In = u32;
    type Out = u32;
    fn process(&mut self, input: Input<'_, u32>, out: &mut Emitter<'_, u32>) {
        out.forward(input);
    }
}

/// Mark's range check: it saw exactly the sequence numbers `from..to`.
fn assert_saw(name: &str, m: &Mark, from: u64, to: u64) {
    assert!(from <= to, "{name}: {from}..{to}");
    assert_eq!(m.blocks, to - from, "{name} block count ({from}..{to})");
    assert_eq!(m.gaps, 0, "{name} gaps");
    if to > from {
        assert_eq!(
            (m.first, m.last),
            (Some(from), Some(to - 1)),
            "{name} range"
        );
    }
}

/// R3a: the graph is validated before anything runs.
#[test]
fn r3_invalid_graphs_are_refused_before_start() {
    struct AsyncSink;
    impl AsyncProcessor for AsyncSink {
        type In = u64;
        type Out = ();
        async fn process(
            &mut self,
            _: Input<'_, u64>,
            _: &mut AsyncEmitter<()>,
        ) -> Result<(), Reason> {
            Ok(())
        }
    }
    // Fan-in into an async processor needs an explicit merge.
    let mut g = Graph::new();
    let a = g.inlet::<u64>();
    let b = g.inlet::<u64>();
    let qa = g.queue(a, Queue::blocks(4));
    let qb = g.queue(b, Queue::blocks(4));
    let s = g.add_async(AsyncSink);
    g.subscribe(qa, s);
    g.subscribe(qb, s);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::FanInAcrossPipes { .. })
    ));
    // A DMA pool smaller than what the graph can hold out of it would deadlock: refused.
    let fpga = SimFpga::open(SimConfig {
        h2d_bufs: 2,
        ..fast_card(256)
    });
    let mut g = Graph::new();
    let inlet = g.inlet_with_pool(fpga.h2d_pool());
    let q = g.queue(inlet, Queue::blocks(4));
    let dev = g.add_device(fpga.xor_stage(KEY));
    g.subscribe(q, dev);
    let back = g.queue(dev, Queue::blocks(4));
    let _ = g.outlet(back);
    assert!(matches!(
        g.start(&Runtime::new()),
        Err(BuildError::PoolTooSmall { capacity: 2, .. })
    ));
}

/// R3b: a running graph takes processors at every kind of position, and gives them back,
/// while a producer pushes; every edit is exact.
#[test]
fn r3_processors_inserted_and_removed_while_running() {
    within(60, || {
        const N: u64 = 40_000 / MIRI_SHRINK;
        const HELD: u64 = 4_000 / MIRI_SHRINK;
        let tokio = tokio_rt();
        let rt = Runtime::new().with("io", Tokio::new(tokio.handle().clone()));
        let io = rt.get("io").unwrap();

        //   inlet ─▶ Stamp ═e_sc═▶ Crc32 ─▶ q ─e_check─▶ SeqCheck
        let mut g = Graph::new();
        let inlet = g.inlet::<Buf>();
        let stamp = g.add(Stamp::default());
        let crc = g.add(Crc32::default());
        g.connect(inlet, stamp);
        let e_sc = g.connect(stamp, crc);
        let q = g.queue(crc, Queue::blocks(64));
        let check = g.add(SeqCheck::default());
        let e_check = g.subscribe(q, check);
        let mut running = g.start(&rt).unwrap();
        let h = running.handle();
        let mut tx = running.inlet(inlet);

        // The producer holds its last blocks back until the edits are done, so they land
        // while the graph runs; the script waits on its progress (a hang-guarded wait).
        let pushed = Arc::new(AtomicU64::new(0));
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let producer = {
            let pushed = Arc::clone(&pushed);
            thread::spawn(move || {
                for i in 0..N {
                    if i == N - HELD {
                        tx.flush();
                        let _ = gate_rx.recv();
                    }
                    let mut b = Buf::heap(256);
                    fill(b.as_words_mut(), 0, i);
                    tx.push(b).unwrap();
                    pushed.store(i + 1, SeqCst);
                }
                tx.close().unwrap();
            })
        };
        let after = |n: u64| wait_until("the producer gets on", || pushed.load(SeqCst) >= n);

        after(2_000 / MIRI_SHRINK);
        let topo = h.describe();
        // G6: a processor of the wrong block type is refused, and nothing changes.
        let wrong = h
            .insert_dyn(e_check.into(), DynProcessor::new(U32Pass))
            .wait();
        assert!(matches!(wrong, Err(EditError::TypeMismatch { .. })));
        assert_eq!(h.describe().edges.len(), topo.edges.len());

        // On a fused edge inside the inlet's own segment (taken from the pushing thread's
        // lock bias): its switch_seq counts the inlet's pushes, which Stamp numbers.
        let m1 = h.insert(&e_sc, Mark::default()).wait().unwrap();
        after(6_000 / MIRI_SHRINK);
        // Producer side, before q's writer: q's write positions (= Stamp's numbers).
        let m2 = h.insert(&q.input(), Mark::default()).wait().unwrap();
        after(10_000 / MIRI_SHRINK);
        // Consumer side, at the head of SeqCheck's pipe: q's read positions.
        let m3 = h.insert(&e_check, Mark::default()).wait().unwrap();
        after(14_000 / MIRI_SHRINK);
        // A lockstep fragment on a spare cursor slot.
        let mut f = Fragment::<Buf>::new();
        let entry = f.entry();
        let m4 = f.add(Mark::default());
        f.connect(entry, m4);
        let tap = h.attach(&q, f, TeePolicy::Lockstep).wait().unwrap();
        after(18_000 / MIRI_SHRINK);
        let r3 = h.remove(&m3.value, Removal::Drain).wait().unwrap();
        // A cursor handoff to an async processor on Tokio (e_check is q -> SeqCheck again).
        let zip = h
            .insert_async(&e_check, Compress::default(), Queue::blocks(64), &io)
            .wait()
            .unwrap();
        after(24_000 / MIRI_SHRINK);
        let r1 = h.remove(&m1.value, Removal::Drain).wait().unwrap();
        let r2 = h.remove(&m2.value, Removal::Discard).wait().unwrap();
        let det = h.detach(&tap.value).wait().unwrap();
        // Awaited from async code: the removal completes later, once Compress's pipe has
        // handed the subscription back, so the future really suspends.
        let unzip = tokio
            .block_on(async { h.remove_async(&zip.value, Removal::Drain).await })
            .unwrap();
        gate_tx.send(()).unwrap();
        producer.join().unwrap();
        let mut report = running.wait().unwrap();

        // G1/G2: every block exactly once, in order, CRC intact, across all nine edits. Fails
        // if any splice, handoff or handback lost, duplicated or reordered a block.
        let c = report.take(check).unwrap();
        assert_eq!(
            (c.blocks, c.violations, c.crc_errors),
            (N, 0, 0),
            "{:?}",
            c.first_problem
        );
        // G3: each inserted processor saw exactly the blocks from its switch_seq up to its
        // removal's. Fails if a switch_seq were off by one or an edit applied mid-batch.
        assert_saw("fused insert", &r1.value, m1.switch_seq, r1.switch_seq);
        assert_saw(
            "producer-side insert",
            &r2.value,
            m2.switch_seq,
            r2.switch_seq,
        );
        assert_saw(
            "consumer-side insert",
            &r3.value,
            m3.switch_seq,
            r3.switch_seq,
        );
        let m4 = report.take(m4).unwrap();
        assert_saw("lockstep fragment", &m4, tap.switch_seq, det.switch_seq);
        // remove_async hands the processor back.
        let z = &unzip.value;
        assert_eq!(z.blocks, unzip.switch_seq - zip.switch_seq, "handoff range");
        assert_eq!((z.first, z.gaps), (Some(zip.switch_seq), 0));
        // Every edit landed mid-stream (and before the held-back tail).
        for (name, s) in [
            ("m1", m1.switch_seq),
            ("m2", m2.switch_seq),
            ("m3", m3.switch_seq),
            ("tap", tap.switch_seq),
            ("zip", zip.switch_seq),
            ("unzip", unzip.switch_seq),
        ] {
            assert!(0 < s && s <= N - HELD, "{name} at {s}");
        }
        assert_eq!(report.take(stamp).unwrap().next, N);
    });
}

// ===================================================================================== R4

/// An executor written outside the crate: one thread that runs all its pipes cooperatively
/// with `Pipe::poll_run`, parking when none can move. It parks without a timeout, so it relies
/// on the documented waker contract alone (with `set_wake_batch(1)`, as `Pipe` asks of such
/// executors): a missed wakeup hangs the test.
#[derive(Clone)]
struct OneThread {
    inbox: mpsc::Sender<Pipe>,
    thread: thread::Thread,
    spawned: Arc<AtomicUsize>,
    /// Miri: joined at the end of the test (Miri fails a test that leaves a thread running).
    #[cfg(miri)]
    join: Arc<std::sync::Mutex<Option<thread::JoinHandle<()>>>>,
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

impl OneThread {
    fn new() -> Self {
        let (inbox, rx) = mpsc::channel::<Pipe>();
        let handle = thread::Builder::new()
            .name("one-thread-exec".into())
            .spawn(move || {
                let waker = Waker::from(Arc::new(Unpark(thread::current())));
                let mut cx = Context::from_waker(&waker);
                let mut pipes: Vec<Pipe> = Vec::new();
                let mut open = true;
                loop {
                    loop {
                        match rx.try_recv() {
                            Ok(p) => pipes.push(p),
                            Err(mpsc::TryRecvError::Empty) => break,
                            Err(mpsc::TryRecvError::Disconnected) => {
                                open = false;
                                break;
                            }
                        }
                    }
                    if !open && pipes.is_empty() {
                        return;
                    }
                    let mut busy = false;
                    pipes.retain_mut(|p| match p.poll_run(&mut cx, 64) {
                        Step::Done => false,
                        Step::Yield => {
                            busy = true;
                            true
                        }
                        Step::Wait => true,
                    });
                    if !busy {
                        // A wake since the poll left a token, so this returns at once.
                        thread::park();
                    }
                }
            })
            .expect("spawn the executor thread");
        Self {
            inbox,
            thread: handle.thread().clone(),
            spawned: Arc::new(AtomicUsize::new(0)),
            #[cfg(miri)]
            join: Arc::new(std::sync::Mutex::new(Some(handle))),
        }
    }
}

impl Executor for OneThread {
    fn caps(&self) -> Caps {
        Caps {
            may_block: false,
            reactor: None,
        }
    }
    fn spawn(&self, mut pipe: Pipe) -> Result<(), SpawnError> {
        // No park timeout here: every publish must wake the pipe (see `Pipe::set_wake_batch`).
        pipe.set_wake_batch(1);
        self.spawned.fetch_add(1, SeqCst);
        self.inbox
            .send(pipe)
            .map_err(|_| SpawnError("the executor thread is gone".into()))?;
        self.thread.unpark();
        Ok(())
    }
}

enum Feed {
    /// Producers fill the card's own DMA buffers (zero-copy).
    Byob,
    /// Producers push heap buffers: the card bounces them through staging buffers.
    HostMemory,
}

/// Runs N blocks through the card's XOR stage on executor `exec` (None: the default
/// Threads); returns the card's statistics and the outlet's count.
fn xor_through(exec: Option<(&str, Runtime)>, feed: Feed) -> (demo::sim_fpga::FpgaStats, u64) {
    const N: u64 = 3000 / MIRI_SHRINK;
    let fpga = SimFpga::open(fast_card(1024));
    let rt = exec
        .as_ref()
        .map_or_else(Runtime::new, |(_, rt)| rt.clone());
    let mut g = Graph::new();
    let (byob, host) = match feed {
        Feed::Byob => (Some(g.inlet_with_pool(fpga.h2d_pool())), None),
        Feed::HostMemory => (None, Some(g.inlet::<Buf>())),
    };
    let q = match (byob, host) {
        (Some(i), _) => g.queue(i, Queue::blocks(16)),
        (_, Some(i)) => g.queue(i, Queue::blocks(16)),
        _ => unreachable!(),
    };
    let dev = g.add_device(fpga.xor_stage(KEY));
    g.subscribe(q, dev);
    if let Some((name, _)) = &exec {
        g.place(dev, name);
    }
    let back = g.queue(dev, Queue::blocks(16));
    let out = g.outlet(back);
    let mut running = g.start(&rt).unwrap();
    let drain = drain_xor(running.outlet(out));
    match (byob, host) {
        (Some(i), _) => {
            let mut tx = running.inlet(i);
            for n in 0..N {
                let mut b = tx.alloc_blocking().unwrap();
                fpga.audit_alloc(&b);
                fill(b.as_words_mut(), 0, n);
                tx.push_shared(b.freeze()).unwrap();
            }
            tx.close().unwrap();
        }
        (_, Some(i)) => {
            let mut tx = running.inlet(i);
            for n in 0..N {
                let mut b = Buf::heap(1024);
                fill(b.as_words_mut(), 0, n);
                tx.push(b).unwrap();
            }
            tx.close().unwrap();
        }
        _ => unreachable!(),
    }
    let (got, problems) = drain.join().unwrap();
    assert!(problems.is_empty(), "{problems:?}");
    let mut report = running.wait().unwrap();
    assert_eq!(report.device(&dev).unwrap().blocks, N);
    drop(report.take_device(dev));
    drop(report);
    assert_eq!(fpga.audit(), 0, "buffers left on the card");
    let h2d = fpga.h2d_pool();
    assert_eq!(h2d.available(), h2d.capacity(), "H2D credits home");
    let d2h = fpga.d2h_pool();
    assert_eq!(d2h.available(), d2h.capacity(), "D2H credits home");
    (fpga.stats(), got)
}

/// R4a: the same out-of-crate device runs on the default Threads executor, on Tokio, and on
/// an executor written in this file; inputs reach it zero-copy (BYOB) or bounced.
#[test]
fn r4_device_on_three_executors() {
    within(60, || {
        const N: u64 = 3000 / MIRI_SHRINK;
        let tokio = tokio_rt();
        let custom = OneThread::new();
        let runs = [
            ("threads/byob", xor_through(None, Feed::Byob)),
            (
                "tokio/host",
                xor_through(
                    Some((
                        "io",
                        Runtime::new().with("io", Tokio::new(tokio.handle().clone())),
                    )),
                    Feed::HostMemory,
                ),
            ),
            (
                "custom/byob",
                xor_through(
                    Some(("mine", Runtime::new().with("mine", custom.clone()))),
                    Feed::Byob,
                ),
            ),
        ];
        for (name, (s, got)) in &runs {
            // Every output block was XOR-checked against its producer, in order (drain_xor).
            assert_eq!(*got, N, "{name}");
            // Fails if a buffer went back to its pool (or was written) while the card owned
            // it: see `ownership_checks_catch_injected_bugs` for the checks catching that.
            assert_eq!(s.ownership_violations, 0, "{name}: {:?}", s.log);
            assert!(
                s.max_in_flight >= 1 && s.max_in_flight <= 4,
                "{name}: {}",
                s.max_in_flight
            );
            assert_eq!(s.blocks, N, "{name}");
        }
        // Zero-copy from producer to card with lent buffers; one copy each from host memory.
        assert_eq!(runs[0].1 .0.bounces, 0);
        assert_eq!(runs[1].1 .0.bounces, N);
        assert_eq!(runs[2].1 .0.bounces, 0);
        // Fails if placement ignored the out-of-crate executor: the device's pipe went to it.
        assert_eq!(custom.spawned.load(SeqCst), 1);
        // Miri: end the executor thread. It parks with no timeout, so after its last sender is
        // gone it must be woken to see the disconnect and return.
        #[cfg(miri)]
        {
            let (exec, join) = (custom.thread.clone(), Arc::clone(&custom.join));
            drop(custom);
            exec.unpark();
            join.lock().unwrap().take().unwrap().join().unwrap();
        }
    });
}

/// R4b: an abort while the card holds jobs: the stage quiesces the card before it releases a
/// single buffer, on a thread (`quiesce`) and on Tokio (`poll_quiesce`, never blocking a
/// worker).
#[test]
fn r4_abort_with_jobs_on_the_card_quiesces_first() {
    within(60, || {
        for on_tokio in [false, true] {
            let tokio = tokio_rt();
            let mut card = fast_card(256);
            card.blocks_per_job = 1;
            let fpga = SimFpga::open(card);
            let window = fpga.config().window as u64;
            fpga.hold(true);
            let rt = Runtime::new().with("io", Tokio::new(tokio.handle().clone()));
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(fpga.h2d_pool());
            let q = g.queue(inlet, Queue::blocks(8));
            let dev = g.add_device(fpga.xor_stage(KEY));
            g.subscribe(q, dev);
            if on_tokio {
                g.place(dev, "io");
            }
            let back = g.queue(dev, Queue::blocks(8));
            let out = g.outlet(back);
            let mut running = g.start(&rt).unwrap();
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            for i in 0..window + 2 {
                let mut b = tx.alloc_blocking().unwrap();
                fill(b.as_words_mut(), 0, i);
                tx.push_shared(b.freeze()).unwrap();
            }
            tx.flush();
            wait_until("the card holds a full window", || {
                fpga.stats().max_in_flight == window
            });
            handle
                .stop(Stop::Abort(Reason::msg("operator abort")))
                .wait()
                .unwrap();
            let result = running.wait();
            assert!(
                matches!(result, Err(FlowError::Aborted(_))),
                "{:?}",
                result.err()
            );
            drop((tx, rx, handle));
            let s = fpga.stats();
            // Non-vacuous: the card held a full window when the quiesce began, and cancelled
            // it without running a job.
            assert_eq!(s.on_card_at_quiesce, window, "on_tokio={on_tokio}");
            assert_eq!((s.quiesces, s.cancelled, s.jobs), (1, window, 0));
            let (h2d, d2h) = (fpga.h2d_pool(), fpga.d2h_pool());
            // Fails if the stage let go of the inputs on the card before the card stopped:
            // their credits would have been free when the quiesce ended.
            assert!(
                s.h2d_free_at_quiesce <= (h2d.capacity() as u64) - window,
                "{} of {} H2D credits free while the card held {window} inputs",
                s.h2d_free_at_quiesce,
                h2d.capacity()
            );
            // Fails if a buffer was taken back twice or never (tags), or leaked (credits).
            assert_eq!(s.ownership_violations, 0, "{:?}", s.log);
            assert_eq!(fpga.audit(), 0);
            assert_eq!(h2d.available(), h2d.capacity(), "on_tokio={on_tokio}");
            assert_eq!(d2h.available(), d2h.capacity(), "on_tokio={on_tokio}");
        }
    });
}

/// The ownership checks are live: glue bugs that break the ownership protocol are caught (so
/// "0 ownership violations" elsewhere means something).
#[test]
fn ownership_checks_catch_injected_bugs() {
    within(60, || {
        let run = |inject: Inject| {
            const N: u64 = 2000 / MIRI_SHRINK;
            let fpga = SimFpga::open(SimConfig {
                inject,
                ..fast_card(256)
            });
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(fpga.h2d_pool());
            let q = g.queue(inlet, Queue::blocks(8));
            let dev = g.add_device(fpga.xor_stage(KEY));
            g.subscribe(q, dev);
            let back = g.queue(dev, Queue::blocks(8));
            let out = g.outlet(back);
            let mut running = g.start(&Runtime::new()).unwrap();
            let drain = drain_xor(running.outlet(out));
            let mut tx = running.inlet(inlet);
            for i in 0..N {
                let mut b = tx.alloc_blocking().unwrap();
                fpga.audit_alloc(&b);
                fill(b.as_words_mut(), 0, i);
                tx.push_shared(b.freeze()).unwrap();
            }
            tx.close().unwrap();
            let (got, _) = drain.join().unwrap();
            assert_eq!(got, N);
            let mut report = running.wait().unwrap();
            drop(report.take_device(dev));
            drop(report);
            let stuck = fpga.audit();
            (fpga.stats().ownership_violations, stuck)
        };
        assert_eq!(run(Inject::None), (0, 0));
        // The card finds host-owned buffers in its jobs.
        let (v, _) = run(Inject::ReleaseAtSubmit);
        assert!(v > 0, "ReleaseAtSubmit went unnoticed");
        // The pool hands out buffers the card still owns, and they are left on it at the end.
        let (v, stuck) = run(Inject::KeepAtRetire);
        assert!(
            v > 0 && stuck > 0,
            "KeepAtRetire went unnoticed ({v}, {stuck})"
        );
    });
}

// ===================================================================================== helpers' tests

#[test]
fn crc32c_matches_the_reference() {
    // The standard check value of CRC-32C.
    assert_eq!(crc32c(0, b"123456789"), 0xE306_9283);
    assert_eq!(crc32c_soft(0, b"123456789"), 0xE306_9283);
    let data: Vec<u8> = (0..4099u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    for (start, len) in [(0, 0), (0, 1), (3, 7), (1, 64), (5, 1000), (0, 4099)] {
        let s = &data[start..start + len];
        assert_eq!(crc32c(0, s), crc32c_soft(0, s), "{start}+{len}");
        // Continuing a CRC equals computing it at once.
        let (a, b) = s.split_at(len / 3);
        assert_eq!(crc32c(crc32c(0, a), b), crc32c_soft(0, s));
    }
}

#[test]
fn block_layout_round_trips() {
    let mut b = Buf::heap(512);
    fill(b.as_words_mut(), 1, 42);
    b.as_words_mut()[W_SEQ] = 9;
    let crc = block_crc(&b);
    let k = u64::from_ne_bytes([KEY; 8]);
    let xored: Vec<u64> = b.as_words().iter().map(|w| w ^ k).collect();
    assert_eq!(verify_output(&xored, KEY), Ok((1, 42, 9)));
    let mut broken = xored.clone();
    broken[17] ^= 1;
    assert!(verify_output(&broken, KEY).is_err());
    b.as_words_mut()[20] ^= 1;
    assert_ne!(block_crc(&b), crc);
}
