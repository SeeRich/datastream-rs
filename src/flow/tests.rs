//! Graph-level tests for the publication, wakeup and lock-holding rules of the hot paths:
//! unfenced publishes (bounded delivery for trickle producers on both executors), owned runs
//! (every block dropped exactly once) and the inlet's held segment lock.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use super::{
    ByteLen, Emitter, FlowError, Graph, Input, Processor, Queue, Reason, Runtime, Threads,
    WaitStrategy,
};

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(secs * MIRI_SLACK))
        .expect("did not finish in time (lost wakeup or hang)")
}

/// Records when each block arrived.
struct Stamp(Arc<Mutex<Vec<(u64, Instant)>>>);
impl Processor for Stamp {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.0.lock().unwrap().push((*input, Instant::now()));
    }
}

/// Pushes single blocks with long pauses in between (so the consumer has parked each time and
/// no later push can rescue a missed wakeup), and returns how long each took to arrive.
fn trickle(
    rt: &Runtime,
    cfg: Queue,
    pushes: u64,
    pause: Duration,
    give_up: Duration,
) -> Vec<Duration> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, cfg);
    let s = g.add(Stamp(Arc::clone(&seen)));
    g.subscribe(q, s);
    let mut running = g.start(rt).unwrap();
    let mut tx = running.inlet(inlet);
    let mut latency = Vec::new();
    for i in 0..pushes {
        thread::sleep(pause);
        let sent = Instant::now();
        tx.push(i).unwrap();
        let arrived = loop {
            if let Some(&(v, at)) = seen.lock().unwrap().last() {
                if v == i {
                    break at;
                }
            }
            assert!(
                sent.elapsed() < give_up,
                "block {i} not delivered within {give_up:?} of an isolated push"
            );
            thread::sleep(Duration::from_micros(100));
        };
        latency.push(arrived.saturating_duration_since(sent));
    }
    tx.close().unwrap();
    running.wait().unwrap();
    latency
}

/// A thread consumer with a wake batch above 1 parks on a partial batch; an isolated push
/// (published without a fence) reaches it at the latest at its park timeout.
#[test]
fn trickle_push_reaches_a_parked_thread_consumer_within_its_park_timeout() {
    let timeout = Duration::from_millis(2);
    let rt = Runtime::new().with(
        Runtime::DEFAULT,
        Threads::new(WaitStrategy::Block { batch: 64, timeout }),
    );
    let latency = within(30, move || {
        trickle(
            &rt,
            Queue::blocks(64).wake_batch(64),
            6,
            Duration::from_millis(20),
            Duration::from_secs(2),
        )
    });
    // The timeout plus scheduling slack; a missed wakeup without the timeout backstop would
    // wait for the next push (20 ms later) and fail the give-up check on the last block.
    let worst = latency.iter().max().unwrap();
    assert!(*worst < Duration::from_millis(250), "{latency:?}");
}

/// The same with a wake batch of 1 and no usable timeout: the subscriber is eager, every publish
/// is fenced, and each isolated push wakes it at once.
#[test]
fn trickle_push_wakes_an_eager_thread_consumer_without_a_timeout() {
    let rt = Runtime::new().with(
        Runtime::DEFAULT,
        Threads::new(WaitStrategy::Block {
            batch: 1,
            timeout: Duration::from_secs(60),
        }),
    );
    let latency = within(30, move || {
        trickle(
            &rt,
            Queue::blocks(64).wake_batch(1),
            6,
            Duration::from_millis(20),
            Duration::from_secs(5),
        )
    });
    assert!(
        latency.iter().all(|d| *d < Duration::from_secs(1)),
        "{latency:?}"
    );
}

/// On Tokio (no park timeout) subscriptions are eager by default: each isolated push wakes the
/// task promptly. A missed wakeup would leave the block waiting forever.
#[cfg(feature = "tokio")]
#[test]
fn trickle_push_wakes_a_tokio_consumer_promptly() {
    use super::Tokio;
    let latency = within(30, move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        let runtime = Runtime::new().with(Runtime::DEFAULT, Tokio::new(rt.handle().clone()));
        let latency = trickle(
            &runtime,
            Queue::blocks(64).wake_batch(64),
            6,
            Duration::from_millis(20),
            Duration::from_secs(5),
        );
        drop(runtime);
        rt.shutdown_timeout(Duration::from_secs(1));
        latency
    });
    assert!(
        latency.iter().all(|d| *d < Duration::from_secs(1)),
        "{latency:?}"
    );
}

/// A Tokio task parks without a timeout, so with `Tokio::wake_batch(n > 1)` the push that fills
/// its batch must still wake it (its subscription is kept eager): bursts of exactly one batch,
/// pushed once both consumers are parked and never flushed, each arrive, through a sync pipe
/// and through an async head. Before, the filling push skipped its fence and could miss a task
/// that was parking just then, which slept until the next push. The loom model
/// `no_timeout_subscriber_is_woken_by_the_publish_that_fills_its_batch` has that exact
/// interleaving and is what guards it: the wait below orders each park before the burst, so
/// even an unfenced publish would see it here. This test checks that both subscriptions are
/// eager while parked (`Tokio::spawn` makes them no-timeout), and that whole-batch bursts reach
/// parked consumers end to end.
///
/// A task's batch counts from where it parks (cursor + batch), so each burst must start on
/// parked consumers: one still running when a burst begins reads part of it, parks inside it
/// and then, by design, waits for its own batch. A sleep does not guarantee that (under Miri,
/// 2 ms of virtual time is a few hundred basic blocks of another thread), so the test waits
/// until both are parked and committed (`Inlet::test_parked_at`; the loom model
/// `no_timeout_subscriber_parked_at_p_is_woken_by_the_publish_of_p_plus_batch` checks that
/// this is precondition enough).
#[cfg(feature = "tokio")]
#[test]
fn tokio_task_with_a_wake_batch_is_woken_by_the_push_that_fills_it() {
    use super::{AsyncEmitter, AsyncProcessor, Tokio};

    struct Relay;
    impl AsyncProcessor for Relay {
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

    const BATCH: u64 = 4;
    within(60, move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        let runtime = Runtime::new().with(
            Runtime::DEFAULT,
            Tokio::new(rt.handle().clone()).wake_batch(BATCH as usize),
        );
        let seen = Arc::new(Mutex::new(Vec::new()));
        let relayed = Arc::new(Mutex::new(Vec::new()));
        let mut g = Graph::new();
        let inlet = g.inlet::<u64>();
        let q = g.queue(inlet, Queue::blocks(64).wake_batch(64));
        let s = g.add(Stamp(Arc::clone(&seen)));
        g.subscribe(q, s);
        let relay = g.add_async(Relay);
        g.subscribe(q, relay);
        let tail = g.add(Stamp(Arc::clone(&relayed)));
        g.connect(relay, tail);
        let mut running = g.start(&runtime).unwrap();
        let mut tx = running.inlet(inlet);
        let mut sent = 0;
        for _ in 0..20 {
            let parked_by = Instant::now() + Duration::from_secs(10);
            while !tx.test_parked_at(sent) {
                assert!(
                    Instant::now() < parked_by,
                    "the consumers did not park at {sent}"
                );
                thread::sleep(Duration::from_micros(100));
            }
            // Both parked, so both wait in their park-time mode: the sync pipe no-timeout since
            // `Tokio::spawn`, the async head through `set_wait(BATCH, no_timeout)` with the mark
            // `Tokio::spawn` gave it. Both must count eager: the wait above orders each park
            // before the burst, so delivery alone would not show a lazy one.
            assert_eq!(
                tx.test_eager_subscribers(),
                2,
                "eager while parked at {sent}"
            );
            for _ in 0..BATCH {
                tx.push(sent).unwrap();
                sent += 1;
            }
            let give_up = Instant::now() + Duration::from_secs(10);
            for log in [&seen, &relayed] {
                while log.lock().unwrap().len() < sent as usize {
                    assert!(
                        Instant::now() < give_up,
                        "a full batch of {BATCH} was not delivered without a flush (sent {sent})"
                    );
                    thread::sleep(Duration::from_micros(100));
                }
            }
        }
        tx.close().unwrap();
        running.wait().unwrap();
        drop(runtime);
        rt.shutdown_timeout(Duration::from_secs(1));
        for log in [&seen, &relayed] {
            let got: Vec<u64> = log.lock().unwrap().iter().map(|&(v, _)| v).collect();
            assert_eq!(got, (0..sent).collect::<Vec<_>>());
        }
    });
}

/// Counts drops: every block must be dropped exactly once, whether its consumer took it out of
/// the queue (owned delivery, dropped downstream) or read it in place (dropped by the queue's
/// producer when it reclaims or overwrites the slot).
struct Counted(u64, Arc<AtomicUsize>);
impl Drop for Counted {
    fn drop(&mut self) {
        self.1.fetch_add(1, Relaxed);
    }
}
impl ByteLen for Counted {
    fn byte_len(&self) -> usize {
        8
    }
}

struct Check {
    next: u64,
    owned: usize,
}
impl Processor for Check {
    type In = Counted;
    type Out = ();
    fn process(&mut self, input: Input<'_, Counted>, _: &mut Emitter<'_, ()>) {
        assert_eq!(input.0, self.next, "blocks arrive in order");
        self.next += 1;
        // By value and unique only under owned delivery (a borrowed input clones the handle).
        if input.into_shared().try_into_writable().is_ok() {
            self.owned += 1;
        }
    }
}

/// One subscriber takes every block (owned runs; the producer skips those slots and writes over
/// them without dropping), then a second one shares the queue for a while and leaves, which ends
/// and restarts the owned run. Every block is dropped exactly once and nothing leaks.
#[test]
fn every_block_is_dropped_once_across_owned_runs() {
    const N: u64 = 50_000;
    let drops = Arc::new(AtomicUsize::new(0));
    let mut g = Graph::new();
    let inlet = g.inlet::<Counted>();
    let q = g.queue(inlet, Queue::blocks(8).wake_batch(1));
    let check = g.add(Check { next: 0, owned: 0 });
    g.subscribe(q, check);
    let side = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(side);
    let reader = thread::spawn(move || {
        for i in 0..1_000 {
            assert_eq!(rx.recv().unwrap().0, i);
        }
        rx.cancel(Reason::msg("seen enough"));
    });
    let d = Arc::clone(&drops);
    within(60, move || {
        for i in 0..N {
            tx.push(Counted(i, Arc::clone(&d))).unwrap();
        }
        tx.close().unwrap();
    });
    reader.join().unwrap();
    let mut report = running.wait().unwrap_or_else(|e| panic!("{e}"));
    let check = report.take(check).unwrap();
    assert_eq!(check.next, N);
    assert!(
        check.owned > 0,
        "the remaining subscriber took blocks once alone"
    );
    drop(report);
    assert_eq!(drops.load(Relaxed), N as usize);
}

// ---- the inlet's held segment lock

struct Sum(u64);
impl Processor for Sum {
    type In = u64;
    type Out = ();
    fn process(&mut self, input: Input<'_, u64>, _: &mut Emitter<'_, ()>) {
        self.0 += *input;
    }
}

/// The inlet keeps its segment's lock between pushes. `desired_size(&self)` (also from another
/// thread), moving the inlet to another thread (which then releases a lock taken elsewhere),
/// `flush` and `close` must all work with the lock held.
#[test]
fn inlet_keeps_its_lock_across_threads_and_lets_go_on_demand() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let sum = g.add(Sum(0));
    g.connect(inlet, sum);
    let q = g.queue(inlet, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    let total = within(30, move || {
        tx.push(1).unwrap(); // takes and keeps the lock
        assert_eq!(tx.desired_size(), 3);
        let tx = Arc::new(Mutex::new(tx));
        {
            let tx = Arc::clone(&tx);
            thread::spawn(move || {
                let mut tx = tx.lock().unwrap();
                tx.push(2).unwrap(); // re-takes the lock on this thread
                assert_eq!(tx.desired_size(), 2);
                tx.push(3).unwrap();
            })
            .join()
            .unwrap();
        }
        let mut tx = Arc::try_unwrap(tx).ok().unwrap().into_inner().unwrap();
        tx.flush(); // lets go of the lock
        let mut got = 0;
        for _ in 0..3 {
            got += *rx.recv().unwrap();
        }
        tx.push(4).unwrap();
        // Moved to a third thread while holding the lock taken here.
        thread::spawn(move || tx.close().unwrap()).join().unwrap();
        got += *rx.recv().unwrap();
        assert!(matches!(rx.recv(), Err(FlowError::Closed)));
        got
    });
    assert_eq!(total, 10);
    let mut report = running.wait().unwrap();
    assert_eq!(report.take(sum).unwrap().0, 10);
}

struct PanicAt(u64);
impl Processor for PanicAt {
    type In = u64;
    type Out = u64;
    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        assert!(*input != self.0, "boom at {}", self.0);
        out.forward(input);
    }
}

/// A fused stage after the inlet panics while the inlet holds the segment lock: the push fails,
/// later pushes, `desired_size` and the drop do not deadlock on the lock, and the graph reports
/// the panic.
#[test]
fn panic_after_the_inlet_releases_its_held_lock() {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let p = g.add(PanicAt(3));
    g.connect(inlet, p);
    let q = g.queue(p, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let mut rx = running.outlet(out);
    within(30, move || {
        for i in 0..3 {
            tx.push(i).unwrap();
        }
        let err = tx.push(3).unwrap_err();
        assert!(
            matches!(err.reason, FlowError::Panicked { .. }),
            "{:?}",
            err.reason
        );
        assert!(tx.push(4).is_err());
        assert!(tx.desired_size() > isize::MIN);
        drop(tx);
        // The panic aborts the stream: what was queued may be dropped, and the end is an abort.
        let mut got = Vec::new();
        let end = loop {
            match rx.recv() {
                Ok(b) => got.push(*b),
                Err(e) => break e,
            }
        };
        assert!(got.iter().copied().eq(0..got.len() as u64), "{got:?}");
        assert!(matches!(end, FlowError::Aborted(_)), "{end:?}");
    });
    assert!(matches!(running.wait(), Err(FlowError::Panicked { .. })));
}

// ---- editors

/// Editors of one segment queue on its `editors` mutex before they count themselves in the
/// flags word's 8-bit `LOCKREQ` field, so the field never counts more than the editor holding
/// the segment (AC-9: hundreds of waiting editors overflowed it into the head-op and held
/// bits). Checked inside each edit with a plain assertion, so it holds in release builds too.
#[test]
fn concurrent_editors_of_one_segment_count_once_in_its_flags_word() {
    use super::segment::{LOCKREQ, LOCKREQ_MASK};
    const EDITORS: usize = 8;
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let sum = g.add(Sum(0));
    g.connect(inlet, sum);
    let mut running = g.start(&Runtime::new()).unwrap();
    let h = running.handle();
    let ctl = h.segment_ctl(&sum);
    let mut tx = running.inlet(inlet);
    tx.push(1).unwrap();
    let counted = within(60, move || {
        let asked = Arc::new(AtomicUsize::new(0));
        let editors: Vec<_> = (0..EDITORS)
            .map(|_| {
                let (h, ctl, asked) = (h.clone(), Arc::clone(&ctl), Arc::clone(&asked));
                thread::spawn(move || {
                    asked.fetch_add(1, Relaxed);
                    h.with_processor(&sum, |_| {
                        let count = |f: usize| (f & LOCKREQ_MASK) / LOCKREQ;
                        // Hold the segment until every editor has asked for it, and a little
                        // longer: without the mutex, the waiting ones would have counted
                        // themselves in the field before blocking on the lock.
                        let mut most = count(ctl.flags());
                        let t0 = Instant::now();
                        while asked.load(Relaxed) < EDITORS
                            || t0.elapsed() < Duration::from_millis(100)
                        {
                            most = most.max(count(ctl.flags()));
                            if most == EDITORS {
                                break;
                            }
                            thread::yield_now();
                        }
                        most
                    })
                    .unwrap()
                })
            })
            .collect();
        editors
            .into_iter()
            .map(|e| e.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        counted, [1; EDITORS],
        "editors counted in LOCKREQ during an edit"
    );
    tx.push(2).unwrap();
    tx.close().unwrap();
    let mut report = running.wait().unwrap();
    assert_eq!(report.take(sum).unwrap().0, 3);
}

/// Counts its wakes. Each waker made by [`new_waker`] is distinct (`will_wake` is false
/// between them), like the new waker some executors and combinators pass on every poll.
struct NewWake(Arc<AtomicUsize>);
impl std::task::Wake for NewWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

fn new_waker(wakes: &Arc<AtomicUsize>) -> std::task::Waker {
    std::task::Waker::from(Arc::new(NewWake(Arc::clone(wakes))))
}

fn counters(n: usize) -> Vec<Arc<AtomicUsize>> {
    (0..n).map(|_| Arc::new(AtomicUsize::new(0))).collect()
}

fn loads(counters: &[Arc<AtomicUsize>]) -> Vec<usize> {
    counters.iter().map(|c| c.load(Relaxed)).collect()
}

/// The graph's end wakes each waiter (`WaitGraph`, `EditFuture`) once, through the waker it
/// was last polled with, however many distinct wakers it was polled with before; a waiter that
/// forgot its entry (dropped before the end) is not woken. Before, every poll with a waker
/// that failed `will_wake` against the listed ones added an entry, and the end woke them all.
#[test]
fn completion_keeps_one_entry_per_waiter() {
    use super::pipe::Completion;
    use std::task::Context;

    let completion = Completion::new(1, Vec::new());
    let (kept, dropped) = (counters(10), counters(10));
    let (mut a, mut b) = (None, None);
    for (ka, kb) in kept.iter().zip(&dropped) {
        assert!(completion
            .poll_done(&mut Context::from_waker(&new_waker(ka)), &mut a)
            .is_pending());
        assert!(completion
            .poll_done(&mut Context::from_waker(&new_waker(kb)), &mut b)
            .is_pending());
        assert_eq!(completion.test_waiters(), 2, "one entry per waiter");
    }
    completion.forget(&mut b);
    assert_eq!(b, None);
    assert_eq!(completion.test_waiters(), 1);
    completion.finish(Ok(()), Vec::new());
    let mut last_only = vec![0; 10];
    last_only[9] = 1;
    assert_eq!(
        loads(&kept),
        last_only,
        "the waiter that stayed is woken once, through its last waker"
    );
    assert_eq!(
        loads(&dropped),
        vec![0; 10],
        "none for the one that forgot its entry"
    );
    assert_eq!(completion.test_waiters(), 0);
    let w = new_waker(&kept[0]);
    assert!(completion
        .poll_done(&mut Context::from_waker(&w), &mut a)
        .is_ready());
}

/// An inlet into a full one-block queue, with one more block stashed, so a drain stop waits
/// for the outlet to make room.
fn stashed_drain_graph() -> (
    super::RunningGraph,
    super::Inlet<u64>,
    super::Outlet<u64>,
    super::GraphHandle,
) {
    let mut g = Graph::new();
    let inlet = g.inlet::<u64>();
    let q = g.queue(inlet, Queue::blocks(1));
    let out = g.outlet(q);
    let mut running = g.start(&Runtime::new()).unwrap();
    let mut tx = running.inlet(inlet);
    let rx = running.outlet(out);
    let h = running.handle();
    tx.push(0).unwrap();
    tx.push(1).unwrap(); // The queue is full: stashed.
    (running, tx, rx, h)
}

/// A drain stop's future (`EditFuture`) polled with a new waker each time keeps one entry among
/// the graph's waiters, and the end wakes it through the last one only.
#[test]
fn a_drain_stop_polled_with_new_wakers_keeps_one_completion_entry() {
    use std::future::{Future, IntoFuture};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    let (running, tx, mut rx, h) = stashed_drain_graph();
    let completion = Arc::clone(&running.completion);
    let mut stop = h.stop(super::Stop::Drain).into_future();
    let wakes = counters(20);
    let mut last = None;
    for c in &wakes {
        let w = new_waker(c);
        assert!(
            Pin::new(&mut stop)
                .poll(&mut Context::from_waker(&w))
                .is_pending(),
            "the stash waits for room"
        );
        assert_eq!(completion.test_waiters(), 1, "one entry for the stop");
        last = Some(w);
    }
    let last = last.unwrap();
    assert_eq!(*rx.recv().unwrap(), 0, "room for the stash");
    // The stop's own poll pushes the stash and ends the graph.
    let deadline = Instant::now() + Duration::from_secs(10 * MIRI_SLACK);
    loop {
        match Pin::new(&mut stop).poll(&mut Context::from_waker(&last)) {
            Poll::Ready(r) => break assert!(r.is_ok(), "{r:?}"),
            Poll::Pending => assert!(Instant::now() < deadline, "the drain did not finish"),
        }
        thread::sleep(Duration::from_millis(1));
    }
    let woken = loads(&wakes);
    assert_eq!(
        woken[..19],
        [0; 19],
        "earlier wakers are not woken: {woken:?}"
    );
    assert!(woken[19] >= 1, "the last waker is woken: {woken:?}");
    assert_eq!(completion.test_waiters(), 0);
    drop((stop, tx, rx, running));
}

/// A drain stop's future and a graph's future dropped while they wait take their entries among
/// the graph's waiters back, so the end does not wake them.
#[test]
fn dropped_graph_futures_take_their_completion_entries_back() {
    use std::future::{Future, IntoFuture};
    use std::pin::Pin;
    use std::task::Context;

    let (running, tx, mut rx, h) = stashed_drain_graph();
    let completion = Arc::clone(&running.completion);
    let mut stop = h.stop(super::Stop::Drain).into_future();
    let stop_wakes = Arc::new(AtomicUsize::new(0));
    assert!(Pin::new(&mut stop)
        .poll(&mut Context::from_waker(&new_waker(&stop_wakes)))
        .is_pending());
    assert_eq!(completion.test_waiters(), 1);
    // Dropping it hands the drain to a helper thread (which waits for room).
    drop(stop);
    assert_eq!(completion.test_waiters(), 0, "the stop's entry is gone");
    let mut end = Box::pin(running.into_future());
    let end_wakes = Arc::new(AtomicUsize::new(0));
    for _ in 0..3 {
        assert!(end
            .as_mut()
            .poll(&mut Context::from_waker(&new_waker(&end_wakes)))
            .is_pending());
        assert_eq!(completion.test_waiters(), 1);
    }
    drop(end);
    assert_eq!(
        completion.test_waiters(),
        0,
        "the graph future's entry is gone"
    );
    assert_eq!(*rx.recv().unwrap(), 0, "room for the stash");
    let c = Arc::clone(&completion);
    within(10, move || c.wait());
    assert_eq!(
        end_wakes.load(Relaxed),
        0,
        "the end wakes no graph future that is gone"
    );
    drop((tx, rx));
}

/// A drain stop's future whose try at the drain leaves the stash, while another driver takes
/// the full queue's producer slot from it, pushes the stash when room appears and so ends the
/// graph, all before the future checks for the end: the future returns the result at once.
/// Before, it discarded that check's `Ready` and returned `Pending` with no entry among the
/// graph's waiters and no longer in the queue's slot, so nothing would wake it again.
#[test]
fn a_drain_stop_that_another_driver_ends_meanwhile_returns_at_once() {
    use super::edit::hooks::AFTER_DRAIN_TRY;
    use std::future::{Future, IntoFuture};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    let (running, tx, rx, h) = stashed_drain_graph();
    let mut stop = h.stop(super::Stop::Drain).into_future();
    let other_wakes = Arc::new(AtomicUsize::new(0));
    let mut other = Some((rx, h.clone(), Arc::clone(&other_wakes)));
    // Runs on this thread, inside the poll below, between its try and its check.
    AFTER_DRAIN_TRY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let Some((mut rx, h, other_wakes)) = other.take() else {
                return;
            };
            // Another task's drain stop tries the drain while the queue is still full, and
            // takes its producer slot.
            let w = new_waker(&other_wakes);
            let mut o = h.stop(super::Stop::Drain).into_future();
            assert!(Pin::new(&mut o)
                .poll(&mut Context::from_waker(&w))
                .is_pending());
            assert_eq!(*rx.recv().unwrap(), 0, "room for the stash");
            assert!(
                other_wakes.load(Relaxed) >= 1,
                "room wakes the driver that tried last"
            );
            // Woken, it pushes the stash, which ends the graph.
            let r = Pin::new(&mut o).poll(&mut Context::from_waker(&w));
            assert!(
                matches!(r, Poll::Ready(Ok(_))),
                "the other driver ends the graph: {r:?}"
            );
            drop((o, rx));
        }));
    });
    let wakes = Arc::new(AtomicUsize::new(0));
    let poll = Pin::new(&mut stop).poll(&mut Context::from_waker(&new_waker(&wakes)));
    AFTER_DRAIN_TRY.with(|hook| *hook.borrow_mut() = None);
    assert!(
        other_wakes.load(Relaxed) >= 1,
        "the other driver ran inside the poll"
    );
    assert!(running.is_finished());
    assert_eq!(
        wakes.load(Relaxed),
        0,
        "nothing woke this future: returning Pending would have left it asleep"
    );
    assert!(
        matches!(poll, Poll::Ready(Ok(_))),
        "the stop sees the end it would otherwise miss: {poll:?}"
    );
    drop((stop, tx, running));
}
