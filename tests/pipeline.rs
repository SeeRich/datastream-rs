//! Building, running, ending and failing.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use datastream_rs::*;
use support::*;

#[test]
fn every_consumer_gets_every_block_in_order() {
    within(60, || {
        for inline in [false, true] {
            let p = Pipeline::new();
            let src = p.source("src", range(0, 50_000));
            let sinks: Vec<_> = (0..4)
                .map(|i| add(&p, inline, &format!("sink{i}"), Collect::default()))
                .collect();
            for sink in &sinks {
                p.connect_with(&src, sink, Queue::blocking(7)).unwrap();
            }
            p.start();
            p.wait().unwrap();
            for sink in &sinks {
                p.with(sink, |s| {
                    assert!(s.seen.iter().copied().eq(0..50_000));
                    assert_eq!(s.finished, 1);
                })
                .unwrap();
            }
        }
    });
}

#[test]
fn fan_in_keeps_the_order_of_each_upstream() {
    within(60, || {
        let p = Pipeline::new();
        let a = p.source("a", range(0, 20_000));
        let b = p.source("b", range(0, 30_000));
        let odd = p.inline_stage("odd", map(|x: Block<u64>| *x * 2 + 1));
        let even = p.inline_stage("even", map(|x: Block<u64>| *x * 2));
        let sink = p.stage("sink", Collect::default());
        p.connect(&a, &odd).unwrap();
        p.connect(&b, &even).unwrap();
        p.connect(&odd, &sink).unwrap();
        p.connect(&even, &sink).unwrap();
        p.start();
        p.wait().unwrap();
        p.with(&sink, |s| {
            let (odd, even): (Vec<u64>, Vec<u64>) = s.seen.iter().partition(|x| **x % 2 == 1);
            assert!(odd.into_iter().eq((0..20_000).map(|x| x * 2 + 1)));
            assert!(even.into_iter().eq((0..30_000).map(|x| x * 2)));
            assert_eq!(s.finished, 1);
        })
        .unwrap();
    });
}

#[test]
fn a_single_consumer_modifies_in_place_and_fan_out_copies() {
    within(20, || {
        let p = Pipeline::new();
        let input = p.inlet::<Vec<u8>>("in");
        let bump = p.stage(
            "bump",
            map(|mut b: Block<Vec<u8>>| {
                b.make_mut()[0] += 1;
                b
            }),
        );
        let (tx, rx) = mpsc::channel();
        let sink = p.stage("sink", {
            sink(move |b: Block<Vec<u8>>| Ok(tx.send((b.as_ptr() as usize, b[0]))?))
        });
        p.connect(&input, &bump).unwrap();
        p.connect(&bump, &sink).unwrap();
        p.start();

        let data = vec![1u8; 4096];
        let address = data.as_ptr() as usize;
        input.push(data).unwrap();
        assert_eq!(rx.recv().unwrap(), (address, 2), "copied without need");

        let (tx2, rx2) = mpsc::channel();
        let reader = p.stage("reader", sink2(tx2));
        p.connect(&input, &reader).unwrap();
        input.push(vec![1u8; 4096]).unwrap();
        assert_eq!(rx.recv().unwrap().1, 2);
        assert_eq!(
            rx2.recv().unwrap(),
            1,
            "a writer changed what a reader sees"
        );
        drop(input);
        p.wait().unwrap();
    });

    fn sink2(tx: mpsc::Sender<u8>) -> impl Stage<In = Vec<u8>, Out = ()> {
        sink(move |b: Block<Vec<u8>>| {
            thread::sleep(Duration::from_millis(20));
            Ok(tx.send(b[0])?)
        })
    }
}

#[test]
fn every_block_is_dropped_exactly_once() {
    struct Tracked(Arc<AtomicUsize>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    within(30, || {
        let drops = Arc::new(AtomicUsize::new(0));
        let p = Pipeline::new();
        let input = p.inlet::<Tracked>("in");
        for i in 0..3 {
            let sink = p.stage(&format!("sink{i}"), sink(|_: Block<Tracked>| Ok(())));
            p.connect_with(&input, &sink, Queue::blocking(4)).unwrap();
        }
        p.start();
        for _ in 0..10_000 {
            input.push(Tracked(drops.clone())).unwrap();
        }
        drop(input);
        p.wait().unwrap();
        assert_eq!(drops.load(Ordering::Relaxed), 10_000);
    });
}

#[test]
fn a_lossy_queue_never_holds_the_pipeline_up() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", range(0, 5_000));
        let fast = p.stage("fast", Collect::default());
        let (release, blocked) = mpsc::channel::<()>();
        let slow = p.stage(
            "slow",
            sink(move |_: Block<u64>| {
                let _ = blocked.recv(); // until `release` is dropped
                Ok(())
            }),
        );
        p.connect(&src, &fast).unwrap();
        p.connect_with(&src, &slow, Queue::lossy(4)).unwrap();
        p.start();
        while p.with(&fast, |s| s.finished).unwrap() == 0 {
            thread::sleep(Duration::from_millis(1));
        }
        drop(release);
        p.wait().unwrap();
        assert_eq!(p.with(&fast, |s| s.seen.len()).unwrap(), 5_000);
        let snapshot = p.snapshot();
        let (src, slow) = (&snapshot.nodes[0], &snapshot.nodes[2]);
        let dropped = src.edges[1].queue.unwrap().dropped;
        assert!(dropped > 0);
        assert_eq!(slow.blocks_in + dropped, 5_000);
    });
}

#[test]
fn stop_drains_what_is_in_flight() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &sink).unwrap();
        p.start();
        thread::sleep(Duration::from_millis(20));
        p.stop();
        p.wait().unwrap();
        let snapshot = p.snapshot();
        p.with(&sink, |s| {
            assert!(!s.seen.is_empty());
            assert!(s.seen.iter().copied().eq(0..s.seen.len() as u64));
            assert_eq!(s.seen.len() as u64, snapshot.nodes[0].blocks_out);
        })
        .unwrap();
    });
}

/// Where a [`Broken`] stage fails, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hook {
    Process,
    Idle,
    Finish,
}

struct Broken {
    hook: Hook,
    panics: bool,
    finished: Arc<AtomicUsize>,
}

impl Broken {
    fn fail(&self, hook: Hook) -> Result {
        match self.hook == hook {
            true if self.panics => panic!("boom"),
            true => Err("boom".into()),
            false => Ok(()),
        }
    }
}

impl Stage for Broken {
    type In = u64;
    type Out = u64;
    fn process(&mut self, block: Block<u64>, out: &mut Output<u64>) -> Result {
        if *block == 100 {
            self.fail(Hook::Process)?;
        }
        out.push(block);
        Ok(())
    }
    fn idle(&mut self, _: &mut Output<u64>) -> Result {
        self.fail(Hook::Idle)
    }
    fn finish(&mut self, _: &mut Output<u64>) -> Result {
        self.finished.fetch_add(1, Ordering::Relaxed);
        self.fail(Hook::Finish)
    }
}

/// Whatever a stage does wrong, and whichever thread it runs on: the error carries its name, the
/// pipeline stops, the stages behind it still get to the end of their stream, and the broken stage
/// is left alone.
#[test]
fn a_failing_stage_stops_the_pipeline_and_is_named() {
    within(60, || {
        for hook in [Hook::Process, Hook::Idle, Hook::Finish] {
            for (panics, inline, from_inlet) in [
                (false, false, false),
                (false, true, false),
                (true, false, false),
                (true, true, false),
                (false, true, true),
                (true, true, true),
            ] {
                if from_inlet && hook == Hook::Idle {
                    continue; // Never called there.
                }
                let case = format!("{hook:?} panics={panics} inline={inline} inlet={from_inlet}");
                let finished = Arc::new(AtomicUsize::new(0));
                let p = Pipeline::new();
                let bad = Broken {
                    hook,
                    panics,
                    finished: Arc::clone(&finished),
                };
                let bad = add(&p, inline, "bad", bad);
                let after = p.inline_stage("after", Hold::new(0));
                let sink = p.stage("sink", Collect::default());
                p.connect(&bad, &after).unwrap();
                p.connect(&after, &sink).unwrap();
                if from_inlet {
                    let input = p.inlet("in");
                    p.connect(&input, &bad).unwrap();
                    p.start();
                    while input.push(1).is_ok() && hook == Hook::Process {
                        let _ = input.push(100);
                    }
                    if hook == Hook::Process {
                        assert_eq!(input.push(1), Err(Stopped), "{case}");
                    }
                } else {
                    // Pushes nothing now and then, which is a pause for the stages inline below it.
                    let mut n = 0;
                    let src = source_fn(move |out: &mut Output<u64>| {
                        n += 1;
                        if n % 2 == 0 {
                            out.push(n / 2 - 1);
                        }
                        Ok(match hook == Hook::Finish && n > 500 {
                            true => Flow::End,
                            false => Flow::Continue,
                        })
                    });
                    let src = p.source("src", src);
                    p.connect_with(&src, &bad, Queue::blocking(2)).unwrap();
                    p.start();
                }
                let error = p.wait().expect_err(&case);
                assert_eq!(error.stage(), "bad", "{case}: {error}");
                assert!(error.to_string().contains("boom"), "{case}: {error}");
                p.with(&sink, |s| {
                    assert_eq!(s.finished, 1, "{case}");
                    assert!(s.seen.iter().all(|x| *x != 100 || hook != Hook::Process));
                })
                .unwrap();
                drop(p);
                let expected = usize::from(hook == Hook::Finish);
                assert_eq!(finished.load(Ordering::Relaxed), expected, "{case}");
            }
        }
    });
}

#[test]
fn the_first_failure_is_kept() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        for (name, hook) in [("first", Hook::Process), ("second", Hook::Finish)] {
            let bad = Broken {
                hook,
                panics: false,
                finished: Arc::default(),
            };
            p.connect(&src, &p.stage(name, bad)).unwrap();
        }
        p.start();
        assert_eq!(p.wait().unwrap_err().stage(), "first");
    });
}

#[test]
fn a_failing_stage_releases_a_thread_that_waits_for_it() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let fail = |_: Block<u64>| {
            thread::sleep(Duration::from_millis(20)); // The queue is full by now.
            Err("boom".into())
        };
        let bad = p.stage("bad", sink(fail));
        p.connect_with(&src, &bad, Queue::blocking(2)).unwrap();
        p.start();
        assert_eq!(p.wait().unwrap_err().stage(), "bad");
    });
}

/// Dropping blocks is user code as well. Here it panics wherever the library has to drop some, and
/// still every stage must get to its end.
#[test]
fn payloads_that_panic_when_dropped_do_not_hang_the_pipeline() {
    struct Grenade;
    impl Drop for Grenade {
        fn drop(&mut self) {
            if !thread::panicking() {
                panic!("on purpose");
            }
        }
    }
    /// Waits for `go` and fails, with blocks still in its queue.
    fn bad(go: mpsc::Receiver<()>) -> impl Stage<In = Grenade, Out = ()> {
        sink(move |block: Block<Grenade>| {
            std::mem::forget(block);
            let _ = go.recv();
            Err("boom".into())
        })
    }
    within(20, || {
        // The queue goes away together with the stage that reads it.
        let p = Pipeline::new();
        let input = p.inlet::<Grenade>("in");
        let (go, wait) = mpsc::channel();
        let bad1 = p.stage("bad", bad(wait));
        let after = p.stage("after", sink(|_: Block<()>| Ok(())));
        p.connect(&input, &bad1).unwrap();
        p.connect(&bad1, &after).unwrap();
        (0..20).for_each(|_| input.push(Grenade).unwrap());
        drop((input, go));
        p.start();
        assert_eq!(
            p.wait().unwrap_err().to_string(),
            "stage 'bad' failed: boom"
        );

        // Two queues go away together with the stage that writes to them.
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let all = p.stage("all", Hold::new(0));
        p.connect(&input, &all).unwrap();
        let gates = [0, 1].map(|_| {
            let (go, wait) = mpsc::channel();
            let make = p.inline_stage("make", map(|_: Block<u64>| Grenade));
            p.connect(&all, &make).unwrap();
            p.connect(&make, &p.stage("bad", bad(wait))).unwrap();
            go
        });
        let after = p.stage("after", Collect::default());
        p.connect(&all, &after).unwrap();
        p.start();
        (0..10).for_each(|i| input.push(i).unwrap());
        until(|| p.with(&after, |s| s.seen.len()).unwrap() == 10);
        drop(gates);
        thread::sleep(Duration::from_millis(50)); // Both have failed by now.
        drop(input);
        assert_eq!(
            p.wait().unwrap_err().to_string(),
            "stage 'bad' failed: boom"
        );
        assert_eq!(p.with(&after, |s| s.finished).unwrap(), 1);
    });
}

#[test]
fn idle_runs_when_the_stream_pauses() {
    within(20, || {
        // Below a stage with a thread.
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let outer = p.stage("outer", Hold::until_idle(1));
        let inner = p.inline_stage("inner", Hold::until_idle(1));
        let (tx, rx) = mpsc::channel();
        let out = p.stage("out", sink(move |x: Block<u64>| Ok(tx.send(*x)?)));
        p.connect(&input, &outer).unwrap();
        p.connect(&outer, &inner).unwrap();
        p.connect(&inner, &out).unwrap();
        p.start();
        for i in 0..100 {
            input.push(i).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok(i), "stuck");
        }

        // Below a source whose `produce` times out, like that of a socket.
        let p = Pipeline::new();
        let (feed, data) = mpsc::channel::<u64>();
        let src = p.source(
            "src",
            source_fn(move |out: &mut Output<u64>| {
                if let Ok(x) = data.recv_timeout(Duration::from_millis(1)) {
                    out.push(x);
                }
                Ok(Flow::Continue)
            }),
        );
        let hold = p.inline_stage("hold", Hold::until_idle(1));
        let (tx, rx) = mpsc::channel();
        let out = p.inline_stage("out", sink(move |x: Block<u64>| Ok(tx.send(*x)?)));
        p.connect(&src, &hold).unwrap();
        p.connect(&hold, &out).unwrap();
        p.start();
        for i in 0..20 {
            feed.send(i).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok(i), "stuck");
        }
    });
}

/// Blocks travel in groups, but no block may wait for others to make a group.
#[test]
fn blocks_do_not_wait_for_company() {
    within(20, || {
        // For a source that takes long to make the next one.
        let p = Pipeline::new();
        let (feed, data) = mpsc::channel::<u64>();
        let src = p.source(
            "src",
            source_fn(move |out: &mut Output<u64>| match data.recv() {
                Ok(x) => {
                    out.push(x);
                    Ok(Flow::Continue)
                }
                Err(_) => Ok(Flow::End),
            }),
        );
        let (tx, rx) = mpsc::channel();
        let out = p.stage("out", sink(move |x: Block<u64>| Ok(tx.send(*x)?)));
        p.connect(&src, &out).unwrap();
        p.start();
        for i in 0..20 {
            feed.send(i).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok(i), "stuck");
        }
        drop(feed);
        p.wait().unwrap();

        // For a slow stage with a full queue. Its first few results may come in a group.
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let made = Arc::new(AtomicUsize::new(0));
        let slow = p.stage("slow", {
            let made = Arc::clone(&made);
            map(move |x: Block<u64>| {
                thread::sleep(Duration::from_millis(1));
                made.fetch_add(1, Ordering::SeqCst);
                x
            })
        });
        let behind = Arc::new(Mutex::new(Vec::new()));
        let out = p.stage("out", {
            let behind = Arc::clone(&behind);
            sink(move |x: Block<u64>| {
                let newest = made.load(Ordering::SeqCst) as u64;
                behind.lock().unwrap().push(newest - *x);
                Ok(())
            })
        });
        p.connect(&input, &slow).unwrap();
        p.connect(&slow, &out).unwrap();
        (0..64).for_each(|i| input.push(i).unwrap());
        p.start();
        drop(input);
        p.wait().unwrap();
        let mut behind = behind.lock().unwrap().split_off(32);
        behind.sort();
        assert!(behind[behind.len() / 2] <= 3, "{behind:?}");
    });
}

#[test]
fn upstreams_take_turns() {
    within(20, || {
        let p = Pipeline::new();
        let sources = [0, 1].map(|i| {
            let tag = map(move |_: Block<u64>| i as u64);
            let (src, tag) = (p.source("src", numbers()), p.inline_stage("tag", tag));
            p.connect(&src, &tag).unwrap();
            tag
        });
        let sink = p.stage("sink", Collect::slow(Duration::from_micros(20)));
        for src in &sources {
            p.connect(src, &sink).unwrap();
        }
        p.start();
        until(|| p.with(&sink, |s| s.seen.len()).unwrap() > 500);
        p.stop();
        p.wait().unwrap();
        let ones = p.with(&sink, |s| s.seen.iter().sum::<u64>()).unwrap();
        assert!(ones > 100, "only {ones} from the second source");
    });
}

#[test]
fn a_source_can_push_what_it_still_holds_at_the_end() {
    struct Last;
    impl Source for Last {
        type Out = u64;
        fn produce(&mut self, out: &mut Output<u64>) -> Result<Flow> {
            assert!(out.is_connected());
            out.push(1);
            Ok(Flow::End)
        }
        fn finish(&mut self, out: &mut Output<u64>) -> Result {
            out.push(2);
            Ok(())
        }
    }
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", Last);
        let probe = Probe::default();
        let probe = p.stage("probe", probe);
        p.connect(&src, &probe).unwrap();
        p.start();
        p.wait().unwrap();
        p.with(&probe, |s| {
            assert_eq!((&s.0[..], s.1), (&[1, 2][..], false))
        })
        .unwrap();
    });

    /// What it received, and whether it saw something connected.
    #[derive(Default)]
    struct Probe(Vec<u64>, bool);
    impl Stage for Probe {
        type In = u64;
        type Out = ();
        fn process(&mut self, block: Block<u64>, out: &mut Output<()>) -> Result {
            self.0.push(*block);
            self.1 |= out.is_connected();
            Ok(())
        }
    }
}

#[test]
fn a_buffer_can_be_taken_back_once_every_reader_is_done() {
    let block = Block::new(vec![1, 2, 3]);
    let address = block.as_ptr();
    let reader = block.clone();
    let block = block.try_into_inner().unwrap_err();
    drop(reader);
    let buffer = block.try_into_inner().unwrap();
    assert_eq!(buffer.as_ptr(), address);
}

#[test]
fn a_snapshot_shows_queues_and_can_be_matched_to_handles() {
    within(20, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let (release, blocked) = mpsc::channel::<()>();
        let stuck = p.stage(
            "same name",
            sink(move |_: Block<u64>| {
                let _ = blocked.recv(); // until `release` is dropped
                Ok(())
            }),
        );
        let other = p.stage("same name", Collect::default());
        p.connect_with(&input, &stuck, Queue::blocking(5)).unwrap();
        p.connect_with(&input, &other, Queue::lossy(7)).unwrap();
        p.start();
        // The one the stage is working on counts, too.
        (0..5).for_each(|i| input.push(i).unwrap());
        let snapshot = p.snapshot();
        let edges = &snapshot.node(input.id()).unwrap().edges;
        assert_eq!([edges[0].to, edges[1].to], [stuck.id(), other.id()]);
        let queue = edges[0].queue.unwrap();
        assert_eq!((queue.queued, queue.capacity, queue.lossy), (5, 5, false));
        let queue = edges[1].queue.unwrap();
        assert_eq!((queue.capacity, queue.lossy), (7, true));
        until(|| p.snapshot().node(other.id()).unwrap().blocks_in == 5);

        // The queue is full, so the next push has to wait.
        let pushing = thread::spawn(move || input.push(5).unwrap());
        thread::sleep(Duration::from_millis(20));
        assert!(!pushing.is_finished());
        drop(release);
        pushing.join().unwrap();
        p.wait().unwrap();
        assert_eq!(p.snapshot().node(stuck.id()).unwrap().blocks_in, 6);
    });
}

/// A reader that keeps up loses nothing just because the source takes long in one call.
#[test]
fn a_lossy_queue_wakes_its_reader_while_the_source_is_busy() {
    within(60, || {
        let p = Arc::new(Pipeline::new());
        let count = Arc::new(AtomicUsize::new(0));
        let src = p.source("src", {
            let (count, p) = (Arc::clone(&count), Arc::downgrade(&p));
            source_fn(move |out: &mut Output<usize>| {
                for i in 1..=80 {
                    out.push(i);
                    if i % 4 == 0 {
                        let queue = || p.upgrade().unwrap().snapshot().nodes[0].edges[0].queue;
                        let empty = || queue().unwrap().queued == 0;
                        until(|| count.load(Ordering::Relaxed) == i && empty());
                        thread::sleep(Duration::from_millis(1)); // The reader falls asleep.
                    }
                }
                Ok(Flow::End)
            })
        });
        let sink = p.stage("sink", {
            let count = Arc::clone(&count);
            sink(move |_: Block<usize>| {
                count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        });
        p.connect_with(&src, &sink, Queue::lossy(4)).unwrap();
        p.start();
        p.wait().unwrap();
        assert_eq!(count.load(Ordering::Relaxed), 80);
    });
}

#[test]
fn stage_code_cannot_edit_or_wait_but_can_stop() {
    within(20, || {
        let p = Arc::new(Pipeline::new());
        let src = p.source("src", numbers());
        let sink_node = p.stage("sink", Collect::default());
        p.connect(&src, &sink_node).unwrap();
        let (tx, rx) = mpsc::channel();
        let inner = Arc::downgrade(&p);
        let probe = p.stage(
            "probe",
            sink(move |x: Block<u64>| {
                if *x == 0 {
                    let p = inner.upgrade().unwrap();
                    tx.send(p.with(&sink_node, |_| ()))?;
                    // Not by way of another pipeline either.
                    let other = Pipeline::new();
                    let node = other.stage("other", Collect::default());
                    tx.send(other.with(&node, |_| p.with(&sink_node, |_| ()))?)?;
                    p.stop();
                }
                Ok(())
            }),
        );
        p.connect(&src, &probe).unwrap();
        p.start();
        assert_eq!(rx.recv().unwrap(), Err(EditError::CalledFromStage));
        assert_eq!(rx.recv().unwrap(), Err(EditError::CalledFromStage));
        p.wait().unwrap();
    });
}

/// Pauses and snapshots in every combination that used to wait for itself.
#[test]
fn a_snapshot_never_waits() {
    within(30, || {
        let p = Arc::new(Pipeline::new());
        let src = p.source("src", numbers());
        let inner = Arc::downgrade(&p);
        let monitor = p.stage(
            "monitor",
            map(move |x: Block<u64>| {
                if let Some(p) = inner.upgrade() {
                    assert!(p.snapshot().nodes.len() >= 3);
                }
                x
            }),
        );
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &monitor).unwrap();
        p.connect(&monitor, &sink).unwrap();
        p.start();
        for _ in 0..300 {
            let nodes = p.with(&monitor, |_| p.snapshot().nodes.len()).unwrap();
            assert_eq!(nodes, 3);
            let extra = p.stage("extra", Hold::new(0));
            p.insert(&monitor, &extra, &sink).unwrap();
            p.remove(&extra).unwrap();
        }
        p.stop();
        p.wait().unwrap();
    });
}

#[test]
fn stage_code_can_use_another_pipeline() {
    /// Squares numbers in a pipeline of its own.
    struct Nested;
    impl Stage for Nested {
        type In = u64;
        type Out = u64;
        fn process(&mut self, block: Block<u64>, out: &mut Output<u64>) -> Result {
            let p = Pipeline::new();
            let input = p.inlet::<u64>("in");
            let square = p.inline_stage("square", map(|x: Block<u64>| *x * *x));
            let sink = p.stage("sink", Collect::slow(Duration::from_micros(100)));
            p.connect(&input, &square)?;
            p.connect(&square, &sink)?;
            p.start();
            input.push(block).unwrap();
            // Dropping a pipeline waits for its threads, also here.
            let alive = p.with(&sink, |_| ()).is_ok();
            drop(input);
            p.wait()?;
            out.push(p.remove(&sink)?.seen[0] * u64::from(alive));
            Ok(())
        }
    }
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", range(0, 20));
        let nested = p.stage("nested", Nested);
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &nested).unwrap();
        p.connect(&nested, &sink).unwrap();
        p.start();
        p.wait().unwrap();
        let seen = p.remove(&sink).unwrap().seen;
        assert!(seen.into_iter().eq((0..20).map(|x| x * x)));
    });
}

#[test]
fn dropping_a_pipeline_in_the_stage_code_of_another_waits_for_it() {
    struct Slow(Arc<AtomicUsize>);
    impl Drop for Slow {
        fn drop(&mut self) {
            thread::sleep(Duration::from_millis(20));
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    within(20, || {
        let dropped = Arc::new(AtomicUsize::new(0));
        let inner = Pipeline::new();
        let input = inner.inlet::<u64>("in");
        let guard = Slow(Arc::clone(&dropped));
        let busy = inner.stage(
            "busy",
            sink(move |_: Block<u64>| {
                let _keep = &guard;
                thread::sleep(Duration::from_millis(20));
                Ok(())
            }),
        );
        inner.connect(&input, &busy).unwrap();
        inner.start();
        input.push(1).unwrap();

        let p = Pipeline::new();
        let go = p.inlet::<u64>("go");
        let mut inner = Some((inner, input));
        let owner = p.stage(
            "owner",
            sink(move |_: Block<u64>| {
                drop(inner.take());
                assert_eq!(dropped.load(Ordering::SeqCst), 1);
                Ok(())
            }),
        );
        p.connect(&go, &owner).unwrap();
        p.start();
        go.push(1).unwrap();
        drop(go);
        p.wait().unwrap();
    });
}

#[test]
fn dropping_a_running_pipeline_stops_it() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &sink).unwrap();
        let input = p.inlet::<u64>("in");
        p.connect(&input, &sink).unwrap();
        p.start();
        input.push(1).unwrap();
        drop(p);
        assert_eq!(input.push(2), Err(Stopped));
    });
}
