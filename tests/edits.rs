//! Changing the graph while blocks flow. The stream must stay complete and in order.

mod support;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use datastream_rs::*;
use support::*;

/// Fails the pipeline on a lost, repeated or reordered block.
#[derive(Default)]
struct InOrder {
    next: u64,
    count: Arc<AtomicU64>,
}

impl Stage for InOrder {
    type In = u64;
    type Out = ();
    fn process(&mut self, block: Block<u64>, _: &mut Output<()>) -> Result {
        if *block != self.next {
            return Err(format!("expected {}, got {}", self.next, *block).into());
        }
        self.next += 1;
        self.count.store(self.next, Relaxed);
        Ok(())
    }
}

#[test]
fn insert_replace_and_remove_lose_nothing() {
    within(100, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let first = p.inline_stage("first", Hold::new(0));
        let check = InOrder::default();
        let count = check.count.clone();
        let sink = p.stage("sink", check);
        p.connect(&src, &first).unwrap();
        p.connect_with(&first, &sink, Queue::blocking(8)).unwrap();
        p.start();
        for round in 0..400 {
            let add = |name, inline, hold| add(&p, inline, name, Hold::new(hold));
            let a = add("a", round % 2 == 0, round % 5);
            p.insert(&first, &a, &sink).unwrap();
            let b = add("b", round % 4 < 2, round % 3);
            p.insert(&a, &b, &sink).unwrap();
            if round % 7 == 0 {
                progress(&count);
            }
            let c = add("c", round % 8 < 4, 2);
            assert_eq!(p.replace(&a, &c).unwrap().hold, round % 5);
            assert!(p.remove(&c).unwrap().held.is_empty(), "finish did not run");
            p.remove(&b).unwrap();
        }
        progress(&count);
        p.stop();
        p.wait().unwrap();
        let made = p.snapshot().nodes[0].blocks_out;
        assert_eq!(count.load(Relaxed), made, "blocks were lost at the end");
    });
}

#[test]
fn taps_see_a_gapless_stretch() {
    within(60, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let sink = p.stage("sink", InOrder::default());
        p.connect(&src, &sink).unwrap();
        p.start();
        for round in 0..200 {
            let tap = add(&p, round % 2 == 0, "tap", Collect::default());
            p.connect(&src, &tap).unwrap();
            until(|| p.with(&tap, |t| t.seen.len()).unwrap() >= 10);
            if round % 3 == 0 {
                p.disconnect(&src, &tap).unwrap();
            }
            let seen = p.remove(&tap).unwrap().seen;
            let start = seen[0];
            assert!(seen.iter().copied().eq(start..start + seen.len() as u64));
        }
        p.stop();
        p.wait().unwrap();
    });
}

#[test]
fn a_stage_with_several_upstreams_can_be_removed() {
    within(60, || (0..100).for_each(|_| remove_a_fan_in_stage()));
}

fn remove_a_fan_in_stage() {
    let p = Pipeline::new();
    let (count_a, count_b) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let a = p.source("a", numbers());
    let b = p.source("b", numbers());
    let tag = |bit: u64| map(move |x: Block<u64>| *x << 1 | bit);
    let (tag_a, tag_b) = (p.stage("tag_a", tag(0)), p.inline_stage("tag_b", tag(1)));
    p.connect(&a, &tag_a).unwrap();
    p.connect(&b, &tag_b).unwrap();
    let mut next = [0u64; 2];
    let counts = [count_a.clone(), count_b.clone()];
    let sink = p.stage(
        "sink",
        sink(move |x: Block<u64>| {
            let (from, n) = ((*x & 1) as usize, *x >> 1);
            if n != next[from] {
                return Err(format!("input {from}: expected {}, got {n}", next[from]).into());
            }
            next[from] += 1;
            counts[from].store(next[from], Relaxed);
            Ok(())
        }),
    );
    let mut middle = p.stage("middle", Hold::new(3));
    p.connect(&tag_a, &middle).unwrap();
    p.connect(&tag_b, &middle).unwrap();
    p.connect_with(&middle, &sink, Queue::blocking(4)).unwrap();
    p.start();
    for _ in 0..5 {
        progress(&count_a);
        let next = p.stage("middle", Hold::new(1));
        p.replace(&middle, &next).unwrap();
        middle = next;
    }
    p.remove(&middle).unwrap();
    progress(&count_a);
    progress(&count_b);
    assert!(p.disconnect(&tag_a, &sink).is_ok() && p.disconnect(&tag_b, &sink).is_ok());
    p.stop();
    p.wait().unwrap();
}

#[test]
fn a_disconnected_stage_waits_for_a_new_upstream() {
    within(20, || {
        let p = Pipeline::new();
        let first = p.inlet::<u64>("first");
        let (tx, rx) = mpsc::channel();
        let sink = p.stage("sink", sink(move |x: Block<u64>| Ok(tx.send(*x)?)));
        p.connect(&first, &sink).unwrap();
        p.start();
        first.push(1).unwrap();
        p.disconnect(&first, &sink).unwrap();
        thread::sleep(Duration::from_millis(20)); // Long enough to end, if it took this for the end.
        first.push(2).unwrap(); // Goes nowhere.
        drop(first);
        let second = p.inlet::<u64>("second");
        p.connect(&second, &sink).unwrap();
        second.push(3).unwrap();
        drop(second);
        p.wait().unwrap();
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [1, 3]);
    });
}

#[test]
fn sources_and_stages_can_be_added_to_a_running_pipeline() {
    within(20, || {
        let p = Pipeline::new();
        let keep_open = p.inlet::<u64>("keep_open");
        let sink = p.stage("sink", InOrder::default());
        p.start();
        let src = p.source("src", range(0, 1000));
        thread::sleep(Duration::from_millis(5));
        p.connect(&src, &sink).unwrap();
        drop(keep_open);
        p.wait().unwrap();
        assert_eq!(p.with(&sink, |s| s.next).unwrap(), 1000);
    });
}

#[test]
fn refused_edits_change_nothing() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        let a = p.stage("a", Hold::new(0));
        let b = p.inline_stage("b", Hold::new(0));
        let text = p.stage("text", map(|x: Block<u64>| x.to_string()));
        let end = p.stage("end", sink(|_: Block<String>| Ok(())));
        let check = InOrder::default();
        let count = check.count.clone();
        let sink = p.stage("sink", check);
        p.connect(&src, &a).unwrap();
        p.connect(&a, &b).unwrap();
        p.connect(&b, &sink).unwrap();
        p.connect(&a, &text).unwrap();
        p.connect(&text, &end).unwrap();
        p.start();
        let before = shape(&p);
        let s = |s: &str| s.to_string();
        assert_eq!(p.connect(&b, &a), Err(EditError::Cycle(s("b"), s("a"))));
        assert_eq!(p.connect(&a, &a), Err(EditError::Cycle(s("a"), s("a"))));
        assert_eq!(p.connect(&src, &b), Err(EditError::InlineFanIn(s("b"))));
        assert_eq!(
            p.connect(&src, &a),
            Err(EditError::AlreadyConnected(s("src"), s("a")))
        );
        assert_eq!(
            p.disconnect(&src, &b),
            Err(EditError::NotConnected(s("src"), s("b")))
        );
        assert_eq!(p.insert(&a, &a, &b), Err(EditError::NotFresh(s("a"))));
        assert_eq!(p.replace(&a, &b).err(), Some(EditError::NotFresh(s("b"))));
        assert_eq!(
            p.remove(&text).err(),
            Some(EditError::TypeMismatch(s("text")))
        );
        let other = Pipeline::new();
        assert_eq!(other.connect(&src, &a), Err(EditError::UnknownNode));
        assert_eq!(shape(&p), before);
        progress(&count);
        p.stop();
        p.wait().unwrap();
        let late = p.stage("late", Hold::new(0));
        assert_eq!(p.connect(&a, &late), Err(EditError::Ended(s("a"))));
        // Results can still be taken out after the end.
        assert!(p.remove(&sink).unwrap().next > 0);
    });

    fn shape(p: &Pipeline) -> Vec<(String, String, Vec<String>)> {
        let snapshot = p.snapshot();
        let name = |id| snapshot.node(id).unwrap().name.clone();
        let edges = |node: &NodeInfo| node.edges.iter().map(|edge| name(edge.to)).collect();
        let nodes = snapshot.nodes.iter();
        nodes
            .map(|node| (node.name.clone(), name(node.thread), edges(node)))
            .collect()
    }
}

#[test]
fn edits_that_would_give_a_stage_too_many_upstreams_are_refused() {
    let p = Pipeline::new();
    let [first, second] = ["first", "second"].map(|name| p.inlet::<u64>(name));
    let middle = p.stage("middle", Hold::new(0));
    let inline = p.inline_stage("inline", Collect::default());
    p.connect(&first, &middle).unwrap();
    p.connect(&second, &middle).unwrap();
    p.connect(&middle, &inline).unwrap();
    // An inline stage runs on the thread of its only upstream.
    let refused = |name: &str| Some(EditError::InlineFanIn(name.into()));
    assert_eq!(p.remove(&middle).err(), refused("inline"));
    let other = p.inline_stage("other", Hold::new(0));
    assert_eq!(p.replace(&middle, &other).err(), refused("other"));

    // Without `side`, `first` would be connected to `middle` twice.
    let side = p.stage("side", Hold::new(0));
    p.connect(&first, &side).unwrap();
    p.connect(&side, &middle).unwrap();
    let twice = EditError::AlreadyConnected("first".into(), "middle".into());
    assert_eq!(p.remove(&side).err(), Some(twice));
}

#[test]
fn a_panic_in_with_does_not_hurt_the_stage() {
    within(20, || {
        let p = Arc::new(Pipeline::new());
        let src = p.source("src", numbers());
        let check = InOrder::default();
        let count = check.count.clone();
        let sink = p.stage("sink", check);
        p.connect(&src, &sink).unwrap();
        p.start();
        let shared = p.clone();
        let result = thread::spawn(move || shared.with(&sink, |_| panic!("on purpose"))).join();
        assert!(result.is_err());
        progress(&count);
        p.stop();
        p.wait().unwrap();
    });
}

#[test]
fn edits_race_with_the_end_of_the_stream() {
    within(100, || {
        for round in 0..300u64 {
            let p = Arc::new(Pipeline::new());
            let src = p.source("src", range(0, round * 3 + 1));
            let sink = p.stage("sink", InOrder::default());
            p.connect_with(&src, &sink, Queue::blocking(2)).unwrap();
            let waiter = {
                p.start();
                let p = p.clone();
                thread::spawn(move || p.wait())
            };
            let done = AtomicBool::new(false);
            thread::scope(|s| {
                s.spawn(|| {
                    while !done.load(Relaxed) {
                        let _ = p.with(&sink, |s| s.next);
                    }
                });
                for i in 0..20 {
                    let hold = add(&p, i % 2 == 0, "hold", Hold::new(2));
                    match p.insert(&src, &hold, &sink) {
                        Ok(()) => drop(p.remove(&hold).unwrap()),
                        Err(error) => {
                            assert_eq!(error, EditError::Ended("src".into()));
                            break;
                        }
                    }
                }
                done.store(true, Relaxed);
            });
            waiter.join().unwrap().unwrap();
            assert_eq!(p.with(&sink, |s| s.next).unwrap(), round * 3 + 1);
        }
    });
}

/// With several upstreams, removing a stage gives each a new queue to the next stage. What was
/// sent before the edit is still in the old one and has to arrive first.
#[test]
fn blocks_sent_before_an_edit_arrive_before_those_sent_after_it() {
    within(20, || {
        let p = Pipeline::new();
        let a = p.inlet::<u64>("a");
        let b = p.inlet::<u64>("b");
        let middle = p.stage("middle", Hold::new(0));
        let mut seen = Vec::new();
        let (tx, rx) = mpsc::channel();
        let slow = p.stage(
            "slow",
            sink(move |x: Block<u64>| {
                thread::sleep(Duration::from_micros(500));
                seen.push(*x);
                if seen.len() == 100 {
                    tx.send(std::mem::take(&mut seen))?;
                }
                Ok(())
            }),
        );
        p.connect(&a, &middle).unwrap();
        p.connect(&b, &middle).unwrap();
        p.connect_with(&middle, &slow, Queue::blocking(60)).unwrap();
        p.start();
        (0..60).for_each(|i| b.push(i).unwrap());
        p.remove(&middle).unwrap();
        (60..100).for_each(|i| b.push(i).unwrap());
        assert!(rx.recv().unwrap().into_iter().eq(0..100));
    });
}

#[test]
fn a_fan_in_stage_can_be_edited_after_an_upstream_has_ended() {
    within(60, || {
        for round in 0..200 {
            let p = Pipeline::new();
            let ending = p.source("ending", range(1000, 1010));
            let live = p.inlet::<u64>("live");
            let middle = p.stage("middle", Hold::new(1));
            let sink = p.stage("sink", Collect::default());
            p.connect(&ending, &middle).unwrap();
            p.connect(&live, &middle).unwrap();
            p.connect(&middle, &sink).unwrap();
            p.start();
            (0..10).for_each(|i| live.push(i).unwrap());
            thread::sleep(Duration::from_micros(round * 2)); // sometimes long enough to end
            if round % 2 == 0 {
                p.remove(&middle).unwrap();
            } else {
                p.replace(&middle, &p.stage("other", Hold::new(1))).unwrap();
            }
            (10..100).for_each(|i| live.push(i).unwrap());
            drop(live);
            p.wait().unwrap();
            let sink = p.remove(&sink).unwrap();
            let (a, b): (Vec<u64>, Vec<u64>) = sink.seen.into_iter().partition(|x| *x < 1000);
            assert_eq!(a, (0..100).collect::<Vec<_>>(), "round {round}");
            assert_eq!(b, (1000..1010).collect::<Vec<_>>(), "round {round}");
            assert_eq!(sink.finished, 1);
        }
    });
}

/// The source has ended, but `slow` still has a queue full of blocks. The stages behind it must not
/// see the end of the stream before they have received everything, including what the new stage
/// pushes in its `finish`.
#[test]
fn a_stage_can_be_replaced_or_removed_while_it_works_off_an_ended_stream() {
    within(60, || {
        for case in 0..16 {
            let bit = |i: u32| case >> i & 1 == 1;
            let (replace, inline, inline_sink, more) = (bit(0), bit(1), bit(2), bit(3));
            let p = Pipeline::new();
            let src = p.source("src", range(0, 50));
            let slow = p.stage("slow", Slow(Hold::new(2)));
            let sink = add(&p, inline_sink, "sink", Collect::default());
            p.connect(&src, &slow).unwrap();
            p.connect(&slow, &sink).unwrap();
            p.start();
            until(|| p.snapshot().node(src.id()).unwrap().blocks_out == 50);
            thread::sleep(Duration::from_millis(1));
            let mut expected = 50;
            if replace {
                let next = add(&p, inline, "next", Hold::new(3));
                p.replace(&slow, &next).unwrap();
                // The new stage may go on with another stream, if it is quick enough.
                let input = p.inlet::<u64>("in");
                if more && p.connect(&input, &next).is_ok() {
                    (50..60).for_each(|i| input.push(i).unwrap());
                    expected = 60;
                }
                drop(input);
                p.wait().unwrap();
                let end = p.with(&next, |s| (s.finished, s.held.len())).unwrap();
                assert_eq!(end, (1, 0), "case {case}");
            } else {
                assert_eq!(p.remove(&slow).unwrap().0.finished, 1);
                p.wait().unwrap();
            }
            let sink = p.remove(&sink).unwrap();
            assert!(sink.seen.into_iter().eq(0..expected), "case {case}");
            assert_eq!(sink.finished, 1, "case {case}");
        }
    });

    struct Slow(Hold);
    impl Stage for Slow {
        type In = u64;
        type Out = u64;
        fn process(&mut self, block: Block<u64>, out: &mut Output<u64>) -> Result {
            thread::sleep(Duration::from_micros(200));
            self.0.process(block, out)
        }
        fn finish(&mut self, out: &mut Output<u64>) -> Result {
            self.0.finish(out)
        }
    }
}

#[test]
fn a_stage_whose_stream_has_ended_takes_no_part_in_another() {
    within(20, || {
        for inline in [false, true] {
            let p = Pipeline::new();
            let (first, second) = (p.source("first", range(0, 5)), p.inlet::<u64>("second"));
            let gain = add(&p, inline, "gain", Hold::new(0));
            let sink = p.stage("sink", Collect::default());
            p.connect(&first, &gain).unwrap();
            p.connect(&gain, &sink).unwrap();
            p.connect(&second, &sink).unwrap();
            p.start();
            until(|| p.with(&gain, |s| s.finished).unwrap() == 1);
            let ended = |name: &str| EditError::Ended(name.into());
            let spare = p.stage("spare", Hold::new(0));
            assert_eq!(p.replace(&gain, &spare).err(), Some(ended("gain")));
            p.disconnect(&first, &gain).unwrap();
            assert_eq!(p.connect(&second, &gain), Err(ended("gain")));
            second.push(5).unwrap();
            drop(second);
            p.wait().unwrap();
            assert_eq!(p.remove(&gain).unwrap().finished, 1);
            let sink = p.remove(&sink).unwrap();
            assert_eq!((sink.seen, sink.finished), ((0..6).collect(), 1));
        }
    });
}

/// An inline stage that is put behind an ended stream finishes there and then. If that fails, the
/// stages after it still have to end.
#[test]
fn a_stage_that_fails_to_finish_behind_an_ended_stream_fails_the_pipeline() {
    within(20, || {
        let p = Pipeline::new();
        let src = p.source("src", range(0, 20));
        let slow = p.stage(
            "slow",
            map(|x: Block<u64>| {
                thread::sleep(Duration::from_millis(1));
                x
            }),
        );
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &slow).unwrap();
        p.connect(&slow, &sink).unwrap();
        p.start();
        until(|| p.snapshot().node(src.id()).unwrap().blocks_out == 20);
        thread::sleep(Duration::from_millis(1));
        let bad = p.inline_stage("bad", BadEnd);
        p.replace(&slow, &bad).unwrap();
        assert_eq!(p.wait().unwrap_err().stage(), "bad");
        assert!(p
            .with(&sink, |s| s.seen.clone())
            .unwrap()
            .into_iter()
            .eq(0..20));
    });

    struct BadEnd;
    impl Stage for BadEnd {
        type In = u64;
        type Out = u64;
        fn process(&mut self, block: Block<u64>, out: &mut Output<u64>) -> Result {
            out.push(block);
            Ok(())
        }
        fn finish(&mut self, _: &mut Output<u64>) -> Result {
            Err("no end".into())
        }
    }
}

/// `remove` works off the queue on the calling thread. A failure there has to end the pipeline like
/// any other, also if the source has already ended and will not pass on the end of the stream.
#[test]
fn a_stage_that_fails_while_it_is_removed_fails_the_pipeline() {
    within(20, || {
        for (replace, live) in [(false, false), (false, true), (true, false), (true, true)] {
            let p = Pipeline::new();
            let src = p.source("src", range(0, 20));
            let keep_open = p.inlet::<u64>("keep_open");
            let bad = p.stage(
                "bad",
                map(|x: Block<u64>| {
                    assert_ne!(*x, 15, "boom");
                    thread::sleep(Duration::from_millis(1));
                    x
                }),
            );
            let sink = p.stage("sink", Collect::default());
            p.connect(&src, &bad).unwrap();
            if live {
                p.connect(&keep_open, &bad).unwrap();
            }
            p.connect(&bad, &sink).unwrap();
            p.start();
            until(|| p.snapshot().node(src.id()).unwrap().blocks_out == 20);
            if replace {
                // Refused if it has already failed by itself.
                let result = p.replace(&bad, &p.stage("next", Hold::new(0)));
                assert!(matches!(result, Ok(_) | Err(EditError::Ended(_))));
            } else {
                p.remove(&bad).unwrap();
            }
            drop(keep_open);
            let error = p.wait().unwrap_err();
            assert_eq!(error.stage(), "bad", "{error}");
            let sink = p.remove(&sink).unwrap();
            assert_eq!((sink.seen, sink.finished), ((0..15).collect(), 1));
        }
    });
}

/// `bad` runs inline behind the stage to remove, fails while that one works off its queue, and then
/// belongs to a thread that still has blocks for it. It must not get them.
#[test]
fn a_failed_inline_stage_is_left_alone_wherever_it_moves() {
    #[derive(Default)]
    struct Bad {
        failed: bool,
        calls_afterwards: usize,
    }
    impl Stage for Bad {
        type In = u64;
        type Out = ();
        fn process(&mut self, block: Block<u64>, _: &mut Output<()>) -> Result {
            self.calls_afterwards += usize::from(self.failed);
            self.failed |= *block == 5;
            match self.failed {
                true => Err("boom".into()),
                false => Ok(()),
            }
        }
        fn finish(&mut self, _: &mut Output<()>) -> Result {
            self.calls_afterwards += 1;
            Ok(())
        }
    }
    within(20, || {
        for _ in 0..5 {
            let p = Pipeline::new();
            let input = p.inlet::<u64>("in");
            let first = p.stage("first", Hold::new(0));
            let (go, wait) = mpsc::channel::<()>();
            let gate = p.stage(
                "gate",
                map(move |x: Block<u64>| {
                    let _ = wait.recv(); // Until `go` is dropped.
                    x
                }),
            );
            let bad = p.inline_stage("bad", Bad::default());
            p.connect(&input, &first).unwrap();
            p.connect_with(&first, &gate, Queue::blocking(16)).unwrap();
            p.connect(&gate, &bad).unwrap();
            p.start();
            (0..60).for_each(|i| input.push(i).unwrap()); // More than fits into the queue of `gate`.
            let edit = thread::scope(|s| {
                let edit = s.spawn(|| p.remove(&gate).is_ok());
                thread::sleep(Duration::from_millis(20));
                drop(go);
                edit.join().unwrap()
            });
            assert!(edit);
            drop(input);
            assert_eq!(p.wait().unwrap_err().stage(), "bad");
            assert_eq!(p.with(&bad, |s| s.calls_afterwards).unwrap(), 0);
        }
    });
}

/// Two ways lead from `src` to `middle`. Pausing them in the wrong order would leave `src` waiting
/// for room in the queue of a paused stage.
#[test]
fn a_stage_behind_a_diamond_can_be_edited() {
    within(60, || {
        let p = Pipeline::new();
        let src = p.source("src", numbers());
        // Added in this order, so that ids do not happen to have the right one.
        let middle = p.stage("middle", Hold::new(0));
        let long = p.stage("long", Hold::new(0));
        let short = p.stage("short", Hold::new(0));
        let count = Arc::new(AtomicU64::new(0));
        let sink = p.stage("sink", {
            let count = Arc::clone(&count);
            sink(move |_: Block<u64>| {
                count.fetch_add(1, Relaxed);
                Ok(())
            })
        });
        let queue = Queue::blocking(1);
        p.connect_with(&src, &short, queue).unwrap();
        p.connect_with(&short, &long, queue).unwrap();
        p.connect_with(&long, &middle, queue).unwrap();
        p.connect_with(&short, &middle, queue).unwrap();
        p.connect_with(&middle, &sink, queue).unwrap();
        p.start();
        let mut middle = middle;
        for _ in 0..200 {
            let next = p.stage("middle", Hold::new(0));
            p.replace(&middle, &next).unwrap();
            middle = next;
            progress(&count);
        }
        p.remove(&middle).unwrap();
        progress(&count);
        p.stop();
        p.wait().unwrap();
    });
}

#[test]
fn edits_keep_the_order_and_the_queues_of_connections() {
    within(20, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let [a, b, c] = ["a", "b", "c"].map(|name| p.stage(name, Collect::default()));
        p.connect_with(&input, &a, Queue::blocking(3)).unwrap();
        p.connect_with(&input, &b, Queue::lossy(5)).unwrap();
        p.connect_with(&input, &c, Queue::blocking(7)).unwrap();
        // The name of each downstream, the capacity of the queue, and whether it is lossy.
        let edges = |id: NodeId| -> Vec<(String, usize, bool)> {
            let snapshot = p.snapshot();
            let edges = snapshot.node(id).unwrap().edges.iter();
            edges
                .map(|edge| {
                    let queue = edge.queue.unwrap();
                    let name = snapshot.node(edge.to).unwrap().name.clone();
                    (name, queue.capacity, queue.lossy)
                })
                .collect()
        };
        let edge = |name: &str, capacity, lossy| (name.to_string(), capacity, lossy);
        let before = edges(input.id());
        let expected = [edge("a", 3, false), edge("b", 5, true), edge("c", 7, false)];
        assert_eq!(before, expected);

        // A monitor on a lossy queue still cannot hold up the stream with a stage in front of it.
        let slow = p.stage("slow", Hold::new(0));
        p.insert(&input, &slow, &b).unwrap();
        assert_eq!(edges(input.id())[1], edge("slow", 5, true));
        assert_eq!(edges(slow.id()), [edge("b", 5, true)]);
        let other = p.stage("other", Hold::new(0));
        p.replace(&slow, &other).unwrap();
        assert_eq!(edges(input.id())[1], edge("other", 5, true));
        p.remove(&other).unwrap();
        assert_eq!(edges(input.id()), before);

        // Nor when the stage that was connected through the lossy queue goes away.
        let first = p.stage("first", Hold::new(0));
        let last = p.stage("last", Collect::default());
        p.connect_with(&input, &first, Queue::lossy(9)).unwrap();
        p.connect_with(&first, &last, Queue::blocking(2)).unwrap();
        p.remove(&first).unwrap();
        assert_eq!(edges(input.id())[3], edge("last", 2, true));

        // With several upstreams, each gets a queue like the one it replaces.
        let second = p.inlet::<u64>("in2");
        let middle = p.stage("middle", Hold::new(0));
        let end = p.stage("end", Collect::default());
        p.connect(&input, &middle).unwrap();
        p.connect_with(&second, &middle, Queue::lossy(4)).unwrap();
        p.connect_with(&middle, &end, Queue::blocking(6)).unwrap();
        p.remove(&middle).unwrap();
        assert_eq!(edges(input.id())[4], edge("end", 6, false));
        assert_eq!(edges(second.id()), [edge("end", 6, true)]);

        p.start();
        second.push(1).unwrap();
        drop((input, second));
        p.wait().unwrap();
        assert_eq!(p.remove(&end).unwrap().seen, [1]);
    });
}

#[test]
fn sources_and_inlets_can_be_removed() {
    /// Pushes numbers until it is taken out, and one more then.
    struct Tone {
        next: u64,
    }
    impl Source for Tone {
        type Out = u64;
        fn produce(&mut self, out: &mut Output<u64>) -> Result<Flow> {
            out.push(self.next);
            self.next += 1;
            Ok(Flow::Continue)
        }
        fn finish(&mut self, out: &mut Output<u64>) -> Result {
            out.push(self.next);
            Ok(())
        }
    }
    within(20, || {
        for inline in [false, true] {
            let p = Pipeline::new();
            let tone = p.source("tone", Tone { next: 0 });
            let pass = add(&p, inline, "pass", Hold::new(0));
            let check = InOrder::default();
            let count = check.count.clone();
            let sink = p.stage("sink", check);
            p.connect(&tone, &pass).unwrap();
            p.connect(&pass, &sink).unwrap();
            let keep_open = p.inlet::<u64>("keep_open");
            p.start();
            progress(&count);
            let Tone { next } = p.remove(&tone).unwrap();
            until(|| count.load(Relaxed) == next + 1);
            assert_eq!(p.remove(&tone).err(), Some(EditError::UnknownNode));

            // The stages behind it wait for whatever comes next.
            let input = p.inlet::<u64>("in");
            p.connect(&input, &pass).unwrap();
            input.push(next + 1).unwrap();
            p.remove(&input).unwrap();
            assert_eq!(input.push(0), Err(Stopped));
            until(|| count.load(Relaxed) == next + 2);
            drop((input, keep_open));
            let names: Vec<_> = p.snapshot().nodes.into_iter().map(|n| n.name).collect();
            assert_eq!(names, ["pass", "sink", "keep_open"]);
            p.wait().unwrap();
            assert_eq!(p.remove(&sink).unwrap().next, next + 2);
        }
    });
}

#[test]
fn blocks_queued_for_a_disconnected_stage_still_arrive_when_the_pipeline_ends() {
    within(20, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let sink = p.stage("sink", Collect::slow(Duration::from_micros(500)));
        p.connect(&input, &sink).unwrap();
        p.start();
        (0..50).for_each(|i| input.push(i).unwrap());
        p.disconnect(&input, &sink).unwrap();
        drop(input);
        p.wait().unwrap();
        let sink = p.remove(&sink).unwrap();
        assert!(sink.seen.into_iter().eq(0..50));
        assert_eq!(sink.finished, 1);
    });
}

#[test]
fn a_disconnected_inline_stage_does_not_keep_the_pipeline_running() {
    within(20, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let hold = p.inline_stage("hold", Hold::new(3));
        let sink = p.stage("sink", Collect::default());
        p.connect(&input, &hold).unwrap();
        p.connect(&hold, &sink).unwrap();
        p.start();
        (0..10).for_each(|i| input.push(i).unwrap());
        p.disconnect(&input, &hold).unwrap();
        drop(input);
        p.wait().unwrap();
        assert!(p.remove(&sink).unwrap().seen.into_iter().eq(0..10));
    });
}

#[test]
fn stage_code_can_drop_the_last_reference_to_the_pipeline() {
    struct Owner(Option<Arc<Pipeline>>, mpsc::Sender<()>);
    impl Stage for Owner {
        type In = u64;
        type Out = ();
        fn process(&mut self, _: Block<u64>, _: &mut Output<()>) -> Result {
            self.0 = None;
            Ok(())
        }
        fn finish(&mut self, _: &mut Output<()>) -> Result {
            Ok(self.1.send(())?)
        }
    }
    within(20, || {
        let p = Arc::new(Pipeline::new());
        let input = p.inlet::<u64>("in");
        let (tx, finished) = mpsc::channel();
        let owner = p.stage("owner", Owner(Some(p.clone()), tx));
        p.connect(&input, &owner).unwrap();
        p.start();
        drop(p);
        input.push(1).unwrap();
        drop(input);
        finished.recv().unwrap();
    });
}
