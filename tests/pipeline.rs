use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use datastream_rs::{
    BufferOptions, DataStream, Emitter, Input, Processor, SharedBlock, ThreadedBuffer, Upstream,
    WaitStrategy,
};

struct AddOne;

impl Processor for AddOne {
    type In = u64;
    type Out = u64;

    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        let mut block = input.into_writable();
        *block += 1;
        out.emit_writable(block);
    }
}

struct Forward;

impl Processor for Forward {
    type In = u64;
    type Out = u64;

    fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
        out.forward(input);
    }
}

#[derive(Default)]
struct Collect {
    seen: Vec<u64>,
    finishes: usize,
    delay: Option<Duration>,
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
    }
}

/// Joins on a helper thread so a hang fails the test instead of stalling it.
fn join_within<T: Send + Sync + 'static>(buffer: ThreadedBuffer<T>, timeout: Duration) {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        buffer.join();
        let _ = tx.send(());
    });
    rx.recv_timeout(timeout)
        .expect("buffer thread did not exit in time");
}

#[test]
fn chain_preserves_order_and_finishes_once() {
    let source = DataStream::new(AddOne);
    let sink = DataStream::new(Collect::default());
    source.connect(&sink);

    for i in 0..100 {
        source.push(i);
    }
    source.finish();
    source.finish(); // idempotent

    let sink = sink.processor();
    assert_eq!(sink.seen, (1..=100).collect::<Vec<_>>());
    assert_eq!(sink.finishes, 1);
}

#[test]
fn stages_can_filter_and_split() {
    struct EvensTwice;
    impl Processor for EvensTwice {
        type In = u64;
        type Out = u64;
        fn process(&mut self, input: Input<'_, u64>, out: &mut Emitter<'_, u64>) {
            if input.is_multiple_of(2) {
                out.emit(*input);
                out.emit(*input);
            }
        }
    }

    let source = DataStream::new(EvensTwice);
    let sink = DataStream::new(Collect::default());
    source.connect(&sink);
    for i in 0..6 {
        source.push(i);
    }
    source.finish();
    assert_eq!(sink.processor().seen, vec![0, 0, 2, 2, 4, 4]);
}

#[test]
fn fan_in_finishes_after_all_upstreams() {
    let a = DataStream::new(Forward);
    let b = DataStream::new(Forward);
    let sink = DataStream::new(Collect::default());
    a.connect(&sink);
    b.connect(&sink);

    a.push(1);
    b.push(2);
    a.finish();
    assert_eq!(sink.processor().finishes, 0, "finished before b ended");
    b.finish();
    assert_eq!(sink.processor().finishes, 1);
    assert_eq!(sink.processor().seen, vec![1, 2]);
}

#[test]
fn broadcast_through_threads_delivers_every_block_in_order() {
    const N: u64 = 20_000;
    let source = DataStream::new(Forward);
    let mut sinks = Vec::new();
    let mut buffers = Vec::new();
    for _ in 0..4 {
        let buffer = ThreadedBuffer::new(&source, 8);
        let sink = DataStream::new(Collect::default());
        buffer.connect(&sink);
        buffers.push(buffer);
        sinks.push(sink);
    }

    for i in 0..N {
        source.push(i);
    }
    source.finish();
    for buffer in buffers {
        join_within(buffer, Duration::from_secs(30));
    }

    let expected: Vec<u64> = (0..N).collect();
    for sink in &sinks {
        let sink = sink.processor();
        assert_eq!(sink.seen, expected);
        assert_eq!(sink.finishes, 1);
    }
}

#[test]
fn slow_consumer_applies_backpressure_without_losing_data() {
    let source = DataStream::new(Forward);
    let buffer = ThreadedBuffer::new(&source, 2);
    let sink = DataStream::new(Collect {
        delay: Some(Duration::from_micros(200)),
        ..Default::default()
    });
    buffer.connect(&sink);

    for i in 0..200 {
        source.push(i);
    }
    source.finish();
    join_within(buffer, Duration::from_secs(30));
    assert_eq!(sink.processor().seen, (0..200).collect::<Vec<_>>());
}

#[test]
fn dropping_the_source_without_finish_stops_the_buffer_thread() {
    let source = DataStream::new(Forward);
    let buffer = ThreadedBuffer::new(&source, 16);
    let sink = DataStream::new(Collect::default());
    buffer.connect(&sink);

    for i in 0..10 {
        source.push(i);
    }
    drop(source); // no finish: the buffer must notice the upstream is gone

    join_within(buffer, Duration::from_secs(5));
    let sink = sink.processor();
    assert_eq!(sink.seen, (0..10).collect::<Vec<_>>());
    assert_eq!(sink.finishes, 1, "downstream should still be finished");
}

#[test]
fn into_writable_copies_only_when_shared() {
    let unique = SharedBlock::new(vec![7u8; 4096]);
    let ptr = unique.as_ptr();
    let writable = unique.into_writable();
    assert_eq!(writable.as_ptr(), ptr, "unique block should not be copied");

    let shared = SharedBlock::new(vec![7u8; 4096]);
    let other = shared.clone();
    let mut writable = shared.into_writable();
    assert_ne!(
        writable.as_ptr(),
        other.as_ptr(),
        "shared block must be copied"
    );
    writable[0] = 1;
    assert_eq!(
        other[0], 7,
        "modifying the copy must not affect other holders"
    );
}

#[test]
fn modifying_chain_reuses_the_buffer() {
    struct Bump;
    impl Processor for Bump {
        type In = Vec<u8>;
        type Out = Vec<u8>;
        fn process(&mut self, input: Input<'_, Vec<u8>>, out: &mut Emitter<'_, Vec<u8>>) {
            let mut block = input.into_writable();
            block[0] += 1;
            out.emit_writable(block);
        }
    }
    #[derive(Default)]
    struct Pointers(Vec<usize>, u8);
    impl Processor for Pointers {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, input: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            self.0.push(input.as_ptr() as usize);
            self.1 = input[0];
        }
    }

    let a = DataStream::new(Bump);
    let b = DataStream::new(Bump);
    let sink = DataStream::new(Pointers::default());
    a.connect(&b);
    b.connect(&sink);

    let data = vec![0u8; 4096];
    let ptr = data.as_ptr() as usize;
    a.push(data);
    assert_eq!(sink.processor().0, vec![ptr], "chain copied the payload");
    assert_eq!(sink.processor().1, 2);
}

#[test]
fn fan_out_copies_for_writers_and_leaves_readers_untouched() {
    let source = DataStream::new(Forward);
    let writer = DataStream::new(AddOne);
    let written = DataStream::new(Collect::default());
    let reader = DataStream::new(Collect::default());
    source.connect(&reader);
    source.connect(&writer);
    writer.connect(&written);

    source.push(10);
    assert_eq!(reader.processor().seen, vec![10]);
    assert_eq!(written.processor().seen, vec![11]);
}

#[test]
fn broadcast_delivers_every_block_to_every_subscriber() {
    // Miri: interpreted pushes are ~10^4x slower; 1000 blocks still wrap the 16-slot ring 62 times.
    const N: u64 = if cfg!(miri) { 1_000 } else { 20_000 };
    let strategies = [
        WaitStrategy::Spin,
        WaitStrategy::Yield,
        WaitStrategy::Sleep(Duration::from_micros(100)),
        WaitStrategy::Block {
            batch: 8,
            timeout: Duration::from_millis(1),
        },
    ];
    for wait in strategies {
        let source = DataStream::new(Forward);
        let buffers = ThreadedBuffer::broadcast(&source, 4, BufferOptions { depth: 16, wait });
        let sinks: Vec<_> = buffers
            .iter()
            .map(|buffer| {
                // A modifying stage on each branch: it must copy, never corrupt other readers.
                let add = DataStream::new(AddOne);
                let sink = DataStream::new(Collect::default());
                buffer.connect(&add);
                add.connect(&sink);
                sink
            })
            .collect();

        for i in 0..N {
            source.push(i);
        }
        source.finish();
        for buffer in buffers {
            join_within(buffer, Duration::from_secs(30));
        }

        let expected: Vec<u64> = (1..=N).collect();
        for sink in &sinks {
            let sink = sink.processor();
            assert_eq!(sink.seen, expected, "{wait:?}");
            assert_eq!(sink.finishes, 1, "{wait:?}");
        }
    }
}

#[test]
fn broadcast_subscribers_read_the_same_buffer_in_place() {
    #[derive(Default)]
    struct Pointer(usize);
    impl Processor for Pointer {
        type In = Vec<u8>;
        type Out = ();
        fn process(&mut self, input: Input<'_, Vec<u8>>, _: &mut Emitter<'_, ()>) {
            self.0 = input.as_ptr() as usize;
        }
    }
    struct ForwardVec;
    impl Processor for ForwardVec {
        type In = Vec<u8>;
        type Out = Vec<u8>;
        fn process(&mut self, input: Input<'_, Vec<u8>>, out: &mut Emitter<'_, Vec<u8>>) {
            out.forward(input);
        }
    }

    let source = DataStream::new(ForwardVec);
    let buffers = ThreadedBuffer::broadcast(&source, 3, BufferOptions::default());
    let sinks: Vec<_> = buffers
        .iter()
        .map(|b| {
            let sink = DataStream::new(Pointer::default());
            b.connect(&sink);
            sink
        })
        .collect();

    let data = vec![0u8; 4096];
    let ptr = data.as_ptr() as usize;
    source.push(data);
    source.finish();
    for buffer in buffers {
        join_within(buffer, Duration::from_secs(5));
    }
    for sink in &sinks {
        assert_eq!(sink.processor().0, ptr, "subscriber got a copy");
    }
}
