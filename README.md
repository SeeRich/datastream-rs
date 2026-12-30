# datastream-rs

Block-based streaming pipelines on plain threads, editable while they run.

- **A graph of stages.** Each stage runs on its own OS thread, or inline on the thread of the stage
  before it. There is no async runtime and nothing to configure.
- **Live edits.** Insert, remove, replace, connect or disconnect stages while blocks flow. No block
  is lost, duplicated or reordered.
- **Typed.** Connecting a stage to one that expects other data does not compile.
- **No `unsafe`.** The crate is `#![forbid(unsafe_code)]`. It depends on
  [`rtrb`](https://crates.io/crates/rtrb) for the queues and
  [`crossbeam-utils`](https://crates.io/crates/crossbeam-utils).

[cppdatastream](https://github.com/SeeRich/cppdatastream) is the same library for C++.

```rust
use datastream_rs::{map, source_fn, Block, Flow, Output, Pipeline, Result, Stage};

/// Adds up everything it receives.
#[derive(Default)]
struct Sum(f64);

impl Stage for Sum {
    type In = Vec<f32>;
    type Out = ();

    fn process(&mut self, block: Block<Vec<f32>>, _out: &mut Output<()>) -> Result {
        self.0 += block.iter().map(|&x| f64::from(x)).sum::<f64>();
        Ok(())
    }
}

fn main() -> Result {
    let pipeline = Pipeline::new();

    let mut blocks = 0;
    let ones = pipeline.source("ones", source_fn(move |out: &mut Output<Vec<f32>>| {
        out.push(vec![1.0; 4096]);
        blocks += 1;
        Ok(if blocks < 100 { Flow::Continue } else { Flow::End })
    }));
    let double = pipeline.stage("double", map(|mut block: Block<Vec<f32>>| {
        block.make_mut().iter_mut().for_each(|x| *x *= 2.0);
        block
    }));
    let sum = pipeline.stage("sum", Sum::default());

    pipeline.connect(&ones, &double)?;
    pipeline.connect(&double, &sum)?;
    pipeline.start();
    pipeline.wait()?;

    assert_eq!(pipeline.with(&sum, |sum| sum.0)?, 2.0 * 4096.0 * 100.0);
    Ok(())
}
```

## Use it in your project

```toml
[dependencies]
datastream-rs = { git = "https://github.com/SeeRich/datastream-rs" }
```

It needs Rust 1.86. CI covers Linux, Windows and macOS.

## Concepts

**`Source`** and **`Stage`** are the traits you implement. A source's `produce` is called in a loop;
a stage's `process` is called once per block. Both push any number of blocks to an `Output`.
`finish` runs once at the end, and a stage's `idle` runs when the stream pauses, to push work that is
still in flight. For simple cases there are `source_fn`, `map` and `sink`.

**`Block<T>`** is a shared handle to the data. Every downstream stage gets the same block, not a
copy. `make_mut` gives write access: for free if nobody else holds the block, which is always the
case in a chain, and on a copy otherwise. A stage can never change what another one is reading.

**`Pipeline`** owns the graph and its threads.

| method                                      | effect                                                          |
|---------------------------------------------|-----------------------------------------------------------------|
| `source`, `stage`                           | add a node with a thread of its own                             |
| `inline_stage`                              | add a stage that runs on its upstream's thread, without a queue |
| `inlet`                                     | add an entry point that application threads push into           |
| `connect`, `connect_with`                   | send the blocks of one node to another                          |
| `insert`, `replace`, `remove`, `disconnect` | change the graph; `remove` also takes sources and inlets        |
| `with`                                      | access the state of a stage or source between two blocks        |
| `start`, `stop`, `wait`                     | run                                                             |
| `snapshot`                                  | the graph with counters and queue levels, for monitoring        |

**`Queue`** sits on every connection between two threads. `Queue::blocking(n)` makes the upstream
wait when it is full; the default holds 64 blocks. `Queue::lossy(n)` drops blocks instead, so a slow
display cannot hold up the stream:

```rust,ignore
pipeline.connect_with(&source, &display, Queue::lossy(8))?;
```

If a stage returns an error or panics, the pipeline stops and `wait` returns the error together with
the name of the stage. None of the methods of that stage is called again.

### Thread or inline?

A stage on its own thread runs in parallel with the others, which pays off as soon as it does a few
microseconds of work per block. An inline stage costs about 10 ns per block but adds its work
to the thread of its upstream. Make light stages inline and heavy ones threaded. Both kinds can be
edited in the same way, but an inline stage can have only one upstream.

### Editing a running pipeline

```rust,ignore
let gain = pipeline.stage("gain", Gain(0.5));
pipeline.insert(&source, &gain, &sink)?;     // source -> gain -> sink
pipeline.with(&gain, |gain| gain.0 = 0.25)?; // turn the knob
let gain: Gain = pipeline.remove(&gain)?;    // source -> sink, and the stage is yours again
```

An edit pauses only the threads it concerns, at the end of their current blocks. Blocks that are
queued for a removed stage are processed before it goes, and its `finish` pushes what it still
holds. The connection that takes its place is lossy if one of the old ones was. An edit that makes no
sense, such as closing a loop, returns an `EditError` and changes nothing.

`Pipeline` is `Sync`, so a GUI or control thread can edit it. Stage code cannot edit the pipeline it
runs in, because it would wait for itself. It can call `stop` and `snapshot`, and use other pipelines.

A stage that loses its last upstream waits for a new one. But if the stream of one of its upstreams
has ended by then, it ends too, so connect the new upstream first. A source without connections keeps
running until it is removed.

Handles carry the type of their stage. If the graph comes from a file or a GUI, box the stages:
`Box<dyn Stage<In = X, Out = X>>` is a stage, too, and
[`live_edit`](https://github.com/SeeRich/datastream-rs/blob/HEAD/examples/live_edit.rs) shows how to
do that with a trait of your own. Names need not be unique. `id()` of a handle tells which node of a
`snapshot` it is.

### Start and end

A pipeline runs once. `wait` returns when the streams of all sources and inlets have ended and every
block has been processed. An inlet's stream ends when the `Inlet` is dropped, so do that before you
wait. `stop` ends all of them. Before `start`, `wait` returns at once, and nothing empties the queues,
so do not push more into an inlet than they hold.

## Examples

`just` lists all commands. Without [just](https://just.systems), run what the `Justfile` says.

| command                   | shows                                                                   |
|---------------------------|-------------------------------------------------------------------------|
| `just example quickstart` | the pipeline above                                                      |
| `just example live_edit`  | rewiring a running pipeline from the keyboard (`--demo` plays a script) |
| `just example udp_source` | a source that reads from a socket                                       |
| `just example-gpu`        | FFTs on the GPU, through wgpu                                           |

**Sockets.** A source has its own thread, so it can simply block in `recv`. It needs a timeout, so
that stops and edits take effect while no data arrives, and it should put many datagrams into one
block. [`udp_source`](https://github.com/SeeRich/datastream-rs/blob/HEAD/examples/udp_source.rs) does both. It speaks the same format as the C++ example
of that name.

**GPUs.** [`gpu-fft`](https://github.com/SeeRich/datastream-rs/blob/HEAD/examples/gpu-fft/src/main.rs) uses
[cubek-fft](https://crates.io/crates/cubek-fft), from the authors of the Burn framework, on wgpu. It
runs on Vulkan, Metal and DirectX. The stage keeps several submissions in flight and uses `idle` to
push the last results when the stream pauses. Transfers to and from the GPU take far longer than one
FFT, so for a single FFT a CPU is about as fast. It pays off when more of the processing stays on the
GPU.

## Benchmarks

```sh
just bench          # everything, about 40 s
just bench transport
```

Medians on an Intel i9-9900K (8 cores) with Ubuntu 26.04 and Rust 1.101. The rates count each block once,
however many consumers read it.

|                                        |      1 consumer |     4 consumers |    8 consumers |
|----------------------------------------|----------------:|----------------:|---------------:|
| hand over 64-byte blocks, one per call | 18.8 M blocks/s |  5.3 M blocks/s | 2.6 M blocks/s |
| hand over 64-byte blocks, 16 per call  | 40.4 M blocks/s | 13.2 M blocks/s | 6.7 M blocks/s |
| read 4 KiB blocks                      |       44.0 GB/s |       31.3 GB/s |      10.9 GB/s |
| read 64 KiB blocks                     |       48.6 GB/s |       41.7 GB/s |      32.1 GB/s |
| write and read 4 KiB blocks            |        5.5 GB/s |        4.1 GB/s |                |
| write and read 64 KiB blocks           |       19.8 GB/s |       25.7 GB/s |                |

|                                         |                |
|-----------------------------------------|---------------:|
| one more inline stage                   | 9 ns per block |
| wake a sleeping stage                   |          34 µs |
| edit a running pipeline, inline stage   |         2.4 µs |
| edit a running pipeline, threaded stage |         8.4 µs |

What to take from this:

- Blocks of a few KiB or more make the cost of the library disappear behind the work on the data.
- If blocks have to be tiny, push several per call of `produce`.
- If a source allocates every block, the allocator matters more than the queues, because one thread
  allocates what another one frees. With [mimalloc](https://crates.io/crates/mimalloc) as the global
  allocator, "write and read 4 KiB" is about three times as fast.

## Development

```sh
just test        # unit, integration and documentation tests
just test-loom   # every interleaving of the sleep protocol, with loom
just lint        # rustfmt, clippy, rustdoc
just ci          # all of the above
```

### How it works

- A threaded stage and the inline stages behind it form a tree that one thread owns. A block passes
  to an inline stage by a method call.
- Between threads there is one bounded single-producer, single-consumer queue per connection, so
  connecting and disconnecting never touches anybody else's queue.
- Blocks change threads in groups of up to 16 while a stage is fast, and one by one if it takes more
  than a microsecond per block. A source hands on its blocks after every call of `produce`.
- A thread with nothing to do spins for a few microseconds and then sleeps until it is woken. There
  are no timeouts, so an idle pipeline uses no CPU.
- For an edit, the thread hands its tree to the editing thread at the end of a batch and gets it back
  afterwards. The running path pays one relaxed atomic load for this.
- When an edit moves a stream to another queue, the consumer empties the old one first. That keeps
  the order.

## License

[MIT](https://github.com/SeeRich/datastream-rs/blob/HEAD/LICENSE)
