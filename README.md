# datastream-rs

A typed, block-based push pipeline.

```rust
use datastream_rs::{BufferOptions, DataStream, Emitter, Input, Processor, ThreadedBuffer, Upstream};

struct Scale(f32);
impl Processor for Scale {
    type In = Vec<f32>;
    type Out = Vec<f32>;
    fn process(&mut self, input: Input<'_, Vec<f32>>, out: &mut Emitter<'_, Vec<f32>>) {
        let mut block = input.into_writable(); // copies only if another stage still holds it
        block.iter_mut().for_each(|x| *x *= self.0);
        out.emit_writable(block);
    }
}

let source = DataStream::new(Scale(2.0));
// Four threads, each receiving every block, read in place from one shared ring.
for branch in ThreadedBuffer::broadcast(&source, 4, BufferOptions::default()) {
    branch.connect(&DataStream::new(/* your sink */));
}
```

## Concepts

- **`Processor`**: one processing step with typed `In`/`Out`. `process` may emit zero, one or
  many blocks; `finish` is called once at the end of the stream (no per-block EOF checks).
- **`DataStream<P>`**: a processor wrapped as a stage. `a.connect(&b)` only compiles if `a`'s
  output type is `b`'s input type. `processor()` gives access to a stage's state, e.g. results.
- **`SharedBlock<T>` / `WritableBlock<T>`**: data is either shared and immutable, or owned by one
  stage and mutable. `into_writable()` moves the data when you are the only holder and copies
  otherwise; `freeze()` shares a writable block without copying.
- **`ThreadedBuffer`**: a thread boundary. `broadcast(&upstream, n, options)` fans every block
  out to `n` threads through a single lock-free ring: one write per block regardless of `n`,
  and subscribers read blocks in place without touching reference counts.
- **`WaitStrategy`**: how idle threads wait. See the benchmark results below before changing it.

## Benchmarks

```sh
RUSTFLAGS="-C target-cpu=native" cargo run --release --example roofline          # machine limits
RUSTFLAGS="-C target-cpu=native" cargo run --release --example throughput_monitor -- --help
scripts/bench.sh bench/my-run.txt                                                 # full matrix
```

`throughput_monitor` broadcasts blocks from a pool larger than L3 to N consumers that each read
every byte. It reports **unique** throughput (distinct bytes/s) and **eff**, unique throughput as
a fraction of one core's read speed. With broadcast, every consumer has to stream every byte
through its own core, so one core's read speed is the ceiling, no matter how many consumers or
how fast the memory bus is. To use the whole bus, split the data instead of broadcasting it.

Results on an i9-9900K (one core reads DRAM at ≈ 26.5 GB/s; all cores ≈ 44 GB/s), saved in
[`bench/phase3.txt`](bench/phase3.txt). Unique GB/s, with efficiency against one core:

| block  | 1 consumer  | 2           | 4           | 8           |
|--------|-------------|-------------|-------------|-------------|
| 4 KiB  | 25.7 (96%)  | 23.9 (93%)  | 23.0 (86%)  | 18.8 (72%)  |
| 8 KiB  | 26.4 (100%) | 24.5 (93%)  | 23.2 (88%)  | 19.9 (77%)  |
| 64 KiB | 26.8 (100%) | 24.9 (92%)  | 23.6 (87%)  | 20.6 (77%)  |

Efficiency falls gradually as consumers are added, and by about the same amount at 4 KiB as at
64 KiB, so it is not per-block overhead. The likely cause is that broadcast always moves at the
pace of whichever consumer is slowest at that moment.

Compared with v0.1, measured the same way (`bench/baseline.txt` against `bench/phase2.txt`,
both taken with an earlier read loop that capped one core at 21 GB/s): 4 KiB × 4 consumers went
from 9.3 to 17.8 GB/s, 8 KiB × 4 from 15.8 to 18.9, and transport alone from 1.3 to 10.3 M
blocks/s. A synchronous chain went from 52 to 12 ns per stage.

### Running alongside other work

Broadcast is lockstep: the producer can only run as far ahead as the slowest consumer allows.
If the machine has more runnable threads than cores, a preempted consumer stalls the whole
pipeline, and each trip around the queue can cost a scheduler time slice. With 16 busy loops
running beside 4 consumers, 4 KiB transport dropped from about 10 M to 0.27 M blocks/s, and
real reads to about 1 GB/s. That is far worse than a fair share of the CPU. What helps:

- **Reserve cores** for the pipeline (`taskset`, cgroup cpusets, `isolcpus`). This avoids the
  problem entirely.
- **A deeper queue** (`BufferOptions::depth`) means fewer trips around it: depth 8192 was 7×
  faster than 1024 under that load, at the cost of more blocks in flight.
- **Lowering the other work's priority** helped only partly (`nice 19` on the busy loops gave
  1.3–2.2 M blocks/s).
- Changing the wait strategy did not help.

## Testing

```sh
cargo test
# The broadcast ring is the only unsafe code. loom explores every interleaving of small
# producer/subscriber models (within a preemption bound) and fails on any racy slot access:
RUSTFLAGS="--cfg loom" cargo test --release --lib ring::loom_tests
```

## Profiling

`perf` needs access to performance counters. On many distros that is off by default:

```sh
sudo sysctl kernel.perf_event_paranoid=1     # until reboot
perf record -g --call-graph dwarf target/release/examples/throughput_monitor
perf report
```

On macOS: `cargo instruments --release --example throughput_monitor -t time`.

## Features

- `deadlock_detection`: enables parking_lot's deadlock detector. It adds measurable overhead to
  every lock operation, so it is for debugging only.
