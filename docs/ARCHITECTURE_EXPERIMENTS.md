# The `flow` module: experiments, architecture and measurements

This document records how `datastream_rs::flow` was designed. It covers the research, the three competing proposals, the six experiments that tested the synthesized design, how the measurements changed the design, the final API, and how the implementation compares with the v0.2 pipeline it extends.

All numbers come from one machine: an Intel i9-9900K (8 cores, 16 threads, 16 MiB L3). One core reads DRAM there at about 26.5–28 GB/s. Every comparison follows the protocol in §3.2. The detailed write-up of each experiment is in [`docs/experiments/`](experiments/); this document links to them rather than repeating them.

> **Status.** Complete as of 2026-12-03. The implementation is in `src/flow/` behind the `flow` feature. The final measurements are in §9.4 and the requirement coverage in §10.

## Contents

1. [Summary](#1-summary)
2. [The question](#2-the-question)
3. [Method](#3-method)
4. [Research inputs](#4-research-inputs)
5. [Three proposals and one synthesis](#5-three-proposals-and-one-synthesis)
6. [The experiments](#6-the-experiments)
7. [What the measurements changed](#7-what-the-measurements-changed)
8. [Final architecture and API](#8-final-architecture-and-api)
9. [Performance against v0.2](#9-performance-against-v02)
10. [Requirement coverage: `flow_demo`](#10-requirement-coverage-flow_demo)
11. [Limitations and future work](#11-limitations-and-future-work)
- [Appendix A: Reproducing the results](#appendix-a-reproducing-the-results)
- [Appendix B: File map](#appendix-b-file-map)

---

## 1. Summary

**The architecture is "Segments over Queues".**
- A flowgraph is a typed DAG.
- At `start()` the graph is split into **fused synchronous segments**. A segment is a tree of processors called depth-first under one lock per batch, as v0.2 does but without a lock per stage.
- Segments are joined by **one queue type** placed only where the user asks for one. That queue is "ring v3": the v0.2 Disruptor broadcast ring plus `Waker`s, batched publish, a byte high-water mark, spare cursor slots for runtime subscribers, and owned delivery to a single subscriber.
- Each segment is driven by a `Pipe` that any `Executor` can run: threads, tokio, the caller's thread, or a device's driver.
- Backpressure, stream ends and runtime edits use the WHATWG Streams vocabulary: `desired_size`, `ready`, close and abort forward, cancel backward, and explicit tee policies.
- Accelerators plug in through a `Device` trait. The framework drives it over finite pools of owned buffers.

**How the design was reached.**
1. Three research reports: FutureSDR, the WHATWG Streams standard, and prior art on live graph edits and mixed sync/async runtimes.
2. Three independent proposals: perf-first, FutureSDR-style and WHATWG-style.
3. One scored synthesis with twelve explicit decisions (D1–D12). Each decision except D12 (a judgment call) named the experiment that would test it, and all but D2 and D12 named a fallback.
4. Six experiments (E1–E6), about 14,000 lines of standalone benchmark code. They were measured serially with interleaved A/B runs.
5. Each experiment was written up against its pre-registered hypotheses and then checked number by number by an adversarial reviewer.

**What the data decided.**
- Ten of the twelve decisions survived, most with changed parameters.
- One decision changed (D10: CPU buffer pools lost 19.8% to v0.2's in-order recycling).
- One mechanism was replaced (D6: an `async fn` driver loop cost 8.4 ns per block, so the async head is polled directly instead).
- Nine defaults or rules changed because of a measurement (§7). One of them, E5's half-HWM subscriber wake, was not built.

**Headline measurements.**
- A fused stage costs **4.56 ns** against v0.2's 12.44 (E2).
- A queue hop with batched publish costs **24.9 ns per block** against 44.7 (E1).
- Owned delivery removes a copy worth **+66 to +83%** for a mutating stage after a queue (E2).
- A 4 MiB byte high-water mark cuts peak memory at 64 KiB from **64 MiB to 4 MiB** and p99 latency **205×** (E5).
- All runtime edit kinds are **exact over 1.9 M edits** (E4).
- A simulated FPGA reaches **99.7%** of its modelled bandwidth through the generic device driver (E6).

**Implementation against v0.2** (the final run after phases B2/B3, §9.4, with run B of §9.3 for comparison):
- **Reads.**
  - With 1, 2 and 4 consumers, every block size is within noise in both runs. In the final run every row is inside the 3% gate (−2.7% to +2.7%).
  - With 8 oversubscribed consumers the rows are within noise, and three of the four change sign between runs.
- **Transport** through thread pipes is 1.8–2.4× v0.2 (Tokio pipes 1.1–1.6×): 40.1 against 16.8 Mblk/s at 4 KiB × 1.
- **Writing sources** are within noise of v0.2 in every row. Allocating sources are above it in every row of both runs.
- **A fused stage** costs 5.0–5.7 ns against v0.2's 12.1–12.3. A one-stage chain costs 13.3 ns against 15.8.
- **An async pipe head** costs 22–26 ns per block more than a sync one. That misses E3's ≤ 3 ns gate.
- **Runtime edits.**
  - Correctness: 800,000 edits of all four kinds with 0 violations.
  - Latency: 6.7–36.5 µs at p99 at 2000 edits/s, and 104 µs for the `remove_async` inverse.
  - Producer throughput: 100% and 96.5% of steady at 100 and 1000 edits/s (each with its inverse, twice E4's operation rate), and 81% in a back-to-back storm.
- **The real `BlockPool`** is 28% slower than recycling at 4 KiB × 1, which confirms D10.
- **`flow_demo`** passes every R1–R4 check in both drive modes, in 1.65 s at its default size.
- **Review.** Three adversarial review rounds of phases B2/B3, with repro tests, confirmed 50 defects: 28, 20 and 2 distinct ones (§3.3). 49 were fixed with regression tests. The remaining one, and three pre-existing issues found in round 3 (two stop races, and `Drop`s that wait for the graph to end), are documented in §11. The third round came after the final run and left the per-block machine code unchanged, so these numbers stand (§9.4).
- **Miri** found no undefined behaviour or data race in crate code, and no leak except the intended one: a device stage leaks its in-flight blocks when the device's `quiesce` panics (§11, Devices), so the two tests of that path run with `-Zmiri-ignore-leaks` (§3.3, item 9). Its one report of undefined behaviour was in a dependency, `parking_lot_core`'s futex call, which the runs patched locally.
  - Stacked Borrows: all 243 tests ran. 235 pass; the 8 that re-run their binary as a child process are ignored, and their 8 children pass when run directly.
  - Schedules: the 71 lib and pool tests pass under 8 seeds each.
  - Tree Borrows: all 243 tests ran. 235 pass, the slowest in 78 minutes; the same 8 are ignored, and their 8 children pass.
  - Miri found two test races, both fixed in the tests: a wake-batch test that assumed where a task parks, and a stats check whose single read of a `Relaxed` counter weak memory let lag. It also found one robustness issue, waiter lists that grow with wakers that fail `will_wake`. Every waiter that keeps state between polls now holds one entry, and only the stateless `BlockPool::poll_alloc` still deduplicates by `will_wake` (§3.3, item 10; §11).

---

## 2. The question

The goal was an experimental block-based streaming pipeline, with blocks of 4, 8, 16 and 64 KiB, that meets four requirements:

| | Requirement | What it means here |
|---|---|---|
| R1 | Sync and async support | Processors may be plain functions or `async`. Graphs can be fed and drained from sync threads or async tasks. |
| R2 | Backpressure | Memory is bounded everywhere. A slow consumer slows its producer and is never silently overrun, unless a lossy path is explicitly requested. |
| R3 | A DAG built at construction, plus runtime insertion | Build a typed graph up front. While it runs, insert, remove or tap processors without losing, duplicating or reordering data. |
| R4 | Extensible backends | Threads, tokio, and something like an FPGA, without rewriting processors and without the core depending on any one runtime. |

**Two constraints made this hard.**
- **The v0.2 hot path is already efficient.** v0.2 reads 4 KiB blocks at 84–92% of the single-core DRAM roofline (1–4 consumers). At 4 KiB the budget is about 160 ns per block, so any framework cost shows up immediately: a 10 ns hop is 6%.
- **The requirements pull against each other.**
  - Async support suggests one task per element (FutureSDR), which costs a wake and a queue per hop.
  - Runtime insertion needs safe edit points, which suggests locks or messages on the hot path.
  - Backends need ownership rules for device memory.

The study's job was to find a design where these features cost nothing on the paths that do not use them, and to prove it by measurement.

---

## 3. Method

### 3.1 Baseline

The baseline is the crate at commit `fc7eea1` (v0.2): `DataStream` stages, each holding its processor behind an `Arc<Mutex>`, connected through `ThreadedBuffer`. That is a Disruptor-style broadcast ring (`src/ring.rs`) in which every subscriber reads every block in place and the slowest subscriber gates the producer. It was measured before any new code was written, and the results are recorded in [`bench/v3-baseline.txt`](../bench/v3-baseline.txt):

| Row | v0.2 | Per block |
|---|---|---|
| Broadcast, real reads, 4 KiB × 1 / 4 / 8 consumers | 25.59 / 23.15 / 18.26 GB/s | 160 / 177 / 224 ns |
| Broadcast, real reads, 64 KiB × 4 | 25.46 GB/s | 2.57 µs |
| Transport, no reads, 4 KiB × 1 / 4 / 8 (includes one v0.2 stage lock) | 18.18 / 13.19 / 10.74 Mblk/s | 55 / 76 / 93 ns |
| Writing producer, 4 KiB × 4, alloc / recycle | 17.09 / 20.89 GB/s | 240 / 196 ns |
| Writing producer, 64 KiB × 4, alloc / recycle | 29.41 / 29.37 GB/s | |
| Synchronous chain | 12.5 ns/stage (8 stages), 15.9 (1 stage) | |

Experiments that needed the v0.2 ring compiled the unmodified `src/ring.rs` into the experiment with `#[path]`. That kept the baseline byte-identical without touching `src/`.

### 3.2 Measurement protocol

The same 4 KiB × 4 configuration read between 21.9 and 23.2 GB/s in different sections of the baseline file. Differences of about 5% were noise unless the runs were interleaved. Every comparison in this study therefore uses the same protocol:

- **Interleaved rounds.** [`experiments/interleave.sh`](../experiments/interleave.sh) runs the variants of a group round-robin (A B C A B C …) for 5 rounds. Slow drift in machine state, such as thermals, page cache and background load, then affects every variant equally.
- **Median and spread.** Each variant reports the run with the median primary metric, plus `spread = (max − min) / median` over its rounds. The primary metric is `unique=` (distinct GB/s) where present, otherwise `metric=`.
- **Significance rule.** A difference between two variants is real only if it exceeds **max(3%, 2 × the larger of the two spreads)**. Anything smaller is "within noise" and claimed as neither a win nor a loss. This rule is strict on purpose, and many verdicts below say "not resolved" because of it.
- **Quiet guard.** Before a group starts, the script waits until no compiler or test binary is running and the CPUs are under 10% busy. While the group runs it samples every 0.3 s for compiler or test activity. Since the final run it also samples, once a second, the CPU used by every process outside the benchmark's own process tree ([`experiments/foreign_cpu.py`](../experiments/foreign_cpu.py)). A group is discarded and rerun, up to 8 times, if either sampler saw activity, with foreign load counted above 1.5 cores. A group still disturbed after 8 reruns is flagged. Builds by other agents, or a Docker build on the same desktop, could therefore share the machine without leaking into results. No group in the final E1–E6 runs ended disturbed.
- **Build and codegen.** All binaries are built in release mode into a dedicated `target/bench` with `-C target-cpu=native`. Each run checks with `objdump` that the read kernel (`common::sum`) contains no `vpgather`. An earlier build had vectorized the "read every cache line" loop into gathers, which would have made reads look cheaper than they are.
- **Oversubscription.** Rows with more threads than cores are marked "oversub" and treated as informational.
- **Limits of the tooling.** `perf` was not available (`perf_event_paranoid=4`), so explanations rely on counters the binaries report themselves: CPU time, copies, polls, allocations, producer waits, wakes and peak memory.

### 3.3 Process

The work ran as a sequence of multi-agent phases. Agents worked in parallel within a phase, and every phase ended with adversarial review before its results were used.

1. **Research.** Three parallel reports were written:
   - [01 FutureSDR](research/01-futuresdr.md)
   - [02 WHATWG Streams](research/02-whatwg-streams.md)
   - [03 Prior art](research/03-dynamic-graphs-and-async-prior-art.md): GStreamer, GNU Radio 3 and 4, Rust dataflow frameworks, channels, wakeup costs, accelerator buffer models
2. **Proposals.** Three independent designers each wrote a complete proposal from a different stance:
   - [A, perf-first](research/proposals/A-perf-first-fused-segments.md)
   - [B, FutureSDR-style](research/proposals/B-futuresdr-style-kernels.md)
   - [C, WHATWG-style](research/proposals/C-whatwg-style-streams.md)
3. **Judgment and synthesis.** The proposals were scored, and one architecture was synthesized with twelve decisions. Each decision has a rationale and, except D12, the experiment that tests it; all but D2 and D12 have a fallback. A hot-path budget gives each mechanism a target, and each experiment has pre-registered hypotheses and acceptance criteria. See [04 Design synthesis and experiment plan](research/04-design-synthesis-and-experiment-plan.md).
4. **Experiments.** Six standalone binaries, `experiments/e1_edges.rs` … `e6_device_backend.rs`, were built in parallel. Each was reviewed adversarially for confounds before measurement. Each file's `//!` header records its hypotheses, any deviations from the plan, and the confounds the review found.
5. **Measurement.** [`experiments/measure_all.sh`](../experiments/measure_all.sh) ran the six measurement scripts serially into `bench/exp/eN-2026-12-03.txt`: 141 interleaved groups (E4's six single-run stress checks included), none of which failed.
6. **Analysis.** For each experiment, one analyst wrote `docs/experiments/eN.md` against its hypotheses. An independent skeptic then re-derived every number from the raw file, re-applied the significance rule, checked each verdict against its pre-registered criterion, and corrected the write-up. Each file ends with "Review notes" listing what the skeptic changed.
7. **Implementation, phase B1 (core).** `src/flow/`: queue, segment, pipe, executors, graph builder, inlets and outlets. It was followed by:
   - a review with repro tests (`tests/flow_core.rs`, `tests/flow_review.rs`);
   - a parity run against v0.2 (§9.1);
   - a performance pass that bisected the lagging rows step by step, with its own adversarial review (§9.2);
   - an independent re-run of the full parity (§9.3).
8. **Implementation, phases B2/B3.** One workflow built and reviewed them:
   - **Build.** Runtime edits and the buffer pool were built in parallel. Devices, merge, lossy taps and pooled inlets were then built on top of both, and finally `flow_demo` with `tests/flow_requirements.rs`. Each builder ran its own loom models, ASan and A/B checks of the hot path.
   - **Review, round 1.** Three lenses: concurrency, memory safety and devices, and requirements and API. Each finding came with a failing repro test, and an independent verifier tried to refute it. 29 findings were reported and 28 confirmed (5 critical, 7 major, 16 minor). Examples: a `remove_async` whose subscriber died stranded its handback and blocked the producer forever; repeated lossy attach/detach nested dead tees until the producer's stack overflowed; `stop` never woke a producer parked in `poll_ready`. One agent fixed all 28, each with a regression test.
   - **Review, round 2,** of that fix pass by three fresh lenses: protocols and unsafe code, liveness, and hot path and docs. They found 20 more defects, all confirmed (2 critical with one root cause, 1 major, 17 minor). The critical one: a `stop(Drain)` racing an inlet's close or abort lost the stashed block and hung the consumers. The major one: a wake-up handshake that loom passed only because the loom build has a fence that production builds lack. 19 were fixed, with regression tests checked to fail on the unfixed tree. One minor item, a theoretical lost wakeup with custom lazy executors, is documented in §11.
   - **Review, round 3,** of the round-2 changes, after the final benchmarks, by two lenses: protocols and unsafe code, and liveness and the API contract. Both found the same 2 major defects. A drain stop deadlocked when a discarded block's `Drop` stopped the graph. An inlet abort racing a drain stop was reported as a success. Both were fixed with regression tests, and so was the shared-pool gap in `PoolTooSmall`. An independent check found no new defect (§9.4).
   - **Hot path.** Every fix pass compared the per-block machine code (`QueueTx::push`, `Node::push`, the inlet push, the subscription head, the lossy tee) against the previous tree with `nm`/`objdump`. No pass added a per-block atomic, lock, allocation or branch to library code; the instruction streams differ at most in field offsets. Codegen-unit partitioning can still move a benchmark's own processor in or out of line (§9.4).
9. **Miri,** after the flow module was committed (nightly 2026-11-08). Each test ran in its own Miri process. Each test failure of the first Stacked Borrows run, and the wake-batch stall, was diagnosed by one agent and the diagnosis checked by another. `r2`'s Tree Borrows failure was diagnosed directly, and a later review checked that diagnosis. Timeouts and disk-quota failures were rerun with a longer limit. Two final reviews checked this section against the run logs.
   - **Passes.**
     - Stacked Borrows: every test, and the 8 children (below).
     - Schedules: the lib and pool tests under 8 seeds each (`-Zmiri-many-seeds=1..9`).
     - Tree Borrows: every test, and the 8 children.
     - These passes first ran on a copy from before the wake-batch and `r2` fixes. The lib tests, which compile the lib's test-only hooks, then ran again on the final tree in all three passes. The fixed `r2` test ran again under Stacked Borrows on the final tree, and under Tree Borrows on the copy just before it, which has the same integration-test code. For every other integration test, the earlier copy compiles the same code as the final tree, apart from panic line numbers. The later changes are test-only lib code and comments, which integration tests do not compile, and `r2`'s own body, which the other tests do not run.
   - **Changes needed to run under Miri.**
     - `membarrier::available()` returns false under `cfg(miri)`, because Miri cannot make the syscall. Miri therefore checks the portable path, where both sides fence.
     - `parking_lot_core` 0.9.12 passes the futex word to its variadic `syscall(SYS_futex, ...)` as `&AtomicI32` in `futex_wait`, and as `*const AtomicI32` in `UnparkHandle::unpark`. Miri requires `*mut u32` and reports the mismatch as undefined behaviour ("incorrect c-variadic argument type"). The Miri runs used a local copy patched to pass `*mut u32` (Appendix A). The crate's `Cargo.toml` is unchanged.
     - Tests shrink and their timeouts grow under `cfg(miri)` (`MIRI_SLACK`, `MIRI_SHRINK`). Interpreted code runs roughly 10³–10⁴ times slower than native, and Miri's clock jumps ahead whenever every thread is idle, so fixed sleeps no longer order threads.
     - The 8 tests that re-run their own binary as a child process are `#[cfg_attr(miri, ignore)]`, because Miri cannot spawn processes. Their children, which are `#[ignore]`d themselves, were run directly with `--ignored`, the child's environment variable set through `-Zmiri-env-set`. The two children of the `quiesce`-panic path also take `-Zmiri-ignore-leaks`, because the stage leaks its in-flight blocks there on purpose (§11, Devices).
     - `r4_device_on_three_executors` joins its test executor's thread under Miri. Otherwise Miri reports the thread still running when the test ends.
   - **Findings.** None was undefined behaviour or a lost wakeup in the crate's own code.
     - `tokio_task_with_a_wake_batch_is_woken_by_the_push_that_fills_it` stalled under some seeds: it was the 1 failure of the 71 tests in the seed pass, and in isolation it failed 16 of 32 seeds. Its 2 ms "both tasks have parked" sleep does not hold under Miri's clock. A task parked inside a burst and then waited for its own batch, as the batch rule implies (now documented, §11).
       - The test now waits until both consumers are parked at the burst's start, through a test-only hook, and then checks that both count as eager.
       - Two new loom models check the hook. One checks that a subscriber it reports parked at p is woken by the batch from p. The other checks that it never passes an earlier park's marker off as the current one.
       - The eager check and the stale-marker model were mutation-tested. An async head that ignores `Tokio::spawn`'s no-timeout mark fails the test in 20 of 20 native release runs; an earlier draft's eager check, made once before the first burst, caught it in only 2 of 40. Loading the marker before the flag fails the stale-marker model.
       - The fixed test passes all 32 seeds.
     - `r2_device_window_is_never_exceeded` read a device stage's peak counter once. The stage records it in a `Relaxed` counter just after each submit, and Miri's weak-memory emulation showed the read lagging. The test now waits for the counter to catch up.
     - `poll_alloc_registers_once_and_is_woken_by_a_free` failed because Miri does not merge the vtables of a std `Waker` and its clone, so `will_wake` returns false between them. std documents that false negative as allowed. The test now polls with a clone under Miri. The library weakness it exposed, waiter lists that grow with such wakers, was fixed next (item 10). The test still polls with a clone, because the stateless `BlockPool::poll_alloc` it tests still deduplicates by `will_wake` (§11).
     - The rest were timing assumptions and unscaled timeouts, fixed as listed above.
   - **Non-test builds.** Apart from the `cfg(miri)` check in `membarrier::available()` and doc comments (`Tokio`'s rustdoc, the `queue` module docs), every change is in tests or behind `#[cfg(test)]`. The inlet and segment hooks are `#[cfg(all(test, not(loom)))]`. The queue's `parked_at` marker and `Writer::test_parked_at` are plain `#[cfg(test)]`, because the loom models use them. So native non-test machine code is unchanged; only panic line numbers shift.
10. **Waiter lists, after Miri.** The growth that Miri exposed (item 9) was then fixed. Each waiter that keeps state between polls holds a key to one entry, as `register_interrupt` does: an `Alloc` future, a blocking allocation, an inlet, `WaitGraph` and `EditFuture`. A re-poll updates the entry in place, and dropping the waiter removes it (§11).
    - **Regression tests,** each checked to fail on the unfixed tree:
      - An `Alloc` future and an inlet polled 20 times with new wakers keep one registration, and a free wakes only the last waker. Before, there were 20 entries and each was woken.
      - A graph awaited the same way is woken once, through the last waker. Before, all 20 were woken.
      - Dropped futures take their entries back.
      - A new loom model polls a pool waiter again with a new waker.
    - **Review, round 1.** Three lenses: the pool protocol, the completion waiters, and completeness and tests. A refuter checked each finding. Confirmed:
      - Important: the change made the stateless `poll_alloc`'s deduplication unsafe. It skipped its registration for an equal keyed entry, which can now leave without a wake. Take one task that polls an `Alloc` future and `poll_alloc` with one waker (as `join!` does), then drops the future: the free woke nothing, though a block was free. `poll_alloc` now deduplicates only against its own entries.
      - Important: the module docs linked a private type, which fails `cargo doc` under the module's lint.
      - Minor:
        - a comment and two docs misstated invariants;
        - the tests' wakers all shared one counter, so they could not tell the last waker from the first;
        - an inlet's `alloc_async` dropped while waiting, or an `alloc_blocking` ended by an error, left its entry until a free or the inlet's drop;
        - nothing tested `EditFuture`'s keyed path.
      - Pre-existing: a drain stop's future discarded the end check's `Ready` when its own try left stashes. A second driver could take the full queue's producer slot and end the graph between that try and the check. The future then stayed `Pending`, with nothing to wake it. It now returns the result. A test-only hook between the try and the check sets up that race.
      - Refuted: that the graph-await test's 50 ms sleep was racy. The end runs on the test thread there.
    - **Review, round 2,** of those fixes, by two lenses: the library, and tests and docs. Confirmed:
      - The hook test's first version ended the graph without taking the slot, so it tested the `Ready` but not the lost wakeup. It was rewritten: the second driver now takes the slot, and the test checks that nothing woke the future.
      - §11 still stated the old deduplication rule.
      - `PoolStats::waiting`'s doc overstated when blocking allocations register; they do only while they park.
      - A pre-existing limitation of drain stops, now documented in §11 and in `GraphHandle::stop`: a second waiter that takes the queues' producer slots and then stops waiting while still alive leaves an awaiting task asleep.
    - **Mutation checks.** Ten mutants each restore one defect:
      - `poll_alloc` deduplicating against keyed entries;
      - a keyed entry that keeps its first waker, in the pool and in the completion;
      - `EditFuture` registering unkeyed;
      - `WaitGraph`, `EditFuture`, `Registration` and `alloc_async` drops that keep their entry;
      - the old drain branch;
      - the recheck path keeping its entry.

      Each mutant fails at least one test. The last fails only the loom model.
    - **Checks.**
      - Release and debug suites.
      - Loom: 34 models, 6 of them in `pool.rs`.
      - ASan on the lib, pool, review and edit tests.
      - Miri on the final tree, as in item 9:
        - Stacked Borrows: all 254 tests ran. 246 pass; the 8 that re-run their binary as a child process are ignored, and their 8 children pass.
        - Tree Borrows: the 97 lib, pool and review tests pass.
        - Schedules: the 81 lib and pool tests and the graph-waiter test pass under 8 seeds each.
        - Miri reported no undefined behaviour or data race, and no leak apart from the intended one: the two `quiesce`-panic children again run with `-Zmiri-ignore-leaks`.
      - Clippy, rustfmt, and rustdoc with `-D warnings`.
      - The new tests passed 50 repeated runs.
    - **Hot path.** The per-block code of `flow_pool_source` and `flow_chain` was compared with HEAD:
      - Unchanged after normalising offsets: `QueueTx::push`, `Node::push`, the tee, the release, `try_take`, the inlet's batch push and both benchmarks' `main`.
      - `Inlet::alloc_blocking`'s fast path has the same instructions apart from register allocation: it reloads the pool pointer from its stack slot before the final decrement.
      - `Alloc`'s drop and `Inlet::alloc_async` add one inline check of an `Option` per allocation.

      The benchmarks were not rerun.

---

## 4. Research inputs

### 4.1 FutureSDR

FutureSDR is a Rust SDR framework.
- **Model:** every block is an async task with typed stream ports and message ports, scheduled by a pluggable `Scheduler`.
- **Accelerators:** they enter through host-to-device and device-to-host buffer pairs whose host side implements the ordinary CPU buffer traits.

Its strongest area is backend extensibility. Executor, transport and kernel logic are three orthogonal axes, and that split carried straight into this design.

**Taken:**
- the three-axis backend split (`Executor`, queue/transport, processor);
- "an accelerator is a finite pool of owned buffers with credits";
- a framework-owned device driver loop (from proposal B; FutureSDR's accelerator blocks are hand-written);
- notifying a peer only when it is parked;
- interruptible waits inside an async processor (FutureSDR issue #200).

**Rejected:**
- **A task per block.** It means a wake and a queue per hop. At 4 KiB that costs more than the work, as E2 and E3 confirmed.
- **Breadth-first scheduling.** It loses cache locality for stages that touch every byte.
- **String-dispatched message handlers.**
- **Nightly return-type notation.**
- **"One finished reader kills the writer for everyone."** In this design, cancel flows upstream only when *every* lockstep subscriber is gone.

FutureSDR has no live graph mutation, so R3 had to come from elsewhere. See [research/01](research/01-futuresdr.md), §7.

### 4.2 WHATWG Streams

The web's streams standard defines readable, writable and transform streams, queuing strategies, and `pipeTo`.

**Taken:**
- **One backpressure number per queue:** `desiredSize = highWaterMark − queueTotalSize`. Producers wait on a `ready` signal that changes only when backpressure turns on or off. This became `Inlet::desired_size` and `poll_ready`.
- **Byte-based high-water marks.** 4 KiB and 64 KiB blocks then share one memory budget. This became `Queue::bytes(4 MiB)`, the default.
- **BYOB, "the framework lends you a buffer to fill".** This became pool `alloc()` for device memory.
- **pipeTo's four propagation rules:** errors and closes forward, cancels backward. Its "release the locks and leave unread chunks queued" semantics is the model for inserting a processor without losing data. This became `End::Close`/`End::Abort`, upstream cancel, and the `switch_seq` edit contract.

**Rejected:**
- **`tee()`.** The faster branch sets the pace and the slower one buffers without bound. This is a known flaw kept for web compatibility. The v0.2 ring's "slowest subscriber gates" behaviour is the better default, so the policy is made explicit: `Lockstep`, or `Lossy` on a bounded side queue.
- **JavaScript overheads:**
  - a promise per chunk per hop;
  - microtask hops;
  - a `size()` callback per chunk;
  - float sizes;
  - one write in flight.

See [research/02](research/02-whatwg-streams.md).

### 4.3 Other prior art

- **GStreamer and GNU Radio 3/4.** The only safe edit point is *between blocks*.
  - GStreamer uses pad probes plus in-band events, at the cost of one branch per buffer.
  - GNU Radio 3 stops the world.
  - GNU Radio 4 sends edits as scheduler messages and checks every 16 `work()` calls.
  - Lessons taken: edit at batch boundaries under a lock the hot path already takes; across threads, use a sequence number; keep the per-block cost at one relaxed load per batch; drain stateful elements before removal; check types with `TypeId` when inserting at runtime.
- **Joining a broadcast ring at runtime is safe "at the head".** A joiner that starts at the producer's next sequence number can never see an overwritten slot. This became the producer-mediated subscribe, E4's tap.
- **Wakeup costs.** A context switch costs 1.2–2.2 µs. At 4 KiB (about 160 ns per block) a park and unpark per block is 10× over budget, so wakes must be batched and edge-triggered, and the free path must cost one load.
- **Executor independence.** Libraries that depend only on `core::task` and abstract spawning through a small trait work under any runtime. The `flow` core depends on `core::task`, `atomic-waker`, `parking_lot` and `crossbeam-utils`; tokio is optional.

See [research/03](research/03-dynamic-graphs-and-async-prior-art.md).

---

## 5. Three proposals and one synthesis

### 5.1 The proposals

| | A: Fused Segments (perf-first) | B: Kernels on Domains (FutureSDR-style) | C: Streams (WHATWG-style) |
|---|---|---|---|
| Core idea | Fused synchronous segments, one lock per batch, queues only at execution boundaries | Every element is a kernel task, polled breadth-first inside "domains" | Readable/Writable/Transform, with queues only at boundaries and WHATWG semantics |
| Best ideas | The spill rule (all waiting happens in the driver), `try_run`/`poll_run`, batched publish, typed handles | `Device` trait with a framework driver, cursor handoff, `End::Handoff`, producer-mediated join, `take()` | `desired_size`/`ready`, byte high-water marks, pipeTo propagation, `switch_seq` table, explicit rejection of `tee()` |
| Main weakness | Compile-time placement, subtree migration, a new unsafe block handle | A task and a queue per element at 4 KiB; heavy, partly untyped API | Seven processor traits, a generic memory parameter on every block |
| Meets all 4 requirements | 9 | 9 | 9 |
| Hot path vs baseline | 9 | 6 | 8 |
| API ergonomics and type safety | 7 | 5 | 7 |
| Implementable in a few thousand lines | 6 | 4 | 6 |
| Backend extensibility (incl. FPGA) | 7 | 9 | 9 |
| **Total (of 50)** | **38** | **33** | **39** |

No proposal won outright.
- A and C share one skeleton: fused sync segments, queues only at boundaries, poll-able drivers, and edits at batch boundaries. They differ in vocabulary and in how much the type system encodes.
- B has the best device model and the most concrete edit protocol. Its core, a task per element, is the wrong default at 4 KiB.

The scorecard with every adopt/drop list is in [research/04 §1](research/04-design-synthesis-and-experiment-plan.md#1-scorecard).

### 5.2 The synthesis: "Segments over Queues"

```
 user thread (sync)            Threads executor                              Tokio executor
 Inlet::push ──▶ Queue Qa ──┐
                            ├─▶ [pipe P0: merge → Stamp → Crc (fused, HWM 0)] ──▶ Queue Q (ring v3, byte HWM)
 user task (async)          │                                                    ├─ Lockstep ─▶ [P1: SeqCheck → Stats]       (Threads)
 Inlet::send().await ─▶ Qb ─┘                                                    ├─ Lockstep ─▶ [P2: async SlowNet]          (Tokio)
                                                                                 ├─ Lossy ───▶ [P3: RateMeter] (attached at runtime)
                                                                                 └─ Lockstep ─▶ [P4: DeviceStage<SimFpga>] ─▶ Queue ─▶ Outlet
```

**Segments.**
- A segment is a maximal tree of synchronous processors joined by fused edges: no queue, high-water mark 0, depth-first calls as in v0.2.
- It has exactly one head: an inlet, a queue subscription, a merge, an async processor or a device.
- It is driven by exactly one pipe.

**Queues.**
- Queues exist only where the user puts one.
- A pipe never blocks inside the call chain. A full queue stashes the block, and the pipe waits before taking more input.
- Every waiting point is a `Waker`, so the same pipe runs on a thread, a tokio task or a device's IRQ thread.

**Edits.** Edits happen at batch boundaries: under the owning segment's lock, by claiming a spare cursor, or by handing a cursor to a new pipe.

### 5.3 The twelve decisions and how they fared

Each decision was stated with its rationale, the experiment that tests it (except D12) and a fallback (except D2 and D12) before any experiment ran. The Outcome column summarizes §6.

| # | Decision | Tested by | Outcome |
|---|---|---|---|
| D1 | A segment owns its stage tree (`Box<dyn Downstream>`) under one `parking_lot` lock per batch; no lock per stage | E2, E4 | **Kept.** 4.56 vs 12.44 ns/stage. The same lock is a correct edit point with no resolvable cost, provided editors use `unlock_fair`. |
| D2 | Depth-first calls inside a segment | E2, E3 | **Kept.** 2.75–5.19× the per-core throughput of stage-per-thread. Breadth-first batches lose 30.1% at 64 KiB. |
| D3 | One queue type, ring v3 | E1, E4 | **Kept.** Waker support has no measurable cost. Batched publish gives +79% at 1 subscriber but needs a byte cap. Channels lose 81–98% on fan-out. |
| D4 | Never block inside the call chain: stash at a full queue, and the driver waits | E5 | **Kept.** The memory bound held in 415/415 runs. The driver gates on "stash empty and `desired_size` > 0". |
| D5 | `Pipe::try_run` (never touches a Waker) plus `poll_run` | E1 | **Kept**, shown sufficient but not necessary. No spin inside `poll_run`. |
| D6 | v0.2 `Processor` unchanged; `AsyncProcessor` (RPITIT) always heads a pipe | E3 | **Structure kept, driver changed.** An `async fn` driver loop costs +8.4 ns/block; polling the future directly costs +1.1–1.5. |
| D7 | Default `Queue::bytes(4 MiB)`, floor 64, cap 1024 | E5 | **Kept.** 64 → 4 MiB peak and 205× lower p99 at 64 KiB. E5's half-HWM subscriber wake was not built (§7, item 5). |
| D8 | WHATWG-style switch semantics with `switch_seq`; four edit mechanisms | E4 | **Kept.** All mechanisms exact over 1.9 M edits. The consumer-side splice misses its 50 µs p99 target (63 µs). |
| D9 | `Executor`, `Device` plus framework `DeviceStage`, `BlockAlloc`/`BlockPool` | E6 | **Kept, with five trait amendments.** 9.97 of 10 GB/s modelled; ownership exact under abort. |
| D10 | `Buf` payload whose `Drop` returns memory to a pool | E6 | **Changed.** CPU pools are 19.8% slower than v0.2's in-order recycle. Pools are kept for device/DMA memory only. |
| D11 | Tee policies `Lockstep` (default) and `Lossy { capacity }` | E5 | **Kept.** Conservation exact; cost within noise. Capacity should be in bytes. |
| D12 | Placement checked at `start()` through `Caps`, not in types | — | Kept by judgment; not tested. |

---

## 6. The experiments

Each experiment is one self-contained binary under `experiments/` (1,800–3,000 lines each), with a measurement script `experiments/run_eN.sh` and raw results in `bench/exp/eN-2026-12-03.txt`.
- None of them depends on `src/flow`. Each implements just enough of the design to test its question.
- Each was built in parallel by a separate agent and reviewed for confounds before measurement.
- Below, each experiment gets its question, the key numbers and its decisions. The linked write-ups have the full tables, every verdict with its criterion, and the caveats.

Unless a cell says otherwise, numbers are medians of 5 interleaved rounds, and the spread follows in parentheses.

### 6.1 E1: Edges, the queue transport ([write-up](experiments/e1.md))

**Question.** Can one queue type serve thread-to-thread, thread-to-task and task-to-task edges without costing v0.2's ring anything? Which wake protocol and publish policy should it use? (D3, D5.)

**Built.**
- Variants:
  - `ring02` (the unmodified v0.2 ring);
  - `ring3` (plus a per-cursor `AtomicWaker`, a producer waker woken by consumers with low-water hysteresis, and a try/poll split);
  - `ring3-batch` (publish every 16 blocks and before any wait);
  - crossbeam and tokio channels for comparison.
- Consumers ran as threads or as tokio tasks.
- Workloads: real reads, transport only, and a writing producer.

**Key results.**

| Row | `ring02` | `ring3` | `ring3-batch` | Verdict |
|---|---|---|---|---|
| Transport 4 KiB × 1, ns/block | 43.9 (5.6%) | 44.7 (6.1%) | **24.9** (8.2%) | Batch: +79.2% throughput, real |
| Transport 4 KiB × 4, ns/block | 72.4 (7.3%) | 57.2 (8.6%) | **26.5** (11.8%) | Batch: +115.8%, real |
| Reads 4 / 16 / 64 KiB × 4, GB/s | 24.11 / 24.75 / 25.63 | 24.40 / 24.87 / 25.78 | — | Waker cost: all within noise |
| Writing producer 64 KiB × 4, recycle, GB/s | 30.02 (3.2%) | 29.97 (3.1%) | 28.06 (2.9%) | Batch: **−6.4%, real loss** |

| Fan-out, 4 KiB × 4 consumers, transport | GB/s (`unique`) | vs `ring3` |
|---|---|---|
| `ring3-batch`, thread / task consumers | 154.44 / 158.99 | +115.8% / +122.1% |
| crossbeam channel per consumer | 13.52 | −81.1% |
| tokio mpsc, task consumers | 5.19 | 13.8× slower |

- **Tokio consumers** reached 93.0–100.8% of thread consumers on reads at every block size. A pre-poll spin of 1–5 µs added nothing.
- **Idle cost:** a parked `ring3` thread consumer with no park timeout costs 0.0002 cores, against 0.0253 for v0.2's 1 ms timed park (0.0256 for ring3 with the same timeout).
- **Producer waits:** consumer-side producer wakes cut waits per second 7.9–8.5× at 64 KiB and 2.1–2.3× at 16 KiB, at equal throughput, against a pre-registered target of ≥ 10× (refuted as stated; the mechanism works). Producer CPU fell 3.5×, and no blind sleeps remain.

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1 Waker support ≤ 3% transport / ≤ 1% reads | Supported within resolution (4–14%) |
| H2 batched publish ≥ +15% | Partially supported (+79%; loses 6.4% at 64 KiB with a writing producer) |
| H3 producer wake ≥ 10× fewer waits | Refuted as stated (8.5× best) |
| H4 channels lose on fan-out | Supported |
| H5 tokio consumers ≥ 80–90% of threads | Supported |
| H6 idle cost | Supported |

**Decided.**
- One queue type: D3 kept, no two-flavour fallback.
- Batched publish is the default, with a **byte cap**, because 16 × 64 KiB = 1 MiB between publishes makes consumers park.
- Park with no timeout.
- `Backoff` spin before `poll_run`, and no spin inside it.
- The tokio yield budget should not be counted purely in blocks.

### 6.2 E2: Execution models ([write-up](experiments/e2.md))

**Question.** How much does a fused segment save over v0.2's lock per stage? How does fusion compare with one thread or task per stage? Does a single subscriber's owned delivery remove v0.2's copy before a mutating stage? (D1, D2, and the fused-stage and mutating-stage budget rows.)

**Built.**
- v0.2 fused chains (`v02-fused`).
- A `segment` (a `Box<dyn Downstream>` tree under one `parking_lot` lock per batch of 64).
- `segment-static` (monomorphized).
- Stage-per-thread over the v0.2 ring and over a ring with `take()`.
- Task-per-stage on tokio.
- A whole segment as one tokio task.
- Workloads: no-op u64 stages, real 4–64 KiB reads, a mutating `xor` stage, and a writing source.

**Key results.**

| Per-stage cost (marginal, S = 8 → 32) | ns/stage |
|---|---|
| v0.2 fused chain | 12.440 |
| `segment` (dyn, batch 64) | **4.564** |
| `segment-static` | 0.646 |
| One lock per block (`segment --batch 1`, S = 1) | 20.12 ns/block, the same as v0.2's 20.05 |

| S = 4 reads | `segment` (1 core) | v0.2 stage-per-thread | Per core |
|---|---|---|---|
| 4 KiB | 15.15 GB/s, 1.00 core | 14.58 GB/s, 4.99 cores | **5.19×** |
| 64 KiB | 16.97 GB/s, 1.00 core | 25.30 GB/s, 4.16 cores | 2.79× |

| Mutating stage after a queue | copies/block | 4 KiB | 16 KiB | 64 KiB (depth 64) |
|---|---|---|---|---|
| v0.2 stage-per-thread (borrow) | 4.00 | 6.58 GB/s | 8.86 | 9.35 |
| Ring, same threads, borrowing (`borrow`) | 4.00 | 6.42 | 9.11 | 10.06 |
| Ring with owned delivery (`take`), Δ vs ring `borrow` | 0.00 | 11.73 (+82.7%, real) | 15.11 (+65.9%, real) | 16.86 (+67.6%, real) |

- **Task per stage on tokio** was slower than one fused core at 4–16 KiB while using 2.7–2.8 cores.
- **One fused segment as a single tokio task** ran at 98.1–100.2% of the same segment on a thread.
- **A queue between a writing source and its first segment** cost 28.7% at 4 KiB and 48.3% at 64 KiB. The buffer no longer comes back hot.

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1 segment ≤ 5 ns/stage | Supported |
| H2 fused ≥ 2× per core | Supported |
| H3 task-per-stage ≤ 50% at 4 KiB | Partially supported |
| H4 segment as a tokio task within 10–20% | Supported |
| H5 owned delivery removes the copy, ≥ 30% faster at 64 KiB | Partially supported (copy removed, +66–83% on the same ring; the plan's literal comparison missed) |

**Decided.**
- D1 and D2 kept.
- `take()` (owned delivery) is a v1 must-have, and sources must not keep handles to emitted blocks.
- A single `Inlet::push` pays one lock (about 8.5 ns); `push_batch` is the throughput path.
- Task per stage is rejected.
- Threads stays the default executor; tokio may host a segment explicitly.
- The inlet's segment runs on the caller's thread with no hop.
- A static `seal()` is a low-priority phase-2 opt-in.

### 6.3 E3: Sync vs async processor calls ([write-up](experiments/e3.md))

**Question.** What does an RPITIT `async fn process` cost at the head of a pipe, compared with a sync dyn call? Is FutureSDR-style async-everywhere (B's domains) competitive? (D6 and the async-head budget row, ≤ +3 ns/block.)

**Built.**
- A sync dyn call (`sync-dyn`).
- RPITIT async heads driven by an `async fn` loop (`driver future`).
- The same future polled from a plain function (`driver poll`, a control).
- A boxed future per call.
- B's breadth-first async domain.
- All-async chains (`async-static`).
- Workloads: u64 forward and 4/64 KiB reads.

**Key results.**

| S = 1, u64 forward | ns/block | Δ vs sync dyn |
|---|---|---|
| sync dyn call (reference) | 12.89 (3.0%) | — |
| **async head, `async fn` driver loop** (the gated design) | 21.31 (1.5%) | **+8.42, real** |
| async head, future polled directly (control) | 14.03 (2.8%) | +1.14 |
| boxed future per call, per stage | — | +18.47 ns/stage, 1 alloc per block |

| S = 4 | 4 KiB read, ns/block | 64 KiB read, GB/s |
|---|---|---|
| sync dyn, depth-first | 269.23 (3.8%) | 17.37 |
| async head + 3 sync tail stages | 279.58 (+10.35, noise) | 17.08 |
| B's async domain, breadth-first | 300.41 (+31.18, real) | **12.14 (−30.1%)** |

- An async processor chained *inside* a segment costs 11.9–13.2 ns/stage, against 2.1–2.4 for a fused sync stage.
- A cooperative yield every 64 blocks costs no detectable amount (+0.20 ns/block, within noise).
- RPITIT with a `Send` bound compiles on stable under a generic `spawn` bound, with no return-type notation.

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1 async head ≤ 2–3 ns/block, compiles on stable | Partially supported: compiles; cost refuted for the `async fn` driver |
| H2 boxed futures 20–40 ns/stage | Partially supported (18 ns) |
| H3 async head + sync tail ≤ 3 ns/block | Partially supported |
| H4 domain cost between a fused stage and a queue hop | Supported |
| Async-domain gate | Refuted (on wall time) |
| H5 async pipe vs sync pipe | Inconclusive |

**Decided.**
- An async processor heads a pipe with a fused sync tail.
- No boxing.
- No async domain.
- Consecutive async processors get their own pipes.

The pre-registered rule said: if the gated driver exceeds 5 ns/block, fall back to a poll-style processor trait. The measurements located the cost in *how the driver polls*, not in the trait: the same RPITIT future polled from a hand-written function costs +1.1 ns. The design therefore **keeps `async fn` authoring and polls the processor's future directly from the pipe's hand-written `poll`**, storing it in the pinned pipe. This deviates from the pre-registered fallback, for three reasons:
- the measured cost is at most 3.2% of a 4 KiB read block, and within noise at real block sizes;
- the poll-style trait would cost ergonomics on every async processor;
- the real driver is measured against the same target in §9 (`flow_chain --head async`).

### 6.4 E4: Runtime edits ([write-up](experiments/e4.md))

**Question.** Can processors be inserted, removed and tapped while the graph runs: exactly (no loss, duplication or reordering), at zero per-block cost when no edit is pending, and with bounded latency? (D8; D1 as the edit point; guarantees G1–G7.)

**Built.**
- Graph: an editable producer → fused stages → ring → subscribers.
- Four mechanisms:
  - **fused splice** under the segment lock;
  - **head splice** on a subscriber pipe;
  - **tap**: claim a spare cursor slot at the producer's next sequence number;
  - **handoff**: a subscriber releases its cursor to a new pipe, with `End::Handoff` sealing the reverse.
- Checkers for exactly-once, order, clean cut (`switch_seq`) and no spurious end. Five injected bugs validated the checkers.

**Key results.**

| Hot-path cost with no edit pending | Result |
|---|---|
| Per-batch "editor waiting" flag (u64, batch 16 / 64 / 256) | −0.65% / +0.34% / −0.21%, all within noise |
| Spare cursor slots (8 / 16 / 64), 1–8 consumers | worst median −0.64%, never resolvable |

| Edit kind | p99 latency | Target |
|---|---|---|
| Fused splice | 4.39 µs | < 50 µs |
| Tap | 4.42 µs | < 20 µs |
| Handoff (spawns a pipe) | 98.89 µs | < 1000 µs |
| Head splice | **63.03 µs** (every round ≥ 53.26) | < 50 µs, **missed** |
| Head splice without `unlock_fair` | 969.08 µs | — |

- **Correctness:** 0 violations over 1,900,000 edits in six stress configurations and 416 runs. Every injected bug was caught.
- **Editor lock hold:** at most 1.69 µs at p99, but up to 34.32 µs maximum under back-to-back stress.
- **Throughput during an edit storm:** 92.7–94.9% of steady state, against a ≥ 95% target. Not resolved either way.

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1a flag cost | Supported |
| H1b spare slots | Supported |
| Live bitmask | Not supported (no gain) |
| H1c `unlock_fair` | Supported |
| H2 correctness | Supported |
| H3a latency | Partially supported (head splice misses) |
| H3b ≤ 5 µs worst-case hold | Not supported (met at p99) |
| H3c storm ≥ 95% | Not supported (unresolved) |

**Decided.**
- D8 kept, with all four mechanisms.
- The flag check per batch, plus `unlock_fair`, is mandatory.
- No `defer` refinement.
- Spare slots: default 8, linear scan, no bitmask.
- Each cursor's waker must be re-registerable (`AtomicWaker`, not v0.2's `OnceLock<Thread>`), because a handoff moves a cursor to another thread.
- Editor critical sections must not allocate or drop.
- The head splice ships only with an early batch end or posted edits, plus a batch byte cap of min(64 blocks, 256 KiB).
- Document the p99 hold, not a worst case.

### 6.5 E5: Backpressure ([write-up](experiments/e5.md))

**Question.** Does "stash at a full queue, the driver waits" bound memory for thread and task producers? Should the high-water mark be in bytes or blocks? What hysteresis keeps producer wakeups low? Do lossy taps protect the main path? How must pools be sized? (D4, D7, D11, research/04 §2.4.)

**Built.**
- An instrumented local edge with byte or block limits.
- Stash depth k.
- Fused amplifiers.
- Lossy and lockstep taps.
- Pools with a starvation watchdog.
- Uniform and mixed block sizes.
- Thread and tokio-task producers.

**Key results.**

| Limit | Block | Peak in flight | p99 latency (64 KiB: bursty reader; mixed: 5 µs/block reader, single-run) |
|---|---|---|---|
| `blocks(1024)` (v0.2-style) | 64 KiB | 64.06 MiB | 7582 µs |
| `bytes(4 MiB)` | 64 KiB | **4.06 MiB** | **37.0 µs** (205× lower) |
| `blocks(1024)` | mixed sizes (mean 34 KiB) | 34.00 MiB | 6854 µs |
| `bytes(4 MiB)` | mixed sizes | **4.05 MiB** (8.40× lower) | 654.7 µs |

- **Memory bound:** held in 415/415 runs, for thread and task producers. A greedy control without the stash rule violated it.
- **Low water 0.5:** cut producer wakeups 40.6× at 4 KiB, with throughput changes within noise.
- **Lossy tap:** conservation exact. Lockstep taps pace the producer (1.00–1.03) and lossy taps do not. Throughput cost −2.5% to −6.8%, all within noise.
- **Pool liveness** depends on the effective subscriber wake batch, not on the queue floor. With "publish before waiting on an empty pool", any pool of at least Σ held + k makes progress.

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1 bound | Supported |
| H2 bytes vs blocks | Partially supported (memory and p99 yes; the ±3% throughput equivalence unresolved) |
| H3 mixed sizes ≥ 8× | Supported |
| H4 hysteresis ≥ 10× | Partially supported (fails at 64 KiB, where the 16-block release already provides most of it) |
| H5 taps | Partially supported |
| H6 pools | Supported (with a corrected sizing rule) |

**Decided.**
- D4 kept: the driver gates the next input on "stash empty and `desired_size` > 0".
- D7 kept: `bytes(4 MiB)`, floor 64, cap 1024, runtime byte accounting.
- Ring v3 must wake subscribers at **half the byte HWM** as well as at `wake_batch` blocks. Otherwise a 4 MiB queue of 64 KiB blocks wakes them only when full.
- Low water default 0.5 (0.25 is poor).
- Lossy capacity should be in bytes: `Lossy { capacity: 64 }` doubles a 4 MiB queue's peak at 64 KiB.
- Pool sizing becomes Σ held + effective wake batch + k, with publish-before-wait.
- Ship the starvation watchdog.

### 6.6 E6: Simulated FPGA backend and block pools ([write-up](experiments/e6.md))

**Question.**
- Can a generic, framework-owned `DeviceStage` drive an accelerator at its modelled bandwidth?
- Is buffer ownership exact even when aborting with jobs on the card?
- Do BYOB pools beat bounce copies?
- Are CPU buffer pools faster than v0.2's recycling?

(D9, D10, and the pooled-source and device-job budget rows.)

**Built.**
- A simulated card:
  - an engine thread with bandwidth G and latency L;
  - a window of W jobs, each up to J blocks;
  - host-to-device and device-to-host DMA pools;
  - an IRQ-style completion path.
- A `Device` trait, a generic `DeviceStage` driver (thread and tokio), BYOB on/off, owner tags and poison under `debug_assertions`, abort with jobs in flight, and CPU pool variants.

**Key results.**

| Row | Result |
|---|---|
| 64 KiB, W = 8, L = 5 µs, G = 10 GB/s | **9.97 GB/s** (thread and tokio), 0.997 of Little's-law prediction |
| 4 KiB, J = 1 / 4 / 8 blocks per job | 47.1% / 91.5% / 99.7% of G |
| Host cost per job (BYOB, J = 1) | 0.458–0.703 µs (target ≤ 1 µs) |
| BYOB vs bounce copy, 4 KiB J = 16 / 64 KiB G = 20 | +115.1% / +9.1% |
| Abort with 7–8 jobs on the card | 25/25 runs: 0 violations, 0 leaks; 5/5 injected bugs caught |
| Device glue | 267 lines, only the sketched traits (5 gaps, each worked around) |
| CPU pool vs v0.2 recycle, 4 KiB × 4 | **16.25 vs 20.25 GB/s, −19.8%, real** |
| FIFO vs LIFO free list, 64 KiB | FIFO 42.2% slower (cycles 68 MiB of buffers through a 16 MiB L3) |

**Verdicts.**

| Hypothesis | Verdict |
|---|---|
| H1 Little's law | Partially supported (4 KiB needs J ≥ 4) |
| H2 ownership | Supported |
| H3 BYOB ≥ +20% | Partially supported |
| H4 host cost | Supported at J = 1 |
| H5 trait sufficiency | Supported, narrowly |
| H6 CPU pools | **Refuted** |
| Pooled-source budget | Refuted |

**Decided.**
- D9 kept, with five trait amendments:
  1. a non-arming probe for `try_run`;
  2. flush when a job closes;
  3. per-input resources;
  4. a non-blocking `poll_quiesce`;
  5. debug owner-tag hooks on `Buf`.
- The device packs blocks into jobs (aim for at least 32 KiB per job).
- Window from Little's law including the host round trip.
- The driver spins before parking.
- BYOB `alloc()` from the device's pool is the fast path.
- **D10 changed:** `Buf` pools only for device/DMA memory; CPU sources keep v0.2's in-order recycling.
- LIFO free lists.
- A pool that feeds an in-place ring must exceed the ring's capacity.

---

## 7. What the measurements changed

These are the places where the design going into implementation differs from the plan written before the experiments, each with its evidence. Decisions the data simply confirmed are in §5.3.

**Changed mechanisms**

1. **The async head's driver.** The plan said "RPITIT; monomorphized driver boxed once". An `async fn` loop that `.await`s `process` per block measured +8.42 ns/block (E3 H1). The pipe instead stores the processor's future in its pinned state and polls it from its hand-written `poll` (+1.1–1.5 ns in the control). `async fn` authoring is kept. The real driver misses the gate: +22.4 ns per block at S=8 (§9.4; causes in §11).
2. **CPU buffer pools (D10).** Measured 19.8% slower than v0.2's recycling at 4 KiB × 4 (E6 H6).
   - `BlockPool`/`Buf` serve device and DMA memory, where E6 H2's ownership guarantee depends on them.
   - CPU sources keep in-order reclaim.
   - E6 recommends that the research/04 §2.7 "pooled source" row name recycle as its mechanism.
   - The `BlockPool` that was built confirmed this: 28% slower than recycling at 4 KiB × 1, and within noise at × 4 (§9.4).
3. **The consumer-side splice's liveness.** The plan's "fused edits wait at most one batch" became measured bounds. The head splice missed 50 µs (63 µs at p99, E4 H3a), so it ships only with an early batch end (a check of the editor flag inside the batch) or posted edits. Batches are capped at the executor's budget (64 blocks by default); the planned 256 KiB byte cap was not built. As built, with the early batch end, the head splice's p99 is 6.7 µs (§9.4).

**Changed defaults and rules**

4. **Batched publish, with a byte cap.** Publishing every 16 blocks takes a 1-subscriber hop from 44.7 to 24.9 ns. With 64 KiB blocks and a writing producer it costs 6.4%, because consumers park while 1 MiB waits unpublished (E1 H2). Batches publish at 16 blocks or a byte limit, whichever comes first. *As implemented (§9.2):* the cheap publish (a Release store, fenced only for eager subscribers) made per-block publish affordable. Inlets publish every block; pipes publish at every batch end and every 16 blocks.
5. **Subscriber wakes at half the byte HWM** as well as at `wake_batch` blocks. Without this cap, a 4 MiB queue of 64 KiB blocks (64 blocks) wakes a parked subscriber only when full (E5). *As implemented:* not built. A subscriber wakes at `wake_batch` blocks (capped at `min_slots`, 64 by default) or when the producer flushes before it waits, so a parked thread pipe on a 4 MiB queue of 64 KiB blocks is still woken only when the queue fills (or at its 1 ms park timeout).
6. **Low water 0.5, not 0.25.** 0.25 gave no reduction at 64 KiB / 64 slots, and 0.5 cut wakeups 40.6× at 4 KiB (E5 H4). E1's ring used 0.25.
7. **Pool sizing rule.**
   - The plan said "pool ≥ Σ queue floors + stash + held". The measured liveness boundary is Σ held + effective wake batch + (k − 1) for a silent waiter (E5 H6).
   - With publish-before-wait (now required) any pool of at least Σ held + k is live.
   - A pool feeding an in-place ring must also exceed the ring's capacity (E6).
   - `PoolTooSmall` uses the corrected rule.
8. **Lossy tee capacity is an `Hwm`, so it can be given in bytes,** consistent with D7. A 64-block lossy tap doubled a 4 MiB queue's peak at 64 KiB (E5 H5).
9. **Park with no timeout, and no spin inside `poll_run`.**
   - Idle cost fell from 0.0256 to 0.0002 cores (E1 H6).
   - Pre-poll spins of 1–5 µs bought nothing at any block size (E1 H5).
   - The threads driver spins with `Backoff` before registering a waker.
   - *As implemented (§9.2):* only eager subscribers park with no timeout (tokio tasks, async heads, outlets). Thread pipes keep v0.2's 1 ms timed park as the bound for a wake batch whose filling publish was missed. Their backoff restarts on progress.
10. **Editor protocol.** `unlock_fair` is mandatory: 969 µs at p99 without it, 64 µs with it (E4 H1c). The flag is checked every batch, because it is free. `defer` is dropped. Spare-slot scans are linear, because the bitmask gained nothing.
11. **Re-registerable per-cursor wakers.** A handoff moves a cursor to another thread, so v0.2's set-once `OnceLock<Thread>` cannot carry over (E4).
12. **Device trait amendments** (E6 H5): a non-arming probe, flush on job close, per-input resources and non-blocking quiesce. The fifth, debug owner-tag hooks on `Buf`, was not built; the simulated card keeps its own owner tags. Job packing and the driver's spin budget became knobs (E6 H1, H4).

**Placement rules that the data settled**

13. **Threads is the default executor; tokio is opt-in per pipe.** Tokio subscribers reach 93–101% of threads on reads (E1 H5), and one segment as a tokio task is within noise of a thread (E2 H4). Multi-segment tokio chains reached only 51–69% of stage-per-thread at 4–16 KiB (E2 H3), and every `wake_by_ref` yield can wake an idle worker (E1).
14. **The inlet's segment runs on the caller's thread.** A queue between a writing source and its first segment cost 28.7% / 48.3% (E2).
15. **No task per element and no async domain.** Task-per-stage is dominated by one fused core at 4–16 KiB (E2 H3). Breadth-first domains lose 30.1% at 64 KiB and fail the wall-time gate (E3).

**What was confirmed but not resolved.** Some budget rows remain unresolved under the significance rule, and are listed in §11:
- the cost of runtime byte accounting;
- the lossy tap's per-block cost;
- the edit-storm throughput;
- a worst-case editor hold.

---

## 8. Final architecture and API

This section describes the module as built. The snippets come from [`examples/flow_demo/`](../examples/flow_demo/), the combined example (§10), and the trait listings of §8.6 and §8.9 from `src/flow/exec.rs` and `src/flow/device.rs`, all lightly trimmed. The rustdoc of `src/flow/mod.rs` and `src/flow/edit.rs` is the full reference.

### 8.1 Layout and features

| Feature | Adds |
|---|---|
| `flow` | `datastream_rs::flow`: graphs, queues, segments, pipes, the `Threads` executor, runtime edits, pools, devices |
| `tokio` | the `Tokio` executor (implies `flow`) |
| `futures` | `futures::Sink` for inlets and `futures::Stream` for outlets (implies `flow`) |

The only new dependency of `flow` is `atomic-waker`. The heavy barrier for runtime edits calls `membarrier(2)` through libc's `syscall`, which `std` already links.

| File | What it holds |
|---|---|
| `queue.rs` | Ring v3: the broadcast ring with wakers, byte and block high-water marks, spare cursor slots, owned delivery, handoff slot; loom models |
| `segment.rs` | Fused segments (the processor tree, its stash, control ops), the inlet's revocable bias, lossy tees, `AsyncProcessor`/`AsyncEmitter` |
| `pipe.rs` | `Pipe` and its heads: subscription, async, merge; idle backoff; completion |
| `exec.rs` | `Executor`, `Caps`, `Threads`, `Tokio`, `Runtime` |
| `graph.rs` | `Graph`, typed handles, validation, `start()` |
| `io.rs` | `Inlet`, `Outlet`, `RunningGraph`, `Report` |
| `edit.rs` | `GraphHandle`, `Edit`, the topology registry, `Topology` views |
| `pool.rs` | `BlockPool`, `Buf`, `BlockAlloc` |
| `device.rs` | `Device` and the framework's `DeviceStage` |

The v0.2 API is unchanged and its tests pass with and without the new features. `flow` reuses v0.2's `Processor`, `Input`, `Emitter`, `SharedBlock` and `WritableBlock`. `src/datastream.rs` only gained `pub(crate)` visibility on three items (`Input::owned`, `Input::borrowed`, the sealed `Downstream` trait), a `pub(crate)` `Emitter::new`, and a defaulted method on the sealed trait.

### 8.2 Processors

A synchronous processor is a v0.2 `Processor`, unchanged. Its input is either **owned** (the stage is the block's only reader, so `into_writable` costs nothing) or **borrowed** (read in place from a queue slot that other subscribers share). From `procs.rs`:

```rust
impl Processor for Crc32 {
    type In = Buf;
    type Out = Buf;
    fn process(&mut self, input: Input<'_, Buf>, out: &mut Emitter<'_, Buf>) {
        let mut b = input.into_writable();          // no copy when the block is owned
        b.as_words_mut()[W_CRC] = u64::from(block_crc(&b));
        out.emit_writable(b);
    }
}
```

An `AsyncProcessor` is written with `async fn` (RPITIT). The pipe polls the returned future in place from its own `poll`, with no per-block allocation and no `async` driver loop (§7 item 1). `REACTOR` names the runtime its futures need, and `Graph::start` refuses to place it on an executor that does not provide it:

```rust
impl AsyncProcessor for SlowNet {
    type In = Buf;
    type Out = ();
    const REACTOR: Option<&'static str> = Some("tokio");
    async fn process(&mut self, input: Input<'_, Buf>, _out: &mut AsyncEmitter<()>) -> Result<(), Reason> {
        let now = tokio::time::Instant::now();
        let start = self.link_free.map_or(now, |t| t.max(now));     // (catch-up floor trimmed)
        let free = start + Duration::from_secs_f64(input.len() as f64 / self.bytes_per_sec);
        self.link_free = Some(free);
        if free > now + Self::SLACK {
            tokio::time::sleep_until(free).await;   // the input stays borrowed across the await
        }
        Ok(())
    }
}
```

`AsyncEmitter` has `emit`, `forward`, `ready().await` and `desired_size()`, and `interrupted()`, a future that resolves when a removal is waiting, so a long `process` can give way. Async processors always head a pipe: a fused edge into one does not compile.

### 8.3 Building a graph

Handles are `Copy` and carry their block types, so a wrong connection does not compile. From `main.rs`:

```rust
let mut g = Graph::new();
let sync_in  = g.inlet_with_pool(fpga.h2d_pool());     // fed by a std::thread
let async_in = g.inlet_with_pool(fpga.h2d_pool());     // fed by a tokio task
let qa = g.queue(sync_in, Queue::bytes(1 << 20));
let qb = g.queue(async_in, Queue::bytes(1 << 20));
let merged = g.merge(&[qa, qb]);
let stamp = g.add(Stamp::default());
let crc = g.add(Crc32::default());
g.connect(merged, stamp);
g.connect(stamp, crc);                                 // fused: same thread, no queue
let q = g.queue(crc, Queue::bytes(4 << 20));           // a 4 MiB byte high-water mark
let check = g.add(SeqCheck::default());
let e_check = g.subscribe(q, check);                   // an EdgeRef, used later for edits
let net = g.add_async(SlowNet::new(4.0));
g.subscribe(q, net);
g.place(net, "io");                                    // the Tokio executor registered as "io"
let xor = g.add_device(fpga.xor_stage(KEY));
g.subscribe(q, xor);
let back = g.queue(xor, Queue::blocks(64));
let out = g.outlet(back);
let mut running = g.start(&rt)?;
```

`start()` validates the whole graph before anything runs and returns a `BuildError` for a cycle, an unconnected node, a fan-in that crosses pipes (with a hint to use `Graph::merge`), a placement whose executor lacks a required reactor, or a pool too small to stay live (`PoolTooSmall`, §7 item 7). It then cuts the graph at its queues into segments. A segment after an inlet runs inline on the pushing thread. Every other segment becomes a `Pipe` headed by a subscription, an async processor, a merge or a device stage.

### 8.4 Queues, backpressure and ends

- **One queue type.** `Queue::bytes(n)` (the default, 4 MiB) or `Queue::blocks(n)`. A queue always admits `min_slots` blocks (64 by default), so with large blocks a byte mark bounds memory to the larger of the mark plus one block and 64 blocks. `Queue::slots(1, max)` makes it strict.
- **No blocking inside a processor.** A stage writing a full queue keeps the block in a small stash and its segment stops taking input. Memory beyond a mark is bounded by what one input block produces.
- **WHATWG vocabulary.** Producers see `desired_size()` and wait with `push` (blocking), `send().await`, `poll_ready` or `ready().await`. A waiting producer is woken once the slowest subscriber has freed half the mark (low water 0.5, §7 item 6).
- **Tee policies.** Every lockstep subscriber sees every block, and the slowest sets the pace. `TeePolicy::Lossy { capacity: Hwm }` gives a subscriber a byte-bounded side queue of its own that drops, and counts in `EdgeStats`, what does not fit. It never slows the producer.
- **Ends.** Close travels behind the data, and `finish` runs downstream in topological order. Abort travels at once and drops what is queued. Cancel travels upstream once every subscriber of a queue has left; the producer's pushes then fail with `FlowError::Cancelled`. Panics are caught once per batch and attributed to their processor. A graph never hangs on a dead pipe.

### 8.5 Inlets, outlets and reports

An inlet is driven from any thread or task, blocking or async. From the demo's two producers:

```rust
// std::thread
let mut b = tx.alloc_blocking()?;            // waits for a DMA credit from the card's pool
fill(b.as_words_mut(), 0, i);
tx.push_shared(b.freeze())?;                 // waits while downstream is full

// tokio task
let mut b = tx.alloc_async().await?;
fill(b.as_words_mut(), 1, i);
tx.send_shared(b.freeze()).await?;
```

Inlets also have `push(value)`, `try_push`, `flush`, `close`/`close_async` and `abort`. With feature `futures`, `Inlet<T>` implements `Sink<T>`. An outlet is drained with `recv()`, `try_recv()` or, as a `Stream`, `next().await`. `RunningGraph::wait()` (or `.await`) returns a `Report`: the processors back by handle (`report.take(sink)`), and queue, edge (tap) and device statistics.

### 8.6 Executors and placement

```rust
pub trait Executor: Send + Sync + 'static {
    fn caps(&self) -> Caps;                               // { reactor: Option<&str>, may_block: bool }
    fn spawn(&self, pipe: Pipe) -> Result<(), SpawnError>;
}
```

A `Pipe` is a plain value with three drivers. `try_run(budget)` never registers a waker (for spinning). `poll_run(cx, budget)` is for executors with wakers. It returns `Step::Yield`, `Step::Wait` (a waker is registered) or `Step::Done`. `run_blocking(wait, budget)` is for a dedicated thread. `Threads` (a thread per pipe) is the default. `Tokio` runs each pipe as a task. A `Runtime` maps names to executors (`rt.register("io", Tokio::new(handle))`), `Graph::place` picks one per node, and a device may name its own with `Device::executor`.

The eager/lazy rule of §9.2 is part of the contract. An executor that parks a pipe with no timeout must make it eager in `spawn`, before the pipe can receive data: `Pipe::set_wake_batch(1)` (as `OneThread` does), or `Pipe::set_no_timeout()` to keep a larger batch. Otherwise a wake-batch boundary missed during a publish could leave the pipe asleep. `Threads` keeps a 1 ms timed park and lazy subscribers. `tests/flow_requirements.rs` contains a complete out-of-crate executor (`OneThread`, about 80 lines) that runs every pipe on one thread with `poll_run`.

### 8.7 Runtime edits

`running.handle()` gives a `GraphHandle` (`Clone + Send + Sync`). Every edit except `with_processor`, which runs synchronously and returns its closure's result, returns an `Edit<R>` that can be waited on with `wait()`, `wait_timeout()` or `.await`, and resolves to `Applied { value, switch_seq, latency }`. `switch_seq` is the sequence number of the first block that takes the new path, in the edited position's numbering: a subscription's queue position, a queue's write position, or an inlet's push count. The demo's edit script, blocking form:

```rust
let mark = h.insert(&e_check, Mark::default()).wait()?;                   // head of SeqCheck's pipe
let tap  = h.attach(&q, meter_fragment, TeePolicy::Lossy { capacity: Hwm::Bytes(1 << 20) }).wait()?;
let zip  = h.insert_async(&e_check, Compress::default(), Queue::bytes(1 << 20), &io).wait()?;
let _    = h.remove(&mark.value, Removal::Drain).wait()?;
let done = h.remove_async(&zip.value, Removal::Drain).wait()?;            // resolves at the handback
```

| Edit | Where | Mechanism |
|---|---|---|
| `insert` / `insert_dyn` | a fused edge, a subscription, a queue input | spliced into the segment tree between two input blocks; `insert_dyn` checks `TypeId`s first |
| `insert_async` | a subscription | the subscriber's cursor moves to the async processor's new pipe, which feeds the subscriber through a new queue |
| `attach` | a queue | a `Fragment` joins as a new subscriber (lockstep, on a spare cursor slot, producer-mediated) or behind a lossy tee |
| `remove` / `remove_async` | a node | outputs spliced into the parent / the cursor handed back behind the async node's last block |
| `detach` | a subscription | the subscriber leaves and finishes as if its input had closed |
| `with_processor` | a node | a closure on the processor, under its segment's lock |
| `stop` | the graph | drain or abort everything |

The guarantees, each tested under load, while stalled and while idle (`tests/flow_edits.rs`) and at scale (`flow_edit_stress`):
- **G1** exactly once and **G2** in order on every path.
- **G3** a clean cut at `switch_seq`.
- **G4** no spurious end.
- **G5** no queue over its mark because of an edit.
- **G6** wrong types do not compile; `insert_dyn` checks at runtime and leaves the graph untouched.
- **G7** an edit completes whether its segment runs, waits or sits idle, including an inline segment edited by its own pushing thread.

Edits cost nothing per block while none is pending:
- **A pipe's segment** checks one flag per block and hands its lock to a waiting editor at the next block (`unlock_fair`, §7 item 10).
- **An inline segment** is held by its inlet between pushes as a revocable bias. The inlet marks each push with a Relaxed store, a compiler fence and a Release store. An editor raises a request flag, issues `membarrier(PRIVATE_EXPEDITED)` and takes the segment once no push is in progress. Where `membarrier` is unavailable, both sides fall back to a SeqCst fence. Loom models cover the handshake.

Unsupported positions return `EditError::Unsupported`. Examples are inserting before an async node or a device, and changing a merge's inputs; the rustdoc lists them all. While a `remove_async` hands an input back, structural edits of that subscriber's pipe report `EditError::Busy`.

### 8.8 Pools and payloads

`BlockPool` is a finite set of equal blocks from a `BlockAlloc`. The default is the 4 KiB-aligned heap; a device driver supplies DMA memory with bus addresses (`Buf::dma_addr()`). A `Buf` is a `[u8]` block that returns to its pool when its last holder drops it, and a pool credit is the backpressure signal. An inlet built with `Graph::inlet_with_pool` lends blocks for the producer to fill ("bring your own buffer"). Before it waits for a credit it publishes its pending blocks, which E5 showed is required for liveness. Following E6 (§7 item 2), pools are for device and DMA memory. CPU-only sources keep v0.2-style in-order recycling.

### 8.9 Devices

```rust
pub trait Device: Send + 'static {
    type In: Item;
    type Out: Item;
    fn window(&self) -> usize;                          // most jobs in flight
    fn blocks_per_job(&self) -> usize { 1 }             // pack small blocks into one job
    fn poll_ready(&mut self, cx: &mut Context<'_>, next: &SharedBlock<Self::In>) -> Poll<Result<(), Reason>>;
    fn submit(&mut self, input: &SharedBlock<Self::In>) -> Result<(), Reason>;
    fn flush(&mut self) {}                              // launch a partial job
    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<Self::Out>, Reason>>;
    fn quiesce(&mut self);
    fn poll_quiesce(&mut self, cx: &mut Context<'_>) -> Poll<()> { self.quiesce(); Poll::Ready(()) }
    fn executor(&self) -> Option<ExecRef> { None }
}
```

The framework's `DeviceStage` heads the device's pipe and does the rest. It handles completions first and in order, then submits while `poll_ready` allows. It keeps at most `window` jobs in flight, packs `blocks_per_job` blocks per job, and calls `flush` once per step that submitted anything. Each input block is held until its own completion. On abort, stop or drop the stage quiesces the device before releasing any block. On an abort or a stop it uses `poll_quiesce`, so a device that implements it does not block a Tokio worker (the default calls `quiesce`); after a panic, or when an unfinished pipe is dropped, the stage calls the blocking `quiesce` on the current thread. If quiesce fails it leaks the blocks rather than hand back memory the card might still write. Probe contexts (`is_probe`) let the stage spin briefly without arming the device's interrupt. `examples/flow_demo/sim_fpga.rs` implements a simulated card outside the crate, against the public API only. It has a descriptor window, a latency and bandwidth model, a DMA `BlockAlloc` with an IOMMU and owner tags, and fault injection for its ownership checker.

### 8.10 Adding a backend

- **A CPU runtime** (a thread pool, another async runtime, the caller's thread) implements `Executor`: `caps` and `spawn(Pipe)`. It drives pipes with `poll_run` or `run_blocking`, and follows the eager/lazy rule of §8.6.
- **An accelerator** implements `Device`. It may add a `BlockAlloc` for its DMA memory and an `Executor` for its completion thread, which it returns from `Device::executor`.
- Both extension points are exercised from outside the crate: `OneThread` in `tests/flow_requirements.rs` and `SimFpga` in the demo. `r4_device_on_three_executors` in `tests/flow_requirements.rs` runs the demo's simulated device on `Threads`, on `Tokio` and on `OneThread`; the demo itself runs it on `Threads`.

---

## 9. Performance against v0.2

The gate in research/04 §6 is that flow stays within 3% of v0.2 on every row of `bench/v3-baseline.txt`, and that a port of `chain_overhead` matches E2's `segment` number. This study applies the 3% gate to the read rows only. Transport, writing-source and fused-chain rows are tracked alongside, against the targets in research/04 §2.7. [`experiments/run_parity.sh`](../experiments/run_parity.sh) measures all of them.
- **How the runs work.** There are 28 interleaved groups of 5 rounds each. v0.2 is re-measured inside every group, so each Δ below is against the v0.2 run interleaved with it.
- **Reading the tables.** "±n" is that comparison's significance threshold, max(3%, 2 × the larger spread). ✔ and ✘ mark differences that pass it, for better and for worse. Rows with 8 consumers run 9 busy threads on 8 cores (oversub).

### 9.1 First implementation (phase B1)

Raw results: [`bench/exp/parity-2026-12-03.txt`](../bench/exp/parity-2026-12-03.txt).

- **Reads with 1, 2 and 4 consumers** were within ±3.1% of v0.2 at every block size, all within noise. The gate, as applied to read rows, was met.
- **Producer-bound rows lagged:**
  - transport (4 KiB, no reads): −48% / −21% / −45% at 1 / 4 / 8 consumers;
  - writing source at 4 KiB × 4: −20% alloc and −24% recycle (within noise, but large);
  - the single-stage chain: 26.1 ns against 15.8 at batch 1 (+65%, real).
- **Multi-stage chains already beat v0.2:** 5.3–6.7 ns per stage against 12.1–12.2.
- **8-consumer reads** were −8% to −16% (oversub, within noise).

Every lagging row was bound by the producer's path, not by the consumer's read.

### 9.2 The performance pass

One engineer bisected the gaps with interleaved A/B runs, saving a binary snapshot after each step. The effects in this table and the figures under "Tried and rejected" come from those A/Bs (3 to 15 rounds each). Their logs are not in the repo; of this pass, only the parity runs in §9.3 are recorded. The full parity in §9.3 was then re-run independently.

| Step | Why | Effect (A/B) |
|---|---|---|
| 1. `Writer` and `Reader` (and later also `Node` and `Segment`) aligned to 128 bytes | Each side writes its own struct on every block. Unaligned, the two shared cache lines or adjacent-line prefetch pairs. | Transport 4 KiB × 1: 9.42 → 14.34 Mblk/s (v0.2 17.74) |
| 2. Idle backoff that restarts on progress: 7 exponential spin steps, 4 yields, then park | B1 spun 64 single pauses and reset only after a full budget. A consumer that kept pace still parked, and cost the producer a wake per block. | Transport ×4: 9.39 → 12.95 Mblk/s; ×8: 11.24 (wakes per run: 11 at ×4, 539 at ×8); ×1: 14.34 → 13.25 (noise) |
| 3. Cheap publish | Every publish ran `fence(SeqCst)` and a sleeper check. A publish is now a Release store. The fenced check runs only while an eager subscriber is live or a sleeper was seen. | Transport ×1 / ×4 / ×8: 14.61 / 21.25 / 18.16 Mblk/s |
| 4. Owned-run reclaim | Under owned delivery, the producer still read and dropped each slot the consumer had emptied, pulling in the line the consumer last wrote. It now writes over taken slots without reading them. | Transport ×1, owned: 15.04 → 20.09 Mblk/s (v0.2 16.79) |
| 5. The inlet keeps its segment lock between pushes | A lock per push costs two locked instructions (~9 ns), and the first waits for every earlier store: for a writing source, the whole block. | Chain S=1, batch 1: 25.4 → 13.8 ns (v0.2 15.9). Writing source 4 KiB × 4 alloc: 17.37 → 18.40 GB/s (within noise) |
| 6. Lighter panic attribution on the stage call, cold drop path | Fewer loads and register spills per stage | Chain S=8, batch 64: 5.1 → 4.9 ns; S=1, batch 1: 13.8 → 13.3 ns |
| 7. Inlet waits use the same backoff | Replaced 64 back-to-back cursor polls | Reads 4 KiB × 1: 24.83 → 25.12 GB/s (15 rounds; within noise; kept) |

**Tried and rejected:**
- **Prefetching the next block's header.** It gained 1.5–2% on reads at 4 KiB × 1 but cost transport ×1 16% when always on, and 32% when on for owned delivery only.
- **Other idle policies.** No yields, no progress reset, a shorter spin and more yields scored 17.20–18.33 GB/s, against 18.75 for the kept policy on reads at 4 KiB × 8.
- **Publishing inlet blocks every 16 pushes.** That gave transport ×1 12.79 Mblk/s. With the cheap publish, publishing every push is faster and makes each block visible at once.
- **`#[inline(never)]` on the stage call.** It did not get v0.2's `Emitter::forward` inlined.

**What the pass changed in semantics.** These are documented in `src/flow/queue.rs`, `io.rs` and `exec.rs`.
- **Eager and lazy subscribers.**
  - A subscriber that parks without a timeout is *eager*: every publish runs the fenced check, and wakes it once its batch, counted from where it parked, is waiting. Tokio tasks, async heads and outlets are eager.
  - A thread pipe is *lazy*. It keeps a wake batch of 64 and v0.2's 1 ms park timeout. If it is parking at the moment of the publish that fills its batch, it may miss that publish. It is then woken by the next publish, a flush or seal, or the timeout.
  - Measured in tests (values not recorded; the tests assert only upper bounds), an isolated push reached a parked lazy consumer in 0.58–0.76 ms (with a 2 ms timeout). It reached an eager thread consumer in 38–44 µs and a Tokio consumer in 55–76 µs; both figures include the test's 100 µs poll interval.
  - So E1's "park with no timeout" (§7, item 9) holds only for eager subscribers. An idle thread pipe costs what an idle v0.2 stage does (E1 H6: 0.0256 cores, against 0.0002).
- **The inlet keeps its segment lock between pushes.**
  - It lets go at flush, before waiting, at close or abort, and after a push when an editor is waiting.
  - As built, an editor facing an idle inlet would wait for its next push. Phase B2 therefore makes the hold revocable (§9.4).
- **Publishing.** Inlets publish each block as it is written, a Release store, instead of every 16 pushes. Pipes publish at the end of every batch and every 16 blocks.

**Review of the pass.**
- **One real regression.** With `Tokio::wake_batch(n > 1)`, a Tokio task counted as lazy and could miss the push that filled its batch, with no park timeout to rescue it. The fix makes every subscriber without a timeout eager. A loom model deadlocks without the fix.
- **Smaller fixes:**
  - stale docs;
  - a `try_push` path that kept the lock without checking for a waiting editor;
  - an `Arc` clone per `push_shared_batch`.
- **Final state:**
  - 16 loom models pass (149 s);
  - `flow_core` 27, `flow_review` 15, 22 lib tests, 3 doctests and v0.2's `pipeline` 11 all pass;
  - 15 repeated release runs of the flow suites had 0 failures.

### 9.3 Parity after the pass

There are two full runs:
- **Run A** was made by the tuning engineer before the review's fixes: [`parity-after-fix-2026-12-03.txt`](../bench/exp/parity-after-fix-2026-12-03.txt).
- **Run B** was rebuilt after the review's fixes and run independently: [`parity-verify-2026-12-03.txt`](../bench/exp/parity-verify-2026-12-03.txt).

Absolute values are from run B. The Δ columns show both runs, and B1 for comparison.

**Reads, threads executor** (GB/s; spread in parentheses)

| Row | v0.2, GB/s | flow threads, GB/s | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|---|---|
| 4 KiB × 1 | 26.28 (3.7%) | 25.47 (10.1%) | -3.1% (±20) | -2.0% (±14) | -2.0% (±12) |
| 4 KiB × 2 | 23.60 (4.4%) | 24.18 (3.0%) | +2.5% (±9) | -0.7% (±10) | -1.0% (±10) |
| 4 KiB × 4 | 22.68 (4.8%) | 22.63 (9.0%) | -0.2% (±18) | +0.2% (±25) | +0.2% (±33) |
| 4 KiB × 8 (oversub) | 19.53 (17.2%) | 18.47 (30.9%) | -5.4% (±62) | -10.7% (±39) | -8.4% (±27) |
| 8 KiB × 1 | 25.53 (4.0%) | 25.59 (4.4%) | +0.2% (±9) | -2.6% (±6) | +0.3% (±10) |
| 8 KiB × 2 | 24.04 (1.2%) | 24.20 (2.3%) | +0.7% (±5) | -0.9% (±5) | -0.0% (±5) |
| 8 KiB × 4 | 23.36 (2.7%) | 23.10 (2.0%) | -1.1% (±5) | +0.7% (±6) | +1.5% (±9) |
| 8 KiB × 8 (oversub) | 20.25 (6.7%) | 19.22 (11.1%) | -5.1% (±22) | -4.5% (±27) | -9.8% (±18) |
| 16 KiB × 1 | 27.76 (6.2%) | 27.47 (2.5%) | -1.0% (±12) | -2.4% (±10) | +0.8% (±9) |
| 16 KiB × 2 | 26.31 (7.7%) | 26.35 (2.5%) | +0.2% (±15) | +0.5% (±27) | -0.0% (±5) |
| 16 KiB × 4 | 24.32 (6.0%) | 24.37 (3.0%) | +0.2% (±12) | +2.7% (±13) | +3.1% (±9) |
| 16 KiB × 8 (oversub) | 20.26 (20.3%) | 21.01 (4.6%) | +3.7% (±41) | -0.9% (±29) | -16.1% (±39) |
| 64 KiB × 1 | 28.59 (3.4%) | 28.91 (6.1%) | +1.1% (±12) | -0.1% (±15) | -0.9% (±12) |
| 64 KiB × 2 | 26.84 (2.2%) | 26.78 (4.8%) | -0.2% (±10) | -1.3% (±12) | +0.8% (±16) |
| 64 KiB × 4 | 26.21 (4.4%) | 25.70 (1.8%) | -1.9% (±9) | +1.3% (±23) | -1.6% (±56) |
| 64 KiB × 8 (oversub) | 19.97 (35.6%) | 18.92 (30.0%) | -5.3% (±71) | +9.3% (±66) | -10.4% (±75) |

- **1, 2 and 4 consumers.**
  - Every row is within noise in both runs, with point estimates from −3.1% to +2.7%.
  - Only 4 KiB × 1 is more than 2% below v0.2 in both runs (−3.1% and −2.0%). Owned delivery moves the block's reference-count decrement onto the consumer. That decrement is a locked instruction on a line the producer just wrote, and at 4 KiB the consumer is the bottleneck. With `--no-owned` the same row is −1.4% / +0.5% (below).
  - Read strictly, run B's −3.1% is 0.1 points outside the gate's 3%, while well inside its noise band (±20).
- **8 consumers (oversub).**
  - Run B ranges from −5.4% to +3.7%, all within noise.
  - 4 KiB and 8 KiB are below v0.2 in all three runs.
  - The tuning engineer ruled out wakeups (in runs A and B the median 4 KiB and 8 KiB × 8 thread runs show 17–220 producer waits and 0–17 subscriber wakes) and the alternative idle policies above. The likely cause is waiting consumers competing with their hyper-thread siblings at block boundaries.
  - Not closed.

<details><summary>Reads, Tokio executor (one task per subscriber pipe; informational)</summary>

| Row | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|
| 4 KiB × 1 | -7.1% (±9) | -2.3% (±9) | -3.7% (±9) |
| 4 KiB × 2 | +0.4% (±9) | -2.3% (±12) | -1.1% (±10) |
| 4 KiB × 4 | +1.4% (±10) | -4.4% (±25) | +3.9% (±15) |
| 4 KiB × 8 (oversub) | -12.6% (±58) | -12.6% (±25) | -4.6% (±27) |
| 8 KiB × 1 | +1.4% (±11) | -1.9% (±6) | -2.4% (±10) |
| 8 KiB × 2 | +0.8% (±6) | -2.3% (±11) | -0.9% (±14) |
| 8 KiB × 4 | -1.9% (±10) | +0.9% (±8) | +1.8% (±9) |
| 8 KiB × 8 (oversub) | -12.9% (±34) | -4.7% (±26) | -17.5% (±24) |
| 16 KiB × 1 | +0.4% (±15) | -2.2% (±7) | +1.2% (±9) |
| 16 KiB × 2 | +0.7% (±15) | -1.8% (±27) | -1.1% (±4) |
| 16 KiB × 4 | +0.0% (±19) | +2.2% (±13) | +0.4% (±6) |
| 16 KiB × 8 (oversub) | +2.2% (±45) | +1.2% (±29) | -8.0% (±34) |
| 64 KiB × 1 | -1.9% (±11) | +0.1% (±15) | -0.7% (±11) |
| 64 KiB × 2 | -0.4% (±9) | -1.0% (±12) | +0.6% (±35) |
| 64 KiB × 4 | -2.4% (±9) | +1.5% (±23) | -0.8% (±6) |
| 64 KiB × 8 (oversub) | +6.1% (±71) | +5.8% (±53) | -9.9% (±43) |

</details>

- **1, 2 and 4 consumers:** every row is within noise. 4 KiB × 1 is −7.1% in run B (±9) and −2.3% in run A.
- **8 consumers:** 4 KiB × 8 is −12.6% in both runs, also within noise.

**Transport** (4 KiB, no reads; source rate)

| Row | v0.2, Mblk/s | flow, Mblk/s | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|---|---|
| 4 KiB × 1, threads | 17.83 (10.8%) | 37.66 (13.5%) | +111.2% (±27) ✔ | +105.0% (±64) ✔ | -47.9% (±17) ✘ |
| 4 KiB × 1, tokio | 17.83 (10.8%) | 24.68 (16.5%) | +38.4% (±33) ✔ | +12.6% (±16) | -25.6% (±17) ✘ |
| 4 KiB × 4, threads | 11.00 (10.2%) | 22.52 (10.4%) | +104.7% (±21) ✔ | +99.1% (±42) ✔ | -21.1% (±39) |
| 4 KiB × 4, tokio | 11.00 (10.2%) | 14.12 (9.5%) | +28.4% (±20) ✔ | +23.3% (±42) | -36.6% (±39) |
| 4 KiB × 8, threads | 10.41 (6.1%) | 20.16 (14.2%) | +93.7% (±28) ✔ | +89.9% (±59) ✔ | -45.2% (±20) ✘ |
| 4 KiB × 8, tokio | 10.41 (6.1%) | 10.78 (17.9%) | +3.6% (±36) | +7.0% (±59) | -44.2% (±28) ✘ |

- **Thread pipes** now move about 2× v0.2's blocks (+90% to +111% across runs A and B, real in both). In B1 they moved about half at 1 and 8 consumers (−48%, −45%) and 79% at 4 (−21%, noise).
- **Tokio subscribers** gain 28–38% at 1 and 4 consumers in run B (real) and 4% at 8 consumers (noise).
- **Against E1's batched ring.** That ring reached 37.7 Mblk/s at ×4; the module reaches 22.5 (25.3 in the final run). The gap was not isolated: §9.2 found publishing every push faster than publishing every 16 pushes at ×1.

**Writing sources** (the producer writes every block)

| Row | v0.2, GB/s | flow, GB/s | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|---|---|
| 4 KiB × 4 alloc | 17.52 (11.2%) | 21.16 (10.4%) | +20.8% (±22) | +19.9% (±65) | -19.8% (±22) |
| 4 KiB × 4 recycle | 20.86 (8.5%) | 20.54 (5.7%) | -1.5% (±17) | -6.4% (±22) | -23.5% (±51) |
| 8 KiB × 4 alloc | 18.83 (5.7%) | 19.95 (15.8%) | +5.9% (±32) | +1.7% (±15) | -8.0% (±41) |
| 8 KiB × 4 recycle | 21.82 (21.8%) | 23.69 (7.6%) | +8.6% (±44) | +3.8% (±40) | -10.8% (±77) |
| 64 KiB × 4 alloc | 28.33 (7.1%) | 29.04 (8.9%) | +2.5% (±18) | +1.0% (±17) | +0.9% (±4) |
| 64 KiB × 4 recycle | 29.63 (2.8%) | 30.18 (4.2%) | +1.9% (±8) | +0.9% (±8) | -1.6% (±8) |
| 4 KiB × 8 alloc | 12.76 (8.0%) | 12.89 (28.6%) | +1.0% (±57) | -3.4% (±33) | -19.9% (±56) |
| 4 KiB × 8 recycle | 14.21 (30.8%) | 16.52 (24.0%) | +16.3% (±62) | -4.7% (±64) | -35.8% (±55) |

- **Every row in run B is within noise of v0.2**, from −1.5% to +20.8% (only 4 KiB × 4 recycle is below).
- **4 KiB × 4 alloc** is +20.8% and +19.9% in the two runs. That is consistent, but under the threshold.
- **4 KiB × 4 recycle** is −1.5% and −6.4%: at the noise level, so "at least v0.2" is not clearly shown.

**Fused chain** (inlet → S sync stages; ns per block per stage; lower is better)

| Row | v0.2, ns/stage | flow, ns/stage | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|---|---|
| S=1, batch 1 | 15.8 (1.9%) | 13.3 (6.0%) | -15.8% (±12) ✔ | -14.6% (±33) | +65.2% (±5) ✘ |
| S=1, batch 64 | 15.8 (1.9%) | 12.8 (2.3%) | -19.0% (±5) ✔ | -19.0% (±33) | -15.8% (±3) ✔ |
| S=8, batch 1 | 12.1 (1.7%) | 5.1 (9.8%) | -57.9% (±20) ✔ | -57.0% (±85) | -45.1% (±3) ✔ |
| S=8, batch 64 | 12.1 (1.7%) | 4.8 (35.4%) | -60.3% (±71) | -54.5% (±55) | -56.6% (±11) ✔ |
| S=32, batch 1 | 12.0 (1.7%) | 5.5 (3.6%) | -54.2% (±7) ✔ | -53.3% (±29) ✔ | -46.3% (±3) ✔ |
| S=32, batch 64 | 12.0 (1.7%) | 5.4 (7.4%) | -55.0% (±15) ✔ | -52.5% (±11) ✔ | -49.6% (±10) ✔ |

- **Results:**
  - At S=1, batch 1 the chain costs 13.3 ns, against v0.2's 15.8 (real in run B).
  - At S=8 and S=32 a stage costs 4.8–5.5 ns, against 12.0–12.1.
- **Against the targets:**
  - research/04 §2.7 targeted ≤ 5 ns per fused stage. The module sits at about 5; E2's prototype measured 3.9–4.6 ns with an inlined emitter.
  - The rest is v0.2's `Emitter::forward`. It stays out of line, costing an extra call and five push/pop pairs per stage (checked in the disassembly). It is v0.2 API, which this study did not change.

**Owned delivery and the byte high-water mark**

| Variant, 4 KiB × 1 | GB/s run B | Δ run B | Δ run A | Δ B1 |
|---|---|---|---|---|
| v0.2 | 26.09 (5.7%) | | | |
| flow (owned) | 25.29 (4.5%) | -3.1% (±11) | -3.3% (±10) | -0.7% (±10) |
| flow --no-owned | 25.73 (1.6%) | -1.4% (±11) | +0.5% (±9) | -0.4% (±4) |
| flow --hwm 4 MiB | 25.01 (4.4%) | -4.1% (±11) | -1.1% (±9) | -2.6% (±13) |
| **64 KiB × 4:** v0.2 | 25.75 (5.6%) | | | |
| flow --depth 1024 | 25.63 (2.5%) | -0.5% (±11) | -2.2% (±5) | +0.8% (±13) |
| flow --hwm 4 MiB | 25.43 (6.7%) | -1.2% (±13) | -1.4% (±9) | -1.1% (±13) |

- **Owned delivery and a 4 MiB byte mark** each cost 1–4% at 4 KiB × 1, within noise in every run.
- **At 64 KiB × 4** the byte mark is within 1.4%.

### 9.4 After phases B2/B3 (final)

Raw results: [`final-2026-12-03.txt`](../bench/exp/final-2026-12-03.txt), made by [`experiments/run_final.sh`](../experiments/run_final.sh) on fc7eea1 plus the working tree, after the fixes of review rounds 1 and 2 (2026-12-04 00:09 UTC). Round 3 changed no per-block code (end of this section).
- **Guard.** The quiet guard included the foreign-CPU sampler (§3.2). It reran three groups in which other programs (the desktop apps) used 1.7–2.1 cores.
- **Re-runs.** The lossy-tap group failed on the first pass because the script could not find the test binary (Cargo 1.100 moved it). It was re-run at 00:17 and appended. The storm at E4's edit rates (00:18) was added afterwards and appended too.
- **Columns.** "Δ final" is this run. "Δ run B" repeats §9.3's run B, before phases B2/B3, for comparison.

**What B2/B3 put on the per-block path.**
- The inlet's segment hold became revocable (§9.2). Each push now does a Relaxed store, a compiler fence and a Release store. An editor raises a request flag and runs `membarrier`.
- Every other B2/B3 feature costs nothing per block until it is used: edits, pools, devices, merge, lossy taps and pooled inlets.
- The rows below show no regression from this. The chain at S=1, batch 1 is 13.3 ns in both runs. Transport ×1 moved from 37.66 to 40.11 Mblk/s.

**Reads, threads executor** (GB/s; spread in parentheses)

| Row | v0.2 | flow threads | Δ final | Δ run B |
|---|---|---|---|---|
| 4 KiB × 1 | 24.64 (3.8%) | 23.98 (5.2%) | -2.7% (±10) | -3.1% (±20) |
| 4 KiB × 2 | 22.55 (7.8%) | 23.16 (3.2%) | +2.7% (±16) | +2.5% (±9) |
| 4 KiB × 4 | 21.64 (5.7%) | 21.74 (7.2%) | +0.5% (±14) | -0.2% (±18) |
| 4 KiB × 8 (oversub) | 18.25 (15.9%) | 19.26 (4.2%) | +5.5% (±32) | -5.4% (±62) |
| 8 KiB × 1 | 25.08 (5.5%) | 25.31 (7.0%) | +0.9% (±14) | +0.2% (±9) |
| 8 KiB × 2 | 23.77 (2.0%) | 23.73 (1.5%) | -0.2% (±4) | +0.7% (±5) |
| 8 KiB × 4 | 22.88 (2.7%) | 22.51 (4.5%) | -1.6% (±9) | -1.1% (±5) |
| 8 KiB × 8 (oversub) | 18.65 (15.3%) | 19.89 (5.2%) | +6.6% (±31) | -5.1% (±22) |
| 16 KiB × 1 | 26.60 (3.2%) | 25.92 (5.0%) | -2.6% (±10) | -1.0% (±12) |
| 16 KiB × 2 | 26.01 (2.4%) | 26.17 (9.9%) | +0.6% (±20) | +0.2% (±15) |
| 16 KiB × 4 | 24.02 (1.9%) | 24.10 (1.8%) | +0.3% (±4) | +0.2% (±12) |
| 16 KiB × 8 (oversub) | 19.21 (8.4%) | 20.94 (7.0%) | +9.0% (±17) | +3.7% (±41) |
| 64 KiB × 1 | 26.85 (11.6%) | 26.44 (3.4%) | -1.5% (±23) | +1.1% (±12) |
| 64 KiB × 2 | 25.66 (3.1%) | 26.25 (22.4%) | +2.3% (±45) | -0.2% (±10) |
| 64 KiB × 4 | 24.81 (3.3%) | 24.61 (2.2%) | -0.8% (±7) | -1.9% (±9) |
| 64 KiB × 8 (oversub) | 17.34 (18.3%) | 20.86 (18.8%) | +20.3% (±38) | -5.3% (±71) |

- **1, 2 and 4 consumers.**
  - Every row is within noise.
  - The point estimates run from −2.7% to +2.7%, so every row is inside the 3% gate.
  - Two rows are more than 2% below v0.2: 4 KiB × 1 at −2.7% and 16 KiB × 1 at −2.6%. Both were also negative in run B.
- **8 consumers (oversub).**
  - All four rows are above v0.2 in this run (+5.5% to +20.3%), within noise.
  - In run B three of the four were below v0.2, and in B1 all four. So the earlier 4–8 KiB deficit did not reproduce. With thresholds of ±17 to ±71%, these rows cannot resolve a difference of that size in either direction.

<details><summary>Reads, Tokio executor (Δ only; informational)</summary>

| Row | Δ final | Δ run B |
|---|---|---|
| 4 KiB × 1 | -5.4% (±19) | -7.1% (±9) |
| 4 KiB × 2 | +2.4% (±16) | +0.4% (±9) |
| 4 KiB × 4 | +2.3% (±17) | +1.4% (±10) |
| 4 KiB × 8 (oversub) | +0.2% (±56) | -12.6% (±58) |
| 8 KiB × 1 | -1.5% (±11) | +1.4% (±11) |
| 8 KiB × 2 | -0.5% (±17) | +0.8% (±6) |
| 8 KiB × 4 | -1.0% (±6) | -1.9% (±10) |
| 8 KiB × 8 (oversub) | +1.7% (±31) | -12.9% (±34) |
| 16 KiB × 1 | -2.7% (±8) | +0.4% (±15) |
| 16 KiB × 2 | -1.5% (±16) | +0.7% (±15) |
| 16 KiB × 4 | -0.2% (±17) | +0.0% (±19) |
| 16 KiB × 8 (oversub) | +5.0% (±35) | +2.2% (±45) |
| 64 KiB × 1 | +2.3% (±23) | -1.9% (±11) |
| 64 KiB × 2 | +1.6% (±24) | -0.4% (±9) |
| 64 KiB × 4 | -1.7% (±8) | -2.4% (±9) |
| 64 KiB × 8 (oversub) | +19.7% (±37) | +6.1% (±71) |

</details>

- **Tokio:** every row is within noise. 4 KiB × 1 is the lowest at 1–4 consumers in both runs (−5.4% and −7.1%).

**Transport** (4 KiB, no reads; source Mblk/s)

| Row | v0.2 | flow | Δ final | Δ run B |
|---|---|---|---|---|
| ×1, threads | 16.80 (16.9%) | 40.11 (14.1%) | +138.7% (±34) ✔ | +111.2% (±27) ✔ |
| ×1, tokio | 16.80 (16.9%) | 25.39 (9.3%) | +51.1% (±34) ✔ | +38.4% (±33) ✔ |
| ×4, threads | 11.03 (13.6%) | 25.31 (7.0%) | +129.6% (±27) ✔ | +104.7% (±21) ✔ |
| ×4, tokio | 11.03 (13.6%) | 17.91 (9.4%) | +62.4% (±27) ✔ | +28.4% (±20) ✔ |
| ×8, threads | 11.03 (38.1%) | 19.89 (8.2%) | +80.2% (±76) ✔ | +93.7% (±28) ✔ |
| ×8, tokio | 11.03 (38.1%) | 12.24 (6.8%) | +10.9% (±76) | +3.6% (±36) |

- **Thread pipes** move 1.8–2.4× v0.2's blocks, a real gain in both runs.
- **Against run B.** At ×1, v0.2 measured 6% lower in this run than in run B, which inflates that ratio. Measured directly, flow's thread pipes moved 40.11 / 25.31 / 19.89 Mblk/s here, against 37.66 / 22.52 / 20.16 in run B.

**Writing sources** (the producer writes every block; GB/s)

| Row | v0.2 | flow | Δ final | Δ run B |
|---|---|---|---|---|
| 4 KiB × 4 alloc | 17.08 (8.4%) | 19.31 (7.6%) | +13.1% (±17) | +20.8% (±22) |
| 4 KiB × 4 recycle | 20.49 (9.2%) | 20.06 (5.0%) | -2.1% (±18) | -1.5% (±17) |
| 8 KiB × 4 alloc | 17.51 (8.6%) | 18.67 (15.4%) | +6.6% (±31) | +5.9% (±32) |
| 8 KiB × 4 recycle | 21.78 (36.5%) | 22.95 (9.2%) | +5.4% (±73) | +8.6% (±44) |
| 64 KiB × 4 alloc | 27.99 (8.2%) | 29.07 (2.6%) | +3.9% (±16) | +2.5% (±18) |
| 64 KiB × 4 recycle | 28.86 (41.4%) | 28.89 (6.6%) | +0.1% (±83) | +1.9% (±8) |
| 4 KiB × 8 alloc | 11.79 (13.4%) | 13.12 (21.7%) | +11.3% (±43) | +1.0% (±57) |
| 4 KiB × 8 recycle | 16.21 (24.2%) | 13.67 (19.0%) | -15.7% (±48) | +16.3% (±62) |

- **Every row is within noise.**
- **Alloc** is above v0.2 in every row of both runs.
- **4 KiB × 4 recycle** is about 2% below v0.2 in both runs.
- **4 KiB × 8 recycle** swings from +16.3% to −15.7% between runs, at the noise level of oversubscription.

**Fused chain** (ns per block per stage; lower is better)

| Row | v0.2 | flow | Δ final | Δ run B |
|---|---|---|---|---|
| S=1, batch 1 | 15.8 (12.0%) | 13.3 (0.8%) | -15.8% (±24) | -15.8% (±12) ✔ |
| S=1, batch 64 | 15.8 (12.0%) | 12.6 (0.8%) | -20.3% (±24) | -19.0% (±5) ✔ |
| S=8, batch 1 | 12.3 (1.6%) | 5.2 (9.6%) | -57.7% (±19) ✔ | -57.9% (±20) ✔ |
| S=8, batch 64 | 12.3 (1.6%) | 5.0 (18.0%) | -59.3% (±36) ✔ | -60.3% (±71) |
| S=32, batch 1 | 12.1 (2.5%) | 5.7 (7.0%) | -52.9% (±14) ✔ | -54.2% (±7) ✔ |
| S=32, batch 64 | 12.1 (2.5%) | 5.7 (1.8%) | -52.9% (±5) ✔ | -55.0% (±15) ✔ |

- **The flow numbers match run B's.**
- **S=1.** Those rows fall back inside the noise band only because v0.2's own spread was 12% in this run.
- **S=8 and S=32.** A fused stage costs 5.0–5.7 ns, against 12.1–12.3 for v0.2.

**Owned delivery and the byte high-water mark** (GB/s)

| Variant | Final | Δ final | Δ run B |
|---|---|---|---|
| 4 KiB × 1: v0.2 | 24.76 (4.6%) | | |
| flow (owned) | 24.84 (2.9%) | +0.3% (±9) | -3.1% (±11) |
| flow --no-owned | 24.68 (4.5%) | -0.3% (±9) | -1.4% (±11) |
| flow --hwm 4 MiB | 24.45 (4.2%) | -1.3% (±9) | -4.1% (±11) |
| 64 KiB × 4: v0.2 | 25.35 (5.5%) | | |
| flow --depth 1024 | 25.08 (3.7%) | -1.1% (±11) | -0.5% (±11) |
| flow --hwm 4 MiB | 24.74 (5.6%) | -2.4% (±11) | -1.2% (±13) |

- **Every row is within 2.4% of v0.2** in this run, all within noise.
- **Owned delivery at 4 KiB × 1** was −3.1% and −3.3% in runs B and A, and is +0.3% here.

**Pipe heads: the E3 gate** (`flow_chain`; ns per block per stage; lower is better)

| Row | inline | `--head sync` | `--head async` | async − sync, per block |
|---|---|---|---|---|
| S=1 | 12.6 (6.3%) | 37.8 (37.3%) | 63.4 (16.9%) | +25.6 ns (+68%, ±75: within noise) |
| S=8 | 5.0 (8.0%) | 6.8 (5.9%) | 9.6 (7.3%) | +22.4 ns (+41%, ±15: real) |

- **What the rows measure.** `--head sync` and `--head async` put the stages behind a queue in a pipe of their own, headed by a sync subscription or by an async processor whose `process` completes at once. Time is end to end.
- **The queue hop.** The sync head's extra cost over inline (+25 ns per block at S=1, +14 at S=8) is mostly the queue hop. E1 measured a hop at 24.9 ns.
- **The gate.** An async head costs +22.4 ns per block more than a sync one at S=8 (real), and +25.6 ns at S=1 (within noise, because the sync head's spread is 37%). E3's gate was ≤ +3 ns, so **it is missed**.
  - E3's +1.1 ns control forwarded each block through its emitter, but took no locks (E3 deviation 4) and polled a fresh stack-pinned future per block.
  - The real head polls the processor's stored future and takes the fused tail's lock for each call that emits.
- **Why the design is kept.** Async processors are meant for work that awaits (I/O, timers, services), where 22–26 ns is small next to the await. Hot per-block transforms belong in sync processors (§11).

**Runtime edits under load** ([`flow_edit_stress`](../examples/flow_edit_stress.rs): 4 KiB blocks, 4 consumers, E4's topology on the real API; every kind is an edit and its inverse)

*Throughput during an edit storm* (producer Mblk/s, 5 s per run, 5 interleaved rounds):

| Variant | Mblk/s | Storm / steady | Δ |
|---|---|---|---|
| steady (one fused edit and its inverse in 5 s) | 4.02 (3.0%) | | |
| storm at 100 edits/s (all kinds) | 4.02 (4.0%) | 100.0% | +0.0% (±8) |
| storm at 1000 edits/s (all kinds) | 3.88 (3.4%) | 96.5% | -3.5% (±7) |
| storm back to back (about 17,300 edits/s, each with its inverse) | 3.27 (5.5%) | 81.3% | -18.7% (±11) ✘ |

- **At E4's nominal rates the ≥ 95% target is met** by the ratio of medians: 100.0% and 96.5%, against E4's 94.9% and 92.7%. This is not like for like: each paced edit here comes with its inverse (twice E4's operations), but each edited topology lasts at most 256 blocks, against about half of E4's run. The thresholds are now ±7–8% instead of ±26–54%. Even so, a cost of a few percent at 1000 edits/s cannot be ruled out.
- **Back to back** the producer loses 18.7% (real).
  - Between each edit and its inverse the stream runs through the edited topology for up to 256 blocks: an extra stage, a fifth reader, or an extra pipe.
  - Every tap attach and every `insert_async` starts a pipe, which is an OS thread under `Threads`. That is about 8,600 threads started and stopped each second.
  - The producer's own path was not profiled.

*Correctness at E4's scale.*
- 100,000 edits of each kind plus 100,000 inverses: 800,000 edits in 22.5 s.
- **0 violations** of exactly-once, order and switch point.
- The producer kept 3.39 Mblk/s.
- E4 ran its edits on prototypes; this run uses the shipped API.

*Latency per kind* (p99 in µs over 1000 edits at 2000 edits/s, 5 interleaved rounds; inverse and back-to-back p99 from single runs):

| Kind | p99 (spread) | E4 p99 | Target | Inverse p99 | p99 back to back (E4-scale run) |
|---|---|---|---|---|---|
| Fused splice (`insert` / `remove`) | 7.69 (194%) | 4.39 | < 50 | 6.19 | 11.63 / 9.23 |
| Head splice | 6.68 (47%) | **63.03** | < 50 | 6.42 | 4.70 / 5.90 |
| Tap (`attach` / `detach`, lockstep fragment) | 36.47 (39%) | 4.42 | < 20 | 5.91 | 30.55 / 4.03 |
| Handoff (`insert_async` / `remove_async`) | 29.78 (16%) | 98.89 | < 1000 | 104.08 | 23.28 / 78.73 |

- **The head splice now meets its target.** E4 missed it (63 µs). The pipe now ends its batch early, after the block that set an editor's interrupt flag.
- **Fused splice.** Its spread is wide, but by the protocol's bound every round was under 23 µs, against a target of 50.
- **The tap row is not like for like.**
  - E4 timed only the join, on a pre-spawned tap thread.
  - `attach` here also builds and starts the fragment's pipe (a new thread under `Threads`).
  - Its 36.5 µs is above E4's 20 µs target, but the target was set for the join alone. `detach` takes 5.9 µs.
- **Handoff.** `insert_async` is 3.3× faster than E4's prototype. Its inverse, `remove_async` until the handback completes, takes 104 µs at p99.
- **Maxima.** Under back-to-back stress the maxima reach 0.2–2.9 ms. The worst is the `remove_async` inverse at 2.88 ms; the maxima are listed in §11. As E4 decided, the documented bound is the p99.

**Lossy tap cost** (`flow_features::lossy_tap_cost`, 4 KiB, ns per push)
- **The test.** It interleaves its three variants over 7 rounds and prints medians with [min–max]. `interleave.sh` ran it 5 times; the delivering median's spread was 3.9%.
- **The variants.** Each pushes 4 M shared blocks into a queue with one subscriber.

| Variant | ns per push | Δ |
|---|---|---|
| no tap | 27.7 [26.5–31.7] | |
| + a lossy subscriber pipe (delivering) | 56.2 [54.3–75.1] | +28.5 |
| + a lossy outlet that nobody reads (dropping) | 37.6 [36.0–40.1] | +9.9 |

- **Delivering** adds 28.5 ns per push. That covers the tee's push into the side queue and a second consumer thread taking and dropping the blocks that fit.
- **Dropping** adds 9.9 ns: the tee's push attempt and its drop count.
- **Against a real stream.** A 4 KiB block read at 25 GB/s takes about 160 ns of consumer time, and the producer is not the bottleneck there. That fits E5's finding that a lossy tap's throughput cost is within noise.

**BlockPool-fed writing source against recycling (D10)** (GB/s; Δ against `--source recycle`)

| Row | flow alloc | flow recycle | `flow_pool_source` (BlockPool) | Pool Δ vs recycle |
|---|---|---|---|---|
| 4 KiB × 4 | 20.13 (9.1%) | 19.60 (6.9%) | 17.65 (8.6%) | -9.9% (±17) |
| 64 KiB × 4 | 28.75 (7.6%) | 29.04 (4.3%) | 27.87 (8.3%) | -4.0% (±17) |
| 4 KiB × 1 | 17.93 (10.0%) | 25.42 (6.4%) | 18.29 (5.1%) | **-28.0% (±13) ✘** |

- **D10 holds on the real pool.**
  - At 4 KiB × 1 the BlockPool source is 28% slower than recycling (real), and no faster than allocating each block.
  - At ×4 and at 64 KiB the gap is within noise.
  - E6's prototype pool was 19.8% slower at 4 KiB × 4.
- **The cost is the free list, not capacity.** The pool never ran dry in the printed runs: `pool_waits` was 0 in the median run of each group, and at least 816 of its 1,280 blocks were always free in those runs. Every block goes back through a shared free list that consumer and producer cores both write.
- **Where pools fit.** They remain the right tool for device and DMA memory, where capacity is the point (§8.8). CPU sources should keep recycling.

**The combined example** (`flow_demo` at its default size: 2 producers × 200,000 × 16 KiB)

| Drive mode | Exit | Wall time | Producers | Order / CRC violations | Edit latencies (insert, attach lossy, insert_async, remove, remove_async) |
|---|---|---|---|---|---|
| blocking (`recv()`, `wait()`) | 0, all checks passed | 1.65 s | 2.00 + 2.00 GB/s | 0 / 0 | 5.5, 109.5, 78.4, 5.7, 82.5 µs |
| async (`next().await`, `.await`) | 0, all checks passed | 1.65 s | 2.02 + 2.00 GB/s | 0 / 0 | 13.1, 109.8, 87.2, 6.5, 83.2 µs |

- **Pace.** `SlowNet`'s virtual 4 GB/s link sets the demo's pace, so the two producers share 4 GB/s. The other numbers are counts, not speeds.
- **Byte mark.** The 4 MiB byte mark held `q` at a peak of 4.00 MiB, under its 4.02 MiB bound.
- **Device.** `SimFpga` ran about 250,000 jobs of 1.6 blocks each. Its window never went above 8 jobs, it had 0 ownership violations, and no buffer was left on the card.
- **Lossy tap.** Delivered plus dropped equalled every block since its `switch_seq`: 327,838 in the blocking run.
- **Edits.** `Mark` and `Compress` each saw exactly their `[switch_seq, removal)` range.
- **The two slowest edits.** The lossy `attach` (110 µs) and the async edits (78–87 µs) each start a pipe while the graph's other pipes are busy.
- **Coverage.** §10 maps each line of the demo's output to its requirement.

**Codegen caveat.**
- In the binary measured here, `flow_throughput`'s `Reader::process` is called out of line from `Node<Reader>::push`. In the build before the round-2 fixes it was inlined. The library's per-block code is the same instruction stream in both builds apart from field offsets (§3.3).
- Codegen-unit partitioning moved the benchmark's own processor. The read rows are within noise of v0.2 either way.
- Compare variants interleaved and from one build, as §11 advises.

**Review, round 3.** It came after these measurements and reviewed only the round-2 changes (a 2,009-line diff).
- **Process.** Two lenses reviewed the diff: protocols and unsafe code, and liveness and the API contract. Each finding came with a failing repro test and went to a verifier that tried to refute it. One agent fixed what survived, and an independent agent then checked the fixes.
- **Findings.** 5 were reported, which come down to 3 distinct issues:
  - **A drain stop could deadlock (major; both lenses).** Round 2 moved the drop of what a stop discards out of the segment's lock, but a drain stop still dropped it while holding the graph's list of draining segments. So a block's `Drop` that stopped the graph, or dropped a stop's `Edit`, deadlocked its own thread. If that thread was the drain helper, every later stop of the graph hung too. *Fix:* a drain's driver now takes finished segments off the list, and only after releasing it delivers their reports and drops their trees.
  - **An abort could be reported as a success (major; both lenses).** An `Inlet::abort`, or a producer's panic, racing `stop(Drain)` made `RunningGraph::wait` return `Ok` while downstream saw the stream aborted. This was a regression from round 2: the inlet let go of its segment after aborting it, then took it back to report, and the stop slipped in between. *Fix:* the inlet now reports in the same hold of the segment in which it ends the stream. The same change covers `close`, which fixes a pre-existing variant: a `stop(Abort)` just after a clean close no longer turns the result into `Aborted`.
  - **`PoolTooSmall` and shared pools.** Its verifier rated this out of scope, because it predates round 2 and §11 documented it. It was fixed anyway, as planned before the review. The check now sums the needs of every inlet lent the same `BlockPool`.
- **Tests.** There are 11 new tests in `tests/flow_edits.rs` and 2 in `tests/flow_pool.rs`, under `review_fixes::round3`. All but the two controls fail or hang on the tree before the fixes. A hookless stress test among them fails there only most of the time; the deterministic tests are the real guard.
- **Suites after the fixes.** All pass in debug and release builds. Loom passes 31 models. ASan reports nothing. Clippy, rustdoc and rustfmt are clean. `flow_demo` passes every check in both drive modes. The fixer ran all of these. The checker reran the tests, loom, rustdoc and the demo, and the lead reran the release tests and the demo.
- **Hot path.** Checked three times, in three separate builds made with the benchmark's exact build command. Every per-block function is the same instruction stream as in the binaries measured above, once addresses are normalized: `QueueTx::push`, `Tee::push`, `Node::push`, the inlet push, the subscription head, and the benchmarks' processors and read kernel. The only change in any measured binary is the stride of a teardown loop over the graph's node specs, which grew by 8 bytes. **The numbers in this section therefore stand for the final tree.** They were not re-timed.
- **Not fixed, documented in §11:** two pre-existing races in which the graph's result and what downstream saw disagree on how the stream ended, and `Drop`s that wait for the graph to end.

### 9.5 What strictly safe Rust costs: measured variants

A review of `src/flow`'s unsafe code (93 production sites, about 1.5% of its lines; the review is not in this repository) priced a `#![forbid(unsafe_code)]` crate mostly from analogues: E1's crossbeam channel per consumer, E1's safe channel hop, and E6's mutex pool. This section replaces three of those estimates with same-harness measurements. Each variant puts safe Rust behind the existing API, passes the full release test suite (9 suites), and is timed interleaved against the commit it patches.

**Measured on** 4ef140d (`flow-experiments`), with the patches in [`experiments/safe_variants/`](../experiments/safe_variants/). [`experiments/run_safe_ab.sh`](../experiments/run_safe_ab.sh) built every binary from `git archive 4ef140d` plus its patch, with one `Cargo.lock` and run_parity.sh's build command, into `target/safe-ab-<name>`. Raw results: [`bench/exp/safe-ab-2026-12-07.txt`](../bench/exp/safe-ab-2026-12-07.txt). The tables come from [`experiments/safe_ab_tables.py`](../experiments/safe_ab_tables.py).

| Variant | What changes | Unsafe sites it removes |
|---|---|---|
| **inlet-lock** | The inlet takes a `parking_lot::MutexGuard` for each push, and one per window for `push_shared_batch`, then checks the flags word under it. No revocable bias, no `in_push` window, no membarrier. Inline editors announce themselves (`LOCKREQ`) and block in the lock, as pipe editors already did. The editor's hold is a guard too (`EditLock`), so `RawLock` goes away. | 27 production sites: all 16 in io.rs, and 11 in segment.rs (the `RawLock` trait and impl, `let_go`, `editor_release`, membarrier's syscall and its `extern` block, `EditLock`'s release and the editor's `data_ptr`). AsyncEmitter's 3 remain. |
| **slots-rwlock** | Every ring slot is a `CachePadded<parking_lot::RwLock<Option<SharedBlock>>>`. The producer writes (and reclaims) under a write lock, an owned take is `write().take()`, and an in-place read holds a read guard while the stage runs. An async head's `item()` gets an `Arc` clone instead of a borrow. | All 12 ring-slot sites: the `SlotCell` accessors and the six blocks in queue.rs, plus the `Send`/`Sync` impls (`Shared` derives them). |
| **slots-hybrid** | As slots-rwlock, but an item that only a single owned-delivery subscriber can read goes into a crossbeam `AtomicCell<Option<SharedBlock>>` beside the lock: one swap to write it, one swap to take it. The producer chooses per push (`owned_delivery && live == 1`, one load of a read-mostly line) and remembers the choice in a private array, so reclaim empties the right cell. A reader tries the likely cell first. The cell is lock-free: `Option<SharedBlock>` is 8 bytes, and the swaps compile to `xchg`. | The same 12. |
| **pool-arc-mutex** | `Buf` holds an `Arc<Shared>` instead of a raw home pointer. The free list is a `parking_lot::Mutex` around a `Vec<u32>` LIFO stack, its statistics, and the waiter list. A free pushes under the lock and drains the waiters it finds. An allocation pops under the lock: 6 locked RMWs per block round trip, against 3. | The 9 home-pointer sites (`release`, `free`, `shared()`, `dma_addr`, the handles' close). The `Send`/`Sync` impls move from `BlockPool` to `Shared`, which still describes the memory with raw pointers. The byte views and the slab stay: the review put them at no per-byte cost, and a strictly safe pool would also need owned memory per block. |
| **all-safe** | inlet-lock + slots-hybrid + pool-arc-mutex together | |

Not built: the AsyncHead self-borrow and AsyncEmitter (async heads only), and the `BlockAlloc` capability question (device memory leaves the crate).

**Estimates against measurements** (Δ against HEAD; several figures where a group was run more than once, including the rerun below)

| Estimate | Measured | Verdict |
|---|---|---|
| inlet lock: transport × 1, −25 to −50% | −39.5% and −43.9%. In 7 plain rounds HEAD ran 34.3–55.3 Mblk/s and inlet-lock 23.5–24.5, so the rounds do not overlap. | **About −40 to −45%: the upper half of the range.** The noise rule cannot call it real, because HEAD's own spread is 44–55%. |
| slots: transport × 1, −40 to −55% | rwlock −21.7% and −43.2%, bimodal (17.9–34.0 per round); hybrid −45.3% and −49.4% | **In range** for the hybrid. The RwLock lands anywhere from −22% to −43%. |
| slots: transport × 4, −30 to −75% | rwlock −27.8% (noise, ±33); hybrid −34.1% (real) | **At the low end**, about −28 to −34%. |
| slots: 4 KiB reads × 1, −3 to −8% | rwlock −4.1%, −6.7% and −8.7% (all noise) | **In range, at its upper end**, never resolved. The hybrid loses 17–20% (real in two of three runs). |
| slots: 4 KiB reads × 4, −5 to −25% | rwlock −6.8%, −11.9% and −9.4% (all noise) | **Low end**, not resolved. |
| pool: about −11% at 4 KiB × 4 | −7.2% and −7.5% (noise, ±92 and ±31) | Slightly smaller, not resolved. Both runs agree. |

**The 3% read gate** (§9). The 4 KiB read rows were run three times: in the first run, and twice in the rerun with branch alignment pinned (below).
- **inlet-lock passes.** Its read rows scatter on both sides of zero, from −3.8% to +3.4% at 4 KiB and +1.3% and −0.0% at 64 KiB, all within noise. The lock is on the producer's side only.
- **slots-rwlock: not met, read strictly.**
  - 64 KiB × 4 passes (+1.3% and +4.1%).
  - At 4 KiB every point estimate is negative and outside 3%: −4.1%, −6.7% and −8.7% at × 1, and −6.8%, −11.9% and −9.4% at × 4.
  - The noise rule resolves none of them (as with §9.3's run B).
- **slots-hybrid fails at 4 KiB × 1.**
  - It measured −19.0%, −16.8% and −19.8%; the first and last are real.
  - At × 4 it measured −13.7%, −11.2% and −10.3%, all noise.
  - all-safe matches it: −19.2%, −17.0% and −20.3% at × 1.
- **The cause is not code placement.** The first run's binaries suggested it might be:
  - Their read kernel (`common::sum`) is the same instruction stream everywhere. In slots-hybrid and all-safe it starts 16 bytes lower against a 32-byte boundary than in the other builds.
  - So the macro-fused `cmp`/`jne` that closes its main loop crosses a boundary (0xa48a0 in slots-hybrid).
  - On this Coffee Lake CPU, the JCC-erratum microcode keeps such a loop out of the decoded-µop cache, and those were the two binaries that lost at 4 KiB.
  - The rerun rules this out. With branch alignment pinned, the kernel is byte-identical and 32-byte aligned in all six builds, no jump in it crosses or ends on a boundary, and the hybrid still loses 17–20%.

Every table below lists the median (min–max spread) of 5 interleaved rounds, or 11 where marked. The threshold is max(3%, 2 × the larger spread). Transport is source Mblk/s and the chain ns per block per stage (lower is better); the other rows are unique GB/s. ✘ marks a real loss.

**inlet-lock**

| Row | HEAD | inlet-lock | Δ (±threshold) | |
|---|---|---|---|---|
| transport 4 KiB × 1 | 40.16 (54.6%) | 24.28 (9.9%) | −39.5% (±109) | noise; the rounds do not overlap |
| transport 4 KiB × 1, 11 rounds | 43.25 (43.6%) | 24.26 (16.1%) | −43.9% (±87) | noise; the rounds do not overlap |
| transport 4 KiB × 4 | 24.96 (12.4%) | 21.93 (6.5%) | −12.1% (±25) | noise |
| transport 4 KiB × 8 | 20.61 (16.4%) | 18.84 (6.4%) | −8.6% (±33) | noise |
| chain S=1, batch 1 | 13.3 (2.3%) | 22.9 (3.5%) | +72.2% (±7) | real ✘ |
| chain S=8, batch 1 | 5.1 (2.0%) | 6.4 (4.7%) | +25.5% (±9) | real ✘ |
| chain S=1, batch 64 | 12.5 (1.6%) | 13.2 (2.3%) | +5.6% (±5) | real ✘ |
| writing source 4 KiB × 4, alloc | 20.27 (12.6%) | 17.32 (9.5%) | −14.6% (±25) | noise |
| writing source 4 KiB × 4, recycle | 21.31 (4.1%) | 19.87 (2.7%) | −6.8% (±8) | noise |
| reads 4 KiB × 1 | 25.11 (6.7%) | 25.96 (2.9%) | +3.4% (±13) | noise |
| reads 4 KiB × 4 | 23.16 (9.0%) | 23.41 (10.3%) | +1.1% (±21) | noise |
| reads 64 KiB × 4 | 25.54 (8.7%) | 25.53 (1.3%) | −0.0% (±17) | noise |

- **About 10 ns per push.** The lock adds 9.6 ns per block at S=1 and 10.4 ns per block at S=8 (8 × 1.3). That is the bias's saving measured backwards: keeping the lock between pushes took the same chain from 25.4 to 13.8 ns (§9.2, change 5).
- **Batching hides it.** One guard per 64-block window leaves +0.7 ns per block.
- **Behind a ring the cost shrinks with the consumer count.** It is about 16–18 ns per block at × 1, where the producer sets the pace, and 5 ns at × 4 and × 8, where the producer waits on the consumers anyway.

**slots-rwlock**

| Row | HEAD | slots-rwlock | Δ (±threshold) | |
|---|---|---|---|---|
| transport 4 KiB × 1 | 40.16 (54.6%) | 31.44 (38.5%) | −21.7% (±109) | noise |
| transport 4 KiB × 1, 11 rounds | 43.25 (43.6%) | 24.55 (75.9%) | −43.2% (±152) | noise |
| transport 4 KiB × 4 | 24.96 (12.4%) | 18.02 (16.6%) | −27.8% (±33) | noise |
| transport 4 KiB × 8 | 20.61 (16.4%) | 15.25 (13.8%) | −26.0% (±33) | noise |
| writing source 4 KiB × 4, alloc | 20.27 (12.6%) | 15.16 (11.5%) | −25.2% (±25) | real ✘ |
| writing source 4 KiB × 4, recycle | 21.31 (4.1%) | 16.51 (4.2%) | −22.5% (±8) | real ✘ |
| reads 4 KiB × 1 | 25.11 (6.7%) | 24.07 (1.9%) | −4.1% (±13) | noise |
| reads 4 KiB × 4 | 23.16 (9.0%) | 21.58 (9.0%) | −6.8% (±18) | noise |
| reads 64 KiB × 4 | 25.54 (8.7%) | 25.87 (1.7%) | +1.3% (±17) | noise |

- **About 15–17 ns per item through the ring** at × 4 and × 8 (40.1 → 55.5 and 48.5 → 65.6 ns per block). A writing source loses 22–25% (real).
- **Bimodal at × 1.** Single rounds ran from 17.9 to 34.0 Mblk/s, so the two medians (−22%, −43%) are two modes rather than two estimates.

**slots-hybrid**

| Row | HEAD | slots-hybrid | Δ (±threshold) | |
|---|---|---|---|---|
| transport 4 KiB × 1 | 40.16 (54.6%) | 21.95 (16.1%) | −45.3% (±109) | noise; the rounds do not overlap |
| transport 4 KiB × 1, 11 rounds | 43.25 (43.6%) | 21.88 (26.5%) | −49.4% (±87) | noise; the rounds do not overlap |
| transport 4 KiB × 4 | 24.96 (12.4%) | 16.45 (10.8%) | −34.1% (±25) | real ✘ |
| transport 4 KiB × 8 | 20.61 (16.4%) | 13.51 (11.9%) | −34.4% (±33) | real ✘ |
| writing source 4 KiB × 4, alloc | 20.27 (12.6%) | 14.85 (4.6%) | −26.7% (±25) | real ✘ |
| writing source 4 KiB × 4, recycle | 21.31 (4.1%) | 16.78 (11.1%) | −21.3% (±22) | noise |
| reads 4 KiB × 1 | 25.11 (6.7%) | 20.33 (2.7%) | −19.0% (±13) | real ✘ |
| reads 4 KiB × 4 | 23.16 (9.0%) | 19.99 (10.6%) | −13.7% (±21) | noise |
| reads 64 KiB × 4 | 25.54 (8.7%) | 25.52 (2.2%) | −0.1% (±17) | noise |

- **No better than the RwLock.** On every transport and writing-source row the hybrid is within noise of slots-rwlock, though it takes 2 locked RMWs per item where the RwLock takes 4.
  - In HEAD the producer writes a known-empty slot with a plain store, which retires into the store buffer without waiting for the line that the consumer last wrote (module docs, "Owned runs and reclaim").
  - Both safe variants write it with a locked instruction (the RwLock's `cmpxchg`, the cell's `xchg`), which waits for that line to arrive from the consumer's cache.
  - That wait, paid once per item in both, may matter more than the RMW count. Without counters this was not confirmed.
- **Worse than the RwLock on 4 KiB × 1 reads**, by 11–16% in each of three runs, with the same read kernel. Its take is one `xchg` where the RwLock's takes three operations, so the extra cost is somewhere these measurements do not show.

**pool-arc-mutex**

| Row | HEAD | pool-arc-mutex | Δ (±threshold) | |
|---|---|---|---|---|
| pool source 4 KiB × 1 | 19.10 (8.0%) | 16.54 (4.4%) | −13.4% (±16) | noise |
| pool source 4 KiB × 4 | 18.10 (46.1%) | 16.79 (5.0%) | −7.2% (±92) | noise |
| pool source 4 KiB × 4, 11 rounds | 18.34 (15.5%) | 16.96 (10.7%) | −7.5% (±31) | noise |
| pool source 64 KiB × 4 | 29.16 (4.8%) | 28.88 (1.6%) | −1.0% (±10) | noise |

- **About 18 ns per block at 4 KiB × 4** (226 → 244 and 223 → 242 ns in the two runs), and 33 ns at × 1. The `Arc` count and the mutex are two more lines that the allocating producer and the freeing consumers both write.

**all-safe** (inlet-lock + slots-hybrid + pool-arc-mutex)

| Row | HEAD | all-safe | Δ (±threshold) | |
|---|---|---|---|---|
| transport 4 KiB × 1 | 40.16 (54.6%) | 15.78 (4.5%) | −60.7% (±109) | noise; the rounds do not overlap |
| transport 4 KiB × 1, 11 rounds | 43.25 (43.6%) | 15.75 (14.3%) | −63.6% (±87) | noise; the rounds do not overlap |
| transport 4 KiB × 4 | 24.96 (12.4%) | 11.14 (4.3%) | −55.4% (±25) | real ✘ |
| transport 4 KiB × 8 | 20.61 (16.4%) | 11.63 (5.7%) | −43.6% (±33) | real ✘ |
| chain S=1, batch 1 | 13.3 (2.3%) | 22.8 (13.2%) | +71.4% (±26) | real ✘ |
| chain S=8, batch 1 | 5.1 (2.0%) | 6.5 (4.6%) | +27.5% (±9) | real ✘ |
| chain S=1, batch 64 | 12.5 (1.6%) | 13.3 (2.3%) | +6.4% (±5) | real ✘ |
| writing source 4 KiB × 4, alloc | 20.27 (12.6%) | 14.17 (4.6%) | −30.1% (±25) | real ✘ |
| writing source 4 KiB × 4, recycle | 21.31 (4.1%) | 15.36 (7.2%) | −27.9% (±14) | real ✘ |
| reads 4 KiB × 1 | 25.11 (6.7%) | 20.28 (2.9%) | −19.2% (±13) | real ✘ |
| reads 4 KiB × 4 | 23.16 (9.0%) | 20.78 (19.4%) | −10.3% (±39) | noise |
| reads 64 KiB × 4 | 25.54 (8.7%) | 25.93 (6.0%) | +1.5% (±17) | noise |
| pool source 4 KiB × 1 | 19.10 (8.0%) | 15.23 (8.3%) | −20.3% (±17) | real ✘ |
| pool source 4 KiB × 4 | 18.10 (46.1%) | 13.42 (3.5%) | −25.9% (±92) | noise |
| pool source 4 KiB × 4, 11 rounds | 18.34 (15.5%) | 13.53 (18.5%) | −26.2% (±37) | noise |
| pool source 64 KiB × 4 | 29.16 (4.8%) | 27.95 (10.3%) | −4.1% (±21) | noise |

**Rerun with branch alignment pinned** (2026-12-08). All six variants were rebuilt with `-C llvm-args=-x86-branches-within-32B-boundaries` added to the build flags, and timed with the standard `interleave.sh`. Raw results: [`bench/exp/safe-ab-aligned-2026-12-08.txt`](../bench/exp/safe-ab-aligned-2026-12-08.txt). Each cell is Δ against HEAD, built the same way.

| Row | HEAD | inlet-lock | slots-rwlock | slots-hybrid | all-safe |
|---|---|---|---|---|---|
| transport 4 KiB × 4 | 25.79 (10.7%) | −21.4% (±21) ✘ | −32.5% (±21) ✘ | −32.6% (±32) ✘ | −55.8% (±21) ✘ |
| transport 4 KiB × 8 | 19.65 (3.1%) | −7.8% (±12) | −21.9% (±14) ✘ | −20.7% (±43) | −42.6% (±96) |
| reads 4 KiB × 1 | 24.07 (13.9%) | +3.2% (±28) | −6.7% (±28) | −16.8% (±28) | −17.0% (±28) |
| reads 4 KiB × 1, 11 rounds | 25.06 (5.0%) | −3.8% (±24) | −8.7% (±19) | −19.8% (±17) ✘ | −20.3% (±21) |
| reads 4 KiB × 4 | 22.36 (10.0%) | +3.0% (±20) | −11.9% (±22) | −11.2% (±20) | −8.6% (±20) |
| reads 4 KiB × 4, 11 rounds | 22.37 (6.9%) | +2.9% (±19) | −9.4% (±27) | −10.3% (±28) | −11.0% (±32) |
| reads 64 KiB × 4 | 24.62 (7.6%) | +1.3% (±15) | +4.1% (±15) | +3.0% (±15) | −0.2% (±20) |

✘ marks a real loss; the other cells are noise.
- **The read kernel is identical.** [`experiments/jcc_branches.py`](../experiments/jcc_branches.py) found no jump in it crossing or ending on a 32-byte boundary in any of the six builds. The kernel is byte-identical in all six, padding included, and starts on a 32-byte boundary in each.
- **Transport agrees with the first run.** The RwLock and the hybrid lose 21–33% at × 4 and × 8, and all-safe 43–56%. The inlet lock's × 4 row (−21.4%, just real) is larger than the first run's −12.1% (noise); the two runs bracket its cost there.

**What it adds up to.** At 4 KiB, a strictly safe hot path loses:
- 44–64% of transport;
- 28–30% of a writing source and 20–26% of a BlockPool source;
- 72% of a fused chain at batch 1. At batch 64 it loses 6%.

The 64 KiB rows are within noise everywhere. Of the read rows that the gate covers, only the inlet lock is free. The RwLock slots cost 4–12% at 4 KiB (point estimates over three runs, none resolved), and the hybrid slots 17–20% at 4 KiB × 1.

**How the run was made**
- **Quiet guard.** The run used a scratch copy of `experiments/interleave.sh` whose activity check ignores stopped processes. Just before the run, a Miri campaign was paused with SIGSTOP (64 processes in state T, 0% CPU). It was then killed at 09:07, about when the run started (09:07:30), so a paused process could not have held the guard either way. Otherwise the guard was unchanged:
  - CPU had to be below 10% before each group;
  - the foreign-CPU sampler's limit was 1.5 cores;
  - no group was discarded or rerun.
- **Load.** The 1-minute load average was 4.60 at the start, still falling after the campaign stopped. The CPU was idle.
- **Reruns.** The two groups whose HEAD spread was widest were rerun at 11 rounds (marked). Transport × 1's per-round values come from 7 more plain round-robin rounds without the guard, at a load of 1.6. Both are at the end of the raw file.
- **Codegen.** `vpgather` count in the read kernel is 0 in all six binaries of both runs.
- **The rerun** (2026-12-08) used separate builds (`SUFFIX=-al`) and the standard `interleave.sh`.
  - The 1-minute load average was 8.98 at the start, falling after the build. The CPU was idle.
  - The guard caught foreign load above 1.5 cores twice (another build, then a browser) and reran those groups. The groups kept were clean.
- **Verification.** Each variant passes the release suites (`cargo test --release --features flow,tokio,futures`). Beyond that:
  - The loom models were not adapted. inlet-lock deletes the two bias models, and the slot and pool variants' `cfg(loom)` code was not built.
  - Miri was not run on the variants.
  - The variants are measurement builds, not candidates to merge.

---

## 10. Requirement coverage: `flow_demo`

[`examples/flow_demo/`](../examples/flow_demo/) is one program that uses every part of the module at once, edits itself while data flows, and checks what happened. It exits with status 1 and lists the failed checks if any requirement is not met. [`tests/flow_requirements.rs`](../tests/flow_requirements.rs) runs the same program at test size in both drive modes, plus focused tests for each requirement.

```text
 [std::thread] alloc_blocking + push ─▶ sync_in ─▶ qa (1 MiB) ──┐
                                                                ├─▶ merge ─▶ Stamp ═▶ Crc32 ─▶ q (4 MiB byte mark)
 [tokio task]  alloc_async + send ───▶ async_in ─▶ qb (1 MiB) ──┘                                 │
    both fill blocks lent from the card's H2D DMA pool (BYOB)                                     │
    ┌─────────────────────────────────────────────────────────────────────────────────────────────┤
    ├─▶ SeqCheck                           (thread)   runtime: insert Mark, insert_async Compress, remove Mark, remove_async Compress
    ├─▶ SlowNet (async, tokio timer)       (Tokio "io")
    ├─▶ SimFpga XOR stage (Device)         (thread) ─▶ back (64 blocks) ─▶ outlet: recv() or next().await
    └┄▶ RateMeter                          (lossy tap attached at runtime, thread)
```

(`═▶` is a fused edge.) Each block is 16 KiB by default and carries its source, index, a global sequence number stamped after the merge, and a CRC-32C. The edits fire at fixed points of outlet progress. Each producer holds back its last tenth until the edit script is done, so every edit lands mid-stream without sleeps, even on a loaded machine.

```bash
cargo run --release --features tokio --example flow_demo                  # blocking drive
cargo run --release --features tokio --example flow_demo -- --async-drive # async drive
cargo test --release --features flow,tokio,futures --test flow_requirements
```

| Req. | What the demo does | What it checks (exact counts or hard bounds) | Focused tests |
|---|---|---|---|
| **R1** sync and async | Sync processors (`Stamp`, `Crc32`, `SeqCheck`, `Mark`, `RateMeter`) and async ones (`SlowNet` on tokio timers, `Compress`); a thread producer (`alloc_blocking`/`push_shared`) and a tokio producer (`alloc_async`/`send_shared`); the outlet drained with `recv()` or `next().await`; edits waited with `wait()` or `.await`; the graph with `wait()` or `.await`. | Both modes pass the same checks. Each producer sent all its blocks. The outlet received every block. `SlowNet` saw every block in order. | `r1_sync_and_async_processors_producers_and_drivers` (both drive modes; an async processor that suspends on every block; a second subscriber reads in place while the first suspends); `send_shared_delivers_the_block_itself_and_returns_it_when_closed` |
| **R2** backpressure | A 4 MiB byte mark on `q`; `SlowNet` (a virtual 4 GB/s link) is the slowest subscriber and paces both producers through the merge; the producers wait for DMA credits; the device keeps a bounded window; a lossy tap with a 1 MiB side queue. | `q`'s peak bytes within its bound. Jobs in flight never above the window, at the stage and at the card. Tap delivered + dropped = every block since its `switch_seq`. All pool credits home at the end. | `r2_byte_mark_bounds_a_queue`, `r2_pool_credits_pace_the_producer`, `r2_device_window_is_never_exceeded`, `r2_lossy_tap_never_stalls_the_producer` (tap reader stuck; a lockstep tap would hang) |
| **R3** DAG + runtime edits | The graph is built and type-checked before start. While it runs: `insert` `Mark` at `SeqCheck`'s subscription, `attach` a lossy `RateMeter` fragment, `insert_async` `Compress` (cursor handoff), `remove(Drain)` `Mark`, `remove_async(Drain)` `Compress` (handback). | `SeqCheck` saw every block exactly once and in order, with 0 CRC errors, across all five edits. `Mark` saw exactly the blocks from its insert's `switch_seq` up to its removal's, and so did `Compress`. The tap's range starts at its `switch_seq`. | `r3_invalid_graphs_are_refused_before_start` (`FanInAcrossPipes`, `PoolTooSmall`); `r3_processors_inserted_and_removed_while_running` (every structural edit kind, with a lockstep `attach`; a `TypeMismatch` that leaves the topology unchanged; under a 40k-block stream); the 67 tests of `tests/flow_edits.rs` |
| **R4** backends | `Threads` (default), `Tokio` registered as "io", and `SimFpga` (a `Device` and a DMA `BlockAlloc` written outside the crate against the public API only). | Every output block XOR-verified, in order. 0 ownership violations from the card's owner tags. The stage forwarded what the card received. | `r4_device_on_three_executors` (Threads with BYOB; Tokio with host memory and bounce copies; the out-of-crate `OneThread` executor); `r4_abort_with_jobs_on_the_card_quiesces_first`; `ownership_checks_catch_injected_bugs` (the checker's self-test) |

The requirement checks were mutation-tested during review. Making the device stage ignore its window failed both demo tests and `r2_device_window_is_never_exceeded`. Making the queue ignore its byte mark failed `r2_byte_mark_bounds_a_queue` and hung the demo tests, which their guard caught.

At its default size (2 × 200,000 × 16 KiB) the demo passes every check in both drive modes in 1.65 s. Its edits took 5.5–110 µs. Its R1–R4 report is in [`final-2026-12-03.txt`](../bench/exp/final-2026-12-03.txt), section 6, and is summarized in §9.4.

---

## 11. Limitations and future work

**From phases B2/B3 (runtime edits, pools, devices, merge, lossy taps):**
- **The async head misses E3's gate.** A pass-through async head costs 22–26 ns per block more than a sync head when `process` completes immediately, against a target of ≤ 3 ns (§9.4). Most of it is polling the stored future and taking the tail lock for each `process` call that emits. E3's +1.1–1.5 ns control took no locks and did not store its future. Async processors suit work that really awaits (I/O, timers, services), where this is small next to the await. Hot per-block transforms should be sync processors.
- **A delivering lossy tap adds 28.5 ns per push** at 4 KiB on the producer's path, and a dropping one 9.9 ns (§9.4). How that splits between the side queue and the second consumer was not measured.
- **Attaching a fragment starts its pipe inside the edit.** Under `Threads`, `attach` takes 25–36 µs (p50–p99). That is above E4's 20 µs target, which was set for a join on a pre-spawned thread.
- **Edit storms.** A back-to-back storm of every kind (about 17,300 edits/s, each with its inverse, and about 8,600 pipe starts/s) costs the producer 18.7% (§9.4). At E4's nominal rates the cost is within noise.
- **Edit latency maxima** under back-to-back stress reach 0.2–2.9 ms. The worst are the `remove_async` inverse (2.88 ms), `detach` (1.90 ms) and a head splice (1.01 ms). The documented bounds are p99s.
- **Unsupported edit positions** return `EditError::Unsupported`:
  - inserting before an async node, a device, a merge or an outlet;
  - detaching an async node, a device or an outlet;
  - removing a fan-in node, or a pipe head without exactly one fused output (no output, a queue output, or several outputs);
  - changing a merge's inputs;
  - fragments that contain inlets or outlets.
- **Edits around a pending `remove_async`.** While it hands an input back, structural edits of that subscriber's pipe return `EditError::Busy`. An async processor stuck in a long await delays the handback unless it races `AsyncEmitter::interrupted()`.
- **`insert_async` spawn failure.** If the executor refuses the new pipe, the cursor has already moved: that subscriber is lost and its branch ends aborted.
- **`stop(Stop::Drain)`** delivers the inlets' stashes from the edit's waiter, or from one helper thread per graph if the `Edit` is dropped. Either one wakes at least every 10 ms while a stash is blocked.
- **Blocking calls in the wrong place.**
  - Blocking inlet calls made from a `with_processor` closure on the inlet's own segment panic instead of deadlocking. The async forms cannot detect this and wait forever.
  - There is no debug check for blocking calls on a Tokio worker; the docs list the async alternatives. Tokio's blocking-pool threads are indistinguishable from workers from inside.
- **`PoolTooSmall`** counts what the first queues after each pooled inlet can hold, summed over the inlets that share a pool. It does not count blocks forwarded further or taps attached at runtime. It also assumes each queue's consumers drain it on their own. If one consumer couples two inlets that share a pool (a zip), one inlet's queue can fill to its high-water mark while the other inlet waits for a block, so size such a pool for the full marks. The demo sizes its shared DMA pool by hand for everything downstream.
- **Stop races that leave the result and downstream disagreeing.** Both are pre-existing, and in neither is an error lost:
  - A push whose processor panics closes the inlet's push window before handling the panic. A stop that takes the segment in that gap wins. With `stop(Abort)` the graph reports `Aborted` instead of `Panicked`. With `stop(Drain)` it reports `Panicked`, but downstream may see a clean close. Handling the panic inside the window would change the per-block push code, so it was left.
  - An `Inlet::abort` that lands between a drain stop's `finish` and its report turns the part into an abort. If nothing was stashed, `finish` has already closed the queues, so downstream sees a clean end while the graph reports `Aborted`. `GraphHandle::stop`'s rustdoc states it.
- **Waiters of drain stops share the full queues' producer slots** (pre-existing). Each try at the drain takes them over, so room wakes only the waiter that tried last, which then pushes the stashes for all of them. Threads in `Edit::wait` and the helper thread keep trying (they park for at most 10 ms). But if the last waiter is an edit that stopped waiting while still alive (an expired `wait_timeout`, a task that stopped polling it), a task awaiting another drain stop of the same graph sleeps until that edit is waited again or dropped. `GraphHandle::stop`'s rustdoc states it. A fix would keep every driver's waker in the drain state, keyed, behind one waker on the queues that wakes them all. Not built.
- **`Drop`s during a stop.** A block's or a stage's `Drop` that a stop runs may stop the graph and drop the returned edit. If it waits for the graph to end, it can block when other parts can end only after it returns. A drain stop delivers every drained segment's report before it drops any of their trees. So blocks left in queues that every subscriber had left can return to their pool just after `RunningGraph::wait` returns.
- **Devices.**
  - With its window full, a device stage notices an abort of its input queue only at the next completion. `GraphHandle::stop` reaches it at once.
  - If `quiesce` panics or never completes, the stage leaks the in-flight blocks and their pool capacity rather than return memory the device might still write.
- **Pools.** A recycled `Buf` holds its previous holder's bytes, because pools do not zero blocks on reuse.
- **`BlockPool::poll_alloc` deduplicates only by `Waker::will_wake`.** It keeps no state between calls, so it adds the caller's waker unless that `will_wake`s one an earlier `poll_alloc` registered (not one a keyed waiter holds: that entry can leave without a wake). Some wakers fail `will_wake` against the previous waker of the same task: an executor or combinator that makes a fresh waker on every poll (the `Future` contract allows it), and, under Miri, a std `Wake` waker polled as `Waker::from` made it, which fails `will_wake` against its own clones. A task that polls `poll_alloc` with such wakers adds one entry per pending poll, until the next free wakes them all. No wakeup is lost, and its rustdoc points tasks to `alloc_async`.
  - Every other waiter of the pool and of a graph's completion now holds a key to one entry: an `Alloc` future, a blocking allocation, an inlet (`alloc_blocking` and `Inlet::poll_alloc`), `WaitGraph` and `EditFuture`. Polled again, it updates its entry in place; dropped, it removes it, as `register_interrupt` does. These lists are bounded by the number of live waiters (§3.3, item 10). Before that fix, every one of them deduplicated by `will_wake` only: a starved allocator's entries accumulated until the next free, and a graph waiter's for the graph's whole life.
- **Lazy custom executors.** `take_handback`'s eager credit is taken under the async head's lock. In theory a custom executor with lazy async heads (wake batch above 1, timed park) and a no-timeout subscriber can lose one wakeup after a handback. The built-in executors cannot.
- **Missing API.** `AsyncEmitter<Buf>::alloc` (a processor can own a pool instead) and `Sink<SharedBlock<T>>` for inlets (`Inlet::send_shared` covers it).
- **Verification limits.** Loom covers the queue, pool, bias, departure and handoff protocols (30 models: 24 in `queue.rs`, 2 of them for the bias and 2 for the test-only park hook, and 6 in `pool.rs`; the loom command also runs v0.2's 4 ring models, 34 in all). The pipe-side lock handover through `parking_lot` and the full handback chain are covered only by stress tests and ASan. The `membarrier` fallback, a SeqCst fence per push, is correct by construction but its cost was not measured, because this machine has `membarrier`.
  - Miri (§3.3, item 9) checks the unsafe code and the atomics on every path the tests reach, under both aliasing models and, for the lib and pool tests, 8 schedule seeds. Its gaps:
    - It runs the portable fence path, so the `membarrier` path is checked by neither Miri nor loom.
    - Many tests run smaller under Miri (`flow_requirements` with 10× fewer blocks).
    - Separately, Miri's scheduling often lets consumers keep up, so some slow paths are not reached at the sizes Miri runs. The full-size variants were not measured under Miri. The producer never waited in `every_subscriber_sees_every_item_in_order_with_parking_on_both_sides` (`producer_waits` was 0 in all three configurations, default seed). The pool never ran dry in `smallest_pool_never_starves_async` with 2 subscribers (`PoolStats::waits` was 0 under two seeds).
    - Miri threads are not listed in `/proc`, so the child of `l5_repeated_dropped_stop_drains_share_one_helper` checks "at most one helper thread" only natively. Under Miri it checks only that no helper outlives the test.
    - Seeds sample schedules; they do not enumerate them as loom does.
    - Miri warns about integer-to-pointer casts under both aliasing models (under Tree Borrows it adds that it does not support them). They come from two places: `parking_lot_core`'s word lock, a dependency, and the test `s3_tracked_pool_blocks_through_queue_tap_and_device`, whose simulated DMA thread rebuilds a block's slice from its address. Accesses through such pointers get wildcard provenance, so Miri may miss aliasing bugs on them.
- **Benchmark sensitivity.** The fused-chain timing moved 25% with the heap position of one block, with byte-identical hot code. Partitioning into codegen units can also move a benchmark's processor in or out of line. Compare variants interleaved, and check several argument spellings before blaming the library.


**From the core implementation and its performance pass (§9.2–9.3):**
- **Oversubscribed reads.** 8 consumers at 4–8 KiB were 5–11% below v0.2 in B1 and in runs A and B, but 5–7% above it in the final run (§9.4). All of these are within noise. These rows (thresholds ±18 to ±62% across the four runs) cannot resolve differences this size. Wakeups and idle policies were ruled out as causes of the earlier deficit.
- **Owned delivery at 4 KiB × 1** measured −3.3% and −3.1% in runs A and B, and +0.3% in the final run, all within noise. Under owned delivery the consumer pays the reference-count decrement. Delivering in place when the block is shared anyway would avoid this. That needs a uniqueness accessor on `SharedBlock` in `src/datablock.rs` (v0.2 code), and was left out.
- **Fused stages cost about 5 ns (5.0–5.7 in the final run), not reliably under it.** The remainder is v0.2's out-of-line `Emitter::forward`.
- **Thread pipes are lazy subscribers.**
  - A block may wait up to the 1 ms park timeout when the publish that filled a wake batch raced the consumer's park.
  - An idle thread pipe costs v0.2's timed-park overhead (E1 H6: 0.0256 cores).
  - Tokio tasks, async heads and outlets are eager and have neither cost.
- **Custom executors** that park without a timeout must make their pipes eager before they can receive data: `Pipe::set_wake_batch(1)`, or `Pipe::set_no_timeout` (public since review round 1) to keep a larger batch. Otherwise a missed wake-batch boundary can leave a pipe asleep.
- **A wake batch counts from where the subscriber parked** (`wake_at` = cursor + batch), not from the producer's bursts. With `Tokio::wake_batch(n > 1)` (or a custom no-timeout executor with a batch above 1) behind an inlet that does not flush, a task still running when a burst begins reads part of it, parks inside it and waits for its own batch: up to n − 1 blocks wait until further pushes fill its own batch, a flush or the close, even when every burst is exactly n blocks. That is the contract (now documented in `exec.rs` and `queue.rs`), not a lost wakeup (Miri found it as a stall of the graph test `tokio_task_with_a_wake_batch_is_woken_by_the_push_that_fills_it`, whose 2 ms "both tasks have parked" sleep is a few hundred basic blocks of virtual time there; the test now waits for both consumers to be parked at the burst's start, through the test-only `Inlet::test_parked_at`, and two loom models check that this is precondition enough). Aligning `wake_at` to multiples of the batch would make whole-batch bursts always wake such a task, at the cost of wakes with fewer than n blocks; not built.
- **Transport** reaches about 2× v0.2 but not E1's batched-ring 37.7 Mblk/s at ×4 (22.5 in run B, 25.3 in the final run). The cause of the gap was not isolated.
- **The 4 KiB recycling writing source** is at the noise level against v0.2 (−1.5% and −6.4% in runs B and A, −2.1% in the final run).
- **The `deadlock_detection` feature** can keep a stale entry, because an inlet may release its held segment lock on another thread.


**Recommended by the experiments but not built:**
- E5's subscriber wake at half the byte HWM (§7, item 5): a parked thread pipe on a 4 MiB queue of 64 KiB blocks is woken only when the queue fills, or at its 1 ms park timeout.
- E4's 256 KiB byte cap on batches: a batch is capped at the executor's budget in blocks (64 by default).
- E5's runtime starvation watchdog: liveness rests on `PoolTooSmall` at `start()` and publish-before-wait.
- E1's yield budget not counted purely in blocks: the Tokio executor's budget is 64 blocks.
- E6's `cfg(debug_assertions)` owner-tag hooks on `Buf`: the simulated card keeps its own owner tags.

**From the experiments, unresolved under the significance rule:**
- **Runtime byte-accounting cost.** The ≤ 1 ns/block target was not isolated by E1 or E5.
- **Lossy tap cost on a reading stream.** E5's five configurations were within noise but negative (−2.5% to −6.8%). The producer-side cost per push is now measured directly, with a 3.9% spread (§9.4). The throughput cost on a reading stream was not remeasured.
- **Edit-storm throughput at 1000 edits/s.** E4 measured 92.7% of steady state at 1000 edits/s (93.9–94.9% at 100), against a ≥ 95% target. The final run measured 100.0% at 100 edits/s and 96.5% at 1000 edits/s, each edit with its inverse (§9.4), which meets the target by the ratio of medians. Its ±7% threshold still cannot exclude a cost of a few percent.
- **Worst-case editor hold.** p99 ≤ 1.69 µs; stress maxima up to 34 µs, cause not identified.
- **Low water 0.75 vs 0.5.** 0.75 was at least as good on every measured metric; 0.5 is kept as the conservative default.

**From the strictly safe variants (§9.5):**
- **A `#![forbid(unsafe_code)]` hot path would cost**, at 4 KiB, 44–64% of transport, 28–30% of a writing source, 20–26% of a BlockPool source and 72% of a fused chain at batch 1. Those figures come from three safe rewrites behind the same API. The inlet's lock alone is about 10 ns per push. The 64 KiB rows are within noise.
- **The swap-based hybrid slot fails the read gate.** It loses 17–20% on 4 KiB × 1 reads, with branch alignment pinned and the read kernel identical in every build. Why it is slower than an RwLock there, and no faster on transport, is not known.
- **Unresolved:** whether the RwLock slots' 4–12% on 4 KiB reads is real. It was negative in all three runs, and never outside the noise.

**Not measured:**
- 8 and 16 KiB blocks beyond reads (and 8 KiB writing sources): transport, runtime edits and the lossy tap were measured at 4 KiB only; the async head, pools and devices at 4 and 64 KiB;
- the static `seal()` opt-in;
- breadth-first rounds versus depth-first within one thread for sync stages;
- ring-hop cost behind a writing source at the design's 4 MiB queue size;
- E4's edit mechanisms were stress-tested only; the implementation adds loom models for the producer-mediated subscribe, the departure, and the handoff (see the B2/B3 list above).

**Environment:**
- one machine;
- no hardware performance counters (`perf_event_paranoid=4`);
- a simulated FPGA rather than real hardware;
- Miri from nightly 2026-11-08 (rustc 1.102.0-nightly), run with a locally patched `parking_lot_core` (Appendix A).

---

## Appendix A: Reproducing the results

The `experiments/` scripts build into `target/bench` with `-C target-cpu=native` (`scripts/bench.sh`, v0.2's matrix, builds into `target/release` with the same flag). Measure on an otherwise idle machine; the quiet guard waits for, and reruns around, compiler and test activity.

```bash
# v0.2 baseline matrix (bench/v3-baseline.txt)
scripts/bench.sh bench/v3-baseline.txt

# Experiments E1-E6 -> bench/exp/eN-<date>.txt (about 1.5 hours for all six)
experiments/measure_all.sh
experiments/measure_all.sh e2 e5      # a subset

# Parity of the flow module against v0.2
experiments/run_parity.sh | tee bench/exp/parity-$(date +%F).txt

# Final measurements (§9.4): parity, pipe heads, edits under load, lossy tap, BlockPool source,
# flow_demo -> about 10 minutes
experiments/run_final.sh 2>&1 | tee bench/exp/final-$(date +%F).txt

# §9.4's edit-storm table (section 3b of the final file) was run separately, after run_final.sh:
ES=target/bench/release/examples/flow_edit_stress
mblk="sed -E 's/ metric=[^ ]+//; s/ mblk_s=([0-9.]+)/ metric=\\1 mblk_s=\\1/'"
experiments/interleave.sh 5 "$ES --mode stress --kinds fused --edits 1 --rate 0.2 | $mblk" \
  "$ES --mode stress --kinds all --edits 1000000000 --rate 100 --seconds 5 | $mblk" \
  "$ES --mode stress --kinds all --edits 1000000000 --rate 1000 --seconds 5 | $mblk" \
  "$ES --mode stress --kinds all --edits 1000000000 --seconds 5 | $mblk"

# §9.5: strictly safe variants against 4ef140d. Builds six sets of binaries into target/safe-ab-*
# first (NOBUILD=1 reuses them), then about 2.5 minutes of timing.
experiments/run_safe_ab.sh | tee bench/exp/safe-ab-$(date +%F).txt
experiments/safe_ab_tables.py bench/exp/safe-ab-$(date +%F).txt
# §9.5's rerun with branch alignment pinned (separate builds in target/safe-ab-*-al)
SUFFIX=-al EXTRA_RUSTFLAGS="-C llvm-args=-x86-branches-within-32B-boundaries" \
  ONLY='^(reads|transport: 4 KiB x [48])' experiments/run_safe_ab.sh | tee bench/exp/safe-ab-aligned-$(date +%F).txt

# One interleaved comparison (FOREIGN_MAX=cores sets the foreign-CPU limit, default 1.5)
experiments/interleave.sh 5 'cmd A' 'cmd B'
```

Single runs of the §9.4 programs (build with `RUSTFLAGS="-C target-cpu=native"`):

```bash
cargo run --release --features flow --example flow_chain -- --stages 8 --head async
cargo run --release --features flow --example flow_edit_stress -- --mode stress --kinds all --edits 100000
cargo run --release --features flow --example flow_edit_stress -- --mode latency --kinds head
cargo run --release --features flow --example flow_pool_source -- --blocksize 4096 --consumers 1
cargo test --release --features flow,tokio,futures --test flow_features lossy_tap_cost -- --ignored --nocapture
cargo run --release --features tokio --example flow_demo -- --async-drive
```

The test suites (`cargo test --release --features flow,tokio,futures`) and the loom models (`RUSTFLAGS="--cfg loom" cargo test --release --features flow --lib loom`) need no quiet machine.

Miri (§3.3, item 9) needs a nightly toolchain with the `miri` component, and a copy of the repository whose `Cargo.toml` patches `parking_lot_core`. Make a local copy of `parking_lot_core` 0.9.12 and edit its two futex calls in `src/thread_parker/linux.rs`: pass `self.futex.as_ptr() as *mut u32` in `futex_wait` and `self.futex as *mut u32` in `UnparkHandle::unpark`. Then add to the repository copy's `Cargo.toml`:

```toml
[patch.crates-io]
parking_lot_core = { path = "/path/to/patched/parking_lot_core" }
```

Run each test in its own process, several in parallel. Miri interprets one thread at a time, so a single `cargo miri test` takes roughly the sum of the tests' times. That sum (wall time per test, with about 9 Miri processes in parallel) was about 4.8 hours for the Stacked Borrows pass, whose slowest tests took about 13 minutes each.

```bash
F="--features flow,tokio,futures"
# List the tests: cargo +nightly miri test $F -- --list
cargo +nightly miri test $F --test flow_core -- --exact backpressure_bounds_memory_with_a_slow_consumer --test-threads=1
MIRIFLAGS="-Zmiri-tree-borrows" cargo +nightly miri test $F --test flow_core -- --exact <test> --test-threads=1
MIRIFLAGS="-Zmiri-many-seeds=1..9" cargo +nightly miri test $F --lib -- --exact <test> --test-threads=1
# The children of the 8 tests ignored under Miri are themselves #[ignore]d: pass --ignored and set
# the variable the parent would set. The two m1 children leak a device's in-flight blocks on purpose
# (§11, Devices), so they add -Zmiri-ignore-leaks.
MIRIFLAGS="-Zmiri-env-set=FLOW_TEST_C1_CHILD=1" cargo +nightly miri test $F --test flow_edits -- \
  --exact review_fixes::round2::c1_child_abort --ignored --test-threads=1
```

## Appendix B: File map

| Path | What |
|---|---|
| `docs/ARCHITECTURE_EXPERIMENTS.md` | This document |
| `docs/research/01-futuresdr.md`, `02-whatwg-streams.md`, `03-dynamic-graphs-and-async-prior-art.md` | Research reports |
| `docs/research/proposals/{A,B,C}-*.md` | The three proposals |
| `docs/research/04-design-synthesis-and-experiment-plan.md` | Scorecard, synthesis, decisions D1–D12, hot-path budget, experiment plan, API sketch |
| `docs/experiments/e1.md` … `e6.md` | Experiment write-ups (verified) |
| `experiments/e1_edges.rs` … `e6_device_backend.rs` | Experiment binaries (`[[example]]` entries in `Cargo.toml`) |
| `experiments/run_eN.sh`, `measure_all.sh`, `run_parity.sh`, `run_final.sh`, `interleave.sh` | Measurement scripts |
| `experiments/foreign_cpu.py` | The quiet guard's sampler of CPU used outside the benchmark's process tree |
| `scripts/bench.sh` | The v0.2 baseline matrix script (writes `bench/v3-baseline.txt`) |
| `bench/v3-baseline.txt` | v0.2 baseline matrix |
| `bench/exp/eN-2026-12-03.txt`, `parity-*.txt`, `final-2026-12-03.txt` | Raw results (`final-*` is §9.4) |
| `src/flow/` | The implementation (feature `flow`; `tokio` adds the tokio executor) |
| `tests/flow_*.rs` | Tests, including review repros |
| `examples/flow_throughput.rs`, `flow_chain.rs` | Parity benchmarks against `throughput_monitor` and `chain_overhead`; `flow_chain --head` measures pipe heads |
| `examples/flow_edit_stress.rs` | Runtime edits under load on the real API (E4's checks and latencies) |
| `examples/flow_pool_source.rs` | A `BlockPool`-fed writing source (D10 on the real pool) |
| `examples/flow_demo/` (`main.rs`, `procs.rs`, `sim_fpga.rs`) | The combined requirements example (§10) |
