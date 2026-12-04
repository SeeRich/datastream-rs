//! # flow_demo: the four requirements of the flowgraph design in one running program
//!
//! Section 5 of `docs/research/04-design-synthesis-and-experiment-plan.md`: a graph that uses
//! every part of `datastream_rs::flow` at once, edits itself while data flows, and checks what
//! it did.
//!
//! ```text
//!  [std::thread] alloc_blocking + push ─▶ sync_in ─▶ qa (1 MiB) ──┐
//!                                                                 ├─▶ merge ─▶ Stamp ═▶ Crc32 ─▶ q (4 MiB byte mark)
//!  [tokio task]  alloc_async + send ───▶ async_in ─▶ qb (1 MiB) ──┘                                 │
//!     both fill blocks lent from the card's H2D DMA pool (BYOB)                                     │
//!     ┌─────────────────────────────────────────────────────────────────────────────────────────────┤
//!     ├─▶ SeqCheck                           (thread)   runtime: insert Mark, insert_async Compress, remove Mark, remove_async Compress
//!     ├─▶ SlowNet (async, tokio timer)       (Tokio "io")
//!     ├─▶ SimFpga XOR stage (Device)         (thread) ─▶ back (64 blocks) ─▶ outlet: recv() or next().await
//!     └┄▶ RateMeter                          (lossy tap attached at runtime, thread)
//! ```
//!
//! (`═▶` is a fused edge: same thread, no queue.) What each requirement leaves as evidence,
//! printed at the end and checked ([`Evidence::check`]):
//!
//! - **R1, sync and async:** sync processors (`Stamp`, `Crc32`, `SeqCheck`, `Mark`,
//!   `RateMeter`) and async ones (`SlowNet`, `Compress`); a thread producer and a tokio
//!   producer; the outlet drained with `recv()` or `next().await`, edits waited with `wait()`
//!   or `.await` (the draining removal of `Compress` completes later, once its pipe hands the
//!   subscription back, so that wait really waits), the graph with `wait()` or `.await`
//!   (`--async-drive`). Both modes pass the same checks.
//! - **R2, backpressure:** a 4 MiB byte high-water mark on `q` (peak within the bound);
//!   `SlowNet`, the slowest subscriber, paces both producers; DMA pool credits; the device
//!   window (never exceeded); a lossy tap whose counts are exact (delivered + dropped = every
//!   block since it was attached). Whether it drops here depends on timing, so that it never
//!   stalls its producer is checked separately, with its reader stuck
//!   (`r2_lossy_tap_never_stalls_the_producer` in `tests/flow_requirements.rs`).
//! - **R3, a DAG built and type-checked before start, edited while it runs:** a consumer-side
//!   insert (`Mark`), a lossy fragment attached as a tap (`RateMeter`), an async insert with a
//!   cursor handoff (`Compress`), a draining removal of `Mark`, and a draining async removal of
//!   `Compress` (a handback). `SeqCheck` sees every block once and in order across all of
//!   them, and each inserted processor saw exactly the blocks from its `switch_seq` up to its
//!   removal's.
//! - **R4, backends:** `Threads` (the default), `Tokio` (registered as "io"), and a simulated
//!   FPGA ([`sim_fpga`]: a `Device` and a `BlockAlloc` written outside the crate, against the
//!   public API only). Every output block is XOR-verified; the card counts 0 ownership
//!   violations and never holds more jobs than its window.
//!
//! Run: `cargo run --release --features tokio --example flow_demo -- [--async-drive]
//! [--blocks 200000] [--blocksize 16384]` (`--help` for the rest).
//! `tests/flow_requirements.rs` runs this same program ([`run`]) with small sizes, in both
//! drive modes.

#[path = "procs.rs"]
pub mod procs;
#[path = "sim_fpga.rs"]
pub mod sim_fpga;

use std::error::Error;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use datastream_rs::flow::{
    Applied, AsyncRef, Buf, DeviceStats, EdgeRef, EdgeStats, ExecRef, FlowError, Fragment, Graph,
    GraphHandle, Hwm, Inlet, NodeRef, Outlet, PoolStats, Queue, QueueRef, QueueStats, Removal,
    Runtime, TeePolicy, Tokio, Topology,
};
use tokio::sync::watch;

use procs::{
    fill, verify_output, Compress, Crc32, Mark, RateMeter, SeqCheck, SlowNet, Stamp, MIN_BLOCK,
};
use sim_fpga::{FpgaStats, Inject, SimConfig, SimFpga};

/// Errors from [`run`].
pub type DynError = Box<dyn Error + Send + Sync>;

/// The key the card XORs every byte with.
pub const KEY: u8 = 0x5a;

/// Blocks a byte-bounded queue always admits, whatever its mark (`Queue::min_slots`).
const MIN_SLOTS: usize = 64;

// ===================================================================================== config

/// What [`run`] builds and pushes.
#[derive(Clone, Debug)]
pub struct DemoConfig {
    /// Blocks each producer sends (the graph carries twice as many).
    pub blocks: u64,
    /// Bytes per block: a multiple of 8, at least [`MIN_BLOCK`].
    pub block_size: usize,
    /// Drain the outlet with `next().await`, `.await` the edits and the graph (instead of
    /// `recv()`, `wait()` and `wait()`).
    pub async_drive: bool,
    /// SlowNet's link rate in GB/s.
    pub net_gbps: f64,
    /// `q`'s byte high-water mark.
    pub q_bytes: usize,
    /// The byte high-water marks of `qa`, `qb` and Compress's queue.
    pub in_bytes: usize,
    /// The lossy tap's capacity in bytes.
    pub tap_bytes: usize,
    /// RateMeter's work per block (it is meant to be too slow for its tap).
    pub meter_work: Duration,
    /// The card (its `block` is set from `block_size`).
    pub fpga: SimConfig,
    /// Tokio worker threads (the "io" executor, the async producer, the async drain).
    pub tokio_workers: usize,
}

impl DemoConfig {
    /// The demo's defaults for `blocks` blocks of `block_size` bytes per producer: section 5's
    /// sizes, with DMA pools sized from the queues so both queue marks and credits bind.
    pub fn new(blocks: u64, block_size: usize) -> Self {
        let mut cfg = Self {
            blocks,
            block_size,
            async_drive: false,
            net_gbps: 4.0,
            q_bytes: 4 << 20,
            in_bytes: 1 << 20,
            tap_bytes: 1 << 20,
            meter_work: Duration::from_micros(20),
            fpga: SimConfig {
                window: 8,
                blocks_per_job: 2,
                latency: Duration::from_micros(5),
                gbps: 10.0,
                spin: Duration::from_micros(20),
                inject: Inject::None,
                ..SimConfig::default()
            },
            tokio_workers: 2,
        };
        cfg.size_pools();
        cfg
    }

    /// Sizes the DMA pools for the queues: the H2D pool covers `q`, the tap, one input queue
    /// and the device window (so once the tap is attached the producers wait on credits as
    /// well as on queues); the D2H pool covers twice the window and part of `back`.
    pub fn size_pools(&mut self) {
        let bs = self.block_size.max(1);
        let blocks_of = |bytes: usize| bytes.div_ceil(bs).clamp(MIN_SLOTS, 1024);
        let in_flight = self.fpga.window * self.fpga.blocks_per_job;
        self.fpga.block = self.block_size;
        self.fpga.h2d_bufs = blocks_of(self.q_bytes)
            + self.tap_bytes.div_ceil(bs)
            + blocks_of(self.in_bytes)
            + in_flight
            + 16;
        self.fpga.d2h_bufs = 2 * in_flight + 32;
        self.fpga.staging_bufs = 4;
    }

    /// The most bytes `q` may hold: its mark (or its `min_slots` floor), plus one block.
    pub fn q_bound(&self) -> usize {
        self.q_bytes.max(MIN_SLOTS * self.block_size) + self.block_size
    }
}

// ===================================================================================== evidence

/// A producer's side of the run.
#[derive(Clone, Debug, Default)]
pub struct ProducerReport {
    pub blocks: u64,
    pub elapsed: Duration,
    /// Time spent holding its last blocks back until the edits were in (normally zero).
    pub gate_wait: Duration,
}

/// What the outlet's drain checked.
#[derive(Clone, Debug, Default)]
pub struct OutputCheck {
    pub received: u64,
    /// Blocks whose bytes were not the producer's XOR the key.
    pub bad: u64,
    /// Blocks out of sequence (or of their source's order).
    pub out_of_order: u64,
    next_idx: [u64; 2],
    pub first_problem: Option<String>,
    /// How the outlet ended, if not by a normal close.
    pub error: Option<String>,
}

impl OutputCheck {
    fn check(&mut self, b: &Buf) {
        match verify_output(b.as_words(), KEY) {
            Ok((src, idx, seq)) => {
                let due = self.next_idx[src as usize];
                if seq != self.received || idx != due {
                    self.out_of_order += 1;
                    self.first_problem.get_or_insert_with(|| {
                        format!(
                            "block {} out: sequence {seq}, source {src} block {idx} ({due} due)",
                            self.received
                        )
                    });
                }
                self.next_idx[src as usize] = idx + 1;
            }
            Err(e) => {
                self.bad += 1;
                self.first_problem.get_or_insert(e);
            }
        }
        self.received += 1;
    }
}

/// One runtime edit, as it was applied.
#[derive(Clone, Copy, Debug, Default)]
pub struct EditRecord {
    pub switch_seq: u64,
    pub latency: Duration,
}

impl<R> From<&Applied<R>> for EditRecord {
    fn from(a: &Applied<R>) -> Self {
        Self {
            switch_seq: a.switch_seq,
            latency: a.latency,
        }
    }
}

/// Everything a run measured: what [`Evidence::print`] shows and [`Evidence::check`] checks.
pub struct Evidence {
    pub cfg: DemoConfig,
    /// Blocks through the graph (both producers).
    pub total: u64,
    pub elapsed: Duration,
    pub producers: [ProducerReport; 2],
    pub out: OutputCheck,
    pub stamp: Stamp,
    pub crc: Crc32,
    pub check: SeqCheck,
    pub net: SlowNet,
    pub mark: Mark,
    pub meter: RateMeter,
    pub zip: Compress,
    pub mark_insert: EditRecord,
    pub tap_attach: EditRecord,
    pub zip_insert: EditRecord,
    /// `switch_seq` in the numbering of Compress's queue (Mark read it by then).
    pub mark_remove: EditRecord,
    /// `switch_seq` in q's numbering: Compress saw `zip_insert.switch_seq..` up to it.
    pub zip_remove: EditRecord,
    pub tap: EdgeStats,
    pub q: QueueStats,
    pub qa: QueueStats,
    pub qb: QueueStats,
    pub back: QueueStats,
    pub device: DeviceStats,
    pub fpga: FpgaStats,
    /// Buffers the card still owned after the end.
    pub stuck_tags: usize,
    pub h2d: PoolStats,
    pub d2h: PoolStats,
    /// The topology as built, and after the edits.
    pub built: Topology,
    pub edited: Topology,
}

impl Evidence {
    /// The sequence numbers Mark saw: from its insert up to its removal. Its removal's
    /// `switch_seq` counts Compress's queue, which starts at Compress's `switch_seq`.
    pub fn mark_range(&self) -> (u64, u64) {
        (
            self.mark_insert.switch_seq,
            self.zip_insert.switch_seq + self.mark_remove.switch_seq,
        )
    }

    /// Every check of section 5 (adapted): the failures, described (empty if all passed).
    pub fn check(&self) -> Vec<String> {
        let mut failed = Vec::new();
        let mut expect = |ok: bool, what: String| {
            if !ok {
                failed.push(what);
            }
        };
        let total = self.total;
        let window = self.cfg.fpga.window;

        // Nothing lost through the device, every byte XOR-verified, in order.
        expect(
            self.out.error.is_none(),
            format!("the outlet ended with {:?}", self.out.error),
        );
        expect(
            self.out.received == total,
            format!(
                "the outlet received {} of {total} blocks",
                self.out.received
            ),
        );
        expect(
            self.out.bad == 0 && self.out.out_of_order == 0,
            format!(
                "{} bad and {} out-of-order outputs: {:?}",
                self.out.bad, self.out.out_of_order, self.out.first_problem
            ),
        );
        for (i, p) in self.producers.iter().enumerate() {
            expect(
                p.blocks == self.cfg.blocks,
                format!("producer {i} sent {} of {}", p.blocks, self.cfg.blocks),
            );
        }

        // Exactly once and in order across every edit (G1, G2).
        expect(
            self.check.blocks == total && self.check.violations == 0 && self.check.crc_errors == 0,
            format!(
                "SeqCheck: {} of {total} blocks, {} violations, {} CRC errors ({:?})",
                self.check.blocks,
                self.check.violations,
                self.check.crc_errors,
                self.check.first_problem
            ),
        );
        expect(
            self.net.blocks == total && self.net.order_violations == 0,
            format!(
                "SlowNet: {} of {total} blocks, {} out of order",
                self.net.blocks, self.net.order_violations
            ),
        );

        // Each inserted processor saw exactly the blocks from its switch_seq on (G3).
        let (from, to) = self.mark_range();
        let zip_from = self.zip_insert.switch_seq;
        let zip_to = self.zip_remove.switch_seq;
        let tap_from = self.tap_attach.switch_seq;
        expect(
            from <= zip_from && to <= zip_to && zip_to <= total && tap_from <= total,
            format!(
                "switch_seqs out of range: mark {from}..{to}, compress {zip_from}..{zip_to}, \
                 tap {tap_from}"
            ),
        );
        let m = &self.mark;
        expect(
            m.blocks == to.saturating_sub(from)
                && m.gaps == 0
                && (m.blocks == 0
                    || (m.first == Some(from) && m.last == Some(to.saturating_sub(1)))),
            format!(
                "Mark saw {} blocks {:?}..={:?} ({} gaps), expected exactly {from}..{to}",
                m.blocks, m.first, m.last, m.gaps
            ),
        );
        let z = &self.zip;
        expect(
            z.blocks == zip_to.saturating_sub(zip_from)
                && z.gaps == 0
                && (z.blocks == 0 || z.first == Some(zip_from)),
            format!(
                "Compress saw {} blocks from {:?} ({} gaps), expected exactly {zip_from}..{zip_to}",
                z.blocks, z.first, z.gaps
            ),
        );

        // The lossy tap's accounting is exact, and it never reorders.
        expect(
            self.tap.delivered + self.tap.dropped == total.saturating_sub(tap_from),
            format!(
                "tap: delivered {} + dropped {} != {} blocks since switch_seq {tap_from}",
                self.tap.delivered,
                self.tap.dropped,
                total.saturating_sub(tap_from)
            ),
        );
        expect(
            self.meter.blocks == self.tap.delivered
                && self.meter.out_of_order == 0
                && self.meter.first.is_none_or(|f| f >= tap_from),
            format!(
                "RateMeter saw {} blocks from {:?} ({} out of order), the tap delivered {}",
                self.meter.blocks, self.meter.first, self.meter.out_of_order, self.tap.delivered
            ),
        );

        // R2: the memory bound held; the window held.
        expect(
            self.q.peak_bytes <= self.cfg.q_bound(),
            format!(
                "q peaked at {} bytes, above its bound of {}",
                self.q.peak_bytes,
                self.cfg.q_bound()
            ),
        );
        expect(
            self.device.max_jobs_in_flight <= window && self.fpga.max_in_flight <= window as u64,
            format!(
                "jobs in flight: stage {}, card {}, window {window}",
                self.device.max_jobs_in_flight, self.fpga.max_in_flight
            ),
        );

        // R4: credits and ownership held; zero-copy from producer to card.
        expect(
            self.fpga.ownership_violations == 0 && self.stuck_tags == 0,
            format!(
                "{} ownership violations ({} stuck): {:?}",
                self.fpga.ownership_violations, self.stuck_tags, self.fpga.log
            ),
        );
        expect(
            self.device.blocks == total && self.fpga.blocks == total,
            format!(
                "device: stage forwarded {}, card got {} of {total}",
                self.device.blocks, self.fpga.blocks
            ),
        );
        expect(
            self.stamp.copies == 0 && self.crc.copies == 0 && self.fpga.bounces == 0,
            format!(
                "copies: Stamp {}, Crc32 {}, bounces {}",
                self.stamp.copies, self.crc.copies, self.fpga.bounces
            ),
        );
        expect(
            self.h2d.available == self.h2d.capacity && self.d2h.available == self.d2h.capacity,
            format!(
                "credits missing after the end: H2D {}/{}, D2H {}/{}",
                self.h2d.available, self.h2d.capacity, self.d2h.available, self.d2h.capacity
            ),
        );
        failed
    }

    /// The human-readable summary, one section per requirement.
    pub fn print(&self) {
        let c = &self.cfg;
        let bs = c.block_size as f64;
        let secs = self.elapsed.as_secs_f64();
        let bytes = self.total as f64 * bs;
        let gbps = |blocks: u64, t: Duration| blocks as f64 * bs / t.as_secs_f64().max(1e-9) / 1e9;
        let mib = |b: usize| b as f64 / (1 << 20) as f64;
        let us = |d: Duration| d.as_secs_f64() * 1e6;
        println!(
            "flow_demo: 2 x {} blocks of {} B ({:.2} GB) in {:.2} s = {:.2} GB/s end to end; drive: {}",
            c.blocks,
            c.block_size,
            bytes / 1e9,
            secs,
            bytes / secs / 1e9,
            if c.async_drive {
                "async (next().await, edit.await, graph.await)"
            } else {
                "sync (recv(), edit.wait(), graph.wait())"
            }
        );

        println!("\nR1  sync and async");
        let [ps, pa] = &self.producers;
        println!(
            "    producers   std::thread alloc_blocking + push: {} blocks, {:.2} GB/s; tokio task alloc_async + send_shared: {} blocks, {:.2} GB/s",
            ps.blocks,
            gbps(ps.blocks, ps.elapsed),
            pa.blocks,
            gbps(pa.blocks, pa.elapsed)
        );
        println!(
            "    processors  sync: Stamp, Crc32, SeqCheck, Mark, RateMeter; async: SlowNet ({} tokio timer sleeps), Compress ({} yields)",
            self.net.sleeps, self.zip.yields
        );
        println!(
            "    driving     outlet drained with {}; edits and graph waited with {}",
            if c.async_drive {
                "next().await on a tokio task"
            } else {
                "recv() on a thread"
            },
            if c.async_drive { ".await" } else { "wait()" }
        );

        println!("\nR2  backpressure");
        println!(
            "    q           byte mark {:.2} MiB: peak {:.2} MiB (bound {:.2} MiB), producer waits {}",
            mib(c.q_bytes),
            mib(self.q.peak_bytes),
            mib(c.q_bound()),
            self.q.producer_waits
        );
        println!(
            "    SlowNet     link {:.2} GB/s, achieved {:.2} GB/s; the slowest subscriber paces both producers (qa waits {}, qb waits {})",
            c.net_gbps,
            self.net.gbps(),
            self.qa.producer_waits,
            self.qb.producer_waits
        );
        println!(
            "    H2D pool    {} DMA credits: min free {}, {} allocations waited",
            self.h2d.capacity, self.h2d.min_available, self.h2d.waits
        );
        println!(
            "    D2H pool    {} DMA credits: min free {}, the card waited {} times for an output credit (back queue peak {} blocks)",
            self.d2h.capacity, self.d2h.min_available, self.fpga.d2h_waits, self.back.peak_blocks
        );
        println!(
            "    device      window {}: at most {} jobs on the card (the stage counted {}, {} blocks), {} waits for a descriptor slot",
            c.fpga.window,
            self.fpga.max_in_flight,
            self.device.max_jobs_in_flight,
            self.device.max_blocks_in_flight,
            self.fpga.slot_waits
        );
        println!(
            "    lossy tap   {:.2} MiB: delivered {} + dropped {} = {} = every block since its switch_seq; RateMeter took {:.0} blocks/s while the graph moved {:.0}",
            mib(c.tap_bytes),
            self.tap.delivered,
            self.tap.dropped,
            self.tap.delivered + self.tap.dropped,
            self.meter.rate(),
            self.total as f64 / secs
        );

        println!("\nR3  a DAG built before start, edited while it runs");
        let count = |kind: &str| self.built.nodes.iter().filter(|n| n.kind == kind).count();
        println!(
            "    built       {} nodes ({} inlets, {} merge, {} sync, {} async, {} device, {} outlet), {} queues, type-checked at compile time",
            self.built.nodes.len(),
            count("inlet"),
            count("merge"),
            count("sync"),
            count("async"),
            count("device"),
            count("outlet"),
            self.built.queues.len()
        );
        println!(
            "    edited      {} nodes, {} queues after the edits",
            self.edited.nodes.len(),
            self.edited.queues.len()
        );
        let (from, to) = self.mark_range();
        println!("    edit                                              switch_seq    latency");
        let row = |what: &str, e: &EditRecord, note: String| {
            println!(
                "      {what:<48}{:>10} {:>8.1} us{note}",
                e.switch_seq,
                us(e.latency)
            )
        };
        row(
            "insert Mark at SeqCheck's subscription",
            &self.mark_insert,
            String::new(),
        );
        row(
            "attach RateMeter to q as a lossy tap",
            &self.tap_attach,
            String::new(),
        );
        row(
            "insert_async Compress before Mark, on \"io\"",
            &self.zip_insert,
            String::new(),
        );
        row(
            "remove(Drain) Mark",
            &self.mark_remove,
            format!("  (in Compress's queue: sequence {to})"),
        );
        row(
            "remove_async(Drain) Compress",
            &self.zip_remove,
            String::new(),
        );
        println!(
            "    SeqCheck    {} blocks, {} order violations, {} CRC errors, across all five edits",
            self.check.blocks, self.check.violations, self.check.crc_errors
        );
        println!(
            "    Mark        saw {} blocks, sequence {}..={}: exactly [{from}, {to})",
            self.mark.blocks,
            self.mark.first.map_or("-".into(), |v| v.to_string()),
            self.mark.last.map_or("-".into(), |v| v.to_string()),
        );
        println!(
            "    Compress    saw {} blocks from sequence {}: exactly [{}, {}); estimated ratio {:.1}:1",
            self.zip.blocks,
            self.zip.first.map_or("-".into(), |v| v.to_string()),
            self.zip_insert.switch_seq,
            self.zip_remove.switch_seq,
            self.zip.ratio()
        );

        println!("\nR4  backends");
        println!("    placement   {}", placement(&self.built));
        println!(
            "                runtime: Compress on \"io\" (insert_async), RateMeter on \"default\" (attach); producers: a std::thread and a tokio task"
        );
        let f = &self.fpga;
        println!(
            "    SimFpga     Device + BlockAlloc outside the crate: {} jobs ({:.1} blocks/job), {} doorbells, engine pass {:.1} GB/s, {} bounces (BYOB: zero-copy), {} ownership violations, {} buffers left on the card",
            f.jobs,
            f.blocks as f64 / f.jobs.max(1) as f64,
            f.doorbells,
            f.bytes as f64 / f.busy.as_secs_f64().max(1e-9) / 1e9,
            f.bounces,
            f.ownership_violations,
            self.stuck_tags
        );
        println!(
            "    outlet      {} blocks, every byte XOR-verified against its producer, in sequence order",
            self.out.received
        );
    }
}

/// Which executor runs which pipe, as the graph was built.
fn placement(t: &Topology) -> String {
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for n in &t.nodes {
        let Some(exec) = &n.executor else { continue };
        let pipe = t
            .nodes
            .iter()
            .filter(|m| m.segment == n.segment)
            .map(|m| m.name.as_str())
            .collect::<Vec<_>>();
        if pipe.first() != Some(&n.name.as_str()) {
            continue; // listed with its segment's first node
        }
        let entry = format!("[{}]", pipe.join(" => "));
        match groups.iter_mut().find(|(e, _)| e == exec) {
            Some((_, pipes)) => pipes.push(entry),
            None => groups.push((exec.clone(), vec![entry])),
        }
    }
    groups
        .iter()
        .map(|(exec, pipes)| format!("{exec:?}: {}", pipes.join(" ")))
        .collect::<Vec<_>>()
        .join("; ")
}

// ===================================================================================== the run

/// Builds the graph, runs it with both producers and the edit script, and collects the
/// evidence. Errors if the graph, an edit, a producer or the drain failed; the checks
/// themselves are [`Evidence::check`].
pub fn run(cfg: &DemoConfig) -> Result<Evidence, DynError> {
    if !cfg.block_size.is_multiple_of(8) || cfg.block_size < MIN_BLOCK {
        return Err(format!("--blocksize must be a multiple of 8, at least {MIN_BLOCK}").into());
    }
    if cfg.blocks < 10 {
        return Err("--blocks must be at least 10".into());
    }
    let n = cfg.blocks;
    let total = 2 * n;
    // Each producer holds its last tenth back until the edit script is done, so the edits
    // always land while the graph runs, even on a loaded machine (normally they are done
    // halfway through and nobody waits). The milestones that trigger the edits count only
    // blocks pushed before that, so they are always reached.
    let held = n / 10;
    let before = 2 * (n - held);
    let at = |fraction: u64| before * fraction / 100 / 16 * 16;
    let milestones = [at(10), at(20), at(30), at(50), at(70)];

    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.tokio_workers)
        .thread_name("demo-tokio")
        .enable_all()
        .build()?;

    // R4: three backends. Threads is the default executor; Tokio plugs in as "io"; the card
    // is a Device and a BlockAlloc.
    let mut rt = Runtime::new();
    rt.register("io", Tokio::new(tokio_rt.handle().clone()).budget(128));
    let io = rt.get("io").expect("registered above");
    let mut fpga_cfg = cfg.fpga.clone();
    fpga_cfg.block = cfg.block_size;
    let fpga = SimFpga::open(fpga_cfg);

    // R3a: the DAG, built and type-checked before anything runs.
    let mut g = Graph::new();
    let sync_in = g.inlet_with_pool(fpga.h2d_pool()); // R1: driven by a std::thread
    let async_in = g.inlet_with_pool(fpga.h2d_pool()); // R1: driven by a tokio task
    let qa = g.queue(sync_in, Queue::bytes(cfg.in_bytes));
    let qb = g.queue(async_in, Queue::bytes(cfg.in_bytes));
    let merged = g.merge(&[qa, qb]);
    let stamp = g.add(Stamp::default()); // owned delivery from the merge: no copy
    let crc = g.add(Crc32::default());
    g.connect(merged, stamp);
    g.connect(stamp, crc); // fused: no queue, no lock per stage
    let q = g.queue(crc, Queue::bytes(cfg.q_bytes)); // R2: a byte high-water mark
    let check = g.add(SeqCheck::default());
    let e_check = g.subscribe(q, check);
    let net = g.add_async(SlowNet::new(cfg.net_gbps)); // R1: async, tokio timer
    g.subscribe(q, net); // R2: the slowest subscriber paces both producers
    g.place(net, "io");
    let xor = g.add_device(fpga.xor_stage(KEY)); // R4: at most `window` jobs on the card
    g.subscribe(q, xor);
    let back = g.queue(xor, Queue::blocks(64));
    let out = g.outlet(back);
    g.name(sync_in, "sync_in")
        .name(async_in, "async_in")
        .name(merged, "merge")
        .name(stamp, "Stamp")
        .name(crc, "Crc32")
        .name(check, "SeqCheck")
        .name(net, "SlowNet")
        .name(xor, "SimFpga.xor");

    let mut running = g.start(&rt)?;
    let handle = running.handle();
    let built = handle.describe();
    let tx = running.inlet(sync_in);
    let atx = running.inlet(async_in);
    let outlet = running.outlet(out);

    let (gate_tx, gate) = watch::channel(false);
    let (progress_tx, progress) = watch::channel(0u64);
    let t0 = Instant::now();

    // R1 + R2: a sync and an async producer. Both fill blocks lent by the card (BYOB) and are
    // throttled by its credits and by the queues.
    let producer = {
        let (fpga, gate) = (fpga.clone(), gate.clone());
        thread::Builder::new()
            .name("sync-producer".into())
            .spawn(move || sync_producer(tx, fpga, n, held, gate))?
    };
    let async_producer = tokio_rt.spawn(async_producer(atx, fpga.clone(), n, held, gate));

    // R1: drain the device's output from a thread or from a task.
    let drain = if cfg.async_drive {
        Drain::Task(tokio_rt.spawn(drain_async(outlet, progress_tx)))
    } else {
        Drain::Thread(
            thread::Builder::new()
                .name("drain".into())
                .spawn(move || drain_blocking(outlet, progress_tx))?,
        )
    };

    // R3b: edit the running graph.
    let plan = EditPlan {
        e_check,
        q,
        io,
        tap: TeePolicy::Lossy {
            capacity: Hwm::Bytes(cfg.tap_bytes),
        },
        meter_work: cfg.meter_work,
        zip_queue: Queue::bytes(cfg.in_bytes),
        milestones,
    };
    let edits = if cfg.async_drive {
        tokio_rt.block_on(edit_async(&handle, &plan, progress))
    } else {
        edit_blocking(&handle, &plan, progress)
    };
    // Whatever happened, the producers may now send their last blocks and close.
    gate_tx.send_replace(true);

    let out_check = match drain {
        Drain::Task(t) => tokio_rt
            .block_on(t)
            .map_err(|e| format!("drain task: {e}"))?,
        Drain::Thread(t) => t.join().map_err(|_| "the drain thread panicked")?,
    };
    let sync_result = producer.join();
    let async_result = tokio_rt.block_on(async_producer);
    let edited = handle.describe();
    // A handle keeps the graph's topology, and with it the blocks still in queue slots (pool
    // credits), until it drops.
    drop(handle);
    let report = if cfg.async_drive {
        tokio_rt.block_on(async move { running.await })
    } else {
        running.wait()
    };
    let elapsed = t0.elapsed();
    let mut report = report.map_err(|e| format!("the graph failed: {e}"))?;
    let edits = edits.map_err(|e| format!("an edit failed: {e}"))?;
    let ps = sync_result
        .map_err(|_| "the sync producer panicked")?
        .map_err(|e| format!("the sync producer failed: {e}"))?;
    let pa = async_result
        .map_err(|e| format!("the async producer task: {e}"))?
        .map_err(|e| format!("the async producer failed: {e}"))?;

    let stats = |q: QueueRef<Buf>| report.queue(q).unwrap_or_default();
    let (q_stats, qa_stats, qb_stats, back_stats) = (stats(q), stats(qa), stats(qb), stats(back));
    let tap = report
        .edge(&edits.tap.value)
        .ok_or("no counts for the tap")?;
    let device = report.device(&xor).unwrap_or_default();
    let missing = |what: &str| format!("{what} is missing from the report");
    let stamp = report.take(stamp).ok_or_else(|| missing("Stamp"))?;
    let crc = report.take(crc).ok_or_else(|| missing("Crc32"))?;
    let check = report.take(check).ok_or_else(|| missing("SeqCheck"))?;
    let net = report.take_async(net).ok_or_else(|| missing("SlowNet"))?;
    let meter = report
        .take(edits.meter)
        .ok_or_else(|| missing("RateMeter"))?;
    // Dropping the device stops its engine thread; dropping the report releases what it held.
    drop(report.take_device(xor));
    drop(report);
    let stuck_tags = fpga.audit();

    Ok(Evidence {
        cfg: cfg.clone(),
        total,
        elapsed,
        producers: [ps, pa],
        out: out_check,
        stamp,
        crc,
        check,
        net,
        mark_insert: EditRecord::from(&edits.mark),
        tap_attach: EditRecord::from(&edits.tap),
        zip_insert: EditRecord::from(&edits.zip),
        mark_remove: EditRecord::from(&edits.mark_done),
        zip_remove: EditRecord::from(&edits.zip_done),
        mark: edits.mark_done.value,
        meter,
        zip: edits.zip_done.value,
        tap,
        q: q_stats,
        qa: qa_stats,
        qb: qb_stats,
        back: back_stats,
        device,
        fpga: fpga.stats(),
        stuck_tags,
        h2d: fpga.h2d_pool().stats(),
        d2h: fpga.d2h_pool().stats(),
        built,
        edited,
    })
}

enum Drain {
    Thread(thread::JoinHandle<OutputCheck>),
    Task(tokio::task::JoinHandle<OutputCheck>),
}

/// The thread producer: blocking allocation and push.
fn sync_producer(
    mut tx: Inlet<Buf>,
    fpga: SimFpga,
    n: u64,
    held: u64,
    mut gate: watch::Receiver<bool>,
) -> Result<ProducerReport, FlowError> {
    let t0 = Instant::now();
    let mut gate_wait = Duration::ZERO;
    for i in 0..n {
        if i == n - held {
            tx.flush(); // everything pushed so far reaches the outlet while we wait
            let t = Instant::now();
            let _ = futures::executor::block_on(gate.wait_for(|&open| open));
            gate_wait = t.elapsed();
        }
        let mut b = tx.alloc_blocking()?; // R2: waits for a DMA credit
        fpga.audit_alloc(&b);
        fill(b.as_words_mut(), 0, i);
        tx.push_shared(b.freeze()).map_err(|e| e.reason)?; // R2: waits while downstream is full
    }
    tx.close()?;
    Ok(ProducerReport {
        blocks: n,
        elapsed: t0.elapsed() - gate_wait,
        gate_wait,
    })
}

/// The tokio producer: async allocation and send.
async fn async_producer(
    mut tx: Inlet<Buf>,
    fpga: SimFpga,
    n: u64,
    held: u64,
    mut gate: watch::Receiver<bool>,
) -> Result<ProducerReport, FlowError> {
    let t0 = Instant::now();
    let mut gate_wait = Duration::ZERO;
    for i in 0..n {
        if i == n - held {
            tx.flush();
            let t = Instant::now();
            let _ = gate.wait_for(|&open| open).await;
            gate_wait = t.elapsed();
        }
        let mut b = tx.alloc_async().await?; // R2: awaits a DMA credit
        fpga.audit_alloc(&b);
        fill(b.as_words_mut(), 1, i);
        tx.send_shared(b.freeze()).await.map_err(|e| e.reason)?; // R2: awaits room
    }
    tx.close_async().await?;
    Ok(ProducerReport {
        blocks: n,
        elapsed: t0.elapsed() - gate_wait,
        gate_wait,
    })
}

fn drain_blocking(mut outlet: Outlet<Buf>, progress: watch::Sender<u64>) -> OutputCheck {
    let mut c = OutputCheck::default();
    loop {
        match outlet.recv() {
            Ok(b) => {
                c.check(&b);
                if c.received % 16 == 0 {
                    progress.send_replace(c.received);
                }
            }
            Err(FlowError::Closed) => break,
            Err(e) => {
                c.error = Some(e.to_string());
                break;
            }
        }
    }
    progress.send_replace(c.received);
    c
}

async fn drain_async(mut outlet: Outlet<Buf>, progress: watch::Sender<u64>) -> OutputCheck {
    let mut c = OutputCheck::default();
    while let Some(r) = outlet.next().await {
        match r {
            Ok(b) => {
                c.check(&b);
                if c.received % 16 == 0 {
                    progress.send_replace(c.received);
                }
            }
            Err(e) => {
                c.error = Some(e.to_string());
                break;
            }
        }
    }
    progress.send_replace(c.received);
    c
}

// ===================================================================================== edits

struct EditPlan {
    e_check: EdgeRef<Buf>,
    q: QueueRef<Buf>,
    io: ExecRef,
    tap: TeePolicy,
    meter_work: Duration,
    zip_queue: Queue,
    /// Outlet progress (blocks received) at which each edit starts.
    milestones: [u64; 5],
}

struct EditLog {
    mark: Applied<NodeRef<Mark>>,
    tap: Applied<EdgeRef<Buf>>,
    meter: NodeRef<RateMeter>,
    zip: Applied<AsyncRef<Compress>>,
    mark_done: Applied<Mark>,
    zip_done: Applied<Compress>,
}

/// The fragment attached as a tap: its entry feeds a RateMeter.
fn meter_fragment(work: Duration) -> (Fragment<Buf>, NodeRef<RateMeter>) {
    let mut f = Fragment::<Buf>::new();
    let entry = f.entry();
    let meter = f.add(RateMeter::new(work));
    f.connect(entry, meter);
    f.name(meter, "RateMeter");
    (f, meter)
}

const OUTLET_ENDED: &str = "the outlet ended before the edits were done";

/// The edit script, blocking: each edit waits with `Edit::wait`.
fn edit_blocking(
    h: &GraphHandle,
    plan: &EditPlan,
    progress: watch::Receiver<u64>,
) -> Result<EditLog, DynError> {
    let reached = |n: u64| -> Result<(), DynError> {
        futures::executor::block_on(progress.clone().wait_for(|&p| p >= n))
            .map(|_| ())
            .map_err(|_| OUTLET_ENDED.into())
    };
    reached(plan.milestones[0])?;
    // A consumer-side splice: Mark goes in at the head of SeqCheck's pipe.
    let mark = h.insert(&plan.e_check, Mark::default()).wait()?;
    reached(plan.milestones[1])?;
    // A lossy tap on q: never slows q's producer, counts what it drops.
    let (f, meter) = meter_fragment(plan.meter_work);
    let tap = h.attach(&plan.q, f, plan.tap).wait()?;
    reached(plan.milestones[2])?;
    // A cursor handoff: Compress takes over the subscription (q -> Mark since the insert) on
    // "io" and feeds Mark through a new queue.
    let zip = h
        .insert_async(&plan.e_check, Compress::default(), plan.zip_queue, &plan.io)
        .wait()?;
    reached(plan.milestones[3])?;
    // Mark leaves; SeqCheck reads Compress's queue directly again.
    let mark_done = h.remove(&mark.value, Removal::Drain).wait()?;
    reached(plan.milestones[4])?;
    // A handback: Compress finishes what it holds and gives SeqCheck its subscription to q
    // back. This edit completes later, when Compress's pipe has handed it back.
    let zip_done = h.remove_async(&zip.value, Removal::Drain).wait()?;
    Ok(EditLog {
        mark,
        tap,
        meter,
        zip,
        mark_done,
        zip_done,
    })
}

/// The edit script, async: each edit is awaited.
async fn edit_async(
    h: &GraphHandle,
    plan: &EditPlan,
    mut progress: watch::Receiver<u64>,
) -> Result<EditLog, DynError> {
    async fn reached(progress: &mut watch::Receiver<u64>, n: u64) -> Result<(), DynError> {
        progress
            .wait_for(|&p| p >= n)
            .await
            .map(|_| ())
            .map_err(|_| OUTLET_ENDED.into())
    }
    reached(&mut progress, plan.milestones[0]).await?;
    let mark = h.insert(&plan.e_check, Mark::default()).await?;
    reached(&mut progress, plan.milestones[1]).await?;
    let (f, meter) = meter_fragment(plan.meter_work);
    let tap = h.attach(&plan.q, f, plan.tap).await?;
    reached(&mut progress, plan.milestones[2]).await?;
    let zip = h
        .insert_async(&plan.e_check, Compress::default(), plan.zip_queue, &plan.io)
        .await?;
    reached(&mut progress, plan.milestones[3]).await?;
    let mark_done = h.remove(&mark.value, Removal::Drain).await?;
    reached(&mut progress, plan.milestones[4]).await?;
    // Completes later: this `.await` really suspends until Compress's pipe hands back.
    let zip_done = h.remove_async(&zip.value, Removal::Drain).await?;
    Ok(EditLog {
        mark,
        tap,
        meter,
        zip,
        mark_done,
        zip_done,
    })
}

// ===================================================================================== main

/// The four flowgraph requirements in one running graph (see the file's docs).
#[derive(Parser, Debug)]
struct Args {
    /// Drain the outlet with `next().await`, `.await` the edits and the graph (default:
    /// `recv()`, `wait()`, `wait()`).
    #[arg(long)]
    async_drive: bool,
    /// Blocks each producer sends (the graph carries twice as many).
    #[arg(long, default_value_t = 200_000)]
    blocks: u64,
    /// Bytes per block (a multiple of 8).
    #[arg(long, default_value_t = 16384)]
    blocksize: usize,
    /// SlowNet's link rate in GB/s.
    #[arg(long, default_value_t = 4.0)]
    net_gbps: f64,
    /// The card's latency in microseconds.
    #[arg(long, default_value_t = 5)]
    latency_us: u64,
    /// The card's bandwidth in GB/s (0: as fast as the simulator's data pass).
    #[arg(long, default_value_t = 10.0)]
    fpga_gbps: f64,
    /// Print the topology before and after the edits.
    #[arg(long)]
    topology: bool,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let mut cfg = DemoConfig::new(args.blocks, args.blocksize);
    cfg.async_drive = args.async_drive;
    cfg.net_gbps = args.net_gbps;
    cfg.fpga.latency = Duration::from_micros(args.latency_us);
    cfg.fpga.gbps = args.fpga_gbps;
    cfg.size_pools();
    let ev = match run(&cfg) {
        Ok(ev) => ev,
        Err(e) => {
            eprintln!("flow_demo failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    if args.topology {
        println!("topology as built:\n{}", ev.built);
        println!("topology after the edits:\n{}", ev.edited);
    }
    ev.print();
    let failed = ev.check();
    if failed.is_empty() {
        println!("\nall checks passed");
        ExitCode::SUCCESS
    } else {
        for f in &failed {
            eprintln!("CHECK FAILED: {f}");
        }
        ExitCode::FAILURE
    }
}
