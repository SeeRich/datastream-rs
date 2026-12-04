//! A simulated FPGA card: DMA memory behind an IOMMU, a DMA engine with a descriptor window, a
//! latency and a bandwidth, and an XOR kernel. It plugs into a flowgraph as a [`Device`] (the
//! [`XorStage`]) plus a [`BlockAlloc`] (its DMA memory), and it is written only against
//! `datastream_rs`'s public API, the way a device vendor would write it outside the crate
//! (requirement R4). It ports the essentials of experiment E6's `SimFpga`
//! (`experiments/e6_device_backend.rs`).
//!
//! ```text
//!   host (the device stage's pipe)                      card (one engine thread per XorStage)
//!   poll_ready: descriptor slot + D2H output credit     ┌──────────────────────────────────────┐
//!   submit:     input (by bus address) + output   ───▶  │ descriptor ring (at most `window`)    │
//!               into the open job (scatter-gather)      │ job k completes at                    │
//!   flush:      doorbell (rings every closed job)       │   max(doorbell_k + latency,           │
//!   poll_complete: retire what the card completed ◀───  │       end_{k-1} + bytes / bandwidth)  │
//!   quiesce:    abort, wait until the card stops        │ data pass: out = in ^ key (via IOMMU) │
//!                                                       └──────────────────────────────────────┘
//! ```
//!
//! - **DMA memory.** [`DmaAlloc`] maps every pool block into the card's IOMMU: a block's
//!   [`Buf::dma_addr`] is a bus address that only the card can translate. The H2D pool is lent
//!   to producers ([`SimFpga::h2d_pool`], "bring your own buffer"), so inputs reach the card
//!   without a copy; an input in host memory is copied into a staging buffer first (a bounce,
//!   counted in [`FpgaStats::bounces`]). Outputs are written into D2H pool blocks, one reserved
//!   per input in `poll_ready` (the output credit).
//! - **Ownership checks.** Every mapped buffer has an owner tag: host or card. `submit` hands a
//!   job's buffers to the card, the engine checks the tags at the start and at the end of each
//!   job, completion hands them back, and [`SimFpga::audit_alloc`] (called by producers on each
//!   block they allocate) checks that the pool never hands out a buffer the card still owns.
//!   Any mismatch counts in [`FpgaStats::ownership_violations`]. The device keeps no reference
//!   to its input blocks: it relies on the framework's device stage to hold each one until its
//!   completion (and to quiesce before releasing them), which is exactly what these checks
//!   catch if it does not. [`Inject`] breaks the glue on purpose, to show the checks work.
//! - **Quiesce.** On an abnormal end the stage calls `poll_quiesce` (or `quiesce`): the card
//!   cancels the jobs it has not started and finishes the one it is running, and only then
//!   does the host take its buffers back.

use std::alloc::{self, Layout};
use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicU8, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use atomic_waker::AtomicWaker;
use datastream_rs::flow::{
    is_probe, BlockAlloc, BlockPool, Buf, Device, MemKind, RawMem, Reason, SharedBlock,
    WritableBlock,
};

// ===================================================================================== config

/// The card's geometry and timing.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// Descriptor slots: the most jobs on the card at once.
    pub window: usize,
    /// Blocks per job (scatter-gather): E6 needed 32 KiB or more per job to approach the
    /// card's bandwidth.
    pub blocks_per_job: usize,
    /// Doorbell to completion, at least.
    pub latency: Duration,
    /// The card's bandwidth in GB/s; 0 means as fast as the simulator's data pass runs.
    pub gbps: f64,
    /// Blocks in the H2D pool lent to producers.
    pub h2d_bufs: usize,
    /// Blocks in the D2H pool the card writes its outputs into.
    pub d2h_bufs: usize,
    /// Staging buffers for inputs that arrive in host memory (bounces).
    pub staging_bufs: usize,
    /// Bytes per DMA buffer.
    pub block: usize,
    /// How long the device stage polls before it parks while jobs are in flight.
    pub spin: Duration,
    /// A deliberate bug, to check that the ownership checks catch it.
    pub inject: Inject,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            window: 8,
            blocks_per_job: 2,
            latency: Duration::from_micros(5),
            gbps: 10.0,
            h2d_bufs: 64,
            d2h_bufs: 32,
            staging_bufs: 8,
            block: 16 << 10,
            spin: Duration::from_micros(20),
            inject: Inject::None,
        }
    }
}

/// Bugs the glue can be told to have (checker self-tests). Neither causes a data race: the
/// framework still holds every block; only the owner tags lie.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inject {
    /// No bug.
    None,
    /// `submit` gives the input buffer back to the host at once, as a driver that forgot the
    /// card still reads it would: the engine finds a host-owned buffer in its job.
    ReleaseAtSubmit,
    /// Completion does not take input buffers back from the card, as a driver that leaks
    /// them would: the pool later hands out a buffer the card still owns.
    KeepAtRetire,
}

// ===================================================================================== IOMMU

/// Bus addresses: `(slot + 1) << 32`, plus an offset into the mapping. Bus address 0 is never
/// valid.
const BUS_SHIFT: u32 = 32;
const OFFSET_MASK: u64 = (1 << BUS_SHIFT) - 1;
/// DMA buffers are page aligned, as DMA engines expect.
const PAGE: usize = 4096;

const HOST: u8 = 0;
const CARD: u8 = 1;

/// One IOMMU mapping: where the CPU sees the buffer, its size, and who owns it.
struct IoSlot {
    cpu: AtomicPtr<u8>,
    bytes: AtomicUsize,
    owner: AtomicU8,
}

/// The card's address translation. Mappings are made when a pool is built and never reused.
struct Iommu {
    slots: Box<[IoSlot]>,
    next: AtomicUsize,
}

impl Iommu {
    fn new(capacity: usize) -> Self {
        Self {
            slots: (0..capacity)
                .map(|_| IoSlot {
                    cpu: AtomicPtr::new(std::ptr::null_mut()),
                    bytes: AtomicUsize::new(0),
                    owner: AtomicU8::new(HOST),
                })
                .collect(),
            next: AtomicUsize::new(0),
        }
    }

    fn layout(bytes: usize) -> Option<Layout> {
        Layout::from_size_align(bytes.max(1), PAGE).ok()
    }

    /// Allocates and maps a buffer.
    fn map(&self, bytes: usize) -> Option<RawMem> {
        let idx = self.next.fetch_add(1, Relaxed);
        let slot = self.slots.get(idx)?;
        let layout = Self::layout(bytes)?;
        // SAFETY: the layout has a non-zero size.
        let ptr = NonNull::new(unsafe { alloc::alloc(layout) })?;
        slot.bytes.store(bytes, Relaxed);
        slot.owner.store(HOST, Relaxed);
        slot.cpu.store(ptr.as_ptr(), Release);
        Some(RawMem {
            ptr,
            dma_addr: Some(((idx as u64) + 1) << BUS_SHIFT),
        })
    }

    /// The mapping a bus address falls in, if it is one of this card's.
    fn slot(&self, bus: u64) -> Option<&IoSlot> {
        let idx = usize::try_from((bus >> BUS_SHIFT).checked_sub(1)?).ok()?;
        let slot = self.slots.get(idx)?;
        (!slot.cpu.load(Acquire).is_null()).then_some(slot)
    }

    /// True if `len` bytes at `bus` are mapped on this card.
    fn covers(&self, bus: u64, len: usize) -> bool {
        self.translate(bus, len).is_some()
    }

    /// The CPU address of `len` bytes at bus address `bus`.
    fn translate(&self, bus: u64, len: usize) -> Option<*mut u8> {
        let slot = self.slot(bus)?;
        let offset = (bus & OFFSET_MASK) as usize;
        if offset.checked_add(len)? > slot.bytes.load(Relaxed) {
            return None;
        }
        // SAFETY: `offset + len` is within the mapping, so the result stays inside the one
        // allocation the slot's pointer came from.
        Some(unsafe { slot.cpu.load(Acquire).add(offset) })
    }
}

/// The card's DMA memory: page-aligned host memory mapped into its IOMMU. Each pool block gets
/// a bus address ([`Buf::dma_addr`]) and an owner tag.
pub struct DmaAlloc {
    card: Arc<Card>,
}

// SAFETY: `alloc(bytes)` returns a fresh allocation of `bytes` bytes (page aligned, so at least
// 8-byte aligned) that nothing else uses, or `None`; it stays valid until `free` is called with
// the same memory and size, which deallocates it with the layout it was allocated with. The
// card itself reads and writes a buffer only while the buffer's owner tag says the card owns
// it, which the pool's `Buf` owner hands over through `submit` (see `XorStage`).
unsafe impl BlockAlloc for DmaAlloc {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        self.card.iommu.map(bytes)
    }

    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        if let Some(slot) = mem.dma_addr.and_then(|bus| self.card.iommu.slot(bus)) {
            slot.cpu.store(std::ptr::null_mut(), Release);
        }
        let layout = Iommu::layout(bytes).expect("mapped with this layout");
        // SAFETY: the caller passes memory from `alloc(bytes)`, which allocated it with this
        // layout, and does not use it afterwards.
        unsafe { alloc::dealloc(mem.ptr.as_ptr(), layout) }
    }

    fn kind(&self) -> MemKind {
        MemKind::HostDma
    }
}

// ===================================================================================== the card

/// What the card counted (see [`SimFpga::stats`]).
#[derive(Clone, Debug, Default)]
pub struct FpgaStats {
    /// Jobs the engine ran.
    pub jobs: u64,
    /// Jobs cancelled by a quiesce before the engine touched them.
    pub cancelled: u64,
    /// Blocks submitted.
    pub blocks: u64,
    /// Doorbells rung.
    pub doorbells: u64,
    /// Inputs that were not in card memory and were copied into a staging buffer.
    pub bounces: u64,
    /// Most jobs on the card at once (rung, not yet completed): never above the window.
    pub max_in_flight: u64,
    /// Ownership violations seen by the engine, by completion, by `audit_alloc`, by `audit`.
    pub ownership_violations: u64,
    /// Quiesces (abnormal ends).
    pub quiesces: u64,
    /// Jobs on the card when the last quiesce began.
    pub on_card_at_quiesce: u64,
    /// Free H2D credits when the last quiesce ended, before the stage let go of anything:
    /// inputs the stage still held (as it must, until the card stopped) were not among them.
    pub h2d_free_at_quiesce: u64,
    /// Times `poll_ready` started waiting for a descriptor slot (the window was full).
    pub slot_waits: u64,
    /// Times `poll_ready` started waiting for an output credit (the D2H pool was empty).
    pub d2h_waits: u64,
    /// Bytes the engine read.
    pub bytes: u64,
    /// Time the engine spent in data passes.
    pub busy: Duration,
    /// Total lateness of completions against the timing model.
    pub late: Duration,
    /// The first few violations, described.
    pub log: Vec<String>,
}

#[derive(Default)]
struct Counters {
    jobs: AtomicU64,
    cancelled: AtomicU64,
    blocks: AtomicU64,
    doorbells: AtomicU64,
    bounces: AtomicU64,
    max_in_flight: AtomicU64,
    violations: AtomicU64,
    quiesces: AtomicU64,
    on_card_at_quiesce: AtomicU64,
    h2d_free_at_quiesce: AtomicU64,
    slot_waits: AtomicU64,
    d2h_waits: AtomicU64,
    bytes: AtomicU64,
    busy_ns: AtomicU64,
    late_ns: AtomicU64,
}

/// What the host side, the engines and the DMA allocator share.
struct Card {
    iommu: Iommu,
    counters: Counters,
    log: Mutex<Vec<String>>,
    /// Test hook: while set, engines start no new job (but still cancel on a quiesce).
    hold: AtomicBool,
}

impl Card {
    fn violation(&self, what: String) {
        self.counters.violations.fetch_add(1, Relaxed);
        let mut log = self.log.lock().unwrap();
        if log.len() < 8 {
            log.push(what);
        }
    }

    fn owner(&self, bus: u64) -> Option<&AtomicU8> {
        self.iommu.slot(bus).map(|s| &s.owner)
    }

    /// The host gives buffer `bus` to the card (submit).
    fn to_card(&self, bus: u64, what: &str) {
        match self.owner(bus) {
            Some(tag) => {
                if tag.compare_exchange(HOST, CARD, AcqRel, Acquire).is_err() {
                    self.violation(format!(
                        "{what} buffer {bus:#x} submitted while the card already owned it"
                    ));
                }
            }
            None => self.violation(format!("{what} buffer {bus:#x} is not card memory")),
        }
    }

    /// The card gives buffer `bus` back to the host (completion, quiesce).
    fn to_host(&self, bus: u64, what: &str) {
        match self.owner(bus) {
            Some(tag) => {
                if tag.compare_exchange(CARD, HOST, AcqRel, Acquire).is_err() {
                    self.violation(format!(
                        "{what} buffer {bus:#x} taken back from the card, which did not own it"
                    ));
                }
            }
            None => self.violation(format!("{what} buffer {bus:#x} unmapped while on the card")),
        }
    }

    /// The engine is about to touch (or has just touched) buffer `bus`.
    fn expect_card(&self, bus: u64, when: &str) {
        if self.owner(bus).map(|t| t.load(Acquire)) != Some(CARD) {
            self.violation(format!(
                "the card touched buffer {bus:#x} at job {when}, but the host owns it"
            ));
        }
    }
}

/// A simulated FPGA card: its DMA pools, its IOMMU and owner tags, and its statistics.
/// Cloning shares the card.
#[derive(Clone)]
pub struct SimFpga {
    card: Arc<Card>,
    cfg: SimConfig,
    h2d: BlockPool,
    d2h: BlockPool,
    staging: BlockPool,
}

impl SimFpga {
    /// Powers the card up: builds its pools (every block mapped into its IOMMU). Engines start
    /// with each [`xor_stage`](Self::xor_stage).
    pub fn open(cfg: SimConfig) -> Self {
        assert!(cfg.window > 0 && cfg.blocks_per_job > 0, "an empty card");
        let maps = cfg.h2d_bufs + cfg.d2h_bufs + cfg.staging_bufs;
        let card = Arc::new(Card {
            iommu: Iommu::new(maps),
            counters: Counters::default(),
            log: Mutex::new(Vec::new()),
            hold: AtomicBool::new(false),
        });
        let pool = |n: usize| {
            BlockPool::with_alloc(
                n.max(1),
                cfg.block,
                DmaAlloc {
                    card: Arc::clone(&card),
                },
            )
        };
        let (h2d, d2h, staging) = (
            pool(cfg.h2d_bufs),
            pool(cfg.d2h_bufs),
            pool(cfg.staging_bufs),
        );
        Self {
            card,
            cfg,
            h2d,
            d2h,
            staging,
        }
    }

    /// The pool producers fill their blocks in ("bring your own buffer"): its blocks are card
    /// memory, so they reach the card without a copy.
    pub fn h2d_pool(&self) -> BlockPool {
        self.h2d.clone()
    }

    /// The pool the card writes its outputs into.
    pub fn d2h_pool(&self) -> BlockPool {
        self.d2h.clone()
    }

    /// A device that XORs every byte of each block with `key`, on a DMA channel of its own (one
    /// engine thread).
    pub fn xor_stage(&self, key: u8) -> XorStage {
        XorStage::new(self, key)
    }

    /// Checks a block the pool just handed out: the card must not own it. Producers call it on
    /// every block they allocate (the check E6 did with an owner-tag hook inside the pool).
    pub fn audit_alloc(&self, buf: &Buf) {
        if let Some(bus) = buf.dma_addr() {
            if self.card.owner(bus).map(|t| t.load(Acquire)) == Some(CARD) {
                self.card.violation(format!(
                    "buffer {bus:#x} handed out by its pool while the card owned it"
                ));
            }
        }
    }

    /// Buffers the card still owns. Call it once nothing is in flight (every graph using the
    /// card has ended): each one counts as a violation (a leak).
    pub fn audit(&self) -> usize {
        let stuck = self
            .card
            .iommu
            .slots
            .iter()
            .filter(|s| !s.cpu.load(Acquire).is_null() && s.owner.load(Acquire) == CARD)
            .count();
        for _ in 0..stuck {
            self.card
                .violation("a buffer was still owned by the card after the end".into());
        }
        stuck
    }

    /// Test hook: while held, the card starts no new job (jobs pile up in the window).
    pub fn hold(&self, on: bool) {
        self.card.hold.store(on, SeqCst);
    }

    /// The card's geometry.
    pub fn config(&self) -> &SimConfig {
        &self.cfg
    }

    /// What the card has counted so far.
    pub fn stats(&self) -> FpgaStats {
        let c = &self.card.counters;
        FpgaStats {
            jobs: c.jobs.load(Relaxed),
            cancelled: c.cancelled.load(Relaxed),
            blocks: c.blocks.load(Relaxed),
            doorbells: c.doorbells.load(Relaxed),
            bounces: c.bounces.load(Relaxed),
            max_in_flight: c.max_in_flight.load(Relaxed),
            ownership_violations: c.violations.load(Relaxed),
            quiesces: c.quiesces.load(Relaxed),
            on_card_at_quiesce: c.on_card_at_quiesce.load(Relaxed),
            h2d_free_at_quiesce: c.h2d_free_at_quiesce.load(Relaxed),
            slot_waits: c.slot_waits.load(Relaxed),
            d2h_waits: c.d2h_waits.load(Relaxed),
            bytes: c.bytes.load(Relaxed),
            busy: Duration::from_nanos(c.busy_ns.load(Relaxed)),
            late: Duration::from_nanos(c.late_ns.load(Relaxed)),
            log: self.card.log.lock().unwrap().clone(),
        }
    }
}

// ===================================================================================== the engine

/// One scatter-gather entry of a job descriptor: bus addresses only.
#[derive(Clone, Copy)]
struct BlockDesc {
    src: u64,
    dst: u64,
    len: usize,
}

/// A rung job, as the card sees it.
struct JobDesc {
    blocks: Vec<BlockDesc>,
    bytes: usize,
    rung: Instant,
}

/// One DMA channel: the descriptor ring and the completion "interrupt".
struct Channel {
    /// Rung jobs the engine has not taken yet, oldest first. Never more than the window: the
    /// host rings a job only when its descriptor slot is free.
    ring: Mutex<VecDeque<JobDesc>>,
    /// Jobs rung.
    doorbell: AtomicU64,
    /// Jobs the engine finished or cancelled; it no longer touches their buffers.
    completed: AtomicU64,
    irq: AtomicWaker,
    abort: AtomicBool,
    exit: AtomicBool,
    /// The engine is parked (or about to park): the host unparks it when it rings.
    sleeping: AtomicBool,
}

#[derive(Clone, Copy)]
struct EngineCfg {
    latency: Duration,
    gbps: f64,
    key: u8,
}

/// The card's DMA engine for one channel: takes rung jobs in order, runs each (data pass, then
/// holds the completion until the timing model says it is done), and raises the interrupt.
fn engine_main(card: Arc<Card>, ch: Arc<Channel>, cfg: EngineCfg) {
    let mut done = 0u64;
    let mut prev_end: Option<Instant> = None;
    let mut idle_spins = 0u32;
    loop {
        if ch.exit.load(Acquire) {
            break;
        }
        let rung = ch.doorbell.load(Acquire);
        let held = card.hold.load(Acquire) && !ch.abort.load(Acquire);
        if done == rung || held {
            idle(&ch, done, &mut idle_spins);
            continue;
        }
        idle_spins = 0;
        let job = ch
            .ring
            .lock()
            .unwrap()
            .pop_front()
            .expect("a rung job is in the ring");
        if ch.abort.load(Acquire) {
            card.counters.cancelled.fetch_add(1, Relaxed);
        } else {
            run_job(&card, &ch, &job, cfg, &mut prev_end);
            card.counters.jobs.fetch_add(1, Relaxed);
        }
        done += 1;
        ch.completed.store(done, Release);
        ch.irq.wake();
    }
}

/// Spins a little, then parks until the host rings (or a short timeout, the backstop for the
/// hold and quiesce flags).
fn idle(ch: &Channel, done: u64, spins: &mut u32) {
    if *spins < 2000 {
        *spins += 1;
        std::hint::spin_loop();
        return;
    }
    // Dekker with `XorStage::ring`: the host stores the doorbell then loads `sleeping`; the
    // engine stores `sleeping` then loads the doorbell. With SeqCst on all four, one of them
    // sees the other, so a ring is never slept through.
    ch.sleeping.store(true, SeqCst);
    if ch.doorbell.load(SeqCst) == done && !ch.exit.load(SeqCst) {
        thread::park_timeout(Duration::from_micros(500));
    }
    ch.sleeping.store(false, Relaxed);
}

/// Waits until `t`; gives up early on a quiesce or exit.
fn wait_until(ch: &Channel, t: Instant) {
    while Instant::now() < t {
        if ch.abort.load(Relaxed) || ch.exit.load(Relaxed) {
            return;
        }
        std::hint::spin_loop();
    }
}

fn run_job(
    card: &Card,
    ch: &Channel,
    job: &JobDesc,
    cfg: EngineCfg,
    prev_end: &mut Option<Instant>,
) {
    let service = if cfg.gbps > 0.0 {
        Duration::from_secs_f64(job.bytes as f64 / (cfg.gbps * 1e9))
    } else {
        Duration::ZERO
    };
    // The card moves one job at a time at its bandwidth, and no job completes before its
    // latency has passed since its doorbell.
    let start = prev_end.map_or(job.rung, |p| p.max(job.rung));
    let due = (job.rung + cfg.latency).max(start + service);
    for b in &job.blocks {
        card.expect_card(b.src, "start");
        card.expect_card(b.dst, "start");
    }
    let t = Instant::now();
    for b in &job.blocks {
        let (Some(src), Some(dst)) = (
            card.iommu.translate(b.src, b.len),
            card.iommu.translate(b.dst, b.len),
        ) else {
            card.violation(format!("DMA fault: {:#x} -> {:#x}", b.src, b.dst));
            continue;
        };
        // SAFETY: both ranges lie inside live mappings (translated above). The host handed both
        // buffers to the card in `submit` and does not take them back before this job's
        // completion (the owner tags checked above and below catch it if it does): the input
        // stays alive and unwritten (the device stage keeps its block, which is shared and
        // read-only from then on), and nothing else touches the output, which the host only
        // reads after it sees `completed` pass this job (Release here, Acquire there). The
        // two ranges are different buffers, so they do not overlap.
        let (src, dst) = unsafe {
            (
                std::slice::from_raw_parts(src.cast_const(), b.len),
                std::slice::from_raw_parts_mut(dst, b.len),
            )
        };
        for (o, i) in dst.iter_mut().zip(src) {
            *o = *i ^ cfg.key;
        }
    }
    let pass = t.elapsed();
    card.counters
        .busy_ns
        .fetch_add(pass.as_nanos() as u64, Relaxed);
    card.counters.bytes.fetch_add(job.bytes as u64, Relaxed);
    wait_until(ch, due);
    let now = Instant::now();
    *prev_end = Some(due.max(now));
    card.counters.late_ns.fetch_add(
        now.saturating_duration_since(due).as_nanos() as u64,
        Relaxed,
    );
    for b in &job.blocks {
        card.expect_card(b.src, "end");
        card.expect_card(b.dst, "end");
    }
}

// ===================================================================================== the device

/// A job on the host side: its descriptors until it is rung, then the buffers the host must
/// keep for the card until it completes.
#[derive(Default)]
struct HostJob {
    desc: Vec<BlockDesc>,
    bytes: usize,
    /// Output buffers, handed to the stage at completion.
    outputs: Vec<WritableBlock<Buf>>,
    /// Bounce buffers holding copies of host-memory inputs.
    staging: Vec<WritableBlock<Buf>>,
    /// (input, output) bus addresses, for the owner tags.
    buses: Vec<(u64, u64)>,
}

/// The XOR kernel as a [`Device`]: what a flowgraph's device stage drives. Every input block
/// yields one output block, `in ^ key` byte by byte, in submission order.
pub struct XorStage {
    card: Arc<Card>,
    ch: Arc<Channel>,
    engine: Option<JoinHandle<()>>,
    window: u64,
    per_job: usize,
    spin: Duration,
    inject: Inject,
    /// The producers' pool (only watched: see `FpgaStats::h2d_free_at_quiesce`).
    h2d: BlockPool,
    d2h: BlockPool,
    staging: BlockPool,
    /// Reserved by `poll_ready` for the next input.
    out_credit: Option<WritableBlock<Buf>>,
    stage_credit: Option<WritableBlock<Buf>>,
    /// The job being filled.
    open: HostJob,
    /// Closed jobs not yet retired, oldest first: `retired..closed`, of which `retired..rung`
    /// are on the card.
    jobs: VecDeque<HostJob>,
    spare: Vec<HostJob>,
    /// Outputs of retired jobs, in order.
    ready: VecDeque<SharedBlock<Buf>>,
    closed: u64,
    rung: u64,
    retired: u64,
    aborting: bool,
    quiesced: bool,
    /// `poll_ready` is waiting for a descriptor slot / an output credit (counts episodes, not
    /// polls: a spinning stage polls many times per wait).
    waiting_slot: bool,
    waiting_d2h: bool,
}

impl XorStage {
    fn new(fpga: &SimFpga, key: u8) -> Self {
        let ch = Arc::new(Channel {
            ring: Mutex::new(VecDeque::with_capacity(fpga.cfg.window)),
            doorbell: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            irq: AtomicWaker::new(),
            abort: AtomicBool::new(false),
            exit: AtomicBool::new(false),
            sleeping: AtomicBool::new(false),
        });
        let cfg = EngineCfg {
            latency: fpga.cfg.latency,
            gbps: fpga.cfg.gbps,
            key,
        };
        let (card, chan) = (Arc::clone(&fpga.card), Arc::clone(&ch));
        let engine = thread::Builder::new()
            .name("simfpga-dma".into())
            .spawn(move || engine_main(card, chan, cfg))
            .expect("spawn the card's engine thread");
        Self {
            card: Arc::clone(&fpga.card),
            ch,
            engine: Some(engine),
            window: fpga.cfg.window as u64,
            per_job: fpga.cfg.blocks_per_job,
            spin: fpga.cfg.spin,
            inject: fpga.cfg.inject,
            h2d: fpga.h2d.clone(),
            d2h: fpga.d2h.clone(),
            staging: fpga.staging.clone(),
            out_credit: None,
            stage_credit: None,
            open: HostJob::default(),
            jobs: VecDeque::new(),
            spare: Vec::new(),
            ready: VecDeque::new(),
            closed: 0,
            rung: 0,
            retired: 0,
            aborting: false,
            quiesced: false,
            waiting_slot: false,
            waiting_d2h: false,
        }
    }

    /// The input's bus address if it is card memory (no copy needed).
    fn card_bus(&self, input: &Buf) -> Option<u64> {
        input
            .dma_addr()
            .filter(|&bus| self.card.iommu.covers(bus, input.len()))
    }

    fn close_job(&mut self) {
        let fresh = self.spare.pop().unwrap_or_default();
        self.jobs
            .push_back(std::mem::replace(&mut self.open, fresh));
        self.closed += 1;
    }

    /// Rings the doorbell for every closed job not yet on the card.
    fn ring(&mut self) {
        if self.rung == self.closed {
            return;
        }
        let now = Instant::now();
        let first = (self.rung - self.retired) as usize;
        {
            let mut ring = self.ch.ring.lock().unwrap();
            for job in self.jobs.range_mut(first..) {
                ring.push_back(JobDesc {
                    blocks: std::mem::take(&mut job.desc),
                    bytes: job.bytes,
                    rung: now,
                });
            }
        }
        self.rung = self.closed;
        self.ch.doorbell.store(self.rung, SeqCst);
        if self.ch.sleeping.load(SeqCst) {
            if let Some(engine) = &self.engine {
                engine.thread().unpark();
            }
        }
        let on_card = self.rung - self.ch.completed.load(Acquire);
        if on_card > self.window {
            self.card.violation(format!(
                "{on_card} jobs on a card with {} descriptor slots",
                self.window
            ));
        }
        let c = &self.card.counters;
        c.doorbells.fetch_add(1, Relaxed);
        c.max_in_flight.fetch_max(on_card, Relaxed);
    }

    /// Takes back every job the card completed; their outputs queue up for `poll_complete`.
    fn retire(&mut self) {
        let done = self.ch.completed.load(Acquire);
        while self.retired < done {
            let mut job = self.jobs.pop_front().expect("completion of an unknown job");
            for (src, dst) in job.buses.drain(..) {
                if self.inject != Inject::KeepAtRetire {
                    self.card.to_host(src, "input");
                }
                self.card.to_host(dst, "output");
            }
            // Bounce buffers go back to their pool (their tags were the inputs' above).
            job.staging.clear();
            self.ready
                .extend(job.outputs.drain(..).map(WritableBlock::freeze));
            job.bytes = 0;
            self.spare.push(job);
            self.retired += 1;
        }
    }

    /// Starts a quiesce: the engine cancels what it has not started.
    fn begin_quiesce(&mut self) {
        if !self.aborting {
            self.aborting = true;
            let on_card = self.rung - self.ch.completed.load(Acquire);
            self.card
                .counters
                .on_card_at_quiesce
                .store(on_card, Relaxed);
            self.ch.abort.store(true, SeqCst);
            if let Some(engine) = &self.engine {
                engine.thread().unpark();
            }
        }
    }

    /// Ends a quiesce once the card has stopped: every buffer it was given is the host's again.
    fn finish_quiesce(&mut self) {
        self.card
            .counters
            .h2d_free_at_quiesce
            .store(self.h2d.available() as u64, Relaxed);
        let open = std::mem::take(&mut self.open);
        for job in self.jobs.drain(..).chain(std::iter::once(open)) {
            for &(src, dst) in &job.buses {
                self.card.to_host(src, "input");
                self.card.to_host(dst, "output");
            }
            // Outputs and staging buffers go back to their pools here.
        }
        self.ready.clear();
        self.out_credit = None;
        self.stage_credit = None;
        self.retired = self.rung;
        self.closed = self.rung;
        self.quiesced = true;
        self.card.counters.quiesces.fetch_add(1, Relaxed);
    }

    fn card_stopped(&self) -> bool {
        self.ch.completed.load(Acquire) >= self.rung
    }
}

impl Device for XorStage {
    type In = Buf;
    type Out = Buf;

    fn window(&self) -> usize {
        self.window as usize
    }

    fn blocks_per_job(&self) -> usize {
        self.per_job
    }

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        next: &SharedBlock<Buf>,
    ) -> Poll<Result<(), Reason>> {
        if self.quiesced || self.aborting {
            return Poll::Ready(Err(Reason::msg("the card was quiesced")));
        }
        // A descriptor slot, when `next` opens a new job.
        if self.open.desc.is_empty() && self.closed - self.ch.completed.load(Acquire) >= self.window
        {
            if !std::mem::replace(&mut self.waiting_slot, true) {
                self.card.counters.slot_waits.fetch_add(1, Relaxed);
            }
            if is_probe(cx) {
                return Poll::Pending;
            }
            self.ch.irq.register(cx.waker());
            if self.closed - self.ch.completed.load(Acquire) >= self.window {
                return Poll::Pending;
            }
        }
        self.waiting_slot = false;
        // The output credit (a probe context registers nothing with the pool).
        if self.out_credit.is_none() {
            match self.d2h.poll_alloc(cx) {
                Poll::Ready(b) => {
                    self.out_credit = Some(b);
                    self.waiting_d2h = false;
                }
                Poll::Pending => {
                    if !std::mem::replace(&mut self.waiting_d2h, true) {
                        self.card.counters.d2h_waits.fetch_add(1, Relaxed);
                    }
                    return Poll::Pending;
                }
            }
        }
        // A staging buffer, only for an input in host memory (a per-input resource).
        if self.stage_credit.is_none() && self.card_bus(next).is_none() {
            match self.staging.poll_alloc(cx) {
                Poll::Ready(b) => self.stage_credit = Some(b),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }

    fn submit(&mut self, input: &SharedBlock<Buf>) -> Result<(), Reason> {
        let len = input.len();
        let mut out = self
            .out_credit
            .take()
            .ok_or_else(|| Reason::msg("submit without poll_ready"))?;
        if len > out.capacity() {
            return Err(Reason::msg(format!(
                "a {len}-byte block does not fit the card's {}-byte buffers",
                out.capacity()
            )));
        }
        out.set_len(len);
        let src = match self.card_bus(input) {
            Some(bus) => bus,
            None => {
                // Not card memory: bounce it through a staging buffer.
                let mut stage = self
                    .stage_credit
                    .take()
                    .ok_or_else(|| Reason::msg("no staging buffer reserved"))?;
                stage.set_len(len);
                stage.copy_from_slice(input);
                self.card.counters.bounces.fetch_add(1, Relaxed);
                let bus = stage.dma_addr().expect("staging buffers are card memory");
                self.open.staging.push(stage);
                bus
            }
        };
        let dst = out.dma_addr().expect("D2H buffers are card memory");
        self.card.to_card(src, "input");
        self.card.to_card(dst, "output");
        if self.inject == Inject::ReleaseAtSubmit {
            self.card.to_host(src, "input");
        }
        self.open.desc.push(BlockDesc { src, dst, len });
        self.open.buses.push((src, dst));
        self.open.bytes += len;
        self.open.outputs.push(out);
        self.card.counters.blocks.fetch_add(1, Relaxed);
        if self.open.desc.len() == self.per_job {
            self.close_job();
        }
        Ok(())
    }

    fn flush(&mut self) {
        if !self.open.desc.is_empty() {
            self.close_job();
        }
        self.ring();
    }

    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<Result<SharedBlock<Buf>, Reason>> {
        if self.ready.is_empty() {
            self.retire();
        }
        if let Some(b) = self.ready.pop_front() {
            return Poll::Ready(Ok(b));
        }
        if is_probe(cx) {
            return Poll::Pending;
        }
        self.ch.irq.register(cx.waker());
        self.retire();
        match self.ready.pop_front() {
            Some(b) => Poll::Ready(Ok(b)),
            None => Poll::Pending,
        }
    }

    fn quiesce(&mut self) {
        if self.quiesced {
            return;
        }
        self.begin_quiesce();
        let t0 = Instant::now();
        while !self.card_stopped() {
            // Panicking leaves the blocks in flight leaked (never released), which is safe.
            assert!(
                t0.elapsed() < Duration::from_secs(10),
                "the card did not stop"
            );
            thread::yield_now();
        }
        self.finish_quiesce();
    }

    fn poll_quiesce(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.quiesced {
            return Poll::Ready(());
        }
        self.begin_quiesce();
        if !self.card_stopped() {
            if !is_probe(cx) {
                self.ch.irq.register(cx.waker());
            }
            if !self.card_stopped() {
                return Poll::Pending;
            }
        }
        self.finish_quiesce();
        Poll::Ready(())
    }

    fn spin(&self) -> Duration {
        self.spin
    }

    fn name(&self) -> &'static str {
        "SimFpga::xor"
    }
}

impl Drop for XorStage {
    fn drop(&mut self) {
        // The card must stop touching the outputs this stage owns before they go back to
        // their pool.
        if !self.quiesced && !self.card_stopped() {
            self.quiesce();
        }
        self.ch.exit.store(true, SeqCst);
        if let Some(engine) = self.engine.take() {
            engine.thread().unpark();
            let _ = engine.join();
        }
    }
}
