//! Runtime edits under load (experiment E4's stress and latency modes, on the real
//! `datastream_rs::flow` API): checks that every edit is exact and measures how long edits take.
//!
//! ```text
//!  producer thread: inlet -> [inline segment: Ident x S (+ fused X) -> Stamp] -> queue E
//!      queue E (--depth blocks, --spare spare cursor slots)
//!        ├─ B: pipe, [(head X) Ident x S -> BCheck]        <- head edits, handoff
//!        ├─ C1..C(n-1): pipes, CCheck (every block)        (--consumers n in total)
//!        └─ tap: a fragment [entry -> TapCheck] attached to E and detached again
//! ```
//!
//! Blocks are `Vec<u64>` of `--blocksize` bytes: word 0 = sequence number (the push count),
//! word 1 = word 0 ^ K, word 2 = the block's position in E (written by `Stamp`). Edit kinds
//! (`--kinds`, each an edit and its inverse, one at a time from one editor thread):
//!
//! - `fused`: insert an X (which holds back 0..=`--hold` blocks) in the middle of the inline
//!   segment, then remove it with Drain or Discard. X must have seen exactly the sequence
//!   numbers from the insert's `switch_seq` to the removal's. A Discard drops what X held: the
//!   C checkers must miss exactly those sequence numbers and nothing else.
//! - `head`: the same at the head of B's pipe, by queue position. B must miss exactly the
//!   positions head Discards dropped.
//! - `tap`: attach a checking fragment to E, then detach it: it must have seen exactly the
//!   positions from the attach's `switch_seq` to the detach's.
//! - `handoff`: `insert_async` an async X before B, then `remove_async` it: X must have seen
//!   exactly its range of positions, and B every position.
//!
//! Every C must see every position of E in order; every block must pass the word-1 check.
//!
//! Modes: `stress` runs `--kinds` back to back (or at `--rate` edits/s) until each has
//! `--edits` edits (or `--seconds` passed); `latency` runs exactly one kind at `--rate`
//! (default 2000/s) and reports its p99 as `metric=`.
//!
//! Prints one line of `key=value` pairs: `violations=` (must be 0; the process exits 1
//! otherwise), `edits=`, per kind `<kind>_edits=` and the edit's and its inverse's latency
//! (`<kind>_p50_us= <kind>_p99_us= <kind>_max_us=`, `<kind>_undo_p50_us=` ...), and the
//! producer's throughput `mblk_s=`.
//!
//! Run with: `cargo run --release --features flow --example flow_edit_stress -- --mode stress`

// The library leaves the global allocator to the application.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};

use datastream_rs::flow::{
    AsyncEmitter, AsyncProcessor, EdgeRef, Emitter, Fragment, Graph, Input, NodeRef, Processor,
    Queue, Reason, Removal, Runtime, SharedBlock, TeePolicy,
};

type Blk = Vec<u64>;

const K: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    /// Every kind, as fast as possible (or at --rate): correctness under load.
    Stress,
    /// One kind at --rate: edit latency under load.
    Latency,
}

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_enum, default_value_t = Mode::Stress)]
    mode: Mode,
    /// Edit kinds: fused,head,tap,handoff, or all
    #[arg(long, default_value = "all")]
    kinds: String,
    /// Edits per kind (an edit and its inverse count as one). Default 10000 (stress), 1000
    /// (latency)
    #[arg(long)]
    edits: Option<u64>,
    /// Edits per second over all kinds; 0 = back to back. Default 0 (stress), 2000 (latency)
    #[arg(long)]
    rate: Option<f64>,
    /// Stop editing after this many seconds even if --edits is not reached
    #[arg(long)]
    seconds: Option<f64>,
    /// Block size in bytes (at least 24)
    #[arg(long, default_value_t = 4096)]
    blocksize: usize,
    /// Subscribers of E: B plus consumers-1 checkers (at least 2)
    #[arg(long, default_value_t = 4)]
    consumers: usize,
    /// E's high-water mark in blocks
    #[arg(long, default_value_t = 1024)]
    depth: usize,
    /// Spare cursor slots of E (taps)
    #[arg(long, default_value_t = 8)]
    spare: usize,
    /// Identity stages in the inline segment and in B
    #[arg(long, default_value_t = 4)]
    stages: usize,
    /// Most blocks an inserted X holds back (random 0..=hold per insert)
    #[arg(long, default_value_t = 2)]
    hold: usize,
    /// Most blocks pushed between an edit and its inverse (random 0..=dwell)
    #[arg(long, default_value_t = 256)]
    dwell: u64,
    /// High-water mark (blocks) of the queue after a handoff's async X
    #[arg(long, default_value_t = 64)]
    e2_depth: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Watchdog: exit with status 3 after this many seconds
    #[arg(long, default_value_t = 300)]
    timeout_s: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Fused,
    Head,
    Tap,
    Handoff,
}

impl Kind {
    const ALL: [Kind; 4] = [Kind::Fused, Kind::Head, Kind::Tap, Kind::Handoff];

    fn name(self) -> &'static str {
        match self {
            Kind::Fused => "fused",
            Kind::Head => "head",
            Kind::Tap => "tap",
            Kind::Handoff => "handoff",
        }
    }
}

fn parse_kinds(s: &str) -> Result<Vec<Kind>, String> {
    if s == "all" {
        return Ok(Kind::ALL.to_vec());
    }
    s.split(',')
        .filter(|k| !k.is_empty())
        .map(|k| {
            Kind::ALL
                .into_iter()
                .find(|x| x.name() == k)
                .ok_or_else(|| format!("unknown kind {k:?} (fused, head, tap, handoff, all)"))
        })
        .collect()
}

// ===================================================================================== checks

/// A contiguous-range recorder.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    first: Option<u64>,
    last: Option<u64>,
    count: u64,
    breaks: u64,
}

impl Seen {
    fn see(&mut self, v: u64) {
        match self.last {
            None => self.first = Some(v),
            Some(l) if v != l.wrapping_add(1) => self.breaks += 1,
            Some(_) => {}
        }
        self.last = Some(v);
        self.count += 1;
    }

    fn is(&self, from: u64, to: u64) -> bool {
        if from >= to {
            self.count == 0
        } else {
            self.first == Some(from)
                && self.last == Some(to - 1)
                && self.count == to - from
                && self.breaks == 0
        }
    }
}

/// Which word an X keys on: the sequence number (inline segment) or the position in E.
#[derive(Clone, Copy, Debug)]
enum Key {
    Seq,
    Pos,
}

/// The inserted node: records what it saw and holds back up to `hold` blocks.
struct X {
    key: Key,
    hold: usize,
    held: VecDeque<SharedBlock<Blk>>,
    seen: Seen,
}

impl X {
    fn new(key: Key, hold: usize) -> Self {
        Self {
            key,
            hold,
            held: VecDeque::with_capacity(hold + 1),
            seen: Seen::default(),
        }
    }
}

impl Processor for X {
    type In = Blk;
    type Out = Blk;
    fn process(&mut self, input: Input<'_, Blk>, out: &mut Emitter<'_, Blk>) {
        self.seen.see(match self.key {
            Key::Seq => input[0],
            Key::Pos => input[2],
        });
        if self.hold == 0 {
            out.forward(input);
            return;
        }
        self.held.push_back(input.into_shared());
        if self.held.len() > self.hold {
            out.emit_shared(self.held.pop_front().expect("held"));
        }
    }
    fn finish(&mut self, out: &mut Emitter<'_, Blk>) {
        while let Some(b) = self.held.pop_front() {
            out.emit_shared(b);
        }
    }
}

/// The async X of a handoff (keys on positions).
#[derive(Default)]
struct AsyncX {
    seen: Seen,
}

impl AsyncProcessor for AsyncX {
    type In = Blk;
    type Out = Blk;
    async fn process(
        &mut self,
        input: Input<'_, Blk>,
        out: &mut AsyncEmitter<Blk>,
    ) -> Result<(), Reason> {
        self.seen.see(input[2]);
        out.forward(input);
        Ok(())
    }
}

struct Ident;
impl Processor for Ident {
    type In = Blk;
    type Out = Blk;
    fn process(&mut self, input: Input<'_, Blk>, out: &mut Emitter<'_, Blk>) {
        out.forward(input);
    }
}

/// Writes each block's position in E (the last stage before E).
#[derive(Default)]
struct Stamp {
    pos: u64,
}
impl Processor for Stamp {
    type In = Blk;
    type Out = Blk;
    fn process(&mut self, input: Input<'_, Blk>, out: &mut Emitter<'_, Blk>) {
        let mut b = input.into_writable();
        b[2] = self.pos;
        self.pos += 1;
        out.emit_writable(b);
    }
}

/// A subscriber's checker: positions (with the gaps it is allowed), sequence-number gaps
/// (recorded, checked at the end), word 1.
#[derive(Default)]
struct Check {
    pos: Seen,
    missing_pos: Vec<(u64, u64)>,
    last_seq: Option<u64>,
    missing_seq: Vec<(u64, u64)>,
    seq_disorder: u64,
    corrupt: u64,
    finishes: u32,
}

impl Check {
    fn see(&mut self, b: &Blk) {
        if b[1] != b[0] ^ K {
            self.corrupt += 1;
        }
        let (seq, pos) = (b[0], b[2]);
        match self.pos.last {
            Some(l) if pos > l + 1 => self.missing_pos.push((l + 1, pos)),
            None if pos > 0 => self.missing_pos.push((0, pos)),
            _ => {}
        }
        self.pos.see(pos);
        match self.last_seq {
            Some(l) if seq > l + 1 => self.missing_seq.push((l + 1, seq)),
            Some(l) if seq <= l => self.seq_disorder += 1,
            None if seq > 0 => self.missing_seq.push((0, seq)),
            _ => {}
        }
        self.last_seq = Some(seq);
    }
}

impl Processor for Check {
    type In = Blk;
    type Out = ();
    fn process(&mut self, input: Input<'_, Blk>, _: &mut Emitter<'_, ()>) {
        self.see(&input);
    }
    fn finish(&mut self, _: &mut Emitter<'_, ()>) {
        self.finishes += 1;
    }
}

// ===================================================================================== stats

#[derive(Default)]
struct Lat(Vec<u64>);

impl Lat {
    fn add(&mut self, d: Duration) {
        self.0.push(d.as_nanos() as u64);
    }
    fn pct_us(&mut self, p: f64) -> f64 {
        self.0.sort_unstable();
        let i = ((self.0.len().max(1) - 1) as f64 * p) as usize;
        self.0.get(i).copied().unwrap_or(0) as f64 / 1000.0
    }
    fn fields(&mut self, name: &str) -> String {
        format!(
            "{name}_p50_us={:.2} {name}_p99_us={:.2} {name}_max_us={:.2}",
            self.pct_us(0.5),
            self.pct_us(0.99),
            self.pct_us(1.0)
        )
    }
}

#[derive(Default)]
struct KindStats {
    edits: u64,
    discards: u64,
    edit: Lat,
    undo: Lat,
}

/// xorshift64*: no dependency, reproducible per --seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

fn load1() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next().map(str::to_string))
        .unwrap_or_else(|| "?".into())
}

// ===================================================================================== main

fn main() {
    let args = Args::parse();
    let kinds = match parse_kinds(&args.kinds) {
        Ok(k) if !k.is_empty() => k,
        Ok(_) => fail("--kinds is empty"),
        Err(e) => fail(&e),
    };
    if args.mode == Mode::Latency && kinds.len() != 1 {
        fail("--mode latency takes exactly one kind");
    }
    if args.consumers < 2 {
        fail("--consumers must be at least 2 (B and one checker)");
    }
    if kinds.contains(&Kind::Tap) && args.spare == 0 {
        fail("kind tap needs --spare >= 1");
    }
    let edits = args.edits.unwrap_or(match args.mode {
        Mode::Stress => 10_000,
        Mode::Latency => 1_000,
    });
    let rate = args.rate.unwrap_or(match args.mode {
        Mode::Stress => 0.0,
        Mode::Latency => 2000.0,
    });
    let words = (args.blocksize / 8).max(3);
    let stages = args.stages.max(1);
    let timeout = args.timeout_s;
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(timeout));
        eprintln!("flow_edit_stress: watchdog: still running after {timeout} s, giving up");
        std::process::exit(3);
    });

    // ---- the graph
    let rt = Runtime::new();
    let exec = rt.default_executor();
    let mut g = Graph::new();
    let inlet = g.inlet::<Blk>();
    let mut idents = vec![g.add(Ident)];
    let mut mid: EdgeRef<Blk> = g.connect(inlet, idents[0]);
    for i in 1..stages {
        let next = g.add(Ident);
        let e = g.connect(idents[i - 1], next);
        if i == stages / 2 {
            mid = e;
        }
        idents.push(next);
    }
    let stamp = g.add(Stamp::default());
    g.connect(idents[stages - 1], stamp);
    let e = g.queue(stamp, Queue::blocks(args.depth).spare(args.spare));
    let b_first = g.add(Ident);
    let sub_b = g.subscribe(e, b_first);
    let mut prev = b_first;
    for _ in 1..stages {
        let next = g.add(Ident);
        g.connect(prev, next);
        prev = next;
    }
    let b_check = g.add(Check::default());
    g.connect(prev, b_check);
    let cs: Vec<NodeRef<Check>> = (1..args.consumers)
        .map(|_| {
            let c = g.add(Check::default());
            g.subscribe(e, c);
            c
        })
        .collect();
    let mut running = g.start(&rt).expect("valid graph");
    let handle = running.handle();
    let mut tx = running.inlet(inlet);

    // ---- the producer
    let stop = Arc::new(AtomicBool::new(false));
    let pushed = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let producer = {
        let (stop, pushed) = (Arc::clone(&stop), Arc::clone(&pushed));
        thread::spawn(move || {
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let mut b = vec![0u64; words];
                b[0] = seq;
                b[1] = seq ^ K;
                tx.push(b).expect("push");
                seq += 1;
                pushed.store(seq, Ordering::Release);
            }
            tx.close().expect("close");
            seq
        })
    };

    // ---- the editor
    let mut rng = Rng(args.seed.max(1).wrapping_mul(0x9e37_79b9));
    let mut stats: Vec<KindStats> = kinds.iter().map(|_| KindStats::default()).collect();
    let mut violations: Vec<String> = Vec::new();
    let mut fused_dropped: HashSet<u64> = HashSet::new();
    let mut head_dropped: HashSet<u64> = HashSet::new();
    let mut taps: Vec<(NodeRef<Check>, u64, u64)> = Vec::new();
    let cap = args.seconds.map(Duration::from_secs_f64);
    let interval = (rate > 0.0).then(|| Duration::from_secs_f64(1.0 / rate));
    let mut next_at = Instant::now();
    let dwell = |rng: &mut Rng| {
        let until = pushed.load(Ordering::Acquire) + rng.below(args.dwell + 1);
        while pushed.load(Ordering::Acquire) < until {
            std::hint::spin_loop();
            thread::yield_now();
        }
    };
    let edit_t0 = Instant::now();
    'edit: loop {
        let mut all_done = true;
        for (ki, &kind) in kinds.iter().enumerate() {
            if stats[ki].edits >= edits {
                continue;
            }
            all_done = false;
            if cap.is_some_and(|c| edit_t0.elapsed() >= c) {
                break 'edit;
            }
            if let Some(iv) = interval {
                next_at += iv;
                let now = Instant::now();
                if next_at > now {
                    thread::sleep(next_at - now);
                } else if now - next_at > iv * 100 {
                    next_at = now; // fell far behind: do not burst
                }
            }
            let how = if rng.below(2) == 0 {
                Removal::Drain
            } else {
                Removal::Discard
            };
            let hold = rng.below(args.hold as u64 + 1) as usize;
            let s = &mut stats[ki];
            match kind {
                Kind::Fused | Kind::Head => {
                    let key = if kind == Kind::Fused {
                        Key::Seq
                    } else {
                        Key::Pos
                    };
                    let at = if kind == Kind::Fused { &mid } else { &sub_b };
                    let t = Instant::now();
                    let ins = handle
                        .insert(at, X::new(key, hold))
                        .wait()
                        .expect("insert applied");
                    s.edit.add(t.elapsed());
                    dwell(&mut rng);
                    let t = Instant::now();
                    let r = handle.remove(&ins.value, how).wait().expect("remove");
                    s.undo.add(t.elapsed());
                    if !r.value.seen.is(ins.switch_seq, r.switch_seq) {
                        violations.push(format!(
                            "{} X saw {:?}, expected {}..{}",
                            kind.name(),
                            r.value.seen,
                            ins.switch_seq,
                            r.switch_seq
                        ));
                    }
                    if how == Removal::Discard && !r.value.held.is_empty() {
                        s.discards += 1;
                        for blk in &r.value.held {
                            match kind {
                                Kind::Fused => fused_dropped.insert(blk[0]),
                                _ => head_dropped.insert(blk[2]),
                            };
                        }
                    }
                }
                Kind::Tap => {
                    let mut f = Fragment::<Blk>::new();
                    let check = f.add(Check::default());
                    let entry = f.entry();
                    f.connect(entry, check);
                    let t = Instant::now();
                    let att = handle
                        .attach(&e, f, TeePolicy::Lockstep)
                        .wait()
                        .expect("attach");
                    s.edit.add(t.elapsed());
                    dwell(&mut rng);
                    let t = Instant::now();
                    let det = handle.detach(&att.value).wait().expect("detach");
                    s.undo.add(t.elapsed());
                    taps.push((check, att.switch_seq, det.switch_seq));
                }
                Kind::Handoff => {
                    let t = Instant::now();
                    let ins = handle
                        .insert_async(
                            &sub_b,
                            AsyncX::default(),
                            Queue::blocks(args.e2_depth),
                            &exec,
                        )
                        .wait()
                        .expect("insert_async applied");
                    s.edit.add(t.elapsed());
                    dwell(&mut rng);
                    let t = Instant::now();
                    let r = handle
                        .remove_async(&ins.value, how)
                        .wait()
                        .expect("remove_async");
                    s.undo.add(t.elapsed());
                    if !r.value.seen.is(ins.switch_seq, r.switch_seq) {
                        violations.push(format!(
                            "handoff X saw {:?}, expected {}..{}",
                            r.value.seen, ins.switch_seq, r.switch_seq
                        ));
                    }
                }
            }
            s.edits += 1;
        }
        if all_done {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    let blocks = producer.join().expect("producer");
    let secs = t0.elapsed().as_secs_f64();
    let mut report = running.wait().expect("the graph failed");

    // ---- end checks
    let written = report.take(stamp).expect("stamp").pos;
    /// Every block a checker missed must have been dropped by a Discard, and every dropped
    /// block missed.
    fn expect_missing(
        violations: &mut Vec<String>,
        what: &str,
        missing: &[(u64, u64)],
        allowed: &HashSet<u64>,
    ) {
        let mut n = 0usize;
        for &(a, b) in missing {
            for v in a..b {
                n += 1;
                if !allowed.contains(&v) {
                    violations.push(format!("{what}: missed {v}, never dropped"));
                }
            }
        }
        if n != allowed.len() {
            violations.push(format!("{what}: missed {n}, {} dropped", allowed.len()));
        }
    }
    if written + fused_dropped.len() as u64 != blocks {
        violations.push(format!(
            "E got {written} blocks: {blocks} pushed, {} dropped",
            fused_dropped.len()
        ));
    }
    for (i, c) in cs.iter().enumerate() {
        let c = report.take(*c).expect("checker");
        if !c.pos.is(0, written) || c.corrupt > 0 || c.seq_disorder > 0 || c.finishes != 1 {
            violations.push(format!(
                "C{}: positions {:?} of 0..{written}, corrupt {}, disorder {}",
                i + 1,
                c.pos,
                c.corrupt,
                c.seq_disorder
            ));
        }
        expect_missing(
            &mut violations,
            &format!("C{}", i + 1),
            &c.missing_seq,
            &fused_dropped,
        );
    }
    let b = report.take(b_check).expect("B");
    if b.corrupt > 0 || b.pos.count + head_dropped.len() as u64 != written || b.finishes != 1 {
        violations.push(format!(
            "B: positions {:?} of 0..{written}, {} dropped at the head, corrupt {}",
            b.pos,
            head_dropped.len(),
            b.corrupt
        ));
    }
    expect_missing(&mut violations, "B", &b.missing_pos, &head_dropped);
    for (check, from, to) in taps {
        let t = report.take(check).expect("tap");
        if !t.pos.is(from, to) || t.corrupt > 0 || t.finishes != 1 {
            violations.push(format!("tap saw {:?}, expected {from}..{to}", t.pos));
        }
    }
    let peak = report.queue(e).map_or(0, |q| q.peak_blocks);
    if peak > args.depth {
        violations.push(format!(
            "E held {peak} blocks, over its mark {}",
            args.depth
        ));
    }

    // ---- the line
    let total: u64 = stats.iter().map(|s| 2 * s.edits).sum();
    let target_met = stats.iter().all(|s| s.edits >= edits);
    let metric = match args.mode {
        Mode::Stress => format!("{}", violations.len()),
        Mode::Latency => format!("{:.2}", stats[0].edit.pct_us(0.99)),
    };
    let mut line = format!(
        "exp=flow_edit_stress mode={} kinds={} metric={metric} violations={} edits={total} edits_target={edits} target_met={}",
        match args.mode {
            Mode::Stress => "stress",
            Mode::Latency => "latency",
        },
        kinds.iter().map(|k| k.name()).collect::<Vec<_>>().join(","),
        violations.len(),
        u8::from(target_met),
    );
    for (k, s) in kinds.iter().zip(stats.iter_mut()) {
        let n = k.name();
        line += &format!(
            " {n}_edits={} {n}_discards={} {} {}",
            s.edits,
            s.discards,
            s.edit.fields(n),
            s.undo.fields(&format!("{n}_undo"))
        );
    }
    line += &format!(
        " mblk_s={:.2} blocks={blocks} secs={secs:.3} peak_blocks={peak} consumers={} block={} depth={} spare={} stages={stages} hold={} dwell={} rate={rate} seed={} load1={}",
        blocks as f64 / secs / 1e6,
        args.consumers,
        words * 8,
        args.depth,
        args.spare,
        args.hold,
        args.dwell,
        args.seed,
        load1()
    );
    println!("{line}");
    if !violations.is_empty() {
        for v in violations.iter().take(20) {
            eprintln!("VIOLATION: {v}");
        }
        eprintln!("flow_edit_stress: {} violation(s)", violations.len());
        std::process::exit(1);
    }
}

fn fail(msg: &str) -> ! {
    eprintln!("flow_edit_stress: {msg}");
    std::process::exit(2);
}
