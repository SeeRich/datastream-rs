//! The processors of `flow_demo`, and the block layout they share.
//!
//! Every block is a [`Buf`] (from the card's H2D pool in the demo), read as 64-bit words:
//!
//! | word | written by | content |
//! |---|---|---|
//! | 0 | producer | its source: 0 = the thread producer, 1 = the tokio producer |
//! | 1 | producer | the source's own block index |
//! | 2 | [`Stamp`] | the global sequence number (also the block's position in queue `q`) |
//! | 3 | [`Crc32`] | CRC-32C of every other byte of the block |
//! | 4.. | producer | [`pattern`]`(source, index, word)` |
//!
//! Sync processors: [`Stamp`], [`Crc32`], [`SeqCheck`], [`Mark`], [`RateMeter`]. Async
//! processors: [`SlowNet`] (a link paced with tokio's timer), [`Compress`].

use std::time::{Duration, Instant};

use datastream_rs::flow::{AsyncEmitter, AsyncProcessor, Buf, Emitter, Input, Processor, Reason};

// ===================================================================================== layout

/// Word index of the source id.
pub const W_SRC: usize = 0;
/// Word index of the per-source index.
pub const W_IDX: usize = 1;
/// Word index of the global sequence number.
pub const W_SEQ: usize = 2;
/// Word index of the CRC.
pub const W_CRC: usize = 3;
/// Words before the payload.
pub const HEADER_WORDS: usize = 4;
/// The smallest block the layout fits in.
pub const MIN_BLOCK: usize = 8 * (HEADER_WORDS + 1);

const SEED: [u64; 2] = [0x9E37_79B9_7F4A_7C15, 0xC2B2_AE3D_27D4_EB4F];

/// The payload word `k` of block `idx` from source `src`.
#[inline]
pub fn pattern(src: u64, idx: u64, k: usize) -> u64 {
    SEED[(src & 1) as usize] ^ (idx << 24) ^ k as u64
}

/// Fills a fresh block: header (sequence and CRC not yet written) and payload.
pub fn fill(words: &mut [u64], src: u64, idx: u64) {
    words[W_SRC] = src;
    words[W_IDX] = idx;
    words[W_SEQ] = u64::MAX;
    words[W_CRC] = 0;
    for (k, w) in words.iter_mut().enumerate().skip(HEADER_WORDS) {
        *w = pattern(src, idx, k);
    }
}

/// The CRC [`Crc32`] stores: every byte except the CRC word itself.
pub fn block_crc(bytes: &[u8]) -> u32 {
    let crc = crc32c(0, &bytes[..8 * W_CRC]);
    crc32c(crc, &bytes[8 * HEADER_WORDS..])
}

/// Checks a block that came back from the card (every byte XORed with `key`) against what its
/// producer wrote. Returns `(source, index, sequence)`.
pub fn verify_output(words: &[u64], key: u8) -> Result<(u64, u64, u64), String> {
    let k = u64::from_ne_bytes([key; 8]);
    let (src, idx, seq) = (words[W_SRC] ^ k, words[W_IDX] ^ k, words[W_SEQ] ^ k);
    if src > 1 {
        return Err(format!("block with source {src:#x}"));
    }
    for (i, &w) in words.iter().enumerate().skip(HEADER_WORDS) {
        if w ^ k != pattern(src, idx, i) {
            return Err(format!(
                "block {idx} of source {src} (sequence {seq}): word {i} is {:#x}, expected {:#x}",
                w ^ k,
                pattern(src, idx, i)
            ));
        }
    }
    Ok((src, idx, seq))
}

// ===================================================================================== CRC-32C

/// CRC-32C (Castagnoli), continuing from `crc` (0 to start): with SSE4.2 where the CPU has it,
/// otherwise slicing-by-8 tables.
pub fn crc32c(crc: u32, bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: the CPU supports SSE4.2 (checked just above).
        return unsafe { crc32c_sse42(crc, bytes) };
    }
    crc32c_soft(crc, bytes)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
fn crc32c_sse42(crc: u32, bytes: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let mut c = u64::from(!crc);
    let (words, rest) = bytes.as_chunks::<8>();
    for w in words {
        c = _mm_crc32_u64(c, u64::from_le_bytes(*w));
    }
    let mut c = c as u32;
    for &b in rest {
        c = _mm_crc32_u8(c, b);
    }
    !c
}

/// The table-driven CRC-32C (also the reference the SSE4.2 version is tested against).
pub fn crc32c_soft(crc: u32, bytes: &[u8]) -> u32 {
    let t = &CRC_TABLES;
    let mut c = !crc;
    let (words, rest) = bytes.as_chunks::<8>();
    for w in words {
        let v = u64::from_le_bytes(*w) ^ u64::from(c);
        c = t[7][(v & 0xff) as usize]
            ^ t[6][((v >> 8) & 0xff) as usize]
            ^ t[5][((v >> 16) & 0xff) as usize]
            ^ t[4][((v >> 24) & 0xff) as usize]
            ^ t[3][((v >> 32) & 0xff) as usize]
            ^ t[2][((v >> 40) & 0xff) as usize]
            ^ t[1][((v >> 48) & 0xff) as usize]
            ^ t[0][(v >> 56) as usize];
    }
    for &b in rest {
        c = t[0][((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// `CRC_TABLES[s][b]`: the CRC register after byte `b` followed by `s` zero bytes.
static CRC_TABLES: [[u32; 256]; 8] = crc_tables();

const fn crc_tables() -> [[u32; 256]; 8] {
    const POLY: u32 = 0x82F6_3B78; // Castagnoli, reflected
    let mut t = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { (c >> 1) ^ POLY } else { c >> 1 };
            k += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut i = 0;
    while i < 256 {
        let mut s = 1;
        while s < 8 {
            t[s][i] = (t[s - 1][i] >> 8) ^ t[0][(t[s - 1][i] & 0xff) as usize];
            s += 1;
        }
        i += 1;
    }
    t
}

// ===================================================================================== sync

/// Writes the global sequence number into each block, in the order the merge delivers them.
///
/// The merge's queues have one subscriber each, so blocks arrive by value and
/// `into_writable` takes the DMA buffer without copying it. A copy would land on the heap and
/// lose the block's device address; `copies` counts them (0 means zero-copy end to end).
#[derive(Default)]
pub struct Stamp {
    /// The next sequence number (= blocks stamped).
    pub next: u64,
    /// Blocks that had to be copied to be written.
    pub copies: u64,
}

impl Processor for Stamp {
    type In = Buf;
    type Out = Buf;
    fn process(&mut self, input: Input<'_, Buf>, out: &mut Emitter<'_, Buf>) {
        let mut b = input.into_writable();
        self.copies += u64::from(!b.is_pooled());
        b.as_words_mut()[W_SEQ] = self.next;
        self.next += 1;
        out.emit_writable(b);
    }
}

/// Stores each block's CRC-32C in word 3. Fused after [`Stamp`]: the block arrives by value.
#[derive(Default)]
pub struct Crc32 {
    pub blocks: u64,
    /// Blocks that had to be copied to be written.
    pub copies: u64,
}

impl Processor for Crc32 {
    type In = Buf;
    type Out = Buf;
    fn process(&mut self, input: Input<'_, Buf>, out: &mut Emitter<'_, Buf>) {
        let mut b = input.into_writable();
        self.copies += u64::from(!b.is_pooled());
        let crc = block_crc(&b);
        b.as_words_mut()[W_CRC] = u64::from(crc);
        self.blocks += 1;
        out.emit_writable(b);
    }
}

/// The exactly-once checker: every sequence number once and in order (no block lost,
/// duplicated or reordered, G1/G2), every source's blocks in order, every CRC right.
#[derive(Default)]
pub struct SeqCheck {
    pub blocks: u64,
    pub next_seq: u64,
    pub next_idx: [u64; 2],
    /// Sequence or per-source order errors.
    pub violations: u64,
    pub crc_errors: u64,
    /// The first problem, described.
    pub first_problem: Option<String>,
}

impl SeqCheck {
    fn problem(&mut self, what: String) {
        self.violations += 1;
        self.first_problem.get_or_insert(what);
    }
}

impl Processor for SeqCheck {
    type In = Buf;
    type Out = ();
    fn process(&mut self, input: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
        let w = input.as_words();
        let (src, idx, seq, crc) = (w[W_SRC], w[W_IDX], w[W_SEQ], w[W_CRC]);
        if seq != self.next_seq {
            self.problem(format!("sequence {seq} where {} was due", self.next_seq));
        }
        self.next_seq = seq.wrapping_add(1);
        match self.next_idx.get(src as usize).copied() {
            Some(due) => {
                if idx != due {
                    self.problem(format!("source {src} block {idx} where {due} was due"));
                }
                self.next_idx[src as usize] = idx.wrapping_add(1);
            }
            None => self.problem(format!("unknown source {src:#x}")),
        }
        if u64::from(block_crc(&input)) != crc {
            self.crc_errors += 1;
            self.first_problem
                .get_or_insert_with(|| format!("CRC mismatch at sequence {seq}"));
        }
        self.blocks += 1;
    }
}

/// A pass-through probe inserted at runtime: records which sequence numbers it saw, so the
/// edit's `switch_seq` can be checked against them (G3, a clean cut).
#[derive(Default)]
pub struct Mark {
    pub blocks: u64,
    pub first: Option<u64>,
    pub last: Option<u64>,
    /// Sequence numbers that did not follow the previous one.
    pub gaps: u64,
}

impl Processor for Mark {
    type In = Buf;
    type Out = Buf;
    fn process(&mut self, input: Input<'_, Buf>, out: &mut Emitter<'_, Buf>) {
        let seq = input.as_words()[W_SEQ];
        match self.last {
            Some(last) => self.gaps += u64::from(seq != last.wrapping_add(1)),
            None => self.first = Some(seq),
        }
        self.last = Some(seq);
        self.blocks += 1;
        out.forward(input);
    }
}

/// A slow monitoring consumer for a lossy tap: it spends `work` per block (a stand-in for
/// rendering a dashboard), so it cannot keep up and its tap drops blocks instead of slowing
/// the graph down.
pub struct RateMeter {
    pub work: Duration,
    pub blocks: u64,
    pub bytes: u64,
    pub first: Option<u64>,
    pub last: Option<u64>,
    /// Sequence numbers that did not increase (a tap drops blocks but never reorders them).
    pub out_of_order: u64,
    pub started: Option<Instant>,
    pub ended: Option<Instant>,
}

impl RateMeter {
    pub fn new(work: Duration) -> Self {
        Self {
            work,
            blocks: 0,
            bytes: 0,
            first: None,
            last: None,
            out_of_order: 0,
            started: None,
            ended: None,
        }
    }

    /// Blocks per second while it ran.
    pub fn rate(&self) -> f64 {
        match (self.started, self.ended) {
            (Some(s), Some(e)) if e > s => self.blocks as f64 / (e - s).as_secs_f64(),
            _ => 0.0,
        }
    }
}

impl Processor for RateMeter {
    type In = Buf;
    type Out = ();
    fn process(&mut self, input: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
        let now = Instant::now();
        let seq = input.as_words()[W_SEQ];
        match self.last {
            Some(last) => self.out_of_order += u64::from(seq <= last),
            None => {
                self.first = Some(seq);
                self.started = Some(now);
            }
        }
        self.last = Some(seq);
        self.blocks += 1;
        self.bytes += input.len() as u64;
        let until = now + self.work;
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        self.ended = Some(Instant::now());
    }
}

// ===================================================================================== async

/// A network link of `gbps` GB/s, as an async sink: each block occupies the link for
/// `len / rate`, and the processor awaits tokio's timer whenever the link falls a millisecond
/// behind. While it sleeps, its queue's cursor stays put, so it paces everything upstream
/// (the slowest lockstep subscriber sets the pace).
pub struct SlowNet {
    bytes_per_sec: f64,
    /// When the link finishes what it was given.
    link_free: Option<tokio::time::Instant>,
    pub blocks: u64,
    pub bytes: u64,
    /// Timer waits.
    pub sleeps: u64,
    next_seq: u64,
    /// Sequence numbers out of order.
    pub order_violations: u64,
    pub started: Option<Instant>,
    pub ended: Option<Instant>,
}

impl SlowNet {
    /// The timer ticks in milliseconds: sleep only once the link is this far ahead.
    const SLACK: Duration = Duration::from_millis(1);
    /// An oversleep is made up for, up to this much.
    const CATCH_UP: Duration = Duration::from_millis(2);

    pub fn new(gbps: f64) -> Self {
        Self {
            bytes_per_sec: gbps * 1e9,
            link_free: None,
            blocks: 0,
            bytes: 0,
            sleeps: 0,
            next_seq: 0,
            order_violations: 0,
            started: None,
            ended: None,
        }
    }

    /// The rate it achieved, in GB/s.
    pub fn gbps(&self) -> f64 {
        match (self.started, self.ended) {
            (Some(s), Some(e)) if e > s => self.bytes as f64 / (e - s).as_secs_f64() / 1e9,
            _ => 0.0,
        }
    }
}

impl AsyncProcessor for SlowNet {
    type In = Buf;
    type Out = ();
    const REACTOR: Option<&'static str> = Some("tokio");

    async fn process(
        &mut self,
        input: Input<'_, Buf>,
        _out: &mut AsyncEmitter<()>,
    ) -> Result<(), Reason> {
        self.started.get_or_insert_with(Instant::now);
        let seq = input.as_words()[W_SEQ];
        self.order_violations += u64::from(seq != self.next_seq);
        self.next_seq = seq.wrapping_add(1);
        let now = tokio::time::Instant::now();
        let floor = now.checked_sub(Self::CATCH_UP).unwrap_or(now);
        let start = self.link_free.map_or(now, |t| t.max(floor));
        let free = start + Duration::from_secs_f64(input.len() as f64 / self.bytes_per_sec);
        self.link_free = Some(free);
        if free > now + Self::SLACK {
            self.sleeps += 1;
            tokio::time::sleep_until(free).await;
        }
        self.blocks += 1;
        self.bytes += input.len() as u64;
        self.ended = Some(Instant::now());
        Ok(())
    }
}

/// Estimates how well each block compresses (a delta + varint encoding of its words) and
/// passes the block on unchanged, so the checks downstream still see the producers' data.
/// Inserted at runtime with `insert_async`; yields to the runtime every 64 blocks.
#[derive(Default)]
pub struct Compress {
    pub blocks: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub first: Option<u64>,
    pub last: Option<u64>,
    /// Sequence numbers that did not follow the previous one.
    pub gaps: u64,
    pub yields: u64,
}

impl Compress {
    fn encoded_len(words: &[u64]) -> u64 {
        let mut prev = 0u64;
        let mut n = 0;
        for &w in words {
            let delta = w ^ prev;
            prev = w;
            n += u64::from(64 - delta.leading_zeros()).div_ceil(7).max(1);
        }
        n
    }

    /// Input bytes per output byte.
    pub fn ratio(&self) -> f64 {
        self.bytes_in as f64 / self.bytes_out.max(1) as f64
    }
}

impl AsyncProcessor for Compress {
    type In = Buf;
    type Out = Buf;

    async fn process(
        &mut self,
        input: Input<'_, Buf>,
        out: &mut AsyncEmitter<Buf>,
    ) -> Result<(), Reason> {
        let words = input.as_words();
        let seq = words[W_SEQ];
        match self.last {
            Some(last) => self.gaps += u64::from(seq != last.wrapping_add(1)),
            None => self.first = Some(seq),
        }
        self.last = Some(seq);
        self.bytes_in += input.len() as u64;
        self.bytes_out += Self::encoded_len(words);
        self.blocks += 1;
        if self.blocks.is_multiple_of(64) {
            self.yields += 1;
            tokio::task::yield_now().await;
        }
        out.forward(input);
        Ok(())
    }
}
