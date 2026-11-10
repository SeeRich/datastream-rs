//! Helpers shared by the benchmark examples (`roofline`, `throughput_monitor`, `chain_overhead`).
#![allow(dead_code)]

use std::time::{Duration, Instant};

/// Reads every element of `data` at memory speed (build with `RUSTFLAGS="-C target-cpu=native"`).
#[inline(never)]
pub fn sum(data: &[u64]) -> u64 {
    // A plain fold: LLVM turns it into unrolled vector loads and adds. Hand-written multi-
    // accumulator loops are worse here; with `-C target-cpu=native` LLVM compiled one into
    // gather instructions, which capped one core at 21 GB/s from DRAM instead of 27.
    data.iter().fold(0u64, |a, &x| a.wrapping_add(x))
}

/// A rotating pool of distinct blocks. Make it several times larger than L3 so that cycling
/// through it forces reads from DRAM instead of measuring cache bandwidth.
pub fn make_pool(pool_bytes: usize, block_bytes: usize) -> Vec<Vec<u64>> {
    let words = (block_bytes / 8).max(1);
    let count = (pool_bytes / (words * 8)).max(1);
    (0..count).map(|i| vec![i as u64; words]).collect()
}

/// Best-of-5 single-thread read bandwidth over the whole pool, in GB/s.
///
/// With broadcast fan-out every consumer must read every byte, so no consumer can beat this
/// number. It is the ceiling that broadcast efficiency is measured against.
pub fn single_core_ceiling<B: AsRef<[u64]>>(pool: &[B]) -> f64 {
    let bytes: usize = pool.iter().map(|b| b.as_ref().len() * 8).sum();
    let mut best = Duration::MAX;
    let mut x = 0;
    for _ in 0..5 {
        let t = Instant::now();
        for b in pool {
            x ^= sum(std::hint::black_box(b.as_ref()));
        }
        best = best.min(t.elapsed());
    }
    std::hint::black_box(x);
    bytes as f64 / best.as_secs_f64() / 1e9
}

/// One-line, grep-friendly result. `scripts/bench.sh` parses `unique=`.
pub fn report(
    consumers: usize,
    block_bytes: usize,
    depth: usize,
    blocks: usize,
    elapsed: Duration,
    ceiling_gbs: Option<f64>,
    tag: &str,
) {
    let rate = blocks as f64 / elapsed.as_secs_f64();
    let unique = rate * block_bytes as f64 / 1e9;
    let eff = ceiling_gbs.map_or_else(
        || "n/a".to_string(),
        |c| format!("{:.0}%", 100.0 * unique / c),
    );
    println!(
        "consumers={consumers:<2} block={block_bytes:<6} depth={depth:<5} src={:7.2} Mblk/s  \
         unique={unique:7.2} GB/s  aggregate={:7.2} GB/s  ceiling={} eff={eff:<4} {tag}",
        rate / 1e6,
        unique * consumers as f64,
        ceiling_gbs.map_or_else(|| "n/a".to_string(), |c| format!("{c:.1}")),
    );
}
