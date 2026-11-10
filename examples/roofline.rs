//! Measures this machine's read-bandwidth roofline, which is the yardstick for every other benchmark.
//!
//! - DRAM (disjoint): each thread streams its own slice of a 1 GiB buffer. The plateau is the
//!   memory bus limit.
//! - L3 (shared): every thread reads the *same* 2 MiB region. This is the best case for broadcast
//!   fan-out, where one DRAM fetch is shared by many readers through the last-level cache.
//!
//! Run with: `RUSTFLAGS="-C target-cpu=native" cargo run --release --example roofline`

// The library leaves the global allocator to the application. In these benchmarks mimalloc was
// up to ~40% faster than the system allocator when the source allocates 4–8 KiB blocks.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod common;

use std::hint::black_box;
use std::time::Instant;

fn run(label: &str, slices: &[&[u64]], iters: usize) {
    let start = Instant::now();
    std::thread::scope(|s| {
        for &sl in slices {
            s.spawn(move || {
                let mut x = 0;
                for _ in 0..iters {
                    x ^= common::sum(black_box(sl));
                }
                black_box(x);
            });
        }
    });
    let bytes: usize = slices.iter().map(|s| s.len() * 8 * iters).sum();
    println!(
        "{label:<18} threads={:<2} {:7.2} GB/s",
        slices.len(),
        bytes as f64 / start.elapsed().as_secs_f64() / 1e9
    );
}

fn main() {
    let ncpu = std::thread::available_parallelism().map_or(4, |n| n.get());
    let threads: Vec<usize> = [1, 2, 4, 8, 16, 32, 64]
        .into_iter()
        .filter(|&t| t <= ncpu)
        .collect();

    let words = (1usize << 30) / 8;
    let buf: Vec<u64> = (0..words as u64).collect();

    for &t in &threads {
        let chunk = words / t;
        let slices: Vec<&[u64]> = (0..t).map(|i| &buf[i * chunk..(i + 1) * chunk]).collect();
        run("DRAM (disjoint)", &slices, 4);
    }

    let shared = &buf[..(2 << 20) / 8];
    for &t in &threads {
        run("L3 (shared 2 MiB)", &vec![shared; t], 2000);
    }
}
