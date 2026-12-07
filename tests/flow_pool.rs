#![cfg(feature = "flow")]
//! Phase B3 block pools (`datastream_rs::flow::pool`): accounting, exhaustion, waking blocked
//! threads and tasks, lifetime (a `Buf` outliving its pool), copies of shared blocks, concurrent
//! frees, alignment, custom allocators, and pooled blocks travelling through a graph.

use std::collections::HashMap;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use datastream_rs::flow::pool::{
    BlockAlloc, BlockPool, Buf, HeapAlloc, MemKind, PoolAllocError, RawMem,
};
use datastream_rs::flow::{ByteLen, Emitter, Graph, Input, Processor, Queue, Runtime};
use datastream_rs::{SharedBlock, WaitStrategy};

// ===================================================================================== helpers

/// Miri runs these tests orders of magnitude slower on a virtual clock, so hang guards stretch
/// there; the harness's own time limit still catches a real hang.
const MIRI_SLACK: u64 = if cfg!(miri) { 100 } else { 1 };

/// Runs `f` on a helper thread so a hang fails the test instead of stalling the suite.
fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK))
        .expect("did not finish in time")
}

/// Waits (yielding) until `cond` holds; the deadline is only a hang guard.
fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10 * MIRI_SLACK);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        thread::yield_now();
    }
}

/// Parks for an hour unless woken: a thread that comes back was woken, not timed out.
const PARK_FOR_AN_HOUR: WaitStrategy = WaitStrategy::Block {
    batch: 1,
    timeout: Duration::from_secs(3600),
};

/// Counts wakes.
#[derive(Default)]
struct CountWake(AtomicUsize);
impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// What a [`Recording`] allocator saw.
#[derive(Default)]
struct Ledger {
    /// Outstanding allocations: address -> bytes.
    live: HashMap<usize, usize>,
    allocs: usize,
    frees: usize,
    bytes_allocated: usize,
    bytes_freed: usize,
    /// A free of memory that was not outstanding, or with the wrong size.
    bad_frees: usize,
    /// Fail every allocation after this many.
    fail_after: Option<usize>,
}

/// A `BlockAlloc` that records every allocation and free, and hands out fake DMA addresses.
#[derive(Clone, Default)]
struct Recording(Arc<Mutex<Ledger>>);

impl Recording {
    fn failing_after(n: usize) -> Self {
        let r = Recording::default();
        r.0.lock().unwrap().fail_after = Some(n);
        r
    }
    fn ledger<R>(&self, f: impl FnOnce(&Ledger) -> R) -> R {
        f(&self.0.lock().unwrap())
    }
    /// Every byte allocated was freed exactly once.
    fn assert_all_freed_once(&self) {
        self.ledger(|l| {
            assert_eq!(
                l.bad_frees, 0,
                "a block was freed twice or with the wrong size"
            );
            assert!(l.live.is_empty(), "{} blocks never freed", l.live.len());
            assert_eq!(l.frees, l.allocs);
            assert_eq!(l.bytes_freed, l.bytes_allocated);
        });
    }
}

// SAFETY: delegates the memory to `HeapAlloc`; only bookkeeping is added.
unsafe impl BlockAlloc for Recording {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        let mut l = self.0.lock().unwrap();
        if l.fail_after.is_some_and(|n| l.allocs >= n) {
            return None;
        }
        let mem = HeapAlloc.alloc(bytes)?;
        let addr = mem.ptr.as_ptr() as usize;
        l.live.insert(addr, bytes);
        l.allocs += 1;
        l.bytes_allocated += bytes;
        Some(RawMem {
            ptr: mem.ptr,
            dma_addr: Some(0x8000_0000 + addr as u64),
        })
    }

    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        let mut l = self.0.lock().unwrap();
        let addr = mem.ptr.as_ptr() as usize;
        if l.live.remove(&addr) != Some(bytes) || mem.dma_addr != Some(0x8000_0000 + addr as u64) {
            l.bad_frees += 1;
            return; // do not hand bad memory to the real allocator
        }
        l.frees += 1;
        l.bytes_freed += bytes;
        drop(l);
        // SAFETY: the ledger shows `mem` came from `HeapAlloc.alloc(bytes)` and is outstanding.
        unsafe { HeapAlloc.free(mem, bytes) }
    }

    fn kind(&self) -> MemKind {
        MemKind::HostDma
    }
}

/// Writes a pattern derived from `seed` into every word.
fn fill(b: &mut Buf, seed: u64) {
    for (i, w) in b.as_words_mut().iter_mut().enumerate() {
        *w = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ i as u64;
    }
}

fn check(b: &Buf, seed: u64) -> bool {
    b.as_words()
        .iter()
        .enumerate()
        .all(|(i, &w)| w == seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ i as u64)
}

// ===================================================================================== Buf

#[test]
fn heap_buf_is_zeroed_full_length_and_aligned() {
    let b = Buf::heap(100);
    assert_eq!(b.len(), 100);
    assert_eq!(b.capacity(), 100);
    assert_eq!(b.byte_len(), 100);
    assert!(b.iter().all(|&x| x == 0));
    assert_eq!(b.as_ptr() as usize % 64, 0);
    assert!(!b.is_pooled());
    assert_eq!(b.dma_addr(), None);

    let empty = Buf::heap(0);
    assert!(empty.is_empty());
    assert_eq!(empty.as_words(), &[] as &[u64]);
    assert_eq!(empty.clone().capacity(), 0);
}

#[test]
fn set_len_and_spare_mut() {
    let mut b = Buf::heap(64);
    b.set_len(10);
    assert_eq!(b.len(), 10);
    assert_eq!(b.spare_mut().len(), 54);
    b.spare_mut()[..4].copy_from_slice(b"abcd");
    b.set_len(14);
    assert_eq!(&b[10..14], b"abcd");
    b.set_len(64);
    assert!(b.spare_mut().is_empty());
}

#[test]
#[should_panic(expected = "exceeds capacity")]
fn set_len_past_capacity_panics() {
    Buf::heap(64).set_len(65);
}

#[test]
#[should_panic(expected = "not a multiple of 8")]
fn as_words_needs_a_multiple_of_eight() {
    let mut b = Buf::heap(64);
    b.set_len(12);
    let _ = b.as_words();
}

#[test]
fn words_and_bytes_are_the_same_memory() {
    let mut b = Buf::heap(32);
    b.as_words_mut()[1] = u64::from_ne_bytes(*b"datablok");
    assert_eq!(&b[8..16], b"datablok");
    assert_eq!(b.as_words().len(), 4);
}

#[test]
fn clone_is_an_unpooled_heap_copy() {
    let pool = BlockPool::new(1, 256);
    let mut b = pool.try_alloc().unwrap();
    b[..5].copy_from_slice(b"hello");
    b.set_len(200);
    let c = b.clone();
    assert!(!c.is_pooled());
    assert_eq!(c.len(), 200);
    assert_eq!(c.capacity(), 256);
    assert_eq!(&c[..], &b[..]);
    assert_ne!(c.as_ptr(), b.as_ptr());
    assert_eq!(c.as_ptr() as usize % 64, 0);
    assert_eq!(pool.available(), 0, "a clone never takes a pool block");
    drop(c);
    assert_eq!(pool.available(), 0, "nor returns one");
    drop(b);
    assert_eq!(pool.available(), 1);
}

#[test]
fn debug_shows_shape_not_contents() {
    let b = Buf::heap(16);
    let s = format!("{b:?}");
    assert!(s.contains("len: 16") && s.contains("pooled: false"), "{s}");
    let pool = BlockPool::new(2, 64);
    let s = format!("{pool:?}");
    assert!(s.contains("capacity: 2") && s.contains("Host"), "{s}");
}

// ===================================================================================== accounting

#[test]
fn alloc_and_free_are_accounted() {
    let pool = BlockPool::new(4, 4096);
    assert_eq!(pool.capacity(), 4);
    assert_eq!(pool.block_bytes(), 4096);
    assert_eq!(pool.available(), 4);
    assert_eq!(pool.kind(), MemKind::Host);

    let a = pool.try_alloc().unwrap();
    let b = pool.try_alloc().unwrap();
    let c = pool.try_alloc().unwrap();
    assert_eq!(pool.available(), 1);
    assert_eq!((a.len(), a.capacity()), (4096, 4096));
    assert!(a.is_pooled());
    assert!(a.iter().all(|&x| x == 0), "a new block is zeroed");

    let s = pool.stats();
    assert_eq!((s.allocated, s.returned, s.available), (3, 0, 1));
    assert_eq!(s.min_available, 1);
    assert_eq!(s.waits, 0);

    drop(b);
    let s = pool.stats();
    assert_eq!((s.allocated, s.returned, s.available), (3, 1, 2));
    drop((a, c));
    let s = pool.stats();
    assert_eq!((s.allocated, s.returned, s.available), (3, 3, 4));
    assert_eq!(s.min_available, 1, "the minimum is kept");
}

#[test]
fn exhaustion_returns_none_and_counts_waits() {
    let pool = BlockPool::new(2, 64);
    let held: Vec<_> = (0..2).map(|_| pool.try_alloc().unwrap()).collect();
    assert!(pool.try_alloc().is_none());
    assert!(pool.try_alloc().is_none());
    let s = pool.stats();
    assert_eq!(s.waits, 2);
    assert_eq!(s.min_available, 0);
    assert_eq!(s.available, 0);
    drop(held);
    assert!(pool.try_alloc().is_some());
}

#[test]
fn freed_blocks_are_reused_most_recent_first() {
    let pool = BlockPool::new(4, 4096);
    let blocks: Vec<_> = (0..4).map(|_| pool.try_alloc().unwrap()).collect();
    let addrs: Vec<_> = blocks.iter().map(|b| b.as_ptr()).collect();
    drop(blocks); // returned in order 0, 1, 2, 3: block 3 is on top
    assert_eq!(pool.try_alloc().unwrap().as_ptr(), addrs[3]);
    // The same warm block again and again while one is in use at a time.
    for _ in 0..10 {
        assert_eq!(pool.try_alloc().unwrap().as_ptr(), addrs[3]);
    }
}

#[test]
fn recycled_blocks_come_back_full_length() {
    let pool = BlockPool::new(1, 128);
    let mut b = pool.try_alloc().unwrap();
    b.set_len(3);
    b[..3].copy_from_slice(b"abc");
    drop(b);
    let b = pool.try_alloc().unwrap();
    assert_eq!(b.len(), 128);
    assert_eq!(&b[..3], b"abc", "contents are not cleared on reuse");
}

#[test]
fn pool_blocks_are_aligned() {
    let pool = BlockPool::new(4, 4096);
    let blocks: Vec<_> = (0..4).map(|_| pool.try_alloc().unwrap()).collect();
    for b in &blocks {
        assert_eq!(
            b.as_ptr() as usize % 4096,
            0,
            "4 KiB blocks are page aligned"
        );
        assert_eq!(b.as_words().len(), 512);
    }
    let odd = BlockPool::new(4, 1000);
    let blocks: Vec<_> = (0..4).map(|_| odd.try_alloc().unwrap()).collect();
    let mut addrs: Vec<_> = blocks.iter().map(|b| b.as_ptr() as usize).collect();
    addrs.sort();
    for (i, a) in addrs.iter().enumerate() {
        assert_eq!(a % 128, 0, "blocks start on a 128-byte boundary");
        if i > 0 {
            assert!(a - addrs[i - 1] >= 1000, "blocks do not overlap");
        }
    }
    assert_eq!(blocks[0].as_words().len(), 125);
}

#[test]
fn geometry_is_checked() {
    assert!(catch_unwind(|| BlockPool::new(0, 64)).is_err());
    assert!(catch_unwind(|| BlockPool::new(4, 0)).is_err());
    assert!(catch_unwind(|| BlockPool::new(usize::MAX, 64)).is_err());
    assert!(catch_unwind(|| BlockPool::new(1 << 29, usize::MAX / 4)).is_err());
}

#[test]
fn clones_share_one_pool() {
    let pool = BlockPool::new(2, 64);
    let other = pool.clone();
    assert!(pool.ptr_eq(&other));
    assert!(!pool.ptr_eq(&BlockPool::new(2, 64)));
    let _a = other.try_alloc().unwrap();
    assert_eq!(pool.available(), 1);
}

// ===================================================================================== shared blocks

#[test]
fn into_writable_of_a_shared_block_copies_and_returns_the_original_once() {
    let pool = BlockPool::new(2, 4096);
    let mut w = pool.try_alloc().unwrap();
    w.fill(7);
    let shared: SharedBlock<Buf> = w.freeze();
    let reader = shared.clone();

    let copy = shared.into_writable(); // still shared with `reader`: a heap copy
    assert!(!copy.is_pooled());
    assert_eq!(&copy[..], &reader[..]);
    assert_ne!(copy.as_ptr(), reader.as_ptr());
    assert_eq!(
        pool.available(),
        1,
        "the original is still held by `reader`"
    );

    drop(copy);
    assert_eq!(pool.available(), 1);
    drop(reader);
    assert_eq!(pool.available(), 2);
    assert_eq!(pool.stats().returned, 1, "returned exactly once");

    // The only holder: no copy, the pooled block itself.
    let w = pool.try_alloc().unwrap();
    let addr = w.as_ptr();
    let mine = w.freeze().into_writable();
    assert!(mine.is_pooled());
    assert_eq!(mine.as_ptr(), addr);
    let copy = mine.freeze().to_writable(); // the frozen original drops at the end of this line
    assert!(!copy.is_pooled());
    assert_eq!(
        pool.available(),
        2,
        "the original went home; the copy is not the pool's"
    );
}

#[test]
fn a_block_stays_out_while_any_holder_remains() {
    let pool = BlockPool::new(1, 64);
    let shared = pool.try_alloc().unwrap().freeze();
    let holders: Vec<_> = (0..8).map(|_| shared.clone()).collect();
    drop(shared);
    let barrier = Arc::new(Barrier::new(holders.len()));
    thread::scope(|s| {
        for h in holders {
            let barrier = &barrier;
            s.spawn(move || {
                barrier.wait();
                drop(h);
            });
        }
    });
    assert_eq!(pool.available(), 1);
    assert_eq!(pool.stats().returned, 1);
}

// ===================================================================================== lifetime

#[test]
fn a_buf_outlives_its_pool_handle() {
    let rec = Recording::default();
    let pool = BlockPool::with_alloc(2, 4096, rec.clone());
    let mut a = pool.try_alloc().unwrap();
    let b = pool.try_alloc().unwrap().freeze();
    drop(pool);
    assert_eq!(
        rec.ledger(|l| l.frees),
        0,
        "blocks are out: nothing freed yet"
    );

    fill(&mut a, 3);
    assert!(check(&a, 3));
    drop(a);
    assert_eq!(rec.ledger(|l| l.frees), 0, "one block is still out");
    let b2 = b.clone();
    drop(b);
    assert_eq!(rec.ledger(|l| l.frees), 0);
    drop(b2);
    rec.assert_all_freed_once();
    assert_eq!(rec.ledger(|l| l.allocs), 2);
}

#[test]
fn dropping_the_pool_with_every_block_home_frees_at_once() {
    let rec = Recording::default();
    let pool = BlockPool::with_alloc(3, 512, rec.clone());
    let other = pool.clone();
    drop(pool.try_alloc());
    drop(pool);
    assert_eq!(rec.ledger(|l| l.frees), 0, "a handle remains");
    drop(other);
    rec.assert_all_freed_once();
}

// ===================================================================================== allocators

#[test]
fn custom_allocator_sees_every_byte_freed_exactly_once() {
    let rec = Recording::default();
    let pool = BlockPool::with_alloc(8, 8192, rec.clone());
    assert_eq!(pool.kind(), MemKind::HostDma);
    assert_eq!(rec.ledger(|l| (l.allocs, l.bytes_allocated)), (8, 8 * 8192));

    let blocks: Vec<_> = (0..8).map(|_| pool.try_alloc().unwrap()).collect();
    let mut dma: Vec<u64> = blocks.iter().map(|b| b.dma_addr().unwrap()).collect();
    for b in &blocks {
        assert_eq!(b.dma_addr(), Some(0x8000_0000 + b.as_ptr() as u64));
        assert!(
            b.iter().all(|&x| x == 0),
            "the pool zeroes allocator memory"
        );
    }
    dma.sort();
    dma.dedup();
    assert_eq!(dma.len(), 8, "every block has its own device address");

    // Spread the last drops over threads, and drop the pool in the middle.
    let shared: Vec<_> = blocks.into_iter().map(|b| b.freeze()).collect();
    let copies: Vec<_> = shared.to_vec();
    drop(pool);
    thread::scope(|s| {
        for (a, b) in shared.into_iter().zip(copies) {
            s.spawn(move || {
                drop(a);
                drop(b);
            });
        }
    });
    rec.assert_all_freed_once();
}

#[test]
fn try_with_alloc_reports_exhaustion_and_gives_back_what_it_got() {
    let rec = Recording::failing_after(3);
    let err = BlockPool::try_with_alloc(5, 4096, rec.clone()).unwrap_err();
    assert_eq!(
        err,
        PoolAllocError {
            requested: 5,
            allocated: 3
        }
    );
    assert!(err.to_string().contains("3 of 5"));
    rec.assert_all_freed_once();

    let rec = Recording::failing_after(1);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        BlockPool::with_alloc(2, 64, rec.clone())
    }));
    assert!(panic.is_err());
    rec.assert_all_freed_once();
}

/// Hands out memory one byte past an aligned allocation.
struct Misaligned(Recording);
// SAFETY: the memory is valid for `bytes` bytes (one extra byte is allocated in front); the
// misalignment is the point of the test, and the pool must reject it.
unsafe impl BlockAlloc for Misaligned {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        let mem = self.0.alloc(bytes + 8)?;
        // SAFETY: within the allocation.
        let ptr = unsafe { mem.ptr.add(1) };
        Some(RawMem { ptr, ..mem })
    }
    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        // SAFETY: undoes `alloc`.
        let ptr = unsafe { mem.ptr.sub(1) };
        unsafe { self.0.free(RawMem { ptr, ..mem }, bytes + 8) }
    }
    fn kind(&self) -> MemKind {
        MemKind::Host
    }
}

#[test]
fn misaligned_allocator_memory_is_rejected_and_given_back() {
    let rec = Recording::default();
    let r = catch_unwind(AssertUnwindSafe(|| {
        BlockPool::with_alloc(2, 64, Misaligned(rec.clone()))
    }));
    let payload = r.unwrap_err();
    let msg = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("");
    assert!(msg.contains("8-byte aligned"), "{msg}");
    rec.assert_all_freed_once();
}

// ===================================================================================== waiting

#[test]
fn poll_alloc_registers_once_and_is_woken_by_a_free() {
    let pool = BlockPool::new(1, 64);
    let held = pool.try_alloc().unwrap();
    let count = Arc::new(CountWake::default());
    let waker = Waker::from(count.clone());
    // Miri: `Waker::from` and its clones get distinct vtable copies there, so the best-effort
    // `will_wake` (pointer equality) fails between them; poll with a clone, like the stored one.
    #[cfg(miri)]
    let waker = waker.clone();
    let mut cx = Context::from_waker(&waker);
    assert!(pool.poll_alloc(&mut cx).is_pending());
    assert!(pool.poll_alloc(&mut cx).is_pending());
    assert_eq!(pool.stats().waiting, 1, "the same waker is registered once");
    assert_eq!(pool.stats().waits, 2);

    drop(held);
    assert_eq!(count.0.load(SeqCst), 1, "woken exactly once");
    assert_eq!(pool.stats().waiting, 0);
    assert!(matches!(pool.poll_alloc(&mut cx), Poll::Ready(_)));
}

#[test]
fn every_registered_waiter_is_woken() {
    let pool = BlockPool::new(1, 64);
    let held = pool.try_alloc().unwrap();
    let counts: Vec<_> = (0..3).map(|_| Arc::new(CountWake::default())).collect();
    for c in &counts {
        let w = Waker::from(c.clone());
        assert!(pool.poll_alloc(&mut Context::from_waker(&w)).is_pending());
    }
    assert_eq!(pool.stats().waiting, 3);
    drop(held);
    for c in &counts {
        assert_eq!(c.0.load(SeqCst), 1);
    }
}

/// Counts into a shared counter. Each waker built by [`new_waker`] is distinct (`will_wake` is
/// false between them), like the new waker some executors and combinators pass on every poll.
struct NewWake(Arc<AtomicUsize>);
impl Wake for NewWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn new_waker(wakes: &Arc<AtomicUsize>) -> Waker {
    Waker::from(Arc::new(NewWake(Arc::clone(wakes))))
}

fn counters(n: usize) -> Vec<Arc<AtomicUsize>> {
    (0..n).map(|_| Arc::new(AtomicUsize::new(0))).collect()
}

fn loads(counters: &[Arc<AtomicUsize>]) -> Vec<usize> {
    counters.iter().map(|c| c.load(SeqCst)).collect()
}

/// `n` zeros with a 1 last: only the last of `n` wakers was woken, once.
fn last_once(n: usize) -> Vec<usize> {
    let mut v = vec![0; n];
    v[n - 1] = 1;
    v
}

/// An `Alloc` future polled with a new waker each time keeps one registration, and a free
/// wakes only the waker it was last polled with. Before, each poll added an entry (they
/// failed `will_wake` against each other) and the free woke them all.
#[test]
fn an_alloc_future_polled_with_new_wakers_keeps_one_registration() {
    let pool = BlockPool::new(1, 64);
    let held = pool.try_alloc().unwrap();
    let wakes = counters(20);
    let mut alloc = std::pin::pin!(pool.alloc_async());
    for c in &wakes {
        let w = new_waker(c);
        assert!(alloc
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending());
        assert_eq!(pool.stats().waiting, 1, "one registration per future");
    }
    assert_eq!(pool.stats().waits, 1, "one wait per alloc_async call");
    drop(held);
    assert_eq!(loads(&wakes), last_once(20), "only the last waker is woken");
    assert_eq!(pool.stats().waiting, 0);
    let w = new_waker(&wakes[0]);
    assert!(matches!(
        alloc.as_mut().poll(&mut Context::from_waker(&w)),
        Poll::Ready(_)
    ));
}

/// A waiting `Alloc` future dropped before it completes takes its registration back. Before,
/// it stayed until a returning block woke it.
#[test]
fn a_dropped_alloc_future_takes_its_registration_back() {
    let pool = BlockPool::new(1, 64);
    let held = pool.try_alloc().unwrap();
    let wakes = Arc::new(AtomicUsize::new(0));
    {
        let mut alloc = std::pin::pin!(pool.alloc_async());
        let w = new_waker(&wakes);
        assert!(alloc
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending());
        assert_eq!(pool.stats().waiting, 1);
    }
    assert_eq!(
        pool.stats().waiting,
        0,
        "the dropped future's registration is gone"
    );
    drop(held);
    assert_eq!(
        wakes.load(SeqCst),
        0,
        "nothing is woken for a future that is gone"
    );
}

/// An inlet polled with a new waker each time holds one registration in its pool, a free
/// wakes only the last waker, and the inlet takes its registration back when it drops.
#[test]
fn an_inlet_polled_with_new_wakers_keeps_one_pool_registration() {
    let pool = BlockPool::new(3, 64);
    let mut g = Graph::new();
    let inlet = g.inlet_with_pool(pool.clone());
    let q = g.queue(inlet, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g
        .start(&Runtime::new())
        .expect("the pool passes PoolTooSmall");
    let mut tx = running.inlet(inlet);
    let rx = running.outlet(out);
    // Every block is out, held here, so the inlet must wait.
    let mut held: Vec<_> = (0..3).map(|_| pool.try_alloc().unwrap()).collect();
    let wakes = counters(20);
    for c in &wakes {
        let w = new_waker(c);
        assert!(tx.poll_alloc(&mut Context::from_waker(&w)).is_pending());
        assert_eq!(pool.stats().waiting, 1, "one registration per inlet");
    }
    drop(held.pop());
    assert_eq!(loads(&wakes), last_once(20), "only the last waker is woken");
    let w = new_waker(&Arc::new(AtomicUsize::new(0)));
    let Poll::Ready(Ok(block)) = tx.poll_alloc(&mut Context::from_waker(&w)) else {
        panic!("the returned block goes to the inlet");
    };
    assert_eq!(pool.stats().waiting, 0);
    // Waiting again, then dropped: its registration goes with it.
    assert!(tx.poll_alloc(&mut Context::from_waker(&w)).is_pending());
    assert_eq!(pool.stats().waiting, 1);
    drop(tx);
    assert_eq!(
        pool.stats().waiting,
        0,
        "the dropped inlet's registration is gone"
    );
    drop((block, held, rx));
    let _ = within(10, move || running.wait().map(|_| ()));
}

/// A `poll_alloc` registration whose waker equals a waiting `Alloc` future's (one task polls
/// both, as `join!` does) is kept even when that future goes away or moves to another waker.
/// Before, `poll_alloc` skipped its registration for the future's equal entry, which the
/// future's drop (or next poll) then removed (or re-pointed) without a wake: the free woke
/// nothing, and the task that got `Pending` from `poll_alloc` slept with a block free.
#[test]
fn a_poll_alloc_registration_outlives_an_alloc_future_with_the_same_waker() {
    for repoint in [false, true] {
        let pool = BlockPool::new(1, 64);
        let held = pool.try_alloc().unwrap();
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = new_waker(&wakes);
        let mut cx = Context::from_waker(&waker);
        let mut alloc = Box::pin(pool.alloc_async());
        assert!(alloc.as_mut().poll(&mut cx).is_pending());
        assert!(pool.poll_alloc(&mut cx).is_pending());
        assert_eq!(
            pool.stats().waiting,
            2,
            "the future's entry and poll_alloc's"
        );
        let other = Arc::new(AtomicUsize::new(0));
        if repoint {
            // The future moves to another task's waker.
            let w = new_waker(&other);
            assert!(alloc
                .as_mut()
                .poll(&mut Context::from_waker(&w))
                .is_pending());
            assert_eq!(pool.stats().waiting, 2);
        } else {
            drop(alloc);
            assert_eq!(pool.stats().waiting, 1, "poll_alloc's entry stays");
        }
        drop(held);
        assert_eq!(
            wakes.load(SeqCst),
            1,
            "the free wakes the task that polled poll_alloc (repoint: {repoint})"
        );
        assert_eq!(other.load(SeqCst), usize::from(repoint));
        assert_eq!(pool.stats().waiting, 0);
    }
}

/// An inlet's `alloc_async` future dropped while it waits (a `select!`, a timeout) takes the
/// inlet's registration back, though the inlet lives on. Before, it stayed until a returning
/// block woke it, so `stats().waiting` counted a wait nobody was doing.
#[test]
fn an_inlet_alloc_async_dropped_while_waiting_takes_its_registration_back() {
    let pool = BlockPool::new(3, 64);
    let mut g = Graph::new();
    let inlet = g.inlet_with_pool(pool.clone());
    let q = g.queue(inlet, Queue::blocks(4));
    let out = g.outlet(q);
    let mut running = g
        .start(&Runtime::new())
        .expect("the pool passes PoolTooSmall");
    let mut tx = running.inlet(inlet);
    let rx = running.outlet(out);
    let held: Vec<_> = (0..3).map(|_| pool.try_alloc().unwrap()).collect();
    let wakes = Arc::new(AtomicUsize::new(0));
    {
        let mut alloc = Box::pin(tx.alloc_async());
        let w = new_waker(&wakes);
        assert!(alloc
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending());
        assert_eq!(pool.stats().waiting, 1);
    }
    assert_eq!(
        pool.stats().waiting,
        0,
        "the dropped future took the inlet's registration back"
    );
    drop(held);
    assert_eq!(
        wakes.load(SeqCst),
        0,
        "nothing woken for a wait that is gone"
    );
    // The inlet still allocates.
    let block = tx.try_alloc().expect("blocks are back");
    drop((block, tx, rx));
    let _ = within(10, move || running.wait().map(|_| ()));
}

/// An inlet's `alloc_blocking` that a stop ends with an error takes its registration back,
/// though the inlet lives on. Before, it stayed until a returning block or the inlet's drop.
#[test]
fn an_inlet_alloc_blocking_ended_by_a_stop_takes_its_registration_back() {
    use datastream_rs::flow::{Reason, Stop};
    within(20, || {
        let pool = BlockPool::new(3, 64);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(4));
        let out = g.outlet(q);
        let mut running = g
            .start(&Runtime::new())
            .expect("the pool passes PoolTooSmall");
        let mut tx = running.inlet(inlet);
        let rx = running.outlet(out);
        let h = running.handle();
        let held: Vec<_> = (0..3).map(|_| pool.try_alloc().unwrap()).collect();
        let p = pool.clone();
        let producer = thread::spawn(move || {
            let r = tx.alloc_blocking().map(|_| ());
            // Still holding the inlet.
            let waiting = p.stats().waiting;
            drop(tx);
            (r, waiting)
        });
        wait_until("the producer has registered", || pool.stats().waiting == 1);
        let _stop = h.stop(Stop::Abort(Reason::msg("test stop")));
        let (r, waiting) = producer.join().unwrap();
        assert!(r.is_err(), "the stop ends the wait: {r:?}");
        assert_eq!(waiting, 0, "the ended wait took its registration back");
        drop((held, rx));
        let _ = running.wait();
    });
}

#[test]
fn alloc_blocking_is_woken_by_a_drop_on_another_thread() {
    within(20, || {
        let pool = BlockPool::new(2, 4096);
        let held: Vec<_> = (0..2).map(|_| pool.try_alloc().unwrap()).collect();
        let p = pool.clone();
        let waiter = thread::spawn(move || {
            let mut b = p.alloc_blocking(PARK_FOR_AN_HOUR);
            fill(&mut b, 9);
            check(&b, 9)
        });
        // Registered means it parks (or is about to) with an hour's timeout: only the wake
        // can bring it back.
        wait_until("the allocator is registered", || pool.stats().waiting == 1);
        drop(held);
        assert!(waiter.join().unwrap());
        let s = pool.stats();
        assert_eq!(s.waits, 1, "one blocking call that waited counts once");
        assert_eq!(s.available, 2);
    });
}

#[test]
fn alloc_blocking_with_every_strategy() {
    let strategies = [
        WaitStrategy::Spin,
        WaitStrategy::Yield,
        WaitStrategy::Sleep(Duration::from_micros(50)),
        WaitStrategy::default(),
        PARK_FOR_AN_HOUR,
    ];
    for wait in strategies {
        within(20, move || {
            let pool = BlockPool::new(1, 64);
            let held = pool.try_alloc().unwrap();
            let p = pool.clone();
            let waiter = thread::spawn(move || p.alloc_blocking(wait).len());
            wait_until("the allocator waits", || pool.stats().waits == 1);
            drop(held);
            assert_eq!(waiter.join().unwrap(), 64, "{wait:?}");
        });
    }
}

#[test]
fn several_blocked_threads_all_get_served() {
    within(20, || {
        let pool = BlockPool::new(1, 64);
        let held = pool.try_alloc().unwrap();
        let served = Arc::new(AtomicUsize::new(0));
        let waiters: Vec<_> = (0..4)
            .map(|_| {
                let p = pool.clone();
                let served = served.clone();
                thread::spawn(move || {
                    let b = p.alloc_blocking(PARK_FOR_AN_HOUR);
                    served.fetch_add(1, SeqCst);
                    drop(b); // hands the only block to the next waiter
                })
            })
            .collect();
        wait_until("a waiter is registered", || pool.stats().waiting >= 1);
        drop(held);
        for w in waiters {
            w.join().unwrap();
        }
        assert_eq!(served.load(SeqCst), 4);
        assert_eq!(pool.available(), 1);
    });
}

#[test]
fn alloc_async_is_woken_by_a_drop() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let pool = BlockPool::new(1, 4096);
    let held = pool.try_alloc().unwrap();
    let p = pool.clone();
    let task = rt.spawn(async move {
        let mut b = p.alloc_async().await;
        fill(&mut b, 5);
        check(&b, 5)
    });
    wait_until("the task is registered", || pool.stats().waiting == 1);
    drop(held);
    let ok = rt
        .block_on(async { tokio::time::timeout(Duration::from_secs(10 * MIRI_SLACK), task).await })
        .expect("the task was not woken")
        .unwrap();
    assert!(ok);
    let s = pool.stats();
    // 0 if our drop landed between the task's registration and its recheck: the recheck then
    // found the block and the first poll was Ready (the loom models cover that window).
    assert!(s.waits <= 1, "one awaited allocation counts at most once");
    assert_eq!(s.available, 1);
}

// ===================================================================================== concurrency

#[test]
fn many_threads_dropping_at_once_conserve_credits() {
    let rec = Recording::default();
    let pool = BlockPool::with_alloc(64, 1024, rec.clone());
    const ROUNDS: u64 = 50;
    const THREADS: usize = 8;
    for _ in 0..ROUNDS {
        let mut blocks: Vec<_> = (0..64)
            .map(|_| pool.try_alloc().unwrap().freeze())
            .collect();
        assert_eq!(pool.available(), 0);
        let barrier = Barrier::new(THREADS);
        thread::scope(|s| {
            for _ in 0..THREADS {
                let mine: Vec<_> = blocks.drain(..64 / THREADS).collect();
                let barrier = &barrier;
                s.spawn(move || {
                    barrier.wait();
                    drop(mine);
                });
            }
        });
        assert_eq!(pool.available(), 64);
    }
    let s = pool.stats();
    assert_eq!(s.allocated, 64 * ROUNDS);
    assert_eq!(s.returned, 64 * ROUNDS);
    drop(pool);
    rec.assert_all_freed_once();
}

#[test]
fn contended_allocators_never_share_a_block() {
    within(30, || {
        const THREADS: u64 = 8;
        // Miri: interpreted fills are slow; fewer, smaller rounds keep the 8-on-5 contention.
        const ITERS: u64 = if cfg!(miri) { 400 } else { 20_000 };
        let pool = BlockPool::new(5, if cfg!(miri) { 512 } else { 4096 });
        // Half the blocks are last dropped here, on another thread, racing the workers' frees.
        let (to_dropper, dropper_rx) = mpsc::channel::<SharedBlock<Buf>>();
        let dropper = thread::spawn(move || dropper_rx.into_iter().for_each(drop));
        thread::scope(|s| {
            for t in 0..THREADS {
                let pool = &pool;
                let to_dropper = to_dropper.clone();
                s.spawn(move || {
                    for i in 0..ITERS {
                        // No park timeout to speak of: a lost wakeup hangs (and fails) the test.
                        let mut b = pool.alloc_blocking(PARK_FOR_AN_HOUR);
                        let seed = t << 32 | i;
                        fill(&mut b, seed);
                        if i % 8 == 0 {
                            thread::yield_now(); // let another thread run while we hold it
                        }
                        assert!(check(&b, seed), "a block was handed out twice");
                        if i % 2 == 0 {
                            let shared = b.freeze();
                            to_dropper.send(shared.clone()).unwrap();
                            drop(shared);
                        }
                    }
                });
            }
        });
        drop(to_dropper);
        dropper.join().unwrap();
        let s = pool.stats();
        assert_eq!(s.available, 5);
        assert_eq!(s.allocated, THREADS * ITERS);
        assert_eq!(s.returned, THREADS * ITERS);
        assert_eq!(s.min_available, 0);
    });
}

#[test]
fn tasks_contending_for_a_small_pool_all_finish() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap();
    let pool = BlockPool::new(3, 1024);
    // Miri: interpreted fills are slow; fewer rounds keep the 8-on-3 contention.
    const ROUNDS: u64 = if cfg!(miri) { 300 } else { 5000 };
    let done = rt.block_on(async {
        let tasks: Vec<_> = (0..8u64)
            .map(|t| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for i in 0..ROUNDS {
                        let mut b = pool.alloc_async().await;
                        fill(&mut b, t << 32 | i);
                        if i % 4 == 0 {
                            tokio::task::yield_now().await;
                        }
                        assert!(check(&b, t << 32 | i));
                    }
                })
            })
            .collect();
        tokio::time::timeout(Duration::from_secs(20 * MIRI_SLACK), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
    });
    done.expect("tasks hung on the pool");
    let s = pool.stats();
    assert_eq!(s.available, 3);
    assert_eq!(s.allocated, 8 * ROUNDS);
    assert_eq!(s.returned, 8 * ROUNDS);
}

#[test]
fn threads_and_tasks_share_one_pool() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let pool = BlockPool::new(2, 512);
    let task = {
        let pool = pool.clone();
        rt.spawn(async move {
            for _ in 0..20_000 {
                drop(pool.alloc_async().await);
            }
        })
    };
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let pool = pool.clone();
            thread::spawn(move || {
                for _ in 0..20_000 {
                    drop(pool.alloc_blocking(PARK_FOR_AN_HOUR));
                }
            })
        })
        .collect();
    within(20, move || {
        for t in threads {
            t.join().unwrap();
        }
    });
    rt.block_on(async { tokio::time::timeout(Duration::from_secs(20 * MIRI_SLACK), task).await })
        .expect("the task hung")
        .unwrap();
    assert_eq!(pool.available(), 2);
    assert_eq!(pool.stats().allocated, 60_000);
}

// ===================================================================================== in a graph

/// Checks each block's pattern and counts them.
struct Verify {
    seen: u64,
    bad: u64,
}
impl Processor for Verify {
    type In = Buf;
    type Out = ();
    fn process(&mut self, input: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
        if !check(&input, self.seen) {
            self.bad += 1;
        }
        self.seen += 1;
    }
}

/// Pooled blocks through a queue read in place by two subscribers: every block goes home once
/// both are done with it (and the queue has reclaimed its slot), and none is reused early.
#[test]
fn pooled_blocks_travel_through_a_graph_and_come_home() {
    within(30, || {
        // Miri: interpreted fills are slow; 200 still recycles each of the 24 blocks ~8 times.
        const N: u64 = if cfg!(miri) { 200 } else { 2000 };
        // More blocks than the queue has slots: a queue read in place drops passed blocks on
        // the producer's thread, during its pushes (see the pool module's integration notes).
        let pool = BlockPool::new(16 + 8, 4096);
        let mut g = Graph::new();
        let inlet = g.inlet::<Buf>();
        let q = g.queue(inlet, Queue::blocks(16));
        let a = g.add(Verify { seen: 0, bad: 0 });
        let b = g.add(Verify { seen: 0, bad: 0 });
        g.subscribe(q, a);
        g.subscribe(q, b);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        for i in 0..N {
            let mut block = pool.alloc_blocking(WaitStrategy::default());
            fill(&mut block, i);
            tx.push_shared(block.freeze()).unwrap();
        }
        tx.close().unwrap();
        let mut report = running.wait().unwrap();
        for node in [a, b] {
            let v = report.take(node).unwrap();
            assert_eq!((v.seen, v.bad), (N, 0));
        }
        drop(report);
        let s = pool.stats();
        assert_eq!(s.available, s.capacity, "every block came home");
        assert_eq!(s.allocated, N);
        assert_eq!(s.returned, N);
    });
}

// ============================================================ adversarial-review regressions

/// Regression tests for the adversarial review of pooled inlets: each names its finding
/// (`AC-n`, `Mn`, `FA-n`) and fails without that finding's fix, or pins down a property the
/// review checked and found sound. Waits are bounded and only guard against hangs.
mod review_fixes {
    use std::sync::atomic::{
        AtomicBool, AtomicU64,
        Ordering::{Acquire, Release, SeqCst},
    };
    use std::sync::{mpsc, Arc};
    use std::task::{Context, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use datastream_rs::flow::{
        BlockPool, Buf, Emitter, FlowError, Graph, Input, Processor, Queue, Reason, Runtime, Stop,
    };

    /// Runs `f` on a helper thread; `None` if it did not finish within `secs`.
    fn try_within<T: Send + 'static>(
        secs: u64,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            let _ = tx.send(r);
        });
        match rx.recv_timeout(Duration::from_secs(secs * crate::MIRI_SLACK)) {
            Ok(Ok(v)) => Some(v),
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => None,
        }
    }

    fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
        try_within(secs, f).expect("did not finish in time (hang)")
    }

    /// Polls `cond` until it holds (a hang guard: the condition is the synchronization).
    fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let t0 = Instant::now();
        while !cond() {
            assert!(
                t0.elapsed() < Duration::from_secs(20 * crate::MIRI_SLACK),
                "timed out waiting for {what}"
            );
            thread::yield_now();
        }
    }

    /// A waker that records that it was woken.
    #[derive(Default)]
    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Release);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Release);
        }
    }
    fn flag_waker() -> (Arc<Flag>, Waker) {
        let f = Arc::new(Flag::default());
        let w = Waker::from(Arc::clone(&f));
        (f, w)
    }

    /// Counts blocks.
    #[derive(Default)]
    struct CountBuf(u64);
    impl Processor for CountBuf {
        type In = Buf;
        type Out = ();
        fn process(&mut self, _: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
            self.0 += 1;
        }
    }

    /// Passes blocks on, counting them.
    #[derive(Default)]
    struct PassBuf(u64);
    impl Processor for PassBuf {
        type In = Buf;
        type Out = Buf;
        fn process(&mut self, input: Input<'_, Buf>, out: &mut Emitter<'_, Buf>) {
            self.0 += 1;
            out.forward(input);
        }
    }

    /// Blocks on its first block until the gate opens, then counts.
    struct GatedBuf {
        gate: Option<mpsc::Receiver<()>>,
        seen: u64,
    }
    impl Processor for GatedBuf {
        type In = Buf;
        type Out = ();
        fn process(&mut self, _: Input<'_, Buf>, _: &mut Emitter<'_, ()>) {
            if let Some(gate) = self.gate.take() {
                let _ = gate.recv();
            }
            self.seen += 1;
        }
    }

    // ---------------------------------------------------------------------------------- AC-2
    //
    // AC-2: `stop(Abort)` did not wake a task parked in `poll_alloc` (its waker sat in the
    // pool's waiter list, which only a returning block wakes).

    #[test]
    fn ac2_stop_abort_wakes_a_producer_parked_in_poll_alloc() {
        within(20, || {
            let pool = BlockPool::new(4, 64);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(2));
            let check = g.add(CountBuf::default());
            g.subscribe(q, check);
            let mut running = g.start(&Runtime::new()).expect("start");
            let mut tx = running.inlet(inlet);
            let h = running.handle();
            // The producer holds every block (filling them, say) and asks for one more.
            let mut held = Vec::new();
            while let Some(b) = tx.try_alloc() {
                held.push(b);
                assert!(held.len() <= 4);
            }
            let (flag, waker) = flag_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(tx.poll_alloc(&mut cx).is_pending());
            let _stop = h.stop(Stop::Abort(Reason::msg("test stop")));
            assert!(
                flag.0.load(Acquire),
                "stop(Abort) did not wake the task parked in Inlet::poll_alloc"
            );
            let after = tx.poll_alloc(&mut cx).map(|r| r.map(|_| ()));
            assert!(
                matches!(after, std::task::Poll::Ready(Err(FlowError::Aborted(_)))),
                "{after:?}"
            );
            drop(held);
            drop(tx);
            let _ = running.wait();
        });
    }

    // ---------------------------------------------------------------------------------- AC-3
    //
    // AC-3: a pooled producer waiting for a block was never told that its stream was
    // cancelled, and the blocks left unread in the cancelled queue never went back to the
    // pool: `alloc_blocking` looped forever and the graph never ended.

    #[test]
    fn ac3_pooled_producer_learns_its_stream_was_cancelled() {
        let pool = BlockPool::new(3, 64);
        let mut g = Graph::new();
        let inlet = g.inlet_with_pool(pool.clone());
        let q = g.queue(inlet, Queue::blocks(4));
        let out = g.outlet(q);
        let mut running = g
            .start(&Runtime::new())
            .expect("the pool passes PoolTooSmall");
        let mut tx = running.inlet(inlet);
        let rx = running.outlet(out);
        // The outlet never reads: every block ends up in the queue.
        let mut pushed = 0;
        while let Some(b) = tx.try_alloc() {
            tx.push_shared(b.freeze()).expect("push");
            pushed += 1;
            assert!(pushed <= 3);
        }
        assert_eq!(pool.available(), 0, "every block is in the queue");
        // The only subscriber leaves: the stream is cancelled.
        drop(rx);
        let r = try_within(10, move || {
            let r = tx.alloc_blocking().map(|_| ());
            (r, tx)
        });
        let Some((r, tx)) = r else {
            panic!(
                "alloc_blocking never returned after the queue's only subscriber left; {} of \
                 3 blocks are back in the pool",
                pool.available()
            );
        };
        assert!(matches!(r, Err(FlowError::Cancelled(_))), "{r:?}");
        assert_eq!(
            pool.available(),
            3,
            "the cancelled queue's blocks went home"
        );
        drop(tx);
        let _ = within(10, move || running.wait().map(|_| ()));
    }

    /// AC-3 for a task: `poll_alloc` is woken by the cancellation and fails with `Cancelled`.
    #[test]
    fn ac3_poll_alloc_is_woken_when_the_stream_is_cancelled() {
        within(20, || {
            let pool = BlockPool::new(3, 64);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(4));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).expect("start");
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            while let Some(b) = tx.try_alloc() {
                tx.push_shared(b.freeze()).expect("push");
            }
            let (flag, waker) = flag_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(tx.poll_alloc(&mut cx).is_pending());
            drop(rx);
            assert!(
                flag.0.load(Acquire),
                "poll_alloc not woken when the only subscriber left"
            );
            let after = tx.poll_alloc(&mut cx).map(|r| r.map(|_| ()));
            assert!(
                matches!(after, std::task::Poll::Ready(Err(FlowError::Cancelled(_)))),
                "{after:?}"
            );
            drop(tx);
            let _ = running.wait();
        });
    }

    // ------------------------------------------------------------------------------ FA-2 / M4
    //
    // FA-2 / M4: a `GraphHandle` that outlived its graph kept every queue (through the
    // topology), and with them the pooled blocks still in their slots: the pool's credits did
    // not come home when the graph ended, only when the last handle dropped.

    #[test]
    fn fa2_m4_graph_handle_does_not_keep_pool_credits_after_the_graph_ended() {
        let mut results = Vec::new();
        for pipe_written in [false, true] {
            results.push(within(30, move || {
                const CREDITS: usize = 64;
                let pool = BlockPool::new(CREDITS, 256);
                let mut g = Graph::new();
                let inlet = g.inlet_with_pool(pool.clone());
                let q = if pipe_written {
                    let qa = g.queue(inlet, Queue::blocks(16));
                    let pass = g.add(PassBuf::default());
                    g.subscribe(qa, pass);
                    g.queue(pass, Queue::blocks(16))
                } else {
                    g.queue(inlet, Queue::blocks(16))
                };
                // Two subscribers: blocks are read in place and stay in their slots until the
                // producer reclaims them or the queue goes away.
                let a = g.add(CountBuf::default());
                let b = g.add(CountBuf::default());
                g.subscribe(q, a);
                g.subscribe(q, b);
                let mut running = g.start(&Runtime::new()).unwrap();
                let handle = running.handle(); // e.g. kept by a control thread
                let mut tx = running.inlet(inlet);
                for _ in 0..10 {
                    let blk = tx.alloc_blocking().unwrap();
                    tx.push_shared(blk.freeze()).unwrap();
                }
                tx.flush();
                // Both read everything (in place) before the close, so neither takes the tail
                // by value when the other leaves.
                wait_until("both subscribers read every block", || {
                    handle.with_processor(&a, |c| c.0).unwrap() == 10
                        && handle.with_processor(&b, |c| c.0).unwrap() == 10
                });
                tx.close().unwrap();
                let mut report = running.wait().unwrap();
                assert_eq!(report.take(a).unwrap().0, 10);
                assert_eq!(report.take(b).unwrap().0, 10);
                drop(report);
                assert!(handle.is_finished());
                let with_handle = pool.available();
                drop(handle);
                (pipe_written, with_handle, pool.available())
            }));
        }
        assert_eq!(
            results,
            vec![(false, 64, 64), (true, 64, 64)],
            "(pipe_written, credits home while a handle lives, credits home once it drops)"
        );
    }

    /// M4 with a longer stream: 100 pooled blocks through an in-place queue of 64 slots.
    #[test]
    fn m4_live_handle_keeps_no_pool_credits_after_the_graph_ended() {
        let (with_handle, after_drop, capacity) = within(20, || {
            let pool = BlockPool::new(128, 4096);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(64));
            let a = g.add(CountBuf::default());
            let b = g.add(CountBuf::default());
            g.subscribe(q, a);
            g.subscribe(q, b);
            let mut running = g.start(&Runtime::new()).expect("valid graph");
            let handle = running.handle();
            let mut tx = running.inlet(inlet);
            for _ in 0..100 {
                let block = tx.alloc_blocking().unwrap();
                tx.push_shared(block.freeze()).unwrap();
            }
            tx.flush();
            wait_until("both subscribers read every block", || {
                handle.with_processor(&a, |c| c.0).unwrap() == 100
                    && handle.with_processor(&b, |c| c.0).unwrap() == 100
            });
            tx.close().unwrap();
            running.wait().unwrap();
            let with_handle = pool.available();
            drop(handle);
            (with_handle, pool.available(), pool.capacity())
        });
        assert_eq!(after_drop, capacity);
        assert_eq!(
            with_handle,
            capacity,
            "{} pool blocks stay out after the graph ended while a GraphHandle lives",
            capacity - with_handle
        );
    }

    // ---------------------------------------------------------------------------------- FA-5
    //
    // FA-5 (sound): an edit on an inlet's segment completes while the inlet's producer waits
    // for a block from an empty pool (inlets waiting on a pool let go of the segment).

    #[cfg(feature = "tokio")]
    #[test]
    fn fa5_edit_completes_while_the_producer_waits_on_an_empty_pool() {
        for on_task in [false, true] {
            within(30, move || {
                const CREDITS: usize = 6;
                const N: u64 = 20;
                let tokio = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                let pool = BlockPool::new(CREDITS, 256);
                let (gate_tx, gate_rx) = mpsc::channel();
                let mut g = Graph::new();
                let inlet = g.inlet_with_pool(pool.clone());
                let pass = g.add(PassBuf::default());
                let e = g.connect(inlet, pass);
                let q = g.queue(pass, Queue::blocks(64).wake_batch(4));
                let sink = g.add(GatedBuf {
                    gate: Some(gate_rx),
                    seen: 0,
                });
                g.subscribe(q, sink);
                let mut running = g.start(&Runtime::new()).unwrap();
                let h = running.handle();
                let mut tx = running.inlet(inlet);
                let pushed = Arc::new(AtomicU64::new(0));
                let p2 = Arc::clone(&pushed);
                let producer: Box<dyn FnOnce() + Send> = if on_task {
                    let task = tokio.spawn(async move {
                        for i in 0..N {
                            let b = tx.alloc_async().await.unwrap();
                            tx.send_shared(b.freeze()).await.unwrap();
                            p2.store(i + 1, SeqCst);
                        }
                        tx.close_async().await.unwrap();
                    });
                    let handle = tokio.handle().clone();
                    Box::new(move || handle.block_on(task).unwrap())
                } else {
                    let t = thread::spawn(move || {
                        for i in 0..N {
                            let b = tx.alloc_blocking().unwrap();
                            tx.push_shared(b.freeze()).unwrap();
                            p2.store(i + 1, SeqCst);
                        }
                        tx.close().unwrap();
                    });
                    Box::new(move || t.join().unwrap())
                };
                wait_until("every credit is out", || {
                    pool.available() == 0 && pushed.load(SeqCst) == CREDITS as u64
                });
                let m = h.insert(&e, PassBuf::default()).wait().unwrap();
                assert_eq!(m.switch_seq, CREDITS as u64, "on_task={on_task}");
                gate_tx.send(()).unwrap();
                producer();
                let mut report = running.wait().unwrap();
                assert_eq!(report.take(sink).unwrap().seen, N);
                assert_eq!(report.take(m.value).unwrap().0, N - CREDITS as u64);
            });
        }
    }

    // --------------------------------------------------------------------------------- FA-15
    //
    // FA-15 (documented behaviour): `alloc_blocking` on a `Buf` inlet built without a pool
    // panics (it is a programming error, documented on the method).

    #[test]
    fn fa15_alloc_on_an_inlet_without_a_pool_panics() {
        let mut g = Graph::new();
        let inlet = g.inlet::<Buf>();
        let q = g.queue(inlet, Queue::blocks(4));
        let sink = g.add(CountBuf::default());
        g.subscribe(q, sink);
        let mut running = g.start(&Runtime::new()).unwrap();
        let mut tx = running.inlet(inlet);
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = tx.alloc_blocking();
        }));
        assert!(r.is_err(), "expected the documented panic");
        tx.close().unwrap();
        running.wait().unwrap();
    }

    // ------------------------------------------------------------------ round 2: L-4
    //
    // L-4: a thread in `alloc_blocking` parked on the pool's waiter list and the queues'
    // producer slots only, never on the segment's driver slot, so `stop(Abort)` (which wakes
    // the driver slot) left it asleep for its whole `WaitStrategy::Block` timeout.

    #[test]
    fn l4_stop_abort_wakes_a_thread_in_alloc_blocking() {
        within(60, || {
            let pool = BlockPool::new(4, 64);
            let mut g = Graph::new();
            let inlet = g.inlet_with_pool(pool.clone());
            let q = g.queue(inlet, Queue::blocks(4));
            let out = g.outlet(q);
            let mut running = g.start(&Runtime::new()).unwrap();
            let mut tx = running.inlet(inlet);
            let rx = running.outlet(out);
            let h = running.handle();
            tx.set_wait(datastream_rs::flow::WaitStrategy::Block {
                batch: 64,
                timeout: Duration::from_secs(30),
            });
            // The producer holds every block (filling them) and asks for one more.
            let mut held = Vec::new();
            while let Some(b) = tx.try_alloc() {
                held.push(b);
            }
            let producer = thread::spawn(move || tx.alloc_blocking().map(|_| ()));
            thread::sleep(Duration::from_millis(300));
            assert!(!producer.is_finished(), "alloc_blocking waits for a block");
            let _stop = h.stop(Stop::Abort(Reason::msg("stop")));
            let r = try_within(5, move || producer.join().unwrap());
            drop(held);
            drop(rx);
            assert!(
                matches!(r, Some(Err(FlowError::Aborted(_)))),
                "L-4: a thread in alloc_blocking (Block, 30 s timeout) was not woken by \
                 stop(Abort) within 5 s: {r:?}"
            );
            let ended = try_within(10, move || running.wait().map(|_| ()));
            assert!(
                matches!(ended, Some(Err(FlowError::Aborted(_)))),
                "{ended:?}"
            );
        });
    }

    // ================================================================= round 3
    //
    // `BuildError::PoolTooSmall` checked each pooled inlet against its pool's full capacity,
    // also when several inlets share one pool (clones of one `BlockPool`): each passed alone,
    // and together they could hold more than the pool. The check now sums the needs of every
    // inlet that shares a pool.
    mod round3 {
        use super::*;
        use datastream_rs::flow::BuildError;
        use std::sync::atomic::AtomicUsize;

        /// The `need` that `PoolTooSmall` reports for one pooled inlet writing `cfg`, read from
        /// the check itself (a one-block pool is always too small).
        fn pool_need(cfg: Queue) -> usize {
            let mut g = Graph::new();
            let i = g.inlet_with_pool(BlockPool::new(1, 64));
            let q = g.queue(i, cfg);
            let _o = g.outlet(q);
            match g.start(&Runtime::new()) {
                Err(BuildError::PoolTooSmall { need, .. }) => need,
                Err(e) => panic!("unexpected build error {e}"),
                Ok(_) => panic!("a one-block pool passed PoolTooSmall"),
            }
        }

        /// Two pooled inlets `a` and `b`, each into a `cfg` queue read by an outlet; starts the
        /// graph and ends it again.
        fn start_two_inlets(a: BlockPool, b: BlockPool, cfg: Queue) -> Result<(), BuildError> {
            let mut g = Graph::new();
            let ia = g.inlet_with_pool(a);
            let ib = g.inlet_with_pool(b);
            g.name(ia, "a").name(ib, "b");
            for i in [ia, ib] {
                let q = g.queue(i, cfg);
                let _ = g.outlet(q);
            }
            let running = g.start(&Runtime::new())?;
            // Closes the untaken inlets and leaves the untaken outlets.
            let _ = running.wait();
            Ok(())
        }

        #[test]
        fn pool_too_small_sums_the_inlets_that_share_a_pool() {
            within(30, || {
                for cfg in [Queue::blocks(8), Queue::blocks(8).owned_delivery(false)] {
                    let need = pool_need(cfg);
                    // A pool of `need` blocks for each inlet passes.
                    assert!(start_two_inlets(
                        BlockPool::new(need, 64),
                        BlockPool::new(need, 64),
                        cfg
                    )
                    .is_ok());
                    // One pool of `need` blocks for both does not: they hold `2 * need`.
                    let shared = BlockPool::new(need, 64);
                    match start_two_inlets(shared.clone(), shared, cfg) {
                        Err(BuildError::PoolTooSmall {
                            inlet,
                            capacity,
                            need: n,
                        }) => {
                            assert_eq!((capacity, n), (need, 2 * need));
                            assert_eq!(inlet, "a and b");
                        }
                        Err(e) => panic!("unexpected build error {e}"),
                        Ok(()) => panic!(
                            "two inlets that need {need} blocks each were accepted on one \
                             shared pool of {need} blocks"
                        ),
                    }
                    // One pool that covers both passes.
                    let shared = BlockPool::new(2 * need, 64);
                    assert!(start_two_inlets(shared.clone(), shared, cfg).is_ok());
                }
            });
        }

        /// One producer task demultiplexing into two pooled inlets whose queues are read in
        /// place (owned delivery off), free-running consumers: a burst of 8 into B (read at
        /// once; its blocks stay in B's slots until B's producer pushes again), then 32 into
        /// A. With one shared pool of a single inlet's need (which the check used to accept)
        /// A's allocation waited forever: only this very task could free B's slots. A shared
        /// pool of the summed need, the size the check now asks for, completes. Returns
        /// (blocks sent into A, blocks A's consumer got).
        fn demux_into_two_in_place_inlets(capacity: usize) -> Option<(usize, usize)> {
            let cfg = Queue::blocks(8).owned_delivery(false);
            try_within(10, move || {
                let pool = BlockPool::new(capacity, 64);
                let mut g = Graph::new();
                let ia = g.inlet_with_pool(pool.clone());
                let ib = g.inlet_with_pool(pool);
                let qa = g.queue(ia, cfg);
                let qb = g.queue(ib, cfg);
                let oa = g.outlet(qa);
                let ob = g.outlet(qb);
                let mut running = g.start(&Runtime::new()).expect("the pool covers both");
                let mut tx_a = running.inlet(ia);
                let mut tx_b = running.inlet(ib);
                let mut rx_a = running.outlet(oa);
                let mut rx_b = running.outlet(ob);
                let read_b = Arc::new(AtomicUsize::new(0));
                let consumer_b = thread::spawn({
                    let read_b = Arc::clone(&read_b);
                    move || {
                        while rx_b.recv().is_ok() {
                            read_b.fetch_add(1, SeqCst);
                        }
                    }
                });
                let consumer_a = thread::spawn(move || {
                    // Starts a little late, then reads as fast as blocks come.
                    thread::sleep(Duration::from_millis(200));
                    let mut n = 0;
                    while rx_a.recv().is_ok() {
                        n += 1;
                    }
                    n
                });
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let sent_a = rt.block_on(async {
                    for _ in 0..8 {
                        let b = tx_b.alloc_async().await.expect("alloc B");
                        tx_b.send_shared(b.freeze()).await.expect("send B");
                    }
                    tx_b.flush_async().await.expect("flush B");
                    while read_b.load(SeqCst) < 8 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    let mut sent = 0;
                    for _ in 0..32 {
                        let b = tx_a.alloc_async().await.expect("alloc A");
                        tx_a.send_shared(b.freeze()).await.expect("send A");
                        sent += 1;
                    }
                    tx_a.close_async().await.expect("close A");
                    tx_b.close_async().await.expect("close B");
                    sent
                });
                let got_a = consumer_a.join().unwrap();
                consumer_b.join().unwrap();
                let _ = running.wait();
                (sent_a, got_a)
            })
        }

        #[test]
        fn a_shared_pool_of_the_summed_need_stays_live() {
            let need = pool_need(Queue::blocks(8).owned_delivery(false));
            assert_eq!(demux_into_two_in_place_inlets(2 * need), Some((32, 32)));
        }
    }
}
