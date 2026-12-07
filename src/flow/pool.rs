//! Fixed-size byte blocks and the pools that recycle them (phase B3): [`Buf`], [`BlockPool`],
//! [`BlockAlloc`].
//!
//! A [`BlockPool`] owns `count` blocks of `block_bytes` bytes, allocated once when it is built.
//! [`try_alloc`](BlockPool::try_alloc) and its waiting forms hand one out as a
//! [`WritableBlock<Buf>`]: fill it, [`freeze`](WritableBlock::freeze) it into a
//! [`SharedBlock<Buf>`](crate::SharedBlock) and push it into a graph. The block goes back to its
//! pool when the last handle to it drops. `SharedBlock` is v0.2's `Arc`, so `Buf::drop` runs
//! only after every holder has let go: every subscriber of every queue, the stash of a full
//! queue, a device with a job in flight. A pool is therefore a set of credits (decision D7): an
//! empty pool is a full queue, and whoever allocates from it is paced by the slowest holder.
//!
//! ```
//! use datastream_rs::flow::pool::BlockPool;
//! use datastream_rs::WaitStrategy;
//!
//! let pool = BlockPool::new(8, 4096); // 8 blocks of 4 KiB, allocated once
//! let mut block = pool.alloc_blocking(WaitStrategy::default());
//! block.as_words_mut().fill(0x5a5a); // a fresh block is full length: 4096 bytes
//! let shared = block.freeze(); // a SharedBlock<Buf>, ready to push into a graph
//! let reader = shared.clone();
//! drop(shared);
//! assert_eq!(pool.available(), 7); // `reader` still holds the block
//! drop(reader);
//! assert_eq!(pool.available(), 8); // the last holder gave it back
//! ```
//!
//! # Memory
//!
//! - [`BlockPool::new`] makes one allocation of host memory, 4 KiB aligned. Each block starts on
//!   a 128-byte boundary, so two blocks never share a cache line or an adjacent-line prefetch
//!   pair. When `block_bytes` is a multiple of 4 KiB, every block is page aligned.
//! - [`BlockPool::with_alloc`] takes each block from a [`BlockAlloc`]: pinned, huge-page or DMA
//!   memory. A block's device address travels with it ([`Buf::dma_addr`]).
//! - Every block is zeroed once, when the pool is built. So every byte of a block is always
//!   initialized and [`Buf::set_len`] can be safe, and the pages fault in then rather than in the
//!   first pass through the pool.
//! - The memory is freed when the last [`BlockPool`] handle and the last outstanding [`Buf`] are
//!   both gone, whichever goes last. A `Buf` may outlive every handle to its pool.
//! - [`Buf::heap`] makes an unpooled block (64-byte aligned, freed on drop). Cloning any `Buf`
//!   makes a heap copy. That is what
//!   [`SharedBlock::into_writable`](crate::SharedBlock::into_writable) does when the block is
//!   shared: the pooled original stays with its other holders and goes home exactly once, when
//!   the last of them drops it; the copy never enters the pool.
//!
//! # Waiting
//!
//! [`try_alloc`](BlockPool::try_alloc) never waits. [`alloc_blocking`](BlockPool::alloc_blocking)
//! backs off like an idle pipe thread (a short exponential spin, four yields, then parking for
//! [`WaitStrategy::Block`]). [`poll_alloc`](BlockPool::poll_alloc) and
//! [`alloc_async`](BlockPool::alloc_async) register the task's waker. Waiters are woken by the
//! `Buf::drop` that returns a block, without lost wakeups (see the protocol below); every waiter
//! registered at that moment is woken, and the ones that lose the race for the block register
//! again. Waiters are expected to be few (the producers of a graph), so this costs little and
//! keeps the free path simple.
//!
//! Polled with the pipe heads' "try" context (`pipe::try_waker`, which `Pipe::try_run` uses), a
//! pool registers nothing, so a device stage can probe its output pool without arming a wakeup
//! (E6 trait amendment 1).
//!
//! # The free list, and why it is built this way
//!
//! E6 measured a `Mutex<Vec<u32>>` pool with an `Arc` to the pool in every `Buf` at 16.25 GB/s,
//! against 20.25 GB/s for v0.2's in-order "recycle" source (4 KiB blocks, 4 consumers, every
//! free on the producer thread, so all uncontended): about 50 ns per block, on the producer's
//! critical path. Per block it paid two lock/unlock pairs and an `Arc` clone and drop: six
//! locked read-modify-writes, each of which also waits for the store buffer to drain (after a
//! source fills a 4 KiB block, that is every one of the block's 64 line writes). It also found
//! that the order matters once the pool outgrows the cache: a FIFO free list cycles every block
//! through L3 (68 MiB at 64 KiB x 1088) and lost 42% to LIFO, which reuses the warmest block.
//!
//! This pool's free list is a LIFO stack of block indices, linked through a `next` array, whose
//! top, length and two flags share one 64-bit word (`Shared::head`):
//!
//! | bits | field |
//! |---|---|
//! | 0..32 | index of the top block (`NIL` when empty) |
//! | 32..62 | number of free blocks |
//! | 62 | `WAITING`: a waiter is registered and needs a wake |
//! | 63 | `CLOSED`: every [`BlockPool`] handle has been dropped |
//!
//! - **Free (`Buf::drop`)**: one compare-and-swap that pushes the block. The same CAS reads
//!   `WAITING`, so a free costs no other atomic and no fence when nobody waits, and waiters
//!   and freers meet on a single memory location: there is no store-buffering (Dekker) pair.
//! - **Allocate**: an allocator lock (one CAS to take it, a plain store to release it; the
//!   critical section is one CAS and two plain counter stores) plus one CAS that pops the top.
//!   The lock makes the stack single-consumer, and that is what makes it ABA-free without a
//!   version tag: pushers only ever push blocks they own, and only the lock holder pops, so a
//!   block cannot be popped and pushed back between a pop's read of `next[top]` and its CAS.
//!   That frees the word's bits for the count and the flags.
//! - **No reference count per block.** A `Buf` holds a plain pointer to its pool. The count and
//!   `CLOSED` in the same word tell exactly one party (the last handle's drop, or the push of
//!   the last outstanding block) that the pool is closed with every block home, and that party
//!   frees it.
//! - **Exact statistics for free.** The count makes [`available`](BlockPool::available) one
//!   load, and every pop sees the exact number left, so the minimum is exact too.
//!
//! So an allocation costs two locked RMWs (the lock and the pop) and a free one, against six in
//! the E6 prototype; with one allocator the lock's line stays in that thread's cache. The
//! alternatives, and why not:
//!
//! - *A tagged lock-free stack* (pops without the lock): one RMW per allocation, but the version
//!   tag needs the bits the count and flags use (the dozen or so left beside them would wrap
//!   within one preempted pop, so they would not rule out ABA). Statistics and lifetime would
//!   then cost two more RMWs elsewhere: a counter, or an `Arc` per block.
//! - *A bounded MPMC array queue*: FIFO, which E6 found 42% slower at 64 KiB.
//! - *Per-thread or per-handle caches*: a cached block is invisible to an allocator waiting on
//!   another thread, so caches hoard credits. That breaks the credit accounting (D7) and the
//!   `PoolTooSmall` arithmetic, and two producers sharing one DMA pool could deadlock.
//! - *In-order reclaim* (v0.2's recycle: reuse the oldest pushed block once it is unique): no
//!   atomics beyond the `Arc`, but FIFO and single-producer, and it is a source pattern on
//!   [`SharedBlock::try_into_writable`](crate::SharedBlock::try_into_writable) rather than a
//!   pool. E6 recommends keeping it for CPU-only sources; pools are for DMA memory and credits.
//!
//! Not measured here (the lead measures): the real cost against recycle, and cross-thread frees
//! (owned delivery hands a block to its only subscriber, which then frees it on its own thread;
//! the head word then moves between two cores once per allocation and once per free, as any
//! shared free list must).
//!
//! # Using a pool from an inlet or a device
//!
//! **Inlet, bring-your-own-buffer**: [`Graph::inlet_with_pool`](super::Graph::inlet_with_pool)
//! makes an inlet that holds a clone of the pool and hands out its blocks
//! ([`Inlet::alloc_blocking`](super::Inlet::alloc_blocking),
//! [`alloc_async`](super::Inlet::alloc_async), [`poll_alloc`](super::Inlet::poll_alloc),
//! [`try_alloc`](super::Inlet::try_alloc)). The fast path is one pop and keeps the inlet's
//! segment lock. When the pool is empty the inlet, before it waits:
//!
//! - pushes stashed blocks if there is room (registering on the full queues if not), so a
//!   stash never holds the producer's own credit hostage;
//! - makes its queue writers drop the blocks every subscriber has passed: a queue read in place
//!   by several subscribers (or with owned delivery off) otherwise keeps up to its slot
//!   capacity of passed blocks until the producer pushes again (E6 deviation 6);
//! - flushes: everything it pushed is visible and parked consumers are woken (E5: waiting
//!   silently starves consumers whose wake batch is not yet full);
//! - lets go of its segment lock, so editors get in while it waits (G7).
//!
//! It then waits on the pool's waiter list (and, with a stash, on the full queues), and repeats
//! the above at each wakeup. `Graph::start` refuses a pool smaller than what the graph can hold
//! out of it at once (`BuildError::PoolTooSmall`, which states the rule: the block being filled,
//! each first queue's slot capacity if read in place or its effective wake batch otherwise,
//! each lossy tap's capacity, each device's window, summed over every inlet the pool is lent
//! to). [`PoolStats::min_available`] and
//! [`PoolStats::waits`] are the run-time evidence.
//!
//! **Device**: a device owns its pools, built over its DMA allocator with
//! [`BlockPool::with_alloc`], and lends the input pool to producers (BYOB; E6 measured 2.15x
//! over bounce copies at 4 KiB).
//!
//! - `Device::submit(input: &SharedBlock<Buf>)` reads [`input.dma_addr()`](Buf::dma_addr)
//!   (`None` means host memory: bounce it). The device stage keeps the `SharedBlock` until the
//!   block's completion, which alone keeps it out of the pool while the card reads it.
//! - `Device::poll_ready(cx, next)` reserves the output block with the output pool's
//!   [`poll_alloc`](BlockPool::poll_alloc): the output credit. Probed with the try context it
//!   registers nothing.
//! - `Device::quiesce` / `poll_quiesce` run before the in-flight `SharedBlock`s are dropped, so
//!   no block returns to the pool while the card may still touch it. A quiesce that panics or
//!   never completes leaks those blocks instead: their capacity never returns to the pool (see
//!   "Ownership" in [`device`](super::device)).
//!
//! Device-only (unmappable) memory needs a payload without `Deref`, so that no CPU stage can read
//! it; that is a separate type, not a `Buf`.
//!
//! # Safety argument
//!
//! - **One owner per block.** A block index is out of the free list exactly while one `Buf`
//!   owns it: a pop under the allocator lock moves it from the list to a new `Buf`, and that
//!   `Buf`'s drop (which runs once: `Buf` is not `Copy`, and `SharedBlock` drops its payload only
//!   when the last `Arc` goes) pushes it back. `Buf` hands out `&[u8]` through `&self` and
//!   `&mut [u8]` only through `&mut self`, like `Vec<u8>`.
//! - **Happens-before across reuse.** The last holder's accesses happen-before its push (a
//!   Release CAS; `Arc`'s drop has already ordered every other holder's reads before the drop).
//!   Every later CAS on the word continues that release sequence, and the next pop of the block
//!   loads the word with Acquire, so the next owner's writes come after.
//! - **The pool outlives its blocks.** The word's count equals the capacity only when no block
//!   is out, and `CLOSED` is set only by the last handle's drop. Every transition of the word is
//!   one atomic RMW, so exactly one of them makes "closed and every block home" true: the last
//!   handle's `fetch_or(CLOSED)` or the push of the last block. Its author frees the pool, after
//!   an Acquire fence that orders every other party's accesses (handles release theirs when
//!   they drop; freers release theirs with their push) before the free. A freer touches the pool
//!   only while its block is still out (reading the capacity and draining waiters both happen
//!   before its push), and after the push only if the push made it the last.
//! - **No lost wakeups.** A waiter registers its waker in the waiter list (a mutex; a waiter
//!   already listed updates its entry instead), then loads the word: it takes a block if the
//!   count is non-zero, returns `Pending` if `WAITING` is already set, and otherwise sets
//!   `WAITING` with a CAS that expects an empty word. A freer
//!   that finds `WAITING` clears it (a CAS, without pushing), drains the list into a local
//!   vector while its block keeps the pool alive, retries its push, and wakes what it drained
//!   after the push succeeds. Since a push never hides a waiter (it is only attempted on a word
//!   without `WAITING`), every `WAITING` that a waiter observed or set is cleared by some
//!   freer's CAS before the next push, and that freer drains the list *after* the waiter
//!   registered: if its drain came first in the mutex's order, its clearing CAS would
//!   happen-before the waiter's load or CAS, which could then not read a value that precedes
//!   the clear in the word's modification order. The loom models below check this, the
//!   freeing protocol and the block handoff (with a loom-tracked cell standing in for each
//!   block's memory).

use std::alloc::{self, Layout};
use std::fmt;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::task::{Context, Poll, Waker};

use crossbeam_utils::CachePadded;

use super::pipe::{is_try, Idle, ThreadWake};
use super::ByteLen;
use crate::{WaitStrategy, WritableBlock};

use self::sync::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Backoff, Mutex};

/// Synchronization primitives, swapped for loom's under `--cfg loom`.
#[cfg(not(loom))]
mod sync {
    pub(super) use std::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize};

    pub(super) struct Mutex<T>(parking_lot::Mutex<T>);
    impl<T> Mutex<T> {
        pub(super) fn new(value: T) -> Self {
            Self(parking_lot::Mutex::new(value))
        }
        pub(super) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            f(&mut self.0.lock())
        }
    }

    /// Spin, then yield, while another allocator holds the allocator lock.
    pub(super) struct Backoff(crossbeam_utils::Backoff);
    impl Backoff {
        pub(super) fn new() -> Self {
            Self(crossbeam_utils::Backoff::new())
        }
        pub(super) fn snooze(&self) {
            self.0.snooze()
        }
    }
}

#[cfg(loom)]
mod sync {
    pub(super) use loom::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize};

    pub(super) struct Mutex<T>(loom::sync::Mutex<T>);
    impl<T> Mutex<T> {
        pub(super) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }
        pub(super) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
            f(&mut self.0.lock().unwrap())
        }
    }

    /// loom must be told about spin loops, or it explores them forever.
    pub(super) struct Backoff;
    impl Backoff {
        pub(super) fn new() -> Self {
            Self
        }
        pub(super) fn snooze(&self) {
            loom::thread::yield_now()
        }
    }
}

// ===================================================================================== memory

/// Alignment of [`Buf::heap`] blocks.
const HEAP_ALIGN: usize = 64;
/// Alignment of a host pool's slab (and of its blocks when `block_bytes` is a multiple of it).
const PAGE: usize = 4096;
/// Blocks in a host pool's slab start on this boundary: two blocks never share a cache line or
/// an adjacent-line prefetch pair (the core's types are 128-byte aligned for the same reason).
const BLOCK_ALIGN: usize = 128;
/// Bits for the free count in the free-list word: at most this many blocks per pool.
const COUNT_BITS: u32 = 30;
/// The most blocks one pool can hold.
pub const MAX_BLOCKS: usize = (1 << COUNT_BITS) - 1;

/// What kind of memory a pool's blocks live in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MemKind {
    /// Ordinary host memory, CPU only.
    Host,
    /// Host memory a device can reach by DMA (pinned, mapped): blocks carry a
    /// [`dma_addr`](Buf::dma_addr).
    HostDma,
}

/// A piece of memory from a [`BlockAlloc`]: where the CPU sees it, and where a device sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RawMem {
    /// The CPU address.
    pub ptr: NonNull<u8>,
    /// The address a device uses to reach the memory, if it has one. The pool only passes it on
    /// ([`Buf::dma_addr`]).
    pub dma_addr: Option<u64>,
}

// SAFETY: a `RawMem` only describes memory; every access through `ptr` is already unsafe and
// governed by whoever owns the memory (the pool, then a `Buf`).
unsafe impl Send for RawMem {}
// SAFETY: as above; `&RawMem` gives nothing but copies of the two addresses.
unsafe impl Sync for RawMem {}

/// Memory provider for a [`BlockPool`]: heap, huge pages, pinned or DMA memory.
///
/// The pool calls [`alloc`](Self::alloc) once per block when it is built, and
/// [`free`](Self::free) once per block when the pool and every block from it are gone, on
/// whichever thread drops the last of them.
///
/// # Safety
///
/// `alloc(bytes)` must return either `None` or memory that
///
/// - is valid for reads and writes of `bytes` bytes and is used by nothing else (the CPU side)
///   until it is passed to `free`;
/// - is aligned to at least 8 bytes ([`Buf::as_words`] relies on it; the pool checks it and
///   panics otherwise). Page alignment is usual, and what DMA engines expect;
/// - stays valid (mapped, pinned) until `free(mem, bytes)` is called with the same `mem` and
///   `bytes`.
///
/// It need not be initialized: the pool zeroes every block once.
pub unsafe trait BlockAlloc: Send + Sync + 'static {
    /// Allocates `bytes` bytes, or returns `None` if the memory is not available.
    fn alloc(&self, bytes: usize) -> Option<RawMem>;

    /// Gives back memory from [`alloc`](Self::alloc).
    ///
    /// # Safety
    ///
    /// `mem` was returned by `alloc(bytes)` on this allocator, with the same `bytes`, and is not
    /// used afterwards.
    unsafe fn free(&self, mem: RawMem, bytes: usize);

    /// What kind of memory this allocator returns.
    fn kind(&self) -> MemKind;
}

/// Page-aligned (4 KiB) host memory from the global allocator, one allocation per block.
///
/// [`BlockPool::new`] does not need it (it makes one allocation for the whole pool); it is the
/// allocator to wrap or compare against when writing your own.
#[derive(Clone, Copy, Debug, Default)]
pub struct HeapAlloc;

impl HeapAlloc {
    fn layout(bytes: usize) -> Option<Layout> {
        Layout::from_size_align(bytes.max(1), PAGE).ok()
    }
}

// SAFETY: memory from the global allocator is valid, exclusive and page aligned until it is
// deallocated with the same layout, which `free` recomputes from the same `bytes`.
unsafe impl BlockAlloc for HeapAlloc {
    fn alloc(&self, bytes: usize) -> Option<RawMem> {
        let layout = Self::layout(bytes)?;
        // SAFETY: the layout has a non-zero size.
        let ptr = NonNull::new(unsafe { alloc::alloc(layout) })?;
        Some(RawMem {
            ptr,
            dma_addr: None,
        })
    }

    unsafe fn free(&self, mem: RawMem, bytes: usize) {
        let layout = Self::layout(bytes).expect("the layout was valid at alloc");
        // SAFETY: the caller passes memory from `alloc(bytes)`, which used this layout.
        unsafe { alloc::dealloc(mem.ptr.as_ptr(), layout) }
    }

    fn kind(&self) -> MemKind {
        MemKind::Host
    }
}

/// The [`BlockAlloc`] given to [`BlockPool::try_with_alloc`] could not provide every block.
/// The blocks it did provide have been given back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolAllocError {
    /// Blocks the pool asked for.
    pub requested: usize,
    /// Blocks the allocator provided before it returned `None`.
    pub allocated: usize,
}

impl fmt::Display for PoolAllocError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "block allocator ran out of memory after {} of {} blocks",
            self.allocated, self.requested
        )
    }
}

impl std::error::Error for PoolAllocError {}

// ===================================================================================== Buf

/// A fixed-capacity byte block, typically 4 to 64 KiB, from a [`BlockPool`] or the heap.
///
/// A block from a pool goes back to it when the `Buf` drops (one credit), waking whoever waits
/// on the pool. Inside a [`SharedBlock`](crate::SharedBlock) (an `Arc`) that happens only when
/// the last holder drops it, so a block never returns while a reader or a device still holds
/// it.
///
/// A new block is full length (`len() == capacity()`): fill it through `DerefMut` or
/// [`as_words_mut`](Self::as_words_mut). For a shorter block, or to read into one, use
/// [`set_len`](Self::set_len) and [`spare_mut`](Self::spare_mut). Every byte of a block is
/// always initialized (zero when new, otherwise what the last user wrote), so growing the length
/// is safe.
///
/// `Clone` makes a heap copy (same length and capacity, no pool, no device address).
pub struct Buf {
    ptr: NonNull<u8>,
    len: usize,
    cap: usize,
    /// The pool this block returns to, or `None` for heap memory (freed on drop).
    home: Option<NonNull<Shared>>,
    /// The block's index in its pool.
    index: u32,
}

// SAFETY: a `Buf` owns its block exclusively, like a `Vec<u8>`: no other handle to the memory
// exists while it lives. Dropping it on another thread is fine: it returns the block through
// the pool's atomic free list or frees heap memory.
unsafe impl Send for Buf {}
// SAFETY: `&Buf` only reads (the bytes, and the pool's read-only block table for `dma_addr`).
unsafe impl Sync for Buf {}

#[repr(C, align(64))]
struct HeapAligned([u8; HEAP_ALIGN]);
const _: () = assert!(std::mem::align_of::<HeapAligned>() == HEAP_ALIGN);

impl Buf {
    /// An unpooled block of `capacity` zero bytes, full length, 64-byte aligned, freed on drop.
    pub fn heap(capacity: usize) -> Self {
        let ptr = heap_alloc(capacity, true);
        Buf {
            ptr,
            len: capacity,
            cap: capacity,
            home: None,
            index: 0,
        }
    }

    /// The most bytes this block can hold.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// The bytes in use (what `Deref` exposes and what queues count).
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if no bytes are in use.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Sets the number of bytes in use. Bytes between the old and the new length keep what the
    /// block held (zero for a new block, the previous user's data for a recycled one).
    ///
    /// # Panics
    ///
    /// If `len > capacity()`.
    #[inline]
    pub fn set_len(&mut self, len: usize) {
        assert!(
            len <= self.cap,
            "Buf::set_len: length {len} exceeds capacity {}",
            self.cap
        );
        self.len = len;
    }

    /// The bytes past the length, up to the capacity: read into them, then grow the length with
    /// [`set_len`](Self::set_len).
    #[inline]
    pub fn spare_mut(&mut self) -> &mut [u8] {
        // SAFETY: `len <= cap`, the block's `cap` bytes are initialized and owned by this `Buf`,
        // and `&mut self` makes this the only access.
        unsafe {
            std::slice::from_raw_parts_mut(self.ptr.as_ptr().add(self.len), self.cap - self.len)
        }
    }

    /// The address a device uses to reach this block, if its pool's allocator provided one.
    /// `None` for heap blocks and host pools.
    #[inline]
    pub fn dma_addr(&self) -> Option<u64> {
        let home = self.home?;
        // SAFETY: a pool lives until its last outstanding block returns, and this one has not.
        unsafe { home.as_ref() }.blocks[self.index as usize].dma_addr
    }

    /// True if the block returns to a pool when dropped (false for heap blocks and clones).
    #[inline]
    pub fn is_pooled(&self) -> bool {
        self.home.is_some()
    }

    /// The bytes in use as 64-bit words, for kernels that work a word at a time.
    ///
    /// # Panics
    ///
    /// If the length is not a multiple of 8.
    #[inline]
    pub fn as_words(&self) -> &[u64] {
        assert!(
            self.len.is_multiple_of(8),
            "Buf::as_words: length {} is not a multiple of 8",
            self.len
        );
        // SAFETY: the pointer is at least 8-byte aligned (heap blocks are 64-byte aligned, host
        // pool blocks 128-byte aligned, and allocator blocks are checked when the pool is
        // built); the `len` bytes are initialized and owned by this `Buf`; any bits are a valid
        // u64.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().cast::<u64>(), self.len / 8) }
    }

    /// The bytes in use as mutable 64-bit words.
    ///
    /// # Panics
    ///
    /// If the length is not a multiple of 8.
    #[inline]
    pub fn as_words_mut(&mut self) -> &mut [u64] {
        assert!(
            self.len.is_multiple_of(8),
            "Buf::as_words_mut: length {} is not a multiple of 8",
            self.len
        );
        // SAFETY: as in `as_words`, and `&mut self` makes this the only access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr().cast::<u64>(), self.len / 8) }
    }
}

/// Allocates `capacity` bytes, 64-byte aligned, zeroed if `zeroed` (otherwise the caller
/// initializes every byte before anything reads them). A dangling aligned pointer for 0.
fn heap_alloc(capacity: usize, zeroed: bool) -> NonNull<u8> {
    if capacity == 0 {
        return NonNull::<HeapAligned>::dangling().cast();
    }
    let layout = heap_layout(capacity);
    // SAFETY: the layout has a non-zero size.
    let ptr = unsafe {
        if zeroed {
            alloc::alloc_zeroed(layout)
        } else {
            alloc::alloc(layout)
        }
    };
    NonNull::new(ptr).unwrap_or_else(|| alloc::handle_alloc_error(layout))
}

fn heap_layout(capacity: usize) -> Layout {
    Layout::from_size_align(capacity, HEAP_ALIGN).expect("Buf capacity overflows isize")
}

impl Clone for Buf {
    /// A heap copy with the same length and capacity. It never comes from (or returns to) a
    /// pool, so it cannot wait, and it carries no device address.
    fn clone(&self) -> Self {
        let ptr = heap_alloc(self.cap, false);
        // SAFETY: both blocks are valid for `cap` bytes and distinct; the first `len` bytes are
        // copied and the rest zeroed, so every byte of the copy is initialized.
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr.as_ptr(), ptr.as_ptr(), self.len);
            ptr.as_ptr()
                .add(self.len)
                .write_bytes(0, self.cap - self.len);
        }
        Buf {
            ptr,
            len: self.len,
            cap: self.cap,
            home: None,
            index: 0,
        }
    }
}

impl Drop for Buf {
    #[inline]
    fn drop(&mut self) {
        match self.home {
            // SAFETY: the pool is alive (this block is out) and this `Buf` owns block `index`.
            Some(home) => unsafe { Shared::release(home, self.index) },
            None if self.cap > 0 => {
                // SAFETY: heap blocks come from `heap_alloc(cap)`, which used this layout.
                unsafe { alloc::dealloc(self.ptr.as_ptr(), heap_layout(self.cap)) }
            }
            None => {}
        }
    }
}

impl Deref for Buf {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: the first `len` bytes are initialized and owned by this `Buf`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl DerefMut for Buf {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as in `deref`, and `&mut self` makes this the only access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl AsRef<[u8]> for Buf {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl AsMut<[u8]> for Buf {
    fn as_mut(&mut self) -> &mut [u8] {
        self
    }
}

impl ByteLen for Buf {
    #[inline]
    fn byte_len(&self) -> usize {
        self.len
    }
}

impl fmt::Debug for Buf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buf")
            .field("len", &self.len)
            .field("capacity", &self.cap)
            .field("pooled", &self.home.is_some())
            .field("dma_addr", &self.dma_addr())
            .finish()
    }
}

// ===================================================================================== the shared pool

/// No block: the top of an empty free list, and the end of the `next` chain.
const NIL: u32 = u32::MAX;
const TOP_MASK: u64 = 0xFFFF_FFFF;
const COUNT_ONE: u64 = 1 << 32;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;
/// A waiter is registered in `Shared::waiters` and needs a wake when a block returns.
const WAITING: u64 = 1 << 62;
/// Every `BlockPool` handle has been dropped.
const CLOSED: u64 = 1 << 63;

/// The free-list word: top index, free count and the two flags (layout in the module docs).
#[derive(Clone, Copy, PartialEq, Eq)]
struct Word(u64);

impl Word {
    fn new(top: u32, count: usize) -> Self {
        Word(top as u64 | (count as u64) << 32)
    }

    #[inline]
    fn top(self) -> u32 {
        self.0 as u32
    }

    #[inline]
    fn count(self) -> usize {
        ((self.0 >> 32) & COUNT_MASK) as usize
    }

    #[inline]
    fn waiting(self) -> bool {
        self.0 & WAITING != 0
    }

    #[inline]
    fn closed(self) -> bool {
        self.0 & CLOSED != 0
    }

    /// `index` pushed on top. The count cannot overflow into the flags: a block can only be
    /// pushed after it was popped, so the count is below the capacity, which is at most
    /// `MAX_BLOCKS`.
    #[inline]
    fn pushed(self, index: u32) -> Self {
        Word(((self.0 & !TOP_MASK) + COUNT_ONE) | index as u64)
    }

    /// The top popped, `next` (the old top's link) on top.
    #[inline]
    fn popped(self, next: u32) -> Self {
        Word(((self.0 & !TOP_MASK) - COUNT_ONE) | next as u64)
    }
}

/// Where the blocks' memory came from, for freeing it.
enum Backing {
    /// One allocation for every block ([`BlockPool::new`]).
    Slab { base: NonNull<u8>, layout: Layout },
    /// One allocation per block from a [`BlockAlloc`].
    PerBlock(Box<dyn BlockAlloc>),
}

/// The allocator side: only allocators touch this cache line.
struct AllocSide {
    /// The allocator lock: makes the free list single-consumer (see the module docs).
    locked: AtomicBool,
    /// Successful allocations. Written only under the lock (a load and a store, no RMW).
    allocated: AtomicU64,
    /// Fewest free blocks right after an allocation. Written only under the lock.
    min_available: AtomicUsize,
}

/// Holds the allocator lock.
struct AllocGuard<'a>(&'a AllocSide);

impl AllocSide {
    /// Takes the lock: one compare-and-swap when it is free. (A CAS rather than a swap, so a
    /// failed attempt does not write the line while another allocator holds it.)
    #[inline]
    fn lock(&self) -> AllocGuard<'_> {
        if self
            .locked
            .compare_exchange(false, true, Acquire, Relaxed)
            .is_err()
        {
            self.lock_contended();
        }
        AllocGuard(self)
    }

    /// Another allocator holds the lock for a few instructions: spin, then yield, reading until
    /// it looks free before trying again.
    #[cold]
    fn lock_contended(&self) {
        let backoff = Backoff::new();
        loop {
            while self.locked.load(Relaxed) {
                backoff.snooze();
            }
            if self
                .locked
                .compare_exchange(false, true, Acquire, Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }
}

impl AllocGuard<'_> {
    /// Counts an allocation that left `available` blocks free.
    #[inline]
    fn record(&self, available: usize) {
        let side = self.0;
        side.allocated
            .store(side.allocated.load(Relaxed) + 1, Relaxed);
        if available < side.min_available.load(Relaxed) {
            side.min_available.store(available, Relaxed);
        }
    }
}

impl Drop for AllocGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.locked.store(false, Release);
    }
}

/// Rarely touched state, kept off the hot lines.
struct Cold {
    /// Live `BlockPool` handles.
    handles: AtomicUsize,
    /// Allocators waiting for a block (see the waiter protocol in the module docs).
    waiters: Mutex<Waiters>,
    /// Allocation requests that found the pool empty (see [`PoolStats::waits`]).
    waits: AtomicU64,
}

/// The waiter list. A waiter that keeps state between polls (an [`Alloc`] future,
/// `alloc_blocking`, an inlet) holds a [`WaitKey`] to one entry and updates that entry when it
/// is polled again, so the list holds at most one entry per such waiter whatever wakers its
/// task passes. The stateless [`BlockPool::poll_alloc`] adds unkeyed entries, deduplicated
/// only by `Waker::will_wake`. A freer that clears `WAITING` drains every entry.
///
/// An unkeyed registration is skipped only for an equal *unkeyed* entry. Only a freer's drain
/// removes those, and it wakes them. A keyed entry may leave without a wake (its waiter forgets
/// it) or change waker (its waiter is polled with another), so an unkeyed registration it
/// stood in for would be lost.
#[derive(Default)]
struct Waiters {
    /// The last key handed out (key 0 marks an unkeyed entry).
    last_key: u64,
    list: Vec<(u64, Waker)>,
}

impl Waiters {
    fn register(&mut self, key: Option<&mut WaitKey>, waker: &Waker) {
        let Some(key) = key else {
            if !self.list.iter().any(|(e, w)| *e == 0 && w.will_wake(waker)) {
                self.list.push((0, waker.clone()));
            }
            return;
        };
        if let Some(k) = key.0 {
            if let Some((_, w)) = self.list.iter_mut().find(|(e, _)| *e == k) {
                if !w.will_wake(waker) {
                    w.clone_from(waker);
                }
                return;
            }
        }
        // Not listed yet, or a freer drained the entry (and woke it) since.
        self.last_key += 1;
        key.0 = Some(self.last_key);
        self.list.push((self.last_key, waker.clone()));
    }
}

/// A waiter's entry in its pool's waiter list (see [`Waiters`]): polled again, the waiter
/// updates its entry instead of adding one. [`BlockPool::forget`] removes the entry when the
/// waiter goes away. Use a key with one pool only.
#[derive(Debug, Default)]
pub(crate) struct WaitKey(Option<u64>);

/// A blocking allocation's entry: forgets its key's entry when dropped, whichever way the
/// allocation ends (a block, an error, or unwinding).
pub(crate) struct Registration<'a> {
    pool: &'a BlockPool,
    pub(crate) key: WaitKey,
}

impl<'a> Registration<'a> {
    /// Takes over `key` (and its entry, if listed).
    pub(crate) fn new(pool: &'a BlockPool, key: WaitKey) -> Self {
        Registration { pool, key }
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.pool.forget(&mut self.key);
    }
}

/// One pool: its blocks, its free list and its waiters. Heap-allocated once and freed by
/// whoever makes it "closed with every block home" (see the safety argument).
struct Shared {
    /// The free-list word, written by freers and the popper.
    head: CachePadded<AtomicU64>,
    alloc: CachePadded<AllocSide>,
    /// Read-only after construction.
    blocks: Box<[RawMem]>,
    /// `next[i]`: the block below block `i` in the free list. Written only by the owner of
    /// block `i` before it pushes it, and read only by the popper after an Acquire load of a
    /// word with `i` on top, so the accesses never race and Relaxed suffices. Atomic (Relaxed
    /// accesses are plain moves) only so that the free list needs no `unsafe`.
    next: Box<[AtomicU32]>,
    block_bytes: usize,
    kind: MemKind,
    backing: Backing,
    cold: CachePadded<Cold>,
    /// Under loom: a tracked cell per block standing in for its memory, so that the models
    /// check the happens-before edge from a block's last holder to its next owner.
    #[cfg(loom)]
    track: Box<[::loom::cell::UnsafeCell<u64>]>,
}

/// Most `BlockPool` handles at once; beyond it, aborts (as `Arc` does), since a wrapped count
/// would close the pool under live handles.
const MAX_HANDLES: usize = isize::MAX as usize;

impl Shared {
    /// Builds the shared state over `blocks` (already zeroed) and returns its first handle.
    fn create(
        blocks: Box<[RawMem]>,
        block_bytes: usize,
        kind: MemKind,
        backing: Backing,
    ) -> BlockPool {
        let count = blocks.len();
        // Every block starts free, lowest index on top.
        let next = (0..count)
            .map(|i| AtomicU32::new(if i + 1 < count { (i + 1) as u32 } else { NIL }))
            .collect();
        let shared = Box::new(Shared {
            head: CachePadded::new(AtomicU64::new(Word::new(0, count).0)),
            alloc: CachePadded::new(AllocSide {
                locked: AtomicBool::new(false),
                allocated: AtomicU64::new(0),
                min_available: AtomicUsize::new(count),
            }),
            #[cfg(loom)]
            track: (0..count)
                .map(|_| ::loom::cell::UnsafeCell::new(0))
                .collect(),
            blocks,
            next,
            block_bytes,
            kind,
            backing,
            cold: CachePadded::new(Cold {
                handles: AtomicUsize::new(1),
                waiters: Mutex::new(Waiters::default()),
                waits: AtomicU64::new(0),
            }),
        });
        BlockPool {
            shared: NonNull::from(Box::leak(shared)),
        }
    }

    #[inline]
    fn capacity(&self) -> usize {
        self.blocks.len()
    }

    /// Pops the top block: its index and the free count it left. One popper at a time (the
    /// guard proves the lock is held), so no version tag is needed (module docs).
    #[inline]
    fn pop(&self, _guard: &AllocGuard<'_>) -> Option<(u32, usize)> {
        let mut w = Word(self.head.load(Acquire));
        loop {
            let top = w.top();
            if top == NIL {
                return None;
            }
            let next = self.next[top as usize].load(Relaxed);
            match self
                .head
                .compare_exchange_weak(w.0, w.popped(next).0, Acquire, Acquire)
            {
                Ok(_) => return Some((top, w.count() - 1)),
                Err(now) => w = Word(now),
            }
        }
    }

    /// Returns block `index` to the free list, wakes the waiters it finds, and frees the pool if
    /// that was the last block of a closed pool.
    ///
    /// # Safety
    ///
    /// `home` points at a live pool and the caller owns its block `index` (popped, not yet
    /// released); the caller does not use the block afterwards.
    #[inline]
    unsafe fn release(home: NonNull<Shared>, index: u32) {
        // SAFETY: the pool lives while this block is out, which it is until the push below.
        let sh = unsafe { home.as_ref() };
        // Read before the push: afterwards another party may free the pool.
        let capacity = sh.capacity();
        #[cfg(loom)]
        sh.touch(index);
        let mut woken = Vec::new();
        let mut w = Word(sh.head.load(Relaxed));
        let now = loop {
            if w.waiting() {
                w = sh.take_waiters(w, &mut woken);
                continue;
            }
            sh.next[index as usize].store(w.top(), Relaxed);
            let new = w.pushed(index);
            // Release: our (and, through `Arc`, every earlier holder's) accesses to the block
            // and the `next` link happen-before the next pop of it.
            match sh.head.compare_exchange_weak(w.0, new.0, Release, Relaxed) {
                Ok(_) => break new,
                Err(seen) => w = Word(seen),
            }
        };
        if now.closed() && now.count() == capacity {
            // SAFETY: our push made the pool closed with every block home: nobody else can
            // reach it any more, and nobody else saw this transition.
            unsafe { Shared::free(home) };
        }
        // The wakers were moved out of the pool, so this is fine even if it is gone.
        for waker in woken {
            waker.wake();
        }
    }

    /// Clears `WAITING` in `w` (without pushing) and moves the registered wakers into `woken`.
    /// The caller's block is still out, which keeps the pool alive meanwhile. Returns the word
    /// to retry the push with.
    #[cold]
    fn take_waiters(&self, w: Word, woken: &mut Vec<Waker>) -> Word {
        let cleared = Word(w.0 & !WAITING);
        // Relaxed: the waiter list's mutex orders the drain after every registration that
        // could have seen this WAITING (the waiter protocol in the module docs).
        match self.head.compare_exchange(w.0, cleared.0, Relaxed, Relaxed) {
            Ok(_) => {
                self.cold
                    .waiters
                    .with(|ws| woken.extend(ws.list.drain(..).map(|(_, w)| w)));
                cleared
            }
            Err(seen) => Word(seen),
        }
    }

    /// Frees the pool and its memory.
    ///
    /// # Safety
    ///
    /// The caller made the transition to "closed with every block home" (so it alone may free
    /// the pool, and nothing else will touch it).
    #[cold]
    unsafe fn free(home: NonNull<Shared>) {
        // Pairs with the handles' Release decrements and the freers' Release pushes (their
        // release sequences reach the RMW that got us here), as in `Arc::drop`.
        fence(Acquire);
        // SAFETY: `home` came from `Box::leak` in `create`; the caller is the only party left.
        drop(unsafe { Box::from_raw(home.as_ptr()) });
    }

    /// Under loom: records an access to block `index`'s memory.
    #[cfg(loom)]
    fn touch(&self, index: u32) {
        // SAFETY: loom checks that this access is ordered after every earlier one.
        self.track[index as usize].with_mut(|p| unsafe { *p += 1 });
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        match &self.backing {
            Backing::Slab { base, layout } => {
                // SAFETY: the slab came from `alloc::alloc(layout)` in `BlockPool::new`, and no
                // block of it is in use any more.
                unsafe { alloc::dealloc(base.as_ptr(), *layout) }
            }
            Backing::PerBlock(allocator) => {
                for mem in self.blocks.iter() {
                    // SAFETY: each block came from `allocator.alloc(block_bytes)` and none is in
                    // use any more.
                    unsafe { allocator.free(*mem, self.block_bytes) }
                }
            }
        }
    }
}

// ===================================================================================== BlockPool

/// A fixed set of equal-size byte blocks, handed out as [`Buf`]s and returned by their `Drop`.
///
/// Cloning a pool clones a handle (the blocks are shared). See the [module docs](self) for the
/// memory layout, the waiting protocol, the costs, and how inlets and devices use a pool.
pub struct BlockPool {
    shared: NonNull<Shared>,
}

// SAFETY: every field of `Shared` that is written after construction is atomic or behind a
// mutex; the block memory is reached only through `Buf`s, which own their blocks exclusively.
unsafe impl Send for BlockPool {}
// SAFETY: as above; every `&self` method synchronizes through those atomics and locks.
unsafe impl Sync for BlockPool {}

impl BlockPool {
    /// A pool of `count` zeroed blocks of `block_bytes` bytes of host memory, in one 4 KiB-aligned
    /// allocation (each block 128-byte aligned; page aligned when `block_bytes` is a multiple of
    /// 4 KiB).
    ///
    /// # Panics
    ///
    /// If `count` is 0 or above [`MAX_BLOCKS`], if `block_bytes` is 0, or if the pool's size
    /// overflows `isize`. Aborts if the memory is not available, as `Vec` does.
    pub fn new(count: usize, block_bytes: usize) -> Self {
        check_geometry(count, block_bytes);
        let stride = block_bytes
            .checked_next_multiple_of(BLOCK_ALIGN)
            .expect("BlockPool: block size overflows");
        let layout = stride
            .checked_mul(count)
            .and_then(|size| Layout::from_size_align(size, PAGE).ok())
            .expect("BlockPool: pool size overflows isize");
        // SAFETY: the size is non-zero (count and block_bytes are).
        let base = NonNull::new(unsafe { alloc::alloc(layout) })
            .unwrap_or_else(|| alloc::handle_alloc_error(layout));
        // SAFETY: the slab is valid for `layout.size()` bytes. Zeroing initializes every byte
        // (`Buf` exposes them all) and faults every page in now rather than in the first pass.
        unsafe { base.as_ptr().write_bytes(0, layout.size()) };
        let blocks = (0..count)
            .map(|i| RawMem {
                // SAFETY: `i * stride + block_bytes <= layout.size()`.
                ptr: unsafe { base.add(i * stride) },
                dma_addr: None,
            })
            .collect();
        Shared::create(
            blocks,
            block_bytes,
            MemKind::Host,
            Backing::Slab { base, layout },
        )
    }

    /// A pool of `count` blocks of `block_bytes` bytes from `alloc` (one allocation per block),
    /// each zeroed once here.
    ///
    /// # Panics
    ///
    /// As [`new`](Self::new), if the allocator returns `None` (use
    /// [`try_with_alloc`](Self::try_with_alloc) to handle that), or if it returns memory that is
    /// not 8-byte aligned (a broken [`BlockAlloc`]). Either way, the blocks already allocated are
    /// given back first.
    pub fn with_alloc(count: usize, block_bytes: usize, alloc: impl BlockAlloc) -> Self {
        match Self::try_with_alloc(count, block_bytes, alloc) {
            Ok(pool) => pool,
            Err(e) => panic!("BlockPool::with_alloc: {e}"),
        }
    }

    /// Like [`with_alloc`](Self::with_alloc), but reports an allocator that runs out of memory
    /// instead of panicking. The blocks it did provide are given back.
    pub fn try_with_alloc<A: BlockAlloc>(
        count: usize,
        block_bytes: usize,
        alloc: A,
    ) -> Result<Self, PoolAllocError> {
        check_geometry(count, block_bytes);
        /// Gives back what was allocated if building the pool fails or panics.
        struct Partial<'a, A: BlockAlloc> {
            alloc: &'a A,
            blocks: Vec<RawMem>,
            bytes: usize,
        }
        impl<A: BlockAlloc> Drop for Partial<'_, A> {
            fn drop(&mut self) {
                for mem in self.blocks.drain(..) {
                    // SAFETY: each came from `alloc(bytes)` and was never handed out.
                    unsafe { self.alloc.free(mem, self.bytes) }
                }
            }
        }
        let mut partial = Partial {
            alloc: &alloc,
            blocks: Vec::with_capacity(count),
            bytes: block_bytes,
        };
        for _ in 0..count {
            let Some(mem) = alloc.alloc(block_bytes) else {
                return Err(PoolAllocError {
                    requested: count,
                    allocated: partial.blocks.len(),
                });
            };
            partial.blocks.push(mem);
            assert!(
                (mem.ptr.as_ptr() as usize).is_multiple_of(8),
                "BlockPool: the BlockAlloc returned memory that is not 8-byte aligned"
            );
            // SAFETY: the allocator's contract: `block_bytes` bytes, valid and exclusive.
            unsafe { mem.ptr.as_ptr().write_bytes(0, block_bytes) };
        }
        let blocks = std::mem::take(&mut partial.blocks).into_boxed_slice();
        drop(partial);
        let kind = alloc.kind();
        Ok(Shared::create(
            blocks,
            block_bytes,
            kind,
            Backing::PerBlock(Box::new(alloc)),
        ))
    }

    #[inline]
    fn shared(&self) -> &Shared {
        // SAFETY: a handle keeps the pool alive: it is freed only after the last handle's drop
        // has set CLOSED.
        unsafe { self.shared.as_ref() }
    }

    /// A free block, full length, or `None` if every block is out. Never waits. (Counts in
    /// [`PoolStats::waits`] when it returns `None`.)
    #[inline]
    #[must_use]
    pub fn try_alloc(&self) -> Option<WritableBlock<Buf>> {
        let block = self.try_take();
        if block.is_none() {
            self.note_wait();
        }
        block
    }

    /// A free block, waiting for one if every block is out: spinning, yielding or sleeping per
    /// `wait`, and for [`WaitStrategy::Block`] parking the thread (after a short spin and four
    /// yields) until a returning block wakes it. Do not call it on an async runtime thread; use
    /// [`alloc_async`](Self::alloc_async) there.
    pub fn alloc_blocking(&self, wait: WaitStrategy) -> WritableBlock<Buf> {
        if let Some(block) = self.try_take() {
            return block;
        }
        self.note_wait();
        let mut idle = Idle::new();
        let mut waker: Option<Waker> = None;
        let mut entry = Registration::new(self, WaitKey::default());
        loop {
            let ready = if idle.parks() {
                let w = waker.get_or_insert_with(|| {
                    Waker::from(std::sync::Arc::new(ThreadWake(std::thread::current())))
                });
                self.poll_take(&mut Context::from_waker(w), Some(&mut entry.key))
            } else {
                self.try_take().map_or(Poll::Pending, Poll::Ready)
            };
            if let Poll::Ready(block) = ready {
                return block;
            }
            idle.wait(wait);
        }
    }

    /// A free block if there is one; otherwise registers `cx`'s waker to be woken when a block
    /// returns, and returns `Pending`. (Each `Pending` counts in [`PoolStats::waits`].)
    ///
    /// This call keeps no state, so it can skip a registration only when `cx`'s waker
    /// `will_wake` one already registered. A task polled again with a waker that does not (an
    /// executor or combinator may pass a new one on every poll) adds another, until a returning
    /// block wakes them all. A task should rather await [`alloc_async`](Self::alloc_async),
    /// whose future keeps a single registration.
    #[inline]
    pub fn poll_alloc(&self, cx: &mut Context<'_>) -> Poll<WritableBlock<Buf>> {
        let poll = self.poll_take(cx, None);
        if poll.is_pending() {
            self.note_wait();
        }
        poll
    }

    /// A free block, awaiting one if every block is out.
    ///
    /// The future keeps one registration in the pool, updated when it is polled again with
    /// another waker, and removes it when dropped.
    pub fn alloc_async(&self) -> Alloc<'_> {
        Alloc {
            pool: self,
            waited: false,
            key: WaitKey::default(),
        }
    }

    /// Free blocks right now.
    #[inline]
    pub fn available(&self) -> usize {
        Word(self.shared().head.load(Relaxed)).count()
    }

    /// Blocks in the pool.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.shared().capacity()
    }

    /// The size of every block (the capacity of every [`Buf`] from this pool).
    #[inline]
    pub fn block_bytes(&self) -> usize {
        self.shared().block_bytes
    }

    /// What kind of memory the blocks live in.
    pub fn kind(&self) -> MemKind {
        self.shared().kind
    }

    /// True if both handles are to the same pool.
    pub fn ptr_eq(&self, other: &BlockPool) -> bool {
        self.shared == other.shared
    }

    /// The pool's identity: equal for handles to the same pool (see [`ptr_eq`](Self::ptr_eq)),
    /// while any of them lives.
    pub(crate) fn id(&self) -> usize {
        self.shared.as_ptr() as usize
    }

    /// What the pool has done so far. Allocations are held off while it is read, so the counts
    /// agree with each other.
    pub fn stats(&self) -> PoolStats {
        let sh = self.shared();
        let (free, allocated, min_available) = {
            let _guard = sh.alloc.lock();
            (
                Word(sh.head.load(Acquire)).count(),
                sh.alloc.allocated.load(Relaxed),
                sh.alloc.min_available.load(Relaxed),
            )
        };
        let outstanding = (sh.capacity() - free) as u64;
        PoolStats {
            capacity: sh.capacity(),
            block_bytes: sh.block_bytes,
            available: free,
            allocated,
            returned: allocated - outstanding,
            waits: sh.cold.waits.load(Relaxed),
            min_available,
            waiting: sh.cold.waiters.with(|ws| ws.list.len()),
        }
    }

    /// Pops a block without counting a wait (for callers that count their own, like an inlet
    /// that tries before it flushes and waits).
    #[inline]
    pub(crate) fn try_take(&self) -> Option<WritableBlock<Buf>> {
        let sh = self.shared();
        // Do not take the lock for an empty pool: waiters that spin must not hammer it.
        if Word(sh.head.load(Relaxed)).count() == 0 {
            return None;
        }
        let (index, _) = {
            let guard = sh.alloc.lock();
            let (index, available) = sh.pop(&guard)?;
            guard.record(available);
            (index, available)
        };
        #[cfg(loom)]
        sh.touch(index);
        Some(WritableBlock::new(Buf {
            ptr: sh.blocks[index as usize].ptr,
            len: sh.block_bytes,
            cap: sh.block_bytes,
            home: Some(self.shared),
            index,
        }))
    }

    /// [`poll_alloc`](Self::poll_alloc) without counting a wait. With the heads' try context it
    /// registers nothing. With `key` it registers (or updates) that waiter's entry; without,
    /// an unkeyed one (see [`Waiters`]).
    pub(crate) fn poll_take(
        &self,
        cx: &mut Context<'_>,
        mut key: Option<&mut WaitKey>,
    ) -> Poll<WritableBlock<Buf>> {
        if let Some(block) = self.try_take() {
            return Poll::Ready(block);
        }
        if is_try(cx) {
            return Poll::Pending;
        }
        let sh = self.shared();
        // Register first, then publish WAITING (or see it published), then recheck: see the
        // waiter protocol in the module docs.
        sh.cold
            .waiters
            .with(|ws| ws.register(key.as_deref_mut(), cx.waker()));
        let mut w = Word(sh.head.load(Relaxed));
        loop {
            if w.count() > 0 {
                // A block came back meanwhile. A keyed waiter takes its entry back; an unkeyed
                // one stays (at worst a spurious wake). Elsewhere a keyed waiter can hold a
                // block with its entry still listed only briefly: once it has set or seen
                // `WAITING`, a freer clears that before the next push and drains after this
                // registration, though another freer may push (and the waiter take that block)
                // between the clear and the drain. The drain, or the waiter's drop, removes it.
                if let Some(block) = self.try_take() {
                    if let Some(key) = key {
                        self.forget(key);
                    }
                    return Poll::Ready(block);
                }
                w = Word(sh.head.load(Relaxed));
                continue;
            }
            if w.waiting() {
                return Poll::Pending;
            }
            match sh
                .head
                .compare_exchange_weak(w.0, w.0 | WAITING, Relaxed, Relaxed)
            {
                Ok(_) => return Poll::Pending,
                Err(seen) => w = Word(seen),
            }
        }
    }

    /// Removes `key`'s entry from the waiter list, if a freer has not drained it already. Takes
    /// no lock for a key that never registered (an allocation that did not wait).
    #[inline]
    pub(crate) fn forget(&self, key: &mut WaitKey) {
        if let Some(k) = key.0.take() {
            self.forget_entry(k);
        }
    }

    #[cold]
    fn forget_entry(&self, k: u64) {
        self.shared()
            .cold
            .waiters
            .with(|ws| ws.list.retain(|(e, _)| *e != k));
    }

    /// Counts an allocation request that found the pool empty.
    #[cold]
    pub(crate) fn note_wait(&self) {
        self.shared().cold.waits.fetch_add(1, Relaxed);
    }
}

fn check_geometry(count: usize, block_bytes: usize) {
    assert!(count > 0, "BlockPool: a pool needs at least one block");
    assert!(
        count <= MAX_BLOCKS,
        "BlockPool: {count} blocks exceeds the limit of {MAX_BLOCKS}"
    );
    assert!(block_bytes > 0, "BlockPool: blocks need at least one byte");
}

impl Clone for BlockPool {
    fn clone(&self) -> Self {
        let old = self.shared().cold.handles.fetch_add(1, Relaxed);
        if old >= MAX_HANDLES {
            std::process::abort();
        }
        BlockPool {
            shared: self.shared,
        }
    }
}

impl Drop for BlockPool {
    fn drop(&mut self) {
        let sh = self.shared();
        // As `Arc`: Release so this handle's use happens-before the close, Acquire for the last.
        if sh.cold.handles.fetch_sub(1, Release) != 1 {
            return;
        }
        fence(Acquire);
        let capacity = sh.capacity();
        // After this, touch the pool only if every block is home (then nobody else can).
        let before = Word(sh.head.fetch_or(CLOSED, AcqRel));
        if before.count() == capacity {
            // SAFETY: our fetch_or made the pool closed with every block home.
            unsafe { Shared::free(self.shared) };
        }
    }
}

impl fmt::Debug for BlockPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockPool")
            .field("capacity", &self.capacity())
            .field("block_bytes", &self.block_bytes())
            .field("available", &self.available())
            .field("kind", &self.kind())
            .finish()
    }
}

/// The future of [`BlockPool::alloc_async`].
#[must_use = "futures do nothing unless polled"]
pub struct Alloc<'a> {
    pool: &'a BlockPool,
    /// Counted in the pool's waits already (once per call).
    waited: bool,
    /// The future's entry in the waiter list.
    key: WaitKey,
}

impl Future for Alloc<'_> {
    type Output = WritableBlock<Buf>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let poll = this.pool.poll_take(cx, Some(&mut this.key));
        if poll.is_pending() && !this.waited {
            this.waited = true;
            this.pool.note_wait();
        }
        poll
    }
}

impl Drop for Alloc<'_> {
    fn drop(&mut self) {
        self.pool.forget(&mut self.key);
    }
}

impl fmt::Debug for Alloc<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Alloc")
            .field("pool", self.pool)
            .field("waited", &self.waited)
            .finish()
    }
}

/// A snapshot of what a [`BlockPool`] has done ([`BlockPool::stats`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoolStats {
    /// Blocks in the pool.
    pub capacity: usize,
    /// Bytes per block.
    pub block_bytes: usize,
    /// Free blocks.
    pub available: usize,
    /// Blocks handed out so far.
    pub allocated: u64,
    /// Blocks that came back so far (`allocated` minus the blocks still out).
    pub returned: u64,
    /// Allocation requests that found the pool empty: each `try_alloc` that returned `None`,
    /// each `poll_alloc` that returned `Pending`, and each `alloc_blocking` or `alloc_async` call
    /// that had to wait (once per call).
    pub waits: u64,
    /// Fewest free blocks right after an allocation (`capacity` if none happened). 0 means the
    /// pool ran dry at least once.
    pub min_available: usize,
    /// Wakers registered now. An [`Alloc`] future and an inlet's `alloc_async` each hold one
    /// while they wait, and a blocking allocation (the pool's or an inlet's `alloc_blocking`)
    /// while it parks: with a `Block` wait strategy, after its spins and yields (`Spin`,
    /// `Yield` and `Sleep` only poll, and register nothing). Each removes it when it stops
    /// waiting or is dropped. An inlet's `poll_alloc` holds one per inlet, which lasts until a
    /// returning block wakes it or the inlet drops. [`BlockPool::poll_alloc`] registrations
    /// (one per distinct waker) last until a returning block wakes them.
    pub waiting: usize,
}

// Compile-time check: pool handles and blocks cross threads.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<BlockPool>();
    assert_send_sync::<Buf>();
    assert_send_sync::<crate::SharedBlock<Buf>>();
    assert_send_sync::<Alloc<'static>>();
};

// ===================================================================================== loom

#[cfg(all(test, loom))]
mod loom {
    use super::*;
    use ::loom::thread;
    use std::sync::atomic::{AtomicIsize, Ordering::SeqCst};

    /// Polls `f` on the current loom thread, parking between polls; the waker unparks it. A lost
    /// wakeup leaves every thread parked, which loom reports as a deadlock.
    fn block_on<F: Future>(f: F) -> F::Output {
        struct Unpark(thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: std::sync::Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &std::sync::Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(std::sync::Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut f = std::pin::pin!(f);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
            thread::park();
        }
    }

    fn model(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
        let mut builder = ::loom::model::Builder::new();
        builder.preemption_bound = Some(preemptions);
        builder.max_branches = 100_000;
        builder.check(f);
    }

    /// Heap blocks, counting what is outstanding: a double free drives it negative, a leak
    /// leaves it positive.
    #[derive(Clone, Default)]
    struct Counting(std::sync::Arc<AtomicIsize>);
    // SAFETY: delegates to `HeapAlloc`.
    unsafe impl BlockAlloc for Counting {
        fn alloc(&self, bytes: usize) -> Option<RawMem> {
            self.0.fetch_add(1, SeqCst);
            HeapAlloc.alloc(bytes)
        }
        unsafe fn free(&self, mem: RawMem, bytes: usize) {
            self.0.fetch_sub(1, SeqCst);
            // SAFETY: forwarded from our caller.
            unsafe { HeapAlloc.free(mem, bytes) }
        }
        fn kind(&self) -> MemKind {
            MemKind::Host
        }
    }

    /// A drop on another thread wakes an allocator parked on the empty pool.
    #[test]
    fn returning_block_wakes_a_parked_allocator() {
        model(3, || {
            let pool = BlockPool::new(1, 64);
            let held = pool.try_alloc().unwrap();
            let t = thread::spawn(move || drop(held));
            let block = block_on(pool.alloc_async());
            drop(block);
            t.join().unwrap();
            assert_eq!(pool.available(), 1);
        });
    }

    /// Two waiters and one block: the freer drains both, the loser registers again and is woken
    /// by the winner's drop. Covers a registration racing the freer's clear-and-drain.
    #[test]
    fn two_waiters_share_one_block_without_a_lost_wakeup() {
        model(2, || {
            let pool = BlockPool::new(1, 64);
            let held = pool.try_alloc().unwrap();
            let other = pool.clone();
            let waiter = thread::spawn(move || drop(block_on(other.alloc_async())));
            let freer = thread::spawn(move || drop(held));
            drop(block_on(pool.alloc_async()));
            waiter.join().unwrap();
            freer.join().unwrap();
            assert_eq!(pool.available(), 1);
        });
    }

    /// The last block and the last handle go on different threads: the memory is freed exactly
    /// once, by whichever goes last, and never while a block is out.
    #[test]
    fn last_block_or_last_handle_frees_the_pool_once() {
        model(3, || {
            let counting = Counting::default();
            let pool = BlockPool::with_alloc(2, 64, counting.clone());
            let x = pool.try_alloc().unwrap();
            let y = pool.try_alloc().unwrap();
            let handle = pool.clone();
            let t1 = thread::spawn(move || drop(x));
            let t2 = thread::spawn(move || {
                drop(y);
                drop(handle);
            });
            drop(pool);
            t1.join().unwrap();
            t2.join().unwrap();
            assert_eq!(counting.0.load(SeqCst), 0);
        });
    }

    /// Two allocators and a concurrent free: no block is handed out twice (loom's tracked cell
    /// per block also checks that each new owner's access happens after the last holder's).
    #[test]
    fn allocators_and_a_freer_never_share_a_block() {
        model(3, || {
            let pool = BlockPool::new(2, 64);
            let held = pool.try_alloc().unwrap();
            let other = pool.clone();
            let t1 = thread::spawn(move || other.try_alloc().map(|b| b.into_inner()));
            let t2 = thread::spawn(move || drop(held));
            let mine = pool.try_alloc().map(|b| b.into_inner());
            let theirs = t1.join().unwrap();
            t2.join().unwrap();
            if let (Some(a), Some(b)) = (&mine, &theirs) {
                assert_ne!(a.as_ptr(), b.as_ptr(), "one block handed out twice");
            }
            drop((mine, theirs));
            assert_eq!(pool.available(), 2);
        });
    }

    /// A waiter polled again with another waker while a free drains the list: its keyed entry
    /// is updated in place before the drain or pushed anew after it, so the free (or the
    /// recheck) reaches the waker of the last poll. Keeping the first waker, which does
    /// nothing, would leave this thread parked, which loom reports as a deadlock.
    #[test]
    fn a_waiter_polled_again_with_a_new_waker_is_woken_through_it() {
        model(3, || {
            let pool = BlockPool::new(1, 64);
            let held = pool.try_alloc().unwrap();
            let t = thread::spawn(move || drop(held));
            {
                let mut alloc = std::pin::pin!(pool.alloc_async());
                let first = alloc.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                let block = match first {
                    Poll::Ready(block) => block,
                    Poll::Pending => block_on(alloc.as_mut()),
                };
                drop(block);
                assert_eq!(
                    pool.stats().waiting,
                    0,
                    "no entry left once it has its block"
                );
            }
            t.join().unwrap();
            assert_eq!(pool.available(), 1);
        });
    }

    /// A waiter whose pool handle goes away with it: closing races the drop that would have
    /// woken it, and the memory is still freed exactly once.
    #[test]
    fn close_races_a_wake() {
        model(3, || {
            let counting = Counting::default();
            let pool = BlockPool::with_alloc(1, 64, counting.clone());
            let held = pool.try_alloc().unwrap();
            let t = thread::spawn(move || drop(held));
            {
                let mut alloc = std::pin::pin!(pool.alloc_async());
                let waker = Waker::noop();
                let _ = alloc.as_mut().poll(&mut Context::from_waker(waker));
            }
            drop(pool);
            t.join().unwrap();
            assert_eq!(counting.0.load(SeqCst), 0);
        });
    }
}
