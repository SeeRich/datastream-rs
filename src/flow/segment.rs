//! Fused synchronous segments, and the async processor that may head one.
//!
//! A **segment** is a tree of synchronous [`Processor`]s joined by fused edges (high-water mark
//! 0, no queue). It is owned by exactly one pipe and runs depth-first on that pipe's thread or
//! task, with v0.2's `Emitter`/`Input` semantics: when a stage fans out, all but the last output
//! get the block borrowed, the last gets it by value, so a mutating stage at the end of a chain
//! takes the data over without copying.
//!
//! - **Owned tree, one lock per batch.** Each stage is a `Box<dyn Downstream>` owned by its
//!   parent (no `Arc<Mutex>` per stage). The whole segment sits behind one `parking_lot::Mutex`
//!   that its driver takes once per batch (budget) of input blocks. A pipe's driver checks the
//!   segment's flags word once per input block (the same load as the stash check below) and
//!   hands the lock to a waiting editor at once (`unlocked_fair`), so runtime edits
//!   ([`edit`](super::edit)) apply between blocks.
//! - **Inlets keep the lock as a revocable bias.** An inlet's segment runs on the pushing
//!   thread, which keeps the lock between pushes (taking it costs two locked instructions). The
//!   bias is revocable without the inlet's help: see `Bias`.
//! - **Never block inside the call chain (D4).** The leaves that write into queues
//!   (`QueueTx`) never wait: when the queue is full they *stash* the block. The driver checks
//!   the stash once per input block and stops taking input until the stash has drained, so
//!   memory beyond a queue's high-water mark is bounded by the outputs of one input block.
//! - **Ends.** `finish()` runs in topological order down the tree (a fan-in stage waits for all
//!   of its parents), and queue leaves seal their queue with `End::Close` once their stash has
//!   drained. An abort seals every leaf with `End::Abort` and drops stashed blocks.
//! - **Fan-in.** A stage with several fused parents in the same segment is shared by them
//!   through one `Arc<Mutex>` (uncontended: everything runs on the segment's thread). Fused
//!   inputs from different segments are rejected at `start()` (`BuildError::FanInAcrossPipes`).
//! - **Panics** are attributed to the innermost stage they unwind through, at no cost on the
//!   normal path (a guard that is `mem::forget`-ed when the call returns).
//!
//! Control operations (publish, drain, abort, collecting final processor state, and the tree
//! edits of [`edit`](super::edit)) travel through the tree with the crate-private
//! `Downstream::control` hook.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::future::{poll_fn, Future};
use std::ops::ControlFlow;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, AtomicUsize as StdAtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use parking_lot::{Mutex, MutexGuard};

use super::edit::{Completer, EditError};
use super::pipe::{is_try, panic_message};
use super::queue::sync::{AtomicBool, AtomicUsize};
use super::queue::{Batch, EagerCredit, EdgeStats, PushError, Reader, Writer};
use super::{ByteLen, End, FlowError, Item, Reason};
use crate::datablock::{SharedBlock, WritableBlock};
use crate::datastream::{Downstream, Emitter, Input, Processor};

// ===================================================================================== bias

/// Queue leaves holding a stash (the low bits of [`Bias::flags`]).
pub(crate) const STASH_MASK: usize = (1 << 20) - 1;
/// One editor waiting for or holding the segment lock.
pub(crate) const LOCKREQ: usize = 1 << 20;
pub(crate) const LOCKREQ_MASK: usize = 0xff << 20;
/// A head operation is waiting in [`SegCtl`]'s mailbox (an async head's handback).
pub(crate) const HEADOP: usize = 1 << 28;
/// The inlet holds the segment lock as a revocable bias (whoever clears this bit with an
/// atomic read-modify-write owns the lock the inlet took).
pub(crate) const HELD: usize = 1 << 29;
/// The segment was stopped ([`GraphHandle::stop`](super::GraphHandle::stop)); its driver ends.
pub(crate) const STOPPED: usize = 1 << 30;
/// What breaks a driver's batch between two input blocks.
pub(crate) const INTERRUPT: usize = STASH_MASK | LOCKREQ_MASK | HEADOP | STOPPED;

/// The lock primitive under a segment, as the bias protocol uses it: parking_lot's mutex in
/// the crate, a spin lock in the loom model.
///
/// # Safety
/// `lock`/`try_lock` must provide mutual exclusion with acquire semantics, and `unlock_fair`
/// release semantics; the lock must not be owned by a thread (it is released wherever its
/// owner happens to run).
pub(crate) unsafe trait RawLock {
    fn lock(&self);
    fn try_lock(&self) -> bool;
    /// # Safety
    /// The lock is held on the caller's behalf.
    unsafe fn unlock_fair(&self);
}

// SAFETY: parking_lot's raw mutex has no owner thread (only its optional deadlock detector
// tracks holders, and would at worst list a lock released elsewhere as still held).
unsafe impl<X: ?Sized> RawLock for Mutex<X> {
    #[inline]
    fn lock(&self) {
        std::mem::forget(Mutex::lock(self));
    }
    #[inline]
    fn try_lock(&self) -> bool {
        Mutex::try_lock(self).map(std::mem::forget).is_some()
    }
    #[inline]
    unsafe fn unlock_fair(&self) {
        // SAFETY: the caller holds the lock (the guard that took it was forgotten).
        unsafe { self.force_unlock_fair() }
    }
}

/// The segment lock's revocable bias and the per-block interrupt word.
///
/// An inlet keeps its segment's lock between pushes (a push then costs no locked instruction)
/// and marks each push with `in_push`. An editor takes the lock *from* an idle inlet, without
/// its help, with an asymmetric Dekker handshake:
///
/// ```text
///  inlet (every push)                     editor
///  in_push = 1        (Relaxed)           flags += LOCKREQ          (RMW)
///  light barrier      (compiler fence)    heavy barrier             (membarrier)
///  f = flags          (Relaxed)           wait until in_push == 0   (Acquire)
///  f == HELD ? push : slow path           clear HELD (RMW): if it was set, the inlet's lock
///  in_push = 0        (Release)           is now the editor's; else try_lock
/// ```
///
/// The heavy barrier (`membarrier(MEMBARRIER_CMD_PRIVATE_EXPEDITED)`, registered once per
/// process) runs a full barrier on every thread of the process, which pairs with the inlet's
/// compiler fence like two SeqCst fences: either the editor sees `in_push == 1` and waits, or
/// the inlet sees `LOCKREQ` and backs off before touching the segment. Where membarrier is not
/// available both sides use a SeqCst fence (the inlet then pays one fence per push). An inlet
/// that sees an editor gives the lock up (if it still holds it), waits until `LOCKREQ` is
/// clear, and takes the lock again. Editors never block in the lock itself on an inline
/// segment, so an edit made by the pushing thread itself (push, then edit) cannot deadlock.
///
/// Pipe segments use the same word: their drivers check it once per input block (the load that
/// also sees stashes), and an editor sets `LOCKREQ` before it blocks in `lock()`.
pub(crate) struct Bias {
    pub(crate) flags: AtomicUsize,
    in_push: AtomicBool,
}

/// What [`Bias::try_own`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Own {
    /// The inlet owns the segment (window open, lock held, no editor, not stopped); a stash
    /// may still be pending.
    Owned,
    /// An editor wants or holds the segment: wait until [`Bias::busy`] is false.
    Busy,
    /// The segment was stopped.
    Stopped,
}

impl Bias {
    pub(crate) fn new() -> Self {
        Self {
            flags: AtomicUsize::new(0),
            in_push: AtomicBool::new(false),
        }
    }

    /// Inlet: opens the push window and returns the flags it saw. `flags == HELD` is the fast
    /// path: the inlet owns the segment and nothing is stashed.
    #[inline(always)]
    pub(crate) fn enter(&self, heavy: bool) -> usize {
        self.in_push.store(true, Relaxed);
        light_barrier(heavy);
        self.flags.load(Relaxed)
    }

    /// Inlet: closes the push window.
    #[inline(always)]
    pub(crate) fn exit(&self) {
        self.in_push
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Inlet: gives up the bias (unlocking fairly if it still held the lock) and closes the
    /// window. Before waiting, at `flush`, and when an editor is seen.
    pub(crate) fn let_go<L: RawLock + ?Sized>(&self, lock: &L) {
        if self.flags.load(Relaxed) & HELD != 0
            && self
                .flags
                .fetch_and(!HELD, std::sync::atomic::Ordering::AcqRel)
                & HELD
                != 0
        {
            // SAFETY: clearing HELD made this inlet the owner of the lock it took.
            unsafe { lock.unlock_fair() };
        }
        self.exit();
    }

    /// Inlet: makes the inlet the segment's owner, taking the lock if it does not hold it.
    /// Leaves the window open on [`Own::Owned`] and closed otherwise.
    pub(crate) fn try_own<L: RawLock + ?Sized>(&self, heavy: bool, lock: &L) -> Own {
        loop {
            let f = self.enter(heavy);
            if f & !STASH_MASK == HELD {
                return Own::Owned;
            }
            self.let_go(lock);
            let f = self.flags.load(std::sync::atomic::Ordering::Acquire);
            if f & STOPPED != 0 {
                return Own::Stopped;
            }
            if f & LOCKREQ_MASK != 0 {
                return Own::Busy;
            }
            if f & HELD == 0 {
                // No editor: the lock is free or about to be (an editor unlocks before it
                // clears LOCKREQ); only the inlet ever sets HELD.
                lock.lock();
                self.flags
                    .fetch_or(HELD, std::sync::atomic::Ordering::AcqRel);
            }
        }
    }

    /// An editor wants or holds the segment.
    #[inline]
    pub(crate) fn busy(&self) -> bool {
        self.flags.load(std::sync::atomic::Ordering::Acquire) & LOCKREQ_MASK != 0
    }

    /// Editor of an inline segment: returns owning the lock. Never blocks in the lock itself
    /// (the inlet may be idle while holding it, possibly on this very thread).
    pub(crate) fn editor_acquire<L: RawLock + ?Sized>(&self, lock: &L) {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let prev = self.flags.fetch_add(LOCKREQ, AcqRel);
        debug_assert_ne!(prev & LOCKREQ_MASK, LOCKREQ_MASK, "editor count overflow");
        heavy_barrier();
        let mut backoff = 0u32;
        loop {
            if !self.in_push.load(Acquire) {
                if self.flags.load(Relaxed) & HELD != 0 {
                    if self.flags.fetch_and(!HELD, AcqRel) & HELD != 0 {
                        // Took over the lock the inlet holds; its last push happened-before
                        // (the Acquire load of `in_push` above).
                        return;
                    }
                } else if lock.try_lock() {
                    return;
                }
            }
            snooze(&mut backoff);
        }
    }

    /// Editor of a pipe segment: announces itself (the driver hands the lock over at its next
    /// block) and blocks in the lock.
    pub(crate) fn editor_lock<L: RawLock + ?Sized>(&self, lock: &L) {
        let prev = self
            .flags
            .fetch_add(LOCKREQ, std::sync::atomic::Ordering::AcqRel);
        debug_assert_ne!(prev & LOCKREQ_MASK, LOCKREQ_MASK, "editor count overflow");
        lock.lock();
    }

    /// Editor: releases the lock taken by [`editor_acquire`](Self::editor_acquire) or
    /// [`editor_lock`](Self::editor_lock).
    ///
    /// # Safety
    /// The caller owns the lock through one of those.
    pub(crate) unsafe fn editor_release<L: RawLock + ?Sized>(&self, lock: &L) {
        // SAFETY: per this function's contract.
        unsafe { lock.unlock_fair() };
        self.flags
            .fetch_sub(LOCKREQ, std::sync::atomic::Ordering::Release);
    }
}

/// The inlet's side of the asymmetric Dekker handshake (see [`Bias`]).
#[inline(always)]
fn light_barrier(heavy: bool) {
    #[cfg(not(loom))]
    {
        if heavy {
            std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
        } else {
            std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        }
    }
    #[cfg(loom)]
    {
        let _ = heavy;
        super::queue::sync::fence(std::sync::atomic::Ordering::SeqCst);
    }
}

/// The editor's side: a full barrier on every thread of the process (or a SeqCst fence where
/// the inlets use one too).
fn heavy_barrier() {
    #[cfg(not(loom))]
    {
        if !membarrier::barrier() {
            std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        }
    }
    #[cfg(loom)]
    super::queue::sync::fence(std::sync::atomic::Ordering::SeqCst);
}

/// Whether inlets may use a compiler fence (the editors' barrier is membarrier). Registers
/// the process for expedited private membarriers on first use.
pub(crate) fn heavy_barrier_available() -> bool {
    #[cfg(not(loom))]
    {
        membarrier::available()
    }
    #[cfg(loom)]
    {
        false
    }
}

/// An editor's backoff while it waits for an inlet to leave its push window.
fn snooze(step: &mut u32) {
    #[cfg(loom)]
    {
        let _ = step;
        loom::thread::yield_now();
    }
    #[cfg(not(loom))]
    {
        if *step < 7 {
            for _ in 0..1u32 << *step {
                std::hint::spin_loop();
            }
        } else if *step < 12 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_micros(20));
        }
        *step = step.saturating_add(1);
    }
}

/// `membarrier(2)` with `MEMBARRIER_CMD_PRIVATE_EXPEDITED`, through libc's `syscall` (std links
/// libc on Linux; no extra dependency). Elsewhere: unavailable, so both sides fence.
#[cfg(not(loom))]
mod membarrier {
    use std::sync::OnceLock;

    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64"
        )
    ))]
    mod sys {
        use std::ffi::c_long;

        #[cfg(target_arch = "x86_64")]
        const SYS_MEMBARRIER: c_long = 324;
        #[cfg(any(target_arch = "aarch64", target_arch = "riscv64"))]
        const SYS_MEMBARRIER: c_long = 283;

        extern "C" {
            fn syscall(num: c_long, ...) -> c_long;
        }

        pub(super) const QUERY: c_long = 0;
        pub(super) const PRIVATE_EXPEDITED: c_long = 1 << 3;
        pub(super) const REGISTER_PRIVATE_EXPEDITED: c_long = 1 << 4;

        pub(super) fn call(cmd: c_long) -> c_long {
            // SAFETY: membarrier(cmd, flags = 0, cpu_id = 0) takes no pointers; an unknown or
            // unsupported command returns an error code.
            unsafe { syscall(SYS_MEMBARRIER, cmd, 0 as c_long, 0 as c_long) }
        }
    }

    static AVAILABLE: OnceLock<bool> = OnceLock::new();

    pub(super) fn available() -> bool {
        // Miri cannot run the syscall; it checks the portable path, where both sides fence.
        if cfg!(miri) {
            return false;
        }
        *AVAILABLE.get_or_init(|| {
            #[cfg(all(
                target_os = "linux",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64",
                    target_arch = "riscv64"
                )
            ))]
            {
                let cmds = sys::call(sys::QUERY);
                cmds >= 0
                    && cmds & sys::PRIVATE_EXPEDITED != 0
                    && sys::call(sys::REGISTER_PRIVATE_EXPEDITED) == 0
            }
            #[cfg(not(all(
                target_os = "linux",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64",
                    target_arch = "riscv64"
                )
            )))]
            {
                false
            }
        })
    }

    /// Runs the heavy barrier; false if it is unavailable (then the inlets fence themselves).
    pub(super) fn barrier() -> bool {
        if !available() {
            return false;
        }
        #[cfg(all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64"
            )
        ))]
        {
            // Registered: the command cannot fail, and inlets rely on it (they only use a
            // compiler fence), so a failure must not go unnoticed.
            let r = sys::call(sys::PRIVATE_EXPEDITED);
            assert_eq!(
                r, 0,
                "membarrier(PRIVATE_EXPEDITED) failed after registration"
            );
        }
        true
    }
}

// ===================================================================================== control

/// Per-segment state shared by its stages, its driver and its editors. Aligned so that the
/// flags word, which the driver reads once per block, shares no line with other allocations.
#[repr(align(128))]
pub(crate) struct SegCtl {
    /// Stash count, editor requests, head ops, the inlet's bias, stopped (see [`Bias`]).
    pub(crate) bias: Bias,
    /// The segment runs inline on an inlet's thread.
    pub(crate) inline: bool,
    /// Queue leaves whose queue still has a subscriber.
    live_writers: StdAtomicUsize,
    /// Some leaf of the tree is a processor, so the segment does useful work even when every
    /// queue it writes has been cancelled.
    has_sink: bool,
    /// Queue leaves publish after every block they write (inlet segments, whose pushes must
    /// be visible without a separate publish pass over the tree). Pipe segments publish once
    /// per batch instead.
    publish_each: bool,
    /// The innermost node a panic unwound through (0: none).
    panicked_at: AtomicU64,
    /// Why the last live writer died (its queue's composite cancel reason).
    cancel_reason: Mutex<Option<Reason>>,
    /// Node names, for error reports (inserted nodes are added).
    names: Mutex<HashMap<u64, String>>,
    /// The segment's driver (an inlet waiting for an editor, or a pipe's waker while it waits):
    /// woken when an editor finishes or changes what the driver must look at.
    pub(crate) driver: atomic_waker::AtomicWaker,
    /// Inline segments: the inlet's part was reported (by the inlet, or by `stop`).
    pub(crate) reported: std::sync::atomic::AtomicBool,
    /// Why the segment was stopped (`None`: drained, so its inlet reports `Closed`).
    stop_reason: Mutex<Option<Reason>>,
    /// A head operation for the driver (HEADOP), and whether the driver has finished.
    headop: Mutex<(Option<Box<dyn Any + Send>>, bool)>,
    /// Serializes the segment's editors (`AnySeg::with_locked`), so at most one counts in the
    /// flags word's `LOCKREQ` field (8 bits): edits through the topology are serialized by its
    /// lock already, but `with_processor` and `stop` are not.
    editors: Mutex<()>,
    /// Inline segments: the thread of the editor holding the segment, so that its inlet,
    /// used from that very thread (a `with_processor` closure that pushes), panics instead of
    /// waiting for itself forever.
    editor_thread: Mutex<Option<std::thread::ThreadId>>,
    /// An editor holds the segment (set and cleared under the segment lock, read by code that
    /// runs under it): queue leaves that find their queue cancelled then leave the blocks in
    /// its slots for later (`QueueTx::die`), so no block is dropped inside an edit.
    editing: std::sync::atomic::AtomicBool,
    /// Wakers of pending `AsyncEmitter::interrupted` futures, woken when a head operation is
    /// posted and whenever an editor releases the segment (a stop sets `STOPPED` under the
    /// lock). A list of their own: they may be polled from other tasks than the pipe's, and
    /// must not take the pipe's registration in `driver`.
    interrupts: Mutex<Interrupts>,
    /// An inlet of this (inline) segment dropped by the editor's own thread inside the edit (a
    /// `with_processor` closure that owned it, also while it unwinds): it can neither close
    /// nor abort there without waiting for itself, so the editor aborts it once it has released
    /// the segment (see [`AnySeg::with_locked`]).
    orphan: Mutex<Option<(Box<dyn super::io::ErasedInlet>, Reason)>>,
}

/// See [`SegCtl::interrupts`].
#[derive(Default)]
pub(crate) struct Interrupts {
    next_key: u64,
    wakers: Vec<(u64, Waker)>,
}

impl SegCtl {
    pub(crate) fn new(
        writers: usize,
        has_sink: bool,
        inline: bool,
        names: HashMap<u64, String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            bias: Bias::new(),
            inline,
            live_writers: StdAtomicUsize::new(writers),
            has_sink,
            publish_each: inline,
            panicked_at: AtomicU64::new(0),
            cancel_reason: Mutex::new(None),
            names: Mutex::new(names),
            driver: atomic_waker::AtomicWaker::new(),
            reported: std::sync::atomic::AtomicBool::new(false),
            stop_reason: Mutex::new(None),
            headop: Mutex::new((None, false)),
            editors: Mutex::new(()),
            editor_thread: Mutex::new(None),
            editing: std::sync::atomic::AtomicBool::new(false),
            interrupts: Mutex::new(Interrupts::default()),
            orphan: Mutex::new(None),
        })
    }

    /// True if the calling thread is the editor holding this (inline) segment: its inlet would
    /// wait for that editor, i.e. for itself, forever. One Acquire load when no editor is at
    /// work (the editor counts itself in `LOCKREQ` before it records its thread, and clears
    /// the record before it uncounts itself).
    #[inline]
    pub(crate) fn is_editor(&self) -> bool {
        self.inline && self.bias.busy() && self.editor_is_me()
    }

    #[cold]
    fn editor_is_me(&self) -> bool {
        *self.editor_thread.lock() == Some(std::thread::current().id())
    }

    /// Panics if the calling thread is the editor holding this (inline) segment (see
    /// [`is_editor`](Self::is_editor)). Blocking inlet calls check this before they wait.
    #[inline]
    pub(crate) fn assert_not_editor(&self) {
        if self.is_editor() {
            editor_self_wait();
        }
    }

    /// An editor holds the segment (see [`SegCtl::editing`]).
    #[inline]
    pub(crate) fn editing(&self) -> bool {
        self.editing.load(Relaxed)
    }

    /// Hands an inlet dropped inside an edit of its own segment to that edit (see
    /// [`SegCtl::orphan`]).
    pub(crate) fn adopt_orphan(&self, inlet: Box<dyn super::io::ErasedInlet>, reason: Reason) {
        // At most one inlet per segment, and it is dropped once.
        drop(self.orphan.lock().replace((inlet, reason)));
    }

    /// After an edit released the segment (and its editor lock): aborts an inlet the edit's
    /// thread dropped inside it. Never panics.
    fn run_orphan(&self) {
        let orphan = self.orphan.lock().take();
        if let Some((mut inlet, reason)) = orphan {
            let _ = catch_unwind(AssertUnwindSafe(move || {
                inlet.abort_erased(reason);
                drop(inlet);
            }));
        }
    }

    /// Registers the waker of an `interrupted` future (`key`: its entry, assigned on first
    /// use).
    fn register_interrupt(&self, key: &mut Option<u64>, waker: &Waker) {
        let mut list = self.interrupts.lock();
        let k = match *key {
            Some(k) => k,
            None => {
                list.next_key += 1;
                *key = Some(list.next_key);
                list.next_key
            }
        };
        match list.wakers.iter_mut().find(|(e, _)| *e == k) {
            Some((_, w)) if w.will_wake(waker) => {}
            Some((_, w)) => *w = waker.clone(),
            None => list.wakers.push((k, waker.clone())),
        }
    }

    fn deregister_interrupt(&self, key: u64) {
        self.interrupts.lock().wakers.retain(|(e, _)| *e != key);
    }

    /// Wakes every pending `interrupted` future (they recheck the flags). Called after the
    /// flag they wait for may have been set: `HEADOP` by `post_headop`, `STOPPED` by an editor
    /// (from its release). The list's lock orders this after a registration it misses, so
    /// that future's recheck sees the flag.
    fn wake_interrupted(&self) {
        let wakers: Vec<Waker> = {
            let list = self.interrupts.lock();
            if list.wakers.is_empty() {
                return;
            }
            list.wakers.iter().map(|(_, w)| w.clone()).collect()
        };
        for w in wakers {
            w.wake();
        }
    }

    /// The flags word (one Relaxed load).
    #[inline]
    pub(crate) fn flags(&self) -> usize {
        self.bias.flags.load(Relaxed)
    }

    /// True while a queue leaf holds a stash; one Relaxed load.
    #[inline]
    pub(crate) fn stashed(&self) -> bool {
        self.flags() & STASH_MASK != 0
    }

    #[inline]
    fn stash_add(&self) {
        self.bias.flags.fetch_add(1, Relaxed);
    }

    #[inline]
    fn stash_sub(&self) {
        self.bias.flags.fetch_sub(1, Relaxed);
    }

    /// Every queue this segment writes has lost all its subscribers and no stage is a sink:
    /// nothing it does can be observed, so its pipe stops and cancels upstream.
    #[inline]
    pub(crate) fn cancelled(&self) -> bool {
        !self.has_sink && self.live_writers.load(Relaxed) == 0
    }

    pub(crate) fn cancel_reason(&self) -> Reason {
        self.cancel_reason
            .lock()
            .clone()
            .unwrap_or_else(|| Reason::msg("every consumer downstream has gone"))
    }

    pub(crate) fn node_name(&self, id: u64) -> String {
        self.names
            .lock()
            .get(&id)
            .cloned()
            .unwrap_or_else(|| format!("node#{id}"))
    }

    pub(crate) fn add_name(&self, id: u64, name: String) {
        self.names.lock().insert(id, name);
    }

    /// The node a caught panic came from, if a stage recorded it.
    pub(crate) fn panicked_node(&self) -> Option<u64> {
        match self.panicked_at.load(Relaxed) {
            0 => None,
            id => Some(id),
        }
    }

    /// Marks the segment stopped (with an abort reason, or `None` for a drain); true if it was
    /// stopped already. The caller holds the segment lock, and its release wakes the driver
    /// afterwards. A drain never replaces an abort.
    pub(crate) fn stop(&self, reason: Option<Reason>) -> bool {
        let was = self.flags() & STOPPED != 0;
        {
            let mut r = self.stop_reason.lock();
            if !(was && r.is_some() && reason.is_none()) {
                *r = reason;
            }
        }
        self.bias
            .flags
            .fetch_or(STOPPED, std::sync::atomic::Ordering::AcqRel);
        was
    }

    /// Stopped by a drain (not an abort), so far.
    pub(crate) fn stopped_by_drain(&self) -> bool {
        self.flags() & STOPPED != 0 && self.stop_reason.lock().is_none()
    }

    /// How operations on a stopped segment fail.
    pub(crate) fn stop_error(&self) -> FlowError {
        match &*self.stop_reason.lock() {
            Some(r) => FlowError::Aborted(r.clone()),
            None => FlowError::Closed,
        }
    }

    pub(crate) fn stop_reason(&self) -> Reason {
        self.stop_reason
            .lock()
            .clone()
            .unwrap_or_else(|| Reason::msg("the graph was stopped"))
    }

    /// Posts a head operation for the driver (one at a time). Err(op) if the driver has
    /// finished or another operation is pending.
    pub(crate) fn post_headop(&self, op: Box<dyn Any + Send>) -> Result<(), Box<dyn Any + Send>> {
        {
            let mut slot = self.headop.lock();
            if slot.1 || slot.0.is_some() {
                return Err(op);
            }
            slot.0 = Some(op);
        }
        self.bias
            .flags
            .fetch_or(HEADOP, std::sync::atomic::Ordering::AcqRel);
        self.driver.wake();
        self.wake_interrupted();
        Ok(())
    }

    /// The driver takes the pending head operation.
    pub(crate) fn take_headop(&self) -> Option<Box<dyn Any + Send>> {
        let op = self.headop.lock().0.take();
        self.bias
            .flags
            .fetch_and(!HEADOP, std::sync::atomic::Ordering::AcqRel);
        op
    }

    /// The driver has finished: later head operations fail, and a pending one is dropped
    /// (which resolves its edit with an error).
    pub(crate) fn close_headops(&self) {
        let op = {
            let mut slot = self.headop.lock();
            slot.1 = true;
            slot.0.take()
        };
        drop(op);
    }
}

/// The panic of a blocking inlet call made by the editor holding its segment.
#[cold]
#[inline(never)]
fn editor_self_wait() -> ! {
    panic!(
        "flow: an inlet was used from inside an edit of its own segment (for example a \
         GraphHandle::with_processor closure that pushes, flushes, closes, allocates or asks \
         desired_size on the inlet feeding that node); it would wait for itself forever"
    );
}

/// Out-of-band operations passed down the stage tree (as `&mut dyn Any`).
pub(crate) enum Ctl {
    /// End of a batch: publish every queue leaf.
    Publish,
    /// Going idle: publish and wake every parked subscriber with something to read.
    Flush,
    /// Push stashed blocks; register `waker` on queues that are still full.
    Drain { waker: Option<Waker>, blocked: bool },
    /// Check that every live queue leaf has room (and no stash); register `waker` if not.
    Ready { waker: Option<Waker>, blocked: bool },
    /// Smallest `desired_size` over live queue leaves.
    DesiredSize(Option<isize>),
    /// Seal every queue leaf with `End::Abort`, dropping stashes.
    Abort(Reason),
    /// Move every processor's final state out (the tree is finished afterwards).
    Collect(Vec<(u64, Box<dyn Any + Send>)>),
    /// Answered by the stage it is sent to (not forwarded): which child it is, and whether a
    /// queue leaf is below it.
    Id(Option<(Child, bool)>),
    /// Wrap a child with a prebuilt node (an insert).
    Splice(Splice),
    /// Cut a node out of the tree, splicing its outputs into its parent (a removal).
    Remove(Remove),
    /// Answered by the node being removed: finish (if draining) and hand over its outputs.
    Extract(Extract),
    /// Locate a node's processor (`GraphHandle::with_processor`).
    Find(Find),
    /// An operation on one queue leaf.
    Leaf(LeafOp),
    /// About to wait for a buffer pool: drop every block all subscribers of a queue leaf have
    /// passed (see `Writer::reclaim_passed`), and register the waker (if any) to learn when a
    /// queue loses its last subscriber (the leaf then dies: the segment may be cancelled).
    Reclaim(Option<Waker>),
    /// The segment's pipe was cancelled (every queue it writes lost its subscribers): lossy
    /// taps close their side queues (they were offered every block up to here).
    Cancelled,
    /// Take lossy tap `Untap::tap` out of the tree (its subscription was detached).
    Untap(Untap),
}

/// Which output of a node (or root of a segment) an edit refers to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Child {
    Node(u64),
    Queue(u64),
}

/// A prebuilt node that wraps a child (or all roots) when spliced in. Built (and allocated)
/// before the editor takes the segment lock.
pub(crate) trait Wrap<T>: Send {
    fn wrap_one(
        self: Box<Self>,
        child: Box<dyn Downstream<T>>,
        has_writers: bool,
    ) -> Box<dyn Downstream<T>>;
    fn wrap_all(
        self: Box<Self>,
        children: Vec<Box<dyn Downstream<T>>>,
        has_writers: bool,
    ) -> Box<dyn Downstream<T>>;
}

impl<T: Item, P: Processor<In = T, Out = T>> Wrap<T> for Node<P> {
    fn wrap_one(
        mut self: Box<Self>,
        child: Box<dyn Downstream<T>>,
        has_writers: bool,
    ) -> Box<dyn Downstream<T>> {
        // `outs` was allocated with room for one child: no allocation under the lock.
        self.outs.push(child);
        self.has_writers = has_writers;
        self
    }
    fn wrap_all(
        mut self: Box<Self>,
        children: Vec<Box<dyn Downstream<T>>>,
        has_writers: bool,
    ) -> Box<dyn Downstream<T>> {
        self.outs = children;
        self.has_writers = has_writers;
        self
    }
}

/// See [`Ctl::Splice`].
pub(crate) struct Splice {
    /// The node whose output is wrapped; `None`: the segment's roots.
    pub(crate) parent: Option<u64>,
    /// The output to wrap; `None` (with `parent: None`): all roots at once, i.e. an insert at
    /// the head of a pipe.
    pub(crate) child: Option<Child>,
    /// `Option<Box<dyn Wrap<T>>>` for the edge's block type `T`.
    pub(crate) node: Box<dyn Any + Send>,
    pub(crate) result: Option<Result<(), EditError>>,
}

/// See [`Ctl::Remove`].
pub(crate) struct Remove {
    pub(crate) target: u64,
    pub(crate) drain: bool,
    /// `Option<Vec<Box<dyn Downstream<T>>>>`: the removed node's outputs on their way to its
    /// parent (allocated before locking, moved through [`Extract`]).
    pub(crate) outs: Option<Box<dyn Any + Send>>,
    /// `Option<Box<dyn Downstream<T>>>`: the removed node's shell, dropped after unlocking.
    pub(crate) shell: Box<dyn Any + Send>,
    pub(crate) result: Option<Result<(), EditError>>,
}

/// See [`Ctl::Extract`].
pub(crate) struct Extract {
    pub(crate) drain: bool,
    pub(crate) outs: Option<Box<dyn Any + Send>>,
    pub(crate) result: Option<Result<(), EditError>>,
}

/// See [`Ctl::Find`].
pub(crate) struct Find {
    pub(crate) id: u64,
    /// The processor, valid while the segment lock is held and the tree is not changed.
    pub(crate) found: Option<NonNull<dyn Any>>,
}

/// See [`Ctl::Leaf`].
pub(crate) struct LeafOp {
    pub(crate) queue: u64,
    pub(crate) kind: LeafKind,
    pub(crate) result: Option<Result<(), EditError>>,
}

pub(crate) enum LeafKind {
    /// The sequence number the next block written to the queue gets (stash included).
    Position(u64),
    /// Subscribe a new reader (a tap): `Box<Reader<T>>`, its position, an eager credit.
    Subscribe(Option<(Box<dyn Any + Send>, u64, EagerCredit)>),
    /// Leave a package for the queue's sole subscriber, then close the queue.
    Handoff(Option<Box<dyn Any + Send>>),
}

/// See [`Ctl::Untap`]. Every slot is allocated before the editor locks the segment.
pub(crate) struct Untap {
    /// Which tap: the address of its counters (`Arc::as_ptr` of its [`TapCell`]).
    pub(crate) tap: usize,
    /// `Option<Box<dyn Downstream<T>>>`: the stage the tap wrapped, on its way from the tap to
    /// the tap's parent, which puts it where the tap was.
    pub(crate) inner: Box<dyn Any + Send>,
    /// `Option<Box<dyn Downstream<T>>>`: the tap's shell (its side queue sealed), dropped after
    /// the lock is released.
    pub(crate) shell: Box<dyn Any + Send>,
    /// The tap was found and replaced.
    pub(crate) done: bool,
}

/// After a container passed `ctl` to its child `child`: if `ctl` is an untap whose target was
/// `child` itself (the tap moved what it wrapped into `Untap::inner`), puts the wrapped stage in
/// the tap's place and keeps the tap's shell for dropping after unlock. Nothing is allocated.
///
/// Runs at every tree edge of every control operation (each batch's `Publish`), so only the
/// tag check is inlined; the splice itself is out of line.
#[inline(always)]
fn after_child<T: 'static>(child: &mut Box<dyn Downstream<T>>, ctl: &mut Ctl) {
    if let Ctl::Untap(u) = ctl {
        if !u.done {
            untap_child(child, u);
        }
    }
}

#[cold]
#[inline(never)]
fn untap_child<T: 'static>(child: &mut Box<dyn Downstream<T>>, u: &mut Untap) {
    let Some(inner) = u
        .inner
        .downcast_mut::<Option<Box<dyn Downstream<T>>>>()
        .and_then(Option::take)
    else {
        return;
    };
    let shell = std::mem::replace(child, inner);
    match u.shell.downcast_mut::<Option<Box<dyn Downstream<T>>>>() {
        Some(slot) => *slot = Some(shell),
        None => drop(shell),
    }
    u.done = true;
}

/// Records the innermost node a panic unwinds through. `mem::forget` it on the normal path, so
/// it costs nothing unless a panic actually happens.
struct PanicMark<'a> {
    ctl: &'a Arc<SegCtl>,
    id: &'a u64,
}

impl Drop for PanicMark<'_> {
    fn drop(&mut self) {
        let _ = self
            .ctl
            .panicked_at
            .compare_exchange(0, *self.id, Relaxed, Relaxed);
    }
}

/// The input of a node whose processor was already collected: dropped out of line, so the hot
/// path of [`Node::push`] keeps the input in registers.
#[cold]
#[inline(never)]
fn drop_input<T>(input: Input<'_, T>) {
    drop(input);
}

fn mismatch<T>() -> EditError {
    EditError::TypeMismatch {
        expected: std::any::type_name::<T>(),
        found: "another block type",
    }
}

/// Which child `out` is (asks it with [`Ctl::Id`]).
fn child_id<T>(out: &mut Box<dyn Downstream<T>>) -> Option<(Child, bool)> {
    let mut q = Ctl::Id(None);
    out.control(&mut q);
    match q {
        Ctl::Id(id) => id,
        _ => None,
    }
}

/// Wraps the output of `outs` that `s.child` names (the parent was found).
fn splice_child<T: Item>(outs: &mut Vec<Box<dyn Downstream<T>>>, s: &mut Splice) {
    let Some(want) = s.child else {
        s.result = Some(Err(EditError::Gone));
        return;
    };
    for i in 0..outs.len() {
        let Some((id, has_writers)) = child_id(&mut outs[i]) else {
            continue;
        };
        if id != want {
            continue;
        }
        let Some(node) = s
            .node
            .downcast_mut::<Option<Box<dyn Wrap<T>>>>()
            .and_then(Option::take)
        else {
            s.result = Some(Err(mismatch::<T>()));
            return;
        };
        // remove + insert keep the capacity: no allocation.
        let child = outs.remove(i);
        outs.insert(i, node.wrap_one(child, has_writers));
        s.result = Some(Ok(()));
        return;
    }
    s.result = Some(Err(EditError::Gone));
}

/// Removes `r.target` if it is one of `outs`, splicing its outputs in its place. True if it
/// was found here.
fn remove_child<T: Item>(outs: &mut Vec<Box<dyn Downstream<T>>>, r: &mut Remove) -> bool {
    for i in 0..outs.len() {
        match child_id(&mut outs[i]) {
            Some((Child::Node(id), _)) if id == r.target => {}
            _ => continue,
        }
        let mut op = Ctl::Extract(Extract {
            drain: r.drain,
            outs: r.outs.take(),
            result: None,
        });
        outs[i].control(&mut op);
        let Ctl::Extract(ex) = op else { unreachable!() };
        r.outs = ex.outs;
        let children = r
            .outs
            .as_mut()
            .and_then(|b| b.downcast_mut::<Option<Vec<Box<dyn Downstream<T>>>>>())
            .and_then(Option::take);
        match (ex.result, children) {
            (Some(result), Some(children)) => {
                let shell = outs
                    .splice(i..=i, children)
                    .next()
                    .expect("the removed node");
                match r.shell.downcast_mut::<Option<Box<dyn Downstream<T>>>>() {
                    Some(slot) => *slot = Some(shell),
                    None => drop(shell),
                }
                r.result = Some(result);
            }
            (Some(Err(e)), None) => r.result = Some(Err(e)),
            (_, _) => r.result = Some(Err(mismatch::<T>())),
        }
        return true;
    }
    false
}

// ===================================================================================== nodes

/// A processor and the stages it feeds. Owned by its parent in the tree.
///
/// Aligned to 128 bytes (two cache lines): the processor's state is written on every block, and
/// the nodes of different segments (run by different threads) are often allocated next to each
/// other; unaligned, they shared lines and every block cost a cache-line transfer.
#[repr(align(128))]
pub(crate) struct Node<P: Processor> {
    /// `None` once its final state has been collected.
    p: Option<P>,
    outs: Vec<Box<dyn Downstream<P::Out>>>,
    id: u64,
    ctl: Arc<SegCtl>,
    /// Fused parents; `finish` runs once all of them have finished.
    upstreams: usize,
    finished_upstreams: usize,
    finished: bool,
    /// A queue leaf exists below this node (control operations skip subtrees without one).
    has_writers: bool,
}

impl<P: Processor> Node<P> {
    pub(crate) fn new(
        p: P,
        id: u64,
        ctl: Arc<SegCtl>,
        outs: Vec<Box<dyn Downstream<P::Out>>>,
        upstreams: usize,
        has_writers: bool,
    ) -> Self {
        Self {
            p: Some(p),
            outs,
            id,
            ctl,
            upstreams: upstreams.max(1),
            finished_upstreams: 0,
            finished: false,
            has_writers,
        }
    }

    /// Hands this node's outputs to the parent removing it (finishing it first if draining).
    fn extract(&mut self, e: &mut Extract) {
        let Some(slot) = e
            .outs
            .as_mut()
            .and_then(|b| b.downcast_mut::<Option<Vec<Box<dyn Downstream<P::Out>>>>>())
        else {
            e.result = Some(Err(mismatch::<P::Out>()));
            return;
        };
        let mut result = Ok(());
        if e.drain && !self.finished {
            if let Some(p) = &mut self.p {
                let outs = &mut self.outs;
                if let Err(payload) =
                    catch_unwind(AssertUnwindSafe(|| p.finish(&mut Emitter::new(outs))))
                {
                    result = Err(EditError::Panicked(panic_message(&*payload)));
                }
            }
        }
        // Its outputs belong to the parent now; the shell never runs `finish` again.
        self.finished = true;
        *slot = Some(std::mem::take(&mut self.outs));
        e.result = Some(result);
    }
}

impl<P: Processor> Downstream<P::In> for Node<P> {
    #[inline]
    fn push(&mut self, input: Input<'_, P::In>) {
        let Some(p) = &mut self.p else {
            return drop_input(input);
        };
        let mark = PanicMark {
            ctl: &self.ctl,
            id: &self.id,
        };
        p.process(input, &mut Emitter::new(&mut self.outs));
        std::mem::forget(mark);
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished_upstreams += 1;
        if self.finished_upstreams < self.upstreams {
            return;
        }
        self.finished = true;
        let mark = PanicMark {
            ctl: &self.ctl,
            id: &self.id,
        };
        if let Some(p) = &mut self.p {
            p.finish(&mut Emitter::new(&mut self.outs));
        }
        std::mem::forget(mark);
        for out in self.outs.iter_mut() {
            out.finish();
        }
    }

    fn control(&mut self, op: &mut dyn Any) {
        let Some(ctl) = op.downcast_mut::<Ctl>() else {
            return;
        };
        match ctl {
            Ctl::Collect(states) => {
                if let Some(p) = self.p.take() {
                    states.push((self.id, Box::new(p)));
                }
            }
            Ctl::Id(slot) => {
                *slot = Some((Child::Node(self.id), self.has_writers));
                return;
            }
            Ctl::Splice(s) => {
                if s.result.is_some() {
                    return;
                }
                if s.parent == Some(self.id) {
                    splice_child(&mut self.outs, s);
                    return;
                }
            }
            Ctl::Remove(r) => {
                if r.result.is_some() || remove_child(&mut self.outs, r) {
                    return;
                }
            }
            Ctl::Extract(e) => {
                self.extract(e);
                return;
            }
            Ctl::Find(f) => {
                if f.found.is_some() {
                    return;
                }
                if f.id == self.id {
                    if let Some(p) = &mut self.p {
                        f.found = Some(NonNull::from(p as &mut dyn Any));
                    }
                    return;
                }
            }
            _ => {
                if !self.has_writers {
                    return;
                }
            }
        }
        for out in self.outs.iter_mut() {
            out.control(ctl);
            after_child(out, ctl);
        }
    }
}

/// One parent's link to a stage that has several fused parents in the same segment.
pub(crate) struct FanIn<P: Processor> {
    node: Arc<Mutex<Node<P>>>,
    /// Exactly one link forwards control operations, so they visit the node once.
    primary: bool,
}

impl<P: Processor> FanIn<P> {
    /// Links for `parents` parents to one shared node.
    pub(crate) fn links(node: Node<P>, parents: usize) -> Vec<Self> {
        let node = Arc::new(Mutex::new(node));
        (0..parents)
            .map(|i| Self {
                node: Arc::clone(&node),
                primary: i == 0,
            })
            .collect()
    }
}

impl<P: Processor> Downstream<P::In> for FanIn<P> {
    fn push(&mut self, input: Input<'_, P::In>) {
        self.node.lock().push(input);
    }

    fn finish(&mut self) {
        self.node.lock().finish();
    }

    fn control(&mut self, op: &mut dyn Any) {
        match op.downcast_mut::<Ctl>() {
            Some(Ctl::Extract(e)) => {
                e.result = Some(Err(EditError::Unsupported(
                    "removing a node with several fused parents",
                )));
            }
            Some(Ctl::Id(_)) => self.node.lock().control(op),
            _ if self.primary => self.node.lock().control(op),
            _ => {}
        }
    }
}

/// A leaf that writes into a queue. Never waits: a full queue stashes the block.
pub(crate) struct QueueTx<T> {
    w: Writer<T>,
    stash: VecDeque<SharedBlock<T>>,
    ctl: Arc<SegCtl>,
    /// The queue's id (edits address leaves by it).
    queue: u64,
    /// Publish after every block written (`SegCtl::publish_each`).
    publish_each: bool,
    /// The queue lost every subscriber: blocks are dropped.
    dead: bool,
    /// `finish` arrived while stashed: seal once drained.
    finishing: bool,
    /// Stashed blocks an editor's abort or cancel discarded: editor critical sections drop no
    /// user blocks, so they wait here for the next reclaim or the segment's end.
    limbo: VecDeque<SharedBlock<T>>,
}

impl<T> QueueTx<T> {
    pub(crate) fn new(w: Writer<T>, ctl: Arc<SegCtl>, queue: u64) -> Self {
        Self {
            w,
            stash: VecDeque::new(),
            publish_each: ctl.publish_each,
            ctl,
            queue,
            dead: false,
            finishing: false,
            limbo: VecDeque::new(),
        }
    }

    #[cold]
    fn stash(&mut self, block: SharedBlock<T>) {
        if self.stash.is_empty() {
            self.ctl.stash_add();
        }
        self.stash.push_back(block);
    }

    fn stash_drained(&mut self) {
        self.ctl.stash_sub();
        if self.finishing {
            self.w.seal(End::Close);
        }
    }

    #[cold]
    fn die(&mut self, error: FlowError) {
        if self.dead {
            return;
        }
        self.dead = true;
        self.discard_stash();
        // A cancelled queue's slots hold blocks nobody reads: drop them now, unless an editor
        // holds the segment (it found the cancel while draining or running a `finish`); then
        // the next reclaim does (`Ctl::Reclaim`), or the segment's end.
        if !self.ctl.editing() {
            self.w.release_cancelled();
        }
        *self.ctl.cancel_reason.lock() = Some(error.into_reason());
        self.ctl.live_writers.fetch_sub(1, Relaxed);
    }

    /// Drops the stash (an abort or a cancel), or moves it to `limbo` when an editor holds the
    /// segment. Allocates nothing: the limbo is empty but for a stash that refilled after an
    /// earlier discard, which a sealed or dead leaf cannot do.
    #[cold]
    fn discard_stash(&mut self) {
        if self.stash.is_empty() {
            return;
        }
        self.ctl.stash_sub();
        if !self.ctl.editing() {
            self.stash.clear();
        } else if self.limbo.is_empty() {
            std::mem::swap(&mut self.limbo, &mut self.stash);
        } else {
            self.limbo.append(&mut self.stash);
        }
    }

    /// Pushes stashed blocks while there is room. True once the stash is empty.
    fn drain(&mut self, waker: Option<&Waker>) -> bool
    where
        T: ByteLen,
    {
        while let Some(block) = self.stash.pop_front() {
            match self.w.try_push(block) {
                Ok(()) => {}
                Err(PushError::Full(block)) => {
                    self.stash.push_front(block);
                    let mut cx = waker.map(Context::from_waker);
                    match self.w.poll_ready(cx.as_mut()) {
                        Poll::Ready(Ok(())) => {}
                        Poll::Ready(Err(e)) => {
                            self.die(e);
                            return true;
                        }
                        // poll_ready published and flushed before Pending.
                        Poll::Pending => return false,
                    }
                }
                Err(PushError::Closed(block, e)) => {
                    // Back where it was (no allocation: it was just taken out), so that `die`
                    // drops it with the rest, outside any edit.
                    self.stash.push_front(block);
                    self.die(e);
                    return true;
                }
            }
        }
        self.w.publish();
        self.stash_drained();
        true
    }

    fn ready(&mut self, waker: Option<&Waker>) -> bool {
        if self.w.has_room_cached() {
            return true;
        }
        let mut cx = waker.map(Context::from_waker);
        match self.w.poll_ready(cx.as_mut()) {
            Poll::Ready(Ok(())) => true,
            Poll::Ready(Err(e)) => {
                self.die(e);
                true
            }
            Poll::Pending => false,
        }
    }

    fn leaf(&mut self, l: &mut LeafOp)
    where
        T: Item,
    {
        let result = match &mut l.kind {
            LeafKind::Position(pos) => {
                *pos = self.w.position() + self.stash.len() as u64;
                Ok(())
            }
            LeafKind::Subscribe(out) => match self.w.subscribe() {
                Some(r) => {
                    let credit = r.eager_credit();
                    let pos = r.position();
                    *out = Some((Box::new(r), pos, credit));
                    Ok(())
                }
                None if self.dead || self.w.is_sealed() || self.w.is_closed() => {
                    Err(EditError::Closed)
                }
                None => Err(EditError::NoSpareSlot),
            },
            LeafKind::Handoff(pkg) => {
                // The driver drained the stash before asking: the package follows every block.
                debug_assert!(self.stash.is_empty() || self.dead);
                // A package nobody can take (the queue lost its subscriber) stays in `pkg`:
                // the caller ends the handback like a cancel.
                if let Some(p) = pkg.take() {
                    *pkg = if self.dead {
                        Some(p)
                    } else {
                        self.w.seal_handoff(p)
                    };
                }
                self.w.seal(End::Close);
                Ok(())
            }
        };
        l.result = Some(result);
    }
}

impl<T: Item + ByteLen> Downstream<T> for QueueTx<T> {
    #[inline]
    fn push(&mut self, input: Input<'_, T>) {
        if self.dead {
            return;
        }
        let block = input.into_shared();
        if !self.stash.is_empty() {
            self.stash.push_back(block);
            return;
        }
        match self.w.try_push(block) {
            Ok(()) => {
                if self.publish_each {
                    self.w.publish();
                }
            }
            Err(PushError::Full(block)) => self.stash(block),
            Err(PushError::Closed(_, e)) => self.die(e),
        }
    }

    fn finish(&mut self) {
        if self.stash.is_empty() {
            self.w.seal(End::Close);
        } else {
            self.finishing = true;
        }
    }

    fn control(&mut self, op: &mut dyn Any) {
        let Some(ctl) = op.downcast_mut::<Ctl>() else {
            #[cfg(all(test, not(loom)))]
            if let Some(p) = op.downcast_mut::<TestParkedAt>() {
                p.queues += 1;
                p.parked &= self.w.test_parked_at(p.pos);
                p.eager += self.w.test_eager();
            }
            return;
        };
        match ctl {
            Ctl::Publish => self.w.publish(),
            Ctl::Flush => self.w.flush(),
            Ctl::Drain { waker, blocked } => {
                if !self.stash.is_empty() && !self.drain(waker.as_ref()) {
                    *blocked = true;
                }
            }
            Ctl::Ready { waker, blocked } => {
                // A sealed leaf (finished) takes no more pushes and must not be probed: a
                // full-queue check on a sealed writer reports Closed, which would mark the
                // leaf dead and turn the clean close into a cancellation.
                if self.dead || self.w.is_sealed() {
                    return;
                }
                // Ready means a push would fit: after draining a stash the queue may be full
                // again, so check for room either way (registering the waker if there is none).
                if (!self.stash.is_empty() && !self.drain(waker.as_ref()))
                    || (!self.dead && !self.w.is_sealed() && !self.ready(waker.as_ref()))
                {
                    *blocked = true;
                }
            }
            Ctl::DesiredSize(min) => {
                if !self.dead {
                    let d = self.w.desired_size();
                    *min = Some(min.map_or(d, |m| m.min(d)));
                }
            }
            Ctl::Abort(reason) => {
                self.discard_stash();
                self.w.seal(End::Abort(reason.clone()));
            }
            Ctl::Id(slot) => *slot = Some((Child::Queue(self.queue), true)),
            Ctl::Leaf(l) => {
                if l.queue == self.queue && l.result.is_none() {
                    self.leaf(l);
                }
            }
            Ctl::Reclaim(waker) => {
                if self.dead {
                    // Blocks a cancel inside an edit left in the slots or the limbo (`die`).
                    // Only the inlet reclaims, never an editor.
                    self.w.release_cancelled();
                    self.limbo.clear();
                    return;
                }
                // Registered first: a departure after the reclaim below wakes it.
                if let Some(w) = waker {
                    self.w.register_producer(w);
                }
                self.w.reclaim_passed();
                if self.w.is_cancelled() {
                    // Every subscriber left (the reclaim noticed, and emptied the slots): the
                    // leaf dies as on a failed push, so the segment can see it was cancelled.
                    let e = FlowError::Cancelled(self.w.cancel_reason());
                    self.die(e);
                }
            }
            Ctl::Collect(_)
            | Ctl::Splice(_)
            | Ctl::Remove(_)
            | Ctl::Extract(_)
            | Ctl::Find(_)
            | Ctl::Cancelled
            | Ctl::Untap(_) => {}
        }
    }
}

// ===================================================================================== lossy taps

/// A lossy tap's counters ([`EdgeStats`]): written by the tap's producer (Relaxed stores to a
/// line nobody else writes), read by anyone.
#[derive(Default)]
pub(crate) struct TapCell {
    delivered: AtomicU64,
    dropped: AtomicU64,
}

impl TapCell {
    pub(crate) fn snapshot(&self) -> EdgeStats {
        EdgeStats {
            delivered: self.delivered.load(Relaxed),
            dropped: self.dropped.load(Relaxed),
        }
    }
}

/// A lossy tap ([`TeePolicy::Lossy`](super::TeePolicy::Lossy)) on a queue: wraps the queue's
/// leaf (or another tap of it) and offers every block written to the queue to a side queue of
/// its own, without waiting. A block that does not fit is dropped for the tap and counted.
///
/// The side queue never takes part in backpressure: `Drain`, `Ready` and `DesiredSize` only
/// look at the wrapped leaf. It answers `Ctl::Id` as the queue's leaf, so an insert at the
/// queue's input wraps it too (the tap sees what the queue sees), and a later tap wraps it.
///
/// Two economies keep it near the 30 ns per block budget: behind an inlet (where queue leaves
/// publish every block) it publishes its side queue every `TAP_PUBLISH_EVERY` blocks, at
/// every `Publish`/`Flush` and when the side queue fills, instead of after each block; and
/// once it found the side queue full it drops `TAP_RECHECK_EVERY - 1` more blocks before it
/// reloads the reader's cursor. Neither changes the counts: every block is delivered or
/// dropped, exactly once.
pub(crate) struct Tee<T> {
    inner: Box<dyn Downstream<T>>,
    side: Writer<T>,
    queue: u64,
    stats: Arc<TapCell>,
    delivered: u64,
    dropped: u64,
    /// Publish after every block (inline segments; see `SegCtl::publish_each`).
    publish_each: bool,
    /// The side queue was flushed after it filled up and has taken nothing since: a full side
    /// queue wakes its parked subscriber once, not on every dropped block.
    flushed_full: bool,
    /// The tap left (its side queue was cancelled) or was sealed: blocks pass straight on.
    dead: bool,
    /// Blocks to drop before checking the side queue's room again (see `TAP_RECHECK_EVERY`).
    recheck_in: u32,
    /// The producer's segment (whether an editor holds it, see `die`).
    ctl: Arc<SegCtl>,
}

impl<T: Item + ByteLen> Tee<T> {
    /// A tap with no leaf yet ([`Wrap::wrap_one`] puts it in under the segment lock). The
    /// placeholder is zero-sized, so neither building nor wrapping allocates under the lock.
    pub(crate) fn new(side: Writer<T>, queue: u64, stats: Arc<TapCell>, ctl: &Arc<SegCtl>) -> Self {
        Self {
            inner: Box::new(Unwrapped),
            side,
            queue,
            stats,
            delivered: 0,
            dropped: 0,
            publish_each: ctl.publish_each,
            flushed_full: false,
            dead: false,
            recheck_in: 0,
            ctl: Arc::clone(ctl),
        }
    }

    /// The tap around `inner` (at build time).
    pub(crate) fn around(mut self, inner: Box<dyn Downstream<T>>) -> Self {
        self.inner = inner;
        self
    }

    /// The side queue had no room for a block.
    #[inline]
    fn drop_block(&mut self) {
        self.dropped += 1;
        self.stats.dropped.store(self.dropped, Relaxed);
        if !self.flushed_full {
            self.flush_full();
        }
    }

    /// The side queue filled up: publish what it holds and wake its parked reader, which may
    /// wait for a batch the side queue cannot hold (a byte capacity fills first).
    #[cold]
    fn flush_full(&mut self) {
        self.flushed_full = true;
        self.side.flush();
    }

    #[cold]
    fn die(&mut self) {
        self.dead = true;
        // As `QueueTx::die`: a cancelled side queue's blocks go now, unless inside an edit.
        if !self.ctl.editing() {
            self.side.release_cancelled();
        }
    }
}

/// Blocks a lossy tap behind an inlet writes to its side queue between two publishes (it
/// also publishes at every `Publish`/`Flush` and when the side queue fills).
const TAP_PUBLISH_EVERY: u64 = 8;
/// Blocks a lossy tap drops after finding its side queue full before it reloads the reader's
/// cursor again.
const TAP_RECHECK_EVERY: u32 = 8;

/// The leaf of a [`Tee`] before it is spliced in. Never runs.
struct Unwrapped;

impl<T> Downstream<T> for Unwrapped {
    fn push(&mut self, _input: Input<'_, T>) {}
    fn finish(&mut self) {}
}

impl<T: Item + ByteLen> Downstream<T> for Tee<T> {
    #[inline]
    fn push(&mut self, input: Input<'_, T>) {
        if self.dead {
            return self.inner.push(input);
        }
        if self.recheck_in > 0 {
            // The side queue was full a few blocks ago: drop without reloading its reader's
            // cursor (a cache line the reader writes) for every block.
            self.recheck_in -= 1;
            self.drop_block();
            return self.inner.push(input);
        }
        match self.side.room() {
            Ok(true) => {
                let block = input.into_shared();
                match self.side.try_push(block.clone()) {
                    Ok(()) => {
                        self.delivered += 1;
                        if self.publish_each && self.delivered.is_multiple_of(TAP_PUBLISH_EVERY) {
                            self.side.publish();
                        }
                        self.stats.delivered.store(self.delivered, Relaxed);
                        self.flushed_full = false;
                    }
                    // `room` just said yes; treat anything else as the side queue's end.
                    Err(PushError::Full(_)) => self.drop_block(),
                    Err(PushError::Closed(..)) => self.die(),
                }
                self.inner.push(Input::owned(block));
            }
            Ok(false) => {
                self.recheck_in = TAP_RECHECK_EVERY - 1;
                self.drop_block();
                self.inner.push(input);
            }
            Err(_) => {
                self.die();
                self.inner.push(input);
            }
        }
    }

    fn finish(&mut self) {
        // Every block was offered when it was written: the side queue can close now, even if
        // the queue's leaf still holds a stash.
        self.side.seal(End::Close);
        self.inner.finish();
    }

    fn control(&mut self, op: &mut dyn Any) {
        let Some(ctl) = op.downcast_mut::<Ctl>() else {
            return;
        };
        match ctl {
            Ctl::Publish if !self.dead => self.side.publish(),
            Ctl::Flush if !self.dead => self.side.flush(),
            Ctl::Abort(reason) => self.side.seal(End::Abort(reason.clone())),
            // Before a pool wait: blocks a cancel inside an edit left in the side queue.
            Ctl::Reclaim(_) if self.dead => self.side.release_cancelled(),
            // The producer's pipe was cancelled: the tap was offered every block up to here.
            Ctl::Cancelled => self.side.seal(End::Close),
            Ctl::Id(slot) => {
                *slot = Some((Child::Queue(self.queue), true));
                return;
            }
            Ctl::Leaf(LeafOp {
                queue,
                kind: LeafKind::Handoff(_),
                result: None,
            }) if *queue == self.queue => self.side.seal(End::Close),
            Ctl::Untap(u) if !u.done && u.tap == Arc::as_ptr(&self.stats) as usize => {
                // This tap goes: close its side queue and hand what it wraps to the parent
                // (`after_child`), which puts it in this tap's place. The placeholder is
                // zero-sized: nothing is allocated under the lock.
                self.side.seal(End::Close);
                self.dead = true;
                if let Some(slot) = u.inner.downcast_mut::<Option<Box<dyn Downstream<T>>>>() {
                    *slot = Some(std::mem::replace(&mut self.inner, Box::new(Unwrapped)));
                }
                return;
            }
            _ => {}
        }
        self.inner.control(ctl);
        after_child(&mut self.inner, ctl);
    }
}

impl<T: Item + ByteLen> Wrap<T> for Tee<T> {
    fn wrap_one(
        mut self: Box<Self>,
        child: Box<dyn Downstream<T>>,
        _has_writers: bool,
    ) -> Box<dyn Downstream<T>> {
        self.inner = child;
        self
    }

    fn wrap_all(
        mut self: Box<Self>,
        children: Vec<Box<dyn Downstream<T>>>,
        _has_writers: bool,
    ) -> Box<dyn Downstream<T>> {
        // Taps are spliced around one leaf; this keeps the tree intact if asked otherwise.
        self.inner = Box::new(Roots(children));
        self
    }
}

/// Several children behind one `Downstream` (only for [`Tee::wrap_all`]).
struct Roots<T>(Vec<Box<dyn Downstream<T>>>);

impl<T: Item> Downstream<T> for Roots<T> {
    fn push(&mut self, input: Input<'_, T>) {
        Emitter::new(&mut self.0).forward(input);
    }
    fn finish(&mut self) {
        for c in self.0.iter_mut() {
            c.finish();
        }
    }
    fn control(&mut self, op: &mut dyn Any) {
        for c in self.0.iter_mut() {
            c.control(op);
            if let Some(ctl) = op.downcast_mut::<Ctl>() {
                after_child(c, ctl);
            }
        }
    }
}

// ===================================================================================== segment

/// A segment's stage tree plus what its driver needs. Lives behind `Arc<Mutex<_>>` (see
/// [`SegRef`]); its driver locks it once per batch.
///
/// Aligned to 128 bytes, so the lock word and `input_seq`, written once per batch by the
/// segment's own thread, never share a cache line (or an adjacent-line prefetch pair) with
/// another segment's: unaligned, consecutive allocations interleaved the inlet's segment with the
/// subscribers' heads, and the producer and consumers fought over the lines.
#[repr(align(128))]
pub(crate) struct Segment<T> {
    roots: Vec<Box<dyn Downstream<T>>>,
    pub(crate) ctl: Arc<SegCtl>,
    /// Queue leaves in the tree; control traversals are skipped when there are none.
    writers: usize,
    /// Input blocks delivered so far, in the numbering of the segment's input (a subscription
    /// head's queue positions; an inlet's pushes): the `switch_seq` of edits made under this
    /// lock.
    pub(crate) input_seq: u64,
    finished: bool,
    /// The queue subscription a subscription head reads. Inside the lock so that an editor
    /// can move it (an async insert or removal, a detach).
    pub(crate) head: Option<Reader<T>>,
    /// A subscription head's input ended (or was detached) and `finish` ran: its driver
    /// drains the stashes, then reports.
    pub(crate) finishing: bool,
}

/// How drivers hold a segment.
pub(crate) type SegRef<T> = Arc<Mutex<Segment<T>>>;

/// Collected processor states, by node id.
pub(crate) type States = Vec<(u64, Box<dyn Any + Send>)>;

impl<T: Item> Segment<T> {
    pub(crate) fn new(
        roots: Vec<Box<dyn Downstream<T>>>,
        ctl: Arc<SegCtl>,
        writers: usize,
    ) -> Self {
        Self {
            roots,
            ctl,
            writers,
            input_seq: 0,
            finished: false,
            head: None,
            finishing: false,
        }
    }

    /// The segment reads `reader` (a subscription head). Its `input_seq` starts at the
    /// reader's position.
    pub(crate) fn with_head(mut self, reader: Reader<T>) -> Self {
        self.input_seq = reader.position();
        self.head = Some(reader);
        self
    }

    /// Runs one block through the tree, depth-first (the last root gets it by value).
    #[inline]
    pub(crate) fn push_shared(&mut self, block: SharedBlock<T>) {
        self.input_seq += 1;
        Emitter::new(&mut self.roots).emit_shared(block);
    }

    /// Reads up to `want` blocks from the head subscription into the tree, stopping early after
    /// a block that set an interrupt flag (a stash, an editor, a head op, a stop). With `cx`,
    /// registers it and returns Pending when nothing is available. Ended(Close) without a
    /// subscription.
    #[inline]
    pub(crate) fn pull(&mut self, cx: Option<&mut Context<'_>>, want: usize) -> Poll<Batch> {
        let Segment {
            roots,
            ctl,
            input_seq,
            head,
            ..
        } = self;
        let Some(reader) = head.as_mut() else {
            return Poll::Ready(Batch::Ended(End::Close));
        };
        pull_into(roots, ctl, input_seq, reader, cx, want)
    }

    /// [`pull`](Self::pull) from a subscription the segment does not hold (a merge head's
    /// inputs).
    #[inline]
    pub(crate) fn pull_from(
        &mut self,
        reader: &mut Reader<T>,
        cx: Option<&mut Context<'_>>,
        want: usize,
    ) -> Poll<Batch> {
        let Segment {
            roots,
            ctl,
            input_seq,
            ..
        } = self;
        pull_into(roots, ctl, input_seq, reader, cx, want)
    }

    /// Runs one input through the tree without taking it over (an async head's `forward`): a
    /// borrowed input stays borrowed down to the stages that need it by value.
    #[inline]
    pub(crate) fn push_input(&mut self, input: Input<'_, T>) {
        self.input_seq += 1;
        Emitter::new(&mut self.roots).forward(input);
    }

    #[inline]
    pub(crate) fn stashed(&self) -> bool {
        self.ctl.stashed()
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.ctl.cancelled()
    }

    fn visit(&mut self, op: &mut Ctl) {
        for root in self.roots.iter_mut() {
            root.control(op);
        }
    }

    /// Tests only: asks the queue leaves at the roots (not those below a processor or behind a
    /// lossy tap, which forwards only `Ctl`s) whether every subscriber is parked at `pos`
    /// (`Writer::test_parked_at`), and how many of their subscribers are eager
    /// (`Writer::test_eager`). `None`: no such queue leaf at the roots.
    #[cfg(all(test, not(loom)))]
    pub(crate) fn test_parked_at(&mut self, pos: usize) -> Option<(bool, usize)> {
        let mut op = TestParkedAt {
            pos,
            queues: 0,
            parked: true,
            eager: 0,
        };
        for root in self.roots.iter_mut() {
            root.control(&mut op);
        }
        (op.queues > 0).then_some((op.parked, op.eager))
    }

    /// Applies a tree edit (or any control operation that addresses nodes by id).
    pub(crate) fn edit(&mut self, op: &mut Ctl) {
        let at_roots = match op {
            Ctl::Splice(s) if s.parent.is_none() => {
                match s.child {
                    Some(_) => splice_child(&mut self.roots, s),
                    None => {
                        match s
                            .node
                            .downcast_mut::<Option<Box<dyn Wrap<T>>>>()
                            .and_then(Option::take)
                        {
                            Some(node) => {
                                let roots = std::mem::take(&mut self.roots);
                                let hw = self.writers > 0;
                                self.roots.push(node.wrap_all(roots, hw));
                                s.result = Some(Ok(()));
                            }
                            None => s.result = Some(Err(mismatch::<T>())),
                        }
                    }
                }
                true
            }
            Ctl::Remove(r) => remove_child(&mut self.roots, r),
            Ctl::Untap(_) => {
                // A tap may be a root itself (an inlet's queue output): its parent is the
                // segment.
                for root in self.roots.iter_mut() {
                    root.control(op);
                    after_child(root, op);
                }
                true
            }
            _ => false,
        };
        if !at_roots {
            self.visit(op);
        }
    }

    /// End of a batch: make everything written visible downstream.
    #[inline]
    pub(crate) fn publish(&mut self) {
        if self.writers > 0 {
            self.visit(&mut Ctl::Publish);
        }
    }

    /// Going idle: publish and wake downstream sleepers that wait on a partial batch.
    pub(crate) fn flush(&mut self) {
        if self.writers > 0 {
            self.visit(&mut Ctl::Flush);
        }
    }

    /// About to wait for a buffer pool: every queue leaf drops the blocks its subscribers have
    /// all passed (they stay in their slots until the producer reclaims them otherwise). With
    /// `waker`, a queue that loses its last subscriber later wakes it.
    pub(crate) fn reclaim(&mut self, waker: Option<&Waker>) {
        if self.writers > 0 {
            self.visit(&mut Ctl::Reclaim(waker.cloned()));
        }
    }

    /// The segment's pipe ends cancelled: lossy taps close their side queues, so the taps'
    /// pipes end too (the queue leaves are dead already).
    pub(crate) fn cancel_taps(&mut self) {
        if self.writers > 0 {
            self.visit(&mut Ctl::Cancelled);
        }
    }

    /// Pushes stashed blocks. True once nothing is stashed; otherwise `waker` (if any) is
    /// registered on every queue that is still full.
    pub(crate) fn try_drain(&mut self, waker: Option<&Waker>) -> bool {
        if !self.stashed() {
            return true;
        }
        let mut op = Ctl::Drain {
            waker: waker.cloned(),
            blocked: false,
        };
        self.visit(&mut op);
        let Ctl::Drain { blocked, .. } = op else {
            unreachable!()
        };
        !blocked && !self.stashed()
    }

    /// True when nothing is stashed and every live queue leaf has room (the WHATWG `ready`
    /// condition); otherwise `waker` (if any) is registered where it is blocked.
    pub(crate) fn try_ready(&mut self, waker: Option<&Waker>) -> bool {
        if self.writers == 0 {
            return true;
        }
        let mut op = Ctl::Ready {
            waker: waker.cloned(),
            blocked: false,
        };
        self.visit(&mut op);
        let Ctl::Ready { blocked, .. } = op else {
            unreachable!()
        };
        !blocked && !self.stashed()
    }

    /// The smallest `desired_size` over the queues this segment writes (`isize::MAX` if it
    /// writes none).
    pub(crate) fn desired_size(&mut self) -> isize {
        if self.writers == 0 {
            return isize::MAX;
        }
        let mut op = Ctl::DesiredSize(None);
        self.visit(&mut op);
        match op {
            Ctl::DesiredSize(Some(d)) => d,
            _ => 0,
        }
    }

    /// Calls `finish` down the tree in topological order. Queue leaves seal with `End::Close`,
    /// or once their stash drains. Idempotent.
    pub(crate) fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        for root in self.roots.iter_mut() {
            root.finish();
        }
    }

    /// [`finish`](Self::finish), then whether a queue leaf holds a stash (it seals once that
    /// drains). Read by the caller that owns the segment, before anyone else can drain or
    /// drop the stash.
    pub(crate) fn finish_stashed(&mut self) -> bool {
        self.finish();
        self.stashed()
    }

    /// Seals every queue leaf with `End::Abort`, dropping stashed blocks.
    pub(crate) fn abort(&mut self, reason: Reason) {
        self.finished = true;
        if self.writers > 0 {
            self.visit(&mut Ctl::Abort(reason));
        }
    }

    /// Marks the segment finished without running `finish` (its leaves were sealed another
    /// way, e.g. by a handback).
    pub(crate) fn mark_finished(&mut self) {
        self.finished = true;
    }

    /// Moves every processor's final state out of the tree. The segment counts as finished
    /// afterwards (edits report `Closed`).
    ///
    /// The segment has reported then, so it also lets go of its stages and its input: queue
    /// writers (and the blocks left in their slots, whose subscribers keep the queue alive only
    /// as long as they read it) and the subscription. A handle that outlives the graph
    /// (`GraphHandle`) keeps the segment, but no pooled block through it. Every leaf is sealed
    /// by now (closed behind its stash, or aborted); one that is not (its queue lost every
    /// subscriber) seals itself with an abort when dropped, which nobody reads. `writers` stays,
    /// so `desired_size` still reports a stream that takes nothing more.
    ///
    /// The stages and the input come back as [`Collected`], for the caller to drop once it has
    /// released the segment: dropping them may drop blocks (user code, pool returns), which an
    /// editor must not do while it holds the segment, and a panic there must not lose the
    /// states.
    pub(crate) fn collect(&mut self) -> (States, Collected<T>) {
        self.finished = true;
        let mut op = Ctl::Collect(Vec::new());
        self.visit(&mut op);
        let tree = Collected {
            _roots: std::mem::take(&mut self.roots),
            _head: self.head.take(),
        };
        match op {
            Ctl::Collect(states) => (states, tree),
            _ => unreachable!(),
        }
    }
}

/// What [`Segment::collect`] took out of a segment besides the processors' states: its stage
/// tree and its input subscription. Drop it with [`release`](Self::release) once the segment
/// lock is released.
pub(crate) struct Collected<T> {
    _roots: Vec<Box<dyn Downstream<T>>>,
    _head: Option<Reader<T>>,
}

impl<T> Collected<T> {
    /// Drops the tree, catching a panic from a block's or a stage's `Drop`.
    pub(crate) fn release(self) {
        let _ = catch_unwind(AssertUnwindSafe(move || drop(self)));
    }
}

/// Drops a graveyard ([`AnySeg::graveyard`]), catching a panic from what it holds.
pub(crate) fn release_grave(grave: Box<dyn Any + Send>) {
    let _ = catch_unwind(AssertUnwindSafe(move || drop(grave)));
}

/// Reads up to `want` blocks from `reader` into `roots` (see [`Segment::pull`]).
#[inline(always)]
fn pull_into<T: Item>(
    roots: &mut Vec<Box<dyn Downstream<T>>>,
    ctl: &SegCtl,
    input_seq: &mut u64,
    reader: &mut Reader<T>,
    cx: Option<&mut Context<'_>>,
    want: usize,
) -> Poll<Batch> {
    let flags = &ctl.bias.flags;
    let mut push = |input: Input<'_, T>| {
        *input_seq += 1;
        Emitter::new(roots).forward(input);
        if flags.load(Relaxed) & INTERRUPT != 0 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    match cx {
        None => Poll::Ready(reader.try_batch(want, &mut push)),
        Some(cx) => reader.poll_batch(cx, want, &mut push),
    }
}

/// Releases a segment lock at the end of a batch, fairly if an editor is waiting.
#[inline]
pub(crate) fn release<T>(guard: MutexGuard<'_, Segment<T>>) {
    if guard.ctl.flags() & LOCKREQ_MASK != 0 {
        MutexGuard::unlock_fair(guard);
    } else {
        drop(guard);
    }
}

// ===================================================================================== editing

/// A segment of any block type, as the edit registry holds it.
pub(crate) trait AnySeg: Send + Sync {
    /// Runs `f` with the segment locked on the editor's behalf (an inline segment's lock taken
    /// from its inlet, a pipe's handed over at its next block).
    fn with_locked(&self, ctl: &SegCtl, f: &mut dyn FnMut(&mut dyn SegOps));
    /// An empty slot for what [`SegOps::collect`] takes out of the segment, allocated before
    /// the editor locks it and dropped after it is released.
    fn graveyard(&self) -> Box<dyn Any + Send>;
}

/// What an editor does with a locked segment of any block type.
pub(crate) trait SegOps {
    fn edit(&mut self, op: &mut Ctl);
    fn is_finished(&self) -> bool;
    fn input_seq(&self) -> u64;
    fn abort(&mut self, reason: Reason);
    fn finish(&mut self);
    fn try_drain(&mut self, waker: Option<&Waker>) -> bool;
    fn cancelled(&self) -> bool;
    fn flush(&mut self);
    /// [`Segment::collect`]; the stage tree and input go into `grave` (from
    /// [`AnySeg::graveyard`]), for the editor to drop once it has released the segment.
    fn collect(&mut self, grave: &mut dyn Any) -> Vec<(u64, Box<dyn Any + Send>)>;
    fn as_any(&mut self) -> &mut dyn Any;
}

impl<T: Item> SegOps for Segment<T> {
    fn edit(&mut self, op: &mut Ctl) {
        Segment::edit(self, op)
    }
    fn is_finished(&self) -> bool {
        self.finished
    }
    fn input_seq(&self) -> u64 {
        self.input_seq
    }
    fn abort(&mut self, reason: Reason) {
        Segment::abort(self, reason)
    }
    fn finish(&mut self) {
        Segment::finish(self)
    }
    fn try_drain(&mut self, waker: Option<&Waker>) -> bool {
        Segment::try_drain(self, waker)
    }
    fn cancelled(&self) -> bool {
        Segment::cancelled(self)
    }
    fn flush(&mut self) {
        Segment::flush(self)
    }
    fn collect(&mut self, grave: &mut dyn Any) -> Vec<(u64, Box<dyn Any + Send>)> {
        let (states, tree) = Segment::collect(self);
        match grave.downcast_mut::<Option<Collected<T>>>() {
            Some(slot) => *slot = Some(tree),
            // Not a slot of this segment's type (never: `graveyard` made it).
            None => tree.release(),
        }
        states
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
}

/// The editor's hold on a segment lock; releases it (fairly) and wakes the driver when
/// dropped, also when the edit panics.
struct EditLock<'a> {
    lock: &'a dyn RawLock,
    ctl: &'a SegCtl,
}

impl Drop for EditLock<'_> {
    fn drop(&mut self) {
        self.ctl.editing.store(false, Relaxed);
        if self.ctl.inline {
            *self.ctl.editor_thread.lock() = None;
        }
        // SAFETY: built only after `editor_acquire`/`editor_lock` returned.
        unsafe { self.ctl.bias.editor_release(self.lock) };
        self.ctl.driver.wake();
        // A stop may have set `STOPPED`; nothing else these futures wait for changes under the
        // lock, so they may get a spurious wake (they recheck).
        self.ctl.wake_interrupted();
    }
}

/// Runs [`SegCtl::run_orphan`] when an edit is over: after its segment lock and its editor
/// lock (`SegCtl::editors`) are released, since aborting the orphan may take both again.
struct OrphanCheck<'a>(&'a SegCtl);

impl Drop for OrphanCheck<'_> {
    fn drop(&mut self) {
        self.0.run_orphan();
    }
}

impl<T: Item> AnySeg for Mutex<Segment<T>> {
    fn with_locked(&self, ctl: &SegCtl, f: &mut dyn FnMut(&mut dyn SegOps)) {
        // Dropped in reverse order: `_lock` (the segment), `_serial` (the editor lock), then
        // `_orphan`.
        let _orphan = OrphanCheck(ctl);
        // One editor at a time per segment.
        let _serial = ctl.editors.lock();
        if ctl.inline {
            ctl.bias.editor_acquire(self);
            *ctl.editor_thread.lock() = Some(std::thread::current().id());
        } else {
            ctl.bias.editor_lock(self);
        }
        ctl.editing.store(true, Relaxed);
        let _lock = EditLock { lock: self, ctl };
        // SAFETY: the lock is held on this thread's behalf until `_lock` drops, and nothing
        // else reaches the segment without it.
        let seg = unsafe { &mut *self.data_ptr() };
        f(seg);
    }

    fn graveyard(&self) -> Box<dyn Any + Send> {
        Box::new(None::<Collected<T>>)
    }
}

/// What an async head leaves in its output queue when it is removed at runtime: the input
/// subscription it took over, its processor, and the edit to resolve. The queue's subscriber
/// takes it after reading every block before the close (see `GraphHandle::remove_async`).
pub(crate) struct Handback<T> {
    pub(crate) reader: Reader<T>,
    pub(crate) state: Option<Box<dyn Any + Send>>,
    pub(crate) done: Completer,
    /// Taken when the async head stopped reading `reader`: every publish to its queue stays
    /// fenced until the subscriber has given it its own wait mode (the switch may make it
    /// eager while the producer publishes).
    pub(crate) credit: EagerCredit,
}

/// The request an async head's driver gets through the mailbox to hand its input back.
pub(crate) struct HandbackReq {
    /// The queue between the async head and its subscriber.
    pub(crate) queue: u64,
    pub(crate) drain: bool,
    pub(crate) done: Completer,
}

// ===================================================================================== async

/// See [`AsyncEmitter::interrupted`].
struct Interrupted {
    ctl: Arc<SegCtl>,
    /// Its entry in [`SegCtl::interrupts`], once registered.
    key: Option<u64>,
}

impl Interrupted {
    fn asked(&self) -> bool {
        self.ctl
            .bias
            .flags
            .load(std::sync::atomic::Ordering::Acquire)
            & (HEADOP | STOPPED)
            != 0
    }
}

impl Future for Interrupted {
    type Output = ();

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.asked() {
            return Poll::Ready(());
        }
        if !is_try(cx) {
            // Registered before the recheck: whoever sets the flag wakes the list after.
            let this = &mut *self;
            this.ctl.register_interrupt(&mut this.key, cx.waker());
            if self.asked() {
                return Poll::Ready(());
            }
        }
        Poll::Pending
    }
}

impl Drop for Interrupted {
    fn drop(&mut self) {
        if let Some(k) = self.key {
            self.ctl.deregister_interrupt(k);
        }
    }
}

/// An async processing step. It always heads a pipe: it reads a queue, and the sync processors
/// connected after it are fused into the same task (its *tail*).
///
/// `process` may hold `input` across awaits: the queue cursor does not move past that block
/// until the future completes, so reading it in place touches no reference count. It may emit
/// any number of blocks through `out`. Return `Err` to stop the graph with
/// [`FlowError::Processor`] (downstream is aborted, upstream cancelled).
///
/// Implement it with `async fn` (stable, no boxing per call):
///
/// ```
/// use datastream_rs::flow::{AsyncEmitter, AsyncProcessor, Input, Reason};
///
/// struct Delay;
/// impl AsyncProcessor for Delay {
///     type In = u64;
///     type Out = u64;
///     async fn process(&mut self, input: Input<'_, u64>, out: &mut AsyncEmitter<u64>) -> Result<(), Reason> {
///         // e.g. tokio::time::sleep(...).await, or a socket write
///         out.forward(input);
///         Ok(())
///     }
/// }
/// ```
pub trait AsyncProcessor: Send + 'static {
    /// The block type it reads.
    type In: Item;
    /// The block type it emits.
    type Out: Item;

    /// `Some("tokio")` if the processor uses that runtime's timers or I/O. `start()` then
    /// requires the pipe to be placed on an executor with that reactor.
    const REACTOR: Option<&'static str> = None;

    /// Handles one block. The pipe does not take the next block until the returned future
    /// completes, and holds no lock while it is pending.
    fn process<'a>(
        &'a mut self,
        input: Input<'a, Self::In>,
        out: &'a mut AsyncEmitter<Self::Out>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a;

    /// Called once after the last block when the stream closes (not on abort).
    fn finish<'a>(
        &'a mut self,
        _out: &'a mut AsyncEmitter<Self::Out>,
    ) -> impl Future<Output = Result<(), Reason>> + Send + 'a {
        async { Ok(()) }
    }

    /// The node's default name in error reports.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

/// The output side of an async head.
///
/// Emitted blocks run through the fused tail at once, inside the processor's `process` (or
/// `finish`) call: the pipe holds the tail's segment lock whenever it polls the processor's
/// future, never across a pending await. [`forward`](Self::forward) passes a borrowed input
/// on borrowed (no reference count touched), like a sync stage's `Emitter`. What a `process`
/// call emits becomes visible downstream when the call completes or first has to wait (the
/// pipe publishes then), or at [`flush`](Self::flush).
///
/// Emitting never waits; a processor that emits many blocks per input should `send().await`
/// (or check [`desired_size`](Self::desired_size)) to respect backpressure.
///
/// It is `Send` but not `Sync`: use it from the processor's future only (scoped threads inside
/// one poll may take turns with it through `&mut`).
pub struct AsyncEmitter<T: Item> {
    /// The tail's data, valid to use whenever the pipe polls the future that borrows this
    /// emitter (the pipe holds the tail's lock for the whole poll).
    seg: NonNull<Segment<T>>,
    /// Keeps the tail alive.
    _tail: SegRef<T>,
    ctl: Arc<SegCtl>,
}

// SAFETY: the emitter is only reachable through the `&mut` its async head lends to the
// processor's `process`/`finish` future, and the head polls that future only while it holds
// the tail's segment lock: every access through `seg` happens under that lock, on whichever
// thread polls. `Segment<T>` is `Send` (its stages are `Send`), so using it from the polling
// thread is sound. Not `Sync`: two threads must not use one emitter at once.
unsafe impl<T: Item> Send for AsyncEmitter<T> {}

impl<T: Item> AsyncEmitter<T> {
    pub(crate) fn new(tail: SegRef<T>) -> Self {
        let ctl = Arc::clone(&tail.lock().ctl);
        let seg = NonNull::new(tail.data_ptr()).expect("a mutex's data pointer is never null");
        Self {
            seg,
            _tail: tail,
            ctl,
        }
    }

    #[inline]
    fn seg(&mut self) -> &mut Segment<T> {
        // SAFETY: see the `Send` impl: the head holds the tail's lock while it polls the future
        // that borrows `self`, and `&mut self` makes this the only reference made through it.
        unsafe { self.seg.as_mut() }
    }

    /// Emits a new block. Never waits.
    pub fn emit(&mut self, value: T) {
        self.emit_shared(SharedBlock::new(value));
    }

    /// Emits a modified block without copying it. Never waits.
    pub fn emit_writable(&mut self, block: WritableBlock<T>) {
        self.emit_shared(block.freeze());
    }

    /// Emits an existing block. Never waits; a full queue downstream stashes it (see the
    /// [module docs](super)).
    #[inline]
    pub fn emit_shared(&mut self, block: SharedBlock<T>) {
        self.seg().push_shared(block);
    }

    /// Passes an input on unchanged: borrowed stays borrowed (no reference count touched)
    /// until a stage needs it by value.
    #[inline]
    pub fn forward(&mut self, input: Input<'_, T>) {
        self.seg().push_input(input);
    }

    /// Makes what was emitted so far visible downstream now, instead of when the current
    /// `process` call completes or waits. Never waits.
    pub fn flush(&mut self) {
        self.seg().publish();
    }

    /// Waits until downstream can take more: nothing stashed and every queue the tail writes
    /// below its high-water mark (WHATWG `writer.ready`). Errors once every consumer
    /// downstream has gone.
    pub async fn ready(&mut self) -> Result<(), FlowError> {
        poll_fn(|cx| self.poll_ready(cx)).await
    }

    /// [`ready`](Self::ready), then emit and publish `block` (WHATWG `ready` + `write`).
    pub async fn send(&mut self, block: SharedBlock<T>) -> Result<(), FlowError> {
        self.ready().await?;
        self.emit_shared(block);
        self.flush();
        Ok(())
    }

    /// The poll form of [`ready`](Self::ready).
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), FlowError>> {
        if self.ctl.cancelled() {
            return Poll::Ready(Err(FlowError::Cancelled(self.ctl.cancel_reason())));
        }
        let waker = (!is_try(cx)).then(|| cx.waker());
        let seg = self.seg();
        seg.publish();
        if seg.try_ready(waker) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    /// Resolves once the pipe is asked to give up the block in flight: a runtime removal of
    /// the async node ([`GraphHandle::remove_async`](super::GraphHandle::remove_async)) waits
    /// for it, or the graph is being stopped ([`GraphHandle::stop`](super::GraphHandle::stop)
    /// cancels it anyway). A `process` that may wait long (a socket, a timer, a device) can
    /// race that wait against this future and return early, so the edit does not wait for it.
    ///
    /// The future does not borrow the emitter (emit while it is pending as usual), is `Send`
    /// and `'static`, and may be polled from any task (a watcher spawned beside `process`, for
    /// example), several at once. It costs nothing on the per-block path: it reads the
    /// segment's flags word only when polled, and keeps its waker in a list of its own (taken
    /// out when the future is dropped), woken by the removal's request and by every editor that
    /// releases the segment (a stop among them), never in place of the pipe's own wake-up.
    pub fn interrupted(&self) -> impl Future<Output = ()> + Send + 'static {
        Interrupted {
            ctl: Arc::clone(&self.ctl),
            key: None,
        }
    }

    /// How much more downstream takes before it is full: bytes or blocks per the queues'
    /// high-water marks, the smallest over the queues the tail writes (`isize::MAX` if it
    /// writes none). Scans the queues' cursors.
    pub fn desired_size(&self) -> isize {
        // SAFETY: as in `seg`; the emitter is not `Sync`, so no other reference made through
        // `seg` is in use while this `&self` call runs.
        unsafe { &mut *self.seg.as_ptr() }.desired_size()
    }
}

/// Tests only: see [`Segment::test_parked_at`].
#[cfg(all(test, not(loom)))]
pub(crate) struct TestParkedAt {
    pos: usize,
    /// Queue leaves that answered.
    queues: usize,
    /// Every subscriber of every one of them is parked at `pos`.
    parked: bool,
    /// Their eager subscribers, summed.
    eager: usize,
}
