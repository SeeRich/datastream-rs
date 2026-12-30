//! The queue between two threads: an [`rtrb`] ring, plus sleeping, an end, a lossy mode and counters.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::*};
use std::sync::Arc;

use crossbeam_utils::CachePadded;
use rtrb::chunks::ChunkError;

use crate::block::Block;
use crate::signal::Signal;

/// Blocks handed over at a time while the stage is fast. Each hand-over costs cache misses.
pub(crate) const BATCH: usize = 16;

/// Settings of the queue between two threads. By default it blocks and holds 64 blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Queue {
    pub(crate) capacity: usize,
    pub(crate) lossy: bool,
}

impl Queue {
    /// The upstream waits while `capacity` blocks are queued.
    pub fn blocking(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            lossy: false,
        }
    }

    /// New blocks are dropped and counted while `capacity` are queued. For displays.
    pub fn lossy(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            lossy: true,
        }
    }
}

impl Default for Queue {
    fn default() -> Self {
        Self::blocking(64)
    }
}

/// Why a queue was closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// The stream ended.
    Finished,
    /// An edit removed the edge. The stream goes on elsewhere.
    Detached,
}

const OPEN: u8 = 0;
const FINISHED: u8 = 1;
const DETACHED: u8 = 2;

/// Counters of one queue, readable from any thread.
#[derive(Default)]
pub(crate) struct QueueStats {
    pub(crate) options: Queue,
    /// Written by the producer only.
    pub(crate) sent: CachePadded<AtomicU64>,
    pub(crate) dropped: AtomicU64,
    /// Written by the consumer only.
    pub(crate) taken: CachePadded<AtomicU64>,
}

struct Shared {
    end: AtomicU8,
    receiver_gone: AtomicBool,
    /// Wakes the producer when there is room.
    room: Signal,
    stats: Arc<QueueStats>,
}

/// The producer's end.
pub(crate) struct Tx<T> {
    ring: rtrb::Producer<Block<T>>,
    shared: Arc<Shared>,
    /// Wakes the consumer.
    data: Arc<Signal>,
    lossy: bool,
    /// Pushed, but not in the ring yet.
    pending: Vec<Block<T>>,
    max_pending: usize,
    sent: u64,
    flushed: u64,
}

/// The consumer's end.
pub(crate) struct Rx<T> {
    ring: rtrb::Consumer<Block<T>>,
    shared: Arc<Shared>,
    taken: u64,
}

/// Creates a queue whose consumer sleeps on `data`.
pub(crate) fn queue<T>(options: Queue, data: Arc<Signal>) -> (Tx<T>, Rx<T>) {
    let (producer, consumer) = rtrb::RingBuffer::new(options.capacity);
    let shared = Arc::new(Shared {
        end: AtomicU8::new(OPEN),
        receiver_gone: AtomicBool::new(false),
        room: Signal::default(),
        stats: Arc::new(QueueStats {
            options,
            ..Default::default()
        }),
    });
    let tx = Tx {
        ring: producer,
        shared: Arc::clone(&shared),
        data,
        lossy: options.lossy,
        pending: Vec::with_capacity(BATCH),
        max_pending: BATCH.min(options.capacity),
        sent: 0,
        flushed: 0,
    };
    let rx = Rx {
        ring: consumer,
        shared,
        taken: 0,
    };
    (tx, rx)
}

impl<T> Tx<T> {
    /// Queues a block. If the queue is full, waits or drops it. The consumer may not notice before
    /// [`flush`](Self::flush).
    #[inline]
    pub(crate) fn push(&mut self, block: Block<T>) {
        self.pending.push(block);
        if self.pending.len() == self.max_pending {
            self.hand_over();
            if self.lossy {
                self.flush(); // A sleeping consumer would miss the blocks that no longer fit.
            }
        }
    }

    /// Moves what is pending into the ring.
    #[inline]
    fn hand_over(&mut self) {
        while !self.pending.is_empty() {
            let count = self.pending.len();
            let chunk = match self.ring.write_chunk_uninit(count) {
                Err(ChunkError::TooFewSlots(0)) => {
                    if self.make_room() {
                        continue;
                    }
                    return self.pending.clear();
                }
                Err(ChunkError::TooFewSlots(count)) => self.ring.write_chunk_uninit(count),
                chunk => chunk,
            };
            let chunk = chunk.expect("there are enough slots");
            let count = chunk.len();
            self.sent += chunk.fill_from_iter(self.pending.drain(..count)) as u64;
        }
    }

    /// Waits for room. False if the blocks should be discarded.
    #[cold]
    fn make_room(&mut self) -> bool {
        if self.lossy {
            let dropped = &self.shared.stats.dropped;
            dropped.store(dropped.load(Relaxed) + self.pending.len() as u64, Relaxed);
            return false;
        }
        // The consumer may be asleep, unaware of the queued blocks.
        if self.mark_flushed() {
            self.data.notify();
        }
        let (ring, shared) = (&self.ring, &self.shared);
        shared
            .room
            .wait_until(|| !ring.is_full() || shared.receiver_gone.load(Acquire));
        // Still full only if the consumer is gone.
        !ring.is_full()
    }

    /// Makes the consumer notice everything pushed so far.
    fn flush(&mut self) {
        if self.publish() {
            self.data.notify();
        }
    }

    /// First half of [`flush`](Self::flush). After `true`, a `SeqCst` fence and
    /// [`wake`](Self::wake) must follow. Queues can share the fence.
    #[inline]
    pub(crate) fn publish(&mut self) -> bool {
        self.hand_over();
        self.mark_flushed()
    }

    #[inline]
    fn mark_flushed(&mut self) -> bool {
        let news = self.flushed != self.sent;
        if news {
            self.flushed = self.sent;
            self.shared.stats.sent.store(self.sent, Relaxed);
        }
        news
    }

    /// Second half of [`flush`](Self::flush).
    #[inline]
    pub(crate) fn wake(&self) {
        self.data.notify_after_fence();
    }

    /// Closes the queue. Blocks already in it still arrive.
    pub(crate) fn close(mut self, end: End) {
        self.flush();
        let end = match end {
            End::Finished => FINISHED,
            End::Detached => DETACHED,
        };
        self.shared.end.store(end, Release);
        // `drop` does the rest.
    }

    pub(crate) fn stats(&self) -> &Arc<QueueStats> {
        &self.shared.stats
    }
}

impl<T> Drop for Tx<T> {
    fn drop(&mut self) {
        // Dropped without `close`, for example because a stage panicked.
        let _ = self
            .shared
            .end
            .compare_exchange(OPEN, FINISHED, Release, Relaxed);
        self.shared.stats.sent.store(self.sent, Relaxed);
        self.data.notify();
    }
}

impl<T> Rx<T> {
    /// Calls `f` with up to `max` blocks. Returns how many there were.
    #[inline]
    pub(crate) fn drain<E>(
        &mut self,
        max: usize,
        mut f: impl FnMut(Block<T>) -> Result<(), E>,
    ) -> Result<usize, E> {
        let count = self.ring.slots().min(max);
        if count == 0 {
            return Ok(0);
        }
        let chunk = self.ring.read_chunk(count).expect("slots were available");
        for block in chunk {
            f(block)?;
        }
        self.taken += count as u64;
        self.shared.stats.taken.store(self.taken, Relaxed);
        self.shared.room.notify();
        Ok(count)
    }

    /// True if nothing more will be added. Blocks may still be queued.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.end.load(Acquire) != OPEN
    }

    /// True if there are blocks to take or an end to handle.
    pub(crate) fn is_ready(&self) -> bool {
        self.is_closed() || !self.ring.is_empty()
    }

    /// Why the queue was closed, once it is empty.
    pub(crate) fn ended(&self) -> Option<End> {
        // Read before `is_empty`, because it is stored after the last push.
        let end = match self.shared.end.load(Acquire) {
            OPEN => return None,
            FINISHED => End::Finished,
            _ => End::Detached,
        };
        self.ring.is_empty().then_some(end)
    }
}

impl<T> Drop for Rx<T> {
    fn drop(&mut self) {
        self.shared.receiver_gone.store(true, Release);
        self.shared.room.notify();
    }
}
