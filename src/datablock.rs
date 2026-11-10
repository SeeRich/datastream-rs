//! Block types: [`SharedBlock`] for reading, [`WritableBlock`] for modifying.
//!
//! The rule the types enforce: data is either shared and immutable, or owned by exactly one stage
//! and mutable. Converting between the two only copies when it has to.

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// An immutable block that any number of stages and threads can read at once.
///
/// Cloning bumps a reference count; the payload is never copied.
pub struct SharedBlock<T>(Arc<T>);

impl<T> SharedBlock<T> {
    pub fn new(val: T) -> Self {
        Self(Arc::new(val))
    }

    /// Takes the payload for modification. It is moved without a copy when this is the only
    /// handle to the block (the usual case in a linear chain), and cloned otherwise.
    pub fn into_writable(self) -> WritableBlock<T>
    where
        T: Clone,
    {
        WritableBlock(Arc::unwrap_or_clone(self.0))
    }

    /// Takes the payload without copying if this is the only handle to the block, and gives the
    /// block back otherwise. It never copies, so it needs no `T: Clone`. Use it to recycle a
    /// buffer once every reader is done with it.
    ///
    /// ```
    /// use datastream_rs::SharedBlock;
    ///
    /// let block = SharedBlock::new(vec![1u8; 4096]);
    /// let reader = block.clone();
    /// let block = block.try_into_writable().unwrap_err(); // `reader` still holds it
    /// drop(reader);
    /// let mut buffer = block.try_into_writable().unwrap(); // only handle left: no copy
    /// buffer.fill(2);
    /// ```
    pub fn try_into_writable(self) -> Result<WritableBlock<T>, Self> {
        Arc::try_unwrap(self.0).map(WritableBlock).map_err(Self)
    }

    /// Copies the payload into a new writable block, leaving this one untouched.
    pub fn to_writable(&self) -> WritableBlock<T>
    where
        T: Clone,
    {
        WritableBlock(T::clone(&self.0))
    }

    /// True if both handles point at the same block.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<T> Clone for SharedBlock<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for SharedBlock<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for SharedBlock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedBlock").field(&*self.0).finish()
    }
}

/// A block owned by a single stage, free to modify through `DerefMut`.
///
/// [`freeze`](Self::freeze) turns it into a [`SharedBlock`] without copying the payload.
pub struct WritableBlock<T>(T);

impl<T> WritableBlock<T> {
    pub fn new(val: T) -> Self {
        Self(val)
    }

    /// Makes the block shareable. The payload is moved, not copied.
    pub fn freeze(self) -> SharedBlock<T> {
        SharedBlock::new(self.0)
    }

    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for WritableBlock<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for WritableBlock<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for WritableBlock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WritableBlock").field(&self.0).finish()
    }
}

// Compile-time check: blocks of thread-safe data can cross threads.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SharedBlock<Vec<u8>>>();
    assert_send_sync::<WritableBlock<Vec<u8>>>();
};
