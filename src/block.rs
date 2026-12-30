//! [`Block`]: the unit of data that flows through a pipeline.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

/// A shared handle to one block of data.
///
/// Cloning bumps a reference count and never copies the data. Reading goes through `Deref`.
/// Writing goes through [`make_mut`](Self::make_mut), which is free when this is the only handle
/// to the block (the usual case in a chain) and copies the data otherwise, so a stage can never
/// change what another stage is reading.
///
/// ```
/// use datastream_rs::Block;
///
/// let mut a = Block::new(vec![1, 2, 3]);
/// a.make_mut()[0] = 10; // only handle: modified in place
/// let b = a.clone();
/// a.make_mut()[0] = 99; // `b` still reads the old data, so this copies first
/// assert_eq!((a[0], b[0]), (99, 10));
/// ```
pub struct Block<T>(Arc<T>);

impl<T> Block<T> {
    /// Wraps `value` in a new block.
    pub fn new(value: T) -> Self {
        Self(Arc::new(value))
    }

    /// Write access. Copies the data first if another handle to this block exists.
    pub fn make_mut(&mut self) -> &mut T
    where
        T: Clone,
    {
        Arc::make_mut(&mut self.0)
    }

    /// Takes the data out. Copies it if another handle to this block exists.
    pub fn into_inner(self) -> T
    where
        T: Clone,
    {
        Arc::unwrap_or_clone(self.0)
    }

    /// Takes the data out if this is the only handle, and gives the block back otherwise. Never
    /// copies; use it to reuse a buffer once every reader is done with it.
    pub fn try_into_inner(self) -> Result<T, Self> {
        Arc::try_unwrap(self.0).map_err(Self)
    }

    /// True if both handles refer to the same block.
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        Arc::ptr_eq(&a.0, &b.0)
    }
}

impl<T> Clone for Block<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for Block<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> From<T> for Block<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: fmt::Debug> fmt::Debug for Block<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Block").field(&*self.0).finish()
    }
}
