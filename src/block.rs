//! [`Block`]: the unit of data that flows through a pipeline.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

/// A shared handle to one block of data.
///
/// Cloning the handle does not copy the data. Read through `Deref`, write through
/// [`make_mut`](Self::make_mut).
pub struct Block<T>(Arc<T>);

impl<T> Block<T> {
    /// Wraps `value` in a new block.
    pub fn new(value: T) -> Self {
        Self(Arc::new(value))
    }

    /// Write access. Copies the data first if there are other handles.
    pub fn make_mut(&mut self) -> &mut T
    where
        T: Clone,
    {
        Arc::make_mut(&mut self.0)
    }

    /// Takes the data out, for example to reuse a buffer. Returns the block if there are other
    /// handles.
    pub fn try_take(self) -> Result<T, Self> {
        Arc::try_unwrap(self.0).map_err(Self)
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
