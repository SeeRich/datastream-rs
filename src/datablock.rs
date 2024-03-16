use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::sync::Arc;

#[derive(PartialEq, Clone, Debug)]
pub enum DataBlockEvent {
    Eof,
}

#[derive(Clone)]
pub struct DataBlock<T: Send + Clone> {
    event: Option<DataBlockEvent>,
    pub data: Option<T>,
}

#[derive(Clone)]
pub struct WritableBlock<T: Send + Clone> {
    inner: Arc<RwLock<DataBlock<T>>>,
}

impl<T: Send + Clone> WritableBlock<T> {
    pub fn new(val: T) -> Self {
        Self {
            inner: Arc::new(RwLock::new(DataBlock {
                event: None,
                data: Some(val),
            })),
        }
    }

    pub fn new_event(event: DataBlockEvent) -> Self {
        Self {
            inner: Arc::new(RwLock::new(DataBlock {
                event: Some(event),
                data: None,
            })),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, DataBlock<T>> {
        self.inner.read()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, DataBlock<T>> {
        self.inner.write()
    }

    pub fn to_readable(&self) -> SharedBlock<T> {
        SharedBlock {
            inner: Arc::new(self.inner.read().clone()),
        }
    }
}

pub struct SharedBlock<T: Send + Clone> {
    inner: Arc<DataBlock<T>>,
}

impl<T: Send + Clone> SharedBlock<T> {
    pub fn new(val: T) -> Self {
        Self {
            inner: Arc::new(DataBlock {
                event: None,
                data: Some(val),
            }),
        }
    }

    pub fn new_event(event: DataBlockEvent) -> Self {
        Self {
            inner: Arc::new(DataBlock {
                event: Some(event),
                data: None,
            }),
        }
    }

    pub fn has_data(&self) -> bool {
        self.inner.data.is_some()
    }

    pub fn is_eof(&self) -> bool {
        self.inner
            .event
            .as_ref()
            .map_or_else(|| false, |e| *e == DataBlockEvent::Eof)
    }

    pub fn data(&self) -> Option<&T> {
        self.inner.data.as_ref()
    }

    /// Copies the data into a new WritableBlock
    pub fn to_writable(&self) -> WritableBlock<T> {
        // Make a copy of data
        WritableBlock {
            inner: Arc::new(RwLock::new(DataBlock {
                event: self.inner.event.clone(),
                data: self.inner.data.clone(),
            })),
        }
    }
}

impl<T: Send + Clone> Clone for SharedBlock<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

assert_impl_all!(SharedBlock<u32>: Send, Sync, Clone);
assert_impl_all!(DataBlock<u32>: Send, Sync);
