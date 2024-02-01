use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use std::any::Any;
use std::sync::Arc;

#[derive(Clone)]
pub struct NullBlock {}

pub struct WritableBlock {
    inner: Arc<Mutex<Box<dyn Any + Send>>>,
}

impl WritableBlock {
    pub fn new<T: 'static + Clone + Send>(val: T) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Box::new(val))),
        }
    }

    pub fn write<T: 'static + Clone>(&self) -> Result<MappedMutexGuard<'_, T>, String> {
        MutexGuard::try_map(self.inner.lock(), |v| v.downcast_mut::<T>())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn read<T: 'static + Clone>(&self) -> Result<MappedMutexGuard<'_, T>, String> {
        MutexGuard::try_map(self.inner.lock(), |v| v.downcast_mut::<T>())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn to_readable(&self) -> SharedBlock {
        SharedBlock {
            inner: self.inner.clone(),
        }
    }
}

pub struct SharedBlock {
    inner: Arc<Mutex<Box<dyn Any + Send>>>,
}

impl SharedBlock {
    pub fn new<T: 'static + Clone + Send>(val: T) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Box::new(val))),
        }
    }

    pub fn is_type<T: 'static + Clone + Send>(&self) -> bool {
        self.inner.lock().is::<T>()
    }

    pub fn read<T: 'static + Clone>(&self) -> Result<MappedMutexGuard<'_, T>, String> {
        MutexGuard::try_map(self.inner.lock(), |v| v.downcast_mut::<T>())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn to_writable<T: 'static + Clone + Send>(&self) -> Result<WritableBlock, String> {
        if !self.inner.lock().is::<T>() {
            return Err(String::from("Failed to retrieve requested type"));
        }

        // Make a copy of data
        if let Ok(val) = self.read::<T>() {
            Ok(WritableBlock {
                inner: Arc::new(Mutex::new(Box::new(val.clone()))),
            })
        } else {
            Err("Failed to copy block".to_string())
        }
    }
}

impl Clone for SharedBlock {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
