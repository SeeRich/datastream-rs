use parking_lot::{
    MappedRwLockReadGuard, MappedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use std::any::Any;
use std::sync::Arc;

struct NullBlock {}

pub struct WritableBlock {
    inner: Arc<RwLock<Box<dyn Any>>>,
}

impl WritableBlock {
    pub fn new<T: 'static>(val: T) -> Self {
        Self {
            inner: Arc::new(RwLock::new(Box::new(val))),
        }
    }

    pub fn write<T: 'static>(&self) -> Result<MappedRwLockWriteGuard<'_, T>, String> {
        RwLockWriteGuard::try_map(self.inner.write(), |v| v.downcast_mut())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn read<T: 'static>(&self) -> Result<MappedRwLockReadGuard<'_, T>, String> {
        RwLockReadGuard::try_map(self.inner.read(), |v| v.downcast_ref())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn to_readable(&self) -> ReadableBlock {
        ReadableBlock {
            inner: self.inner.clone(),
        }
    }
}

pub struct ReadableBlock {
    inner: Arc<RwLock<Box<dyn Any>>>,
}

impl ReadableBlock {
    pub fn new<T: 'static>(val: T) -> Self {
        Self {
            inner: Arc::new(RwLock::new(Box::new(val))),
        }
    }

    pub fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }

    pub fn read<T: 'static + std::fmt::Debug>(
        &self,
    ) -> Result<MappedRwLockReadGuard<'_, T>, String> {
        RwLockReadGuard::try_map(self.inner.read(), |v| v.downcast_ref())
            .map_err(|_| String::from("Failed to retrieve requested type"))
    }

    pub fn to_writable<T: 'static>(&self) -> Result<WritableBlock, String> {
        if !self.inner.read().is::<T>() {
            return Err(String::from("Failed to retrieve requested type"));
        }

        Ok(WritableBlock {
            inner: self.inner.clone(),
        })
    }
}

fn example_readonly(block: ReadableBlock) -> ReadableBlock {
    if let Ok(val) = block.read::<u64>() {
        println!("Read Only: {}", val);
    } else {
        println!("Failed example_readonly");
    }
    block
}

fn example_modify(block: ReadableBlock) -> ReadableBlock {
    if let Ok(int_block) = block.to_writable::<u64>() {
        if let Ok(mut val) = int_block.write::<u64>() {
            *val += 1;
            return int_block.to_readable();
        }
    }

    println!("Failed example_modify");
    ReadableBlock::new(NullBlock {})
}

fn main() {
    let int_block = WritableBlock::new::<u64>(45);

    // Write/modify example
    let modified_block = example_modify(int_block.to_readable());

    // Read example
    example_readonly(modified_block);
}
