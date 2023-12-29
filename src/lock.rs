// use std::any::{Any, TypeId};
// use std::sync::{Arc, LockResult, RwLock, RwLockReadGuard, RwLockWriteGuard};

// pub struct SharedLock {
//     inner: Arc<RwLock<Box<dyn Any>>>,
// }

// impl SharedLock {
//     pub fn new(val: dyn Any) -> Self {
//         Self {
//             inner: Arc::new(RwLock::new(Box::new(val))),
//         }
//     }

//     pub fn write(&self) -> LockResult<RwLockWriteGuard<'_, >> {
//         self.inner.write()
//     }

//     pub fn read(&self) -> LockResult<RwLockReadGuard<'_, T>> {
//         self.inner.read()
//     }

//     pub fn read_only(&self) -> ReadOnly<T> {
//         ReadOnly {
//             inner: self.inner.clone(),
//         }
//     }
// }

// pub struct ReadOnly<T> {
//     inner: Arc<RwLock<T>>,
// }

// impl<T> ReadOnly<T> {
//     pub fn new(val: T) -> Self {
//         Self {
//             inner: Arc::new(RwLock::new(val)),
//         }
//     }

//     pub fn clone(&self) -> ReadOnly<T> {
//         Self {
//             inner: self.inner.clone(),
//         }
//     }

//     pub fn read(&self) -> LockResult<RwLockReadGuard<'_, T>> {
//         self.inner.read()
//     }
// }
