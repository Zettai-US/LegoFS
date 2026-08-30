use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, RwLock};

use crate::file::SomethingOpen;
use libc::c_long;
use sharded_slab::Slab;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;

pub trait FileDescriptorWrapper {
    fn new(file: SomethingOpen) -> Self;
    fn clone(&self) -> Self;
    fn access_ref<T>(&self, access: impl FnMut(&SomethingOpen) -> T) -> T;
    fn access_mut<T>(&self, access: impl FnMut(&mut SomethingOpen) -> T) -> T;
    fn add_fd_ref(&self);
    /// Drop one numeric-FD reference and return true for the final alias of
    /// this open file description.
    fn remove_fd_ref(&self) -> bool;
}

pub struct RwLockRefCellFileDescriptorWrapper {
    data: Arc<RwLock<SomethingOpen>>,
    fd_refs: Arc<AtomicUsize>,
}

impl FileDescriptorWrapper for RwLockRefCellFileDescriptorWrapper {
    fn new(file: SomethingOpen) -> Self {
        return RwLockRefCellFileDescriptorWrapper {
            data: Arc::new(RwLock::new(file)),
            fd_refs: Arc::new(AtomicUsize::new(1)),
        };
    }

    fn clone(&self) -> Self {
        RwLockRefCellFileDescriptorWrapper {
            data: self.data.clone(),
            fd_refs: self.fd_refs.clone(),
        }
    }

    fn access_ref<T>(&self, mut access: impl FnMut(&SomethingOpen) -> T) -> T {
        let data = self.data.read().unwrap();
        access(&*data)
    }

    fn access_mut<T>(&self, mut access: impl FnMut(&mut SomethingOpen) -> T) -> T {
        let mut data = self.data.write().unwrap();
        access(&mut *data)
    }

    fn add_fd_ref(&self) {
        let previous = self.fd_refs.fetch_add(1, AtomicOrdering::Relaxed);
        assert!(previous != 0 && previous != usize::MAX);
    }

    fn remove_fd_ref(&self) -> bool {
        let previous = self.fd_refs.fetch_sub(1, AtomicOrdering::AcqRel);
        assert!(previous != 0);
        previous == 1
    }
}

pub trait FileDescriptorManager {
    type FileDescriptor: FileDescriptorWrapper;
    fn new() -> Self;
    fn add(&self, file: SomethingOpen) -> c_long;
    fn get(&self, fd: c_long) -> Option<Self::FileDescriptor>;
    fn contains(&self, fd: c_long) -> bool;
    fn remove(&self, fd: c_long) -> Option<(Self::FileDescriptor, bool)>;
    fn dup(&self, fd: c_long) -> c_long;
    // fn dup2(&self, old_fd: c_long, new_fd: c_long);
}

pub struct HashMapFileDescriptorManager<FileDescriptorWrapper> {
    next_fd: std::sync::atomic::AtomicI64,
    map: RwLock<HashMap<c_long, FileDescriptorWrapper>>,
}

impl<T> HashMapFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    pub fn dup2(&self, old_fd: c_long, new_fd: c_long) {
        let file = self.get(old_fd).unwrap().clone();
        file.add_fd_ref();
        let replaced = self.map.write().unwrap().insert(new_fd, file);
        assert!(replaced.is_none(), "dup2 target must be vacant");
    }

    fn allocate_fd(&self) -> c_long {
        self.next_fd.fetch_add(1, Ordering::Relaxed)
    }

    pub fn rewrite_paths_after_rename(&self, from: &str, to: &str, exchange: bool) {
        let descriptors: Vec<T> = self
            .map
            .read()
            .unwrap()
            .values()
            .map(FileDescriptorWrapper::clone)
            .collect();
        for descriptor in descriptors {
            descriptor.access_mut(|open| open.rewrite_path_after_rename(from, to, exchange));
        }
    }

    pub fn record_truncate_by_path(&self, path: &str, size: usize) {
        let descriptors: Vec<T> = self
            .map
            .read()
            .unwrap()
            .values()
            .map(FileDescriptorWrapper::clone)
            .collect();
        for descriptor in descriptors {
            descriptor.access_mut(|open| {
                if open.path() == path {
                    open.record_truncate(size);
                }
            });
        }
    }
}

impl<T> FileDescriptorManager for HashMapFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    type FileDescriptor = T;

    fn new() -> Self {
        return HashMapFileDescriptorManager {
            next_fd: std::sync::atomic::AtomicI64::new(100000),
            map: RwLock::new(HashMap::new()),
        };
    }

    fn add(&self, file: SomethingOpen) -> c_long {
        let fd = self.allocate_fd();
        self.map.write().unwrap().insert(fd, T::new(file));
        fd
    }

    fn get(&self, fd: c_long) -> Option<Self::FileDescriptor> {
        match self.map.read().unwrap().get(&fd) {
            None => None,
            Some(fd) => Some(fd.clone()),
        }
    }

    fn contains(&self, fd: c_long) -> bool {
        self.map.read().unwrap().contains_key(&fd)
    }

    fn remove(&self, fd: c_long) -> Option<(Self::FileDescriptor, bool)> {
        self.map.write().unwrap().remove(&fd).map(|file| {
            let last = file.remove_fd_ref();
            (file, last)
        })
    }

    fn dup(&self, fd: c_long) -> c_long {
        let new_fd = self.allocate_fd();
        self.dup2(fd, new_fd);
        new_fd
    }
    // fn dup2(&self, oldfd: i64, newfd: i64) {
    //     let file = self.map.read().unwrap().get(&oldfd).unwrap().clone();
    //     self.map.write().unwrap().insert(newfd,file);
    //  }
}

pub struct BTreeMapFileDescriptorManager<FileDescriptorWrapper> {
    next_fd: std::sync::atomic::AtomicI64,
    map: RwLock<BTreeMap<c_long, FileDescriptorWrapper>>,
}

impl<T> BTreeMapFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    fn dup2(&self, old_fd: c_long, new_fd: c_long) {
        let file = self.get(old_fd).unwrap().clone();
        file.add_fd_ref();
        let replaced = self.map.write().unwrap().insert(new_fd, file);
        assert!(replaced.is_none(), "dup2 target must be vacant");
    }

    fn allocate_fd(&self) -> c_long {
        self.next_fd.fetch_add(1, Ordering::Relaxed)
    }
}

impl<T> FileDescriptorManager for BTreeMapFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    type FileDescriptor = T;

    fn new() -> Self {
        return BTreeMapFileDescriptorManager {
            next_fd: std::sync::atomic::AtomicI64::new(100000),
            map: RwLock::new(BTreeMap::new()),
        };
    }

    fn add(&self, file: SomethingOpen) -> c_long {
        let fd = self.allocate_fd();
        self.map.write().unwrap().insert(fd, T::new(file));
        fd
    }

    fn get(&self, fd: c_long) -> Option<Self::FileDescriptor> {
        match self.map.read().unwrap().get(&fd) {
            None => None,
            Some(fd) => Some(fd.clone()),
        }
    }

    fn contains(&self, fd: c_long) -> bool {
        self.map.read().unwrap().contains_key(&fd)
    }

    fn remove(&self, fd: c_long) -> Option<(Self::FileDescriptor, bool)> {
        self.map.write().unwrap().remove(&fd).map(|file| {
            let last = file.remove_fd_ref();
            (file, last)
        })
    }

    fn dup(&self, fd: c_long) -> c_long {
        let new_fd = self.allocate_fd();
        self.dup2(fd, new_fd);
        new_fd
    }
}

pub struct ShardedSlabFileDescriptorManager<FileDescriptorWrapper> {
    slab: Slab<FileDescriptorWrapper>,
}

impl<T> FileDescriptorManager for ShardedSlabFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    type FileDescriptor = T;

    fn new() -> Self {
        return ShardedSlabFileDescriptorManager { slab: Slab::new() };
    }

    fn add(&self, file: SomethingOpen) -> c_long {
        self.slab.insert(T::new(file)).unwrap() as c_long
    }

    fn get(&self, fd: c_long) -> Option<Self::FileDescriptor> {
        let entry = self.slab.get(fd as _);
        match entry {
            None => None,
            Some(fd) => Some(fd.deref().clone()),
        }
    }

    fn contains(&self, fd: c_long) -> bool {
        self.slab.contains(fd as _)
    }

    fn remove(&self, fd: c_long) -> Option<(Self::FileDescriptor, bool)> {
        self.slab.take(fd as _).map(|file| {
            let last = file.remove_fd_ref();
            (file, last)
        })
    }

    fn dup(&self, fd: c_long) -> c_long {
        let data = self.get(fd).unwrap();
        data.add_fd_ref();
        self.slab.insert(data).unwrap() as c_long
    }
}
