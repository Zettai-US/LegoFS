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
    fn lifetime(&self) -> Arc<super::lifetime::OfdLifetime>;
    fn add_fd_ref(&self);
    /// Drop one numeric-FD reference and return true for the final alias of
    /// this open file description.
    fn remove_fd_ref(&self) -> bool;
}

pub struct RwLockRefCellFileDescriptorWrapper {
    data: Arc<RwLock<SomethingOpen>>,
    fd_refs: Arc<AtomicUsize>,
    lifetime: Arc<super::lifetime::OfdLifetime>,
}

impl FileDescriptorWrapper for RwLockRefCellFileDescriptorWrapper {
    fn new(file: SomethingOpen) -> Self {
        return RwLockRefCellFileDescriptorWrapper {
            data: Arc::new(RwLock::new(file)),
            fd_refs: Arc::new(AtomicUsize::new(1)),
            lifetime: Arc::default(),
        };
    }

    fn clone(&self) -> Self {
        RwLockRefCellFileDescriptorWrapper {
            data: self.data.clone(),
            fd_refs: self.fd_refs.clone(),
            lifetime: self.lifetime.clone(),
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

    fn lifetime(&self) -> Arc<super::lifetime::OfdLifetime> {
        self.lifetime.clone()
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
    // Descriptor flags belong to the numeric FD, not the shared OFD.
    map: RwLock<HashMap<c_long, (FileDescriptorWrapper, i32)>>,
}

impl<T> HashMapFileDescriptorManager<T>
where
    T: FileDescriptorWrapper,
{
    pub fn descriptor_flags(&self, fd: c_long) -> Result<i32, crate::error::Error> {
        self.map
            .read()
            .unwrap()
            .get(&fd)
            .map(|(_, flags)| *flags)
            .ok_or(crate::error::Error::Errno(libc::EBADF))
    }

    pub fn set_descriptor_flags(&self, fd: c_long, flags: i32) -> Result<(), crate::error::Error> {
        let mut map = self.map.write().unwrap();
        let entry = map
            .get_mut(&fd)
            .ok_or(crate::error::Error::Errno(libc::EBADF))?;
        entry.1 = flags & libc::FD_CLOEXEC;
        Ok(())
    }

    pub fn dup2(&self, old_fd: c_long, new_fd: c_long) -> Result<(), crate::error::Error> {
        // Keep lookup, alias admission and insertion atomic with final removal.
        // A cloned wrapper alone is not a live numeric-FD reference.
        let mut map = self.map.write().unwrap();
        let file = map
            .get(&old_fd)
            .ok_or(crate::error::Error::Errno(libc::EBADF))?
            .0
            .clone();
        if map.contains_key(&new_fd) {
            return Err(crate::error::Error::NotSupported);
        }
        file.add_fd_ref();
        map.insert(new_fd, (file, 0));
        Ok(())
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
            .map(|(file, _)| file.clone())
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
            .map(|(file, _)| file.clone())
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
        let flags = if file.flags() & libc::O_CLOEXEC != 0 {
            libc::FD_CLOEXEC
        } else {
            0
        };
        self.map.write().unwrap().insert(fd, (T::new(file), flags));
        fd
    }

    fn get(&self, fd: c_long) -> Option<Self::FileDescriptor> {
        match self.map.read().unwrap().get(&fd) {
            None => None,
            Some((file, _)) => Some(file.clone()),
        }
    }

    fn contains(&self, fd: c_long) -> bool {
        self.map.read().unwrap().contains_key(&fd)
    }

    fn remove(&self, fd: c_long) -> Option<(Self::FileDescriptor, bool)> {
        self.map.write().unwrap().remove(&fd).map(|(file, _)| {
            let last = file.remove_fd_ref();
            (file, last)
        })
    }

    fn dup(&self, fd: c_long) -> c_long {
        let new_fd = self.allocate_fd();
        match self.dup2(fd, new_fd) {
            Ok(()) => new_fd,
            Err(_) => -(libc::EBADF as c_long),
        }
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
