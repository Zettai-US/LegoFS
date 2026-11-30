//! Process-local OFD admission shared by dup aliases. A final close waits for
//! admitted asynchronous I/O before closing the authority handle. Offset-free
//! I/O shares admission; only operations that update the OFD position serialize.
use crate::error::Error;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, RwLock};

#[derive(Default)]
pub struct OfdLifetime {
    closed: Arc<RwLock<bool>>,
    position: Arc<Mutex<()>>,
}
impl OfdLifetime {
    pub async fn enter(&self) -> Result<OwnedRwLockReadGuard<bool>, Error> {
        let guard = self.closed.clone().read_owned().await;
        if *guard {
            return Err(Error::Errno(libc::EBADF));
        }
        Ok(guard)
    }
    /// Call only while holding admission; all position-sensitive operations
    /// acquire these locks in the same order. pread/pwrite need no position lock.
    pub async fn position(&self) -> OwnedMutexGuard<()> {
        self.position.clone().lock_owned().await
    }
    /// After numeric-FD removal, close exactly once on the final alias. Once
    /// this returns, no admitted operation can still touch the authority handle.
    /// A caller cancelled after this point must never reopen local admission.
    pub async fn close(&self) -> Result<(), Error> {
        let mut closed = self.closed.write().await;
        if *closed {
            return Err(Error::Errno(libc::EBADF));
        }
        *closed = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fd_table::{
            fd_table::HashmapFDTable,
            fd_wrapper::{FileDescriptorManager, FileDescriptorWrapper},
        },
        file::{OpenFile, SomethingOpen},
    };
    use std::task::Poll;

    #[test]
    fn dup_and_last_close_have_one_atomic_alias_decision() {
        for _ in 0..100 {
            let table = Arc::new(HashmapFDTable::new());
            let fd = table.add(SomethingOpen::OpenFile(OpenFile::new(
                "/file",
                libc::O_RDWR,
            )));
            let start = Arc::new(std::sync::Barrier::new(2));
            let peer = table.clone();
            let ready = start.clone();
            let duplicate = std::thread::spawn(move || {
                ready.wait();
                peer.dup(fd)
            });
            start.wait();
            let (_, last) = table.remove(fd).unwrap();
            let alias = duplicate.join().unwrap();
            if alias >= 0 {
                assert!(!last);
                assert!(table.remove(alias).unwrap().1);
            } else {
                assert_eq!(alias, -(libc::EBADF as i64));
                assert!(last);
            }
        }
    }

    #[test]
    fn final_alias_close_waits_for_admitted_io_and_rejects_stale_wrappers() {
        futures::executor::block_on(async {
            let table = HashmapFDTable::new();
            let fd = table.add(SomethingOpen::OpenFile(OpenFile::new(
                "/file",
                libc::O_RDWR,
            )));
            let alias = table.dup(fd);
            let wrapper = table.get(fd).unwrap();
            let lifetime = wrapper.lifetime();
            assert!(Arc::ptr_eq(
                &lifetime,
                &table.get(alias).unwrap().lifetime()
            ));
            let first = lifetime.enter().await.unwrap();
            let second = lifetime.enter().await.unwrap();
            let (_, last) = table.remove(fd).unwrap();
            assert!(!last);
            let (_, last) = table.remove(alias).unwrap();
            assert!(last);
            let close = lifetime.close();
            tokio::pin!(close);
            assert!(matches!(futures::poll!(&mut close), Poll::Pending));
            drop(first);
            assert!(matches!(futures::poll!(&mut close), Poll::Pending));
            drop(second);
            close.await.unwrap();
            assert!(matches!(
                lifetime.enter().await,
                Err(Error::Errno(libc::EBADF))
            ));
            assert!(lifetime.close().await.is_err());
        });
    }

    #[test]
    fn aliases_serialize_positions_without_serializing_independent_ofds() {
        futures::executor::block_on(async {
            let first = OfdLifetime::default();
            let second = OfdLifetime::default();
            let _admission = first.enter().await.unwrap();
            let held = first.position().await;
            let queued = first.position();
            tokio::pin!(queued);
            assert!(matches!(futures::poll!(&mut queued), Poll::Pending));
            let _other_admission = second.enter().await.unwrap();
            let _other_position = second.position().await;
            let _position_free = first.enter().await.unwrap();
            drop(held);
            queued.await;
        });
    }
}
