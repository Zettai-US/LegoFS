use super::*;
use legofs_common::{
    lifecycle::LifecycleFileAttributes,
    namespace::{NamespaceOpenAccess, NamespaceOpenFile, NamespaceSession, NamespaceTruncate},
};

#[cfg(test)]
pub(super) struct TruncateProbe {
    pub(super) entered: Option<tokio::sync::oneshot::Sender<u64>>,
    pub(super) resume: std::sync::mpsc::Receiver<()>,
    pub(super) finished: Option<tokio::sync::oneshot::Sender<bool>>,
}

impl NamespaceAuthority {
    pub(super) fn execute_truncate(
        &self,
        handle: NamespaceOpenFile,
        size: u64,
        session: NamespaceSession,
    ) -> Result<NamespaceReply> {
        if size > i64::MAX as u64 {
            return Err(Error::Invalid);
        }
        // Match open's namespace -> OFD lock order. This blocking execution owns
        // its WAL/application work even if the async caller stops awaiting it.
        // Never wait for an earlier truncate while holding namespace admission.
        let _order = self.truncate_order.lock().map_err(|_| Error::Io)?;
        let mut state = self.state()?;
        let record = self.open_data_record(handle, session)?;
        let mut io = record.io.lock().map_err(|_| Error::Io)?;
        if io.closed {
            return Err(Error::Errno(libc::EBADF));
        }
        if handle.access == NamespaceOpenAccess::Read {
            return Err(Error::Errno(libc::EBADF));
        }
        if io.failed
            || record
                .session_failed
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Error::Io);
        }
        if record
            .session_receipts
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return Err(Error::Errno(libc::EBUSY));
        }
        let _publication = record.publication.write().map_err(|_| Error::Io)?;
        self.invalidate_file_read(&record)?;
        let gate = self.gate.current().map_err(|_| Error::Io)?;
        if gate.state != ServingGateState::Serving || gate.serving_incarnation != self.incarnation {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        let data = self.data.get().ok_or(Error::NotSupported)?;
        let shard = state.journal.state().map_err(|_| Error::Io)?;
        let inode = shard
            .inode(handle.file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Io)?
            .as_secs() as i64;
        let batch = NamespaceBatch {
            control: None,
            truncate: Some(NamespaceTruncate {
                file: handle.file,
                expected_inode_version: inode.version,
                previous: shard.previous_truncate(handle.file),
                attributes: LifecycleFileAttributes {
                    size,
                    mtime: now,
                    ctime: now,
                },
            }),
            ..Default::default()
        };
        #[cfg(test)]
        let mut probe = self.truncate_probe.lock().map_err(|_| Error::Io)?.take();
        state.failed = true;
        let prepared = (|| {
            let sequence = state.journal.append(&batch).map_err(|_| Error::Io)?;
            let application = data
                .storage
                .prepare_next_truncate(&state.journal, sequence)?;
            Ok((sequence, application))
        })();
        state.failed = prepared.is_err();
        drop(state);
        let mut result = prepared.and_then(|(_sequence, application)| {
            #[cfg(test)]
            if let Some(probe) = &mut probe {
                probe
                    .entered
                    .take()
                    .unwrap()
                    .send(_sequence)
                    .map_err(|_| Error::Io)?;
                // Test-only watchdog, never a protocol timeout or retry.
                probe
                    .resume
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .map_err(|_| Error::Io)?;
            }
            application.apply()?;
            self.publish_data_attributes(&[], &[handle.file])?;
            Ok(NamespaceReply::FileTruncated {
                file: handle.file,
                size,
            })
        });
        if result.is_err() {
            io.failed = true;
            record
                .session_failed
                .store(true, std::sync::atomic::Ordering::Release);
            let _ = self.publisher.disable();
            let _ = self
                .gate
                .transition(gate, ServingGateState::AdmissionClosed, self.incarnation);
        }
        // Release OFD/file admission before reacquiring namespace: open may
        // hold namespace while OFD retirement waits for this record's io lock.
        drop(_publication);
        drop(io);
        let mut state = self.state.lock().map_err(|_| Error::Io)?;
        if result.is_ok() && state.failed {
            result = Err(Error::Io);
        }
        if result.is_ok() && self.gate.current().map_err(|_| Error::Io)? != gate {
            result = Err(Error::Errno(libc::EHOSTDOWN));
        }
        if result.is_err() {
            state.failed = true;
            record
                .session_failed
                .store(true, std::sync::atomic::Ordering::Release);
            let _ = self.publisher.disable();
            let _ = self
                .gate
                .transition(gate, ServingGateState::AdmissionClosed, self.incarnation);
        }
        #[cfg(test)]
        if let Some(mut probe) = probe {
            let _ = probe.finished.take().unwrap().send(result.is_ok());
        }
        result
    }
}
