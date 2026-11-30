use super::*;
use legofs_common::{
    lifecycle::LifecycleReadLease,
    namespace::{NamespaceOpenAccess, NamespaceOpenFile, NamespaceSession},
};
const MAX_OPEN_PER_SESSION: usize = 4096;
const MAX_READ_BATCH: usize = 128;
const MAX_READS_PER_OFD: usize = 1024;
#[derive(Default)]
pub(super) struct OpenFiles {
    next_id: u64,
    entries: HashMap<u64, Arc<OpenRecord>>,
    sessions: HashMap<NamespaceSession, OpenSession>,
    files: HashMap<FileId, OpenFileState>,
}
#[derive(Default)]
struct OpenFileState {
    count: usize,
    publication: Arc<std::sync::RwLock<()>>,
    file_reads: Arc<Mutex<super::read_snapshot::FileReads>>,
}
#[derive(Default)]
struct OpenSession {
    count: usize,
    receipts: Arc<std::sync::atomic::AtomicUsize>,
    failed: Arc<std::sync::atomic::AtomicBool>,
}
pub(super) struct OpenRecord {
    pub(super) session_receipts: Arc<std::sync::atomic::AtomicUsize>,
    pub(super) session_failed: Arc<std::sync::atomic::AtomicBool>,
    pub(super) handle: NamespaceOpenFile,
    pub(super) publication: Arc<std::sync::RwLock<()>>,
    pub(super) file_reads: Arc<Mutex<super::read_snapshot::FileReads>>,
    pub(super) io: Mutex<OpenIo>,
}
#[derive(Default)]
pub(super) struct OpenIo {
    pub(super) closed: bool,
    pub(super) file_read: Option<legofs_common::namespace::NamespaceFileReadGrant>,
    reads: HashMap<u64, LifecycleReadLease>,
    pub(super) writes: HashMap<u64, legofs_common::namespace::NamespaceWriteTicket>,
    pub(super) receipts: HashMap<u64, legofs_common::lifecycle::PayloadPersistTicket>,
    pub(super) failed: bool,
}
fn bad_fd() -> Error {
    Error::Errno(libc::EBADF)
}
impl NamespaceAuthority {
    pub async fn execute_for_session(
        self: Arc<Self>,
        operation: NamespaceOp,
        session: Option<NamespaceSession>,
    ) -> Result<NamespaceReply> {
        if !matches!(
            &operation,
            NamespaceOp::SyncFilesystem
                | NamespaceOp::CreateOpenFile { .. }
                | NamespaceOp::OpenFile { .. }
                | NamespaceOp::CloseFile { .. }
                | NamespaceOp::AcquireFileRead { .. }
                | NamespaceOp::ReleaseFileRead { .. }
                | NamespaceOp::AcquireByteRead { .. }
                | NamespaceOp::AcquireReads { .. }
                | NamespaceOp::ReleaseReads { .. }
                | NamespaceOp::AcquireWriteArena { .. }
                | NamespaceOp::CommitWrites { .. }
                | NamespaceOp::ReleaseWriteArena { .. }
                | NamespaceOp::SubmitWriteReceipts { .. }
                | NamespaceOp::TruncateFile { .. }
                | NamespaceOp::SyncFile { .. }
                | NamespaceOp::SelectWriteGeometry { .. }
                | NamespaceOp::ReadFileInfo { .. }
        ) {
            return self.execute_serving(operation).await;
        }
        let session = session.filter(|s| s.valid()).ok_or(Error::Invalid)?;
        if matches!(&operation, NamespaceOp::SyncFilesystem) {
            let gate = self.gate.current().map_err(|_| Error::Io)?;
            if gate.state != ServingGateState::Serving
                || gate.serving_incarnation != self.incarnation
            {
                return Err(Error::Errno(libc::EHOSTDOWN));
            }
            {
                let ofds = self.ofds.lock().map_err(|_| Error::Io)?;
                if let Some(entry) = ofds.sessions.get(&session) {
                    if entry.failed.load(std::sync::atomic::Ordering::Acquire) {
                        return Err(Error::Io);
                    }
                    // A wait cannot consume proofs queued behind itself on the
                    // same SPSC lane. Managed clients drain them before sync.
                    if entry.receipts.load(std::sync::atomic::Ordering::Acquire) != 0 {
                        return Err(Error::Errno(libc::EBUSY));
                    }
                }
            }
            self.data
                .get()
                .ok_or(Error::NotSupported)?
                .clone()
                .sync()
                .await?;
            return Ok(NamespaceReply::FilesystemSynced {
                authority: self.authority,
            });
        }
        if let NamespaceOp::SyncFile { handle } = &operation {
            let gate = self.gate.current().map_err(|_| Error::Io)?;
            if gate.state != ServingGateState::Serving
                || gate.serving_incarnation != self.incarnation
            {
                return Err(Error::Errno(libc::EHOSTDOWN));
            }
            let record = self.open_record(*handle, session)?;
            {
                let io = record.io.lock().map_err(|_| Error::Io)?;
                if io.closed {
                    return Err(bad_fd());
                }
                if io.failed
                    || record
                        .session_failed
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(Error::Io);
                }
                // Includes every OFD on this SQ. Waiting with any local proof
                // outstanding would prevent that proof from being submitted.
                if record
                    .session_receipts
                    .load(std::sync::atomic::Ordering::Acquire)
                    != 0
                {
                    return Err(Error::Errno(libc::EBUSY));
                }
            }
            let data = self.data.get().ok_or(Error::NotSupported)?.clone();
            data.sync().await?;
            return Ok(NamespaceReply::FileSynced { file: handle.file });
        }
        if let NamespaceOp::CreateOpenFile { directory, .. } = &operation {
            self.ensure_directory_view(directory).await?;
        }
        tokio::task::spawn_blocking(move || self.execute_ofd(operation, session))
            .await
            .map_err(|_| Error::Io)?
    }
    fn validate_open(
        &self,
        state: &State,
        file: FileId,
        cred: &Cred,
        access: NamespaceOpenAccess,
    ) -> Result<()> {
        self.manifest
            .validate_file_id(file)
            .map_err(|_| Error::Invalid)?;
        if file.home_authority != self.authority {
            return Err(Error::Invalid);
        }
        Self::admit_inode(state, file)?;
        let inode = &state
            .journal
            .state()
            .map_err(|_| Error::Io)?
            .inode(file)
            .map_err(|_| Error::Invalid)?
            .ok_or(Error::NotFound)?
            .value;
        if access == NamespaceOpenAccess::DirectoryRead {
            if !inode.metadata.is_dir() {
                return Err(Error::NotDir);
            }
        } else {
            if inode.metadata.is_dir() {
                return Err(Error::IsDir);
            }
            if inode.metadata.mode & libc::S_IFMT as u32 != libc::S_IFREG as u32 {
                return Err(Error::NotSupported);
            }
        }
        if inode.metadata.nlink == 0 {
            return Err(Error::NotFound);
        }
        if !cred.check_access(
            inode.metadata.mode,
            inode.metadata.uid,
            inode.metadata.gid,
            access.permission_mask(),
        ) {
            return Err(Error::Errno(libc::EACCES));
        }
        if access != NamespaceOpenAccess::DirectoryRead {
            let data = self.data.get().ok_or(Error::NotSupported)?;
            if !data.storage.file_info(file)?.exists {
                return Err(Error::Io);
            }
        }
        Ok(())
    }
    // Callers retain namespace admission, which excludes other opens while
    // creation preflights capacity. Close may only free capacity meanwhile.
    fn install_open(
        &self,
        file: FileId,
        access: NamespaceOpenAccess,
        session: NamespaceSession,
    ) -> Result<NamespaceReply> {
        let mut ofds = self.ofds.lock().map_err(|_| Error::Io)?;
        if ofds.sessions.get(&session).map_or(0, |entry| entry.count) >= MAX_OPEN_PER_SESSION {
            return Err(Error::Errno(libc::EMFILE));
        }
        let ofd_id = ofds.next_id.checked_add(1).ok_or(Error::NoSpace)?;
        let handle = NamespaceOpenFile {
            file,
            serving_incarnation: self.incarnation,
            session,
            ofd_id,
            access,
        };
        ofds.next_id = ofd_id;
        let session_state = ofds.sessions.entry(session).or_default();
        session_state.count += 1;
        let session_receipts = session_state.receipts.clone();
        let session_failed = session_state.failed.clone();
        let file_state = ofds.files.entry(file).or_default();
        file_state.count += 1;
        let publication = file_state.publication.clone();
        let file_reads = file_state.file_reads.clone();
        ofds.entries.insert(
            ofd_id,
            Arc::new(OpenRecord {
                handle,
                publication,
                file_reads,
                session_receipts,
                session_failed,
                io: Mutex::default(),
            }),
        );
        Ok(NamespaceReply::Opened(handle))
    }
    pub(super) fn open_record(
        &self,
        handle: NamespaceOpenFile,
        session: NamespaceSession,
    ) -> Result<Arc<OpenRecord>> {
        if handle.session != session || handle.serving_incarnation != self.incarnation {
            return Err(bad_fd());
        }
        let ofds = self.ofds.lock().map_err(|_| Error::Io)?;
        let record = ofds.entries.get(&handle.ofd_id).ok_or_else(bad_fd)?;
        if record.handle != handle {
            return Err(bad_fd());
        }
        Ok(record.clone())
    }
    pub(super) fn open_data_record(
        &self,
        handle: NamespaceOpenFile,
        session: NamespaceSession,
    ) -> Result<Arc<OpenRecord>> {
        let record = self.open_record(handle, session)?;
        if handle.access == NamespaceOpenAccess::DirectoryRead {
            return Err(Error::IsDir);
        }
        Ok(record)
    }

    /// Lock ordering: table -> record. Callers release the record lock before
    /// retirement. No namespace application lock participates in data/close.
    pub(super) fn retire_closed(&self, record: &Arc<OpenRecord>) -> Result<()> {
        let mut ofds = self.ofds.lock().map_err(|_| Error::Io)?;
        let handle = record.handle;
        if !ofds
            .entries
            .get(&handle.ofd_id)
            .is_some_and(|r| Arc::ptr_eq(r, record))
        {
            return Ok(());
        }
        let io = record.io.lock().map_err(|_| Error::Io)?;
        if !io.closed
            || io.file_read.is_some()
            || !io.reads.is_empty()
            || !io.writes.is_empty()
            || !io.receipts.is_empty()
            || io.failed
        {
            return Ok(());
        }
        ofds.entries.remove(&handle.ofd_id);
        let count = ofds.sessions.get_mut(&handle.session).ok_or(Error::Io)?;
        count.count -= 1;
        if count.count == 0 {
            ofds.sessions.remove(&handle.session);
        }
        let count = ofds.files.get_mut(&handle.file).ok_or(Error::Io)?;
        count.count -= 1;
        if count.count == 0 {
            ofds.files.remove(&handle.file);
        }
        Ok(())
    }
    fn execute_ofd(
        &self,
        operation: NamespaceOp,
        session: NamespaceSession,
    ) -> Result<NamespaceReply> {
        let gate = self.gate.current().map_err(|_| Error::Io)?;
        if gate.state != ServingGateState::Serving || gate.serving_incarnation != self.incarnation {
            return Err(Error::Errno(libc::EHOSTDOWN));
        }
        if let NamespaceOp::TruncateFile { handle, size } = operation {
            return self.execute_truncate(handle, size, session);
        }
        if matches!(
            &operation,
            NamespaceOp::AcquireWriteArena { .. }
                | NamespaceOp::CommitWrites { .. }
                | NamespaceOp::ReleaseWriteArena { .. }
                | NamespaceOp::SubmitWriteReceipts { .. }
                | NamespaceOp::SelectWriteGeometry { .. }
                | NamespaceOp::ReadFileInfo { .. }
        ) {
            return self.execute_write(operation, session);
        }
        if matches!(
            &operation,
            NamespaceOp::AcquireFileRead { .. } | NamespaceOp::ReleaseFileRead { .. }
        ) {
            return self.execute_file_read(operation, session);
        }
        match operation {
            NamespaceOp::CreateOpenFile {
                exclusive,
                directory,
                name,
                cred,
                mode,
                access,
            } => {
                if access == NamespaceOpenAccess::DirectoryRead {
                    return Err(Error::Invalid);
                }
                let mut state = self.state()?;
                self.data.get().ok_or(Error::NotSupported)?;
                // Existing-name open needs search permission, not parent write.
                // Missing-name creation performs its own write admission below.
                self.admit(&state, &directory, &name, &cred, false)?;
                let existing = state
                    .journal
                    .state()
                    .map_err(|_| Error::Io)?
                    .lookup(directory.file(), &name)
                    .map_err(|_| Error::Invalid)?
                    .map(|entry| entry.value);
                if let Some(file) = existing {
                    if exclusive {
                        return Err(Error::Exists);
                    }
                    if file.home_authority != self.authority {
                        return Err(Error::NotSupported);
                    }
                    let inode = state
                        .journal
                        .state()
                        .map_err(|_| Error::Io)?
                        .inode(file)
                        .map_err(|_| Error::Io)?
                        .ok_or(Error::Io)?;
                    if inode.value.metadata.is_symlink() {
                        return Ok(NamespaceReply::OpenSymlink {
                            file,
                            target: inode.value.symlink_target.clone().ok_or(Error::Io)?,
                        });
                    }
                    self.validate_open(&state, file, &cred, access)?;
                    return self.install_open(file, access, session);
                }
                {
                    let ofds = self.ofds.lock().map_err(|_| Error::Io)?;
                    if ofds.sessions.get(&session).map_or(0, |entry| entry.count)
                        >= MAX_OPEN_PER_SESSION
                    {
                        return Err(Error::Errno(libc::EMFILE));
                    }
                    ofds.next_id.checked_add(1).ok_or(Error::NoSpace)?;
                }
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Error::Io)?
                    .as_secs() as i64;
                let reply = self.create_entry(
                    &mut state,
                    directory,
                    name,
                    cred,
                    create::CreateKind::File(mode),
                    now,
                )?;
                let NamespaceReply::Entry { file, .. } = reply else {
                    return Err(Error::Io);
                };
                // Creation permission comes from the parent. The new mode may
                // be 000; it must not revoke the access requested by this open.
                self.install_open(file, access, session)
            }
            NamespaceOp::OpenFile { file, cred, access } => {
                let state = self.state()?;
                self.validate_open(&state, file, &cred, access)?;
                self.install_open(file, access, session)
            }
            NamespaceOp::CloseFile { handle } => {
                let record = self.open_record(handle, session)?;
                let mut io = record.io.lock().map_err(|_| Error::Io)?;
                if io.closed {
                    return Err(bad_fd());
                }
                io.closed = true;
                drop(io);
                // Outstanding leases retain their OFD proof record, while new
                // acquisitions fail immediately. Release can follow on this lane.
                self.retire_closed(&record)?;
                Ok(NamespaceReply::Closed { file: handle.file })
            }
            NamespaceOp::AcquireByteRead {
                handle,
                offset,
                length,
            } => {
                let record = self.open_data_record(handle, session)?;
                let mut io = record.io.lock().map_err(|_| Error::Io)?;
                if io.closed || handle.access == NamespaceOpenAccess::Write {
                    return Err(bad_fd());
                }
                let max_ranges = legofs_common::namespace::NAMESPACE_READ_BATCH_MAX
                    .min(MAX_READS_PER_OFD.saturating_sub(io.reads.len()));
                if max_ranges == 0 {
                    return Err(Error::Invalid);
                }
                let data = self.data.get().ok_or(Error::NotSupported)?;
                let plan = data.storage.acquire_byte_read(
                    handle.file,
                    handle.ofd_id,
                    offset,
                    length,
                    max_ranges,
                    data.region,
                )?;
                for grant in plan.grants.iter().flatten() {
                    io.reads.insert(grant.lease.read_lease_id, grant.lease);
                }
                Ok(NamespaceReply::ByteReadPlan(plan))
            }
            NamespaceOp::AcquireReads { handle, ranges } => {
                let record = self.open_data_record(handle, session)?;
                let mut io = record.io.lock().map_err(|_| Error::Io)?;
                if io.closed || handle.access == NamespaceOpenAccess::Write {
                    return Err(bad_fd());
                }
                if ranges.is_empty()
                    || ranges.len() > MAX_READ_BATCH
                    || ranges.len() + io.reads.len() > MAX_READS_PER_OFD
                {
                    return Err(Error::Invalid);
                }
                let data = self.data.get().ok_or(Error::NotSupported)?;
                let grants =
                    data.storage
                        .acquire_reads(handle.file, handle.ofd_id, &ranges, data.region)?;
                for grant in grants.iter().flatten() {
                    io.reads.insert(grant.lease.read_lease_id, grant.lease);
                }
                Ok(NamespaceReply::ReadGrants(grants))
            }
            NamespaceOp::ReleaseReads {
                handle,
                leases,
                completed,
            } => {
                let record = self.open_data_record(handle, session)?;
                let mut io = record.io.lock().map_err(|_| Error::Io)?;
                if leases.is_empty()
                    || leases.len() > MAX_READ_BATCH
                    || leases
                        .iter()
                        .any(|lease| io.reads.get(&lease.read_lease_id) != Some(lease))
                {
                    return Err(Error::Invalid);
                }
                let data = self.data.get().ok_or(Error::NotSupported)?;
                let releases =
                    data.storage
                        .release_reads(handle.file, handle.ofd_id, &leases, completed)?;
                for release in &releases {
                    io.reads.remove(&release.lease.read_lease_id);
                }
                drop(io);
                // A negative completion remains quarantined by lifecycle; it is
                // not converted into physical reuse authority by OFD retirement.
                self.retire_closed(&record)?;
                Ok(NamespaceReply::ReadReleases(releases))
            }
            _ => Err(Error::Invalid),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        namespace_data::NamespaceDataConfig,
        namespace_runtime::{NamespaceGenesisConfig, NamespaceRuntime},
    };
    use legofs_common::{
        fabric::FabricRegionId,
        fabric_mapping::{FabricMapAccess, FabricRegionMapping},
        lifecycle::{LifecycleDirtySpan, LogicalRange},
        namespace::{
            InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal, NamespaceManifest,
        },
        observation::ObserverHandle,
        serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
    };
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_read_lease_survives_close_and_ignores_namespace_application_lock() {
        let path = std::env::temp_dir().join(format!(
            "namespace-read-proof-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        let temp = Temp(path);
        let device = temp.0.join("region");
        let length = 256 * 1024 * 1024;
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&device)
            .unwrap()
            .set_len(length)
            .unwrap();
        let region = FabricRegionId::derive_from_local_path(&device).unwrap();
        let manifest = NamespaceManifest::new([11; 16], 3, &[0]).unwrap();
        let manifest_path = temp.0.join("manifest");
        manifest.create_new(&manifest_path).unwrap();
        let journal_path = temp.0.join("namespace.wal");
        let mut journal = NamespaceJournal::create_new(&journal_path, manifest.clone(), 0).unwrap();
        let mut metadata = Metadata::new_dir(0o777, 0, 0, 1);
        metadata.ino = 1;
        metadata.home_authority = Some(0);
        metadata.home_generation = 3;
        journal
            .append(&NamespaceBatch {
                control: None,
                truncate: None,
                dentries: vec![],
                inodes: vec![InodeUpdate {
                    file: manifest.root(),
                    expected_version: None,
                    after: Some(NamespaceInode {
                        metadata,
                        parent: Some(manifest.root()),
                        control_epoch: 1,
                        symlink_target: None,
                    }),
                }],
            })
            .unwrap();
        drop(journal);
        let layout = ServingRegionLayout::new(0, length, 4, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let data = NamespaceDataConfig {
            storage: temp.0.join("data"),
            max_general_extents: 32,
            small_segments: Some(2),
            publication: crate::namespace_data::NamespacePublicationPolicy::WriterReceipt,
        };
        data.format_functional_model_new(&manifest, 0, &device, region, length, layout, 4096, 1)
            .unwrap();
        let runtime = NamespaceRuntime::open_genesis(
            NamespaceGenesisConfig {
                manifest: manifest_path,
                journal: journal_path,
                device: device.clone(),
                region,
                region_size: length,
                authority: 0,
                authority_count: 1,
                cluster_generation: 9,
                log_stream_generation: 1,
                max_clients: 4,
                alignment: 4096,
                dispatch_workers: 1,
                data: Some(data),
            },
            ObserverHandle::off(),
        )
        .await
        .unwrap();
        let authority = runtime.namespace.clone();
        let connect = |lane| {
            let runtime = &runtime;
            let device = &device;
            let manifest = &manifest;
            async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap().to_string();
                let registrar = runtime.registrar.clone();
                let bootstrap = tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    registrar.serve_connection(stream).await.unwrap();
                });
                let endpoint = Arc::new(
            legofs_client::cxl_serving::CxlServingClient::bootstrap_namespace(
                &address,
                device.to_str().unwrap(),
                &manifest,
                legofs_common::serving_transport::namespace_bootstrap::NamespaceBootstrapRequest {
                    manifest: manifest.fingerprint(),
                    authority: 0,
                    format_generation: 3,
                    region,
                    layout_digest: layout.layout_digest(),
                    lane_id: lane,
                    process_id: std::process::id() + lane,
                    exec_incarnation: 1,
                },
                4096,
            )
            .await
            .unwrap(),
        );
                bootstrap.await.unwrap();
                endpoint
            }
        };
        let endpoint = connect(0).await;
        let peer_endpoint = connect(1).await;
        let client = Arc::new(
            legofs_client::namespace::NamespaceClient::new(
                manifest.clone(),
                vec![(0, endpoint.clone())],
            )
            .unwrap(),
        );
        let peer = Arc::new(
            legofs_client::namespace::NamespaceClient::new(
                manifest.clone(),
                vec![(0, peer_endpoint.clone())],
            )
            .unwrap(),
        );
        let root = client.root_handle().await.unwrap();
        let directory_ofd = client
            .open_file(
                root.file(),
                &Cred::root(),
                NamespaceOpenAccess::DirectoryRead,
            )
            .await
            .unwrap();
        assert_eq!(authority.ofds.lock().unwrap().files[&root.file()].count, 1);
        let handle = directory_ofd;
        for operation in [
            NamespaceOp::ReadFileInfo { handle },
            NamespaceOp::AcquireByteRead {
                handle,
                offset: 0,
                length: 1,
            },
            NamespaceOp::AcquireReads {
                handle,
                ranges: vec![],
            },
            NamespaceOp::ReleaseReads {
                handle,
                leases: vec![],
                completed: true,
            },
            NamespaceOp::AcquireWriteArena {
                handle,
                count: 1,
                slot_length: 4096,
            },
            NamespaceOp::CommitWrites {
                handle,
                writes: vec![],
            },
            NamespaceOp::ReleaseWriteArena {
                handle,
                tickets: vec![],
            },
            NamespaceOp::SubmitWriteReceipts {
                handle,
                receipts: vec![],
            },
            NamespaceOp::SelectWriteGeometry {
                handle,
                preferred: 4096,
            },
            NamespaceOp::TruncateFile { handle, size: 0 },
        ] {
            assert!(matches!(
                endpoint.namespace_command(operation).await.unwrap(),
                Err(Error::IsDir)
            ));
        }
        assert!(client
            .write_at(directory_ofd, 0, b"directory")
            .await
            .is_err());
        assert!(client.read_at(directory_ofd, 0, &mut [0; 8]).await.is_err());
        let forged = NamespaceOpenFile {
            access: NamespaceOpenAccess::Read,
            ..directory_ofd
        };
        assert!(matches!(
            endpoint
                .namespace_command(NamespaceOp::CloseFile { handle: forged })
                .await
                .unwrap(),
            Err(Error::Errno(libc::EBADF))
        ));
        assert_eq!(authority.ofds.lock().unwrap().files[&root.file()].count, 1);
        client.close_file(directory_ofd).await.unwrap();
        assert!(!authority
            .ofds
            .lock()
            .unwrap()
            .files
            .contains_key(&root.file()));
        assert!(matches!(
            endpoint
                .namespace_command(NamespaceOp::CreateOpenFile {
                    exclusive: true,
                    directory: root.clone(),
                    name: b"invalid-directory-create".to_vec(),
                    cred: Cred::root(),
                    mode: 0o600,
                    access: NamespaceOpenAccess::DirectoryRead,
                })
                .await
                .unwrap(),
            Err(Error::Invalid)
        ));
        assert!(client
            .lookup_at(&root, b"invalid-directory-create", &Cred::root())
            .await
            .is_err());

        let shared_create = NamespaceOp::CreateOpenFile {
            exclusive: false,
            directory: root.clone(),
            name: b"open-or-create".to_vec(),
            cred: Cred::root(),
            mode: 0o600,
            access: NamespaceOpenAccess::ReadWrite,
        };
        let (one, two) = tokio::join!(
            endpoint.namespace_command(shared_create.clone()),
            peer_endpoint.namespace_command(shared_create),
        );
        let NamespaceReply::Opened(one) = one.unwrap().unwrap() else {
            panic!("first open")
        };
        let lookup = NamespaceOp::Lookup {
            directory: root.clone(),
            name: b"open-or-create".to_vec(),
            cred: Cred::root(),
        };
        assert!(matches!(authority.try_warm_lookup(&lookup).unwrap(),
            Some(NamespaceReply::Entry { file, inode: Some(_) }) if file == one.file));
        let held = authority.state.lock().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let lookup_authority = authority.clone();
        let busy_lookup = lookup.clone();
        let worker = std::thread::spawn(move || {
            send.send(lookup_authority.try_warm_lookup(&busy_lookup))
                .unwrap();
        });
        let busy = receive.recv_timeout(std::time::Duration::from_secs(1));
        drop(held);
        worker.join().unwrap();
        assert!(busy
            .expect("lookup waited on the namespace lock")
            .unwrap()
            .is_none());
        let stale = NamespaceOp::Lookup {
            directory: legofs_common::namespace::DirectoryHandle::new(
                &manifest,
                root.file(),
                root.control_epoch() + 1,
            )
            .unwrap(),
            name: b"open-or-create".to_vec(),
            cred: Cred::root(),
        };
        assert!(matches!(
            authority.try_warm_lookup(&stale),
            Err(Error::Errno(libc::ESTALE))
        ));
        let NamespaceReply::Opened(two) = two.unwrap().unwrap() else {
            panic!("second open")
        };
        assert_eq!(one.file, two.file);
        assert_ne!(one.session, two.session);
        assert_ne!(one.ofd_id, two.ofd_id);
        assert_eq!(client.write_at(one, 0, b"shared").await.unwrap(), 6);
        let mut shared = [0; 6];
        assert_eq!(peer.read_at(two, 0, &mut shared).await.unwrap(), 6);
        assert_eq!(&shared, b"shared");
        let small_before = endpoint
            .evidence(0)
            .unwrap()
            .namespace_read_mapping_pool
            .unwrap();
        assert_eq!(client.read_at(one, 0, &mut shared).await.unwrap(), 6);
        let small_after = endpoint
            .evidence(0)
            .unwrap()
            .namespace_read_mapping_pool
            .unwrap();
        assert_eq!(
            small_after.view_protection_bytes - small_before.view_protection_bytes,
            4096,
            "small file must not protect the unrelated pages of its physical arena"
        );
        let one_grant = authority
            .open_record(one, one.session)
            .unwrap()
            .io
            .lock()
            .unwrap()
            .file_read
            .unwrap();
        let two_grant = authority
            .open_record(two, two.session)
            .unwrap()
            .io
            .lock()
            .unwrap()
            .file_read
            .unwrap();
        assert_eq!(one_grant.snapshot_id, two_grant.snapshot_id);
        assert_eq!(one_grant.index_offset, two_grant.index_offset);
        assert_ne!(one_grant.owner, two_grant.owner);
        let before_reads = endpoint.evidence(0).unwrap();
        for offset in [0, 1, 2, 3, 4, 5, 9] {
            let mut bytes = [0; 6];
            let expected = if offset < 6 {
                &b"shared"[offset as usize..]
            } else {
                &b""[..]
            };
            let count = client.read_at(one, offset, &mut bytes).await.unwrap();
            assert_eq!(&bytes[..count], expected);
        }
        let after_reads = endpoint.evidence(0).unwrap();
        assert_eq!(before_reads.sqe_submitted, after_reads.sqe_submitted);
        assert_eq!(
            before_reads
                .namespace_read_mapping_pool
                .unwrap()
                .protection_calls,
            after_reads
                .namespace_read_mapping_pool
                .unwrap()
                .protection_calls
        );
        // The peer's write revokes the shared cut before changing data. The
        // first client retains the old generation until it consumes invalidation.
        assert_eq!(peer.write_at(two, 0, b"change").await.unwrap(), 6);
        assert_eq!(client.read_at(one, 0, &mut shared).await.unwrap(), 6);
        assert_eq!(&shared, b"change");
        client.truncate_file(one, 2).await.unwrap();
        assert_eq!(peer.read_at(two, 0, &mut shared).await.unwrap(), 2);
        assert_eq!(&shared[..2], b"ch");
        client.truncate_file(one, 10).await.unwrap();
        let mut sparse = [99; 10];
        assert_eq!(peer.read_at(two, 0, &mut sparse).await.unwrap(), 10);
        assert_eq!(&sparse, b"ch\0\0\0\0\0\0\0\0");
        client.truncate_file(one, 6).await.unwrap();
        assert_eq!(client.write_at(one, 0, b"shared").await.unwrap(), 6);
        assert_eq!(peer.read_at(two, 0, &mut shared).await.unwrap(), 6);
        assert_eq!(&shared, b"shared");
        client
            .unlink_at(&root, b"open-or-create", &Cred::root())
            .await
            .unwrap();
        assert_eq!(peer.read_at(two, 0, &mut shared).await.unwrap(), 6);
        client.close_file(one).await.unwrap();
        peer.close_file(two).await.unwrap();

        let search_only = client
            .mkdir_at(&root, b"search-only", &Cred::root(), 0o555)
            .await
            .unwrap();
        client
            .create_at(&search_only, b"existing", &Cred::root(), 0o444)
            .await
            .unwrap();
        let user = Cred {
            uid: 1001,
            gid: 1001,
            groups: vec![],
        };
        let open_existing = NamespaceOp::CreateOpenFile {
            exclusive: false,
            directory: search_only.clone(),
            name: b"existing".to_vec(),
            cred: user.clone(),
            mode: u32::MAX,
            access: NamespaceOpenAccess::Read,
        };
        let NamespaceReply::Opened(existing) = endpoint
            .namespace_command(open_existing)
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("existing open needs no parent write")
        };
        client.close_file(existing).await.unwrap();
        assert!(matches!(
            endpoint
                .namespace_command(NamespaceOp::CreateOpenFile {
                    exclusive: false,
                    directory: search_only,
                    name: b"missing".to_vec(),
                    cred: user,
                    mode: 0o600,
                    access: NamespaceOpenAccess::ReadWrite,
                })
                .await
                .unwrap(),
            Err(Error::PermissionDenied)
        ));

        let NamespaceReply::Entry { file, .. } = client
            .create_at(&root, b"payload", &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("create")
        };
        let handle = client
            .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        let sync_handle = client
            .open_file(file, &Cred::root(), NamespaceOpenAccess::Read)
            .await
            .unwrap();
        let peer_handle = peer
            .open_file(file, &Cred::root(), NamespaceOpenAccess::Read)
            .await
            .unwrap();
        let epoch_writer = client
            .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        let NamespaceReply::Entry {
            file: geometry_file,
            ..
        } = client
            .create_at(&root, b"geometry", &Cred::root(), 0o600)
            .await
            .unwrap()
        else {
            panic!("create")
        };
        let geometry_a = client
            .open_file(geometry_file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        let geometry_b = peer
            .open_file(geometry_file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        let (written_a, written_b) = tokio::join!(
            client.write_at(geometry_a, 0, &[0x31; 4096]),
            peer.write_at(geometry_b, 65536, &[0x72; 47008])
        );
        assert_eq!(written_a.unwrap(), 4096);
        assert_eq!(written_b.unwrap(), 47008);
        let (chosen_a, chosen_b) = tokio::join!(
            client.select_write_geometry(geometry_a, 4096),
            peer.select_write_geometry(geometry_b, 47008)
        );
        let chosen = chosen_a.unwrap();
        assert_eq!(chosen, chosen_b.unwrap());
        assert!([4096, 47008].contains(&chosen));
        let mut contents = vec![0xff; 65536 + 47008];
        assert_eq!(
            client.read_at(geometry_a, 0, &mut contents).await.unwrap(),
            contents.len()
        );
        assert_eq!(&contents[..4096], &[0x31; 4096]);
        assert!(contents[4096..65536].iter().all(|byte| *byte == 0));
        assert_eq!(&contents[65536..], &[0x72; 47008]);
        client.close_file(geometry_a).await.unwrap();
        peer.close_file(geometry_b).await.unwrap();
        client
            .unlink_at(&root, b"geometry", &Cred::root())
            .await
            .unwrap();
        let peer_writer = peer
            .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        let (first, second) = tokio::join!(
            client.select_write_geometry(handle, 4096),
            peer.select_write_geometry(peer_writer, 4096)
        );
        assert_eq!(first.unwrap(), 4096);
        assert_eq!(second.unwrap(), 4096);
        assert_eq!(
            peer.select_write_geometry(peer_writer, 47008)
                .await
                .unwrap(),
            4096
        );
        assert!(client
            .select_write_geometry(sync_handle, 4096)
            .await
            .is_err());
        assert!(client
            .select_write_geometry(peer_writer, 4096)
            .await
            .is_err());
        peer.close_file(peer_writer).await.unwrap();
        assert!(peer.select_write_geometry(peer_writer, 4096).await.is_err());
        let mut empty = [0xcc; 8];
        assert_eq!(client.read_at(handle, 0, &mut empty).await.unwrap(), 0);
        assert_eq!(empty, [0xcc; 8]);
        // Both writing and reading use actual registered SQ/CQ commands while
        // the namespace application mutex is deliberately held by this test.
        let mut namespace_lock = authority.state.lock().unwrap();
        let ticket = client.acquire_write_arena(handle, 1, 4096).await.unwrap()[0];
        let grant = ticket.grant;
        let writer = FabricRegionMapping::open_aligned(
            &device,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
            4096,
        )
        .unwrap();
        let payload = vec![0x5a; 4096];
        writer
            .zero(
                grant.mapping_offset + u64::from(grant.data_offset),
                grant.data_length as usize,
            )
            .unwrap();
        writer
            .write(
                grant.mapping_offset + u64::from(grant.data_offset),
                &payload,
            )
            .unwrap();
        writer.unmap().unwrap();
        let range = LogicalRange {
            start: 0,
            length: 4096,
        };
        let outcomes = client
            .commit_writes(
                handle,
                &[legofs_common::namespace::NamespaceWrite {
                    ticket,
                    range,
                    dirty_spans: vec![LifecycleDirtySpan {
                        offset: 0,
                        length: 4096,
                    }],
                    zero_initialized: true,
                }],
            )
            .await
            .unwrap();
        let proof_ticket = outcomes[0].persistence.expect("deferred write obligation");
        let assert_shared_size = || match endpoint
            .read_namespace_inode(&manifest, handle.file)
            .unwrap()
        {
            legofs_common::serving_transport::direct_metadata::DirectNamespaceRead::Hit(inode) => {
                assert_eq!(inode.metadata.size, 4096);
            }
            result => panic!("missing live data attributes: {:?}", result),
        };
        assert_shared_size();
        // A namespace after-image still carries size zero. Republishing it
        // while the writer receipt is outstanding must preserve visible EOF,
        // without waiting for that future command on the current lane.
        let previous = namespace_lock
            .journal
            .state()
            .unwrap()
            .inode(handle.file)
            .unwrap()
            .unwrap()
            .clone();
        assert_eq!(previous.value.metadata.size, 0);
        authority
            .commit(
                &mut namespace_lock,
                &NamespaceBatch {
                    inodes: vec![InodeUpdate {
                        file: handle.file,
                        expected_version: Some(previous.version),
                        after: Some(previous.value),
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
        assert_shared_size();
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                endpoint.namespace_command(NamespaceOp::SyncFile {
                    handle: sync_handle
                })
            )
            .await
            .unwrap(),
            Ok(Err(Error::Errno(libc::EBUSY)))
        ));
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                endpoint.namespace_command(NamespaceOp::SyncFilesystem)
            )
            .await
            .unwrap(),
            Ok(Err(Error::Errno(libc::EBUSY)))
        ));
        // A cancelled coordinator waiter must release leadership; the next
        // real SQ sync still waits on and consumes the same pending prefix.
        let cancelled_data = authority.data.get().unwrap().clone();
        let cancelled = tokio::spawn(cancelled_data.sync());
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            authority.data.get().unwrap().sync_waiting.notified(),
        )
        .await
        .unwrap();
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        let peer_for_sync = peer.clone();
        let peer_sync = tokio::spawn(async move { peer_for_sync.sync_file(peer_handle).await });
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            authority.data.get().unwrap().sync_waiting.notified(),
        )
        .await
        .unwrap();
        assert!(!peer_sync.is_finished());
        let grants = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.acquire_reads(handle, &[range]),
        )
        .await
        .unwrap()
        .unwrap();
        let grant = grants[0].unwrap();
        let reader = FabricRegionMapping::open_aligned(
            &device,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadOnly,
            4096,
        )
        .unwrap();
        assert_eq!(
            reader
                .read(grant.mapping_offset + u64::from(grant.data_offset), 4096)
                .unwrap(),
            payload
        );
        endpoint
            .namespace_command(NamespaceOp::CloseFile { handle })
            .await
            .unwrap()
            .unwrap();
        assert!(authority
            .ofds
            .lock()
            .unwrap()
            .entries
            .contains_key(&handle.ofd_id));
        assert!(client.acquire_reads(handle, &[range]).await.is_err());
        let forged = LifecycleReadLease {
            extent_generation: grant.lease.extent_generation + 1,
            ..grant.lease
        };
        assert!(client.release_reads(handle, &[forged], true).await.is_err());
        let mut copied = vec![0; 4096];
        client
            .copy_read(handle, grant, 0, &mut copied)
            .await
            .unwrap();
        assert_eq!(copied, payload);
        reader.unmap().unwrap();
        client
            .release_reads(handle, &[grant.lease], true)
            .await
            .unwrap();
        assert!(authority
            .ofds
            .lock()
            .unwrap()
            .entries
            .contains_key(&handle.ofd_id));
        // Exact writer-side provider completion precedes the wire receipt.
        let persistent_mapping = FabricRegionMapping::open_aligned(
            &device,
            proof_ticket.mapping_offset,
            proof_ticket.mapping_length,
            FabricMapAccess::ReadWrite,
            4096,
        )
        .unwrap();
        persistent_mapping
            .persist_local_ranges(&[(proof_ticket.data_offset, proof_ticket.data_length)])
            .unwrap();
        persistent_mapping.unmap().unwrap();
        // Earlier geometry writes already submitted automatic receipts on this
        // lane. Reserve a later sequence for this explicit provider witness.
        let receipt =
            legofs_common::lifecycle::HostPersistReceipt::new(proof_ticket, 1, 1000).unwrap();
        let mut forged_ticket = proof_ticket;
        forged_ticket.mapping_offset += 4096;
        let forged =
            legofs_common::lifecycle::HostPersistReceipt::new(forged_ticket, 1, 1001).unwrap();
        assert!(client
            .submit_write_receipts(handle, &[receipt, forged])
            .await
            .is_err());
        assert!(authority
            .ofds
            .lock()
            .unwrap()
            .entries
            .contains_key(&handle.ofd_id));
        client
            .submit_write_receipts(handle, &[receipt])
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), peer_sync)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        client.sync_file(sync_handle).await.unwrap();
        client.sync_filesystem().await.unwrap();
        client.close_file(sync_handle).await.unwrap();
        peer.close_file(peer_handle).await.unwrap();
        assert!(!authority
            .ofds
            .lock()
            .unwrap()
            .entries
            .contains_key(&handle.ofd_id));
        drop(namespace_lock);
        let old_read = client.acquire_reads(epoch_writer, &[range]).await.unwrap()[0].unwrap();
        client.truncate_file(epoch_writer, 17).await.unwrap();
        client.truncate_file(epoch_writer, 512).await.unwrap();
        let mut truncated = [0xcc; 600];
        assert_eq!(
            client
                .read_at(epoch_writer, 0, &mut truncated)
                .await
                .unwrap(),
            512
        );
        assert_eq!(&truncated[..17], &[0x5a; 17]);
        assert!(truncated[17..512].iter().all(|byte| *byte == 0));
        assert!(truncated[512..].iter().all(|byte| *byte == 0xcc));
        client
            .copy_read(epoch_writer, old_read, 0, &mut copied)
            .await
            .unwrap();
        assert_eq!(
            copied, payload,
            "old lease lost its pre-truncate data generation"
        );
        client
            .release_reads(epoch_writer, &[old_read.lease], true)
            .await
            .unwrap();
        match endpoint.read_namespace_inode(&manifest, file).unwrap() {
            legofs_common::serving_transport::direct_metadata::DirectNamespaceRead::Hit(inode) => {
                assert_eq!(inode.metadata.size, 512)
            }
            other => panic!("missing truncated shared inode: {:?}", other),
        }
        // Use an explicit new-range write to establish the receipt witness;
        // write_at may choose a server-persisted publication without a receipt.
        let ticket = client
            .acquire_write_arena(epoch_writer, 1, 4096)
            .await
            .unwrap()[0];
        let staged = client
            .stage_write(
                epoch_writer,
                ticket,
                LogicalRange::new(8192, 4096).unwrap(),
                0,
                &payload,
            )
            .await
            .unwrap();
        let result = client.commit_writes(epoch_writer, &[staged]).await.unwrap();
        assert!(
            result[0].persistence.is_some(),
            "fixture requires a pending writer receipt"
        );
        let raw = endpoint
            .namespace_command(NamespaceOp::TruncateFile {
                handle: epoch_writer,
                size: 17,
            })
            .await
            .unwrap();
        assert!(
            matches!(raw, Err(Error::Errno(libc::EBUSY))),
            "unexpected raw truncate: {:?}",
            raw
        );
        client.truncate_file(epoch_writer, 17).await.unwrap();
        assert_eq!(
            client.write_at(epoch_writer, 0, &payload).await.unwrap(),
            4096
        );
        let peer_writer = peer
            .open_file(file, &Cred::root(), NamespaceOpenAccess::ReadWrite)
            .await
            .unwrap();
        for _ in 0..3 {
            let (truncate, write) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(
                        client.truncate_file(epoch_writer, 17),
                        peer.write_at(peer_writer, 0, &payload)
                    )
                })
                .await
                .expect("independent write/truncate must not deadlock");
            truncate.unwrap();
            assert_eq!(write.unwrap(), 4096);
            let mut bytes = [0xcc; 4096];
            let count = client.read_at(epoch_writer, 0, &mut bytes).await.unwrap();
            assert!(count == 17 || count == 4096);
            assert!(bytes[..count].iter().all(|byte| *byte == 0x5a));
        }
        peer.close_file(peer_writer).await.unwrap();
        assert_eq!(
            client.write_at(epoch_writer, 0, &payload).await.unwrap(),
            4096
        );
        client.sync_file(epoch_writer).await.unwrap();
        let snapshot_control = FabricRegionMapping::open_aligned(
            &device,
            layout.region_offset,
            layout.region_length,
            FabricMapAccess::ReadOnly,
            4096,
        )
        .unwrap();
        for create in [false, true] {
            let snapshot_reader = peer
                .open_file(file, &Cred::root(), NamespaceOpenAccess::Read)
                .await
                .unwrap();
            assert_eq!(
                peer.read_at(snapshot_reader, 0, &mut [0; 1]).await.unwrap(),
                1
            );
            let snapshot = authority
                .open_record(snapshot_reader, snapshot_reader.session)
                .unwrap()
                .io
                .lock()
                .unwrap()
                .file_read
                .unwrap();
            assert!(snapshot.is_current(&snapshot_control).unwrap());
            let before_open: std::collections::BTreeSet<_> = authority
                .ofds
                .lock()
                .unwrap()
                .entries
                .keys()
                .copied()
                .collect();
            let (opened_tx, opened_rx) = tokio::sync::oneshot::channel();
            let (resume_open_tx, resume_open_rx) = std::sync::mpsc::channel();
            let (open_finished_tx, open_finished_rx) = tokio::sync::oneshot::channel();
            *authority.truncate_probe.lock().unwrap() =
                Some(super::super::truncate::TruncateProbe {
                    entered: Some(opened_tx),
                    resume: resume_open_rx,
                    finished: Some(open_finished_tx),
                });
            let opening_client = client.clone();
            let opening_root = root.clone();
            let opening = tokio::spawn(async move {
                if create {
                    opening_client
                        .create_open_at(
                            &opening_root,
                            b"payload",
                            &Cred::root(),
                            0o600,
                            libc::O_CREAT | libc::O_NOFOLLOW | libc::O_RDWR | libc::O_TRUNC,
                        )
                        .await
                } else {
                    opening_client
                        .open_identity(file, &Cred::root(), libc::O_RDWR | libc::O_TRUNC)
                        .await
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(2), opened_rx)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                authority.ofds.lock().unwrap().entries.len(),
                before_open.len() + 1
            );
            assert_eq!(
                authority
                    .data_file_info(file)
                    .unwrap()
                    .attributes
                    .unwrap()
                    .size,
                4096
            );
            // Data still has the old EOF, but the real truncate has already
            // invalidated its file snapshot. No stale cache can authorize a hit.
            assert!(!snapshot.is_current(&snapshot_control).unwrap());
            // The prepared truncate is paused before tail work. Another authority
            // client must still mutate this namespace, advancing WAL beyond its cut.
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                peer.create_at(
                    &root,
                    if create {
                        b"during-create-truncate".as_slice()
                    } else {
                        b"during-truncate".as_slice()
                    },
                    &Cred::root(),
                    0o600,
                )
                .await
                .unwrap();
                peer.unlink_at(
                    &root,
                    if create {
                        b"during-create-truncate".as_slice()
                    } else {
                        b"during-truncate".as_slice()
                    },
                    &Cred::root(),
                )
                .await
                .unwrap();
            })
            .await
            .expect("unrelated namespace work waited behind truncate tail");
            opening.abort();
            assert!(opening.await.unwrap_err().is_cancelled());
            resume_open_tx.send(()).unwrap();
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(2), open_finished_rx)
                    .await
                    .unwrap()
                    .unwrap()
            );
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let now: std::collections::BTreeSet<_> = authority
                        .ofds
                        .lock()
                        .unwrap()
                        .entries
                        .keys()
                        .copied()
                        .collect();
                    if now == before_open {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("abandoned O_TRUNC open must close its exact OFD");
            assert_eq!(
                authority
                    .data_file_info(file)
                    .unwrap()
                    .attributes
                    .unwrap()
                    .size,
                0
            );
            assert_eq!(
                client.write_at(epoch_writer, 0, &payload).await.unwrap(),
                4096
            );
            client.sync_file(epoch_writer).await.unwrap();
            peer.close_file(snapshot_reader).await.unwrap();
        }
        let before_close: std::collections::BTreeSet<_> = authority
            .ofds
            .lock()
            .unwrap()
            .entries
            .keys()
            .copied()
            .collect();
        let closing_fd = client
            .open_identity(file, &Cred::root(), libc::O_RDWR)
            .await
            .unwrap();
        let (close_entered_tx, close_entered_rx) = tokio::sync::oneshot::channel();
        let (close_resume_tx, close_resume_rx) = std::sync::mpsc::channel();
        let (close_finished_tx, close_finished_rx) = tokio::sync::oneshot::channel();
        *authority.truncate_probe.lock().unwrap() = Some(super::super::truncate::TruncateProbe {
            entered: Some(close_entered_tx),
            resume: close_resume_rx,
            finished: Some(close_finished_tx),
        });
        let active_client = client.clone();
        let active_io =
            tokio::spawn(async move { active_client.truncate_fd(closing_fd, 29).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), close_entered_rx)
            .await
            .unwrap()
            .unwrap();
        // Poll through numeric removal while an admitted operation is blocked.
        // Dropping this waiter must not abandon the final authority close.
        let mut close_waiter = Box::pin(client.close_fd(closing_fd));
        assert!(matches!(
            futures::poll!(&mut close_waiter),
            std::task::Poll::Pending
        ));
        assert!(client.dup_fd(closing_fd).is_err());
        assert_eq!(
            authority.ofds.lock().unwrap().entries.len(),
            before_close.len() + 1
        );
        drop(close_waiter);
        close_resume_tx.send(()).unwrap();
        active_io.await.unwrap().unwrap();
        assert!(close_finished_rx.await.unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let now: std::collections::BTreeSet<_> = authority
                    .ofds
                    .lock()
                    .unwrap()
                    .entries
                    .keys()
                    .copied()
                    .collect();
                if now == before_close {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled close waiter must still retire its final OFD");
        assert_eq!(
            client.write_at(epoch_writer, 0, &payload).await.unwrap(),
            4096
        );
        client.sync_file(epoch_writer).await.unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        *authority.truncate_probe.lock().unwrap() = Some(super::super::truncate::TruncateProbe {
            entered: Some(entered_tx),
            resume: resume_rx,
            finished: Some(finished_tx),
        });
        // Exercise cancellation of the real server execution future after the
        // durable decision. This does not simulate losing a transport reply.
        let cancelled = tokio::spawn(authority.clone().execute_for_session(
            NamespaceOp::TruncateFile {
                handle: epoch_writer,
                size: 31,
            },
            Some(epoch_writer.session),
        ));
        let decision = tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(decision > 0);
        assert_eq!(
            authority
                .data_file_info(file)
                .unwrap()
                .attributes
                .unwrap()
                .size,
            4096
        );
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        resume_tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), finished_rx)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(
            authority
                .data_file_info(file)
                .unwrap()
                .attributes
                .unwrap()
                .size,
            31
        );
        match endpoint.read_namespace_inode(&manifest, file).unwrap() {
            legofs_common::serving_transport::direct_metadata::DirectNamespaceRead::Hit(inode) => {
                assert_eq!(inode.metadata.size, 31)
            }
            other => panic!("cancelled waiter lost completed publication: {:?}", other),
        }
        client.truncate_file(epoch_writer, 512).await.unwrap();
        assert_eq!(
            client.write_at(epoch_writer, 0, &payload).await.unwrap(),
            4096
        );
        let epoch_tickets = client
            .acquire_write_arena(epoch_writer, 2, 4096)
            .await
            .unwrap();
        let epoch_range = LogicalRange {
            start: 4096,
            length: 4096,
        };
        let staged = client
            .stage_write(
                epoch_writer,
                epoch_tickets[0],
                epoch_range,
                0,
                &[0x66; 4096],
            )
            .await
            .unwrap();
        client.commit_writes(epoch_writer, &[staged]).await.unwrap();
        let epoch_read = client.acquire_reads(epoch_writer, &[range]).await.unwrap()[0].unwrap();
        client
            .copy_read(epoch_writer, epoch_read, 0, &mut copied)
            .await
            .unwrap();
        assert_eq!(copied, payload);
        client.sync_file(epoch_writer).await.unwrap();
        let before_failure = authority.data_file_info(file).unwrap().attributes;
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        *authority.truncate_probe.lock().unwrap() = Some(super::super::truncate::TruncateProbe {
            entered: Some(entered_tx),
            resume: resume_rx,
            finished: Some(finished_tx),
        });
        let failed = tokio::spawn(authority.clone().execute_for_session(
            NamespaceOp::TruncateFile {
                handle: epoch_writer,
                size: 0,
            },
            Some(epoch_writer.session),
        ));
        let failed_sequence = tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        // Disconnect the test hook to inject an execution error after WAL sync,
        // before data application; this is not a simulated media corruption.
        drop(resume_tx);
        assert!(matches!(failed.await.unwrap(), Err(Error::Io)));
        assert!(!finished_rx.await.unwrap());
        assert_eq!(
            authority.data_file_info(file).unwrap().attributes,
            before_failure
        );
        assert_eq!(
            authority.gate.current().unwrap().state,
            ServingGateState::AdmissionClosed
        );
        assert!(authority.state().is_err());
        assert!(matches!(
            authority
                .clone()
                .execute_for_session(
                    NamespaceOp::TruncateFile {
                        handle: epoch_writer,
                        size: 512
                    },
                    Some(epoch_writer.session),
                )
                .await,
            Err(Error::Errno(libc::EHOSTDOWN))
        ));
        assert_eq!(
            authority
                .state
                .lock()
                .unwrap()
                .journal
                .state()
                .unwrap()
                .sequence(),
            failed_sequence
        );
        assert!(matches!(
            client
                .stage_write(epoch_writer, epoch_tickets[1], epoch_range, 0, &[1])
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                Error::Errno(libc::EHOSTDOWN)
            ))
        ));
        assert!(matches!(
            client
                .copy_read(epoch_writer, epoch_read, 0, &mut copied)
                .await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                Error::Errno(libc::EHOSTDOWN)
            ))
        ));
        assert!(matches!(
            client.sync_file(epoch_writer).await,
            Err(legofs_client::namespace::NamespaceClientError::Filesystem(
                Error::Errno(libc::EHOSTDOWN)
            ))
        ));
        drop(client);
        drop(authority);
        runtime.shutdown().await;
    }
}
