use badfs_common::fabric::{FabricEndpoint, FabricSession};
use badfs_common::metadata::metadata_storage::{DashMapMetadataStorage, MetadataStorage};
use badfs_common::metadata::metadata_wrapper::RWLockMetadataWrapper;

use badfs_common::data::data_storage::{DashMapDataStorage, DataStorage};
use badfs_common::metadata::metadata::Metadata;
use badfs_common::rpc::*;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tarpc::context::Context;

use log::trace;

static CLIENT_ID: AtomicUsize = AtomicUsize::new(0);

struct BadfsServerInner {
    metadata_storage: DashMapMetadataStorage<RWLockMetadataWrapper>,
    data_storage: DashMapDataStorage,
}

impl BadfsServerInner {
    pub fn new() -> Self {
        BadfsServerInner {
            metadata_storage: DashMapMetadataStorage::new(),
            data_storage: DashMapDataStorage::new(),
        }
    }

    pub fn connect_fabric(&self, endpoint: FabricEndpoint) -> FabricSession {
        let client_id = CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        FabricSession {
            client_id,
            kind: endpoint.kind,
        }
    }
}

#[derive(Clone)]
pub struct BadfsServer {
    data: Arc<BadfsServerInner>,
}

impl BadfsServer {
    pub fn new() -> Self {
        BadfsServer {
            data: Arc::new(BadfsServerInner::new()),
        }
    }
}

#[tarpc::server]
impl BadfsService for BadfsServer {
    async fn create_metadata(self, _: Context, path: String, metadata: Metadata) -> () {
        trace!("create_metadata");
        self.data.metadata_storage.create(&path, metadata)
    }

    async fn read_metadata(self, _: Context, path: String) -> Option<Metadata> {
        trace!("read_metadata");
        self.data.metadata_storage.read(&path)
    }

    async fn update_file_metadata_size(self, _: Context, path: String, new_file_size: usize) -> () {
        trace!("update_file_metadata_size");
        self.data.metadata_storage.update_size(&path, new_file_size)
    }

    async fn remove_metadata(self, _: Context, path: String) -> () {
        trace!("remove_metadata");
        self.data.metadata_storage.remove(&path)
    }

    async fn connect_fabric(self, _: Context, endpoint: FabricEndpoint) -> FabricSession {
        self.data.connect_fabric(endpoint)
    }

    async fn read_file_block(
        self,
        _: Context,
        path: String,
        offset: usize,
        length: usize,
    ) -> (usize, Vec<badfs_common::fabric::FabricBlockHandle>) {
        trace!("read_file_block");
        self.data.data_storage.read_access(&path, offset, length)
    }

    async fn write_file_block(
        self,
        _: Context,
        path: String,
        offset: usize,
        length: usize,
    ) -> Vec<badfs_common::fabric::FabricBlockHandle> {
        trace!("write_file_block");
        self.data.data_storage.write_access(&path, offset, length)
    }

    async fn read_fabric_block(
        self,
        _: Context,
        handle: badfs_common::fabric::FabricBlockHandle,
        offset: usize,
        length: usize,
    ) -> Blob {
        trace!("read_fabric_block");
        Blob::new(
            self.data
                .data_storage
                .read_fabric_block(&handle, offset, length),
        )
    }

    async fn write_fabric_block(
        self,
        _: Context,
        handle: badfs_common::fabric::FabricBlockHandle,
        offset: usize,
        data: Blob,
    ) -> usize {
        trace!("write_fabric_block");
        self.data
            .data_storage
            .write_fabric_block(&handle, offset, &data.data)
    }

    async fn remove_file_block(self, _: Context, path: String) -> () {
        trace!("remove_file_block");
        self.data.data_storage.remove(&path)
    }

    async fn read_dirents(self, _: Context, father_path: String) -> Blob {
        trace!("read_dirents");
        Blob::new(self.data.metadata_storage.read_dirents(&father_path))
    }
}
