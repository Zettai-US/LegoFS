use std::io;

use serde::{Deserialize, Serialize};

use super::{NamespaceManifest, NamespaceRoute};
use crate::serving_transport::internal::FileId;

/// Identity/routing context, not a capability granting access. Authorities still
/// validate credentials and the current directory control epoch. Binding the
/// entire immutable manifest rejects foreign clusters and divergent maps even
/// when they happen to reuse the same FileId and numeric map version.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct DirectoryHandle {
    manifest_digest: [u8; 32],
    file: FileId,
    control_epoch: u64,
}

impl DirectoryHandle {
    pub fn new(manifest: &NamespaceManifest, file: FileId, control_epoch: u64) -> io::Result<Self> {
        manifest.validate_file_id(file)?;
        if control_epoch == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "zero directory control epoch",
            ));
        }
        Ok(Self {
            manifest_digest: manifest.fingerprint(),
            file,
            control_epoch,
        })
    }

    pub fn file(&self) -> FileId {
        self.file
    }
    pub fn control_epoch(&self) -> u64 {
        self.control_epoch
    }

    pub fn validate(&self, manifest: &NamespaceManifest, current_epoch: u64) -> io::Result<()> {
        if self.control_epoch == 0
            || self.control_epoch != current_epoch
            || self.manifest_digest != manifest.fingerprint()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "stale or foreign directory handle",
            ));
        }
        manifest.validate_file_id(self.file)
    }

    pub fn route(&self, manifest: &NamespaceManifest, name: &[u8]) -> io::Result<NamespaceRoute> {
        // Routing validates identity only. It cannot establish that a cached
        // control epoch is still authoritative; the receiver performs that check.
        self.validate(manifest, self.control_epoch)?;
        manifest.route(self.file, name)
    }
}
