use std::convert::TryInto;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::serving_transport::internal::{DentryKey, FileId};
use crate::serving_transport::layout::MAX_AUTHORITY_LANES;

pub const NAMESPACE_BUCKETS: usize = 256;
const MAGIC: &[u8; 8] = b"LGNS0001";
const CODEC_VERSION: u32 = 1;
const HASH_VERSION: u32 = 1; // DentryKey v1 SHA256, low eight digest bits.
const HEADER_BYTES: usize = 48;
const DIGEST_BYTES: usize = 32;
const MAX_BYTES: usize =
    HEADER_BYTES + MAX_AUTHORITY_LANES as usize * 4 + NAMESPACE_BUCKETS * 4 + DIGEST_BYTES;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct NamespaceRoute {
    pub bucket: u16,
    pub authority: u32,
}

/// Immutable durable assignment. Authority IDs are stable, dense identities in
/// v1, not positions in a caller's endpoint list. Endpoints are supplied at open.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct NamespaceManifest {
    cluster: [u8; 16],
    format_generation: u32,
    map_version: u64,
    authorities: Vec<u32>,
    owners: [u32; NAMESPACE_BUCKETS],
    fingerprint: [u8; 32],
}

impl NamespaceManifest {
    pub fn new(cluster: [u8; 16], format_generation: u32, authorities: &[u32]) -> io::Result<Self> {
        let mut authorities = authorities.to_vec();
        authorities.sort_unstable();
        Self::validate_authorities(&authorities)?;
        if cluster == [0; 16] || format_generation == 0 {
            return Err(invalid("zero namespace identity"));
        }
        let mut owners = [0; NAMESPACE_BUCKETS];
        for (bucket, owner) in owners.iter_mut().enumerate() {
            *owner = authorities[bucket % authorities.len()];
        }
        let mut manifest = Self {
            cluster,
            format_generation,
            map_version: 1,
            authorities,
            owners,
            fingerprint: [0; 32],
        };
        manifest.fingerprint = Sha256::digest(manifest.encode()).into();
        Ok(manifest)
    }

    fn validate_authorities(authorities: &[u32]) -> io::Result<()> {
        if authorities.is_empty()
            || authorities.len() > MAX_AUTHORITY_LANES as usize
            || authorities
                .iter()
                .enumerate()
                .any(|(i, id)| *id != i as u32)
        {
            return Err(invalid(
                "namespace v1 requires unique authority IDs 0..count",
            ));
        }
        Ok(())
    }

    pub fn cluster(&self) -> [u8; 16] {
        self.cluster
    }
    pub fn format_generation(&self) -> u32 {
        self.format_generation
    }
    pub fn map_version(&self) -> u64 {
        self.map_version
    }
    pub fn authorities(&self) -> &[u32] {
        &self.authorities
    }
    pub fn bucket_owners(&self) -> &[u32; NAMESPACE_BUCKETS] {
        &self.owners
    }

    /// Cached once at validation; handle checks must not hash the entire map on
    /// every child lookup. This fingerprint is derived, never separately stored.
    pub fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint
    }

    pub fn root(&self) -> FileId {
        FileId {
            home_authority: 0,
            home_generation: self.format_generation,
            local_ino: 1,
        }
    }

    pub fn verify_membership(&self, ids: &[u32]) -> io::Result<()> {
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        if ids != self.authorities {
            return Err(invalid(
                "configured membership differs from durable namespace",
            ));
        }
        Ok(())
    }

    pub fn validate_file_id(&self, file: FileId) -> io::Result<()> {
        file.validate()
            .map_err(|_| invalid("invalid namespace FileId"))?;
        if file.home_generation != self.format_generation
            || !self.authorities.contains(&file.home_authority)
        {
            return Err(invalid(
                "FileId does not belong to this namespace generation",
            ));
        }
        Ok(())
    }

    pub fn route(&self, parent: FileId, name: &[u8]) -> io::Result<NamespaceRoute> {
        self.validate_file_id(parent)?;
        if name == b"." || name == b".." {
            return Err(invalid(
                "dot components must be resolved before directory routing",
            ));
        }
        let key = DentryKey::new(parent, name).map_err(|_| invalid("invalid namespace name"))?;
        let bucket = (key.name_digest & (NAMESPACE_BUCKETS as u64 - 1)) as u16;
        Ok(NamespaceRoute {
            bucket,
            authority: self.owners[usize::from(bucket)],
        })
    }

    /// Fixed little-endian format; no DefaultHasher or serde implementation is
    /// part of the durable ownership contract. The checksum is integrity, not
    /// authentication of a manifest supplied by an untrusted administrator.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(MAX_BYTES);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&CODEC_VERSION.to_le_bytes());
        bytes.extend_from_slice(&self.cluster);
        bytes.extend_from_slice(&self.format_generation.to_le_bytes());
        bytes.extend_from_slice(&self.map_version.to_le_bytes());
        bytes.extend_from_slice(&HASH_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(self.authorities.len() as u32).to_le_bytes());
        for id in self.authorities.iter().chain(self.owners.iter()) {
            bytes.extend_from_slice(&id.to_le_bytes());
        }
        let digest = Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < HEADER_BYTES + DIGEST_BYTES || bytes.len() > MAX_BYTES {
            return Err(invalid("invalid namespace manifest length"));
        }
        let u32_at = |offset| u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if &bytes[..8] != MAGIC || u32_at(8) != CODEC_VERSION || u32_at(40) != HASH_VERSION {
            return Err(invalid("unsupported namespace format or hash version"));
        }
        let count = u32_at(44) as usize;
        if count == 0
            || count > MAX_AUTHORITY_LANES as usize
            || bytes.len() != HEADER_BYTES + count * 4 + NAMESPACE_BUCKETS * 4 + DIGEST_BYTES
        {
            return Err(invalid("invalid namespace authority table length"));
        }
        let end = bytes.len() - DIGEST_BYTES;
        if Sha256::digest(&bytes[..end]).as_slice() != &bytes[end..] {
            return Err(invalid("namespace manifest checksum mismatch"));
        }
        let authorities: Vec<_> = (0..count).map(|i| u32_at(HEADER_BYTES + i * 4)).collect();
        let mut manifest = Self::new(bytes[12..28].try_into().unwrap(), u32_at(28), &authorities)?;
        // Do not normalize an on-disk identity table: accepting a reordered
        // table would hide a different format under a reconstructed encoding.
        if authorities != manifest.authorities {
            return Err(invalid("noncanonical namespace authority table"));
        }
        manifest.map_version = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
        if manifest.map_version != 1 {
            return Err(invalid("namespace v1 does not support map replacement"));
        }
        for (i, owner) in manifest.owners.iter_mut().enumerate() {
            *owner = u32_at(HEADER_BYTES + (count + i) * 4);
            if *owner >= count as u32 {
                return Err(invalid("namespace bucket names an unknown authority"));
            }
        }
        manifest.fingerprint = Sha256::digest(manifest.encode()).into();
        Ok(manifest)
    }

    /// Open is strictly read-only, including on missing, legacy and corrupt
    /// files. It never creates a file or repairs a checksum.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        if !file.metadata()?.is_file() || file.metadata()?.len() > MAX_BYTES as u64 {
            return Err(invalid("namespace manifest is not a bounded regular file"));
        }
        let mut bytes = Vec::new();
        file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
        Self::decode(&bytes)
    }

    /// Publish a fully persisted manifest without ever replacing an existing
    /// name. A failed acknowledgement after link may leave a valid manifest;
    /// the caller must inspect it, not retry by deleting the destination.
    pub fn create_new(&self, path: &Path) -> io::Result<()> {
        publish_new(path, &self.encode())
    }
}

pub(super) fn publish_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let temporary = parent.join(format!(
        ".legofs-namespace-{}-{:032x}",
        std::process::id(),
        rand::random::<u128>()
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::hard_link(&temporary, path)?;
        File::open(parent)?.sync_all()
    })();
    drop(file);
    // This exact temporary inode/name was created by this invocation.
    // A crash can leave it behind, but readers only open the published name.
    let cleanup = std::fs::remove_file(&temporary);
    result.and(cleanup)
}
