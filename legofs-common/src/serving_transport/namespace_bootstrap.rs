//! Identity namespace bootstrap. This versioned frame is deliberately distinct
//! from the legacy fabric handshake; it grants only a namespace serving lane.
use super::{bootstrap::MAX_BOOTSTRAP_BYTES, layout::ServingRegionLayout};
use crate::{fabric::FabricRegionId, namespace::NamespaceManifest};
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::io;

const MAGIC: &[u8; 8] = b"LGNSBOOT";
const VERSION: u16 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceBootstrapRequest {
    pub manifest: [u8; 32],
    pub authority: u32,
    pub format_generation: u32,
    pub region: FabricRegionId,
    pub layout_digest: u64,
    pub lane_id: u32,
    pub process_id: u32,
    pub exec_incarnation: u64,
}

impl NamespaceBootstrapRequest {
    pub fn matches_manifest(&self, manifest: &NamespaceManifest) -> bool {
        self.manifest == manifest.fingerprint()
            && self.format_generation == manifest.format_generation()
            && manifest.authorities().contains(&self.authority)
    }

    fn valid(&self) -> bool {
        self.format_generation != 0
            && self.layout_digest != 0
            && self.process_id != 0
            && self.exec_incarnation != 0
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        if !self.valid() {
            return Err(invalid());
        }
        encode(1, self)
    }

    pub fn decode(frame: &[u8]) -> io::Result<Self> {
        let request: Self = decode(1, frame)?;
        if !request.valid() {
            return Err(invalid());
        }
        Ok(request)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum NamespaceBootstrapResponse {
    Rejected(i32),
    Accepted {
        request: NamespaceBootstrapRequest,
        layout: ServingRegionLayout,
        serving_incarnation: u64,
        session_generation: u64,
    },
}

impl NamespaceBootstrapResponse {
    fn valid(&self) -> bool {
        match self {
            Self::Rejected(errno) => *errno > 0,
            Self::Accepted {
                request,
                layout,
                serving_incarnation,
                session_generation,
            } => {
                request.valid()
                    && *serving_incarnation != 0
                    && *session_generation != 0
                    && layout
                        .region_length
                        .checked_add(layout.data_pool_length)
                        .and_then(|length| {
                            ServingRegionLayout::new(
                                layout.region_offset,
                                length,
                                layout.max_clients,
                                layout.depth,
                                layout.protection_granularity,
                            )
                            .ok()
                        })
                        .as_ref()
                        == Some(layout)
                    && layout.layout_digest() == request.layout_digest
                    && layout.lane_accepts_role(
                        request.lane_id,
                        super::bootstrap::ServingLaneRole::CLIENT_FS,
                    )
            }
        }
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        if !self.valid() {
            return Err(invalid());
        }
        encode(2, self)
    }

    pub fn decode(frame: &[u8]) -> io::Result<Self> {
        let response: Self = decode(2, frame)?;
        if !response.valid() {
            return Err(invalid());
        }
        Ok(response)
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid namespace bootstrap")
}
fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .with_limit(MAX_BOOTSTRAP_BYTES as u64)
        .reject_trailing_bytes()
}
fn encode<T: Serialize>(kind: u8, value: &T) -> io::Result<Vec<u8>> {
    let mut frame = MAGIC.to_vec();
    frame.extend_from_slice(&VERSION.to_le_bytes());
    frame.push(kind);
    frame.extend(codec().serialize(value).map_err(|_| invalid())?);
    if frame.len() > MAX_BOOTSTRAP_BYTES {
        return Err(invalid());
    }
    Ok(frame)
}
fn decode<T: for<'de> Deserialize<'de>>(kind: u8, frame: &[u8]) -> io::Result<T> {
    if frame.len() < 11
        || frame.len() > MAX_BOOTSTRAP_BYTES
        || &frame[..8] != MAGIC
        || frame[8..10] != VERSION.to_le_bytes()
        || frame[10] != kind
    {
        return Err(invalid());
    }
    codec().deserialize(&frame[11..]).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request() -> NamespaceBootstrapRequest {
        let manifest = NamespaceManifest::new([9; 16], 3, &[0, 1]).unwrap();
        let layout = ServingRegionLayout::new(0, 256 * 1024 * 1024, 24, 64, 4096).unwrap();
        NamespaceBootstrapRequest {
            manifest: manifest.fingerprint(),
            authority: 0,
            format_generation: 3,
            region: "00000000000000000000000000000001".parse().unwrap(),
            layout_digest: layout.layout_digest(),
            lane_id: 0,
            process_id: 1,
            exec_incarnation: 2,
        }
    }

    #[test]
    fn namespace_bootstrap_rejects_cross_version_reflection_and_noncanonical_frames() {
        let request = request();
        let frame = request.encode().unwrap();
        assert_eq!(NamespaceBootstrapRequest::decode(&frame).unwrap(), request);
        assert!(NamespaceBootstrapResponse::decode(&frame).is_err());
        for cut in 0..frame.len() {
            assert!(NamespaceBootstrapRequest::decode(&frame[..cut]).is_err());
        }
        let mut bad = frame.clone();
        bad[8] ^= 1;
        assert!(NamespaceBootstrapRequest::decode(&bad).is_err());
        let mut bad = frame;
        bad.push(0);
        assert!(NamespaceBootstrapRequest::decode(&bad).is_err());
        assert!(NamespaceBootstrapRequest::decode(&vec![0; MAX_BOOTSTRAP_BYTES + 1]).is_err());
        assert!(
            super::super::bootstrap::decode_bootstrap_request(&request.encode().unwrap()).is_err()
        );
        let mut bad = request;
        bad.exec_incarnation = 0;
        assert!(bad.encode().is_err());
    }

    #[test]
    fn namespace_bootstrap_response_requires_canonical_layout_and_nonzero_generations() {
        let request = request();
        let layout = ServingRegionLayout::new(0, 256 * 1024 * 1024, 24, 64, 4096).unwrap();
        let response = NamespaceBootstrapResponse::Accepted {
            request: request.clone(),
            layout,
            serving_incarnation: 1,
            session_generation: 1,
        };
        assert_eq!(
            NamespaceBootstrapResponse::decode(&response.encode().unwrap()).unwrap(),
            response
        );
        let mut wrong_layout = layout;
        wrong_layout.metadata_inode_offset += 4096;
        let mut wrong_request = request;
        wrong_request.layout_digest = wrong_layout.layout_digest();
        let invalid = NamespaceBootstrapResponse::Accepted {
            request: wrong_request,
            layout: wrong_layout,
            serving_incarnation: 1,
            session_generation: 1,
        };
        // Even a self-consistent digest cannot legitimize overlapping ranges.
        assert!(invalid.encode().is_err());
        assert!(NamespaceBootstrapResponse::decode(&encode(2, &invalid).unwrap()).is_err());
        assert!(NamespaceBootstrapResponse::Rejected(0).encode().is_err());
    }
}
