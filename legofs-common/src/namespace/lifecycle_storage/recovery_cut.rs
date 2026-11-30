//! Durable acceptance of the namespace prefix which may drive lifecycle replay.
//! The directory lock and closed publication admission belong to the caller.
use super::*;
use sha2::{Digest, Sha256};
use std::convert::TryInto;

const MAGIC: &[u8; 8] = b"LGNLC001";
const BYTES: usize = 80;

fn open_regular(path: &Path, writable: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .create(writable)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(invalid(
            "namespace replay cut is not an exclusive regular file",
        ));
    }
    Ok(file)
}

type Cut = (u64, [u8; 32]);
pub(super) struct Binding {
    writer: std::sync::Weak<()>,
    cut: Cut,
}

fn read_cut(pinned: &Path) -> io::Result<Option<Cut>> {
    let mut file = match open_regular(&pinned.join("namespace-cut"), false) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if file.metadata()?.len() != BYTES as u64 {
        return Err(invalid("namespace replay cut length mismatch"));
    }
    let mut bytes = [0; BYTES];
    file.read_exact(&mut bytes)?;
    if &bytes[..8] != MAGIC || Sha256::digest(&bytes[..48]).as_slice() != &bytes[48..] {
        return Err(invalid("namespace replay cut checksum mismatch"));
    }
    Ok(Some((
        u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        bytes[16..48].try_into().unwrap(),
    )))
}

pub(super) fn validate(pinned: &Path, journal: &NamespaceJournal, cursor: u64) -> io::Result<()> {
    match read_cut(pinned)? {
        Some((sequence, digest)) => {
            if cursor > sequence || journal.prefix_digest(sequence)? != digest {
                return Err(invalid(
                    "namespace replay cursor or accepted prefix mismatch",
                ));
            }
        }
        None if cursor == 0 => (),
        None => return Err(invalid("namespace replay cut missing for advanced cursor")),
    }
    if cursor > journal.state()?.sequence() {
        return Err(invalid("namespace replay cursor exceeds journal"));
    }
    Ok(())
}

pub(super) fn bind_incremental(
    pinned: &Path,
    directory: &File,
    journal: &NamespaceJournal,
    cursor: u64,
    cache: &mut Option<Binding>,
) -> io::Result<()> {
    let current = journal.accepted_cut()?;
    let writer = journal.writer_token();
    let stored = read_cut(pinned)?;
    let verified = cache.as_ref().is_some_and(|cached| {
        cached.writer.ptr_eq(&writer)
            && Some(cached.cut) == stored
            && cursor <= cached.cut.0
            && cached.cut.0 <= current.0
    });
    if !verified {
        validate(pinned, journal, cursor)?;
    }
    // A failed barrier never leaves an in-memory persistence assertion behind.
    *cache = None;
    persist(pinned, directory, current)?;
    *cache = Some(Binding {
        writer,
        cut: current,
    });
    Ok(())
}

pub(super) fn bind(
    pinned: &Path,
    directory: &File,
    journal: &NamespaceJournal,
    cursor: u64,
) -> io::Result<()> {
    validate(pinned, journal, cursor)?;
    persist(pinned, directory, journal.accepted_cut()?)
}

fn persist(pinned: &Path, directory: &File, (sequence, digest): Cut) -> io::Result<()> {
    let mut bytes = Vec::with_capacity(BYTES);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&sequence.to_le_bytes());
    bytes.extend_from_slice(&digest);
    let checksum = Sha256::digest(&bytes);
    bytes.extend_from_slice(&checksum);
    // A stale staging file is never acceptance evidence. Overwrite only an
    // exclusively owned regular file, then sync before atomic publication.
    let staging = pinned.join("namespace-cut.pending");
    let mut file = open_regular(&staging, true)?;
    file.set_len(0)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    std::fs::rename(staging, pinned.join("namespace-cut"))?;
    directory.sync_all()?;
    // Even a repeated cut passes this barrier: a prior call could have failed
    // its directory sync after rename. Visible bytes alone are not persistence.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metadata::metadata::Metadata,
        namespace::{InodeUpdate, NamespaceBatch, NamespaceInode},
    };

    #[test]
    fn append_binding_is_incremental_but_reopened_or_divergent_writer_is_revalidated() {
        struct Temp(PathBuf);
        impl Drop for Temp {
            fn drop(&mut self) {
                std::fs::remove_dir_all(&self.0).unwrap();
            }
        }
        let temp = Temp(std::env::temp_dir().join(format!(
            "namespace-cut-cache-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        )));
        std::fs::create_dir(&temp.0).unwrap();
        let directory = File::open(&temp.0).unwrap();
        let manifest = NamespaceManifest::new([45; 16], 3, &[0]).unwrap();
        let file = FileId {
            local_ino: 2,
            ..manifest.root()
        };
        let mut metadata = Metadata::new_file(0o600, 0, 0, 1);
        metadata.ino = 2;
        metadata.home_authority = Some(0);
        metadata.home_generation = 3;
        let batch = |version, stamp| {
            let mut metadata = metadata.clone();
            metadata.mtime = stamp;
            NamespaceBatch {
                inodes: vec![InodeUpdate {
                    file,
                    expected_version: version,
                    after: Some(NamespaceInode {
                        metadata,
                        parent: None,
                        control_epoch: 1,
                        symlink_target: None,
                    }),
                }],
                ..Default::default()
            }
        };
        let wal = temp.0.join("namespace.wal");
        let mut journal = NamespaceJournal::create_new(&wal, manifest.clone(), 0).unwrap();
        let mut cache = None;
        bind_incremental(&temp.0, &directory, &journal, 0, &mut cache).unwrap();
        for n in 1..=8 {
            journal
                .append(&batch((n != 1).then_some(n - 1), n as i64))
                .unwrap();
            bind_incremental(&temp.0, &directory, &journal, 0, &mut cache).unwrap();
            assert_eq!(
                journal.prefix_scan_frames(),
                0,
                "live append rescanned historical frames"
            );
        }
        let accepted = std::fs::read(temp.0.join("namespace-cut")).unwrap();
        let mut corrupt = accepted.clone();
        corrupt[16] ^= 1;
        std::fs::write(temp.0.join("namespace-cut"), &corrupt).unwrap();
        assert!(bind_incremental(&temp.0, &directory, &journal, 0, &mut cache).is_err());
        assert_eq!(
            std::fs::read(temp.0.join("namespace-cut")).unwrap(),
            corrupt
        );
        assert_eq!(journal.prefix_scan_frames(), 0);
        std::fs::write(temp.0.join("namespace-cut"), &accepted).unwrap();
        let digest = journal.prefix_digest(8).unwrap();
        assert_eq!(read_cut(&temp.0).unwrap(), Some((8, digest)));
        let sequences = [0, 0, 1, 4, 4, 8];
        let expected: Vec<_> = sequences
            .iter()
            .map(|sequence| journal.prefix_digest(*sequence).unwrap())
            .collect();
        let scanned = journal.prefix_scan_frames();
        assert_eq!(journal.prefix_digests(&sequences).unwrap(), expected);
        assert_eq!(
            journal.prefix_scan_frames() - scanned,
            8,
            "batched cuts rescanned history"
        );
        let scanned = journal.prefix_scan_frames();
        assert!(journal.prefix_digests(&[4, 1]).is_err());
        assert!(journal.prefix_digests(&[9]).is_err());
        assert!(journal.prefix_digests(&[]).unwrap().is_empty());
        assert_eq!(journal.prefix_scan_frames(), scanned);
        drop(journal);
        let journal = NamespaceJournal::open(&wal, manifest.clone(), 0).unwrap();
        assert_eq!(journal.prefix_scan_frames(), 0);
        bind_incremental(&temp.0, &directory, &journal, 8, &mut cache).unwrap();
        assert_eq!(
            journal.prefix_scan_frames(),
            8,
            "reopen reused a previous writer's proof"
        );
        assert_eq!(journal.accepted_cut().unwrap(), (8, digest));
        let mut divergent =
            NamespaceJournal::create_new(&temp.0.join("divergent.wal"), manifest, 0).unwrap();
        for n in 1..=8 {
            divergent
                .append(&batch((n != 1).then_some(n - 1), 100 + n as i64))
                .unwrap();
        }
        let before = std::fs::read(temp.0.join("namespace-cut")).unwrap();
        assert!(bind_incremental(&temp.0, &directory, &divergent, 8, &mut cache).is_err());
        assert_eq!(std::fs::read(temp.0.join("namespace-cut")).unwrap(), before);
        assert!(divergent.prefix_scan_frames() > 0);
    }
}
