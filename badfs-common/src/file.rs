use bytes::BufMut;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

use crate::serving_transport::direct_ofd::DirectOfdPinToken;
use crate::serving_transport::lane::DirectReadEpochToken;

#[repr(u8)]
#[derive(Debug, Clone, Copy, Ord, PartialOrd, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileType {
    Regular = libc::DT_REG,
    Directory = libc::DT_DIR,
    Symlink = libc::DT_LNK,
}

pub enum SomethingOpen {
    OpenFile(OpenFile),
    OpenDir(OpenDir),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct OpenFileIdentity {
    /// Metadata/lifecycle home server. File identifiers are allocated by each
    /// server independently, so `file_id` is only unique inside this scope.
    pub server_id: usize,
    pub file_id: u64,
    /// Process-local open-file-description token. Every dup/fork alias shares
    /// this token; it is intentionally independent of the numeric FD.
    pub ofd_id: u64,
    pub visible_size: usize,
    /// Fixed lifecycle range granularity for this file. Zero means that no
    /// range has been created yet or that the descriptor has not resolved it.
    pub range_length: u32,
}

impl SomethingOpen {
    pub fn namespace_handle(&self) -> Option<crate::namespace::NamespaceOpenFile> {
        match self {
            Self::OpenFile(file) => file.namespace_handle,
            Self::OpenDir(_) => None,
        }
    }
    pub fn is_readable(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(f) => f.is_readable(),
            SomethingOpen::OpenDir(d) => d.is_readable(),
        }
    }
    pub fn is_writable(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(f) => f.is_writable(),
            SomethingOpen::OpenDir(d) => d.is_writable(),
        }
    }
    pub fn offset(&self) -> usize {
        match self {
            SomethingOpen::OpenFile(f) => f.offset(),
            SomethingOpen::OpenDir(d) => d.offset(),
        }
    }
    pub fn path(&self) -> &str {
        match self {
            SomethingOpen::OpenFile(f) => f.path(),
            SomethingOpen::OpenDir(d) => d.path(),
        }
    }
    pub fn rewrite_path_after_rename(&mut self, from: &str, to: &str, exchange: bool) {
        fn rewrite(path: &str, from: &str, to: &str) -> Option<String> {
            if path == from {
                return Some(to.to_owned());
            }
            path.strip_prefix(from)
                .filter(|suffix| suffix.starts_with('/'))
                .map(|suffix| format!("{}{}", to.trim_end_matches('/'), suffix))
        }

        let path = match self {
            SomethingOpen::OpenFile(file) => &mut file.path,
            SomethingOpen::OpenDir(dir) => &mut dir.path,
        };
        let replacement = rewrite(path, from, to).or_else(|| {
            if exchange {
                rewrite(path, to, from)
            } else {
                None
            }
        });
        if let Some(replacement) = replacement {
            *path = replacement;
        }
    }
    pub fn flags(&self) -> i32 {
        match self {
            SomethingOpen::OpenFile(f) => f.flags(),
            SomethingOpen::OpenDir(d) => d.flags(),
        }
    }
    pub fn set_flags(&mut self, flags: i32) {
        match self {
            SomethingOpen::OpenFile(f) => f.set_flags(flags),
            SomethingOpen::OpenDir(d) => d.set_flags(flags),
        }
    }
    pub fn set_offset(&mut self, offset: usize) {
        match self {
            SomethingOpen::OpenFile(f) => f.offset = offset,
            SomethingOpen::OpenDir(_) => todo!(),
        }
    }
    pub fn add_offset(&mut self, delta: isize) {
        match self {
            SomethingOpen::OpenFile(f) => f.add_offset(delta),
            SomethingOpen::OpenDir(d) => d.add_offset(delta),
        }
    }
    pub fn record_write_end(&mut self, end: usize) {
        if let SomethingOpen::OpenFile(f) = self {
            f.record_write_end(end);
        }
    }
    pub fn set_range_length(&mut self, range_length: u32) {
        if let SomethingOpen::OpenFile(f) = self {
            f.set_range_length(range_length);
        }
    }
    pub fn refresh_visible_size(&mut self, size: usize) {
        if let SomethingOpen::OpenFile(f) = self {
            f.refresh_visible_size(size);
        }
    }
    pub fn record_truncate(&mut self, size: usize) {
        if let SomethingOpen::OpenFile(f) = self {
            f.record_truncate(size);
        }
    }
    pub fn mark_synced(&mut self) {
        if let SomethingOpen::OpenFile(f) = self {
            f.mark_synced();
        }
    }
    pub fn identity(&self) -> Option<OpenFileIdentity> {
        match self {
            SomethingOpen::OpenFile(f) => f.identity(),
            SomethingOpen::OpenDir(_) => None,
        }
    }
    pub fn dirty_size(&self) -> Option<usize> {
        match self {
            SomethingOpen::OpenFile(f) => f.dirty_size(),
            SomethingOpen::OpenDir(_) => None,
        }
    }
    pub fn record_cached_read(&mut self) {
        if let SomethingOpen::OpenFile(f) = self {
            f.record_cached_read();
        }
    }
    pub fn has_cached_read(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(f) => f.has_cached_read(),
            SomethingOpen::OpenDir(_) => false,
        }
    }
    pub fn mark_authority_lock_state(&mut self) {
        if let SomethingOpen::OpenFile(f) = self {
            f.authority_lock_state = true;
        }
    }
    pub fn has_authority_lock_state(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(f) => f.authority_lock_state,
            SomethingOpen::OpenDir(_) => false,
        }
    }
    pub fn install_direct_read_epoch(
        &mut self,
        epoch: DirectReadEpochToken,
    ) -> Result<(), DirectReadEpochToken> {
        match self {
            SomethingOpen::OpenFile(file) => file.install_direct_read_epoch(epoch),
            SomethingOpen::OpenDir(_) => Err(epoch),
        }
    }
    pub fn take_direct_read_epoch(&mut self) -> Option<DirectReadEpochToken> {
        match self {
            SomethingOpen::OpenFile(file) => file.take_direct_read_epoch(),
            SomethingOpen::OpenDir(_) => None,
        }
    }
    pub fn has_direct_read_epoch(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(file) => file.has_direct_read_epoch(),
            SomethingOpen::OpenDir(_) => false,
        }
    }
    pub fn install_direct_ofd_pin(
        &mut self,
        pin: DirectOfdPinToken,
    ) -> Result<(), DirectOfdPinToken> {
        match self {
            SomethingOpen::OpenFile(file) => file.install_direct_ofd_pin(pin),
            SomethingOpen::OpenDir(_) => Err(pin),
        }
    }
    pub fn take_direct_ofd_pin(&mut self) -> Option<DirectOfdPinToken> {
        match self {
            SomethingOpen::OpenFile(file) => file.take_direct_ofd_pin(),
            SomethingOpen::OpenDir(_) => None,
        }
    }
    pub fn has_direct_ofd_pin(&self) -> bool {
        match self {
            SomethingOpen::OpenFile(file) => file.has_direct_ofd_pin(),
            SomethingOpen::OpenDir(_) => false,
        }
    }
    pub fn direct_ofd_pin(&self) -> Option<DirectOfdPinToken> {
        match self {
            SomethingOpen::OpenFile(file) => file.direct_ofd_pin(),
            SomethingOpen::OpenDir(_) => None,
        }
    }
    pub fn as_dir<'x>(&mut self) -> &mut OpenDir {
        match self {
            SomethingOpen::OpenFile(_) => todo!(),
            SomethingOpen::OpenDir(d) => return d,
        }
    }
}

/// OpenFile
/// path: the identifier of the file (which will used in rpc parameters)
/// flags: the flags parameter of open()
/// mode: read only mode / write only mode / read and write mode
/// offset: the offset of file pointer, updated after read and write or updated directly by lseek
pub struct OpenFile {
    path: String,
    flags: i32,
    offset: usize,
    identity: Option<OpenFileIdentity>,
    namespace_handle: Option<crate::namespace::NamespaceOpenFile>,
    dirty: bool,
    max_written_offset: usize,
    cached_read: bool,
    /// Once any inode-scoped advisory lock operation is issued, final close
    /// must reach the authority synchronously to release process/OFD locks.
    authority_lock_state: bool,
    direct_read_epoch: Option<DirectReadEpochToken>,
    direct_ofd_pin: Option<DirectOfdPinToken>,
}

/// OpenDir
/// path: the identifier of the directory (which will used in rpc parameters)
/// flags: the flags parameter of open()
/// entries: the files and directories that in the current directory
pub struct OpenDir {
    path: String,
    flags: i32,
    entries: DirEntries,
}

impl OpenFile {
    pub fn new_namespace(handle: crate::namespace::NamespaceOpenFile, flags: i32) -> Self {
        let mut file = Self::new("", flags);
        file.namespace_handle = Some(handle);
        file
    }
    pub fn new(path: &str, flags: i32) -> Self {
        Self::new_with_identity(path, flags, None)
    }

    pub fn new_with_identity(path: &str, flags: i32, identity: Option<OpenFileIdentity>) -> Self {
        OpenFile {
            path: path.to_owned(),
            flags,
            offset: 0,
            identity,
            namespace_handle: None,
            dirty: false,
            max_written_offset: 0,
            cached_read: false,
            authority_lock_state: false,
            direct_read_epoch: None,
            direct_ofd_pin: None,
        }
    }
    pub fn install_direct_read_epoch(
        &mut self,
        epoch: DirectReadEpochToken,
    ) -> Result<(), DirectReadEpochToken> {
        if self.direct_read_epoch.is_some() {
            return Err(epoch);
        }
        self.direct_read_epoch = Some(epoch);
        Ok(())
    }
    pub fn take_direct_read_epoch(&mut self) -> Option<DirectReadEpochToken> {
        self.direct_read_epoch.take()
    }
    pub fn has_direct_read_epoch(&self) -> bool {
        self.direct_read_epoch.is_some()
    }
    pub fn install_direct_ofd_pin(
        &mut self,
        pin: DirectOfdPinToken,
    ) -> Result<(), DirectOfdPinToken> {
        if self.direct_ofd_pin.is_some() {
            return Err(pin);
        }
        self.direct_ofd_pin = Some(pin);
        Ok(())
    }
    pub fn take_direct_ofd_pin(&mut self) -> Option<DirectOfdPinToken> {
        self.direct_ofd_pin.take()
    }
    pub fn has_direct_ofd_pin(&self) -> bool {
        self.direct_ofd_pin.is_some()
    }
    pub fn direct_ofd_pin(&self) -> Option<DirectOfdPinToken> {
        self.direct_ofd_pin
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn flags(&self) -> i32 {
        self.flags
    }
    pub fn set_flags(&mut self, flags: i32) {
        self.flags |= flags;
    }
    pub fn is_readable(&self) -> bool {
        matches!(self.flags & libc::O_ACCMODE, libc::O_RDONLY | libc::O_RDWR)
    }
    pub fn is_writable(&self) -> bool {
        matches!(self.flags & libc::O_ACCMODE, libc::O_WRONLY | libc::O_RDWR)
    }
    pub fn offset(&self) -> usize {
        self.offset
    }
    pub fn identity(&self) -> Option<OpenFileIdentity> {
        self.identity
    }
    pub fn set_offset(&mut self, offset: usize) {
        self.offset = offset
    }
    pub fn add_offset(&mut self, delta: isize) {
        self.offset = (self.offset as isize + delta) as usize
    }
    pub fn record_write_end(&mut self, end: usize) {
        let visible_size = self
            .identity
            .map(|identity| identity.visible_size)
            .unwrap_or(0);
        self.dirty = true;
        self.max_written_offset = self.max_written_offset.max(visible_size).max(end);
        if let Some(identity) = &mut self.identity {
            identity.visible_size = identity.visible_size.max(end);
        }
    }
    pub fn set_range_length(&mut self, range_length: u32) {
        if let Some(identity) = &mut self.identity {
            identity.range_length = range_length;
        }
    }
    pub fn refresh_visible_size(&mut self, size: usize) {
        if let Some(identity) = &mut self.identity {
            identity.visible_size = size;
        }
    }
    pub fn record_truncate(&mut self, size: usize) {
        // truncate(2) publishes its own authoritative size update. Any older
        // pending write-size publication is therefore subsumed by this newer
        // operation and must not re-extend or re-shrink the file on close.
        self.dirty = false;
        self.max_written_offset = size;
        self.refresh_visible_size(size);
    }
    pub fn mark_synced(&mut self) {
        self.dirty = false;
        self.max_written_offset = self
            .identity
            .map(|identity| identity.visible_size)
            .unwrap_or(self.max_written_offset);
    }
    pub fn dirty_size(&self) -> Option<usize> {
        self.dirty.then_some(self.max_written_offset)
    }
    pub fn record_cached_read(&mut self) {
        self.cached_read = true;
    }
    pub fn has_cached_read(&self) -> bool {
        self.cached_read
    }
}

impl OpenDir {
    /// new: create a open directory instance
    /// entries: the entries in the directory
    pub fn new(path: &str, flags: i32, entries: DirEntries) -> Self {
        OpenDir {
            path: path.to_owned(),
            flags,
            entries,
        }
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn flags(&self) -> i32 {
        self.flags
    }
    pub fn set_flags(&mut self, flags: i32) {
        self.flags |= flags;
    }
    pub fn is_readable(&self) -> bool {
        matches!(self.flags & libc::O_ACCMODE, libc::O_RDONLY | libc::O_RDWR)
    }
    pub fn is_writable(&self) -> bool {
        matches!(self.flags & libc::O_ACCMODE, libc::O_WRONLY | libc::O_RDWR)
    }
    pub fn offset(&self) -> usize {
        self.entries.offset
    }
    pub fn add_offset(&mut self, delta: isize) {
        self.entries.offset = (self.entries.offset as isize + delta) as usize
    }

    pub fn peek_entry(&self) -> Option<(FileType, &str)> {
        self.entries
            .entry_at(self.entries.offset)
            .map(|(file_type, name, _)| (file_type, name))
    }

    pub fn move_next(&mut self) {
        self.entries.advance_current();
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DirEntries {
    #[serde(with = "serde_bytes")]
    buf: Vec<u8>,
    offset: usize,
}

impl DirEntries {
    pub fn new() -> DirEntries {
        DirEntries {
            buf: Vec::new(),
            offset: 0,
        }
    }
    pub fn iter(&mut self) -> DirEntriesIterator<'_> {
        DirEntriesIterator {
            buf: &*self.buf,
            offset: &mut self.offset,
        }
    }
    pub unsafe fn iter_at(&mut self, offset: usize) -> DirEntriesIterator<'_> {
        self.offset = offset;
        DirEntriesIterator {
            buf: &self.buf,
            offset: &mut self.offset,
        }
    }
    pub fn entry_at(&self, offset: usize) -> Option<(FileType, &str, usize)> {
        if offset + 2 > self.buf.len() {
            return None;
        }
        let file_type = match self.buf[offset] {
            x if x == FileType::Regular as u8 => FileType::Regular,
            x if x == FileType::Directory as u8 => FileType::Directory,
            _ => return None,
        };
        let name_start = offset + 2;
        let name_len = self.buf[offset + 1] as usize;
        let name_end = name_start.saturating_add(name_len);
        if name_end > self.buf.len() {
            return None;
        }
        let name = std::str::from_utf8(&self.buf[name_start..name_end]).ok()?;
        Some((file_type, name, name_end))
    }
    pub fn advance_current(&mut self) {
        self.offset = self
            .entry_at(self.offset)
            .map(|(_, _, next_offset)| next_offset)
            .unwrap_or(self.buf.len());
    }
    /// Push a directory entry.
    pub fn push(&mut self, name: &str, file_type: FileType) {
        debug_assert!(name.len() <= 255);
        self.buf.put_u8(file_type as u8);
        self.buf.put_u8(name.len() as u8);
        self.buf.put_slice(name.as_bytes());
    }

    pub fn extend_from_encoded_unique(&mut self, encoded: Vec<u8>, seen: &mut HashSet<String>) {
        let mut entries: DirEntries = encoded.into();
        for (file_type, name) in entries.iter() {
            if seen.insert(name.to_owned()) {
                self.push(name, file_type);
            }
        }
    }
}

impl From<Vec<u8>> for DirEntries {
    fn from(vec: Vec<u8>) -> Self {
        DirEntries {
            buf: vec,
            offset: 0,
        }
    }
}

pub struct DirEntriesIterator<'a> {
    buf: &'a [u8],
    offset: &'a mut usize,
}

impl<'a> Iterator for DirEntriesIterator<'a> {
    type Item = (FileType, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        if *self.offset + 2 > self.buf.len() {
            return None;
        }
        let file_type = match self.buf[*self.offset] {
            x if x == FileType::Regular as u8 => FileType::Regular,
            x if x == FileType::Directory as u8 => FileType::Directory,
            _ => return None,
        };
        *self.offset += 1;
        let file_name_length = self.buf[*self.offset] as usize;
        *self.offset += 1;
        let end = (*self.offset).saturating_add(file_name_length);
        if end > self.buf.len() {
            *self.offset = self.buf.len();
            return None;
        }
        let name = std::str::from_utf8(&self.buf[*self.offset..end]).ok()?;
        *self.offset = end;
        Some((file_type, name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dir_entries_iter_advances_by_entry_size() {
        let mut entries = DirEntries::new();
        entries.push("alpha", FileType::Regular);
        entries.push("beta", FileType::Directory);

        let first = entries.iter().next().unwrap();
        assert_eq!(first, (FileType::Regular, "alpha"));
        let second = entries.iter().next().unwrap();
        assert_eq!(second, (FileType::Directory, "beta"));
        assert!(entries.iter().next().is_none());
    }

    #[test]
    fn dir_entries_extend_from_encoded_unique_deduplicates_names() {
        let mut first = DirEntries::new();
        first.push("alpha", FileType::Regular);
        first.push("shared", FileType::Regular);

        let mut second = DirEntries::new();
        second.push("shared", FileType::Directory);
        second.push("beta", FileType::Directory);

        let mut merged = DirEntries::new();
        let mut seen = HashSet::new();
        merged.extend_from_encoded_unique(first.buf, &mut seen);
        merged.extend_from_encoded_unique(second.buf, &mut seen);

        let got: Vec<_> = merged
            .iter()
            .map(|(file_type, name)| (file_type, name.to_owned()))
            .collect();
        assert_eq!(
            got,
            vec![
                (FileType::Regular, "alpha".to_owned()),
                (FileType::Regular, "shared".to_owned()),
                (FileType::Directory, "beta".to_owned())
            ]
        );
    }

    #[test]
    fn open_paths_follow_rename_and_exchange_without_prefix_collision() {
        let mut moved = SomethingOpen::OpenFile(OpenFile::new("/old/child", libc::O_RDWR));
        moved.rewrite_path_after_rename("/old", "/new", false);
        assert_eq!(moved.path(), "/new/child");
        moved.rewrite_path_after_rename("/new", "/peer", true);
        assert_eq!(moved.path(), "/peer/child");
        moved.rewrite_path_after_rename("/new", "/peer", true);
        assert_eq!(moved.path(), "/new/child");

        let mut unrelated = SomethingOpen::OpenFile(OpenFile::new("/oldish", libc::O_RDWR));
        unrelated.rewrite_path_after_rename("/old", "/new", false);
        assert_eq!(unrelated.path(), "/oldish");
    }

    #[test]
    fn open_file_records_whether_a_cached_read_needs_close_time_release() {
        let mut file = SomethingOpen::OpenFile(OpenFile::new("/data", libc::O_RDONLY));
        assert!(!file.has_cached_read());
        file.record_cached_read();
        assert!(file.has_cached_read());

        let mut dir =
            SomethingOpen::OpenDir(OpenDir::new("/dir", libc::O_RDONLY, DirEntries::new()));
        dir.record_cached_read();
        assert!(!dir.has_cached_read());
    }

    #[test]
    fn write_size_high_watermark_never_shrinks_and_sync_or_truncate_clears_it() {
        let mut file = OpenFile::new_with_identity(
            "/data",
            libc::O_RDWR,
            Some(OpenFileIdentity {
                server_id: 0,
                file_id: 7,
                ofd_id: 9,
                visible_size: 4096,
                range_length: 0,
            }),
        );

        file.record_write_end(8);
        assert_eq!(file.dirty_size(), Some(4096));
        file.mark_synced();
        assert_eq!(file.dirty_size(), None);

        file.record_write_end(8192);
        assert_eq!(file.dirty_size(), Some(8192));
        file.record_truncate(1024);
        assert_eq!(file.dirty_size(), None);
        assert_eq!(file.identity().unwrap().visible_size, 1024);
    }

    #[test]
    fn open_dir_peek_does_not_skip_entries() {
        let mut entries = DirEntries::new();
        entries.push("alpha", FileType::Regular);
        entries.push("beta", FileType::Directory);
        entries.push("gamma", FileType::Regular);

        let mut dir = OpenDir::new("/", libc::O_RDONLY, entries);
        assert_eq!(dir.peek_entry(), Some((FileType::Regular, "alpha")));
        assert_eq!(dir.peek_entry(), Some((FileType::Regular, "alpha")));
        dir.move_next();
        assert_eq!(dir.peek_entry(), Some((FileType::Directory, "beta")));
        dir.move_next();
        assert_eq!(dir.peek_entry(), Some((FileType::Regular, "gamma")));
        dir.move_next();
        assert!(dir.peek_entry().is_none());
    }
}
