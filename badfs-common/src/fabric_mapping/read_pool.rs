//! Retained read address space, with access only while a caller owns a view.
//! A view is not a fabric lease: the client still validates its exact grant and
//! drains copies before completing release. Overlapping views share protection
//! references, so one release cannot revoke another reader's pages.
use super::{invalid_input, FabricMapAccess, FabricMapProtection, FabricRegionMapping};
use std::collections::BTreeMap;
use std::convert::TryFrom;
use std::fs::File;
use std::io;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct FabricReadMappingPool(Arc<ReadRegion>);

#[derive(Debug)]
struct ReadRegion {
    mapping: FabricRegionMapping,
    alignment: u64,
    state: Mutex<ReadState>,
    failed: AtomicBool,
}

/// A non-cloneable view; mutable release excludes copies using this view.
/// No pointer or underlying mapping escapes the bounded copy interface.
#[derive(Debug)]
pub struct FabricReadView {
    region: Arc<ReadRegion>,
    offset: u64,
    length: u64,
    live: bool,
}

/// Counters while the pool is alive. The final backing munmap occurs at pool
/// teardown; retiring individual views never calls munmap.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, serde::Serialize)]
pub struct FabricReadMappingStats {
    pub mmap_calls: u64,
    pub view_munmap_calls: u64,
    pub protection_calls: u64,
    /// Total bytes passed to view protection changes, excluding bootstrap.
    pub view_protection_bytes: u64,
    pub acquired_views: u64,
    pub released_views: u64,
    pub live_views: u64,
    pub failed: bool,
}

#[derive(Debug, Default)]
struct ReadState {
    runs: BTreeMap<u64, ReadRun>,
    stats: FabricReadMappingStats,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadRun {
    end: u64,
    users: u64,
}

fn failed() -> io::Error {
    io::Error::from_raw_os_error(libc::EIO)
}

impl FabricReadMappingPool {
    pub fn open_file_aligned(
        file: &File,
        offset: u64,
        length: u64,
        alignment: u64,
    ) -> io::Result<Self> {
        let mapping = FabricRegionMapping::open_file_aligned(
            file,
            offset,
            length,
            FabricMapAccess::ReadOnly,
            alignment,
        )?;
        mapping.protect_range(offset, mapping.len, FabricMapProtection::None)?;
        Ok(Self(Arc::new(ReadRegion {
            mapping,
            alignment,
            state: Mutex::new(ReadState {
                stats: FabricReadMappingStats {
                    mmap_calls: 1,
                    protection_calls: 1,
                    ..Default::default()
                },
                ..Default::default()
            }),
            failed: AtomicBool::new(false),
        })))
    }

    /// Cover just the requested bytes, rounded to the negotiated alignment.
    /// A small copy within a large grant must not toggle every page of that
    /// grant's mmap envelope on every call.
    pub fn acquire_for_read(&self, offset: u64, length: usize) -> io::Result<FabricReadView> {
        if length == 0 {
            return Err(invalid_input("empty retained read view"));
        }
        self.0.mapping.checked_local_range(offset, length)?;
        let alignment = self.0.alignment;
        let start = offset - offset % alignment;
        let end = offset
            .checked_add(length as u64)
            .and_then(|end| end.checked_add(alignment - 1))
            .map(|end| end - end % alignment)
            .ok_or_else(|| invalid_input("read view end overflow"))?;
        self.acquire(start, end - start)
    }

    pub fn acquire(&self, offset: u64, length: u64) -> io::Result<FabricReadView> {
        let region = &self.0;
        let len =
            usize::try_from(length).map_err(|_| invalid_input("read view length overflow"))?;
        if len == 0
            || !offset.is_multiple_of(region.alignment)
            || !length.is_multiple_of(region.alignment)
        {
            return Err(invalid_input("unaligned retained read view"));
        }
        region.mapping.checked_local_range(offset, len)?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| invalid_input("read view end overflow"))?;
        region.change(offset, end, true)?;
        Ok(FabricReadView {
            region: region.clone(),
            offset,
            length,
            live: true,
        })
    }

    pub fn stats(&self) -> io::Result<FabricReadMappingStats> {
        let mut stats = self.0.state.lock().map_err(|_| failed())?.stats;
        stats.failed = self.0.failed.load(Ordering::Acquire);
        Ok(stats)
    }
}

impl FabricReadView {
    /// Geometry only; the caller's grant/session checks still authorize access.
    pub fn contains_bytes(&self, offset: u64, length: usize) -> bool {
        offset
            .checked_sub(self.offset)
            .and_then(|local| local.checked_add(length as u64))
            .is_some_and(|end| end <= self.length)
    }

    pub fn read_into(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        if !self.live || self.region.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        if !self.contains_bytes(offset, output.len()) {
            return Err(invalid_input("read exceeds retained view"));
        }
        self.region.mapping.read_into(offset, output)?;
        if self.region.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        Ok(())
    }

    pub fn unmap(mut self) -> io::Result<()> {
        self.release()
    }

    fn release(&mut self) -> io::Result<()> {
        if self.live {
            self.region
                .change(self.offset, self.offset + self.length, false)?;
            self.live = false;
        }
        Ok(())
    }
}

impl Drop for FabricReadView {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

impl ReadRegion {
    fn change(&self, start: u64, end: u64, acquire: bool) -> io::Result<()> {
        self.change_with(start, end, acquire, |start, end, protection| {
            self.mapping
                .protect_range(start, (end - start) as usize, protection)
        })
    }

    fn change_with(
        &self,
        start: u64,
        end: u64,
        acquire: bool,
        mut protect: impl FnMut(u64, u64, FabricMapProtection) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| failed())?;
        if self.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        // Visit only overlapping live intervals. In particular, a 2 MiB
        // packed grant does not require 512 per-page tree operations.
        let mut old = Vec::new();
        if let Some((&offset, &run)) = state.runs.range(..=start).next_back() {
            if run.end > start {
                old.push((offset, run));
            }
        }
        old.extend(
            state
                .runs
                .range((Excluded(start), Excluded(end)))
                .map(|(&offset, &run)| (offset, run)),
        );
        let mut replacement = Vec::with_capacity(old.len() + 2);
        let mut changes = Vec::new();
        let mut cursor = start;
        for &(offset, run) in &old {
            if offset < start {
                replacement.push((offset, ReadRun { end: start, ..run }));
            }
            if offset > cursor {
                if !acquire {
                    self.failed.store(true, Ordering::Release);
                    return Err(failed());
                }
                replacement.push((
                    cursor,
                    ReadRun {
                        end: offset,
                        users: 1,
                    },
                ));
                changes.push((cursor, offset));
            }
            let overlap_start = offset.max(start);
            let overlap_end = run.end.min(end);
            let users = if acquire {
                run.users.checked_add(1).ok_or_else(failed)?
            } else {
                run.users.checked_sub(1).ok_or_else(failed)?
            };
            if users == 0 {
                changes.push((overlap_start, overlap_end));
            } else {
                replacement.push((
                    overlap_start,
                    ReadRun {
                        end: overlap_end,
                        users,
                    },
                ));
            }
            cursor = overlap_end;
            if run.end > end {
                replacement.push((end, run));
            }
        }
        if cursor < end {
            if !acquire {
                self.failed.store(true, Ordering::Release);
                return Err(failed());
            }
            replacement.push((cursor, ReadRun { end, users: 1 }));
            changes.push((cursor, end));
        }
        let protection = if acquire {
            FabricMapProtection::ReadOnly
        } else {
            FabricMapProtection::None
        };
        // Adjacent 0<->1 transitions can share one syscall even if their old
        // reference counts had separate runs.
        let mut index = 0;
        while index < changes.len() {
            let (start, mut end) = changes[index];
            index += 1;
            while index < changes.len() && changes[index].0 == end {
                end = changes[index].1;
                index += 1;
            }
            state.stats.protection_calls += 1;
            state.stats.view_protection_bytes += end - start;
            if let Err(error) = protect(start, end, protection) {
                // A syscall can partially change protection. Retain the old
                // obligations and reject every future copy/acquire/release;
                // the client must not manufacture a completed server release.
                self.failed.store(true, Ordering::Release);
                return Err(error);
            }
        }
        for (offset, _) in old {
            state.runs.remove(&offset);
        }
        for (offset, run) in replacement {
            state.insert_coalesced(offset, run);
        }
        if acquire {
            state.stats.acquired_views += 1;
            state.stats.live_views += 1;
        } else {
            state.stats.released_views += 1;
            state.stats.live_views -= 1;
        }
        Ok(())
    }
}

impl ReadState {
    fn insert_coalesced(&mut self, mut start: u64, mut run: ReadRun) {
        if let Some((&previous, &left)) = self.runs.range(..start).next_back() {
            if left.end == start && left.users == run.users {
                self.runs.remove(&previous);
                start = previous;
            }
        }
        if let Some((&next, &right)) = self.runs.range((Excluded(start), Unbounded)).next() {
            if next == run.end && right.users == run.users {
                self.runs.remove(&next);
                run.end = right.end;
            }
        }
        self.runs.insert(start, run);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;

    fn pool() -> FabricReadMappingPool {
        let path = super::super::tests::test_file();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.set_len(32768).unwrap();
        file.write_all_at(b"read view", 8192).unwrap();
        let pool = FabricReadMappingPool::open_file_aligned(&file, 4096, 24576, 4096).unwrap();
        std::fs::remove_file(path).unwrap();
        pool
    }

    fn permissions(address: usize) -> String {
        std::fs::read_to_string("/proc/self/maps")
            .unwrap()
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                let (start, end) = fields.next()?.split_once('-')?;
                let start = usize::from_str_radix(start, 16).ok()?;
                let end = usize::from_str_radix(end, 16).ok()?;
                (start <= address && address < end).then(|| fields.next().unwrap().to_owned())
            })
            .unwrap()
    }

    #[test]
    fn byte_views_protect_only_touched_pages_and_move_without_losing_peers() {
        let pool = pool();
        let base = pool.0.mapping.ptr as usize;
        let first = pool.acquire_for_read(8192 + 17, 99).unwrap();
        assert_eq!((first.offset, first.length), (8192, 4096));
        assert!(first.contains_bytes(8192 + 17, 99));
        assert!(!first.contains_bytes(12288, 1));
        assert!(permissions(base).starts_with("---"));
        assert!(permissions(base + 4096).starts_with("r--"));
        assert!(permissions(base + 8192).starts_with("---"));
        let peer = pool.acquire_for_read(8192, 9).unwrap();
        let moved = pool.acquire_for_read(12288 - 1, 2).unwrap();
        assert_eq!((moved.offset, moved.length), (8192, 8192));
        first.unmap().unwrap();
        let mut bytes = [0; 9];
        peer.read_into(8192, &mut bytes).unwrap();
        assert_eq!(&bytes, b"read view");
        moved.unmap().unwrap();
        assert!(permissions(base + 8192).starts_with("---"));
        peer.unmap().unwrap();
        assert!(permissions(base + 4096).starts_with("---"));
        assert_eq!(pool.stats().unwrap().view_protection_bytes, 4 * 4096);
        for (offset, length) in [(0, 1), (8192, 0), (28672 - 1, 2), (u64::MAX, 1)] {
            assert!(pool.acquire_for_read(offset, length).is_err());
        }
        assert_eq!(pool.stats().unwrap().live_views, 0);
    }

    #[test]
    fn overlap_revokes_only_the_last_view_and_retains_address_space() {
        let pool = pool();
        let base = pool.0.mapping.ptr as usize;
        assert!(permissions(base).starts_with("---"));
        assert!(pool.acquire(0, 4096).is_err());
        assert!(pool.acquire(4097, 4096).is_err());
        assert!(pool.acquire(28672, 4096).is_err());
        assert!(pool.acquire(4096, 0).is_err());
        assert!(pool
            .0
            .mapping
            .protect_range(4096, 4096, FabricMapProtection::ReadWrite)
            .is_err());
        let first = pool.acquire(4096, 12288).unwrap();
        let mut second = pool.acquire(8192, 12288).unwrap();
        let duplicate = pool.acquire(8192, 12288).unwrap();
        assert_eq!(pool.stats().unwrap().protection_calls, 3);
        duplicate.unmap().unwrap();
        first.unmap().unwrap();
        assert!(permissions(base).starts_with("---"));
        assert!(permissions(base + 4096).starts_with("r--"));
        let mut bytes = [0; 9];
        second.read_into(8192, &mut bytes).unwrap();
        assert_eq!(&bytes, b"read view");
        assert!(second.read_into(4096, &mut bytes).is_err());
        assert!(second.read_into(20480 - 4, &mut bytes).is_err());
        second.release().unwrap();
        assert!(second.read_into(8192, &mut bytes).is_err());
        assert!(permissions(base + 4096).starts_with("---"));
        let last = pool.acquire(8192, 4096).unwrap();
        assert_eq!(pool.0.mapping.ptr as usize, base);
        assert_eq!(pool.stats().unwrap().mmap_calls, 1);
        assert_eq!(pool.stats().unwrap().view_munmap_calls, 0);
        assert_eq!(pool.stats().unwrap().live_views, 1);
        drop(pool);
        // The view pins the backing object after the pool handle/file vanish.
        last.read_into(8192, &mut bytes).unwrap();
        assert_eq!(&bytes, b"read view");
        last.unmap().unwrap();
    }

    #[test]
    fn interval_updates_match_page_oracle_without_page_indexing() {
        let pool = pool();
        let mut expected = [0u64; 6];
        let mut held = Vec::new();
        let mut rng = 42u64;
        for _ in 0..1000 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            if !held.is_empty() && rng % 3 == 0 {
                let index = (rng as usize / 3) % held.len();
                let (view, start, end): (FabricReadView, usize, usize) = held.swap_remove(index);
                view.unmap().unwrap();
                for users in &mut expected[start..end] {
                    *users -= 1;
                }
            } else {
                let start = (rng as usize / 3) % expected.len();
                let end = start + 1 + (rng as usize / 17) % (expected.len() - start);
                let view = pool
                    .acquire(4096 + start as u64 * 4096, (end - start) as u64 * 4096)
                    .unwrap();
                held.push((view, start, end));
                for users in &mut expected[start..end] {
                    *users += 1;
                }
            }
            let state = pool.0.state.lock().unwrap();
            let mut actual = [0u64; 6];
            let mut previous = None;
            for (&start, &run) in &state.runs {
                assert!(run.users > 0 && run.end > start);
                if let Some((end, users)) = previous {
                    assert!(end <= start);
                    assert!(
                        end != start || users != run.users,
                        "adjacent runs must coalesce"
                    );
                }
                for users in &mut actual[(start as usize / 4096 - 1)..(run.end as usize / 4096 - 1)]
                {
                    assert_eq!(*users, 0);
                    *users = run.users;
                }
                previous = Some((run.end, run.users));
            }
            assert_eq!(actual, expected);
        }
        drop(held);
        assert!(pool.0.state.lock().unwrap().runs.is_empty());
        let stats = pool.stats().unwrap();
        assert_eq!(stats.live_views, 0);
        assert_eq!(stats.acquired_views, stats.released_views);
    }

    #[test]
    fn releasing_overlapping_views_does_not_interrupt_a_copy() {
        let pool = Arc::new(pool());
        let reader = pool.acquire(8192, 8192).unwrap();
        let start = Arc::new(std::sync::Barrier::new(2));
        let thread_start = start.clone();
        let thread = std::thread::spawn(move || {
            thread_start.wait();
            for _ in 0..10000 {
                let mut bytes = [0; 9];
                reader.read_into(8192, &mut bytes).unwrap();
                assert_eq!(&bytes, b"read view");
            }
            reader
        });
        start.wait();
        for _ in 0..1000 {
            pool.acquire(8192, 4096).unwrap().unmap().unwrap();
        }
        let reader = thread.join().unwrap();
        assert_eq!(pool.stats().unwrap().protection_calls, 2);
        reader.unmap().unwrap();
        assert_eq!(pool.stats().unwrap().protection_calls, 3);
    }

    #[test]
    fn partial_protection_failure_retains_obligations_and_fails_closed() {
        for acquire in [false, true] {
            let pool = pool();
            let first = pool.acquire(4096, 4096).unwrap();
            let peer = pool.acquire(8192, 4096).unwrap();
            let third = pool.acquire(12288, 4096).unwrap();
            // Release with two disjoint zero transitions around a retained
            // middle reader, or acquire across two gaps around that reader.
            let whole = if acquire {
                first.unmap().unwrap();
                third.unmap().unwrap();
                None
            } else {
                let whole = pool.acquire(4096, 12288).unwrap();
                first.unmap().unwrap();
                third.unmap().unwrap();
                Some(whole)
            };
            let before = pool.0.state.lock().unwrap().runs.clone();
            let mut calls = 0;
            let error = pool
                .0
                .change_with(4096, 16384, acquire, |start, end, protection| {
                    calls += 1;
                    if calls == 2 {
                        return Err(failed());
                    }
                    pool.0
                        .mapping
                        .protect_range(start, (end - start) as usize, protection)
                });
            assert!(error.is_err());
            assert_eq!(calls, 2);
            assert_eq!(pool.0.state.lock().unwrap().runs, before);
            assert!(pool.stats().unwrap().failed);
            assert!(pool.acquire(16384, 4096).is_err());
            assert!(peer.read_into(8192, &mut [0; 9]).is_err());
            assert!(peer.unmap().is_err());
            if let Some(whole) = whole {
                assert!(whole.unmap().is_err());
            }
        }
    }
}
