use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ExtentAllocError {
    ZeroLength,
    OutOfBounds,
    Overlap,
    NoSpace,
    InvalidResize,
}

/// Best-fit allocator for a fixed number of equally-sized pages.
///
/// Free runs are indexed both by start page and by `(length, start)` so
/// allocation and adjacent-run coalescing remain logarithmic.
#[derive(Debug)]
pub struct ExtentAllocator {
    total_pages: usize,
    free_pages: usize,
    free_by_start: BTreeMap<usize, usize>,
    free_by_size: BTreeSet<(usize, usize)>,
}

impl ExtentAllocator {
    pub fn new(total_pages: usize) -> Result<Self, ExtentAllocError> {
        if total_pages == 0 {
            return Err(ExtentAllocError::ZeroLength);
        }
        let mut allocator = Self {
            total_pages,
            free_pages: 0,
            free_by_start: BTreeMap::new(),
            free_by_size: BTreeSet::new(),
        };
        allocator.insert_free_run(0, total_pages);
        allocator.free_pages = total_pages;
        Ok(allocator)
    }

    pub fn allocate(&mut self, page_count: usize) -> Result<usize, ExtentAllocError> {
        if page_count == 0 {
            return Err(ExtentAllocError::ZeroLength);
        }
        let (run_len, run_start) = self
            .free_by_size
            .range((page_count, 0)..)
            .next()
            .copied()
            .ok_or(ExtentAllocError::NoSpace)?;

        self.remove_free_run(run_start, run_len);
        if run_len > page_count {
            self.insert_free_run(run_start + page_count, run_len - page_count);
        }
        self.free_pages -= page_count;
        Ok(run_start)
    }

    /// Allocate an exact page count whose first page satisfies a mapping
    /// alignment. Prefix/suffix fragments remain available; callers do not
    /// need to reserve a maximum-sized slot merely to isolate mmap envelopes.
    pub fn allocate_aligned(
        &mut self,
        page_count: usize,
        alignment_pages: usize,
    ) -> Result<usize, ExtentAllocError> {
        if page_count == 0 || alignment_pages == 0 {
            return Err(ExtentAllocError::ZeroLength);
        }
        let mut selected = None;
        for &(run_len, run_start) in self.free_by_size.range((page_count, 0)..) {
            let aligned_start = run_start
                .checked_add(alignment_pages - 1)
                .map(|value| value / alignment_pages * alignment_pages)
                .ok_or(ExtentAllocError::OutOfBounds)?;
            let allocation_end = aligned_start
                .checked_add(page_count)
                .ok_or(ExtentAllocError::OutOfBounds)?;
            if allocation_end <= run_start + run_len {
                selected = Some((run_start, run_len, aligned_start));
                break;
            }
        }
        let (run_start, run_len, aligned_start) = selected.ok_or(ExtentAllocError::NoSpace)?;
        let allocation_end = aligned_start + page_count;
        let run_end = run_start + run_len;
        self.remove_free_run(run_start, run_len);
        if run_start < aligned_start {
            self.insert_free_run(run_start, aligned_start - run_start);
        }
        if allocation_end < run_end {
            self.insert_free_run(allocation_end, run_end - allocation_end);
        }
        self.free_pages -= page_count;
        Ok(aligned_start)
    }

    /// Mark an exact range as allocated while rebuilding state from disk.
    pub fn reserve(
        &mut self,
        start_page: usize,
        page_count: usize,
    ) -> Result<(), ExtentAllocError> {
        let end_page = self.checked_end(start_page, page_count)?;
        let (run_start, run_len) = self
            .free_by_start
            .range(..=start_page)
            .next_back()
            .map(|(&start, &len)| (start, len))
            .ok_or(ExtentAllocError::Overlap)?;
        let run_end = run_start + run_len;
        if start_page < run_start || end_page > run_end {
            return Err(ExtentAllocError::Overlap);
        }

        self.remove_free_run(run_start, run_len);
        if run_start < start_page {
            self.insert_free_run(run_start, start_page - run_start);
        }
        if end_page < run_end {
            self.insert_free_run(end_page, run_end - end_page);
        }
        self.free_pages -= page_count;
        Ok(())
    }

    pub fn release(
        &mut self,
        start_page: usize,
        page_count: usize,
    ) -> Result<(), ExtentAllocError> {
        let end_page = self.checked_end(start_page, page_count)?;
        let predecessor = self
            .free_by_start
            .range(..=start_page)
            .next_back()
            .map(|(&start, &len)| (start, len));
        if let Some((free_start, free_len)) = predecessor {
            if free_start + free_len > start_page {
                return Err(ExtentAllocError::Overlap);
            }
        }
        let successor = self
            .free_by_start
            .range(start_page..)
            .next()
            .map(|(&start, &len)| (start, len));
        if let Some((free_start, _)) = successor {
            if end_page > free_start {
                return Err(ExtentAllocError::Overlap);
            }
        }

        let mut merged_start = start_page;
        let mut merged_end = end_page;
        if let Some((free_start, free_len)) = predecessor {
            if free_start + free_len == start_page {
                self.remove_free_run(free_start, free_len);
                merged_start = free_start;
            }
        }
        if let Some((free_start, free_len)) = successor {
            if end_page == free_start {
                self.remove_free_run(free_start, free_len);
                merged_end = free_start + free_len;
            }
        }
        self.insert_free_run(merged_start, merged_end - merged_start);
        self.free_pages += page_count;
        Ok(())
    }

    pub fn grow_in_place(
        &mut self,
        start_page: usize,
        current_pages: usize,
        new_pages: usize,
    ) -> Result<(), ExtentAllocError> {
        if current_pages == 0 || new_pages < current_pages {
            return Err(ExtentAllocError::InvalidResize);
        }
        self.checked_end(start_page, new_pages)?;
        if new_pages == current_pages {
            return Ok(());
        }
        self.reserve(start_page + current_pages, new_pages - current_pages)
    }

    pub fn free_pages(&self) -> usize {
        self.free_pages
    }

    pub fn largest_free_run(&self) -> usize {
        self.free_by_size
            .iter()
            .next_back()
            .map(|(len, _)| *len)
            .unwrap_or(0)
    }

    fn checked_end(&self, start_page: usize, page_count: usize) -> Result<usize, ExtentAllocError> {
        if page_count == 0 {
            return Err(ExtentAllocError::ZeroLength);
        }
        let end_page = start_page
            .checked_add(page_count)
            .ok_or(ExtentAllocError::OutOfBounds)?;
        if end_page > self.total_pages {
            return Err(ExtentAllocError::OutOfBounds);
        }
        Ok(end_page)
    }

    fn insert_free_run(&mut self, start_page: usize, page_count: usize) {
        debug_assert!(page_count > 0);
        let previous = self.free_by_start.insert(start_page, page_count);
        let inserted = self.free_by_size.insert((page_count, start_page));
        debug_assert!(previous.is_none());
        debug_assert!(inserted);
    }

    fn remove_free_run(&mut self, start_page: usize, page_count: usize) {
        let removed = self.free_by_start.remove(&start_page);
        let removed_size = self.free_by_size.remove(&(page_count, start_page));
        debug_assert_eq!(removed, Some(page_count));
        debug_assert!(removed_size);
    }
}

#[cfg(test)]
mod tests {
    use super::{ExtentAllocError, ExtentAllocator};

    #[test]
    fn allocates_exact_page_counts() {
        let mut allocator = ExtentAllocator::new(16).unwrap();

        assert_eq!(allocator.allocate(3).unwrap(), 0);
        assert_eq!(allocator.allocate(5).unwrap(), 3);
        assert_eq!(allocator.free_pages(), 8);
        assert_eq!(allocator.largest_free_run(), 8);
    }

    #[test]
    fn chooses_the_smallest_sufficient_free_run() {
        let mut allocator = ExtentAllocator::new(32).unwrap();
        let first = allocator.allocate(8).unwrap();
        let middle = allocator.allocate(4).unwrap();
        let tail = allocator.allocate(8).unwrap();

        allocator.release(first, 8).unwrap();
        allocator.release(tail, 8).unwrap();

        assert_eq!(middle, 8);
        assert_eq!(allocator.allocate(7).unwrap(), 0);
    }

    #[test]
    fn coalesces_adjacent_runs_on_release() {
        let mut allocator = ExtentAllocator::new(16).unwrap();
        let first = allocator.allocate(4).unwrap();
        let second = allocator.allocate(4).unwrap();
        let third = allocator.allocate(4).unwrap();

        allocator.release(second, 4).unwrap();
        allocator.release(first, 4).unwrap();
        assert_eq!(allocator.largest_free_run(), 8);

        allocator.release(third, 4).unwrap();
        assert_eq!(allocator.free_pages(), 16);
        assert_eq!(allocator.largest_free_run(), 16);
    }

    #[test]
    fn reserves_exact_recovered_extents_and_rejects_overlap() {
        let mut allocator = ExtentAllocator::new(16).unwrap();

        allocator.reserve(4, 3).unwrap();
        assert_eq!(allocator.free_pages(), 13);
        assert_eq!(allocator.allocate(3).unwrap(), 0);
        assert_eq!(allocator.reserve(5, 2), Err(ExtentAllocError::Overlap));
    }

    #[test]
    fn grows_an_extent_in_place_when_following_pages_are_free() {
        let mut allocator = ExtentAllocator::new(16).unwrap();
        let start = allocator.allocate(1).unwrap();

        allocator.grow_in_place(start, 1, 8).unwrap();

        assert_eq!(start, 0);
        assert_eq!(allocator.free_pages(), 8);
        assert_eq!(allocator.allocate(8).unwrap(), 8);
    }

    #[test]
    fn aligned_allocation_preserves_prefix_and_suffix_fragments() {
        let mut allocator = ExtentAllocator::new(32).unwrap();
        assert_eq!(allocator.allocate(1).unwrap(), 0);
        assert_eq!(allocator.allocate_aligned(4, 8).unwrap(), 8);
        assert_eq!(allocator.free_pages(), 27);
        assert_eq!(allocator.allocate(7).unwrap(), 1);
        assert_eq!(allocator.allocate(20).unwrap(), 12);
    }

    #[test]
    fn reports_invalid_ranges_and_exhaustion_without_panicking() {
        let mut allocator = ExtentAllocator::new(16).unwrap();

        assert_eq!(allocator.allocate(0), Err(ExtentAllocError::ZeroLength));
        assert_eq!(allocator.reserve(15, 2), Err(ExtentAllocError::OutOfBounds));
        assert_eq!(allocator.allocate(16).unwrap(), 0);
        assert_eq!(allocator.allocate(1), Err(ExtentAllocError::NoSpace));
    }
}
