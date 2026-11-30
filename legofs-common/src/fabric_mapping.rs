use std::collections::{BTreeMap, VecDeque};
use std::convert::TryFrom;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::{fence, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard};
use std::time::Instant;

#[cfg(target_arch = "riscv64")]
use core::arch::{asm, global_asm};

use crate::backend::{
    LifecyclePublicationDescriptor, CXL_PUBLICATION_DESCRIPTOR_BYTES, CXL_PUBLICATION_PUBLISHED_BIT,
};
use crate::error::Error;
use crate::fabric::{
    fabric_checksum, CxlBufferRef, FabricCapabilities, FabricDataPath, FabricIoDirection,
    FabricLeaseError, FabricLeaseMode, FabricLeaseRegistry, FabricPathCounters, FabricPathStats,
    FabricSession, FABRIC_PROTOCOL_VERSION,
};

mod read_pool;
pub use read_pool::{FabricReadMappingPool, FabricReadMappingStats, FabricReadView};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum FabricMapAccess {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum FabricMapProtection {
    None,
    ReadOnly,
    ReadWrite,
}

/// Exact mechanism used to close a writer-local durability dependency.
///
/// `RiscvZicbomDax` deliberately names both halves of its contract. Zicbom is
/// only the standard cache-clean mechanism; callers must separately prove
/// that the mapping is persistent device-DAX capacity whose platform contract
/// makes a clean followed by FENCE's ordering sufficient for durability.
/// The ISA, a DAX device node, or a bootstrap flag alone does not prove that
/// platform contract. The simulator's file-flush hook is not a CXL GPF claim.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum FabricLocalPersistMechanism {
    Msync,
    RiscvZicbomDax { block_size: usize },
}

/// One independently mapped range set participating in a writer-host
/// persistence cohort. Every range is relative to its mapping. Callers retain
/// ownership of the sealed mappings until the cohort operation returns.
#[derive(Debug, Clone, Copy)]
pub struct FabricLocalPersistRangeSet<'a> {
    pub mapping: &'a FabricRegionMapping,
    pub ranges: &'a [(u32, u32)],
}

/// Physical work performed for one persistence cohort. This deliberately
/// separates cache-block clean time from the provider drain/order boundary so
/// the filesystem can attribute both without inferring them from syscall wall
/// time.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct FabricLocalPersistCohortStats {
    pub clean_ns: u64,
    pub drain_ns: u64,
    pub drain_count: u64,
}

type PreparedFabricLocalPersistRanges<'a> = Vec<(&'a FabricRegionMapping, Vec<(usize, usize)>)>;

impl FabricLocalPersistMechanism {
    pub fn riscv_zicbom_dax() -> io::Result<Self> {
        riscv_zicbom_block_size().map(|block_size| Self::RiscvZicbomDax { block_size })
    }

    pub fn kind(self) -> &'static str {
        match self {
            Self::Msync => "msync",
            Self::RiscvZicbomDax { .. } => "riscv-zicbom-dax",
        }
    }
}

#[cfg(target_arch = "riscv64")]
#[repr(C)]
struct RiscvHwprobePair {
    key: i64,
    value: u64,
}

#[cfg(target_arch = "riscv64")]
fn riscv_zicbom_block_size() -> io::Result<usize> {
    const RISCV_HWPROBE_SYSCALL: libc::c_long = 258;
    const RISCV_HWPROBE_KEY_IMA_EXT_0: i64 = 4;
    const RISCV_HWPROBE_KEY_ZICBOM_BLOCK_SIZE: i64 = 12;
    const RISCV_HWPROBE_EXT_ZICBOM: u64 = 1_u64 << 55;

    // A null CPU set asks for the intersection across all online CPUs. That
    // is required because this process may migrate after probing.
    let mut pairs = [
        RiscvHwprobePair {
            key: RISCV_HWPROBE_KEY_IMA_EXT_0,
            value: 0,
        },
        RiscvHwprobePair {
            key: RISCV_HWPROBE_KEY_ZICBOM_BLOCK_SIZE,
            value: 0,
        },
    ];
    let rc = unsafe {
        libc::syscall(
            RISCV_HWPROBE_SYSCALL,
            pairs.as_mut_ptr(),
            pairs.len(),
            0usize,
            std::ptr::null::<libc::c_ulong>(),
            0u32,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if pairs[0].key != RISCV_HWPROBE_KEY_IMA_EXT_0
        || pairs[0].value & RISCV_HWPROBE_EXT_ZICBOM == 0
        || pairs[1].key != RISCV_HWPROBE_KEY_ZICBOM_BLOCK_SIZE
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "RISC-V Zicbom is not available on every online CPU",
        ));
    }
    let block_size = usize::try_from(pairs[1].value)
        .ok()
        .filter(|size| *size != 0 && size.is_power_of_two())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "RISC-V Zicbom block size is unavailable or invalid",
            )
        })?;
    Ok(block_size)
}

#[cfg(not(target_arch = "riscv64"))]
fn riscv_zicbom_block_size() -> io::Result<usize> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "RISC-V Zicbom persistence is available only on riscv64",
    ))
}

// cbo.clean uses the standard Zicbom I-type encoding with rs1=a0. Keeping the
// whole range loop in one leaf routine avoids one function call per cache
// block and lets generic rv64 builds retain runtime capability selection.
#[cfg(target_arch = "riscv64")]
global_asm!(
    ".pushsection .text.legofs_riscv_zicbom_clean,\"ax\",@progbits",
    ".balign 4",
    ".hidden legofs_riscv_zicbom_clean_range",
    ".type legofs_riscv_zicbom_clean_range,@function",
    "legofs_riscv_zicbom_clean_range:",
    "1:",
    "bgeu a0, a1, 2f",
    ".4byte 0x0015200f",
    "add a0, a0, a2",
    "j 1b",
    "2:",
    "ret",
    ".size legofs_riscv_zicbom_clean_range, .-legofs_riscv_zicbom_clean_range",
    ".popsection",
);

#[cfg(target_arch = "riscv64")]
extern "C" {
    fn legofs_riscv_zicbom_clean_range(start: usize, end: usize, block_size: usize);
}

#[derive(Debug)]
pub struct FabricRegionMapping {
    ptr: *mut u8,
    base_offset: u64,
    len: usize,
    access: FabricMapAccess,
    retained: Option<Arc<RetainedWriteRegion>>,
}

/// Retains virtual address space, never a fabric lease. Every active view is
/// disjoint and must still be authorized by the caller's current grant.
#[derive(Debug)]
pub struct FabricWriteMappingPool(Arc<RetainedWriteRegion>);

#[derive(Debug)]
struct RetainedWriteRegion {
    mapping: FabricRegionMapping,
    alignment: u64,
    active: Mutex<BTreeMap<u64, u64>>,
}

impl FabricWriteMappingPool {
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
            FabricMapAccess::ReadWrite,
            alignment,
        )?;
        mapping.protect_range(offset, mapping.len, FabricMapProtection::None)?;
        Ok(Self(Arc::new(RetainedWriteRegion {
            mapping,
            alignment,
            active: Mutex::new(BTreeMap::new()),
        })))
    }

    pub fn acquire(&self, offset: u64, length: u64) -> io::Result<FabricRegionMapping> {
        let region = &self.0;
        let len = usize::try_from(length).map_err(|_| invalid_input("view length overflow"))?;
        if len == 0
            || !offset.is_multiple_of(region.alignment)
            || !length.is_multiple_of(region.alignment)
        {
            return Err(invalid_input("unaligned retained write view"));
        }
        let local = region.mapping.checked_local_range(offset, len)?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| invalid_input("view end overflow"))?;
        let mut active = region
            .active
            .lock()
            .map_err(|_| io::Error::from_raw_os_error(libc::EIO))?;
        if active
            .range(..=offset)
            .next_back()
            .is_some_and(|(_, end)| *end > offset)
            || active.range(offset..end).next().is_some()
        {
            return Err(io::Error::from_raw_os_error(libc::EBUSY));
        }
        region
            .mapping
            .protect_range(offset, len, FabricMapProtection::ReadWrite)?;
        active.insert(offset, end);
        Ok(FabricRegionMapping {
            ptr: unsafe { region.mapping.ptr.add(local) },
            base_offset: offset,
            len,
            access: FabricMapAccess::ReadWrite,
            retained: Some(region.clone()),
        })
    }
}

// Access is safe only while callers obey the fabric lease protocol. The
// mapping itself enforces the negotiated byte range and local write policy.
unsafe impl Send for FabricRegionMapping {}
unsafe impl Sync for FabricRegionMapping {}

impl FabricRegionMapping {
    /// Verify that a higher-level lease still names this exact mmap envelope.
    /// This is intentionally a predicate over fixed mapping identity, not a
    /// remapping operation.
    pub fn validate_envelope(
        &self,
        base_offset: u64,
        length: u64,
        access: FabricMapAccess,
    ) -> io::Result<()> {
        if self.base_offset != base_offset
            || u64::try_from(self.len).ok() != Some(length)
            || self.access != access
        {
            return Err(invalid_input("fabric mapping envelope mismatch"));
        }
        Ok(())
    }

    pub fn open(
        path: impl AsRef<Path>,
        base_offset: u64,
        length: u64,
        access: FabricMapAccess,
    ) -> io::Result<Self> {
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(invalid_input("unable to determine system page size"));
        }
        let mut options = OpenOptions::new();
        options.read(true);
        if access == FabricMapAccess::ReadWrite {
            options.write(true);
        }
        let file = options.open(path)?;
        Self::open_file_with_alignment(&file, base_offset, length, access, page_size as u64, false)
    }

    pub fn open_aligned(
        path: impl AsRef<Path>,
        base_offset: u64,
        length: u64,
        access: FabricMapAccess,
        required_alignment: u64,
    ) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.read(true);
        if access == FabricMapAccess::ReadWrite {
            options.write(true);
        }
        let file = options.open(path)?;
        Self::open_file_aligned(&file, base_offset, length, access, required_alignment)
    }

    pub fn open_file_aligned(
        file: &File,
        base_offset: u64,
        length: u64,
        access: FabricMapAccess,
        required_alignment: u64,
    ) -> io::Result<Self> {
        Self::open_file_with_alignment(file, base_offset, length, access, required_alignment, true)
    }

    fn open_file_with_alignment(
        file: &File,
        base_offset: u64,
        length: u64,
        access: FabricMapAccess,
        required_alignment: u64,
        require_length_alignment: bool,
    ) -> io::Result<Self> {
        if length == 0 || base_offset.checked_add(length).is_none() {
            return Err(invalid_input("invalid fabric mapping range"));
        }

        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(invalid_input("unable to determine system page size"));
        }
        let page_size = page_size as u64;
        if required_alignment == 0
            || !required_alignment.is_power_of_two()
            || !required_alignment.is_multiple_of(page_size)
        {
            return Err(invalid_input(
                "fabric mapping alignment is not a power-of-two page multiple",
            ));
        }
        if !base_offset.is_multiple_of(required_alignment)
            || (require_length_alignment && !length.is_multiple_of(required_alignment))
        {
            return Err(invalid_input(
                "fabric mapping offset or length does not satisfy the required alignment",
            ));
        }
        let len = usize::try_from(length)
            .map_err(|_| invalid_input("fabric mapping length does not fit usize"))?;
        let mmap_offset = libc::off_t::try_from(base_offset)
            .map_err(|_| invalid_input("fabric mapping offset does not fit off_t"))?;

        let metadata = file.metadata()?;
        if metadata.is_file() && base_offset + length > metadata.len() {
            return Err(invalid_input("fabric mapping exceeds the backing file"));
        }

        let protection = match access {
            FabricMapAccess::ReadOnly => libc::PROT_READ,
            FabricMapAccess::ReadWrite => libc::PROT_READ | libc::PROT_WRITE,
        };
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                protection,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                mmap_offset,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        Ok(Self {
            ptr: ptr as *mut u8,
            base_offset,
            len,
            access,
            retained: None,
        })
    }

    pub fn unmap(mut self) -> io::Result<()> {
        self.unmap_inner()
    }

    pub fn read(&self, absolute_offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut output = vec![0u8; length];
        self.read_into(absolute_offset, &mut output)?;
        Ok(output)
    }

    pub fn read_into(&self, absolute_offset: u64, output: &mut [u8]) -> io::Result<()> {
        let local_offset = self.checked_local_range(absolute_offset, output.len())?;
        fence(Ordering::Acquire);
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.ptr.add(local_offset),
                output.as_mut_ptr(),
                output.len(),
            );
        }
        Ok(())
    }

    /// Atomically sample one v5 lifecycle publication record. A bounded retry
    /// turns a server crash in the middle of a sequence-counter update into a
    /// cache miss/error instead of an unbounded client spin.
    pub fn read_lifecycle_publication_descriptor(
        &self,
        absolute_offset: u64,
    ) -> io::Result<LifecyclePublicationDescriptor> {
        let local_offset =
            self.checked_local_range(absolute_offset, CXL_PUBLICATION_DESCRIPTOR_BYTES)?;
        let base = unsafe { self.ptr.add(local_offset) };
        if !(base as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()) {
            return Err(invalid_input(
                "publication descriptor is not atomically aligned",
            ));
        }
        let words = base.cast::<AtomicU64>();
        for _ in 0..128 {
            let first = unsafe { &*words }.load(Ordering::Acquire);
            if first & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let server_epoch = unsafe { &*words.add(1) }.load(Ordering::Relaxed);
            let file_id = unsafe { &*words.add(2) }.load(Ordering::Relaxed);
            let range_start = unsafe { &*words.add(3) }.load(Ordering::Relaxed);
            let extent_generation = unsafe { &*words.add(4) }.load(Ordering::Relaxed);
            let layout_epoch = unsafe { &*words.add(5) }.load(Ordering::Relaxed);
            let packed = unsafe { &*words.add(6) }.load(Ordering::Relaxed);
            let extent_id = unsafe { &*words.add(7) }.load(Ordering::Relaxed);
            let second = unsafe { &*words }.load(Ordering::Acquire);
            if first == second && second & 1 == 0 {
                return Ok(LifecyclePublicationDescriptor {
                    server_epoch,
                    file_id,
                    range_start,
                    range_length: packed as u32,
                    published: packed & CXL_PUBLICATION_PUBLISHED_BIT != 0,
                    extent_id,
                    extent_generation,
                    layout_epoch,
                });
            }
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "publication descriptor remained unstable",
        ))
    }

    pub fn write(&self, absolute_offset: u64, data: &[u8]) -> io::Result<()> {
        if self.access != FabricMapAccess::ReadWrite {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "fabric mapping is read-only",
            ));
        }
        let local_offset = self.checked_local_range(absolute_offset, data.len())?;
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(local_offset), data.len());
        }
        fence(Ordering::Release);
        Ok(())
    }

    /// Loads one naturally aligned shared-region word. The caller selects the
    /// ordering required by the software ABI; this operation is transient and
    /// deliberately does not imply a persistence boundary.
    pub fn load_u64(&self, absolute_offset: u64, ordering: Ordering) -> io::Result<u64> {
        let word = self.checked_atomic_u64(absolute_offset, false)?;
        Ok(word.load(ordering))
    }

    /// Stores one naturally aligned shared-region word without persisting it.
    pub fn store_u64(
        &self,
        absolute_offset: u64,
        value: u64,
        ordering: Ordering,
    ) -> io::Result<()> {
        let word = self.checked_atomic_u64(absolute_offset, true)?;
        word.store(value, ordering);
        Ok(())
    }

    /// Performs a naturally aligned compare-exchange in the shared region.
    /// The nested result preserves the observed value on an ordinary CAS
    /// miss, while the outer result reports mapping/alignment failures.
    pub fn compare_exchange_u64(
        &self,
        absolute_offset: u64,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> io::Result<Result<u64, u64>> {
        let word = self.checked_atomic_u64(absolute_offset, true)?;
        Ok(word.compare_exchange(current, new, success, failure))
    }

    fn checked_atomic_u64(
        &self,
        absolute_offset: u64,
        require_write: bool,
    ) -> io::Result<&AtomicU64> {
        if require_write && self.access != FabricMapAccess::ReadWrite {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "fabric atomic access requires a writable mapping",
            ));
        }
        let local_offset =
            self.checked_local_range(absolute_offset, std::mem::size_of::<AtomicU64>())?;
        let pointer = unsafe { self.ptr.add(local_offset) }.cast::<AtomicU64>();
        if !(pointer as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()) {
            return Err(invalid_input(
                "fabric atomic access is not naturally aligned",
            ));
        }
        Ok(unsafe { &*pointer })
    }

    /// Initialize an owner-private direct range without allocating a zero
    /// payload in the caller. Publication remains a separate lifecycle step.
    pub fn zero(&self, absolute_offset: u64, length: usize) -> io::Result<()> {
        if self.access != FabricMapAccess::ReadWrite {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "fabric mapping is not writable",
            ));
        }
        if length == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fabric zero length must be non-zero",
            ));
        }
        let local_offset = self.checked_local_range(absolute_offset, length)?;
        unsafe {
            std::ptr::write_bytes(self.ptr.add(local_offset), 0, length);
        }
        fence(Ordering::Release);
        Ok(())
    }

    /// Change access to an exact page-aligned subrange without replacing the
    /// surrounding mapping. Packed lifecycle segments use this to keep every
    /// ungranted cell `PROT_NONE` while amortizing one mmap across hundreds of
    /// 4 KiB candidates.
    pub fn protect_range(
        &self,
        absolute_offset: u64,
        length: usize,
        protection: FabricMapProtection,
    ) -> io::Result<()> {
        if length == 0
            || (self.access == FabricMapAccess::ReadOnly
                && protection == FabricMapProtection::ReadWrite)
        {
            return Err(invalid_input("invalid fabric protection range"));
        }
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(invalid_input("unable to determine system page size"));
        }
        let page_size = page_size as usize;
        let local_offset = self.checked_local_range(absolute_offset, length)?;
        if !local_offset.is_multiple_of(page_size) || !length.is_multiple_of(page_size) {
            return Err(invalid_input("fabric protection range is not page aligned"));
        }
        let flags = match protection {
            FabricMapProtection::None => libc::PROT_NONE,
            FabricMapProtection::ReadOnly => libc::PROT_READ,
            FabricMapProtection::ReadWrite => libc::PROT_READ | libc::PROT_WRITE,
        };
        let rc = unsafe {
            libc::mprotect(
                self.ptr.add(local_offset).cast::<libc::c_void>(),
                length,
                flags,
            )
        };
        if rc == 0 {
            fence(Ordering::SeqCst);
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// Persist locally modified byte intervals before relinquishing a direct
    /// write lease. Intervals are mapping-relative; page expansion is needed
    /// by msync but does not change filesystem visibility. The device's DAX
    /// flush path supplies the final persistence-domain fence.
    pub fn persist_local_ranges(&self, ranges: &[(u32, u32)]) -> io::Result<()> {
        self.persist_local_ranges_with(ranges, FabricLocalPersistMechanism::Msync)
    }

    pub fn persist_local_ranges_with(
        &self,
        ranges: &[(u32, u32)],
        mechanism: FabricLocalPersistMechanism,
    ) -> io::Result<()> {
        persist_local_range_sets_with(
            &[FabricLocalPersistRangeSet {
                mapping: self,
                ranges,
            }],
            mechanism,
        )
        .map(|_| ())
    }

    /// Persist absolute byte ranges within this statically mapped CXL
    /// envelope. This is used by control/catalog journals whose offsets are
    /// fixed by the serving ABI and may not fit the client data-path's u32
    /// relative-range representation.
    pub fn persist_absolute_ranges(&self, ranges: &[(u64, u64)]) -> io::Result<()> {
        if self.access != FabricMapAccess::ReadWrite || ranges.is_empty() {
            return Err(invalid_input("invalid fabric persistence ranges"));
        }
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(invalid_input("unable to determine system page size"));
        }
        let merged = self.expanded_local_ranges(ranges, page_size as usize)?;
        fence(Ordering::Release);
        for (start, end) in merged {
            let rc = unsafe {
                libc::msync(
                    self.ptr.add(start) as *mut libc::c_void,
                    end - start,
                    libc::MS_SYNC,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        fence(Ordering::SeqCst);
        Ok(())
    }

    fn expanded_local_ranges(
        &self,
        ranges: &[(u64, u64)],
        alignment: usize,
    ) -> io::Result<Vec<(usize, usize)>> {
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(invalid_input("invalid fabric persistence alignment"));
        }
        let mut expanded = Vec::with_capacity(ranges.len());
        for &(absolute_offset, length) in ranges {
            let length = usize::try_from(length)
                .map_err(|_| invalid_input("fabric persistence length exceeds native size"))?;
            let start = self.checked_local_range(absolute_offset, length)?;
            let end = start
                .checked_add(length)
                .filter(|end| length != 0 && *end <= self.len)
                .ok_or_else(|| invalid_input("fabric persistence range exceeds mapping"))?;
            let aligned_start = start / alignment * alignment;
            let aligned_end = end
                .checked_add(alignment - 1)
                .ok_or_else(|| invalid_input("fabric persistence range overflows"))?
                / alignment
                * alignment;
            expanded.push((aligned_start, aligned_end.min(self.len)));
        }
        expanded.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(expanded.len());
        for (start, end) in expanded {
            if let Some((_, previous_end)) = merged.last_mut() {
                if start <= *previous_end {
                    *previous_end = (*previous_end).max(end);
                    continue;
                }
            }
            merged.push((start, end));
        }
        Ok(merged)
    }

    /// Persist the complete mapped envelope with one device durability
    /// boundary. Callers use this for a physically contiguous batch of
    /// owner-private candidates so page writeback is not followed by one
    /// persistence fence per logical range.
    pub fn persist_all(&self) -> io::Result<()> {
        if self.access != FabricMapAccess::ReadWrite || self.len == 0 {
            return Err(invalid_input("invalid fabric persistence mapping"));
        }
        fence(Ordering::Release);
        let rc = unsafe { libc::msync(self.ptr as *mut libc::c_void, self.len, libc::MS_SYNC) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        fence(Ordering::SeqCst);
        Ok(())
    }

    fn checked_local_range(&self, absolute_offset: u64, length: usize) -> io::Result<usize> {
        let local_offset = absolute_offset
            .checked_sub(self.base_offset)
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(|| invalid_input("fabric access precedes the mapped range"))?;
        let end = local_offset
            .checked_add(length)
            .ok_or_else(|| invalid_input("fabric access range overflows"))?;
        if end > self.len {
            return Err(invalid_input("fabric access exceeds the mapped range"));
        }
        Ok(local_offset)
    }

    fn unmap_inner(&mut self) -> io::Result<()> {
        if self.ptr.is_null() || self.len == 0 {
            return Ok(());
        }
        if let Some(region) = self.retained.as_ref() {
            let mut active = region
                .active
                .lock()
                .map_err(|_| io::Error::from_raw_os_error(libc::EIO))?;
            // Keep the reservation on failure: another grant must never obtain
            // a range whose previous writer could still access it.
            region
                .mapping
                .protect_range(self.base_offset, self.len, FabricMapProtection::None)?;
            active.remove(&self.base_offset);
            drop(active);
            self.retained = None;
            self.ptr = std::ptr::null_mut();
            self.len = 0;
            return Ok(());
        }
        let rc = unsafe { libc::munmap(self.ptr as *mut libc::c_void, self.len) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        self.ptr = std::ptr::null_mut();
        self.len = 0;
        Ok(())
    }
}

/// Persist several sealed mappings in one provider cohort.
///
/// Validation of every mapping and byte range completes before the first
/// cache-block clean. For the RISC-V Zicbom DAX profile, all selected blocks
/// are cleaned and exactly one `fence ow, ow` closes the provider operation.
/// The matching platform/provider contract, established during session setup,
/// supplies the persistence-domain meaning of that standard ordering boundary.
/// `msync(MS_SYNC)` cannot express one drain across unrelated VMAs, so that
/// compatibility profile retains one synchronous call per merged interval.
pub fn persist_local_range_sets_with(
    range_sets: &[FabricLocalPersistRangeSet<'_>],
    mechanism: FabricLocalPersistMechanism,
) -> io::Result<FabricLocalPersistCohortStats> {
    let prepared = prepare_local_range_sets(range_sets, persist_alignment(mechanism)?)?;

    match mechanism {
        FabricLocalPersistMechanism::Msync => {
            let drain_started = Instant::now();
            let mut drain_count = 0u64;
            fence(Ordering::Release);
            for (mapping, ranges) in prepared {
                for (start, end) in ranges {
                    let rc = unsafe {
                        libc::msync(
                            mapping.ptr.add(start) as *mut libc::c_void,
                            end - start,
                            libc::MS_SYNC,
                        )
                    };
                    if rc != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    drain_count = drain_count
                        .checked_add(1)
                        .ok_or_else(|| invalid_input("persistence drain count overflows"))?;
                }
            }
            fence(Ordering::SeqCst);
            Ok(FabricLocalPersistCohortStats {
                clean_ns: 0,
                drain_ns: elapsed_ns(drain_started),
                drain_count,
            })
        }
        FabricLocalPersistMechanism::RiscvZicbomDax { block_size } => {
            let clean_ns = clean_prepared_zicbom_ranges(prepared, block_size)?;
            let drained = drain_local_persistence_with(mechanism)?;
            Ok(FabricLocalPersistCohortStats {
                clean_ns,
                ..drained
            })
        }
    }
}

/// Clean every cache block in a validated immutable cohort without claiming
/// persistence. The caller must retain all mappings and reject publication of
/// durability receipts until a later `drain_local_persistence_with` succeeds
/// on the same host/initiator ordering domain.
///
/// `msync(MS_SYNC)` combines writeback and its completion boundary, so it has
/// no truthful split-clean operation and is rejected here.
pub fn clean_local_range_sets_with(
    range_sets: &[FabricLocalPersistRangeSet<'_>],
    mechanism: FabricLocalPersistMechanism,
) -> io::Result<FabricLocalPersistCohortStats> {
    let FabricLocalPersistMechanism::RiscvZicbomDax { block_size } = mechanism else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "msync persistence cannot be split into clean and drain",
        ));
    };
    let prepared = prepare_local_range_sets(range_sets, persist_alignment(mechanism)?)?;
    Ok(FabricLocalPersistCohortStats {
        clean_ns: clean_prepared_zicbom_ranges(prepared, block_size)?,
        drain_ns: 0,
        drain_count: 0,
    })
}

/// Split clean with a scheduling checkpoint after every cache block. The
/// caller must pin the thread before entry and retain that affinity until
/// its later drain. A checkpoint may yield but never closes durability.
/// Range validation/coalescing happens once, not once per scheduling quantum.
pub fn clean_local_range_sets_with_checkpoint(
    range_sets: &[FabricLocalPersistRangeSet<'_>],
    mechanism: FabricLocalPersistMechanism,
    mut checkpoint: impl FnMut(),
) -> io::Result<FabricLocalPersistCohortStats> {
    let FabricLocalPersistMechanism::RiscvZicbomDax { block_size } = mechanism else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "msync persistence cannot be split into clean and drain",
        ));
    };
    let prepared = prepare_local_range_sets(range_sets, persist_alignment(mechanism)?)?;
    #[cfg(target_arch = "riscv64")]
    {
        let started = Instant::now();
        for (mapping, ranges) in prepared {
            for (start, end) in ranges {
                for offset in (start..end).step_by(block_size) {
                    // Generic rv64 objects retain runtime Zicbom capability
                    // checks; a0 is the explicit rs1 of standard cbo.clean.
                    let address = unsafe { mapping.ptr.add(offset) };
                    unsafe { asm!(".4byte 0x0015200f", in("a0") address, options(nostack)) };
                    checkpoint();
                }
            }
        }
        Ok(FabricLocalPersistCohortStats {
            clean_ns: elapsed_ns(started),
            drain_ns: 0,
            drain_count: 0,
        })
    }
    #[cfg(not(target_arch = "riscv64"))]
    {
        let _ = (prepared, block_size, &mut checkpoint);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "RISC-V Zicbom persistence is available only on riscv64",
        ))
    }
}

/// Close every cache-block clean previously issued by this host-local worker.
/// This is deliberately range-free: the standard RISC-V ordering boundary
/// orders the worker's preceding W/O-class operations (selected by the PMA).
/// Durability additionally requires a separately established provider contract;
/// this instruction and bootstrap metadata do not establish that contract.
/// It is neither a cross-initiator fence nor a timeout proof.
pub fn drain_local_persistence_with(
    mechanism: FabricLocalPersistMechanism,
) -> io::Result<FabricLocalPersistCohortStats> {
    match mechanism {
        FabricLocalPersistMechanism::Msync => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "msync persistence has no independent drain operation",
        )),
        FabricLocalPersistMechanism::RiscvZicbomDax { block_size }
            if block_size != 0 && block_size.is_power_of_two() =>
        {
            #[cfg(target_arch = "riscv64")]
            {
                let drain_started = Instant::now();
                // Zicbom classifies cbo.clean as W or O according to the
                // physical memory attributes. Cover both classes; this
                // ordering instruction alone does not prove persistence.
                unsafe { asm!("fence ow, ow", options(nostack)) };
                Ok(FabricLocalPersistCohortStats {
                    clean_ns: 0,
                    drain_ns: elapsed_ns(drain_started),
                    drain_count: 1,
                })
            }
            #[cfg(not(target_arch = "riscv64"))]
            {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "RISC-V Zicbom persistence is available only on riscv64",
                ))
            }
        }
        FabricLocalPersistMechanism::RiscvZicbomDax { .. } => {
            Err(invalid_input("invalid Zicbom block size"))
        }
    }
}

fn persist_alignment(mechanism: FabricLocalPersistMechanism) -> io::Result<usize> {
    match mechanism {
        FabricLocalPersistMechanism::Msync => {
            let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if page_size <= 0 {
                return Err(invalid_input("unable to determine system page size"));
            }
            Ok(page_size as usize)
        }
        FabricLocalPersistMechanism::RiscvZicbomDax { block_size }
            if block_size != 0 && block_size.is_power_of_two() =>
        {
            Ok(block_size)
        }
        FabricLocalPersistMechanism::RiscvZicbomDax { .. } => {
            Err(invalid_input("invalid Zicbom block size"))
        }
    }
}

fn prepare_local_range_sets<'mapping>(
    range_sets: &[FabricLocalPersistRangeSet<'mapping>],
    alignment: usize,
) -> io::Result<PreparedFabricLocalPersistRanges<'mapping>> {
    if range_sets.is_empty() {
        return Err(invalid_input("empty fabric persistence cohort"));
    }
    // Validate the complete cohort before issuing its first cache operation.
    // A bad later range therefore cannot leave an earlier member ambiguous.
    let mut prepared = Vec::with_capacity(range_sets.len());
    for range_set in range_sets {
        if range_set.mapping.access != FabricMapAccess::ReadWrite || range_set.ranges.is_empty() {
            return Err(invalid_input("invalid fabric persistence ranges"));
        }
        let absolute = range_set
            .ranges
            .iter()
            .map(|&(offset, length)| {
                range_set
                    .mapping
                    .base_offset
                    .checked_add(u64::from(offset))
                    .map(|offset| (offset, u64::from(length)))
                    .ok_or_else(|| invalid_input("fabric persistence range overflows"))
            })
            .collect::<io::Result<Vec<_>>>()?;
        prepared.push((
            range_set.mapping,
            range_set
                .mapping
                .expanded_local_ranges(&absolute, alignment)?,
        ));
    }
    Ok(prepared)
}

fn clean_prepared_zicbom_ranges(
    prepared: PreparedFabricLocalPersistRanges<'_>,
    block_size: usize,
) -> io::Result<u64> {
    #[cfg(target_arch = "riscv64")]
    {
        let clean_started = Instant::now();
        for (mapping, ranges) in prepared {
            for (start, end) in ranges {
                let start = unsafe { mapping.ptr.add(start) } as usize;
                let end = unsafe { mapping.ptr.add(end) } as usize;
                unsafe { legofs_riscv_zicbom_clean_range(start, end, block_size) };
            }
        }
        Ok(elapsed_ns(clean_started))
    }
    #[cfg(not(target_arch = "riscv64"))]
    {
        let _ = (prepared, block_size);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "RISC-V Zicbom persistence is available only on riscv64",
        ))
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

impl Drop for FabricRegionMapping {
    fn drop(&mut self) {
        let _ = self.unmap_inner();
    }
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[derive(Debug, thiserror::Error)]
pub enum FabricTransferError {
    #[error("invalid staged fabric session")]
    InvalidSession,
    #[error("staged fabric mapping failed: {0}")]
    Mapping(#[source] io::Error),
    #[error("staged fabric lease failed: {0}")]
    Lease(#[from] FabricLeaseError),
    #[error("staged fabric payload checksum mismatch")]
    ChecksumMismatch,
    #[error("staged fabric backend returned a short write")]
    ShortWrite,
    #[error("staged fabric backend failed: {0}")]
    Backend(Error),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum CompletedTransferKind {
    ClientWrite,
    ServerRead,
}

#[derive(Debug, Clone, Copy)]
struct CompletedTransfer {
    kind: CompletedTransferKind,
    reference: CxlBufferRef,
    result: usize,
}

/// Server-side authority for one negotiated staging session.
///
/// Client-produced bytes are copied into private memory and checksummed before
/// the backend callback runs. The client and server partitions are mapped
/// separately so the server cannot accidentally write through its view of the
/// client-owned range.
#[derive(Debug)]
pub struct FabricStagingServer {
    client_mapping: FabricRegionMapping,
    server_mapping: FabricRegionMapping,
    client_leases: FabricLeaseRegistry,
    server_leases: FabricLeaseRegistry,
    completed: Mutex<VecDeque<CompletedTransfer>>,
    completion_capacity: usize,
    lifecycle_closed: RwLock<bool>,
    stats: FabricPathCounters,
}

impl FabricStagingServer {
    pub fn open(
        path: impl AsRef<Path>,
        session: &FabricSession,
    ) -> Result<Self, FabricTransferError> {
        let region_id = session
            .selected_region
            .ok_or(FabricTransferError::InvalidSession)?;
        let client_partition = session
            .client_partition
            .ok_or(FabricTransferError::InvalidSession)?;
        let server_partition = session
            .server_partition
            .ok_or(FabricTransferError::InvalidSession)?;
        if session.protocol_version != FABRIC_PROTOCOL_VERSION
            || !session.capabilities.contains(FabricCapabilities::STAGED_IO)
            || session.staging_slot_size == 0
            || client_partition.region_id != region_id
            || server_partition.region_id != region_id
            || client_partition.owner != session.client_owner
            || server_partition.owner != session.server_owner
            || !partition_within_region(client_partition, session.region_size)
            || !partition_within_region(server_partition, session.region_size)
            || partitions_overlap(client_partition, server_partition)
        {
            return Err(FabricTransferError::InvalidSession);
        }

        let client_mapping = FabricRegionMapping::open(
            &path,
            client_partition.offset,
            client_partition.length,
            FabricMapAccess::ReadOnly,
        )
        .map_err(FabricTransferError::Mapping)?;
        let server_mapping = FabricRegionMapping::open(
            path,
            server_partition.offset,
            server_partition.length,
            FabricMapAccess::ReadWrite,
        )
        .map_err(FabricTransferError::Mapping)?;
        let client_leases = FabricLeaseRegistry::new(
            client_partition,
            session.lease_epoch,
            session.staging_slot_size,
        )?;
        let server_leases = FabricLeaseRegistry::new(
            server_partition,
            session.lease_epoch,
            session.staging_slot_size,
        )?;
        let completion_capacity = usize::try_from(
            client_partition.length / session.staging_slot_size
                + server_partition.length / session.staging_slot_size,
        )
        .map_err(|_| FabricTransferError::InvalidSession)?
        .max(1);

        Ok(Self {
            client_mapping,
            server_mapping,
            client_leases,
            server_leases,
            completed: Mutex::new(VecDeque::new()),
            completion_capacity,
            lifecycle_closed: RwLock::new(false),
            stats: FabricPathCounters::default(),
        })
    }

    pub fn reserve_client_write(&self, length: u32) -> Result<CxlBufferRef, FabricTransferError> {
        let _lifecycle = self.ensure_open()?;
        let reference = self.lease(self.client_leases.grant(
            self.client_leases_owner(),
            FabricLeaseMode::Write,
            length,
        ))?;
        self.lease(self.client_leases.mark_producing(&reference))?;
        Ok(reference)
    }

    pub fn reserve_client_writes(
        &self,
        lengths: &[u32],
    ) -> Result<Vec<CxlBufferRef>, FabricTransferError> {
        let _lifecycle = self.ensure_open()?;
        let references = self.lease(self.client_leases.grant_batch(
            self.client_leases_owner(),
            FabricLeaseMode::Write,
            lengths,
        ))?;
        for reference in &references {
            if let Err(error) = self.lease(self.client_leases.mark_producing(reference)) {
                for granted in &references {
                    self.quarantine_best_effort(granted);
                }
                return Err(error);
            }
        }
        Ok(references)
    }

    pub fn commit_client_write<F>(
        &self,
        reference: &CxlBufferRef,
        commit: F,
    ) -> Result<usize, FabricTransferError>
    where
        F: FnOnce(&[u8]) -> Result<usize, Error>,
    {
        let _lifecycle = self.ensure_open()?;
        if let Some(result) = self.completed_result(CompletedTransferKind::ClientWrite, reference) {
            return Ok(result);
        }

        let ready = self.lease(self.client_leases.mark_ready(reference, reference.checksum))?;
        self.lease(self.client_leases.begin_consume(&ready))?;
        let private_copy = match self
            .client_mapping
            .read(ready.offset, ready.length as usize)
        {
            Ok(bytes) => bytes,
            Err(error) => {
                self.quarantine_best_effort(&ready);
                return Err(FabricTransferError::Mapping(error));
            }
        };
        if fabric_checksum(&private_copy) != ready.checksum {
            self.stats.record_checksum_failure();
            self.quarantine_best_effort(&ready);
            return Err(FabricTransferError::ChecksumMismatch);
        }

        let written = match commit(&private_copy) {
            Ok(written) if written == private_copy.len() => written,
            Ok(_) => {
                self.quarantine_best_effort(&ready);
                return Err(FabricTransferError::ShortWrite);
            }
            Err(error) => {
                self.quarantine_best_effort(&ready);
                return Err(FabricTransferError::Backend(error));
            }
        };
        if let Err(error) = self.lease(self.client_leases.complete(&ready)) {
            self.quarantine_best_effort(&ready);
            return Err(error);
        }
        self.stats
            .record_data(FabricDataPath::Staged, FabricIoDirection::Write, written);
        self.record_completed(CompletedTransferKind::ClientWrite, ready, written);
        Ok(written)
    }

    pub fn stage_server_read(&self, data: &[u8]) -> Result<CxlBufferRef, FabricTransferError> {
        let _lifecycle = self.ensure_open()?;
        let length = match u32::try_from(data.len()) {
            Ok(length) => length,
            Err(_) => return Err(self.lease_error(FabricLeaseError::Bounds)),
        };
        let reference = self.lease(self.server_leases.grant(
            self.server_leases_owner(),
            FabricLeaseMode::Read,
            length,
        ))?;
        self.lease(self.server_leases.mark_producing(&reference))?;
        if let Err(error) = self.server_mapping.write(reference.offset, data) {
            self.quarantine_best_effort(&reference);
            return Err(FabricTransferError::Mapping(error));
        }
        match self.lease(
            self.server_leases
                .mark_ready(&reference, fabric_checksum(data)),
        ) {
            Ok(ready) => {
                self.stats
                    .record_data(FabricDataPath::Staged, FabricIoDirection::Read, data.len());
                Ok(ready)
            }
            Err(error) => {
                self.quarantine_best_effort(&reference);
                Err(error)
            }
        }
    }

    pub fn release_server_read(&self, reference: &CxlBufferRef) -> Result<(), FabricTransferError> {
        let _lifecycle = self.ensure_open()?;
        if self
            .completed_result(CompletedTransferKind::ServerRead, reference)
            .is_some()
        {
            return Ok(());
        }
        self.lease(self.server_leases.begin_consume(reference))?;
        self.lease(self.server_leases.complete(reference))?;
        self.record_completed(CompletedTransferKind::ServerRead, *reference, 0);
        Ok(())
    }

    pub fn quarantine(&self, reference: &CxlBufferRef) -> Result<(), FabricTransferError> {
        let _lifecycle = self.ensure_open()?;
        self.quarantine_unlocked(reference)
    }

    fn quarantine_unlocked(&self, reference: &CxlBufferRef) -> Result<(), FabricTransferError> {
        if reference.owner == self.client_leases_owner() {
            self.lease(self.client_leases.quarantine(reference))?;
        } else if reference.owner == self.server_leases_owner() {
            self.lease(self.server_leases.quarantine(reference))?;
        } else {
            return Err(self.lease_error(FabricLeaseError::OwnerMismatch));
        }
        self.stats.record_quarantine(1);
        Ok(())
    }

    /// Quarantines every active lease when the owning connection ends. The
    /// slots remain unavailable until a separate external mapping fence.
    pub fn quarantine_all(&self) -> Result<usize, FabricTransferError> {
        let mut closed = self
            .lifecycle_closed
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *closed {
            return Ok(0);
        }
        *closed = true;

        let client = self.lease(
            self.client_leases
                .quarantine_owner(self.client_leases_owner(), self.client_leases.lease_epoch()),
        )?;
        let server = self.lease(
            self.server_leases
                .quarantine_owner(self.server_leases_owner(), self.server_leases.lease_epoch()),
        )?;
        let count = client.saturating_add(server);
        self.stats.record_quarantine(count);
        self.stats.record_owner_teardown();
        Ok(count)
    }

    pub fn active_leases(&self) -> usize {
        self.client_leases.active_leases() + self.server_leases.active_leases()
    }

    pub fn quarantined_slots(&self) -> usize {
        self.client_leases.quarantined_slots() + self.server_leases.quarantined_slots()
    }

    pub fn stats(&self) -> FabricPathStats {
        self.stats
            .snapshot(self.active_leases(), self.quarantined_slots())
    }

    fn client_leases_owner(&self) -> u64 {
        self.client_leases.partition_owner()
    }

    fn server_leases_owner(&self) -> u64 {
        self.server_leases.partition_owner()
    }

    fn completed_result(
        &self,
        kind: CompletedTransferKind,
        reference: &CxlBufferRef,
    ) -> Option<usize> {
        let completed = self
            .completed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        completed
            .iter()
            .find(|entry| entry.kind == kind && entry.reference == *reference)
            .map(|entry| entry.result)
    }

    fn record_completed(
        &self,
        kind: CompletedTransferKind,
        reference: CxlBufferRef,
        result: usize,
    ) {
        let mut completed = self
            .completed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if completed.len() == self.completion_capacity {
            completed.pop_front();
        }
        completed.push_back(CompletedTransfer {
            kind,
            reference,
            result,
        });
    }

    fn quarantine_best_effort(&self, reference: &CxlBufferRef) {
        let _ = self.quarantine_unlocked(reference);
    }

    fn ensure_open(&self) -> Result<RwLockReadGuard<'_, bool>, FabricTransferError> {
        let lifecycle = self
            .lifecycle_closed
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *lifecycle {
            return Err(FabricTransferError::InvalidSession);
        }
        Ok(lifecycle)
    }

    fn lease<T>(&self, result: Result<T, FabricLeaseError>) -> Result<T, FabricTransferError> {
        result.map_err(|error| self.lease_error(error))
    }

    fn lease_error(&self, error: FabricLeaseError) -> FabricTransferError {
        self.stats.record_rejection(&error);
        FabricTransferError::Lease(error)
    }
}

fn partition_within_region(partition: crate::fabric::FabricPartition, region_size: u64) -> bool {
    partition.length > 0
        && partition
            .offset
            .checked_add(partition.length)
            .is_some_and(|end| end <= region_size)
}

fn partitions_overlap(
    first: crate::fabric::FabricPartition,
    second: crate::fabric::FabricPartition,
) -> bool {
    match (
        first.offset.checked_add(first.length),
        second.offset.checked_add(second.length),
    ) {
        (Some(first_end), Some(second_end)) => {
            first.offset < second_end && second.offset < first_end
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fabric::{
        FabricCapabilities, FabricKind, FabricLeaseError, FabricPartition, FabricRegionId,
        FabricSession, FABRIC_PROTOCOL_VERSION,
    };
    use std::cell::Cell;
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom};
    use std::time::{SystemTime, UNIX_EPOCH};

    pub(super) fn test_file() -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "legofs-fabric-mapping-{}-{nonce}",
            std::process::id()
        ))
    }

    #[test]
    fn retained_write_views_revoke_reuse_and_keep_exact_persistence_origin() {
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
        let path = test_file();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.set_len(32768).unwrap();
        let pool = FabricWriteMappingPool::open_file_aligned(&file, 4096, 16384, 4096).unwrap();
        let base = pool.0.mapping.ptr as usize;
        assert!(permissions(base).starts_with("---"));
        assert!(pool.acquire(0, 4096).is_err());
        assert!(pool.acquire(4097, 4096).is_err());
        assert!(pool.acquire(20480, 4096).is_err());
        assert!(pool.acquire(8192, 0).is_err());
        let first = pool.acquire(8192, 8192).unwrap();
        let address = first.ptr as usize;
        assert!(permissions(address).starts_with("rw-"));
        assert_eq!(
            pool.acquire(12288, 4096).err().unwrap().raw_os_error(),
            Some(libc::EBUSY)
        );
        assert_eq!(
            pool.acquire(4096, 16384).err().unwrap().raw_os_error(),
            Some(libc::EBUSY)
        );
        let neighbor = pool.acquire(16384, 4096).unwrap();
        first.write(8192 + 64, b"writer").unwrap();
        assert!(first.write(4096, b"outside").is_err());
        first
            .protect_range(8192, 8192, FabricMapProtection::ReadOnly)
            .unwrap();
        assert!(permissions(address).starts_with("r--"));
        assert!(permissions(neighbor.ptr as usize).starts_with("rw-"));
        assert!(pool.acquire(8192, 8192).is_err());
        first.persist_local_ranges(&[(64, 6)]).unwrap();
        first.unmap().unwrap();
        assert!(permissions(address).starts_with("---"));
        let next = pool.acquire(8192, 8192).unwrap();
        assert_eq!(next.ptr as usize, address);
        assert_eq!(next.read(8256, 6).unwrap(), b"writer");
        // A view owns the reservation and backing mmap, even if the cache dies.
        drop(pool);
        neighbor.write(16384, b"peer").unwrap();
        drop(neighbor);
        assert_eq!(next.read(8256, 6).unwrap(), b"writer");
        drop(next);
        let mut file = file;
        file.seek(SeekFrom::Start(8256)).unwrap();
        let mut bytes = [0; 6];
        file.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"writer");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn mapping_is_bounded_to_its_declared_absolute_range() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();

        let writable =
            FabricRegionMapping::open(&path, 4096, 4096, FabricMapAccess::ReadWrite).unwrap();
        writable.write(4096, b"staged").unwrap();
        assert_eq!(writable.read(4096, 6).unwrap(), b"staged");
        assert_eq!(
            writable.write(0, b"outside").unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            writable.read(8190, 8).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        drop(writable);

        let readonly =
            FabricRegionMapping::open(&path, 4096, 4096, FabricMapAccess::ReadOnly).unwrap();
        assert_eq!(readonly.read(4096, 6).unwrap(), b"staged");
        let mut direct = [0u8; 4];
        readonly.read_into(4097, &mut direct).unwrap();
        assert_eq!(&direct, b"tage");
        assert_eq!(
            readonly.read_into(8190, &mut direct).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            readonly.write(4096, b"blocked").unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        drop(readonly);

        let mut file = OpenOptions::new().read(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(4096)).unwrap();
        let mut bytes = [0u8; 6];
        file.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"staged");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn mapping_rejects_unaligned_and_overflowing_geometry() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();

        assert_eq!(
            FabricRegionMapping::open(&path, 1, 4096, FabricMapAccess::ReadOnly)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            FabricRegionMapping::open(&path, u64::MAX - 4095, 8192, FabricMapAccess::ReadOnly,)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn aligned_mapping_requires_both_offset_and_length_to_match_device_alignment() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let alignment = 2 * 1024 * 1024u64;
        file.set_len(3 * alignment).unwrap();

        let mapping = FabricRegionMapping::open_aligned(
            &path,
            alignment,
            alignment,
            FabricMapAccess::ReadWrite,
            alignment,
        )
        .unwrap();
        mapping.write(alignment, b"aligned").unwrap();
        mapping.unmap().unwrap();
        assert!(FabricRegionMapping::open_aligned(
            &path,
            4096,
            alignment,
            FabricMapAccess::ReadWrite,
            alignment,
        )
        .is_err());
        assert!(FabricRegionMapping::open_aligned(
            &path,
            alignment,
            4096,
            FabricMapAccess::ReadWrite,
            alignment,
        )
        .is_err());

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn complete_mapping_persistence_is_writable_only() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(2 * 4096).unwrap();

        let writable =
            FabricRegionMapping::open(&path, 0, 2 * 4096, FabricMapAccess::ReadWrite).unwrap();
        writable.write(4096, b"durable").unwrap();
        writable.persist_all().unwrap();
        writable.unmap().unwrap();

        let readonly =
            FabricRegionMapping::open(&path, 0, 2 * 4096, FabricMapAccess::ReadOnly).unwrap();
        assert_eq!(
            readonly.persist_all().unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(readonly.read(4096, 7).unwrap(), b"durable");
        readonly.unmap().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn persistence_cohort_validates_every_mapping_before_msync() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(3 * 4096).unwrap();
        let first = FabricRegionMapping::open(&path, 0, 4096, FabricMapAccess::ReadWrite).unwrap();
        let second =
            FabricRegionMapping::open(&path, 4096, 4096, FabricMapAccess::ReadWrite).unwrap();
        first.write(0, b"first").unwrap();
        second.write(4096, b"second").unwrap();

        let first_ranges = [(0, 5)];
        let second_ranges = [(4090, 16)];
        let error = persist_local_range_sets_with(
            &[
                FabricLocalPersistRangeSet {
                    mapping: &first,
                    ranges: &first_ranges,
                },
                FabricLocalPersistRangeSet {
                    mapping: &second,
                    ranges: &second_ranges,
                },
            ],
            FabricLocalPersistMechanism::Msync,
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);

        let second_ranges = [(0, 6)];
        let stats = persist_local_range_sets_with(
            &[
                FabricLocalPersistRangeSet {
                    mapping: &first,
                    ranges: &first_ranges,
                },
                FabricLocalPersistRangeSet {
                    mapping: &second,
                    ranges: &second_ranges,
                },
            ],
            FabricLocalPersistMechanism::Msync,
        )
        .unwrap();
        assert_eq!(stats.clean_ns, 0);
        assert_eq!(stats.drain_count, 2);
        first
            .validate_envelope(0, 4096, FabricMapAccess::ReadWrite)
            .unwrap();
        assert!(first
            .validate_envelope(4096, 4096, FabricMapAccess::ReadWrite)
            .is_err());

        drop(first);
        drop(second);
        std::fs::remove_file(path).unwrap();
    }

    fn staged_session(region_id: FabricRegionId) -> FabricSession {
        FabricSession {
            session_id: 31,
            client_owner: 41,
            server_owner: 51,
            protocol_version: FABRIC_PROTOCOL_VERSION,
            server_epoch: 61,
            kind: FabricKind::Cxl,
            selected_region: Some(region_id),
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::STAGED_IO,
            region_size: 16 * 1024,
            trusted_local_path: None,
            lease_epoch: 71,
            client_partition: Some(FabricPartition {
                region_id,
                owner: 41,
                offset: 8 * 1024,
                length: 8 * 1024,
            }),
            server_partition: Some(FabricPartition {
                region_id,
                owner: 51,
                offset: 0,
                length: 8 * 1024,
            }),
            staging_slot_size: 4096,
        }
    }

    #[test]
    fn staged_fabric_validates_before_backend_mutation_and_retries_success() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let session = staged_session(FabricRegionId::from_u128(81));
        let staging = FabricStagingServer::open(&path, &session).unwrap();
        let client_mapping = FabricRegionMapping::open(
            &path,
            session.client_partition.unwrap().offset,
            session.client_partition.unwrap().length,
            FabricMapAccess::ReadWrite,
        )
        .unwrap();

        let payload = b"validated before commit";
        let mut reference = staging.reserve_client_write(payload.len() as u32).unwrap();
        client_mapping.write(reference.offset, payload).unwrap();
        reference.checksum = fabric_checksum(payload);

        let mut backend = Vec::new();
        assert_eq!(
            staging
                .commit_client_write(&reference, |private_copy| {
                    backend.extend_from_slice(private_copy);
                    Ok(private_copy.len())
                })
                .unwrap(),
            payload.len()
        );
        assert_eq!(backend, payload);
        assert_eq!(
            staging
                .commit_client_write(&reference, |_| panic!("duplicate commit reached backend"))
                .unwrap(),
            payload.len()
        );

        let called = Cell::new(false);
        let corrupt_payload = b"do not commit";
        let mut corrupt = staging
            .reserve_client_write(corrupt_payload.len() as u32)
            .unwrap();
        client_mapping
            .write(corrupt.offset, corrupt_payload)
            .unwrap();
        corrupt.checksum = fabric_checksum(corrupt_payload).wrapping_add(1);
        assert!(matches!(
            staging.commit_client_write(&corrupt, |_| {
                called.set(true);
                Ok(corrupt_payload.len())
            }),
            Err(FabricTransferError::ChecksumMismatch)
        ));
        assert!(!called.get());
        assert_eq!(staging.quarantined_slots(), 1);
        let stats = staging.stats();
        assert_eq!(stats.staged_write_ops, 1);
        assert_eq!(stats.staged_write_bytes, payload.len() as u64);
        assert_eq!(stats.checksum_failures, 1);
        assert_eq!(stats.quarantine_events, 1);

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn staged_fabric_rejects_stale_and_zero_length_references() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let session = staged_session(FabricRegionId::from_u128(82));
        let staging = FabricStagingServer::open(&path, &session).unwrap();

        assert!(matches!(
            staging.reserve_client_write(0),
            Err(FabricTransferError::Lease(FabricLeaseError::Bounds))
        ));
        assert!(matches!(
            staging.stage_server_read(&[]),
            Err(FabricTransferError::Lease(FabricLeaseError::Bounds))
        ));

        let mut stale = staging.reserve_client_write(8).unwrap();
        stale.lease_epoch += 1;
        let called = Cell::new(false);
        assert!(matches!(
            staging.commit_client_write(&stale, |_| {
                called.set(true);
                Ok(8)
            }),
            Err(FabricTransferError::Lease(FabricLeaseError::EpochMismatch))
        ));
        assert!(!called.get());
        let stats = staging.stats();
        assert_eq!(stats.epoch_rejections, 1);
        assert_eq!(stats.staged_write_ops, 0);

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn staged_fabric_read_uses_server_partition_and_idempotent_release() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(16 * 1024).unwrap();
        let session = staged_session(FabricRegionId::from_u128(83));
        let staging = FabricStagingServer::open(&path, &session).unwrap();
        let server_partition = session.server_partition.unwrap();
        let client_mapping = FabricRegionMapping::open(
            &path,
            server_partition.offset,
            server_partition.length,
            FabricMapAccess::ReadOnly,
        )
        .unwrap();

        let payload = b"server staged read";
        let reference = staging.stage_server_read(payload).unwrap();
        let private_copy = client_mapping
            .read(reference.offset, reference.length as usize)
            .unwrap();
        assert_eq!(private_copy, payload);
        assert_eq!(fabric_checksum(&private_copy), reference.checksum);
        staging.release_server_read(&reference).unwrap();
        staging.release_server_read(&reference).unwrap();
        assert_eq!(staging.active_leases(), 0);

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn staged_owner_teardown_quarantines_both_directions_idempotently() {
        let path = test_file();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(8 * 1024).unwrap();
        let mut session = staged_session(FabricRegionId::from_u128(84));
        session.region_size = 8 * 1024;
        session.client_partition.as_mut().unwrap().offset = 4 * 1024;
        session.client_partition.as_mut().unwrap().length = 4 * 1024;
        session.server_partition.as_mut().unwrap().length = 4 * 1024;
        let staging = FabricStagingServer::open(&path, &session).unwrap();

        let client_reference = staging.reserve_client_write(8).unwrap();
        let server_reference = staging.stage_server_read(b"pending").unwrap();
        assert_eq!(staging.quarantine_all().unwrap(), 2);
        assert_eq!(staging.quarantine_all().unwrap(), 0);
        assert_eq!(staging.active_leases(), 2);
        assert_eq!(staging.quarantined_slots(), 2);
        assert!(matches!(
            staging.reserve_client_write(8),
            Err(FabricTransferError::InvalidSession)
        ));
        assert!(matches!(
            staging.release_server_read(&server_reference),
            Err(FabricTransferError::InvalidSession)
        ));
        assert!(matches!(
            staging.commit_client_write(&client_reference, |_| Ok(8)),
            Err(FabricTransferError::InvalidSession)
        ));

        let stats = staging.stats();
        assert_eq!(stats.owner_teardowns, 1);
        assert_eq!(stats.quarantine_events, 2);
        assert_eq!(stats.active_leases, 2);
        assert_eq!(stats.quarantined_slots, 2);

        std::fs::remove_file(path).unwrap();
    }
}
