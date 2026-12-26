//! Real OS filesystem environment implementation (`OsEnv` / `OsFile`), including an
//! optional Linux `io_uring` positional-I/O prototype behind the HAL traits.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::rng::DeterministicRng;
use crate::sim::{SimNetwork, SimScheduler};
use crate::traits::{
    AsyncStorageFile, BufferId, Environment, IoCompletion, IoError, IoResult, IoToken, Network,
    Scheduler, StorageFile, VirtualTimestamp,
};

fn map_io_err(err: io::Error) -> IoError {
    if err.raw_os_error() == Some(28) {
        return IoError::NoSpace;
    }
    match err.kind() {
        io::ErrorKind::NotFound => IoError::NotFound,
        io::ErrorKind::Interrupted => IoError::Interrupted,
        io::ErrorKind::UnexpectedEof => IoError::UnexpectedEof,
        io::ErrorKind::InvalidInput => IoError::InvalidInput(err.to_string()),
        _ => IoError::Other(err.to_string()),
    }
}

#[cfg(target_os = "linux")]
fn map_errno(errno: i32) -> IoError {
    match errno {
        2 => IoError::NotFound,
        4 => IoError::Interrupted,
        22 => IoError::InvalidInput(io::Error::from_raw_os_error(errno).to_string()),
        28 => IoError::NoSpace,
        _ => IoError::Other(format!(
            "os error {errno}: {}",
            io::Error::from_raw_os_error(errno)
        )),
    }
}

#[cfg(target_os = "linux")]
fn last_errno() -> i32 {
    io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

#[cfg(target_os = "linux")]
mod sys {
    use std::ffi::c_void;

    pub const SYS_IO_URING_SETUP: i64 = 425;
    pub const SYS_IO_URING_ENTER: i64 = 426;
    pub const PROT_READ: i32 = 1;
    pub const PROT_WRITE: i32 = 2;
    pub const MAP_SHARED: i32 = 0x01;
    pub const MAP_POPULATE: i32 = 0x8000;
    pub const IORING_ENTER_GETEVENTS: u32 = 1;
    pub const IORING_OFF_SQ_RING: i64 = 0;
    pub const IORING_OFF_CQ_RING: i64 = 0x0800_0000;
    pub const IORING_OFF_SQES: i64 = 0x1000_0000;
    pub const IORING_FEAT_SINGLE_MMAP: u32 = 1;
    pub const IORING_OP_FSYNC: u8 = 3;
    pub const IORING_OP_READ: u8 = 22;
    pub const IORING_OP_WRITE: u8 = 23;
    pub const IORING_OP_FTRUNCATE: u8 = 55;

    extern "C" {
        pub fn syscall(number: i64, ...) -> i64;
        pub fn mmap(
            addr: *mut c_void,
            length: usize,
            prot: i32,
            flags: i32,
            fd: i32,
            offset: i64,
        ) -> *mut c_void;
        pub fn munmap(addr: *mut c_void, length: usize) -> i32;
    }
}

/// Selects the positional-I/O implementation used by `OsEnv`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsIoBackend {
    Sync,
    IoUring,
    IoUringDirect,
}

/// File operation that can receive a deterministic fault from a `FaultInjector`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OsOp {
    Read,
    Write,
    Sync,
    Open,
    Remove,
    Rename,
}

/// A deterministic fault consumed from a `FaultInjector` for one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsFault {
    /// Perform a read of at most this many bytes.
    ShortRead(usize),
    /// Perform a write of at most this many bytes.
    ShortWrite(usize),
    /// Fail with `IoError::Interrupted` (callers retry transparently).
    Interrupted,
    /// Fail with `IoError::NoSpace` before mutating anything.
    NoSpace,
    /// Fail with an EIO-style `IoError::Other` before mutating anything.
    Io,
}

/// Scripted, deterministic fault injector for `OsEnv` file operations.
///
/// Each operation pops the next queued fault for its `OsOp`; when the queue for an
/// operation is empty it runs normally. Default `OsEnv::new` carries no injector.
/// On the `io_uring` async submission path, non-retryable faults are returned directly
/// from `submit_*`; the synchronous/Sync backend reports them in the completion.
#[derive(Debug, Clone, Default)]
pub struct FaultInjector {
    queues: BTreeMap<OsOp, VecDeque<OsFault>>,
    injected: BTreeMap<OsOp, u64>,
}

impl FaultInjector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder-style variant of [`FaultInjector::inject`].
    pub fn with(mut self, op: OsOp, fault: OsFault) -> Self {
        self.inject(op, fault);
        self
    }

    pub fn inject(&mut self, op: OsOp, fault: OsFault) -> &mut Self {
        self.queues.entry(op).or_default().push_back(fault);
        self
    }

    /// Pops the next scripted fault for `op`, if any.
    pub fn next_fault(&mut self, op: OsOp) -> Option<OsFault> {
        let fault = self.queues.get_mut(&op)?.pop_front()?;
        *self.injected.entry(op).or_default() += 1;
        Some(fault)
    }

    pub fn injected_count(&self, op: OsOp) -> u64 {
        self.injected.get(&op).copied().unwrap_or(0)
    }

    pub fn remaining(&self, op: OsOp) -> usize {
        self.queues.get(&op).map_or(0, VecDeque::len)
    }
}

#[cfg(target_os = "linux")]
mod uring {
    use super::*;
    use std::alloc::{alloc_zeroed, dealloc, Layout};
    use std::ffi::c_void;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::ptr::{null_mut, read_volatile, write_volatile};
    use std::sync::atomic::{fence, Ordering};

    use super::sys::*;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct SqOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        flags: u32,
        dropped: u32,
        array: u32,
        resv1: u32,
        resv2: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct CqOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        overflow: u32,
        cqes: u32,
        flags: u32,
        resv1: u32,
        resv2: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct Params {
        sq_entries: u32,
        cq_entries: u32,
        flags: u32,
        sq_thread_cpu: u32,
        sq_thread_idle: u32,
        features: u32,
        wq_fd: u32,
        resv: [u32; 3],
        sq_off: SqOffsets,
        cq_off: CqOffsets,
    }

    struct IoUring {
        fd: OwnedFd,
        sq_tail: usize,
        sq_array: usize,
        sq_mask: u32,
        sqes_base: usize,
        cq_head: usize,
        cq_tail: usize,
        cq_mask: u32,
        cqes_base: usize,
        regions: Vec<(usize, usize)>,
    }

    impl std::fmt::Debug for IoUring {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("IoUring").finish_non_exhaustive()
        }
    }

    impl IoUring {
        fn cq_entries(&self) -> usize {
            (self.cq_mask as usize).saturating_add(1)
        }

        fn new(entries: u32) -> IoResult<Self> {
            let mut params = Params::default();
            let fd_raw = unsafe {
                syscall(
                    SYS_IO_URING_SETUP,
                    entries as i64,
                    &mut params as *mut Params as i64,
                )
            };
            if fd_raw < 0 {
                let errno = last_errno();
                return Err(IoError::Other(format!(
                    "io_uring unavailable (setup errno {errno}): {}",
                    io::Error::from_raw_os_error(errno)
                )));
            }
            let fd = unsafe { OwnedFd::from_raw_fd(fd_raw as RawFd) };
            let raw_fd = fd.as_raw_fd();

            let sq_ring_sz = params.sq_off.array as usize
                + params.sq_entries as usize * std::mem::size_of::<u32>();
            let cq_ring_sz =
                params.cq_off.cqes as usize + params.cq_entries as usize * 16;
            let sqes_sz = params.sq_entries as usize * 64;
            let single_mmap = params.features & IORING_FEAT_SINGLE_MMAP != 0;

            let mut regions: Vec<(usize, usize)> = Vec::new();
            let sq_size = if single_mmap {
                sq_ring_sz.max(cq_ring_sz)
            } else {
                sq_ring_sz
            };
            let sq_base = match unsafe { map_region(raw_fd, sq_size, IORING_OFF_SQ_RING) } {
                Ok(ptr) => {
                    regions.push((ptr, sq_size));
                    ptr
                }
                Err(err) => return Err(err),
            };
            let cq_base = if single_mmap {
                sq_base
            } else {
                match unsafe { map_region(raw_fd, cq_ring_sz, IORING_OFF_CQ_RING) } {
                    Ok(ptr) => {
                        regions.push((ptr, cq_ring_sz));
                        ptr
                    }
                    Err(err) => {
                        unmap_regions(&regions);
                        return Err(err);
                    }
                }
            };
            let sqes_base = match unsafe { map_region(raw_fd, sqes_sz, IORING_OFF_SQES) } {
                Ok(ptr) => {
                    regions.push((ptr, sqes_sz));
                    ptr
                }
                Err(err) => {
                    unmap_regions(&regions);
                    return Err(err);
                }
            };

            let sq_tail = sq_base + params.sq_off.tail as usize;
            let sq_array = sq_base + params.sq_off.array as usize;
            let sq_mask = unsafe { read_volatile((sq_base + params.sq_off.ring_mask as usize) as *const u32) };
            let cq_head = cq_base + params.cq_off.head as usize;
            let cq_tail = cq_base + params.cq_off.tail as usize;
            let cq_mask = unsafe { read_volatile((cq_base + params.cq_off.ring_mask as usize) as *const u32) };
            let cqes_base = cq_base + params.cq_off.cqes as usize;

            Ok(Self {
                fd,
                sq_tail,
                sq_array,
                sq_mask,
                sqes_base,
                cq_head,
                cq_tail,
                cq_mask,
                cqes_base,
                regions,
            })
        }

        fn submit_sqe(
            &mut self,
            opcode: u8,
            target_fd: i32,
            offset: u64,
            addr: u64,
            len: u32,
            flags: u32,
            user_data: u64,
        ) -> IoResult<()> {
            let tail = unsafe { read_volatile(self.sq_tail as *const u32) };
            let index = tail & self.sq_mask;
            let sqe_ptr = (self.sqes_base + (index as usize) * 64) as *mut u8;
            unsafe {
                std::ptr::write_bytes(sqe_ptr, 0, 64);
                sqe_ptr.add(0).write(opcode);
                sqe_ptr.add(4).cast::<i32>().write(target_fd);
                sqe_ptr.add(8).cast::<u64>().write(offset);
                sqe_ptr.add(16).cast::<u64>().write(addr);
                sqe_ptr.add(24).cast::<u32>().write(len);
                sqe_ptr.add(28).cast::<u32>().write(flags);
                sqe_ptr.add(32).cast::<u64>().write(user_data);
                ((self.sq_array + (index as usize) * 4) as *mut u32).write(index);
            }
            fence(Ordering::SeqCst);
            unsafe { write_volatile(self.sq_tail as *mut u32, tail.wrapping_add(1)) };
            fence(Ordering::SeqCst);

            let res = unsafe {
                syscall(
                    SYS_IO_URING_ENTER,
                    self.fd.as_raw_fd() as i64,
                    1i64,
                    0i64,
                    0i64,
                    0i64,
                    0i64,
                )
            };
            if res < 0 {
                return Err(map_errno(last_errno()));
            }
            Ok(())
        }

        fn try_cqe(&self) -> Option<(u64, i32)> {
            let head = unsafe { read_volatile(self.cq_head as *const u32) };
            let tail = unsafe { read_volatile(self.cq_tail as *const u32) };
            if head == tail {
                return None;
            }
            fence(Ordering::Acquire);
            let cqe_ptr = (self.cqes_base + ((head & self.cq_mask) as usize) * 16) as *const u8;
            let user_data = unsafe { read_volatile(cqe_ptr as *const u64) };
            let res = unsafe { read_volatile(cqe_ptr.add(8) as *const i32) };
            unsafe { write_volatile(self.cq_head as *mut u32, head.wrapping_add(1)) };
            fence(Ordering::Release);
            Some((user_data, res))
        }

        fn wait_cqe(&self) -> IoResult<(u64, i32)> {
            loop {
                if let Some(cqe) = self.try_cqe() {
                    return Ok(cqe);
                }
                let res = unsafe {
                    syscall(
                        SYS_IO_URING_ENTER,
                        self.fd.as_raw_fd() as i64,
                        0i64,
                        1i64,
                        IORING_ENTER_GETEVENTS as i64,
                        0i64,
                        0i64,
                    )
                };
                if res < 0 {
                    let errno = last_errno();
                    if errno == 4 {
                        continue;
                    }
                    return Err(map_errno(errno));
                }
            }
        }
    }

    fn unmap_regions(regions: &[(usize, usize)]) {
        for &(ptr, len) in regions {
            unsafe {
                munmap(ptr as *mut c_void, len);
            }
        }
    }

    impl Drop for IoUring {
        fn drop(&mut self) {
            for (ptr, len) in self.regions.drain(..) {
                unsafe {
                    munmap(ptr as *mut c_void, len);
                }
            }
        }
    }

    unsafe fn map_region(fd: RawFd, len: usize, offset: i64) -> IoResult<usize> {
        let ptr = mmap(
            null_mut(),
            len,
            PROT_READ | PROT_WRITE,
            MAP_SHARED | MAP_POPULATE,
            fd,
            offset,
        );
        if ptr as isize == -1 {
            return Err(map_errno(last_errno()));
        }
        Ok(ptr as usize)
    }

    enum PendingOp {
        Read {
            buffer_id: BufferId,
            offset: u64,
            data: Vec<u8>,
        },
        Write {
            buffer_id: BufferId,
            offset: u64,
            #[allow(dead_code)]
            data: Vec<u8>,
        },
        Sync,
    }

    struct RingState {
        ring: IoUring,
        pending: BTreeMap<u64, PendingOp>,
        ready: VecDeque<IoCompletion>,
        in_flight_buffers: BTreeSet<BufferId>,
        next_token: u64,
    }

    fn res_to_count(res: i32) -> IoResult<usize> {
        if res < 0 {
            Err(map_errno(res.wrapping_neg()))
        } else {
            Ok(res as usize)
        }
    }

    fn res_to_sync(res: i32) -> IoResult<()> {
        if res < 0 {
            Err(map_errno(res.wrapping_neg()))
        } else {
            Ok(())
        }
    }

    impl RingState {
        fn alloc_token(&mut self) -> IoToken {
            let token = IoToken(self.next_token);
            self.next_token = self.next_token.wrapping_add(1);
            token
        }

        fn complete_cqe(&mut self, user_data: u64, res: i32) -> bool {
            let Some(op) = self.pending.remove(&user_data) else {
                return false;
            };
            let token = IoToken(user_data);
            let completion = match op {
                PendingOp::Read {
                    buffer_id,
                    offset,
                    mut data,
                } => {
                    self.in_flight_buffers.remove(&buffer_id);
                    let result = res_to_count(res).map(|n| {
                        data.truncate(n.min(data.len()));
                        data
                    });
                    IoCompletion::Read {
                        token,
                        buffer_id,
                        offset,
                        result,
                    }
                }
                PendingOp::Write {
                    buffer_id,
                    offset,
                    data,
                } => {
                    self.in_flight_buffers.remove(&buffer_id);
                    IoCompletion::Write {
                        token,
                        buffer_id,
                        offset,
                        result: res_to_count(res),
                        data,
                    }
                }
                PendingOp::Sync => IoCompletion::Sync {
                    token,
                    result: res_to_sync(res),
                },
            };
            self.ready.push_back(completion);
            true
        }

        fn wait_for_sync(&mut self, token: IoToken) -> IoResult<i32> {
            loop {
                let (user_data, res) = self.ring.wait_cqe()?;
                if user_data == token.0 {
                    return Ok(res);
                }
                self.complete_cqe(user_data, res);
            }
        }

        fn ensure_cq_room(&mut self) -> IoResult<()> {
            let capacity = self.ring.cq_entries();
            while self.pending.len() >= capacity {
                let (user_data, res) = self.ring.wait_cqe()?;
                self.complete_cqe(user_data, res);
            }
            Ok(())
        }
    }

    impl Drop for RingState {
        fn drop(&mut self) {
            while !self.pending.is_empty() {
                match self.ring.wait_cqe() {
                    Ok((user_data, res)) => {
                        self.complete_cqe(user_data, res);
                    }
                    Err(_) => break,
                }
            }
        }
    }

    const DIRECT_ALIGN: usize = 4096;

    struct AlignedBuf {
        ptr: *mut u8,
        len: usize,
    }

    impl AlignedBuf {
        fn new_zeroed(len: usize) -> Self {
            assert!(len % DIRECT_ALIGN == 0);
            let layout = Layout::from_size_align(len.max(DIRECT_ALIGN), DIRECT_ALIGN).unwrap();
            let ptr = unsafe { alloc_zeroed(layout) };
            if ptr.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            Self { ptr, len }
        }

        fn as_ptr(&self) -> *const u8 {
            self.ptr
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }

        fn as_slice(&self) -> &[u8] {
            unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
        }

        fn as_mut_slice(&mut self) -> &mut [u8] {
            unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
        }
    }

    impl Drop for AlignedBuf {
        fn drop(&mut self) {
            let layout = Layout::from_size_align(self.len.max(DIRECT_ALIGN), DIRECT_ALIGN).unwrap();
            unsafe { dealloc(self.ptr, layout) };
        }
    }

    pub(super) struct OsIo {
        state: Mutex<RingState>,
        direct: bool,
    }

    impl std::fmt::Debug for OsIo {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("OsIo").finish_non_exhaustive()
        }
    }

    impl OsIo {
        pub(super) fn new() -> IoResult<Self> {
            Self::new_with_direct(false)
        }

        pub(super) fn new_direct() -> IoResult<Self> {
            Self::new_with_direct(true)
        }

        fn new_with_direct(direct: bool) -> IoResult<Self> {
            Ok(Self {
                state: Mutex::new(RingState {
                    ring: IoUring::new(128)?,
                    pending: BTreeMap::new(),
                    ready: VecDeque::new(),
                    in_flight_buffers: BTreeSet::new(),
                    next_token: 1,
                }),
                direct,
            })
        }

        pub(super) fn is_direct(&self) -> bool {
            self.direct
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, RingState> {
            self.state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        }

        pub(super) fn sync_read_at(
            &self,
            file: &File,
            offset: u64,
            buf: &mut [u8],
        ) -> IoResult<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            if self.direct {
                return self.sync_read_direct(file, offset, buf);
            }
            let len = u32::try_from(buf.len())
                .map_err(|_| IoError::InvalidInput("read buffer exceeds u32::MAX".to_string()))?;
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_READ,
                file.as_raw_fd(),
                offset,
                buf.as_mut_ptr() as u64,
                len,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_count(res)
        }

        pub(super) fn sync_write_at(
            &self,
            file: &File,
            offset: u64,
            data: &[u8],
        ) -> IoResult<usize> {
            if data.is_empty() {
                return Ok(0);
            }
            if self.direct {
                return self.sync_write_direct(file, offset, data);
            }
            let len = u32::try_from(data.len())
                .map_err(|_| IoError::InvalidInput("write buffer exceeds u32::MAX".to_string()))?;
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_WRITE,
                file.as_raw_fd(),
                offset,
                data.as_ptr() as u64,
                len,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_count(res)
        }

        fn direct_read_aligned(
            &self,
            file: &File,
            aligned_offset: u64,
            buf: &mut AlignedBuf,
        ) -> IoResult<usize> {
            let len = u32::try_from(buf.len)
                .map_err(|_| IoError::InvalidInput("direct buffer too large".to_string()))?;
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_READ,
                file.as_raw_fd(),
                aligned_offset,
                buf.as_mut_ptr() as u64,
                len,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_count(res)
        }

        fn direct_write_aligned(
            &self,
            file: &File,
            aligned_offset: u64,
            buf: &AlignedBuf,
        ) -> IoResult<usize> {
            let len = u32::try_from(buf.len)
                .map_err(|_| IoError::InvalidInput("direct buffer too large".to_string()))?;
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_WRITE,
                file.as_raw_fd(),
                aligned_offset,
                buf.as_ptr() as u64,
                len,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_count(res)
        }

        fn sync_read_direct(&self, file: &File, offset: u64, out: &mut [u8]) -> IoResult<usize> {
            let file_len = file.metadata().map_err(map_io_err)?.len();
            if offset >= file_len || out.is_empty() {
                return Ok(0);
            }
            let available = out.len().min((file_len - offset) as usize);
            let aligned_start = offset & !(DIRECT_ALIGN as u64 - 1);
            let within = (offset - aligned_start) as usize;
            let aligned_end = (offset + available as u64 + DIRECT_ALIGN as u64 - 1)
                & !(DIRECT_ALIGN as u64 - 1);
            let aligned_len = (aligned_end - aligned_start) as usize;
            let mut aligned = AlignedBuf::new_zeroed(aligned_len);
            let read = self.direct_read_aligned(file, aligned_start, &mut aligned)?;
            if read <= within {
                return Ok(0);
            }
            let copied = available.min(read - within);
            out[..copied].copy_from_slice(&aligned.as_slice()[within..within + copied]);
            Ok(copied)
        }

        fn sync_write_direct(&self, file: &File, offset: u64, data: &[u8]) -> IoResult<usize> {
            let old_len = file.metadata().map_err(map_io_err)?.len();
            let end = offset
                .checked_add(data.len() as u64)
                .ok_or_else(|| IoError::InvalidInput("direct write offset overflow".to_string()))?;
            let new_len = old_len.max(end);
            let aligned_start = offset & !(DIRECT_ALIGN as u64 - 1);
            let within = (offset - aligned_start) as usize;
            let aligned_end = (end + DIRECT_ALIGN as u64 - 1) & !(DIRECT_ALIGN as u64 - 1);
            let aligned_len = (aligned_end - aligned_start) as usize;
            let mut aligned = AlignedBuf::new_zeroed(aligned_len);
            if aligned_start < old_len {
                let _ = self.direct_read_aligned(file, aligned_start, &mut aligned)?;
            }
            aligned.as_mut_slice()[within..within + data.len()].copy_from_slice(data);
            let _written = self.direct_write_aligned(file, aligned_start, &aligned)?;
            self.sync_ftruncate(file, new_len)?;
            Ok(data.len())
        }

        pub(super) fn sync_sync_all(&self, file: &File) -> IoResult<()> {
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_FSYNC,
                file.as_raw_fd(),
                0,
                0,
                0,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_sync(res)
        }

        pub(super) fn sync_ftruncate(&self, file: &File, size: u64) -> IoResult<()> {
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.ring.submit_sqe(
                IORING_OP_FTRUNCATE,
                file.as_raw_fd(),
                size,
                0,
                0,
                0,
                token.0,
            )?;
            let res = state.wait_for_sync(token)?;
            res_to_sync(res)
        }

        pub(super) fn submit_read_async(
            &self,
            file: &File,
            offset: u64,
            buffer_id: BufferId,
            len: usize,
        ) -> IoResult<IoToken> {
            let len_u32 = u32::try_from(len)
                .map_err(|_| IoError::InvalidInput("read buffer exceeds u32::MAX".to_string()))?;
            let mut state = self.lock();
            if !state.in_flight_buffers.insert(buffer_id) {
                return Err(IoError::BufferInUse(buffer_id.0));
            }
            if let Err(err) = state.ensure_cq_room() {
                state.in_flight_buffers.remove(&buffer_id);
                return Err(err);
            }
            let token = state.alloc_token();
            state.pending.insert(
                token.0,
                PendingOp::Read {
                    buffer_id,
                    offset,
                    data: vec![0u8; len],
                },
            );
            let addr = match state.pending.get(&token.0) {
                Some(PendingOp::Read { data, .. }) => data.as_ptr() as u64,
                _ => 0,
            };
            if let Err(err) = state.ring.submit_sqe(
                IORING_OP_READ,
                file.as_raw_fd(),
                offset,
                addr,
                len_u32,
                0,
                token.0,
            ) {
                state.pending.remove(&token.0);
                state.in_flight_buffers.remove(&buffer_id);
                return Err(err);
            }
            Ok(token)
        }

        pub(super) fn submit_write_owned_async(
            &self,
            file: &File,
            offset: u64,
            buffer_id: BufferId,
            data: Vec<u8>,
            write_len: usize,
        ) -> IoResult<IoToken> {
            let len_u32 = u32::try_from(write_len)
                .map_err(|_| IoError::InvalidInput("write buffer exceeds u32::MAX".to_string()))?;
            let mut state = self.lock();
            if !state.in_flight_buffers.insert(buffer_id) {
                return Err(IoError::BufferInUse(buffer_id.0));
            }
            if let Err(err) = state.ensure_cq_room() {
                state.in_flight_buffers.remove(&buffer_id);
                return Err(err);
            }
            let token = state.alloc_token();
            state.pending.insert(
                token.0,
                PendingOp::Write {
                    buffer_id,
                    offset,
                    data,
                },
            );
            let addr = match state.pending.get(&token.0) {
                Some(PendingOp::Write { data, .. }) => data.as_ptr() as u64,
                _ => 0,
            };
            if let Err(err) = state.ring.submit_sqe(
                IORING_OP_WRITE,
                file.as_raw_fd(),
                offset,
                addr,
                len_u32,
                0,
                token.0,
            ) {
                state.pending.remove(&token.0);
                state.in_flight_buffers.remove(&buffer_id);
                return Err(err);
            }
            Ok(token)
        }

        pub(super) fn submit_sync_async(&self, file: &File) -> IoResult<IoToken> {
            let mut state = self.lock();
            state.ensure_cq_room()?;
            let token = state.alloc_token();
            state.pending.insert(token.0, PendingOp::Sync);
            if let Err(err) = state.ring.submit_sqe(
                IORING_OP_FSYNC,
                file.as_raw_fd(),
                0,
                0,
                0,
                0,
                token.0,
            ) {
                state.pending.remove(&token.0);
                return Err(err);
            }
            Ok(token)
        }

        pub(super) fn poll_completion_async(&self) -> IoResult<Option<IoCompletion>> {
            let mut state = self.lock();
            if let Some(done) = state.ready.pop_front() {
                return Ok(Some(done));
            }
            if state.pending.is_empty() {
                return Ok(None);
            }
            loop {
                let (user_data, res) = state.ring.wait_cqe()?;
                if state.complete_cqe(user_data, res) {
                    if let Some(done) = state.ready.pop_front() {
                        return Ok(Some(done));
                    }
                }
            }
        }

        /// Drains up to `max` completions, blocking only until the first one is ready and
        /// then opportunistically harvesting any other CQEs already posted to the ring.
        pub(super) fn poll_completions_async(&self, max: usize) -> IoResult<Vec<IoCompletion>> {
            let mut out = Vec::new();
            if max == 0 {
                return Ok(out);
            }
            let mut state = self.lock();
            while out.len() < max {
                let Some(done) = state.ready.pop_front() else {
                    break;
                };
                out.push(done);
            }
            if out.is_empty() {
                if state.pending.is_empty() {
                    return Ok(out);
                }
                loop {
                    let (user_data, res) = state.ring.wait_cqe()?;
                    if state.complete_cqe(user_data, res) {
                        break;
                    }
                }
                while out.len() < max {
                    let Some(done) = state.ready.pop_front() else {
                        break;
                    };
                    out.push(done);
                }
            }
            while out.len() < max && !state.pending.is_empty() {
                let Some((user_data, res)) = state.ring.try_cqe() else {
                    break;
                };
                state.complete_cqe(user_data, res);
                while out.len() < max {
                    let Some(done) = state.ready.pop_front() else {
                        break;
                    };
                    out.push(done);
                }
            }
            Ok(out)
        }
    }
}

#[cfg(target_os = "linux")]
use uring::OsIo;

enum OsFileAsync {
    Sync {
        pending: VecDeque<IoCompletion>,
        in_flight: BTreeSet<BufferId>,
        next_token: u64,
    },
    #[cfg(target_os = "linux")]
    Uring(Arc<OsIo>),
}

impl OsFileAsync {
    fn sync() -> Self {
        Self::Sync {
            pending: VecDeque::new(),
            in_flight: BTreeSet::new(),
            next_token: 1,
        }
    }
}

struct DirectAsyncState {
    pending: VecDeque<IoCompletion>,
    in_flight: BTreeSet<BufferId>,
    next_token: u64,
}

impl DirectAsyncState {
    fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            in_flight: BTreeSet::new(),
            next_token: 1,
        }
    }

    fn reserve(&mut self, buffer_id: BufferId) -> IoResult<IoToken> {
        if !self.in_flight.insert(buffer_id) {
            return Err(IoError::BufferInUse(buffer_id.0));
        }
        Ok(self.alloc_token())
    }

    fn alloc_token(&mut self) -> IoToken {
        let token = IoToken(self.next_token);
        self.next_token = self.next_token.wrapping_add(1);
        token
    }

    fn poll(&mut self) -> Option<IoCompletion> {
        let completion = self.pending.pop_front();
        if let Some(done) = &completion {
            match done {
                IoCompletion::Read { buffer_id, .. } | IoCompletion::Write { buffer_id, .. } => {
                    self.in_flight.remove(buffer_id);
                }
                IoCompletion::Sync { .. } => {}
            }
        }
        completion
    }

    fn poll_batch(&mut self, max: usize) -> Vec<IoCompletion> {
        let mut out = Vec::new();
        while out.len() < max {
            let Some(done) = self.poll() else {
                break;
            };
            out.push(done);
        }
        out
    }
}

/// OS-backed storage file using `std::fs::File` or a Linux `io_uring` ring.
pub struct OsFile {
    file: File,
    async_io: OsFileAsync,
    direct_async: DirectAsyncState,
    faults: Option<Arc<Mutex<FaultInjector>>>,
}

impl OsFile {
    fn next_fault(&self, op: OsOp) -> Option<OsFault> {
        let faults = self.faults.as_ref()?;
        faults
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .next_fault(op)
    }

    /// Consumes scripted faults for `op`: `Interrupted` is retried transparently,
    /// `NoSpace`/`Io` fail before mutation, and short I/O returns a byte cap.
    fn fault_limit(&self, op: OsOp, allow_short: bool) -> IoResult<Option<usize>> {
        loop {
            match self.next_fault(op) {
                None => return Ok(None),
                Some(OsFault::Interrupted) => continue,
                Some(OsFault::NoSpace) => return Err(IoError::NoSpace),
                Some(OsFault::Io) => return Err(IoError::Other("injected EIO".to_string())),
                Some(OsFault::ShortRead(limit)) if allow_short && op == OsOp::Read => {
                    return Ok(Some(limit));
                }
                Some(OsFault::ShortWrite(limit)) if allow_short && op == OsOp::Write => {
                    return Ok(Some(limit));
                }
                Some(other) => {
                    return Err(IoError::Other(format!(
                        "invalid injected fault {other:?} for {op:?}"
                    )));
                }
            }
        }
    }

    fn raw_read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        loop {
            let res = match &self.async_io {
                OsFileAsync::Sync { .. } => {
                    let mut f = &self.file;
                    match f.seek(SeekFrom::Start(offset)).map_err(map_io_err) {
                        Ok(_) => {}
                        Err(IoError::Interrupted) => continue,
                        Err(err) => return Err(err),
                    }
                    f.read(buf).map_err(map_io_err)
                }
                #[cfg(target_os = "linux")]
                OsFileAsync::Uring(io) => io.sync_read_at(&self.file, offset, buf),
            };
            match res {
                Err(IoError::Interrupted) => continue,
                other => return other,
            }
        }
    }

    fn raw_write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        loop {
            let res = match &self.async_io {
                OsFileAsync::Sync { .. } => {
                    let mut f = &self.file;
                    match f.seek(SeekFrom::Start(offset)).map_err(map_io_err) {
                        Ok(_) => {}
                        Err(IoError::Interrupted) => continue,
                        Err(err) => return Err(err),
                    }
                    f.write(data).map_err(map_io_err)
                }
                #[cfg(target_os = "linux")]
                OsFileAsync::Uring(io) => io.sync_write_at(&self.file, offset, data),
            };
            match res {
                Err(IoError::Interrupted) => continue,
                other => return other,
            }
        }
    }

    fn raw_sync_all(&mut self) -> IoResult<()> {
        loop {
            let res = match &self.async_io {
                OsFileAsync::Sync { .. } => self.file.sync_all().map_err(map_io_err),
                #[cfg(target_os = "linux")]
                OsFileAsync::Uring(io) => io.sync_sync_all(&self.file),
            };
            match res {
                Err(IoError::Interrupted) => continue,
                other => return other,
            }
        }
    }
}

impl std::fmt::Debug for OsFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OsFile").field("file", &self.file).finish()
    }
}

impl StorageFile for OsFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let limit = self.fault_limit(OsOp::Read, true)?;
        let buf_len = buf.len();
        let read_buf: &mut [u8] = match limit {
            Some(max) => &mut buf[..max.min(buf_len)],
            None => buf,
        };
        if read_buf.is_empty() {
            return Ok(0);
        }
        self.raw_read_at(offset, read_buf)
    }

    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let limit = self.fault_limit(OsOp::Write, true)?;
        let slice = match limit {
            Some(max) => &data[..max.min(data.len())],
            None => data,
        };
        if slice.is_empty() {
            return Ok(0);
        }
        self.raw_write_at(offset, slice)
    }

    fn sync_all(&mut self) -> IoResult<()> {
        self.fault_limit(OsOp::Sync, false)?;
        self.raw_sync_all()
    }

    fn len(&self) -> IoResult<u64> {
        Ok(self.file.metadata().map_err(map_io_err)?.len())
    }

    fn set_len(&mut self, size: u64) -> IoResult<()> {
        match &self.async_io {
            OsFileAsync::Sync { .. } => self.file.set_len(size).map_err(map_io_err),
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(io) => io.sync_ftruncate(&self.file, size),
        }
    }
}

impl AsyncStorageFile for OsFile {
    fn submit_read_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        len: usize,
    ) -> IoResult<IoToken> {
        #[cfg(target_os = "linux")]
        {
            let direct = matches!(&self.async_io, OsFileAsync::Uring(io) if io.is_direct());
            if direct {
                let token = self.direct_async.reserve(buffer_id)?;
                let mut data = vec![0u8; len];
                let result = match self.read_at(offset, &mut data) {
                    Ok(n) => {
                        data.truncate(n);
                        Ok(data)
                    }
                    Err(err) => Err(err),
                };
                self.direct_async.pending.push_back(IoCompletion::Read {
                    token,
                    buffer_id,
                    offset,
                    result,
                });
                return Ok(token);
            }
            if matches!(&self.async_io, OsFileAsync::Uring(_)) {
                let limit = self.fault_limit(OsOp::Read, true)?;
                let effective_len = limit.map_or(len, |max| len.min(max));
                if let OsFileAsync::Uring(io) = &mut self.async_io {
                    return io.submit_read_async(
                        &self.file,
                        offset,
                        buffer_id,
                        effective_len,
                    );
                }
            }
        }
        let token = match &mut self.async_io {
            OsFileAsync::Sync {
                in_flight,
                next_token,
                ..
            } => {
                if !in_flight.insert(buffer_id) {
                    return Err(IoError::BufferInUse(buffer_id.0));
                }
                let token = IoToken(*next_token);
                *next_token = next_token.wrapping_add(1);
                token
            }
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(_) => unreachable!(),
        };
        let mut data = vec![0u8; len];
        let result = match self.read_at(offset, &mut data) {
            Ok(n) => {
                data.truncate(n);
                Ok(data)
            }
            Err(err) => Err(err),
        };
        if let OsFileAsync::Sync { pending, .. } = &mut self.async_io {
            pending.push_back(IoCompletion::Read {
                token,
                buffer_id,
                offset,
                result,
            });
        }
        Ok(token)
    }

    fn submit_write_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: &[u8],
    ) -> IoResult<IoToken> {
        self.submit_write_owned_at(offset, buffer_id, data.to_vec())
    }

    fn submit_write_owned_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: Vec<u8>,
    ) -> IoResult<IoToken> {
        #[cfg(target_os = "linux")]
        {
            let direct = matches!(&self.async_io, OsFileAsync::Uring(io) if io.is_direct());
            if direct {
                let token = self.direct_async.reserve(buffer_id)?;
                let result = self.write_at(offset, &data);
                self.direct_async.pending.push_back(IoCompletion::Write {
                    token,
                    buffer_id,
                    offset,
                    result,
                    data,
                });
                return Ok(token);
            }
            if matches!(&self.async_io, OsFileAsync::Uring(_)) {
                let limit = self.fault_limit(OsOp::Write, true)?;
                let write_len = limit.map_or(data.len(), |max| data.len().min(max));
                if let OsFileAsync::Uring(io) = &mut self.async_io {
                    return io.submit_write_owned_async(
                        &self.file,
                        offset,
                        buffer_id,
                        data,
                        write_len,
                    );
                }
            }
        }
        let token = match &mut self.async_io {
            OsFileAsync::Sync {
                in_flight,
                next_token,
                ..
            } => {
                if !in_flight.insert(buffer_id) {
                    return Err(IoError::BufferInUse(buffer_id.0));
                }
                let token = IoToken(*next_token);
                *next_token = next_token.wrapping_add(1);
                token
            }
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(_) => unreachable!(),
        };
        let result = self.write_at(offset, &data);
        if let OsFileAsync::Sync { pending, .. } = &mut self.async_io {
            pending.push_back(IoCompletion::Write {
                token,
                buffer_id,
                offset,
                result,
                data,
            });
        }
        Ok(token)
    }

    fn submit_sync_all(&mut self) -> IoResult<IoToken> {
        #[cfg(target_os = "linux")]
        {
            let direct = matches!(&self.async_io, OsFileAsync::Uring(io) if io.is_direct());
            if direct {
                let token = self.direct_async.alloc_token();
                let result = self.sync_all();
                self.direct_async.pending.push_back(IoCompletion::Sync {
                    token,
                    result,
                });
                return Ok(token);
            }
            if matches!(&self.async_io, OsFileAsync::Uring(_)) {
                self.fault_limit(OsOp::Sync, false)?;
                if let OsFileAsync::Uring(io) = &mut self.async_io {
                    return io.submit_sync_async(&self.file);
                }
            }
        }
        let token = match &mut self.async_io {
            OsFileAsync::Sync { next_token, .. } => {
                let token = IoToken(*next_token);
                *next_token = next_token.wrapping_add(1);
                token
            }
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(_) => unreachable!(),
        };
        let result = self.sync_all();
        if let OsFileAsync::Sync { pending, .. } = &mut self.async_io {
            pending.push_back(IoCompletion::Sync { token, result });
        }
        Ok(token)
    }

    fn poll_completion(&mut self) -> IoResult<Option<IoCompletion>> {
        #[cfg(target_os = "linux")]
        {
            let direct = matches!(&self.async_io, OsFileAsync::Uring(io) if io.is_direct());
            if direct {
                return Ok(self.direct_async.poll());
            }
        }
        match &mut self.async_io {
            OsFileAsync::Sync {
                pending, in_flight, ..
            } => {
                let completion = pending.pop_front();
                if let Some(done) = &completion {
                    match done {
                        IoCompletion::Read { buffer_id, .. }
                        | IoCompletion::Write { buffer_id, .. } => {
                            in_flight.remove(buffer_id);
                        }
                        IoCompletion::Sync { .. } => {}
                    }
                }
                Ok(completion)
            }
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(io) => io.poll_completion_async(),
        }
    }

    fn poll_completions(&mut self, max: usize) -> IoResult<Vec<IoCompletion>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        #[cfg(target_os = "linux")]
        {
            let direct = matches!(&self.async_io, OsFileAsync::Uring(io) if io.is_direct());
            if direct {
                return Ok(self.direct_async.poll_batch(max));
            }
        }
        match &mut self.async_io {
            OsFileAsync::Sync {
                pending, in_flight, ..
            } => {
                let mut out = Vec::new();
                while out.len() < max {
                    let Some(done) = pending.pop_front() else {
                        break;
                    };
                    match &done {
                        IoCompletion::Read { buffer_id, .. }
                        | IoCompletion::Write { buffer_id, .. } => {
                            in_flight.remove(buffer_id);
                        }
                        IoCompletion::Sync { .. } => {}
                    }
                    out.push(done);
                }
                Ok(out)
            }
            #[cfg(target_os = "linux")]
            OsFileAsync::Uring(io) => io.poll_completions_async(max),
        }
    }
}

/// Real OS environment rooted at a directory path.
#[derive(Debug)]
pub struct OsEnv {
    root: PathBuf,
    start: Instant,
    rng: DeterministicRng,
    scheduler: SimScheduler,
    network: SimNetwork,
    backend: OsIoBackend,
    #[cfg(target_os = "linux")]
    io: Option<Arc<OsIo>>,
    faults: Option<Arc<Mutex<FaultInjector>>>,
}

impl OsEnv {
    pub fn new(root: PathBuf) -> IoResult<Self> {
        Self::new_with_backend(root, OsIoBackend::Sync)
    }

    pub fn new_with_io_uring(root: PathBuf) -> IoResult<Self> {
        Self::new_with_backend(root, OsIoBackend::IoUring)
    }

    pub fn new_with_backend(root: PathBuf, backend: OsIoBackend) -> IoResult<Self> {
        Self::build(root, backend, None)
    }

    /// Creates an environment with a deterministic fault script attached to all files
    /// and file-manager operations. Uses the synchronous backend.
    pub fn with_faults(root: PathBuf, faults: FaultInjector) -> IoResult<Self> {
        Self::with_faults_and_backend(root, faults, OsIoBackend::Sync)
    }

    pub fn with_faults_and_backend(
        root: PathBuf,
        faults: FaultInjector,
        backend: OsIoBackend,
    ) -> IoResult<Self> {
        Self::build(root, backend, Some(Arc::new(Mutex::new(faults))))
    }

    fn build(
        root: PathBuf,
        backend: OsIoBackend,
        faults: Option<Arc<Mutex<FaultInjector>>>,
    ) -> IoResult<Self> {
        create_dir_all_durable(&root)?;

        #[cfg(target_os = "linux")]
        let io = match backend {
            OsIoBackend::Sync => None,
            OsIoBackend::IoUring => Some(Arc::new(OsIo::new()?)),
            OsIoBackend::IoUringDirect => Some(Arc::new(OsIo::new_direct()?)),
        };
        #[cfg(not(target_os = "linux"))]
        if backend != OsIoBackend::Sync {
            return Err(IoError::InvalidInput(
                "io_uring is only supported on Linux".to_string(),
            ));
        }

        Ok(Self {
            root,
            start: Instant::now(),
            rng: DeterministicRng::new(0xA710_0001),
            scheduler: SimScheduler::default(),
            network: SimNetwork::default(),
            backend,
            #[cfg(target_os = "linux")]
            io,
            faults,
        })
    }

    pub fn backend(&self) -> OsIoBackend {
        self.backend
    }

    fn resolve(&self, path: &str) -> PathBuf {
        self.root.join(path)
    }

    /// Applies scripted env-level faults: retries `Interrupted`, fails before mutation on
    /// `NoSpace`/`Io`, and ignores short-I/O caps on metadata operations.
    fn env_fault(&self, op: OsOp) -> IoResult<()> {
        let Some(faults) = &self.faults else {
            return Ok(());
        };
        let mut guard = faults.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            match guard.next_fault(op) {
                None => return Ok(()),
                Some(OsFault::Interrupted) => continue,
                Some(OsFault::NoSpace) => return Err(IoError::NoSpace),
                Some(OsFault::Io) => return Err(IoError::Other("injected EIO".to_string())),
                Some(OsFault::ShortRead(_)) | Some(OsFault::ShortWrite(_)) => return Ok(()),
            }
        }
    }
}

impl Environment for OsEnv {
    type File = OsFile;

    fn now(&self) -> VirtualTimestamp {
        let nanos = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        VirtualTimestamp(nanos)
    }

    fn advance_time(&mut self, _ticks: u64) {}

    fn random_u64(&mut self) -> u64 {
        self.rng.next_u64()
    }

    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        self.env_fault(OsOp::Open)?;
        let full = self.resolve(path);
        let existed = full.exists();
        if let Some(parent) = full.parent() {
            create_dir_all_durable(parent)?;
        }
        let mut options = OpenOptions::new();
        options.create(true).read(true).write(true);
        let file = {
            #[cfg(target_os = "linux")]
            let direct_required = self.io.as_ref().is_some_and(|io| io.is_direct());
            loop {
                let opened = (|| -> io::Result<File> {
                    #[cfg(target_os = "linux")]
                    {
                        use std::os::unix::fs::OpenOptionsExt;
                        const O_DIRECT: i32 = 0x4000;
                        if direct_required {
                            return match options.clone().custom_flags(O_DIRECT).open(&full) {
                                Ok(file) => Ok(file),
                                Err(err) if err.raw_os_error() == Some(22) => {
                                    options.open(&full)
                                }
                                Err(err) => Err(err),
                            };
                        }
                    }
                    options.open(&full)
                })();
                match opened {
                    Ok(file) => break file,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(map_io_err(err)),
                }
            }
        };
        let async_io = {
            #[cfg(target_os = "linux")]
            {
                match &self.io {
                    Some(io) => OsFileAsync::Uring(Arc::clone(io)),
                    None => OsFileAsync::sync(),
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                OsFileAsync::sync()
            }
        };
        if !existed {
            if let Some(parent) = full.parent() {
                sync_directory(parent)?;
            }
        }
        Ok(OsFile {
            file,
            async_io,
            direct_async: DirectAsyncState::new(),
            faults: self.faults.as_ref().map(Arc::clone),
        })
    }

    fn file_exists(&self, path: &str) -> bool {
        self.resolve(path).exists()
    }

    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        self.env_fault(OsOp::Remove)?;
        let full = self.resolve(path);
        loop {
            match fs::remove_file(&full) {
                Ok(()) => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(map_io_err(err)),
            }
        }
        if let Some(parent) = full.parent() {
            sync_directory(parent)?;
        }
        Ok(())
    }

    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        self.env_fault(OsOp::Rename)?;
        let src = self.resolve(from);
        let dst = self.resolve(to);
        if let Some(parent) = dst.parent() {
            create_dir_all_durable(parent)?;
        }
        loop {
            match fs::rename(&src, &dst) {
                Ok(()) => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(map_io_err(err)),
            }
        }
        if let Some(parent) = dst.parent() {
            sync_directory(parent)?;
        }
        if let Some(src_parent) = src.parent() {
            if dst.parent() != Some(src_parent) {
                sync_directory(src_parent)?;
            }
        }
        Ok(())
    }

    fn list_files(&self) -> Vec<String> {
        let mut out = Vec::new();
        collect_files_recursive(&self.root, &self.root, &mut out);
        out.sort();
        out
    }

    fn scheduler(&mut self) -> &mut dyn Scheduler {
        &mut self.scheduler
    }

    fn network(&mut self) -> &mut dyn Network {
        &mut self.network
    }
}

/// Creates `dir` and missing parents, fsyncing each newly created directory's parent entry.
fn create_dir_all_durable(dir: &std::path::Path) -> IoResult<()> {
    if dir.as_os_str().is_empty() || dir.is_dir() {
        return Ok(());
    }
    if let Some(parent) = dir.parent() {
        if !parent.as_os_str().is_empty() {
            create_dir_all_durable(parent)?;
        }
    }
    match fs::create_dir(dir) {
        Ok(()) => {
            if let Some(parent) = dir.parent() {
                if !parent.as_os_str().is_empty() {
                    sync_directory(parent)?;
                }
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists && dir.is_dir() => Ok(()),
        Err(err) => Err(map_io_err(err)),
    }
}

/// Makes a directory entry update durable by fsyncing the directory that contains it.
///
/// `OsEnv` calls this after `rename_file` and `remove_file` so a power loss cannot revert
/// an atomic manifest/SST replacement or resurrect a deleted file unexpectedly.
fn sync_directory(dir: &std::path::Path) -> IoResult<()> {
    #[cfg(unix)]
    {
        let file = File::open(dir).map_err(map_io_err)?;
        loop {
            match file.sync_all() {
                Ok(()) => return Ok(()),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(map_io_err(err)),
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

fn collect_files_recursive(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files_recursive(root, &path, out);
        } else if let Ok(rel) = path.strip_prefix(root) {
            let normalized = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push(normalized);
        }
    }
}
