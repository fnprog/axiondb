//! Core Hardware Abstraction Layer (HAL) traits for deterministic execution.

use std::fmt;

/// Monotonic virtual timestamp (in nanoseconds or simulation ticks).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct VirtualTimestamp(pub u64);

impl VirtualTimestamp {
    pub const ZERO: Self = Self(0);

    pub const fn as_ticks(self) -> u64 {
        self.0
    }

    pub const fn saturating_add(self, delta: u64) -> Self {
        Self(self.0.saturating_add(delta))
    }
}

/// Identifier of an in-flight asynchronous I/O request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IoToken(pub u64);

/// Caller-chosen identifier of an I/O buffer. A buffer id may not be reused until its
/// asynchronous completion has been reaped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BufferId(pub u64);

/// Completion delivered for an asynchronous I/O submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoCompletion {
    Read {
        token: IoToken,
        buffer_id: BufferId,
        offset: u64,
        result: IoResult<Vec<u8>>,
    },
    Write {
        token: IoToken,
        buffer_id: BufferId,
        offset: u64,
        result: IoResult<usize>,
        /// Returns the submitted buffer allocation to the caller so it can be reused
        /// without an extra copy.
        data: Vec<u8>,
    },
    Sync {
        token: IoToken,
        result: IoResult<()>,
    },
}

impl IoCompletion {
    pub fn token(&self) -> IoToken {
        match self {
            IoCompletion::Read { token, .. }
            | IoCompletion::Write { token, .. }
            | IoCompletion::Sync { token, .. } => *token,
        }
    }
}

/// I/O error surfaced across simulated and OS environments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoError {
    NotFound,
    Interrupted,
    UnexpectedEof,
    NoSpace,
    InvalidInput(String),
    BufferInUse(u64),
    Other(String),
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IoError::NotFound => write!(f, "resource not found"),
            IoError::Interrupted => write!(f, "operation interrupted"),
            IoError::UnexpectedEof => write!(f, "unexpected end of file"),
            IoError::NoSpace => write!(f, "no space left on device"),
            IoError::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            IoError::BufferInUse(id) => write!(
                f,
                "buffer id {id} reused before its previous I/O completion was reaped"
            ),
            IoError::Other(msg) => write!(f, "io error: {msg}"),
        }
    }
}

impl std::error::Error for IoError {}

pub type IoResult<T> = Result<T, IoError>;

/// Positional storage file abstraction.
pub trait StorageFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize>;
    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize>;
    fn sync_all(&mut self) -> IoResult<()>;
    fn len(&self) -> IoResult<u64>;
    fn set_len(&mut self, size: u64) -> IoResult<()>;

    fn is_empty(&self) -> IoResult<bool> {
        Ok(self.len()? == 0)
    }

    fn write_all_at(&mut self, mut offset: u64, mut data: &[u8]) -> IoResult<()> {
        while !data.is_empty() {
            let n = self.write_at(offset, data)?;
            if n == 0 {
                return Err(IoError::Other("zero-byte write progress".to_string()));
            }
            offset += n as u64;
            data = &data[n..];
        }
        Ok(())
    }

    fn read_exact_at(&self, mut offset: u64, mut buf: &mut [u8]) -> IoResult<()> {
        while !buf.is_empty() {
            let n = self.read_at(offset, buf)?;
            if n == 0 {
                return Err(IoError::UnexpectedEof);
            }
            offset += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }
}

/// Asynchronous positional I/O submission/completion contract.
///
/// Buffer ownership rule: once a `BufferId` is submitted, the backend owns it until the
/// matching completion is reaped from `poll_completion`. Reusing an in-flight buffer id
/// must return `IoError::BufferInUse`.
pub trait AsyncStorageFile {
    fn submit_read_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        len: usize,
    ) -> IoResult<IoToken>;
    fn submit_write_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: &[u8],
    ) -> IoResult<IoToken>;
    /// Submits an owned write buffer without copying; backends that can pin the
    /// allocation return it in `IoCompletion::Write { data, .. }` on completion.
    fn submit_write_owned_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: Vec<u8>,
    ) -> IoResult<IoToken> {
        self.submit_write_at(offset, buffer_id, &data)
    }
    fn submit_sync_all(&mut self) -> IoResult<IoToken>;
    fn poll_completion(&mut self) -> IoResult<Option<IoCompletion>>;

    /// Drains up to `max` completions, blocking only until at least one completion is
    /// available when requests are in flight. Backends may return fewer than `max`
    /// completions even with requests still in flight, so callers should loop until
    /// they have collected the expected count.
    fn poll_completions(&mut self, max: usize) -> IoResult<Vec<IoCompletion>> {
        let mut out = Vec::new();
        while out.len() < max {
            match self.poll_completion()? {
                Some(completion) => out.push(completion),
                None => break,
            }
        }
        Ok(out)
    }
}

/// Deterministic task/timer scheduler interface.
pub trait Scheduler {
    fn schedule_after(&mut self, now: VirtualTimestamp, delay_ticks: u64, task_id: u64)
        -> VirtualTimestamp;
    fn pop_due(&mut self, now: VirtualTimestamp) -> Option<u64>;
    fn next_due(&self) -> Option<VirtualTimestamp>;
    fn pending_count(&self) -> usize;
}

/// Deterministic message-passing network interface.
pub trait Network {
    fn send(&mut self, from: u64, to: u64, payload: Vec<u8>) -> IoResult<()>;
    fn recv(&mut self, node_id: u64) -> Option<(u64, Vec<u8>)>;
}

/// Unified environment boundary for storage, time, PRNG, scheduling, and network.
pub trait Environment {
    type File: StorageFile;

    fn now(&self) -> VirtualTimestamp;
    fn advance_time(&mut self, ticks: u64);
    fn random_u64(&mut self) -> u64;
    fn open_file(&mut self, path: &str) -> IoResult<Self::File>;
    fn file_exists(&self, path: &str) -> bool;
    fn remove_file(&mut self, path: &str) -> IoResult<()>;
    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()>;
    fn list_files(&self) -> Vec<String>;
    fn scheduler(&mut self) -> &mut dyn Scheduler;
    fn network(&mut self) -> &mut dyn Network;
}
