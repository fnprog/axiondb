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

/// I/O error surfaced across simulated and OS environments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoError {
    NotFound,
    Interrupted,
    UnexpectedEof,
    InvalidInput(String),
    Other(String),
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IoError::NotFound => write!(f, "resource not found"),
            IoError::Interrupted => write!(f, "operation interrupted"),
            IoError::UnexpectedEof => write!(f, "unexpected end of file"),
            IoError::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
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
