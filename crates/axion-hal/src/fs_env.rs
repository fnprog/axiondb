//! Real OS filesystem environment implementation (`OsEnv` / `OsFile`).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::Instant;

use crate::rng::DeterministicRng;
use crate::sim::{SimNetwork, SimScheduler};
use crate::traits::{
    Environment, IoError, IoResult, Network, Scheduler, StorageFile, VirtualTimestamp,
};

fn map_io_err(err: io::Error) -> IoError {
    match err.kind() {
        io::ErrorKind::NotFound => IoError::NotFound,
        io::ErrorKind::Interrupted => IoError::Interrupted,
        io::ErrorKind::UnexpectedEof => IoError::UnexpectedEof,
        io::ErrorKind::InvalidInput => IoError::InvalidInput(err.to_string()),
        _ => IoError::Other(err.to_string()),
    }
}

/// OS-backed storage file using `std::fs::File`.
#[derive(Debug)]
pub struct OsFile {
    file: File,
}

impl StorageFile for OsFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        let mut f = &self.file;
        f.seek(SeekFrom::Start(offset)).map_err(map_io_err)?;
        f.read(buf).map_err(map_io_err)
    }

    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        self.file.seek(SeekFrom::Start(offset)).map_err(map_io_err)?;
        self.file.write(data).map_err(map_io_err)
    }

    fn sync_all(&mut self) -> IoResult<()> {
        self.file.sync_all().map_err(map_io_err)
    }

    fn len(&self) -> IoResult<u64> {
        Ok(self.file.metadata().map_err(map_io_err)?.len())
    }

    fn set_len(&mut self, size: u64) -> IoResult<()> {
        self.file.set_len(size).map_err(map_io_err)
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
}

impl OsEnv {
    pub fn new(root: PathBuf) -> IoResult<Self> {
        fs::create_dir_all(&root).map_err(map_io_err)?;
        Ok(Self {
            root,
            start: Instant::now(),
            rng: DeterministicRng::new(0xA710_0001),
            scheduler: SimScheduler::default(),
            network: SimNetwork::default(),
        })
    }

    fn resolve(&self, path: &str) -> PathBuf {
        self.root.join(path)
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
        let full = self.resolve(path);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).map_err(map_io_err)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(full)
            .map_err(map_io_err)?;
        Ok(OsFile { file })
    }

    fn file_exists(&self, path: &str) -> bool {
        self.resolve(path).exists()
    }

    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        fs::remove_file(self.resolve(path)).map_err(map_io_err)
    }

    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        let dst = self.resolve(to);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).map_err(map_io_err)?;
        }
        fs::rename(self.resolve(from), dst).map_err(map_io_err)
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
