//! Environment wrapper shared by the sync authority store and search snapshots.
//!
//! A data directory is either plaintext (`OsEnv`) or fully encrypted with
//! `axion_crypto::EncryptedEnv`. A marker file records encrypted mode so a
//! missing key never falls back to opening ciphertext as plaintext and a key
//! never silently encrypts/decrypts over legacy plaintext files.

use std::fs;
use std::io;
use std::path::Path;

use axion_crypto::{CryptoAlgorithm, CryptoKey, EncryptedEnv, EncryptedFile};
use axion_hal::{
    Environment, IoError, IoResult, Network, OsEnv, OsFile, Scheduler, StorageFile,
    VirtualTimestamp,
};

pub(crate) const ENCRYPTED_MARKER: &str = ".axion-sync-encrypted";

pub enum ServerFile {
    Plain(OsFile),
    Encrypted(EncryptedFile<OsFile>),
}

impl StorageFile for ServerFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        match self {
            ServerFile::Plain(file) => file.read_at(offset, buf),
            ServerFile::Encrypted(file) => file.read_at(offset, buf),
        }
    }

    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        match self {
            ServerFile::Plain(file) => file.write_at(offset, data),
            ServerFile::Encrypted(file) => file.write_at(offset, data),
        }
    }

    fn sync_all(&mut self) -> IoResult<()> {
        match self {
            ServerFile::Plain(file) => file.sync_all(),
            ServerFile::Encrypted(file) => file.sync_all(),
        }
    }

    fn len(&self) -> IoResult<u64> {
        match self {
            ServerFile::Plain(file) => file.len(),
            ServerFile::Encrypted(file) => file.len(),
        }
    }

    fn set_len(&mut self, size: u64) -> IoResult<()> {
        match self {
            ServerFile::Plain(file) => file.set_len(size),
            ServerFile::Encrypted(file) => file.set_len(size),
        }
    }
}

pub enum ServerEnv {
    Plain(OsEnv),
    Encrypted(EncryptedEnv<OsEnv>),
}

impl ServerEnv {
    pub fn open(
        dir: &Path,
        key: Option<CryptoKey>,
        algorithm: CryptoAlgorithm,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)
            .map_err(|err| io::Error::new(err.kind(), format!("failed to open data dir: {err}")))?;
        let marker = dir.join(ENCRYPTED_MARKER);
        match key {
            Some(key) => {
                if !marker.exists() {
                    if has_sync_data_files(dir)? {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!(
                                "sync data dir {} contains plaintext sync/search files; refusing to open with a data key (migrate explicitly)",
                                dir.display()
                            ),
                        ));
                    }
                    fs::write(&marker, b"axion-sync-encrypted v1\n").map_err(|err| {
                        io::Error::new(
                            err.kind(),
                            format!("failed to write encrypted sync marker: {err}"),
                        )
                    })?;
                }
                let inner = OsEnv::new(dir.to_path_buf()).map_err(io_err)?;
                Ok(Self::Encrypted(EncryptedEnv::new_with_algorithm(
                    inner, key, algorithm,
                )))
            }
            None => {
                if marker.exists() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "sync data dir {} is encrypted; configure a data key (fail closed, no plaintext fallback)",
                            dir.display()
                        ),
                    ));
                }
                Ok(Self::Plain(OsEnv::new(dir.to_path_buf()).map_err(io_err)?))
            }
        }
    }

}

fn io_err(err: IoError) -> io::Error {
    io::Error::new(io::ErrorKind::Other, err.to_string())
}

fn has_sync_data_files(dir: &Path) -> io::Result<bool> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == ENCRYPTED_MARKER {
            continue;
        }
        if name.starts_with("sync_auth.") || name.starts_with("search_") {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Environment for ServerEnv {
    type File = ServerFile;

    fn now(&self) -> VirtualTimestamp {
        match self {
            ServerEnv::Plain(env) => env.now(),
            ServerEnv::Encrypted(env) => env.now(),
        }
    }

    fn advance_time(&mut self, ticks: u64) {
        match self {
            ServerEnv::Plain(env) => env.advance_time(ticks),
            ServerEnv::Encrypted(env) => env.advance_time(ticks),
        }
    }

    fn random_u64(&mut self) -> u64 {
        match self {
            ServerEnv::Plain(env) => env.random_u64(),
            ServerEnv::Encrypted(env) => env.random_u64(),
        }
    }

    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        match self {
            ServerEnv::Plain(env) => env.open_file(path).map(ServerFile::Plain),
            ServerEnv::Encrypted(env) => env.open_file(path).map(ServerFile::Encrypted),
        }
    }

    fn file_exists(&self, path: &str) -> bool {
        match self {
            ServerEnv::Plain(env) => env.file_exists(path),
            ServerEnv::Encrypted(env) => env.file_exists(path),
        }
    }

    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        match self {
            ServerEnv::Plain(env) => env.remove_file(path),
            ServerEnv::Encrypted(env) => env.remove_file(path),
        }
    }

    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        match self {
            ServerEnv::Plain(env) => env.rename_file(from, to),
            ServerEnv::Encrypted(env) => env.rename_file(from, to),
        }
    }

    fn list_files(&self) -> Vec<String> {
        match self {
            ServerEnv::Plain(env) => env.list_files(),
            ServerEnv::Encrypted(env) => env.list_files(),
        }
    }

    fn scheduler(&mut self) -> &mut dyn Scheduler {
        match self {
            ServerEnv::Plain(env) => env.scheduler(),
            ServerEnv::Encrypted(env) => env.scheduler(),
        }
    }

    fn network(&mut self) -> &mut dyn Network {
        match self {
            ServerEnv::Plain(env) => env.network(),
            ServerEnv::Encrypted(env) => env.network(),
        }
    }
}
