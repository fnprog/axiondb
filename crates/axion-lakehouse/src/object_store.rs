//! Object-store trait plus in-memory, `OsEnv` local-directory, and `SimEnv` backends.
//!
//! Object versions are opaque monotonic `u64` counters stored in an 8-byte envelope header.
//! Backends implement single-writer conditional compare-and-swap; local-directory writes are
//! staged through a temp object and renamed into place.

use std::collections::BTreeMap;
use std::path::Path;

use axion_hal::{crc32c, Environment, OsEnv, StorageFile};

use crate::error::StoreError;

const HEADER_LEN: usize = 8;

/// Metadata for one stored object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub version: u64,
    pub size: u64,
}

/// Minimal immutable-object store with versioned conditional updates.
pub trait ObjectStore {
    /// Unconditional put; returns the new object version (increments an existing object).
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError>;
    /// Stores `data` only if `key` does not exist. Returns `Some(version)` on create, `None` if present.
    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError>;
    /// Compare-and-swap: `expected = None` requires absence, `Some(v)` requires version `v`.
    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError>;
    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError>;
    /// Reads `[offset, offset + len)` clamped to the object payload; no error past EOF.
    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError>;
    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError>;
    /// Lists objects whose key starts with `prefix`, sorted by key.
    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError>;
    fn delete(&mut self, key: &str) -> Result<(), StoreError>;
}

pub(crate) fn validate_key(key: &str) -> Result<(), StoreError> {
    if key.is_empty() || key.starts_with('/') || key.contains('\\') || key.contains("//") {
        return Err(StoreError::InvalidInput(format!(
            "invalid object key {key:?}"
        )));
    }
    if key.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(StoreError::InvalidInput(format!(
            "invalid object key {key:?}"
        )));
    }
    for part in key.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(StoreError::InvalidInput(format!(
                "invalid object key {key:?}"
            )));
        }
    }
    Ok(())
}

fn clamp_range(len: u64, offset: u64, want: u64) -> std::ops::Range<usize> {
    if offset >= len {
        return 0..0;
    }
    let start = offset as usize;
    let end = offset.saturating_add(want).min(len) as usize;
    start..end
}

fn encode_envelope(version: u64, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + data.len());
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(data);
    out
}

fn decode_envelope(bytes: &[u8]) -> Result<(u64, &[u8]), StoreError> {
    if bytes.len() < HEADER_LEN {
        return Err(StoreError::InvalidInput(
            "malformed object: shorter than 8-byte version header".to_string(),
        ));
    }
    let version = u64::from_le_bytes(bytes[..HEADER_LEN].try_into().unwrap());
    if version == 0 {
        return Err(StoreError::InvalidInput(
            "malformed object: version 0 is invalid".to_string(),
        ));
    }
    Ok((version, &bytes[HEADER_LEN..]))
}

/// In-memory sorted object store useful for tests and ephemeral catalogs.
#[derive(Debug, Default, Clone)]
pub struct MemoryObjectStore {
    objects: BTreeMap<String, (u64, Vec<u8>)>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemoryObjectStore {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let version = self.objects.get(key).map_or(1, |(v, _)| v + 1);
        self.objects
            .insert(key.to_string(), (version, data.to_vec()));
        Ok(version)
    }

    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        validate_key(key)?;
        if self.objects.contains_key(key) {
            return Ok(None);
        }
        self.objects.insert(key.to_string(), (1, data.to_vec()));
        Ok(Some(1))
    }

    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let actual = self.objects.get(key).map(|(v, _)| *v);
        if actual != expected {
            return Err(StoreError::Conflict { expected, actual });
        }
        let version = actual.map_or(1, |v| v + 1);
        self.objects
            .insert(key.to_string(), (version, data.to_vec()));
        Ok(version)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        self.objects
            .get(key)
            .map(|(_, data)| data.clone())
            .ok_or(StoreError::NotFound)
    }

    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        let (_, data) = self.objects.get(key).ok_or(StoreError::NotFound)?;
        let range = clamp_range(data.len() as u64, offset, len);
        Ok(data[range].to_vec())
    }

    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        validate_key(key)?;
        let (version, data) = self.objects.get(key).ok_or(StoreError::NotFound)?;
        Ok(ObjectMeta {
            key: key.to_string(),
            version: *version,
            size: data.len() as u64,
        })
    }

    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut out = Vec::new();
        for (key, (version, data)) in &self.objects {
            if key.starts_with(prefix) {
                out.push(ObjectMeta {
                    key: key.clone(),
                    version: *version,
                    size: data.len() as u64,
                });
            }
        }
        Ok(out)
    }

    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        self.objects
            .remove(key)
            .map(|_| ())
            .ok_or(StoreError::NotFound)
    }
}

/// Object store over any HAL [`Environment`] (`SimEnv` for crash DST, `OsEnv` for real files).
pub struct EnvObjectStore<E: Environment> {
    env: E,
    temp_seq: u64,
}

impl<E: Environment> EnvObjectStore<E> {
    pub fn new(env: E) -> Self {
        Self { env, temp_seq: 0 }
    }

    pub fn env(&self) -> &E {
        &self.env
    }

    pub fn env_mut(&mut self) -> &mut E {
        &mut self.env
    }

    pub fn into_env(self) -> E {
        self.env
    }

    fn exists(&self, key: &str) -> bool {
        self.env.file_exists(key)
    }

    fn read_raw(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        if !self.exists(key) {
            return Err(StoreError::NotFound);
        }
        let file = self.env.open_file(key)?;
        let len = file.len()? as usize;
        let mut buf = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut buf)?;
        }
        Ok(buf)
    }

    fn write_raw(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        validate_key(key)?;
        self.temp_seq += 1;
        let temp_key = format!(
            ".tmp/{:08x}-{}-{}",
            crc32c(key.as_bytes()),
            self.temp_seq,
            key.len()
        );
        let result = (|| -> Result<(), StoreError> {
            let mut file = self.env.open_file(&temp_key)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes)?;
            file.sync_all()?;
            self.env.rename_file(&temp_key, key)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.env.remove_file(&temp_key);
        }
        result
    }

    fn envelope_meta(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        validate_key(key)?;
        if !self.exists(key) {
            return Err(StoreError::NotFound);
        }
        let file = self.env.open_file(key)?;
        let len = file.len()?;
        if len < HEADER_LEN as u64 {
            return Err(StoreError::InvalidInput(
                "malformed object: shorter than 8-byte version header".to_string(),
            ));
        }
        let mut header = [0u8; HEADER_LEN];
        file.read_exact_at(0, &mut header)?;
        let version = u64::from_le_bytes(header);
        if version == 0 {
            return Err(StoreError::InvalidInput(
                "malformed object: version 0 is invalid".to_string(),
            ));
        }
        Ok(ObjectMeta {
            key: key.to_string(),
            version,
            size: len - HEADER_LEN as u64,
        })
    }
}

impl<E: Environment> ObjectStore for EnvObjectStore<E> {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let version = match self.envelope_meta(key) {
            Ok(meta) => meta.version + 1,
            Err(StoreError::NotFound) => 1,
            Err(err) => return Err(err),
        };
        self.write_raw(key, &encode_envelope(version, data))?;
        Ok(version)
    }

    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        validate_key(key)?;
        if self.exists(key) {
            return Ok(None);
        }
        self.write_raw(key, &encode_envelope(1, data))?;
        Ok(Some(1))
    }

    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let actual = match self.envelope_meta(key) {
            Ok(meta) => Some(meta.version),
            Err(StoreError::NotFound) => None,
            Err(err) => return Err(err),
        };
        if actual != expected {
            return Err(StoreError::Conflict { expected, actual });
        }
        let version = actual.map_or(1, |v| v + 1);
        self.write_raw(key, &encode_envelope(version, data))?;
        Ok(version)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        let raw = self.read_raw(key)?;
        let (_, payload) = decode_envelope(&raw)?;
        Ok(payload.to_vec())
    }

    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        let meta = self.envelope_meta(key)?;
        let range = clamp_range(meta.size, offset, len);
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let file = self.env.open_file(key)?;
        let mut out = vec![0u8; range.len()];
        file.read_exact_at(HEADER_LEN as u64 + range.start as u64, &mut out)?;
        Ok(out)
    }

    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.envelope_meta(key)
    }

    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut keys: Vec<String> = self
            .env
            .list_files()
            .into_iter()
            .filter(|key| !key.starts_with(".tmp/") && key.starts_with(prefix))
            .collect();
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            out.push(self.envelope_meta(&key)?);
        }
        Ok(out)
    }

    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        if !self.exists(key) {
            return Err(StoreError::NotFound);
        }
        self.env.remove_file(key)?;
        Ok(())
    }
}

/// Local directory object store backed by `OsEnv` (all file I/O stays inside `axion-hal`).
pub struct LocalObjectStore {
    inner: EnvObjectStore<OsEnv>,
}

impl LocalObjectStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let env = OsEnv::new(root.as_ref().to_path_buf())?;
        Ok(Self {
            inner: EnvObjectStore::new(env),
        })
    }

    pub fn env(&self) -> &OsEnv {
        self.inner.env()
    }

    pub fn env_mut(&mut self) -> &mut OsEnv {
        self.inner.env_mut()
    }
}

impl ObjectStore for LocalObjectStore {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        self.inner.put(key, data)
    }

    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        self.inner.put_if_absent(key, data)
    }

    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        self.inner.cas(key, expected, data)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        self.inner.get(key)
    }

    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        self.inner.get_range(key, offset, len)
    }

    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key)
    }

    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix)
    }

    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key)
    }
}
