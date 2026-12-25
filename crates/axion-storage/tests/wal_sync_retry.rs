use std::cell::Cell;
use std::rc::Rc;

use axion_hal::{
    Environment, FaultConfig, IoError, IoResult, Network, Scheduler, SimEnv, SimFile, StorageFile,
    VirtualTimestamp,
};
use axion_storage::{LsmConfig, LsmStore, StorageEngine, SyncPolicy};

struct OnceSyncFailEnv {
    inner: SimEnv,
    fail_next_sync: Rc<Cell<bool>>,
}

struct OnceSyncFailFile {
    inner: SimFile,
    fail_next_sync: Rc<Cell<bool>>,
}

impl Environment for OnceSyncFailEnv {
    type File = OnceSyncFailFile;
    fn now(&self) -> VirtualTimestamp { self.inner.now() }
    fn advance_time(&mut self, ticks: u64) { self.inner.advance_time(ticks) }
    fn random_u64(&mut self) -> u64 { self.inner.random_u64() }
    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        Ok(OnceSyncFailFile {
            inner: self.inner.open_file(path)?,
            fail_next_sync: Rc::clone(&self.fail_next_sync),
        })
    }
    fn file_exists(&self, path: &str) -> bool { self.inner.file_exists(path) }
    fn remove_file(&mut self, path: &str) -> IoResult<()> { self.inner.remove_file(path) }
    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> { self.inner.rename_file(from, to) }
    fn list_files(&self) -> Vec<String> { self.inner.list_files() }
    fn scheduler(&mut self) -> &mut dyn Scheduler { self.inner.scheduler() }
    fn network(&mut self) -> &mut dyn Network { self.inner.network() }
}

impl StorageFile for OnceSyncFailFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> { self.inner.read_at(offset, buf) }
    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> { self.inner.write_at(offset, data) }
    fn sync_all(&mut self) -> IoResult<()> {
        if self.fail_next_sync.replace(false) {
            return Err(IoError::Interrupted);
        }
        self.inner.sync_all()
    }
    fn len(&self) -> IoResult<u64> { self.inner.len() }
    fn set_len(&mut self, size: u64) -> IoResult<()> { self.inner.set_len(size) }
}

#[test]
fn test_lsm_always_retries_interrupted_wal_sync() {
    let fail_next_sync = Rc::new(Cell::new(false));
    let mut env = OnceSyncFailEnv {
        inner: SimEnv::new(9705, FaultConfig::lossless()),
        fail_next_sync: Rc::clone(&fail_next_sync),
    };
    let prefix = "lsm_sync_retry";
    let config = LsmConfig {
        sync_policy: SyncPolicy::Always,
        ..LsmConfig::default()
    };
    let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    store.put(b"k1", b"v1").unwrap();
    // Arm one transient EINTR-like sync failure; Always must retry instead of
    // returning an error while the complete WAL frame stays buffered for a
    // later sync to leak it.
    fail_next_sync.set(true);
    store.put(b"k2", b"v2").unwrap();
    assert!(!fail_next_sync.get());
    drop(store);
    env.inner.crash();
    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(reopened.get(b"k2").unwrap(), Some(b"v2".to_vec()));
}
