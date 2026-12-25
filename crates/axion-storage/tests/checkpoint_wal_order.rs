use std::cell::Cell;
use std::rc::Rc;

use axion_hal::{
    Environment, FaultConfig, IoError, IoResult, Network, Scheduler, SimEnv, SimFile, StorageFile,
    VirtualTimestamp,
};
use axion_storage::{LsmConfig, LsmStore, StorageEngine, SyncPolicy};

struct FailWalEnv {
    inner: SimEnv,
    fail_path: String,
    fail_enabled: Rc<Cell<bool>>,
}

impl FailWalEnv {
    fn crash(&mut self) {
        self.inner.crash();
    }
}

impl Environment for FailWalEnv {
    type File = FailWalFile;
    fn now(&self) -> VirtualTimestamp { self.inner.now() }
    fn advance_time(&mut self, ticks: u64) { self.inner.advance_time(ticks) }
    fn random_u64(&mut self) -> u64 { self.inner.random_u64() }
    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        let file = self.inner.open_file(path)?;
        Ok(FailWalFile {
            inner: file,
            path: path.to_string(),
            fail_path: self.fail_path.clone(),
            fail_enabled: Rc::clone(&self.fail_enabled),
        })
    }
    fn file_exists(&self, path: &str) -> bool { self.inner.file_exists(path) }
    fn remove_file(&mut self, path: &str) -> IoResult<()> { self.inner.remove_file(path) }
    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> { self.inner.rename_file(from, to) }
    fn list_files(&self) -> Vec<String> { self.inner.list_files() }
    fn scheduler(&mut self) -> &mut dyn Scheduler { self.inner.scheduler() }
    fn network(&mut self) -> &mut dyn Network { self.inner.network() }
}

struct FailWalFile {
    inner: SimFile,
    path: String,
    fail_path: String,
    fail_enabled: Rc<Cell<bool>>,
}

impl StorageFile for FailWalFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> { self.inner.read_at(offset, buf) }
    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        if self.path == self.fail_path && self.fail_enabled.get() {
            return Err(IoError::NoSpace);
        }
        self.inner.write_at(offset, data)
    }
    fn sync_all(&mut self) -> IoResult<()> { self.inner.sync_all() }
    fn len(&self) -> IoResult<u64> { self.inner.len() }
    fn set_len(&mut self, size: u64) -> IoResult<()> { self.inner.set_len(size) }
}

#[test]
fn test_checkpoint_creates_new_wal_before_manifest_commit() {
    let fail_enabled = Rc::new(Cell::new(true));
    let mut env = FailWalEnv {
        inner: SimEnv::new(9704, FaultConfig::lossless()),
        fail_path: "ckpt_order.wal.0000000000000002".to_string(),
        fail_enabled: Rc::clone(&fail_enabled),
    };
    let prefix = "ckpt_order";
    let config = LsmConfig {
        sync_policy: SyncPolicy::Always,
        manifest_backup: true,
        ..LsmConfig::default()
    };
    let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    store.put(b"k1", b"v1").unwrap();
    let err = store.checkpoint(&mut env).unwrap_err();
    assert_eq!(err, IoError::NoSpace);
    fail_enabled.set(false);
    store.put(b"k2", b"v2").unwrap();
    drop(store);
    env.crash();
    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(reopened.get(b"k2").unwrap(), Some(b"v2".to_vec()));
}
