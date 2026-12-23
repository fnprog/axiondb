mod common;

use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_lakehouse::{
    EnvObjectStore, LocalObjectStore, MemoryObjectStore, ObjectMeta, ObjectStore, StoreError,
};

fn exercise_store<S: ObjectStore>(store: &mut S) {
    assert_eq!(store.get("missing").unwrap_err(), StoreError::NotFound);
    assert_eq!(store.head("missing").unwrap_err(), StoreError::NotFound);
    assert_eq!(store.delete("missing").unwrap_err(), StoreError::NotFound);
    assert_eq!(
        store.cas("missing", Some(1), b"x").unwrap_err(),
        StoreError::Conflict {
            expected: Some(1),
            actual: None
        }
    );
    assert!(store.list("").unwrap().is_empty());

    assert_eq!(store.put("k/empty", b"").unwrap(), 1);
    assert_eq!(store.head("k/empty").unwrap().size, 0);
    assert_eq!(store.get_range("k/empty", 0, 10).unwrap(), Vec::<u8>::new());

    assert_eq!(store.put_if_absent("k/a", b"hello world").unwrap(), Some(1));
    assert_eq!(store.put_if_absent("k/a", b"ignored").unwrap(), None);
    assert_eq!(store.get("k/a").unwrap(), b"hello world");
    assert_eq!(store.get_range("k/a", 0, 5).unwrap(), b"hello");
    assert_eq!(store.get_range("k/a", 6, 100).unwrap(), b"world");
    assert_eq!(store.get_range("k/a", 11, 5).unwrap(), Vec::<u8>::new());
    assert_eq!(store.get_range("k/a", 99, 1).unwrap(), Vec::<u8>::new());

    assert_eq!(store.put("k/a", b"hello again").unwrap(), 2);
    assert_eq!(
        store.cas("k/a", Some(1), b"stale").unwrap_err(),
        StoreError::Conflict {
            expected: Some(1),
            actual: Some(2)
        }
    );
    assert_eq!(store.cas("k/a", Some(2), b"cas world").unwrap(), 3);
    assert_eq!(store.get("k/a").unwrap(), b"cas world");
    assert_eq!(
        store.cas("k/a", None, b"absent").unwrap_err(),
        StoreError::Conflict {
            expected: None,
            actual: Some(3)
        }
    );

    store.put("k/b", b"second").unwrap();
    store.put("z/b", b"other prefix").unwrap();
    let listed: Vec<ObjectMeta> = store.list("k/").unwrap();
    assert_eq!(
        listed.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["k/a", "k/b", "k/empty"]
    );
    assert_eq!(listed[0].version, 3);
    assert_eq!(listed[0].size, b"cas world".len() as u64);

    store.delete("k/a").unwrap();
    assert_eq!(store.get("k/a").unwrap_err(), StoreError::NotFound);
    assert_eq!(store.cas("k/a", None, b"fresh").unwrap(), 1);
    assert_eq!(store.get("k/a").unwrap(), b"fresh");

    assert!(matches!(
        store.put("../escape", b"x").unwrap_err(),
        StoreError::InvalidInput(_)
    ));
}

#[test]
fn memory_store_crud_range_list_and_cas() {
    let mut store = MemoryObjectStore::new();
    exercise_store(&mut store);
}

#[test]
fn local_store_crud_range_list_and_cas() {
    let dir = common::temp_dir("local-crud");
    {
        let mut store = LocalObjectStore::open(&dir).unwrap();
        exercise_store(&mut store);
    }
    // Reopen proves persistence of version headers and payloads.
    {
        let mut store = LocalObjectStore::open(&dir).unwrap();
        store.put_if_absent("persist", b"payload").unwrap();
        assert_eq!(store.head("persist").unwrap().version, 1);
    }
    {
        let mut store = LocalObjectStore::open(&dir).unwrap();
        assert_eq!(store.get("persist").unwrap(), b"payload");
        store.cas("persist", Some(1), b"next").unwrap();
        assert_eq!(store.head("persist").unwrap().version, 2);
        assert_eq!(store.get_range("persist", 1, 2).unwrap(), b"ex");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn env_store_malformed_envelope_is_rejected() {
    let dir = common::temp_dir("local-malformed");
    let mut store = LocalObjectStore::open(&dir).unwrap();
    {
        let mut file = store.env_mut().open_file("bad/short").unwrap();
        file.write_all_at(0, b"tiny").unwrap();
        file.sync_all().unwrap();
    }
    assert!(matches!(
        store.get("bad/short").unwrap_err(),
        StoreError::InvalidInput(_)
    ));
    assert!(matches!(
        store.head("bad/short").unwrap_err(),
        StoreError::InvalidInput(_)
    ));
    {
        let mut file = store.env_mut().open_file("bad/zero-version").unwrap();
        file.write_all_at(0, &[0u8; 8]).unwrap();
        file.sync_all().unwrap();
    }
    assert!(matches!(
        store.get("bad/zero-version").unwrap_err(),
        StoreError::InvalidInput(_)
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sim_env_store_persists_committed_and_discards_uncommitted() {
    let mut store = EnvObjectStore::new(SimEnv::new(42, FaultConfig::lossless()));
    assert_eq!(store.put("a", b"one").unwrap(), 1);
    assert_eq!(store.put("b", b"two").unwrap(), 1);
    assert_eq!(store.cas("a", Some(1), b"updated").unwrap(), 2);

    // Uncommitted overwrite of a committed object is lost on crash.
    {
        let mut file = store.env_mut().open_file("a").unwrap();
        file.write_all_at(8, b"UNCOMMITTED").unwrap();
    }
    store.env_mut().crash();
    assert_eq!(store.get("a").unwrap(), b"updated");
    assert_eq!(store.get("b").unwrap(), b"two");
    assert_eq!(store.head("a").unwrap().version, 2);
    assert_eq!(store.list("").unwrap().len(), 2);
}
