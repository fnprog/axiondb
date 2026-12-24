use axion_lakehouse::{HttpObjectStore, MockHttpTransport, ObjectStore, StoreError};

#[test]
fn mock_http_object_store_is_deterministic_and_versioned() {
    let mut store = HttpObjectStore::new(MockHttpTransport::new()).with_prefix("/lake");
    assert!(matches!(
        store.cas("missing", Some(1), b"x").unwrap_err(),
        StoreError::Conflict {
            expected: Some(1),
            actual: None
        }
    ));
    // Exercise the full ObjectStore contract through the HTTP request/response mapping.
    assert_eq!(store.put("tables/t/refs/heads/main", b"1").unwrap(), 1);
    assert_eq!(store.put("tables/t/refs/heads/main", b"2").unwrap(), 2);
    assert_eq!(store.get("tables/t/refs/heads/main").unwrap(), b"2");
    assert_eq!(
        store.get_range("tables/t/refs/heads/main", 0, 1).unwrap(),
        b"2"
    );
    assert!(matches!(
        store
            .cas("tables/t/refs/heads/main", Some(1), b"stale")
            .unwrap_err(),
        StoreError::Conflict {
            expected: Some(1),
            actual: Some(2)
        }
    ));
    store.delete("tables/t/refs/heads/main").unwrap();
    assert_eq!(
        store.get("tables/t/refs/heads/main").unwrap_err(),
        StoreError::NotFound
    );
}
