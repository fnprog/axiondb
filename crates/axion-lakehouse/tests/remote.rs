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

#[test]
fn mock_http_store_signs_requests_with_aws_sigv4() {
    use axion_lakehouse::{sha256_hex, AwsCredentials, AwsSigV4Signer};

    let signer = AwsSigV4Signer::new(
        AwsCredentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
        .with_session_token("session-token"),
        "us-east-1",
        "s3",
    )
    .with_timestamp("20130524T000000Z")
    .with_host("bucket.s3.test");
    let mut store = HttpObjectStore::new(MockHttpTransport::new())
        .with_prefix("/bucket")
        .with_signer(Box::new(signer));
    assert_eq!(store.put("tables/t/refs/heads/main", b"1").unwrap(), 1);
    assert_eq!(store.get("tables/t/refs/heads/main").unwrap(), b"1");
    let listed = store.list("tables/").unwrap();
    assert_eq!(listed.len(), 1);

    let requests = store.transport().requests();
    assert_eq!(requests.len(), 3);
    for request in requests {
        assert_eq!(request.header("host"), Some("bucket.s3.test"));
        assert_eq!(request.header("x-amz-date"), Some("20130524T000000Z"));
        assert_eq!(request.header("x-amz-security-token"), Some("session-token"));
        assert_eq!(
            request.header("x-amz-content-sha256"),
            Some(sha256_hex(&request.body).as_str())
        );
        let authorization = request.header("authorization").unwrap();
        assert!(authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders="
        ));
        assert!(authorization.contains("x-amz-content-sha256"));
        assert!(authorization.contains("x-amz-security-token"));
        assert!(authorization.contains(";x-amz-date"));
    }
    assert_eq!(
        requests[0].header("x-amz-content-sha256"),
        Some("6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b")
    );
    assert_eq!(
        requests[1].header("x-amz-content-sha256"),
        Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
    );
}
