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
        assert_eq!(
            request.header("x-amz-security-token"),
            Some("session-token")
        );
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

use axion_lakehouse::{
    parse_retry_after, HttpRequest, HttpResponse, HttpTransport, MultipartConfig, RetryConfig,
};
use std::time::Duration;

#[test]
fn retry_config_backoff_and_retry_after_are_deterministic() {
    assert_eq!(parse_retry_after("7"), Some(Duration::from_secs(7)));
    assert_eq!(parse_retry_after(" 0 "), Some(Duration::ZERO));
    assert_eq!(parse_retry_after(""), None);
    assert_eq!(parse_retry_after("-1"), None);
    assert_eq!(parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"), None);
    let config = RetryConfig {
        max_attempts: 4,
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(250),
    };
    assert_eq!(
        config.delay_for_attempt(0, None),
        Duration::from_millis(100)
    );
    assert_eq!(
        config.delay_for_attempt(1, None),
        Duration::from_millis(200)
    );
    assert_eq!(
        config.delay_for_attempt(2, None),
        Duration::from_millis(250)
    );
    assert_eq!(
        config.delay_for_attempt(0, Some(Duration::from_secs(5))),
        Duration::from_secs(5)
    );
    assert_eq!(RetryConfig::disabled().max_attempts, 1);
}

#[test]
fn transient_failures_retry_idempotent_and_conditional_requests_only() {
    let mut store =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_prefix("/lake")
            .with_retry_config(RetryConfig {
                max_attempts: 3,
                initial_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
            });
    // Unconditional PUT is non-idempotent: a 503 is not retried.
    store
        .transport_mut()
        .push_scripted_response(HttpResponse::new(503).with_header("retry-after", "0"));
    let err = store.put("k/nonidempotent", b"x").unwrap_err();
    assert!(matches!(err, StoreError::Io(_)));
    assert_eq!(store.transport().requests().len(), 1);

    // Conditional PUT (If-None-Match) is safe to retry.
    store
        .transport_mut()
        .push_scripted_response(HttpResponse::new(429).with_header("retry-after", "0"));
    assert_eq!(store.put_if_absent("k/cond", b"one").unwrap(), Some(1));
    assert_eq!(store.transport().requests().len(), 3);

    // GET retries 5xx and returns the final successful response.
    store.put("k/read", b"value").unwrap();
    let before = store.transport().requests().len();
    store
        .transport_mut()
        .push_scripted_response(HttpResponse::new(503).with_header("retry-after", "0"));
    store
        .transport_mut()
        .push_scripted_response(HttpResponse::new(500));
    assert_eq!(store.get("k/read").unwrap(), b"value");
    assert_eq!(store.transport().requests().len(), before + 3);
}

struct FlakyIoTransport {
    inner: axion_lakehouse::MockHttpTransport,
    failures: usize,
    remaining_failures: usize,
}

impl HttpTransport for FlakyIoTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        self.failures += 1;
        if self.remaining_failures > 0 {
            self.remaining_failures -= 1;
            return Err(StoreError::Io("simulated network failure".to_string()));
        }
        self.inner.send(request)
    }
}

#[test]
fn transient_transport_io_errors_retry_for_idempotent_requests() {
    let mut store = axion_lakehouse::HttpObjectStore::new(FlakyIoTransport {
        inner: axion_lakehouse::MockHttpTransport::new(),
        failures: 0,
        remaining_failures: 0,
    })
    .with_prefix("/lake")
    .with_retry_config(RetryConfig {
        max_attempts: 3,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
    });
    store.put("k/item", b"payload").unwrap();
    let before = store.transport().failures;
    store.transport_mut().remaining_failures = 2;
    assert_eq!(store.get("k/item").unwrap(), b"payload");
    assert_eq!(store.transport().failures, before + 3);
}

#[test]
fn mock_http_multipart_upload_roundtrips_and_validates_part_etags() {
    use axion_lakehouse::{sha256_hex, ObjectStore};
    let mut store =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_prefix("/lake")
            .with_multipart_config(MultipartConfig {
                threshold: 4,
                part_size: 3,
            });
    let data = b"abcdefghij";
    assert_eq!(store.put("obj/multi", data).unwrap(), 1);
    assert_eq!(store.get("obj/multi").unwrap(), data);
    let requests = store.transport().requests();
    assert_eq!(requests.len(), 7, "create + 4 parts + complete + get");
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].query.contains_key("uploads"));
    for part in 1..=4u32 {
        let request = &requests[part as usize];
        assert_eq!(request.method, "PUT");
        assert_eq!(
            request.query.get("partNumber").map(String::as_str),
            Some(part.to_string().as_str())
        );
        assert!(request.query.contains_key("uploadId"));
    }
    assert_eq!(requests[1].body, b"abc");
    assert_eq!(requests[4].body, b"j");
    let complete = &requests[5];
    assert_eq!(complete.method, "POST");
    assert!(complete.query.contains_key("uploadId"));
    let xml = String::from_utf8_lossy(&complete.body);
    assert!(xml.contains("<PartNumber>1</PartNumber>"));
    assert!(xml.contains(&format!("\"{}\"", sha256_hex(b"abc"))));
    assert_eq!(store.transport().pending_upload_count(), 0);

    // Explicit multipart ignores the threshold.
    let mut other =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_multipart_config(MultipartConfig {
                threshold: 100,
                part_size: 2,
            });
    assert_eq!(other.put_multipart("tiny", b"abc").unwrap(), 1);
    assert_eq!(other.get("tiny").unwrap(), b"abc");
    assert_eq!(
        other.transport().requests()[0]
            .query
            .get("uploads")
            .map(String::as_str),
        Some("")
    );
}

#[test]
fn multipart_conditional_puts_abort_conflicting_uploads() {
    let mut store =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_multipart_config(MultipartConfig {
                threshold: 1,
                part_size: 2,
            });
    assert_eq!(store.put_if_absent("obj/a", b"hello").unwrap(), Some(1));
    assert_eq!(store.put_if_absent("obj/a", b"world").unwrap(), None);
    assert_eq!(store.cas("obj/a", Some(1), b"updated").unwrap(), 2);
    assert!(matches!(
        store.cas("obj/a", Some(1), b"stale").unwrap_err(),
        StoreError::Conflict {
            expected: Some(1),
            actual: Some(2)
        }
    ));
    assert_eq!(store.get("obj/a").unwrap(), b"updated");
    assert_eq!(store.transport().pending_upload_count(), 0);
    let aborts = store
        .transport()
        .requests()
        .iter()
        .filter(|request| request.method == "DELETE" && request.query.contains_key("uploadId"))
        .count();
    assert_eq!(
        aborts, 2,
        "failed conditional completes abort their uploads"
    );
}

struct FailingPartTransport {
    inner: axion_lakehouse::MockHttpTransport,
    fail_part: u32,
}

impl FailingPartTransport {
    fn inner(&self) -> &axion_lakehouse::MockHttpTransport {
        &self.inner
    }
}

impl HttpTransport for FailingPartTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        let failing = request.method == "PUT"
            && request
                .query
                .get("partNumber")
                .and_then(|value| value.parse::<u32>().ok())
                == Some(self.fail_part);
        if failing {
            return Ok(HttpResponse::new(500));
        }
        self.inner.send(request)
    }
}

#[test]
fn multipart_upload_failure_aborts_and_leaves_no_object() {
    let mut store = axion_lakehouse::HttpObjectStore::new(FailingPartTransport {
        inner: axion_lakehouse::MockHttpTransport::new(),
        fail_part: 2,
    })
    .with_prefix("/lake")
    .with_multipart_config(MultipartConfig {
        threshold: 1,
        part_size: 2,
    })
    .without_retry();
    let err = store.put("obj/fail", b"abcdef").unwrap_err();
    assert!(matches!(err, StoreError::Io(_)));
    assert_eq!(store.transport().inner().pending_upload_count(), 0);
    let aborts = store
        .transport()
        .inner()
        .requests()
        .iter()
        .filter(|request| request.method == "DELETE" && request.query.contains_key("uploadId"))
        .count();
    assert_eq!(aborts, 1);
    assert!(matches!(
        store.get("obj/fail").unwrap_err(),
        StoreError::NotFound
    ));
}

#[test]
fn multipart_validation_rejects_bad_part_sizes_and_part_counts() {
    let mut store =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_multipart_config(MultipartConfig {
                threshold: 0,
                part_size: 0,
            });
    assert!(matches!(
        store.put("bad", b"x").unwrap_err(),
        StoreError::InvalidInput(_)
    ));
    let mut too_many =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_multipart_config(MultipartConfig {
                threshold: 0,
                part_size: 1,
            });
    let data = vec![0u8; 10_001];
    assert!(matches!(
        too_many.put("bad", &data).unwrap_err(),
        StoreError::InvalidInput(_)
    ));
    assert_eq!(too_many.transport().requests().len(), 0);
}

#[test]
fn mock_http_store_resigns_redirects_and_rejects_cross_authority_by_default() {
    use axion_lakehouse::{AwsCredentials, AwsSigV4Signer};
    let signer = || {
        AwsSigV4Signer::new(AwsCredentials::new("AKID", "SECRET"), "us-east-1", "s3")
            .with_timestamp("20150830T123600Z")
            .with_host("bucket.s3.test")
    };
    let mut store =
        axion_lakehouse::HttpObjectStore::new(axion_lakehouse::MockHttpTransport::new())
            .with_prefix("/bucket")
            .with_signer(Box::new(signer()));
    store.put("new", b"value").unwrap();
    store.transport_mut().push_scripted_response(
        HttpResponse::new(307).with_header("location", "http://bucket.s3.test/bucket/new?x=1"),
    );
    assert_eq!(store.get("old").unwrap(), b"value");
    let requests = store.transport().requests();
    assert_eq!(requests.len(), 3);
    let first = &requests[1];
    let second = &requests[2];
    assert_eq!(first.path, "/bucket/old");
    assert_eq!(second.path, "/bucket/new");
    assert_eq!(second.query.get("x").map(String::as_str), Some("1"));
    assert_eq!(second.header("host"), Some("bucket.s3.test"));
    assert_ne!(
        first.header("authorization"),
        second.header("authorization")
    );
    assert!(second
        .header("authorization")
        .unwrap()
        .starts_with("AWS4-HMAC-SHA256 Credential=AKID/"));

    // Cross-host redirect is rejected by default.
    store.transport_mut().push_scripted_response(
        HttpResponse::new(302).with_header("location", "http://evil.example/bucket/new"),
    );
    let err = store.get("old").unwrap_err();
    assert!(
        matches!(err, StoreError::Io(ref msg) if msg.contains("crosses authority")),
        "{err:?}"
    );
    assert_eq!(store.transport().requests().len(), 4);
}

#[test]
fn cross_host_redirects_require_opt_in_and_strip_unsigned_credentials() {
    let mut transport = axion_lakehouse::MockHttpTransport::new().with_cross_host_redirects(true);
    transport.push_scripted_response(
        HttpResponse::new(307).with_header("location", "http://other.example/x"),
    );
    let request = HttpRequest::new("GET", "/start")
        .with_header("host", "bucket.s3.test")
        .with_header("authorization", "secret")
        .with_header("cookie", "session=1");
    let response = transport.send(&request).unwrap();
    assert_eq!(response.status, 404);
    let requests = transport.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].path, "/x");
    assert_eq!(requests[1].header("host"), Some("other.example"));
    assert_eq!(requests[1].header("authorization"), None);
    assert_eq!(requests[1].header("cookie"), None);

    // With a signer, an explicitly allowed cross-host hop re-signs for the new host.
    use axion_lakehouse::{AwsCredentials, AwsSigV4Signer};
    let signer = AwsSigV4Signer::new(AwsCredentials::new("AKID", "SECRET"), "us-east-1", "s3")
        .with_timestamp("20150830T123600Z")
        .with_host("bucket.s3.test");
    let mut store = axion_lakehouse::HttpObjectStore::new(
        axion_lakehouse::MockHttpTransport::new().with_cross_host_redirects(true),
    )
    .with_prefix("/bucket")
    .with_signer(Box::new(signer));
    store.put("new", b"value").unwrap();
    store.transport_mut().push_scripted_response(
        HttpResponse::new(307).with_header("location", "http://other.example/bucket/new"),
    );
    assert_eq!(store.get("old").unwrap(), b"value");
    let requests = store.transport().requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].header("host"), Some("other.example"));
    assert!(requests[2].header("authorization").is_some());
    assert_ne!(
        requests[1].header("authorization"),
        requests[2].header("authorization")
    );
}
