use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use axion_cdc_connectors::kafka_protocol::decode_record_batches_limited;
use axion_cdc_connectors::{
    parse_json, parse_source_record, HttpEndpoint, HttpPollSource, IngestOptions,
    KafkaClient, KafkaClientConfig, KafkaProducer, KafkaRecord, RetryPolicy, SourceCheckpoint,
    SourceMapping,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{TableEngine, Value};

#[test]
fn cdc_json_depth_duplicate_nonfinite_and_date_range_rejected() {
    // Deep nesting must fail cleanly instead of overflowing the stack.
    let deep_array = format!("{}1{}", "[".repeat(200), "]".repeat(200));
    let err = parse_json(&deep_array).unwrap_err();
    assert!(err.to_string().contains("deep"), "{err}");
    let deep_object = format!("{}1{}", r#"{"a":"#.repeat(120), "}".repeat(120));
    assert!(parse_json(&deep_object).is_err());
    // Nesting up to the limit still parses.
    let ok = format!("{}1{}", "[".repeat(64), "]".repeat(64));
    assert!(parse_json(&ok).is_ok());

    assert!(parse_json(r#"{"a":1,"a":2}"#).is_err());
    assert!(parse_json("1e999").is_err());
    assert!(parse_json("-1e999").is_err());
    assert!(parse_json("1e309").is_err());
    assert!(parse_json("1.5e308").is_ok());

    let good = parse_source_record(
        r#"{"id":"x","op":"upsert","table":"items","data":{"id":1,"name":"a","qty":2}}"#,
    );
    assert!(good.is_ok());
    assert!(parse_source_record(
        r#"{"op":"upsert","data":{"id":1,"name":"a","qty":2},"data":{"id":2,"name":"b","qty":3}}"#
    )
    .is_err());

    // Out-of-range typed JSON fields are mapping errors, not silent truncation.
    let mut env = SimEnv::new(7, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_edge").unwrap();
    engine
        .execute_sql("CREATE TABLE ev (id INT PRIMARY KEY, d DATE NOT NULL);")
        .unwrap();
    let mapping = SourceMapping::new("ev");
    let rec = parse_source_record(
        r#"{"op":"upsert","data":{"id":1,"d":{"$date":99999999999}}}"#,
    )
    .unwrap();
    let err = axion_cdc_connectors::apply_record(&mut engine, &mapping, &rec).unwrap_err();
    assert!(err.to_string().contains("range"), "{err}");
    let rec = parse_source_record(
        r#"{"op":"upsert","data":{"id":1,"d":{"$date":1}}}"#,
    )
    .unwrap();
    let outcome = axion_cdc_connectors::apply_record(&mut engine, &mapping, &rec).unwrap();
    assert_eq!(outcome, axion_cdc_connectors::ApplyOutcome::Inserted);
}

#[test]
fn kafka_decoder_fuzz_and_oversized_records_do_not_panic() {
    let mut state = 0xDEAD_BEEF_CAFE_1234u64;
    for _ in 0..2000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let len = (state % 512) as usize;
        let mut bytes = vec![0u8; len];
        for (idx, slot) in bytes.iter_mut().enumerate() {
            *slot = (state.wrapping_shr((idx % 8) as u32) & 0xff) as u8;
        }
        let _ = decode_record_batches_limited(&bytes, 1024);
    }
    // A record larger than max_record_bytes must be rejected before allocation/copying.
    let records = vec![KafkaRecord {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(vec![b'x'; 64]),
        headers: Vec::new(),
    }];
    let batch = axion_cdc_connectors::kafka_protocol::encode_record_batch_with_compression(
        &records,
        0,
        1,
        0,
        0,
        1,
        1,
        axion_cdc_connectors::kafka_protocol::KafkaCompression::None,
    )
    .unwrap();
    assert!(decode_record_batches_limited(&batch, 16).is_err());
    assert!(decode_record_batches_limited(&batch, 1024).is_ok());

    // Transactional control batches (attributes bit 5) are skipped as non-data.
    let mut control = batch.clone();
    control[22] |= 0x20;
    let crc = axion_cdc_connectors::kafka_protocol::crc32c(&control[21..]);
    control[17..21].copy_from_slice(&crc.to_be_bytes());
    let decoded = decode_record_batches_limited(&control, 1024).unwrap();
    assert!(decoded.is_empty(), "control batch leaked records: {decoded:?}");
}

#[test]
fn cdc_transactional_produce_size_validation_aborts_transaction() {
    // Use a minimal mock broker only if we can start one; otherwise validate the
    // abort-on-validation-error path via a broker that accepts InitProducerId.
    // This reuses the public client against a tiny inline broker.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        loop {
            // read one framed request
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).is_err() {
                break;
            }
            let len = i32::from_be_bytes(len_buf) as usize;
            let mut req = vec![0u8; len];
            if stream.read_exact(&mut req).is_err() {
                break;
            }
            let api_key = i16::from_be_bytes([req[0], req[1]]);
            let corr = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
            let body = match api_key {
                // InitProducerId v0 response: throttle, error, producer_id, producer_epoch
                22 => {
                    let mut b = Vec::new();
                    b.extend_from_slice(&0i32.to_be_bytes());
                    b.extend_from_slice(&0i16.to_be_bytes());
                    b.extend_from_slice(&42i64.to_be_bytes());
                    b.extend_from_slice(&0i16.to_be_bytes());
                    b
                }
                // EndTxn v0 response: throttle, error code
                26 => {
                    let mut b = Vec::new();
                    b.extend_from_slice(&0i32.to_be_bytes());
                    b.extend_from_slice(&0i16.to_be_bytes());
                    b
                }
                _ => return,
            };
            let mut out = Vec::new();
            out.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
            out.extend_from_slice(&corr.to_be_bytes());
            out.extend_from_slice(&body);
            stream.write_all(&out).unwrap();
            stream.flush().unwrap();
        }
    });
    let config = KafkaClientConfig::new(addr.to_string())
        .with_retry(RetryPolicy::new(1, 1, 1))
        .with_timeout(std::time::Duration::from_millis(1000))
        .with_max_record_bytes(16)
        .with_transactional_id("txn-size");
    let mut producer = KafkaProducer::new(KafkaClient::new(config));
    producer.begin_transaction().unwrap();
    let err = producer
        .produce_records(
            "events",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 1,
                key: None,
                value: Some(vec![b'x'; 64]),
                headers: Vec::new(),
            }],
        )
        .unwrap_err();
    assert!(err.to_string().contains("exceeds limit"), "{err}");
    assert!(!producer.transaction_active(), "validation error left transaction active");
    drop(producer);
    let _ = handle.join();
}

fn spawn_once_http(response: Vec<u8>, fragment_delay: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut req = [0u8; 4096];
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = stream.read(&mut req);
            for chunk in response.chunks(11) {
                if stream.write_all(chunk).is_err() {
                    return;
                }
                let _ = stream.flush();
                if !fragment_delay.is_zero() {
                    thread::sleep(fragment_delay);
                }
            }
        }
    });
    addr
}

#[test]
fn http_poll_chunked_fragmented_oversize_and_malformed_responses() {
    let record = b"{\"id\":\"h1\",\"op\":\"upsert\",\"table\":\"items\",\"data\":{\"id\":1,\"name\":\"a\",\"qty\":2}}\n";
    let mut response = Vec::new();
    response.extend_from_slice(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Test: 1\r\n\r\n",
    );
    for chunk in record.chunks(9) {
        response.extend_from_slice(format!("{:x};ext=1\r\n", chunk.len()).as_bytes());
        response.extend_from_slice(chunk);
        response.extend_from_slice(b"\r\n");
    }
    response.extend_from_slice(b"0\r\nX-Trailer: y\r\n\r\n");
    let addr = spawn_once_http(response, Duration::from_millis(2));

    let mut env = SimEnv::new(99, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "http_chunked").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT);")
        .unwrap();
    let checkpoint = std::env::temp_dir().join(format!(
        "axion_cdc_bughunt2_http_{}.state",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&checkpoint);
    let mut source = HttpPollSource::new(HttpEndpoint::new(addr, "/events"))
        .with_retry(RetryPolicy::new(1, 0, 0))
        .with_timeout(Duration::from_secs(2));
    let mapping = SourceMapping::new("items");
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 1, "{report:?}");
    assert_eq!(report.malformed, 0);
    let rows = engine.scan_table("items").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(1));
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert!(saved.seen.contains("h1"));
    let _ = std::fs::remove_file(&checkpoint);

    // Oversized headers are rejected even when the delimiter arrives in the last chunk.
    let mut big = b"HTTP/1.1 200 OK\r\nX-Big: ".to_vec();
    big.extend(std::iter::repeat(b'a').take(80 * 1024));
    big.extend_from_slice(b"\r\n\r\n[]");
    let addr = spawn_once_http(big, Duration::ZERO);
    let mut source = HttpPollSource::new(HttpEndpoint::new(addr, "/events"))
        .with_retry(RetryPolicy::new(1, 0, 0))
        .with_timeout(Duration::from_secs(2));
    let err = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap_err();
    assert!(err.to_string().contains("headers too large"), "{err}");

    // Malformed chunk size / missing terminator fail cleanly.
    let bad_chunk = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\n".to_vec();
    let addr = spawn_once_http(bad_chunk, Duration::ZERO);
    let mut source = HttpPollSource::new(HttpEndpoint::new(addr, "/events"))
        .with_retry(RetryPolicy::new(1, 0, 0))
        .with_timeout(Duration::from_secs(2));
    assert!(source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .is_err());
}
