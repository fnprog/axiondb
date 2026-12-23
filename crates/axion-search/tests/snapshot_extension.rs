use axion_hal::{crc32c, FaultConfig, SimEnv};
use axion_schema::Value;
use axion_search::{
    decode_snapshot, encode_snapshot, DistanceMetric, Document, Filter, HnswConfig, Quantization,
    SearchError, SearchIndex, SearchIndexConfig, SearchQuery, TextQuery, SNAPSHOT_MAGIC,
    SNAPSHOT_VERSION, SNAPSHOT_VERSION_V1,
};

fn sample_docs() -> Vec<Document> {
    vec![
        Document::new("a")
            .with_text("quick brown fox")
            .with_vector(vec![1.0, 0.0, 0.0])
            .with_attribute("lang", Value::Text("en".to_string()))
            .with_attribute("tier", Value::Int(1)),
        Document::new("b")
            .with_text("slow turtle")
            .with_vector(vec![0.0, 1.0, 0.0])
            .with_attribute("lang", Value::Text("fr".to_string()))
            .with_attribute("tier", Value::Int(2)),
        Document::new("c")
            .with_text("quick brown fox near origin")
            .with_vector(vec![0.0, 0.0, 1.0])
            .with_attribute("lang", Value::Text("en".to_string()))
            .with_attribute("tier", Value::Int(1)),
    ]
}

fn push_str(buf: &mut Vec<u8>, text: &str) {
    buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
    buf.extend_from_slice(text.as_bytes());
}

fn legacy_v1_snapshot() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    body.push(SNAPSHOT_VERSION_V1);
    body.push(DistanceMetric::Cosine.tag());
    body.extend_from_slice(&1.2f64.to_le_bytes());
    body.extend_from_slice(&0.75f64.to_le_bytes());
    // clusters = None
    body.push(0);
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&3u64.to_le_bytes()); // nprobe
    // rerank = None
    body.push(0);
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes()); // one doc
    push_str(&mut body, "legacy");
    body.push(1);
    push_str(&mut body, "legacy walrus text");
    body.push(1);
    body.extend_from_slice(&2u32.to_le_bytes());
    body.extend_from_slice(&1.0f32.to_le_bytes());
    body.extend_from_slice(&0.0f32.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes()); // one attribute
    push_str(&mut body, "count");
    body.push(1);
    body.extend_from_slice(&7i64.to_le_bytes());
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    body
}

#[test]
fn v1_snapshots_still_decode() {
    let bytes = legacy_v1_snapshot();
    let mut index = decode_snapshot(&bytes).unwrap();
    assert_eq!(index.len(), 1);
    assert_eq!(index.hnsw_config(), None);
    assert_eq!(index.vector_dims(), Some(2));
    assert_eq!(
        index.document("legacy").unwrap().attributes.get("count"),
        Some(&Value::Int(7))
    );
    let hits = index
        .search(&SearchQuery::new().by_vector(vec![1.0, 0.0]).limit(1))
        .unwrap();
    assert_eq!(hits[0].id, "legacy");
    let hits = index
        .search(&SearchQuery::new().by_text("walrus").limit(1))
        .unwrap();
    assert_eq!(hits[0].id, "legacy");
    assert_eq!(SNAPSHOT_VERSION, 2);
}

#[test]
fn hnsw_snapshot_roundtrip_restores_config_and_behavior() {
    let config = SearchIndexConfig {
        metric: DistanceMetric::Cosine,
        ..SearchIndexConfig::default()
    };
    let hnsw = HnswConfig {
        m: 8,
        ef_construction: 32,
        ef_search: 32,
        quantization: Quantization::Sq8,
    };
    let mut index = SearchIndex::with_hnsw(config.clone(), hnsw.clone()).unwrap();
    for doc in sample_docs() {
        index.upsert(doc).unwrap();
    }

    let encoded = encode_snapshot(&index);
    let mut decoded = decode_snapshot(&encoded).unwrap();
    assert_eq!(decoded.config(), &config);
    assert_eq!(decoded.hnsw_config(), Some(&hnsw));
    assert_eq!(decoded.len(), 3);

    let vector_query = SearchQuery::new().by_vector(vec![0.0, 1.0, 0.0]).limit(2);
    assert_eq!(
        decoded.search(&vector_query).unwrap(),
        index.search(&vector_query).unwrap()
    );
    let filtered = SearchQuery::new()
        .by_vector(vec![1.0, 1.0, 1.0])
        .filter(Filter::eq("tier", Value::Int(1)))
        .limit(5);
    assert_eq!(
        decoded.search(&filtered).unwrap(),
        index.search(&filtered).unwrap()
    );
    let text_query = TextQuery::new("").phrase("quick brown");
    assert_eq!(
        decoded
            .search_text_advanced(&text_query, None, 5)
            .unwrap(),
        index.search_text_advanced(&text_query, None, 5).unwrap()
    );

    // Persist through the HAL environment and reopen.
    let mut env = SimEnv::new(7, FaultConfig::lossless());
    index.save(&mut env, "search.snap").unwrap();
    let mut reopened = SearchIndex::load(&mut env, "search.snap").unwrap();
    assert_eq!(reopened.hnsw_config(), Some(&hnsw));
    assert_eq!(
        reopened.search(&vector_query).unwrap(),
        index.search(&vector_query).unwrap()
    );
    // Lazy rebuild after mutations still maintains graph and filter indexes.
    assert!(reopened.delete("b"));
    reopened
        .upsert(
            Document::new("d")
                .with_text("new document")
                .with_vector(vec![0.0, 1.0, 0.0])
                .with_attribute("tier", Value::Int(3)),
        )
        .unwrap();
    let hits = reopened
        .search(
            &SearchQuery::new()
                .by_vector(vec![0.0, 1.0, 0.0])
                .filter(Filter::eq("tier", Value::Int(1)))
                .limit(5),
        )
        .unwrap();
    assert!(hits.iter().all(|h| h.id == "a" || h.id == "c"));
    assert!(reopened
        .search(&SearchQuery::new().by_text("turtle").limit(5))
        .unwrap()
        .is_empty());
}

#[test]
fn snapshot_extension_corruption_errors() {
    let config = SearchIndexConfig::default();
    let hnsw = HnswConfig {
        quantization: Quantization::Binary,
        ..HnswConfig::default()
    };
    let mut index = SearchIndex::with_hnsw(config, hnsw).unwrap();
    for doc in sample_docs() {
        index.upsert(doc).unwrap();
    }
    let encoded = encode_snapshot(&index);

    let mut corrupted = encoded.clone();
    corrupted[12] ^= 0xff;
    assert!(matches!(
        decode_snapshot(&corrupted),
        Err(SearchError::CorruptSnapshot(_))
    ));
    assert!(matches!(
        decode_snapshot(&encoded[..encoded.len() - 2]),
        Err(SearchError::CorruptSnapshot(_))
    ));
    assert!(decode_snapshot(&[]).is_err());

    // Version validation with a valid checksum.
    let mut bad_version = encoded.clone();
    bad_version[4] = 99;
    let crc = crc32c(&bad_version[..bad_version.len() - 4]);
    let len = bad_version.len();
    bad_version[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        decode_snapshot(&bad_version),
        Err(SearchError::CorruptSnapshot(_))
    ));

    // HNSW option/quantization tags are validated (header layout: 48 bytes before tag).
    let hnsw_tag_offset = 4 + 1 + 1 + 8 + 8 + (1 + 8) + 8 + (1 + 8);
    assert_eq!(encoded[hnsw_tag_offset], 1);
    let quant_offset = hnsw_tag_offset + 1 + 8 + 8 + 8;
    assert_eq!(encoded[quant_offset], Quantization::Binary.tag());
    for offset in [hnsw_tag_offset, quant_offset] {
        let mut bad = encoded.clone();
        bad[offset] = 9;
        let crc = crc32c(&bad[..bad.len() - 4]);
        let len = bad.len();
        bad[len - 4..].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(
            decode_snapshot(&bad),
            Err(SearchError::CorruptSnapshot(_))
        ));
    }

    // Invalid HNSW parameters are rejected on decode.
    let mut bad_m = encoded.clone();
    bad_m[hnsw_tag_offset + 1..hnsw_tag_offset + 9].copy_from_slice(&0u64.to_le_bytes());
    let crc = crc32c(&bad_m[..bad_m.len() - 4]);
    let len = bad_m.len();
    bad_m[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        decode_snapshot(&bad_m),
        Err(SearchError::InvalidConfig(_))
    ));

    assert!(matches!(
        SearchIndex::with_hnsw(
            SearchIndexConfig::default(),
            HnswConfig {
                m: 0,
                ..HnswConfig::default()
            }
        ),
        Err(SearchError::InvalidConfig(_))
    ));
}

#[test]
fn snapshot_without_hnsw_reports_none() {
    let mut index = SearchIndex::default();
    index
        .upsert(Document::new("x").with_text("hello").with_vector(vec![1.0]))
        .unwrap();
    let decoded = decode_snapshot(&encode_snapshot(&index)).unwrap();
    assert_eq!(decoded.hnsw_config(), None);
    assert_eq!(decoded.len(), 1);
}
