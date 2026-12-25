use std::collections::BTreeMap;

use axion_graph::{value_eq, Graph, GraphError, GraphId, SNAPSHOT_MAGIC, SNAPSHOT_VERSION};
use axion_hal::{Environment, FaultConfig, OsEnv, SimEnv, StorageFile};
use axion_schema::Value;

fn props(pairs: Vec<(&str, Value)>) -> BTreeMap<String, Value> {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn rich_graph() -> Graph {
    let mut graph = Graph::new();
    graph
        .add_node(
            1i64,
            "Thing",
            props(vec![
                ("null", Value::Null),
                ("int", Value::Int(-5)),
                ("float", Value::Float(1.25)),
                ("bool", Value::Bool(true)),
                ("text", Value::Text("hello".into())),
                ("blob", Value::Blob(vec![0, 1, 2, 255])),
                ("date", Value::Date(-100)),
                ("ts", Value::Timestamp(1_700_000_000_000_000)),
            ]),
        )
        .unwrap();
    graph
        .add_node(2i64, "Thing", props(vec![("name", Value::Text("two".into()))]))
        .unwrap();
    graph
        .add_node("α-node", "Other", BTreeMap::new())
        .unwrap();
    // Isolated node exercises node-only state.
    graph
        .add_node(99i64, "Isolated", props(vec![("k", Value::Int(9))]))
        .unwrap();
    graph
        .add_edge(10i64, "LINK", 1i64, 2i64, props(vec![("w", Value::Float(2.5))]))
        .unwrap();
    graph
        .add_edge(11i64, "LINK", 1i64, 2i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge("edge-str", "SELF", 2i64, 2i64, props(vec![("ok", Value::Bool(false))]))
        .unwrap();
    graph
        .add_edge(12i64, "TO_STR", 1i64, "α-node", BTreeMap::new())
        .unwrap();
    graph
}

fn equivalent_graph_reverse_insertion() -> Graph {
    let mut graph = Graph::new();
    let all_props = props(vec![
        ("null", Value::Null),
        ("int", Value::Int(-5)),
        ("float", Value::Float(1.25)),
        ("bool", Value::Bool(true)),
        ("text", Value::Text("hello".into())),
        ("blob", Value::Blob(vec![0, 1, 2, 255])),
        ("date", Value::Date(-100)),
        ("ts", Value::Timestamp(1_700_000_000_000_000)),
    ]);
    graph
        .add_node(99i64, "Isolated", props(vec![("k", Value::Int(9))]))
        .unwrap();
    graph.add_node("α-node", "Other", BTreeMap::new()).unwrap();
    graph
        .add_node(2i64, "Thing", props(vec![("name", Value::Text("two".into()))]))
        .unwrap();
    graph.add_node(1i64, "Thing", all_props).unwrap();
    graph
        .add_edge(12i64, "TO_STR", 1i64, "α-node", BTreeMap::new())
        .unwrap();
    graph
        .add_edge(
            "edge-str",
            "SELF",
            2i64,
            2i64,
            props(vec![("ok", Value::Bool(false))]),
        )
        .unwrap();
    graph
        .add_edge(11i64, "LINK", 1i64, 2i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge(10i64, "LINK", 1i64, 2i64, props(vec![("w", Value::Float(2.5))]))
        .unwrap();
    graph
}

#[test]
fn snapshot_codec_roundtrip_determinism_and_tamper_rejection() {
    let graph = rich_graph();
    let bytes = graph.encode_snapshot();
    assert_eq!(&bytes[0..4], &SNAPSHOT_MAGIC.to_le_bytes());
    assert_eq!(bytes[4], SNAPSHOT_VERSION);
    let decoded = Graph::decode_snapshot(&bytes).unwrap();
    assert_eq!(decoded, graph);
    assert_eq!(decoded.encode_snapshot(), bytes);
    assert_eq!(
        equivalent_graph_reverse_insertion().encode_snapshot(),
        bytes,
        "canonical encoding must not depend on insertion order"
    );
    assert_eq!(Graph::new().encode_snapshot().len() > 0, true);
    assert_eq!(Graph::decode_snapshot(&Graph::new().encode_snapshot()).unwrap(), Graph::new());

    // All value variants survive and remain strictly typed.
    let node = decoded.node(&GraphId::Int(1)).unwrap();
    assert!(value_eq(&node.properties["null"], &Value::Null));
    assert!(value_eq(&node.properties["int"], &Value::Int(-5)));
    assert!(value_eq(&node.properties["float"], &Value::Float(1.25)));
    assert!(value_eq(&node.properties["bool"], &Value::Bool(true)));
    assert!(value_eq(
        &node.properties["text"],
        &Value::Text("hello".into())
    ));
    assert!(value_eq(
        &node.properties["blob"],
        &Value::Blob(vec![0, 1, 2, 255])
    ));
    assert!(value_eq(&node.properties["date"], &Value::Date(-100)));
    assert!(value_eq(
        &node.properties["ts"],
        &Value::Timestamp(1_700_000_000_000_000)
    ));
    assert!(!value_eq(&node.properties["int"], &Value::Float(-5.0)));
    assert!(value_eq(
        &decoded.edge(&GraphId::Str("edge-str".into())).unwrap().properties["ok"],
        &Value::Bool(false)
    ));

    // Header/version/checksum/truncation/trailing tamper cases.
    let mut bad_magic = bytes.clone();
    bad_magic[0] ^= 0xff;
    assert!(matches!(
        Graph::decode_snapshot(&bad_magic),
        Err(GraphError::CorruptSnapshot(_))
    ));
    let mut bad_version = bytes.clone();
    bad_version[4] = SNAPSHOT_VERSION + 1;
    assert!(matches!(
        Graph::decode_snapshot(&bad_version),
        Err(GraphError::CorruptSnapshot(_))
    ));
    let mut bad_reserved = bytes.clone();
    bad_reserved[5] = 1;
    assert!(matches!(
        Graph::decode_snapshot(&bad_reserved),
        Err(GraphError::CorruptSnapshot(_))
    ));
    let mut bad_crc = bytes.clone();
    bad_crc[16] ^= 0x01;
    assert!(matches!(
        Graph::decode_snapshot(&bad_crc),
        Err(GraphError::CorruptSnapshot(_))
    ));
    let mut bad_payload = bytes.clone();
    bad_payload[20] ^= 0x01;
    assert!(matches!(
        Graph::decode_snapshot(&bad_payload),
        Err(GraphError::CorruptSnapshot(_))
    ));
    assert!(matches!(
        Graph::decode_snapshot(&bytes[..bytes.len() - 1]),
        Err(GraphError::CorruptSnapshot(_))
    ));
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(matches!(
        Graph::decode_snapshot(&trailing),
        Err(GraphError::CorruptSnapshot(_))
    ));
    assert!(matches!(
        Graph::decode_snapshot(&[]),
        Err(GraphError::CorruptSnapshot(_))
    ));
    // Huge declared payload length must fail closed without allocation/panic.
    let mut huge_len = bytes.clone();
    huge_len[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(matches!(
        Graph::decode_snapshot(&huge_len),
        Err(GraphError::CorruptSnapshot(_))
    ));
}

#[test]
fn sim_env_atomic_save_load_crash_and_fault_injection() {
    let mut env = SimEnv::new(77, FaultConfig::lossless());
    let path = "db/graph.snap";
    let tmp = format!("{path}.tmp");
    let graph = rich_graph();
    graph.save(&mut env, path).unwrap();
    assert!(env.file_exists(path));
    assert!(!env.file_exists(&tmp));
    assert_eq!(Graph::load(&mut env, path).unwrap(), graph);

    // Simulated power-loss after sync+rename preserves the snapshot.
    env.crash();
    let loaded = Graph::load(&mut env, path).unwrap();
    assert_eq!(loaded, graph);

    // Overwrite atomically with a different graph.
    let mut replacement = Graph::new();
    replacement.add_node(5i64, "Only", BTreeMap::new()).unwrap();
    replacement.save(&mut env, path).unwrap();
    assert_eq!(Graph::load(&mut env, path).unwrap(), replacement);

    // Bit flip in persisted snapshot is rejected fail-closed, then repaired by resave.
    env.corrupt_byte(path, 20).unwrap();
    assert!(matches!(
        Graph::load(&mut env, path),
        Err(GraphError::CorruptSnapshot(_))
    ));
    graph.save(&mut env, path).unwrap();
    assert_eq!(Graph::load(&mut env, path).unwrap(), graph);

    // Truncated/corrupt file on disk is rejected.
    {
        let mut file = env.open_file(path).unwrap();
        file.set_len(0).unwrap();
        file.write_all_at(0, &[1, 2, 3]).unwrap();
        file.sync_all().unwrap();
    }
    assert!(matches!(
        Graph::load(&mut env, path),
        Err(GraphError::CorruptSnapshot(_))
    ));

    // Rename failure leaves the previous snapshot intact and cleans up the temp file.
    let mut env = SimEnv::new(
        78,
        FaultConfig {
            rename_error_prob_pct: 100,
            ..FaultConfig::lossless()
        },
    );
    let mut old_graph = Graph::new();
    old_graph.add_node(1i64, "Old", BTreeMap::new()).unwrap();
    let old_bytes = old_graph.encode_snapshot();
    {
        let mut file = env.open_file(path).unwrap();
        file.set_len(0).unwrap();
        file.write_all_at(0, &old_bytes).unwrap();
        file.sync_all().unwrap();
    }
    env.crash();
    let mut new_graph = Graph::new();
    new_graph.add_node(2i64, "New", BTreeMap::new()).unwrap();
    assert!(new_graph.save(&mut env, path).is_err());
    assert!(env.rename_errors_injected() >= 1);
    assert!(!env.file_exists(&tmp));
    assert_eq!(Graph::load(&mut env, path).unwrap(), old_graph);

    assert!(matches!(
        graph.save(&mut env, ""),
        Err(GraphError::InvalidConfig(_))
    ));
}

#[test]
fn os_env_reopen_persistence_and_corruption_rejection() {
    let root = std::env::temp_dir().join(format!("axion-graph-os-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let path = "nested/graph.snap";
    let graph = rich_graph();
    {
        let mut env = OsEnv::new(root.clone()).unwrap();
        graph.save(&mut env, path).unwrap();
        assert!(!env.file_exists("nested/graph.snap.tmp"));
        assert_eq!(Graph::load(&mut env, path).unwrap(), graph);
    }
    let file_path = root.join("nested").join("graph.snap");
    assert!(file_path.exists());

    // Reopen with a fresh OsEnv instance.
    {
        let mut env = OsEnv::new(root.clone()).unwrap();
        assert_eq!(Graph::load(&mut env, path).unwrap(), graph);
    }

    // Flip a persisted payload byte and verify fail-closed reject.
    let mut bytes = std::fs::read(&file_path).unwrap();
    bytes[20] ^= 0x01;
    std::fs::write(&file_path, &bytes).unwrap();
    {
        let mut env = OsEnv::new(root.clone()).unwrap();
        assert!(matches!(
            Graph::load(&mut env, path),
            Err(GraphError::CorruptSnapshot(_))
        ));
        // Resave repairs atomically.
        graph.save(&mut env, path).unwrap();
        assert_eq!(Graph::load(&mut env, path).unwrap(), graph);
    }

    // Missing snapshot path fails closed (never silently creates empty graph).
    {
        let mut env = OsEnv::new(root.clone()).unwrap();
        assert!(matches!(
            Graph::load(&mut env, "nested/missing.snap"),
            Err(GraphError::CorruptSnapshot(_))
        ));
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn legacy_v1_snapshot_without_label_catalog_decodes_and_reencodes_v2() {
    use axion_graph::{Graph, SNAPSHOT_MAGIC, SNAPSHOT_VERSION, SNAPSHOT_VERSION_V1};

    let mut payload = Vec::new();
    payload.extend_from_slice(&1u64.to_le_bytes()); // node count
    payload.push(0); // Int id tag
    payload.extend_from_slice(&7i64.to_le_bytes());
    let label = b"Legacy";
    payload.extend_from_slice(&(label.len() as u64).to_le_bytes());
    payload.extend_from_slice(label);
    payload.extend_from_slice(&0u64.to_le_bytes()); // no properties
    payload.extend_from_slice(&0u64.to_le_bytes()); // no edges

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    bytes.push(SNAPSHOT_VERSION_V1);
    bytes.extend_from_slice(&[0, 0, 0]);
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&axion_hal::crc32c(&payload).to_le_bytes());
    bytes.extend_from_slice(&payload);

    let decoded = Graph::decode_snapshot(&bytes).unwrap();
    assert_eq!(decoded.node_count(), 1);
    assert_eq!(decoded.node(&GraphId::Int(7)).unwrap().label, "Legacy");
    assert!(decoded.node_label_catalog().is_empty());
    assert!(decoded.edge_label_catalog().is_empty());
    assert_eq!(decoded.node(&GraphId::Int(7)).unwrap().properties.len(), 0);

    let reencoded = decoded.encode_snapshot();
    assert_eq!(reencoded[4], SNAPSHOT_VERSION);
    assert_eq!(Graph::decode_snapshot(&reencoded).unwrap(), decoded);

    // v1 payload with extra trailing catalog bytes fails closed.
    let mut trailing_payload = payload.clone();
    trailing_payload.extend_from_slice(&0u64.to_le_bytes());
    let mut trailing = Vec::new();
    trailing.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    trailing.push(SNAPSHOT_VERSION_V1);
    trailing.extend_from_slice(&[0, 0, 0]);
    trailing.extend_from_slice(&(trailing_payload.len() as u64).to_le_bytes());
    trailing.extend_from_slice(&axion_hal::crc32c(&trailing_payload).to_le_bytes());
    trailing.extend_from_slice(&trailing_payload);
    assert!(matches!(
        Graph::decode_snapshot(&trailing),
        Err(GraphError::CorruptSnapshot(_))
    ));
}
