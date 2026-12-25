mod common;

use std::fs;
use std::time::Duration;

use axion_crypto::CryptoAlgorithm;
use axion_ha::state::{self, ROLE_PRIMARY};
use axion_ha::{HaEncryption, HaRole};
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

fn assert_encrypted_ha_file(dir: &std::path::Path, name: &str, plaintext_marker: &[u8]) {
    let path = dir.join(name);
    let bytes = fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    assert!(
        bytes.len() >= 8 && &bytes[..4] == b"AXHE",
        "{name} must use AXHE encrypted header, got {:?}",
        &bytes[..bytes.len().min(8)]
    );
    if !plaintext_marker.is_empty() {
        assert!(
            !bytes
                .windows(plaintext_marker.len())
                .any(|w| w == plaintext_marker),
            "{name} leaked plaintext marker"
        );
    }
}

#[test]
fn encrypted_replication_compaction_snapshot_bootstrap_and_fail_closed() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("enc_a");
    let b_dir = temp_dir("enc_b");
    let c_dir = temp_dir("enc_c");
    let ka_data = [0x11u8; 32];
    let ka_ha = [0x12u8; 32];
    let kb_data = [0x21u8; 32];
    let kb_ha = [0x22u8; 32];
    let kc_data = [0x31u8; 32];
    let marker = b"encrypted_secret_marker";

    let mut oa = StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    oa.compact_after_entries = Some(0);
    oa.compact_after_bytes = Some(0);
    oa.data_key = Some(ka_data);
    oa.ha_key = Some(ka_ha);
    oa.data_algorithm = CryptoAlgorithm::Aes256Gcm;
    let a = Node::start(oa.clone());

    let mut ob = StartOpts::new(
        "b",
        b_dir.clone(),
        b_addr.clone(),
        peers.clone(),
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    ob.data_key = Some(kb_data);
    ob.ha_key = Some(kb_ha);
    ob.data_algorithm = CryptoAlgorithm::XChaCha20Poly1305;
    let b = Node::start(ob.clone());

    let mut oc = StartOpts::new("c", c_dir.clone(), c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    oc.data_key = Some(kc_data);
    oc.data_algorithm = CryptoAlgorithm::Aes256Gcm;
    let c = Node::start(oc.clone());

    a.expect_ok("CREATE TABLE encrypted_items (id INT PRIMARY KEY, v TEXT NOT NULL);");
    for i in 1..=4 {
        a.expect_ok(&format!(
            "INSERT INTO encrypted_items VALUES ({i}, 'encrypted_secret_marker-{i}');"
        ));
    }
    let lsn0 = a.latest_lsn();
    wait_until(
        Duration::from_secs(5),
        "encrypted standbys catch up",
        || b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0,
    );
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(c.checksum(), a.checksum());

    // All durable HA files are encrypted with the node's HA key, and plaintext
    // readers/no-key readers fail closed.
    assert_encrypted_ha_file(&a_dir, ".axion-ha-state", b"");
    assert_encrypted_ha_file(&a_dir, ".axion-ha-log", marker);
    let log_path = a_dir.join(".axion-ha-log");
    assert!(state::read_log(&log_path).is_err());
    let wrong_ha = HaEncryption::new([0x99u8; 32], CryptoAlgorithm::Aes256Gcm);
    let right_ha = HaEncryption::new(ka_ha, CryptoAlgorithm::Aes256Gcm);
    assert!(state::load_state(&a_dir).is_err());
    assert!(state::load_state_with_encryption(&a_dir, Some(&wrong_ha)).is_err());
    assert!(state::load_state_with_encryption(&a_dir, Some(&right_ha))
        .unwrap()
        .is_some());
    assert!(state::read_log_with_encryption(&log_path, Some(&wrong_ha)).is_err());
    assert!(
        state::read_log_with_encryption(&log_path, Some(&right_ha))
            .unwrap()
            .len()
            > 0
    );
    // Encrypted HA files are not legacy AXEF engine files (domain-separated AXHE).
    let raw_snapshot_absent = !a_dir.join(".axion-ha-snapshot").exists();
    assert!(raw_snapshot_absent);

    // Take B offline, compact on A, and let B snapshot-bootstrap + resume the tail.
    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    for i in 5..=8 {
        a.expect_ok(&format!(
            "INSERT INTO encrypted_items VALUES ({i}, 'post-{i}');"
        ));
    }
    let meta = a
        .primary
        .as_ref()
        .unwrap()
        .compact_log(&a.engine)
        .unwrap()
        .expect("encrypted compaction must snapshot");
    assert_eq!(a.status().log_entries, 0);
    assert_encrypted_ha_file(&a_dir, ".axion-ha-snapshot", marker);
    let snap_meta = state::read_snapshot_file_with_encryption(&a_dir, Some(&right_ha))
        .unwrap()
        .expect("encrypted snapshot readable with right key")
        .0;
    assert_eq!(snap_meta, meta);
    assert!(state::read_snapshot_file_with_encryption(&a_dir, Some(&wrong_ha)).is_err());
    assert!(state::read_snapshot_file(&a_dir).is_err());

    let b2 = Node::start(ob.clone());
    wait_until(
        Duration::from_secs(8),
        "encrypted B snapshots and resumes",
        || b2.latest_lsn() == a.latest_lsn() && b2.status().snapshot_index == meta.index,
    );
    assert_eq!(b2.checksum(), a.checksum());
    assert_eq!(b2.checksum(), c.checksum());
    assert_eq!(b2.status().snapshot_index, meta.index);
    let right_b = HaEncryption::new(kb_ha, CryptoAlgorithm::XChaCha20Poly1305);
    let wrong_b = HaEncryption::new([0x77u8; 32], CryptoAlgorithm::XChaCha20Poly1305);
    assert!(state::read_snapshot_file_with_encryption(&b_dir, Some(&wrong_b)).is_err());
    assert!(
        state::read_snapshot_file_with_encryption(&b_dir, Some(&right_b))
            .unwrap()
            .is_some()
    );
    assert_encrypted_ha_file(&b_dir, ".axion-ha-snapshot", marker);

    // Add a tail write so A's compacted log is non-empty for tamper/truncate tests.
    a.expect_ok("INSERT INTO encrypted_items VALUES (9, 'tail');");
    let final_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "tail replicated", || {
        b2.latest_lsn() == final_lsn && c.latest_lsn() == final_lsn
    });
    let out = b2.expect_ok("SELECT COUNT(*) AS n FROM encrypted_items;");
    assert_eq!(row_text(&out, 0, 0), "9");

    let expected_last_index = a.status().last_index;
    b2.stop();
    c.stop();
    a.stop();
    std::thread::sleep(Duration::from_millis(120));

    // Wrong HA key fails closed on restart.
    let mut wrong_key_opts = oa.clone();
    wrong_key_opts.ha_key = Some([0x66u8; 32]);
    let err = Node::try_start(wrong_key_opts)
        .err()
        .expect("wrong HA key must refuse startup");
    assert!(
        err.to_lowercase().contains("authentication") || err.to_lowercase().contains("corrupt"),
        "{err}"
    );

    // Tampered state, truncated state, tampered/truncated log, tampered snapshot fail closed.
    let state_path = a_dir.join(".axion-ha-state");
    let saved_state = fs::read(&state_path).unwrap();
    let mut tampered = saved_state.clone();
    tampered[10] ^= 0x40;
    fs::write(&state_path, &tampered).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "tampered state must fail closed"
    );
    fs::write(&state_path, &saved_state[..saved_state.len() - 5]).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "truncated state must fail closed"
    );
    fs::write(&state_path, &saved_state).unwrap();

    let log_path = a_dir.join(".axion-ha-log");
    let saved_log = fs::read(&log_path).unwrap();
    assert!(saved_log.len() > 50);
    let mut tampered_log = saved_log.clone();
    let last = tampered_log.len() - 1;
    tampered_log[last] ^= 1;
    fs::write(&log_path, &tampered_log).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "tampered log must fail closed"
    );
    fs::write(&log_path, &saved_log[..saved_log.len() - 5]).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "truncated log must fail closed"
    );
    // Truncating at a record boundary is still rejected by authenticated length/frame checks.
    fs::write(&log_path, &saved_log[..saved_log.len() / 2]).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "half log must fail closed"
    );
    fs::write(&log_path, &saved_log).unwrap();

    let snap_path = a_dir.join(".axion-ha-snapshot");
    let saved_snap = fs::read(&snap_path).unwrap();
    let mut tampered_snap = saved_snap.clone();
    tampered_snap[20] ^= 0x20;
    fs::write(&snap_path, &tampered_snap).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "tampered snapshot must fail closed"
    );
    fs::write(&snap_path, &saved_snap[..saved_snap.len() - 3]).unwrap();
    assert!(
        Node::try_start(oa.clone()).is_err(),
        "truncated snapshot must fail closed"
    );
    fs::write(&snap_path, &saved_snap).unwrap();

    // All originals restored: correct keys start cleanly.
    let a_restart = Node::start(oa);
    assert_eq!(a_restart.status().last_index, expected_last_index);
    assert!(a_restart.status().compactions >= 1);
    a_restart.stop();
}

#[test]
fn encrypted_quorum_loss_fences_and_auto_election_and_old_primary_rejoin() {
    // 1) 2-node encrypted quorum loss persists fencing under encryption.
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers2 = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let fa_dir = temp_dir("enc_fence_a");
    let fb_dir = temp_dir("enc_fence_b");
    let key = [0x41u8; 32];
    let ha_key = [0x42u8; 32];
    let mut oa = StartOpts::new(
        "a",
        fa_dir.clone(),
        a_addr.clone(),
        peers2.clone(),
        primary_role(),
    );
    oa.data_key = Some(key);
    oa.ha_key = Some(ha_key);
    oa.data_algorithm = CryptoAlgorithm::Aes256Gcm;
    oa.quorum_timeout = Duration::from_millis(300);
    let a = Node::start(oa.clone());
    let mut ob = StartOpts::new("b", fb_dir, b_addr, peers2.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    ob.data_key = Some(key);
    ob.ha_key = Some(ha_key);
    ob.data_algorithm = CryptoAlgorithm::Aes256Gcm;
    let b = Node::start(ob);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "encrypted b catches up", || {
        b.latest_lsn() == lsn
    });
    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    assert!(a.query("INSERT INTO t VALUES (2);").error.is_some());
    assert!(a.status().fenced);
    let enc = HaEncryption::new(ha_key, CryptoAlgorithm::Aes256Gcm);
    let persisted = state::load_state_with_encryption(&fa_dir, Some(&enc))
        .unwrap()
        .unwrap();
    assert!(persisted.fenced_primary);
    assert_encrypted_ha_file(&fa_dir, ".axion-ha-state", b"");
    a.stop();
    std::thread::sleep(Duration::from_millis(80));
    let err = Node::try_start(oa)
        .err()
        .expect("fenced encrypted primary restart must fail");
    assert!(err.contains("fenced"), "{err}");

    // 2) 3-node encrypted auto-election failover + old primary encrypted rejoin.
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("enc_auto_a");
    let b_dir = temp_dir("enc_auto_b");
    let c_dir = temp_dir("enc_auto_c");
    let auto_opts = |id: &str,
                     dir: std::path::PathBuf,
                     addr: String,
                     role: HaRole,
                     primary: Option<String>,
                     k: [u8; 32],
                     alg: CryptoAlgorithm| {
        let mut o = StartOpts::new(id, dir, addr, peers.clone(), role);
        o.auto_election = true;
        o.election_timeout = Duration::from_millis(450);
        o.heartbeat_interval = Duration::from_millis(60);
        o.leader_lease = Duration::from_millis(250);
        o.primary_addr = primary;
        o.data_key = Some(k);
        o.data_algorithm = alg;
        o
    };
    let ka = [0x51u8; 32];
    let kb = [0x52u8; 32];
    let kc = [0x53u8; 32];
    let auto_a = Node::start(auto_opts(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        primary_role(),
        None,
        ka,
        CryptoAlgorithm::Aes256Gcm,
    ));
    let auto_b = Node::start(auto_opts(
        "b",
        b_dir.clone(),
        b_addr.clone(),
        HaRole::Standby,
        Some(a_addr.clone()),
        kb,
        CryptoAlgorithm::XChaCha20Poly1305,
    ));
    let auto_c = Node::start(auto_opts(
        "c",
        c_dir.clone(),
        c_addr.clone(),
        HaRole::Standby,
        Some(a_addr.clone()),
        kc,
        CryptoAlgorithm::Aes256Gcm,
    ));
    auto_a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    auto_a.expect_ok("INSERT INTO t VALUES (1, 'before');");
    let lsn1 = auto_a.latest_lsn();
    wait_until(
        Duration::from_secs(5),
        "encrypted auto standbys catch up",
        || auto_b.latest_lsn() == lsn1 && auto_c.latest_lsn() == lsn1,
    );
    auto_a.stop();
    wait_until(
        Duration::from_secs(6),
        "encrypted auto leader elected",
        || {
            let sb = auto_b.status();
            let sc = auto_c.status();
            (sb.role_str() == "primary" && !sb.fenced) ^ (sc.role_str() == "primary" && !sc.fenced)
        },
    );
    let sb = auto_b.status();
    let (leader, follower) = if sb.role_str() == "primary" && !sb.fenced {
        (&auto_b, &auto_c)
    } else {
        (&auto_c, &auto_b)
    };
    leader.expect_ok("INSERT INTO t VALUES (2, 'after');");
    let lsn2 = leader.latest_lsn();
    wait_until(
        Duration::from_secs(6),
        "encrypted follower catches up after election",
        || follower.latest_lsn() == lsn2,
    );
    assert_eq!(follower.checksum(), leader.checksum());
    let leader_key = if leader.id == "b" { kb } else { kc };
    let leader_alg = if leader.id == "b" {
        CryptoAlgorithm::XChaCha20Poly1305
    } else {
        CryptoAlgorithm::Aes256Gcm
    };
    let persisted = state::load_state_with_encryption(
        &leader.dir,
        Some(&HaEncryption::new(leader_key, leader_alg)),
    )
    .unwrap()
    .unwrap();
    assert_eq!(persisted.role, ROLE_PRIMARY);
    assert_encrypted_ha_file(&leader.dir, ".axion-ha-state", b"");

    // Old encrypted primary restarts as an auto standby and catches up read-only.
    let a_rejoin = Node::start(auto_opts(
        "a",
        a_dir,
        a_addr,
        HaRole::Standby,
        Some(leader.ha_addr.clone()),
        ka,
        CryptoAlgorithm::Aes256Gcm,
    ));
    wait_until(
        Duration::from_secs(6),
        "old encrypted primary rejoins read-only",
        || a_rejoin.is_read_only() && a_rejoin.latest_lsn() == lsn2,
    );
    assert_eq!(a_rejoin.checksum(), leader.checksum());
    assert!(a_rejoin
        .query("INSERT INTO t VALUES (3, 'ro');")
        .error
        .is_some());
}

#[test]
fn axion_ha_state_cli_decrypts_encrypted_state_with_key_and_fails_closed_without() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let dir = temp_dir("enc_state_cli");
    let ha_key = [0x81u8; 32];
    let wrong_key = [0x82u8; 32];
    let st = state::NodeState::new("a", ROLE_PRIMARY, 5, 9);
    state::save_state_with_encryption(
        &dir,
        &st,
        Some(&HaEncryption::new(ha_key, CryptoAlgorithm::Aes256Gcm)),
    )
    .unwrap();
    let hex = |key: [u8; 32]| key.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let key_path = dir.join("ha.key");
    fs::write(&key_path, hex(ha_key)).unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let wrong_path = dir.join("wrong.key");
    fs::write(&wrong_path, hex(wrong_key)).unwrap();
    fs::set_permissions(&wrong_path, fs::Permissions::from_mode(0o600)).unwrap();

    let exe = env!("CARGO_BIN_EXE_axion-ha");
    let ok = Command::new(exe)
        .args(["state", "--data-dir"])
        .arg(&dir)
        .arg("--ha-key-file")
        .arg(&key_path)
        .output()
        .unwrap();
    assert!(ok.status.success(), "stderr={}", String::from_utf8_lossy(&ok.stderr));
    let stdout = String::from_utf8_lossy(&ok.stdout);
    assert!(stdout.contains("node_id=a") && stdout.contains("epoch=5"), "{stdout}");

    let no_key = Command::new(exe)
        .args(["state", "--data-dir"])
        .arg(&dir)
        .output()
        .unwrap();
    assert!(!no_key.status.success());
    assert!(String::from_utf8_lossy(&no_key.stderr).contains("encrypted"));

    let wrong = Command::new(exe)
        .args(["state", "--data-dir"])
        .arg(&dir)
        .arg("--ha-key-file")
        .arg(&wrong_path)
        .output()
        .unwrap();
    assert!(!wrong.status.success());
    assert!(String::from_utf8_lossy(&wrong.stderr).to_lowercase().contains("authentication"));
}
