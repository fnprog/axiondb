#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use axion_pgwire::PgClient;

const TOKEN: &str = "graph-ha-test-token";

fn free_addr() -> String {
    static RESERVED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut reserved = RESERVED
            .get_or_init(|| Mutex::new(BTreeSet::new()))
            .lock()
            .unwrap();
        if reserved.insert(addr.clone()) {
            return addr;
        }
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion-graph-ha-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct NodeProc {
    child: Child,
    pg_addr: String,
}

impl NodeProc {
    fn spawn(
        label: &str,
        dir: &Path,
        ha_listen: &str,
        role: &str,
        node_id: &str,
        peers: &[(&str, &str)],
        primary_addr: Option<&str>,
        extra: &[&str],
    ) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axion"));
        cmd.args([
            "serve",
            "--profile",
            "server,ha,graph",
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            dir.to_str().unwrap(),
            "--maintenance-interval-ms",
            "0",
            "--ha-role",
            role,
            "--ha-node-id",
            node_id,
            "--ha-listen",
            ha_listen,
            "--ha-token",
            TOKEN,
            "--ha-quorum-timeout-ms",
            "1500",
            "--ha-io-timeout-ms",
            "500",
        ]);
        for (id, addr) in peers {
            cmd.arg("--ha-peer").arg(format!("{id}={addr}"));
        }
        if let Some(addr) = primary_addr {
            cmd.args(["--ha-primary-addr", addr]);
        }
        cmd.args(extra);
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {label}: {e}"));
        let stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let read = reader.read_line(&mut line);
        if read.is_err() || !line.starts_with("AxionDB PGWire v3 listening on ") {
            let _ = child.kill();
            let mut err = String::new();
            let _ = stderr.read_to_string(&mut err);
            let _ = child.wait();
            panic!("{label} failed to start: line={line:?} stderr={err}");
        }
        let pg_addr = line
            .split("listening on ")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .to_string();
        std::thread::spawn(move || {
            let mut sink = String::new();
            while reader.read_line(&mut sink).unwrap_or(0) > 0 {
                sink.clear();
            }
        });
        std::thread::spawn(move || {
            let mut sink = [0u8; 1024];
            while stderr.read(&mut sink).unwrap_or(0) > 0 {}
        });
        Self { child, pg_addr }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn connect(&self) -> PgClient<TcpStream> {
        PgClient::connect(
            TcpStream::connect(&self.pg_addr).unwrap(),
            "axion",
            "axion",
            false,
        )
        .expect("pg connect")
    }
}

impl Drop for NodeProc {
    fn drop(&mut self) {
        self.stop();
    }
}

fn wait_until(label: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if f() {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {label}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn query_count(node: &NodeProc) -> Option<String> {
    let mut pg = node.connect();
    let out = pg.query("MATCH (p:Person) RETURN count(*) AS c").ok()?;
    if out.error.is_some() {
        return None;
    }
    out.rows
        .first()
        .and_then(|row| row.first())
        .and_then(|v| v.clone())
}

#[test]
fn graph_replication_snapshot_bootstrap_read_only_and_failover() {
    let base = TempDir::new("cluster");
    let dir_p = base.path().join("p");
    let dir_s = base.path().join("s");
    let dir_c = base.path().join("c");
    let ha_p = free_addr();
    let ha_s = free_addr();
    let ha_c = free_addr();
    let peers = [
        ("p", ha_p.as_str()),
        ("s", ha_s.as_str()),
        ("c", ha_c.as_str()),
    ];

    let mut primary = NodeProc::spawn(
        "primary",
        &dir_p,
        &ha_p,
        "primary",
        "p",
        &peers,
        None,
        &["--ha-compact-after-entries", "1"],
    );
    let mut standby = NodeProc::spawn(
        "standby",
        &dir_s,
        &ha_s,
        "standby",
        "s",
        &peers,
        Some(&ha_p),
        &[],
    );
    wait_until("standby joins primary", Duration::from_secs(8), || {
        axion_ha::query_status(&ha_s, TOKEN, Duration::from_millis(300))
            .map(|st| {
                st.primary_contact_age_ms
                    .map(|age| age < 2000)
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    });
    std::thread::sleep(Duration::from_millis(200));

    // Graph writes replicate synchronously through the HA log before ack.
    let mut pg = primary.connect();
    let create = pg
        .query("CREATE NODE 1 :Person {name: 'Alice'}; CREATE NODE 2 :Person {name: 'Bob'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2")
        .unwrap();
    assert!(create.error.is_none(), "{:?}", create.error);
    wait_until("standby sees created graph", Duration::from_secs(5), || {
        query_count(&standby).as_deref() == Some("2")
    });

    // Transactions replicate atomically; rollback is not visible on standby.
    assert!(pg.query("BEGIN GRAPH").unwrap().error.is_none());
    assert!(pg
        .query("CREATE NODE 3 :Person {name: 'Cara'}")
        .unwrap()
        .error
        .is_none());
    assert!(pg.query("ROLLBACK").unwrap().error.is_none());
    wait_until("standby sees rollback", Duration::from_secs(5), || {
        query_count(&standby).as_deref() == Some("2")
    });

    // Standby is read-only for graph writes over PGWire.
    let mut standby_pg = standby.connect();
    let denied = standby_pg.query("CREATE NODE 9 :Person").unwrap();
    assert!(denied.error.is_some(), "standby graph write must fail");
    let denied_msg = format!("{:?}", denied.error);
    assert!(
        denied_msg.contains("read-only") || denied_msg.contains("permission denied"),
        "{denied_msg}"
    );
    assert_eq!(query_count(&standby).as_deref(), Some("2"));

    // Force HA log compaction on primary, then join an empty third node to verify
    // graph snapshot bootstrap (auxiliary snapshot + WAL base reset).
    wait_until("primary compacts HA log", Duration::from_secs(8), || {
        axion_ha::query_status(&ha_p, TOKEN, Duration::from_millis(300))
            .map(|st| st.base_index > 0)
            .unwrap_or(false)
    });
    // Write one more committed graph mutation after compaction so base_index has
    // auxiliary history and the late standby must also replay/catch up.
    let committed = pg.query("CREATE NODE 4 :Person {name: 'Dana'}").unwrap();
    assert!(committed.error.is_none(), "{:?}", committed.error);
    wait_until("standby sees post-compaction write", Duration::from_secs(5), || {
        query_count(&standby).as_deref() == Some("3")
    });

    let late = NodeProc::spawn(
        "late-standby",
        &dir_c,
        &ha_c,
        "standby",
        "c",
        &peers,
        Some(&ha_p),
        &[],
    );
    wait_until(
        "late standby bootstraps graph",
        Duration::from_secs(15),
        || query_count(&late).as_deref() == Some("3"),
    );
    assert!(dir_c.join("graph.snap").is_file());
    assert!(dir_c.join("graph.wal").is_file());

    // Failover: stop old primary, stop standby listener, force-promote standby's
    // data directory into a new primary process; replicated graph survives.
    primary.stop();
    standby.stop();
    let ha_promoted = free_addr();
    let promoted = NodeProc::spawn(
        "promoted",
        &dir_s,
        &ha_promoted,
        "primary",
        "s",
        &peers,
        None,
        &[
            "--ha-promote",
            "--ha-force-promote",
            "--ha-compact-after-entries",
            "0",
        ],
    );
    let mut promoted_pg = promoted.connect();
    let read = promoted_pg
        .query("MATCH (p:Person) RETURN count(*) AS c")
        .unwrap();
    assert!(read.error.is_none(), "{:?}", read.error);
    assert_eq!(read.rows, vec![vec![Some("3".to_string())]]);
    let graph_node = promoted_pg
        .query("MATCH (p:Person {name: 'Alice'}) RETURN id(p) AS id")
        .unwrap();
    assert_eq!(graph_node.rows, vec![vec![Some("1".to_string())]]);
    drop(late);
}
