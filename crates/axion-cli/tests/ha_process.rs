//! Real multi-process HA integration test (no root/Docker):
//! launches multiple `axion serve --ha-*` processes on loopback with temp data
//! dirs and validates write quorum, auto-failover, lease/quorum loss via OS
//! process stop/continue (SIGSTOP/SIGCONT), and restart/heal convergence.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use axion_pgwire::PgClient;

const TOKEN: &str = "ha-process-test-token";
const PASSWORD: &str = "secret";

fn axion_bin() -> String {
    std::env::var("AXION_HA_TEST_BIN").unwrap_or_else(|_| env!("CARGO_BIN_EXE_axion").to_string())
}

fn free_addr() -> String {
    use std::collections::BTreeSet;
    use std::sync::{Mutex, OnceLock};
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
        let dir =
            std::env::temp_dir().join(format!("axion_cli_ha_proc_{}_{}", tag, std::process::id()));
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

struct Proc {
    id: String,
    child: Child,
    pg_addr: String,
}

impl Proc {
    fn spawn(
        id: &str,
        dir: PathBuf,
        ha_addr: String,
        peers: &[(&str, &str)],
        role: &str,
        primary_addr: Option<&str>,
    ) -> Self {
        let mut cmd = Command::new(axion_bin());
        cmd.args([
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            dir.to_str().unwrap(),
            "--maintenance-interval-ms",
            "0",
            "--user",
            &format!("app:admin:{PASSWORD}"),
            "--ha-role",
            role,
            "--ha-node-id",
            id,
            "--ha-listen",
            &ha_addr,
            "--ha-token",
            TOKEN,
            "--ha-auto-election",
            "--ha-election-timeout-ms",
            "600",
            "--ha-heartbeat-interval-ms",
            "80",
            "--ha-leader-lease-ms",
            "300",
            "--ha-quorum-timeout-ms",
            "700",
            "--ha-io-timeout-ms",
            "300",
        ]);
        for (pid, addr) in peers {
            cmd.arg("--ha-peer").arg(format!("{pid}={addr}"));
        }
        if let Some(primary) = primary_addr {
            cmd.arg("--ha-primary-addr").arg(primary);
        }
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn axion {id}: {e}"));
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("read axion startup line");
        assert!(
            line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
            "{id} unexpected startup line: {line:?}"
        );
        let pg_addr = line
            .split("listening on ")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .to_string();
        // Keep draining stdout in the background so the pipe cannot block serve.
        std::thread::spawn(move || {
            let mut sink = String::new();
            while reader.read_line(&mut sink).unwrap_or(0) > 0 {
                sink.clear();
            }
        });
        Self {
            id: id.to_string(),
            child,
            pg_addr,
        }
    }

    fn signal(&self, sig: &str) {
        let status = Command::new("kill")
            .arg(format!("-{sig}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill -{sig} {} failed", self.id);
    }

    fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn try_query(addr: &str, sql: &str) -> Result<axion_pgwire::PgQueryOutput, String> {
    let stream = TcpStream::connect_timeout(
        &addr.parse().map_err(|e| format!("bad addr {addr}: {e}"))?,
        Duration::from_secs(1),
    )
    .map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(4)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(4)));
    let mut client =
        PgClient::connect_with_password(stream, "app", "axiondb", Some(PASSWORD), false)
            .map_err(|e| format!("pg connect {addr}: {e}"))?;
    client
        .query(sql)
        .map_err(|e| format!("pg query {addr}: {e}"))
}

fn cell(out: &axion_pgwire::PgQueryOutput, row: usize, col: usize) -> String {
    out.rows
        .get(row)
        .and_then(|r| r.get(col))
        .and_then(|v| v.clone())
        .unwrap_or_default()
}

fn wait_until(timeout: Duration, what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("condition not met within {timeout:?}: {what}");
}

fn row_count(addr: &str) -> Option<i64> {
    let out = try_query(addr, "SELECT COUNT(*) AS n FROM t;").ok()?;
    if out.error.is_some() {
        return None;
    }
    cell(&out, 0, 0).parse().ok()
}

#[test]
fn multiprocess_ha_failover_quorum_loss_and_heal() {
    let ids = ["a", "b", "c"];
    let ha_addrs: BTreeMap<&str, String> = ids.iter().map(|id| (*id, free_addr())).collect();
    let peers: Vec<(&str, &str)> = ids.iter().map(|id| (*id, ha_addrs[id].as_str())).collect();
    let base = TempDir::new("cluster");
    let dir_for = |id: &str| base.path().join(id);

    let mut procs: BTreeMap<&str, Proc> = BTreeMap::new();
    procs.insert(
        "a",
        Proc::spawn(
            "a",
            dir_for("a"),
            ha_addrs["a"].clone(),
            &peers,
            "primary",
            None,
        ),
    );
    for id in ["b", "c"] {
        procs.insert(
            id,
            Proc::spawn(
                id,
                dir_for(id),
                ha_addrs[id].clone(),
                &peers,
                "standby",
                Some(ha_addrs["a"].as_str()),
            ),
        );
    }
    let a_pg = procs["a"].pg_addr.clone();
    let b_pg = procs["b"].pg_addr.clone();
    let c_pg = procs["c"].pg_addr.clone();

    let out = try_query(&a_pg, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT);").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    let out = try_query(&a_pg, "INSERT INTO t VALUES (1, 'base');").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    wait_until(
        Duration::from_secs(10),
        "standbys replicate base write",
        || row_count(&b_pg) == Some(1) && row_count(&c_pg) == Some(1),
    );

    // 1) Kill the initial primary process: the majority of the remaining two
    // processes must elect a writable leader and replicate the next write.
    procs.get_mut("a").unwrap().kill_and_wait();
    let mut leader_id = None;
    wait_until(
        Duration::from_secs(15),
        "majority elects after primary kill",
        || {
            for id in ["b", "c"] {
                let pg = if id == "b" { &b_pg } else { &c_pg };
                if let Ok(out) = try_query(pg, "INSERT INTO t VALUES (2, 'after-kill');") {
                    if out.error.is_none() {
                        leader_id = Some(id);
                        return true;
                    }
                }
            }
            false
        },
    );
    let leader_id = leader_id.unwrap();
    let follower_id = if leader_id == "b" { "c" } else { "b" };
    let leader_pg = if leader_id == "b" {
        b_pg.clone()
    } else {
        c_pg.clone()
    };
    let follower_pg = if follower_id == "b" {
        b_pg.clone()
    } else {
        c_pg.clone()
    };
    wait_until(
        Duration::from_secs(10),
        "follower converges after failover",
        || row_count(&follower_pg) == Some(2),
    );

    // 2) OS-level network partition approximation: SIGSTOP the follower.
    // The leader still has the old majority on paper but cannot get durable
    // quorum ACKs; writes must fail and the auto leader must fence itself.
    procs.get_mut(follower_id).unwrap().signal("STOP");
    // Wait past leader_lease + heartbeat/election timing so the auto leader
    // observes quorum loss and fences/steps down before the write attempt.
    std::thread::sleep(Duration::from_millis(1500));
    let out = try_query(&leader_pg, "INSERT INTO t VALUES (3, 'no-quorum');");
    match out {
        Ok(out) => assert!(
            out.error.is_some(),
            "write without quorum must fail, got rows {:?}",
            out.rows
        ),
        Err(_) => {}
    }
    wait_until(
        Duration::from_secs(6),
        "fenced leader rejects further writes",
        || match try_query(&leader_pg, "INSERT INTO t VALUES (3, 'still-no-quorum');") {
            Ok(out) => out.error.is_some(),
            Err(_) => true,
        },
    );

    // 3) Heal by resuming the stopped follower, killing the fenced leader, and
    // restarting the old leader data dir as a read-only auto standby. A new
    // majority then elects, converges, and serves another write.
    procs.get_mut(follower_id).unwrap().signal("CONT");
    procs.get_mut(leader_id).unwrap().kill_and_wait();
    let restarted = Proc::spawn(
        leader_id,
        dir_for(leader_id),
        ha_addrs[leader_id].clone(),
        &peers,
        "standby",
        None,
    );
    procs.insert(leader_id, restarted);
    let restarted_pg = procs[leader_id].pg_addr.clone();

    let mut final_leader = None;
    let heal_deadline = Instant::now() + Duration::from_secs(25);
    while final_leader.is_none() && Instant::now() < heal_deadline {
        for pg in [&follower_pg, &restarted_pg] {
            if let Ok(out) = try_query(pg, "INSERT INTO t VALUES (4, 'healed');") {
                if out.error.is_none() {
                    final_leader = Some(pg.clone());
                    break;
                }
            }
        }
        if final_leader.is_none() {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let final_leader = final_leader.expect("healed cluster elects and writes");
    let other_pg = if final_leader == follower_pg {
        restarted_pg.clone()
    } else {
        follower_pg.clone()
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while row_count(&other_pg) != Some(3) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        row_count(&other_pg),
        Some(3),
        "healed follower did not converge; leader count={:?} follower id={}",
        row_count(&final_leader),
        other_pg
    );
    assert_eq!(row_count(&final_leader), Some(3));
}
