//! Real multi-process HA integration test (no root/Docker):
//! launches multiple `axion serve --ha-*` processes on loopback with temp data
//! dirs and validates write quorum, auto-failover, lease/quorum loss via OS
//! process stop/continue (SIGSTOP/SIGCONT), and restart/heal convergence.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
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
        let peers: Vec<(String, String)> = peers
            .iter()
            .map(|(pid, addr)| ((*pid).to_string(), (*addr).to_string()))
            .collect();
        Self::spawn_impl(
            id,
            dir,
            ha_addr,
            &peers,
            role,
            primary_addr,
            None,
            "127.0.0.1:0",
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_impl(
        id: &str,
        dir: PathBuf,
        ha_addr: String,
        peers: &[(String, String)],
        role: &str,
        primary_addr: Option<&str>,
        netns: Option<&str>,
        pg_bind: &str,
        pg_host_override: Option<&str>,
    ) -> Self {
        let mut last_failure = String::new();
        for attempt in 1..=3 {
            let mut cmd = if let Some(ns) = netns {
                let mut c = Command::new("ip");
                c.args(["netns", "exec", ns, &axion_bin()]);
                c
            } else {
                Command::new(axion_bin())
            };
            cmd.args([
                "serve",
                "--addr",
                pg_bind,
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
            if netns.is_some() {
                // Isolated netns test binds each node's private 0.0.0.0 address.
                cmd.arg("--allow-insecure");
            }
            let mut child = cmd
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap_or_else(|e| panic!("spawn axion {id}: {e}"));
            let stdout = child.stdout.take().unwrap();
            let mut stderr = child.stderr.take().unwrap();
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            if line.starts_with("AxionDB PGWire v3 listening on ") {
                let raw_pg_addr = line
                    .split("listening on ")
                    .nth(1)
                    .unwrap()
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .to_string();
                let pg_addr = if let Some(host) = pg_host_override {
                    let port = raw_pg_addr.rsplit(':').next().unwrap();
                    format!("{host}:{port}")
                } else {
                    raw_pg_addr
                };
                // Keep draining stdout/stderr so the pipes cannot block serve.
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
                return Self {
                    id: id.to_string(),
                    child,
                    pg_addr,
                };
            }
            let mut err = String::new();
            let _ = stderr.read_to_string(&mut err);
            let _ = child.wait();
            last_failure = format!("attempt {attempt}: startup line {:?}, stderr: {}", line, err);
            if attempt < 3 {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        panic!("spawn axion {id} failed after 3 attempts: {last_failure}");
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

fn ha_status(addr: &str) -> Result<axion_ha::NodeStatus, String> {
    axion_ha::query_status(addr, TOKEN, Duration::from_millis(800)).map_err(|e| e.to_string())
}

#[derive(Default)]
struct LinkFault {
    blocked: AtomicBool,
    duplicate_every: AtomicU64,
    drop_every: AtomicU64,
    reorder: AtomicBool,
    corrupt_first: AtomicBool,
    active: AtomicU64,
    connections: AtomicU64,
    duplicated_chunks: AtomicU64,
    dropped_chunks: AtomicU64,
    reordered_chunks: AtomicU64,
    corrupted_chunks: AtomicU64,
    epoch: AtomicU64,
}

struct ProcessProxy {
    ids: Vec<String>,
    real_addrs: BTreeMap<String, String>,
    proxy_addrs: BTreeMap<(String, String), String>,
    links: BTreeMap<(String, String), Arc<LinkFault>>,
    shutdown: Arc<AtomicBool>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

impl ProcessProxy {
    fn new(ids: &[&str], real_addrs: &[String]) -> Self {
        assert_eq!(ids.len(), real_addrs.len());
        let mut real = BTreeMap::new();
        for (id, addr) in ids.iter().zip(real_addrs.iter()) {
            real.insert((*id).to_string(), addr.clone());
        }
        let mut net = Self {
            ids: ids.iter().map(|s| s.to_string()).collect(),
            real_addrs: real,
            proxy_addrs: BTreeMap::new(),
            links: BTreeMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
            handles: Vec::new(),
        };
        for src in ids {
            for dst in ids {
                if src == dst {
                    continue;
                }
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let proxy_addr = listener.local_addr().unwrap().to_string();
                listener.set_nonblocking(true).unwrap();
                let key = (src.to_string(), dst.to_string());
                let link = Arc::new(LinkFault::default());
                let dst_real = net.real_addrs.get(*dst).unwrap().clone();
                let link2 = Arc::clone(&link);
                let shutdown = Arc::clone(&net.shutdown);
                let handle = std::thread::spawn(move || loop {
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    match listener.accept() {
                        Ok((client, _)) => {
                            if shutdown.load(Ordering::SeqCst)
                                || link2.blocked.load(Ordering::SeqCst)
                            {
                                let _ = client.shutdown(Shutdown::Both);
                                continue;
                            }
                            link2.connections.fetch_add(1, Ordering::SeqCst);
                            link2.active.fetch_add(1, Ordering::SeqCst);
                            let dst_addr = dst_real.clone();
                            let link3 = Arc::clone(&link2);
                            let shutdown3 = Arc::clone(&shutdown);
                            std::thread::spawn(move || {
                                struct ActiveGuard(Arc<LinkFault>);
                                impl Drop for ActiveGuard {
                                    fn drop(&mut self) {
                                        self.0.active.fetch_sub(1, Ordering::SeqCst);
                                    }
                                }
                                let guard = ActiveGuard(Arc::clone(&link3));
                                proxy_connection(client, &dst_addr, &link3, &shutdown3);
                                drop(guard);
                            });
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => std::thread::sleep(Duration::from_millis(2)),
                    }
                });
                net.proxy_addrs.insert(key.clone(), proxy_addr);
                net.links.insert(key, link);
                net.handles.push(handle);
            }
        }
        net
    }

    fn peers_for(&self, src: &str) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for id in &self.ids {
            let addr = if id == src {
                self.real_addrs.get(id).unwrap().clone()
            } else {
                self.proxy_addrs
                    .get(&(src.to_string(), id.clone()))
                    .unwrap()
                    .clone()
            };
            out.push((id.clone(), addr));
        }
        out
    }

    fn link(&self, src: &str, dst: &str) -> Arc<LinkFault> {
        Arc::clone(&self.links.get(&(src.to_string(), dst.to_string())).unwrap())
    }

    fn set_blocked(&self, src: &str, dst: &str, blocked: bool) {
        self.link(src, dst).blocked.store(blocked, Ordering::SeqCst);
    }

    fn clear_faults(&self) {
        for link in self.links.values() {
            link.blocked.store(false, Ordering::SeqCst);
            link.duplicate_every.store(0, Ordering::SeqCst);
            link.drop_every.store(0, Ordering::SeqCst);
            link.reorder.store(false, Ordering::SeqCst);
            link.corrupt_first.store(false, Ordering::SeqCst);
            // Force any proxy pipe that saw reordered/dropped/duplicated bytes
            // to close so the peers reconnect on a clean byte stream.
            link.epoch.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Drop for ProcessProxy {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

fn proxy_connection(
    client: TcpStream,
    dst_addr: &str,
    link: &Arc<LinkFault>,
    shutdown: &Arc<AtomicBool>,
) {
    let upstream = match TcpStream::connect(dst_addr) {
        Ok(s) => s,
        Err(_) => {
            let _ = client.shutdown(Shutdown::Both);
            return;
        }
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);
    let client_reader = match client.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let upstream_reader = match upstream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let stop = Arc::new(AtomicBool::new(false));
    let c2 = Arc::clone(&stop);
    let l2 = Arc::clone(link);
    let s2 = Arc::clone(shutdown);
    let req = std::thread::spawn(move || proxy_pipe(client_reader, upstream, l2, c2, s2));
    let c3 = Arc::clone(&stop);
    let l3 = Arc::clone(link);
    let s3 = Arc::clone(shutdown);
    let resp = std::thread::spawn(move || proxy_pipe(upstream_reader, client, l3, c3, s3));
    let _ = req.join();
    stop.store(true, Ordering::SeqCst);
    let _ = resp.join();
}

fn proxy_pipe(
    mut reader: TcpStream,
    mut writer: TcpStream,
    link: Arc<LinkFault>,
    stop: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
) {
    let _ = reader.set_read_timeout(Some(Duration::from_millis(30)));
    let _ = writer.set_write_timeout(Some(Duration::from_millis(500)));
    let mut buf = [0u8; 8192];
    let mut count = 0u64;
    let mut pending: Option<Vec<u8>> = None;
    let mut first_chunk = true;
    let epoch = link.epoch.load(Ordering::SeqCst);
    loop {
        if stop.load(Ordering::SeqCst)
            || shutdown.load(Ordering::SeqCst)
            || link.blocked.load(Ordering::SeqCst)
            || link.epoch.load(Ordering::SeqCst) != epoch
        {
            break;
        }
        if !link.reorder.load(Ordering::SeqCst) {
            if let Some(prev) = pending.take() {
                if writer.write_all(&prev).is_err() {
                    break;
                }
                let _ = writer.flush();
            }
        }
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        if stop.load(Ordering::SeqCst)
            || shutdown.load(Ordering::SeqCst)
            || link.blocked.load(Ordering::SeqCst)
        {
            break;
        }
        count = count.wrapping_add(1);
        let drop_every = link.drop_every.load(Ordering::SeqCst);
        if drop_every > 0 && count % drop_every == 0 {
            link.dropped_chunks.fetch_add(1, Ordering::SeqCst);
            continue;
        }
        let mut chunk = buf[..n].to_vec();
        if first_chunk {
            first_chunk = false;
            if link.corrupt_first.load(Ordering::SeqCst) && !chunk.is_empty() {
                chunk[0] ^= 0xff;
                link.corrupted_chunks.fetch_add(1, Ordering::SeqCst);
            }
        }
        if link.reorder.load(Ordering::SeqCst) {
            if let Some(prev) = pending.take() {
                link.reordered_chunks.fetch_add(1, Ordering::SeqCst);
                if writer.write_all(&chunk).is_err() {
                    break;
                }
                let _ = writer.flush();
                chunk = prev;
            } else {
                pending = Some(chunk);
                continue;
            }
        }
        if writer.write_all(&chunk).is_err() {
            break;
        }
        let duplicate_every = link.duplicate_every.load(Ordering::SeqCst);
        if duplicate_every > 0 && count % duplicate_every == 0 {
            link.duplicated_chunks.fetch_add(1, Ordering::SeqCst);
            if writer.write_all(&chunk).is_err() {
                break;
            }
        }
        let _ = writer.flush();
        if link.blocked.load(Ordering::SeqCst) {
            break;
        }
    }
    let _ = reader.shutdown(Shutdown::Both);
    let _ = writer.shutdown(Shutdown::Both);
}

#[test]
fn multiprocess_ha_asymmetric_partition_and_packet_faults_heal() {
    let ids = ["a", "b", "c"];
    let real_addrs: Vec<String> = ids.iter().map(|_| free_addr()).collect();
    let proxy = ProcessProxy::new(&ids, &real_addrs);
    let base = TempDir::new("proxy");
    let dir_for = |id: &str| base.path().join(id);

    let mut procs: BTreeMap<&str, Proc> = BTreeMap::new();
    procs.insert(
        "a",
        Proc::spawn_impl(
            "a",
            dir_for("a"),
            real_addrs[0].clone(),
            &proxy.peers_for("a"),
            "primary",
            None,
            None,
            "127.0.0.1:0",
            None,
        ),
    );
    for (i, id) in ["b", "c"].iter().enumerate() {
        let primary = proxy.peers_for(id.as_ref()).into_iter().find(|(pid, _)| pid == "a").unwrap().1;
        procs.insert(
            id,
            Proc::spawn_impl(
                id,
                dir_for(id),
                real_addrs[i + 1].clone(),
                &proxy.peers_for(id),
                "standby",
                Some(&primary),
                None,
                "127.0.0.1:0",
                None,
            ),
        );
    }
    let a_pg = procs["a"].pg_addr.clone();
    let b_pg = procs["b"].pg_addr.clone();
    let c_pg = procs["c"].pg_addr.clone();
    let a_ha = real_addrs[0].clone();
    let b_ha = real_addrs[1].clone();
    let c_ha = real_addrs[2].clone();

    assert!(try_query(&a_pg, "CREATE TABLE t (id INT PRIMARY KEY);").unwrap().error.is_none());
    assert!(try_query(&a_pg, "INSERT INTO t VALUES (1);").unwrap().error.is_none());
    wait_until(Duration::from_secs(10), "baseline replicated", || {
        row_count(&b_pg) == Some(1) && row_count(&c_pg) == Some(1)
    });

    // Asymmetric partition: block only b->a (standby->primary initiation).
    // a can still probe b via a->b, but b cannot join/replicate from a. The
    // a+c majority continues; b must not become a competing primary.
    proxy.set_blocked("b", "a", true);
    wait_until(Duration::from_secs(5), "blocked b->a session closes", || {
        proxy.link("b", "a").active.load(Ordering::SeqCst) == 0
    });
    let out = try_query(&a_pg, "INSERT INTO t VALUES (2);").unwrap();
    assert!(out.error.is_none(), "majority must keep writing: {:?}", out.error);
    wait_until(Duration::from_secs(10), "c replicates across asymmetric partition", || {
        row_count(&c_pg) == Some(2)
    });
    assert_eq!(row_count(&b_pg), Some(1), "asymmetrically isolated b must lag");
    let bs = ha_status(&b_ha).unwrap();
    assert_eq!(bs.role_str(), "standby", "b must not promote: {bs:?}");
    proxy.set_blocked("b", "a", false);
    wait_until(Duration::from_secs(10), "healed b catches up", || {
        row_count(&b_pg) == Some(2)
    });
    let out = try_query(&b_pg, "INSERT INTO t VALUES (99);").unwrap();
    assert!(out.error.is_some(), "standby must remain read-only");

    // Packet faults on c->a while the a+b majority keeps committing.
    let link = proxy.link("c", "a");
    let dup_before = link.duplicated_chunks.load(Ordering::SeqCst);
    link.duplicate_every.store(1, Ordering::SeqCst);
    wait_until(Duration::from_secs(8), "duplicate fault exercised", || {
        link.duplicated_chunks.load(Ordering::SeqCst) > dup_before
    });
    for id in 3..=6 {
        let out = try_query(&a_pg, &format!("INSERT INTO t VALUES ({id});")).unwrap();
        assert!(out.error.is_none(), "majority commit {id} failed: {:?}", out.error);
    }
    wait_until(Duration::from_secs(10), "b replicates majority commits", || {
        row_count(&b_pg) == Some(6)
    });
    proxy.clear_faults();
    link.corrupt_first.store(false, Ordering::SeqCst);
    wait_until(Duration::from_secs(15), "c converges after duplicate fault", || {
        row_count(&c_pg) == Some(6)
    });

    let drop_before = link.dropped_chunks.load(Ordering::SeqCst);
    link.drop_every.store(1, Ordering::SeqCst);
    wait_until(Duration::from_secs(8), "drop fault exercised", || {
        link.dropped_chunks.load(Ordering::SeqCst) > drop_before
    });
    proxy.clear_faults();

    // Force a fresh c->a connection, then corrupt its first frame header.
    let corrupt_before = link.corrupted_chunks.load(Ordering::SeqCst);
    proxy.set_blocked("c", "a", true);
    wait_until(Duration::from_secs(5), "c->a existing session closes", || {
        link.active.load(Ordering::SeqCst) == 0
    });
    link.corrupt_first.store(true, Ordering::SeqCst);
    proxy.set_blocked("c", "a", false);
    wait_until(Duration::from_secs(8), "corrupt fault exercised", || {
        link.corrupted_chunks.load(Ordering::SeqCst) > corrupt_before
    });
    proxy.clear_faults();
    link.corrupt_first.store(false, Ordering::SeqCst);

    let out = try_query(&a_pg, "INSERT INTO t VALUES (7);").unwrap();
    assert!(out.error.is_none(), "write after corrupt fault failed: {:?}", out.error);
    wait_until(Duration::from_secs(10), "c reconnects and replicates row 7", || {
        row_count(&c_pg) == Some(7)
    });

    // Reorder on the now-active healthy session (heartbeats/acks supply chunks).
    let reorder_before = link.reordered_chunks.load(Ordering::SeqCst);
    link.reorder.store(true, Ordering::SeqCst);
    wait_until(Duration::from_secs(8), "reorder fault exercised", || {
        link.reordered_chunks.load(Ordering::SeqCst) > reorder_before
    });
    proxy.clear_faults();
    let out = try_query(&a_pg, "INSERT INTO t VALUES (8);").unwrap();
    assert!(out.error.is_none(), "write after reorder fault failed: {:?}", out.error);
    wait_until(Duration::from_secs(15), "c converges after reorder cleared", || {
        row_count(&c_pg) == Some(8)
    });
    wait_until(Duration::from_secs(10), "b reaches final row", || {
        row_count(&b_pg) == Some(8)
    });
    let a_status = ha_status(&a_ha).unwrap();
    let b_status = ha_status(&b_ha).unwrap();
    let c_status = ha_status(&c_ha).unwrap();
    assert_eq!(a_status.local_lsn, c_status.local_lsn);
    assert_eq!(a_status.local_lsn, b_status.local_lsn);
    assert_eq!(c_status.role_str(), "standby");
    let _ = procs;
}

fn netns_map() -> Option<BTreeMap<String, (String, String)>> {
    let raw = std::env::var("AXION_HA_NETNS").ok()?;
    let mut map = BTreeMap::new();
    for part in raw.split(',') {
        let mut fields = part.split('=');
        let id = fields.next()?.to_string();
        let ns = fields.next()?.to_string();
        let ip = fields.next()?.to_string();
        if fields.next().is_some() || id.is_empty() || ns.is_empty() || ip.is_empty() {
            return None;
        }
        map.insert(id, (ns, ip));
    }
    Some(map)
}

#[test]
#[ignore = "requires root + Linux netns/veth setup; run scripts/ha_netns_test.sh"]
fn netns_veth_netem_multihost_failover_and_heal() {
    let map = netns_map().expect(
        "AXION_HA_NETNS not set; run via scripts/ha_netns_test.sh (requires root/netns)",
    );
    let ids = ["a", "b", "c"];
    let ha_addr = |id: &str| format!("{}:7001", map[id].1);
    let peers: Vec<(String, String)> = ids
        .iter()
        .map(|id| ((*id).to_string(), ha_addr(id)))
        .collect();
    let base = TempDir::new("netns");
    let dir_for = |id: &str| base.path().join(id);
    let spawn_node = |id: &str, dir: PathBuf, role: &str, primary: Option<&str>| {
        let (ns, ip) = map[id].clone();
        Proc::spawn_impl(
            id,
            dir,
            ha_addr(id),
            &peers,
            role,
            primary,
            Some(&ns),
            "0.0.0.0:5432",
            Some(&ip),
        )
    };
    let mut procs: BTreeMap<&str, Proc> = BTreeMap::new();
    procs.insert("a", spawn_node("a", dir_for("a"), "primary", None));
    procs.insert(
        "b",
        spawn_node("b", dir_for("b"), "standby", Some(&ha_addr("a"))),
    );
    procs.insert(
        "c",
        spawn_node("c", dir_for("c"), "standby", Some(&ha_addr("a"))),
    );
    let pg_addr = |id: &str| format!("{}:5432", map[id].1);
    let a_pg = pg_addr("a");
    let b_pg = pg_addr("b");
    let c_pg = pg_addr("c");

    let out = try_query(&a_pg, "CREATE TABLE t (id INT PRIMARY KEY);").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    let out = try_query(&a_pg, "INSERT INTO t VALUES (1);").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    wait_until(Duration::from_secs(15), "netns standbys replicate base", || {
        row_count(&b_pg) == Some(1) && row_count(&c_pg) == Some(1)
    });

    procs.get_mut("a").unwrap().kill_and_wait();
    let mut leader_id = None;
    wait_until(Duration::from_secs(20), "netns majority elects after kill", || {
        let mut primaries = Vec::new();
        for id in ["b", "c"] {
            if let Ok(st) = ha_status(&ha_addr(id)) {
                if st.role_str() == "primary" && !st.fenced && !st.read_only {
                    primaries.push(id);
                }
            }
        }
        if primaries.len() == 1 {
            leader_id = Some(primaries[0]);
            return true;
        }
        false
    });
    let leader_id = leader_id.unwrap();
    let leader_pg = if leader_id == "b" { &b_pg } else { &c_pg };
    let follower_pg = if leader_id == "b" { &c_pg } else { &b_pg };
    wait_until(Duration::from_secs(10), "netns leader accepts writes", || {
        matches!(
            try_query(leader_pg, "INSERT INTO t VALUES (2);"),
            Ok(out) if out.error.is_none()
        )
    });
    wait_until(Duration::from_secs(10), "netns follower converges", || {
        row_count(follower_pg) == Some(2)
    });
    assert_eq!(row_count(leader_pg), Some(2));

    // Restart the old primary data dir as a read-only auto standby in its netns.
    let old_dir = dir_for("a");
    procs.remove("a").unwrap().kill_and_wait();
    let restarted = spawn_node("a", old_dir, "standby", None);
    procs.insert("a", restarted);
    wait_until(Duration::from_secs(20), "old primary rejoins read-only", || {
        matches!(
            ha_status(&ha_addr("a")),
            Ok(st) if st.role_str() == "standby" && st.last_index >= 2
        ) && row_count(&a_pg) == Some(2)
    });
    let st = ha_status(&ha_addr("a")).unwrap();
    assert_eq!(st.role_str(), "standby");
    assert!(st.read_only);
}
