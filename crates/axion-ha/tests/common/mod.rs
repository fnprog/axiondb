#![allow(dead_code)]

pub mod proxy;

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_crypto::{CryptoAlgorithm, EncryptedEnv, EncryptedFile};
use axion_ha::{HaConfig, HaEncryption, HaPeer, HaPrimary, HaRole, HaStandby, HaTlsConfig, NodeStatus};
use axion_hal::{Environment, IoResult, Network, OsEnv, OsFile, Scheduler, StorageFile, VirtualTimestamp};
use axion_pgwire::{PgClient, PgServer, PgServerConfig};
use axion_schema::TableEngine;

pub const TOKEN: &str = "ha-integration-test-token";
pub const PREFIX: &str = "axion";

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub fn temp_dir(tag: &str) -> PathBuf {
    let n = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "axion_ha_test_{tag}_{}_{}",
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn free_addr() -> String {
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

pub fn make_peers(ids: &[&str], addrs: &[String]) -> Vec<HaPeer> {
    ids.iter()
        .zip(addrs.iter())
        .map(|(id, addr)| HaPeer {
            id: (*id).to_string(),
            addr: addr.clone(),
        })
        .collect()
}

pub fn wait_until(timeout: Duration, what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("condition not met within {:?}: {}", timeout, what);
}

pub enum TestFile {
    Plain(OsFile),
    Encrypted(EncryptedFile<OsFile>),
}

impl StorageFile for TestFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        match self {
            TestFile::Plain(f) => f.read_at(offset, buf),
            TestFile::Encrypted(f) => f.read_at(offset, buf),
        }
    }
    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        match self {
            TestFile::Plain(f) => f.write_at(offset, data),
            TestFile::Encrypted(f) => f.write_at(offset, data),
        }
    }
    fn sync_all(&mut self) -> IoResult<()> {
        match self {
            TestFile::Plain(f) => f.sync_all(),
            TestFile::Encrypted(f) => f.sync_all(),
        }
    }
    fn len(&self) -> IoResult<u64> {
        match self {
            TestFile::Plain(f) => f.len(),
            TestFile::Encrypted(f) => f.len(),
        }
    }
    fn set_len(&mut self, size: u64) -> IoResult<()> {
        match self {
            TestFile::Plain(f) => f.set_len(size),
            TestFile::Encrypted(f) => f.set_len(size),
        }
    }
}

pub enum TestEnv {
    Plain(OsEnv),
    Encrypted(EncryptedEnv<OsEnv>),
}

impl Environment for TestEnv {
    type File = TestFile;

    fn now(&self) -> VirtualTimestamp {
        match self {
            TestEnv::Plain(env) => env.now(),
            TestEnv::Encrypted(env) => env.now(),
        }
    }
    fn advance_time(&mut self, ticks: u64) {
        match self {
            TestEnv::Plain(env) => env.advance_time(ticks),
            TestEnv::Encrypted(env) => env.advance_time(ticks),
        }
    }
    fn random_u64(&mut self) -> u64 {
        match self {
            TestEnv::Plain(env) => env.random_u64(),
            TestEnv::Encrypted(env) => env.random_u64(),
        }
    }
    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        Ok(match self {
            TestEnv::Plain(env) => TestFile::Plain(env.open_file(path)?),
            TestEnv::Encrypted(env) => TestFile::Encrypted(env.open_file(path)?),
        })
    }
    fn file_exists(&self, path: &str) -> bool {
        match self {
            TestEnv::Plain(env) => env.file_exists(path),
            TestEnv::Encrypted(env) => env.file_exists(path),
        }
    }
    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        match self {
            TestEnv::Plain(env) => env.remove_file(path),
            TestEnv::Encrypted(env) => env.remove_file(path),
        }
    }
    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        match self {
            TestEnv::Plain(env) => env.rename_file(from, to),
            TestEnv::Encrypted(env) => env.rename_file(from, to),
        }
    }
    fn list_files(&self) -> Vec<String> {
        match self {
            TestEnv::Plain(env) => env.list_files(),
            TestEnv::Encrypted(env) => env.list_files(),
        }
    }
    fn scheduler(&mut self) -> &mut dyn Scheduler {
        match self {
            TestEnv::Plain(env) => env.scheduler(),
            TestEnv::Encrypted(env) => env.scheduler(),
        }
    }
    fn network(&mut self) -> &mut dyn Network {
        match self {
            TestEnv::Plain(env) => env.network(),
            TestEnv::Encrypted(env) => env.network(),
        }
    }
}

struct Hook(Arc<HaPrimary>);

impl axion_pgwire::HaReplicationHook for Hook {
    fn check_fenced(&self) -> Result<(), String> {
        self.0.check_fenced().map_err(|e| e.to_string())
    }

    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        self.0.replicate_frames(frames).map_err(|e| e.to_string())
    }
}

struct StandbyHook(Weak<HaStandby>);

impl axion_pgwire::HaReplicationHook for StandbyHook {
    fn check_fenced(&self) -> Result<(), String> {
        let Some(standby) = self.0.upgrade() else {
            return Err("standby stopped".to_string());
        };
        standby.check_fenced().map_err(|e| e.to_string())
    }

    fn is_read_only(&self) -> bool {
        self.0.upgrade().map(|s| s.is_read_only()).unwrap_or(true)
    }

    fn check_read(&self) -> Result<(), String> {
        let Some(standby) = self.0.upgrade() else {
            return Err("standby stopped".to_string());
        };
        standby.check_read().map_err(|e| e.to_string())
    }

    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        let Some(standby) = self.0.upgrade() else {
            return Err("standby stopped".to_string());
        };
        standby.replicate_frames(frames).map_err(|e| e.to_string())
    }
}

pub struct Node {
    pub id: String,
    pub dir: PathBuf,
    pub ha_addr: String,
    pub pg_addr: SocketAddr,
    pub engine: Arc<Mutex<TableEngine<TestEnv>>>,
    pub server: Arc<PgServer<TestEnv>>,
    pg_shutdown: Arc<AtomicBool>,
    pg_handle: Option<JoinHandle<std::io::Result<()>>>,
    pub primary: Option<Arc<HaPrimary>>,
    pub standby: Option<Arc<HaStandby>>,
    pub auto_election: bool,
    pub read_max_staleness: Option<Duration>,
}

#[derive(Clone)]
pub struct StartOpts {
    pub id: String,
    pub dir: PathBuf,
    pub ha_addr: String,
    pub peers: Vec<HaPeer>,
    pub role: HaRole,
    pub primary_addr: Option<String>,
    pub sync_replicas: Option<usize>,
    pub quorum_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<HaTlsConfig>,
    pub compact_after_entries: Option<usize>,
    pub compact_after_bytes: Option<u64>,
    pub auto_election: bool,
    pub election_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub leader_lease: Duration,
    pub read_max_staleness: Option<Duration>,
    pub data_key: Option<[u8; 32]>,
    pub data_algorithm: CryptoAlgorithm,
    pub ha_key: Option<[u8; 32]>,
}

impl StartOpts {
    pub fn new(id: &str, dir: PathBuf, ha_addr: String, peers: Vec<HaPeer>, role: HaRole) -> Self {
        Self {
            id: id.to_string(),
            dir,
            ha_addr,
            peers,
            role,
            primary_addr: None,
            sync_replicas: None,
            quorum_timeout: Duration::from_millis(900),
            io_timeout: Duration::from_millis(450),
            tls: None,
            compact_after_entries: None,
            compact_after_bytes: None,
            auto_election: false,
            election_timeout: Duration::from_millis(600),
            heartbeat_interval: Duration::from_millis(80),
            leader_lease: Duration::from_millis(350),
            read_max_staleness: None,
            data_key: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            ha_key: None,
        }
    }
}

impl Node {
    fn build_ha(opts: &StartOpts) -> HaConfig {
        let mut ha = HaConfig::new(
            opts.id.clone(),
            opts.role.clone(),
            opts.ha_addr.clone(),
            opts.peers.clone(),
            opts.dir.clone(),
        );
        ha.token = Some(TOKEN.to_string());
        ha.sync_replicas = opts.sync_replicas;
        ha.quorum_timeout = opts.quorum_timeout;
        ha.io_timeout = opts.io_timeout;
        ha.reconnect_delay = Duration::from_millis(25);
        ha.probe_interval = Duration::from_millis(80);
        ha.primary_addr = opts.primary_addr.clone();
        if let Some(tls) = &opts.tls {
            ha.tls_cert = tls.cert.clone();
            ha.tls_key = tls.key.clone();
            ha.tls_ca = tls.ca.clone();
            ha.tls_require = tls.require;
            ha.tls_client_cert = tls.client_cert.clone();
            ha.tls_client_key = tls.client_key.clone();
            ha.tls_server_name = tls.server_name.clone();
        }
        if let Some(v) = opts.compact_after_entries {
            ha.compact_after_entries = v;
        }
        if let Some(v) = opts.compact_after_bytes {
            ha.compact_after_bytes = v;
        }
        ha.auto_election = opts.auto_election;
        ha.election_timeout = opts.election_timeout;
        ha.heartbeat_interval = opts.heartbeat_interval;
        ha.leader_lease = opts.leader_lease;
        ha.read_max_staleness = opts.read_max_staleness;
        if let Some(key) = opts.ha_key.or(opts.data_key) {
            ha.encryption = Some(HaEncryption::new(key, opts.data_algorithm));
        }
        ha
    }

    pub fn start(opts: StartOpts) -> Self {
        Self::try_start(opts).unwrap_or_else(|e| panic!("start node failed: {e}"))
    }

    pub fn try_start(opts: StartOpts) -> Result<Self, String> {
        let raw_env = OsEnv::new(opts.dir.clone()).map_err(|e| e.to_string())?;
        let env = match opts.data_key {
            Some(key) => TestEnv::Encrypted(EncryptedEnv::new_with_algorithm(
                raw_env,
                key,
                opts.data_algorithm,
            )),
            None => TestEnv::Plain(raw_env),
        };
        let engine = Arc::new(Mutex::new(
            TableEngine::open_owned(env, PREFIX).map_err(|e| e.to_string())?,
        ));
        let is_standby = matches!(opts.role, HaRole::Standby);
        let mut pg_config = PgServerConfig::default();
        let ha = Self::build_ha(&opts);
        let dynamic_standby = is_standby && (ha.auto_election || ha.read_max_staleness.is_some());
        if is_standby && !dynamic_standby {
            pg_config = pg_config.with_read_only(true);
        }
        let mut primary_handle = None;
        let mut standby_handle = None;
        if is_standby {
            let standby = Arc::new(
                HaStandby::start(Arc::clone(&engine), ha).map_err(|e| e.to_string())?,
            );
            let addr = standby.local_addr();
            if addr.to_string() != opts.ha_addr {
                return Err(format!(
                    "standby bound {} instead of expected {}",
                    addr, opts.ha_addr
                ));
            }
            if dynamic_standby {
                pg_config = pg_config.with_ha_hook(Arc::new(StandbyHook(Arc::downgrade(&standby))));
            }
            standby_handle = Some(standby);
        } else {
            let primary = Arc::new(
                HaPrimary::start(Arc::clone(&engine), ha).map_err(|e| e.to_string())?,
            );
            let addr = primary.local_addr();
            if addr.to_string() != opts.ha_addr {
                return Err(format!(
                    "primary bound {} instead of expected {}",
                    addr, opts.ha_addr
                ));
            }
            pg_config = pg_config.with_ha_hook(Arc::new(Hook(Arc::clone(&primary))));
            primary_handle = Some(primary);
        }
        let server = Arc::new(
            PgServer::bind_with_config("127.0.0.1:0", Arc::clone(&engine), pg_config)
                .map_err(|e| format!("bind pg for {}: {e}", opts.id))?,
        );
        let pg_addr = server.local_addr().unwrap();
        let pg_shutdown = Arc::new(AtomicBool::new(false));
        let srv = Arc::clone(&server);
        let flag = Arc::clone(&pg_shutdown);
        let pg_handle = thread::spawn(move || srv.serve_with_shutdown(flag));
        Ok(Self {
            id: opts.id,
            dir: opts.dir,
            ha_addr: opts.ha_addr,
            pg_addr,
            engine,
            server,
            pg_shutdown,
            pg_handle: Some(pg_handle),
            primary: primary_handle,
            standby: standby_handle,
            auto_election: opts.auto_election,
            read_max_staleness: opts.read_max_staleness,
        })
    }

    pub fn connect(&self) -> PgClient<TcpStream> {
        PgClient::connect(
            TcpStream::connect(self.pg_addr).unwrap(),
            "postgres",
            "axiondb",
            false,
        )
        .unwrap()
    }

    pub fn query(&self, sql: &str) -> axion_pgwire::PgQueryOutput {
        let mut client = self.connect();
        client.query(sql).unwrap()
    }

    pub fn expect_ok(&self, sql: &str) -> axion_pgwire::PgQueryOutput {
        let out = self.query(sql);
        assert!(
            out.error.is_none(),
            "{}: `{}` failed: {:?}",
            self.id,
            sql,
            out.error
        );
        out
    }

    pub fn checksum(&self) -> u64 {
        let guard = self.engine.lock().unwrap();
        guard.store().committed_state_checksum().unwrap()
    }

    pub fn latest_lsn(&self) -> u64 {
        let guard = self.engine.lock().unwrap();
        guard.store().latest_lsn()
    }

    pub fn checkpoint(&self) {
        let mut guard = self.engine.lock().unwrap();
        guard.checkpoint_owned().unwrap();
    }

    pub fn status(&self) -> NodeStatus {
        if let Some(primary) = &self.primary {
            primary.status()
        } else if let Some(standby) = &self.standby {
            standby.status()
        } else {
            panic!("node stopped")
        }
    }

    pub fn is_read_only(&self) -> bool {
        if let Some(standby) = &self.standby {
            standby.is_read_only()
        } else {
            self.status().read_only
        }
    }

    pub fn applied_index(&self) -> u64 {
        if let Some(standby) = &self.standby {
            standby.applied_index()
        } else {
            self.status().last_index
        }
    }

    pub fn applied_lsn(&self) -> u64 {
        if let Some(standby) = &self.standby {
            standby.applied_lsn()
        } else {
            self.status().local_lsn
        }
    }

    pub fn wait_for_index(&self, target: u64, timeout: Duration) -> Result<NodeStatus, String> {
        if let Some(standby) = &self.standby {
            standby.wait_for_index(target, timeout).map_err(|e| e.to_string())
        } else if let Some(primary) = &self.primary {
            let s = primary.status();
            if s.last_index >= target {
                Ok(s)
            } else {
                Err("primary index behind".to_string())
            }
        } else {
            Err("node stopped".to_string())
        }
    }

    pub fn stop(mut self) {
        self.pg_shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.pg_handle.take() {
            let _ = handle.join();
        }
        if let Some(primary) = self.primary.take() {
            primary.signal_shutdown();
        }
        if let Some(standby) = self.standby.take() {
            if let Ok(standby) = Arc::try_unwrap(standby) {
                standby.shutdown();
            }
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.pg_shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.pg_handle.take() {
            let _ = handle.join();
        }
        if let Some(primary) = self.primary.take() {
            primary.signal_shutdown();
        }
        if let Some(standby) = self.standby.take() {
            if let Ok(standby) = Arc::try_unwrap(standby) {
                standby.shutdown();
            }
        }
    }
}

pub fn row_text(out: &axion_pgwire::PgQueryOutput, row: usize, col: usize) -> String {
    out.rows
        .get(row)
        .and_then(|r| r.get(col))
        .and_then(|v| v.clone())
        .unwrap_or_default()
}

pub fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

/// Copies a fixture PEM into a fresh temp directory with mode 0600.
pub fn private_fixture(name: &str) -> PathBuf {
    let dir = temp_dir("tlsfix");
    let dst = dir.join(name);
    std::fs::copy(fixture(name), &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    dst
}

pub fn tls_config(
    require: bool,
    client_identity: bool,
    server_name: Option<&str>,
    ca_name: &str,
) -> HaTlsConfig {
    HaTlsConfig {
        cert: Some(fixture("server_cert.pem")),
        key: Some(private_fixture("server_key.pem")),
        ca: Some(fixture(ca_name)),
        require,
        client_cert: client_identity.then(|| fixture("client_cert.pem")),
        client_key: client_identity.then(|| private_fixture("client_key.pem")),
        server_name: server_name.map(str::to_string),
    }
}
