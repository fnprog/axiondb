use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_bughunt2_sec_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct TestServer {
    pg: String,
    shutdown: Arc<AtomicBool>,
    worker: thread::JoinHandle<()>,
    _dir: PathBuf,
}

fn start(config: PgServerConfig, dir: PathBuf) -> TestServer {
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "sec").unwrap()));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let pg = server.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    let worker = thread::spawn(move || {
        let _ = server.serve_with_shutdown(flag);
    });
    TestServer {
        pg,
        shutdown,
        worker,
        _dir: dir,
    }
}

impl TestServer {
    fn stop(self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let TestServer { shutdown: _, worker, _dir, .. } = self;
        let _ = worker.join();
        let _ = std::fs::remove_dir_all(_dir);
    }
}

fn connect_key(pg: &str, key: &str) -> PgClient<TcpStream> {
    PgClient::connect_with_api_key(
        TcpStream::connect(pg).unwrap(),
        "u",
        "axiondb",
        key,
        false,
    )
    .unwrap()
}

fn rows(out: axion_pgwire::PgQueryOutput) -> Vec<Vec<String>> {
    assert!(out.error.is_none(), "query error: {:?}", out.error);
    out.rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|c| c.unwrap_or_default())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn tenant_rls_cte_and_search_isolation() {
    let dir = temp_dir("tenant");
    let config = PgServerConfig::default()
        .with_tenant_policy("docs", "tenant");
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let acme = config
        .api_keys
        .create(
            ApiKeySpec::new("acme", PgRole::Admin)
                .with_id("acme")
                .with_tenant("acme"),
        )
        .unwrap();
    let tenantless = config
        .api_keys
        .create(
            ApiKeySpec::new("nobody", PgRole::ReadOnly)
                .with_id("nobody"),
        )
        .unwrap();
    let server = start(config, dir);

    let mut adm = connect_key(&server.pg, &admin.api_key);
    assert!(adm
        .query("CREATE TABLE docs (id INT PRIMARY KEY, tenant TEXT NOT NULL, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(adm
        .query(
            "INSERT INTO docs VALUES (1,'acme','shared walrus'),(2,'globex','globex walrus');"
        )
        .unwrap()
        .error
        .is_none());
    assert!(adm
        .query("CREATE SEARCH INDEX docs_idx ON docs TEXT body;")
        .unwrap()
        .error
        .is_none());
    assert!(adm
        .query("CREATE VIEW docs_v AS SELECT id, tenant, body FROM docs;")
        .unwrap()
        .error
        .is_none());
    assert!(adm
        .query("CREATE MATERIALIZED VIEW docs_mv AS SELECT id, tenant, body FROM docs;")
        .unwrap()
        .error
        .is_none());
    adm.close().unwrap();

    // Baseline: tenant query is filtered.
    let mut c = connect_key(&server.pg, &acme.api_key);
    let baseline = rows(c
        .query("SELECT id, tenant FROM docs ORDER BY id;")
        .unwrap());
    assert_eq!(baseline, vec![vec!["1", "acme"]]);

    // CTE self-reference resolves to the base table and must still be tenant filtered.
    let cte = rows(c
        .query("WITH docs AS (SELECT id, tenant, body FROM docs) SELECT id, tenant FROM docs ORDER BY id;")
        .unwrap());
    assert_eq!(
        cte,
        vec![vec!["1", "acme"]],
        "CTE self-reference bypassed tenant row policy"
    );

    // SEARCH on an index bound to a protected table must apply the tenant filter.
    let search = rows(c
        .query("SEARCH docs_idx TEXT 'walrus' LIMIT 5;")
        .unwrap());
    assert_eq!(
        search.len(),
        1,
        "search leaked rows across tenants: {search:?}"
    );
    assert_eq!(search[0][0], "1");

    let view_rows = rows(c
        .query("SELECT id, tenant FROM docs_v ORDER BY id;")
        .unwrap());
    assert_eq!(view_rows, vec![vec!["1", "acme"]], "view leaked rows");
    let mv_rows = rows(c
        .query("SELECT id, tenant FROM docs_mv ORDER BY id;")
        .unwrap());
    assert_eq!(mv_rows, vec![vec!["1", "acme"]], "materialized view leaked rows");

    let changes = rows(c.query("SHOW CHANGES ON docs;").unwrap());
    assert!(
        changes.iter().all(|row| {
            let new_row = &row[5];
            let old_row = &row[4];
            (!new_row.contains("globex")) && (!old_row.contains("globex"))
        }),
        "SHOW CHANGES leaked other tenant rows: {changes:?}"
    );
    assert!(!changes.is_empty(), "expected acme change event");
    c.close().unwrap();

    // Tenantless non-admin must not be able to read protected table or search it.
    let mut t = connect_key(&server.pg, &tenantless.api_key);
    let direct = t.query("SELECT id FROM docs;").unwrap();
    assert!(direct.error.is_some(), "tenantless read of protected table succeeded");
    let search_denied = t.query("SEARCH docs_idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(
        search_denied.error.is_some(),
        "tenantless search leaked protected rows: {:?}",
        search_denied.rows
    );
    let view_denied = t.query("SELECT id FROM docs_v;").unwrap();
    assert!(
        view_denied.error.is_some() || view_denied.rows.is_empty(),
        "tenantless view leaked protected rows: {:?}",
        view_denied.rows
    );
    let mv_denied = t.query("SELECT id FROM docs_mv;").unwrap();
    assert!(
        mv_denied.error.is_some() || mv_denied.rows.is_empty(),
        "tenantless materialized view leaked protected rows: {:?}",
        mv_denied.rows
    );
    let changes_denied = t.query("SHOW CHANGES ON docs;").unwrap();
    assert!(
        changes_denied.error.is_some(),
        "tenantless SHOW CHANGES on protected table succeeded"
    );
    let changes_all = t.query("SHOW CHANGES;").unwrap();
    if changes_all.error.is_none() {
        assert!(
            rows(changes_all).is_empty(),
            "tenantless SHOW CHANGES leaked protected events"
        );
    }
    t.close().unwrap();
    server.stop();
}

#[test]
fn table_scopes_cte_and_show_changes_and_view_sources() {
    let dir = temp_dir("scopes");
    let config = PgServerConfig::default();
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let docs_only = config
        .api_keys
        .create(
            ApiKeySpec::new("docs", PgRole::Admin)
                .with_id("docs")
                .with_tables(["docs"]),
        )
        .unwrap();
    let server = start(config, dir);
    let mut adm = connect_key(&server.pg, &admin.api_key);
    assert!(adm
        .query(
            "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT);
             CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT);
             INSERT INTO docs VALUES (1, 'public');
             INSERT INTO secrets VALUES (9, 'top-secret');"
        )
        .unwrap()
        .error
        .is_none());
    adm.close().unwrap();

    let mut c = connect_key(&server.pg, &docs_only.api_key);
    let direct = c.query("SELECT id FROM secrets;").unwrap();
    assert!(direct.error.is_some(), "table scope not enforced directly");

    // A CTE named like the unscoped table shadows it in extract_table_refs.
    let cte = c
        .query("WITH secrets AS (SELECT id, body FROM secrets) SELECT id, body FROM secrets;")
        .unwrap();
    assert!(
        cte.error.is_some(),
        "CTE self-reference bypassed table scope: rows={:?}",
        cte.rows
    );

    // SHOW CHANGES must be scoped to the referenced table.
    let changes = c.query("SHOW CHANGES ON secrets;").unwrap();
    assert!(
        changes.error.is_some(),
        "SHOW CHANGES bypassed table scope: rows={:?}",
        changes.rows
    );
    let changes_all = c.query("SHOW CHANGES;").unwrap();
    assert!(
        changes_all.error.is_some(),
        "unscoped SHOW CHANGES bypassed table scope: rows={:?}",
        changes_all.rows
    );
    let allowed_changes = c.query("SHOW CHANGES ON docs;").unwrap();
    assert!(
        allowed_changes.error.is_none(),
        "scoped SHOW CHANGES on allowed table failed: {:?}",
        allowed_changes.error
    );
    c.close().unwrap();
    server.stop();
}

#[test]
fn table_scopes_cover_keyword_named_tables_and_indexes() {
    let dir = temp_dir("keyword_names");
    let config = PgServerConfig::default();
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let scoped = config
        .api_keys
        .create(
            ApiKeySpec::new("docs", PgRole::Admin)
                .with_id("docs")
                .with_tables(["docs"])
                .with_indexes(["allowed_idx"]),
        )
        .unwrap();
    let server = start(config, dir);
    let mut adm = connect_key(&server.pg, &admin.api_key);
    assert!(adm
        .query(
            "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT);
             CREATE TABLE \"order\" (id INT PRIMARY KEY, body TEXT);
             INSERT INTO docs VALUES (1, 'walrus');
             INSERT INTO \"order\" VALUES (9, 'secret');"
        )
        .unwrap()
        .error
        .is_none());
    assert!(adm
        .query("CREATE SEARCH INDEX \"index\" ON docs TEXT body;")
        .unwrap()
        .error
        .is_none());
    adm.close().unwrap();

    let mut c = connect_key(&server.pg, &scoped.api_key);
    let direct = c.query("SELECT * FROM \"order\";").unwrap();
    assert!(
        direct.error.is_some(),
        "table scope bypassed with keyword-named table: {:?}",
        direct.rows
    );
    let search = c.query("SEARCH \"index\" TEXT 'walrus';").unwrap();
    assert!(
        search.error.is_some(),
        "index scope bypassed with keyword-named index: {:?}",
        search.rows
    );
    c.close().unwrap();
    server.stop();
}

#[test]
fn index_scopes_cover_search_create_drop_and_refresh() {
    let dir = temp_dir("index_scopes");
    let config = PgServerConfig::default();
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let idx_key = config
        .api_keys
        .create(
            ApiKeySpec::new("idx", PgRole::Admin)
                .with_id("idx")
                .with_indexes(["allowed_idx"]),
        )
        .unwrap();
    let server = start(config, dir);
    let mut adm = connect_key(&server.pg, &admin.api_key);
    assert!(adm
        .query(
            "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT);
             INSERT INTO docs VALUES (1, 'walrus');"
        )
        .unwrap()
        .error
        .is_none());
    adm.close().unwrap();

    let mut c = connect_key(&server.pg, &idx_key.api_key);
    assert!(
        c.query("CREATE SEARCH INDEX forbidden_idx ON docs TEXT body;")
            .unwrap()
            .error
            .is_some(),
        "CREATE SEARCH INDEX bypassed index scope"
    );
    let allowed = c.query("CREATE SEARCH INDEX allowed_idx ON docs TEXT body;").unwrap();
    assert!(
        allowed.error.is_none(),
        "allowed search index create failed: {:?}",
        allowed.error
    );
    assert!(
        c.query("SEARCH forbidden_idx TEXT 'walrus';")
            .unwrap()
            .error
            .is_some(),
        "SEARCH query bypassed index scope"
    );
    assert!(
        c.query("SEARCH REFRESH forbidden_idx;")
            .unwrap()
            .error
            .is_some(),
        "SEARCH REFRESH bypassed index scope"
    );
    assert!(
        c.query("DROP SEARCH INDEX forbidden_idx;")
            .unwrap()
            .error
            .is_some(),
        "DROP SEARCH INDEX bypassed index scope"
    );
    let ok = c.query("SEARCH allowed_idx TEXT 'walrus';").unwrap();
    assert!(ok.error.is_none(), "allowed search failed: {:?}", ok.error);
    c.close().unwrap();
    server.stop();
}


#[test]
fn uppercase_policy_configuration_still_normalizes_and_filters() {
    let dir = temp_dir("upper_policy");
    let config = PgServerConfig::default().with_tenant_policy("DOCS", "TENANT");
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let acme = config
        .api_keys
        .create(
            ApiKeySpec::new("acme", PgRole::ReadOnly)
                .with_id("acme")
                .with_tenant("acme"),
        )
        .unwrap();
    let server = start(config, dir);
    let mut adm = connect_key(&server.pg, &admin.api_key);
    assert!(adm
        .query("CREATE TABLE docs (id INT PRIMARY KEY, tenant TEXT NOT NULL); INSERT INTO docs VALUES (1,'acme'),(2,'globex');")
        .unwrap()
        .error
        .is_none());
    adm.close().unwrap();
    let mut c = connect_key(&server.pg, &acme.api_key);
    assert_eq!(
        rows(c.query("SELECT id FROM docs ORDER BY id;").unwrap()),
        vec![vec!["1"]]
    );
    c.close().unwrap();
    server.stop();
}
