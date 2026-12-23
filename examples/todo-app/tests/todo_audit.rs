use std::collections::BTreeMap;
use std::io::{Cursor, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use axion_codegen::{generate_rust, parse_schema};
use axion_hal::{DeterministicRng, FaultConfig, IoError, OsEnv, SimEnv};
use axion_pgwire::{serve_stream, PgClient, PgServer};
use axion_schema::{SchemaError, TableEngine};
use todo_app::{TodoItem, TodoService};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn test_todo_app_e2e_and_persistence() {
    // 1. Verify generated_db.rs matches todo.axion exactly
    let schema = parse_schema(include_str!("../todo.axion")).unwrap();
    let expected_code = generate_rust(&schema).replace("\r\n", "\n");
    let actual_code = include_str!("../src/generated_db.rs").replace("\r\n", "\n");
    assert_eq!(actual_code, expected_code);

    // 2. Full E2E CRUD + secondary indexes + columnar analytics + OsEnv persistence
    let dir = std::env::temp_dir().join(format!("axion_todo_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let _guard = TempDirGuard(dir.clone());

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let mut app = TodoService::open(&mut env, "todo").unwrap();

        app.register_user(1, "alice@axion.dev", "Alice").unwrap();
        app.register_user(2, "bob@axion.dev", "Bob").unwrap();

        app.create_todo(10, 1, "Write WAL", 5, Some("CRC32C")).unwrap();
        app.create_todo(11, 1, "Write Raft", 4, None).unwrap();
        app.create_todo(12, 2, "Write PGWire", 3, Some("v3")).unwrap();

        assert!(app.complete_todo(10).unwrap());
        assert!(!app.complete_todo(999).unwrap());

        let alice_todos = app.list_user_todos(1).unwrap();
        assert_eq!(alice_todos.len(), 2);

        let pending = app.list_pending_todos().unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|t| !t.done));

        let stats = app.owner_analytics().unwrap();
        assert_eq!(stats.get(&1), Some(&(2, 9)));
        assert_eq!(stats.get(&2), Some(&(1, 3)));

        assert!(app.delete_todo(11).unwrap());
        app.checkpoint(&mut env).unwrap();
    }

    // Reopen from disk and verify durable recovery
    {
        let mut env = OsEnv::new(dir).unwrap();
        let app = TodoService::open(&mut env, "todo").unwrap();
        assert_eq!(
            app.find_user_by_email("alice@axion.dev").unwrap().unwrap().name,
            "Alice"
        );
        assert_eq!(app.list_user_todos(1).unwrap().len(), 1);
        assert!(app.get_todo(10).unwrap().unwrap().done);
        assert!(app.get_todo(11).unwrap().is_none());
        assert_eq!(app.list_pending_todos().unwrap().len(), 1);
    }
}

struct ReadWriteBuf {
    input: Cursor<Vec<u8>>,
    output: Vec<u8>,
}

impl ReadWriteBuf {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            input: Cursor::new(bytes),
            output: Vec::new(),
        }
    }
}

impl Read for ReadWriteBuf {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.input.read(buf)
    }
}

impl Write for ReadWriteBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.output.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn test_todo_security_audit() {
    let mut env = SimEnv::new(901, FaultConfig::lossless());
    let mut app = TodoService::open(&mut env, "sec_todo").unwrap();

    app.register_user(1, "alice@axion.dev", "Alice").unwrap();
    app.register_user(2, "bob@axion.dev", "Bob").unwrap();
    app.create_todo(1, 1, "Alice secret", 1, None).unwrap();
    app.create_todo(2, 2, "Bob secret", 1, None).unwrap();

    // 1. Multi-tenant isolation: Alice's lookup never returns Bob's items
    let alice_items = app.list_user_todos(1).unwrap();
    assert_eq!(alice_items.len(), 1);
    assert_eq!(alice_items[0].title, "Alice secret");

    // 2. Constraint enforcement (unique email, duplicate PK, missing owner)
    assert_eq!(
        app.register_user(3, "alice@axion.dev", "Eve")
            .unwrap_err()
            .sqlstate(),
        "23505"
    );
    assert_eq!(
        app.create_todo(1, 1, "Dup PK", 1, None)
            .unwrap_err()
            .sqlstate(),
        "23505"
    );
    assert!(app.create_todo(99, 999, "Orphan", 1, None).is_err());

    // 3. SQL injection resilience in SQL engine
    // Stacked injection payload inside a string literal must be stored as data, NOT executed.
    app.db_mut()
        .engine_mut()
        .execute_sql(
            "INSERT INTO todo_item VALUES (3, 1, 'x''); DROP TABLE todo_user; --', 2, false, NULL);",
        )
        .unwrap();
    assert!(app.db().engine().get_table("todo_user").is_ok());

    // Malicious SQL statements rejected cleanly
    let bad_sqls = [
        "DROP TABLE nonexistent;",
        "SELECT * FROM nonexistent;",
        "INSERT INTO todo_user VALUES ('not-an-int', 'x@y.z', 'Bad');",
        "INSERT INTO todo_user VALUES (10, NULL, 'NullEmail');",
        "SELECT * FROM todo_user WHERE email = 'unclosed",
        "/* unterminated comment",
    ];
    for sql in bad_sqls {
        assert!(
            app.db_mut().engine_mut().execute_sql(sql).is_err(),
            "expected error for malicious/invalid SQL: {sql}"
        );
    }

    // 4. PGWire malformed packet / fuzz resilience (must never panic or OOM)
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "sec_pgwire").unwrap(),
    ));

    // 4a. Oversized startup packet length (100 MB > 1 MB cap) -> rejected with InvalidData
    let mut bad_startup = Vec::new();
    bad_startup.extend_from_slice(&(100_000_000i32).to_be_bytes());
    bad_startup.extend_from_slice(&(196_608i32).to_be_bytes());
    let res = serve_stream(ReadWriteBuf::new(bad_startup), &engine);
    assert!(res.is_err());

    // 4b. Negative/too-small startup packet length
    let mut tiny_startup = Vec::new();
    tiny_startup.extend_from_slice(&(4i32).to_be_bytes());
    tiny_startup.extend_from_slice(&(196_608i32).to_be_bytes());
    assert!(serve_stream(ReadWriteBuf::new(tiny_startup), &engine).is_err());

    // 4c. Valid startup followed by invalid UTF-8 query + oversized query frame + unknown tag
    let mut fuzz_stream = Vec::new();
    // Startup v3.0 (len=19: 8 + "user\0a\0\0" = 15? let's compute exact: 8 + 7 = 15)
    let params = b"user\0a\0\0";
    fuzz_stream.extend_from_slice(&((8 + params.len()) as i32).to_be_bytes());
    fuzz_stream.extend_from_slice(&(196_608i32).to_be_bytes());
    fuzz_stream.extend_from_slice(params);
    // Invalid UTF-8 'Q' message (tag 'Q', len = 4 + 3 = 7, payload = [0xFF, 0xFE, 0x00])
    fuzz_stream.push(b'Q');
    fuzz_stream.extend_from_slice(&7i32.to_be_bytes());
    fuzz_stream.extend_from_slice(&[0xFF, 0xFE, 0x00]);
    // Unknown frontend tag '?' (len = 4)
    fuzz_stream.push(b'?');
    fuzz_stream.extend_from_slice(&4i32.to_be_bytes());
    // Oversized 'Q' message (len = 32 MB > 16 MB cap)
    fuzz_stream.push(b'Q');
    fuzz_stream.extend_from_slice(&(32 * 1024 * 1024i32).to_be_bytes());

    let mut rw = ReadWriteBuf::new(fuzz_stream);
    let _ = serve_stream(&mut rw, &engine);
    // Verify ErrorResponse ('E') was emitted for the invalid UTF-8 & unknown tag without panicking.
    assert!(rw.output.contains(&b'E'));
}

#[test]
fn test_todo_speed_benchmark() {
    let dir = std::env::temp_dir().join(format!("axion_todo_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let _guard = TempDirGuard(dir.clone());

    let mut env = OsEnv::new(dir).unwrap();
    let mut app = TodoService::open(&mut env, "bench_todo").unwrap();

    for u in 1..=20i64 {
        app.register_user(u, &format!("u{u}@axion.dev"), &format!("User {u}"))
            .unwrap();
    }

    let mut insert_us = Vec::with_capacity(500);
    let t_ins = Instant::now();
    for i in 1..=500i64 {
        let t0 = Instant::now();
        app.create_todo(i, 1 + (i % 20), &format!("Task {i}"), (i % 5) + 1, None)
            .unwrap();
        insert_us.push(t0.elapsed().as_micros());
    }
    let ins_ms = t_ins.elapsed().as_secs_f64() * 1000.0;
    insert_us.sort_unstable();

    let mut query_us = Vec::with_capacity(500);
    let t_q = Instant::now();
    for i in 0..500i64 {
        let t0 = Instant::now();
        let rows = app.list_user_todos(1 + (i % 20)).unwrap();
        assert_eq!(rows.len(), 25);
        query_us.push(t0.elapsed().as_micros());
    }
    let q_ms = t_q.elapsed().as_secs_f64() * 1000.0;
    query_us.sort_unstable();

    let stats = app.owner_analytics().unwrap();
    assert_eq!(stats.len(), 20);

    // Sanity bounds: 500 synced inserts + 500 indexed queries should finish quickly.
    assert!(ins_ms < 10_000.0, "inserts too slow: {ins_ms:.2} ms");
    assert!(q_ms < 2_000.0, "indexed queries too slow: {q_ms:.2} ms");
}

#[test]
fn test_todo_crash_and_concurrency_stress() {
    // Part A: 500-op SimEnv crash-recovery DST on TodoService
    let seed = 2026_0999u64;
    let prefix = "todo_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x5555);

    let mut app = TodoService::open(&mut env, prefix).unwrap();
    loop {
        match app.register_user(1, "alice@axion.dev", "Alice") {
            Ok(_) => break,
            Err(SchemaError::Io(IoError::Interrupted)) => {
                env.crash();
                app = TodoService::open(&mut env, prefix).unwrap();
                if app.find_user_by_email("alice@axion.dev").unwrap().is_some() {
                    break;
                }
            }
            Err(e) => panic!("init user failed: {e}"),
        }
    }

    let mut oracle: BTreeMap<i64, TodoItem> = BTreeMap::new();
    let mut pending_oracle: Option<BTreeMap<i64, TodoItem>> = None;

    let recover = |env: &mut SimEnv,
                   oracle: &mut BTreeMap<i64, TodoItem>,
                   pending: &mut Option<BTreeMap<i64, TodoItem>>|
     -> TodoService<SimEnv> {
        loop {
            env.crash();
            match TodoService::open(env, prefix) {
                Ok(reopened) => {
                    let actual: BTreeMap<i64, TodoItem> = reopened
                        .db()
                        .list_todo_item()
                        .unwrap()
                        .into_iter()
                        .map(|t| (t.id, t))
                        .collect();
                    if actual == *oracle {
                        *pending = None;
                    } else if let Some(cand) = pending.take() {
                        assert_eq!(actual, cand);
                        *oracle = cand;
                    } else {
                        panic!("todo_item diverged from oracle after crash");
                    }

                    // Verify secondary indexes (`owner_id` and `done`) match oracle
                    let mut by_owner: Vec<TodoItem> =
                        reopened.list_user_todos(1).unwrap();
                    by_owner.sort_by_key(|t| t.id);
                    let expected_all: Vec<TodoItem> = oracle.values().cloned().collect();
                    assert_eq!(by_owner, expected_all);

                    let mut pending_idx: Vec<TodoItem> =
                        reopened.list_pending_todos().unwrap();
                    pending_idx.sort_by_key(|t| t.id);
                    let expected_pending: Vec<TodoItem> =
                        oracle.values().filter(|t| !t.done).cloned().collect();
                    assert_eq!(pending_idx, expected_pending);

                    return reopened;
                }
                Err(SchemaError::Io(IoError::Interrupted)) => continue,
                Err(e) => panic!("unexpected recovery error: {e}"),
            }
        }
    };

    for _ in 0..500 {
        let roll = rng.gen_range(100);
        let id = 1 + rng.gen_range(30) as i64;

        if roll < 40 {
            let item = TodoItem {
                id,
                owner_id: 1,
                title: format!("Todo {id}"),
                priority: 1 + rng.gen_range(5) as i64,
                done: false,
                notes: None,
            };
            let mut cand = oracle.clone();
            cand.insert(id, item.clone());
            pending_oracle = Some(cand);
            match app.create_todo(id, 1, &item.title, item.priority, None) {
                Ok(_) => {
                    oracle = pending_oracle.take().unwrap();
                }
                Err(SchemaError::PrimaryKeyViolation { .. }) => {
                    pending_oracle = None;
                }
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    app = recover(&mut env, &mut oracle, &mut pending_oracle);
                }
                Err(e) => panic!("unexpected create error: {e}"),
            }
        } else if roll < 65 && oracle.contains_key(&id) {
            let mut cand = oracle.clone();
            cand.get_mut(&id).unwrap().done = true;
            pending_oracle = Some(cand);
            match app.complete_todo(id) {
                Ok(_) => {
                    oracle = pending_oracle.take().unwrap();
                }
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    app = recover(&mut env, &mut oracle, &mut pending_oracle);
                }
                Err(e) => panic!("unexpected complete error: {e}"),
            }
        } else if roll < 80 && oracle.contains_key(&id) {
            let mut cand = oracle.clone();
            cand.remove(&id);
            pending_oracle = Some(cand);
            match app.delete_todo(id) {
                Ok(_) => {
                    oracle = pending_oracle.take().unwrap();
                }
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    app = recover(&mut env, &mut oracle, &mut pending_oracle);
                }
                Err(e) => panic!("unexpected delete error: {e}"),
            }
        } else if roll < 90 {
            if let Err(SchemaError::Io(IoError::Interrupted)) = app.checkpoint(&mut env) {
                app = recover(&mut env, &mut oracle, &mut pending_oracle);
            }
        } else {
            app = recover(&mut env, &mut oracle, &mut pending_oracle);
        }
    }
    let _final = recover(&mut env, &mut oracle, &mut pending_oracle);

    // Part B: 4-thread concurrent TCP PGWire clients against OsEnv
    let dir = std::env::temp_dir().join(format!("axion_todo_conc_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let _guard = TempDirGuard(dir.clone());

    let mut os_env = OsEnv::new(dir.clone()).unwrap();
    let mut svc = TodoService::open(&mut os_env, "conc_todo").unwrap();
    svc.register_user(1, "conc@axion.dev", "Concurrent").unwrap();
    drop(svc);

    let mut os_env2 = OsEnv::new(dir).unwrap();
    let table_engine = Arc::new(Mutex::new(TableEngine::open(&mut os_env2, "conc_todo").unwrap()));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", Arc::clone(&table_engine)).unwrap());
    let addr = server.local_addr().unwrap();

    let srv_ref = Arc::clone(&server);
    let accept_handle = thread::spawn(move || {
        let mut conns = Vec::new();
        for _ in 0..4 {
            let s = Arc::clone(&srv_ref);
            conns.push(thread::spawn(move || s.accept_one()));
        }
        for c in conns {
            c.join().unwrap().unwrap();
        }
    });

    let mut clients = Vec::new();
    for worker in 0..4i64 {
        clients.push(thread::spawn(move || {
            let stream = TcpStream::connect(addr).unwrap();
            let mut client = PgClient::connect(stream, "axion", "axiondb", true).unwrap();
            for j in 0..25i64 {
                let id = worker * 100 + j + 1;
                let res = client
                    .query(&format!(
                        "INSERT INTO todo_item VALUES ({id}, 1, 'ConcTask-{id}', 3, false, NULL);"
                    ))
                    .unwrap();
                assert!(res.error.is_none(), "unexpected error: {:?}", res.error);
            }
            let cnt = client
                .query("SELECT id FROM todo_item WHERE owner_id = 1;")
                .unwrap();
            assert!(!cnt.rows.is_empty());
            client.close().unwrap();
        }));
    }

    for c in clients {
        c.join().unwrap();
    }
    accept_handle.join().unwrap();

    let final_count = table_engine
        .lock()
        .unwrap()
        .scan_table("todo_item")
        .unwrap()
        .len();
    assert_eq!(final_count, 100);
}
