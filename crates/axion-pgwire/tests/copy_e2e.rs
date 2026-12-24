use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{
    ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig, QuotaLimits,
};
use axion_schema::{TableEngine, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_copy_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_default(tag: &str, accepts: usize) -> (Arc<PgServer<OsEnv>>, SocketAddr, PathBuf, thread::JoinHandle<()>) {
    let dir = temp_dir(tag);
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "copy_db").unwrap()));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..accepts {
            srv.accept_one().unwrap();
        }
    });
    (server, addr, dir, accept)
}

fn connect(addr: SocketAddr) -> PgClient<TcpStream> {
    PgClient::connect(TcpStream::connect(addr).unwrap(), "postgres", "axiondb", false).unwrap()
}

#[test]
fn copy_text_csv_header_null_escaping_roundtrip() {
    let (_server, addr, dir, accept) = start_default("roundtrip", 1);
    let mut client = connect(addr);
    assert!(client
        .query(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, note TEXT, score INT);
             CREATE TABLE items_text (id INT PRIMARY KEY, name TEXT, note TEXT, score INT);
             CREATE TABLE items_csv (id INT PRIMARY KEY, name TEXT, note TEXT, score INT);
             INSERT INTO items VALUES
               (1, 'a\tb\nc\\d', NULL, 10),
               (2, '', 'quote'' and \"comma\"', NULL),
               (3, '\\N', 'line1\nline2', 30);"
        )
        .unwrap()
        .error
        .is_none());

    // COPY table TO STDOUT in text format with escaping and \N null marker.
    let text_out = client.copy_out("COPY items TO STDOUT WITH (FORMAT text);").unwrap();
    assert!(text_out.error.is_none(), "{:?}", text_out.error);
    assert_eq!(text_out.format, 0);
    assert_eq!(text_out.column_formats, vec![0, 0, 0, 0]);
    assert_eq!(text_out.command.as_deref(), Some("COPY 3"));
    assert_eq!(
        String::from_utf8(text_out.data.clone()).unwrap(),
        "1\ta\\tb\\nc\\\\d\t\\N\t10\n2\t\tquote' and \"comma\"\t\\N\n3\t\\\\N\tline1\\nline2\t30\n"
    );

    let text_in = client
        .copy_in("COPY items_text FROM STDIN WITH (FORMAT text);", &text_out.data)
        .unwrap();
    assert!(text_in.error.is_none(), "{:?}", text_in.error);
    assert_eq!(text_in.rows, 3);
    assert_eq!(text_in.command.as_deref(), Some("COPY 3"));

    // COPY table (columns) TO STDOUT and query form.
    let query_out = client
        .copy_out("COPY (SELECT id, name FROM items WHERE id >= 2 ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true);")
        .unwrap();
    assert!(query_out.error.is_none(), "{:?}", query_out.error);
    assert_eq!(
        String::from_utf8(query_out.data.clone()).unwrap(),
        "id,name\n2,\"\"\n3,\\N\n"
    );

    // CSV header, quoted empty vs NULL, embedded quote/newline/comma.
    let csv_out = client
        .copy_out("COPY items TO STDOUT WITH (FORMAT csv, HEADER);")
        .unwrap();
    assert!(csv_out.error.is_none(), "{:?}", csv_out.error);
    assert_eq!(csv_out.command.as_deref(), Some("COPY 3"));
    let csv_text = String::from_utf8(csv_out.data.clone()).unwrap();
    assert!(csv_text.starts_with("id,name,note,score\n"));
    assert!(csv_text.contains("2,\"\",\"quote' and \"\"comma\"\"\",\n"));
    let csv_in = client
        .copy_in(
            "COPY items_csv FROM STDIN WITH (FORMAT csv, HEADER);",
            &csv_out.data,
        )
        .unwrap();
    assert!(csv_in.error.is_none(), "{:?}", csv_in.error);
    assert_eq!(csv_in.rows, 3);
    assert_eq!(csv_in.command.as_deref(), Some("COPY 3"));

    for table in ["items", "items_text", "items_csv"] {
        let rows = client
            .query(&format!(
                "SELECT id, name, note, score FROM {table} ORDER BY id;"
            ))
            .unwrap();
        assert!(rows.error.is_none(), "{:?}", rows.error);
        assert_eq!(
            rows.rows,
            vec![
                vec![
                    Some("1".to_string()),
                    Some("a\tb\nc\\d".to_string()),
                    None,
                    Some("10".to_string())
                ],
                vec![
                    Some("2".to_string()),
                    Some("".to_string()),
                    Some("quote' and \"comma\"".to_string()),
                    None
                ],
                vec![
                    Some("3".to_string()),
                    Some("\\N".to_string()),
                    Some("line1\nline2".to_string()),
                    Some("30".to_string())
                ],
            ]
        );
    }

    // Column subset import uses table defaults for omitted columns.
    assert!(client
        .query("CREATE TABLE defaults_t (id INT PRIMARY KEY, label TEXT, qty INT DEFAULT 7);")
        .unwrap()
        .error
        .is_none());
    let subset = client
        .copy_in("COPY defaults_t (id, label) FROM STDIN;", b"1\tfirst\n2\tsecond\n")
        .unwrap();
    assert!(subset.error.is_none(), "{:?}", subset.error);
    let rows = client
        .query("SELECT id, label, qty FROM defaults_t ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![
                Some("1".to_string()),
                Some("first".to_string()),
                Some("7".to_string())
            ],
            vec![
                Some("2".to_string()),
                Some("second".to_string()),
                Some("7".to_string())
            ],
        ]
    );

    client.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn copy_from_errors_are_atomic_and_transactional() {
    let (_server, addr, dir, accept) = start_default("errors", 1);
    let mut client = connect(addr);
    assert!(client
        .query(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE typed (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, b BOOL, n FLOAT);"
        )
        .unwrap()
        .error
        .is_none());

    // Constraint error rejects the whole COPY atomically and leaves connection usable.
    let dup = client
        .copy_in(
            "COPY items FROM STDIN;",
            b"1\tfirst\n1\tduplicate\n",
        )
        .unwrap();
    assert_eq!(dup.error.as_ref().unwrap().0, "23505");
    assert_eq!(
        client.query("SELECT COUNT(*) FROM items;").unwrap().rows,
        vec![vec![Some("0".to_string())]]
    );

    // Malformed field count and invalid typed values report COPY errors and recover.
    let malformed = client.copy_in("COPY items FROM STDIN;", b"1\tone\ttwo\n").unwrap();
    assert_eq!(malformed.error.as_ref().unwrap().0, "22P04");
    let bad_int = client
        .copy_in("COPY typed FROM STDIN;", b"not-an-int\t2024-01-01\t2024-01-01 00:00:00\tt\t1.5\n")
        .unwrap();
    assert_eq!(bad_int.error.as_ref().unwrap().0, "22P02");
    let bad_date = client
        .copy_in("COPY typed FROM STDIN;", b"1\tnot-a-date\t2024-01-01 00:00:00\tt\t1.5\n")
        .unwrap();
    assert_eq!(bad_date.error.as_ref().unwrap().0, "22P02");
    let count = client.query("SELECT 42;").unwrap();
    assert_eq!(count.rows, vec![vec![Some("42".to_string())]]);

    // Text null marker vs literal escaped \N; CSV quoted empty vs unquoted null.
    let typed = client
        .copy_in(
            "COPY typed FROM STDIN;",
            b"1\t2024-02-29\t2024-01-02 03:04:05.500000\tt\t1.5\n2\t\\N\t\\N\tf\t\\N\n",
        )
        .unwrap();
    assert!(typed.error.is_none(), "{:?}", typed.error);

    // Explicit transaction rollback discards successful COPY FROM rows.
    assert!(client.query("BEGIN;").unwrap().error.is_none());
    assert!(client.query("INSERT INTO items VALUES (100, 'tx');").unwrap().error.is_none());
    let copy_tx = client.copy_in("COPY items FROM STDIN;", b"101\ttx2\n").unwrap();
    assert!(copy_tx.error.is_none(), "{:?}", copy_tx.error);
    assert_eq!(
        client.query("SELECT COUNT(*) FROM items;").unwrap().rows,
        vec![vec![Some("2".to_string())]]
    );
    assert!(client.query("ROLLBACK;").unwrap().error.is_none());
    assert_eq!(
        client.query("SELECT COUNT(*) FROM items;").unwrap().rows,
        vec![vec![Some("0".to_string())]]
    );

    // Error inside explicit transaction aborts it until ROLLBACK.
    assert!(client.query("BEGIN;").unwrap().error.is_none());
    let bad_tx = client
        .copy_in("COPY items FROM STDIN;", b"200\tok\nbad-int\tnope\n")
        .unwrap();
    assert!(bad_tx.error.is_some());
    let aborted = client.query("SELECT COUNT(*) FROM items;").unwrap();
    assert_eq!(aborted.error.as_ref().unwrap().0, "25P02");
    assert!(client.query("ROLLBACK;").unwrap().error.is_none());
    assert!(client.query("SELECT COUNT(*) FROM items;").unwrap().error.is_none());

    // Committed COPY FROM persists.
    assert!(client.query("BEGIN;").unwrap().error.is_none());
    assert!(client
        .copy_in("COPY items FROM STDIN;", b"300\tcommitted\n")
        .unwrap()
        .error
        .is_none());
    assert!(client.query("COMMIT;").unwrap().error.is_none());
    assert_eq!(
        client.query("SELECT id, name FROM items;").unwrap().rows,
        vec![vec![Some("300".to_string()), Some("committed".to_string())]]
    );

    client.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn copy_permissions_rls_and_limits() {
    let dir = temp_dir("auth");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "copy_auth").unwrap()));
    let config = PgServerConfig::default()
        .with_row_policy("writer", "items", "owner", Value::Text("alice".to_string()))
        .with_quota("limited", QuotaLimits::new().with_max_rows(1));
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let reader_key = config
        .api_keys
        .create(
            ApiKeySpec::new("reader", PgRole::ReadOnly)
                .with_id("rd")
                .with_tables(["items"]),
        )
        .unwrap();
    let writer_key = config
        .api_keys
        .create(
            ApiKeySpec::new("writer", PgRole::ReadWrite)
                .with_id("wr")
                .with_tables(["items"]),
        )
        .unwrap();
    let limited_key = config
        .api_keys
        .create(
            ApiKeySpec::new("limited", PgRole::Admin).with_id("lim"),
        )
        .unwrap();
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..4 {
            srv.accept_one().unwrap();
        }
    });

    let mut admin = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin
        .query(
            "CREATE TABLE items (id INT PRIMARY KEY, owner TEXT NOT NULL, v TEXT);
             CREATE TABLE secrets (id INT PRIMARY KEY, v TEXT);
             INSERT INTO items VALUES (1, 'alice', 'a1'), (2, 'bob', 'b1');
             INSERT INTO secrets VALUES (1, 'hidden');"
        )
        .unwrap()
        .error
        .is_none());
    let admin_out = admin.copy_out("COPY items TO STDOUT;").unwrap();
    assert!(admin_out.error.is_none(), "{:?}", admin_out.error);
    assert_eq!(admin_out.command.as_deref(), Some("COPY 2"));
    admin.close().unwrap();

    let mut reader = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &reader_key.api_key,
        false,
    )
    .unwrap();
    let out = reader.copy_out("COPY items (id, v) TO STDOUT;").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.command.as_deref(), Some("COPY 2"));
    let denied = reader
        .copy_in("COPY items FROM STDIN;", b"3\treader\tno\n")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let denied_out = reader
        .copy_out("COPY (SELECT * FROM secrets) TO STDOUT;")
        .unwrap();
    assert_eq!(denied_out.error.as_ref().unwrap().0, "42501");
    reader.close().unwrap();

    let mut writer = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axiondb",
        &writer_key.api_key,
        false,
    )
    .unwrap();
    // RLS filters COPY TO rows.
    let out = writer.copy_out("COPY items TO STDOUT WITH (FORMAT csv);").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(
        String::from_utf8(out.data).unwrap(),
        "1,alice,a1\n"
    );
    // RLS rejects rows violating the policy on COPY FROM.
    let denied = writer
        .copy_in("COPY items (id, owner, v) FROM STDIN;", b"3\tbob\tno\n")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let ok = writer
        .copy_in("COPY items (id, owner, v) FROM STDIN;", b"3\talice\tyes\n")
        .unwrap();
    assert!(ok.error.is_none(), "{:?}", ok.error);
    let denied_table = writer
        .copy_in("COPY secrets FROM STDIN;", b"2\tx\n")
        .unwrap();
    assert_eq!(denied_table.error.as_ref().unwrap().0, "42501");
    writer.close().unwrap();

    let mut limited = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "limited",
        "axiondb",
        &limited_key.api_key,
        false,
    )
    .unwrap();
    let limited_out = limited
        .copy_out("COPY items TO STDOUT;")
        .unwrap();
    assert_eq!(limited_out.error.as_ref().unwrap().0, "53400");
    let limited_in = limited
        .copy_in("COPY items FROM STDIN;", b"10\talice\tx\n11\talice\ty\n")
        .unwrap();
    assert_eq!(limited_in.error.as_ref().unwrap().0, "53400");
    limited.close().unwrap();

    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

struct RawClient {
    stream: TcpStream,
}

fn cstr(text: &str) -> Vec<u8> {
    let mut out = text.as_bytes().to_vec();
    out.push(0);
    out
}

fn read_backend(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).unwrap();
    let len = i32::from_be_bytes(head[1..5].try_into().unwrap());
    let mut body = vec![0u8; (len - 4) as usize];
    if !body.is_empty() {
        stream.read_exact(&mut body).unwrap();
    }
    (head[0], body)
}

impl RawClient {
    fn connect(addr: SocketAddr) -> Self {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut payload = Vec::new();
        payload.extend_from_slice(&196_608i32.to_be_bytes());
        for (key, value) in [("user", "postgres"), ("database", "axiondb")] {
            payload.extend_from_slice(key.as_bytes());
            payload.push(0);
            payload.extend_from_slice(value.as_bytes());
            payload.push(0);
        }
        payload.push(0);
        stream
            .write_all(&((payload.len() + 4) as i32).to_be_bytes())
            .unwrap();
        stream.write_all(&payload).unwrap();
        stream.flush().unwrap();
        loop {
            let (tag, _) = read_backend(&mut stream);
            if tag == b'Z' {
                break;
            }
        }
        Self { stream }
    }

    fn send(&mut self, tag: u8, body: &[u8]) {
        self.stream.write_all(&[tag]).unwrap();
        self.stream
            .write_all(&((body.len() + 4) as i32).to_be_bytes())
            .unwrap();
        self.stream.write_all(body).unwrap();
        self.stream.flush().unwrap();
    }

    fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut messages = Vec::new();
        loop {
            let message = read_backend(&mut self.stream);
            messages.push(message);
            if messages.last().unwrap().0 == b'Z' {
                break;
            }
        }
        messages
    }

    fn simple(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        self.send(b'Q', &cstr(sql));
        self.read_until_ready()
    }
}

fn decode_error(body: &[u8]) -> (String, String) {
    let mut code = String::new();
    let mut message = String::new();
    let mut pos = 0usize;
    while pos < body.len() && body[pos] != 0 {
        let field = body[pos];
        pos += 1;
        let end = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(body.len() - pos);
        let value = String::from_utf8_lossy(&body[pos..pos + end]).to_string();
        match field {
            b'C' => code = value,
            b'M' => message = value,
            _ => {}
        }
        pos += end + 1;
    }
    (code, message)
}

#[test]
fn copy_fail_and_protocol_errors_recover() {
    let (_server, addr, dir, accept) = start_default("copyfail", 1);
    let mut raw = RawClient::connect(addr);
    let setup = raw.simple("CREATE TABLE items (id INT PRIMARY KEY, v TEXT);");
    assert!(setup.iter().all(|(tag, _)| *tag != b'E'));

    // Start COPY FROM STDIN, send one row then CopyFail.
    raw.send(b'Q', &cstr("COPY items FROM STDIN;"));
    loop {
        let (tag, body) = read_backend(&mut raw.stream);
        if tag == b'G' {
            assert_eq!(body[0], 0);
            assert_eq!(
                i16::from_be_bytes(body[1..3].try_into().unwrap()),
                2
            );
            break;
        }
        assert_ne!(tag, b'E', "COPY FROM failed before CopyInResponse");
    }
    raw.send(b'd', b"1\tpartial\n");
    raw.send(b'f', &cstr("client aborted"));
    let messages = raw.read_until_ready();
    let error = messages
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .map(|(_, body)| decode_error(body))
        .unwrap();
    assert_eq!(error.0, "57014");
    assert!(error.1.contains("client aborted"));
    assert_eq!(messages.last().unwrap().0, b'Z');

    // COPY TO missing table errors and reports a COPY error without CopyOut framing.
    let messages = raw.simple("COPY missing TO STDOUT;");
    let error = messages
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .map(|(_, body)| decode_error(body))
        .unwrap();
    assert!(error.1.to_ascii_lowercase().contains("copy"));
    assert_eq!(messages.last().unwrap().0, b'Z');

    // Connection remains usable and partial CopyFail row was not inserted.
    let messages = raw.simple("SELECT COUNT(*) FROM items;");
    let data = messages.iter().find(|(tag, _)| *tag == b'D').unwrap();
    assert!(String::from_utf8_lossy(&data.1).contains("0"));
    assert_eq!(messages.last().unwrap().0, b'Z');

    drop(raw);
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
