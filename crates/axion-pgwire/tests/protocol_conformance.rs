use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{PgClient, PgServer};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_conformance_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct ServerHandle {
    dir: PathBuf,
    addr: SocketAddr,
    accept: Option<thread::JoinHandle<()>>,
}

impl ServerHandle {
    fn start(tag: &str, accepts: usize) -> Self {
        let dir = temp_dir(tag);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let engine = Arc::new(Mutex::new(
            TableEngine::open(&mut env, "pg_conformance").unwrap(),
        ));
        let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
        let addr = server.local_addr().unwrap();
        let accept = thread::spawn(move || {
            for _ in 0..accepts {
                server.accept_one().unwrap();
            }
        });
        Self {
            dir,
            addr,
            accept: Some(accept),
        }
    }

    fn join(mut self) {
        if let Some(handle) = self.accept.take() {
            handle.join().unwrap();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct RawClient {
    stream: TcpStream,
}

fn write_frontend(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let len = (4 + body.len()) as i32;
    stream.write_all(&[tag]).unwrap();
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(body).unwrap();
    stream.flush().unwrap();
}

fn read_backend(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).unwrap();
    let len = i32::from_be_bytes(head[1..5].try_into().unwrap());
    assert!(len >= 4, "invalid backend message length {len}");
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
            let (tag, body) = read_backend(&mut stream);
            match tag {
                b'E' => panic!("startup failed: {}", decode_error(&body).1),
                b'Z' => break,
                _ => {}
            }
        }
        Self { stream }
    }

    fn send(&mut self, tag: u8, body: &[u8]) {
        write_frontend(&mut self.stream, tag, body);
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
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(b'Q', &body);
        self.read_until_ready()
    }

    fn parse(&mut self, statement: &str, sql: &str, oids: &[i32]) {
        let mut body = cstr(statement);
        body.extend_from_slice(&cstr(sql));
        body.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for oid in oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        self.send(b'P', &body);
    }

    fn bind(
        &mut self,
        portal: &str,
        statement: &str,
        formats: &[i16],
        params: &[Option<Vec<u8>>],
        result_formats: &[i16],
    ) {
        let mut body = cstr(portal);
        body.extend_from_slice(&cstr(statement));
        body.extend_from_slice(&(formats.len() as i16).to_be_bytes());
        for format in formats {
            body.extend_from_slice(&format.to_be_bytes());
        }
        body.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    body.extend_from_slice(bytes);
                }
            }
        }
        body.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
        for format in result_formats {
            body.extend_from_slice(&format.to_be_bytes());
        }
        self.send(b'B', &body);
    }

    fn describe(&mut self, kind: u8, name: &str) {
        let mut body = vec![kind];
        body.extend_from_slice(&cstr(name));
        self.send(b'D', &body);
    }

    fn execute(&mut self, portal: &str, max_rows: i32) {
        let mut body = cstr(portal);
        body.extend_from_slice(&max_rows.to_be_bytes());
        self.send(b'E', &body);
    }

    fn close(&mut self, kind: u8, name: &str) {
        let mut body = vec![kind];
        body.extend_from_slice(&cstr(name));
        self.send(b'C', &body);
    }

    fn sync(&mut self) {
        self.send(b'S', &[]);
    }
}

fn cstr(text: &str) -> Vec<u8> {
    let mut out = text.as_bytes().to_vec();
    out.push(0);
    out
}

fn tags(messages: &[(u8, Vec<u8>)]) -> String {
    messages.iter().map(|(tag, _)| *tag as char).collect()
}

fn decode_data_row(body: &[u8]) -> Vec<Option<String>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut cells = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let len = len as usize;
            cells.push(Some(
                String::from_utf8(body[pos..pos + len].to_vec()).unwrap(),
            ));
            pos += len;
        }
    }
    cells
}

fn data_rows(messages: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, body)| decode_data_row(body))
        .collect()
}

fn decode_row_description_names(body: &[u8]) -> Vec<String> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[pos..].iter().position(|&byte| byte == 0).unwrap();
        names.push(String::from_utf8(body[pos..pos + nul].to_vec()).unwrap());
        pos += nul + 1 + 18;
    }
    names
}

fn decode_error(body: &[u8]) -> (String, String) {
    let mut code = String::new();
    let mut message = String::new();
    let mut pos = 0usize;
    while pos < body.len() && body[pos] != 0 {
        let field = body[pos];
        pos += 1;
        let end = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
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

fn command_tag(body: &[u8]) -> String {
    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    String::from_utf8_lossy(&body[..end]).to_string()
}

fn single_error(messages: &[(u8, Vec<u8>)]) -> (String, String) {
    let errors: Vec<_> = messages
        .iter()
        .filter(|(tag, _)| *tag == b'E')
        .map(|(_, body)| decode_error(body))
        .collect();
    assert_eq!(
        errors.len(),
        1,
        "expected one ErrorResponse, got {messages:?}"
    );
    errors.into_iter().next().unwrap()
}

#[test]
fn extended_protocol_portal_suspension_describe_close_and_binary_params() {
    let server = ServerHandle::start("extended_edges", 1);
    let mut client = RawClient::connect(server.addr);

    let setup = client.simple(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         INSERT INTO items VALUES (1,'one'),(2,'two'),(3,'three'),(4,'four'),(5,'five');",
    );
    assert!(setup.iter().all(|(tag, _)| *tag != b'E'), "setup error");

    // Describe statement (parameter description + row description).
    client.parse("list", "SELECT id, name FROM items ORDER BY id", &[]);
    client.describe(b'S', "list");
    client.close(b'S', "list");
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "1tT3Z");
    let row_desc = messages
        .iter()
        .find(|(tag, _)| *tag == b'T')
        .map(|(_, body)| decode_row_description_names(body))
        .unwrap();
    assert_eq!(row_desc, vec!["id", "name"]);

    // Portal suspension/resume across Execute/Sync cycles.
    client.parse("paged", "SELECT id FROM items ORDER BY id", &[]);
    client.bind("portal", "paged", &[], &[], &[]);
    client.describe(b'P', "portal");
    client.execute("portal", 2);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "12TDDsZ");
    assert_eq!(
        data_rows(&messages),
        vec![vec![Some("1".to_string())], vec![Some("2".to_string())]]
    );

    client.execute("portal", 2);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "DDsZ");
    assert_eq!(
        data_rows(&messages),
        vec![vec![Some("3".to_string())], vec![Some("4".to_string())]]
    );

    client.execute("portal", 2);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "DCZ");
    assert_eq!(data_rows(&messages), vec![vec![Some("5".to_string())]]);
    let complete = messages
        .iter()
        .find(|(tag, _)| *tag == b'C')
        .map(|(_, body)| command_tag(body))
        .unwrap();
    assert_eq!(complete, "SELECT 5");

    // Completed portal reports SELECT 0 without replaying rows.
    client.execute("portal", 2);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "CZ");
    assert_eq!(command_tag(&messages[0].1), "SELECT 0");

    // Close portal returns CloseComplete.
    client.close(b'P', "portal");
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "3Z");

    // Binary int8 + text parameters in one Bind.
    client.parse("insert_one", "INSERT INTO items VALUES ($1, $2)", &[20, 25]);
    let binary_id = 10i64.to_be_bytes().to_vec();
    client.bind(
        "ins",
        "insert_one",
        &[1, 0],
        &[Some(binary_id), Some(b"ten".to_vec())],
        &[],
    );
    client.execute("ins", 0);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "12CZ");
    assert_eq!(command_tag(&messages[2].1), "INSERT 0 1");

    // Binary int8 and NULL parameters work through Parse/Bind/Execute.
    client.parse(
        "insert_null",
        "INSERT INTO items VALUES ($1, $2)",
        &[20, 25],
    );
    client.bind(
        "null_ins",
        "insert_null",
        &[1],
        &[Some(11i64.to_be_bytes().to_vec()), None],
        &[],
    );
    client.execute("null_ins", 0);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "12CZ");
    assert_eq!(command_tag(&messages[2].1), "INSERT 0 1");

    client.parse("check_null", "SELECT name FROM items WHERE id = $1", &[20]);
    client.bind(
        "chk",
        "check_null",
        &[1],
        &[Some(11i64.to_be_bytes().to_vec())],
        &[],
    );
    client.execute("chk", 0);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(tags(&messages), "12DCZ");
    assert_eq!(data_rows(&messages), vec![vec![None]]);

    client.simple("DROP TABLE items;");
    drop(client);
    server.join();
}

#[test]
fn protocol_error_recovery_and_unsupported_copy() {
    let server = ServerHandle::start("error_recovery", 1);
    let mut client = RawClient::connect(server.addr);

    // Empty simple query.
    let messages = client.simple("");
    assert_eq!(tags(&messages), "IZ");

    // COPY is explicitly unsupported; connection remains usable after error.
    let messages = client.simple("COPY items TO STDOUT;");
    let (copy_code, copy_message) = single_error(&messages);
    assert!(!copy_code.is_empty());
    assert!(
        copy_message.to_ascii_lowercase().contains("copy")
            || copy_message.to_ascii_lowercase().contains("parse")
            || copy_message.to_ascii_lowercase().contains("statement"),
        "unexpected COPY error: {copy_message}"
    );
    assert_eq!(messages.last().unwrap().0, b'Z');

    // Unsupported frontend message (FunctionCall) yields 0A000 and ReadyForQuery.
    client.send(b'F', &[]);
    let messages = client.read_until_ready();
    let (code, _) = single_error(&messages);
    assert_eq!(code, "0A000");

    // Bind against missing prepared statement -> 26000; Sync recovers.
    client.bind("p", "missing_stmt", &[], &[], &[]);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(single_error(&messages).0, "26000");
    assert_eq!(messages.last().unwrap().0, b'Z');

    // Parameter count mismatch -> 08P01.
    client.parse("one", "SELECT $1", &[]);
    client.bind("p", "one", &[], &[], &[]);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(messages[0].0, b'1');
    assert_eq!(single_error(&messages).0, "08P01");

    // Malformed Parse (trailing bytes) -> 08P01.
    let mut bad_parse = cstr("bad");
    bad_parse.extend_from_slice(&cstr("SELECT 1"));
    bad_parse.extend_from_slice(&0i16.to_be_bytes());
    bad_parse.extend_from_slice(&[0xAA]);
    client.send(b'P', &bad_parse);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(single_error(&messages).0, "08P01");

    // Unsupported parameter format code -> 22P02 at Bind.
    client.parse("fmt", "SELECT $1", &[25]);
    client.bind("p", "fmt", &[2], &[Some(b"x".to_vec())], &[]);
    client.sync();
    let messages = client.read_until_ready();
    assert_eq!(messages[0].0, b'1');
    assert_eq!(single_error(&messages).0, "22P02");

    // Unknown portal Describe/Execute -> 34000, unknown statement Describe -> 26000.
    client.describe(b'P', "no_portal");
    client.sync();
    assert_eq!(single_error(&client.read_until_ready()).0, "34000");
    client.execute("no_portal", 0);
    client.sync();
    assert_eq!(single_error(&client.read_until_ready()).0, "34000");
    client.describe(b'S', "no_stmt");
    client.sync();
    assert_eq!(single_error(&client.read_until_ready()).0, "26000");

    // Invalid Describe/Close target byte -> 08P01.
    client.describe(b'X', "whatever");
    client.sync();
    assert_eq!(single_error(&client.read_until_ready()).0, "08P01");
    client.close(b'X', "whatever");
    client.sync();
    assert_eq!(single_error(&client.read_until_ready()).0, "08P01");

    // Session still usable after all protocol errors.
    let messages = client.simple("SELECT 42;");
    assert_eq!(data_rows(&messages), vec![vec![Some("42".to_string())]]);
    assert_eq!(messages.last().unwrap().0, b'Z');

    drop(client);
    server.join();
}

#[test]
fn common_client_flow_simple_and_extended_match() {
    let server = ServerHandle::start("client_flows", 2);

    let mut simple = PgClient::connect(
        TcpStream::connect(server.addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    let version = simple.query("SELECT version();").unwrap();
    assert_eq!(version.columns, vec!["version"]);
    assert!(version.rows[0][0].as_deref().unwrap().contains("AxionDB"));

    let out = simple
        .query(
            "CREATE TABLE orders (id INT PRIMARY KEY, customer TEXT NOT NULL, total INT NOT NULL);
             CREATE INDEX idx_orders_customer ON orders (customer);
             INSERT INTO orders VALUES (1,'alice',40),(2,'bob',75),(3,'alice',60);",
        )
        .unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    let summary = simple
        .query(
            "SELECT customer, SUM(total) AS spend FROM orders GROUP BY customer ORDER BY customer;",
        )
        .unwrap();
    assert!(summary.error.is_none(), "{:?}", summary.error);
    assert_eq!(summary.columns, vec!["customer", "spend"]);
    assert_eq!(
        summary.rows,
        vec![
            vec![Some("alice".to_string()), Some("100".to_string())],
            vec![Some("bob".to_string()), Some("75".to_string())]
        ]
    );
    let dup = simple
        .query("INSERT INTO orders VALUES (1,'dup',1);")
        .unwrap();
    assert_eq!(dup.error.as_ref().unwrap().0, "23505");
    simple.close().unwrap();

    let mut extended = PgClient::connect(
        TcpStream::connect(server.addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    let version = extended.query_extended("SELECT version();", &[]).unwrap();
    assert_eq!(version.columns, vec!["version"]);
    assert!(version.rows[0][0].as_deref().unwrap().contains("AxionDB"));

    let inserted = extended
        .query_extended(
            "INSERT INTO orders VALUES ($1, $2, $3);",
            &[Some("4"), Some("carol"), Some("55")],
        )
        .unwrap();
    assert_eq!(inserted.commands, vec!["INSERT 0 1"]);
    let queried = extended
        .query_extended(
            "SELECT id, customer, total FROM orders WHERE customer = $1 ORDER BY total DESC;",
            &[Some("alice")],
        )
        .unwrap();
    assert_eq!(
        queried.rows,
        vec![
            vec![
                Some("3".to_string()),
                Some("alice".to_string()),
                Some("60".to_string())
            ],
            vec![
                Some("1".to_string()),
                Some("alice".to_string()),
                Some("40".to_string())
            ]
        ]
    );
    let constraint = extended
        .query_extended(
            "INSERT INTO orders VALUES ($1, $2, $3);",
            &[Some("4"), Some("dup"), Some("1")],
        )
        .unwrap();
    assert_eq!(constraint.error.as_ref().unwrap().0, "23505");
    // Recovery after constraint error.
    let count = extended
        .query_extended("SELECT COUNT(*) FROM orders;", &[])
        .unwrap();
    assert!(count.error.is_none());
    assert_eq!(count.rows, vec![vec![Some("4".to_string())]]);
    extended.close().unwrap();

    server.join();
}
