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
        "axiondb_pgwire_binary_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start(tag: &str, accepts: usize) -> (SocketAddr, PathBuf, thread::JoinHandle<()>) {
    let dir = temp_dir(tag);
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "binary_db").unwrap()));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let accept = thread::spawn(move || {
        for _ in 0..accepts {
            server.accept_one().unwrap();
        }
    });
    (addr, dir, accept)
}

#[test]
fn binary_result_formats_all_scalar_temporal_and_mixed() {
    let (addr, dir, accept) = start("formats", 1);
    let mut client =
        PgClient::connect(TcpStream::connect(addr).unwrap(), "postgres", "axiondb", false)
            .unwrap();
    assert!(client
        .query(
            "CREATE TABLE bin (id INT PRIMARY KEY, f FLOAT, b BOOL, t TEXT, d DATE, ts TIMESTAMP);
             INSERT INTO bin VALUES
               (42, 1.5, true, 'hi', DATE '2024-02-29', TIMESTAMP '2024-01-02 03:04:05.500000'),
               (43, NULL, false, NULL, NULL, NULL);"
        )
        .unwrap()
        .error
        .is_none());

    // All-binary result format.
    let all_binary = client
        .query_extended_formats(
            "SELECT id, f, b, t, d, ts FROM bin ORDER BY id;",
            &[],
            &[1],
        )
        .unwrap();
    assert!(all_binary.error.is_none(), "{:?}", all_binary.error);
    assert_eq!(all_binary.column_formats, vec![1; 6]);
    assert_eq!(
        all_binary.rows,
        vec![
            vec![
                Some("42".to_string()),
                Some("1.5".to_string()),
                Some("t".to_string()),
                Some("hi".to_string()),
                Some("2024-02-29".to_string()),
                Some("2024-01-02 03:04:05.5".to_string()),
            ],
            vec![
                Some("43".to_string()),
                None,
                Some("f".to_string()),
                None,
                None,
                None,
            ],
        ]
    );
    let ts_micros = 8_767i64 * 86_400_000_000
        + (3 * 3600 + 4 * 60 + 5) * 1_000_000
        + 500_000;
    assert_eq!(
        all_binary.raw_rows[0],
        vec![
            Some(42i64.to_be_bytes().to_vec()),
            Some(1.5f64.to_be_bytes().to_vec()),
            Some(vec![1]),
            Some(b"hi".to_vec()),
            Some(8_825i32.to_be_bytes().to_vec()),
            Some(ts_micros.to_be_bytes().to_vec()),
        ]
    );
    assert_eq!(
        all_binary.raw_rows[1],
        vec![
            Some(43i64.to_be_bytes().to_vec()),
            None,
            Some(vec![0]),
            None,
            None,
            None,
        ]
    );

    // Mixed per-column formats.
    let mixed = client
        .query_extended_formats(
            "SELECT id, f, b, t, d, ts FROM bin ORDER BY id;",
            &[],
            &[1, 0, 1, 0, 1, 0],
        )
        .unwrap();
    assert!(mixed.error.is_none(), "{:?}", mixed.error);
    assert_eq!(mixed.column_formats, vec![1, 0, 1, 0, 1, 0]);
    assert_eq!(mixed.rows, all_binary.rows);
    assert_eq!(mixed.raw_rows[0][0], Some(42i64.to_be_bytes().to_vec()));
    assert_eq!(mixed.raw_rows[0][1], Some(b"1.5".to_vec()));
    assert_eq!(mixed.raw_rows[0][2], Some(vec![1]));
    assert_eq!(mixed.raw_rows[0][3], Some(b"hi".to_vec()));
    assert_eq!(mixed.raw_rows[0][4], Some(8_825i32.to_be_bytes().to_vec()));
    assert_eq!(
        mixed.raw_rows[0][5],
        Some(b"2024-01-02 03:04:05.5".to_vec())
    );

    // Parameterized extended query with mixed result formats.
    let param_mixed = client
        .query_extended_formats(
            "SELECT id, t FROM bin WHERE id = $1;",
            &[Some("42")],
            &[1, 0],
        )
        .unwrap();
    assert!(param_mixed.error.is_none(), "{:?}", param_mixed.error);
    assert_eq!(param_mixed.column_formats, vec![1, 0]);
    assert_eq!(
        param_mixed.rows,
        vec![vec![Some("42".to_string()), Some("hi".to_string())]]
    );

    // Default remains text format.
    let text = client
        .query_extended("SELECT id, b FROM bin WHERE id = $1;", &[Some("42")])
        .unwrap();
    assert!(text.error.is_none(), "{:?}", text.error);
    assert_eq!(text.column_formats, vec![0, 0]);
    assert_eq!(
        text.rows,
        vec![vec![Some("42".to_string()), Some("t".to_string())]]
    );
    assert_eq!(text.raw_rows[0][0], Some(b"42".to_vec()));

    // Unsupported result format code is rejected at Bind, and Sync recovers.
    let bad_format = client
        .query_extended_formats("SELECT id FROM bin;", &[], &[2])
        .unwrap();
    let (code, message) = bad_format.error.as_ref().unwrap();
    assert_eq!(code, "08P01");
    assert!(message.contains("result format"));
    let recovered = client.query_extended("SELECT 1;", &[]).unwrap();
    assert!(recovered.error.is_none(), "{:?}", recovered.error);
    assert_eq!(recovered.rows, vec![vec![Some("1".to_string())]]);

    // Format count mismatch is rejected clearly, and Sync recovers.
    let mismatch = client
        .query_extended_formats("SELECT id, f, b, t, d, ts FROM bin;", &[], &[1, 0, 1])
        .unwrap();
    let (code, message) = mismatch.error.as_ref().unwrap();
    assert_eq!(code, "08P01");
    assert!(message.contains("result formats"));
    let recovered = client.query_extended("SELECT 2;", &[]).unwrap();
    assert!(recovered.error.is_none(), "{:?}", recovered.error);
    assert_eq!(recovered.rows, vec![vec![Some("2".to_string())]]);

    client.close().unwrap();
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

    fn parse(&mut self, name: &str, sql: &str) {
        let mut body = cstr(name);
        body.extend_from_slice(&cstr(sql));
        body.extend_from_slice(&0i16.to_be_bytes());
        self.send(b'P', &body);
    }

    fn bind(&mut self, portal: &str, stmt: &str, result_formats: &[i16]) {
        let mut body = cstr(portal);
        body.extend_from_slice(&cstr(stmt));
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
        for format in result_formats {
            body.extend_from_slice(&format.to_be_bytes());
        }
        self.send(b'B', &body);
    }

    fn describe_portal(&mut self, name: &str) {
        let mut body = vec![b'P'];
        body.extend_from_slice(&cstr(name));
        self.send(b'D', &body);
    }

    fn execute(&mut self, portal: &str) {
        let mut body = cstr(portal);
        body.extend_from_slice(&0i32.to_be_bytes());
        self.send(b'E', &body);
    }
}

fn row_description_formats(body: &[u8]) -> Vec<i16> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut formats = Vec::new();
    for _ in 0..count {
        let nul = body[pos..].iter().position(|&b| b == 0).unwrap();
        pos += nul + 1;
        formats.push(i16::from_be_bytes(body[pos + 16..pos + 18].try_into().unwrap()));
        pos += 18;
    }
    formats
}

fn data_row_raw(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut cells = Vec::new();
    for _ in 0..count {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let len = len as usize;
            cells.push(Some(body[pos..pos + len].to_vec()));
            pos += len;
        }
    }
    cells
}

#[test]
fn raw_wire_binary_row_encoding_and_sync_recovery() {
    let (addr, dir, accept) = start("rawwire", 1);
    let mut raw = RawClient::connect(addr);
    assert!(raw
        .simple(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
             INSERT INTO t VALUES (7, 'seven');"
        )
        .iter()
        .all(|(tag, _)| *tag != b'E'));

    raw.parse("stmt", "SELECT id, name FROM t;");
    raw.bind("portal", "stmt", &[1, 0]);
    raw.describe_portal("portal");
    raw.execute("portal");
    raw.send(b'S', &[]);
    let messages = raw.read_until_ready();
    let tags: String = messages.iter().map(|(tag, _)| *tag as char).collect();
    assert_eq!(tags, "12TDCZ");

    let desc = messages.iter().find(|(tag, _)| *tag == b'T').unwrap();
    assert_eq!(row_description_formats(&desc.1), vec![1, 0]);
    let row = messages.iter().find(|(tag, _)| *tag == b'D').unwrap();
    assert_eq!(
        data_row_raw(&row.1),
        vec![Some(7i64.to_be_bytes().to_vec()), Some(b"seven".to_vec())]
    );

    // Bind with unsupported format code fails before Execute; Sync recovers cleanly.
    raw.parse("bad", "SELECT id FROM t;");
    raw.bind("bad_portal", "bad", &[3]);
    raw.execute("bad_portal");
    raw.send(b'S', &[]);
    let messages = raw.read_until_ready();
    let error = messages.iter().find(|(tag, _)| *tag == b'E').unwrap();
    assert!(String::from_utf8_lossy(&error.1).contains("result format code 3"));
    assert_eq!(messages.last().unwrap().0, b'Z');

    let messages = raw.simple("SELECT 9;");
    let row = messages.iter().find(|(tag, _)| *tag == b'D').unwrap();
    assert_eq!(data_row_raw(&row.1), vec![Some(b"9".to_vec())]);

    drop(raw);
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
