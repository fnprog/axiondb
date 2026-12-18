use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use axion_hal::{FaultConfig, OsEnv, SimEnv};
use axion_pgwire::{serve_stream, PgClient, PgServer};
use axion_schema::TableEngine;

#[derive(Default)]
struct PipeInner {
    buf: VecDeque<u8>,
    closed: bool,
}

#[derive(Clone, Default)]
struct PipeEnd {
    inner: Arc<(Mutex<PipeInner>, Condvar)>,
}

impl PipeEnd {
    fn write_bytes(&self, data: &[u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        if g.closed {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "pipe closed"));
        }
        g.buf.extend(data);
        cv.notify_all();
        Ok(data.len())
    }

    fn read_bytes(&self, out: &mut [u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        while g.buf.is_empty() && !g.closed {
            g = cv.wait(g).unwrap();
        }
        if g.buf.is_empty() {
            return Ok(0);
        }
        let n = out.len().min(g.buf.len());
        for slot in out.iter_mut().take(n) {
            *slot = g.buf.pop_front().unwrap();
        }
        Ok(n)
    }

    fn close(&self) {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        g.closed = true;
        cv.notify_all();
    }
}

struct DuplexStream {
    rx: PipeEnd,
    tx: PipeEnd,
}

impl Drop for DuplexStream {
    fn drop(&mut self) {
        self.tx.close();
    }
}

impl Read for DuplexStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.rx.read_bytes(buf)
    }
}

impl Write for DuplexStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.tx.write_bytes(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn duplex_pair() -> (DuplexStream, DuplexStream) {
    let a_to_b = PipeEnd::default();
    let b_to_a = PipeEnd::default();
    (
        DuplexStream {
            rx: b_to_a.clone(),
            tx: a_to_b.clone(),
        },
        DuplexStream {
            rx: a_to_b,
            tx: b_to_a,
        },
    )
}

#[test]
fn test_pgwire_protocol_duplex_e2e() {
    let mut env = SimEnv::new(12, FaultConfig::lossless());
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "pg_sim").unwrap()));
    let (client_io, server_io) = duplex_pair();

    let client_handle = thread::spawn(move || {
        let mut client = PgClient::connect(client_io, "postgres", "axiondb", true).unwrap();

        // Handshake queries common in psql / SQLx / ORMs
        let v = client.query("SELECT version();").unwrap();
        assert_eq!(v.columns, vec!["version"]);
        assert!(v.rows[0][0].as_ref().unwrap().contains("AxionDB"));

        let ddl = client
            .query(
                "CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT UNIQUE NOT NULL, balance INT NOT NULL, active BOOL);
                 CREATE INDEX idx_active ON accounts (active);",
            )
            .unwrap();
        assert_eq!(ddl.commands, vec!["CREATE TABLE", "CREATE INDEX"]);

        let ins = client
            .query(
                "INSERT INTO accounts VALUES (1, 'alice', 500, true), (2, 'bob', 250, true), (3, 'carol', 900, false);",
            )
            .unwrap();
        assert_eq!(ins.commands, vec!["INSERT 0 3"]);

        let sel = client
            .query("SELECT owner, balance FROM accounts WHERE active = true ORDER BY balance DESC LIMIT 2;")
            .unwrap();
        assert_eq!(sel.columns, vec!["owner", "balance"]);
        assert_eq!(
            sel.rows,
            vec![
                vec![Some("alice".to_string()), Some("500".to_string())],
                vec![Some("bob".to_string()), Some("250".to_string())],
            ]
        );

        // Constraint violation surfaces PG SQLSTATE 23505 and leaves session usable.
        let err_out = client
            .query("INSERT INTO accounts VALUES (99, 'alice', 100, true);")
            .unwrap();
        assert_eq!(err_out.error.as_ref().unwrap().0, "23505");

        let upd = client
            .query("UPDATE accounts SET balance = 600 WHERE owner = 'alice';")
            .unwrap();
        assert_eq!(upd.commands, vec!["UPDATE 1"]);

        let del = client
            .query("DELETE FROM accounts WHERE id = 2;")
            .unwrap();
        assert_eq!(del.commands, vec!["DELETE 1"]);

        let check = client
            .query("SELECT id, balance FROM accounts ORDER BY id ASC;")
            .unwrap();
        assert_eq!(
            check.rows,
            vec![
                vec![Some("1".to_string()), Some("600".to_string())],
                vec![Some("3".to_string()), Some("900".to_string())],
            ]
        );

        client.close().unwrap();
    });

    serve_stream(server_io, &engine).unwrap();
    client_handle.join().unwrap();
}

#[test]
fn test_pgwire_tcp_server_e2e() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "axiondb_pgwire_tcp_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "pg_tcp").unwrap()));
        let server = PgServer::bind("127.0.0.1:0", Arc::clone(&engine)).unwrap();
        let addr = server.local_addr().unwrap();

        let srv_handle = thread::spawn(move || server.accept_one());

        let stream = TcpStream::connect(addr).unwrap();
        let mut client = PgClient::connect(stream, "axion", "axiondb", true).unwrap();

        client
            .query("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT NOT NULL);")
            .unwrap();
        client
            .query("INSERT INTO notes VALUES (1, 'hello pgwire');")
            .unwrap();
        let out = client.query("SELECT id, body FROM notes WHERE id = 1;").unwrap();
        assert_eq!(out.columns, vec!["id", "body"]);
        assert_eq!(
            out.rows,
            vec![vec![Some("1".to_string()), Some("hello pgwire".to_string())]]
        );

        client.close().unwrap();
        srv_handle.join().unwrap().unwrap();
    }

    let _ = std::fs::remove_dir_all(&dir);
}
