use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use axion_hal::{FaultConfig, SimEnv};
use axion_pgwire::{serve_stream, PgClient};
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
fn pgwire_simple_query_transactions_savepoints_and_abort() {
    let mut env = SimEnv::new(3201, FaultConfig::lossless());
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "pg_txn_simple").unwrap()));
    let (client_io, server_io) = duplex_pair();

    let client_handle = thread::spawn(move || {
        let mut client = PgClient::connect(client_io, "postgres", "axiondb", true).unwrap();
        client
            .query("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);")
            .unwrap();

        let begin = client.query("BEGIN;").unwrap();
        assert_eq!(begin.commands, vec!["BEGIN"]);
        client
            .query("INSERT INTO accounts VALUES (1, 100), (2, 200);")
            .unwrap();
        let inside = client
            .query("SELECT id, balance FROM accounts ORDER BY id;")
            .unwrap();
        assert_eq!(inside.rows.len(), 2);
        let rollback = client.query("ROLLBACK;").unwrap();
        assert_eq!(rollback.commands, vec!["ROLLBACK"]);
        let empty = client.query("SELECT COUNT(*) FROM accounts;").unwrap();
        assert_eq!(empty.rows, vec![vec![Some("0".to_string())]]);

        client.query("BEGIN;").unwrap();
        client.query("INSERT INTO accounts VALUES (1, 100);").unwrap();
        client.query("SAVEPOINT a;").unwrap();
        client.query("INSERT INTO accounts VALUES (2, 200);").unwrap();
        let err = client
            .query("INSERT INTO accounts VALUES (1, 999);")
            .unwrap();
        assert_eq!(err.error.as_ref().unwrap().0, "23505");
        let aborted = client.query("SELECT COUNT(*) FROM accounts;").unwrap();
        assert_eq!(aborted.error.as_ref().unwrap().0, "25P02");
        let rec = client.query("ROLLBACK TO SAVEPOINT a;").unwrap();
        assert_eq!(rec.commands, vec!["ROLLBACK"]);
        let visible = client
            .query("SELECT id FROM accounts ORDER BY id;")
            .unwrap();
        assert_eq!(visible.rows, vec![vec![Some("1".to_string())]]);
        let commit = client.query("COMMIT;").unwrap();
        assert_eq!(commit.commands, vec!["COMMIT"]);
        let after = client
            .query("SELECT id, balance FROM accounts ORDER BY id;")
            .unwrap();
        assert_eq!(
            after.rows,
            vec![vec![Some("1".to_string()), Some("100".to_string())]]
        );

        // COMMIT in an aborted transaction rolls back instead of committing.
        client.query("BEGIN;").unwrap();
        client.query("INSERT INTO accounts VALUES (3, 300);").unwrap();
        let err = client
            .query("INSERT INTO accounts VALUES (1, 999);")
            .unwrap();
        assert_eq!(err.error.as_ref().unwrap().0, "23505");
        let commit = client.query("COMMIT;").unwrap();
        assert_eq!(commit.commands, vec!["ROLLBACK"]);
        let still_one = client.query("SELECT COUNT(*) FROM accounts;").unwrap();
        assert_eq!(still_one.rows, vec![vec![Some("1".to_string())]]);

        client.close().unwrap();
    });

    serve_stream(server_io, &engine).unwrap();
    client_handle.join().unwrap();
}

#[test]
fn pgwire_extended_query_transactions() {
    let mut env = SimEnv::new(3202, FaultConfig::lossless());
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "pg_txn_ext").unwrap()));
    let (client_io, server_io) = duplex_pair();

    let client_handle = thread::spawn(move || {
        let mut client = PgClient::connect(client_io, "postgres", "axiondb", true).unwrap();
        client
            .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();

        let out = client.query_extended("BEGIN;", &[]).unwrap();
        assert!(out.error.is_none());
        assert_eq!(out.commands, vec!["BEGIN"]);
        let out = client
            .query_extended("INSERT INTO items VALUES ($1, $2);", &[Some("1"), Some("one")])
            .unwrap();
        assert!(out.error.is_none());
        let out = client
            .query_extended("SELECT name FROM items WHERE id = $1;", &[Some("1")])
            .unwrap();
        assert_eq!(out.rows, vec![vec![Some("one".to_string())]]);
        let out = client.query_extended("COMMIT;", &[]).unwrap();
        assert!(out.error.is_none());
        assert_eq!(out.commands, vec!["COMMIT"]);

        client.query_extended("BEGIN;", &[]).unwrap();
        client
            .query_extended("INSERT INTO items VALUES ($1, $2);", &[Some("2"), Some("two")])
            .unwrap();
        let err = client
            .query_extended("INSERT INTO items VALUES ($1, $2);", &[Some("1"), Some("dup")])
            .unwrap();
        assert_eq!(err.error.as_ref().unwrap().0, "23505");
        let aborted = client
            .query_extended("SELECT COUNT(*) FROM items;", &[])
            .unwrap();
        assert_eq!(aborted.error.as_ref().unwrap().0, "25P02");
        let out = client.query_extended("ROLLBACK;", &[]).unwrap();
        assert!(out.error.is_none());
        assert_eq!(out.commands, vec!["ROLLBACK"]);

        let final_rows = client
            .query("SELECT id, name FROM items ORDER BY id;")
            .unwrap();
        assert_eq!(
            final_rows.rows,
            vec![vec![Some("1".to_string()), Some("one".to_string())]]
        );
        client.close().unwrap();
    });

    serve_stream(server_io, &engine).unwrap();
    client_handle.join().unwrap();
}
