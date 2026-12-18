//! TCP server wrapper exposing `axion-schema` over PostgreSQL Wire Protocol v3 (`axion-pgwire`).

pub mod protocol;

use std::io;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::Environment;
use axion_schema::TableEngine;

pub use protocol::{serve_stream, PgClient, PgQueryOutput};

pub struct PgServer<E: Environment + Send + 'static> {
    listener: TcpListener,
    engine: Arc<Mutex<TableEngine<E>>>,
}

impl<E: Environment + Send + 'static> PgServer<E> {
    pub fn bind<A: ToSocketAddrs>(
        addr: A,
        engine: Arc<Mutex<TableEngine<E>>>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        Ok(Self { listener, engine })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accepts and handles a single client connection synchronously on the calling thread.
    pub fn accept_one(&self) -> io::Result<()> {
        let (stream, _peer) = self.listener.accept()?;
        serve_stream(stream, &self.engine)
    }

    /// Runs the accept loop forever, spawning one thread per client connection.
    pub fn serve_forever(&self) -> io::Result<()>
    where
        E::File: Send,
    {
        for incoming in self.listener.incoming() {
            let stream = incoming?;
            let engine = Arc::clone(&self.engine);
            thread::spawn(move || {
                let _ = serve_stream(stream, &engine);
            });
        }
        Ok(())
    }
}
