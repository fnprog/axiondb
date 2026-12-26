//! Framed-TCP stream abstraction: plain TCP or TLS-only when configured.

use std::io::{self, Read, Write};
use std::net::TcpStream;

#[cfg(feature = "tls")]
use rustls::{ClientConfig, ClientConnection, ServerConfig, ServerConnection, StreamOwned};
#[cfg(feature = "tls")]
use std::net::Shutdown;
#[cfg(feature = "tls")]
use std::sync::Arc;

pub(crate) enum Stream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Server(StreamOwned<ServerConnection, TcpStream>),
    #[cfg(feature = "tls")]
    Client(StreamOwned<ClientConnection, TcpStream>),
}

impl Stream {
    pub(crate) fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream)
    }

    #[cfg(feature = "tls")]
    pub(crate) fn server(stream: TcpStream, config: &Arc<ServerConfig>) -> io::Result<Self> {
        let conn = ServerConnection::new(Arc::clone(config))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        Ok(Self::Server(StreamOwned::new(conn, stream)))
    }

    #[cfg(feature = "tls")]
    pub(crate) fn client(
        stream: TcpStream,
        config: &Arc<ClientConfig>,
        server_name: &str,
    ) -> Result<Self, String> {
        let name = rustls::pki_types::ServerName::try_from(server_name.to_string())
            .map_err(|_| format!("invalid TLS server name {server_name:?}"))?;
        let conn = ClientConnection::new(Arc::clone(config), name)
            .map_err(|e| format!("client TLS setup failed: {e}"))?;
        Ok(Self::Client(StreamOwned::new(conn, stream)))
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Self::Server(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Self::Client(s) => s.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Self::Server(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Self::Client(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::Server(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::Client(s) => s.flush(),
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        #[cfg(feature = "tls")]
        match self {
            Self::Plain(_) => {}
            Self::Server(s) => {
                s.conn.send_close_notify();
                let _ = s.flush();
                let _ = s.sock.shutdown(Shutdown::Write);
            }
            Self::Client(s) => {
                s.conn.send_close_notify();
                let _ = s.flush();
                let _ = s.sock.shutdown(Shutdown::Write);
            }
        }
    }
}

/// Host portion of `host:port` / `[ipv6]:port` used for TLS server-name
/// verification unless an explicit override is configured.
#[cfg(feature = "tls")]
pub(crate) fn host_for_tls(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr)
}

#[cfg(feature = "tls")]
pub(crate) fn server_name_for<'a>(addr: &'a str, override_name: Option<&'a str>) -> &'a str {
    override_name.unwrap_or_else(|| host_for_tls(addr))
}
