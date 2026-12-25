//! Blocking rustls TLS/mTLS transport for the HA framed TCP protocol.
//!
//! TLS is fail-closed: when any TLS setting is configured, the node requires a
//! valid certificate/key/CA pair for both inbound and outbound connections and
//! never falls back to plaintext. `require=true` additionally requires mutual
//! client-certificate authentication and a configured client identity.

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
};

use crate::HaError;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HaTlsConfig {
    /// Server certificate chain PEM for this node's HA listener.
    pub cert: Option<PathBuf>,
    /// Server private key PEM for this node's HA listener.
    pub key: Option<PathBuf>,
    /// CA PEM used to verify peer server certificates (and client certs when mTLS is required).
    pub ca: Option<PathBuf>,
    /// Require mutual TLS: inbound clients must present a CA-signed certificate and outbound
    /// connections must present `client_cert`/`client_key`.
    pub require: bool,
    /// Client certificate chain PEM presented on outbound HA RPCs.
    pub client_cert: Option<PathBuf>,
    /// Client private key PEM presented on outbound HA RPCs.
    pub client_key: Option<PathBuf>,
    /// Optional TLS server name/SNI override for outbound verification (defaults to peer host).
    pub server_name: Option<String>,
}

impl HaTlsConfig {
    pub fn enabled(&self) -> bool {
        self.cert.is_some()
            || self.key.is_some()
            || self.ca.is_some()
            || self.require
            || self.client_cert.is_some()
            || self.client_key.is_some()
            || self.server_name.is_some()
    }
}

#[derive(Clone)]
pub struct HaTls {
    server: Option<Arc<ServerConfig>>,
    client: Arc<ClientConfig>,
    server_name: Option<String>,
}

impl std::fmt::Debug for HaTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

fn invalid(msg: impl Into<String>) -> HaError {
    HaError::InvalidArgument(msg.into())
}

fn invalid_data(msg: impl Into<String>) -> HaError {
    HaError::InvalidArgument(msg.into())
}

fn read_private_file(path: &Path, what: &str) -> Result<Vec<u8>, HaError> {
    let meta = fs::metadata(path).map_err(|e| {
        invalid(format!("failed to stat {what} {}: {e}", path.display()))
    })?;
    if !meta.is_file() {
        return Err(invalid(format!(
            "{what} {} is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(invalid(format!(
                "{what} {} has insecure mode {mode:o}; require 0600 or stricter (group/other bits must be clear)",
                path.display()
            )));
        }
    }
    fs::read(path).map_err(|e| invalid(format!("failed to read {what} {}: {e}", path.display())))
}

fn read_public_file(path: &Path, what: &str) -> Result<Vec<u8>, HaError> {
    fs::read(path).map_err(|e| invalid(format!("failed to read {what} {}: {e}", path.display())))
}

fn parse_certs(pem: &[u8], what: &str) -> Result<Vec<CertificateDer<'static>>, HaError> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| invalid_data(format!("invalid {what} PEM: {e}")))?;
    if certs.is_empty() {
        return Err(invalid_data(format!("no certificates found in {what} PEM")));
    }
    Ok(certs)
}

fn parse_key(pem: &[u8], what: &str) -> Result<PrivateKeyDer<'static>, HaError> {
    rustls_pemfile::private_key(&mut &pem[..])
        .map_err(|e| invalid_data(format!("invalid {what} private key PEM: {e}")))?
        .ok_or_else(|| invalid_data(format!("no private key found in {what} PEM")))
}

/// Loads a rustls server config; `require_client_cert` makes client auth mandatory.
#[allow(deprecated)]
pub fn load_server_config(
    cert_pem: &[u8],
    key_pem: &[u8],
    ca_pem: &[u8],
    require_client_cert: bool,
) -> Result<Arc<ServerConfig>, HaError> {
    let certs = parse_certs(cert_pem, "HA TLS server certificate")?;
    let key = parse_key(key_pem, "HA TLS server key")?;
    let mut roots = RootCertStore::empty();
    for cert in parse_certs(ca_pem, "HA TLS CA")? {
        roots
            .add(cert)
            .map_err(|e| invalid_data(format!("invalid HA TLS CA certificate: {e}")))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid_data(format!("invalid TLS protocol versions: {e}")))?;
    let verifier_builder = WebPkiClientVerifier::builder(Arc::new(roots));
    let verifier = if require_client_cert {
        verifier_builder
            .build()
            .map_err(|e| invalid_data(format!("invalid mTLS client verifier: {e}")))?
    } else {
        verifier_builder
            .allow_unauthenticated()
            .build()
            .map_err(|e| invalid_data(format!("invalid TLS client verifier: {e}")))?
    };
    let config = builder
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(|e| invalid_data(format!("invalid HA TLS server certificate/key: {e}")))?;
    Ok(Arc::new(config))
}

/// Loads a rustls client config that verifies peers against `ca_pem`.
#[allow(deprecated)]
pub fn load_client_config(
    ca_pem: &[u8],
    client_cert_pem: Option<&[u8]>,
    client_key_pem: Option<&[u8]>,
) -> Result<Arc<ClientConfig>, HaError> {
    let mut roots = RootCertStore::empty();
    for cert in parse_certs(ca_pem, "HA TLS CA")? {
        roots
            .add(cert)
            .map_err(|e| invalid_data(format!("invalid HA TLS CA certificate: {e}")))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid_data(format!("invalid TLS protocol versions: {e}")))?
        .with_root_certificates(roots);
    let config = match (client_cert_pem, client_key_pem) {
        (Some(cert_pem), Some(key_pem)) => {
            let certs = parse_certs(cert_pem, "HA TLS client certificate")?;
            let key = parse_key(key_pem, "HA TLS client key")?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| invalid_data(format!("invalid HA TLS client certificate/key: {e}")))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(invalid(
                "HA TLS client certificate and private key must be configured together",
            ))
        }
    };
    Ok(Arc::new(config))
}

impl HaTlsConfig {
    /// Validates and loads all TLS material. Returns `None` only when no TLS
    /// setting is present; partial/invalid configuration fails closed.
    pub fn build(&self) -> Result<Option<HaTls>, HaError> {
        if !self.enabled() {
            return Ok(None);
        }
        let cert_path = self.cert.as_ref().ok_or_else(|| {
            invalid("HA TLS is configured but tls_cert is missing (plaintext fallback refused)")
        })?;
        let key_path = self.key.as_ref().ok_or_else(|| {
            invalid("HA TLS is configured but tls_key is missing (plaintext fallback refused)")
        })?;
        let ca_path = self.ca.as_ref().ok_or_else(|| {
            invalid("HA TLS requires tls_ca to verify peer certificates (plaintext fallback refused)")
        })?;
        if self.server_name.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(invalid("HA TLS server_name must not be empty"));
        }
        match (&self.client_cert, &self.client_key) {
            (Some(_), None) => {
                return Err(invalid(
                    "HA TLS client_cert is set without tls_client_key",
                ))
            }
            (None, Some(_)) => {
                return Err(invalid(
                    "HA TLS client_key is set without tls_client_cert",
                ))
            }
            _ => {}
        }
        if self.require && self.client_cert.is_none() {
            return Err(invalid(
                "HA TLS require=true (mTLS) requires tls_client_cert and tls_client_key",
            ));
        }
        let cert = read_public_file(cert_path, "HA TLS certificate")?;
        let key = read_private_file(key_path, "HA TLS key")?;
        let ca = read_public_file(ca_path, "HA TLS CA")?;
        let server = load_server_config(&cert, &key, &ca, self.require)?;
        let client_cert = match &self.client_cert {
            Some(path) => Some(read_public_file(path, "HA TLS client certificate")?),
            None => None,
        };
        let client_key = match &self.client_key {
            Some(path) => Some(read_private_file(path, "HA TLS client key")?),
            None => None,
        };
        let client = load_client_config(&ca, client_cert.as_deref(), client_key.as_deref())?;
        Ok(Some(HaTls {
            server: Some(server),
            client,
            server_name: self.server_name.clone(),
        }))
    }

    /// Builds only outbound client TLS settings for inspection clients (status RPCs).
    pub fn build_client_only(&self) -> Result<Option<HaTls>, HaError> {
        if !self.enabled() {
            return Ok(None);
        }
        let ca_path = self.ca.as_ref().ok_or_else(|| {
            invalid("HA TLS requires tls_ca to verify peer certificates (plaintext fallback refused)")
        })?;
        if self.server_name.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(invalid("HA TLS server_name must not be empty"));
        }
        match (&self.client_cert, &self.client_key) {
            (Some(_), None) => {
                return Err(invalid("HA TLS client_cert is set without tls_client_key"))
            }
            (None, Some(_)) => {
                return Err(invalid("HA TLS client_key is set without tls_client_cert"))
            }
            _ => {}
        }
        if self.require && self.client_cert.is_none() {
            return Err(invalid(
                "HA TLS require=true (mTLS) requires tls_client_cert and tls_client_key",
            ));
        }
        let ca = read_public_file(ca_path, "HA TLS CA")?;
        let client_cert = match &self.client_cert {
            Some(path) => Some(read_public_file(path, "HA TLS client certificate")?),
            None => None,
        };
        let client_key = match &self.client_key {
            Some(path) => Some(read_private_file(path, "HA TLS client key")?),
            None => None,
        };
        let client = load_client_config(&ca, client_cert.as_deref(), client_key.as_deref())?;
        Ok(Some(HaTls {
            server: None,
            client,
            server_name: self.server_name.clone(),
        }))
    }
}

pub enum HaStream {
    Plain(TcpStream),
    ClientTls(Box<StreamOwned<ClientConnection, TcpStream>>),
    ServerTls(Box<StreamOwned<ServerConnection, TcpStream>>),
}

impl HaStream {
    pub fn tcp(&self) -> &TcpStream {
        match self {
            Self::Plain(s) => s,
            Self::ClientTls(s) => &s.sock,
            Self::ServerTls(s) => &s.sock,
        }
    }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        self.tcp().set_read_timeout(dur)
    }

    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        self.tcp().set_write_timeout(dur)
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.tcp().shutdown(how)
    }
}

impl Read for HaStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::ClientTls(s) => s.read(buf),
            Self::ServerTls(s) => s.read(buf),
        }
    }
}

impl Write for HaStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::ClientTls(s) => s.write(buf),
            Self::ServerTls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::ClientTls(s) => s.flush(),
            Self::ServerTls(s) => s.flush(),
        }
    }
}

fn map_handshake_error(err: io::Error) -> HaError {
    HaError::Io(format!("TLS handshake failed: {err}"))
}

impl HaTls {
    pub fn accept(&self, stream: TcpStream) -> Result<HaStream, HaError> {
        let server = self.server.as_ref().ok_or_else(|| {
            invalid("HA TLS server identity is not configured on this client-only context")
        })?;
        let conn = ServerConnection::new(Arc::clone(server))
            .map_err(|e| HaError::Io(format!("TLS server init failed: {e}")))?;
        let mut tls = StreamOwned::new(conn, stream);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .map_err(map_handshake_error)?;
        }
        Ok(HaStream::ServerTls(Box::new(tls)))
    }

    pub fn connect(&self, stream: TcpStream, addr: &str) -> Result<HaStream, HaError> {
        let server_name = self
            .server_name
            .clone()
            .unwrap_or_else(|| host_from_addr(addr).to_string());
        let name = ServerName::try_from(server_name.clone())
            .map_err(|_| invalid(format!("invalid HA TLS server name {server_name:?}")))?;
        let conn = ClientConnection::new(Arc::clone(&self.client), name)
            .map_err(|e| HaError::Io(format!("TLS client init failed: {e}")))?;
        let mut tls = StreamOwned::new(conn, stream);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .map_err(map_handshake_error)?;
        }
        Ok(HaStream::ClientTls(Box::new(tls)))
    }
}

/// Host portion of a `host:port` or `[ipv6]:port` peer address.
pub fn host_from_addr(addr: &str) -> &str {
    let addr = addr.trim_start_matches('[');
    match addr.rsplit_once(']') {
        Some((host, _)) => host,
        None => match addr.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                host
            }
            _ => addr,
        },
    }
}

pub fn plain_stream(stream: TcpStream) -> HaStream {
    HaStream::Plain(stream)
}
