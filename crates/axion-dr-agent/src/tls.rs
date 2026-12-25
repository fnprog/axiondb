//! Blocking rustls TLS/mTLS transport for the framed DR protocol.

use std::fs;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use rustls::{ServerConfig, ServerConnection, StreamOwned};

use crate::AgentError;

/// Primary TLS file settings. Setting `client_ca_file` requires and verifies client certs (mTLS).
#[derive(Debug, Clone)]
pub struct PrimaryTlsConfig {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub client_ca_file: Option<PathBuf>,
}

/// Standby TLS file settings. Verification is on unless the explicit test-only
/// `insecure` hook is set; `ca_file` is required for verified TLS.
#[derive(Debug, Clone, Default)]
pub struct StandbyTlsConfig {
    pub ca_file: Option<PathBuf>,
    pub server_name: Option<String>,
    pub client_cert_file: Option<PathBuf>,
    pub client_key_file: Option<PathBuf>,
    pub insecure: bool,
}

pub(crate) enum TlsTransport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Read for TlsTransport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for TlsTransport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}

pub(crate) type ClientTransport = TlsTransport;

pub(crate) enum ServerTransport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ServerConnection, TcpStream>>),
}

impl Read for ServerTransport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for ServerTransport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}

pub(crate) type ServerStream = ServerTransport;

fn invalid_data(msg: impl Into<String>) -> AgentError {
    AgentError::InvalidArgument(msg.into())
}

fn parse_certs(pem: &[u8], what: &str) -> Result<Vec<CertificateDer<'static>>, AgentError> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| invalid_data(format!("invalid {what} PEM: {e}")))?;
    if certs.is_empty() {
        return Err(invalid_data(format!("no certificates found in {what} PEM")));
    }
    Ok(certs)
}

fn parse_key(pem: &[u8], what: &str) -> Result<PrivateKeyDer<'static>, AgentError> {
    rustls_pemfile::private_key(&mut &pem[..])
        .map_err(|e| invalid_data(format!("invalid {what} private key PEM: {e}")))?
        .ok_or_else(|| invalid_data(format!("no private key found in {what} PEM")))
}

fn read_file(path: &PathBuf, what: &str) -> Result<Vec<u8>, AgentError> {
    fs::read(path)
        .map_err(|e| invalid_data(format!("failed to read {what} {}: {e}", path.display())))
}

/// Loads a rustls server config from PEM files; optional client CA enables required mTLS.
#[allow(deprecated)]
pub fn load_server_config(
    cert_pem: &[u8],
    key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<Arc<ServerConfig>, AgentError> {
    let certs = parse_certs(cert_pem, "server certificate")?;
    let key = parse_key(key_pem, "server key")?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid_data(format!("invalid TLS protocol versions: {e}")))?;
    let builder = match client_ca_pem {
        Some(pem) => {
            let mut roots = RootCertStore::empty();
            for cert in parse_certs(pem, "client CA")? {
                roots
                    .add(cert)
                    .map_err(|e| invalid_data(format!("invalid client CA certificate: {e}")))?;
            }
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| invalid_data(format!("invalid client CA verifier: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let config = builder
        .with_single_cert(certs, key)
        .map_err(|e| invalid_data(format!("invalid server certificate/key: {e}")))?;
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct NoCertificateVerification {
    schemes: Vec<SignatureScheme>,
}

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}

#[allow(deprecated)]
pub fn load_client_config(
    ca_pem: Option<&[u8]>,
    client_cert_pem: Option<&[u8]>,
    client_key_pem: Option<&[u8]>,
    insecure: bool,
) -> Result<Arc<ClientConfig>, AgentError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid_data(format!("invalid TLS protocol versions: {e}")))?;
    let builder = if insecure {
        let schemes = provider
            .signature_verification_algorithms
            .supported_schemes();
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification { schemes }))
    } else {
        let pem = ca_pem.ok_or_else(|| {
            invalid_data("TLS requires --tls-ca (or explicit --tls-insecure test hook)")
        })?;
        let mut roots = RootCertStore::empty();
        for cert in parse_certs(pem, "CA")? {
            roots
                .add(cert)
                .map_err(|e| invalid_data(format!("invalid CA certificate: {e}")))?;
        }
        builder.with_root_certificates(roots)
    };
    let config = match (client_cert_pem, client_key_pem) {
        (Some(cert_pem), Some(key_pem)) => {
            let certs = parse_certs(cert_pem, "client certificate")?;
            let key = parse_key(key_pem, "client key")?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| invalid_data(format!("invalid client certificate/key: {e}")))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(invalid_data(
                "TLS client certificate and private key must be configured together",
            ))
        }
    };
    Ok(Arc::new(config))
}

pub(crate) fn build_server_config(
    settings: &PrimaryTlsConfig,
) -> Result<Arc<ServerConfig>, AgentError> {
    let cert = read_file(&settings.cert_file, "TLS certificate")?;
    crate::check_private_file_permissions(&settings.key_file, "TLS key")?;
    let key = read_file(&settings.key_file, "TLS key")?;
    let ca = match &settings.client_ca_file {
        Some(path) => Some(read_file(path, "TLS client CA")?),
        None => None,
    };
    load_server_config(&cert, &key, ca.as_deref())
}

pub(crate) fn build_client_config(
    settings: &StandbyTlsConfig,
) -> Result<Arc<ClientConfig>, AgentError> {
    let ca = match &settings.ca_file {
        Some(path) => Some(read_file(path, "TLS CA")?),
        None => None,
    };
    let cert = match (&settings.client_cert_file, &settings.client_key_file) {
        (Some(cert), Some(_)) => Some(read_file(cert, "TLS client certificate")?),
        (Some(_), None) | (None, Some(_)) => {
            return Err(invalid_data(
                "TLS client certificate and key must be configured together",
            ))
        }
        (None, None) => None,
    };
    let key = match (&settings.client_cert_file, &settings.client_key_file) {
        (Some(_), Some(key)) => {
            crate::check_private_file_permissions(key, "TLS client key")?;
            Some(read_file(key, "TLS client key")?)
        }
        _ => None,
    };
    if !settings.insecure && ca.is_none() {
        return Err(invalid_data(
            "TLS requires --tls-ca (or explicit --tls-insecure test hook)",
        ));
    }
    load_client_config(
        ca.as_deref(),
        cert.as_deref(),
        key.as_deref(),
        settings.insecure,
    )
}

pub(crate) fn accept_tls(
    stream: TcpStream,
    config: Arc<ServerConfig>,
) -> Result<ServerStream, AgentError> {
    let conn = ServerConnection::new(config)
        .map_err(|e| AgentError::Auth(format!("TLS server init failed: {e}")))?;
    let mut tls = StreamOwned::new(conn, stream);
    while tls.conn.is_handshaking() {
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(map_handshake_error)?;
    }
    Ok(ServerTransport::Tls(Box::new(tls)))
}

pub(crate) fn connect_tls(
    stream: TcpStream,
    config: Arc<ClientConfig>,
    server_name: &str,
) -> Result<ClientTransport, AgentError> {
    let name = ServerName::try_from(server_name.to_string())
        .map_err(|_| invalid_data(format!("invalid TLS server name {server_name:?}")))?;
    let conn = ClientConnection::new(config, name)
        .map_err(|e| AgentError::Auth(format!("TLS client init failed: {e}")))?;
    let mut tls = StreamOwned::new(conn, stream);
    while tls.conn.is_handshaking() {
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(map_handshake_error)?;
    }
    Ok(TlsTransport::Tls(Box::new(tls)))
}

fn map_handshake_error(err: io::Error) -> AgentError {
    match err.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => AgentError::Io(err),
        _ => AgentError::Auth(format!("TLS handshake failed: {err}")),
    }
}

pub(crate) fn plain_client(stream: TcpStream) -> ClientTransport {
    TlsTransport::Plain(stream)
}

pub(crate) fn plain_server(stream: TcpStream) -> ServerStream {
    ServerTransport::Plain(stream)
}

/// Default server name (host without port) from a `host:port` primary address.
pub(crate) fn host_from_addr(addr: &str) -> &str {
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
