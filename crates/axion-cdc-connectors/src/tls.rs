//! Shared blocking rustls client for external CDC connectors (PostgreSQL and Kafka).

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::StreamOwned;
use rustls::{
    ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme,
};

use crate::error::ConnectorError;

pub trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

/// Client TLS configuration. Certificate verification is on by default; `insecure_skip_verify`
/// exists only as an explicit test hook and is never enabled implicitly.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TlsClientConfig {
    /// PEM root CA certificate(s). When absent, the platform CA bundle is loaded if present.
    pub ca_pem: Option<Vec<u8>>,
    /// SNI/verification server name override (defaults to the connection host).
    pub server_name: Option<String>,
    /// Test-only hook that accepts any server certificate without chain/name verification.
    pub insecure_skip_verify: bool,
    /// Optional PEM client certificate chain for mTLS.
    pub client_cert_pem: Option<Vec<u8>>,
    /// Optional PEM client private key matching `client_cert_pem`.
    pub client_key_pem: Option<Vec<u8>>,
}

impl TlsClientConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_ca_pem(mut self, ca_pem: impl Into<Vec<u8>>) -> Self {
        self.ca_pem = Some(ca_pem.into());
        self
    }

    pub fn with_server_name(mut self, server_name: impl Into<String>) -> Self {
        self.server_name = Some(server_name.into());
        self
    }

    pub fn with_insecure_skip_verify(mut self, insecure: bool) -> Self {
        self.insecure_skip_verify = insecure;
        self
    }

    pub fn with_client_cert_pem(
        mut self,
        cert_pem: impl Into<Vec<u8>>,
        key_pem: impl Into<Vec<u8>>,
    ) -> Self {
        self.client_cert_pem = Some(cert_pem.into());
        self.client_key_pem = Some(key_pem.into());
        self
    }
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

fn parse_certs(pem: &[u8], what: &str) -> Result<Vec<CertificateDer<'static>>, ConnectorError> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| ConnectorError::Config(format!("invalid {what} PEM: {e}")))?;
    if certs.is_empty() {
        return Err(ConnectorError::Config(format!(
            "no certificates found in {what} PEM"
        )));
    }
    Ok(certs)
}

fn system_root_pem() -> Option<Vec<u8>> {
    for path in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
    ] {
        if let Ok(bytes) = std::fs::read(path) {
            if !bytes.is_empty() {
                return Some(bytes);
            }
        }
    }
    None
}

#[allow(deprecated)]
fn build_client_config(config: &TlsClientConfig) -> Result<ClientConfig, ConnectorError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| ConnectorError::Config(format!("invalid TLS protocol versions: {e}")))?;

    let wants_cert = if config.insecure_skip_verify {
        let schemes = provider
            .signature_verification_algorithms
            .supported_schemes();
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification { schemes }))
    } else {
        let mut roots = RootCertStore::empty();
        let pem = match &config.ca_pem {
            Some(pem) => Some(pem.clone()),
            None => system_root_pem(),
        };
        if let Some(pem) = pem {
            let certs = parse_certs(&pem, "root CA")?;
            for cert in certs {
                roots
                    .add(cert)
                    .map_err(|e| ConnectorError::Config(format!("invalid root CA: {e}")))?;
            }
        }
        if roots.is_empty() {
            return Err(ConnectorError::Config(
                "TLS enabled but no CA certificates configured or found in system bundle"
                    .to_string(),
            ));
        }
        builder.with_root_certificates(roots)
    };

    match (&config.client_cert_pem, &config.client_key_pem) {
        (Some(cert_pem), Some(key_pem)) => {
            let certs = parse_certs(cert_pem, "client certificate")?;
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &key_pem[..])
                .map_err(|e| {
                    ConnectorError::Config(format!("invalid client private key PEM: {e}"))
                })?
                .ok_or_else(|| {
                    ConnectorError::Config("no private key found in client key PEM".to_string())
                })?;
            wants_cert
                .with_client_auth_cert(certs, key)
                .map_err(|e| ConnectorError::Config(format!("invalid client certificate/key: {e}")))
        }
        (None, None) => Ok(wants_cert.with_no_client_auth()),
        _ => Err(ConnectorError::Config(
            "TLS client certificate and private key must be configured together".to_string(),
        )),
    }
}

/// Default server name from a `host:port` address (supports bracketless host).
pub fn host_from_addr(addr: &str) -> &str {
    match addr.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => host,
        _ => addr,
    }
}

/// Performs a blocking rustls client handshake over an already-connected TCP stream.
pub fn connect_tls(
    tcp: TcpStream,
    config: &TlsClientConfig,
    default_server_name: &str,
) -> Result<Box<dyn ReadWrite>, ConnectorError> {
    let client_config = build_client_config(config)?;
    let name = config
        .server_name
        .as_deref()
        .unwrap_or(default_server_name)
        .to_string();
    if name.is_empty() {
        return Err(ConnectorError::Config(
            "TLS server name is empty; configure server_name".to_string(),
        ));
    }
    let server_name = ServerName::try_from(name.clone())
        .map_err(|_| ConnectorError::Config(format!("invalid TLS server name \"{name}\"")))?;
    let conn = ClientConnection::new(Arc::new(client_config), server_name)
        .map_err(|e| ConnectorError::Protocol(format!("TLS client init failed: {e}")))?;
    let mut stream = StreamOwned::new(conn, tcp);
    // Drive the handshake explicitly so errors surface as protocol/config failures here.
    while stream.conn.is_handshaking() {
        stream
            .conn
            .complete_io(&mut stream.sock)
            .map_err(map_tls_io)?;
    }
    Ok(Box::new(stream))
}

fn map_tls_io(err: io::Error) -> ConnectorError {
    match err.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => ConnectorError::Io(err.to_string()),
        _ if err
            .get_ref()
            .is_some_and(|inner| inner.downcast_ref::<rustls::Error>().is_some()) =>
        {
            ConnectorError::Protocol(format!("TLS handshake failed: {err}"))
        }
        _ => ConnectorError::Io(err.to_string()),
    }
}
