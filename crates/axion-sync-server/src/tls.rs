//! Blocking rustls TLS/mTLS for the sync HTTP/WS/SSE listener.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};

#[derive(Clone)]
pub struct SyncTls {
    config: Arc<ServerConfig>,
}

impl std::fmt::Debug for SyncTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncTls").finish_non_exhaustive()
    }
}

impl SyncTls {
    #[allow(deprecated)]
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Self> {
        Self::from_pem_with_client_auth(cert_pem, key_pem, None, false)
    }

    /// Builds a rustls server config. When `client_ca_pem` is set, client
    /// certificates are verified against that CA (required if
    /// `require_client_auth` is true, otherwise optional/verified when sent).
    #[allow(deprecated)]
    pub fn from_pem_with_client_auth(
        cert_pem: &[u8],
        key_pem: &[u8],
        client_ca_pem: Option<&[u8]>,
        require_client_auth: bool,
    ) -> io::Result<Self> {
        if require_client_auth && client_ca_pem.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "sync TLS require_client_auth needs a client CA certificate",
            ));
        }
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &cert_pem[..])
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidData, format!("invalid cert PEM: {e}"))
            })?;
        if certs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "no certificates found in PEM",
            ));
        }
        let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &key_pem[..])
            .map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidData, format!("invalid key PEM: {e}"))
            })?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "no private key found in PEM")
            })?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let config = match client_ca_pem {
            Some(ca_pem) => {
                let ca_certs: Vec<CertificateDer<'static>> =
                    rustls_pemfile::certs(&mut &ca_pem[..])
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("invalid client CA PEM: {e}"),
                            )
                        })?;
                if ca_certs.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "no certificates found in client CA PEM",
                    ));
                }
                let mut roots = RootCertStore::empty();
                for cert in ca_certs {
                    roots.add(cert).map_err(|e| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid client CA certificate: {e}"),
                        )
                    })?;
                }
                let verifier_builder = WebPkiClientVerifier::builder(Arc::new(roots));
                let verifier = if require_client_auth {
                    verifier_builder.build().map_err(|e| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid mTLS client verifier: {e}"),
                        )
                    })?
                } else {
                    verifier_builder
                        .allow_unauthenticated()
                        .build()
                        .map_err(|e| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("invalid TLS client verifier: {e}"),
                            )
                        })?
                };
                builder
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(certs, key)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
            }
            None => builder
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?,
        };
        Ok(Self {
            config: Arc::new(config),
        })
    }

    pub fn from_files(cert_path: &Path, key_path: &Path) -> io::Result<Self> {
        Self::from_files_with_client_auth(cert_path, key_path, None, false)
    }

    pub fn from_files_with_client_auth(
        cert_path: &Path,
        key_path: &Path,
        client_ca_path: Option<&Path>,
        require_client_auth: bool,
    ) -> io::Result<Self> {
        check_private_file(key_path, "sync_tls_key")?;
        let cert = read_required(cert_path, "sync_tls_cert")?;
        let key = read_required(key_path, "sync_tls_key")?;
        let ca = match client_ca_path {
            Some(path) => Some(read_required(path, "sync_tls_ca")?),
            None => None,
        };
        Self::from_pem_with_client_auth(&cert, &key, ca.as_deref(), require_client_auth)
    }

    pub(crate) fn server_config(&self) -> Arc<ServerConfig> {
        Arc::clone(&self.config)
    }
}

fn read_required(path: &Path, what: &str) -> io::Result<Vec<u8>> {
    fs::read(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("failed to read {what} {}: {e}", path.display()),
        )
    })
}

fn check_private_file(path: &Path, what: &str) -> io::Result<()> {
    let meta = fs::metadata(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("failed to stat {what} {}: {e}", path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} {} is not a regular file", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "{what} {} has insecure mode {mode:o}; require 0600 or stricter",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}
