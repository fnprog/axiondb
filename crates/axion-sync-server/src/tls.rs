//! Blocking rustls TLS for the sync HTTP/WS/SSE listener.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;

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
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        Ok(Self {
            config: Arc::new(config),
        })
    }

    pub fn from_files(cert_path: &Path, key_path: &Path) -> io::Result<Self> {
        check_private_file(key_path, "sync_tls_key")?;
        let cert = fs::read(cert_path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to read sync_tls_cert {}: {e}", cert_path.display()),
            )
        })?;
        let key = fs::read(key_path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to read sync_tls_key {}: {e}", key_path.display()),
            )
        })?;
        Self::from_pem(&cert, &key)
    }

    pub(crate) fn server_config(&self) -> Arc<ServerConfig> {
        Arc::clone(&self.config)
    }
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
