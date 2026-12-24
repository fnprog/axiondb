//! Std-only HTTP/JSON admin surface for health, metrics, config, audit, keys, and quotas.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use subtle::ConstantTimeEq;

use axion_metrics::{Metrics, QosRegistry, QuotaRegistry};

use crate::audit::AuditLog;
use crate::auth::{ApiKeyStore, PgServerConfig};

const ADMIN_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ADMIN_CONNECTIONS: usize = 64;

#[derive(Clone)]
pub struct AdminState {
    pub metrics: Arc<Metrics>,
    pub audit: Arc<AuditLog>,
    pub api_keys: Arc<ApiKeyStore>,
    pub quotas: Arc<QuotaRegistry>,
    pub auth_required: bool,
    pub tls_enabled: bool,
    pub require_tls: bool,
    pub row_policy_users: usize,
    pub tenant_policy_count: usize,
    pub admin_token: Option<String>,
    pub qos: Arc<QosRegistry>,
    pub jwt_enabled: bool,
    pub authenticator_method: Option<&'static str>,
}

impl AdminState {
    pub fn from_config(
        config: &PgServerConfig,
        metrics: Arc<Metrics>,
        audit: Arc<AuditLog>,
    ) -> Self {
        Self {
            metrics,
            audit,
            api_keys: Arc::clone(&config.api_keys),
            quotas: Arc::clone(&config.quotas),
            auth_required: config.auth_required(),
            tls_enabled: config.tls.is_some(),
            require_tls: config.require_tls,
            row_policy_users: config.row_policies.len(),
            tenant_policy_count: config.tenant_policies.len(),
            admin_token: config.admin_token.clone(),
            qos: Arc::clone(&config.qos),
            jwt_enabled: config.jwt.is_some(),
            authenticator_method: config.authenticator.as_ref().map(|a| a.method()),
        }
    }
}

pub struct AdminHttpServer {
    addr: SocketAddr,
}

impl AdminHttpServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

fn json_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn url_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok());
            if let Some(byte) = hex {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn token_matches(expected: &str, provided: &str) -> bool {
    expected.len() == provided.len() && bool::from(expected.as_bytes().ct_eq(provided.as_bytes()))
}

fn handle_connection(mut stream: TcpStream, state: Arc<AdminState>) {
    let _ = stream.set_read_timeout(Some(ADMIN_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(ADMIN_IO_TIMEOUT));
    let mut request = [0u8; 8192];
    let n = match stream.read(&mut request) {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let text = String::from_utf8_lossy(&request[..n]);
    let mut lines = text.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("");
    if method.is_empty() || !raw_path.starts_with('/') || !version.starts_with("HTTP/") {
        respond(
            &mut stream,
            "400 Bad Request",
            "application/json",
            "{\"error\":\"bad request\"}",
        );
        return;
    }
    let (path, _query) = raw_path.split_once('?').unwrap_or((raw_path, ""));
    let authorization = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.trim().eq_ignore_ascii_case("authorization") {
            Some(value.trim().to_string())
        } else {
            None
        }
    });

    if path != "/health" {
        if let Some(expected) = &state.admin_token {
            let expected_header = format!("Bearer {expected}");
            let ok = authorization
                .as_deref()
                .map(|provided| token_matches(&expected_header, provided))
                .unwrap_or(false);
            if !ok {
                respond(
                    &mut stream,
                    "401 Unauthorized",
                    "application/json",
                    "{\"error\":\"unauthorized\"}",
                );
                return;
            }
        }
    }

    match (method, path) {
        ("GET", "/health") => respond(
            &mut stream,
            "200 OK",
            "application/json",
            "{\"status\":\"ok\"}",
        ),
        ("GET", "/metrics") => {
            let body = state.metrics.to_json();
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("GET", "/audit") => {
            let body = state.audit.to_json();
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("GET", "/config") => {
            let auth_method = match state.authenticator_method {
                Some(method) => format!("\"{}\"", json_escape(method)),
                None => "null".to_string(),
            };
            let body = format!(
                "{{\"auth_required\":{},\"tls_enabled\":{},\"require_tls\":{},\"row_policy_users\":{},\"tenant_policy_count\":{},\"api_key_count\":{},\"admin_auth_required\":{},\"jwt_enabled\":{},\"authenticator\":{}}}",
                state.auth_required,
                state.tls_enabled,
                state.require_tls,
                state.row_policy_users,
                state.tenant_policy_count,
                state.api_keys.len(),
                state.admin_token.is_some(),
                state.jwt_enabled,
                auth_method
            );
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("GET", "/keys") => {
            let body = state.api_keys.to_json();
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("GET", "/quotas") => {
            let body = state.quotas.to_json();
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("GET", "/qos") => {
            let body = state.qos.to_json();
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("POST", "/qos/cancel-all") => {
            let cancelled = state.qos.cancel_all_sessions();
            let body = format!("{{\"cancelled\":{cancelled}}}");
            respond(&mut stream, "200 OK", "application/json", &body);
        }
        ("POST", "/quotas/reset") => {
            state.quotas.reset_all();
            respond(
                &mut stream,
                "200 OK",
                "application/json",
                "{\"reset\":\"all\"}",
            );
        }
        ("POST", "/keys/reset") | ("POST", "/quotas") => respond(
            &mut stream,
            "405 Method Not Allowed",
            "application/json",
            "{\"error\":\"method not allowed\"}",
        ),
        _ => {
            if let Some(id_encoded) = path.strip_prefix("/qos/cancel/") {
                if method != "POST" {
                    respond(
                        &mut stream,
                        "405 Method Not Allowed",
                        "application/json",
                        "{\"error\":\"method not allowed\"}",
                    );
                    return;
                }
                let Ok(id) = url_decode(id_encoded).parse::<u64>() else {
                    respond(
                        &mut stream,
                        "400 Bad Request",
                        "application/json",
                        "{\"error\":\"invalid session id\"}",
                    );
                    return;
                };
                if state.qos.cancel_session(id) {
                    let body = format!("{{\"cancelled\":true,\"session_id\":{id}}}");
                    respond(&mut stream, "200 OK", "application/json", &body);
                } else {
                    respond(
                        &mut stream,
                        "404 Not Found",
                        "application/json",
                        "{\"error\":\"session not found\"}",
                    );
                }
                return;
            }
            if let Some(id_encoded) = path.strip_prefix("/qos/clear/") {
                if method != "POST" {
                    respond(
                        &mut stream,
                        "405 Method Not Allowed",
                        "application/json",
                        "{\"error\":\"method not allowed\"}",
                    );
                    return;
                }
                let Ok(id) = url_decode(id_encoded).parse::<u64>() else {
                    respond(
                        &mut stream,
                        "400 Bad Request",
                        "application/json",
                        "{\"error\":\"invalid session id\"}",
                    );
                    return;
                };
                if state.qos.clear_session_cancel(id) {
                    let body = format!("{{\"cleared\":true,\"session_id\":{id}}}");
                    respond(&mut stream, "200 OK", "application/json", &body);
                } else {
                    respond(
                        &mut stream,
                        "404 Not Found",
                        "application/json",
                        "{\"error\":\"session not found\"}",
                    );
                }
                return;
            }
            if let Some(rest) = path.strip_prefix("/keys/") {
                if let Some(id_encoded) = rest.strip_suffix("/revoke") {
                    let id = url_decode(id_encoded);
                    if method != "POST" {
                        respond(
                            &mut stream,
                            "405 Method Not Allowed",
                            "application/json",
                            "{\"error\":\"method not allowed\"}",
                        );
                    } else if id.is_empty() || id.contains('/') {
                        respond(
                            &mut stream,
                            "400 Bad Request",
                            "application/json",
                            "{\"error\":\"invalid key id\"}",
                        );
                    } else {
                        match state.api_keys.revoke_checked(&id) {
                            Ok(true) => {
                                let body = format!(
                                    "{{\"revoked\":true,\"id\":\"{}\"}}",
                                    json_escape(&id)
                                );
                                respond(&mut stream, "200 OK", "application/json", &body);
                            }
                            Ok(false) => respond(
                                &mut stream,
                                "404 Not Found",
                                "application/json",
                                "{\"error\":\"key not found\"}",
                            ),
                            Err(err) => {
                                let body = format!(
                                    "{{\"error\":\"{}\"}}",
                                    json_escape(&err.to_string())
                                );
                                respond(
                                    &mut stream,
                                    "500 Internal Server Error",
                                    "application/json",
                                    &body,
                                );
                            }
                        }
                    }
                    return;
                }
            }
            if let Some(rest) = path.strip_prefix("/quotas/") {
                if let Some(subject_encoded) = rest.strip_suffix("/reset") {
                    if method != "POST" {
                        respond(
                            &mut stream,
                            "405 Method Not Allowed",
                            "application/json",
                            "{\"error\":\"method not allowed\"}",
                        );
                        return;
                    }
                    let subject = url_decode(subject_encoded);
                    if subject.is_empty() {
                        respond(
                            &mut stream,
                            "400 Bad Request",
                            "application/json",
                            "{\"error\":\"missing subject\"}",
                        );
                        return;
                    }
                    let existed = state.quotas.reset(&subject);
                    let body = format!(
                        "{{\"reset\":\"{}\",\"existed\":{}}}",
                        json_escape(&subject),
                        existed
                    );
                    respond(&mut stream, "200 OK", "application/json", &body);
                    return;
                }
            }
            if matches!(
                path,
                "/health" | "/metrics" | "/audit" | "/config" | "/keys" | "/quotas" | "/qos"
            ) {
                respond(
                    &mut stream,
                    "405 Method Not Allowed",
                    "application/json",
                    "{\"error\":\"method not allowed\"}",
                );
            } else {
                respond(
                    &mut stream,
                    "404 Not Found",
                    "application/json",
                    "{\"error\":\"not found\"}",
                );
            }
        }
    }
}

fn respond(stream: &mut TcpStream, status: &str, content_type: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

struct AdminConnectionGuard(Arc<AtomicUsize>);

impl Drop for AdminConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Spawns a background admin HTTP server bound at `addr` (port 0 picks an ephemeral port).
/// Each connection is single-request, bounded by timeouts and a fixed concurrency cap.
pub fn spawn_admin_http_server(addr: &str, state: AdminState) -> io::Result<AdminHttpServer> {
    let listener = TcpListener::bind(addr)?;
    let local_addr = listener.local_addr()?;
    let state = Arc::new(state);
    thread::spawn(move || {
        let active = Arc::new(AtomicUsize::new(0));
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else {
                continue;
            };
            if active.fetch_add(1, Ordering::SeqCst) >= MAX_ADMIN_CONNECTIONS {
                active.fetch_sub(1, Ordering::SeqCst);
                let _ = stream.set_write_timeout(Some(ADMIN_IO_TIMEOUT));
                respond(
                    &mut stream,
                    "503 Service Unavailable",
                    "application/json",
                    "{\"error\":\"too many connections\"}",
                );
                continue;
            }
            let guard = AdminConnectionGuard(Arc::clone(&active));
            let state = Arc::clone(&state);
            thread::spawn(move || {
                let _guard = guard;
                handle_connection(stream, state);
            });
        }
    });
    Ok(AdminHttpServer { addr: local_addr })
}
