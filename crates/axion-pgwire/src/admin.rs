//! Std-only HTTP/JSON admin surface for health, metrics, config, audit, keys, and quotas.

use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

use axion_metrics::{Metrics, QosRegistry, QuotaRegistry};

use crate::audit::AuditLog;
use crate::admin_auth::{match_admin_token, AdminScopes, AdminTokenEntry};
use crate::auth::{
    ApiKeyError, ApiKeySpec, ApiKeyStore, AuthRateLimiter, PgRole, PgServerConfig,
};
use crate::json::{parse_json, JsonValue};
use crate::online_backup::{OnlineBackupError, OnlineBackupHook};

const ADMIN_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ADMIN_CONNECTIONS: usize = 64;
const MAX_ADMIN_HEADER_BYTES: usize = 8 * 1024;
const MAX_ADMIN_BODY_BYTES: usize = 8 * 1024;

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
    pub(crate) online_backup: Option<Arc<dyn OnlineBackupHook>>,
    shared_config: Arc<RwLock<PgServerConfig>>,
    auth_limiter: Arc<AuthRateLimiter>,
}

impl AdminState {
    pub fn from_config(
        config: &PgServerConfig,
        metrics: Arc<Metrics>,
        audit: Arc<AuditLog>,
    ) -> Self {
        Self::from_shared_config(
            Arc::new(RwLock::new(config.clone())),
            metrics,
            audit,
        )
    }

    pub(crate) fn from_shared_config(
        shared_config: Arc<RwLock<PgServerConfig>>,
        metrics: Arc<Metrics>,
        audit: Arc<AuditLog>,
    ) -> Self {
        let config = shared_config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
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
            online_backup: None,
            auth_limiter: Arc::new(AuthRateLimiter::new(
                config.auth_max_failures,
                config.auth_failure_window_secs,
                config.auth_lockout_secs,
            )),
            shared_config,
        }
    }

    fn current_admin_auth(&self) -> (Option<String>, Vec<AdminTokenEntry>) {
        let current = self
            .shared_config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        (current.admin_token.clone(), current.admin_tokens.clone())
    }

    fn current_admin_tls(&self) -> Option<Arc<rustls::ServerConfig>> {
        self.shared_config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .admin_tls
            .clone()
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

pub(crate) fn json_escape(text: &str) -> String {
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

fn find_header_end(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

fn read_request<S: Read>(
    stream: &mut S,
) -> Result<(String, Vec<u8>), (&'static str, &'static str)> {
    let mut buf = Vec::with_capacity(1024);
    let header_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() > MAX_ADMIN_HEADER_BYTES {
            return Err((
                "431 Request Header Fields Too Large",
                "{\"error\":\"request headers too large\"}",
            ));
        }
        let mut chunk = [0u8; 4096];
        match stream.read(&mut chunk) {
            Ok(n) if n > 0 => buf.extend_from_slice(&chunk[..n]),
            _ => {
                return Err(("400 Bad Request", "{\"error\":\"bad request\"}"));
            }
        }
    };
    if header_end > MAX_ADMIN_HEADER_BYTES {
        return Err((
            "431 Request Header Fields Too Large",
            "{\"error\":\"request headers too large\"}",
        ));
    }
    let head = match std::str::from_utf8(&buf[..header_end]) {
        Ok(text) => text.to_string(),
        Err(_) => {
            return Err((
                "400 Bad Request",
                "{\"error\":\"request headers are not UTF-8\"}",
            ))
        }
    };
    let mut content_length: Option<usize> = None;
    let mut seen_headers = BTreeSet::new();
    for line in head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            return Err((
                "400 Bad Request",
                "{\"error\":\"malformed request header\"}",
            ));
        };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty()
            || name
                .bytes()
                .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
            || value
                .bytes()
                .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            return Err((
                "400 Bad Request",
                "{\"error\":\"malformed request header\"}",
            ));
        }
        if !seen_headers.insert(name.to_ascii_lowercase()) {
            return Err((
                "400 Bad Request",
                "{\"error\":\"duplicate request header\"}",
            ));
        }
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err((
                "400 Bad Request",
                "{\"error\":\"unsupported transfer encoding\"}",
            ));
        }
        if name.eq_ignore_ascii_case("content-length") {
            let parsed = value
                .parse::<usize>()
                .map_err(|_| ("400 Bad Request", "{\"error\":\"invalid content-length\"}"))?;
            if parsed > MAX_ADMIN_BODY_BYTES {
                return Err((
                    "413 Payload Too Large",
                    "{\"error\":\"request body too large\"}",
                ));
            }
            if let Some(previous) = content_length {
                if previous != parsed {
                    return Err((
                        "400 Bad Request",
                        "{\"error\":\"conflicting content-length\"}",
                    ));
                }
            }
            content_length = Some(parsed);
        }
    }
    let content_length = content_length.unwrap_or(0);
    let mut body = buf[header_end + 4..].to_vec();
    if body.len() > content_length {
        body.truncate(content_length);
    }
    while body.len() < content_length {
        let remaining = content_length - body.len();
        let mut chunk = vec![0u8; remaining.min(4096)];
        match stream.read(&mut chunk) {
            Ok(n) if n > 0 => body.extend_from_slice(&chunk[..n]),
            _ => {
                return Err(("400 Bad Request", "{\"error\":\"truncated request body\"}"));
            }
        }
    }
    Ok((head, body))
}

fn json_field_error(message: impl Into<String>) -> (String, String) {
    let message = message.into();
    (
        "400 Bad Request".to_string(),
        format!("{{\"error\":\"{}\"}}", json_escape(&message)),
    )
}

fn optional_string(
    obj: &std::collections::BTreeMap<String, JsonValue>,
    field: &str,
) -> Result<Option<String>, String> {
    match obj.get(field) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(format!("field {field} must be a string or null")),
    }
}

fn string_array(
    obj: &std::collections::BTreeMap<String, JsonValue>,
    field: &str,
) -> Result<Vec<String>, String> {
    match obj.get(field) {
        None | Some(JsonValue::Null) => Ok(Vec::new()),
        Some(JsonValue::Array(items)) => items
            .iter()
            .map(|item| match item {
                JsonValue::String(value) => Ok(value.clone()),
                _ => Err(format!("field {field} must be an array of strings")),
            })
            .collect(),
        Some(_) => Err(format!("field {field} must be an array of strings")),
    }
}

fn parse_create_key_spec(body: &[u8]) -> Result<ApiKeySpec, String> {
    let text = std::str::from_utf8(body).map_err(|_| "request body is not UTF-8".to_string())?;
    let value = parse_json(text)?;
    let obj = value.as_object()?;
    const ALLOWED: [&str; 9] = [
        "user",
        "role",
        "id",
        "tenant",
        "claims",
        "tables",
        "indexes",
        "created_at",
        "expires_at",
    ];
    if let Some(unknown) = obj.keys().find(|key| !ALLOWED.contains(&key.as_str())) {
        return Err(format!("unknown field {unknown}"));
    }
    let user = obj
        .get("user")
        .ok_or_else(|| "missing field user".to_string())?
        .as_str()?
        .to_string();
    if user.is_empty() {
        return Err("field user must not be empty".to_string());
    }
    let role = match obj
        .get("role")
        .ok_or_else(|| "missing field role".to_string())?
        .as_str()?
    {
        "read_only" => PgRole::ReadOnly,
        "read_write" => PgRole::ReadWrite,
        "admin" => PgRole::Admin,
        other => return Err(format!("invalid role {other}")),
    };
    let id = optional_string(obj, "id")?;
    let tenant = optional_string(obj, "tenant")?;
    let claims = match obj.get("claims") {
        None | Some(JsonValue::Null) => std::collections::BTreeMap::new(),
        Some(JsonValue::Object(map)) => {
            let mut claims = std::collections::BTreeMap::new();
            for (key, value) in map {
                let JsonValue::String(value) = value else {
                    return Err("field claims must map strings to strings".to_string());
                };
                claims.insert(key.clone(), value.clone());
            }
            claims
        }
        Some(_) => return Err("field claims must be an object".to_string()),
    };
    let tables = string_array(obj, "tables")?;
    let indexes = string_array(obj, "indexes")?;
    let created_at = match obj.get("created_at") {
        None | Some(JsonValue::Null) => 0,
        Some(value) => value.as_u64()?,
    };
    let expires_at = match obj.get("expires_at") {
        None | Some(JsonValue::Null) => None,
        Some(value) => Some(value.as_u64()?),
    };
    Ok(ApiKeySpec {
        id,
        user,
        role,
        tenant,
        claims,
        tables,
        indexes,
        created_at,
        expires_at,
    })
}

fn create_key_response(state: &AdminState, body: &[u8], actor: &str) -> (String, String) {
    let spec = match parse_create_key_spec(body) {
        Ok(spec) => spec,
        Err(message) => {
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /keys",
                false,
                format!("create API key failed: {message}"),
            );
            return json_field_error(message);
        }
    };
    match state.api_keys.create(spec) {
        Ok(created) => {
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /keys",
                true,
                format!(
                    "created API key id={} user={} role={}",
                    created.id,
                    created.metadata.user,
                    created.metadata.role.as_str()
                ),
            );
            state
                .metrics
                .inc("pgwire_admin_api_keys_created_total", &[], 1);
            (
                "201 Created".to_string(),
                format!(
                    "{{\"id\":\"{}\",\"api_key\":\"{}\",\"metadata\":{}}}",
                    json_escape(&created.id),
                    json_escape(&created.api_key),
                    created.metadata.to_json()
                ),
            )
        }
        Err(ApiKeyError::Malformed(message)) => {
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /keys",
                false,
                format!("create API key failed: {message}"),
            );
            json_field_error(message)
        }
        Err(ApiKeyError::Duplicate(id)) => {
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /keys",
                false,
                format!("create API key failed: duplicate id {id}"),
            );
            (
                "409 Conflict".to_string(),
                format!("{{\"error\":\"key id already exists\",\"id\":\"{}\"}}", json_escape(&id)),
            )
        }
        Err(err) => {
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /keys",
                false,
                format!("create API key failed: {err}"),
            );
            (
                "500 Internal Server Error".to_string(),
                format!("{{\"error\":\"{}\"}}", json_escape(&err.to_string())),
            )
        }
    }
}

struct BackupCreateRequest {
    incremental: Option<bool>,
    async_requested: Option<bool>,
}

fn parse_backup_create_request(body: &[u8]) -> Result<BackupCreateRequest, String> {
    let text = std::str::from_utf8(body).map_err(|_| "request body is not UTF-8".to_string())?;
    if text.trim().is_empty() {
        return Ok(BackupCreateRequest {
            incremental: None,
            async_requested: None,
        });
    }
    let value = parse_json(text)?;
    let obj = value.as_object()?;
    if let Some(unknown) = obj
        .keys()
        .find(|key| !matches!(key.as_str(), "incremental" | "async"))
    {
        return Err(format!("unknown field {unknown}"));
    }
    let incremental = match obj.get("incremental") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Bool(flag)) => Some(*flag),
        Some(_) => return Err("field incremental must be a boolean".to_string()),
    };
    let async_requested = match obj.get("async") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Bool(flag)) => Some(*flag),
        Some(_) => return Err("field async must be a boolean".to_string()),
    };
    Ok(BackupCreateRequest {
        incremental,
        async_requested,
    })
}

fn backup_kind_str(kind: axion_backup::BackupKind) -> &'static str {
    match kind {
        axion_backup::BackupKind::Full => "full",
        axion_backup::BackupKind::Incremental => "incremental",
    }
}

fn manifest_json(manifest: &axion_backup::BackupManifest) -> String {
    let parent_id = match manifest.parent_id {
        Some(id) => id.to_string(),
        None => "null".to_string(),
    };
    let encrypted = manifest.files.iter().any(|entry| entry.encrypted);
    format!(
        "{{\"backup_id\":{},\"kind\":\"{}\",\"parent_id\":{},\"chain_id\":{},\"checkpoint_lsn\":{},\"backup_lsn\":{},\"wal_generation\":{},\"created_at_tick\":{},\"files\":{},\"encrypted\":{}}}",
        manifest.backup_id,
        backup_kind_str(manifest.kind),
        parent_id,
        manifest.chain_id,
        manifest.checkpoint_lsn,
        manifest.backup_lsn,
        manifest.wal_generation,
        manifest.created_at_tick,
        manifest.files.len(),
        encrypted
    )
}

fn online_backup_error_response(
    state: &AdminState,
    err: OnlineBackupError,
    action: &str,
    record_failure_metric: bool,
    actor: &str,
) -> (String, String) {
    let status = match err {
        OnlineBackupError::NotConfigured => "400 Bad Request",
        OnlineBackupError::ActiveTransaction => "409 Conflict",
        OnlineBackupError::InvalidRequest(_) => "400 Bad Request",
        OnlineBackupError::JobNotFound(_) => "404 Not Found",
        OnlineBackupError::JobNotCancellable(_) => "409 Conflict",
        OnlineBackupError::Engine(_) | OnlineBackupError::Backup(_) => {
            "500 Internal Server Error"
        }
    };
    if record_failure_metric {
        state.metrics.inc("pgwire_online_backup_failures_total", &[], 1);
    }
    let message = err.to_string();
    state.audit.record(
        actor,
        PgRole::Admin,
        action,
        false,
        format!("online backup failed: {message}"),
    );
    (
        status.to_string(),
        format!("{{\"error\":\"{}\"}}", json_escape(&message)),
    )
}

fn create_backup_response(state: &AdminState, body: &[u8], actor: &str) -> (String, String) {
    let Some(hook) = &state.online_backup else {
        return (
            "400 Bad Request".to_string(),
            "{\"error\":\"online backup is not configured\"}".to_string(),
        );
    };
    let request = match parse_backup_create_request(body) {
        Ok(request) => request,
        Err(message) => return json_field_error(message),
    };
    let async_requested = request.async_requested.unwrap_or_else(|| hook.async_default());
    if async_requested {
        return match hook.submit(request.incremental, actor) {
            Ok(job) => ("202 Accepted".to_string(), job.to_json()),
            Err(err) => online_backup_error_response(state, err, "POST /backups", true, actor),
        };
    }
    match hook.create(request.incremental) {
        Ok(summary) => {
            state.metrics.inc("pgwire_online_backups_total", &[], 1);
            state.metrics.inc(
                "pgwire_online_backups_by_kind_total",
                &[("kind", summary.kind_str())],
                1,
            );
            state.audit.record(
                actor,
                PgRole::Admin,
                "POST /backups",
                true,
                format!(
                    "created {} online backup {} checkpoint_lsn={} backup_lsn={} files={} blobs_written={} blobs_reused={}",
                    summary.kind_str(),
                    summary.backup_id,
                    summary.checkpoint_lsn,
                    summary.backup_lsn,
                    summary.files,
                    summary.blobs_written,
                    summary.blobs_reused
                ),
            );
            ("201 Created".to_string(), summary.to_json())
        }
        Err(err) => online_backup_error_response(state, err, "POST /backups", true, actor),
    }
}

fn list_backups_response(state: &AdminState) -> (String, String) {
    let Some(hook) = &state.online_backup else {
        return (
            "404 Not Found".to_string(),
            "{\"error\":\"online backup is not configured\"}".to_string(),
        );
    };
    match hook.list() {
        Ok(manifests) => {
            let mut out = String::from("{\"backups\":[");
            for (idx, manifest) in manifests.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&manifest_json(manifest));
            }
            out.push_str("]}");
            ("200 OK".to_string(), out)
        }
        Err(err) => {
            let message = err.to_string();
            (
                "500 Internal Server Error".to_string(),
                format!("{{\"error\":\"{}\"}}", json_escape(&message)),
            )
        }
    }
}

fn list_backup_jobs_response(state: &AdminState) -> (String, String) {
    let Some(hook) = &state.online_backup else {
        return (
            "404 Not Found".to_string(),
            "{\"error\":\"online backup is not configured\"}".to_string(),
        );
    };
    let jobs = hook.jobs();
    let mut out = String::from("{\"jobs\":[");
    for (idx, job) in jobs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&job.to_json());
    }
    out.push_str("]}");
    ("200 OK".to_string(), out)
}

fn backup_job_response(state: &AdminState, id: u64, actor: &str) -> (String, String) {
    let Some(hook) = &state.online_backup else {
        return (
            "404 Not Found".to_string(),
            "{\"error\":\"online backup is not configured\"}".to_string(),
        );
    };
    match hook.job(id) {
        Some(job) => ("200 OK".to_string(), job.to_json()),
        None => online_backup_error_response(
            state,
            OnlineBackupError::JobNotFound(id),
            "GET /backups/jobs",
            false,
            actor,
        ),
    }
}

fn cancel_backup_job_response(state: &AdminState, id: u64, actor: &str) -> (String, String) {
    let Some(hook) = &state.online_backup else {
        return (
            "400 Bad Request".to_string(),
            "{\"error\":\"online backup is not configured\"}".to_string(),
        );
    };
    match hook.cancel(id, actor) {
        Ok(job) => ("200 OK".to_string(), job.to_json()),
        Err(err) => online_backup_error_response(
            state,
            err,
            "POST /backups/jobs/cancel",
            false,
            actor,
        ),
    }
}

fn status_code(status: &str) -> &str {
    status.split(' ').next().unwrap_or("000")
}

struct AdminReply<'a, S: Write> {
    stream: &'a mut S,
    metrics: &'a Metrics,
    route: &'static str,
}

impl<S: Write> AdminReply<'_, S> {
    fn send(&mut self, status: &str, content_type: &str, body: &str) {
        self.metrics.inc(
            "pgwire_admin_requests_total",
            &[("route", self.route), ("status", status_code(status))],
            1,
        );
        respond(self.stream, status, content_type, body);
    }
}

fn admin_route_label(method: &str, path: &str) -> &'static str {
    match (method, path) {
        ("GET", "/health") => "GET /health",
        ("GET", "/metrics") => "GET /metrics",
        ("GET", "/metrics/prometheus") => "GET /metrics/prometheus",
        ("GET", "/audit") => "GET /audit",
        ("GET", "/config") => "GET /config",
        ("GET", "/keys") => "GET /keys",
        ("POST", "/keys") => "POST /keys",
        ("GET", "/backups") => "GET /backups",
        ("POST", "/backups") => "POST /backups",
        ("GET", "/backups/jobs") => "GET /backups/jobs",
        ("GET", "/quotas") => "GET /quotas",
        ("GET", "/qos") => "GET /qos",
        ("POST", "/qos/cancel-all") => "POST /qos/cancel-all",
        ("POST", "/quotas/reset") => "POST /quotas/reset",
        ("POST", p) if p.starts_with("/backups/jobs/") && p.ends_with("/cancel") => {
            "POST /backups/jobs/{id}/cancel"
        }
        ("GET", p) if p.starts_with("/backups/jobs/") => "GET /backups/jobs/{id}",
        ("POST", p) if p.starts_with("/qos/cancel/") => "POST /qos/cancel/{id}",
        ("POST", p) if p.starts_with("/qos/clear/") => "POST /qos/clear/{id}",
        ("POST", p) if p.starts_with("/keys/") && p.ends_with("/revoke") => {
            "POST /keys/{id}/revoke"
        }
        ("POST", p) if p.starts_with("/quotas/") && p.ends_with("/reset") => {
            "POST /quotas/{subject}/reset"
        }
        _ => "unknown",
    }
}

fn required_admin_scope(method: &str, path: &str) -> Option<AdminScopes> {
    match (method, path) {
        ("GET", "/metrics" | "/metrics/prometheus" | "/audit" | "/config" | "/keys" | "/quotas"
        | "/qos" | "/backups" | "/backups/jobs") => Some(AdminScopes::READ),
        ("GET", p) if p.starts_with("/backups/jobs/") => Some(AdminScopes::READ),
        ("POST", "/keys") => Some(AdminScopes::KEYS),
        ("POST", p) if p.starts_with("/keys/") && p.ends_with("/revoke") => {
            Some(AdminScopes::KEYS)
        }
        ("POST", "/quotas/reset") => Some(AdminScopes::OPS),
        ("POST", p) if p.starts_with("/quotas/") && p.ends_with("/reset") => {
            Some(AdminScopes::OPS)
        }
        ("POST", "/qos/cancel-all") => Some(AdminScopes::OPS),
        ("POST", p) if p.starts_with("/qos/cancel/") || p.starts_with("/qos/clear/") => {
            Some(AdminScopes::OPS)
        }
        ("POST", "/backups") => Some(AdminScopes::BACKUP),
        ("POST", p) if p.starts_with("/backups/jobs/") && p.ends_with("/cancel") => {
            Some(AdminScopes::BACKUP)
        }
        _ => None,
    }
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn handle_connection<S: Read + Write>(
    mut stream: &mut S,
    state: Arc<AdminState>,
    peer_key: &str,
) {
    let (text, body) = match read_request(&mut stream) {
        Ok(request) => request,
        Err((status, body)) => {
            let mut reply = AdminReply {
                stream: &mut stream,
                metrics: &state.metrics,
                route: "invalid",
            };
            reply.send(status, "application/json", body);
            return;
        }
    };
    let mut lines = text.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("");
    if method.is_empty()
        || !raw_path.starts_with('/')
        || !version.starts_with("HTTP/1.")
        || parts.next().is_some()
    {
        let mut reply = AdminReply {
            stream: &mut stream,
            metrics: &state.metrics,
            route: "invalid",
        };
        reply.send(
            "400 Bad Request",
            "application/json",
            "{\"error\":\"bad request\"}",
        );
        return;
    }
    let (path, _query) = raw_path.split_once('?').unwrap_or((raw_path, ""));
    let route = admin_route_label(method, path);
    let authorization = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.trim().eq_ignore_ascii_case("authorization") {
            Some(value.trim().to_string())
        } else {
            None
        }
    });

    let mut reply = AdminReply {
        stream: &mut stream,
        metrics: &state.metrics,
        route,
    };
    let mut actor = "admin".to_string();
    if path != "/health" {
        let (legacy_token, scoped_tokens) = state.current_admin_auth();
        if legacy_token.is_some() || !scoped_tokens.is_empty() {
            let now = unix_now_secs();
            if let Some(retry_after) = state.auth_limiter.retry_after(peer_key, now) {
                state.audit.record(
                    "admin:unauthenticated",
                    PgRole::Admin,
                    route,
                    false,
                    format!("too many failed admin authentication attempts; retry after {retry_after}s"),
                );
                reply.send(
                    "429 Too Many Requests",
                    "application/json",
                    &format!(
                        "{{\"error\":\"too many failed authentication attempts\",\"retry_after\":{retry_after}}}"
                    ),
                );
                return;
            }
            let Some(identity) = match_admin_token(
                legacy_token.as_deref(),
                &scoped_tokens,
                authorization.as_deref(),
            ) else {
                let _ = state.auth_limiter.record_failure(peer_key, now);
                state.audit.record(
                    "admin:unauthenticated",
                    PgRole::Admin,
                    route,
                    false,
                    "unauthorized: missing or invalid admin bearer token",
                );
                reply.send(
                    "401 Unauthorized",
                    "application/json",
                    "{\"error\":\"unauthorized\"}",
                );
                return;
            };
            state.auth_limiter.record_success(peer_key);
            if let Some(required) = required_admin_scope(method, path) {
                if !identity.scopes.contains(required) {
                    state.audit.record(
                        &identity.audit_user(),
                        PgRole::Admin,
                        route,
                        false,
                        format!(
                            "forbidden: requires admin scope {}",
                            required.labels()
                        ),
                    );
                    reply.send(
                        "403 Forbidden",
                        "application/json",
                        "{\"error\":\"forbidden\"}",
                    );
                    return;
                }
            }
            actor = identity.audit_user();
        }
    }

    match (method, path) {
        ("GET", "/health") => reply.send(
            "200 OK",
            "application/json",
            "{\"status\":\"ok\"}",
        ),
        ("GET", "/metrics") => {
            let body = state.metrics.to_json();
            reply.send("200 OK", "application/json", &body);
        }
        ("GET", "/metrics/prometheus") => {
            let body = state.metrics.to_prometheus();
            reply.send("200 OK", "text/plain; version=0.0.4", &body);
        }
        ("GET", "/audit") => {
            let body = state.audit.to_json();
            reply.send("200 OK", "application/json", &body);
        }
        ("GET", "/config") => {
            let current = state
                .shared_config
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let auth_method = match current.authenticator.as_ref().map(|a| a.method()) {
                Some(method) => format!("\"{}\"", json_escape(method)),
                None => "null".to_string(),
            };
            let online_backup_jobs_file = current
                .online_backup
                .as_ref()
                .and_then(|backup| backup.jobs_file.as_ref())
                .is_some()
                || current.online_backup_jobs_file.is_some();
            let online_backup_jobs = state
                .online_backup
                .as_ref()
                .map(|hook| hook.jobs().len())
                .unwrap_or(0);
            let max_pending_queries = current
                .max_pending_queries
                .unwrap_or(crate::DEFAULT_MAX_PENDING_QUERIES);
            let audit_max_entries = current
                .audit_max_entries
                .map_or("null".to_string(), |max| max.to_string());
            let body = format!(
                "{{\"auth_required\":{},\"tls_enabled\":{},\"require_tls\":{},\"row_policy_users\":{},\"tenant_policy_count\":{},\"api_key_count\":{},\"admin_auth_required\":{},\"jwt_enabled\":{},\"authenticator\":{},\"audit_dirty\":{},\"quotas_dirty\":{},\"metrics_dirty\":{},\"online_backup_configured\":{},\"online_backup_jobs_file_configured\":{},\"online_backup_jobs\":{},\"max_pending_queries\":{},\"query_queue_depth\":{},\"audit_max_entries\":{},\"audit_entries\":{},\"audit_entries_evicted\":{}}}",
                current.auth_required(),
                current.tls.is_some(),
                current.require_tls,
                state.row_policy_users,
                state.tenant_policy_count,
                state.api_keys.len(),
                current.admin_token.is_some() || !current.admin_tokens.is_empty(),
                state.jwt_enabled,
                auth_method,
                state.audit.is_dirty(),
                state.quotas.is_dirty(),
                state.metrics.is_dirty(),
                state.online_backup.is_some(),
                online_backup_jobs_file,
                online_backup_jobs,
                max_pending_queries,
                state.metrics.get("pgwire_query_queue_depth", &[]),
                audit_max_entries,
                state.audit.len(),
                state.audit.evicted()
            );
            reply.send("200 OK", "application/json", &body);
        }
        ("GET", "/keys") => {
            let body = state.api_keys.to_json();
            reply.send("200 OK", "application/json", &body);
        }
        ("POST", "/keys") => {
            let (status, body) = create_key_response(&state, &body, &actor);
            reply.send(&status, "application/json", &body);
        }
        ("GET", "/backups") => {
            let (status, body) = list_backups_response(&state);
            reply.send(&status, "application/json", &body);
        }
        ("POST", "/backups") => {
            let (status, body) = create_backup_response(&state, &body, &actor);
            reply.send(&status, "application/json", &body);
        }
        ("GET", "/backups/jobs") => {
            let (status, body) = list_backup_jobs_response(&state);
            reply.send(&status, "application/json", &body);
        }
        ("GET", "/quotas") => {
            let body = state.quotas.to_json();
            reply.send("200 OK", "application/json", &body);
        }
        ("GET", "/qos") => {
            let body = state.qos.to_json();
            reply.send("200 OK", "application/json", &body);
        }
        ("POST", "/qos/cancel-all") => {
            let cancelled = state.qos.cancel_all_sessions();
            state.audit.record(
                &actor,
                PgRole::Admin,
                "POST /qos/cancel-all",
                true,
                format!("cancelled {cancelled} QoS sessions"),
            );
            let body = format!("{{\"cancelled\":{cancelled}}}");
            reply.send("200 OK", "application/json", &body);
        }
        ("POST", "/quotas/reset") => {
            state.quotas.reset_all();
            state.audit.record(
                &actor,
                PgRole::Admin,
                "POST /quotas/reset",
                true,
                "reset all quotas",
            );
            reply.send(
                "200 OK",
                "application/json",
                "{\"reset\":\"all\"}",
            );
        }
        ("POST", "/keys/reset") | ("POST", "/quotas") => reply.send(
            "405 Method Not Allowed",
            "application/json",
            "{\"error\":\"method not allowed\"}",
        ),
        _ => {
            if let Some(rest) = path.strip_prefix("/backups/jobs/") {
                if let Some(id_encoded) = rest.strip_suffix("/cancel") {
                    if method != "POST" {
                        reply.send(
                            "405 Method Not Allowed",
                            "application/json",
                            "{\"error\":\"method not allowed\"}",
                        );
                        return;
                    }
                    let Ok(id) = id_encoded.parse::<u64>() else {
                        reply.send(
                            "400 Bad Request",
                            "application/json",
                            "{\"error\":\"invalid backup job id\"}",
                        );
                        return;
                    };
                    let (status, body) = cancel_backup_job_response(&state, id, &actor);
                    reply.send(&status, "application/json", &body);
                    return;
                }
                if method != "GET" {
                    reply.send(
                        "405 Method Not Allowed",
                        "application/json",
                        "{\"error\":\"method not allowed\"}",
                    );
                    return;
                }
                let Ok(id) = rest.parse::<u64>() else {
                    reply.send(
                        "400 Bad Request",
                        "application/json",
                        "{\"error\":\"invalid backup job id\"}",
                    );
                    return;
                };
                let (status, body) = backup_job_response(&state, id, &actor);
                reply.send(&status, "application/json", &body);
                return;
            }
            if let Some(id_encoded) = path.strip_prefix("/qos/cancel/") {
                if method != "POST" {
                    reply.send(
                        "405 Method Not Allowed",
                        "application/json",
                        "{\"error\":\"method not allowed\"}",
                    );
                    return;
                }
                let Ok(id) = url_decode(id_encoded).parse::<u64>() else {
                    reply.send(
                        "400 Bad Request",
                        "application/json",
                        "{\"error\":\"invalid session id\"}",
                    );
                    return;
                };
                if state.qos.cancel_session(id) {
                    state.audit.record(
                        &actor,
                        PgRole::Admin,
                        "POST /qos/cancel/{id}",
                        true,
                        format!("cancelled QoS session id={id}"),
                    );
                    let body = format!("{{\"cancelled\":true,\"session_id\":{id}}}");
                    reply.send("200 OK", "application/json", &body);
                } else {
                    state.audit.record(
                        &actor,
                        PgRole::Admin,
                        "POST /qos/cancel/{id}",
                        false,
                        format!("cancel QoS session failed: id={id} not found"),
                    );
                    reply.send(
                        "404 Not Found",
                        "application/json",
                        "{\"error\":\"session not found\"}",
                    );
                }
                return;
            }
            if let Some(id_encoded) = path.strip_prefix("/qos/clear/") {
                if method != "POST" {
                    reply.send(
                        "405 Method Not Allowed",
                        "application/json",
                        "{\"error\":\"method not allowed\"}",
                    );
                    return;
                }
                let Ok(id) = url_decode(id_encoded).parse::<u64>() else {
                    reply.send(
                        "400 Bad Request",
                        "application/json",
                        "{\"error\":\"invalid session id\"}",
                    );
                    return;
                };
                if state.qos.clear_session_cancel(id) {
                    state.audit.record(
                        &actor,
                        PgRole::Admin,
                        "POST /qos/clear/{id}",
                        true,
                        format!("cleared QoS cancel for session id={id}"),
                    );
                    let body = format!("{{\"cleared\":true,\"session_id\":{id}}}");
                    reply.send("200 OK", "application/json", &body);
                } else {
                    state.audit.record(
                        &actor,
                        PgRole::Admin,
                        "POST /qos/clear/{id}",
                        false,
                        format!("clear QoS cancel failed: id={id} not found"),
                    );
                    reply.send(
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
                        reply.send(
                            "405 Method Not Allowed",
                            "application/json",
                            "{\"error\":\"method not allowed\"}",
                        );
                    } else if id.is_empty() || id.contains('/') {
                        reply.send(
                            "400 Bad Request",
                            "application/json",
                            "{\"error\":\"invalid key id\"}",
                        );
                    } else {
                        match state.api_keys.revoke_checked(&id) {
                            Ok(true) => {
                                state.audit.record(
                                    &actor,
                                    PgRole::Admin,
                                    "POST /keys/{id}/revoke",
                                    true,
                                    format!("revoked API key id={id}"),
                                );
                                let body = format!(
                                    "{{\"revoked\":true,\"id\":\"{}\"}}",
                                    json_escape(&id)
                                );
                                reply.send("200 OK", "application/json", &body);
                            }
                            Ok(false) => {
                                state.audit.record(
                                    &actor,
                                    PgRole::Admin,
                                    "POST /keys/{id}/revoke",
                                    false,
                                    format!("revoke API key failed: id={id} not found"),
                                );
                                reply.send(
                                    "404 Not Found",
                                    "application/json",
                                    "{\"error\":\"key not found\"}",
                                );
                            }
                            Err(err) => {
                                state.audit.record(
                                    &actor,
                                    PgRole::Admin,
                                    "POST /keys/{id}/revoke",
                                    false,
                                    format!("revoke API key failed: {err}"),
                                );
                                let body = format!(
                                    "{{\"error\":\"{}\"}}",
                                    json_escape(&err.to_string())
                                );
                                reply.send(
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
                        reply.send(
                            "405 Method Not Allowed",
                            "application/json",
                            "{\"error\":\"method not allowed\"}",
                        );
                        return;
                    }
                    let subject = url_decode(subject_encoded);
                    if subject.is_empty() {
                        reply.send(
                            "400 Bad Request",
                            "application/json",
                            "{\"error\":\"missing subject\"}",
                        );
                        return;
                    }
                    let existed = state.quotas.reset(&subject);
                    state.audit.record(
                        &actor,
                        PgRole::Admin,
                        "POST /quotas/{subject}/reset",
                        true,
                        format!("reset quotas for subject {subject} existed={existed}"),
                    );
                    let body = format!(
                        "{{\"reset\":\"{}\",\"existed\":{}}}",
                        json_escape(&subject),
                        existed
                    );
                    reply.send("200 OK", "application/json", &body);
                    return;
                }
            }
            if matches!(
                path,
                "/health"
                    | "/metrics"
                    | "/metrics/prometheus"
                    | "/audit"
                    | "/config"
                    | "/keys"
                    | "/backups"
                    | "/backups/jobs"
                    | "/quotas"
                    | "/qos"
            ) {
                reply.send(
                    "405 Method Not Allowed",
                    "application/json",
                    "{\"error\":\"method not allowed\"}",
                );
            } else {
                reply.send(
                    "404 Not Found",
                    "application/json",
                    "{\"error\":\"not found\"}",
                );
            }
        }
    }
}

fn respond<S: Write>(stream: &mut S, status: &str, content_type: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; frame-ancestors 'none'\r\n\r\n{body}",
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

fn serve_admin_stream(stream: TcpStream, state: Arc<AdminState>) {
    let _ = stream.set_read_timeout(Some(ADMIN_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(ADMIN_IO_TIMEOUT));
    let peer_key = stream
        .peer_addr()
        .map(|addr| addr.ip().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    if let Some(tls_config) = state.current_admin_tls() {
        let Ok(conn) = rustls::ServerConnection::new(tls_config) else {
            return;
        };
        let mut tls_stream = rustls::StreamOwned::new(conn, stream);
        handle_connection(&mut tls_stream, state, &peer_key);
        tls_stream.conn.send_close_notify();
        let _ = tls_stream.flush();
    } else {
        let mut stream = stream;
        handle_connection(&mut stream, state, &peer_key);
    }
}

/// Spawns a background admin HTTP server bound at `addr` (port 0 picks an ephemeral port).
/// Each connection is single-request, bounded by timeouts and a fixed concurrency cap.
/// Connections are wrapped with rustls when `PgServerConfig::admin_tls` is configured.
pub fn spawn_admin_http_server(addr: &str, state: AdminState) -> io::Result<AdminHttpServer> {
    spawn_admin_http_server_impl(addr, state, None)
}

/// Like `spawn_admin_http_server`, but stops accepting when the shared `shutdown` flag is set.
pub fn spawn_admin_http_server_with_shutdown(
    addr: &str,
    state: AdminState,
    shutdown: Arc<AtomicBool>,
) -> io::Result<AdminHttpServer> {
    spawn_admin_http_server_impl(addr, state, Some(shutdown))
}

fn spawn_admin_http_server_impl(
    addr: &str,
    state: AdminState,
    shutdown: Option<Arc<AtomicBool>>,
) -> io::Result<AdminHttpServer> {
    let listener = TcpListener::bind(addr)?;
    let local_addr = listener.local_addr()?;
    if shutdown.is_some() {
        listener.set_nonblocking(true)?;
    }
    let state = Arc::new(state);
    thread::spawn(move || {
        let active = Arc::new(AtomicUsize::new(0));
        let is_stopped = || {
            shutdown
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
        };
        loop {
            if is_stopped() {
                break;
            }
            let mut stream = match listener.accept() {
                Ok((stream, _)) => stream,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(_) => {
                    if is_stopped() {
                        break;
                    }
                    continue;
                }
            };
            if is_stopped() {
                break;
            }
            if active.fetch_add(1, Ordering::SeqCst) >= MAX_ADMIN_CONNECTIONS {
                active.fetch_sub(1, Ordering::SeqCst);
                if state.current_admin_tls().is_some() {
                    continue;
                }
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
                serve_admin_stream(stream, state);
            });
        }
    });
    Ok(AdminHttpServer { addr: local_addr })
}
