//! Lightweight structured metrics (counters/gauges with labels) and deterministic JSON output.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use axion_hal::{Environment, IoError, IoResult, StorageFile};

mod json;

pub mod http;
pub mod qos;
pub mod quota;
pub use http::{spawn_metrics_http_server, MetricsHttpServer};
pub use qos::{
    timeout_exceeded, CancellationToken, QosError, QosLease, QosLimits, QosRegistry, ServiceClass,
};
pub use quota::{
    QuotaExceeded, QuotaLimits, QuotaRegistry, QuotaResource, QuotaSnapshot, QuotaUsage,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MetricKind {
    Counter,
    Gauge,
}

impl MetricKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MetricKey {
    pub name: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MetricValue {
    kind: MetricKind,
    value: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricSample {
    pub name: String,
    pub kind: MetricKind,
    pub labels: BTreeMap<String, String>,
    pub value: u64,
}

type LabelPairs = Vec<(String, String)>;

#[derive(Debug, Default)]
struct MetricsState {
    samples: BTreeMap<String, Vec<(LabelPairs, MetricValue)>>,
    revision: u64,
    dirty: bool,
}

/// Thread-safe deterministic metrics registry. Samples are always emitted in sorted
/// `(name, labels)` order so snapshots and JSON are reproducible.
#[derive(Debug, Default)]
pub struct Metrics {
    inner: Mutex<MetricsState>,
}

fn labels_match(stored: &LabelPairs, labels: &[(&str, &str)]) -> bool {
    stored.len() == labels.len()
        && labels
            .iter()
            .all(|(key, value)| stored.iter().any(|(k, v)| k == key && v == value))
}

fn labels_owned(labels: &[(&str, &str)]) -> LabelPairs {
    let mut out: LabelPairs = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn label_map(labels: &LabelPairs) -> BTreeMap<String, String> {
    labels.iter().cloned().collect()
}

fn sorted_entries(samples: &[(LabelPairs, MetricValue)]) -> Vec<&(LabelPairs, MetricValue)> {
    let mut sorted: Vec<_> = samples.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    sorted
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    fn sample_map_mut<'a>(
        state: &'a mut MetricsState,
        name: &str,
    ) -> &'a mut Vec<(LabelPairs, MetricValue)> {
        if !state.samples.contains_key(name) {
            state.samples.insert(name.to_string(), Vec::new());
        }
        state.samples.get_mut(name).unwrap()
    }

    fn inc_locked(state: &mut MetricsState, name: &str, labels: &[(&str, &str)], delta: u64) {
        let samples = Self::sample_map_mut(state, name);
        let existing = match samples
            .iter_mut()
            .find(|(stored, _)| labels_match(stored, labels))
        {
            Some((_, slot)) => {
                debug_assert_eq!(slot.kind, MetricKind::Counter);
                slot.value = slot.value.saturating_add(delta);
                true
            }
            None => {
                samples.push((
                    labels_owned(labels),
                    MetricValue {
                        kind: MetricKind::Counter,
                        value: delta,
                    },
                ));
                false
            }
        };
        if !existing || delta > 0 {
            mark_dirty(state);
        }
    }

    pub fn inc(&self, name: &str, labels: &[(&str, &str)], delta: u64) {
        let mut state = self.lock();
        Self::inc_locked(&mut state, name, labels, delta);
    }

    /// Applies multiple counter increments under a single registry lock.
    pub fn inc_many(&self, updates: &[(&str, &[(&str, &str)], u64)]) {
        if updates.is_empty() {
            return;
        }
        let mut state = self.lock();
        for (name, labels, delta) in updates {
            Self::inc_locked(&mut state, name, labels, *delta);
        }
    }

    pub fn set(&self, name: &str, labels: &[(&str, &str)], value: u64) {
        let mut state = self.lock();
        let samples = Self::sample_map_mut(&mut state, name);
        let changed = match samples
            .iter_mut()
            .find(|(stored, _)| labels_match(stored, labels))
        {
            Some((_, slot)) => {
                let previous = *slot;
                slot.kind = MetricKind::Gauge;
                slot.value = value;
                previous.kind != MetricKind::Gauge || previous.value != value
            }
            None => {
                samples.push((
                    labels_owned(labels),
                    MetricValue {
                        kind: MetricKind::Gauge,
                        value,
                    },
                ));
                true
            }
        };
        if changed {
            mark_dirty(&mut state);
        }
    }

    pub fn get(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let state = self.lock();
        state
            .samples
            .get(name)
            .and_then(|samples| {
                samples
                    .iter()
                    .find(|(stored, _)| labels_match(stored, labels))
                    .map(|(_, value)| value.value)
            })
            .unwrap_or(0)
    }

    pub fn snapshot(&self) -> Vec<MetricSample> {
        let state = self.lock();
        let mut out = Vec::new();
        for (name, samples) in &state.samples {
            for (labels, value) in sorted_entries(samples) {
                out.push(MetricSample {
                    name: name.clone(),
                    kind: value.kind,
                    labels: label_map(labels),
                    value: value.value,
                });
            }
        }
        out
    }

    /// True when counters/gauges changed since the last successful persistence/load.
    pub fn is_dirty(&self) -> bool {
        self.lock().dirty
    }

    fn clear_dirty_if_unchanged(&self, revision: u64) {
        let mut state = self.lock();
        if state.revision == revision {
            state.dirty = false;
        }
    }

    /// Serializes all metrics as deterministic JSON:
    /// `{"metrics":[{"name":"...","kind":"counter","labels":{...},"value":N},...]}`.
    pub fn to_json(&self) -> String {
        render_json(&self.lock())
    }

    /// Prometheus text exposition format (deterministic sorted order).
    pub fn to_prometheus(&self) -> String {
        let mut out = String::new();
        for sample in self.snapshot() {
            let _ = write!(out, "{}{{", sample.name);
            for (idx, (key, value)) in sample.labels.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                let _ = write!(
                    out,
                    "{}=\"{}\"",
                    key,
                    value
                        .replace('\\', "\\\\")
                        .replace('"', "\\\"")
                        .replace('\n', "\\n")
                );
            }
            let _ = writeln!(out, "}} {}", sample.value);
        }
        out
    }

    /// Persists a JSON snapshot atomically through the HAL `Environment`.
    pub fn persist_json<E: Environment>(&self, env: &mut E, path: &str) -> IoResult<()> {
        let (bytes, revision) = {
            let state = self.lock();
            (render_json(&state), state.revision)
        };
        let tmp = format!("{path}.tmp");
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes.as_bytes())?;
            file.sync_all()?;
        }
        env.rename_file(&tmp, path)?;
        self.clear_dirty_if_unchanged(revision);
        Ok(())
    }

    /// Loads a persisted JSON snapshot's counters/gauges back into this registry.
    pub fn load_json<E: Environment>(&self, env: &mut E, path: &str) -> IoResult<usize> {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len_usize = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("metrics snapshot too large".to_string()))?;
        let mut bytes = vec![0u8; len_usize];
        if len_usize > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| IoError::InvalidInput("metrics snapshot is not UTF-8".to_string()))?;
        self.load_json_str(text)
    }

    /// Atomically persists a JSON snapshot to an OS file.
    pub fn persist_json_file(&self, path: &Path) -> io::Result<()> {
        let (bytes, revision) = {
            let state = self.lock();
            (render_json(&state), state.revision)
        };
        write_atomic_file(path, bytes.as_bytes())?;
        self.clear_dirty_if_unchanged(revision);
        Ok(())
    }

    /// Loads a persisted JSON snapshot from an OS file into this registry.
    pub fn load_json_file(&self, path: &Path) -> io::Result<usize> {
        let bytes = fs::read(path)?;
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "metrics snapshot is not UTF-8"))?;
        self.load_json_str(text)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
    }

    /// Parses and merges a canonical metrics JSON snapshot into this registry.
    pub fn load_json_str(&self, text: &str) -> IoResult<usize> {
        // Minimal parser for our own canonical JSON structure.
        let mut pos = 0usize;
        let bytes = text.as_bytes();
        fn skip_ws(bytes: &[u8], pos: &mut usize) {
            while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
                *pos += 1;
            }
        }
        fn parse_string(bytes: &[u8], pos: &mut usize) -> IoResult<String> {
            if bytes.get(*pos) != Some(&b'"') {
                return Err(IoError::InvalidInput("expected JSON string".to_string()));
            }
            *pos += 1;
            let mut out = String::new();
            while *pos < bytes.len() {
                let b = bytes[*pos];
                *pos += 1;
                match b {
                    b'"' => return Ok(out),
                    b'\\' => {
                        let esc = *bytes
                            .get(*pos)
                            .ok_or_else(|| IoError::InvalidInput("truncated escape".to_string()))?;
                        *pos += 1;
                        match esc {
                            b'"' => out.push('"'),
                            b'\\' => out.push('\\'),
                            b'n' => out.push('\n'),
                            b'r' => out.push('\r'),
                            b't' => out.push('\t'),
                            other => {
                                return Err(IoError::InvalidInput(format!(
                                    "unsupported JSON escape \\{}",
                                    other as char
                                )))
                            }
                        }
                    }
                    other => out.push(other as char),
                }
            }
            Err(IoError::InvalidInput(
                "unterminated JSON string".to_string(),
            ))
        }
        fn parse_u64(bytes: &[u8], pos: &mut usize) -> IoResult<u64> {
            let start = *pos;
            while *pos < bytes.len() && bytes[*pos].is_ascii_digit() {
                *pos += 1;
            }
            if start == *pos {
                return Err(IoError::InvalidInput("expected JSON number".to_string()));
            }
            std::str::from_utf8(&bytes[start..*pos])
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| IoError::InvalidInput("invalid JSON number".to_string()))
        }
        fn expect_lit(bytes: &[u8], pos: &mut usize, lit: &[u8]) -> IoResult<()> {
            if bytes.get(*pos..*pos + lit.len()) == Some(lit) {
                *pos += lit.len();
                Ok(())
            } else {
                Err(IoError::InvalidInput("unexpected JSON token".to_string()))
            }
        }

        skip_ws(bytes, &mut pos);
        expect_lit(bytes, &mut pos, b"{\"metrics\":[")?;
        skip_ws(bytes, &mut pos);
        let mut loaded = 0usize;
        if bytes.get(pos) != Some(&b']') {
            loop {
                skip_ws(bytes, &mut pos);
                expect_lit(bytes, &mut pos, b"{\"name\":")?;
                let name = parse_string(bytes, &mut pos)?;
                expect_lit(bytes, &mut pos, b",\"kind\":")?;
                let kind = parse_string(bytes, &mut pos)?;
                expect_lit(bytes, &mut pos, b",\"labels\":{")?;
                let mut labels: Vec<(String, String)> = Vec::new();
                skip_ws(bytes, &mut pos);
                if bytes.get(pos) != Some(&b'}') {
                    loop {
                        skip_ws(bytes, &mut pos);
                        let key = parse_string(bytes, &mut pos)?;
                        expect_lit(bytes, &mut pos, b":")?;
                        let value = parse_string(bytes, &mut pos)?;
                        labels.push((key, value));
                        skip_ws(bytes, &mut pos);
                        if bytes.get(pos) == Some(&b',') {
                            pos += 1;
                        } else {
                            break;
                        }
                    }
                }
                expect_lit(bytes, &mut pos, b"},\"value\":")?;
                let value = parse_u64(bytes, &mut pos)?;
                expect_lit(bytes, &mut pos, b"}")?;
                let label_refs: Vec<(&str, &str)> = labels
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                match kind.as_str() {
                    "counter" => self.inc(&name, &label_refs, value),
                    "gauge" => self.set(&name, &label_refs, value),
                    other => {
                        return Err(IoError::InvalidInput(format!(
                            "unknown metric kind {other}"
                        )))
                    }
                }
                loaded += 1;
                skip_ws(bytes, &mut pos);
                if bytes.get(pos) == Some(&b',') {
                    pos += 1;
                    continue;
                }
                break;
            }
        }
        expect_lit(bytes, &mut pos, b"]}")?;
        let mut state = self.lock();
        state.dirty = false;
        state.revision = state.revision.wrapping_add(1);
        Ok(loaded)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MetricsState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn mark_dirty(state: &mut MetricsState) {
    state.revision = state.revision.wrapping_add(1);
    state.dirty = true;
}

fn render_json(state: &MetricsState) -> String {
    let mut out = String::from("{\"metrics\":[");
    let mut idx = 0usize;
    for (name, samples) in &state.samples {
        for (labels, value) in sorted_entries(samples) {
            if idx > 0 {
                out.push(',');
            }
            idx += 1;
            out.push_str("{\"name\":\"");
            json_escape_into(&mut out, name);
            out.push_str("\",\"kind\":\"");
            out.push_str(value.kind.as_str());
            out.push_str("\",\"labels\":{");
            for (label_idx, (label_key, label_value)) in labels.iter().enumerate() {
                if label_idx > 0 {
                    out.push(',');
                }
                out.push('"');
                json_escape_into(&mut out, label_key);
                out.push_str("\":\"");
                json_escape_into(&mut out, label_value);
                out.push('"');
            }
            let _ = write!(out, "}},\"value\":{}}}", value.value);
        }
    }
    out.push_str("]}");
    out
}

static ATOMIC_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Writes `bytes` atomically (temp file + fsync + rename + parent fsync best effort).
pub(crate) fn write_atomic_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
    .parent()
    .filter(|p| !p.as_os_str().is_empty())
    .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let file_name = path
    .file_name()
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"))?
    .to_string_lossy();
    let tmp = parent.join(format!(
    ".{}.tmp.{}.{}",
    file_name,
    std::process::id(),
    ATOMIC_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let result = (|| -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)?;
    if let Ok(dir) = fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
    })();
    if result.is_err() {
    let _ = fs::remove_file(&tmp);
    }
    result
}

fn json_escape_into(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_counter_gauge_and_sorted_json() {
        let metrics = Metrics::new();
        metrics.inc("queries_total", &[("role", "reader")], 2);
        metrics.inc("queries_total", &[("role", "admin")], 1);
        metrics.set("active_connections", &[], 3);
        metrics.inc("queries_total", &[("role", "admin")], 4);

        assert_eq!(metrics.get("queries_total", &[("role", "admin")]), 5);
        assert_eq!(metrics.get("queries_total", &[]), 0);
        assert_eq!(metrics.snapshot().len(), 3);

        let json = metrics.to_json();
        let expected = "{\"metrics\":[{\"name\":\"active_connections\",\"kind\":\"gauge\",\"labels\":{},\"value\":3},{\"name\":\"queries_total\",\"kind\":\"counter\",\"labels\":{\"role\":\"admin\"},\"value\":5},{\"name\":\"queries_total\",\"kind\":\"counter\",\"labels\":{\"role\":\"reader\"},\"value\":2}]}";
        assert_eq!(json, expected);
    }

    #[test]
    fn test_metrics_inc_many_matches_individual_increments() {
        let a = Metrics::new();
        a.inc("q", &[], 1);
        a.inc("q", &[("class", "normal")], 1);
        a.inc("q", &[], 2);
        a.set("active", &[], 5);
        let b = Metrics::new();
        b.inc_many(&[
            ("q", &[], 1),
            ("q", &[("class", "normal")], 1),
            ("q", &[], 2),
        ]);
        b.set("active", &[], 5);
        assert_eq!(a.to_json(), b.to_json());
        assert_eq!(b.get("q", &[]), 3);
        assert!(b.is_dirty());
        b.inc_many(&[]);
        assert_eq!(a.snapshot(), b.snapshot());
    }

    #[test]
    fn test_metrics_json_escapes_labels() {
        let metrics = Metrics::new();
        metrics.inc("odd\",name", &[("k\n", "v\\\"")], 1);
        let json = metrics.to_json();
        assert!(json.contains("odd\\\",name"));
        assert!(json.contains("k\\n"));
        assert!(json.contains("v\\\\\\\""));
    }
    #[test]
    fn labels_match_across_order_and_snapshot_is_sorted() {
        let m = Metrics::new();
        m.inc("requests_total", &[("class", "high"), ("zone", "b")], 2);
        m.inc("requests_total", &[("zone", "b"), ("class", "high")], 3);
        m.inc("requests_total", &[], 1);
        m.set("queue_depth", &[], 7);
        assert_eq!(m.get("requests_total", &[("class", "high"), ("zone", "b")]), 5);
        assert_eq!(m.get("requests_total", &[]), 1);
        assert_eq!(m.get("queue_depth", &[]), 7);
        let snap = m.snapshot();
        assert_eq!(snap.len(), 3);
        assert_eq!(snap[0].name, "queue_depth");
        assert_eq!(snap[1].name, "requests_total");
        assert!(snap[1].labels.is_empty());
        assert_eq!(snap[2].labels.get("class").map(String::as_str), Some("high"));
        let json1 = m.to_json();
        m.inc("requests_total", &[("zone", "b"), ("class", "high")], 1);
        let snap2 = m.snapshot();
        assert_eq!(snap2[2].value, 6);
        assert!(json1.contains("\"name\":\"requests_total\""));
    }

}
