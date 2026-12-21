//! Lightweight structured metrics (counters/gauges with labels) and deterministic JSON output.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;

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

/// Thread-safe deterministic metrics registry. Samples are always emitted in sorted
/// `(name, labels)` order so snapshots and JSON are reproducible.
#[derive(Debug, Default)]
pub struct Metrics {
    inner: Mutex<BTreeMap<MetricKey, MetricValue>>,
}

fn label_map(labels: &[(&str, &str)]) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    fn key(name: &str, labels: &[(&str, &str)]) -> MetricKey {
        MetricKey {
            name: name.to_string(),
            labels: label_map(labels),
        }
    }

    pub fn inc(&self, name: &str, labels: &[(&str, &str)], delta: u64) {
        let key = Self::key(name, labels);
        let mut map = self.lock();
        let entry = map.entry(key).or_insert(MetricValue {
            kind: MetricKind::Counter,
            value: 0,
        });
        debug_assert_eq!(entry.kind, MetricKind::Counter);
        entry.value = entry.value.saturating_add(delta);
    }

    pub fn set(&self, name: &str, labels: &[(&str, &str)], value: u64) {
        let key = Self::key(name, labels);
        let mut map = self.lock();
        let entry = map.entry(key).or_insert(MetricValue {
            kind: MetricKind::Gauge,
            value,
        });
        debug_assert_eq!(entry.kind, MetricKind::Gauge);
        entry.kind = MetricKind::Gauge;
        entry.value = value;
    }

    pub fn get(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let key = Self::key(name, labels);
        self.lock().get(&key).map_or(0, |v| v.value)
    }

    pub fn snapshot(&self) -> Vec<MetricSample> {
        self.lock()
            .iter()
            .map(|(key, value)| MetricSample {
                name: key.name.clone(),
                kind: value.kind,
                labels: key.labels.clone(),
                value: value.value,
            })
            .collect()
    }

    /// Serializes all metrics as deterministic JSON:
    /// `{"metrics":[{"name":"...","kind":"counter","labels":{...},"value":N},...]}`.
    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"metrics\":[");
        for (idx, sample) in self.snapshot().into_iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"name\":\"");
            json_escape_into(&mut out, &sample.name);
            out.push_str("\",\"kind\":\"");
            out.push_str(sample.kind.as_str());
            out.push_str("\",\"labels\":{");
            for (label_idx, (key, value)) in sample.labels.iter().enumerate() {
                if label_idx > 0 {
                    out.push(',');
                }
                out.push('"');
                json_escape_into(&mut out, key);
                out.push_str("\":\"");
                json_escape_into(&mut out, value);
                out.push('"');
            }
            let _ = write!(out, "}},\"value\":{}}}", sample.value);
        }
        out.push_str("]}");
        out
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<MetricKey, MetricValue>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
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
    fn test_metrics_json_escapes_labels() {
        let metrics = Metrics::new();
        metrics.inc("odd\",name", &[("k\n", "v\\\"")], 1);
        let json = metrics.to_json();
        assert!(json.contains("odd\\\",name"));
        assert!(json.contains("k\\n"));
        assert!(json.contains("v\\\\\\\""));
    }
}
