//! Durable sinks and checkpointed at-least-once delivery dispatcher.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use axion_hal::{Environment, IoError};
use axion_schema::{ChangeEvent, ChangeSink, SchemaError, TableEngine};

use crate::error::ConnectorError;
use crate::http::{http_request_with_retry, HttpEndpoint, HttpResponse, RetryPolicy, RetryTrace};
use crate::json::{json_to_string, parse_json, JsonValue};
use crate::state::{atomic_write, load_cursor, save_cursor};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RotatingJsonlSinkConfig {
    pub dir: PathBuf,
    pub prefix: String,
    /// Rotate before a file would exceed this many bytes (0 = unlimited).
    pub max_bytes: u64,
    /// Rotate before a file would exceed this many events (0 = unlimited).
    pub max_events_per_file: u64,
}

impl RotatingJsonlSinkConfig {
    pub fn new(dir: impl Into<PathBuf>, prefix: impl Into<String>) -> Self {
        Self {
            dir: dir.into(),
            prefix: prefix.into(),
            max_bytes: 0,
            max_events_per_file: 0,
        }
    }

    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    pub fn with_max_events(mut self, max_events: u64) -> Self {
        self.max_events_per_file = max_events;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonlSinkState {
    pub segment: u64,
    pub bytes: u64,
    pub events: u64,
}

fn sink_state_path(config: &RotatingJsonlSinkConfig) -> PathBuf {
    config.dir.join(format!("{}.state", config.prefix))
}

fn segment_path(config: &RotatingJsonlSinkConfig, segment: u64) -> PathBuf {
    config
        .dir
        .join(format!("{}-{segment:06}.jsonl", config.prefix))
}

fn load_sink_state(path: &Path) -> Result<Option<JsonlSinkState>, ConnectorError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let text = String::from_utf8(bytes)
        .map_err(|_| ConnectorError::Config("JSONL sink state is not UTF-8".to_string()))?;
    let value = parse_json(&text)?;
    let obj = value
        .as_object()
        .ok_or_else(|| ConnectorError::Config("JSONL sink state must be an object".into()))?;
    let get_u64 = |key: &str| -> Result<u64, ConnectorError> {
        match obj.get(key) {
            Some(JsonValue::Int(v)) if *v >= 0 => Ok(*v as u64),
            _ => Err(ConnectorError::Config(format!(
                "JSONL sink state missing non-negative {key}"
            ))),
        }
    };
    Ok(Some(JsonlSinkState {
        segment: get_u64("segment")?,
        bytes: get_u64("bytes")?,
        events: get_u64("events")?,
    }))
}

fn save_sink_state(
    config: &RotatingJsonlSinkConfig,
    state: &JsonlSinkState,
) -> Result<(), ConnectorError> {
    let mut obj = BTreeMap::new();
    obj.insert(
        "bytes".to_string(),
        JsonValue::Int(state.bytes.min(i64::MAX as u64) as i64),
    );
    obj.insert(
        "events".to_string(),
        JsonValue::Int(state.events.min(i64::MAX as u64) as i64),
    );
    obj.insert(
        "segment".to_string(),
        JsonValue::Int(state.segment.min(i64::MAX as u64) as i64),
    );
    let mut text = json_to_string(&JsonValue::Object(obj));
    text.push('\n');
    atomic_write(&sink_state_path(config), text.as_bytes())
}

fn scan_last_segment(config: &RotatingJsonlSinkConfig) -> Result<u64, ConnectorError> {
    let mut max_segment: Option<u64> = None;
    let entries = match fs::read_dir(&config.dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    };
    let prefix = format!("{}-", config.prefix);
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(rest) = name.strip_prefix(&prefix) {
            if let Some(num) = rest.strip_suffix(".jsonl") {
                if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
                    if let Ok(segment) = num.parse::<u64>() {
                        max_segment = Some(max_segment.map_or(segment, |m| m.max(segment)));
                    }
                }
            }
        }
    }
    Ok(max_segment.unwrap_or(0))
}

fn count_bytes_and_events(path: &Path) -> Result<(u64, u64), ConnectorError> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(err) => return Err(err.into()),
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let events = bytes.iter().filter(|&&b| b == b'\n').count() as u64;
    Ok((bytes.len() as u64, events))
}

/// Durable file JSONL sink with size/count rotation and segment state persistence.
pub struct RotatingJsonlSink {
    config: RotatingJsonlSinkConfig,
    state: JsonlSinkState,
    file: File,
}

impl RotatingJsonlSink {
    pub fn open(config: RotatingJsonlSinkConfig) -> Result<Self, ConnectorError> {
        if config.prefix.is_empty()
            || config.prefix.contains('/')
            || config.prefix.contains('\\')
            || config.prefix.contains("..")
        {
            return Err(ConnectorError::Config(
                "JSONL sink prefix must be a simple non-empty file name".to_string(),
            ));
        }
        fs::create_dir_all(&config.dir)?;
        let state_path = sink_state_path(&config);
        let segment = match load_sink_state(&state_path)? {
            Some(state) => state.segment,
            None => scan_last_segment(&config)?,
        };
        let path = segment_path(&config, segment);
        let file = open_append(&path)?;
        let (bytes, events) = count_bytes_and_events(&path)?;
        let state = JsonlSinkState {
            segment,
            bytes,
            events,
        };
        save_sink_state(&config, &state)?;
        Ok(Self {
            config,
            state,
            file,
        })
    }

    pub fn current_segment(&self) -> u64 {
        self.state.segment
    }

    pub fn current_path(&self) -> PathBuf {
        segment_path(&self.config, self.state.segment)
    }

    pub fn state(&self) -> &JsonlSinkState {
        &self.state
    }

    fn should_rotate(&self, line_bytes: u64) -> bool {
        if self.state.bytes == 0 && self.state.events == 0 {
            return false;
        }
        (self.config.max_bytes > 0
            && self.state.bytes.saturating_add(line_bytes) > self.config.max_bytes)
            || (self.config.max_events_per_file > 0
                && self.state.events >= self.config.max_events_per_file)
    }

    fn rotate(&mut self) -> Result<(), ConnectorError> {
        self.file.flush()?;
        self.file.sync_all()?;
        self.state.segment += 1;
        let path = segment_path(&self.config, self.state.segment);
        let file = open_append(&path)?;
        let (bytes, events) = count_bytes_and_events(&path)?;
        self.state.bytes = bytes;
        self.state.events = events;
        self.file = file;
        save_sink_state(&self.config, &self.state)
    }

    pub fn emit_connector(&mut self, events: &[ChangeEvent]) -> Result<(), ConnectorError> {
        if events.is_empty() {
            return Ok(());
        }
        for event in events {
            let mut line = event.to_json();
            line.push('\n');
            let line_len = line.len() as u64;
            if self.should_rotate(line_len) {
                self.rotate()?;
            }
            self.file.write_all(line.as_bytes())?;
            self.state.bytes = self.state.bytes.saturating_add(line_len);
            self.state.events = self.state.events.saturating_add(1);
        }
        self.file.flush()?;
        self.file.sync_all()?;
        save_sink_state(&self.config, &self.state)
    }
}

fn open_append(path: &Path) -> Result<File, ConnectorError> {
    Ok(OpenOptions::new().create(true).append(true).open(path)?)
}

impl ChangeSink for RotatingJsonlSink {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError> {
        self.emit_connector(events)
            .map_err(|err| SchemaError::Io(IoError::Other(err.to_string())))
    }
}

/// Posts each emitted batch as a JSON array to an HTTP webhook with deterministic retries.
pub struct WebhookSink {
    endpoint: HttpEndpoint,
    headers: Vec<(String, String)>,
    retry: RetryPolicy,
    timeout: Duration,
    sleep_enabled: bool,
    last_trace: RetryTrace,
}

impl WebhookSink {
    pub fn new(endpoint: HttpEndpoint) -> Self {
        Self {
            endpoint,
            headers: Vec::new(),
            retry: RetryPolicy::default(),
            timeout: Duration::from_secs(5),
            sleep_enabled: false,
            last_trace: RetryTrace::default(),
        }
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_sleep(mut self, sleep_enabled: bool) -> Self {
        self.sleep_enabled = sleep_enabled;
        self
    }

    pub fn last_trace(&self) -> &RetryTrace {
        &self.last_trace
    }

    pub fn send_events(&mut self, events: &[ChangeEvent]) -> Result<(), ConnectorError> {
        if events.is_empty() {
            return Ok(());
        }
        let mut body = String::from("[");
        for (i, event) in events.iter().enumerate() {
            if i > 0 {
                body.push(',');
            }
            body.push_str(&event.to_json());
        }
        body.push(']');
        let mut headers = vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("X-Axion-Event-Count".to_string(), events.len().to_string()),
        ];
        headers.extend(self.headers.iter().cloned());
        let (result, trace) = http_request_with_retry(
            &self.endpoint,
            "POST",
            &headers,
            Some(body.as_bytes()),
            self.timeout,
            &self.retry,
            self.sleep_enabled,
        );
        self.last_trace = trace;
        let response: HttpResponse = result?;
        if (200..=299).contains(&response.status) {
            Ok(())
        } else {
            Err(ConnectorError::HttpStatus {
                status: response.status,
                body: String::from_utf8_lossy(&response.body).into_owned(),
            })
        }
    }
}

impl ChangeSink for WebhookSink {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError> {
        self.send_events(events)
            .map_err(|err| SchemaError::Io(IoError::Other(err.to_string())))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchReport {
    pub cursor_before: Option<u64>,
    pub cursor_after: u64,
    pub delivered: usize,
    pub latest_cursor: u64,
    pub has_more: bool,
}

/// Delivers CDC batches to any `ChangeSink` and persists the engine cursor only after the sink
/// acknowledges the batch, giving at-least-once delivery across crashes/retries.
#[derive(Debug, Clone)]
pub struct SinkDispatcher {
    checkpoint_path: PathBuf,
    table: Option<String>,
    cursor: Option<u64>,
    limit: Option<usize>,
}

impl SinkDispatcher {
    pub fn open(
        checkpoint_path: impl Into<PathBuf>,
        table: Option<&str>,
    ) -> Result<Self, ConnectorError> {
        let checkpoint_path = checkpoint_path.into();
        let cursor = load_cursor(&checkpoint_path)?;
        Ok(Self {
            checkpoint_path,
            table: table.map(str::to_string),
            cursor,
            limit: None,
        })
    }

    /// Opens a dispatcher filtered by an existing durable changefeed definition.
    pub fn for_changefeed<E: Environment>(
        engine: &TableEngine<E>,
        checkpoint_path: impl Into<PathBuf>,
        feed_name: &str,
    ) -> Result<Self, ConnectorError> {
        let feed = engine
            .get_changefeed(feed_name)?
            .ok_or_else(|| SchemaError::ChangefeedNotFound(feed_name.to_string()))?;
        Self::open(checkpoint_path, feed.table.as_deref())
    }

    pub fn cursor(&self) -> Option<u64> {
        self.cursor
    }

    pub fn table(&self) -> Option<&str> {
        self.table.as_deref()
    }

    pub fn set_limit(&mut self, limit: Option<usize>) {
        self.limit = limit;
    }

    pub fn checkpoint_path(&self) -> &Path {
        &self.checkpoint_path
    }

    pub fn run_once<E: Environment, S: ChangeSink>(
        &mut self,
        engine: &TableEngine<E>,
        sink: &mut S,
    ) -> Result<DispatchReport, ConnectorError> {
        let cursor_before = self.cursor;
        let batch =
            engine.deliver_changes(sink, self.table.as_deref(), cursor_before, self.limit)?;
        let cursor_after = batch.next_cursor;
        if cursor_before != Some(cursor_after) || !self.checkpoint_path.exists() {
            save_cursor(&self.checkpoint_path, cursor_after)?;
        }
        self.cursor = Some(cursor_after);
        Ok(DispatchReport {
            cursor_before,
            cursor_after,
            delivered: batch.events.len(),
            latest_cursor: batch.latest_cursor,
            has_more: batch.has_more,
        })
    }

    pub fn run_pending<E: Environment, S: ChangeSink>(
        &mut self,
        engine: &TableEngine<E>,
        sink: &mut S,
        max_batches: usize,
    ) -> Result<Vec<DispatchReport>, ConnectorError> {
        let mut reports = Vec::new();
        for _ in 0..max_batches {
            let report = self.run_once(engine, sink)?;
            let stop = !report.has_more || report.delivered == 0;
            reports.push(report);
            if stop {
                break;
            }
        }
        Ok(reports)
    }
}
