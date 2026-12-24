//! External CDC sources: tailed JSONL/NDJSON files and HTTP cursor polling.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Duration;

use axion_hal::Environment;
use axion_schema::{SchemaError, TableEngine};

use crate::error::ConnectorError;
use crate::http::{http_request_with_retry, HttpEndpoint, HttpResponse, RetryPolicy, RetryTrace};
use crate::mapping::{apply_record, parse_source_record, ApplyOutcome, SourceMapping};
use crate::state::SourceCheckpoint;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestOptions {
    /// If true, stop at the first malformed record (saving progress before it) instead of skipping.
    pub strict: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordError {
    /// 1-based record/line index within the current poll.
    pub line: u64,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IngestReport {
    pub applied: usize,
    pub duplicates: usize,
    pub malformed: usize,
    pub errors: Vec<RecordError>,
    pub outcomes: Vec<ApplyOutcome>,
    /// Resume token stored after this poll.
    pub token: String,
    /// Last per-record `cursor`/`token` field observed during this poll (HTTP sources).
    pub cursor_hint: Option<String>,
}

pub trait ChangeSource {
    fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError>;
}

fn is_record_error(err: &ConnectorError) -> bool {
    match err {
        ConnectorError::Json(_)
        | ConnectorError::Mapping(_)
        | ConnectorError::MalformedRecord { .. } => true,
        ConnectorError::Schema(SchemaError::Io(_)) => false,
        ConnectorError::Schema(_) => true,
        _ => false,
    }
}

fn process_record_line<E: Environment>(
    engine: &mut TableEngine<E>,
    mapping: &SourceMapping,
    checkpoint: &mut SourceCheckpoint,
    report: &mut IngestReport,
    line_no: u64,
    line: &str,
    strict: bool,
) -> Result<(), ConnectorError> {
    let record = match parse_source_record(line) {
        Ok(record) => record,
        Err(err) => return handle_record_error(err, line_no, report, strict),
    };
    process_source_record(
        engine, mapping, checkpoint, report, line_no, &record, strict,
    )
}

pub(crate) fn process_source_record<E: Environment>(
    engine: &mut TableEngine<E>,
    mapping: &SourceMapping,
    checkpoint: &mut SourceCheckpoint,
    report: &mut IngestReport,
    line_no: u64,
    record: &crate::mapping::SourceRecord,
    strict: bool,
) -> Result<(), ConnectorError> {
    if let Some(cursor) = &record.cursor {
        report.cursor_hint = Some(cursor.clone());
    }
    if let Some(id) = &record.id {
        if checkpoint.seen.contains(id) {
            report.duplicates += 1;
            return Ok(());
        }
    }
    match apply_record(engine, mapping, record) {
        Ok(outcome) => {
            if let Some(id) = &record.id {
                checkpoint.mark_seen(id);
            }
            report.applied += 1;
            report.outcomes.push(outcome);
            Ok(())
        }
        Err(err) => handle_record_error(err, line_no, report, strict),
    }
}

pub(crate) fn handle_record_error(
    err: ConnectorError,
    line_no: u64,
    report: &mut IngestReport,
    strict: bool,
) -> Result<(), ConnectorError> {
    if !is_record_error(&err) {
        return Err(err);
    }
    if strict {
        return Err(ConnectorError::MalformedRecord {
            line: line_no,
            message: err.to_string(),
        });
    }
    report.malformed += 1;
    report.errors.push(RecordError {
        line: line_no,
        message: err.to_string(),
    });
    Ok(())
}

fn offset_token(offset: u64) -> String {
    format!("offset:{offset}")
}

fn parse_offset_token(token: &str) -> Result<u64, ConnectorError> {
    if token.is_empty() {
        return Ok(0);
    }
    let raw = token
        .strip_prefix("offset:")
        .ok_or_else(|| ConnectorError::Config(format!("invalid JSONL resume token \"{token}\"")))?;
    raw.parse::<u64>()
        .map_err(|_| ConnectorError::Config(format!("invalid JSONL resume token \"{token}\"")))
}

/// Tails one append-only NDJSON file. Only complete newline-terminated records are consumed;
/// a trailing partial line stays unconsumed until the writer finishes it. Truncation/rotation
/// (file shorter than the saved offset) restarts at offset 0 while retaining the dedupe set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonlSource {
    pub path: PathBuf,
}

impl JsonlSource {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn tail<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll(engine, mapping, checkpoint_path, &IngestOptions::default())
    }
}

impl ChangeSource for JsonlSource {
    fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        let mut checkpoint = match SourceCheckpoint::load(checkpoint_path)? {
            Some(checkpoint) => checkpoint,
            None => SourceCheckpoint::new(offset_token(0)),
        };
        let mut offset = parse_offset_token(&checkpoint.token)?;
        let metadata = fs::metadata(&self.path)?;
        let len = metadata.len();
        if offset > len {
            // File was truncated or rotated; restart from the beginning.
            offset = 0;
            checkpoint.token = offset_token(0);
        }
        let mut bytes = Vec::new();
        if offset < len {
            let mut file = File::open(&self.path)?;
            file.seek(SeekFrom::Start(offset))?;
            file.read_to_end(&mut bytes)?;
        }
        let mut report = IngestReport::default();
        let mut cursor = 0usize;
        let mut line_no: u64 = 0;
        while let Some(rel_nl) = bytes[cursor..].iter().position(|&b| b == b'\n') {
            let nl = cursor + rel_nl;
            let raw_line = &bytes[cursor..nl];
            let line_start_offset = offset;
            let consumed = (rel_nl + 1) as u64;
            line_no += 1;
            let line = std::str::from_utf8(raw_line)
                .map_err(|_| ConnectorError::malformed(line_no, "line is not valid UTF-8"));
            let line_text = match line {
                Ok(text) => text.trim_end_matches('\r'),
                Err(err) => {
                    if options.strict {
                        checkpoint.save(checkpoint_path)?;
                        return Err(err);
                    }
                    report.malformed += 1;
                    report.errors.push(RecordError {
                        line: line_no,
                        message: err.to_string(),
                    });
                    offset += consumed;
                    checkpoint.token = offset_token(offset);
                    cursor = nl + 1;
                    continue;
                }
            };
            if line_text.trim().is_empty() {
                offset += consumed;
                checkpoint.token = offset_token(offset);
                cursor = nl + 1;
                continue;
            }
            if let Err(err) = process_record_line(
                engine,
                mapping,
                &mut checkpoint,
                &mut report,
                line_no,
                line_text,
                options.strict,
            ) {
                // Preserve progress before the failing line in strict mode.
                checkpoint.token = offset_token(line_start_offset);
                let _ = checkpoint.save(checkpoint_path);
                return Err(err);
            }
            let _ = report.cursor_hint.take();
            offset += consumed;
            checkpoint.token = offset_token(offset);
            cursor = nl + 1;
        }
        // Any trailing partial line is left for the next poll.
        checkpoint.save(checkpoint_path)?;
        report.token = checkpoint.token;
        Ok(report)
    }
}

/// Polls an HTTP endpoint returning NDJSON records. The current resume token is sent in the
/// `X-Axion-Cursor` request header; the server may advance it with `X-Axion-Next-Cursor` on the
/// response or with a per-record `cursor`/`token` field. A 204/304 response means no new events.
#[derive(Debug, Clone)]
pub struct HttpPollSource {
    pub endpoint: HttpEndpoint,
    pub headers: Vec<(String, String)>,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub sleep_enabled: bool,
    last_trace: RetryTrace,
}

impl HttpPollSource {
    pub fn new(endpoint: HttpEndpoint) -> Self {
        Self {
            endpoint,
            headers: Vec::new(),
            timeout: Duration::from_secs(5),
            retry: RetryPolicy::default(),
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

    pub fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }

    fn poll_impl<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        let mut checkpoint = match SourceCheckpoint::load(checkpoint_path)? {
            Some(checkpoint) => checkpoint,
            None => SourceCheckpoint::new(String::new()),
        };
        let mut headers = self.headers.clone();
        if !checkpoint.token.is_empty() {
            headers.push(("X-Axion-Cursor".to_string(), checkpoint.token.clone()));
        }
        let (result, trace) = http_request_with_retry(
            &self.endpoint,
            "GET",
            &headers,
            None,
            self.timeout,
            &self.retry,
            self.sleep_enabled,
        );
        self.last_trace = trace;
        let response: HttpResponse = result?;
        let mut report = IngestReport::default();
        if response.status == 204 || response.status == 304 {
            report.token = checkpoint.token;
            return Ok(report);
        }
        if !(200..=299).contains(&response.status) {
            return Err(ConnectorError::HttpStatus {
                status: response.status,
                body: String::from_utf8_lossy(&response.body).into_owned(),
            });
        }
        let body = std::str::from_utf8(&response.body)
            .map_err(|_| ConnectorError::Protocol("HTTP body is not UTF-8 NDJSON".to_string()))?;
        let mut line_no = 0u64;
        for line in body.lines() {
            let line = line.trim_end_matches('\r');
            if line.trim().is_empty() {
                continue;
            }
            line_no += 1;
            if let Err(err) = process_record_line(
                engine,
                mapping,
                &mut checkpoint,
                &mut report,
                line_no,
                line,
                options.strict,
            ) {
                let _ = checkpoint.save(checkpoint_path);
                return Err(err);
            }
            if let Some(cursor) = report.cursor_hint.take() {
                checkpoint.token = cursor;
            }
        }
        if let Some(next) = response
            .headers
            .get("x-axion-next-cursor")
            .or_else(|| response.headers.get("x-axion-cursor"))
        {
            if !next.is_empty() {
                checkpoint.token = next.clone();
            }
        }
        checkpoint.save(checkpoint_path)?;
        report.token = checkpoint.token;
        report.cursor_hint = None;
        Ok(report)
    }
}

impl ChangeSource for HttpPollSource {
    fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }
}
