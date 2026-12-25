//! PostgreSQL `COPY` statement parsing and text/CSV row codec.

use axion_schema::types::{format_date, format_timestamp, parse_date, parse_timestamp};
use axion_schema::{ColumnType, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
    Text,
    Csv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDirection {
    ToStdout,
    FromStdin,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyTarget {
    Table(String),
    Query(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyCommand {
    pub direction: CopyDirection,
    pub target: CopyTarget,
    pub columns: Option<Vec<String>>,
    pub format: CopyFormat,
    pub header: bool,
}

struct CopyParser<'a> {
    sql: &'a str,
    pos: usize,
}

impl<'a> CopyParser<'a> {
    fn new(sql: &'a str) -> Self {
        Self { sql, pos: 0 }
    }

    fn bytes(&self) -> &'a [u8] {
        self.sql.as_bytes()
    }

    fn skip_ws_comments(&mut self) {
        let bytes = self.bytes();
        loop {
            while self.pos < bytes.len() && bytes[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }
            if self.pos + 1 < bytes.len()
                && bytes[self.pos] == b'-'
                && bytes[self.pos + 1] == b'-'
            {
                self.pos += 2;
                while self.pos < bytes.len() && bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }
            if self.pos + 1 < bytes.len()
                && bytes[self.pos] == b'/'
                && bytes[self.pos + 1] == b'*'
            {
                self.pos += 2;
                while self.pos + 1 < bytes.len()
                    && !(bytes[self.pos] == b'*' && bytes[self.pos + 1] == b'/')
                {
                    self.pos += 1;
                }
                self.pos = (self.pos + 2).min(bytes.len());
                continue;
            }
            break;
        }
    }

    fn peek_char(&mut self) -> Option<char> {
        self.skip_ws_comments();
        self.sql[self.pos..].chars().next()
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        self.skip_ws_comments();
        let rest = &self.sql[self.pos..];
        if rest.len() < kw.len() || !rest[..kw.len()].eq_ignore_ascii_case(kw) {
            return false;
        }
        if rest[kw.len()..]
            .chars()
            .next()
            .map(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
            .unwrap_or(false)
        {
            return false;
        }
        self.pos += kw.len();
        true
    }

    fn ident(&mut self) -> Result<String, String> {
        self.skip_ws_comments();
        let bytes = self.bytes();
        if self.pos >= bytes.len() {
            return Err("expected identifier, got end of input".to_string());
        }
        if bytes[self.pos] == b'"' {
            self.pos += 1;
            let mut name = String::new();
            while self.pos < bytes.len() {
                let b = bytes[self.pos];
                if b == b'"' {
                    if self.pos + 1 < bytes.len() && bytes[self.pos + 1] == b'"' {
                        name.push('"');
                        self.pos += 2;
                        continue;
                    }
                    self.pos += 1;
                    return Ok(name.to_ascii_lowercase());
                }
                let ch = self.sql[self.pos..].chars().next().unwrap();
                name.push(ch);
                self.pos += ch.len_utf8();
            }
            return Err("unterminated quoted identifier in COPY".to_string());
        }
        if !(bytes[self.pos].is_ascii_alphabetic() || bytes[self.pos] == b'_') {
            return Err(format!(
                "expected identifier in COPY, got '{}'",
                bytes[self.pos] as char
            ));
        }
        let start = self.pos;
        self.pos += 1;
        while self.pos < bytes.len()
            && (bytes[self.pos].is_ascii_alphanumeric()
                || bytes[self.pos] == b'_'
                || bytes[self.pos] == b'$')
        {
            self.pos += 1;
        }
        Ok(self.sql[start..self.pos].to_ascii_lowercase())
    }

    fn option_value(&mut self) -> Result<String, String> {
        self.skip_ws_comments();
        let bytes = self.bytes();
        if self.pos < bytes.len() && bytes[self.pos] == b'\'' {
            self.pos += 1;
            let mut value = String::new();
            while self.pos < bytes.len() {
                let ch = self.sql[self.pos..].chars().next().unwrap();
                self.pos += ch.len_utf8();
                if ch == '\'' {
                    if self.pos < bytes.len() && bytes[self.pos] == b'\'' {
                        value.push('\'');
                        self.pos += 1;
                    } else {
                        return Ok(value);
                    }
                } else {
                    value.push(ch);
                }
            }
            return Err("unterminated string in COPY option".to_string());
        }
        self.ident()
    }

    fn expect_char(&mut self, ch: char) -> Result<(), String> {
        if self.peek_char() == Some(ch) {
            self.pos += ch.len_utf8();
            Ok(())
        } else {
            Err(format!("expected '{ch}' in COPY statement"))
        }
    }

    fn read_parenthesized(&mut self) -> Result<String, String> {
        self.skip_ws_comments();
        let bytes = self.bytes();
        if self.pos >= bytes.len() || bytes[self.pos] != b'(' {
            return Err("expected '(' in COPY".to_string());
        }
        let start = self.pos + 1;
        let mut depth = 0usize;
        let mut i = self.pos;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\'' || b == b'"' {
                let quote = b;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        if i + 1 < bytes.len() && bytes[i + 1] == quote {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
                continue;
            }
            match b {
                b'(' => depth += 1,
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        self.pos = i + 1;
                        return Ok(self.sql[start..i].trim().to_string());
                    }
                }
                _ => {}
            }
            i += 1;
        }
        Err("unterminated parenthesized COPY query".to_string())
    }
}

fn parse_bool_option(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "on" | "1" | "yes" => Ok(true),
        "false" | "off" | "0" | "no" => Ok(false),
        other => Err(format!("invalid boolean COPY option value \"{other}\"")),
    }
}

/// Parses a simple-query `COPY ... TO STDOUT` or `COPY ... FROM STDIN` statement.
/// Returns `Ok(None)` when `sql` does not start with `COPY`.
pub fn parse_copy_statement(sql: &str) -> Result<Option<CopyCommand>, String> {
    let mut p = CopyParser::new(sql);
    if !p.eat_keyword("copy") {
        return Ok(None);
    }
    let (target, columns) = if p.peek_char() == Some('(') {
        let inner = p.read_parenthesized()?;
        if inner.is_empty() {
            return Err("COPY query is empty".to_string());
        }
        (CopyTarget::Query(inner), None)
    } else {
        let table = p.ident()?;
        let columns = if p.peek_char() == Some('(') {
            p.expect_char('(')?;
            let mut cols = Vec::new();
            loop {
                cols.push(p.ident()?);
                if p.peek_char() == Some(',') {
                    p.expect_char(',')?;
                    continue;
                }
                break;
            }
            p.expect_char(')')?;
            Some(cols)
        } else {
            None
        };
        (CopyTarget::Table(table), columns)
    };
    let direction = if p.eat_keyword("to") {
        CopyDirection::ToStdout
    } else if p.eat_keyword("from") {
        CopyDirection::FromStdin
    } else {
        return Err("expected TO or FROM in COPY statement".to_string());
    };
    let expected_stream = match direction {
        CopyDirection::ToStdout => "stdout",
        CopyDirection::FromStdin => "stdin",
    };
    if !p.eat_keyword(expected_stream) {
        return Err(format!(
            "expected {} after COPY ... {} (COPY to/from files is not supported)",
            expected_stream.to_ascii_uppercase(),
            if matches!(direction, CopyDirection::ToStdout) {
                "TO"
            } else {
                "FROM"
            }
        ));
    }
    if matches!(direction, CopyDirection::FromStdin) && matches!(target, CopyTarget::Query(_)) {
        return Err("COPY (query) FROM STDIN is not supported".to_string());
    }

    let mut format = CopyFormat::Text;
    let mut header = false;
    if p.eat_keyword("with") {
        if p.peek_char() != Some('(') {
            return Err("expected '(' after WITH in COPY options".to_string());
        }
        p.expect_char('(')?;
        if p.peek_char() != Some(')') {
            loop {
                let key = p.ident()?;
                match key.as_str() {
                    "format" => {
                        let value = p.option_value()?;
                        format = match value.to_ascii_lowercase().as_str() {
                            "text" => CopyFormat::Text,
                            "csv" => CopyFormat::Csv,
                            other => {
                                return Err(format!(
                                    "COPY format \"{other}\" is not supported (supported formats: text, csv)"
                                ))
                            }
                        };
                    }
                    "header" => {
                        let next = p.peek_char();
                        if next == Some(',') || next == Some(')') {
                            header = true;
                        } else {
                            let value = p.option_value()?;
                            header = parse_bool_option(&value)?;
                        }
                    }
                    other => {
                        return Err(format!(
                            "unsupported COPY option \"{other}\" (supported options: FORMAT, HEADER)"
                        ))
                    }
                }
                if p.peek_char() == Some(',') {
                    p.expect_char(',')?;
                    continue;
                }
                break;
            }
        }
        p.expect_char(')')?;
    }

    p.skip_ws_comments();
    while p.peek_char() == Some(';') {
        p.pos += 1;
        p.skip_ws_comments();
    }
    if p.sql[p.pos..].trim().is_empty() {
        Ok(Some(CopyCommand {
            direction,
            target,
            columns,
            format,
            header,
        }))
    } else {
        Err("COPY must be the only statement in the query".to_string())
    }
}

fn escape_copy_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\x0b' => out.push_str("\\v"),
            other => out.push(other),
        }
    }
    out
}

fn escape_csv_field(text: &str) -> String {
    let quote = text.is_empty()
        || text
            .chars()
            .any(|c| matches!(c, ',' | '"' | '\n' | '\r'));
    if !quote {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

/// Formats one `COPY` record (including trailing newline) in text or CSV format.
pub fn format_copy_record(fields: &[Option<String>], format: CopyFormat) -> Vec<u8> {
    let mut line = Vec::new();
    for (idx, field) in fields.iter().enumerate() {
        match format {
            CopyFormat::Text => {
                if idx > 0 {
                    line.push(b'\t');
                }
                match field {
                    None => line.extend_from_slice(b"\\N"),
                    Some(text) => line.extend_from_slice(escape_copy_text(text).as_bytes()),
                }
            }
            CopyFormat::Csv => {
                if idx > 0 {
                    line.push(b',');
                }
                if let Some(text) = field {
                    line.extend_from_slice(escape_csv_field(text).as_bytes());
                }
            }
        }
    }
    line.push(b'\n');
    line
}

/// Encodes a `COPY ... TO STDOUT` result into one chunk per header/row.
pub fn encode_copy_output(
    columns: &[(String, ColumnType)],
    rows: &[Vec<Value>],
    format: CopyFormat,
    header: bool,
) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    if header {
        let fields: Vec<Option<String>> = columns
            .iter()
            .map(|(name, _)| Some(name.clone()))
            .collect();
        chunks.push(format_copy_record(&fields, format));
    }
    for row in rows {
        let fields: Vec<Option<String>> = row.iter().map(Value::format_pg_text).collect();
        chunks.push(format_copy_record(&fields, format));
    }
    chunks
}

fn unescape_copy_text(field: &str) -> Result<String, String> {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return Err("trailing backslash in COPY text field".to_string());
        }
        match bytes[i] {
            b'b' => {
                out.push(0x08);
                i += 1;
            }
            b'f' => {
                out.push(0x0c);
                i += 1;
            }
            b'n' => {
                out.push(b'\n');
                i += 1;
            }
            b'r' => {
                out.push(b'\r');
                i += 1;
            }
            b't' => {
                out.push(b'\t');
                i += 1;
            }
            b'v' => {
                out.push(0x0b);
                i += 1;
            }
            b'\\' => {
                out.push(b'\\');
                i += 1;
            }
            b'0'..=b'7' => {
                let mut value = 0u32;
                let mut digits = 0;
                while i < bytes.len() && digits < 3 && (b'0'..=b'7').contains(&bytes[i]) {
                    value = value * 8 + u32::from(bytes[i] - b'0');
                    i += 1;
                    digits += 1;
                }
                if value > 255 {
                    return Err("octal escape out of range in COPY text field".to_string());
                }
                out.push(value as u8);
            }
            b'x' => {
                i += 1;
                let mut value = 0u32;
                let mut digits = 0;
                while i < bytes.len() && digits < 2 {
                    let digit = match bytes[i] {
                        b'0'..=b'9' => u32::from(bytes[i] - b'0'),
                        b'a'..=b'f' => u32::from(bytes[i] - b'a') + 10,
                        b'A'..=b'F' => u32::from(bytes[i] - b'A') + 10,
                        _ => break,
                    };
                    value = value * 16 + digit;
                    i += 1;
                    digits += 1;
                }
                if digits == 0 {
                    return Err("invalid hexadecimal escape in COPY text field".to_string());
                }
                out.push(value as u8);
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| "invalid UTF-8 in COPY text field".to_string())
}

fn parse_text_records(
    text: &str,
    header: bool,
    expected_cols: usize,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let mut lines: Vec<&str> = if text.is_empty() {
        Vec::new()
    } else {
        text.split('\n').collect()
    };
    if text.ends_with('\n') {
        lines.pop();
    }
    let mut records = Vec::new();
    for (line_idx, line) in lines.into_iter().enumerate() {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let raw_fields: Vec<&str> = line.split('\t').collect();
        if raw_fields.len() != expected_cols {
            return Err(format!(
                "COPY line {} has {} fields, expected {}",
                line_idx + 1,
                raw_fields.len(),
                expected_cols
            ));
        }
        if header && line_idx == 0 {
            continue;
        }
        let mut row = Vec::with_capacity(expected_cols);
        for field in raw_fields {
            if field == "\\N" {
                row.push(None);
            } else {
                row.push(Some(unescape_copy_text(field).map_err(|e| {
                    format!("COPY line {}: {e}", line_idx + 1)
                })?));
            }
        }
        records.push(row);
    }
    Ok(records)
}

fn parse_csv_records(
    text: &str,
    header: bool,
    expected_cols: usize,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let bytes = text.as_bytes();
    let mut records = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let mut fields = Vec::new();
        loop {
            let mut raw = Vec::new();
            let mut quoted = false;
            if i < bytes.len() && bytes[i] == b'"' {
                quoted = true;
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            raw.push(b'"');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    raw.push(bytes[i]);
                    i += 1;
                }
                if !closed {
                    return Err(format!(
                        "unterminated quoted CSV field on COPY line {}",
                        records.len() + 1
                    ));
                }
                if i < bytes.len() && !matches!(bytes[i], b',' | b'\n' | b'\r') {
                    return Err(format!(
                        "unexpected character '{}' after closing CSV quote on COPY line {}",
                        bytes[i] as char,
                        records.len() + 1
                    ));
                }
            } else {
                while i < bytes.len()
                    && !matches!(bytes[i], b',' | b'\n' | b'\r')
                {
                    if bytes[i] == b'"' {
                        return Err(format!(
                            "unexpected quote in unquoted CSV field on COPY line {}",
                            records.len() + 1
                        ));
                    }
                    raw.push(bytes[i]);
                    i += 1;
                }
            }
            let value = if !quoted && raw.is_empty() {
                None
            } else {
                Some(String::from_utf8(raw).map_err(|_| {
                    format!("invalid UTF-8 in COPY CSV line {}", records.len() + 1)
                })?)
            };
            fields.push(value);
            if i < bytes.len() && bytes[i] == b',' {
                i += 1;
                continue;
            }
            if i < bytes.len() {
                if bytes[i] == b'\r' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\n' {
                        i += 1;
                    }
                } else if bytes[i] == b'\n' {
                    i += 1;
                }
            }
            break;
        }
        records.push(fields);
    }
    if header && !records.is_empty() {
        records.remove(0);
    }
    for (idx, record) in records.iter().enumerate() {
        if record.len() != expected_cols {
            return Err(format!(
                "COPY row {} has {} fields, expected {}",
                idx + 1,
                record.len(),
                expected_cols
            ));
        }
    }
    Ok(records)
}

/// Parses `COPY ... FROM STDIN` payload bytes into nullable text fields.
pub fn parse_copy_input(
    data: &[u8],
    format: CopyFormat,
    header: bool,
    expected_cols: usize,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let text = std::str::from_utf8(data).map_err(|_| "COPY data is not valid UTF-8".to_string())?;
    match format {
        CopyFormat::Text => parse_text_records(text, header, expected_cols),
        CopyFormat::Csv => parse_csv_records(text, header, expected_cols),
    }
}

/// Converts one parsed COPY input field into a SQL literal for the target column type.
pub fn copy_field_literal(
    field: Option<&str>,
    col_type: ColumnType,
) -> Result<String, (String, String)> {
    let Some(text) = field else {
        return Ok("NULL".to_string());
    };
    let bad = |message: String| ("22P02".to_string(), message);
    match col_type {
        ColumnType::Int => text
            .trim()
            .parse::<i64>()
            .map(|v| v.to_string())
            .map_err(|_| bad(format!("invalid integer COPY value \"{text}\""))),
        ColumnType::Float => {
            let value = text
                .trim()
                .parse::<f64>()
                .map_err(|_| bad(format!("invalid float COPY value \"{text}\"")))?;
            if !value.is_finite() {
                return Err(bad(format!("non-finite float COPY value \"{text}\"")));
            }
            let mut rendered = value.to_string();
            if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
                rendered.push_str(".0");
            }
            Ok(rendered)
        }
        ColumnType::Bool => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "on" => Ok("true".to_string()),
            "f" | "false" | "0" | "no" | "off" => Ok("false".to_string()),
            _ => Err(bad(format!("invalid boolean COPY value \"{text}\""))),
        },
        ColumnType::Text => {
            if text.contains('\0') {
                return Err(bad("NUL byte in COPY text field".to_string()));
            }
            Ok(format!("'{}'", text.replace('\'', "''")))
        }
        ColumnType::Date => parse_date(text)
            .map(|d| format!("DATE '{}'", format_date(d)))
            .ok_or_else(|| bad(format!("invalid date COPY value \"{text}\""))),
        ColumnType::Timestamp => parse_timestamp(text)
            .map(|t| format!("TIMESTAMP '{}'", format_timestamp(t)))
            .ok_or_else(|| bad(format!("invalid timestamp COPY value \"{text}\""))),
        ColumnType::TimestampTz => axion_schema::parse_timestamptz(text)
            .map(|t| format!("TIMESTAMPTZ '{}'", axion_schema::format_timestamptz(t)))
            .ok_or_else(|| bad(format!("invalid timestamptz COPY value \"{text}\""))),
        ColumnType::Uuid => axion_schema::parse_uuid(text)
            .map(|u| format!("UUID '{}'", axion_schema::format_uuid(&u)))
            .ok_or_else(|| bad(format!("invalid uuid COPY value \"{text}\""))),
        ColumnType::Inet => axion_schema::parse_inet(text)
            .map(|addr| format!("INET '{}'", axion_schema::format_inet(&addr)))
            .ok_or_else(|| bad(format!("invalid inet COPY value \"{text}\""))),
        ColumnType::Array => axion_schema::parse_array_text(text)
            .map(|items| {
                let rendered = items
                    .into_iter()
                    .map(|item| {
                        if item.eq_ignore_ascii_case("null") {
                            "NULL".to_string()
                        } else {
                            format!("'{}'", item.replace('\'', "''"))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                format!("ARRAY[{rendered}]")
            })
            .ok_or_else(|| bad(format!("invalid array COPY value \"{text}\""))),
        ColumnType::Jsonb => {
            if text.contains('\0') {
                return Err(bad("NUL byte in COPY jsonb field".to_string()));
            }
            axion_json::parse(text)
                .map_err(|e| bad(format!("invalid jsonb COPY value: {e}")))?;
            Ok(format!("'{}'::jsonb", text.replace('\'', "''")))
        }
        ColumnType::Blob => Err((
            "0A000".to_string(),
            "COPY FROM STDIN does not support bytea columns".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_copy_statement_variants() {
        let cmd = parse_copy_statement(
            "COPY items (id, name) TO STDOUT WITH (FORMAT csv, HEADER)",
        )
        .unwrap()
        .unwrap();
        assert_eq!(cmd.direction, CopyDirection::ToStdout);
        assert_eq!(cmd.target, CopyTarget::Table("items".to_string()));
        assert_eq!(
            cmd.columns,
            Some(vec!["id".to_string(), "name".to_string()])
        );
        assert_eq!(cmd.format, CopyFormat::Csv);
        assert!(cmd.header);

        let cmd = parse_copy_statement(
            "copy (select id from items where name = 'a)b') to stdout with (format text, header false);",
        )
        .unwrap()
        .unwrap();
        assert_eq!(cmd.direction, CopyDirection::ToStdout);
        assert_eq!(
            cmd.target,
            CopyTarget::Query("select id from items where name = 'a)b'".to_string())
        );
        assert_eq!(cmd.format, CopyFormat::Text);
        assert!(!cmd.header);

        let cmd = parse_copy_statement("COPY items FROM STDIN").unwrap().unwrap();
        assert_eq!(cmd.direction, CopyDirection::FromStdin);
        assert_eq!(cmd.format, CopyFormat::Text);
        assert!(!cmd.header);

        assert!(parse_copy_statement("COPY items TO STDOUT WITH (FORMAT binary)").is_err());
        assert!(parse_copy_statement("COPY items FROM '/tmp/x'").is_err());
        assert!(parse_copy_statement("COPY (SELECT 1) FROM STDIN").is_err());
        assert!(parse_copy_statement("SELECT 1").unwrap().is_none());
    }

    #[test]
    fn roundtrips_text_and_csv_escaping_and_nulls() {
        let fields = vec![
            Some("a\tb\nc\\d\r".to_string()),
            None,
            Some("".to_string()),
            Some("quote\"comma,".to_string()),
        ];
        for format in [CopyFormat::Text, CopyFormat::Csv] {
            let line = format_copy_record(&fields, format);
            let mut input = Vec::new();
            input.extend_from_slice(&line);
            let rows = parse_copy_input(&input, format, false, fields.len()).unwrap();
            let expected = if format == CopyFormat::Text {
                vec![
                    Some("a\tb\nc\\d\r".to_string()),
                    None,
                    Some("".to_string()),
                    Some("quote\"comma,".to_string()),
                ]
            } else {
                vec![
                    Some("a\tb\nc\\d\r".to_string()),
                    None,
                    Some("".to_string()),
                    Some("quote\"comma,".to_string()),
                ]
            };
            assert_eq!(rows, vec![expected]);
        }
    }

    #[test]
    fn csv_embedded_newline_and_header_are_handled() {
        let data = b"id,name\r\n1,\"line1\nline2\"\r\n2,\"a\"\"b\"\r\n";
        let rows = parse_copy_input(data, CopyFormat::Csv, true, 2).unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Some("1".to_string()), Some("line1\nline2".to_string())],
                vec![Some("2".to_string()), Some("a\"b".to_string())],
            ]
        );
    }

    #[test]
    fn text_escapes_octal_and_rejects_bad_fields() {
        let rows = parse_copy_input(b"a\\x62\\143\t\\N\n", CopyFormat::Text, false, 2).unwrap();
        assert_eq!(
            rows,
            vec![vec![Some("abc".to_string()), None]]
        );
        assert!(parse_copy_input(b"a\tb\n", CopyFormat::Text, false, 3).is_err());
        assert!(parse_copy_input(b"\"unterminated\n", CopyFormat::Csv, false, 1).is_err());
    }
    #[test]
    fn malformed_copy_statements_and_payloads_never_panic() {
        let alphabet: Vec<char> =
            "copyfromstdinstdout()()'\\,;\t\n\r\"abcXYZ019_*.`/*-\\ ".chars().collect();
        let mut state = 0x5EED_1234_5678_9ABCu64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..1200 {
            let len = (next() % 96) as usize;
            let mut sql = String::new();
            for _ in 0..len {
                sql.push(alphabet[(next() as usize) % alphabet.len()]);
            }
            let _ = parse_copy_statement(&sql);
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                bytes.push((next() & 0xFF) as u8);
            }
            for format in [CopyFormat::Text, CopyFormat::Csv] {
                let _ = parse_copy_input(&bytes, format, next() & 1 == 0, 1 + (next() % 8) as usize);
            }
        }
        assert!(parse_copy_input(b"a", CopyFormat::Text, false, 2).is_err());
        assert!(parse_copy_input(b"1,\"broken", CopyFormat::Csv, false, 2).is_err());
        assert!(parse_copy_input(&[0xff, 0xfe], CopyFormat::Text, false, 1).is_err());
    }

}
