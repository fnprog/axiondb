//! Parser and validator for `.axion` schema files.

use std::collections::BTreeSet;

use crate::ast::{
    Attribute, AxionSchema, CodegenError, DefaultValue, FieldDef, FieldType, ModelDef,
};

pub fn parse_schema(src: &str) -> Result<AxionSchema, CodegenError> {
    let mut models = Vec::new();
    let mut directives = Vec::new();
    let mut seen_models = BTreeSet::new();

    let mut lines = src.lines().enumerate().peekable();
    while let Some((line_no, raw_line)) = lines.next() {
        let line = strip_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }

        if line.starts_with('@') {
            directives.extend(parse_attributes(line, line_no + 1)?);
            continue;
        }

        let Some(rest) = line.strip_prefix("model ") else {
            return Err(CodegenError::ParseError(format!(
                "line {}: expected `model <Name> {{`, got `{line}`",
                line_no + 1
            )));
        };

        let rest = rest.trim();
        let Some(name_part) = rest.strip_suffix('{') else {
            return Err(CodegenError::ParseError(format!(
                "line {}: expected `{{` after model name",
                line_no + 1
            )));
        };
        let model_name = name_part.trim().to_string();
        if !is_valid_ident(&model_name) {
            return Err(CodegenError::ValidationError(format!(
                "line {}: invalid model name `{model_name}`",
                line_no + 1
            )));
        }
        if !seen_models.insert(model_name.clone()) {
            return Err(CodegenError::ValidationError(format!(
                "line {}: duplicate model `{model_name}`",
                line_no + 1
            )));
        }

        let mut fields = Vec::new();
        let mut model_attributes = Vec::new();
        let mut seen_fields = BTreeSet::new();
        let mut closed = false;

        for (body_line_no, raw_body) in lines.by_ref() {
            let body = strip_comment(raw_body).trim();
            if body.is_empty() {
                continue;
            }
            if body == "}" {
                closed = true;
                break;
            }
            if body.starts_with('@') {
                model_attributes.extend(parse_attributes(body, body_line_no + 1)?);
                continue;
            }
            let field = parse_field(body_line_no + 1, body)?;
            if !seen_fields.insert(field.name.clone()) {
                return Err(CodegenError::ValidationError(format!(
                    "line {}: duplicate field `{}` on model `{model_name}`",
                    body_line_no + 1,
                    field.name
                )));
            }
            fields.push(field);
        }

        if !closed {
            return Err(CodegenError::ParseError(format!(
                "model `{model_name}` is missing closing `}}`"
            )));
        }

        validate_model(&model_name, &fields)?;
        models.push(ModelDef {
            name: model_name,
            fields,
            attributes: model_attributes,
        });
    }

    if models.is_empty() {
        return Err(CodegenError::ValidationError(
            "schema must define at least one model".to_string(),
        ));
    }

    Ok(AxionSchema {
        models,
        directives,
    })
}

fn strip_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                quote = None;
            }
        } else if b == b'\'' || b == b'"' {
            quote = Some(b);
        } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            return &line[..i];
        }
        i += 1;
    }
    line
}

fn is_valid_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn parse_field(line_num: usize, line: &str) -> Result<FieldDef, CodegenError> {
    let Some((name_raw, rhs_raw)) = line.split_once(':') else {
        return Err(CodegenError::ParseError(format!(
            "line {line_num}: expected `<field>: <type> [attrs...]`, got `{line}`"
        )));
    };
    let name = name_raw.trim().to_string();
    if !is_valid_ident(&name) {
        return Err(CodegenError::ValidationError(format!(
            "line {line_num}: invalid field name `{name}`"
        )));
    }

    let rhs = rhs_raw.trim();
    let (type_tok, attrs_src) = match rhs.find(char::is_whitespace) {
        Some(idx) => (&rhs[..idx], rhs[idx..].trim()),
        None => (rhs, ""),
    };
    let (base_type, nullable) = match type_tok.strip_suffix('?') {
        Some(base) => (base, true),
        None => (type_tok, false),
    };
    let field_type = parse_field_type(base_type, line_num)?;
    let attributes = if attrs_src.is_empty() {
        Vec::new()
    } else {
        parse_attributes(attrs_src, line_num)?
    };
    let mut primary_key = false;
    let mut unique = false;
    let mut indexed = false;
    let mut default: Option<DefaultValue> = None;

    for attr in &attributes {
        match attr.name.as_str() {
            "pk" => {
                require_no_args(attr, line_num)?;
                primary_key = true;
                unique = true;
            }
            "unique" => {
                require_no_args(attr, line_num)?;
                unique = true;
            }
            "index" => {
                if attr.args.is_empty() {
                    indexed = true;
                }
            }
            "default" => {
                if attr.args.len() != 1 {
                    return Err(CodegenError::ParseError(format!(
                        "line {line_num}: @default expects exactly one value"
                    )));
                }
                if default.is_some() {
                    return Err(CodegenError::ParseError(format!(
                        "line {line_num}: duplicate @default on field `{name}`"
                    )));
                }
                let raw = attr.args[0].trim();
                if raw.eq_ignore_ascii_case("null") {
                    return Err(CodegenError::ParseError(format!(
                        "line {line_num}: @default(null) is not supported; omit @default for NULL defaults"
                    )));
                }
                default = Some(parse_default(field_type, raw, line_num)?);
            }
            "fulltext" | "vector" | "zonemap" | "zone_map" => {}
            other => {
                return Err(CodegenError::ParseError(format!(
                    "line {line_num}: unknown attribute `@{other}`"
                )))
            }
        }
    }

    Ok(FieldDef {
        name,
        field_type,
        nullable,
        primary_key,
        unique,
        indexed,
        default,
        attributes,
    })
}

fn parse_field_type(token: &str, line_num: usize) -> Result<FieldType, CodegenError> {
    match token {
        "int" => Ok(FieldType::Int),
        "float" => Ok(FieldType::Float),
        "bool" => Ok(FieldType::Bool),
        "text" => Ok(FieldType::Text),
        "blob" => Ok(FieldType::Blob),
        "date" => Ok(FieldType::Date),
        "timestamp" => Ok(FieldType::Timestamp),
        other => Err(CodegenError::ParseError(format!(
            "line {line_num}: unknown field type `{other}`"
        ))),
    }
}

fn require_no_args(attr: &Attribute, line_num: usize) -> Result<(), CodegenError> {
    if attr.args.is_empty() {
        Ok(())
    } else {
        Err(CodegenError::ParseError(format!(
            "line {line_num}: @{} does not take arguments",
            attr.name
        )))
    }
}

fn parse_attributes(input: &str, line_num: usize) -> Result<Vec<Attribute>, CodegenError> {
    let mut rest = input.trim();
    let mut out = Vec::new();
    while !rest.is_empty() {
        if !rest.starts_with('@') {
            return Err(CodegenError::ParseError(format!(
                "line {line_num}: expected attribute starting with `@`, got `{rest}`"
            )));
        }
        let after = &rest[1..];
        let name_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        if name_len == 0 {
            return Err(CodegenError::ParseError(format!(
                "line {line_num}: empty attribute name"
            )));
        }
        let name = after[..name_len].to_string();
        let mut pos = 1 + name_len;
        let bytes = rest.as_bytes();
        let args = if pos < bytes.len() && bytes[pos] == b'(' {
            let open = pos;
            let mut depth = 0usize;
            let mut quote: Option<u8> = None;
            let mut escaped = false;
            let mut close = None;
            while pos < bytes.len() {
                let b = bytes[pos];
                if let Some(q) = quote {
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == q {
                        quote = None;
                    }
                } else {
                    match b {
                        b'\'' | b'"' => quote = Some(b),
                        b'(' => depth += 1,
                        b')' => {
                            depth -= 1;
                            if depth == 0 {
                                close = Some(pos);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                pos += 1;
            }
            let Some(close) = close else {
                return Err(CodegenError::ParseError(format!(
                    "line {line_num}: unterminated attribute `@{name}`"
                )));
            };
            let inner = &rest[open + 1..close];
            let args = split_top_level(inner, ',');
            pos = close + 1;
            args
        } else {
            Vec::new()
        };
        out.push(Attribute { name, args });
        rest = rest[pos..].trim_start();
    }
    Ok(out)
}

fn split_top_level(input: &str, sep: char) -> Vec<String> {
    if input.trim().is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    for (i, ch) in input.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch as u8 == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch as u8),
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth = depth.saturating_sub(1),
            c if c == sep && depth == 0 => {
                out.push(input[start..i].trim().to_string());
                start = i + c.len_utf8();
            }
            _ => {}
        }
    }
    out.push(input[start..].trim().to_string());
    out
}

fn unquote(raw: &str, line_num: usize) -> Result<String, CodegenError> {
    let raw = raw.trim();
    let bytes = raw.as_bytes();
    if bytes.len() < 2 || !(bytes[0] == b'\'' || bytes[0] == b'"') {
        return Err(CodegenError::ParseError(format!(
            "line {line_num}: expected quoted string, got `{raw}`"
        )));
    }
    let quote = bytes[0];
    if bytes[bytes.len() - 1] != quote {
        return Err(CodegenError::ParseError(format!(
            "line {line_num}: unterminated string literal `{raw}`"
        )));
    }
    let mut out = String::new();
    let mut chars = raw[1..raw.len() - 1].chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        let Some(esc) = chars.next() else {
            return Err(CodegenError::ParseError(format!(
                "line {line_num}: trailing escape in string literal"
            )));
        };
        match esc {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '0' => out.push('\0'),
            '\\' => out.push('\\'),
            '\'' => out.push('\''),
            '"' => out.push('"'),
            other => out.push(other),
        }
    }
    Ok(out)
}

fn parse_default(
    field_type: FieldType,
    raw: &str,
    line_num: usize,
) -> Result<DefaultValue, CodegenError> {
    match field_type {
        FieldType::Int => raw.parse::<i64>().map(DefaultValue::Int).map_err(|_| {
            CodegenError::ParseError(format!(
                "line {line_num}: invalid int default `{raw}`"
            ))
        }),
        FieldType::Float => {
            let value = raw.parse::<f64>().map_err(|_| {
                CodegenError::ParseError(format!(
                    "line {line_num}: invalid float default `{raw}`"
                ))
            })?;
            if !value.is_finite() {
                return Err(CodegenError::ParseError(format!(
                    "line {line_num}: float default `{raw}` must be finite"
                )));
            }
            Ok(DefaultValue::Float(format!("{value:?}")))
        }
        FieldType::Bool => match raw {
            "true" => Ok(DefaultValue::Bool(true)),
            "false" => Ok(DefaultValue::Bool(false)),
            _ => Err(CodegenError::ParseError(format!(
                "line {line_num}: invalid bool default `{raw}`"
            ))),
        },
        FieldType::Text => Ok(DefaultValue::Text(unquote(raw, line_num)?)),
        FieldType::Blob => {
            let trimmed = raw.trim();
            if trimmed.len() >= 3
                && (trimmed.starts_with("x'") || trimmed.starts_with("X'"))
                && trimmed.ends_with('\'')
            {
                let hex = &trimmed[2..trimmed.len() - 1];
                if hex.len() % 2 != 0 {
                    return Err(CodegenError::ParseError(format!(
                        "line {line_num}: blob hex default has odd length"
                    )));
                }
                let mut bytes = Vec::with_capacity(hex.len() / 2);
                let hb = hex.as_bytes();
                for pair in hb.chunks(2) {
                    let hi = (pair[0] as char).to_digit(16).ok_or_else(|| {
                        CodegenError::ParseError(format!(
                            "line {line_num}: invalid blob hex default `{raw}`"
                        ))
                    })?;
                    let lo = (pair[1] as char).to_digit(16).ok_or_else(|| {
                        CodegenError::ParseError(format!(
                            "line {line_num}: invalid blob hex default `{raw}`"
                        ))
                    })?;
                    bytes.push((hi * 16 + lo) as u8);
                }
                Ok(DefaultValue::Blob(bytes))
            } else {
                Ok(DefaultValue::Blob(
                    unquote(raw, line_num)?.into_bytes(),
                ))
            }
        }
        FieldType::Date => {
            let text = unquote(raw, line_num)?;
            parse_date(&text).map(DefaultValue::Date).ok_or_else(|| {
                CodegenError::ParseError(format!(
                    "line {line_num}: invalid date default `{text}`"
                ))
            })
        }
        FieldType::Timestamp => {
            let text = unquote(raw, line_num)?;
            parse_timestamp(&text)
                .map(DefaultValue::Timestamp)
                .ok_or_else(|| {
                    CodegenError::ParseError(format!(
                        "line {line_num}: invalid timestamp default `{text}`"
                    ))
                })
        }
    }
}

const MICROS_PER_DAY: i64 = 86_400_000_000;

fn parse_date(text: &str) -> Option<i32> {
    let text = text.trim();
    let bytes = text.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes
            .iter()
            .enumerate()
            .any(|(i, b)| i != 4 && i != 7 && !b.is_ascii_digit())
    {
        return None;
    }
    let year: i32 = text[0..4].parse().ok()?;
    let month: u32 = text[5..7].parse().ok()?;
    let day: u32 = text[8..10].parse().ok()?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 0,
    };
    if day == 0 || day > max_day {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u32;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i32 - 719_468
}

fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim();
    if text.len() < 19 {
        return None;
    }
    let sep = text.as_bytes()[10];
    if sep != b' ' && sep != b'T' {
        return None;
    }
    let days = parse_date(&text[..10])?;
    let time = &text[11..];
    let bytes = time.as_bytes();
    if bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    if [0, 1, 3, 4, 6, 7].iter().any(|&i| !bytes[i].is_ascii_digit()) {
        return None;
    }
    let hour: u32 = time[0..2].parse().ok()?;
    let minute: u32 = time[3..5].parse().ok()?;
    let second: u32 = time[6..8].parse().ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut micros = 0i64;
    if bytes.len() > 8 {
        if bytes[8] != b'.' {
            return None;
        }
        let frac = &time[9..];
        if frac.is_empty() || frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut value: i64 = frac.parse().ok()?;
        for _ in frac.len()..6 {
            value *= 10;
        }
        micros = value;
    }
    let seconds = i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second);
    Some(i64::from(days) * MICROS_PER_DAY + seconds * 1_000_000 + micros)
}

fn validate_model(name: &str, fields: &[FieldDef]) -> Result<(), CodegenError> {
    if fields.is_empty() {
        return Err(CodegenError::ValidationError(format!(
            "model `{name}` must have at least one field"
        )));
    }
    let pk_count = fields.iter().filter(|f| f.primary_key).count();
    if pk_count != 1 {
        return Err(CodegenError::ValidationError(format!(
            "model `{name}` must have exactly one @pk field (found {pk_count})"
        )));
    }
    if let Some(pk) = fields.iter().find(|f| f.primary_key && f.nullable) {
        return Err(CodegenError::ValidationError(format!(
            "primary key field `{}.{}` cannot be nullable",
            name, pk.name
        )));
    }
    Ok(())
}
