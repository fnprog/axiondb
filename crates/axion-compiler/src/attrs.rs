//! Small parser for `@directive`/`@field` annotation arguments.

use std::collections::BTreeMap;

use axion_codegen::Attribute;

use crate::CompileError;

#[derive(Debug, Clone, Default)]
pub(crate) struct Args {
    pub positional: Vec<String>,
    pub named: BTreeMap<String, String>,
}

impl Args {
    pub fn reject_unknown(&self, owner: &str) -> Result<(), CompileError> {
        if let Some(key) = self.named.keys().next() {
            return Err(CompileError::Validation(format!(
                "unknown option `{key}` on {owner}"
            )));
        }
        if let Some(arg) = self.positional.first() {
            return Err(CompileError::Validation(format!(
                "unexpected argument `{arg}` on {owner}"
            )));
        }
        Ok(())
    }
}

pub(crate) fn parse_args(attr: &Attribute) -> Result<Args, CompileError> {
    let mut args = Args::default();
    for raw_arg in &attr.args {
        let arg = raw_arg.trim();
        if arg.is_empty() {
            return Err(CompileError::Validation(format!(
                "empty argument in @{}",
                attr.name
            )));
        }
        if let Some(eq) = find_top_level_eq(arg) {
            let raw_key = arg[..eq].trim();
            let valid_key = !raw_key.is_empty()
                && raw_key
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
            if valid_key {
                let key = normalize_key(raw_key);
                let value = unquote_scalar(arg[eq + 1..].trim())?;
                if args.named.insert(key.clone(), value).is_some() {
                    return Err(CompileError::Validation(format!(
                        "duplicate option `{key}` in @{}",
                        attr.name
                    )));
                }
                continue;
            }
        }
        args.positional.push(unquote_scalar(arg)?);
    }
    Ok(args)
}

fn normalize_key(key: &str) -> String {
    key.trim().to_ascii_lowercase().replace('-', "_")
}

fn find_top_level_eq(input: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    let mut depth = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 => return Some(i),
            _ => {}
        }
    }
    None
}

pub(crate) fn unquote_scalar(raw: &str) -> Result<String, CompileError> {
    let raw = raw.trim();
    let bytes = raw.as_bytes();
    if bytes.is_empty() {
        return Ok(String::new());
    }
    if bytes[0] != b'\'' && bytes[0] != b'"' {
        return Ok(raw.to_string());
    }
    let quote = bytes[0];
    if bytes.len() < 2 || bytes[bytes.len() - 1] != quote {
        return Err(CompileError::Validation(format!(
            "unterminated quoted value `{raw}`"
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
            return Err(CompileError::Validation(format!(
                "trailing escape in quoted value `{raw}`"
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

pub(crate) fn parse_list(raw: &str) -> Result<Vec<String>, CompileError> {
    let raw = raw.trim();
    let Some(inner) = raw.strip_prefix('[').and_then(|s| s.strip_suffix(']')) else {
        return Err(CompileError::Validation(format!(
            "expected bracketed list like `[a, b]`, got `{raw}`"
        )));
    };
    let mut out = Vec::new();
    for part in split_top_level(inner, ',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        out.push(unquote_scalar(part)?);
    }
    Ok(out)
}

pub(crate) fn split_top_level(input: &str, sep: char) -> Vec<&str> {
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
                out.push(&input[start..i]);
                start = i + c.len_utf8();
            }
            _ => {}
        }
    }
    out.push(&input[start..]);
    out
}
