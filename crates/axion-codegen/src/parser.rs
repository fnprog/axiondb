//! Parser and validator for `.axion` schema files.

use std::collections::BTreeSet;

use crate::ast::{AxionSchema, CodegenError, FieldDef, FieldType, ModelDef};

pub fn parse_schema(src: &str) -> Result<AxionSchema, CodegenError> {
    let mut models = Vec::new();
    let mut seen_models = BTreeSet::new();

    let mut lines = src.lines().enumerate().peekable();
    while let Some((line_no, raw_line)) = lines.next() {
        let line = strip_comment(raw_line).trim();
        if line.is_empty() {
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
        });
    }

    if models.is_empty() {
        return Err(CodegenError::ValidationError(
            "schema must define at least one model".to_string(),
        ));
    }

    Ok(AxionSchema { models })
}

fn strip_comment(line: &str) -> &str {
    match line.find("//") {
        Some(idx) => &line[..idx],
        None => line,
    }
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

    let mut parts = rhs_raw.split_whitespace();
    let Some(type_tok) = parts.next() else {
        return Err(CodegenError::ParseError(format!(
            "line {line_num}: missing type for field `{name}`"
        )));
    };

    let (base_type, nullable) = if let Some(stripped) = type_tok.strip_suffix('?') {
        (stripped, true)
    } else {
        (type_tok, false)
    };

    let field_type = match base_type {
        "int" => FieldType::Int,
        "float" => FieldType::Float,
        "bool" => FieldType::Bool,
        "text" => FieldType::Text,
        "blob" => FieldType::Blob,
        "date" => FieldType::Date,
        "timestamp" => FieldType::Timestamp,
        other => {
            return Err(CodegenError::ParseError(format!(
                "line {line_num}: unknown field type `{other}`"
            )))
        }
    };

    let mut primary_key = false;
    let mut unique = false;
    let mut indexed = false;

    for attr in parts {
        match attr {
            "@pk" => {
                primary_key = true;
                unique = true;
            }
            "@unique" => unique = true,
            "@index" => indexed = true,
            other => {
                return Err(CodegenError::ParseError(format!(
                    "line {line_num}: unknown attribute `{other}`"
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
    })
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
