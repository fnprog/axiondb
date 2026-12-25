//! Conservative SQL `SELECT` eligibility parser.
//!
//! Only simple single-table analytical selects are mapped to `AnalyticalQuery`; anything else
//! returns `SqlPlan::RowFallback` so the authoritative row SQL engine handles it (including its
//! exact error semantics). Supported shape:
//!
//! `SELECT <cols | aggregates | *> FROM <table> [WHERE col OP lit (AND ...) | IS [NOT] NULL]`
//! `[GROUP BY <cols>] [ORDER BY <out-col | ordinal> [ASC|DESC] ...] [LIMIT <n>]`

use axion_schema::types::{parse_date, parse_timestamp};
use axion_schema::{ColumnType, TableSchema, Value};

use crate::query::{
    validate_query, AggFunc, AnalyticalQuery, ColumnPredicate, FilterExpr, SortKey,
};

/// Result of planning one SQL text against a hybrid table.
#[derive(Debug, Clone)]
pub enum SqlPlan {
    Analytical {
        query: AnalyticalQuery,
        /// Output column names/types as the row SQL engine reports them.
        output_columns: Vec<(String, ColumnType)>,
    },
    RowFallback {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Comma,
    Semi,
    LParen,
    RParen,
    Star,
    Plus,
    Minus,
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

fn tokenize(sql: &str) -> Result<Vec<Token>, String> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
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
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            continue;
        }
        match b {
            b',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semi);
                i += 1;
            }
            b'(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            b'*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            b'+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            b'-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            b'=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                tokens.push(Token::Neq);
                i += 2;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    tokens.push(Token::Neq);
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    let ch = sql[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                    if ch == '\'' {
                        if i < bytes.len() && bytes[i] == b'\'' {
                            s.push('\'');
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(ch);
                    }
                }
                if !closed {
                    return Err("unterminated string literal".to_string());
                }
                tokens.push(Token::Str(s));
            }
            b'"' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return Err("unterminated quoted identifier".to_string());
                }
                tokens.push(Token::Ident(sql[start..i].to_ascii_lowercase()));
                i += 1;
            }
            b'0'..=b'9' => {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let mut is_float = false;
                if i < bytes.len() && bytes[i] == b'.' {
                    is_float = true;
                    i += 1;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
                    is_float = true;
                    i += 1;
                    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
                        i += 1;
                    }
                    let exp_start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i == exp_start {
                        return Err("invalid float exponent".to_string());
                    }
                }
                let text = &sql[start..i];
                if is_float {
                    let v: f64 = text.parse().map_err(|_| "invalid float literal")?;
                    tokens.push(Token::Float(v));
                } else {
                    let v: i64 = text.parse().map_err(|_| "invalid integer literal")?;
                    tokens.push(Token::Int(v));
                }
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(Token::Ident(sql[start..i].to_ascii_lowercase()));
            }
            other => return Err(format!("unexpected character '{}'", other as char)),
        }
    }
    Ok(tokens)
}

#[derive(Debug, Clone)]
enum SelectItem {
    Star,
    Column(String),
    Aggregate { func: &'static str, arg: Option<String> },
}

#[derive(Debug, Clone)]
enum OrderTerm {
    Name(String),
    Ordinal(usize),
}

#[derive(Debug, Clone)]
enum RawPredKind {
    IsNull(bool),
    Cmp(ColumnPredicateOp, Value),
}

#[derive(Debug, Clone, Copy)]
enum ColumnPredicateOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone)]
struct RawPred {
    col: String,
    kind: RawPredKind,
}

#[derive(Debug, Clone)]
struct RawSelect {
    items: Vec<SelectItem>,
    table: String,
    predicates: Vec<RawPred>,
    group_by: Vec<String>,
    order_by: Vec<(OrderTerm, bool)>,
    limit: Option<usize>,
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn eat_ident(&mut self, kw: &str) -> bool {
        if matches!(self.peek(), Some(Token::Ident(s)) if s == kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat(&mut self, tok: &Token) -> bool {
        if self.peek() == Some(tok) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_ident(&mut self, what: &str) -> Result<String, String> {
        match self.next() {
            Some(Token::Ident(s)) => Ok(s),
            other => Err(format!("expected {what}, got {other:?}")),
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<(), String> {
        if self.eat_ident(kw) {
            Ok(())
        } else {
            Err(format!("expected {kw}, got {:?}", self.peek()))
        }
    }

    fn parse_select(&mut self) -> Result<RawSelect, String> {
        self.expect_kw("select")?;
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "distinct") {
            return Err("DISTINCT is not eligible".to_string());
        }
        let mut items = Vec::new();
        loop {
            if self.eat(&Token::Star) {
                items.push(SelectItem::Star);
            } else {
                let name = self.expect_ident("select item")?;
                if self.eat(&Token::LParen) {
                    let func: &'static str = match name.as_str() {
                        "count" => "count",
                        "sum" => "sum",
                        "min" => "min",
                        "max" => "max",
                        "avg" => "avg",
                        _ => return Err(format!("unsupported function {name}")),
                    };
                    let arg = if func == "count" && self.eat(&Token::Star) {
                        None
                    } else {
                        let col = self.expect_ident("aggregate column")?;
                        Some(col)
                    };
                    if !self.eat(&Token::RParen) {
                        return Err("aggregate argument must be a single column or *".to_string());
                    }
                    items.push(SelectItem::Aggregate { func, arg });
                } else {
                    items.push(SelectItem::Column(name));
                }
            }
            if matches!(self.peek(), Some(Token::Ident(s)) if s == "as") {
                return Err("column aliases are not eligible".to_string());
            }
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        self.expect_kw("from")?;
        let table = self.expect_ident("table name")?;
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "as") {
            return Err("table aliases are not eligible".to_string());
        }
        if let Some(Token::Ident(s)) = self.peek() {
            if matches!(
                s.as_str(),
                "join" | "inner" | "left" | "right" | "full" | "cross"
            ) {
                return Err("joins are not eligible".to_string());
            }
            if !matches!(
                s.as_str(),
                "where"
                    | "group"
                    | "order"
                    | "limit"
                    | "having"
                    | "offset"
                    | "union"
                    | "intersect"
                    | "except"
            ) {
                return Err("table aliases are not eligible".to_string());
            }
        }
        let mut predicates = Vec::new();
        if self.eat_ident("where") {
            loop {
                predicates.push(self.parse_predicate()?);
                if self.eat_ident("and") {
                    continue;
                }
                if matches!(self.peek(), Some(Token::Ident(s)) if matches!(s.as_str(), "or" | "not")) {
                    return Err("OR/NOT predicates are not eligible".to_string());
                }
                break;
            }
        }
        let mut group_by = Vec::new();
        if self.eat_ident("group") {
            self.expect_kw("by")?;
            loop {
                group_by.push(self.expect_ident("GROUP BY column")?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "having") {
            return Err("HAVING is not eligible".to_string());
        }
        let mut order_by = Vec::new();
        if self.eat_ident("order") {
            self.expect_kw("by")?;
            loop {
                let term = match self.next() {
                    Some(Token::Ident(name)) => OrderTerm::Name(name),
                    Some(Token::Int(n)) if n >= 1 => OrderTerm::Ordinal(n as usize),
                    other => return Err(format!("unsupported ORDER BY term {other:?}")),
                };
                let asc = if self.eat_ident("desc") {
                    false
                } else {
                    let _ = self.eat_ident("asc");
                    true
                };
                if matches!(
                    self.peek(),
                    Some(Token::Ident(s)) if matches!(s.as_str(), "nulls" | "using" | "collate")
                ) {
                    return Err("ORDER BY NULLS/COLLATE clauses are not eligible".to_string());
                }
                order_by.push((term, asc));
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        let limit = if self.eat_ident("limit") {
            match self.next() {
                Some(Token::Int(n)) if n >= 0 => Some(n as usize),
                other => return Err(format!("unsupported LIMIT {other:?}")),
            }
        } else {
            None
        };
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "offset") {
            return Err("OFFSET is not eligible".to_string());
        }
        let _ = self.eat(&Token::Semi);
        if self.pos != self.tokens.len() {
            return Err(format!("trailing SQL token {:?}", self.peek()));
        }
        Ok(RawSelect {
            items,
            table,
            predicates,
            group_by,
            order_by,
            limit,
        })
    }

    fn parse_predicate(&mut self) -> Result<RawPred, String> {
        if matches!(self.peek(), Some(Token::LParen)) {
            return Err("parenthesized predicates are not eligible".to_string());
        }
        let col = self.expect_ident("predicate column")?;
        if self.eat_ident("is") {
            let negated = self.eat_ident("not");
            self.expect_kw("null")?;
            return Ok(RawPred {
                col,
                kind: RawPredKind::IsNull(negated),
            });
        }
        let op = match self.next() {
            Some(Token::Eq) => ColumnPredicateOp::Eq,
            Some(Token::Neq) => ColumnPredicateOp::Neq,
            Some(Token::Lt) => ColumnPredicateOp::Lt,
            Some(Token::Le) => ColumnPredicateOp::Le,
            Some(Token::Gt) => ColumnPredicateOp::Gt,
            Some(Token::Ge) => ColumnPredicateOp::Ge,
            other => return Err(format!("unsupported predicate operator {other:?}")),
        };
        let value = self.parse_literal()?;
        if value.is_null() {
            return Err("NULL comparisons are not eligible".to_string());
        }
        Ok(RawPred {
            col,
            kind: RawPredKind::Cmp(op, value),
        })
    }

    fn parse_literal(&mut self) -> Result<Value, String> {
        if self.eat(&Token::Minus) {
            return match self.next() {
                Some(Token::Int(v)) => v
                    .checked_neg()
                    .map(Value::Int)
                    .ok_or_else(|| "integer literal overflow".to_string()),
                Some(Token::Float(v)) => Ok(Value::Float(-v)),
                other => Err(format!("expected number after '-', got {other:?}")),
            };
        }
        if self.eat(&Token::Plus) {
            return match self.next() {
                Some(Token::Int(v)) => Ok(Value::Int(v)),
                Some(Token::Float(v)) => Ok(Value::Float(v)),
                other => Err(format!("expected number after '+', got {other:?}")),
            };
        }
        match self.next() {
            Some(Token::Int(v)) => Ok(Value::Int(v)),
            Some(Token::Float(v)) => Ok(Value::Float(v)),
            Some(Token::Str(s)) => Ok(Value::Text(s)),
            Some(Token::Ident(kw)) => match kw.as_str() {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                "null" => Ok(Value::Null),
                "date" | "timestamp" => {
                    let Some(Token::Str(s)) = self.next() else {
                        return Err("expected string literal after date/timestamp".to_string());
                    };
                    if kw == "date" {
                        parse_date(&s)
                            .map(Value::Date)
                            .ok_or_else(|| format!("invalid DATE literal '{s}'"))
                    } else {
                        parse_timestamp(&s)
                            .map(Value::Timestamp)
                            .ok_or_else(|| format!("invalid TIMESTAMP literal '{s}'"))
                    }
                }
                _ => Err(format!("unsupported literal {kw}")),
            },
            other => Err(format!("expected literal, got {other:?}")),
        }
    }
}

fn fallback(reason: impl Into<String>) -> SqlPlan {
    SqlPlan::RowFallback {
        reason: reason.into(),
    }
}

/// Plans SQL against `(schema, table)`. Any unsupported syntax, name/shape mismatch, or
/// semantic validation failure is reported as `RowFallback` rather than an error so the row
/// SQL engine remains the single source of truth for errors and edge semantics.
pub fn plan_sql(schema: &TableSchema, table: &str, sql: &str) -> SqlPlan {
    let tokens = match tokenize(sql) {
        Ok(tokens) if !tokens.is_empty() => tokens,
        Ok(_) => return fallback("empty SQL"),
        Err(err) => return fallback(format!("parse: {err}")),
    };
    let mut parser = Parser { tokens, pos: 0 };
    let raw = match parser.parse_select() {
        Ok(raw) => raw,
        Err(err) => return fallback(format!("parse: {err}")),
    };
    if raw.table != table {
        return fallback(format!(
            "table mismatch: SQL references \"{}\", hybrid table is \"{}\"",
            raw.table, table
        ));
    }
    let mut predicates = Vec::with_capacity(raw.predicates.len());
    for pred in &raw.predicates {
        let Some(col_idx) = schema.column_index(&pred.col) else {
            return fallback(format!("unknown predicate column {}", pred.col));
        };
        let col_type = schema.columns[col_idx].col_type;
        let cp = match &pred.kind {
            RawPredKind::IsNull(false) => ColumnPredicate::IsNull(col_idx),
            RawPredKind::IsNull(true) => ColumnPredicate::IsNotNull(col_idx),
            RawPredKind::Cmp(op, value) => {
                let coerced = match value.coerce_for_column(col_type) {
                    Ok(v) => v,
                    Err(err) => return fallback(format!("predicate literal: {err}")),
                };
                match op {
                    ColumnPredicateOp::Eq => ColumnPredicate::Eq(col_idx, coerced),
                    ColumnPredicateOp::Neq => ColumnPredicate::Neq(col_idx, coerced),
                    ColumnPredicateOp::Lt => ColumnPredicate::Lt(col_idx, coerced),
                    ColumnPredicateOp::Le => ColumnPredicate::Le(col_idx, coerced),
                    ColumnPredicateOp::Gt => ColumnPredicate::Gt(col_idx, coerced),
                    ColumnPredicateOp::Ge => ColumnPredicate::Ge(col_idx, coerced),
                }
            }
        };
        predicates.push(FilterExpr::Pred(cp));
    }
    let filter = match predicates.len() {
        0 => None,
        1 => predicates.into_iter().next(),
        _ => Some(FilterExpr::And(predicates)),
    };

    let has_agg = raw
        .items
        .iter()
        .any(|item| matches!(item, SelectItem::Aggregate { .. }));
    let aggregation = has_agg || !raw.group_by.is_empty();
    let mut query = AnalyticalQuery {
        filter,
        limit: raw.limit,
        ..AnalyticalQuery::default()
    };
    let output_columns: Vec<(String, ColumnType)>;

    if aggregation {
        if raw
            .items
            .iter()
            .any(|item| matches!(item, SelectItem::Star))
        {
            return fallback("SELECT * with aggregates/GROUP BY");
        }
        let mut plain_names = Vec::new();
        let mut aggs = Vec::new();
        let mut seen_agg = false;
        for item in &raw.items {
            match item {
                SelectItem::Column(name) => {
                    if seen_agg {
                        return fallback("plain column after aggregate in SELECT list");
                    }
                    plain_names.push(name.clone());
                }
                SelectItem::Aggregate { func, arg } => {
                    seen_agg = true;
                    if *func == "count" {
                        if arg.is_some() {
                            // COUNT(col) skips NULLs in row SQL; AnalyticalQuery::Count counts rows.
                            return fallback("COUNT(column) is not eligible; use COUNT(*)");
                        }
                        aggs.push(AggFunc::Count);
                        continue;
                    }
                    let Some(arg) = arg else {
                        return fallback("aggregate requires a column");
                    };
                    let Some(col_idx) = schema.column_index(arg) else {
                        return fallback(format!("unknown aggregate column {arg}"));
                    };
                    let agg = match *func {
                        "sum" => AggFunc::Sum(col_idx),
                        "min" => AggFunc::Min(col_idx),
                        "max" => AggFunc::Max(col_idx),
                        "avg" => AggFunc::Avg(col_idx),
                        _ => return fallback("unsupported aggregate"),
                    };
                    aggs.push(agg);
                }
                SelectItem::Star => unreachable!(),
            }
        }
        if plain_names != raw.group_by {
            return fallback(
                "SELECT columns must exactly match GROUP BY columns in order for analytical routing",
            );
        }
        let mut group_by = Vec::with_capacity(raw.group_by.len());
        for name in &raw.group_by {
            let Some(idx) = schema.column_index(name) else {
                return fallback(format!("unknown GROUP BY column {name}"));
            };
            group_by.push(idx);
        }
        query.group_by = group_by;
        query.aggregates = aggs;
        let mut columns = Vec::new();
        for name in &raw.group_by {
            let idx = schema.column_index(name).unwrap();
            let def = &schema.columns[idx];
            columns.push((def.name.clone(), def.col_type));
        }
        for &agg in &query.aggregates {
            match agg {
                AggFunc::Count => columns.push(("count".to_string(), ColumnType::Int)),
                AggFunc::Sum(c) => {
                    let def = &schema.columns[c];
                    columns.push(("sum".to_string(), def.col_type));
                }
                AggFunc::Min(c) => {
                    let def = &schema.columns[c];
                    columns.push(("min".to_string(), def.col_type));
                }
                AggFunc::Max(c) => {
                    let def = &schema.columns[c];
                    columns.push(("max".to_string(), def.col_type));
                }
                AggFunc::Avg(_) => columns.push(("avg".to_string(), ColumnType::Float)),
            }
        }
        output_columns = columns;
    } else {
        let mut projection: Option<Vec<String>> = None;
        if raw.items.len() == 1 && matches!(raw.items[0], SelectItem::Star) {
            output_columns = schema
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
        } else {
            let mut names = Vec::with_capacity(raw.items.len());
            let mut columns = Vec::with_capacity(raw.items.len());
            for item in &raw.items {
                let SelectItem::Column(name) = item else {
                    return fallback("mixed select item shape");
                };
                let Some(idx) = schema.column_index(name) else {
                    return fallback(format!("unknown projection column {name}"));
                };
                let def = &schema.columns[idx];
                names.push(def.name.clone());
                columns.push((def.name.clone(), def.col_type));
            }
            if names.is_empty() {
                return fallback("empty projection");
            }
            projection = Some(names);
            output_columns = columns;
        }
        query.projection = projection;
    }

    // ORDER BY always maps to output columns. SQL row ordering uses `cmp_value` and reverses the
    // whole comparison for DESC: ASC has NULLS FIRST, DESC has NULLS LAST.
    let mut order_by = Vec::with_capacity(raw.order_by.len());
    for (term, asc) in &raw.order_by {
        let col = match term {
            OrderTerm::Ordinal(ord) => {
                if *ord == 0 || *ord > output_columns.len() {
                    return fallback(format!("ORDER BY ordinal {ord} out of range"));
                }
                *ord - 1
            }
            OrderTerm::Name(name) => match output_columns.iter().position(|(n, _)| n == name) {
                Some(idx) => idx,
                None => return fallback(format!("ORDER BY column {name} is not an output column")),
            },
        };
        order_by.push(SortKey {
            col,
            ascending: *asc,
            nulls_first: *asc,
        });
    }
    query.order_by = order_by;
    if let Err(err) = validate_query(schema, &query) {
        return fallback(format!("validation: {err}"));
    }
    SqlPlan::Analytical {
        query,
        output_columns,
    }
}
