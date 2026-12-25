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
    Dot,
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
            b'.' => {
                tokens.push(Token::Dot);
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
enum RawFilterExpr {
    Pred(RawPred),
    And(Vec<RawFilterExpr>),
    Or(Vec<RawFilterExpr>),
    Not(Box<RawFilterExpr>),
}

#[derive(Debug, Clone)]
enum RawHavingTerm {
    Column(String),
    Aggregate { func: &'static str, arg: Option<String> },
}

#[derive(Debug, Clone)]
struct RawHavingPred {
    term: RawHavingTerm,
    kind: RawPredKind,
}

#[derive(Debug, Clone)]
enum RawHavingExpr {
    Pred(RawHavingPred),
    And(Vec<RawHavingExpr>),
    Or(Vec<RawHavingExpr>),
    Not(Box<RawHavingExpr>),
}

#[derive(Debug, Clone)]
struct RawSelect {
    distinct: bool,
    items: Vec<SelectItem>,
    table: String,
    where_expr: Option<RawFilterExpr>,
    group_by: Vec<String>,
    having: Option<RawHavingExpr>,
    order_by: Vec<(OrderTerm, bool)>,
    limit: Option<usize>,
    offset: Option<usize>,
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
        let distinct = self.eat_ident("distinct");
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
        let where_expr = if self.eat_ident("where") {
            Some(self.parse_filter_or()?)
        } else {
            None
        };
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
        let having = if self.eat_ident("having") {
            Some(self.parse_having_or()?)
        } else {
            None
        };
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
        let mut limit = None;
        let mut offset = None;
        let mut seen_limit = false;
        let mut seen_offset = false;
        loop {
            if self.eat_ident("limit") {
                if seen_limit {
                    return Err("duplicate LIMIT clause".to_string());
                }
                seen_limit = true;
                limit = match self.next() {
                    Some(Token::Int(n)) if n >= 0 => Some(n as usize),
                    other => return Err(format!("unsupported LIMIT {other:?}")),
                };
            } else if self.eat_ident("offset") {
                if seen_offset {
                    return Err("duplicate OFFSET clause".to_string());
                }
                seen_offset = true;
                offset = match self.next() {
                    Some(Token::Int(n)) if n >= 0 => Some(n as usize),
                    other => return Err(format!("unsupported OFFSET {other:?}")),
                };
            } else {
                break;
            }
        }
        let _ = self.eat(&Token::Semi);
        if self.pos != self.tokens.len() {
            return Err(format!("trailing SQL token {:?}", self.peek()));
        }
        Ok(RawSelect {
            distinct,
            items,
            table,
            where_expr,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_filter_or(&mut self) -> Result<RawFilterExpr, String> {
        let mut items = vec![self.parse_filter_and()?];
        while self.eat_ident("or") {
            items.push(self.parse_filter_and()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            RawFilterExpr::Or(items)
        })
    }

    fn parse_filter_and(&mut self) -> Result<RawFilterExpr, String> {
        let mut items = vec![self.parse_filter_not()?];
        while self.eat_ident("and") {
            items.push(self.parse_filter_not()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            RawFilterExpr::And(items)
        })
    }

    fn parse_filter_not(&mut self) -> Result<RawFilterExpr, String> {
        if self.eat_ident("not") {
            return Ok(RawFilterExpr::Not(Box::new(self.parse_filter_not()?)));
        }
        if self.eat(&Token::LParen) {
            let inner = self.parse_filter_or()?;
            if !self.eat(&Token::RParen) {
                return Err("expected ')' in WHERE expression".to_string());
            }
            return Ok(inner);
        }
        Ok(RawFilterExpr::Pred(self.parse_predicate()?))
    }

    fn parse_predicate(&mut self) -> Result<RawPred, String> {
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

    fn parse_having_or(&mut self) -> Result<RawHavingExpr, String> {
        let mut items = vec![self.parse_having_and()?];
        while self.eat_ident("or") {
            items.push(self.parse_having_and()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            RawHavingExpr::Or(items)
        })
    }

    fn parse_having_and(&mut self) -> Result<RawHavingExpr, String> {
        let mut items = vec![self.parse_having_not()?];
        while self.eat_ident("and") {
            items.push(self.parse_having_not()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            RawHavingExpr::And(items)
        })
    }

    fn parse_having_not(&mut self) -> Result<RawHavingExpr, String> {
        if self.eat_ident("not") {
            return Ok(RawHavingExpr::Not(Box::new(self.parse_having_not()?)));
        }
        if self.eat(&Token::LParen) {
            let inner = self.parse_having_or()?;
            if !self.eat(&Token::RParen) {
                return Err("expected ')' in HAVING expression".to_string());
            }
            return Ok(inner);
        }
        Ok(RawHavingExpr::Pred(self.parse_having_leaf()?))
    }

    fn parse_having_leaf(&mut self) -> Result<RawHavingPred, String> {
        let name = self.expect_ident("HAVING term")?;
        let term = if self.eat(&Token::LParen) {
            let func: &'static str = match name.as_str() {
                "count" => "count",
                "sum" => "sum",
                "min" => "min",
                "max" => "max",
                "avg" => "avg",
                _ => return Err(format!("unsupported HAVING function {name}")),
            };
            let arg = if func == "count" && self.eat(&Token::Star) {
                None
            } else {
                Some(self.expect_ident("aggregate column")?)
            };
            if !self.eat(&Token::RParen) {
                return Err("HAVING aggregate argument must be a single column or *".to_string());
            }
            RawHavingTerm::Aggregate { func, arg }
        } else {
            RawHavingTerm::Column(name)
        };
        if self.eat_ident("is") {
            let negated = self.eat_ident("not");
            self.expect_kw("null")?;
            return Ok(RawHavingPred {
                term,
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
            other => return Err(format!("unsupported HAVING operator {other:?}")),
        };
        let value = self.parse_literal()?;
        if value.is_null() {
            return Err("NULL comparisons are not eligible".to_string());
        }
        Ok(RawHavingPred {
            term,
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

fn convert_filter(schema: &TableSchema, raw: &RawFilterExpr) -> Result<FilterExpr, String> {
    match raw {
        RawFilterExpr::And(children) => {
            let mut out = Vec::with_capacity(children.len());
            for child in children {
                out.push(convert_filter(schema, child)?);
            }
            Ok(FilterExpr::And(out))
        }
        RawFilterExpr::Or(children) => {
            let mut out = Vec::with_capacity(children.len());
            for child in children {
                out.push(convert_filter(schema, child)?);
            }
            Ok(FilterExpr::Or(out))
        }
        RawFilterExpr::Not(inner) => Ok(FilterExpr::Not(Box::new(convert_filter(schema, inner)?))),
        RawFilterExpr::Pred(pred) => {
            let Some(col_idx) = schema.column_index(&pred.col) else {
                return Err(format!("unknown predicate column {}", pred.col));
            };
            let col_type = schema.columns[col_idx].col_type;
            let cp = match &pred.kind {
                RawPredKind::IsNull(false) => ColumnPredicate::IsNull(col_idx),
                RawPredKind::IsNull(true) => ColumnPredicate::IsNotNull(col_idx),
                RawPredKind::Cmp(op, value) => {
                    let coerced = value
                        .coerce_for_column(col_type)
                        .map_err(|err| format!("predicate literal: {err}"))?;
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
            Ok(FilterExpr::Pred(cp))
        }
    }
}

fn parse_agg_func(
    schema: &TableSchema,
    func: &str,
    arg: &Option<String>,
) -> Result<AggFunc, String> {
    if func == "count" {
        if arg.is_some() {
            return Err("COUNT(column) is not eligible; use COUNT(*)".to_string());
        }
        return Ok(AggFunc::Count);
    }
    let Some(arg) = arg else {
        return Err("aggregate requires a column".to_string());
    };
    let Some(col_idx) = schema.column_index(arg) else {
        return Err(format!("unknown aggregate column {arg}"));
    };
    Ok(match func {
        "sum" => AggFunc::Sum(col_idx),
        "min" => AggFunc::Min(col_idx),
        "max" => AggFunc::Max(col_idx),
        "avg" => AggFunc::Avg(col_idx),
        _ => return Err("unsupported aggregate".to_string()),
    })
}

fn convert_having(
    schema: &TableSchema,
    raw: &RawHavingExpr,
    query: &AnalyticalQuery,
    output_columns: &[(String, ColumnType)],
) -> Result<FilterExpr, String> {
    match raw {
        RawHavingExpr::And(children) => {
            let mut out = Vec::with_capacity(children.len());
            for child in children {
                out.push(convert_having(schema, child, query, output_columns)?);
            }
            Ok(FilterExpr::And(out))
        }
        RawHavingExpr::Or(children) => {
            let mut out = Vec::with_capacity(children.len());
            for child in children {
                out.push(convert_having(schema, child, query, output_columns)?);
            }
            Ok(FilterExpr::Or(out))
        }
        RawHavingExpr::Not(inner) => Ok(FilterExpr::Not(Box::new(convert_having(
            schema,
            inner,
            query,
            output_columns,
        )?))),
        RawHavingExpr::Pred(pred) => {
            let out_idx = match &pred.term {
                RawHavingTerm::Column(name) => {
                    let Some(col_idx) = schema.column_index(name) else {
                        return Err(format!("unknown HAVING column {name}"));
                    };
                    let Some(pos) = query.group_by.iter().position(|&c| c == col_idx) else {
                        return Err(format!(
                            "HAVING column {name} must appear in GROUP BY"
                        ));
                    };
                    pos
                }
                RawHavingTerm::Aggregate { func, arg } => {
                    let agg = parse_agg_func(schema, func, arg)?;
                    let Some(pos) = query.aggregates.iter().position(|&a| a == agg) else {
                        return Err(
                            "HAVING aggregate must also appear in the SELECT list".to_string()
                        );
                    };
                    query.group_by.len() + pos
                }
            };
            let col_type = output_columns[out_idx].1;
            let cp = match &pred.kind {
                RawPredKind::IsNull(false) => ColumnPredicate::IsNull(out_idx),
                RawPredKind::IsNull(true) => ColumnPredicate::IsNotNull(out_idx),
                RawPredKind::Cmp(op, value) => {
                    let coerced = value
                        .coerce_for_column(col_type)
                        .map_err(|err| format!("HAVING literal: {err}"))?;
                    match op {
                        ColumnPredicateOp::Eq => ColumnPredicate::Eq(out_idx, coerced),
                        ColumnPredicateOp::Neq => ColumnPredicate::Neq(out_idx, coerced),
                        ColumnPredicateOp::Lt => ColumnPredicate::Lt(out_idx, coerced),
                        ColumnPredicateOp::Le => ColumnPredicate::Le(out_idx, coerced),
                        ColumnPredicateOp::Gt => ColumnPredicate::Gt(out_idx, coerced),
                        ColumnPredicateOp::Ge => ColumnPredicate::Ge(out_idx, coerced),
                    }
                }
            };
            Ok(FilterExpr::Pred(cp))
        }
    }
}

/// Plans SQL against `(schema, table)`. Any unsupported syntax, name/shape mismatch, or
/// semantic validation failure is reported as `RowFallback` rather than an error so the row
/// SQL engine remains the single source of truth for errors and edge semantics.
/// Cheap lexical check used only for fallback routing decisions.
pub fn starts_with_select(sql: &str) -> bool {
    let mut rest = sql;
    loop {
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix("--") {
            rest = match after.find('\n') {
                Some(idx) => &after[idx + 1..],
                None => "",
            };
        } else if let Some(after) = rest.strip_prefix("/*") {
            let Some(end) = after.find("*/") else {
                return false;
            };
            rest = &after[end + 2..];
        } else {
            break;
        }
    }
    let Some(head) = rest.get(..6) else {
        return false;
    };
    if !head.eq_ignore_ascii_case("select") {
        return false;
    }
    rest[6..]
        .chars()
        .next()
        .map_or(true, |c| !(c.is_ascii_alphanumeric() || c == '_'))
}

/// Returns the lower-cased target table of a single-statement `SELECT` if the
/// SQL text can be scanned, or `None` for non-SELECT/multi-statement/malformed
/// text. This only selects which per-table sidecar state to load; eligibility
/// and fallback semantics stay with [`plan_sql`].
pub fn single_select_table(sql: &str) -> Option<String> {
    let tokens = tokenize(sql).ok()?;
    if tokens.is_empty() {
        return None;
    }
    let semi_positions: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(i, tok)| matches!(tok, Token::Semi).then_some(i))
        .collect();
    if semi_positions.len() > 1
        || semi_positions
            .first()
            .is_some_and(|&i| i + 1 != tokens.len())
    {
        return None;
    }
    if !matches!(tokens.first(), Some(Token::Ident(s)) if s == "select") {
        return None;
    }
    let mut depth = 0usize;
    for i in 0..tokens.len() {
        match &tokens[i] {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Ident(s) if depth == 0 && s == "from" => {
                if let Some(Token::Ident(table)) = tokens.get(i + 1) {
                    return Some(table.clone());
                }
                return None;
            }
            _ => {}
        }
    }
    None
}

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
    if schema
        .columns
        .iter()
        .any(|col| col.collation != axion_schema::TextCollation::Binary)
    {
        return fallback("table has non-binary column collation; using row SQL");
    }
    let filter = match &raw.where_expr {
        Some(expr) => match convert_filter(schema, expr) {
            Ok(expr) => Some(expr),
            Err(reason) => return fallback(reason),
        },
        None => None,
    };

    let has_agg = raw
        .items
        .iter()
        .any(|item| matches!(item, SelectItem::Aggregate { .. }));
    let aggregation = has_agg || !raw.group_by.is_empty();
    let mut query = AnalyticalQuery {
        filter,
        limit: raw.limit,
        offset: raw.offset.unwrap_or(0),
        distinct: raw.distinct,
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
                    match parse_agg_func(schema, func, arg) {
                        Ok(agg) => aggs.push(agg),
                        Err(reason) => return fallback(reason),
                    }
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
                AggFunc::Sum(c) | AggFunc::Min(c) | AggFunc::Max(c) => {
                    let def = &schema.columns[c];
                    let label = match agg {
                        AggFunc::Sum(_) => "sum",
                        AggFunc::Min(_) => "min",
                        AggFunc::Max(_) => "max",
                        _ => unreachable!(),
                    };
                    columns.push((label.to_string(), def.col_type));
                }
                AggFunc::Avg(_) => columns.push(("avg".to_string(), ColumnType::Float)),
            }
        }
        if let Some(raw_having) = &raw.having {
            match convert_having(schema, raw_having, &query, &columns) {
                Ok(expr) => query.having = Some(expr),
                Err(reason) => return fallback(reason),
            }
        }
        output_columns = columns;
    } else {
        if raw.having.is_some() {
            return fallback("HAVING is only eligible with aggregation/GROUP BY");
        }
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
