//! Conservative SQL `SELECT` eligibility parser.
//!
//! Only single-table analytical selects are mapped to `AnalyticalQuery`; anything else
//! returns `SqlPlan::RowFallback` so the authoritative row SQL engine handles it (including its
//! exact error semantics). Supported shapes include projections and scalar expressions
//! (arithmetic, scalar functions, CASE, CAST), WHERE predicates with three-valued NULL logic
//! (comparisons, IS [NOT] NULL/TRUE/FALSE, LIKE/ILIKE, IN, BETWEEN, AND/OR/NOT), aggregates
//! (`COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, SUM/MIN/MAX/AVG) with GROUP BY columns or
//! expressions and HAVING over selected group/aggregate outputs, DISTINCT, ORDER BY aliases/
//! ordinals/source columns/expressions, LIMIT and OFFSET.

#[cfg(feature = "lakehouse")]
use std::collections::BTreeSet;

use axion_schema::types::{
    parse_date, parse_inet, parse_timestamp, parse_timestamptz, parse_uuid,
};
use axion_schema::{ColumnType, TableSchema, Value};

use crate::query::{
    validate_query, AggFunc, AnalyticalQuery, ColumnPredicate, CompareOp, FilterExpr, ScalarExpr,
    ScalarFunc, SortKey,
};

/// Historical SQL basis accepted by the conservative planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoricalBasis {
    Seq(u64),
    Timestamp(i64),
}

/// Result of planning one SQL text against a hybrid table.
#[derive(Debug, Clone)]
pub enum SqlPlan {
    Analytical {
        query: AnalyticalQuery,
        /// Output column names/types as the row SQL engine reports them.
        output_columns: Vec<(String, ColumnType)>,
        /// Explicit system-time basis (`AS OF n` / `FOR SYSTEM_TIME AS OF n` or timestamp).
        as_of: Option<HistoricalBasis>,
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
    Slash,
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
            b'/' => {
                tokens.push(Token::Slash);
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
enum Expr {
    Column(String),
    Literal(Value),
    Neg(Box<Expr>),
    Binary {
        op: axion_columnar::BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Func {
        func: ScalarFunc,
        args: Vec<Expr>,
    },
    Cast {
        expr: Box<Expr>,
        target: ColumnType,
    },
    Case {
        operand: Option<Box<Expr>>,
        whens: Vec<(Cond, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    Aggregate(AggCall),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum AggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AggCall {
    kind: AggKind,
    col: Option<String>,
    star: bool,
    distinct: bool,
}

#[derive(Debug, Clone)]
enum Cond {
    Compare(Expr, CompareOp, Expr),
    IsNull(Expr, bool),
    IsBool(Expr, bool, bool),
    Like(Expr, Expr, bool, bool),
    InList(Expr, Vec<Expr>, bool),
    Between(Expr, Expr, Expr, bool),
    And(Vec<Cond>),
    Or(Vec<Cond>),
    Not(Box<Cond>),
    Truthy(Expr),
}

#[derive(Debug, Clone)]
enum RawItem {
    Star,
    Expr { expr: Expr, alias: Option<String> },
}

#[derive(Debug, Clone)]
enum RawKey {
    Ordinal(usize),
    Expr(Expr),
}

#[derive(Debug, Clone)]
enum RawOrder {
    Ordinal(usize),
    Expr(Expr),
}

#[derive(Debug, Clone)]
struct RawSelect {
    distinct: bool,
    items: Vec<RawItem>,
    table: String,
    as_of: Option<HistoricalBasis>,
    where_expr: Option<Cond>,
    group_by: Vec<RawKey>,
    having: Option<Cond>,
    order_by: Vec<(RawOrder, bool)>,
    limit: Option<usize>,
    offset: Option<usize>,
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

fn scalar_func_from_name(name: &str) -> Option<ScalarFunc> {
    Some(match name {
        "lower" => ScalarFunc::Lower,
        "upper" => ScalarFunc::Upper,
        "length" => ScalarFunc::Length,
        "abs" => ScalarFunc::Abs,
        "round" => ScalarFunc::Round,
        "coalesce" => ScalarFunc::Coalesce,
        "concat" => ScalarFunc::Concat,
        "substr" => ScalarFunc::Substr,
        "trim" => ScalarFunc::Trim,
        "ltrim" => ScalarFunc::Ltrim,
        "rtrim" => ScalarFunc::Rtrim,
        _ => return None,
    })
}

fn agg_kind_from_name(name: &str) -> Option<AggKind> {
    Some(match name {
        "count" => AggKind::Count,
        "sum" => AggKind::Sum,
        "min" => AggKind::Min,
        "max" => AggKind::Max,
        "avg" => AggKind::Avg,
        _ => return None,
    })
}

fn func_name(func: ScalarFunc) -> &'static str {
    match func {
        ScalarFunc::Abs => "abs",
        ScalarFunc::Round => "round",
        ScalarFunc::Lower => "lower",
        ScalarFunc::Upper => "upper",
        ScalarFunc::Length => "length",
        ScalarFunc::Trim => "trim",
        ScalarFunc::Ltrim => "ltrim",
        ScalarFunc::Rtrim => "rtrim",
        ScalarFunc::Concat => "concat",
        ScalarFunc::Substr => "substr",
        ScalarFunc::Coalesce => "coalesce",
    }
}

fn agg_default_name(kind: &AggKind) -> &'static str {
    match kind {
        AggKind::Count => "count",
        AggKind::Sum => "sum",
        AggKind::Min => "min",
        AggKind::Max => "max",
        AggKind::Avg => "avg",
    }
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn peek_at(&self, n: usize) -> Option<&Token> {
        self.tokens.get(self.pos + n)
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

    fn next_is_ident(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(s)) if s == kw)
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

    fn parse_historical_basis(&mut self) -> Result<HistoricalBasis, String> {
        match self.next() {
            Some(Token::Int(n)) if n >= 0 => Ok(HistoricalBasis::Seq(n as u64)),
            Some(Token::Ident(kind))
                if matches!(kind.as_str(), "timestamp" | "timestamptz" | "date") =>
            {
                let Some(Token::Str(text)) = self.next() else {
                    return Err(format!("expected string literal after {kind}"));
                };
                let micros = match kind.as_str() {
                    "date" => parse_date(&text)
                        .map(|days| i64::from(days) * 86_400_000_000)
                        .ok_or_else(|| format!("invalid DATE literal '{text}'"))?,
                    "timestamptz" => parse_timestamptz(&text)
                        .ok_or_else(|| format!("invalid TIMESTAMPTZ literal '{text}'"))?,
                    _ => parse_timestamp(&text)
                        .ok_or_else(|| format!("invalid TIMESTAMP literal '{text}'"))?,
                };
                Ok(HistoricalBasis::Timestamp(micros))
            }
            other => Err(format!(
                "historical SQL requires integer sequence or TIMESTAMP/DATE literal, got {other:?}"
            )),
        }
    }

    fn parse_select(&mut self) -> Result<RawSelect, String> {
        self.expect_kw("select")?;
        let distinct = self.eat_ident("distinct");
        let mut items = Vec::new();
        loop {
            if self.eat(&Token::Star) {
                items.push(RawItem::Star);
            } else {
                let expr = self.parse_scalar_expr()?;
                let alias = if self.eat_ident("as") {
                    Some(self.expect_ident("column alias")?)
                } else {
                    None
                };
                items.push(RawItem::Expr { expr, alias });
            }
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        self.expect_kw("from")?;
        let table = self.expect_ident("table name")?;
        let as_of = if self.eat_ident("as") {
            if self.eat_ident("of") {
                Some(self.parse_historical_basis()?)
            } else {
                return Err("table aliases are not eligible".to_string());
            }
        } else if self.eat_ident("for") {
            if self.eat_ident("system_time")
                || (self.eat_ident("system") && self.eat_ident("time"))
            {
                if self.eat_ident("only") {
                    if self.eat_ident("from") {
                        return Err(
                            "FOR SYSTEM_TIME ONLY requires row history".to_string()
                        );
                    }
                } else if self.eat_ident("between") {
                    return Err("FOR SYSTEM_TIME BETWEEN requires row history".to_string());
                } else if self.eat_ident("all") {
                    return Err("FOR SYSTEM_TIME ALL requires row history".to_string());
                }
                self.expect_kw("as")?;
                self.expect_kw("of")?;
                Some(self.parse_historical_basis()?)
            } else {
                return Err("unsupported FROM clause after FOR".to_string());
            }
        } else {
            None
        };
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
                return Err("table aliases/unsupported FROM clauses are not eligible".to_string());
            }
        }
        let where_expr = if self.eat_ident("where") {
            Some(self.parse_cond()?)
        } else {
            None
        };
        let mut group_by = Vec::new();
        if self.eat_ident("group") {
            self.expect_kw("by")?;
            loop {
                group_by.push(self.parse_key_expr()?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        let having = if self.eat_ident("having") {
            Some(self.parse_cond()?)
        } else {
            None
        };
        let mut order_by = Vec::new();
        if self.eat_ident("order") {
            self.expect_kw("by")?;
            loop {
                let term = match self.peek() {
                    Some(Token::Int(n)) if *n >= 1 => {
                        let v = *n as usize;
                        self.pos += 1;
                        RawOrder::Ordinal(v)
                    }
                    Some(Token::Int(_)) => return Err("ORDER BY ordinal must be >= 1".to_string()),
                    _ => RawOrder::Expr(self.parse_scalar_expr()?),
                };
                let asc = if self.eat_ident("desc") {
                    false
                } else {
                    let _ = self.eat_ident("asc");
                    true
                };
                if let Some(Token::Ident(s)) = self.peek() {
                    if matches!(s.as_str(), "nulls" | "using" | "collate") {
                        return Err("ORDER BY NULLS/COLLATE clauses are not eligible".to_string());
                    }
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
            as_of,
            where_expr,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_key_expr(&mut self) -> Result<RawKey, String> {
        let expr = self.parse_scalar_expr()?;
        if let Expr::Literal(Value::Int(n)) = expr {
            if n >= 1 {
                return Ok(RawKey::Ordinal(n as usize));
            }
            return Err("GROUP BY ordinal must be >= 1".to_string());
        }
        Ok(RawKey::Expr(expr))
    }

    fn parse_cond(&mut self) -> Result<Cond, String> {
        let mut terms = vec![self.parse_cond_and()?];
        while self.eat_ident("or") {
            terms.push(self.parse_cond_and()?);
        }
        Ok(if terms.len() == 1 {
            terms.pop().unwrap()
        } else {
            Cond::Or(terms)
        })
    }

    fn parse_cond_and(&mut self) -> Result<Cond, String> {
        let mut terms = vec![self.parse_cond_not()?];
        while self.eat_ident("and") {
            terms.push(self.parse_cond_not()?);
        }
        Ok(if terms.len() == 1 {
            terms.pop().unwrap()
        } else {
            Cond::And(terms)
        })
    }

    fn parse_cond_not(&mut self) -> Result<Cond, String> {
        if self.eat_ident("not") {
            if self.next_is_ident("exists") {
                return Err("EXISTS subqueries are not eligible".to_string());
            }
            let inner = self.parse_cond_not()?;
            return Ok(Cond::Not(Box::new(inner)));
        }
        if self.peek() == Some(&Token::LParen) && !self.paren_followed_by_op() {
            self.pos += 1;
            let inner = self.parse_cond()?;
            if !self.eat(&Token::RParen) {
                return Err("expected ')' in predicate".to_string());
            }
            return Ok(inner);
        }
        self.parse_comparison_cond()
    }

    fn paren_followed_by_op(&self) -> bool {
        let mut depth = 0usize;
        let mut idx = self.pos;
        while let Some(tok) = self.tokens.get(idx) {
            match tok {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return matches!(
                            self.tokens.get(idx + 1),
                            Some(
                                Token::Eq
                                    | Token::Neq
                                    | Token::Lt
                                    | Token::Le
                                    | Token::Gt
                                    | Token::Ge
                                    | Token::Plus
                                    | Token::Minus
                                    | Token::Star
                                    | Token::Slash
                            )
                        ) || matches!(
                            self.tokens.get(idx + 1),
                            Some(Token::Ident(s))
                                if matches!(
                                    s.as_str(),
                                    "is" | "like" | "ilike" | "in" | "between" | "not"
                                )
                        );
                    }
                }
                _ => {}
            }
            idx += 1;
        }
        false
    }

    fn parse_comparison_cond(&mut self) -> Result<Cond, String> {
        let left = self.parse_scalar_expr()?;
        if self.eat_ident("is") {
            let negated = self.eat_ident("not");
            if self.eat_ident("null") {
                return Ok(Cond::IsNull(left, negated));
            }
            if self.eat_ident("true") {
                return Ok(Cond::IsBool(left, true, negated));
            }
            if self.eat_ident("false") {
                return Ok(Cond::IsBool(left, false, negated));
            }
            return Err("IS requires NULL, TRUE, or FALSE".to_string());
        }
        let save = self.pos;
        let mut negated = false;
        if self.next_is_ident("not") {
            if matches!(
                self.peek_at(1),
                Some(Token::Ident(s)) if matches!(s.as_str(), "like" | "ilike" | "in" | "between")
            ) {
                self.pos += 1;
                negated = true;
            }
        }
        if self.eat_ident("like") || self.eat_ident("ilike") {
            // Detect which keyword was consumed for case-insensitivity.
            let ci = matches!(self.tokens.get(self.pos.saturating_sub(1)), Some(Token::Ident(s)) if s == "ilike");
            let pattern = self.parse_scalar_expr()?;
            return Ok(Cond::Like(left, pattern, ci, negated));
        }
        if self.pos != save && !negated {
            self.pos = save;
        }
        if self.eat_ident("in") {
            if self.peek() == Some(&Token::LParen) {
                // Subquery fallback.
                if matches!(self.peek_at(1), Some(Token::Ident(s)) if s == "select") {
                    return Err("IN subqueries are not eligible".to_string());
                }
                self.pos += 1;
                if self.eat(&Token::RParen) {
                    return Err("IN list must not be empty".to_string());
                }
                let mut values = Vec::new();
                loop {
                    values.push(self.parse_scalar_expr()?);
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
                if !self.eat(&Token::RParen) {
                    return Err("expected ')' after IN list".to_string());
                }
                return Ok(Cond::InList(left, values, negated));
            }
            return Err("IN requires parentheses".to_string());
        }
        if self.eat_ident("between") {
            let low = self.parse_scalar_expr()?;
            self.expect_kw("and")?;
            let high = self.parse_scalar_expr()?;
            return Ok(Cond::Between(left, low, high, negated));
        }
        if self.pos != save && !negated {
            self.pos = save;
        }
        let op = match self.peek() {
            Some(Token::Eq) => Some(CompareOp::Eq),
            Some(Token::Neq) => Some(CompareOp::Neq),
            Some(Token::Lt) => Some(CompareOp::Lt),
            Some(Token::Le) => Some(CompareOp::Le),
            Some(Token::Gt) => Some(CompareOp::Gt),
            Some(Token::Ge) => Some(CompareOp::Ge),
            _ => None,
        };
        if let Some(op) = op {
            self.pos += 1;
            let right = self.parse_scalar_expr()?;
            if matches!(right, Expr::Literal(Value::Null)) {
                return Err("NULL comparisons are not eligible".to_string());
            }
            return Ok(Cond::Compare(left, op, right));
        }
        Ok(Cond::Truthy(left))
    }

    fn parse_scalar_expr(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_mul_expr()?;
        loop {
            let op = if self.eat(&Token::Plus) {
                axion_columnar::BinaryOp::Add
            } else if self.eat(&Token::Minus) {
                axion_columnar::BinaryOp::Sub
            } else {
                break;
            };
            let right = self.parse_mul_expr()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul_expr(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_unary_expr()?;
        loop {
            let op = if self.eat(&Token::Star) {
                axion_columnar::BinaryOp::Mul
            } else if self.eat(&Token::Slash) {
                axion_columnar::BinaryOp::Div
            } else {
                break;
            };
            let right = self.parse_unary_expr()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary_expr(&mut self) -> Result<Expr, String> {
        if self.eat(&Token::Minus) {
            let inner = self.parse_unary_expr()?;
            return Ok(match inner {
                Expr::Literal(Value::Int(v)) => Expr::Literal(Value::Int(
                    v.checked_neg()
                        .ok_or_else(|| "integer literal overflow".to_string())?,
                )),
                Expr::Literal(Value::Float(v)) => Expr::Literal(Value::Float(-v)),
                other => Expr::Neg(Box::new(other)),
            });
        }
        if self.eat(&Token::Plus) {
            return self.parse_unary_expr();
        }
        self.parse_primary_expr()
    }

    fn parse_primary_expr(&mut self) -> Result<Expr, String> {
        if self.eat(&Token::LParen) {
            if matches!(self.peek(), Some(Token::Ident(s)) if s == "select") {
                return Err("subqueries are not eligible".to_string());
            }
            let expr = self.parse_scalar_expr()?;
            if !self.eat(&Token::RParen) {
                return Err("expected ')'".to_string());
            }
            return Ok(expr);
        }
        match self.peek().cloned() {
            Some(Token::Str(_)) | Some(Token::Int(_)) | Some(Token::Float(_)) => {
                Ok(Expr::Literal(self.parse_literal()?))
            }
            Some(Token::Ident(s)) if matches!(s.as_str(), "null" | "true" | "false") => {
                Ok(Expr::Literal(self.parse_literal()?))
            }
            Some(Token::Ident(s))
                if matches!(
                    s.as_str(),
                    "date" | "timestamp" | "timestamptz" | "uuid" | "inet"
                ) && matches!(self.peek_at(1), Some(Token::Str(_))) =>
            {
                Ok(Expr::Literal(self.parse_literal()?))
            }
            Some(Token::Ident(s)) if s == "case" => {
                self.pos += 1;
                self.parse_case_expr()
            }
            Some(Token::Ident(s)) if s == "cast" && self.peek_at(1) == Some(&Token::LParen) => {
                self.pos += 2;
                let expr = self.parse_scalar_expr()?;
                self.expect_kw("as")?;
                let target = self.parse_type_name()?;
                if !self.eat(&Token::RParen) {
                    return Err("expected ')' after CAST".to_string());
                }
                Ok(Expr::Cast {
                    expr: Box::new(expr),
                    target,
                })
            }
            Some(Token::Ident(name)) => {
                self.pos += 1;
                if self.peek() == Some(&Token::LParen) {
                    if let Some(kind) = agg_kind_from_name(&name) {
                        self.pos += 1;
                        return self.parse_aggregate_call(kind);
                    }
                    if let Some(func) = scalar_func_from_name(&name) {
                        self.pos += 1;
                        let mut args = Vec::new();
                        if self.peek() != Some(&Token::RParen) {
                            loop {
                                args.push(self.parse_scalar_expr()?);
                                if self.eat(&Token::Comma) {
                                    continue;
                                }
                                break;
                            }
                        }
                        if !self.eat(&Token::RParen) {
                            return Err("expected ')' after function arguments".to_string());
                        }
                        return Ok(Expr::Func { func, args });
                    }
                    return Err(format!("unsupported function {name}"));
                }
                Ok(Expr::Column(name))
            }
            other => Err(format!("expected expression, got {other:?}")),
        }
    }

    fn parse_aggregate_call(&mut self, kind: AggKind) -> Result<Expr, String> {
        if kind == AggKind::Count && self.eat(&Token::Star) {
            if !self.eat(&Token::RParen) {
                return Err("COUNT(*) expects ')'".to_string());
            }
            return Ok(Expr::Aggregate(AggCall {
                kind,
                col: None,
                star: true,
                distinct: false,
            }));
        }
        let distinct = self.eat_ident("distinct");
        if distinct && kind != AggKind::Count {
            return Err("DISTINCT is only supported in COUNT".to_string());
        }
        if matches!(self.peek(), Some(Token::Star)) {
            return Err("COUNT(DISTINCT *) is not eligible".to_string());
        }
        let col = self.expect_ident("aggregate column")?;
        if self.eat(&Token::Comma) {
            return Err("multi-column aggregates are not eligible".to_string());
        }
        if !self.eat(&Token::RParen) {
            return Err("aggregate argument must be a single column".to_string());
        }
        Ok(Expr::Aggregate(AggCall {
            kind,
            col: Some(col),
            star: false,
            distinct,
        }))
    }

    fn parse_case_expr(&mut self) -> Result<Expr, String> {
        let operand = if self.next_is_ident("when") {
            None
        } else {
            Some(Box::new(self.parse_scalar_expr()?))
        };
        if !self.eat_ident("when") {
            return Err("expected WHEN in CASE".to_string());
        }
        let mut whens = Vec::new();
        loop {
            let cond = if let Some(operand) = &operand {
                let when_expr = self.parse_scalar_expr()?;
                Cond::Compare((**operand).clone(), CompareOp::Eq, when_expr)
            } else {
                self.parse_cond()?
            };
            self.expect_kw("then")?;
            let result = self.parse_scalar_expr()?;
            whens.push((cond, result));
            if self.eat_ident("when") {
                continue;
            }
            break;
        }
        let else_expr = if self.eat_ident("else") {
            Some(Box::new(self.parse_scalar_expr()?))
        } else {
            None
        };
        self.expect_kw("end")?;
        // Simple CASE is desugared into a searched CASE with equality comparisons;
        // this preserves SQL NULL semantics (NULL operand never matches WHEN).
        Ok(Expr::Case {
            operand: None,
            whens,
            else_expr,
        })
    }

    fn parse_type_name(&mut self) -> Result<ColumnType, String> {
        let name = self.expect_ident("type name")?;
        Ok(match name.as_str() {
            "int" | "integer" | "bigint" => ColumnType::Int,
            "float" | "real" | "double" => ColumnType::Float,
            "bool" | "boolean" => ColumnType::Bool,
            "text" | "varchar" | "char" | "string" => ColumnType::Text,
            "blob" | "bytea" | "binary" => ColumnType::Blob,
            "date" => ColumnType::Date,
            "timestamp" => ColumnType::Timestamp,
            "timestamptz" => ColumnType::TimestampTz,
            "uuid" => ColumnType::Uuid,
            "jsonb" | "json" => ColumnType::Jsonb,
            "inet" | "cidr" => ColumnType::Inet,
            "array" => ColumnType::Array,
            other => return Err(format!("unsupported type name {other}")),
        })
    }

    fn parse_literal(&mut self) -> Result<Value, String> {
        match self.next() {
            Some(Token::Int(v)) => Ok(Value::Int(v)),
            Some(Token::Float(v)) => Ok(Value::Float(v)),
            Some(Token::Str(s)) => Ok(Value::Text(s)),
            Some(Token::Ident(kw)) => match kw.as_str() {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                "null" => Ok(Value::Null),
                "date" | "timestamp" | "timestamptz" | "uuid" | "inet" => {
                    let Some(Token::Str(s)) = self.next() else {
                        return Err(format!("expected string literal after {kw}"));
                    };
                    if kw == "date" {
                        parse_date(&s)
                            .map(Value::Date)
                            .ok_or_else(|| format!("invalid DATE literal '{s}'"))
                    } else if kw == "timestamp" {
                        parse_timestamp(&s)
                            .map(Value::Timestamp)
                            .ok_or_else(|| format!("invalid TIMESTAMP literal '{s}'"))
                    } else if kw == "timestamptz" {
                        parse_timestamptz(&s)
                            .map(Value::TimestampTz)
                            .ok_or_else(|| format!("invalid TIMESTAMPTZ literal '{s}'"))
                    } else if kw == "uuid" {
                        parse_uuid(&s)
                            .map(Value::Uuid)
                            .ok_or_else(|| format!("invalid UUID literal '{s}'"))
                    } else {
                        parse_inet(&s)
                            .map(Value::Inet)
                            .ok_or_else(|| format!("invalid INET literal '{s}'"))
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

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate(_) => true,
        Expr::Column(_) | Expr::Literal(_) => false,
        Expr::Neg(inner) => contains_aggregate(inner),
        Expr::Binary { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        Expr::Func { args, .. } => args.iter().any(contains_aggregate),
        Expr::Cast { expr, .. } => contains_aggregate(expr),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_ref().is_some_and(|o| contains_aggregate(o))
                || whens.iter().any(|(c, r)| {
                    cond_contains_aggregate(c) || contains_aggregate(r)
                })
                || else_expr.as_ref().is_some_and(|e| contains_aggregate(e))
        }
    }
}

fn cond_contains_aggregate(cond: &Cond) -> bool {
    match cond {
        Cond::Compare(l, _, r) => contains_aggregate(l) || contains_aggregate(r),
        Cond::IsNull(e, _) | Cond::IsBool(e, _, _) | Cond::Truthy(e) => contains_aggregate(e),
        Cond::Like(e, p, _, _) => contains_aggregate(e) || contains_aggregate(p),
        Cond::InList(e, items, _) => {
            contains_aggregate(e) || items.iter().any(contains_aggregate)
        }
        Cond::Between(e, lo, hi, _) => {
            contains_aggregate(e) || contains_aggregate(lo) || contains_aggregate(hi)
        }
        Cond::And(items) | Cond::Or(items) => items.iter().any(cond_contains_aggregate),
        Cond::Not(inner) => cond_contains_aggregate(inner),
    }
}

fn literal_value(expr: &Expr) -> Option<Value> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        _ => None,
    }
}

fn coerce_column_literal(
    schema: &TableSchema,
    col_name: &str,
    value: &Value,
) -> Result<Value, String> {
    let idx = schema
        .column_index(col_name)
        .ok_or_else(|| format!("unknown column {col_name}"))?;
    value
        .coerce_for_column(schema.columns[idx].col_type)
        .map_err(|err| format!("literal coercion for {col_name}: {err}"))
}

fn flip_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Neq => CompareOp::Neq,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

fn compile_scalar_expr(schema: &TableSchema, expr: &Expr) -> Result<ScalarExpr, String> {
    match expr {
        Expr::Column(name) => {
            let idx = schema
                .column_index(name)
                .ok_or_else(|| format!("unknown column {name}"))?;
            Ok(ScalarExpr::Column(idx))
        }
        Expr::Literal(v) => Ok(ScalarExpr::Literal(v.clone())),
        Expr::Neg(inner) => Ok(ScalarExpr::Neg(Box::new(compile_scalar_expr(schema, inner)?))),
        Expr::Binary { op, left, right } => Ok(ScalarExpr::Binary {
            op: *op,
            left: Box::new(compile_scalar_expr(schema, left)?),
            right: Box::new(compile_scalar_expr(schema, right)?),
        }),
        Expr::Func { func, args } => {
            let args = args
                .iter()
                .map(|a| compile_scalar_expr(schema, a))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ScalarExpr::Func {
                func: *func,
                args,
            })
        }
        Expr::Cast { expr, target } => Ok(ScalarExpr::Cast {
            expr: Box::new(compile_scalar_expr(schema, expr)?),
            target: *target,
        }),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let operand = match operand {
                Some(o) => Some(Box::new(compile_scalar_expr(schema, o)?)),
                None => None,
            };
            let mut out_whens = Vec::with_capacity(whens.len());
            for (cond, result) in whens {
                out_whens.push((
                    compile_source_cond_scalar(schema, cond)?,
                    compile_scalar_expr(schema, result)?,
                ));
            }
            let else_expr = match else_expr {
                Some(e) => Some(Box::new(compile_scalar_expr(schema, e)?)),
                None => None,
            };
            Ok(ScalarExpr::Case {
                operand,
                whens: out_whens,
                else_expr,
            })
        }
        Expr::Aggregate(_) => Err("aggregate is not allowed in this expression".to_string()),
    }
}

fn compile_source_compare_scalar(
    schema: &TableSchema,
    left: &Expr,
    op: CompareOp,
    right: &Expr,
) -> Result<ScalarExpr, String> {
    let left_scalar = match (left, right) {
        (Expr::Column(name), _) if literal_value(right).is_some() => {
            let v = coerce_column_literal(schema, name, &literal_value(right).unwrap())?;
            return Ok(ScalarExpr::compare(
                compile_scalar_expr(schema, left)?,
                op,
                ScalarExpr::Literal(v),
            ));
        }
        (_, Expr::Column(name)) if literal_value(left).is_some() => {
            let v = coerce_column_literal(schema, name, &literal_value(left).unwrap())?;
            return Ok(ScalarExpr::compare(
                ScalarExpr::Literal(v),
                flip_op(op),
                compile_scalar_expr(schema, right)?,
            ));
        }
        _ => compile_scalar_expr(schema, left)?,
    };
    let right_scalar = compile_scalar_expr(schema, right)?;
    Ok(ScalarExpr::compare(left_scalar, op, right_scalar))
}

fn compile_source_cond_scalar(schema: &TableSchema, cond: &Cond) -> Result<ScalarExpr, String> {
    Ok(match cond {
        Cond::Compare(l, op, r) => compile_source_compare_scalar(schema, l, *op, r)?,
        Cond::IsNull(e, negated) => ScalarExpr::is_null(compile_scalar_expr(schema, e)?, *negated),
        Cond::IsBool(e, value, negated) => {
            ScalarExpr::is_bool(compile_scalar_expr(schema, e)?, *value, *negated)
        }
        Cond::Like(e, p, ci, negated) => ScalarExpr::like(
            compile_scalar_expr(schema, e)?,
            compile_scalar_expr(schema, p)?,
            *ci,
            *negated,
        ),
        Cond::InList(e, items, negated) => {
            let target = compile_scalar_expr(schema, e)?;
            let mut ors = Vec::new();
            for item in items {
                let cmp = match (e, literal_value(item)) {
                    (Expr::Column(name), Some(v)) => {
                        let v = coerce_column_literal(schema, name, &v)?;
                        ScalarExpr::compare(
                            target.clone(),
                            CompareOp::Eq,
                            ScalarExpr::Literal(v),
                        )
                    }
                    _ => ScalarExpr::compare(
                        target.clone(),
                        CompareOp::Eq,
                        compile_scalar_expr(schema, item)?,
                    ),
                };
                ors.push(cmp);
            }
            let mut acc = ors.into_iter();
            let first = acc.next().ok_or_else(|| "empty IN list".to_string())?;
            let mut out = first;
            for next in acc {
                out = ScalarExpr::logical_or(out, next);
            }
            if *negated {
                ScalarExpr::logical_not(out)
            } else {
                out
            }
        }
        Cond::Between(e, low, high, negated) => {
            let ge = compile_source_compare_scalar(schema, e, CompareOp::Ge, low)?;
            let le = compile_source_compare_scalar(schema, e, CompareOp::Le, high)?;
            let between = ScalarExpr::logical_and(ge, le);
            if *negated {
                ScalarExpr::logical_not(between)
            } else {
                between
            }
        }
        Cond::And(items) => {
            let mut it = items.iter();
            let first = compile_source_cond_scalar(
                schema,
                it.next().ok_or_else(|| "empty AND".to_string())?,
            )?;
            let mut out = first;
            for item in it {
                out = ScalarExpr::logical_and(out, compile_source_cond_scalar(schema, item)?);
            }
            out
        }
        Cond::Or(items) => {
            let mut it = items.iter();
            let first = compile_source_cond_scalar(
                schema,
                it.next().ok_or_else(|| "empty OR".to_string())?,
            )?;
            let mut out = first;
            for item in it {
                out = ScalarExpr::logical_or(out, compile_source_cond_scalar(schema, item)?);
            }
            out
        }
        Cond::Not(inner) => ScalarExpr::logical_not(compile_source_cond_scalar(schema, inner)?),
        Cond::Truthy(expr) => {
            ScalarExpr::is_bool(compile_scalar_expr(schema, expr)?, true, false)
        }
    })
}

fn compile_filter(
    schema: &TableSchema,
    cond: &Cond,
) -> Result<FilterExpr, String> {
    Ok(match cond {
        Cond::And(items) => FilterExpr::And(
            items
                .iter()
                .map(|c| compile_filter(schema, c))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Cond::Or(items) => FilterExpr::Or(
            items
                .iter()
                .map(|c| compile_filter(schema, c))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Cond::Not(inner) => FilterExpr::Not(Box::new(compile_filter(schema, inner)?)),
        Cond::Truthy(expr) => match expr {
            Expr::Column(name) => {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                if schema.columns[idx].col_type != ColumnType::Bool {
                    return Err(format!("WHERE {name} requires a BOOL column"));
                }
                FilterExpr::Pred(ColumnPredicate::IsBool {
                    col: idx,
                    value: true,
                    negated: false,
                })
            }
            other => FilterExpr::ScalarIsBool {
                expr: compile_scalar_expr(schema, other)?,
                value: true,
                negated: false,
            },
        },
        Cond::Compare(left, op, right) => {
            let left_col = match left {
                Expr::Column(name) => Some((
                    name.clone(),
                    schema
                        .column_index(name)
                        .ok_or_else(|| format!("unknown column {name}"))?,
                )),
                _ => None,
            };
            let right_col = match right {
                Expr::Column(name) => Some((
                    name.clone(),
                    schema
                        .column_index(name)
                        .ok_or_else(|| format!("unknown column {name}"))?,
                )),
                _ => None,
            };
            if let (Some((name, idx)), Some(lit)) = (&left_col, literal_value(right)) {
                let v = coerce_column_literal(schema, name, &lit)?;
                FilterExpr::Pred(match op {
                    CompareOp::Eq => ColumnPredicate::Eq(*idx, v),
                    CompareOp::Neq => ColumnPredicate::Neq(*idx, v),
                    CompareOp::Lt => ColumnPredicate::Lt(*idx, v),
                    CompareOp::Le => ColumnPredicate::Le(*idx, v),
                    CompareOp::Gt => ColumnPredicate::Gt(*idx, v),
                    CompareOp::Ge => ColumnPredicate::Ge(*idx, v),
                })
            } else if let (Some((name, idx)), Some(lit)) = (&right_col, literal_value(left)) {
                let v = coerce_column_literal(schema, name, &lit)?;
                FilterExpr::Pred(match flip_op(*op) {
                    CompareOp::Eq => ColumnPredicate::Eq(*idx, v),
                    CompareOp::Neq => ColumnPredicate::Neq(*idx, v),
                    CompareOp::Lt => ColumnPredicate::Lt(*idx, v),
                    CompareOp::Le => ColumnPredicate::Le(*idx, v),
                    CompareOp::Gt => ColumnPredicate::Gt(*idx, v),
                    CompareOp::Ge => ColumnPredicate::Ge(*idx, v),
                })
            } else {
                FilterExpr::ScalarCompare {
                    left: compile_scalar_expr(schema, left)?,
                    op: *op,
                    right: compile_scalar_expr(schema, right)?,
                }
            }
        }
        Cond::IsNull(expr, negated) => match expr {
            Expr::Column(name) => {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                FilterExpr::Pred(if *negated {
                    ColumnPredicate::IsNotNull(idx)
                } else {
                    ColumnPredicate::IsNull(idx)
                })
            }
            other => FilterExpr::ScalarIsNull {
                expr: compile_scalar_expr(schema, other)?,
                negated: *negated,
            },
        },
        Cond::IsBool(expr, value, negated) => match expr {
            Expr::Column(name) => {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                if schema.columns[idx].col_type != ColumnType::Bool {
                    return Err(format!("IS TRUE/FALSE requires a BOOL column, got {name}"));
                }
                FilterExpr::Pred(ColumnPredicate::IsBool {
                    col: idx,
                    value: *value,
                    negated: *negated,
                })
            }
            other => FilterExpr::ScalarIsBool {
                expr: compile_scalar_expr(schema, other)?,
                value: *value,
                negated: *negated,
            },
        },
        Cond::Like(expr, pattern, ci, negated) => {
            if let (Expr::Column(name), Some(Value::Text(pat))) =
                (expr, literal_value(pattern))
            {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                if schema.columns[idx].col_type != ColumnType::Text {
                    return Err(format!("LIKE requires a TEXT column, got {name}"));
                }
                FilterExpr::Pred(ColumnPredicate::Like {
                    col: idx,
                    pattern: pat,
                    case_insensitive: *ci,
                    negated: *negated,
                })
            } else {
                FilterExpr::ScalarLike {
                    expr: compile_scalar_expr(schema, expr)?,
                    pattern: compile_scalar_expr(schema, pattern)?,
                    case_insensitive: *ci,
                    negated: *negated,
                }
            }
        }
        Cond::InList(expr, items, negated) => {
            if let Expr::Column(name) = expr {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                let mut values = Vec::with_capacity(items.len());
                let mut all_literal = true;
                for item in items {
                    match literal_value(item) {
                        Some(v) => values.push(coerce_column_literal(schema, name, &v)?),
                        None => {
                            all_literal = false;
                            break;
                        }
                    }
                }
                if all_literal {
                    FilterExpr::Pred(ColumnPredicate::In {
                        col: idx,
                        values,
                        negated: *negated,
                    })
                } else {
                    compile_filter(
                        schema,
                        &desugar_in(expr, items, *negated),
                    )?
                }
            } else {
                compile_filter(schema, &desugar_in(expr, items, *negated))?
            }
        }
        Cond::Between(expr, low, high, negated) => {
            if let Expr::Column(name) = expr {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| format!("unknown column {name}"))?;
                if let (Some(lo), Some(hi)) = (literal_value(low), literal_value(high)) {
                    let lowv = coerce_column_literal(schema, name, &lo)?;
                    let highv = coerce_column_literal(schema, name, &hi)?;
                    FilterExpr::Pred(ColumnPredicate::Between {
                        col: idx,
                        low: lowv,
                        high: highv,
                        negated: *negated,
                    })
                } else {
                    compile_filter(schema, &desugar_between(expr, low, high, *negated))?
                }
            } else {
                compile_filter(schema, &desugar_between(expr, low, high, *negated))?
            }
        }
    })
}

fn desugar_in(expr: &Expr, items: &[Expr], negated: bool) -> Cond {
    let compares = items
        .iter()
        .map(|item| Cond::Compare(expr.clone(), CompareOp::Eq, item.clone()))
        .collect::<Vec<_>>();
    let inner = if compares.len() == 1 {
        compares.into_iter().next().unwrap()
    } else {
        Cond::Or(compares)
    };
    if negated {
        Cond::Not(Box::new(inner))
    } else {
        inner
    }
}

fn desugar_between(expr: &Expr, low: &Expr, high: &Expr, negated: bool) -> Cond {
    let inner = Cond::And(vec![
        Cond::Compare(expr.clone(), CompareOp::Ge, low.clone()),
        Cond::Compare(expr.clone(), CompareOp::Le, high.clone()),
    ]);
    if negated {
        Cond::Not(Box::new(inner))
    } else {
        inner
    }
}

fn compile_agg(schema: &TableSchema, call: &AggCall) -> Result<AggFunc, String> {
    match call.kind {
        AggKind::Count if call.star => Ok(AggFunc::Count),
        AggKind::Count => {
            let col = call
                .col
                .as_ref()
                .ok_or_else(|| "COUNT requires a column".to_string())?;
            let idx = schema
                .column_index(col)
                .ok_or_else(|| format!("unknown aggregate column {col}"))?;
            if call.distinct {
                Ok(AggFunc::CountDistinct(idx))
            } else {
                Ok(AggFunc::CountCol(idx))
            }
        }
        _ => {
            if call.star || call.distinct {
                return Err("unsupported aggregate shape".to_string());
            }
            let col = call
                .col
                .as_ref()
                .ok_or_else(|| "aggregate requires a column".to_string())?;
            let idx = schema
                .column_index(col)
                .ok_or_else(|| format!("unknown aggregate column {col}"))?;
            Ok(match call.kind {
                AggKind::Sum => AggFunc::Sum(idx),
                AggKind::Min => AggFunc::Min(idx),
                AggKind::Max => AggFunc::Max(idx),
                AggKind::Avg => AggFunc::Avg(idx),
                AggKind::Count => unreachable!(),
            })
        }
    }
}

fn default_output_name(expr: &Expr) -> String {
    match expr {
        Expr::Column(name) => name.clone(),
        Expr::Func { func, .. } => func_name(*func).to_string(),
        Expr::Aggregate(call) => agg_default_name(&call.kind).to_string(),
        Expr::Case { .. } => "case".to_string(),
        Expr::Cast { .. } => "cast".to_string(),
        _ => "?column?".to_string(),
    }
}

fn schema_pairs(schema: &TableSchema) -> Vec<(String, ColumnType)> {
    schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect()
}

fn group_output_column(
    schema: &TableSchema,
    expr: &Expr,
    name: &str,
) -> Result<(String, ColumnType), String> {
    let ty = match expr {
        Expr::Column(col) => {
            let idx = schema
                .column_index(col)
                .ok_or_else(|| format!("unknown column {col}"))?;
            schema.columns[idx].col_type
        }
        other => {
            let scalar = compile_scalar_expr(schema, other)?;
            axion_columnar::infer_expr_type(&schema_pairs(schema), &scalar)
                .map_err(|e| format!("select expression type: {e}"))?
        }
    };
    Ok((name.to_string(), ty))
}

fn agg_output_column(
    schema: &TableSchema,
    call: &AggCall,
    agg: AggFunc,
) -> Result<(String, ColumnType), String> {
    let ty = match agg {
        AggFunc::Count | AggFunc::CountCol(_) | AggFunc::CountDistinct(_) => ColumnType::Int,
        AggFunc::Avg(_) => ColumnType::Float,
        AggFunc::Sum(c) | AggFunc::Min(c) | AggFunc::Max(c) => schema.columns[c].col_type,
    };
    let name = match call.kind {
        AggKind::Count => "count".to_string(),
        AggKind::Sum => "sum".to_string(),
        AggKind::Min => "min".to_string(),
        AggKind::Max => "max".to_string(),
        AggKind::Avg => "avg".to_string(),
    };
    Ok((name, ty))
}

/// Resolves HAVING/ORDER expressions against the output columns of an aggregate query.
struct OutputResolver<'a> {
    schema: &'a TableSchema,
    query: &'a AnalyticalQuery,
    names: &'a [String],
    group_source_exprs: Vec<ScalarExpr>,
}

impl<'a> OutputResolver<'a> {
    fn ngroups(&self) -> usize {
        self.names.len().saturating_sub(self.query.aggregates.len())
    }

    fn resolve_scalar(&self, expr: &Expr) -> Result<ScalarExpr, String> {
        // Exact match against a grouped source expression.
        if !contains_aggregate(expr) {
            if let Ok(compiled) = compile_scalar_expr(self.schema, expr) {
                if let Some(pos) = self
                    .group_source_exprs
                    .iter()
                    .position(|g| *g == compiled)
                {
                    return Ok(ScalarExpr::Column(pos));
                }
            }
        }
        match expr {
            Expr::Aggregate(call) => {
                let agg = compile_agg(self.schema, call)?;
                let pos = self
                    .query
                    .aggregates
                    .iter()
                    .position(|&a| a == agg)
                    .ok_or_else(|| {
                        "HAVING/ORDER aggregate must also appear in the SELECT list".to_string()
                    })?;
                Ok(ScalarExpr::Column(self.ngroups() + pos))
            }
            Expr::Column(name) => {
                if let Some(pos) = self.names.iter().position(|n| n == name) {
                    return Ok(ScalarExpr::Column(pos));
                }
                // Plain grouped source column mapping.
                if let Some(idx) = self.schema.column_index(name) {
                    if let Some(pos) = self
                        .group_source_exprs
                        .iter()
                        .position(|g| *g == ScalarExpr::Column(idx))
                    {
                        return Ok(ScalarExpr::Column(pos));
                    }
                }
                Err(format!(
                    "HAVING/ORDER column {name} is not a grouped/selected output"
                ))
            }
            Expr::Literal(v) => Ok(ScalarExpr::Literal(v.clone())),
            Expr::Neg(inner) => Ok(ScalarExpr::Neg(Box::new(self.resolve_scalar(inner)?))),
            Expr::Binary { op, left, right } => Ok(ScalarExpr::Binary {
                op: *op,
                left: Box::new(self.resolve_scalar(left)?),
                right: Box::new(self.resolve_scalar(right)?),
            }),
            Expr::Func { func, args } => {
                let args = args
                    .iter()
                    .map(|a| self.resolve_scalar(a))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ScalarExpr::Func {
                    func: *func,
                    args,
                })
            }
            Expr::Cast { expr, target } => Ok(ScalarExpr::Cast {
                expr: Box::new(self.resolve_scalar(expr)?),
                target: *target,
            }),
            Expr::Case {
                operand,
                whens,
                else_expr,
            } => {
                let operand = match operand {
                    Some(o) => Some(Box::new(self.resolve_scalar(o)?)),
                    None => None,
                };
                let mut out_whens = Vec::with_capacity(whens.len());
                for (cond, result) in whens {
                    out_whens.push((self.resolve_cond_scalar(cond)?, self.resolve_scalar(result)?));
                }
                let else_expr = match else_expr {
                    Some(e) => Some(Box::new(self.resolve_scalar(e)?)),
                    None => None,
                };
                Ok(ScalarExpr::Case {
                    operand,
                    whens: out_whens,
                    else_expr,
                })
            }
        }
    }

    fn resolve_cond_scalar(&self, cond: &Cond) -> Result<ScalarExpr, String> {
        Ok(match cond {
            Cond::Compare(l, op, r) => ScalarExpr::compare(
                self.resolve_scalar(l)?,
                *op,
                self.resolve_scalar(r)?,
            ),
            Cond::IsNull(e, negated) => ScalarExpr::is_null(self.resolve_scalar(e)?, *negated),
            Cond::IsBool(e, value, negated) => {
                ScalarExpr::is_bool(self.resolve_scalar(e)?, *value, *negated)
            }
            Cond::Like(e, p, ci, negated) => ScalarExpr::like(
                self.resolve_scalar(e)?,
                self.resolve_scalar(p)?,
                *ci,
                *negated,
            ),
            Cond::InList(e, items, negated) => {
                let target = self.resolve_scalar(e)?;
                let mut out = None;
                for item in items {
                    let cmp = ScalarExpr::compare(
                        target.clone(),
                        CompareOp::Eq,
                        self.resolve_scalar(item)?,
                    );
                    out = Some(match out {
                        None => cmp,
                        Some(prev) => ScalarExpr::logical_or(prev, cmp),
                    });
                }
                let inner = out.ok_or_else(|| "empty IN list".to_string())?;
                if *negated {
                    ScalarExpr::logical_not(inner)
                } else {
                    inner
                }
            }
            Cond::Between(e, low, high, negated) => {
                let e = self.resolve_scalar(e)?;
                let ge = ScalarExpr::compare(e.clone(), CompareOp::Ge, self.resolve_scalar(low)?);
                let le = ScalarExpr::compare(e, CompareOp::Le, self.resolve_scalar(high)?);
                let inner = ScalarExpr::logical_and(ge, le);
                if *negated {
                    ScalarExpr::logical_not(inner)
                } else {
                    inner
                }
            }
            Cond::And(items) => {
                let mut it = items.iter();
                let first = self.resolve_cond_scalar(
                    it.next().ok_or_else(|| "empty AND".to_string())?,
                )?;
                let mut out = first;
                for item in it {
                    out = ScalarExpr::logical_and(out, self.resolve_cond_scalar(item)?);
                }
                out
            }
            Cond::Or(items) => {
                let mut it = items.iter();
                let first = self.resolve_cond_scalar(
                    it.next().ok_or_else(|| "empty OR".to_string())?,
                )?;
                let mut out = first;
                for item in it {
                    out = ScalarExpr::logical_or(out, self.resolve_cond_scalar(item)?);
                }
                out
            }
            Cond::Not(inner) => ScalarExpr::logical_not(self.resolve_cond_scalar(inner)?),
            Cond::Truthy(e) => ScalarExpr::is_bool(self.resolve_scalar(e)?, true, false),
        })
    }

    fn resolve_cond(&self, cond: &Cond) -> Result<FilterExpr, String> {
        Ok(match cond {
            Cond::And(items) => FilterExpr::And(
                items
                    .iter()
                    .map(|c| self.resolve_cond(c))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Cond::Or(items) => FilterExpr::Or(
                items
                    .iter()
                    .map(|c| self.resolve_cond(c))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Cond::Not(inner) => FilterExpr::Not(Box::new(self.resolve_cond(inner)?)),
            Cond::Compare(left, op, right) => {
                if let Some(lit) = literal_value(right) {
                    if let Ok(ScalarExpr::Column(idx)) = self.resolve_output_column(left) {
                        return Ok(FilterExpr::Pred(match op {
                            CompareOp::Eq => ColumnPredicate::Eq(idx, lit),
                            CompareOp::Neq => ColumnPredicate::Neq(idx, lit),
                            CompareOp::Lt => ColumnPredicate::Lt(idx, lit),
                            CompareOp::Le => ColumnPredicate::Le(idx, lit),
                            CompareOp::Gt => ColumnPredicate::Gt(idx, lit),
                            CompareOp::Ge => ColumnPredicate::Ge(idx, lit),
                        }));
                    }
                }
                FilterExpr::ScalarCompare {
                    left: self.resolve_scalar(left)?,
                    op: *op,
                    right: self.resolve_scalar(right)?,
                }
            }
            Cond::IsNull(expr, negated) => {
                if let Ok(ScalarExpr::Column(idx)) = self.resolve_output_column(expr) {
                    FilterExpr::Pred(if *negated {
                        ColumnPredicate::IsNotNull(idx)
                    } else {
                        ColumnPredicate::IsNull(idx)
                    })
                } else {
                    FilterExpr::ScalarIsNull {
                        expr: self.resolve_scalar(expr)?,
                        negated: *negated,
                    }
                }
            }
            Cond::IsBool(expr, value, negated) => {
                if let Ok(ScalarExpr::Column(idx)) = self.resolve_output_column(expr) {
                    FilterExpr::Pred(ColumnPredicate::IsBool {
                        col: idx,
                        value: *value,
                        negated: *negated,
                    })
                } else {
                    FilterExpr::ScalarIsBool {
                        expr: self.resolve_scalar(expr)?,
                        value: *value,
                        negated: *negated,
                    }
                }
            }
            Cond::Like(expr, pattern, ci, negated) => {
                if let (Ok(ScalarExpr::Column(idx)), Some(Value::Text(pat))) =
                    (self.resolve_output_column(expr), literal_value(pattern))
                {
                    FilterExpr::Pred(ColumnPredicate::Like {
                        col: idx,
                        pattern: pat,
                        case_insensitive: *ci,
                        negated: *negated,
                    })
                } else {
                    FilterExpr::ScalarLike {
                        expr: self.resolve_scalar(expr)?,
                        pattern: self.resolve_scalar(pattern)?,
                        case_insensitive: *ci,
                        negated: *negated,
                    }
                }
            }
            Cond::InList(expr, items, negated) => {
                if let Ok(ScalarExpr::Column(idx)) = self.resolve_output_column(expr) {
                    let mut values = Vec::new();
                    let mut ok = true;
                    for item in items {
                        match self.resolve_scalar(item) {
                            Ok(ScalarExpr::Literal(v)) => values.push(v),
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        return Ok(FilterExpr::Pred(ColumnPredicate::In {
                            col: idx,
                            values,
                            negated: *negated,
                        }));
                    }
                }
                let target = self.resolve_scalar(expr)?;
                let mut ors = Vec::new();
                for item in items {
                    ors.push(FilterExpr::ScalarCompare {
                        left: target.clone(),
                        op: CompareOp::Eq,
                        right: self.resolve_scalar(item)?,
                    });
                }
                let inner = if ors.len() == 1 {
                    ors.pop().unwrap()
                } else {
                    FilterExpr::Or(ors)
                };
                if *negated {
                    FilterExpr::Not(Box::new(inner))
                } else {
                    inner
                }
            }
            Cond::Between(expr, low, high, negated) => {
                if let (Ok(ScalarExpr::Column(idx)), Ok(ScalarExpr::Literal(lo)), Ok(ScalarExpr::Literal(hi))) =
                    (
                        self.resolve_output_column(expr),
                        self.resolve_scalar(low),
                        self.resolve_scalar(high),
                    )
                {
                    FilterExpr::Pred(ColumnPredicate::Between {
                        col: idx,
                        low: lo,
                        high: hi,
                        negated: *negated,
                    })
                } else {
                    let target = self.resolve_scalar(expr)?;
                    let inner = FilterExpr::And(vec![
                        FilterExpr::ScalarCompare {
                            left: target.clone(),
                            op: CompareOp::Ge,
                            right: self.resolve_scalar(low)?,
                        },
                        FilterExpr::ScalarCompare {
                            left: target,
                            op: CompareOp::Le,
                            right: self.resolve_scalar(high)?,
                        },
                    ]);
                    if *negated {
                        FilterExpr::Not(Box::new(inner))
                    } else {
                        inner
                    }
                }
            }
            Cond::Truthy(expr) => {
                if let Ok(ScalarExpr::Column(idx)) = self.resolve_output_column(expr) {
                    FilterExpr::Pred(ColumnPredicate::IsBool {
                        col: idx,
                        value: true,
                        negated: false,
                    })
                } else {
                    FilterExpr::ScalarIsBool {
                        expr: self.resolve_scalar(expr)?,
                        value: true,
                        negated: false,
                    }
                }
            }
        })
    }

    fn resolve_output_column(&self, expr: &Expr) -> Result<ScalarExpr, String> {
        let scalar = self.resolve_scalar(expr)?;
        match scalar {
            ScalarExpr::Column(idx) => Ok(ScalarExpr::Column(idx)),
            _ => Err("not a direct output column".to_string()),
        }
    }
}

fn plan_sql_inner(
    schema: &TableSchema,
    table: &str,
    sql: &str,
) -> Result<(AnalyticalQuery, Vec<(String, ColumnType)>, Option<HistoricalBasis>), String> {
    let tokens = tokenize(sql)?;
    if tokens.is_empty() {
        return Err("empty SQL".to_string());
    }
    let mut parser = Parser { tokens, pos: 0 };
    let raw = parser.parse_select()?;
    if raw.table != table {
        return Err(format!(
            "table mismatch: SQL references \"{}\", hybrid table is \"{}\"",
            raw.table, table
        ));
    }
    if schema
        .columns
        .iter()
        .any(|col| col.collation != axion_schema::TextCollation::Binary)
    {
        return Err("table has non-binary column collation; using row SQL".to_string());
    }
    let filter = match &raw.where_expr {
        Some(cond) => Some(compile_filter(schema, cond)?),
        None => None,
    };

    let has_agg = raw
        .items
        .iter()
        .any(|item| matches!(item, RawItem::Expr { expr: Expr::Aggregate(_), .. }));
    let nested_agg = raw.items.iter().any(|item| match item {
        RawItem::Star => false,
        RawItem::Expr { expr, .. } => !matches!(expr, Expr::Aggregate(_)) && contains_aggregate(expr),
    });
    if nested_agg {
        return Err("nested aggregate expressions are not eligible".to_string());
    }
    let aggregation = has_agg || !raw.group_by.is_empty();

    let mut query = AnalyticalQuery {
        filter,
        limit: raw.limit,
        offset: raw.offset.unwrap_or(0),
        distinct: raw.distinct,
        ..AnalyticalQuery::default()
    };
    let mut output_columns: Vec<(String, ColumnType)> = Vec::new();

    if !aggregation {
        if raw.having.is_some() {
            return Err("HAVING requires aggregation/GROUP BY".to_string());
        }
        if raw.items.len() == 1 && matches!(raw.items[0], RawItem::Star) {
            output_columns = schema
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            // query.projection stays None (all columns)
        } else {
            if raw.items.is_empty() {
                return Err("empty projection".to_string());
            }
            if raw
                .items
                .iter()
                .any(|item| matches!(item, RawItem::Star))
            {
                return Err("SELECT * cannot be combined with other items".to_string());
            }
            let mut exprs = Vec::with_capacity(raw.items.len());
            for item in &raw.items {
                let RawItem::Expr { expr, alias } = item else {
                    unreachable!()
                };
                if contains_aggregate(expr) {
                    return Err("aggregate in non-aggregate query".to_string());
                }
                let scalar = compile_scalar_expr(schema, expr)?;
                let ty = axion_columnar::infer_expr_type(&schema_pairs(schema), &scalar)
                    .map_err(|e| format!("select expression type: {e}"))?;
                let name = alias.clone().unwrap_or_else(|| default_output_name(expr));
                output_columns.push((name.clone(), ty));
                exprs.push((name, scalar));
            }
            query.select_exprs = exprs;
        }
    } else {
        if raw
            .items
            .iter()
            .any(|item| matches!(item, RawItem::Star))
        {
            return Err("SELECT * with aggregates/GROUP BY".to_string());
        }
        let mut plain_exprs: Vec<(Expr, String, String)> = Vec::new();
        let mut agg_calls: Vec<(AggCall, AggFunc, String)> = Vec::new();
        let mut seen_agg = false;
        for item in &raw.items {
            let RawItem::Expr { expr, alias } = item else {
                unreachable!()
            };
            match expr {
                Expr::Aggregate(call) => {
                    seen_agg = true;
                    let agg = compile_agg(schema, call)?;
                    let (default_name, ty) = agg_output_column(schema, call, agg)?;
                    let name = alias.clone().unwrap_or(default_name);
                    output_columns.push((name.clone(), ty));
                    agg_calls.push((call.clone(), agg, name));
                }
                other => {
                    if seen_agg {
                        return Err("plain column after aggregate in SELECT list".to_string());
                    }
                    if contains_aggregate(other) {
                        return Err("nested aggregate in SELECT expression".to_string());
                    }
                    let default_name = default_output_name(other);
                    let name = alias.clone().unwrap_or_else(|| default_name.clone());
                    let (_, ty) = group_output_column(schema, other, &name)?;
                    output_columns.push((name.clone(), ty));
                    plain_exprs.push((other.clone(), name.clone(), default_name));
                }
            }
        }
        // Resolve GROUP BY keys (ordinals and select aliases supported).
        let mut group_exprs: Vec<Expr> = Vec::with_capacity(raw.group_by.len());
        for key in &raw.group_by {
            match key {
                RawKey::Ordinal(n) => {
                    let path = n - 1;
                    let Some((expr, _, _)) = plain_exprs.get(path) else {
                        return Err("GROUP BY ordinal does not reference a plain SELECT item".to_string());
                    };
                    group_exprs.push(expr.clone());
                }
                RawKey::Expr(Expr::Column(name)) => {
                    if schema.column_index(name).is_none() {
                        if let Some((expr, _, _)) = plain_exprs
                            .iter()
                            .find(|(_, alias, _)| alias == name)
                        {
                            group_exprs.push(expr.clone());
                            continue;
                        }
                    }
                    group_exprs.push(Expr::Column(name.clone()));
                }
                RawKey::Expr(other) => group_exprs.push(other.clone()),
            }
        }
        if group_exprs.is_empty() && !plain_exprs.is_empty() {
            return Err("SELECT column must participate in GROUP BY".to_string());
        }
        if group_exprs.len() != plain_exprs.len() {
            return Err(
                "SELECT group columns must match GROUP BY keys exactly (no extra/unselected keys)"
                    .to_string(),
            );
        }
        // Compile group expressions and match as a set with selected plain expressions.
        let mut compiled_groups: Vec<(ScalarExpr, Expr, String, String)> = Vec::new();
        for (idx, gexpr) in group_exprs.iter().enumerate() {
            let scalar = compile_scalar_expr(schema, gexpr)?;
            let unknown = format!("__group_{idx}");
            compiled_groups.push((scalar, gexpr.clone(), unknown.clone(), unknown));
        }
        let mut used = vec![false; compiled_groups.len()];
        let mut ordered_groups: Vec<(ScalarExpr, Expr, String, String)> = Vec::new();
        for (expr, name, default_name) in &plain_exprs {
            let scalar = compile_scalar_expr(schema, expr)?;
            let Some(pos) = compiled_groups
                .iter()
                .enumerate()
                .position(|(i, (g, _, _, _))| !used[i] && *g == scalar)
            else {
                return Err(
                    "each SELECT group expression must appear in GROUP BY".to_string(),
                );
            };
            used[pos] = true;
            let gexpr = compiled_groups[pos].1.clone();
            ordered_groups.push((scalar, gexpr, name.clone(), default_name.clone()));
        }
        if used.iter().any(|u| !*u) {
            return Err("GROUP BY contains expressions not selected".to_string());
        }
        let all_plain_columns = ordered_groups
            .iter()
            .all(|(_, e, _, _)| matches!(e, Expr::Column(_)));
        if all_plain_columns {
            let mut cols = Vec::with_capacity(ordered_groups.len());
            for (_, e, _, _) in &ordered_groups {
                let Expr::Column(name) = e else { unreachable!() };
                cols.push(
                    schema
                        .column_index(name)
                        .ok_or_else(|| format!("unknown GROUP BY column {name}"))?,
                );
            }
            query.group_by = cols;
        } else {
            query.group_by_exprs = ordered_groups
                .iter()
                .map(|(scalar, _, name, _)| (name.clone(), scalar.clone()))
                .collect();
        }
        for (_, agg, _) in &agg_calls {
            query.aggregates.push(*agg);
        }
        if let Some(having) = &raw.having {
            let plain_names: Vec<String> =
                plain_exprs.iter().map(|(_, name, _)| name.clone()).collect();
            let mut out_names = plain_names.clone();
            out_names.extend(
                output_columns[plain_names.len()..]
                    .iter()
                    .map(|(n, _)| n.clone()),
            );
            let resolver = OutputResolver {
                schema,
                query: &query,
                names: &out_names,
                group_source_exprs: ordered_groups
                    .iter()
                    .map(|(scalar, _, _, _)| scalar.clone())
                    .collect(),
            };
            query.having = Some(resolver.resolve_cond(having)?);
        }
    }

    // ORDER BY resolution.
    if raw.order_by.is_empty() {
        // nothing
    } else if aggregation {
        let plain_count = output_columns.len() - query.aggregates.len();
        let out_names: Vec<String> = output_columns.iter().map(|(n, _)| n.clone()).collect();
        let group_source_exprs: Vec<ScalarExpr> = if !query.group_by_exprs.is_empty() {
            query
                .group_by_exprs
                .iter()
                .map(|(_, e)| e.clone())
                .collect()
        } else {
            query
                .group_by
                .iter()
                .map(|&c| ScalarExpr::Column(c))
                .collect()
        };
        let resolver = OutputResolver {
            schema,
            query: &query,
            names: &out_names,
            group_source_exprs,
        };
        let mut keys = Vec::new();
        for (term, asc) in &raw.order_by {
            let col = match term {
                RawOrder::Ordinal(n) => {
                    if *n == 0 || *n > output_columns.len() {
                        return Err(format!("ORDER BY ordinal {n} out of range"));
                    }
                    *n - 1
                }
                RawOrder::Expr(expr) => match resolver.resolve_scalar(expr) {
                    Ok(ScalarExpr::Column(idx)) if idx < output_columns.len() => idx,
                    _ => {
                        return Err(
                            "ORDER BY expression must resolve to a selected output column"
                                .to_string(),
                        )
                    }
                },
            };
            let _ = plain_count;
            keys.push(SortKey {
                col,
                ascending: *asc,
                nulls_first: *asc,
            });
        }
        query.order_by = keys;
    } else {
        // Non-aggregate: resolve each term to an output index or a source-row expression.
        let out_names: Vec<String> = output_columns.iter().map(|(n, _)| n.clone()).collect();
        enum Target {
            Output(usize, bool),
            Source(ScalarExpr, bool),
        }
        let mut targets = Vec::new();
        let select_compiled: Vec<ScalarExpr> = if query.select_exprs.is_empty() {
            Vec::new()
        } else {
            query.select_exprs.iter().map(|(_, e)| e.clone()).collect()
        };
        for (term, asc) in &raw.order_by {
            match term {
                RawOrder::Ordinal(n) => {
                    if *n == 0 || *n > output_columns.len() {
                        return Err(format!("ORDER BY ordinal {n} out of range"));
                    }
                    targets.push(Target::Output(*n - 1, *asc));
                }
                RawOrder::Expr(expr) => {
                    // 1) Direct output alias/name.
                    if let Expr::Column(name) = expr {
                        if let Some(idx) = out_names.iter().position(|n| n == name) {
                            if schema.column_index(name).is_none() {
                                targets.push(Target::Output(idx, *asc));
                                continue;
                            }
                        }
                    }
                    // 2) Source expression.
                    let compiled = compile_scalar_expr(schema, expr)?;
                    let out_idx = if !select_compiled.is_empty() {
                        select_compiled.iter().position(|e| *e == compiled)
                    } else if let ScalarExpr::Column(c) = &compiled {
                        Some(*c)
                    } else {
                        None
                    };
                    if let Some(idx) = out_idx {
                        targets.push(Target::Output(idx, *asc));
                    } else if let Expr::Column(name) = expr {
                        if let Some(idx) = out_names.iter().position(|n| n == name) {
                            targets.push(Target::Output(idx, *asc));
                        } else {
                            targets.push(Target::Source(compiled, *asc));
                        }
                    } else {
                        targets.push(Target::Source(compiled, *asc));
                    }
                }
            }
        }
        let all_output = targets
            .iter()
            .all(|t| matches!(t, Target::Output(_, _)));
        if all_output {
            query.order_by = targets
                .into_iter()
                .map(|t| match t {
                    Target::Output(col, asc) => SortKey {
                        col,
                        ascending: asc,
                        nulls_first: asc,
                    },
                    _ => unreachable!(),
                })
                .collect();
        } else {
            let mut exprs = Vec::with_capacity(targets.len());
            for target in targets {
                match target {
                    Target::Output(idx, asc) => {
                        let expr = if !select_compiled.is_empty() {
                            select_compiled[idx].clone()
                        } else {
                            ScalarExpr::Column(idx)
                        };
                        exprs.push((expr, asc));
                    }
                    Target::Source(expr, asc) => exprs.push((expr, asc)),
                }
            }
            query.order_by_exprs = exprs;
        }
    }

    validate_query(schema, &query).map_err(|e| format!("validation: {e}"))?;
    Ok((query, output_columns, raw.as_of))
}

pub fn plan_sql(schema: &TableSchema, table: &str, sql: &str) -> SqlPlan {
    match plan_sql_inner(schema, table, sql) {
        Ok((query, output_columns, as_of)) => SqlPlan::Analytical {
            query,
            output_columns,
            as_of,
        },
        Err(reason) => fallback(reason),
    }
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(feature = "lakehouse")]
pub(crate) enum HistoricalForm {
    AsOf(HistoricalBasis),
    Between {
        from: HistoricalBasis,
        to: HistoricalBasis,
    },
    Only {
        from: HistoricalBasis,
        to: HistoricalBasis,
    },
}

#[derive(Debug, Clone)]
#[cfg(feature = "lakehouse")]
pub(crate) struct HistoricalSqlInfo {
    pub tables: Vec<String>,
    pub form: HistoricalForm,
    pub has_cte: bool,
}

#[cfg(feature = "lakehouse")]
fn is_token_ident(tokens: &[Token], idx: usize, kw: &str) -> bool {
    matches!(tokens.get(idx), Some(Token::Ident(s)) if s == kw)
}

#[cfg(feature = "lakehouse")]
fn parse_basis_tokens(tokens: &[Token], pos: usize) -> Option<(HistoricalBasis, usize)> {
    match tokens.get(pos)? {
        Token::Int(n) if *n >= 0 => Some((HistoricalBasis::Seq(*n as u64), pos + 1)),
        Token::Ident(kind) if matches!(kind.as_str(), "timestamp" | "timestamptz" | "date") => {
            let Some(Token::Str(text)) = tokens.get(pos + 1) else {
                return None;
            };
            let micros = match kind.as_str() {
                "date" => parse_date(text).map(|days| i64::from(days) * 86_400_000_000)?,
                "timestamptz" => parse_timestamptz(text)?,
                _ => parse_timestamp(text)?,
            };
            Some((HistoricalBasis::Timestamp(micros), pos + 2))
        }
        _ => None,
    }
}

/// Extracts referenced base tables and a single uniform historical basis from
/// a SELECT/WITH statement, returning `None` for unsupported temporal forms.
#[cfg(feature = "lakehouse")]
pub(crate) fn historical_select_info(sql: &str) -> Option<HistoricalSqlInfo> {
    let tokens = tokenize(sql).ok()?;
    if tokens.is_empty() {
        return None;
    }
    let starts_select = matches!(tokens.first(), Some(Token::Ident(s)) if s == "select");
    let starts_with = matches!(tokens.first(), Some(Token::Ident(s)) if s == "with");
    if !starts_select && !starts_with {
        return None;
    }
    let mut has_cte = false;
    let mut cte_names: BTreeSet<String> = BTreeSet::new();
    if starts_with {
        has_cte = true;
        let mut idx = 1usize;
        loop {
            let name = match tokens.get(idx) {
                Some(Token::Ident(name)) if name != "recursive" => name.clone(),
                _ => return None,
            };
            if matches!(tokens.get(idx), Some(Token::Ident(name)) if name == "recursive") {
                return None;
            }
            cte_names.insert(name);
            idx += 1;
            if !is_token_ident(&tokens, idx, "as") {
                return None;
            }
            idx += 1;
            if !matches!(tokens.get(idx), Some(Token::LParen)) {
                return None;
            }
            idx += 1;
            let mut depth = 0usize;
            loop {
                match tokens.get(idx)? {
                    Token::LParen => depth += 1,
                    Token::RParen if depth == 0 => {
                        idx += 1;
                        break;
                    }
                    Token::RParen => depth -= 1,
                    _ => {}
                }
                idx += 1;
            }
            if matches!(tokens.get(idx), Some(Token::Comma)) {
                idx += 1;
                continue;
            }
            break;
        }
    }

    let mut tables = Vec::new();
    let mut seen_tables = BTreeSet::new();
    for i in 0..tokens.len() {
        let is_ref = matches!(tokens.get(i), Some(Token::Ident(s)) if s == "from" || s == "join");
        if !is_ref {
            continue;
        }
        // `FOR SYSTEM_TIME ONLY FROM <point>` uses FROM as part of the
        // temporal clause, not as a table reference.
        if matches!(tokens.get(i), Some(Token::Ident(s)) if s == "from")
            && matches!(tokens.get(i.wrapping_sub(1)), Some(Token::Ident(prev)) if prev == "only")
        {
            continue;
        }
        if let Some(Token::Ident(name)) = tokens.get(i + 1) {
            if !cte_names.contains(name) && seen_tables.insert(name.clone()) {
                tables.push(name.clone());
            }
        }
    }
    if tables.is_empty() {
        return None;
    }

    let mut form: Option<HistoricalForm> = None;
    let mut i = 0usize;
    while i < tokens.len() {
        let mut found: Option<(HistoricalForm, usize)> = None;
        if is_token_ident(&tokens, i, "for") {
            let after_system = if is_token_ident(&tokens, i + 1, "system_time") {
                Some(i + 2)
            } else if is_token_ident(&tokens, i + 1, "system")
                && is_token_ident(&tokens, i + 2, "time")
            {
                Some(i + 3)
            } else {
                None
            };
            if let Some(mut j) = after_system {
                if is_token_ident(&tokens, j, "between") {
                    j += 1;
                    let (from, next) = parse_basis_tokens(&tokens, j)?;
                    j = next;
                    if !is_token_ident(&tokens, j, "and") {
                        return None;
                    }
                    j += 1;
                    let (to, next) = parse_basis_tokens(&tokens, j)?;
                    found = Some((HistoricalForm::Between { from, to }, next));
                } else if is_token_ident(&tokens, j, "only") {
                    j += 1;
                    if is_token_ident(&tokens, j, "from") {
                        j += 1;
                        let (from, next) = parse_basis_tokens(&tokens, j)?;
                        j = next;
                        if !is_token_ident(&tokens, j, "to") {
                            return None;
                        }
                        j += 1;
                        let (to, next) = parse_basis_tokens(&tokens, j)?;
                        found = Some((HistoricalForm::Only { from, to }, next));
                    } else if is_token_ident(&tokens, j, "as")
                        && is_token_ident(&tokens, j + 1, "of")
                    {
                        j += 2;
                        let (basis, next) = parse_basis_tokens(&tokens, j)?;
                        found = Some((HistoricalForm::AsOf(basis), next));
                    } else {
                        return None;
                    }
                } else if is_token_ident(&tokens, j, "all") {
                    return None;
                } else if is_token_ident(&tokens, j, "as")
                    && is_token_ident(&tokens, j + 1, "of")
                {
                    j += 2;
                    let (basis, next) = parse_basis_tokens(&tokens, j)?;
                    found = Some((HistoricalForm::AsOf(basis), next));
                } else {
                    return None;
                }
            }
        } else if is_token_ident(&tokens, i, "as") && is_token_ident(&tokens, i + 1, "of") {
            let (basis, next) = parse_basis_tokens(&tokens, i + 2)?;
            found = Some((HistoricalForm::AsOf(basis), next));
        }
        if let Some((found_form, next)) = found {
            if let Some(previous) = form {
                if previous != found_form {
                    return None;
                }
            } else {
                form = Some(found_form);
            }
            i = next;
        } else {
            i += 1;
        }
    }
    let form = form?;
    Some(HistoricalSqlInfo {
        tables,
        form,
        has_cte,
    })
}

#[cfg(feature = "lakehouse")]
fn ascii_kw_at(bytes: &[u8], pos: usize, kw: &str) -> bool {
    let end = pos + kw.len();
    if end > bytes.len() || !bytes[pos..end].eq_ignore_ascii_case(kw.as_bytes()) {
        return false;
    }
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    if pos > 0 && ident(bytes[pos - 1]) {
        return false;
    }
    if end < bytes.len() && ident(bytes[end]) {
        return false;
    }
    true
}

#[cfg(feature = "lakehouse")]
fn skip_sql_ws(bytes: &[u8], p: &mut usize) {
    while *p < bytes.len() && bytes[*p].is_ascii_whitespace() {
        *p += 1;
    }
}

#[cfg(feature = "lakehouse")]
fn consume_quoted(bytes: &[u8], p: &mut usize) -> Option<()> {
    if *p >= bytes.len() || bytes[*p] != b'\'' {
        return None;
    }
    *p += 1;
    while *p < bytes.len() {
        if bytes[*p] == b'\'' {
            if *p + 1 < bytes.len() && bytes[*p + 1] == b'\'' {
                *p += 2;
                continue;
            }
            *p += 1;
            return Some(());
        }
        *p += 1;
    }
    None
}

#[cfg(feature = "lakehouse")]
fn parse_basis_span(bytes: &[u8], start: usize) -> Option<usize> {
    let mut p = start;
    skip_sql_ws(bytes, &mut p);
    if p >= bytes.len() {
        return None;
    }
    if bytes[p] == b'-' || bytes[p] == b'+' || bytes[p].is_ascii_digit() {
        if bytes[p] == b'-' || bytes[p] == b'+' {
            p += 1;
        }
        let digits_start = p;
        while p < bytes.len() && bytes[p].is_ascii_digit() {
            p += 1;
        }
        if p == digits_start {
            return None;
        }
        return Some(p);
    }
    for kw in ["timestamp", "timestamptz", "date"] {
        if ascii_kw_at(bytes, p, kw) {
            p += kw.len();
            skip_sql_ws(bytes, &mut p);
            consume_quoted(bytes, &mut p)?;
            return Some(p);
        }
    }
    for kw in ["current_timestamp", "now"] {
        if ascii_kw_at(bytes, p, kw) {
            return Some(p + kw.len());
        }
    }
    None
}

/// Removes system-time `AS OF` clauses from SQL so a materialized snapshot can
/// be queried with the ordinary row SQL engine.
#[cfg(feature = "lakehouse")]
pub(crate) fn strip_historical_clauses(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut removed = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            let quote = b;
            let start = i;
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return None;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return None;
            }
            i += 2;
            out.push_str(&sql[start..i]);
            continue;
        }
        if ascii_kw_at(bytes, i, "for") {
            let mut p = i + 3;
            skip_sql_ws(bytes, &mut p);
            let is_system = if ascii_kw_at(bytes, p, "system_time") {
                p += "system_time".len();
                true
            } else if ascii_kw_at(bytes, p, "system") {
                p += "system".len();
                skip_sql_ws(bytes, &mut p);
                if ascii_kw_at(bytes, p, "time") {
                    p += 4;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if is_system {
                skip_sql_ws(bytes, &mut p);
                if ascii_kw_at(bytes, p, "between") {
                    p += "between".len();
                    let end1 = parse_basis_span(bytes, p)?;
                    p = end1;
                    skip_sql_ws(bytes, &mut p);
                    if !ascii_kw_at(bytes, p, "and") {
                        return None;
                    }
                    p += 3;
                    let end2 = parse_basis_span(bytes, p)?;
                    removed = true;
                    out.push(' ');
                    i = end2;
                    continue;
                }
                if ascii_kw_at(bytes, p, "only") {
                    p += 4;
                    skip_sql_ws(bytes, &mut p);
                    if ascii_kw_at(bytes, p, "from") {
                        p += 4;
                        let end1 = parse_basis_span(bytes, p)?;
                        p = end1;
                        skip_sql_ws(bytes, &mut p);
                        if !ascii_kw_at(bytes, p, "to") {
                            return None;
                        }
                        p += 2;
                        let end2 = parse_basis_span(bytes, p)?;
                        removed = true;
                        out.push(' ');
                        i = end2;
                        continue;
                    }
                    if !ascii_kw_at(bytes, p, "as") {
                        return None;
                    }
                    p += 2;
                    skip_sql_ws(bytes, &mut p);
                    if !ascii_kw_at(bytes, p, "of") {
                        return None;
                    }
                    p += 2;
                    let end = parse_basis_span(bytes, p)?;
                    removed = true;
                    out.push(' ');
                    i = end;
                    continue;
                }
                if ascii_kw_at(bytes, p, "as") {
                    p += 2;
                    skip_sql_ws(bytes, &mut p);
                    if ascii_kw_at(bytes, p, "of") {
                        p += 2;
                        if let Some(end) = parse_basis_span(bytes, p) {
                            removed = true;
                            out.push(' ');
                            i = end;
                            continue;
                        }
                    }
                }
                return None;
            }
        }
        if ascii_kw_at(bytes, i, "as") {
            let mut p = i + 2;
            skip_sql_ws(bytes, &mut p);
            if ascii_kw_at(bytes, p, "of") {
                p += 2;
                if let Some(end) = parse_basis_span(bytes, p) {
                    removed = true;
                    out.push(' ');
                    i = end;
                    continue;
                }
            }
        }
        let ch = sql[i..].chars().next()?;
        out.push(ch);
        i += ch.len_utf8();
    }
    removed.then_some(out)
}
