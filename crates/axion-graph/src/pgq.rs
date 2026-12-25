//! Deterministic read-only SQL/PGQ subset: tokenizer, parser, evaluator, and planner hook.
//!
//! Supported statements are bounded `MATCH ... RETURN ...` pattern queries and
//! `CALL GRAPH.<algorithm>(...)` statements. Mutations stay on the typed [`Graph`] API.
//! The grammar is documented in `docs/graph.md`; malformed, unsupported, or non-graph forms
//! fail closed with a [`GraphError::Sql`] error (except [`plan_graph_sql`], which reports
//! non-graph/unsupported statements as a `RowFallback` plan with diagnostics).

use std::cmp::Ordering;
use std::collections::BTreeMap;

use axion_schema::{cmp_value, ColumnType, QueryResult, ScanPlan, Value};

use crate::capability::{
    GraphCapability, GraphOperation, GraphPlanHint, GraphPlanRequest, CAPABILITY_NAME,
};
use crate::error::{GraphError, GraphResult};
use crate::graph::Graph;
use crate::types::{value_eq, Direction, Edge, GraphId, Node, PageRankConfig};

/// Result of executing one read-only graph SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub struct GraphSqlResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl GraphSqlResult {
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(String::as_str).collect()
    }

    /// Converts to `axion_schema::QueryResult::Rows`. Column types are inferred from the
    /// first non-null value in each column (all-null/empty columns default to `Text`).
    pub fn into_query_result(self) -> QueryResult {
        let columns = self
            .columns
            .iter()
            .enumerate()
            .map(|(idx, name)| {
                let col_type = self
                    .rows
                    .iter()
                    .filter_map(|row| row.get(idx))
                    .find(|value| !matches!(value, Value::Null))
                    .map(column_type_of)
                    .unwrap_or(ColumnType::Text);
                (name.clone(), col_type)
            })
            .collect();
        QueryResult::Rows {
            columns,
            rows: self.rows,
            plan: ScanPlan::FullTableScan,
        }
    }

    pub fn to_query_result(&self) -> QueryResult {
        self.clone().into_query_result()
    }
}

fn column_type_of(value: &Value) -> ColumnType {
    match value {
        Value::Null => ColumnType::Text,
        Value::Int(_) => ColumnType::Int,
        Value::Float(_) => ColumnType::Float,
        Value::Bool(_) => ColumnType::Bool,
        Value::Text(_) => ColumnType::Text,
        Value::Blob(_) => ColumnType::Blob,
        Value::Date(_) => ColumnType::Date,
        Value::Timestamp(_) => ColumnType::Timestamp,
        Value::TimestampTz(_) => ColumnType::TimestampTz,
        Value::Uuid(_) => ColumnType::Uuid,
        Value::Jsonb(_) => ColumnType::Jsonb,
        Value::Array(_) => ColumnType::Array,
        Value::Inet(_) => ColumnType::Inet,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphSqlRoute {
    Graph,
    RowFallback,
}

/// Planner diagnostic for routing a SQL statement to the graph backend or row fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphSqlPlan {
    pub route: GraphSqlRoute,
    pub capability: &'static str,
    pub backend: &'static str,
    pub algorithm: String,
    pub reason: String,
    pub diagnostics: Vec<String>,
    pub hint: Option<GraphPlanHint>,
    pub columns: Vec<String>,
}

/// Plans a SQL statement without executing it.
///
/// Non-graph statements and graph-prefixed statements that fail to parse or use an
/// unsupported form return a `RowFallback` plan with diagnostics instead of erroring, so the
/// adaptive planner can route relational SQL to the row backend and report unsupported
/// property-graph forms. Supported `MATCH`/`CALL GRAPH` statements route to `Graph` using
/// [`GraphCapability::plan`].
pub fn plan_graph_sql(sql: &str) -> GraphSqlPlan {
    if !is_graph_prefix(sql) {
        return fallback_plan(
            "statement is not a graph SQL statement (expected MATCH or CALL GRAPH); route to row SQL backend",
            vec!["non-graph statement: row backend owns execution".to_string()],
        );
    }
    match parse_statement(sql) {
        Ok(statement) => plan_statement(&statement),
        Err(err) => fallback_plan(
            "graph SQL statement failed to parse or uses an unsupported form; route to row SQL fallback",
            vec![err.to_string()],
        ),
    }
}

fn fallback_plan(reason: &str, diagnostics: Vec<String>) -> GraphSqlPlan {
    GraphSqlPlan {
        route: GraphSqlRoute::RowFallback,
        capability: CAPABILITY_NAME,
        backend: "Row",
        algorithm: "row-sql-fallback".to_string(),
        reason: reason.to_string(),
        diagnostics,
        hint: None,
        columns: Vec::new(),
    }
}

fn is_graph_prefix(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    for keyword in ["MATCH", "CALL"] {
        if trimmed.len() >= keyword.len() && trimmed[..keyword.len()].eq_ignore_ascii_case(keyword)
        {
            let rest = &trimmed[keyword.len()..];
            let boundary = rest
                .chars()
                .next()
                .map_or(true, |c| !(c.is_ascii_alphanumeric() || c == '_'));
            if boundary {
                return true;
            }
        }
    }
    false
}

fn plan_statement(statement: &Statement) -> GraphSqlPlan {
    let capability = GraphCapability::new();
    match statement {
        Statement::Match(query) => {
            let has_label = query.pattern.nodes.iter().any(|node| node.label.is_some())
                || query.pattern.edges.iter().any(|edge| edge.label.is_some());
            let has_property = query
                .pattern
                .nodes
                .iter()
                .any(|node| !node.props.is_empty())
                || query
                    .pattern
                    .edges
                    .iter()
                    .any(|edge| !edge.props.is_empty())
                || query.where_clause.is_some();
            let hint = capability.plan(&GraphPlanRequest {
                operation: GraphOperation::Match,
                has_label_filter: has_label,
                has_property_filter: has_property,
                weighted: false,
            });
            plan_from_hint(hint, query.columns.clone(), Vec::new())
        }
        Statement::Call(call) => {
            let has_label = matches!(
                call,
                CallQuery::Neighbors {
                    edge_label: Some(_),
                    ..
                } | CallQuery::ShortestPath {
                    edge_label: Some(_),
                    ..
                } | CallQuery::PageRank {
                    edge_label: Some(_)
                }
            );
            let hint = capability.plan(&GraphPlanRequest {
                operation: call.operation(),
                has_label_filter: has_label,
                has_property_filter: false,
                weighted: false,
            });
            let columns = call.columns().iter().map(|s| s.to_string()).collect();
            plan_from_hint(hint, columns, Vec::new())
        }
    }
}

fn plan_from_hint(
    hint: GraphPlanHint,
    columns: Vec<String>,
    diagnostics: Vec<String>,
) -> GraphSqlPlan {
    GraphSqlPlan {
        route: GraphSqlRoute::Graph,
        capability: hint.capability,
        backend: hint.backend,
        algorithm: hint.algorithm.to_string(),
        reason: hint.reason.to_string(),
        diagnostics,
        hint: Some(hint),
        columns,
    }
}

/// Parses and executes one read-only graph SQL statement against `graph`.
pub fn execute_sql(graph: &mut Graph, sql: &str) -> GraphResult<GraphSqlResult> {
    let statement = parse_statement(sql)?;
    match statement {
        Statement::Match(query) => execute_match(graph, &query),
        Statement::Call(call) => execute_call(graph, &call),
    }
}

// ---------------------------------------------------------------------------
// Tokenizer
// ---------------------------------------------------------------------------

fn sql_err(message: impl Into<String>) -> GraphError {
    GraphError::Sql(message.into())
}

#[derive(Debug, Clone, PartialEq)]
struct Token {
    kind: TokenKind,
    pos: usize,
}

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Dot,
    Colon,
    Semicolon,
    Minus,
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
}

fn lex(sql: &str) -> GraphResult<Vec<Token>> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let pos = i;
        match b {
            b'\'' => {
                i += 1;
                let mut text = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            text.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = sql[i..].chars().next().expect("valid utf-8 boundary");
                        text.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(sql_err(format!(
                        "unterminated string literal starting at byte {pos}"
                    )));
                }
                tokens.push(Token {
                    kind: TokenKind::Str(text),
                    pos,
                });
            }
            b'0'..=b'9' => {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let mut is_float = false;
                if i < bytes.len() && bytes[i] == b'.' {
                    if i + 1 >= bytes.len() || !bytes[i + 1].is_ascii_digit() {
                        return Err(sql_err(format!(
                            "invalid numeric literal at byte {start}: expected digits after `.`"
                        )));
                    }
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
                        return Err(sql_err(format!(
                            "invalid numeric literal at byte {start}: expected exponent digits"
                        )));
                    }
                }
                let raw = &sql[start..i];
                let kind = if is_float {
                    let value = raw.parse::<f64>().map_err(|_| {
                        sql_err(format!("invalid float literal `{raw}` at byte {start}"))
                    })?;
                    if !value.is_finite() {
                        return Err(sql_err(format!(
                            "non-finite float literal `{raw}` at byte {start}"
                        )));
                    }
                    TokenKind::Float(value)
                } else {
                    let value = raw.parse::<i64>().map_err(|_| {
                        sql_err(format!(
                            "integer literal out of range `{raw}` at byte {start}"
                        ))
                    })?;
                    TokenKind::Int(value)
                };
                tokens.push(Token { kind, pos });
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(Token {
                    kind: TokenKind::Ident(sql[start..i].to_string()),
                    pos,
                });
            }
            b'(' => {
                tokens.push(Token {
                    kind: TokenKind::LParen,
                    pos,
                });
                i += 1;
            }
            b')' => {
                tokens.push(Token {
                    kind: TokenKind::RParen,
                    pos,
                });
                i += 1;
            }
            b'[' => {
                tokens.push(Token {
                    kind: TokenKind::LBracket,
                    pos,
                });
                i += 1;
            }
            b']' => {
                tokens.push(Token {
                    kind: TokenKind::RBracket,
                    pos,
                });
                i += 1;
            }
            b'{' => {
                tokens.push(Token {
                    kind: TokenKind::LBrace,
                    pos,
                });
                i += 1;
            }
            b'}' => {
                tokens.push(Token {
                    kind: TokenKind::RBrace,
                    pos,
                });
                i += 1;
            }
            b',' => {
                tokens.push(Token {
                    kind: TokenKind::Comma,
                    pos,
                });
                i += 1;
            }
            b'.' => {
                tokens.push(Token {
                    kind: TokenKind::Dot,
                    pos,
                });
                i += 1;
            }
            b':' => {
                tokens.push(Token {
                    kind: TokenKind::Colon,
                    pos,
                });
                i += 1;
            }
            b';' => {
                tokens.push(Token {
                    kind: TokenKind::Semicolon,
                    pos,
                });
                i += 1;
            }
            b'-' => {
                tokens.push(Token {
                    kind: TokenKind::Minus,
                    pos,
                });
                i += 1;
            }
            b'=' => {
                tokens.push(Token {
                    kind: TokenKind::Eq,
                    pos,
                });
                i += 1;
            }
            b'!' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token {
                        kind: TokenKind::Ne,
                        pos,
                    });
                    i += 2;
                } else {
                    return Err(sql_err(format!(
                        "unexpected character `!` at byte {pos}; expected `!=`"
                    )));
                }
            }
            b'<' => {
                let kind = if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    i += 2;
                    TokenKind::Le
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    i += 2;
                    TokenKind::Ne
                } else {
                    i += 1;
                    TokenKind::Lt
                };
                tokens.push(Token { kind, pos });
            }
            b'>' => {
                let kind = if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    i += 2;
                    TokenKind::Ge
                } else {
                    i += 1;
                    TokenKind::Gt
                };
                tokens.push(Token { kind, pos });
            }
            other => {
                let ch = other as char;
                return Err(sql_err(format!(
                    "unexpected character `{ch}` at byte {pos}"
                )));
            }
        }
    }
    Ok(tokens)
}

// ---------------------------------------------------------------------------
// Parser / AST
// ---------------------------------------------------------------------------

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek_kind(&self) -> Option<&TokenKind> {
        self.tokens.get(self.pos).map(|token| &token.kind)
    }

    fn peek_kind_at(&self, offset: usize) -> Option<&TokenKind> {
        self.tokens.get(self.pos + offset).map(|token| &token.kind)
    }

    fn current_pos(&self) -> usize {
        self.tokens
            .get(self.pos)
            .map(|token| token.pos)
            .or_else(|| self.tokens.last().map(|token| token.pos))
            .unwrap_or(0)
    }

    fn at_end(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn bump(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }

    fn eat(&mut self, expected: &TokenKind) -> bool {
        if self.peek_kind() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &TokenKind, label: &str) -> GraphResult<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(self.unexpected(&format!("expected {label}")))
        }
    }

    fn peek_kw(&self, keyword: &str) -> bool {
        matches!(self.peek_kind(), Some(TokenKind::Ident(word)) if word.eq_ignore_ascii_case(keyword))
    }

    fn eat_kw(&mut self, keyword: &str) -> bool {
        if self.peek_kw(keyword) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, keyword: &str) -> GraphResult<()> {
        if self.eat_kw(keyword) {
            Ok(())
        } else {
            Err(self.unexpected(&format!("expected `{keyword}`")))
        }
    }

    fn expect_word(&mut self, word: &str) -> GraphResult<()> {
        match self.peek_kind() {
            Some(TokenKind::Ident(found)) if found.eq_ignore_ascii_case(word) => {
                self.pos += 1;
                Ok(())
            }
            _ => Err(self.unexpected(&format!("expected `{word}`"))),
        }
    }

    fn unexpected(&self, expected: &str) -> GraphError {
        let found = match self.peek_kind() {
            None => "end of input".to_string(),
            Some(TokenKind::Ident(word)) => format!("`{word}`"),
            Some(TokenKind::Str(value)) => format!("string literal {value:?}"),
            Some(TokenKind::Int(value)) => format!("`{value}`"),
            Some(TokenKind::Float(value)) => format!("`{value}`"),
            Some(TokenKind::LParen) => "`(`".to_string(),
            Some(TokenKind::RParen) => "`)`".to_string(),
            Some(TokenKind::LBracket) => "`[`".to_string(),
            Some(TokenKind::RBracket) => "`]`".to_string(),
            Some(TokenKind::LBrace) => "`{`".to_string(),
            Some(TokenKind::RBrace) => "`}`".to_string(),
            Some(TokenKind::Comma) => "`,`".to_string(),
            Some(TokenKind::Dot) => "`.`".to_string(),
            Some(TokenKind::Colon) => "`:`".to_string(),
            Some(TokenKind::Semicolon) => "`;`".to_string(),
            Some(TokenKind::Minus) => "`-`".to_string(),
            Some(TokenKind::Lt) => "`<`".to_string(),
            Some(TokenKind::Le) => "`<=`".to_string(),
            Some(TokenKind::Gt) => "`>`".to_string(),
            Some(TokenKind::Ge) => "`>=`".to_string(),
            Some(TokenKind::Eq) => "`=`".to_string(),
            Some(TokenKind::Ne) => "`!=`/`<>`".to_string(),
        };
        sql_err(format!(
            "{expected}, found {found} at byte {}",
            self.current_pos()
        ))
    }

    fn err_here(&self, message: impl Into<String>) -> GraphError {
        sql_err(format!("{} at byte {}", message.into(), self.current_pos()))
    }

    fn parse_ident(&mut self, what: &str) -> GraphResult<String> {
        match self.bump() {
            Some(Token {
                kind: TokenKind::Ident(word),
                pos,
            }) => {
                if is_reserved(&word) {
                    Err(sql_err(format!(
                        "reserved keyword `{word}` cannot be used as {what} at byte {pos}"
                    )))
                } else {
                    Ok(word)
                }
            }
            Some(_) => {
                self.pos -= 1;
                Err(self.unexpected(&format!("expected {what}")))
            }
            None => Err(self.unexpected(&format!("expected {what}"))),
        }
    }

    fn parse_property_name(&mut self) -> GraphResult<String> {
        match self.bump() {
            Some(Token {
                kind: TokenKind::Ident(word),
                ..
            }) => Ok(word),
            Some(_) => {
                self.pos -= 1;
                Err(self.unexpected("expected property name"))
            }
            None => Err(self.unexpected("expected property name")),
        }
    }

    fn finish(&mut self) -> GraphResult<()> {
        if self.eat(&TokenKind::Semicolon) {
            if !self.at_end() {
                return Err(self.err_here(
                    "multiple statements or trailing input after `;` are not supported",
                ));
            }
            return Ok(());
        }
        if !self.at_end() {
            return Err(self.err_here("unexpected trailing input"));
        }
        Ok(())
    }

    fn parse_literal(&mut self) -> GraphResult<Value> {
        let negated = self.eat(&TokenKind::Minus);
        let Some(token) = self.bump() else {
            return Err(self.unexpected("expected literal"));
        };
        match token.kind {
            TokenKind::Int(value) => {
                let value = if negated {
                    value.checked_neg().ok_or_else(|| {
                        sql_err(format!(
                            "integer literal overflows i64 at byte {}",
                            token.pos
                        ))
                    })?
                } else {
                    value
                };
                Ok(Value::Int(value))
            }
            TokenKind::Float(value) => Ok(Value::Float(if negated { -value } else { value })),
            TokenKind::Str(value) => {
                if negated {
                    return Err(sql_err(format!(
                        "unary minus is only supported on numeric literals at byte {}",
                        token.pos
                    )));
                }
                Ok(Value::Text(value))
            }
            TokenKind::Ident(word) if !negated && word.eq_ignore_ascii_case("NULL") => {
                Ok(Value::Null)
            }
            TokenKind::Ident(word) if !negated && word.eq_ignore_ascii_case("TRUE") => {
                Ok(Value::Bool(true))
            }
            TokenKind::Ident(word) if !negated && word.eq_ignore_ascii_case("FALSE") => {
                Ok(Value::Bool(false))
            }
            _ => {
                if negated {
                    Err(sql_err(format!(
                        "unary minus is only supported on numeric literals at byte {}",
                        token.pos
                    )))
                } else {
                    Err(sql_err(format!("expected literal at byte {}", token.pos)))
                }
            }
        }
    }

    fn parse_props(&mut self) -> GraphResult<BTreeMap<String, Value>> {
        self.expect(&TokenKind::LBrace, "`{`")?;
        let mut props = BTreeMap::new();
        if self.eat(&TokenKind::RBrace) {
            return Ok(props);
        }
        loop {
            let key = self.parse_property_name()?;
            self.expect(&TokenKind::Colon, "`:`")?;
            let value = self.parse_literal()?;
            if props.insert(key.clone(), value).is_some() {
                return Err(self.err_here(format!("duplicate property key `{key}`")));
            }
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        self.expect(&TokenKind::RBrace, "`}`")?;
        Ok(props)
    }

    fn parse_node_pattern(&mut self) -> GraphResult<NodePattern> {
        self.expect(&TokenKind::LParen, "`(`")?;
        let var = if matches!(self.peek_kind(), Some(TokenKind::Ident(_))) {
            Some(self.parse_ident("node variable")?)
        } else {
            None
        };
        let label = if self.eat(&TokenKind::Colon) {
            Some(self.parse_ident("node label")?)
        } else {
            None
        };
        if matches!(self.peek_kind(), Some(TokenKind::Colon)) {
            return Err(self.err_here("multiple labels per node are not supported"));
        }
        let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
            self.parse_props()?
        } else {
            BTreeMap::new()
        };
        self.expect(&TokenKind::RParen, "`)`")?;
        Ok(NodePattern { var, label, props })
    }

    fn parse_edge_brackets(
        &mut self,
    ) -> GraphResult<(Option<String>, Option<String>, BTreeMap<String, Value>)> {
        self.expect(&TokenKind::LBracket, "`[`")?;
        let var = if matches!(self.peek_kind(), Some(TokenKind::Ident(_))) {
            Some(self.parse_ident("edge variable")?)
        } else {
            None
        };
        let label = if self.eat(&TokenKind::Colon) {
            Some(self.parse_ident("edge label")?)
        } else {
            None
        };
        if matches!(self.peek_kind(), Some(TokenKind::Colon)) {
            return Err(self.err_here("multiple labels per edge are not supported"));
        }
        let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
            self.parse_props()?
        } else {
            BTreeMap::new()
        };
        self.expect(&TokenKind::RBracket, "`]`")?;
        Ok((var, label, props))
    }

    fn parse_edge_pattern(&mut self) -> GraphResult<EdgePattern> {
        if self.eat(&TokenKind::Lt) {
            self.expect(&TokenKind::Minus, "`-` after `<` in incoming edge")?;
            let (var, label, props) = self.parse_edge_brackets()?;
            self.expect(&TokenKind::Minus, "`-` after `]` in incoming edge")?;
            if matches!(self.peek_kind(), Some(TokenKind::Gt)) {
                return Err(self.err_here(
                    "invalid edge direction `<-[...]->`; use `<-[...]-`, `-[...]->`, or `-[...]-`",
                ));
            }
            Ok(EdgePattern {
                var,
                label,
                props,
                dir: PatternDir::In,
            })
        } else if self.eat(&TokenKind::Minus) {
            let (var, label, props) = self.parse_edge_brackets()?;
            self.expect(&TokenKind::Minus, "`-` after `]` in edge")?;
            let dir = if self.eat(&TokenKind::Gt) {
                PatternDir::Out
            } else {
                PatternDir::Both
            };
            Ok(EdgePattern {
                var,
                label,
                props,
                dir,
            })
        } else {
            Err(self.err_here("expected edge pattern `-[...]->`, `<-[...]-`, or `-[...]-`"))
        }
    }

    fn parse_pattern(&mut self) -> GraphResult<Pattern> {
        let mut nodes = vec![self.parse_node_pattern()?];
        let mut edges = Vec::new();
        while matches!(
            self.peek_kind(),
            Some(TokenKind::Minus) | Some(TokenKind::Lt)
        ) {
            edges.push(self.parse_edge_pattern()?);
            nodes.push(self.parse_node_pattern()?);
        }
        Ok(Pattern { nodes, edges })
    }

    fn parse_operand(&mut self) -> GraphResult<Operand> {
        match self.peek_kind() {
            Some(TokenKind::Str(_))
            | Some(TokenKind::Int(_))
            | Some(TokenKind::Float(_))
            | Some(TokenKind::Minus) => Ok(Operand::Literal(self.parse_literal()?)),
            Some(TokenKind::Ident(word))
                if word.eq_ignore_ascii_case("NULL")
                    || word.eq_ignore_ascii_case("TRUE")
                    || word.eq_ignore_ascii_case("FALSE") =>
            {
                Ok(Operand::Literal(self.parse_literal()?))
            }
            Some(TokenKind::Ident(_)) => Ok(Operand::Expr(self.parse_value_expr()?)),
            _ => Err(self.unexpected("expected expression operand")),
        }
    }

    fn parse_value_expr(&mut self) -> GraphResult<ValueExpr> {
        let first = self.parse_ident("variable")?;
        if self.eat(&TokenKind::Dot) {
            let prop = self.parse_property_name()?;
            Ok(ValueExpr::Prop(first, prop))
        } else if first.eq_ignore_ascii_case("id")
            && matches!(self.peek_kind(), Some(TokenKind::LParen))
        {
            self.pos += 1;
            let var = self.parse_ident("variable")?;
            self.expect(&TokenKind::RParen, "`)`")?;
            Ok(ValueExpr::Id(var))
        } else {
            Ok(ValueExpr::Var(first))
        }
    }

    fn parse_cmp_op(&mut self) -> GraphResult<CmpOp> {
        let token = self
            .bump()
            .ok_or_else(|| self.unexpected("expected comparison operator or IS NULL"))?;
        let op = match token.kind {
            TokenKind::Eq => CmpOp::Eq,
            TokenKind::Ne => CmpOp::Ne,
            TokenKind::Lt => CmpOp::Lt,
            TokenKind::Le => CmpOp::Le,
            TokenKind::Gt => CmpOp::Gt,
            TokenKind::Ge => CmpOp::Ge,
            _ => {
                return Err(sql_err(format!(
                    "expected comparison operator (=, !=, <>, <, <=, >, >=) or IS NULL at byte {}",
                    token.pos
                )))
            }
        };
        Ok(op)
    }

    fn parse_bool_or(&mut self) -> GraphResult<BoolExpr> {
        let mut left = self.parse_bool_and()?;
        while self.eat_kw("OR") {
            let right = self.parse_bool_and()?;
            left = BoolExpr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_bool_and(&mut self) -> GraphResult<BoolExpr> {
        let mut left = self.parse_bool_not()?;
        while self.eat_kw("AND") {
            let right = self.parse_bool_not()?;
            left = BoolExpr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_bool_not(&mut self) -> GraphResult<BoolExpr> {
        if self.eat_kw("NOT") {
            let inner = self.parse_bool_not()?;
            Ok(BoolExpr::Not(Box::new(inner)))
        } else {
            self.parse_bool_primary()
        }
    }

    fn parse_bool_primary(&mut self) -> GraphResult<BoolExpr> {
        if self.eat(&TokenKind::LParen) {
            let expr = self.parse_bool_or()?;
            self.expect(&TokenKind::RParen, "`)`")?;
            return Ok(expr);
        }
        let left = self.parse_operand()?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            self.expect_kw("NULL")?;
            return Ok(BoolExpr::IsNull {
                operand: left,
                negated,
            });
        }
        let op = self.parse_cmp_op()?;
        let right = self.parse_operand()?;
        Ok(BoolExpr::Compare { left, op, right })
    }

    fn parse_return_item(&mut self) -> GraphResult<ReturnItem> {
        let expr = self.parse_value_expr()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_ident("output alias")?)
        } else {
            None
        };
        Ok(ReturnItem { expr, alias })
    }

    fn parse_limit(&mut self) -> GraphResult<usize> {
        if matches!(self.peek_kind(), Some(TokenKind::Minus)) {
            return Err(self.err_here("LIMIT must be a non-negative integer"));
        }
        let Some(token) = self.bump() else {
            return Err(self.unexpected("expected non-negative integer for LIMIT"));
        };
        match token.kind {
            TokenKind::Int(value) if value >= 0 => usize::try_from(value)
                .map_err(|_| sql_err(format!("LIMIT value out of range at byte {}", token.pos))),
            TokenKind::Int(_) => Err(sql_err(format!(
                "LIMIT must be a non-negative integer at byte {}",
                token.pos
            ))),
            _ => Err(sql_err(format!(
                "LIMIT must be a non-negative integer literal at byte {}",
                token.pos
            ))),
        }
    }
}

fn is_reserved(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "MATCH"
            | "WHERE"
            | "AND"
            | "OR"
            | "NOT"
            | "RETURN"
            | "ORDER"
            | "BY"
            | "ASC"
            | "DESC"
            | "LIMIT"
            | "AS"
            | "IS"
            | "NULL"
            | "TRUE"
            | "FALSE"
            | "CALL"
    )
}

#[derive(Debug, Clone)]
enum Statement {
    Match(MatchQuery),
    Call(CallQuery),
}

#[derive(Debug, Clone)]
struct MatchQuery {
    pattern: Pattern,
    where_clause: Option<BoolExpr>,
    returns: Vec<ReturnItem>,
    columns: Vec<String>,
    order_by: Vec<OrderItem>,
    limit: Option<usize>,
}

#[derive(Debug, Clone)]
struct Pattern {
    nodes: Vec<NodePattern>,
    edges: Vec<EdgePattern>,
}

#[derive(Debug, Clone)]
struct NodePattern {
    var: Option<String>,
    label: Option<String>,
    props: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PatternDir {
    Out,
    In,
    Both,
}

#[derive(Debug, Clone)]
struct EdgePattern {
    var: Option<String>,
    label: Option<String>,
    props: BTreeMap<String, Value>,
    dir: PatternDir,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundKind {
    Node,
    Edge,
}

#[derive(Debug, Clone)]
enum ValueExpr {
    Var(String),
    Prop(String, String),
    Id(String),
}

fn expr_name(expr: &ValueExpr) -> String {
    match expr {
        ValueExpr::Var(var) => var.clone(),
        ValueExpr::Prop(var, prop) => format!("{var}.{prop}"),
        ValueExpr::Id(var) => format!("id({var})"),
    }
}

#[derive(Debug, Clone)]
enum Operand {
    Expr(ValueExpr),
    Literal(Value),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone)]
enum BoolExpr {
    And(Box<BoolExpr>, Box<BoolExpr>),
    Or(Box<BoolExpr>, Box<BoolExpr>),
    Not(Box<BoolExpr>),
    Compare {
        left: Operand,
        op: CmpOp,
        right: Operand,
    },
    IsNull {
        operand: Operand,
        negated: bool,
    },
}

#[derive(Debug, Clone)]
struct ReturnItem {
    expr: ValueExpr,
    alias: Option<String>,
}

#[derive(Debug, Clone)]
enum OrderKeyAst {
    Simple(String),
    Expr(ValueExpr),
}

#[derive(Debug, Clone)]
struct OrderItemAst {
    key: OrderKeyAst,
    descending: bool,
}

#[derive(Debug, Clone)]
enum ResolvedKey {
    Column(usize),
    Expr(ValueExpr),
}

#[derive(Debug, Clone)]
struct OrderItem {
    key: ResolvedKey,
    descending: bool,
}

#[derive(Debug, Clone)]
enum CallQuery {
    Neighbors {
        node: GraphId,
        direction: Direction,
        edge_label: Option<String>,
        limit: Option<usize>,
    },
    ShortestPath {
        from: GraphId,
        to: GraphId,
        edge_label: Option<String>,
    },
    PageRank {
        edge_label: Option<String>,
    },
    Triangles,
}

impl CallQuery {
    fn operation(&self) -> GraphOperation {
        match self {
            CallQuery::Neighbors { .. } => GraphOperation::Neighbors,
            CallQuery::ShortestPath { .. } => GraphOperation::ShortestPath,
            CallQuery::PageRank { .. } => GraphOperation::PageRank,
            CallQuery::Triangles => GraphOperation::TriangleCount,
        }
    }

    fn columns(&self) -> &'static [&'static str] {
        match self {
            CallQuery::Neighbors { .. } => &["node"],
            CallQuery::ShortestPath { .. } => &["nodes", "edges", "cost"],
            CallQuery::PageRank { .. } => &["node", "score"],
            CallQuery::Triangles => &["triangles"],
        }
    }
}

fn parse_statement(sql: &str) -> GraphResult<Statement> {
    let tokens = lex(sql)?;
    if tokens.is_empty() {
        return Err(sql_err("empty graph SQL statement"));
    }
    let mut parser = Parser { tokens, pos: 0 };
    let statement = if parser.eat_kw("MATCH") {
        let ast = parse_match_after_match(&mut parser)?;
        Statement::Match(resolve_match(ast)?)
    } else if parser.eat_kw("CALL") {
        Statement::Call(parse_call_after_call(&mut parser)?)
    } else {
        return Err(parser.err_here(
            "unsupported graph SQL statement; expected `MATCH ... RETURN ...` or `CALL GRAPH.<function>(...)` (mutations are not supported)",
        ));
    };
    parser.finish()?;
    Ok(statement)
}

fn parse_match_after_match(parser: &mut Parser) -> GraphResult<MatchQueryAst> {
    let pattern = parser.parse_pattern()?;
    let where_clause = if parser.eat_kw("WHERE") {
        Some(parser.parse_bool_or()?)
    } else {
        None
    };
    parser.expect_kw("RETURN")?;
    let mut returns = Vec::new();
    loop {
        returns.push(parser.parse_return_item()?);
        if parser.eat(&TokenKind::Comma) {
            continue;
        }
        break;
    }
    let mut order_by = Vec::new();
    if parser.eat_kw("ORDER") {
        parser.expect_kw("BY")?;
        loop {
            let simple = matches!(parser.peek_kind(), Some(TokenKind::Ident(_)))
                && !matches!(
                    parser.peek_kind_at(1),
                    Some(TokenKind::Dot) | Some(TokenKind::LParen)
                );
            let key = if simple {
                OrderKeyAst::Simple(parser.parse_ident("ORDER BY expression")?)
            } else {
                OrderKeyAst::Expr(parser.parse_value_expr()?)
            };
            let descending = if parser.eat_kw("DESC") {
                true
            } else {
                parser.eat_kw("ASC");
                false
            };
            order_by.push(OrderItemAst { key, descending });
            if parser.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
    }
    let limit = if parser.eat_kw("LIMIT") {
        Some(parser.parse_limit()?)
    } else {
        None
    };
    Ok(MatchQueryAst {
        pattern,
        where_clause,
        returns,
        order_by,
        limit,
    })
}

struct MatchQueryAst {
    pattern: Pattern,
    where_clause: Option<BoolExpr>,
    returns: Vec<ReturnItem>,
    order_by: Vec<OrderItemAst>,
    limit: Option<usize>,
}

fn validate_expr(expr: &ValueExpr, vars: &BTreeMap<String, BoundKind>) -> GraphResult<()> {
    let name = match expr {
        ValueExpr::Var(name) | ValueExpr::Prop(name, _) | ValueExpr::Id(name) => name,
    };
    if !vars.contains_key(name) {
        return Err(sql_err(format!(
            "unknown variable `{name}`; bound variables are: {}",
            vars.keys().cloned().collect::<Vec<_>>().join(", ")
        )));
    }
    Ok(())
}

fn validate_operand(operand: &Operand, vars: &BTreeMap<String, BoundKind>) -> GraphResult<()> {
    if let Operand::Expr(expr) = operand {
        validate_expr(expr, vars)?;
    }
    Ok(())
}

fn validate_bool_expr(expr: &BoolExpr, vars: &BTreeMap<String, BoundKind>) -> GraphResult<()> {
    match expr {
        BoolExpr::And(left, right) | BoolExpr::Or(left, right) => {
            validate_bool_expr(left, vars)?;
            validate_bool_expr(right, vars)
        }
        BoolExpr::Not(inner) => validate_bool_expr(inner, vars),
        BoolExpr::Compare { left, right, .. } => {
            validate_operand(left, vars)?;
            validate_operand(right, vars)
        }
        BoolExpr::IsNull { operand, .. } => validate_operand(operand, vars),
    }
}

fn resolve_match(ast: MatchQueryAst) -> GraphResult<MatchQuery> {
    let mut vars: BTreeMap<String, BoundKind> = BTreeMap::new();
    for node in &ast.pattern.nodes {
        if let Some(name) = &node.var {
            match vars.get(name) {
                Some(BoundKind::Edge) => {
                    return Err(sql_err(format!(
                        "variable `{name}` is used as both a node and an edge"
                    )))
                }
                _ => {
                    vars.insert(name.clone(), BoundKind::Node);
                }
            }
        }
    }
    for edge in &ast.pattern.edges {
        if let Some(name) = &edge.var {
            match vars.get(name) {
                Some(BoundKind::Node) => {
                    return Err(sql_err(format!(
                        "variable `{name}` is used as both a node and an edge"
                    )))
                }
                _ => {
                    vars.insert(name.clone(), BoundKind::Edge);
                }
            }
        }
    }
    let mut columns = Vec::new();
    for item in &ast.returns {
        validate_expr(&item.expr, &vars)?;
        let name = item.alias.clone().unwrap_or_else(|| expr_name(&item.expr));
        if columns.contains(&name) {
            return Err(sql_err(format!(
                "duplicate output column `{name}`; use `AS` to disambiguate"
            )));
        }
        columns.push(name);
    }
    if let Some(where_expr) = &ast.where_clause {
        validate_bool_expr(where_expr, &vars)?;
    }
    let mut order_by = Vec::new();
    for item in &ast.order_by {
        let key = match &item.key {
            OrderKeyAst::Simple(name) => {
                if let Some(idx) = ast
                    .returns
                    .iter()
                    .position(|ret| ret.alias.as_deref() == Some(name.as_str()))
                {
                    ResolvedKey::Column(idx)
                } else if vars.contains_key(name) {
                    ResolvedKey::Expr(ValueExpr::Var(name.clone()))
                } else if let Some(idx) = columns.iter().position(|column| column == name) {
                    ResolvedKey::Column(idx)
                } else {
                    return Err(sql_err(format!(
                        "ORDER BY references unknown alias or variable `{name}`"
                    )));
                }
            }
            OrderKeyAst::Expr(expr) => {
                validate_expr(expr, &vars)?;
                ResolvedKey::Expr(expr.clone())
            }
        };
        order_by.push(OrderItem {
            key,
            descending: item.descending,
        });
    }
    Ok(MatchQuery {
        pattern: ast.pattern,
        where_clause: ast.where_clause,
        returns: ast.returns,
        columns,
        order_by,
        limit: ast.limit,
    })
}

fn parse_call_after_call(parser: &mut Parser) -> GraphResult<CallQuery> {
    parser.expect_word("GRAPH")?;
    parser.expect(&TokenKind::Dot, "`.` after GRAPH")?;
    let name = parser.parse_ident("graph function name")?;
    parser.expect(&TokenKind::LParen, "`(`")?;
    let mut args = Vec::new();
    if !parser.eat(&TokenKind::RParen) {
        loop {
            args.push(parser.parse_literal()?);
            if parser.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        parser.expect(&TokenKind::RParen, "`)`")?;
    }
    match name.to_ascii_uppercase().as_str() {
        "NEIGHBORS" => parse_call_neighbors(&args),
        "SHORTEST_PATH" => parse_call_shortest_path(&args),
        "PAGERANK" => parse_call_page_rank(&args),
        "TRIANGLES" => {
            if !args.is_empty() {
                return Err(sql_err(format!(
                    "GRAPH.TRIANGLES expects no arguments, got {}",
                    args.len()
                )));
            }
            Ok(CallQuery::Triangles)
        }
        _ => Err(sql_err(format!(
            "unsupported graph function `{name}`; supported: NEIGHBORS, SHORTEST_PATH, PAGERANK, TRIANGLES"
        ))),
    }
}

fn parse_call_neighbors(args: &[Value]) -> GraphResult<CallQuery> {
    if !(1..=4).contains(&args.len()) {
        return Err(sql_err(
            "GRAPH.NEIGHBORS expects 1 to 4 arguments: node [, direction] [, edge_label] [, limit]",
        ));
    }
    let node = call_node_id(&args[0], "NEIGHBORS node")?;
    let direction = if args.len() >= 2 {
        call_direction(&args[1])?
    } else {
        Direction::Out
    };
    let edge_label = if args.len() >= 3 {
        call_edge_label(&args[2], "NEIGHBORS edge_label")?
    } else {
        None
    };
    let limit = if args.len() >= 4 {
        call_limit(&args[3], "NEIGHBORS limit")?
    } else {
        None
    };
    Ok(CallQuery::Neighbors {
        node,
        direction,
        edge_label,
        limit,
    })
}

fn parse_call_shortest_path(args: &[Value]) -> GraphResult<CallQuery> {
    if !(2..=3).contains(&args.len()) {
        return Err(sql_err(
            "GRAPH.SHORTEST_PATH expects 2 or 3 arguments: from, to [, edge_label]",
        ));
    }
    Ok(CallQuery::ShortestPath {
        from: call_node_id(&args[0], "SHORTEST_PATH from")?,
        to: call_node_id(&args[1], "SHORTEST_PATH to")?,
        edge_label: if args.len() == 3 {
            call_edge_label(&args[2], "SHORTEST_PATH edge_label")?
        } else {
            None
        },
    })
}

fn parse_call_page_rank(args: &[Value]) -> GraphResult<CallQuery> {
    if args.len() > 1 {
        return Err(sql_err(
            "GRAPH.PAGERANK expects 0 or 1 arguments: [edge_label]",
        ));
    }
    Ok(CallQuery::PageRank {
        edge_label: if args.len() == 1 {
            call_edge_label(&args[0], "PAGERANK edge_label")?
        } else {
            None
        },
    })
}

fn call_node_id(value: &Value, what: &str) -> GraphResult<GraphId> {
    match value {
        Value::Int(id) => Ok(GraphId::Int(*id)),
        Value::Text(text) if !text.is_empty() => Ok(GraphId::Str(text.clone())),
        Value::Text(_) => Err(sql_err(format!("{what} must not be an empty string"))),
        _ => Err(sql_err(format!(
            "{what} must be an integer or text node id"
        ))),
    }
}

fn call_direction(value: &Value) -> GraphResult<Direction> {
    match value {
        Value::Null => Ok(Direction::Out),
        Value::Text(text) => match text.to_ascii_uppercase().as_str() {
            "OUT" => Ok(Direction::Out),
            "IN" => Ok(Direction::In),
            "BOTH" | "UNDIRECTED" => Ok(Direction::Both),
            _ => Err(sql_err(format!(
                "NEIGHBORS direction must be OUT, IN, or BOTH, got `{text}`"
            ))),
        },
        _ => Err(sql_err(
            "NEIGHBORS direction must be a text literal (`OUT`, `IN`, `BOTH`) or NULL",
        )),
    }
}

fn call_edge_label(value: &Value, what: &str) -> GraphResult<Option<String>> {
    match value {
        Value::Null => Ok(None),
        Value::Text(text) if !text.is_empty() => Ok(Some(text.clone())),
        Value::Text(_) => Err(sql_err(format!("{what} must not be an empty string"))),
        _ => Err(sql_err(format!("{what} must be a text literal or NULL"))),
    }
}

fn call_limit(value: &Value, what: &str) -> GraphResult<Option<usize>> {
    match value {
        Value::Null => Ok(None),
        Value::Int(limit) if *limit >= 0 => usize::try_from(*limit)
            .map(Some)
            .map_err(|_| sql_err(format!("{what} is out of range"))),
        Value::Int(_) => Err(sql_err(format!("{what} must be non-negative"))),
        _ => Err(sql_err(format!(
            "{what} must be an integer literal or NULL"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Evaluator
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Bound {
    Node(GraphId),
    Edge(GraphId),
}

fn id_value(id: &GraphId) -> Value {
    match id {
        GraphId::Int(value) => Value::Int(*value),
        GraphId::Str(value) => Value::Text(value.clone()),
    }
}

fn props_match(properties: &BTreeMap<String, Value>, filters: &BTreeMap<String, Value>) -> bool {
    filters.iter().all(|(key, expected)| {
        let actual = properties.get(key).unwrap_or(&Value::Null);
        value_eq(actual, expected)
    })
}

fn execute_match(graph: &Graph, query: &MatchQuery) -> GraphResult<GraphSqlResult> {
    let nodes: Vec<&Node> = graph.nodes().collect();
    let edges: Vec<&Edge> = graph.edges().collect();
    let first_pattern = &query.pattern.nodes[0];
    let mut matches: Vec<BTreeMap<String, Bound>> = Vec::new();
    for node in &nodes {
        if let Some(label) = &first_pattern.label {
            if &node.label != label {
                continue;
            }
        }
        if !props_match(&node.properties, &first_pattern.props) {
            continue;
        }
        let mut bindings = BTreeMap::new();
        if let Some(var) = &first_pattern.var {
            bindings.insert(var.clone(), Bound::Node(node.id.clone()));
        }
        if query.pattern.nodes.len() == 1 {
            matches.push(bindings);
        } else {
            match_from(
                graph,
                &query.pattern,
                0,
                &node.id,
                &bindings,
                &edges,
                &mut matches,
            );
        }
    }

    struct ProjectedRow {
        values: Vec<Value>,
        order: Vec<Value>,
    }

    let mut rows = Vec::new();
    for bindings in matches {
        if let Some(where_clause) = &query.where_clause {
            if eval_bool(graph, &bindings, where_clause) != Truth::True {
                continue;
            }
        }
        let values: Vec<Value> = query
            .returns
            .iter()
            .map(|item| eval_value(graph, &bindings, &item.expr))
            .collect();
        let order: Vec<Value> = query
            .order_by
            .iter()
            .map(|item| match &item.key {
                ResolvedKey::Column(column) => values[*column].clone(),
                ResolvedKey::Expr(expr) => eval_value(graph, &bindings, expr),
            })
            .collect();
        rows.push(ProjectedRow { values, order });
    }

    rows.sort_by(|left, right| {
        for (idx, item) in query.order_by.iter().enumerate() {
            let ordering = order_compare(&left.order[idx], &right.order[idx], item.descending);
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        Ordering::Equal
    });
    if let Some(limit) = query.limit {
        if rows.len() > limit {
            rows.truncate(limit);
        }
    }
    Ok(GraphSqlResult {
        columns: query.columns.clone(),
        rows: rows.into_iter().map(|row| row.values).collect(),
    })
}

#[allow(clippy::too_many_arguments)]
fn match_from(
    graph: &Graph,
    pattern: &Pattern,
    node_idx: usize,
    current: &GraphId,
    bindings: &BTreeMap<String, Bound>,
    edges: &[&Edge],
    out: &mut Vec<BTreeMap<String, Bound>>,
) {
    let edge_pattern = &pattern.edges[node_idx];
    let next_pattern = &pattern.nodes[node_idx + 1];
    for edge in edges {
        if let Some(label) = &edge_pattern.label {
            if &edge.label != label {
                continue;
            }
        }
        if !props_match(&edge.properties, &edge_pattern.props) {
            continue;
        }
        let next_id = match edge_pattern.dir {
            PatternDir::Out if &edge.from == current => &edge.to,
            PatternDir::In if &edge.to == current => &edge.from,
            PatternDir::Both if &edge.from == current => &edge.to,
            PatternDir::Both if &edge.to == current => &edge.from,
            _ => continue,
        };
        let Some(next_node) = graph.node(next_id) else {
            continue;
        };
        if let Some(label) = &next_pattern.label {
            if &next_node.label != label {
                continue;
            }
        }
        if !props_match(&next_node.properties, &next_pattern.props) {
            continue;
        }
        let mut next_bindings = bindings.clone();
        if let Some(var) = &edge_pattern.var {
            match next_bindings.get(var) {
                Some(Bound::Edge(id)) if id == &edge.id => {}
                Some(_) => continue,
                None => {
                    next_bindings.insert(var.clone(), Bound::Edge(edge.id.clone()));
                }
            }
        }
        if let Some(var) = &next_pattern.var {
            match next_bindings.get(var) {
                Some(Bound::Node(id)) if id == next_id => {}
                Some(_) => continue,
                None => {
                    next_bindings.insert(var.clone(), Bound::Node(next_id.clone()));
                }
            }
        }
        if node_idx + 1 == pattern.edges.len() {
            out.push(next_bindings);
        } else {
            match_from(
                graph,
                pattern,
                node_idx + 1,
                next_id,
                &next_bindings,
                edges,
                out,
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    fn negate(self) -> Self {
        match self {
            Truth::True => Truth::False,
            Truth::False => Truth::True,
            Truth::Unknown => Truth::Unknown,
        }
    }
}

fn eval_value(graph: &Graph, bindings: &BTreeMap<String, Bound>, expr: &ValueExpr) -> Value {
    match expr {
        ValueExpr::Var(name) | ValueExpr::Id(name) => {
            let bound = bindings
                .get(name)
                .expect("variable validated at parse time");
            match bound {
                Bound::Node(id) | Bound::Edge(id) => id_value(id),
            }
        }
        ValueExpr::Prop(name, prop) => {
            let bound = bindings
                .get(name)
                .expect("variable validated at parse time");
            match bound {
                Bound::Node(id) => graph
                    .node(id)
                    .and_then(|node| node.properties.get(prop))
                    .cloned()
                    .unwrap_or(Value::Null),
                Bound::Edge(id) => graph
                    .edge(id)
                    .and_then(|edge| edge.properties.get(prop))
                    .cloned()
                    .unwrap_or(Value::Null),
            }
        }
    }
}

fn eval_operand(graph: &Graph, bindings: &BTreeMap<String, Bound>, operand: &Operand) -> Value {
    match operand {
        Operand::Literal(value) => value.clone(),
        Operand::Expr(expr) => eval_value(graph, bindings, expr),
    }
}

fn eval_bool(graph: &Graph, bindings: &BTreeMap<String, Bound>, expr: &BoolExpr) -> Truth {
    match expr {
        BoolExpr::And(left, right) => {
            match (
                eval_bool(graph, bindings, left),
                eval_bool(graph, bindings, right),
            ) {
                (Truth::True, Truth::True) => Truth::True,
                (Truth::False, _) | (_, Truth::False) => Truth::False,
                _ => Truth::Unknown,
            }
        }
        BoolExpr::Or(left, right) => {
            match (
                eval_bool(graph, bindings, left),
                eval_bool(graph, bindings, right),
            ) {
                (Truth::True, _) | (_, Truth::True) => Truth::True,
                (Truth::False, Truth::False) => Truth::False,
                _ => Truth::Unknown,
            }
        }
        BoolExpr::Not(inner) => eval_bool(graph, bindings, inner).negate(),
        BoolExpr::IsNull { operand, negated } => {
            let is_null = matches!(eval_operand(graph, bindings, operand), Value::Null);
            let result = if *negated { !is_null } else { is_null };
            if result {
                Truth::True
            } else {
                Truth::False
            }
        }
        BoolExpr::Compare { left, op, right } => {
            let left = eval_operand(graph, bindings, left);
            let right = eval_operand(graph, bindings, right);
            if matches!(left, Value::Null) || matches!(right, Value::Null) {
                return Truth::Unknown;
            }
            let holds = match op {
                CmpOp::Eq => value_eq(&left, &right),
                CmpOp::Ne => !value_eq(&left, &right),
                CmpOp::Lt => comparable_compare(&left, &right)
                    .map_or(false, |ordering| ordering == Ordering::Less),
                CmpOp::Le => comparable_compare(&left, &right).map_or(false, |ordering| {
                    ordering == Ordering::Less || ordering == Ordering::Equal
                }),
                CmpOp::Gt => comparable_compare(&left, &right)
                    .map_or(false, |ordering| ordering == Ordering::Greater),
                CmpOp::Ge => comparable_compare(&left, &right).is_some_and(|ordering| {
                    ordering == Ordering::Greater || ordering == Ordering::Equal
                }),
            };
            if holds {
                Truth::True
            } else {
                Truth::False
            }
        }
    }
}

fn comparable_compare(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => {
            Some(cmp_value(left, right))
        }
        (Value::Bool(_), Value::Bool(_))
        | (Value::Text(_), Value::Text(_))
        | (Value::Blob(_), Value::Blob(_))
        | (Value::Date(_), Value::Date(_))
        | (Value::Timestamp(_), Value::Timestamp(_))
        | (Value::TimestampTz(_), Value::TimestampTz(_))
        | (Value::Uuid(_), Value::Uuid(_))
        | (Value::Jsonb(_), Value::Jsonb(_))
        | (Value::Array(_), Value::Array(_))
        | (Value::Inet(_), Value::Inet(_)) => Some(cmp_value(left, right)),
        _ => None,
    }
}

fn order_compare(left: &Value, right: &Value, descending: bool) -> Ordering {
    match (matches!(left, Value::Null), matches!(right, Value::Null)) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            let ordering = cmp_value(left, right);
            if descending {
                ordering.reverse()
            } else {
                ordering
            }
        }
    }
}

fn execute_call(graph: &mut Graph, call: &CallQuery) -> GraphResult<GraphSqlResult> {
    match call {
        CallQuery::Neighbors {
            node,
            direction,
            edge_label,
            limit,
        } => {
            let nodes = graph.neighbors(node, *direction, edge_label.as_deref(), None, *limit)?;
            Ok(GraphSqlResult {
                columns: vec!["node".to_string()],
                rows: nodes.iter().map(|id| vec![id_value(id)]).collect(),
            })
        }
        CallQuery::ShortestPath {
            from,
            to,
            edge_label,
        } => {
            let path = graph.shortest_path(from, to, edge_label.as_deref(), None)?;
            let row = match path {
                Some(path) => vec![
                    Value::Array(path.nodes.iter().map(id_value).collect()),
                    Value::Array(path.edges.iter().map(id_value).collect()),
                    Value::Float(path.cost),
                ],
                None => vec![Value::Null, Value::Null, Value::Null],
            };
            Ok(GraphSqlResult {
                columns: vec!["nodes".to_string(), "edges".to_string(), "cost".to_string()],
                rows: vec![row],
            })
        }
        CallQuery::PageRank { edge_label } => {
            let ranked =
                graph.page_rank(&PageRankConfig::default(), edge_label.as_deref(), None)?;
            Ok(GraphSqlResult {
                columns: vec!["node".to_string(), "score".to_string()],
                rows: ranked
                    .into_iter()
                    .map(|(id, score)| vec![id_value(&id), Value::Float(score)])
                    .collect(),
            })
        }
        CallQuery::Triangles => {
            let count = graph.triangle_count(None)?;
            let count =
                i64::try_from(count).map_err(|_| sql_err("triangle count exceeds i64 range"))?;
            Ok(GraphSqlResult {
                columns: vec!["triangles".to_string()],
                rows: vec![vec![Value::Int(count)]],
            })
        }
    }
}
