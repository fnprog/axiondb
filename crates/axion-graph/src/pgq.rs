//! Deterministic bounded SQL/PGQ engine: tokenizer, parser, planner hook, transactions,
//! mutations, and evaluator.
//!
//! This is not full Cypher/SQL/PGQ. The accepted grammar is documented in `docs/graph.md`;
//! unsupported forms fail closed with [`GraphError::Sql`]. Grammar tokens are case-insensitive
//! ASCII keywords/identifiers, `--` and `/* ... */` comments are skipped, double-quoted
//! identifiers and single-quoted strings support doubled-quote escapes, and multiple
//! semicolon-separated statements form an atomic script outside an active transaction.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_schema::{
    cmp_value, parse_array_text, parse_date, parse_inet, parse_timestamp, parse_timestamptz,
    parse_uuid, ColumnType, QueryResult, ScanPlan, Value,
};

use axion_json::JsonValue;

use crate::capability::{
    GraphCapability, GraphOperation, GraphPlanHint, GraphPlanRequest, CAPABILITY_NAME,
};
use crate::error::{GraphError, GraphResult};
use crate::graph::Graph;
use crate::types::{
    value_eq, Direction, Edge, GraphId, LabelField, LabelFieldType, LabelSchema, Node,
    PageRankConfig,
};

/// Deterministic input/expansion limits for the bounded graph SQL/PGQ engine.
pub const MAX_SQL_BYTES: usize = 1 << 20;
pub const MAX_TOKENS: usize = 65_536;
pub const MAX_STATEMENTS: usize = 1_024;
pub const MAX_PATTERN_HOPS: usize = 32;
pub const MAX_EXPR_DEPTH: usize = 64;
pub const MAX_VARLEN_HOPS: usize = 16;
pub const MAX_RESULT_ROWS: usize = 100_000;
pub const MAX_VARLEN_EXPANSIONS: usize = 1_000_000;

/// Result of executing one graph SQL statement.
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

/// Result of executing a full graph SQL script (one or more statements).
#[derive(Debug, Clone, PartialEq)]
pub struct GraphSqlScriptResult {
    pub results: Vec<GraphSqlResult>,
    /// True when committed mutations (autocommit or an explicit COMMIT in this script)
    /// changed the graph and should be persisted by the caller.
    pub mutated: bool,
    pub in_transaction: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphSqlRoute {
    Graph,
    RowFallback,
}

/// Planner metadata for one statement in a graph SQL script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphSqlPlanStatement {
    pub kind: String,
    pub mutating: bool,
    pub columns: Vec<String>,
    pub hint: GraphPlanHint,
}

/// Planner diagnostic for routing a SQL statement/script to the graph backend or row fallback.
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
    pub mutating: bool,
    pub statement_count: usize,
    pub normalized_sql: String,
    pub statements: Vec<GraphSqlPlanStatement>,
}

/// A parsed, validated, normalized graph SQL script that can be planned/executed repeatedly
/// without re-parsing.
#[derive(Debug, Clone)]
pub struct PreparedGraphSql {
    statements: Vec<PreparedStatement>,
    normalized_sql: String,
    parameters: Vec<String>,
}

impl PreparedGraphSql {
    /// Deterministic canonical token rendering (comments/whitespace removed).
    pub fn normalized_sql(&self) -> &str {
        &self.normalized_sql
    }

    pub fn statement_count(&self) -> usize {
        self.statements.len()
    }

    pub fn is_mutating(&self) -> bool {
        self.statements.iter().any(PreparedStatement::is_mutation)
    }

    pub fn is_read_only(&self) -> bool {
        !self.is_mutating()
    }

    pub fn plan(&self) -> GraphSqlPlan {
        plan_prepared(self)
    }

    /// Sorted named parameters referenced by the script (`$name`).
    pub fn parameters(&self) -> &[String] {
        &self.parameters
    }

    /// Executes the prepared script with no bound parameters and returns the last result.
    pub fn execute(&self, graph: &mut Graph) -> GraphResult<GraphSqlResult> {
        let params = BTreeMap::new();
        self.execute_with_params(graph, &params)
    }

    /// Executes the prepared script with no bound parameters and returns all results.
    pub fn execute_script(&self, graph: &mut Graph) -> GraphResult<GraphSqlScriptResult> {
        let params = BTreeMap::new();
        self.execute_script_with_params(graph, &params)
    }

    /// Executes the prepared script with named parameter bindings and returns the last result.
    pub fn execute_with_params(
        &self,
        graph: &mut Graph,
        params: &BTreeMap<String, Value>,
    ) -> GraphResult<GraphSqlResult> {
        let script = self.execute_script_with_params(graph, params)?;
        script
            .results
            .into_iter()
            .last()
            .ok_or_else(|| sql_err("empty graph SQL script"))
    }

    /// Executes the prepared script with named parameter bindings and returns all results.
    pub fn execute_script_with_params(
        &self,
        graph: &mut Graph,
        params: &BTreeMap<String, Value>,
    ) -> GraphResult<GraphSqlScriptResult> {
        execute_prepared_script(graph, &self.statements, params)
    }
}

/// Parses, validates, and normalizes a graph SQL script.
pub fn prepare_graph_sql(sql: &str) -> GraphResult<PreparedGraphSql> {
    let tokens = lex(sql)?;
    let normalized_sql = render_tokens(&tokens);
    let mut parameters: BTreeSet<String> = BTreeSet::new();
    for token in &tokens {
        if let TokenKind::Param(name) = &token.kind {
            parameters.insert(name.clone());
        }
    }
    let mut parser = Parser {
        tokens,
        pos: 0,
        depth: 0,
    };
    let ast = parser.parse_script()?;
    let mut statements = Vec::with_capacity(ast.len());
    for statement in ast {
        statements.push(resolve_statement(statement)?);
    }
    if statements.is_empty() {
        return Err(sql_err("empty graph SQL statement"));
    }
    Ok(PreparedGraphSql {
        statements,
        normalized_sql,
        parameters: parameters.into_iter().collect(),
    })
}

/// Plans a prepared graph SQL script without executing it.
pub fn plan_prepared_graph_sql(prepared: &PreparedGraphSql) -> GraphSqlPlan {
    plan_prepared(prepared)
}

/// Conservative script detector used by network frontends: true when any statement is a
/// graph statement or when transaction control explicitly carries the `GRAPH` keyword.
pub fn is_graph_sql(sql: &str) -> bool {
    let Ok(tokens) = lex(sql) else {
        return has_graph_prefix_text(sql);
    };
    let mut statements: Vec<&[Token]> = Vec::new();
    let mut start = 0usize;
    for (idx, token) in tokens.iter().enumerate() {
        if matches!(token.kind, TokenKind::Semicolon) {
            if idx > start {
                statements.push(&tokens[start..idx]);
            }
            start = idx + 1;
        }
    }
    if start < tokens.len() {
        statements.push(&tokens[start..]);
    }
    let mut tx_with_graph = false;
    for statement in &statements {
        let words: Vec<&str> = statement
            .iter()
            .filter_map(|token| match &token.kind {
                TokenKind::Ident { text, quoted: false } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        let first = words.first().map(|w| w.to_ascii_uppercase());
        let second = words.get(1).map(|w| w.to_ascii_uppercase());
        match first.as_deref() {
            Some("MATCH") | Some("OPTIONAL") | Some("RETURN") | Some("CALL") => return true,
            Some("CREATE") | Some("DELETE") | Some("SET") | Some("DROP") | Some("MERGE")
                if matches!(second.as_deref(), Some("NODE") | Some("EDGE")) =>
            {
                return true
            }
            Some("BEGIN") | Some("COMMIT") | Some("ROLLBACK") | Some("SAVEPOINT")
            | Some("RELEASE") => {
                if words
                    .iter()
                    .skip(1)
                    .any(|word| word.eq_ignore_ascii_case("GRAPH"))
                {
                    tx_with_graph = true;
                }
            }
            _ => {}
        }
    }
    if tx_with_graph {
        return true;
    }
    // `WITH ... RETURN ...` is graph SQL; row SQL CTEs use `WITH ... SELECT ...`.
    for statement in &statements {
        let words: Vec<&str> = statement
            .iter()
            .filter_map(|token| match &token.kind {
                TokenKind::Ident { text, quoted: false } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        if words
            .first()
            .is_some_and(|word| word.eq_ignore_ascii_case("WITH"))
            && words.iter().any(|w| w.eq_ignore_ascii_case("RETURN"))
            && !words.iter().any(|w| w.eq_ignore_ascii_case("SELECT"))
        {
            return true;
        }
    }
    false
}

/// True when `sql` starts with transaction-control syntax (used by frontends only when a
/// graph transaction is already active so plain COMMIT/ROLLBACK route to the graph).
pub fn is_transaction_control(sql: &str) -> bool {
    let Ok(tokens) = lex(sql) else {
        return false;
    };
    let first = tokens.iter().find_map(|token| match &token.kind {
        TokenKind::Ident { text, quoted: false } => Some(text.to_ascii_uppercase()),
        _ => None,
    });
    matches!(
        first.as_deref(),
        Some("BEGIN" | "START" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE")
    )
}

/// True when the script parses as mutating graph SQL (or fails to parse, fail-closed).
pub fn graph_sql_is_write(sql: &str) -> bool {
    match prepare_graph_sql(sql) {
        Ok(prepared) => prepared.is_mutating(),
        Err(_) => true,
    }
}

fn has_graph_prefix_text(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    for keyword in ["MATCH", "CALL", "RETURN", "OPTIONAL", "CREATE NODE", "CREATE EDGE", "DELETE NODE", "DELETE EDGE", "SET NODE", "SET EDGE", "DROP NODE", "DROP EDGE", "MERGE NODE", "MERGE EDGE", "DETACH DELETE", "BEGIN GRAPH", "COMMIT GRAPH", "ROLLBACK GRAPH", "SAVEPOINT GRAPH", "RELEASE GRAPH"] {
        if trimmed.len() >= keyword.len()
            && trimmed[..keyword.len()].eq_ignore_ascii_case(keyword)
        {
            return true;
        }
    }
    false
}

/// Plans a SQL statement/script without executing it.
///
/// Non-graph statements and graph statements that fail to parse/validate/use an unsupported
/// form return a `RowFallback` plan with diagnostics. Supported graph SQL routes to `Graph`
/// using [`GraphCapability::plan`].
pub fn plan_graph_sql(sql: &str) -> GraphSqlPlan {
    if !is_graph_sql(sql) {
        return fallback_plan(
            "statement is not a graph SQL statement (expected MATCH/OPTIONAL MATCH/WITH/CALL GRAPH/graph mutation/transaction); route to row SQL backend",
            vec!["non-graph statement: row backend owns execution".to_string()],
        );
    }
    match prepare_graph_sql(sql) {
        Ok(prepared) => plan_prepared(&prepared),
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
        mutating: false,
        statement_count: 0,
        normalized_sql: String::new(),
        statements: Vec::new(),
    }
}

fn plan_prepared(prepared: &PreparedGraphSql) -> GraphSqlPlan {
    let capability = GraphCapability::new();
    let mut statements = Vec::with_capacity(prepared.statements.len());
    let mut mutating = false;
    for statement in &prepared.statements {
        let (kind, operation, columns, stmt_mutating, has_label, has_property) =
            statement_plan_meta(statement);
        mutating |= stmt_mutating;
        let hint = capability.plan(&GraphPlanRequest {
            operation,
            has_label_filter: has_label,
            has_property_filter: has_property,
            weighted: false,
        });
        statements.push(GraphSqlPlanStatement {
            kind: kind.to_string(),
            mutating: stmt_mutating,
            columns,
            hint,
        });
    }
    let overall_hint = if statements.len() > 1 {
        capability.plan(&GraphPlanRequest {
            operation: GraphOperation::Script,
            has_label_filter: false,
            has_property_filter: false,
            weighted: false,
        })
    } else {
        statements
            .first()
            .map(|s| s.hint.clone())
            .unwrap_or_else(|| {
                capability.plan(&GraphPlanRequest {
                    operation: GraphOperation::Script,
                    has_label_filter: false,
                    has_property_filter: false,
                    weighted: false,
                })
            })
    };
    let columns = statements
        .last()
        .map(|s| s.columns.clone())
        .unwrap_or_default();
    GraphSqlPlan {
        route: GraphSqlRoute::Graph,
        capability: overall_hint.capability,
        backend: overall_hint.backend,
        algorithm: overall_hint.algorithm.to_string(),
        reason: overall_hint.reason.to_string(),
        diagnostics: Vec::new(),
        hint: Some(overall_hint),
        columns,
        mutating,
        statement_count: statements.len(),
        normalized_sql: prepared.normalized_sql.clone(),
        statements,
    }
}

fn statement_plan_meta(
    statement: &PreparedStatement,
) -> (&'static str, GraphOperation, Vec<String>, bool, bool, bool) {
    match statement {
        PreparedStatement::Query(query) => {
            let columns = query.columns.clone();
            let (has_label, has_property) = query_filters(query);
            (
                if query.mutating { "mutating_query" } else { "query" },
                if query.mutating {
                    GraphOperation::MutatingMatch
                } else {
                    GraphOperation::Match
                },
                columns,
                query.mutating,
                has_label,
                has_property,
            )
        }
        PreparedStatement::Call(call) => {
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
            (
                "call",
                call.operation(),
                call.columns().iter().map(|s| s.to_string()).collect(),
                false,
                has_label,
                false,
            )
        }
        PreparedStatement::CreateNode { .. } => (
            "create_node",
            GraphOperation::AddNode,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::CreateEdge { .. } => (
            "create_edge",
            GraphOperation::AddEdge,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::DeleteNode { .. } => (
            "delete_node",
            GraphOperation::DeleteNode,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::DeleteEdge { .. } => (
            "delete_edge",
            GraphOperation::DeleteEdge,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::SetNode { .. } => (
            "set_node",
            GraphOperation::UpdateNode,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::SetEdge { .. } => (
            "set_edge",
            GraphOperation::UpdateEdge,
            vec!["operation".into(), "id".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::CreateLabel { edge, .. } => (
            if *edge {
                "create_edge_label"
            } else {
                "create_node_label"
            },
            GraphOperation::Ddl,
            vec!["operation".into(), "label".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::DropLabel { edge, .. } => (
            if *edge {
                "drop_edge_label"
            } else {
                "drop_node_label"
            },
            GraphOperation::Ddl,
            vec!["operation".into(), "label".into()],
            true,
            false,
            false,
        ),
        PreparedStatement::MergeNode { .. } => (
            "merge_node",
            GraphOperation::Merge,
            vec!["operation".into(), "id".into(), "created".into()],
            true,
            false,
            true,
        ),
        PreparedStatement::MergeEdge { .. } => (
            "merge_edge",
            GraphOperation::Merge,
            vec!["operation".into(), "id".into(), "created".into()],
            true,
            false,
            true,
        ),
        PreparedStatement::Begin => (
            "begin",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
        PreparedStatement::Commit => (
            "commit",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
        PreparedStatement::Rollback => (
            "rollback",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
        PreparedStatement::Savepoint(_) => (
            "savepoint",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
        PreparedStatement::RollbackToSavepoint(_) => (
            "rollback_to_savepoint",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
        PreparedStatement::ReleaseSavepoint(_) => (
            "release_savepoint",
            GraphOperation::Transaction,
            vec!["status".into()],
            false,
            false,
            false,
        ),
    }
}

fn query_filters(query: &ResolvedUnionQuery) -> (bool, bool) {
    let mut has_label = false;
    let mut has_property = false;
    for branch in &query.branches {
        for clause in &branch.clauses {
            match clause {
                ResolvedClause::Match(m) => {
                    if m.pattern.nodes.iter().any(|n| n.label.is_some())
                        || m.pattern.edges.iter().any(|e| e.label.is_some())
                    {
                        has_label = true;
                    }
                    if m.pattern.nodes.iter().any(|n| !n.props.is_empty())
                        || m.pattern.edges.iter().any(|e| !e.props.is_empty())
                        || m.where_clause.is_some()
                    {
                        has_property = true;
                    }
                }
                ResolvedClause::With(w) => {
                    if w.where_clause.is_some() || w.having.is_some() || !w.group_by.is_empty() {
                        has_property = true;
                    }
                }
                ResolvedClause::Set(_) | ResolvedClause::Delete { .. } => {
                    has_property = true;
                }
            }
        }
    }
    (has_label, has_property)
}

/// Parses and executes a graph SQL script, returning the last statement result.
pub fn execute_sql(graph: &mut Graph, sql: &str) -> GraphResult<GraphSqlResult> {
    let prepared = prepare_graph_sql(sql)?;
    prepared.execute(graph)
}

/// Parses and executes a graph SQL script with named parameter bindings.
pub fn execute_sql_with_params(
    graph: &mut Graph,
    sql: &str,
    params: &BTreeMap<String, Value>,
) -> GraphResult<GraphSqlResult> {
    let prepared = prepare_graph_sql(sql)?;
    prepared.execute_with_params(graph, params)
}

/// Parses and executes a graph SQL script, returning every statement result plus
/// commit/mutation metadata.
pub fn execute_sql_script(graph: &mut Graph, sql: &str) -> GraphResult<GraphSqlScriptResult> {
    let prepared = prepare_graph_sql(sql)?;
    prepared.execute_script(graph)
}

/// Parses and executes a graph SQL script with named parameter bindings and returns all results.
pub fn execute_sql_script_with_params(
    graph: &mut Graph,
    sql: &str,
    params: &BTreeMap<String, Value>,
) -> GraphResult<GraphSqlScriptResult> {
    let prepared = prepare_graph_sql(sql)?;
    prepared.execute_script_with_params(graph, params)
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
    Ident { text: String, quoted: bool },
    Str(String),
    Int(i64),
    Float(f64),
    Param(String),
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
    Star,
    Slash,
    Percent,
    Plus,
    Minus,
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
    Concat,
}

fn lex(sql: &str) -> GraphResult<Vec<Token>> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(sql_err(format!(
            "graph SQL text is {} bytes, exceeding deterministic limit {MAX_SQL_BYTES}",
            sql.len()
        )));
    }
    let bytes = sql.as_bytes();
    let mut tokens: Vec<Token> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if tokens.len() > MAX_TOKENS {
            return Err(sql_err(format!(
                "graph SQL exceeds deterministic token limit {MAX_TOKENS}"
            )));
        }
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let pos = i;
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
                return Err(sql_err(format!(
                    "unterminated block comment starting at byte {pos}"
                )));
            }
            continue;
        }
        if b == b'$' {
            let start = i;
            i += 1;
            let name_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if i == name_start {
                return Err(sql_err(format!(
                    "invalid parameter at byte {start}: expected `$name`"
                )));
            }
            tokens.push(Token {
                kind: TokenKind::Param(sql[name_start..i].to_string()),
                pos: start,
            });
            if tokens.len() > MAX_TOKENS {
                return Err(sql_err(format!(
                    "graph SQL exceeds deterministic token limit {MAX_TOKENS}"
                )));
            }
            continue;
        }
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
            b'"' => {
                i += 1;
                let mut text = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            text.push('"');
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
                        "unterminated quoted identifier starting at byte {pos}"
                    )));
                }
                if text.is_empty() {
                    return Err(sql_err(format!(
                        "quoted identifier must not be empty at byte {pos}"
                    )));
                }
                tokens.push(Token {
                    kind: TokenKind::Ident {
                        text,
                        quoted: true,
                    },
                    pos,
                });
            }
            b'0'..=b'9' => {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let mut is_float = false;
                if i < bytes.len()
                    && bytes[i] == b'.'
                    && i + 1 < bytes.len()
                    && bytes[i + 1].is_ascii_digit()
                {
                    is_float = true;
                    i += 1;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                } else if i < bytes.len()
                    && bytes[i] == b'.'
                    && !(i + 1 < bytes.len() && bytes[i + 1] == b'.')
                {
                    return Err(sql_err(format!(
                        "invalid numeric literal at byte {start}: expected digits after `.`"
                    )));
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
                    kind: TokenKind::Ident {
                        text: sql[start..i].to_string(),
                        quoted: false,
                    },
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
            b'*' => {
                tokens.push(Token {
                    kind: TokenKind::Star,
                    pos,
                });
                i += 1;
            }
            b'/' => {
                tokens.push(Token {
                    kind: TokenKind::Slash,
                    pos,
                });
                i += 1;
            }
            b'%' => {
                tokens.push(Token {
                    kind: TokenKind::Percent,
                    pos,
                });
                i += 1;
            }
            b'+' => {
                tokens.push(Token {
                    kind: TokenKind::Plus,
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
            b'|' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'|' {
                    tokens.push(Token {
                        kind: TokenKind::Concat,
                        pos,
                    });
                    i += 2;
                } else {
                    return Err(sql_err(format!(
                        "unexpected character `|` at byte {pos}; expected `||`"
                    )));
                }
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
    if tokens.len() > MAX_TOKENS {
        return Err(sql_err(format!(
            "graph SQL exceeds deterministic token limit {MAX_TOKENS}"
        )));
    }
    Ok(tokens)
}

fn render_tokens(tokens: &[Token]) -> String {
    let mut out = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        match &token.kind {
            TokenKind::Ident { text, quoted } => {
                if *quoted {
                    out.push('"');
                    out.push_str(&text.replace('"', "\"\""));
                    out.push('"');
                } else {
                    out.push_str(text);
                }
            }
            TokenKind::Str(text) => {
                out.push('\'');
                out.push_str(&text.replace('\'', "''"));
                out.push('\'');
            }
            TokenKind::Int(value) => out.push_str(&value.to_string()),
            TokenKind::Float(value) => out.push_str(&value.to_string()),
            TokenKind::Param(name) => {
                out.push('$');
                out.push_str(name);
            }
            TokenKind::LParen => out.push('('),
            TokenKind::RParen => out.push(')'),
            TokenKind::LBracket => out.push('['),
            TokenKind::RBracket => out.push(']'),
            TokenKind::LBrace => out.push('{'),
            TokenKind::RBrace => out.push('}'),
            TokenKind::Comma => out.push(','),
            TokenKind::Dot => out.push('.'),
            TokenKind::Colon => out.push(':'),
            TokenKind::Semicolon => out.push(';'),
            TokenKind::Star => out.push('*'),
            TokenKind::Slash => out.push('/'),
            TokenKind::Percent => out.push('%'),
            TokenKind::Plus => out.push('+'),
            TokenKind::Minus => out.push('-'),
            TokenKind::Lt => out.push('<'),
            TokenKind::Le => out.push_str("<="),
            TokenKind::Gt => out.push('>'),
            TokenKind::Ge => out.push_str(">="),
            TokenKind::Eq => out.push('='),
            TokenKind::Ne => out.push_str("<>"),
            TokenKind::Concat => out.push_str("||"),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Parser / raw AST
// ---------------------------------------------------------------------------

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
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
        matches!(
            self.peek_kind(),
            Some(TokenKind::Ident { text, quoted: false }) if text.eq_ignore_ascii_case(keyword)
        )
    }

    fn peek_kw_at(&self, offset: usize, keyword: &str) -> bool {
        matches!(
            self.peek_kind_at(offset),
            Some(TokenKind::Ident { text, quoted: false }) if text.eq_ignore_ascii_case(keyword)
        )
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

    fn expect_ident_word(&mut self, keyword: &str) -> GraphResult<()> {
        self.expect_kw(keyword)
    }

    fn unexpected(&self, expected: &str) -> GraphError {
        let found = match self.peek_kind() {
            None => "end of input".to_string(),
            Some(TokenKind::Ident { text, quoted }) => {
                if *quoted {
                    format!("quoted identifier {text:?}")
                } else {
                    format!("`{text}`")
                }
            }
            Some(TokenKind::Str(value)) => format!("string literal {value:?}"),
            Some(TokenKind::Int(value)) => format!("`{value}`"),
            Some(TokenKind::Float(value)) => format!("`{value}`"),
            Some(TokenKind::Param(name)) => format!("parameter `${name}`"),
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
            Some(TokenKind::Star) => "`*`".to_string(),
            Some(TokenKind::Slash) => "`/`".to_string(),
            Some(TokenKind::Percent) => "`%`".to_string(),
            Some(TokenKind::Plus) => "`+`".to_string(),
            Some(TokenKind::Minus) => "`-`".to_string(),
            Some(TokenKind::Lt) => "`<`".to_string(),
            Some(TokenKind::Le) => "`<=`".to_string(),
            Some(TokenKind::Gt) => "`>`".to_string(),
            Some(TokenKind::Ge) => "`>=`".to_string(),
            Some(TokenKind::Eq) => "`=`".to_string(),
            Some(TokenKind::Ne) => "`!=`/`<>`".to_string(),
            Some(TokenKind::Concat) => "`||`".to_string(),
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
                kind: TokenKind::Ident { text, quoted },
                pos,
            }) => {
                if !quoted && is_reserved(&text) {
                    Err(sql_err(format!(
                        "reserved keyword `{text}` cannot be used as {what} at byte {pos}"
                    )))
                } else {
                    Ok(text)
                }
            }
            Some(_) => {
                self.pos -= 1;
                Err(self.unexpected(&format!("expected {what}")))
            }
            None => Err(self.unexpected(&format!("expected {what}"))),
        }
    }

    fn parse_any_ident(&mut self, what: &str) -> GraphResult<String> {
        match self.bump() {
            Some(Token {
                kind: TokenKind::Ident { text, .. },
                ..
            }) => Ok(text),
            Some(_) => {
                self.pos -= 1;
                Err(self.unexpected(&format!("expected {what}")))
            }
            None => Err(self.unexpected(&format!("expected {what}"))),
        }
    }

    fn parse_script(&mut self) -> GraphResult<Vec<StatementAst>> {
        if self.at_end() {
            return Err(sql_err("empty graph SQL statement"));
        }
        let mut statements = Vec::new();
        loop {
            if self.at_end() {
                break;
            }
            if matches!(self.peek_kind(), Some(TokenKind::Semicolon)) {
                return Err(self.err_here("empty graph SQL statement"));
            }
            if statements.len() >= MAX_STATEMENTS {
                return Err(self.err_here(format!(
                    "graph SQL script exceeds deterministic statement limit {MAX_STATEMENTS}"
                )));
            }
            statements.push(self.parse_statement()?);
            if self.eat(&TokenKind::Semicolon) {
                continue;
            }
            if self.at_end() {
                break;
            }
            return Err(self.err_here("unexpected trailing input"));
        }
        if statements.is_empty() {
            return Err(sql_err("empty graph SQL statement"));
        }
        Ok(statements)
    }

    fn parse_statement(&mut self) -> GraphResult<StatementAst> {
        if self.peek_kw("MATCH")
            || self.peek_kw("OPTIONAL")
            || self.peek_kw("WITH")
            || self.peek_kw("RETURN")
        {
            return Ok(StatementAst::Query(self.parse_query()?));
        }
        if self.eat_kw("CALL") {
            return Ok(StatementAst::Call(self.parse_call_after_call()?));
        }
        if self.eat_kw("CREATE") {
            return self.parse_create();
        }
        if self.eat_kw("DELETE") {
            return self.parse_delete();
        }
        if self.eat_kw("SET") {
            return self.parse_set();
        }
        if self.eat_kw("DROP") {
            return self.parse_drop();
        }
        if self.eat_kw("MERGE") {
            return self.parse_merge();
        }
        if self.eat_kw("BEGIN") {
            self.eat_kw("GRAPH");
            self.eat_kw("TRANSACTION");
            return Ok(StatementAst::Begin);
        }
        if self.eat_kw("COMMIT") {
            self.eat_kw("GRAPH");
            self.eat_kw("TRANSACTION");
            return Ok(StatementAst::Commit);
        }
        if self.eat_kw("ROLLBACK") {
            self.eat_kw("GRAPH");
            if self.eat_kw("TRANSACTION") {
                return Ok(StatementAst::Rollback);
            }
            if self.eat_kw("TO") {
                self.eat_kw("SAVEPOINT");
                let name = self.parse_ident("savepoint name")?;
                return Ok(StatementAst::RollbackToSavepoint(name));
            }
            return Ok(StatementAst::Rollback);
        }
        if self.eat_kw("SAVEPOINT") {
            self.eat_kw("GRAPH");
            let name = self.parse_ident("savepoint name")?;
            return Ok(StatementAst::Savepoint(name));
        }
        if self.eat_kw("RELEASE") {
            self.eat_kw("GRAPH");
            self.eat_kw("SAVEPOINT");
            let name = self.parse_ident("savepoint name")?;
            return Ok(StatementAst::ReleaseSavepoint(name));
        }
        Err(self.err_here(
            "unsupported graph SQL statement; expected MATCH/OPTIONAL MATCH/WITH/RETURN/CALL GRAPH, CREATE/DROP/SET/DELETE NODE|EDGE, MERGE NODE|EDGE, or BEGIN/COMMIT/ROLLBACK/SAVEPOINT/RELEASE",
        ))
    }

    fn parse_query(&mut self) -> GraphResult<UnionQueryAst> {
        let mut branches = vec![self.parse_query_branch()?];
        let mut union_all = Vec::new();
        while self.eat_kw("UNION") {
            let all = self.eat_kw("ALL");
            union_all.push(all);
            branches.push(self.parse_query_branch()?);
        }
        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            order_by = self.parse_order_items()?;
        }
        let mut limit = None;
        let mut offset = None;
        loop {
            if self.eat_kw("LIMIT") {
                if limit.is_some() {
                    return Err(self.err_here("duplicate LIMIT clause"));
                }
                limit = Some(self.parse_uint("LIMIT")?);
            } else if self.eat_kw("OFFSET") {
                if offset.is_some() {
                    return Err(self.err_here("duplicate OFFSET clause"));
                }
                offset = Some(self.parse_uint("OFFSET")?);
            } else {
                break;
            }
        }
        Ok(UnionQueryAst {
            branches,
            union_all,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_query_branch(&mut self) -> GraphResult<QueryBranchAst> {
        let mut clauses = Vec::new();
        loop {
            if self.peek_kw("OPTIONAL") {
                self.pos += 1;
                self.expect_kw("MATCH")?;
                let pattern = self.parse_pattern()?;
                let where_clause = if self.eat_kw("WHERE") {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                clauses.push(ClauseAst::Match {
                    optional: true,
                    pattern,
                    where_clause,
                });
            } else if self.eat_kw("MATCH") {
                let pattern = self.parse_pattern()?;
                let where_clause = if self.eat_kw("WHERE") {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                clauses.push(ClauseAst::Match {
                    optional: false,
                    pattern,
                    where_clause,
                });
            } else if self.eat_kw("WITH") {
                let distinct = self.eat_kw("DISTINCT");
                let items = self.parse_select_items()?;
                let mut group_by: Vec<Expr> = Vec::new();
                let mut having: Option<Expr> = None;
                let mut where_clause: Option<Expr> = None;
                let mut order_by: Vec<OrderItemAst> = Vec::new();
                let mut limit: Option<usize> = None;
                let mut offset: Option<usize> = None;
                loop {
                    if self.eat_kw("GROUP") {
                        if !group_by.is_empty() {
                            return Err(self.err_here("duplicate GROUP BY clause"));
                        }
                        self.expect_kw("BY")?;
                        group_by = self.parse_expr_list()?;
                    } else if self.eat_kw("HAVING") {
                        if having.is_some() {
                            return Err(self.err_here("duplicate HAVING clause"));
                        }
                        having = Some(self.parse_expr()?);
                    } else if self.eat_kw("ORDER") {
                        if !order_by.is_empty() {
                            return Err(self.err_here("duplicate WITH ORDER BY clause"));
                        }
                        self.expect_kw("BY")?;
                        order_by = self.parse_order_items()?;
                    } else if self.eat_kw("LIMIT") {
                        if limit.is_some() {
                            return Err(self.err_here("duplicate LIMIT clause"));
                        }
                        limit = Some(self.parse_uint("LIMIT")?);
                    } else if self.eat_kw("OFFSET") {
                        if offset.is_some() {
                            return Err(self.err_here("duplicate OFFSET clause"));
                        }
                        offset = Some(self.parse_uint("OFFSET")?);
                    } else if self.eat_kw("WHERE") {
                        if where_clause.is_some() {
                            return Err(self.err_here("duplicate WHERE clause"));
                        }
                        where_clause = Some(self.parse_expr()?);
                    } else {
                        break;
                    }
                }
                clauses.push(ClauseAst::With {
                    distinct,
                    items,
                    group_by,
                    having,
                    where_clause,
                    order_by,
                    limit,
                    offset,
                });
            } else if self.eat_kw("SET") {
                let assignments = self.parse_set_clause_assignments()?;
                clauses.push(ClauseAst::Set { assignments });
            } else if self.peek_kw("DETACH") || self.peek_kw("DELETE") {
                let mut detach = false;
                if self.eat_kw("DETACH") {
                    self.expect_kw("DELETE")?;
                    detach = true;
                } else {
                    self.expect_kw("DELETE")?;
                    if self.eat_kw("DETACH") {
                        detach = true;
                    }
                }
                let mut targets = vec![self.parse_ident("DELETE target variable")?];
                while self.eat(&TokenKind::Comma) {
                    targets.push(self.parse_ident("DELETE target variable")?);
                }
                clauses.push(ClauseAst::Delete { targets, detach });
            } else {
                break;
            }
        }
        let mut returns = None;
        let mut return_distinct = false;
        let mut group_by = Vec::new();
        let mut having = None;
        if self.eat_kw("RETURN") {
            return_distinct = self.eat_kw("DISTINCT");
            let items = self.parse_select_items()?;
            loop {
                if self.eat_kw("GROUP") {
                    if !group_by.is_empty() {
                        return Err(self.err_here("duplicate GROUP BY clause"));
                    }
                    self.expect_kw("BY")?;
                    group_by = self.parse_expr_list()?;
                } else if self.eat_kw("HAVING") {
                    if having.is_some() {
                        return Err(self.err_here("duplicate HAVING clause"));
                    }
                    having = Some(self.parse_expr()?);
                } else {
                    break;
                }
            }
            returns = Some(items);
        }
        if returns.is_none() {
            if clauses.is_empty() {
                return Err(self.err_here(
                    "expected MATCH, OPTIONAL MATCH, WITH, or RETURN",
                ));
            }
            if !matches!(
                clauses.last(),
                Some(ClauseAst::Set { .. }) | Some(ClauseAst::Delete { .. })
            ) {
                return Err(self.err_here(
                    "query branches without RETURN must end with a SET or DELETE clause",
                ));
            }
        }
        Ok(QueryBranchAst {
            clauses,
            returns,
            return_distinct,
            group_by,
            having,
        })
    }

    fn parse_expr_list(&mut self) -> GraphResult<Vec<Expr>> {
        let mut items = vec![self.parse_expr()?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.parse_expr()?);
        }
        Ok(items)
    }

    fn parse_order_items(&mut self) -> GraphResult<Vec<OrderItemAst>> {
        let mut order_by = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let descending = if self.eat_kw("DESC") {
                true
            } else {
                self.eat_kw("ASC");
                false
            };
            order_by.push(OrderItemAst { expr, descending });
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        Ok(order_by)
    }

    fn parse_set_clause_assignments(&mut self) -> GraphResult<Vec<AssignmentAst>> {
        let mut assignments = Vec::new();
        loop {
            let var = self.parse_ident("SET target variable")?;
            let assignment = if self.eat(&TokenKind::Dot) {
                let prop = self.parse_any_ident("property name")?;
                if prop.is_empty() {
                    return Err(self.err_here("property key must not be empty"));
                }
                self.expect(&TokenKind::Eq, "`=` in SET assignment")?;
                let expr = self.parse_expr()?;
                AssignmentAst::Property { var, prop, expr }
            } else if self.eat(&TokenKind::Eq) {
                let props = self.parse_props_exprs()?;
                AssignmentAst::Replace { var, props }
            } else if self.eat(&TokenKind::Colon) {
                let label = self.parse_ident("label")?;
                AssignmentAst::Label { var, label }
            } else {
                return Err(self.err_here(
                    "SET clause expects `var.prop = expr`, `var = {props}`, or `var:Label`",
                ));
            };
            assignments.push(assignment);
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        Ok(assignments)
    }

    fn parse_select_items(&mut self) -> GraphResult<Vec<SelectItem>> {
        let mut items = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = if self.eat_kw("AS") {
                Some(self.parse_ident("output alias")?)
            } else {
                None
            };
            items.push(SelectItem { expr, alias });
            if self.eat(&TokenKind::Comma) {
                continue;
            }
            break;
        }
        Ok(items)
    }

    fn parse_uint(&mut self, what: &str) -> GraphResult<usize> {
        if matches!(self.peek_kind(), Some(TokenKind::Minus)) {
            return Err(self.err_here(format!("{what} must be a non-negative integer")));
        }
        let Some(token) = self.bump() else {
            return Err(self.unexpected(format!("expected non-negative integer for {what}").as_str()));
        };
        match token.kind {
            TokenKind::Int(value) if value >= 0 => usize::try_from(value)
                .map_err(|_| sql_err(format!("{what} value out of range at byte {}", token.pos))),
            TokenKind::Int(_) => Err(sql_err(format!(
                "{what} must be a non-negative integer at byte {}",
                token.pos
            ))),
            _ => Err(sql_err(format!(
                "{what} must be a non-negative integer literal at byte {}",
                token.pos
            ))),
        }
    }

    fn parse_literal_value(&mut self) -> GraphResult<Value> {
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
            TokenKind::Ident { text, quoted } if !quoted && !negated => {
                let upper = text.to_ascii_uppercase();
                match upper.as_str() {
                    "NULL" => Ok(Value::Null),
                    "TRUE" => Ok(Value::Bool(true)),
                    "FALSE" => Ok(Value::Bool(false)),
                    "DATE" | "TIMESTAMP" | "TIMESTAMPTZ" | "UUID" | "JSONB" | "BLOB"
                    | "INET" | "ARRAY" => {
                        let Some(Token {
                            kind: TokenKind::Str(raw),
                            pos,
                        }) = self.bump()
                        else {
                            return Err(sql_err(format!(
                                "{upper} literal expects a string value at byte {}",
                                token.pos
                            )));
                        };
                        parse_typed_literal(&upper, &raw, pos)
                    }
                    _ => Err(sql_err(format!("expected literal at byte {}", token.pos))),
                }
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

    fn parse_props_literals(&mut self) -> GraphResult<BTreeMap<String, Value>> {
        self.expect(&TokenKind::LBrace, "`{`")?;
        let mut props = BTreeMap::new();
        if self.eat(&TokenKind::RBrace) {
            return Ok(props);
        }
        loop {
            let key = self.parse_any_ident("property name")?;
            if key.is_empty() {
                return Err(self.err_here("property key must not be empty"));
            }
            self.expect(&TokenKind::Colon, "`:`")?;
            let value = self.parse_literal_value()?;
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

    fn parse_props_exprs(&mut self) -> GraphResult<BTreeMap<String, Expr>> {
        self.expect(&TokenKind::LBrace, "`{`")?;
        let mut props = BTreeMap::new();
        if self.eat(&TokenKind::RBrace) {
            return Ok(props);
        }
        loop {
            let key = self.parse_any_ident("property name")?;
            if key.is_empty() {
                return Err(self.err_here("property key must not be empty"));
            }
            self.expect(&TokenKind::Colon, "`:`")?;
            let value = self.parse_expr()?;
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
        let var = if matches!(self.peek_kind(), Some(TokenKind::Ident { .. })) {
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
            self.parse_props_literals()?
        } else {
            BTreeMap::new()
        };
        self.expect(&TokenKind::RParen, "`)`")?;
        Ok(NodePattern { var, label, props })
    }

    fn parse_var_length(&mut self) -> GraphResult<VarLength> {
        // `*` already consumed.
        let min;
        let max;
        match self.peek_kind() {
            Some(TokenKind::Int(_)) => {
                let n = self.parse_uint("variable-length path bound")?;
                if n == 0 {
                    return Err(self.err_here("variable-length path bound must be >= 1"));
                }
                if self.eat(&TokenKind::Dot) {
                    self.expect(&TokenKind::Dot, "`.` in variable-length range `..`")?;
                    if matches!(self.peek_kind(), Some(TokenKind::Int(_))) {
                        min = n;
                        max = self.parse_uint("variable-length path upper bound")?;
                    } else {
                        min = n;
                        max = MAX_VARLEN_HOPS;
                    }
                } else {
                    min = n;
                    max = n;
                }
            }
            Some(TokenKind::Dot) => {
                self.pos += 1;
                self.expect(&TokenKind::Dot, "`.` in variable-length range `..`")?;
                let Some(TokenKind::Int(_)) = self.peek_kind() else {
                    return Err(self.err_here(
                        "variable-length range `*..` requires an upper bound",
                    ));
                };
                min = 1;
                max = self.parse_uint("variable-length path upper bound")?;
            }
            _ => {
                min = 1;
                max = MAX_VARLEN_HOPS;
            }
        }
        if min == 0 || max < min {
            return Err(self.err_here(format!(
                "invalid variable-length path range {min}..{max}"
            )));
        }
        if max > MAX_VARLEN_HOPS {
            return Err(self.err_here(format!(
                "variable-length path upper bound {max} exceeds deterministic cap {MAX_VARLEN_HOPS}"
            )));
        }
        Ok(VarLength { min, max })
    }

    fn parse_edge_brackets(
        &mut self,
    ) -> GraphResult<(
        Option<String>,
        Option<String>,
        BTreeMap<String, Value>,
        Option<VarLength>,
    )> {
        self.expect(&TokenKind::LBracket, "`[`")?;
        let var = if matches!(self.peek_kind(), Some(TokenKind::Ident { .. })) {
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
        let mut props = BTreeMap::new();
        let mut props_seen = false;
        let mut var_length = None;
        loop {
            if !props_seen && matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                props = self.parse_props_literals()?;
                props_seen = true;
            } else if var_length.is_none() && self.eat(&TokenKind::Star) {
                var_length = Some(self.parse_var_length()?);
            } else {
                break;
            }
        }
        self.expect(&TokenKind::RBracket, "`]`")?;
        Ok((var, label, props, var_length))
    }

    fn parse_edge_pattern(&mut self) -> GraphResult<EdgePattern> {
        if self.eat(&TokenKind::Lt) {
            self.expect(&TokenKind::Minus, "`-` after `<` in incoming edge")?;
            let (var, label, props, var_length) = self.parse_edge_brackets()?;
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
                var_length,
                dir: PatternDir::In,
            })
        } else if self.eat(&TokenKind::Minus) {
            let (var, label, props, var_length) = self.parse_edge_brackets()?;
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
                var_length,
                dir,
            })
        } else {
            Err(self.err_here(
                "expected edge pattern `-[...]->`, `<-[...]-`, or `-[...]-`",
            ))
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
            if edges.len() > MAX_PATTERN_HOPS {
                return Err(self.err_here(format!(
                    "pattern exceeds deterministic hop limit {MAX_PATTERN_HOPS}"
                )));
            }
            nodes.push(self.parse_node_pattern()?);
        }
        Ok(Pattern { nodes, edges })
    }

    fn parse_expr(&mut self) -> GraphResult<Expr> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(self.err_here(format!(
                "expression exceeds deterministic nesting limit {MAX_EXPR_DEPTH}"
            )));
        }
        self.depth += 1;
        let result = self.parse_or();
        self.depth -= 1;
        result
    }

    fn parse_or(&mut self) -> GraphResult<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_kw("OR") {
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> GraphResult<Expr> {
        let mut left = self.parse_not()?;
        while self.eat_kw("AND") {
            let right = self.parse_not()?;
            left = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> GraphResult<Expr> {
        if self.eat_kw("NOT") {
            if self.depth >= MAX_EXPR_DEPTH {
                return Err(self.err_here(format!(
                    "expression exceeds deterministic nesting limit {MAX_EXPR_DEPTH}"
                )));
            }
            self.depth += 1;
            let inner = self.parse_not();
            self.depth -= 1;
            let inner = inner?;
            Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(inner),
            })
        } else {
            self.parse_comparison()
        }
    }

    fn parse_comparison(&mut self) -> GraphResult<Expr> {
        let left = self.parse_concat()?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            let kind = if self.eat_kw("NULL") {
                IsKind::Null
            } else if self.eat_kw("TRUE") {
                IsKind::True
            } else if self.eat_kw("FALSE") {
                IsKind::False
            } else {
                return Err(self.unexpected("expected NULL, TRUE, or FALSE after IS [NOT]"));
            };
            return Ok(Expr::IsPred {
                expr: Box::new(left),
                kind,
                negated,
            });
        }
        let negated = if self.peek_kw("NOT")
            && (self.peek_kw_at(1, "IN")
                || self.peek_kw_at(1, "LIKE")
                || self.peek_kw_at(1, "BETWEEN"))
        {
            self.pos += 1;
            true
        } else {
            false
        };
        if self.eat_kw("IN") {
            if self.eat(&TokenKind::LParen) {
                let mut items = Vec::new();
                if !self.eat(&TokenKind::RParen) {
                    loop {
                        items.push(self.parse_expr()?);
                        if self.eat(&TokenKind::Comma) {
                            continue;
                        }
                        break;
                    }
                    self.expect(&TokenKind::RParen, "`)` after IN list")?;
                }
                return Ok(Expr::InList {
                    expr: Box::new(left),
                    items,
                    negated,
                });
            }
            let rhs = self.parse_concat()?;
            return Ok(Expr::InExpr {
                expr: Box::new(left),
                rhs: Box::new(rhs),
                negated,
            });
        }
        if self.eat_kw("LIKE") {
            let pattern = self.parse_concat()?;
            let escape = if self.eat_kw("ESCAPE") {
                Some(Box::new(self.parse_concat()?))
            } else {
                None
            };
            return Ok(Expr::Like {
                expr: Box::new(left),
                pattern: Box::new(pattern),
                escape,
                negated,
            });
        }
        if self.eat_kw("BETWEEN") {
            let low = self.parse_concat()?;
            self.expect_kw("AND")?;
            let high = self.parse_concat()?;
            return Ok(Expr::Between {
                expr: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            });
        }
        let op = match self.peek_kind() {
            Some(TokenKind::Eq) => Some(BinaryOp::Eq),
            Some(TokenKind::Ne) => Some(BinaryOp::Ne),
            Some(TokenKind::Lt) => Some(BinaryOp::Lt),
            Some(TokenKind::Le) => Some(BinaryOp::Le),
            Some(TokenKind::Gt) => Some(BinaryOp::Gt),
            Some(TokenKind::Ge) => Some(BinaryOp::Ge),
            _ => None,
        };
        if let Some(op) = op {
            self.pos += 1;
            let right = self.parse_concat()?;
            if matches!(
                self.peek_kind(),
                Some(TokenKind::Eq | TokenKind::Ne | TokenKind::Lt | TokenKind::Le | TokenKind::Gt | TokenKind::Ge)
            ) || self.peek_kw("IS")
                || self.peek_kw("IN")
                || self.peek_kw("LIKE")
                || self.peek_kw("BETWEEN")
            {
                return Err(self.err_here(
                    "chained comparisons are not supported; use parentheses and AND/OR",
                ));
            }
            return Ok(Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            });
        }
        Ok(left)
    }

    fn parse_concat(&mut self) -> GraphResult<Expr> {
        let mut left = self.parse_additive()?;
        while self.eat(&TokenKind::Concat) {
            let right = self.parse_additive()?;
            left = Expr::Binary {
                op: BinaryOp::Concat,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_additive(&mut self) -> GraphResult<Expr> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = if self.eat(&TokenKind::Plus) {
                BinaryOp::Add
            } else if self.eat(&TokenKind::Minus) {
                BinaryOp::Sub
            } else {
                break;
            };
            let right = self.parse_multiplicative()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> GraphResult<Expr> {
        let mut left = self.parse_unary()?;
        loop {
            let op = if self.eat(&TokenKind::Star) {
                BinaryOp::Mul
            } else if self.eat(&TokenKind::Slash) {
                BinaryOp::Div
            } else if self.eat(&TokenKind::Percent) {
                BinaryOp::Mod
            } else {
                break;
            };
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> GraphResult<Expr> {
        if self.eat(&TokenKind::Minus) {
            if self.depth >= MAX_EXPR_DEPTH {
                return Err(self.err_here(format!(
                    "expression exceeds deterministic nesting limit {MAX_EXPR_DEPTH}"
                )));
            }
            self.depth += 1;
            let inner = self.parse_unary();
            self.depth -= 1;
            let inner = inner?;
            if let Expr::Literal(Value::Int(value)) = inner {
                return Ok(Expr::Literal(Value::Int(value.checked_neg().ok_or_else(|| {
                    sql_err(format!(
                        "integer literal overflows i64 at byte {}",
                        self.current_pos()
                    ))
                })?)));
            }
            if let Expr::Literal(Value::Float(value)) = inner {
                return Ok(Expr::Literal(Value::Float(-value)));
            }
            return Ok(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(inner),
            });
        }
        if self.eat(&TokenKind::Plus) {
            return self.parse_unary();
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> GraphResult<Expr> {
        let base = self.parse_primary_atom()?;
        let mut expr = base;
        while self.eat(&TokenKind::LBracket) {
            let index = self.parse_expr()?;
            self.expect(&TokenKind::RBracket, "`]` after index expression")?;
            expr = Expr::Index {
                expr: Box::new(expr),
                index: Box::new(index),
            };
        }
        Ok(expr)
    }

    fn parse_primary_atom(&mut self) -> GraphResult<Expr> {
        if self.eat(&TokenKind::LParen) {
            let expr = self.parse_expr()?;
            self.expect(&TokenKind::RParen, "`)`")?;
            return Ok(expr);
        }
        if self.eat(&TokenKind::LBracket) {
            let mut items = Vec::new();
            if !self.eat(&TokenKind::RBracket) {
                loop {
                    items.push(self.parse_expr()?);
                    if self.eat(&TokenKind::Comma) {
                        continue;
                    }
                    break;
                }
                self.expect(&TokenKind::RBracket, "`]` after list literal")?;
            }
            return Ok(Expr::List(items));
        }
        if self.eat(&TokenKind::LBrace) {
            let mut map = BTreeMap::new();
            if !self.eat(&TokenKind::RBrace) {
                loop {
                    let key = self.parse_any_ident("map key")?;
                    if key.is_empty() {
                        return Err(self.err_here("map key must not be empty"));
                    }
                    self.expect(&TokenKind::Colon, "`:` after map key")?;
                    let value = self.parse_expr()?;
                    if map.insert(key.clone(), value).is_some() {
                        return Err(self.err_here(format!("duplicate map key `{key}`")));
                    }
                    if self.eat(&TokenKind::Comma) {
                        continue;
                    }
                    break;
                }
                self.expect(&TokenKind::RBrace, "`}` after map literal")?;
            }
            return Ok(Expr::Map(map));
        }
        if self.eat_kw("CASE") {
            let operand = if self.peek_kw("WHEN") {
                None
            } else {
                Some(Box::new(self.parse_expr()?))
            };
            let mut branches = Vec::new();
            while self.eat_kw("WHEN") {
                let condition = self.parse_expr()?;
                self.expect_kw("THEN")?;
                let result = self.parse_expr()?;
                branches.push((condition, result));
            }
            if branches.is_empty() {
                return Err(self.err_here("CASE requires at least one WHEN ... THEN branch"));
            }
            let else_expr = if self.eat_kw("ELSE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect_kw("END")?;
            return Ok(Expr::Case {
                operand,
                branches,
                else_expr,
            });
        }
        if self.eat_kw("EXISTS") {
            self.expect(&TokenKind::LBrace, "`{` after EXISTS")?;
            self.eat_kw("MATCH");
            let pattern = self.parse_pattern()?;
            let where_clause = if self.eat_kw("WHERE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect(&TokenKind::RBrace, "`}` after EXISTS pattern")?;
            return Ok(Expr::Exists {
                pattern,
                where_clause,
            });
        }
        if let Some(kind) = self.peek_kind().cloned() {
            match kind {
                TokenKind::Param(name) => {
                    self.pos += 1;
                    return Ok(Expr::Param(name));
                }
                TokenKind::Int(_)
                | TokenKind::Float(_)
                | TokenKind::Str(_)
                | TokenKind::Minus => {
                    return Ok(Expr::Literal(self.parse_literal_value()?));
                }
                TokenKind::Ident { text, quoted } => {
                    if !quoted
                        && matches!(
                            text.to_ascii_uppercase().as_str(),
                            "NULL" | "TRUE" | "FALSE"
                        )
                    {
                        return Ok(Expr::Literal(self.parse_literal_value()?));
                    }
                    if !quoted && is_typed_literal_keyword(&text) {
                        if matches!(self.peek_kind_at(1), Some(TokenKind::Str(_))) {
                            return Ok(Expr::Literal(self.parse_literal_value()?));
                        }
                    }
                    let name = self.parse_any_ident("identifier")?;
                    if self.eat(&TokenKind::LParen) {
                        let mut args = Vec::new();
                        let mut star = false;
                        let mut distinct = false;
                        if self.eat(&TokenKind::RParen) {
                            // zero args
                        } else if self.eat(&TokenKind::Star) {
                            star = true;
                            self.expect(&TokenKind::RParen, "`)` after *")?;
                        } else {
                            if self.eat_kw("DISTINCT") {
                                distinct = true;
                                if self.eat(&TokenKind::Star) {
                                    return Err(self.err_here(
                                        "`DISTINCT *` is not supported; use count(DISTINCT expr)",
                                    ));
                                }
                            }
                            loop {
                                args.push(self.parse_expr()?);
                                if self.eat(&TokenKind::Comma) {
                                    continue;
                                }
                                break;
                            }
                            self.expect(&TokenKind::RParen, "`)`")?;
                        }
                        return Ok(Expr::Call {
                            name,
                            args,
                            star,
                            distinct,
                        });
                    }
                    if !quoted && is_reserved(&name) {
                        return Err(sql_err(format!(
                            "reserved keyword `{name}` cannot be used as variable at byte {}",
                            self.current_pos()
                        )));
                    }
                    if self.eat(&TokenKind::Dot) {
                        let prop = self.parse_any_ident("property name")?;
                        if matches!(self.peek_kind(), Some(TokenKind::Dot)) {
                            return Err(self.err_here(
                                "chained property access `var.prop.prop` is not supported; use indexing or nested maps",
                            ));
                        }
                        return Ok(Expr::Prop(name, prop));
                    }
                    return Ok(Expr::Var(name));
                }
                _ => {}
            }
        }
        Err(self.unexpected("expected expression"))
    }

    fn parse_create(&mut self) -> GraphResult<StatementAst> {
        if self.eat_kw("NODE") {
            if self.peek_kw("LABEL") || self.peek_kw("TYPE") || self.peek_kw("TABLE") {
                self.pos += 1;
                return self.parse_label_declaration(false);
            }
            let id = self.parse_id_literal()?;
            self.expect(&TokenKind::Colon, "`:` before node label")?;
            let label = self.parse_ident("node label")?;
            let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                self.parse_props_exprs()?
            } else {
                BTreeMap::new()
            };
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after CREATE NODE"));
            }
            Ok(StatementAst::CreateNode { id, label, props })
        } else if self.eat_kw("EDGE") {
            if self.peek_kw("LABEL") || self.peek_kw("TYPE") || self.peek_kw("TABLE") {
                self.pos += 1;
                return self.parse_label_declaration(true);
            }
            let id = self.parse_id_literal()?;
            self.expect(&TokenKind::Colon, "`:` before edge label")?;
            let label = self.parse_ident("edge label")?;
            self.expect_kw("FROM")?;
            let from = self.parse_id_literal()?;
            self.expect_kw("TO")?;
            let to = self.parse_id_literal()?;
            let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                self.parse_props_exprs()?
            } else {
                BTreeMap::new()
            };
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after CREATE EDGE"));
            }
            Ok(StatementAst::CreateEdge {
                id,
                label,
                from,
                to,
                props,
            })
        } else {
            Err(self.unexpected("expected NODE or EDGE after CREATE"))
        }
    }

    fn parse_label_declaration(&mut self, edge: bool) -> GraphResult<StatementAst> {
        let label = self.parse_ident(if edge { "edge label" } else { "node label" })?;
        let fields = if self.eat(&TokenKind::LParen) {
            let mut fields = BTreeMap::new();
            if !self.eat(&TokenKind::RParen) {
                loop {
                    let name = self.parse_any_ident("property name")?;
                    if name.is_empty() {
                        return Err(self.err_here("property name must not be empty"));
                    }
                    let ty_name = self.parse_any_ident("property type")?;
                    let ty = LabelFieldType::parse(&ty_name).ok_or_else(|| {
                        self.err_here(format!(
                            "unknown label property type `{ty_name}`; expected ANY, INT, FLOAT, BOOL, TEXT, BLOB, DATE, TIMESTAMP, TIMESTAMPTZ, UUID, JSONB, ARRAY, or INET"
                        ))
                    })?;
                    let not_null = if self.eat_kw("NOT") {
                        self.expect_kw("NULL")?;
                        true
                    } else {
                        false
                    };
                    if fields.insert(name.clone(), LabelField { ty, not_null }).is_some() {
                        return Err(self.err_here(format!("duplicate label field `{name}`")));
                    }
                    if self.eat(&TokenKind::Comma) {
                        continue;
                    }
                    break;
                }
                self.expect(&TokenKind::RParen, "`)` after label schema")?;
            }
            Some(fields)
        } else {
            None
        };
        if !self.at_statement_end() {
            return Err(self.err_here("unexpected input after CREATE label declaration"));
        }
        Ok(StatementAst::CreateLabel {
            edge,
            label,
            fields,
        })
    }

    fn parse_drop(&mut self) -> GraphResult<StatementAst> {
        let edge = if self.eat_kw("NODE") {
            false
        } else if self.eat_kw("EDGE") {
            true
        } else {
            return Err(self.unexpected("expected NODE or EDGE after DROP"));
        };
        if self.peek_kw("LABEL") || self.peek_kw("TYPE") || self.peek_kw("TABLE") {
            self.pos += 1;
        }
        let label = self.parse_ident("label")?;
        if !self.at_statement_end() {
            return Err(self.err_here("unexpected input after DROP label"));
        }
        Ok(StatementAst::DropLabel { edge, label })
    }

    fn parse_merge(&mut self) -> GraphResult<StatementAst> {
        if self.eat_kw("NODE") {
            let id = self.parse_id_literal()?;
            self.expect(&TokenKind::Colon, "`:` before node label")?;
            let label = self.parse_ident("node label")?;
            let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                self.parse_props_exprs()?
            } else {
                BTreeMap::new()
            };
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after MERGE NODE"));
            }
            Ok(StatementAst::MergeNode { id, label, props })
        } else if self.eat_kw("EDGE") {
            let id = self.parse_id_literal()?;
            self.expect(&TokenKind::Colon, "`:` before edge label")?;
            let label = self.parse_ident("edge label")?;
            self.expect_kw("FROM")?;
            let from = self.parse_id_literal()?;
            self.expect_kw("TO")?;
            let to = self.parse_id_literal()?;
            let props = if matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                self.parse_props_exprs()?
            } else {
                BTreeMap::new()
            };
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after MERGE EDGE"));
            }
            Ok(StatementAst::MergeEdge {
                id,
                label,
                from,
                to,
                props,
            })
        } else {
            Err(self.unexpected("expected NODE or EDGE after MERGE"))
        }
    }

    fn parse_delete(&mut self) -> GraphResult<StatementAst> {
        if self.eat_kw("NODE") {
            let id = self.parse_id_literal()?;
            let cascade = if self.eat_kw("CASCADE") || self.eat_kw("DETACH") {
                true
            } else {
                false
            };
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after DELETE NODE"));
            }
            Ok(StatementAst::DeleteNode { id, cascade })
        } else if self.eat_kw("EDGE") {
            let id = self.parse_id_literal()?;
            if !self.at_statement_end() {
                return Err(self.err_here("unexpected input after DELETE EDGE"));
            }
            Ok(StatementAst::DeleteEdge { id })
        } else {
            Err(self.unexpected("expected NODE or EDGE after DELETE"))
        }
    }

    fn parse_set(&mut self) -> GraphResult<StatementAst> {
        if self.eat_kw("NODE") {
            let id = self.parse_id_literal()?;
            let (label, props) = self.parse_set_body()?;
            Ok(StatementAst::SetNode { id, label, props })
        } else if self.eat_kw("EDGE") {
            let id = self.parse_id_literal()?;
            let (label, props) = self.parse_set_body()?;
            Ok(StatementAst::SetEdge { id, label, props })
        } else {
            Err(self.unexpected("expected NODE or EDGE after SET"))
        }
    }

    fn parse_set_body(&mut self) -> GraphResult<(Option<String>, Option<BTreeMap<String, Expr>>)> {
        let mut label = None;
        let mut props = None;
        loop {
            if label.is_none() && self.eat(&TokenKind::Colon) {
                label = Some(self.parse_ident("label")?);
            } else if props.is_none() && matches!(self.peek_kind(), Some(TokenKind::LBrace)) {
                props = Some(self.parse_props_exprs()?);
            } else {
                break;
            }
        }
        if label.is_none() && props.is_none() {
            return Err(self.err_here("SET NODE/EDGE requires :label and/or {properties}"));
        }
        if !self.at_statement_end() {
            return Err(self.err_here("unexpected input after SET"));
        }
        Ok((label, props))
    }

    fn parse_id_literal(&mut self) -> GraphResult<Value> {
        let value = self.parse_literal_value()?;
        validate_id_value(&value)?;
        Ok(value)
    }

    fn at_statement_end(&self) -> bool {
        self.at_end() || matches!(self.peek_kind(), Some(TokenKind::Semicolon))
    }

    fn parse_call_after_call(&mut self) -> GraphResult<CallQuery> {
        self.expect_ident_word("GRAPH")?;
        self.expect(&TokenKind::Dot, "`.` after GRAPH")?;
        let name = self.parse_ident("graph function name")?;
        self.expect(&TokenKind::LParen, "`(`")?;
        let mut args = Vec::new();
        if !self.eat(&TokenKind::RParen) {
            loop {
                args.push(self.parse_literal_value()?);
                if self.eat(&TokenKind::Comma) {
                    continue;
                }
                break;
            }
            self.expect(&TokenKind::RParen, "`)`")?;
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
}

fn is_typed_literal_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "DATE" | "TIMESTAMP" | "TIMESTAMPTZ" | "UUID" | "JSONB" | "BLOB" | "INET" | "ARRAY"
    )
}

fn parse_typed_literal(kind: &str, raw: &str, pos: usize) -> GraphResult<Value> {
    match kind {
        "DATE" => parse_date(raw)
            .map(Value::Date)
            .ok_or_else(|| sql_err(format!("invalid DATE literal at byte {pos}"))),
        "TIMESTAMP" => parse_timestamp(raw)
            .map(Value::Timestamp)
            .ok_or_else(|| sql_err(format!("invalid TIMESTAMP literal at byte {pos}"))),
        "TIMESTAMPTZ" => parse_timestamptz(raw)
            .map(Value::TimestampTz)
            .ok_or_else(|| sql_err(format!("invalid TIMESTAMPTZ literal at byte {pos}"))),
        "UUID" => parse_uuid(raw)
            .map(Value::Uuid)
            .ok_or_else(|| sql_err(format!("invalid UUID literal at byte {pos}"))),
        "JSONB" => axion_json::parse(raw)
            .map(Value::Jsonb)
            .map_err(|_| sql_err(format!("invalid JSONB literal at byte {pos}"))),
        "BLOB" => parse_blob_hex(raw, pos).map(Value::Blob),
        "INET" => parse_inet(raw)
            .map(Value::Inet)
            .ok_or_else(|| sql_err(format!("invalid INET literal at byte {pos}"))),
        "ARRAY" => parse_array_text(raw)
            .map(|items| Value::Array(items.into_iter().map(Value::Text).collect()))
            .ok_or_else(|| sql_err(format!("invalid ARRAY literal at byte {pos}"))),
        _ => Err(sql_err(format!("unsupported literal type {kind}"))),
    }
}

fn parse_blob_hex(raw: &str, pos: usize) -> GraphResult<Vec<u8>> {
    let compact: String = raw.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    let bytes = compact.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(sql_err(format!(
            "BLOB hex literal must have an even number of digits at byte {pos}"
        )));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let hex = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    for pair in bytes.chunks(2) {
        let high = hex(pair[0])
            .ok_or_else(|| sql_err(format!("invalid BLOB hex digit at byte {pos}")))?;
        let low =
            hex(pair[1]).ok_or_else(|| sql_err(format!("invalid BLOB hex digit at byte {pos}")))?;
        out.push((high << 4) | low);
    }
    Ok(out)
}

fn validate_id_value(value: &Value) -> GraphResult<()> {
    match value {
        Value::Int(_) => Ok(()),
        Value::Text(text) if !text.is_empty() => Ok(()),
        Value::Text(_) => Err(sql_err("graph id string must not be empty")),
        _ => Err(sql_err(
            "graph id must be an integer or non-empty string literal",
        )),
    }
}

fn id_value_to_graph_id(value: &Value) -> GraphResult<GraphId> {
    validate_id_value(value)?;
    Ok(match value {
        Value::Int(id) => GraphId::Int(*id),
        Value::Text(text) => GraphId::Str(text.clone()),
        _ => unreachable!("validated"),
    })
}

fn is_reserved(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "MATCH"
            | "OPTIONAL"
            | "WHERE"
            | "AND"
            | "OR"
            | "NOT"
            | "RETURN"
            | "WITH"
            | "UNION"
            | "ALL"
            | "ORDER"
            | "BY"
            | "ASC"
            | "DESC"
            | "LIMIT"
            | "OFFSET"
            | "AS"
            | "IS"
            | "NULL"
            | "TRUE"
            | "FALSE"
            | "CALL"
            | "CREATE"
            | "DELETE"
            | "SET"
            | "NODE"
            | "EDGE"
            | "FROM"
            | "TO"
            | "CASCADE"
            | "DETACH"
            | "BEGIN"
            | "COMMIT"
            | "ROLLBACK"
            | "TRANSACTION"
            | "SAVEPOINT"
            | "RELEASE"
            | "DISTINCT"
            | "GROUP"
            | "HAVING"
            | "CASE"
            | "WHEN"
            | "THEN"
            | "ELSE"
            | "END"
            | "IN"
            | "LIKE"
            | "ESCAPE"
            | "BETWEEN"
            | "EXISTS"
            | "MERGE"
    )
}

#[derive(Debug, Clone)]
enum StatementAst {
    Query(UnionQueryAst),
    Call(CallQuery),
    CreateNode {
        id: Value,
        label: String,
        props: BTreeMap<String, Expr>,
    },
    CreateEdge {
        id: Value,
        label: String,
        from: Value,
        to: Value,
        props: BTreeMap<String, Expr>,
    },
    DeleteNode {
        id: Value,
        cascade: bool,
    },
    DeleteEdge {
        id: Value,
    },
    SetNode {
        id: Value,
        label: Option<String>,
        props: Option<BTreeMap<String, Expr>>,
    },
    SetEdge {
        id: Value,
        label: Option<String>,
        props: Option<BTreeMap<String, Expr>>,
    },
    CreateLabel {
        edge: bool,
        label: String,
        fields: Option<BTreeMap<String, LabelField>>,
    },
    DropLabel {
        edge: bool,
        label: String,
    },
    MergeNode {
        id: Value,
        label: String,
        props: BTreeMap<String, Expr>,
    },
    MergeEdge {
        id: Value,
        label: String,
        from: Value,
        to: Value,
        props: BTreeMap<String, Expr>,
    },
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
}

#[derive(Debug, Clone)]
struct UnionQueryAst {
    branches: Vec<QueryBranchAst>,
    union_all: Vec<bool>,
    order_by: Vec<OrderItemAst>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Debug, Clone)]
struct QueryBranchAst {
    clauses: Vec<ClauseAst>,
    returns: Option<Vec<SelectItem>>,
    return_distinct: bool,
    group_by: Vec<Expr>,
    having: Option<Expr>,
}

#[derive(Debug, Clone)]
enum ClauseAst {
    Match {
        optional: bool,
        pattern: Pattern,
        where_clause: Option<Expr>,
    },
    With {
        distinct: bool,
        items: Vec<SelectItem>,
        group_by: Vec<Expr>,
        having: Option<Expr>,
        where_clause: Option<Expr>,
        order_by: Vec<OrderItemAst>,
        limit: Option<usize>,
        offset: Option<usize>,
    },
    Set {
        assignments: Vec<AssignmentAst>,
    },
    Delete {
        targets: Vec<String>,
        detach: bool,
    },
}

#[derive(Debug, Clone)]
enum AssignmentAst {
    Property {
        var: String,
        prop: String,
        expr: Expr,
    },
    Replace {
        var: String,
        props: BTreeMap<String, Expr>,
    },
    Label {
        var: String,
        label: String,
    },
}

#[derive(Debug, Clone)]
struct SelectItem {
    expr: Expr,
    alias: Option<String>,
}

#[derive(Debug, Clone)]
struct OrderItemAst {
    expr: Expr,
    descending: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct Pattern {
    nodes: Vec<NodePattern>,
    edges: Vec<EdgePattern>,
}

#[derive(Debug, Clone, PartialEq)]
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

#[derive(Debug, Clone, PartialEq)]
struct EdgePattern {
    var: Option<String>,
    label: Option<String>,
    props: BTreeMap<String, Value>,
    var_length: Option<VarLength>,
    dir: PatternDir,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct VarLength {
    min: usize,
    max: usize,
}

#[derive(Debug, Clone, PartialEq)]
enum IsKind {
    Null,
    True,
    False,
}

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Literal(Value),
    Param(String),
    Var(String),
    Prop(String, String),
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsPred {
        expr: Box<Expr>,
        kind: IsKind,
        negated: bool,
    },
    Call {
        name: String,
        args: Vec<Expr>,
        star: bool,
        distinct: bool,
    },
    Case {
        operand: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    InList {
        expr: Box<Expr>,
        items: Vec<Expr>,
        negated: bool,
    },
    InExpr {
        expr: Box<Expr>,
        rhs: Box<Expr>,
        negated: bool,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape: Option<Box<Expr>>,
        negated: bool,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    List(Vec<Expr>),
    Map(BTreeMap<String, Expr>),
    Index {
        expr: Box<Expr>,
        index: Box<Expr>,
    },
    Exists {
        pattern: Pattern,
        where_clause: Option<Box<Expr>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BinaryOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
}

// ---------------------------------------------------------------------------
// Resolution / validation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VarKind {
    Node,
    Edge,
    Scalar,
}

type Scope = BTreeMap<String, VarKind>;

#[derive(Debug, Clone)]
struct ResolvedSelectItem {
    expr: Expr,
    name: String,
    preserve: Option<VarKind>,
}

#[derive(Debug, Clone)]
struct ResolvedMatch {
    optional: bool,
    pattern: Pattern,
    where_clause: Option<Expr>,
}

#[derive(Debug, Clone)]
struct ResolvedWith {
    distinct: bool,
    items: Vec<ResolvedSelectItem>,
    group_by: Vec<Expr>,
    having: Option<Expr>,
    where_clause: Option<Expr>,
    order_by: Vec<ResolvedWithOrderItem>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Debug, Clone)]
struct ResolvedWithOrderItem {
    key: ResolvedKey,
    descending: bool,
}

#[derive(Debug, Clone)]
enum ResolvedAssignment {
    Property {
        var: String,
        prop: String,
        expr: Expr,
    },
    Replace {
        var: String,
        props: BTreeMap<String, Expr>,
    },
    Label {
        var: String,
        label: String,
    },
}

#[derive(Debug, Clone)]
enum ResolvedClause {
    Match(ResolvedMatch),
    With(ResolvedWith),
    Set(Vec<ResolvedAssignment>),
    Delete { targets: Vec<String>, detach: bool },
}

#[derive(Debug, Clone)]
struct ResolvedBranch {
    clauses: Vec<ResolvedClause>,
    returns: Option<Vec<ResolvedSelectItem>>,
    return_distinct: bool,
    group_by: Vec<Expr>,
    having: Option<Expr>,
    columns: Vec<String>,
    pre_return_scope: Scope,
    return_types: Vec<Option<ColumnType>>,
    mutating: bool,
}

#[derive(Debug, Clone)]
enum ResolvedKey {
    Column(usize),
    Expr(Expr),
}

#[derive(Debug, Clone)]
struct ResolvedOrderItem {
    key: ResolvedKey,
    descending: bool,
}

#[derive(Debug, Clone)]
struct ResolvedUnionQuery {
    branches: Vec<ResolvedBranch>,
    union_all: Vec<bool>,
    order_by: Vec<ResolvedOrderItem>,
    limit: Option<usize>,
    offset: Option<usize>,
    columns: Vec<String>,
    mutating: bool,
}

#[derive(Debug, Clone)]
enum PreparedStatement {
    Query(ResolvedUnionQuery),
    Call(CallQuery),
    CreateNode {
        id: Value,
        label: String,
        props: BTreeMap<String, Expr>,
    },
    CreateEdge {
        id: Value,
        label: String,
        from: Value,
        to: Value,
        props: BTreeMap<String, Expr>,
    },
    DeleteNode {
        id: Value,
        cascade: bool,
    },
    DeleteEdge {
        id: Value,
    },
    SetNode {
        id: Value,
        label: Option<String>,
        props: Option<BTreeMap<String, Expr>>,
    },
    SetEdge {
        id: Value,
        label: Option<String>,
        props: Option<BTreeMap<String, Expr>>,
    },
    CreateLabel {
        edge: bool,
        label: String,
        fields: Option<BTreeMap<String, LabelField>>,
    },
    DropLabel {
        edge: bool,
        label: String,
    },
    MergeNode {
        id: Value,
        label: String,
        props: BTreeMap<String, Expr>,
    },
    MergeEdge {
        id: Value,
        label: String,
        from: Value,
        to: Value,
        props: BTreeMap<String, Expr>,
    },
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
}

impl PreparedStatement {
    fn is_mutation(&self) -> bool {
        match self {
            PreparedStatement::Query(q) => q.mutating,
            PreparedStatement::CreateNode { .. }
            | PreparedStatement::CreateEdge { .. }
            | PreparedStatement::DeleteNode { .. }
            | PreparedStatement::DeleteEdge { .. }
            | PreparedStatement::SetNode { .. }
            | PreparedStatement::SetEdge { .. }
            | PreparedStatement::CreateLabel { .. }
            | PreparedStatement::DropLabel { .. }
            | PreparedStatement::MergeNode { .. }
            | PreparedStatement::MergeEdge { .. } => true,
            _ => false,
        }
    }
}

fn resolve_statement(statement: StatementAst) -> GraphResult<PreparedStatement> {
    match statement {
        StatementAst::Query(query) => Ok(PreparedStatement::Query(resolve_query(query)?)),
        StatementAst::Call(call) => Ok(PreparedStatement::Call(call)),
        StatementAst::CreateNode { id, label, props } => {
            validate_const_props(&props)?;
            Ok(PreparedStatement::CreateNode { id, label, props })
        }
        StatementAst::CreateEdge {
            id,
            label,
            from,
            to,
            props,
        } => {
            validate_id_value(&from)?;
            validate_id_value(&to)?;
            validate_const_props(&props)?;
            Ok(PreparedStatement::CreateEdge {
                id,
                label,
                from,
                to,
                props,
            })
        }
        StatementAst::DeleteNode { id, cascade } => {
            validate_id_value(&id)?;
            Ok(PreparedStatement::DeleteNode { id, cascade })
        }
        StatementAst::DeleteEdge { id } => {
            validate_id_value(&id)?;
            Ok(PreparedStatement::DeleteEdge { id })
        }
        StatementAst::SetNode { id, label, props } => {
            validate_id_value(&id)?;
            if let Some(props) = &props {
                validate_const_props(props)?;
            }
            Ok(PreparedStatement::SetNode { id, label, props })
        }
        StatementAst::SetEdge { id, label, props } => {
            validate_id_value(&id)?;
            if let Some(props) = &props {
                validate_const_props(props)?;
            }
            Ok(PreparedStatement::SetEdge { id, label, props })
        }
        StatementAst::CreateLabel {
            edge,
            label,
            fields,
        } => {
            if let Some(fields) = &fields {
                for (name, _) in fields {
                    if name.is_empty() {
                        return Err(sql_err("label field name must not be empty"));
                    }
                }
            }
            Ok(PreparedStatement::CreateLabel {
                edge,
                label,
                fields,
            })
        }
        StatementAst::DropLabel { edge, label } => {
            Ok(PreparedStatement::DropLabel { edge, label })
        }
        StatementAst::MergeNode { id, label, props } => {
            validate_const_props(&props)?;
            Ok(PreparedStatement::MergeNode { id, label, props })
        }
        StatementAst::MergeEdge {
            id,
            label,
            from,
            to,
            props,
        } => {
            validate_id_value(&from)?;
            validate_id_value(&to)?;
            validate_const_props(&props)?;
            Ok(PreparedStatement::MergeEdge {
                id,
                label,
                from,
                to,
                props,
            })
        }
        StatementAst::Begin => Ok(PreparedStatement::Begin),
        StatementAst::Commit => Ok(PreparedStatement::Commit),
        StatementAst::Rollback => Ok(PreparedStatement::Rollback),
        StatementAst::Savepoint(name) => Ok(PreparedStatement::Savepoint(name)),
        StatementAst::RollbackToSavepoint(name) => {
            Ok(PreparedStatement::RollbackToSavepoint(name))
        }
        StatementAst::ReleaseSavepoint(name) => {
            Ok(PreparedStatement::ReleaseSavepoint(name))
        }
    }
}

fn validate_const_props(props: &BTreeMap<String, Expr>) -> GraphResult<()> {
    let empty = Scope::new();
    for (key, expr) in props {
        if key.is_empty() {
            return Err(sql_err("property key must not be empty"));
        }
        validate_expr(expr, &empty, false)?;
        if contains_aggregate(expr) {
            return Err(sql_err(
                "aggregate functions are not allowed in mutation property values",
            ));
        }
    }
    Ok(())
}

fn resolve_query(query: UnionQueryAst) -> GraphResult<ResolvedUnionQuery> {
    let mut branches = Vec::with_capacity(query.branches.len());
    for branch in query.branches {
        branches.push(resolve_branch(branch)?);
    }
    let columns = branches
        .first()
        .map(|b| b.columns.clone())
        .unwrap_or_default();
    let any_mutating = branches.iter().any(|branch| branch.mutating);
    if any_mutating && branches.len() > 1 {
        return Err(sql_err(
            "UNION with mutating branches (SET/DELETE) is not supported",
        ));
    }
    for branch in &branches[1..] {
        if branch.columns.len() != columns.len() {
            return Err(sql_err(format!(
                "UNION branches must have the same column count (expected {}, got {})",
                columns.len(),
                branch.columns.len()
            )));
        }
    }
    for branch in &branches[1..] {
        for (idx, expected) in branches[0].return_types.iter().enumerate() {
            let actual = branch.return_types.get(idx).copied().flatten();
            if !types_compatible(*expected, actual) {
                return Err(sql_err(format!(
                    "UNION column {} (`{}`) has incompatible static types {:?} and {:?}",
                    idx + 1,
                    columns[idx],
                    expected,
                    actual
                )));
            }
        }
    }
    let single_branch = branches.len() == 1;
    let mut order_by = Vec::with_capacity(query.order_by.len());
    for item in query.order_by {
        let key = if single_branch {
            let branch = &branches[0];
            let Some(returns) = &branch.returns else {
                return Err(sql_err(
                    "ORDER BY requires RETURN; mutation-only branches return an operation/id summary",
                ));
            };
            match &item.expr {
                Expr::Literal(Value::Int(ordinal)) => {
                    let n = usize::try_from(*ordinal).ok();
                    match n {
                        Some(n) if (1..=columns.len()).contains(&n) => {
                            ResolvedKey::Column(n - 1)
                        }
                        _ => {
                            return Err(sql_err(format!(
                                "ORDER BY ordinal {ordinal} is out of range 1..={}",
                                columns.len()
                            )))
                        }
                    }
                }
                Expr::Var(name) => {
                    if let Some(idx) = branch.columns.iter().position(|c| c == name) {
                        ResolvedKey::Column(idx)
                    } else if branch.pre_return_scope.contains_key(name) {
                        ResolvedKey::Expr(Expr::Var(name.clone()))
                    } else {
                        return Err(sql_err(format!(
                            "ORDER BY references unknown alias or variable `{name}`"
                        )));
                    }
                }
                expr => {
                    validate_expr(expr, &branch.pre_return_scope, true)?;
                    if contains_aggregate(expr)
                        && !returns.iter().any(|r| contains_aggregate(&r.expr))
                    {
                        return Err(sql_err(
                            "ORDER BY aggregate requires an aggregate RETURN/WITH projection",
                        ));
                    }
                    ResolvedKey::Expr(expr.clone())
                }
            }
        } else {
            match &item.expr {
                Expr::Literal(Value::Int(ordinal)) => {
                    let n = usize::try_from(*ordinal).ok();
                    match n {
                        Some(n) if (1..=columns.len()).contains(&n) => {
                            ResolvedKey::Column(n - 1)
                        }
                        _ => {
                            return Err(sql_err(format!(
                                "ORDER BY ordinal {ordinal} is out of range 1..={}",
                                columns.len()
                            )))
                        }
                    }
                }
                Expr::Var(name) => match columns.iter().position(|c| c == name) {
                    Some(idx) => ResolvedKey::Column(idx),
                    None => {
                        return Err(sql_err(format!(
                            "UNION ORDER BY supports projected output column names only; unknown `{name}`"
                        )))
                    }
                },
                _ => {
                    return Err(sql_err(
                        "UNION ORDER BY supports projected output column names or ordinals only",
                    ))
                }
            }
        };
        order_by.push(ResolvedOrderItem {
            key,
            descending: item.descending,
        });
    }
    Ok(ResolvedUnionQuery {
        branches,
        union_all: query.union_all,
        order_by,
        limit: query.limit,
        offset: query.offset,
        columns,
        mutating: any_mutating,
    })
}

fn register_pattern_vars(scope: &mut Scope, pattern: &Pattern) -> GraphResult<()> {
    if pattern.edges.len() > MAX_PATTERN_HOPS {
        return Err(sql_err(format!(
            "pattern exceeds deterministic hop limit {MAX_PATTERN_HOPS}"
        )));
    }
    for node in &pattern.nodes {
        if let Some(var) = &node.var {
            register_pattern_var(scope, var, VarKind::Node)?;
        }
    }
    for edge in &pattern.edges {
        if edge.var_length.is_some() && edge.var.is_some() {
            return Err(sql_err(format!(
                "variable-length edge pattern cannot bind edge variable `{}`",
                edge.var.as_deref().unwrap_or_default()
            )));
        }
        if let Some(var) = &edge.var {
            register_pattern_var(scope, var, VarKind::Edge)?;
        }
    }
    Ok(())
}

fn resolve_branch(branch: QueryBranchAst) -> GraphResult<ResolvedBranch> {
    let mut scope = Scope::new();
    let mut clauses = Vec::new();
    let mut mutating = false;
    for clause in branch.clauses {
        match clause {
            ClauseAst::Match {
                optional,
                pattern,
                where_clause,
            } => {
                register_pattern_vars(&mut scope, &pattern)?;
                if let Some(where_expr) = &where_clause {
                    validate_expr(where_expr, &scope, false)?;
                }
                clauses.push(ResolvedClause::Match(ResolvedMatch {
                    optional,
                    pattern,
                    where_clause,
                }));
            }
            ClauseAst::With {
                distinct,
                items,
                group_by,
                having,
                where_clause,
                order_by,
                limit,
                offset,
            } => {
                let resolved = resolve_select_items(items, &scope, true, true)?;
                let mut new_scope = Scope::new();
                for item in &resolved {
                    let kind = item.preserve.unwrap_or(VarKind::Scalar);
                    new_scope.insert(item.name.clone(), kind);
                }
                for expr in &group_by {
                    validate_expr(expr, &scope, false)?;
                }
                if let Some(having_expr) = &having {
                    validate_expr(having_expr, &scope, true)?;
                }
                if let Some(where_expr) = &where_clause {
                    validate_expr(where_expr, &new_scope, false)?;
                }
                let mut resolved_order = Vec::with_capacity(order_by.len());
                for item in order_by {
                    let key = match &item.expr {
                        Expr::Literal(Value::Int(ordinal)) => {
                            let n = usize::try_from(*ordinal).ok();
                            match n {
                                Some(n) if (1..=resolved.len()).contains(&n) => {
                                    ResolvedKey::Column(n - 1)
                                }
                                _ => {
                                    return Err(sql_err(format!(
                                        "WITH ORDER BY ordinal {ordinal} is out of range 1..={}",
                                        resolved.len()
                                    )))
                                }
                            }
                        }
                        Expr::Var(name) => {
                            if let Some(idx) =
                                resolved.iter().position(|item| &item.name == name)
                            {
                                ResolvedKey::Column(idx)
                            } else {
                                return Err(sql_err(format!(
                                    "WITH ORDER BY references unknown projected alias `{name}`"
                                )));
                            }
                        }
                        expr => {
                            if contains_aggregate(expr) {
                                if let Some(idx) = resolved.iter().position(|item| {
                                    expr_name(&item.expr) == expr_name(expr)
                                }) {
                                    ResolvedKey::Column(idx)
                                } else {
                                    return Err(sql_err(
                                        "WITH ORDER BY aggregate expression must match a projected WITH item; alias it",
                                    ));
                                }
                            } else {
                                validate_expr(expr, &new_scope, false)?;
                                ResolvedKey::Expr(expr.clone())
                            }
                        }
                    };
                    resolved_order.push(ResolvedWithOrderItem {
                        key,
                        descending: item.descending,
                    });
                }
                scope = new_scope;
                clauses.push(ResolvedClause::With(ResolvedWith {
                    distinct,
                    items: resolved,
                    group_by,
                    having,
                    where_clause,
                    order_by: resolved_order,
                    limit,
                    offset,
                }));
            }
            ClauseAst::Set { assignments } => {
                let mut resolved = Vec::with_capacity(assignments.len());
                for assignment in assignments {
                    match assignment {
                        AssignmentAst::Property { var, prop, expr } => {
                            require_element_var(&scope, &var, "SET")?;
                            validate_expr(&expr, &scope, false)?;
                            if prop.is_empty() {
                                return Err(sql_err("property key must not be empty"));
                            }
                            resolved.push(ResolvedAssignment::Property { var, prop, expr });
                        }
                        AssignmentAst::Replace { var, props } => {
                            require_element_var(&scope, &var, "SET")?;
                            for (key, expr) in &props {
                                if key.is_empty() {
                                    return Err(sql_err("property key must not be empty"));
                                }
                                validate_expr(expr, &scope, false)?;
                            }
                            resolved.push(ResolvedAssignment::Replace { var, props });
                        }
                        AssignmentAst::Label { var, label } => {
                            require_element_var(&scope, &var, "SET")?;
                            if label.is_empty() {
                                return Err(sql_err("label must not be empty"));
                            }
                            resolved.push(ResolvedAssignment::Label { var, label });
                        }
                    }
                }
                mutating = true;
                clauses.push(ResolvedClause::Set(resolved));
            }
            ClauseAst::Delete { targets, detach } => {
                for target in &targets {
                    require_element_var(&scope, target, "DELETE")?;
                }
                mutating = true;
                clauses.push(ResolvedClause::Delete { targets, detach });
            }
        }
    }
    let pre_return_scope = scope.clone();
    if let Some(returns) = branch.returns {
        let resolved = resolve_select_items(returns, &scope, false, false)?;
        for expr in &branch.group_by {
            validate_expr(expr, &scope, false)?;
        }
        if let Some(having_expr) = &branch.having {
            validate_expr(having_expr, &scope, true)?;
        }
        let columns = resolved.iter().map(|item| item.name.clone()).collect();
        let return_types = resolved
            .iter()
            .map(|item| infer_type(&item.expr, &scope))
            .collect();
        Ok(ResolvedBranch {
            clauses,
            returns: Some(resolved),
            return_distinct: branch.return_distinct,
            group_by: branch.group_by,
            having: branch.having,
            columns,
            pre_return_scope,
            return_types,
            mutating,
        })
    } else {
        if !matches!(
            clauses.last(),
            Some(ResolvedClause::Set(_)) | Some(ResolvedClause::Delete { .. })
        ) {
            return Err(sql_err(
                "query branches without RETURN must end with a SET or DELETE clause",
            ));
        }
        Ok(ResolvedBranch {
            clauses,
            returns: None,
            return_distinct: false,
            group_by: Vec::new(),
            having: None,
            columns: vec!["operation".to_string(), "id".to_string()],
            pre_return_scope,
            return_types: vec![Some(ColumnType::Text), None],
            mutating: true,
        })
    }
}

fn require_element_var(scope: &Scope, var: &str, clause: &str) -> GraphResult<()> {
    match scope.get(var) {
        Some(VarKind::Node) | Some(VarKind::Edge) => Ok(()),
        Some(VarKind::Scalar) => Err(sql_err(format!(
            "{clause} target `{var}` is a scalar variable, not a node or edge"
        ))),
        None => Err(sql_err(format!(
            "{clause} references unknown variable `{var}`"
        ))),
    }
}

fn register_pattern_var(scope: &mut Scope, name: &str, kind: VarKind) -> GraphResult<()> {
    if let Some(existing) = scope.get(name) {
        if *existing != kind {
            return Err(sql_err(format!(
                "variable `{name}` cannot be used as both {} and {}",
                kind_label(*existing),
                kind_label(kind)
            )));
        }
    } else {
        scope.insert(name.to_string(), kind);
    }
    Ok(())
}

fn kind_label(kind: VarKind) -> &'static str {
    match kind {
        VarKind::Node => "a node",
        VarKind::Edge => "an edge",
        VarKind::Scalar => "a scalar",
    }
}

fn resolve_select_items(
    items: Vec<SelectItem>,
    scope: &Scope,
    require_alias_for_non_var: bool,
    is_with: bool,
) -> GraphResult<Vec<ResolvedSelectItem>> {
    let mut resolved = Vec::with_capacity(items.len());
    let mut columns = Vec::new();
    for item in items {
        validate_expr(&item.expr, scope, true)?;
        if require_alias_for_non_var
            && item.alias.is_none()
            && !matches!(&item.expr, Expr::Var(_))
        {
            return Err(sql_err(
                "WITH expressions other than bare variables require an `AS` alias",
            ));
        }
        let name = item.alias.unwrap_or_else(|| expr_name(&item.expr));
        if name.is_empty() {
            return Err(sql_err("output column name must not be empty"));
        }
        if columns.contains(&name) {
            return Err(sql_err(format!(
                "duplicate output column `{name}`; use `AS` to disambiguate"
            )));
        }
        columns.push(name.clone());
        let preserve = if is_with {
            match &item.expr {
                Expr::Var(var) => match scope.get(var) {
                    Some(VarKind::Node) => Some(VarKind::Node),
                    Some(VarKind::Edge) => Some(VarKind::Edge),
                    _ => None,
                },
                _ => None,
            }
        } else {
            None
        };
        resolved.push(ResolvedSelectItem {
            expr: item.expr,
            name,
            preserve,
        });
    }
    Ok(resolved)
}

fn validate_expr(expr: &Expr, scope: &Scope, allow_agg: bool) -> GraphResult<()> {
    validate_expr_inner(expr, scope, allow_agg, false)
}

fn validate_expr_inner(
    expr: &Expr,
    scope: &Scope,
    allow_agg: bool,
    inside_agg: bool,
) -> GraphResult<()> {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => Ok(()),
        Expr::Var(name) => {
            if scope.contains_key(name) {
                Ok(())
            } else {
                let bound = if scope.is_empty() {
                    "(none)".to_string()
                } else {
                    scope.keys().cloned().collect::<Vec<_>>().join(", ")
                };
                Err(sql_err(format!(
                    "unknown variable `{name}`; bound variables are: {bound}"
                )))
            }
        }
        Expr::Prop(name, _) => match scope.get(name) {
            None => Err(sql_err(format!(
                "unknown variable `{name}`; bound variables are: {}",
                scope.keys().cloned().collect::<Vec<_>>().join(", ")
            ))),
            Some(VarKind::Scalar) => Err(sql_err(format!(
                "cannot access property on scalar variable `{name}`"
            ))),
            Some(_) => Ok(()),
        },
        Expr::Unary { expr, .. } => validate_expr_inner(expr, scope, allow_agg, inside_agg),
        Expr::Binary { left, right, .. } => {
            validate_expr_inner(left, scope, allow_agg, inside_agg)?;
            validate_expr_inner(right, scope, allow_agg, inside_agg)
        }
        Expr::IsPred { expr, .. } => validate_expr_inner(expr, scope, allow_agg, inside_agg),
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            if let Some(operand) = operand {
                validate_expr_inner(operand, scope, allow_agg, inside_agg)?;
            }
            for (when, then) in branches {
                validate_expr_inner(when, scope, allow_agg, inside_agg)?;
                validate_expr_inner(then, scope, allow_agg, inside_agg)?;
            }
            if let Some(else_expr) = else_expr {
                validate_expr_inner(else_expr, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
        Expr::InList { expr, items, .. } => {
            validate_expr_inner(expr, scope, allow_agg, inside_agg)?;
            for item in items {
                validate_expr_inner(item, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
        Expr::InExpr { expr, rhs, .. } => {
            validate_expr_inner(expr, scope, allow_agg, inside_agg)?;
            validate_expr_inner(rhs, scope, allow_agg, inside_agg)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            validate_expr_inner(expr, scope, allow_agg, inside_agg)?;
            validate_expr_inner(pattern, scope, allow_agg, inside_agg)?;
            if let Some(escape) = escape {
                validate_expr_inner(escape, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_expr_inner(expr, scope, allow_agg, inside_agg)?;
            validate_expr_inner(low, scope, allow_agg, inside_agg)?;
            validate_expr_inner(high, scope, allow_agg, inside_agg)
        }
        Expr::List(items) => {
            for item in items {
                validate_expr_inner(item, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
        Expr::Map(entries) => {
            for value in entries.values() {
                validate_expr_inner(value, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
        Expr::Index { expr, index } => {
            validate_expr_inner(expr, scope, allow_agg, inside_agg)?;
            validate_expr_inner(index, scope, allow_agg, inside_agg)
        }
        Expr::Exists {
            pattern,
            where_clause,
        } => {
            if inside_agg {
                return Err(sql_err("EXISTS cannot be nested inside an aggregate function"));
            }
            let mut sub_scope = scope.clone();
            register_pattern_vars(&mut sub_scope, pattern)?;
            if let Some(where_expr) = where_clause {
                validate_expr_inner(where_expr, &sub_scope, false, false)?;
                if contains_aggregate(where_expr) {
                    return Err(sql_err("aggregate functions are not allowed inside EXISTS"));
                }
            }
            Ok(())
        }
        Expr::Call {
            name,
            args,
            star,
            distinct,
        } => {
            let lower = name.to_ascii_lowercase();
            if is_aggregate_name(&lower) {
                if !allow_agg {
                    return Err(sql_err(format!(
                        "aggregate function `{lower}` is only allowed in RETURN/WITH/HAVING/ORDER BY"
                    )));
                }
                if inside_agg {
                    return Err(sql_err("nested aggregate functions are not supported"));
                }
                match lower.as_str() {
                    "count" => {
                        if *star {
                            if *distinct {
                                return Err(sql_err(
                                    "count(DISTINCT *) is not supported; use count(DISTINCT expr)",
                                ));
                            }
                            if !args.is_empty() {
                                return Err(sql_err("count(*) does not accept arguments"));
                            }
                            return Ok(());
                        }
                        if args.len() != 1 {
                            return Err(sql_err(format!(
                                "count expects 1 argument, got {}",
                                args.len()
                            )));
                        }
                    }
                    _ => {
                        if *star {
                            return Err(sql_err(format!(
                                "{lower}(*) is not supported; only count(*)"
                            )));
                        }
                        if args.len() != 1 {
                            return Err(sql_err(format!(
                                "{lower} expects 1 argument, got {}",
                                args.len()
                            )));
                        }
                    }
                }
                for arg in args {
                    validate_expr_inner(arg, scope, allow_agg, true)?;
                }
                return Ok(());
            }
            if *distinct {
                return Err(sql_err(format!(
                    "DISTINCT is only supported inside aggregate functions, not `{lower}`"
                )));
            }
            let arity_ok = match lower.as_str() {
                "id" | "lower" | "upper" | "length" | "size" | "abs" | "round" | "floor"
                | "ceil" | "trim" | "ltrim" | "rtrim" | "keys" | "label" | "type" => {
                    args.len() == 1 && !*star
                }
                "coalesce" => !args.is_empty() && !*star,
                "replace" => args.len() == 3 && !*star,
                "substr" | "substring" => (args.len() == 2 || args.len() == 3) && !*star,
                "starts_with" | "ends_with" | "contains" => args.len() == 2 && !*star,
                _ => {
                    return Err(sql_err(format!(
                        "unsupported function `{name}`; supported: id, label, type, coalesce, lower, upper, trim, ltrim, rtrim, replace, substr, starts_with, ends_with, contains, length, size, keys, abs, round, floor, ceil, count, sum, min, max, avg"
                    )))
                }
            };
            if !arity_ok {
                return Err(sql_err(format!("invalid argument count for function `{lower}`")));
            }
            if lower == "label" || lower == "type" {
                let Expr::Var(var) = &args[0] else {
                    return Err(sql_err(format!(
                        "{lower}() argument must be a node/edge variable"
                    )));
                };
                match scope.get(var) {
                    Some(VarKind::Node) | Some(VarKind::Edge) => {}
                    Some(VarKind::Scalar) => {
                        return Err(sql_err(format!(
                            "{lower}() requires a node or edge variable, `{var}` is scalar"
                        )))
                    }
                    None => {
                        return Err(sql_err(format!(
                            "unknown variable `{var}` in {lower}()"
                        )))
                    }
                }
            }
            for arg in args {
                validate_expr_inner(arg, scope, allow_agg, inside_agg)?;
            }
            Ok(())
        }
    }
}

fn is_aggregate_name(lower: &str) -> bool {
    matches!(lower, "count" | "sum" | "min" | "max" | "avg")
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Var(_) | Expr::Prop(_, _) => false,
        Expr::Unary { expr, .. } => contains_aggregate(expr),
        Expr::Binary { left, right, .. } => contains_aggregate(left) || contains_aggregate(right),
        Expr::IsPred { expr, .. } => contains_aggregate(expr),
        Expr::Call { name, args, .. } => {
            is_aggregate_name(&name.to_ascii_lowercase())
                || args.iter().any(contains_aggregate)
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand.as_deref().is_some_and(contains_aggregate)
                || branches.iter().any(|(when, then)| {
                    contains_aggregate(when) || contains_aggregate(then)
                })
                || else_expr.as_deref().is_some_and(contains_aggregate)
        }
        Expr::InList { expr, items, .. } => {
            contains_aggregate(expr) || items.iter().any(contains_aggregate)
        }
        Expr::InExpr { expr, rhs, .. } => contains_aggregate(expr) || contains_aggregate(rhs),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            contains_aggregate(expr)
                || contains_aggregate(pattern)
                || escape.as_deref().is_some_and(contains_aggregate)
        }
        Expr::Between {
            expr, low, high, ..
        } => contains_aggregate(expr) || contains_aggregate(low) || contains_aggregate(high),
        Expr::List(items) => items.iter().any(contains_aggregate),
        Expr::Map(entries) => entries.values().any(contains_aggregate),
        Expr::Index { expr, index } => contains_aggregate(expr) || contains_aggregate(index),
        Expr::Exists { .. } => false,
    }
}

fn types_compatible(left: Option<ColumnType>, right: Option<ColumnType>) -> bool {
    match (left, right) {
        (None, _) | (_, None) => true,
        (Some(a), Some(b)) if a == b => true,
        (Some(ColumnType::Int), Some(ColumnType::Float))
        | (Some(ColumnType::Float), Some(ColumnType::Int)) => true,
        _ => false,
    }
}

fn infer_type(expr: &Expr, scope: &Scope) -> Option<ColumnType> {
    match expr {
        Expr::Literal(value) => Some(column_type_of(value)),
        Expr::Param(_) | Expr::Var(_) | Expr::Prop(_, _) | Expr::Index { .. } => None,
        Expr::Unary { op, expr } => match op {
            UnaryOp::Not => Some(ColumnType::Bool),
            UnaryOp::Neg => match infer_type(expr, scope) {
                Some(ColumnType::Int) => Some(ColumnType::Int),
                Some(ColumnType::Float) => Some(ColumnType::Float),
                _ => None,
            },
        },
        Expr::Binary { op, left, right } => match op {
            BinaryOp::Or
            | BinaryOp::And
            | BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge => Some(ColumnType::Bool),
            BinaryOp::Concat => Some(ColumnType::Text),
            BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod => {
                let l = infer_type(left, scope);
                let r = infer_type(right, scope);
                match (l, r) {
                    (Some(ColumnType::Int), Some(ColumnType::Int)) => Some(ColumnType::Int),
                    (Some(ColumnType::Int), Some(ColumnType::Float))
                    | (Some(ColumnType::Float), Some(ColumnType::Int))
                    | (Some(ColumnType::Float), Some(ColumnType::Float)) => {
                        Some(ColumnType::Float)
                    }
                    _ => None,
                }
            }
        },
        Expr::IsPred { .. }
        | Expr::InList { .. }
        | Expr::InExpr { .. }
        | Expr::Like { .. }
        | Expr::Between { .. }
        | Expr::Exists { .. } => Some(ColumnType::Bool),
        Expr::List(_) => Some(ColumnType::Array),
        Expr::Map(_) => Some(ColumnType::Jsonb),
        Expr::Case {
            branches, else_expr, ..
        } => {
            let mut types = branches
                .iter()
                .map(|(_, then)| infer_type(then, scope))
                .collect::<Vec<_>>();
            if let Some(else_expr) = else_expr {
                types.push(infer_type(else_expr, scope));
            }
            if types.iter().any(Option::is_none) {
                return None;
            }
            let known: Vec<ColumnType> = types.into_iter().flatten().collect();
            let first = *known.first()?;
            if known.iter().all(|ty| *ty == first) {
                Some(first)
            } else if known
                .iter()
                .all(|ty| matches!(ty, ColumnType::Int | ColumnType::Float))
            {
                Some(ColumnType::Float)
            } else {
                None
            }
        }
        Expr::Call { name, args, .. } => {
            let lower = name.to_ascii_lowercase();
            match lower.as_str() {
                "count" | "length" | "size" => Some(ColumnType::Int),
                "avg" => Some(ColumnType::Float),
                "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "replace" | "substr"
                | "substring" | "label" | "type" => Some(ColumnType::Text),
                "starts_with" | "ends_with" | "contains" => Some(ColumnType::Bool),
                "keys" => Some(ColumnType::Array),
                "sum" => match args.first().and_then(|arg| infer_type(arg, scope)) {
                    Some(ColumnType::Int) => Some(ColumnType::Int),
                    Some(ColumnType::Float) => Some(ColumnType::Float),
                    _ => None,
                },
                "min" | "max" => args.first().and_then(|arg| infer_type(arg, scope)),
                "abs" | "round" | "floor" | "ceil" => {
                    match args.first().and_then(|arg| infer_type(arg, scope)) {
                        Some(ColumnType::Int) => Some(ColumnType::Int),
                        Some(ColumnType::Float) => Some(ColumnType::Float),
                        _ => None,
                    }
                }
                "coalesce" => {
                    let types: Vec<Option<ColumnType>> =
                        args.iter().map(|arg| infer_type(arg, scope)).collect();
                    let known: Vec<ColumnType> = types.into_iter().flatten().collect();
                    match known.first() {
                        Some(first)
                            if known.iter().all(|ty| types_compatible(Some(*first), Some(*ty))) =>
                        {
                            Some(*first)
                        }
                        _ => None,
                    }
                }
                _ => None,
            }
        }
    }
}

fn expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Literal(value) => literal_name(value),
        Expr::Param(name) => format!("${name}"),
        Expr::Var(name) => name.clone(),
        Expr::Prop(var, prop) => format!("{var}.{prop}"),
        Expr::Unary { op, expr } => match op {
            UnaryOp::Neg => format!("-{}", expr_name(expr)),
            UnaryOp::Not => format!("not({})", expr_name(expr)),
        },
        Expr::Binary { op, left, right } => {
            let op_str = match op {
                BinaryOp::Or => "OR",
                BinaryOp::And => "AND",
                BinaryOp::Eq => "=",
                BinaryOp::Ne => "<>",
                BinaryOp::Lt => "<",
                BinaryOp::Le => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::Ge => ">=",
                BinaryOp::Add => "+",
                BinaryOp::Sub => "-",
                BinaryOp::Mul => "*",
                BinaryOp::Div => "/",
                BinaryOp::Mod => "%",
                BinaryOp::Concat => "||",
            };
            format!("({} {op_str} {})", expr_name(left), expr_name(right))
        }
        Expr::IsPred {
            expr,
            kind,
            negated,
        } => {
            let word = match kind {
                IsKind::Null => "NULL",
                IsKind::True => "TRUE",
                IsKind::False => "FALSE",
            };
            if *negated {
                format!("{} IS NOT {word}", expr_name(expr))
            } else {
                format!("{} IS {word}", expr_name(expr))
            }
        }
        Expr::Call {
            name,
            args,
            star,
            distinct,
        } => {
            let lower = name.to_ascii_lowercase();
            if *star {
                format!("{lower}(*)")
            } else {
                format!(
                    "{lower}({}{})",
                    if *distinct { "distinct " } else { "" },
                    args.iter().map(expr_name).collect::<Vec<_>>().join(", ")
                )
            }
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            let mut out = String::from("case");
            if let Some(operand) = operand {
                out.push(' ');
                out.push_str(&expr_name(operand));
            }
            for (when, then) in branches {
                out.push_str(" when ");
                out.push_str(&expr_name(when));
                out.push_str(" then ");
                out.push_str(&expr_name(then));
            }
            if let Some(else_expr) = else_expr {
                out.push_str(" else ");
                out.push_str(&expr_name(else_expr));
            }
            out.push_str(" end");
            out
        }
        Expr::InList {
            expr,
            items,
            negated,
        } => format!(
            "{} {}in ({})",
            expr_name(expr),
            if *negated { "not " } else { "" },
            items.iter().map(expr_name).collect::<Vec<_>>().join(", ")
        ),
        Expr::InExpr { expr, rhs, negated } => format!(
            "{} {}in {}",
            expr_name(expr),
            if *negated { "not " } else { "" },
            expr_name(rhs)
        ),
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
        } => {
            let mut out = format!(
                "{} {}like {}",
                expr_name(expr),
                if *negated { "not " } else { "" },
                expr_name(pattern)
            );
            if let Some(escape) = escape {
                out.push_str(" escape ");
                out.push_str(&expr_name(escape));
            }
            out
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => format!(
            "{} {}between {} and {}",
            expr_name(expr),
            if *negated { "not " } else { "" },
            expr_name(low),
            expr_name(high)
        ),
        Expr::List(items) => format!(
            "[{}]",
            items.iter().map(expr_name).collect::<Vec<_>>().join(", ")
        ),
        Expr::Map(entries) => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|(key, value)| format!("{key}: {}", expr_name(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Expr::Index { expr, index } => format!("{}[{}]", expr_name(expr), expr_name(index)),
        Expr::Exists {
            pattern,
            where_clause,
        } => {
            let mut out = format!("exists {}", pattern_name(pattern));
            if let Some(where_expr) = where_clause {
                out.push_str(" where ");
                out.push_str(&expr_name(where_expr));
            }
            out
        }
    }
}

fn pattern_name(pattern: &Pattern) -> String {
    let mut out = String::from("{");
    for (idx, node) in pattern.nodes.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        out.push('(');
        if let Some(var) = &node.var {
            out.push_str(var);
        }
        if let Some(label) = &node.label {
            out.push(':');
            out.push_str(label);
        }
        if !node.props.is_empty() {
            out.push_str(&format_props(&node.props));
        }
        out.push(')');
        if let Some(edge) = pattern.edges.get(idx) {
            match edge.dir {
                PatternDir::Out => out.push_str("-["),
                PatternDir::In => out.push_str("<-["),
                PatternDir::Both => out.push_str("-["),
            }
            if let Some(var) = &edge.var {
                out.push_str(var);
            }
            if let Some(label) = &edge.label {
                out.push(':');
                out.push_str(label);
            }
            if !edge.props.is_empty() {
                out.push_str(&format_props(&edge.props));
            }
            if let Some(varlen) = &edge.var_length {
                out.push_str(&format!("*{}..{}", varlen.min, varlen.max));
            }
            match edge.dir {
                PatternDir::Out => out.push_str("]->"),
                PatternDir::In => out.push_str("]-"),
                PatternDir::Both => out.push_str("]-"),
            }
        }
    }
    out.push('}');
    out
}

fn format_props(props: &BTreeMap<String, Value>) -> String {
    format!(
        "{{{}}}",
        props
            .iter()
            .map(|(key, value)| format!("{key}: {}", literal_name(value)))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn literal_name(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => v.to_string(),
        Value::Bool(v) => v.to_string().to_ascii_uppercase(),
        Value::Text(v) => format!("'{}'", v.replace('\'', "''")),
        other => format!("{other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Evaluator
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Bound {
    Node(GraphId),
    Edge(GraphId),
    Scalar(Value),
}

type Row = BTreeMap<String, Bound>;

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

fn node_matches(node: &Node, pattern: &NodePattern) -> bool {
    if let Some(label) = &pattern.label {
        if &node.label != label {
            return false;
        }
    }
    props_match(&node.properties, &pattern.props)
}

fn edge_matches(edge: &Edge, pattern: &EdgePattern) -> bool {
    if let Some(label) = &pattern.label {
        if &edge.label != label {
            return false;
        }
    }
    props_match(&edge.properties, &pattern.props)
}

fn push_value_key(out: &mut Vec<u8>, value: &Value) {
    let mut part = Vec::new();
    value_strict_key(value, &mut part);
    out.extend_from_slice(&(part.len() as u64).to_le_bytes());
    out.extend_from_slice(&part);
}

fn value_strict_key(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(0),
        Value::Int(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            out.push(2);
            let normalized = if *v == 0.0 { 0.0f64 } else { *v };
            out.extend_from_slice(&normalized.to_bits().to_le_bytes());
        }
        Value::Bool(v) => {
            out.push(3);
            out.push(u8::from(*v));
        }
        Value::Text(v) => {
            out.push(4);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v.as_bytes());
        }
        Value::Blob(v) => {
            out.push(5);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v);
        }
        Value::Date(v) => {
            out.push(6);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Timestamp(v) => {
            out.push(7);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::TimestampTz(v) => {
            out.push(8);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Uuid(v) => {
            out.push(9);
            out.extend_from_slice(v);
        }
        Value::Jsonb(v) => {
            out.push(10);
            let text = v.to_json_string();
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        Value::Array(items) => {
            out.push(11);
            out.extend_from_slice(&(items.len() as u64).to_le_bytes());
            for item in items {
                push_value_key(out, item);
            }
        }
        Value::Inet(v) => {
            out.push(12);
            let text = axion_schema::format_inet(v);
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
    }
}

fn row_strict_key(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(values.len() as u64).to_le_bytes());
    for value in values {
        push_value_key(&mut out, value);
    }
    out
}

fn check_row_cap(len: usize, what: &str) -> GraphResult<()> {
    if len > MAX_RESULT_ROWS {
        return Err(sql_err(format!(
            "{what} exceeds deterministic intermediate row limit {MAX_RESULT_ROWS}"
        )));
    }
    Ok(())
}

fn push_row_capped(out: &mut Vec<Row>, row: Row) -> GraphResult<()> {
    if out.len() >= MAX_RESULT_ROWS {
        return Err(sql_err(format!(
            "pattern match exceeds deterministic row limit {MAX_RESULT_ROWS}"
        )));
    }
    out.push(row);
    Ok(())
}

fn execute_prepared_script(
    graph: &mut Graph,
    statements: &[PreparedStatement],
    params: &BTreeMap<String, Value>,
) -> GraphResult<GraphSqlScriptResult> {
    let entry_graph = graph.clone();
    let entry_in_txn = graph.in_transaction();
    let mut results = Vec::with_capacity(statements.len());
    let mut committed_mutated = false;

    for statement in statements {
        if graph.transaction_aborted()
            && !matches!(
                statement,
                PreparedStatement::Rollback | PreparedStatement::RollbackToSavepoint(_)
            )
        {
            return Err(sql_err("graph transaction is aborted; ROLLBACK required"));
        }
        let statement_snapshot = if graph.in_transaction() {
            Some(graph.data_snapshot())
        } else {
            None
        };
        let outcome = execute_one_statement(graph, statement, &mut committed_mutated, params);
        match outcome {
            Ok(result) => results.push(result),
            Err(err) => {
                if graph.in_transaction() {
                    if let Some(snapshot) = statement_snapshot {
                        graph.restore_data(snapshot);
                    }
                    graph.mark_txn_aborted();
                    if !entry_in_txn {
                        *graph = entry_graph.clone();
                    }
                } else {
                    // No active transaction now (script committed/rolled back or never began):
                    // restore the entry state, and if the script entered inside a transaction
                    // keep that transaction alive in aborted state so no uncommitted changes leak.
                    *graph = entry_graph.clone();
                    if entry_in_txn {
                        graph.mark_txn_aborted();
                    }
                }
                return Err(err);
            }
        }
    }

    let mutated = committed_mutated;
    Ok(GraphSqlScriptResult {
        results,
        mutated,
        in_transaction: graph.in_transaction(),
    })
}

fn execute_one_statement(
    graph: &mut Graph,
    statement: &PreparedStatement,
    committed_mutated: &mut bool,
    params: &BTreeMap<String, Value>,
) -> GraphResult<GraphSqlResult> {
    match statement {
        PreparedStatement::Query(query) => {
            let (result, changed) = execute_query(graph, query, params)?;
            if changed {
                record_mutation(graph, committed_mutated);
            }
            Ok(result)
        }
        PreparedStatement::Call(call) => execute_call(graph, call),
        PreparedStatement::CreateNode { id, label, props } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            let evaluated = eval_const_props(graph, props, params)?;
            graph.add_node(gid, label.clone(), evaluated)?;
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("CREATE_NODE", id_value))
        }
        PreparedStatement::CreateEdge {
            id,
            label,
            from,
            to,
            props,
        } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            let from_id = id_value_to_graph_id(from)?;
            let to_id = id_value_to_graph_id(to)?;
            let evaluated = eval_const_props(graph, props, params)?;
            graph.add_edge(gid, label.clone(), from_id, to_id, evaluated)?;
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("CREATE_EDGE", id_value))
        }
        PreparedStatement::DeleteNode { id, cascade } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            if *cascade {
                graph.delete_node_cascade(&gid)?;
            } else {
                graph.delete_node(&gid)?;
            }
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("DELETE_NODE", id_value))
        }
        PreparedStatement::DeleteEdge { id } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            graph.delete_edge(&gid)?;
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("DELETE_EDGE", id_value))
        }
        PreparedStatement::SetNode { id, label, props } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            if let Some(label) = label {
                graph.set_node_label(&gid, label)?;
            }
            if let Some(props) = props {
                let evaluated = eval_const_props(graph, props, params)?;
                graph.set_node_properties(&gid, evaluated)?;
            }
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("SET_NODE", id_value))
        }
        PreparedStatement::SetEdge { id, label, props } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            if let Some(label) = label {
                graph.set_edge_label(&gid, label)?;
            }
            if let Some(props) = props {
                let evaluated = eval_const_props(graph, props, params)?;
                graph.set_edge_properties(&gid, evaluated)?;
            }
            record_mutation(graph, committed_mutated);
            Ok(mutation_result("SET_EDGE", id_value))
        }
        PreparedStatement::CreateLabel {
            edge,
            label,
            fields,
        } => {
            let schema = fields
                .as_ref()
                .map(|fields| LabelSchema::constrained(fields.clone()));
            if *edge {
                graph.declare_edge_label(label, schema)?;
            } else {
                graph.declare_node_label(label, schema)?;
            }
            record_mutation(graph, committed_mutated);
            Ok(GraphSqlResult {
                columns: vec!["operation".to_string(), "label".to_string()],
                rows: vec![vec![
                    Value::Text(if *edge {
                        "CREATE_EDGE_LABEL".to_string()
                    } else {
                        "CREATE_NODE_LABEL".to_string()
                    }),
                    Value::Text(label.clone()),
                ]],
            })
        }
        PreparedStatement::DropLabel { edge, label } => {
            if *edge {
                graph.drop_edge_label(label)?;
            } else {
                graph.drop_node_label(label)?;
            }
            record_mutation(graph, committed_mutated);
            Ok(GraphSqlResult {
                columns: vec!["operation".to_string(), "label".to_string()],
                rows: vec![vec![
                    Value::Text(if *edge {
                        "DROP_EDGE_LABEL".to_string()
                    } else {
                        "DROP_NODE_LABEL".to_string()
                    }),
                    Value::Text(label.clone()),
                ]],
            })
        }
        PreparedStatement::MergeNode { id, label, props } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            let evaluated = eval_const_props(graph, props, params)?;
            let created = if let Some(existing) = graph.node(&gid) {
                if &existing.label != label || !props_match(&existing.properties, &evaluated) {
                    return Err(sql_err(format!(
                        "MERGE NODE {} :{} conflicts with existing node (different label, properties, or endpoints)",
                        id_value_text(&id_value),
                        label
                    )));
                }
                false
            } else {
                graph.add_node(gid, label.clone(), evaluated)?;
                true
            };
            if created {
                record_mutation(graph, committed_mutated);
            }
            Ok(GraphSqlResult {
                columns: vec!["operation".into(), "id".into(), "created".into()],
                rows: vec![vec![
                    Value::Text("MERGE_NODE".into()),
                    id_value,
                    Value::Bool(created),
                ]],
            })
        }
        PreparedStatement::MergeEdge {
            id,
            label,
            from,
            to,
            props,
        } => {
            let id_value = id.clone();
            let gid = id_value_to_graph_id(&id_value)?;
            let from_id = id_value_to_graph_id(from)?;
            let to_id = id_value_to_graph_id(to)?;
            let evaluated = eval_const_props(graph, props, params)?;
            let created = if let Some(existing) = graph.edge(&gid) {
                if &existing.label != label
                    || existing.from != from_id
                    || existing.to != to_id
                    || !props_match(&existing.properties, &evaluated)
                {
                    return Err(sql_err(format!(
                        "MERGE EDGE {} :{} conflicts with existing edge (different label, properties, or endpoints)",
                        id_value_text(&id_value),
                        label
                    )));
                }
                false
            } else {
                graph.add_edge(gid, label.clone(), from_id, to_id, evaluated)?;
                true
            };
            if created {
                record_mutation(graph, committed_mutated);
            }
            Ok(GraphSqlResult {
                columns: vec!["operation".into(), "id".into(), "created".into()],
                rows: vec![vec![
                    Value::Text("MERGE_EDGE".into()),
                    id_value,
                    Value::Bool(created),
                ]],
            })
        }
        PreparedStatement::Begin => {
            graph.begin_transaction()?;
            Ok(status_result("BEGIN"))
        }
        PreparedStatement::Commit => {
            let had_mutation = graph.txn_has_data_changes();
            graph.commit_transaction()?;
            if had_mutation {
                *committed_mutated = true;
            }
            Ok(status_result("COMMIT"))
        }
        PreparedStatement::Rollback => {
            graph.rollback_transaction()?;
            Ok(status_result("ROLLBACK"))
        }
        PreparedStatement::Savepoint(name) => {
            graph.savepoint(name)?;
            Ok(status_result("SAVEPOINT"))
        }
        PreparedStatement::RollbackToSavepoint(name) => {
            graph.rollback_to_savepoint(name)?;
            Ok(status_result("ROLLBACK_TO_SAVEPOINT"))
        }
        PreparedStatement::ReleaseSavepoint(name) => {
            graph.release_savepoint(name)?;
            Ok(status_result("RELEASE_SAVEPOINT"))
        }
    }
}

fn id_value_text(value: &Value) -> String {
    match value {
        Value::Int(v) => v.to_string(),
        Value::Text(v) => format!("{v:?}"),
        other => format!("{other:?}"),
    }
}

fn record_mutation(graph: &Graph, committed_mutated: &mut bool) {
    if !graph.in_transaction() {
        *committed_mutated = true;
    }
}

fn mutation_result(operation: &str, id: Value) -> GraphSqlResult {
    GraphSqlResult {
        columns: vec!["operation".to_string(), "id".to_string()],
        rows: vec![vec![Value::Text(operation.to_string()), id]],
    }
}

fn status_result(status: &str) -> GraphSqlResult {
    GraphSqlResult {
        columns: vec!["status".to_string()],
        rows: vec![vec![Value::Text(status.to_string())]],
    }
}

fn eval_const_props(
    graph: &Graph,
    props: &BTreeMap<String, Expr>,
    params: &BTreeMap<String, Value>,
) -> GraphResult<BTreeMap<String, Value>> {
    let empty = Row::new();
    let mut out = BTreeMap::new();
    for (key, expr) in props {
        let value = eval_row(graph, &empty, expr, params)?;
        out.insert(key.clone(), value);
    }
    Ok(out)
}

fn eval_map_values(
    graph: &Graph,
    row: &Row,
    props: &BTreeMap<String, Expr>,
    params: &BTreeMap<String, Value>,
) -> GraphResult<BTreeMap<String, Value>> {
    let mut out = BTreeMap::new();
    for (key, expr) in props {
        if key.is_empty() {
            return Err(sql_err("property key must not be empty"));
        }
        out.insert(key.clone(), eval_row(graph, row, expr, params)?);
    }
    Ok(out)
}

fn execute_query(
    graph: &mut Graph,
    query: &ResolvedUnionQuery,
    params: &BTreeMap<String, Value>,
) -> GraphResult<(GraphSqlResult, bool)> {
    if query.branches.is_empty() {
        return Ok((
            GraphSqlResult {
                columns: query.columns.clone(),
                rows: Vec::new(),
            },
            false,
        ));
    }
    if query.branches.len() == 1 {
        let (mut rows, changed) =
            eval_branch(graph, &query.branches[0], Some(&query.order_by), params)?;
        rows.sort_by(|left, right| {
            for (idx, item) in query.order_by.iter().enumerate() {
                let ordering = order_compare(&left.order[idx], &right.order[idx], item.descending);
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            Ordering::Equal
        });
        let values: Vec<Vec<Value>> = rows.into_iter().map(|row| row.values).collect();
        let rows = slice_vec(values, query.offset, query.limit);
        check_row_cap(rows.len(), "query result")?;
        return Ok((
            GraphSqlResult {
                columns: query.columns.clone(),
                rows,
            },
            changed,
        ));
    }

    let mut combined: Vec<Vec<Value>> = Vec::new();
    let mut changed = false;
    for (idx, branch) in query.branches.iter().enumerate() {
        let (branch_rows, branch_changed) = eval_branch(graph, branch, None, params)?;
        changed |= branch_changed;
        let rows: Vec<Vec<Value>> = branch_rows.into_iter().map(|r| r.values).collect();
        if idx == 0 {
            combined = rows;
            check_row_cap(combined.len(), "UNION result")?;
            continue;
        }
        let all = query.union_all.get(idx - 1).copied().unwrap_or(false);
        if all {
            check_row_cap(combined.len() + rows.len(), "UNION ALL result")?;
            combined.extend(rows);
        } else {
            combined = dedupe_values(combined);
            let mut seen: BTreeSet<Vec<u8>> =
                combined.iter().map(|row| row_strict_key(row)).collect();
            for row in rows {
                let key = row_strict_key(&row);
                if seen.insert(key) {
                    combined.push(row);
                    check_row_cap(combined.len(), "UNION result")?;
                }
            }
        }
    }
    if !query.order_by.is_empty() {
        combined.sort_by(|left, right| {
            for item in &query.order_by {
                let ResolvedKey::Column(col) = item.key else {
                    continue;
                };
                let ordering = order_compare(&left[col], &right[col], item.descending);
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            Ordering::Equal
        });
    }
    let rows = slice_vec(combined, query.offset, query.limit);
    check_row_cap(rows.len(), "query result")?;
    Ok((
        GraphSqlResult {
            columns: query.columns.clone(),
            rows,
        },
        changed,
    ))
}

fn slice_vec<T>(mut rows: Vec<T>, offset: Option<usize>, limit: Option<usize>) -> Vec<T> {
    if let Some(offset) = offset {
        if offset >= rows.len() {
            return Vec::new();
        }
        rows.drain(0..offset);
    }
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    rows
}

fn dedupe_values(rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if seen.insert(row_strict_key(&row)) {
            out.push(row);
        }
    }
    out
}

fn dedupe_branch_rows(rows: Vec<BranchRow>) -> Vec<BranchRow> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if seen.insert(row_strict_key(&row.values)) {
            out.push(row);
        }
    }
    out
}

struct BranchRow {
    values: Vec<Value>,
    order: Vec<Value>,
}

fn eval_branch(
    graph: &mut Graph,
    branch: &ResolvedBranch,
    tail_order: Option<&[ResolvedOrderItem]>,
    params: &BTreeMap<String, Value>,
) -> GraphResult<(Vec<BranchRow>, bool)> {
    let mut rows: Vec<Row> = vec![Row::new()];
    let mut mutation_events: Vec<(String, Value)> = Vec::new();
    let mut changed = false;
    for clause in &branch.clauses {
        match clause {
            ResolvedClause::Match(m) => {
                let mut next_rows = Vec::new();
                for base_row in &rows {
                    let mut matched =
                        match_pattern_from_row(&*graph, &m.pattern, base_row)?;
                    if let Some(where_expr) = &m.where_clause {
                        let mut filtered = Vec::new();
                        for row in matched {
                            if eval_where_row(&*graph, &row, where_expr, params)? {
                                filtered.push(row);
                            }
                        }
                        matched = filtered;
                    }
                    if matched.is_empty() && m.optional {
                        let mut row = base_row.clone();
                        for var in pattern_new_vars(&m.pattern) {
                            row.entry(var).or_insert(Bound::Scalar(Value::Null));
                        }
                        push_row_capped(&mut next_rows, row)?;
                    } else {
                        for row in matched {
                            push_row_capped(&mut next_rows, row)?;
                        }
                    }
                }
                rows = next_rows;
            }
            ResolvedClause::With(w) => {
                execute_with_clause(&*graph, &mut rows, w, params)?;
            }
            ResolvedClause::Set(assignments) => {
                let row_snapshot = rows.clone();
                for row in &row_snapshot {
                    let mut computed: Vec<ResolvedAssignment> = Vec::with_capacity(assignments.len());
                    for assignment in assignments {
                        match assignment {
                            ResolvedAssignment::Property { var, prop, expr } => {
                                if binding_is_null(row, var) {
                                    continue;
                                }
                                let value = eval_row(&*graph, row, expr, params)?;
                                computed.push(ResolvedAssignment::Property {
                                    var: var.clone(),
                                    prop: prop.clone(),
                                    expr: Expr::Literal(value),
                                });
                            }
                            ResolvedAssignment::Replace { var, props } => {
                                if binding_is_null(row, var) {
                                    continue;
                                }
                                let values = eval_map_values(&*graph, row, props, params)?;
                                let exprs = values
                                    .into_iter()
                                    .map(|(key, value)| (key, Expr::Literal(value)))
                                    .collect();
                                computed.push(ResolvedAssignment::Replace {
                                    var: var.clone(),
                                    props: exprs,
                                });
                            }
                            ResolvedAssignment::Label { var, label } => {
                                if binding_is_null(row, var) {
                                    continue;
                                }
                                computed.push(ResolvedAssignment::Label {
                                    var: var.clone(),
                                    label: label.clone(),
                                });
                            }
                        }
                    }
                    for assignment in computed {
                        match assignment {
                            ResolvedAssignment::Property { var, prop, expr } => {
                                let Expr::Literal(value) = expr else {
                                    return Err(sql_err("internal error: unresolved SET value"));
                                };
                                match row.get(&var) {
                                    Some(Bound::Node(id)) => {
                                        let mut props = graph
                                            .node(id)
                                            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?
                                            .properties
                                            .clone();
                                        props.insert(prop, value);
                                        graph.set_node_properties(id, props)?;
                                        let id_value = id_value(id);
                                        mutation_events.push(("SET_NODE".into(), id_value));
                                        changed = true;
                                    }
                                    Some(Bound::Edge(id)) => {
                                        let mut props = graph
                                            .edge(id)
                                            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?
                                            .properties
                                            .clone();
                                        props.insert(prop, value);
                                        graph.set_edge_properties(id, props)?;
                                        let id_value = id_value(id);
                                        mutation_events.push(("SET_EDGE".into(), id_value));
                                        changed = true;
                                    }
                                    Some(Bound::Scalar(Value::Null)) | None => {}
                                    Some(_) => {
                                        return Err(sql_err(format!(
                                            "SET target `{var}` is not a node or edge"
                                        )))
                                    }
                                }
                            }
                            ResolvedAssignment::Replace { var, props } => {
                                let values: BTreeMap<String, Value> = props
                                    .into_iter()
                                    .map(|(key, expr)| match expr {
                                        Expr::Literal(value) => (key, value),
                                        _ => unreachable!("evaluated replacement map"),
                                    })
                                    .collect();
                                match row.get(&var) {
                                    Some(Bound::Node(id)) => {
                                        graph.set_node_properties(id, values)?;
                                        let id_value = id_value(id);
                                        mutation_events.push(("SET_NODE".into(), id_value));
                                        changed = true;
                                    }
                                    Some(Bound::Edge(id)) => {
                                        graph.set_edge_properties(id, values)?;
                                        let id_value = id_value(id);
                                        mutation_events.push(("SET_EDGE".into(), id_value));
                                        changed = true;
                                    }
                                    Some(Bound::Scalar(Value::Null)) | None => {}
                                    Some(_) => {
                                        return Err(sql_err(format!(
                                            "SET target `{var}` is not a node or edge"
                                        )))
                                    }
                                }
                            }
                            ResolvedAssignment::Label { var, label } => match row.get(&var) {
                                Some(Bound::Node(id)) => {
                                    graph.set_node_label(id, &label)?;
                                    let id_value = id_value(id);
                                    mutation_events.push(("SET_NODE".into(), id_value));
                                    changed = true;
                                }
                                Some(Bound::Edge(id)) => {
                                    graph.set_edge_label(id, &label)?;
                                    let id_value = id_value(id);
                                    mutation_events.push(("SET_EDGE".into(), id_value));
                                    changed = true;
                                }
                                Some(Bound::Scalar(Value::Null)) | None => {}
                                Some(_) => {
                                    return Err(sql_err(format!(
                                        "SET target `{var}` is not a node or edge"
                                    )))
                                }
                            },
                        }
                    }
                }
            }
            ResolvedClause::Delete { targets, detach } => {
                let mut edges_to_delete: BTreeSet<GraphId> = BTreeSet::new();
                let mut nodes_to_delete: BTreeSet<GraphId> = BTreeSet::new();
                for row in &rows {
                    for target in targets {
                        match row.get(target) {
                            Some(Bound::Node(id)) => {
                                nodes_to_delete.insert(id.clone());
                            }
                            Some(Bound::Edge(id)) => {
                                edges_to_delete.insert(id.clone());
                            }
                            Some(Bound::Scalar(Value::Null)) | None => {}
                            Some(Bound::Scalar(other)) => {
                                return Err(sql_err(format!(
                                    "DELETE target `{target}` is bound to scalar {}",
                                    value_kind(other)
                                )))
                            }
                        }
                    }
                }
                for edge_id in edges_to_delete {
                    if graph.contains_edge(&edge_id) {
                        graph.delete_edge(&edge_id)?;
                        mutation_events.push(("DELETE_EDGE".into(), id_value(&edge_id)));
                        changed = true;
                    }
                }
                for node_id in nodes_to_delete {
                    if !graph.contains_node(&node_id) {
                        continue;
                    }
                    if *detach {
                        let (_, removed_edges) = graph.delete_node_cascade(&node_id)?;
                        mutation_events.push(("DELETE_NODE".into(), id_value(&node_id)));
                        for edge in removed_edges {
                            mutation_events.push(("DELETE_EDGE".into(), id_value(&edge.id)));
                        }
                        changed = true;
                    } else {
                        graph.delete_node(&node_id)?;
                        mutation_events.push(("DELETE_NODE".into(), id_value(&node_id)));
                        changed = true;
                    }
                }
            }
        }
    }

    let mut out = Vec::new();
    if let Some(returns) = &branch.returns {
        let groups = build_groups(
            &*graph,
            &rows,
            returns,
            &branch.group_by,
            params,
        )?;
        for group in groups {
            if let Some(having_expr) = &branch.having {
                let value = eval_group(&*graph, &group, having_expr, params)?;
                if !condition_holds(&value)? {
                    continue;
                }
            }
            let mut values = Vec::with_capacity(returns.len());
            for item in returns {
                values.push(eval_group(&*graph, &group, &item.expr, params)?);
            }
            let mut order = Vec::new();
            if let Some(order_items) = tail_order {
                for item in order_items {
                    let value = match &item.key {
                        ResolvedKey::Column(idx) => values[*idx].clone(),
                        ResolvedKey::Expr(expr) => {
                            eval_group(&*graph, &group, expr, params)?
                        }
                    };
                    order.push(value);
                }
            }
            out.push(BranchRow { values, order });
            check_row_cap(out.len(), "projected result")?;
        }
        if branch.return_distinct {
            out = dedupe_branch_rows(out);
        }
    } else {
        for (operation, id) in mutation_events {
            out.push(BranchRow {
                values: vec![Value::Text(operation), id],
                order: Vec::new(),
            });
            check_row_cap(out.len(), "mutation summary")?;
        }
    }
    Ok((out, changed))
}

fn binding_is_null(row: &Row, var: &str) -> bool {
    matches!(row.get(var), Some(Bound::Scalar(Value::Null)) | None)
}

fn execute_with_clause(
    graph: &Graph,
    rows: &mut Vec<Row>,
    w: &ResolvedWith,
    params: &BTreeMap<String, Value>,
) -> GraphResult<()> {
    let groups = build_groups(graph, rows, &w.items, &w.group_by, params)?;
    let mut projected: Vec<(Row, Vec<Value>)> = Vec::new();
    for group in groups {
        if let Some(having_expr) = &w.having {
            let value = eval_group(graph, &group, having_expr, params)?;
            if !condition_holds(&value)? {
                continue;
            }
        }
        let mut row = Row::new();
        let mut values = Vec::with_capacity(w.items.len());
        for item in &w.items {
            let value = eval_group(graph, &group, &item.expr, params)?;
            values.push(value.clone());
            let binding = preserved_binding(&group, item);
            row.insert(
                item.name.clone(),
                binding.unwrap_or(Bound::Scalar(value)),
            );
        }
        if let Some(where_expr) = &w.where_clause {
            if !eval_where_row(graph, &row, where_expr, params)? {
                continue;
            }
        }
        projected.push((row, values));
        check_row_cap(projected.len(), "WITH result")?;
    }
    if w.distinct {
        let mut seen = BTreeSet::new();
        projected.retain(|(_, values)| seen.insert(row_strict_key(values)));
    }
    if !w.order_by.is_empty() {
        let mut keyed = Vec::with_capacity(projected.len());
        for (row, values) in projected {
            let mut order = Vec::with_capacity(w.order_by.len());
            for item in &w.order_by {
                let value = match &item.key {
                    ResolvedKey::Column(idx) => values[*idx].clone(),
                    ResolvedKey::Expr(expr) => eval_row(graph, &row, expr, params)?,
                };
                order.push(value);
            }
            keyed.push((row, order));
        }
        keyed.sort_by(|left, right| {
            for (idx, item) in w.order_by.iter().enumerate() {
                let ordering = order_compare(&left.1[idx], &right.1[idx], item.descending);
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            Ordering::Equal
        });
        let mut owned: Vec<Row> = keyed.into_iter().map(|(row, _)| row).collect();
        if let Some(offset) = w.offset {
            if offset >= owned.len() {
                owned.clear();
            } else if offset > 0 {
                owned.drain(0..offset);
            }
        }
        if let Some(limit) = w.limit {
            owned.truncate(limit);
        }
        *rows = owned;
    } else {
        let mut selected: Vec<Row> = projected.into_iter().map(|(row, _)| row).collect();
        if let Some(offset) = w.offset {
            if offset >= selected.len() {
                selected.clear();
            } else if offset > 0 {
                selected.drain(0..offset);
            }
        }
        if let Some(limit) = w.limit {
            selected.truncate(limit);
        }
        *rows = selected;
    }
    Ok(())
}

fn build_groups(
    graph: &Graph,
    rows: &[Row],
    items: &[ResolvedSelectItem],
    explicit_group_by: &[Expr],
    params: &BTreeMap<String, Value>,
) -> GraphResult<Vec<Vec<Row>>> {
    if !explicit_group_by.is_empty() {
        let mut lookup: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let mut groups: Vec<Vec<Row>> = Vec::new();
        for row in rows {
            let mut key = Vec::new();
            for expr in explicit_group_by {
                let value = eval_row(graph, row, expr, params)?;
                push_value_key(&mut key, &value);
            }
            if let Some(idx) = lookup.get(&key) {
                groups[*idx].push(row.clone());
            } else {
                lookup.insert(key, groups.len());
                groups.push(vec![row.clone()]);
            }
        }
        return Ok(groups);
    }
    let has_aggregate = items.iter().any(|item| contains_aggregate(&item.expr));
    if !has_aggregate {
        return Ok(rows.iter().cloned().map(|row| vec![row]).collect());
    }
    let key_items: Vec<&ResolvedSelectItem> = items
        .iter()
        .filter(|item| !contains_aggregate(&item.expr))
        .collect();
    let mut lookup: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    let mut groups: Vec<Vec<Row>> = Vec::new();
    for row in rows {
        let mut key = Vec::new();
        for item in &key_items {
            let value = eval_row(graph, row, &item.expr, params)?;
            push_value_key(&mut key, &value);
        }
        if let Some(idx) = lookup.get(&key) {
            groups[*idx].push(row.clone());
        } else {
            lookup.insert(key, groups.len());
            groups.push(vec![row.clone()]);
        }
    }
    if rows.is_empty() && key_items.is_empty() {
        groups.push(Vec::new());
    }
    Ok(groups)
}

fn pattern_new_vars(pattern: &Pattern) -> Vec<String> {
    let mut vars = Vec::new();
    for node in &pattern.nodes {
        if let Some(var) = &node.var {
            if !vars.contains(var) {
                vars.push(var.clone());
            }
        }
    }
    for edge in &pattern.edges {
        if let Some(var) = &edge.var {
            if !vars.contains(var) {
                vars.push(var.clone());
            }
        }
    }
    vars
}

fn preserved_binding(group: &[Row], item: &ResolvedSelectItem) -> Option<Bound> {
    let kind = item.preserve?;
    let Expr::Var(var) = &item.expr else {
        return None;
    };
    let mut chosen: Option<Bound> = None;
    for row in group {
        match row.get(var) {
            Some(binding @ Bound::Node(_)) if kind == VarKind::Node => match &chosen {
                None => chosen = Some(binding.clone()),
                Some(existing) if existing == binding => {}
                _ => return None,
            },
            Some(binding @ Bound::Edge(_)) if kind == VarKind::Edge => match &chosen {
                None => chosen = Some(binding.clone()),
                Some(existing) if existing == binding => {}
                _ => return None,
            },
            Some(Bound::Scalar(Value::Null)) => return None,
            _ => return None,
        }
    }
    chosen
}

fn match_pattern_from_row(
    graph: &Graph,
    pattern: &Pattern,
    base: &Row,
) -> GraphResult<Vec<Row>> {
    let first = &pattern.nodes[0];
    let mut out = Vec::new();
    let starts: Vec<(GraphId, Row)> = if let Some(var) = &first.var {
        match base.get(var) {
            Some(Bound::Node(id)) => {
                if graph.node(id).is_some_and(|node| node_matches(node, first)) {
                    vec![(id.clone(), base.clone())]
                } else {
                    Vec::new()
                }
            }
            Some(Bound::Scalar(Value::Null)) => Vec::new(),
            Some(_) => {
                return Err(sql_err(format!(
                    "variable `{var}` is not bound to a node"
                )))
            }
            None => {
                let mut starts = Vec::new();
                for node in graph.nodes() {
                    if node_matches(node, first) {
                        let mut row = base.clone();
                        row.insert(var.clone(), Bound::Node(node.id.clone()));
                        starts.push((node.id.clone(), row));
                    }
                }
                starts
            }
        }
    } else {
        graph
            .nodes()
            .filter(|node| node_matches(node, first))
            .map(|node| (node.id.clone(), base.clone()))
            .collect()
    };

    for (start_id, start_row) in starts {
        if pattern.edges.is_empty() {
            push_row_capped(&mut out, start_row)?;
        } else {
            extend_pattern(graph, pattern, 0, &start_id, &start_row, &mut out)?;
        }
    }
    Ok(out)
}

fn extend_pattern(
    graph: &Graph,
    pattern: &Pattern,
    edge_idx: usize,
    current: &GraphId,
    row: &Row,
    out: &mut Vec<Row>,
) -> GraphResult<()> {
    let edge_pattern = &pattern.edges[edge_idx];
    let next_pattern = &pattern.nodes[edge_idx + 1];
    if let Some(var_length) = edge_pattern.var_length {
        let mut visited = BTreeSet::new();
        visited.insert(current.clone());
        let mut endpoints = Vec::new();
        let mut budget = MAX_VARLEN_EXPANSIONS;
        collect_variable_paths(
            graph,
            current,
            edge_pattern,
            &visited,
            0,
            var_length,
            &mut budget,
            &mut endpoints,
        )?;
        for endpoint in endpoints {
            let Some(node) = graph.node(&endpoint) else {
                continue;
            };
            if !node_matches(node, next_pattern) {
                continue;
            }
            let mut next_row = row.clone();
            if let Some(var) = &next_pattern.var {
                match next_row.get(var) {
                    Some(Bound::Node(id)) if id == &endpoint => {}
                    Some(Bound::Scalar(Value::Null)) => continue,
                    Some(_) => continue,
                    None => {
                        next_row.insert(var.clone(), Bound::Node(endpoint.clone()));
                    }
                }
            }
            if edge_idx + 1 == pattern.edges.len() {
                push_row_capped(out, next_row)?;
            } else {
                extend_pattern(graph, pattern, edge_idx + 1, &endpoint, &next_row, out)?;
            }
        }
        return Ok(());
    }

    for edge in graph.edges() {
        if !edge_matches(edge, edge_pattern) {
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
        if !node_matches(next_node, next_pattern) {
            continue;
        }
        let mut next_row = row.clone();
        if let Some(var) = &edge_pattern.var {
            match next_row.get(var) {
                Some(Bound::Edge(id)) if id == &edge.id => {}
                Some(Bound::Scalar(Value::Null)) => continue,
                Some(_) => continue,
                None => {
                    next_row.insert(var.clone(), Bound::Edge(edge.id.clone()));
                }
            }
        }
        if let Some(var) = &next_pattern.var {
            match next_row.get(var) {
                Some(Bound::Node(id)) if id == next_id => {}
                Some(Bound::Scalar(Value::Null)) => continue,
                Some(_) => continue,
                None => {
                    next_row.insert(var.clone(), Bound::Node(next_id.clone()));
                }
            }
        }
        if edge_idx + 1 == pattern.edges.len() {
            push_row_capped(out, next_row)?;
        } else {
            extend_pattern(graph, pattern, edge_idx + 1, next_id, &next_row, out)?;
        }
    }
    Ok(())
}

fn variable_edge_endpoint(
    edge: &Edge,
    current: &GraphId,
    dir: PatternDir,
) -> Option<GraphId> {
    match dir {
        PatternDir::Out if &edge.from == current => Some(edge.to.clone()),
        PatternDir::In if &edge.to == current => Some(edge.from.clone()),
        PatternDir::Both if &edge.from == current => Some(edge.to.clone()),
        PatternDir::Both if &edge.to == current => Some(edge.from.clone()),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_variable_paths(
    graph: &Graph,
    current: &GraphId,
    edge_pattern: &EdgePattern,
    visited: &BTreeSet<GraphId>,
    depth: usize,
    bounds: VarLength,
    budget: &mut usize,
    out: &mut Vec<GraphId>,
) -> GraphResult<()> {
    if depth >= bounds.max {
        return Ok(());
    }
    for edge in graph.edges() {
        if !edge_matches(edge, edge_pattern) {
            continue;
        }
        let Some(next) = variable_edge_endpoint(edge, current, edge_pattern.dir) else {
            continue;
        };
        if visited.contains(&next) {
            continue;
        }
        if *budget == 0 {
            return Err(sql_err(format!(
                "variable-length pattern expansion exceeds deterministic budget {MAX_VARLEN_EXPANSIONS}"
            )));
        }
        *budget -= 1;
        let next_depth = depth + 1;
        if next_depth >= bounds.min {
            if out.len() >= MAX_RESULT_ROWS {
                return Err(sql_err(format!(
                    "variable-length pattern exceeds deterministic row limit {MAX_RESULT_ROWS}"
                )));
            }
            out.push(next.clone());
        }
        let mut next_visited = visited.clone();
        next_visited.insert(next.clone());
        collect_variable_paths(
            graph,
            &next,
            edge_pattern,
            &next_visited,
            next_depth,
            bounds,
            budget,
            out,
        )?;
    }
    Ok(())
}

fn eval_where_row(
    graph: &Graph,
    row: &Row,
    expr: &Expr,
    params: &BTreeMap<String, Value>,
) -> GraphResult<bool> {
    let value = eval_row(graph, row, expr, params)?;
    condition_holds(&value)
}

fn condition_holds(value: &Value) -> GraphResult<bool> {
    match value {
        Value::Bool(true) => Ok(true),
        Value::Bool(false) | Value::Null => Ok(false),
        other => Err(sql_err(format!(
            "boolean expression required; got {}",
            value_kind(other)
        ))),
    }
}

fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Int(_) => "INT",
        Value::Float(_) => "FLOAT",
        Value::Bool(_) => "BOOL",
        Value::Text(_) => "TEXT",
        Value::Blob(_) => "BLOB",
        Value::Date(_) => "DATE",
        Value::Timestamp(_) => "TIMESTAMP",
        Value::TimestampTz(_) => "TIMESTAMPTZ",
        Value::Uuid(_) => "UUID",
        Value::Jsonb(_) => "JSONB",
        Value::Array(_) => "ARRAY",
        Value::Inet(_) => "INET",
    }
}

fn eval_group(
    graph: &Graph,
    group: &[Row],
    expr: &Expr,
    params: &BTreeMap<String, Value>,
) -> GraphResult<Value> {
    if !contains_aggregate(expr) {
        if group.is_empty() {
            return eval_row(graph, &Row::new(), expr, params);
        }
        let first = eval_row(graph, &group[0], expr, params)?;
        for row in &group[1..] {
            let next = eval_row(graph, row, expr, params)?;
            if !value_eq(&first, &next) {
                return Err(sql_err(format!(
                    "unaggregated expression `{}` in grouped query; add it to GROUP BY/RETURN/WITH grouping keys or aggregate it",
                    expr_name(expr)
                )));
            }
        }
        return Ok(first);
    }
    match expr {
        Expr::Call {
            name,
            args,
            star,
            distinct,
        } => {
            let lower = name.to_ascii_lowercase();
            if is_aggregate_name(&lower) {
                return eval_aggregate(graph, group, &lower, args, *star, *distinct, params);
            }
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(eval_group(graph, group, arg, params)?);
            }
            apply_scalar_function(&lower, values)
        }
        Expr::Unary { op, expr } => {
            let value = eval_group(graph, group, expr, params)?;
            apply_unary(*op, value)
        }
        Expr::Binary { op, left, right } => {
            let left = eval_group(graph, group, left, params)?;
            let right = eval_group(graph, group, right, params)?;
            apply_binary(*op, left, right)
        }
        Expr::IsPred {
            expr,
            kind,
            negated,
        } => {
            let value = eval_group(graph, group, expr, params)?;
            apply_is_pred(value, kind, *negated)
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            let operand_value = match operand {
                Some(operand) => Some(eval_group(graph, group, operand, params)?),
                None => None,
            };
            eval_case_values(operand_value, branches, else_expr, |e| {
                eval_group(graph, group, e, params)
            })
        }
        Expr::InList {
            expr,
            items,
            negated,
        } => {
            let value = eval_group(graph, group, expr, params)?;
            let mut list = Vec::with_capacity(items.len());
            for item in items {
                list.push(eval_group(graph, group, item, params)?);
            }
            apply_in_values(&value, &list, *negated)
        }
        Expr::InExpr { expr, rhs, negated } => {
            let value = eval_group(graph, group, expr, params)?;
            let rhs_value = eval_group(graph, group, rhs, params)?;
            apply_in_rhs(&value, rhs_value, *negated)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
        } => {
            let value = eval_group(graph, group, expr, params)?;
            let pattern_value = eval_group(graph, group, pattern, params)?;
            let escape_value = match escape {
                Some(escape) => Some(eval_group(graph, group, escape, params)?),
                None => None,
            };
            apply_like(value, pattern_value, escape_value, *negated)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let value = eval_group(graph, group, expr, params)?;
            let low_value = eval_group(graph, group, low, params)?;
            let high_value = eval_group(graph, group, high, params)?;
            apply_between(value, low_value, high_value, *negated)
        }
        Expr::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(eval_group(graph, group, item, params)?);
            }
            Ok(Value::Array(values))
        }
        Expr::Map(entries) => {
            let mut object = BTreeMap::new();
            for (key, value_expr) in entries {
                let value = eval_group(graph, group, value_expr, params)?;
                object.insert(key.clone(), value_to_json(&value)?);
            }
            Ok(Value::Jsonb(JsonValue::Object(object)))
        }
        Expr::Index { expr, index } => {
            let value = eval_group(graph, group, expr, params)?;
            let index_value = eval_group(graph, group, index, params)?;
            apply_index(value, index_value)
        }
        _ => Err(sql_err("internal error: aggregate evaluation on non-expression")),
    }
}

fn eval_aggregate(
    graph: &Graph,
    group: &[Row],
    name: &str,
    args: &[Expr],
    star: bool,
    distinct: bool,
    params: &BTreeMap<String, Value>,
) -> GraphResult<Value> {
    if name == "count" && star {
        let count = i64::try_from(group.len())
            .map_err(|_| sql_err("count exceeds i64 range"))?;
        return Ok(Value::Int(count));
    }
    let Some(arg) = args.first() else {
        return Err(sql_err(format!("{name} expects 1 argument")));
    };
    let mut values = Vec::new();
    let mut seen = BTreeSet::new();
    for row in group {
        let value = eval_row(graph, row, arg, params)?;
        if matches!(value, Value::Null) {
            continue;
        }
        if distinct {
            let mut key = Vec::new();
            value_strict_key(&value, &mut key);
            if !seen.insert(key) {
                continue;
            }
        }
        values.push(value);
    }
    match name {
        "count" => {
            let count = i64::try_from(values.len())
                .map_err(|_| sql_err("count exceeds i64 range"))?;
            Ok(Value::Int(count))
        }
        "sum" => {
            if values.is_empty() {
                return Ok(Value::Null);
            }
            let mut has_float = false;
            for value in &values {
                match value {
                    Value::Int(_) => {}
                    Value::Float(_) => has_float = true,
                    other => {
                        return Err(sql_err(format!(
                            "sum() requires numeric values; got {}",
                            value_kind(other)
                        )))
                    }
                }
            }
            if has_float {
                let mut sum = 0.0f64;
                for value in &values {
                    let v = match value {
                        Value::Int(v) => *v as f64,
                        Value::Float(v) => *v,
                        _ => unreachable!(),
                    };
                    sum += v;
                    if !sum.is_finite() {
                        return Err(sql_err("sum() overflowed finite float range"));
                    }
                }
                Ok(Value::Float(sum))
            } else {
                let mut sum: i64 = 0;
                for value in &values {
                    let Value::Int(v) = value else {
                        unreachable!()
                    };
                    sum = sum
                        .checked_add(*v)
                        .ok_or_else(|| sql_err("sum() integer overflow"))?;
                }
                Ok(Value::Int(sum))
            }
        }
        "avg" => {
            if values.is_empty() {
                return Ok(Value::Null);
            }
            let mut sum = 0.0f64;
            for value in &values {
                let v = match value {
                    Value::Int(v) => *v as f64,
                    Value::Float(v) => *v,
                    other => {
                        return Err(sql_err(format!(
                            "avg() requires numeric values; got {}",
                            value_kind(other)
                        )))
                    }
                };
                sum += v;
                if !sum.is_finite() {
                    return Err(sql_err("avg() overflowed finite float range"));
                }
            }
            let avg = sum / values.len() as f64;
            if !avg.is_finite() {
                return Err(sql_err("avg() produced non-finite value"));
            }
            Ok(Value::Float(avg))
        }
        "min" | "max" => {
            let mut best: Option<Value> = None;
            for value in values {
                match &best {
                    None => best = Some(value),
                    Some(current) => {
                        let ordering = cmp_value(&value, current);
                        let replace = if name == "min" {
                            ordering == Ordering::Less
                        } else {
                            ordering == Ordering::Greater
                        };
                        if replace {
                            best = Some(value);
                        }
                    }
                }
            }
            Ok(best.unwrap_or(Value::Null))
        }
        _ => Err(sql_err(format!("unsupported aggregate `{name}`"))),
    }
}

fn eval_case_values<F>(
    operand: Option<Value>,
    branches: &[(Expr, Expr)],
    else_expr: &Option<Box<Expr>>,
    mut eval: F,
) -> GraphResult<Value>
where
    F: FnMut(&Expr) -> GraphResult<Value>,
{
    match &operand {
        Some(operand_value) => {
            let is_null = matches!(operand_value, Value::Null);
            if !is_null {
                for (when, then) in branches {
                    let candidate = eval(when)?;
                    if !matches!(candidate, Value::Null) && value_eq(&operand_value, &candidate) {
                        return eval(then);
                    }
                }
            }
        }
        None => {
            for (when, then) in branches {
                let condition = eval(when)?;
                if condition_holds(&condition)? {
                    return eval(then);
                }
            }
        }
    }
    match else_expr {
        Some(else_expr) => eval(else_expr),
        None => Ok(Value::Null),
    }
}

fn eval_row(
    graph: &Graph,
    row: &Row,
    expr: &Expr,
    params: &BTreeMap<String, Value>,
) -> GraphResult<Value> {
    match expr {
        Expr::Literal(value) => Ok(value.clone()),
        Expr::Param(name) => params.get(name).cloned().ok_or_else(|| {
            sql_err(format!(
                "unbound graph SQL parameter `${name}`; bind it before execution"
            ))
        }),
        Expr::Var(name) => match row.get(name) {
            Some(Bound::Node(id)) | Some(Bound::Edge(id)) => Ok(id_value(id)),
            Some(Bound::Scalar(value)) => Ok(value.clone()),
            None => Ok(Value::Null),
        },
        Expr::Prop(name, prop) => match row.get(name) {
            Some(Bound::Node(id)) => Ok(graph
                .node(id)
                .and_then(|node| node.properties.get(prop))
                .cloned()
                .unwrap_or(Value::Null)),
            Some(Bound::Edge(id)) => Ok(graph
                .edge(id)
                .and_then(|edge| edge.properties.get(prop))
                .cloned()
                .unwrap_or(Value::Null)),
            Some(Bound::Scalar(Value::Null)) | None => Ok(Value::Null),
            Some(Bound::Scalar(other)) => Err(sql_err(format!(
                "cannot access property `{prop}` on scalar variable `{name}` ({})",
                value_kind(other)
            ))),
        },
        Expr::Unary { op, expr } => {
            let value = eval_row(graph, row, expr, params)?;
            apply_unary(*op, value)
        }
        Expr::Binary { op, left, right } => {
            let left = eval_row(graph, row, left, params)?;
            let right = eval_row(graph, row, right, params)?;
            apply_binary(*op, left, right)
        }
        Expr::IsPred {
            expr,
            kind,
            negated,
        } => {
            let value = eval_row(graph, row, expr, params)?;
            apply_is_pred(value, kind, *negated)
        }
        Expr::Call {
            name,
            args,
            star,
            distinct,
        } => {
            let lower = name.to_ascii_lowercase();
            if is_aggregate_name(&lower) {
                return Err(sql_err(format!(
                    "aggregate function `{lower}` is not allowed in this context"
                )));
            }
            if *distinct {
                return Err(sql_err(format!(
                    "DISTINCT is only supported inside aggregate functions, not `{lower}`"
                )));
            }
            if lower == "label" || lower == "type" {
                let Some(Expr::Var(var)) = args.first() else {
                    return Err(sql_err(format!("{lower}() expects a node/edge variable")));
                };
                return match row.get(var) {
                    Some(Bound::Node(id)) => Ok(graph
                        .node(id)
                        .map(|node| Value::Text(node.label.clone()))
                        .unwrap_or(Value::Null)),
                    Some(Bound::Edge(id)) => Ok(graph
                        .edge(id)
                        .map(|edge| Value::Text(edge.label.clone()))
                        .unwrap_or(Value::Null)),
                    Some(Bound::Scalar(Value::Null)) | None => Ok(Value::Null),
                    Some(Bound::Scalar(other)) => Err(sql_err(format!(
                        "{lower}() requires a node or edge variable; got scalar {}",
                        value_kind(other)
                    ))),
                };
            }
            if lower == "id" {
                if args.len() != 1 || *star {
                    return Err(sql_err("id expects 1 argument"));
                }
                let value = eval_row(graph, row, &args[0], params)?;
                return match value {
                    Value::Null | Value::Int(_) | Value::Text(_) => Ok(value),
                    other => Err(sql_err(format!(
                        "id() expects an element id; got {}",
                        value_kind(&other)
                    ))),
                };
            }
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(eval_row(graph, row, arg, params)?);
            }
            apply_scalar_function(&lower, values)
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            let operand_value = match operand {
                Some(operand) => Some(eval_row(graph, row, operand, params)?),
                None => None,
            };
            eval_case_values(operand_value, branches, else_expr, |e| {
                eval_row(graph, row, e, params)
            })
        }
        Expr::InList {
            expr,
            items,
            negated,
        } => {
            let value = eval_row(graph, row, expr, params)?;
            let mut list = Vec::with_capacity(items.len());
            for item in items {
                list.push(eval_row(graph, row, item, params)?);
            }
            apply_in_values(&value, &list, *negated)
        }
        Expr::InExpr { expr, rhs, negated } => {
            let value = eval_row(graph, row, expr, params)?;
            let rhs_value = eval_row(graph, row, rhs, params)?;
            apply_in_rhs(&value, rhs_value, *negated)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
        } => {
            let value = eval_row(graph, row, expr, params)?;
            let pattern_value = eval_row(graph, row, pattern, params)?;
            let escape_value = match escape {
                Some(escape) => Some(eval_row(graph, row, escape, params)?),
                None => None,
            };
            apply_like(value, pattern_value, escape_value, *negated)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let value = eval_row(graph, row, expr, params)?;
            let low_value = eval_row(graph, row, low, params)?;
            let high_value = eval_row(graph, row, high, params)?;
            apply_between(value, low_value, high_value, *negated)
        }
        Expr::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(eval_row(graph, row, item, params)?);
            }
            Ok(Value::Array(values))
        }
        Expr::Map(entries) => {
            let mut object = BTreeMap::new();
            for (key, value_expr) in entries {
                let value = eval_row(graph, row, value_expr, params)?;
                object.insert(key.clone(), value_to_json(&value)?);
            }
            Ok(Value::Jsonb(JsonValue::Object(object)))
        }
        Expr::Index { expr, index } => {
            let value = eval_row(graph, row, expr, params)?;
            let index_value = eval_row(graph, row, index, params)?;
            apply_index(value, index_value)
        }
        Expr::Exists {
            pattern,
            where_clause,
        } => {
            let matched = match_pattern_from_row(graph, pattern, row)?;
            for candidate in matched {
                if let Some(where_expr) = where_clause {
                    if eval_where_row(graph, &candidate, where_expr, params)? {
                        return Ok(Value::Bool(true));
                    }
                } else {
                    return Ok(Value::Bool(true));
                }
            }
            Ok(Value::Bool(false))
        }
    }
}

fn value_to_json(value: &Value) -> GraphResult<JsonValue> {
    match value {
        Value::Null => Ok(JsonValue::Null),
        Value::Int(v) => Ok(JsonValue::Int(*v)),
        Value::Float(v) => {
            if !v.is_finite() {
                return Err(sql_err("map/list JSONB value must be finite"));
            }
            Ok(JsonValue::Float(if *v == 0.0 { 0.0 } else { *v }))
        }
        Value::Bool(v) => Ok(JsonValue::Bool(*v)),
        Value::Text(v) => Ok(JsonValue::String(v.clone())),
        Value::Jsonb(v) => Ok(v.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(value_to_json(item)?);
            }
            Ok(JsonValue::Array(out))
        }
        other => Err(sql_err(format!(
            "map/list literal cannot encode {} as JSONB; use TEXT/INT/FLOAT/BOOL/NULL/ARRAY/JSONB",
            value_kind(other)
        ))),
    }
}

fn json_to_value(value: &JsonValue) -> Value {
    match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(v) => Value::Bool(*v),
        JsonValue::Int(v) => Value::Int(*v),
        JsonValue::Uint(v) => i64::try_from(*v)
            .map(Value::Int)
            .unwrap_or_else(|_| Value::Float(*v as f64)),
        JsonValue::Float(v) => Value::Float(*v),
        JsonValue::String(v) => Value::Text(v.clone()),
        JsonValue::Array(items) => Value::Array(items.iter().map(json_to_value).collect()),
        JsonValue::Object(_) => Value::Jsonb(value.clone()),
    }
}

fn apply_is_pred(value: Value, kind: &IsKind, negated: bool) -> GraphResult<Value> {
    let matches = match kind {
        IsKind::Null => matches!(value, Value::Null),
        IsKind::True => match value {
            Value::Bool(v) => v,
            Value::Null => false,
            other => {
                return Err(sql_err(format!(
                    "IS TRUE/FALSE requires a boolean expression; got {}",
                    value_kind(&other)
                )))
            }
        },
        IsKind::False => match value {
            Value::Bool(v) => !v,
            Value::Null => false,
            other => {
                return Err(sql_err(format!(
                    "IS TRUE/FALSE requires a boolean expression; got {}",
                    value_kind(&other)
                )))
            }
        },
    };
    Ok(Value::Bool(matches != negated))
}

fn apply_in_values(value: &Value, list: &[Value], negated: bool) -> GraphResult<Value> {
    if list.is_empty() {
        return Ok(Value::Bool(negated));
    }
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    let mut saw_null = false;
    for item in list {
        if matches!(item, Value::Null) {
            saw_null = true;
            continue;
        }
        if value_eq(value, item) {
            return Ok(Value::Bool(!negated));
        }
    }
    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Bool(negated))
    }
}

fn apply_in_rhs(value: &Value, rhs: Value, negated: bool) -> GraphResult<Value> {
    match rhs {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => apply_in_values(value, &items, negated),
        Value::Jsonb(JsonValue::Array(items)) => {
            let converted: Vec<Value> = items.iter().map(json_to_value).collect();
            apply_in_values(value, &converted, negated)
        }
        other => Err(sql_err(format!(
            "IN right operand must be a list/array, got {}",
            value_kind(&other)
        ))),
    }
}

#[derive(Debug, Clone)]
enum LikeToken {
    Literal(char),
    AnyOne,
    AnyMany,
}

fn compile_like(
    pattern: &str,
    escape: Option<char>,
) -> GraphResult<Vec<LikeToken>> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if Some(ch) == escape {
            i += 1;
            if i >= chars.len() {
                return Err(sql_err("LIKE pattern ends with a dangling escape character"));
            }
            tokens.push(LikeToken::Literal(chars[i]));
        } else if ch == '%' {
            if !matches!(tokens.last(), Some(LikeToken::AnyMany)) {
                tokens.push(LikeToken::AnyMany);
            }
        } else if ch == '_' {
            tokens.push(LikeToken::AnyOne);
        } else {
            tokens.push(LikeToken::Literal(ch));
        }
        i += 1;
    }
    Ok(tokens)
}

fn like_match(text: &str, tokens: &[LikeToken]) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut ti = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < chars.len() {
        if pi < tokens.len() {
            match &tokens[pi] {
                LikeToken::AnyMany => {
                    star_pi = Some(pi);
                    star_ti = ti;
                    pi += 1;
                    continue;
                }
                LikeToken::AnyOne => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                LikeToken::Literal(ch) if *ch == chars[ti] => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < tokens.len() && matches!(tokens[pi], LikeToken::AnyMany) {
        pi += 1;
    }
    pi == tokens.len()
}

fn apply_like(
    value: Value,
    pattern: Value,
    escape: Option<Value>,
    negated: bool,
) -> GraphResult<Value> {
    if matches!(value, Value::Null) || matches!(pattern, Value::Null) {
        return Ok(Value::Null);
    }
    if matches!(escape, Some(Value::Null)) {
        return Ok(Value::Null);
    }
    let Value::Text(text) = value else {
        return Err(sql_err(format!(
            "LIKE left operand must be TEXT; got {}",
            value_kind(&value)
        )));
    };
    let Value::Text(pattern_text) = pattern else {
        return Err(sql_err(format!(
            "LIKE pattern must be TEXT; got {}",
            value_kind(&pattern)
        )));
    };
    let escape_char = match escape {
        None => None,
        Some(Value::Text(s)) => {
            let mut chars = s.chars();
            let Some(ch) = chars.next() else {
                return Err(sql_err("LIKE ESCAPE must be a single character"));
            };
            if chars.next().is_some() {
                return Err(sql_err("LIKE ESCAPE must be a single character"));
            }
            Some(ch)
        }
        Some(other) => {
            return Err(sql_err(format!(
                "LIKE ESCAPE must be TEXT; got {}",
                value_kind(&other)
            )))
        }
    };
    let tokens = compile_like(&pattern_text, escape_char)?;
    let matched = like_match(&text, &tokens);
    Ok(Value::Bool(matched != negated))
}

fn apply_between(
    value: Value,
    low: Value,
    high: Value,
    negated: bool,
) -> GraphResult<Value> {
    let ge = apply_binary(BinaryOp::Ge, value.clone(), low)?;
    let le = apply_binary(BinaryOp::Le, value, high)?;
    let result = apply_binary(BinaryOp::And, ge, le)?;
    if negated {
        apply_unary(UnaryOp::Not, result)
    } else {
        Ok(result)
    }
}

fn apply_index(base: Value, index: Value) -> GraphResult<Value> {
    if matches!(base, Value::Null) || matches!(index, Value::Null) {
        return Ok(Value::Null);
    }
    match (base, index) {
        (Value::Array(items), Value::Int(idx)) => {
            let pos = if idx >= 0 {
                idx as i128
            } else {
                items.len() as i128 + idx as i128
            };
            if pos >= 0 && (pos as usize) < items.len() {
                Ok(items[pos as usize].clone())
            } else {
                Ok(Value::Null)
            }
        }
        (Value::Text(text), Value::Int(idx)) => {
            let chars: Vec<char> = text.chars().collect();
            let pos = if idx >= 0 {
                idx as i128
            } else {
                chars.len() as i128 + idx as i128
            };
            if pos >= 0 && (pos as usize) < chars.len() {
                Ok(Value::Text(chars[pos as usize].to_string()))
            } else {
                Ok(Value::Null)
            }
        }
        (Value::Jsonb(JsonValue::Object(map)), Value::Text(key)) => {
            Ok(map.get(&key).map(json_to_value).unwrap_or(Value::Null))
        }
        (Value::Jsonb(JsonValue::Array(items)), Value::Int(idx)) => {
            let pos = if idx >= 0 {
                idx as i128
            } else {
                items.len() as i128 + idx as i128
            };
            if pos >= 0 && (pos as usize) < items.len() {
                Ok(json_to_value(&items[pos as usize]))
            } else {
                Ok(Value::Null)
            }
        }
        (base, index) => Err(sql_err(format!(
            "unsupported index access: {}[{}]",
            value_kind(&base),
            value_kind(&index)
        ))),
    }
}

fn apply_scalar_function(name: &str, values: Vec<Value>) -> GraphResult<Value> {
    match name {
        "coalesce" => {
            for value in values {
                if !matches!(value, Value::Null) {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        "lower" | "upper" => {
            let [value] = values.as_slice() else {
                return Err(sql_err(format!("{name} expects 1 argument")));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Text(text) => Ok(Value::Text(if name == "lower" {
                    text.to_lowercase()
                } else {
                    text.to_uppercase()
                })),
                other => Err(sql_err(format!(
                    "{name}() expects TEXT; got {}",
                    value_kind(other)
                ))),
            }
        }
        "trim" | "ltrim" | "rtrim" => {
            let [value] = values.as_slice() else {
                return Err(sql_err(format!("{name} expects 1 argument")));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Text(text) => Ok(Value::Text(match name {
                    "trim" => text.trim().to_string(),
                    "ltrim" => text.trim_start().to_string(),
                    _ => text.trim_end().to_string(),
                })),
                other => Err(sql_err(format!(
                    "{name}() expects TEXT; got {}",
                    value_kind(other)
                ))),
            }
        }
        "replace" => {
            let [text, from, to] = values.as_slice() else {
                return Err(sql_err("replace expects 3 arguments"));
            };
            match (text, from, to) {
                (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => {
                    Ok(Value::Null)
                }
                (Value::Text(text), Value::Text(from), Value::Text(to)) => {
                    Ok(Value::Text(text.replace(from, to)))
                }
                (a, b, c) => Err(sql_err(format!(
                    "replace() expects TEXT arguments; got {}, {}, {}",
                    value_kind(a),
                    value_kind(b),
                    value_kind(c)
                ))),
            }
        }
        "substr" | "substring" => {
            if values.len() != 2 && values.len() != 3 {
                return Err(sql_err(format!("{name} expects 2 or 3 arguments")));
            }
            if values.iter().any(|value| matches!(value, Value::Null)) {
                return Ok(Value::Null);
            }
            let Value::Text(text) = &values[0] else {
                return Err(sql_err(format!(
                    "{name}() expects TEXT as first argument; got {}",
                    value_kind(&values[0])
                )));
            };
            let Value::Int(start) = values[1] else {
                return Err(sql_err(format!(
                    "{name}() expects integer start; got {}",
                    value_kind(&values[1])
                )));
            };
            let length = match values.get(2) {
                None => None,
                Some(Value::Int(len)) if *len >= 0 => Some(*len as usize),
                Some(Value::Int(_)) => {
                    return Err(sql_err(format!("{name}() length must be non-negative")))
                }
                Some(other) => {
                    return Err(sql_err(format!(
                        "{name}() expects integer length; got {}",
                        value_kind(other)
                    )))
                }
            };
            let chars: Vec<char> = text.chars().collect();
            let mut pos = if start >= 0 {
                start as i128
            } else {
                chars.len() as i128 + start as i128
            };
            if pos < 0 {
                pos = 0;
            }
            let pos = if (pos as usize) > chars.len() {
                chars.len()
            } else {
                pos as usize
            };
            let end = match length {
                Some(len) => pos.saturating_add(len).min(chars.len()),
                None => chars.len(),
            };
            Ok(Value::Text(chars[pos..end].iter().collect()))
        }
        "starts_with" | "ends_with" | "contains" => {
            let [value, needle] = values.as_slice() else {
                return Err(sql_err(format!("{name} expects 2 arguments")));
            };
            match (value, needle) {
                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                (Value::Text(text), Value::Text(needle)) => Ok(Value::Bool(match name {
                    "starts_with" => text.starts_with(needle),
                    "ends_with" => text.ends_with(needle),
                    _ => text.contains(needle),
                })),
                (a, b) => Err(sql_err(format!(
                    "{name}() expects TEXT arguments; got {} and {}",
                    value_kind(a),
                    value_kind(b)
                ))),
            }
        }
        "keys" => {
            let [value] = values.as_slice() else {
                return Err(sql_err("keys expects 1 argument"));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Jsonb(JsonValue::Object(map)) => Ok(Value::Array(
                    map.keys().map(|k| Value::Text(k.clone())).collect(),
                )),
                other => Err(sql_err(format!(
                    "keys() expects a JSONB object; got {}",
                    value_kind(other)
                ))),
            }
        }
        "length" | "size" => {
            let [value] = values.as_slice() else {
                return Err(sql_err(format!("{name} expects 1 argument")));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Text(text) => {
                    let n = i64::try_from(text.chars().count())
                        .map_err(|_| sql_err("length exceeds i64 range"))?;
                    Ok(Value::Int(n))
                }
                Value::Blob(bytes) => {
                    let n = i64::try_from(bytes.len())
                        .map_err(|_| sql_err("length exceeds i64 range"))?;
                    Ok(Value::Int(n))
                }
                Value::Array(items) => {
                    let n = i64::try_from(items.len())
                        .map_err(|_| sql_err("length exceeds i64 range"))?;
                    Ok(Value::Int(n))
                }
                other => Err(sql_err(format!(
                    "{name}() expects TEXT, BLOB, or ARRAY; got {}",
                    value_kind(other)
                ))),
            }
        }
        "abs" => {
            let [value] = values.as_slice() else {
                return Err(sql_err("abs expects 1 argument"));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Int(v) => v
                    .checked_abs()
                    .map(Value::Int)
                    .ok_or_else(|| sql_err("abs() integer overflow")),
                Value::Float(v) => Ok(Value::Float(v.abs())),
                other => Err(sql_err(format!(
                    "abs() expects numeric; got {}",
                    value_kind(other)
                ))),
            }
        }
        "round" | "floor" | "ceil" => {
            let [value] = values.as_slice() else {
                return Err(sql_err(format!("{name} expects 1 argument")));
            };
            match value {
                Value::Null => Ok(Value::Null),
                Value::Int(v) => Ok(Value::Int(*v)),
                Value::Float(v) => {
                    let out = match name {
                        "round" => v.round(),
                        "floor" => v.floor(),
                        "ceil" => v.ceil(),
                        _ => unreachable!(),
                    };
                    if !out.is_finite() {
                        return Err(sql_err(format!("{name}() produced non-finite value")));
                    }
                    Ok(Value::Float(out))
                }
                other => Err(sql_err(format!(
                    "{name}() expects numeric; got {}",
                    value_kind(other)
                ))),
            }
        }
        "id" => {
            let [value] = values.as_slice() else {
                return Err(sql_err("id expects 1 argument"));
            };
            match value {
                Value::Null | Value::Int(_) | Value::Text(_) => Ok(value.clone()),
                other => Err(sql_err(format!(
                    "id() expects an element id; got {}",
                    value_kind(other)
                ))),
            }
        }
        "label" | "type" => {
            Err(sql_err(format!(
                "{name}() requires a node or edge variable in this context"
            )))
        }
        _ => Err(sql_err(format!("unsupported function `{name}`"))),
    }
}

fn apply_unary(op: UnaryOp, value: Value) -> GraphResult<Value> {
    match op {
        UnaryOp::Neg => match value {
            Value::Null => Ok(Value::Null),
            Value::Int(v) => v
                .checked_neg()
                .map(Value::Int)
                .ok_or_else(|| sql_err("unary minus integer overflow")),
            Value::Float(v) => Ok(Value::Float(-v)),
            other => Err(sql_err(format!(
                "unary minus expects numeric; got {}",
                value_kind(&other)
            ))),
        },
        UnaryOp::Not => match value_truth(&value)? {
            Truth::True => Ok(Value::Bool(false)),
            Truth::False => Ok(Value::Bool(true)),
            Truth::Unknown => Ok(Value::Null),
        },
    }
}

fn apply_binary(op: BinaryOp, left: Value, right: Value) -> GraphResult<Value> {
    match op {
        BinaryOp::And | BinaryOp::Or => {
            let left_truth = value_truth(&left)?;
            let right_truth = value_truth(&right)?;
            let result = match op {
                BinaryOp::And => match (left_truth, right_truth) {
                    (Truth::True, Truth::True) => Truth::True,
                    (Truth::False, _) | (_, Truth::False) => Truth::False,
                    _ => Truth::Unknown,
                },
                BinaryOp::Or => match (left_truth, right_truth) {
                    (Truth::True, _) | (_, Truth::True) => Truth::True,
                    (Truth::False, Truth::False) => Truth::False,
                    _ => Truth::Unknown,
                },
                _ => unreachable!(),
            };
            Ok(match result {
                Truth::True => Value::Bool(true),
                Truth::False => Value::Bool(false),
                Truth::Unknown => Value::Null,
            })
        }
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::Gt
        | BinaryOp::Ge => {
            if matches!(left, Value::Null) || matches!(right, Value::Null) {
                return Ok(Value::Null);
            }
            let holds = match op {
                BinaryOp::Eq => value_eq(&left, &right),
                BinaryOp::Ne => !value_eq(&left, &right),
                BinaryOp::Lt => comparable_compare(&left, &right)
                    .is_some_and(|ordering| ordering == Ordering::Less),
                BinaryOp::Le => comparable_compare(&left, &right).is_some_and(|ordering| {
                    ordering == Ordering::Less || ordering == Ordering::Equal
                }),
                BinaryOp::Gt => comparable_compare(&left, &right)
                    .is_some_and(|ordering| ordering == Ordering::Greater),
                BinaryOp::Ge => comparable_compare(&left, &right).is_some_and(|ordering| {
                    ordering == Ordering::Greater || ordering == Ordering::Equal
                }),
                _ => unreachable!(),
            };
            Ok(Value::Bool(holds))
        }
        BinaryOp::Concat => match (left, right) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (Value::Text(a), Value::Text(b)) => Ok(Value::Text(format!("{a}{b}"))),
            (a, b) => Err(sql_err(format!(
                "`||` expects TEXT operands; got {} and {}",
                value_kind(&a),
                value_kind(&b)
            ))),
        },
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            if matches!(left, Value::Null) || matches!(right, Value::Null) {
                return Ok(Value::Null);
            }
            apply_arithmetic(op, left, right)
        }
    }
}

fn apply_arithmetic(op: BinaryOp, left: Value, right: Value) -> GraphResult<Value> {
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => {
            let result = match op {
                BinaryOp::Add => a.checked_add(b),
                BinaryOp::Sub => a.checked_sub(b),
                BinaryOp::Mul => a.checked_mul(b),
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(sql_err("division by zero"));
                    }
                    a.checked_div(b)
                }
                BinaryOp::Mod => {
                    if b == 0 {
                        return Err(sql_err("modulo by zero"));
                    }
                    a.checked_rem(b)
                }
                _ => unreachable!(),
            };
            result
                .map(Value::Int)
                .ok_or_else(|| sql_err("integer arithmetic overflow"))
        }
        (left @ (Value::Int(_) | Value::Float(_)), right @ (Value::Int(_) | Value::Float(_))) => {
            let to_f64 = |value: &Value| -> f64 {
                match value {
                    Value::Int(v) => *v as f64,
                    Value::Float(v) => *v,
                    _ => unreachable!(),
                }
            };
            let a = to_f64(&left);
            let b = to_f64(&right);
            if matches!(op, BinaryOp::Div | BinaryOp::Mod) && b == 0.0 {
                return Err(sql_err(if op == BinaryOp::Div {
                    "division by zero"
                } else {
                    "modulo by zero"
                }));
            }
            let out = match op {
                BinaryOp::Add => a + b,
                BinaryOp::Sub => a - b,
                BinaryOp::Mul => a * b,
                BinaryOp::Div => a / b,
                BinaryOp::Mod => a % b,
                _ => unreachable!(),
            };
            if !out.is_finite() {
                return Err(sql_err("float arithmetic produced non-finite value"));
            }
            Ok(Value::Float(out))
        }
        (a, b) => Err(sql_err(format!(
            "arithmetic expects numeric operands; got {} and {}",
            value_kind(&a),
            value_kind(&b)
        ))),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    Unknown,
}

fn value_truth(value: &Value) -> GraphResult<Truth> {
    match value {
        Value::Bool(true) => Ok(Truth::True),
        Value::Bool(false) => Ok(Truth::False),
        Value::Null => Ok(Truth::Unknown),
        other => Err(sql_err(format!(
            "boolean expression required; got {}",
            value_kind(other)
        ))),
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
