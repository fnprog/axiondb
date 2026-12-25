#![allow(dead_code)]

//! Independent in-memory SQL oracle and deterministic data generators used by
//! the conformance and differential tests. This file deliberately does not call
//! into the engine's planner or evaluator: it models rows with BTreeMap/Vec and
//! evaluates the generated query AST directly.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{DeterministicRng, FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

#[derive(Clone, Debug)]
pub enum OVal {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
}

impl OVal {
    pub fn is_null(&self) -> bool {
        matches!(self, OVal::Null)
    }

    pub fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => OVal::Null,
            Value::Int(v) => OVal::Int(*v),
            Value::Float(v) => OVal::Float(*v),
            Value::Bool(v) => OVal::Bool(*v),
            Value::Text(v) => OVal::Text(v.clone()),
            other => panic!("unexpected engine value {other:?}"),
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            OVal::Null => Value::Null,
            OVal::Int(v) => Value::Int(*v),
            OVal::Float(v) => Value::Float(*v),
            OVal::Bool(v) => Value::Bool(*v),
            OVal::Text(v) => Value::Text(v.clone()),
        }
    }

    pub fn sql(&self) -> String {
        match self {
            OVal::Null => "NULL".to_string(),
            OVal::Int(v) => v.to_string(),
            OVal::Float(v) => {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                let rendered = format!("{norm:?}");
                if rendered.contains('.') || rendered.contains('e') || rendered.contains('E') {
                    rendered
                } else {
                    format!("{rendered}.0")
                }
            }
            OVal::Bool(v) => if *v { "true" } else { "false" }.to_string(),
            OVal::Text(v) => format!("'{}'", v.replace('\'', "''")),
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            OVal::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            OVal::Bool(v) => Some(*v),
            _ => None,
        }
    }
}

fn norm_float(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

fn variant_rank(v: &OVal) -> u8 {
    match v {
        OVal::Null => 0,
        OVal::Bool(_) => 1,
        OVal::Int(_) => 2,
        OVal::Float(_) => 3,
        OVal::Text(_) => 4,
    }
}

impl Ord for OVal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (OVal::Null, OVal::Null) => Ordering::Equal,
            (OVal::Null, _) => Ordering::Less,
            (_, OVal::Null) => Ordering::Greater,
            (OVal::Bool(a), OVal::Bool(b)) => a.cmp(b),
            (OVal::Int(a), OVal::Int(b)) => a.cmp(b),
            (OVal::Float(a), OVal::Float(b)) => {
                norm_float(*a).total_cmp(&norm_float(*b))
            }
            (OVal::Int(a), OVal::Float(b)) => {
                norm_float(*a as f64).total_cmp(&norm_float(*b))
            }
            (OVal::Float(a), OVal::Int(b)) => {
                norm_float(*a).total_cmp(&norm_float(*b as f64))
            }
            (OVal::Text(a), OVal::Text(b)) => a.cmp(b),
            _ => variant_rank(self).cmp(&variant_rank(other)),
        }
    }
}

impl PartialOrd for OVal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for OVal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OVal {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OType {
    Int,
    Float,
    Bool,
    Text,
}

impl OType {
    pub fn sql(self) -> &'static str {
        match self {
            OType::Int => "INT",
            OType::Float => "FLOAT",
            OType::Bool => "BOOL",
            OType::Text => "TEXT",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    pub fn sql(self) -> &'static str {
        match self {
            CmpOp::Eq => "=",
            CmpOp::Neq => "<>",
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
        }
    }

    fn matches(self, ord: Ordering) -> bool {
        match self {
            CmpOp::Eq => ord == Ordering::Equal,
            CmpOp::Neq => ord != Ordering::Equal,
            CmpOp::Lt => ord == Ordering::Less,
            CmpOp::Le => ord != Ordering::Greater,
            CmpOp::Gt => ord == Ordering::Greater,
            CmpOp::Ge => ord != Ordering::Less,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TriBool {
    True,
    False,
    Unknown,
}

impl TriBool {
    fn from_bool(v: bool) -> Self {
        if v {
            TriBool::True
        } else {
            TriBool::False
        }
    }

    fn and(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::False, _) | (_, TriBool::False) => TriBool::False,
            (TriBool::Unknown, _) | (_, TriBool::Unknown) => TriBool::Unknown,
            _ => TriBool::True,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::True, _) | (_, TriBool::True) => TriBool::True,
            (TriBool::Unknown, _) | (_, TriBool::Unknown) => TriBool::Unknown,
            _ => TriBool::False,
        }
    }

    fn not(self) -> Self {
        match self {
            TriBool::True => TriBool::False,
            TriBool::False => TriBool::True,
            TriBool::Unknown => TriBool::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScalarFn {
    Lower,
    Upper,
    Length,
    Abs,
    Round,
    Coalesce,
    Concat,
    Substr,
    Trim,
    Ltrim,
    Rtrim,
}

impl ScalarFn {
    pub fn name(self) -> &'static str {
        match self {
            ScalarFn::Lower => "lower",
            ScalarFn::Upper => "upper",
            ScalarFn::Length => "length",
            ScalarFn::Abs => "abs",
            ScalarFn::Round => "round",
            ScalarFn::Coalesce => "coalesce",
            ScalarFn::Concat => "concat",
            ScalarFn::Substr => "substr",
            ScalarFn::Trim => "trim",
            ScalarFn::Ltrim => "ltrim",
            ScalarFn::Rtrim => "rtrim",
        }
    }
}

#[derive(Clone, Debug)]
pub enum Arg {
    Col(String),
    Lit(OVal),
    Scalar(Box<ScalarExpr>),
}

impl Arg {
    pub fn sql(&self) -> String {
        match self {
            Arg::Col(name) => name.clone(),
            Arg::Lit(v) => v.sql(),
            Arg::Scalar(expr) => expr.sql(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScalarExpr {
    pub func: ScalarFn,
    pub args: Vec<Arg>,
}

impl ScalarExpr {
    pub fn new(func: ScalarFn, args: Vec<Arg>) -> Self {
        Self { func, args }
    }

    pub fn col(func: ScalarFn, col: &str) -> Self {
        Self::new(func, vec![Arg::Col(col.to_string())])
    }

    pub fn lit(func: ScalarFn, val: OVal) -> Self {
        Self::new(func, vec![Arg::Lit(val)])
    }

    pub fn sql(&self) -> String {
        let args: Vec<String> = self.args.iter().map(Arg::sql).collect();
        format!("{}({})", self.func.name(), args.join(", "))
    }
}

#[derive(Clone, Debug)]
pub enum SelectExpr {
    Col {
        col: String,
        alias: Option<String>,
    },
    Scalar {
        expr: ScalarExpr,
        alias: String,
    },
    Agg {
        kind: AggKind,
        alias: String,
    },
}

impl SelectExpr {
    pub fn col(col: &str) -> Self {
        SelectExpr::Col {
            col: col.to_string(),
            alias: None,
        }
    }

    pub fn col_as(col: &str, alias: &str) -> Self {
        SelectExpr::Col {
            col: col.to_string(),
            alias: Some(alias.to_string()),
        }
    }

    pub fn scalar(expr: ScalarExpr, alias: &str) -> Self {
        SelectExpr::Scalar {
            expr,
            alias: alias.to_string(),
        }
    }

    pub fn agg(kind: AggKind, alias: &str) -> Self {
        SelectExpr::Agg {
            kind,
            alias: alias.to_string(),
        }
    }

    pub fn sql(&self) -> String {
        match self {
            SelectExpr::Col { col, alias } => match alias {
                Some(a) => format!("{col} AS {a}"),
                None => col.clone(),
            },
            SelectExpr::Scalar { expr, alias } => format!("{} AS {alias}", expr.sql()),
            SelectExpr::Agg { kind, alias } => {
                format!("{} AS {alias}", kind.sql())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Count(String),
    Sum(String),
    Min(String),
    Max(String),
    Avg(String),
}

impl AggKind {
    pub fn sql(&self) -> String {
        match self {
            AggKind::CountStar => "COUNT(*)".to_string(),
            AggKind::Count(c) => format!("COUNT({c})"),
            AggKind::Sum(c) => format!("SUM({c})"),
            AggKind::Min(c) => format!("MIN({c})"),
            AggKind::Max(c) => format!("MAX({c})"),
            AggKind::Avg(c) => format!("AVG({c})"),
        }
    }

    fn arg(&self) -> Option<&str> {
        match self {
            AggKind::CountStar => None,
            AggKind::Count(c)
            | AggKind::Sum(c)
            | AggKind::Min(c)
            | AggKind::Max(c)
            | AggKind::Avg(c) => Some(c.as_str()),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Pred {
    Cmp {
        col: String,
        op: CmpOp,
        val: OVal,
    },
    CmpCol {
        left: String,
        op: CmpOp,
        right: String,
    },
    IsNull {
        col: String,
        negated: bool,
    },
    IsBool {
        col: String,
        value: bool,
        negated: bool,
    },
    Like {
        col: String,
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
    InList {
        col: String,
        negated: bool,
        values: Vec<OVal>,
    },
    Between {
        col: String,
        negated: bool,
        low: OVal,
        high: OVal,
    },
    ScalarCmp {
        expr: ScalarExpr,
        op: CmpOp,
        val: OVal,
    },
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
}

impl Pred {
    pub fn cmp(col: &str, op: CmpOp, val: OVal) -> Self {
        Pred::Cmp {
            col: col.to_string(),
            op,
            val,
        }
    }

    pub fn cmp_col(left: &str, op: CmpOp, right: &str) -> Self {
        Pred::CmpCol {
            left: left.to_string(),
            op,
            right: right.to_string(),
        }
    }

    pub fn is_null(col: &str, negated: bool) -> Self {
        Pred::IsNull {
            col: col.to_string(),
            negated,
        }
    }

    pub fn is_bool(col: &str, value: bool, negated: bool) -> Self {
        Pred::IsBool {
            col: col.to_string(),
            value,
            negated,
        }
    }

    pub fn like(col: &str, pattern: &str, case_insensitive: bool, negated: bool) -> Self {
        Pred::Like {
            col: col.to_string(),
            pattern: pattern.to_string(),
            case_insensitive,
            negated,
        }
    }

    pub fn in_list(col: &str, negated: bool, values: Vec<OVal>) -> Self {
        Pred::InList {
            col: col.to_string(),
            negated,
            values,
        }
    }

    pub fn between(col: &str, negated: bool, low: OVal, high: OVal) -> Self {
        Pred::Between {
            col: col.to_string(),
            negated,
            low,
            high,
        }
    }

    pub fn scalar_cmp(expr: ScalarExpr, op: CmpOp, val: OVal) -> Self {
        Pred::ScalarCmp { expr, op, val }
    }

    pub fn and(subs: Vec<Pred>) -> Self {
        Pred::And(subs)
    }

    pub fn or(subs: Vec<Pred>) -> Self {
        Pred::Or(subs)
    }

    pub fn not(inner: Pred) -> Self {
        Pred::Not(Box::new(inner))
    }

    pub fn sql(&self) -> String {
        match self {
            Pred::Cmp { col, op, val } => {
                format!("{col} {} {}", op.sql(), val.sql())
            }
            Pred::CmpCol { left, op, right } => {
                format!("{left} {} {right}", op.sql())
            }
            Pred::IsNull { col, negated } => {
                if *negated {
                    format!("{col} IS NOT NULL")
                } else {
                    format!("{col} IS NULL")
                }
            }
            Pred::IsBool {
                col,
                value,
                negated,
            } => {
                let word = if *value { "TRUE" } else { "FALSE" };
                if *negated {
                    format!("{col} IS NOT {word}")
                } else {
                    format!("{col} IS {word}")
                }
            }
            Pred::Like {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let op = match (*case_insensitive, *negated) {
                    (false, false) => "LIKE",
                    (true, false) => "ILIKE",
                    (false, true) => "NOT LIKE",
                    (true, true) => "NOT ILIKE",
                };
                format!("{col} {op} '{}'", pattern.replace('\'', "''"))
            }
            Pred::InList {
                col,
                negated,
                values,
            } => {
                let vals: Vec<String> = values.iter().map(OVal::sql).collect();
                format!(
                    "{col} {}IN ({})",
                    if *negated { "NOT " } else { "" },
                    vals.join(", ")
                )
            }
            Pred::Between {
                col,
                negated,
                low,
                high,
            } => format!(
                "{col} {}BETWEEN {} AND {}",
                if *negated { "NOT " } else { "" },
                low.sql(),
                high.sql()
            ),
            Pred::ScalarCmp { expr, op, val } => {
                format!("{} {} {}", expr.sql(), op.sql(), val.sql())
            }
            Pred::And(subs) => {
                let rendered: Vec<String> =
                    subs.iter().map(|p| format!("({})", p.sql())).collect();
                rendered.join(" AND ")
            }
            Pred::Or(subs) => {
                let rendered: Vec<String> =
                    subs.iter().map(|p| format!("({})", p.sql())).collect();
                rendered.join(" OR ")
            }
            Pred::Not(inner) => format!("NOT ({})", inner.sql()),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Having {
    AggCmp {
        kind: AggKind,
        op: CmpOp,
        val: OVal,
    },
    AggIsNull {
        kind: AggKind,
        negated: bool,
    },
    ColCmp {
        col: String,
        op: CmpOp,
        val: OVal,
    },
    ColIsNull {
        col: String,
        negated: bool,
    },
    ColLike {
        col: String,
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
}

impl Having {
    pub fn agg_cmp(kind: AggKind, op: CmpOp, val: OVal) -> Self {
        Having::AggCmp { kind, op, val }
    }

    pub fn agg_is_null(kind: AggKind, negated: bool) -> Self {
        Having::AggIsNull { kind, negated }
    }

    pub fn col_cmp(col: &str, op: CmpOp, val: OVal) -> Self {
        Having::ColCmp {
            col: col.to_string(),
            op,
            val,
        }
    }

    pub fn col_is_null(col: &str, negated: bool) -> Self {
        Having::ColIsNull {
            col: col.to_string(),
            negated,
        }
    }

    pub fn col_like(col: &str, pattern: &str, case_insensitive: bool, negated: bool) -> Self {
        Having::ColLike {
            col: col.to_string(),
            pattern: pattern.to_string(),
            case_insensitive,
            negated,
        }
    }

    pub fn sql(&self) -> String {
        match self {
            Having::AggCmp { kind, op, val } => {
                format!("{} {} {}", kind.sql(), op.sql(), val.sql())
            }
            Having::AggIsNull { kind, negated } => {
                if *negated {
                    format!("{} IS NOT NULL", kind.sql())
                } else {
                    format!("{} IS NULL", kind.sql())
                }
            }
            Having::ColCmp { col, op, val } => {
                format!("{col} {} {}", op.sql(), val.sql())
            }
            Having::ColIsNull { col, negated } => {
                if *negated {
                    format!("{col} IS NOT NULL")
                } else {
                    format!("{col} IS NULL")
                }
            }
            Having::ColLike {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let op = match (*case_insensitive, *negated) {
                    (false, false) => "LIKE",
                    (true, false) => "ILIKE",
                    (false, true) => "NOT LIKE",
                    (true, true) => "NOT ILIKE",
                };
                format!("{col} {op} '{}'", pattern.replace('\'', "''"))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
}

impl JoinKind {
    fn sql(self) -> &'static str {
        match self {
            JoinKind::Inner => "INNER JOIN",
            JoinKind::Left => "LEFT JOIN",
        }
    }
}

#[derive(Clone, Debug)]
pub struct JoinClause {
    pub kind: JoinKind,
    pub table: String,
    pub alias: Option<String>,
    pub on: Vec<(String, String)>,
}

#[derive(Clone, Debug)]
pub struct SourceRef {
    pub name: String,
    pub alias: Option<String>,
}

#[derive(Clone, Debug)]
pub enum Projection {
    Star,
    Items(Vec<SelectExpr>),
}

#[derive(Clone, Debug)]
pub enum OrderBy {
    Output(String),
    Source(String),
    Ordinal(usize),
}

impl OrderBy {
    fn sql(&self) -> String {
        match self {
            OrderBy::Output(s) | OrderBy::Source(s) => s.clone(),
            OrderBy::Ordinal(n) => n.to_string(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct OrderKey {
    pub by: OrderBy,
    pub asc: bool,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub distinct: bool,
    pub projection: Projection,
    pub from: SourceRef,
    pub joins: Vec<JoinClause>,
    pub predicates: Vec<Pred>,
    pub group_by: Vec<String>,
    pub having: Vec<Having>,
    pub order_by: Vec<OrderKey>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

impl Query {
    pub fn new(from: &str, items: Vec<SelectExpr>) -> Self {
        Self {
            distinct: false,
            projection: Projection::Items(items),
            from: SourceRef {
                name: from.to_string(),
                alias: None,
            },
            joins: Vec::new(),
            predicates: Vec::new(),
            group_by: Vec::new(),
            having: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    pub fn star(from: &str) -> Self {
        Self {
            distinct: false,
            projection: Projection::Star,
            from: SourceRef {
                name: from.to_string(),
                alias: None,
            },
            joins: Vec::new(),
            predicates: Vec::new(),
            group_by: Vec::new(),
            having: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    pub fn alias(mut self, alias: &str) -> Self {
        self.from.alias = Some(alias.to_string());
        self
    }

    pub fn join(
        mut self,
        kind: JoinKind,
        table: &str,
        alias: Option<&str>,
        on: &[(&str, &str)],
    ) -> Self {
        self.joins.push(JoinClause {
            kind,
            table: table.to_string(),
            alias: alias.map(str::to_string),
            on: on
                .iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect(),
        });
        self
    }

    pub fn filter(mut self, pred: Pred) -> Self {
        self.predicates.push(pred);
        self
    }

    pub fn filter_and(mut self, preds: Vec<Pred>) -> Self {
        self.predicates.extend(preds);
        self
    }

    pub fn group_by(mut self, cols: &[&str]) -> Self {
        self.group_by = cols.iter().map(|s| s.to_string()).collect();
        self
    }

    pub fn having(mut self, pred: Having) -> Self {
        self.having.push(pred);
        self
    }

    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    pub fn order(mut self, by: OrderBy, asc: bool) -> Self {
        self.order_by.push(OrderKey { by, asc });
        self
    }

    pub fn order_asc(self, name: &str) -> Self {
        self.order(OrderBy::Output(name.to_string()), true)
    }

    pub fn order_desc(self, name: &str) -> Self {
        self.order(OrderBy::Output(name.to_string()), false)
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = Some(offset);
        self
    }

    pub fn sql(&self) -> String {
        let mut out = String::from("SELECT ");
        if self.distinct {
            out.push_str("DISTINCT ");
        }
        match &self.projection {
            Projection::Star => out.push('*'),
            Projection::Items(items) => {
                let rendered: Vec<String> = items.iter().map(SelectExpr::sql).collect();
                out.push_str(&rendered.join(", "));
            }
        }
        out.push_str(" FROM ");
        out.push_str(&self.from.name);
        if let Some(alias) = &self.from.alias {
            out.push_str(" AS ");
            out.push_str(alias);
        }
        for join in &self.joins {
            out.push(' ');
            out.push_str(join.kind.sql());
            out.push(' ');
            out.push_str(&join.table);
            if let Some(alias) = &join.alias {
                out.push_str(" AS ");
                out.push_str(alias);
            }
            out.push_str(" ON ");
            let pairs: Vec<String> = join
                .on
                .iter()
                .map(|(a, b)| format!("{a} = {b}"))
                .collect();
            out.push_str(&pairs.join(" AND "));
        }
        if !self.predicates.is_empty() {
            out.push_str(" WHERE ");
            let preds: Vec<String> = self
                .predicates
                .iter()
                .map(|p| format!("({})", p.sql()))
                .collect();
            out.push_str(&preds.join(" AND "));
        }
        if !self.group_by.is_empty() {
            out.push_str(" GROUP BY ");
            out.push_str(&self.group_by.join(", "));
        }
        if !self.having.is_empty() {
            out.push_str(" HAVING ");
            let h: Vec<String> = self.having.iter().map(Having::sql).collect();
            out.push_str(&h.join(" AND "));
        }
        if !self.order_by.is_empty() {
            out.push_str(" ORDER BY ");
            let keys: Vec<String> = self
                .order_by
                .iter()
                .map(|k| {
                    format!(
                        "{} {}",
                        k.by.sql(),
                        if k.asc { "ASC" } else { "DESC" }
                    )
                })
                .collect();
            out.push_str(&keys.join(", "));
        }
        if let Some(limit) = self.limit {
            out.push_str(&format!(" LIMIT {limit}"));
        }
        if let Some(offset) = self.offset {
            out.push_str(&format!(" OFFSET {offset}"));
        }
        out
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOpKind {
    Union,
    UnionAll,
    Intersect,
    IntersectAll,
    Except,
    ExceptAll,
}

impl SetOpKind {
    fn sql(self) -> &'static str {
        match self {
            SetOpKind::Union => "UNION",
            SetOpKind::UnionAll => "UNION ALL",
            SetOpKind::Intersect => "INTERSECT",
            SetOpKind::IntersectAll => "INTERSECT ALL",
            SetOpKind::Except => "EXCEPT",
            SetOpKind::ExceptAll => "EXCEPT ALL",
        }
    }
}

#[derive(Clone, Debug)]
pub struct SetQuery {
    pub op: SetOpKind,
    pub left: Box<Query>,
    pub right: Box<Query>,
    pub order_by: Vec<OrderKey>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

impl SetQuery {
    pub fn new(op: SetOpKind, left: Query, right: Query) -> Self {
        Self {
            op,
            left: Box::new(left),
            right: Box::new(right),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    pub fn order(mut self, by: OrderBy, asc: bool) -> Self {
        self.order_by.push(OrderKey { by, asc });
        self
    }

    pub fn order_asc(self, name: &str) -> Self {
        self.order(OrderBy::Output(name.to_string()), true)
    }

    pub fn order_desc(self, name: &str) -> Self {
        self.order(OrderBy::Output(name.to_string()), false)
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = Some(offset);
        self
    }

    pub fn sql(&self) -> String {
        let mut out = format!(
            "{} {} {}",
            self.left.sql(),
            self.op.sql(),
            self.right.sql()
        );
        if !self.order_by.is_empty() {
            out.push_str(" ORDER BY ");
            let keys: Vec<String> = self
                .order_by
                .iter()
                .map(|k| {
                    format!(
                        "{} {}",
                        k.by.sql(),
                        if k.asc { "ASC" } else { "DESC" }
                    )
                })
                .collect();
            out.push_str(&keys.join(", "));
        }
        if let Some(limit) = self.limit {
            out.push_str(&format!(" LIMIT {limit}"));
        }
        if let Some(offset) = self.offset {
            out.push_str(&format!(" OFFSET {offset}"));
        }
        out
    }
}

#[derive(Clone, Debug)]
pub struct ColMeta {
    pub name: String,
    pub qualifier: String,
    pub ty: OType,
}

#[derive(Clone, Debug)]
pub struct OTable {
    pub name: String,
    pub columns: Vec<(String, OType)>,
    pub rows: BTreeMap<i64, Vec<OVal>>,
}

#[derive(Clone, Debug)]
pub struct Ev {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<OVal>>,
}

#[derive(Clone, Debug, Default)]
pub struct OracleDb {
    pub tables: BTreeMap<String, OTable>,
    pub views: BTreeMap<String, Query>,
}

impl OracleDb {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_table(&mut self, name: &str, cols: &[(&str, OType)]) {
        self.tables.insert(
            name.to_string(),
            OTable {
                name: name.to_string(),
                columns: cols
                    .iter()
                    .map(|(n, t)| (n.to_string(), *t))
                    .collect(),
                rows: BTreeMap::new(),
            },
        );
    }

    pub fn insert(&mut self, table: &str, row: Vec<OVal>) {
        let pk = row[0]
            .as_i64()
            .unwrap_or_else(|| panic!("oracle table {table} expects INT primary key in column 0"));
        let t = self
            .tables
            .get_mut(table)
            .unwrap_or_else(|| panic!("oracle table {table} not created"));
        assert_eq!(row.len(), t.columns.len(), "oracle row width for {table}");
        t.rows.insert(pk, row);
    }

    pub fn insert_rows(&mut self, table: &str, rows: Vec<Vec<OVal>>) {
        for row in rows {
            self.insert(table, row);
        }
    }

    pub fn create_view(&mut self, name: &str, query: Query) {
        self.views.insert(name.to_string(), query);
    }

    fn schema_columns(&self, name: &str) -> Option<Vec<(String, OType)>> {
        self.tables.get(name).map(|t| t.columns.clone())
    }

    fn load_source(
        &self,
        name: &str,
        alias: Option<&str>,
        depth: usize,
    ) -> Result<(Vec<ColMeta>, Vec<Vec<OVal>>), String> {
        if depth > 24 {
            return Err("view nesting depth exceeded".to_string());
        }
        let qualifier = alias.unwrap_or(name).to_string();
        if let Some(view) = self.views.get(name) {
            let ev = self.eval_query(view, depth + 1)?;
            let cols = ev
                .columns
                .into_iter()
                .map(|n| ColMeta {
                    name: n,
                    qualifier: qualifier.clone(),
                    ty: OType::Text,
                })
                .collect();
            Ok((cols, ev.rows))
        } else if let Some(table) = self.tables.get(name) {
            let cols = table
                .columns
                .iter()
                .map(|(n, ty)| ColMeta {
                    name: n.clone(),
                    qualifier: qualifier.clone(),
                    ty: *ty,
                })
                .collect();
            let rows = table.rows.values().cloned().collect();
            Ok((cols, rows))
        } else {
            Err(format!("source not found: {name}"))
        }
    }

    pub fn eval(&self, query: &Query) -> Result<Ev, String> {
        self.eval_query(query, 0)
    }

    pub fn eval_set(&self, set: &SetQuery) -> Result<Ev, String> {
        let left = self.eval(&set.left)?;
        let right = self.eval(&set.right)?;
        if left.columns.len() != right.columns.len() {
            return Err("set operation column count mismatch".to_string());
        }
        let mut rows = match set.op {
            SetOpKind::Union => dedup(left.rows.into_iter().chain(right.rows).collect()),
            SetOpKind::UnionAll => left.rows.into_iter().chain(right.rows).collect(),
            SetOpKind::Intersect | SetOpKind::IntersectAll => {
                let mut right_counts: BTreeMap<Vec<OVal>, usize> = BTreeMap::new();
                for row in right.rows {
                    *right_counts.entry(row).or_insert(0) += 1;
                }
                let mut out = Vec::new();
                if matches!(set.op, SetOpKind::IntersectAll) {
                    for row in left.rows {
                        if let Some(count) = right_counts.get_mut(&row) {
                            if *count > 0 {
                                *count -= 1;
                                out.push(row);
                            }
                        }
                    }
                } else {
                    let mut seen: BTreeSet<Vec<OVal>> = BTreeSet::new();
                    for row in left.rows {
                        if right_counts.contains_key(&row) && seen.insert(row.clone()) {
                            out.push(row);
                        }
                    }
                }
                out
            }
            SetOpKind::Except | SetOpKind::ExceptAll => {
                if matches!(set.op, SetOpKind::ExceptAll) {
                    let mut right_counts: BTreeMap<Vec<OVal>, usize> = BTreeMap::new();
                    for row in right.rows {
                        *right_counts.entry(row).or_insert(0) += 1;
                    }
                    let mut out = Vec::new();
                    for row in left.rows {
                        if let Some(count) = right_counts.get_mut(&row) {
                            if *count > 0 {
                                *count -= 1;
                                continue;
                            }
                        }
                        out.push(row);
                    }
                    out
                } else {
                    let right_set: BTreeSet<Vec<OVal>> = right.rows.into_iter().collect();
                    let mut seen: BTreeSet<Vec<OVal>> = BTreeSet::new();
                    left.rows
                        .into_iter()
                        .filter(|row| !right_set.contains(row) && seen.insert(row.clone()))
                        .collect()
                }
            }
        };
        if !set.order_by.is_empty() {
            let mut specs = Vec::new();
            for key in &set.order_by {
                let idx = match &key.by {
                    OrderBy::Output(name) => {
                        let unqualified = name.rsplit('.').next().unwrap_or(name);
                        left.columns
                            .iter()
                            .position(|c| c == name || c == unqualified)
                            .ok_or_else(|| format!("set ORDER BY column not found: {name}"))?
                    }
                    OrderBy::Ordinal(n) => {
                        if *n == 0 || *n > left.columns.len() {
                            return Err(format!("set ORDER BY ordinal out of range: {n}"));
                        }
                        *n - 1
                    }
                    OrderBy::Source(name) => left
                        .columns
                        .iter()
                        .position(|c| c == name)
                        .ok_or_else(|| format!("set ORDER BY column not found: {name}"))?,
                };
                specs.push((idx, key.asc));
            }
            rows.sort_by(|a, b| {
                for &(idx, asc) in &specs {
                    let ord = a[idx].cmp(&b[idx]);
                    if ord != Ordering::Equal {
                        return if asc { ord } else { ord.reverse() };
                    }
                }
                Ordering::Equal
            });
        }
        let rows = offset_limit(rows, set.offset, set.limit);
        Ok(Ev {
            columns: left.columns,
            rows,
        })
    }

    fn eval_query(&self, query: &Query, depth: usize) -> Result<Ev, String> {
        let (mut cols, mut rows) = self.load_source(&query.from.name, query.from.alias.as_deref(), depth)?;

        for join in &query.joins {
            let (right_cols, right_rows) =
                self.load_source(&join.table, join.alias.as_deref(), depth)?;
            let right_start = cols.len();
            let right_width = right_cols.len();
            let right_qualifier = join
                .alias
                .clone()
                .unwrap_or_else(|| join.table.clone());
            let right_cols: Vec<ColMeta> = right_cols
                .into_iter()
                .map(|mut c| {
                    c.qualifier = right_qualifier.clone();
                    c
                })
                .collect();
            cols.extend(right_cols);

            let mut on_pairs = Vec::with_capacity(join.on.len());
            for (lhs, rhs) in &join.on {
                let resolve_left = resolve_col_index(&cols[..right_start], lhs);
                let resolve_right_opt = resolve_col_index(&cols[right_start..], rhs)
                    .map(|idx| idx + right_start);
                let pair = match (resolve_left, resolve_right_opt) {
                    (Ok(li), Ok(ri)) => (li, ri),
                    _ => {
                        let li = resolve_col_index(&cols[..right_start], rhs)?;
                        let ri = resolve_col_index(&cols[right_start..], lhs)? + right_start;
                        (li, ri)
                    }
                };
                on_pairs.push(pair);
            }

            let mut combined = Vec::new();
            for left_row in &rows {
                let mut matched = false;
                for right_row in &right_rows {
                    let mut ok = true;
                    for &(li, ri) in &on_pairs {
                        let lv = &left_row[li];
                        let rv = &right_row[ri - right_start];
                        if lv.is_null() || rv.is_null() || lv.cmp(rv) != Ordering::Equal {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        let mut row = left_row.clone();
                        row.extend(right_row.iter().cloned());
                        combined.push(row);
                        matched = true;
                    }
                }
                if !matched && join.kind == JoinKind::Left {
                    let mut row = left_row.clone();
                    row.extend(std::iter::repeat(OVal::Null).take(right_width));
                    combined.push(row);
                }
            }
            rows = combined;
        }

        let bound = rows
            .into_iter()
            .filter(|row| {
                query
                    .predicates
                    .iter()
                    .all(|p| eval_pred(p, &cols, row) == TriBool::True)
            })
            .collect::<Vec<_>>();
        rows = bound;

        let has_agg = match &query.projection {
            Projection::Items(items) => items
                .iter()
                .any(|item| matches!(item, SelectExpr::Agg { .. })),
            Projection::Star => false,
        };

        if !query.group_by.is_empty() || has_agg || !query.having.is_empty() {
            return self.eval_grouped(query, &cols, &rows);
        }

        let (out_names, projected, order_values) = self
            .eval_projection(query, &cols, &rows)?;
        let mut indices: Vec<usize> = (0..projected.len()).collect();
        if !query.order_by.is_empty() {
            indices.sort_by(|&a, &b| {
                for (pos, key) in query.order_by.iter().enumerate() {
                    let ord = order_values[a][pos].cmp(&order_values[b][pos]);
                    if ord != Ordering::Equal {
                        return if key.asc { ord } else { ord.reverse() };
                    }
                }
                Ordering::Equal
            });
        }
        let mut out_rows: Vec<Vec<OVal>> = indices
            .into_iter()
            .map(|i| projected[i].clone())
            .collect();
        if query.distinct {
            out_rows = dedup(out_rows);
        }
        let out_rows = offset_limit(out_rows, query.offset, query.limit);
        Ok(Ev {
            columns: out_names,
            rows: out_rows,
        })
    }

    fn eval_projection(
        &self,
        query: &Query,
        cols: &[ColMeta],
        rows: &[Vec<OVal>],
    ) -> Result<(Vec<String>, Vec<Vec<OVal>>, Vec<Vec<OVal>>), String> {
        match &query.projection {
            Projection::Star => {
                let out_names: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
                let projected = rows.to_vec();
                let mut order_values = Vec::with_capacity(rows.len());
                for row in rows {
                    order_values.push(order_keys_for_row(
                        &query.order_by,
                        &out_names,
                        row,
                        cols,
                        row,
                    )?);
                }
                Ok((out_names, projected, order_values))
            }
            Projection::Items(items) => {
                let mut out_names = Vec::with_capacity(items.len());
                for item in items {
                    out_names.push(match item {
                        SelectExpr::Col { col, alias } => alias
                            .clone()
                            .unwrap_or_else(|| col_last_segment(col).to_string()),
                        SelectExpr::Scalar { alias, .. } => alias.clone(),
                        SelectExpr::Agg { alias, .. } => alias.clone(),
                    });
                }
                let mut projected = Vec::with_capacity(rows.len());
                let mut order_values = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut out_row = Vec::with_capacity(items.len());
                    for item in items {
                        match item {
                            SelectExpr::Col { col, .. } => {
                                let idx = resolve_col_index(cols, col)?;
                                out_row.push(row[idx].clone());
                            }
                            SelectExpr::Scalar { expr, .. } => {
                                out_row.push(eval_scalar(expr, cols, row)?);
                            }
                            SelectExpr::Agg { .. } => {
                                return Err("aggregate in non-grouped projection".to_string())
                            }
                        }
                    }
                    projected.push(out_row);
                    order_values.push(order_keys_for_row(
                        &query.order_by,
                        &out_names,
                        projected.last().unwrap(),
                        cols,
                        row,
                    )?);
                }
                Ok((out_names, projected, order_values))
            }
        }
    }

    fn eval_grouped(
        &self,
        query: &Query,
        cols: &[ColMeta],
        matched: &[Vec<OVal>],
    ) -> Result<Ev, String> {
        let items = match &query.projection {
            Projection::Items(items) => items,
            Projection::Star => {
                return Err("SELECT * not supported with grouping".to_string())
            }
        };
        let mut group_indices = Vec::new();
        for g in &query.group_by {
            group_indices.push(resolve_col_index(cols, g)?);
        }
        let mut groups: BTreeMap<Vec<OVal>, Vec<usize>> = BTreeMap::new();
        if group_indices.is_empty() {
            let all: Vec<usize> = (0..matched.len()).collect();
            groups.insert(Vec::new(), all);
        } else {
            for (idx, row) in matched.iter().enumerate() {
                let key: Vec<OVal> = group_indices.iter().map(|&i| row[i].clone()).collect();
                groups.entry(key).or_default().push(idx);
            }
        }

        let mut out_names = Vec::with_capacity(items.len());
        for item in items {
            out_names.push(match item {
                SelectExpr::Col { col, alias } => alias
                    .clone()
                    .unwrap_or_else(|| col_last_segment(col).to_string()),
                SelectExpr::Scalar { alias, .. } => alias.clone(),
                SelectExpr::Agg { alias, .. } => alias.clone(),
            });
        }

        let mut out_rows = Vec::with_capacity(groups.len());
        for row_indices in groups.values() {
            if !having_matches(&query.having, cols, matched, row_indices, &group_indices)? {
                continue;
            }
            let mut out_row = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    SelectExpr::Col { col, .. } => {
                        let idx = resolve_col_index(cols, col)?;
                        if !group_indices.contains(&idx) {
                            return Err(format!("column {col} not in GROUP BY"));
                        }
                        out_row.push(match row_indices.first() {
                            Some(&r) => matched[r][idx].clone(),
                            None => OVal::Null,
                        });
                    }
                    SelectExpr::Agg { kind, .. } => {
                        out_row.push(eval_aggregate(kind, cols, matched, row_indices)?);
                    }
                    SelectExpr::Scalar { expr, .. } => {
                        let row = row_indices
                            .first()
                            .map(|&r| matched[r].as_slice())
                            .unwrap_or(&[]);
                        out_row.push(eval_scalar(expr, cols, row)?);
                    }
                }
            }
            out_rows.push(out_row);
        }

        if query.distinct {
            out_rows = dedup(out_rows);
        }
        if !query.order_by.is_empty() {
            let mut specs = Vec::new();
            for key in &query.order_by {
                let idx = match &key.by {
                    OrderBy::Output(name) => out_names
                        .iter()
                        .position(|n| n == name)
                        .ok_or_else(|| format!("ORDER BY output not found: {name}"))?,
                    OrderBy::Ordinal(n) => {
                        if *n == 0 || *n > out_names.len() {
                            return Err(format!("ORDER BY ordinal out of range: {n}"));
                        }
                        *n - 1
                    }
                    OrderBy::Source(col) => {
                        let source_idx = resolve_col_index(cols, col)?;
                        items
                            .iter()
                            .position(|item| match item {
                                SelectExpr::Col { col, .. } => resolve_col_index(cols, col)
                                    .map(|i| i == source_idx)
                                    .unwrap_or(false),
                                _ => false,
                            })
                            .ok_or_else(|| format!("ORDER BY source not projected: {col}"))?
                    }
                };
                specs.push((idx, key.asc));
            }
            out_rows.sort_by(|a, b| {
                for &(idx, asc) in &specs {
                    let ord = a[idx].cmp(&b[idx]);
                    if ord != Ordering::Equal {
                        return if asc { ord } else { ord.reverse() };
                    }
                }
                Ordering::Equal
            });
        }
        let out_rows = offset_limit(out_rows, query.offset, query.limit);
        Ok(Ev {
            columns: out_names,
            rows: out_rows,
        })
    }
}

fn resolve_col_index(cols: &[ColMeta], name: &str) -> Result<usize, String> {
    if let Some((q, c)) = name.split_once('.') {
        let mut found = None;
        for (idx, col) in cols.iter().enumerate() {
            if col.qualifier == q && col.name == c {
                if found.is_some() {
                    return Err(format!("ambiguous column {name}"));
                }
                found = Some(idx);
            }
        }
        found.ok_or_else(|| format!("column not found: {name}"))
    } else {
        let mut found = None;
        for (idx, col) in cols.iter().enumerate() {
            if col.name == name {
                if found.is_some() {
                    return Err(format!("ambiguous column {name}"));
                }
                found = Some(idx);
            }
        }
        found.ok_or_else(|| format!("column not found: {name}"))
    }
}

fn col_last_segment(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

fn order_keys_for_row(
    order_by: &[OrderKey],
    out_names: &[String],
    projected: &[OVal],
    cols: &[ColMeta],
    source_row: &[OVal],
) -> Result<Vec<OVal>, String> {
    let mut values = Vec::with_capacity(order_by.len());
    for key in order_by {
        let val = match &key.by {
            OrderBy::Output(name) => {
                if let Some(idx) = out_names.iter().position(|n| n == name) {
                    projected[idx].clone()
                } else {
                    // The engine falls back to source columns when an ORDER BY
                    // name does not match a projection alias.
                    let idx = resolve_col_index(cols, name)?;
                    source_row[idx].clone()
                }
            }
            OrderBy::Ordinal(n) => {
                if *n == 0 || *n > projected.len() {
                    return Err(format!("ORDER BY ordinal out of range: {n}"));
                }
                projected[*n - 1].clone()
            }
            OrderBy::Source(name) => {
                let idx = resolve_col_index(cols, name)?;
                source_row[idx].clone()
            }
        };
        values.push(val);
    }
    Ok(values)
}

fn dedup(rows: Vec<Vec<OVal>>) -> Vec<Vec<OVal>> {
    let mut seen: BTreeSet<Vec<OVal>> = BTreeSet::new();
    rows.into_iter().filter(|r| seen.insert(r.clone())).collect()
}

fn offset_limit(
    mut rows: Vec<Vec<OVal>>,
    offset: Option<usize>,
    limit: Option<usize>,
) -> Vec<Vec<OVal>> {
    if let Some(off) = offset {
        if off >= rows.len() {
            rows.clear();
        } else if off > 0 {
            rows.drain(..off);
        }
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
    rows
}

fn eval_pred(pred: &Pred, cols: &[ColMeta], row: &[OVal]) -> TriBool {
    match pred {
        Pred::And(subs) => subs
            .iter()
            .fold(TriBool::True, |acc, p| acc.and(eval_pred(p, cols, row))),
        Pred::Or(subs) => subs
            .iter()
            .fold(TriBool::False, |acc, p| acc.or(eval_pred(p, cols, row))),
        Pred::Not(inner) => eval_pred(inner, cols, row).not(),
        Pred::IsNull { col, negated } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            let is_null = row[idx].is_null();
            TriBool::from_bool(if *negated { !is_null } else { is_null })
        }
        Pred::IsBool {
            col,
            value,
            negated,
        } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            let matched = matches!(&row[idx], OVal::Bool(b) if *b == *value);
            TriBool::from_bool(if *negated { !matched } else { matched })
        }
        Pred::Cmp { col, op, val } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            let cell = &row[idx];
            if cell.is_null() || val.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(op.matches(cell.cmp(val)))
            }
        }
        Pred::CmpCol { left, op, right } => {
            let (Ok(li), Ok(ri)) = (resolve_col_index(cols, left), resolve_col_index(cols, right))
            else {
                return TriBool::Unknown;
            };
            if row[li].is_null() || row[ri].is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(op.matches(row[li].cmp(&row[ri])))
            }
        }
        Pred::Like {
            col,
            pattern,
            case_insensitive,
            negated,
        } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            if let OVal::Text(text) = &row[idx] {
                let ok = like_match(text, pattern, *case_insensitive);
                TriBool::from_bool(if *negated { !ok } else { ok })
            } else {
                TriBool::Unknown
            }
        }
        Pred::InList {
            col,
            negated,
            values,
        } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            let cell = &row[idx];
            if cell.is_null() {
                return TriBool::Unknown;
            }
            let has_null = values.iter().any(OVal::is_null);
            let found = values
                .iter()
                .any(|v| !v.is_null() && cell.cmp(v) == Ordering::Equal);
            if found {
                TriBool::from_bool(!*negated)
            } else if has_null {
                TriBool::Unknown
            } else {
                TriBool::from_bool(*negated)
            }
        }
        Pred::Between {
            col,
            negated,
            low,
            high,
        } => {
            let Ok(idx) = resolve_col_index(cols, col) else {
                return TriBool::Unknown;
            };
            let cell = &row[idx];
            let ge = if cell.is_null() || low.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(cell.cmp(low) != Ordering::Less)
            };
            let le = if cell.is_null() || high.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(cell.cmp(high) != Ordering::Greater)
            };
            let in_range = ge.and(le);
            if *negated {
                in_range.not()
            } else {
                in_range
            }
        }
        Pred::ScalarCmp { expr, op, val } => {
            let Ok(value) = eval_scalar(expr, cols, row) else {
                return TriBool::Unknown;
            };
            if value.is_null() || val.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(op.matches(value.cmp(val)))
            }
        }
    }
}

#[derive(Clone, Debug)]
enum LikeToken {
    AnySeq,
    AnyChar,
    Literal(char),
}

fn like_tokens(pattern: &str) -> Vec<LikeToken> {
    let mut chars = pattern.chars();
    let mut tokens = Vec::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => match chars.next() {
                Some(next) => tokens.push(LikeToken::Literal(next)),
                None => tokens.push(LikeToken::Literal('\\')),
            },
            '%' => tokens.push(LikeToken::AnySeq),
            '_' => tokens.push(LikeToken::AnyChar),
            other => tokens.push(LikeToken::Literal(other)),
        }
    }
    tokens
}

fn like_chars_eq(a: char, b: char, case_insensitive: bool) -> bool {
    if !case_insensitive {
        return a == b;
    }
    a.to_lowercase().eq(b.to_lowercase())
}

fn like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let tokens = like_tokens(pattern);
    let chars: Vec<char> = text.chars().collect();
    // Dynamic-programming glob matcher, independent from the engine's backtracker.
    let mut dp = vec![vec![false; chars.len() + 1]; tokens.len() + 1];
    dp[0][0] = true;
    for i in 1..=tokens.len() {
        if matches!(tokens[i - 1], LikeToken::AnySeq) {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=tokens.len() {
        for j in 1..=chars.len() {
            dp[i][j] = match tokens[i - 1] {
                LikeToken::AnySeq => dp[i - 1][j] || dp[i][j - 1],
                LikeToken::AnyChar => dp[i - 1][j - 1],
                LikeToken::Literal(expected) => {
                    dp[i - 1][j - 1]
                        && like_chars_eq(chars[j - 1], expected, case_insensitive)
                }
            };
        }
    }
    dp[tokens.len()][chars.len()]
}

fn expect_text(v: &OVal) -> Result<&str, String> {
    match v {
        OVal::Text(s) => Ok(s),
        other => Err(format!("expected text, got {other:?}")),
    }
}

fn expect_i64(v: &OVal) -> Result<i64, String> {
    match v {
        OVal::Int(n) => Ok(*n),
        other => Err(format!("expected int, got {other:?}")),
    }
}

fn eval_arg(arg: &Arg, cols: &[ColMeta], row: &[OVal]) -> Result<OVal, String> {
    match arg {
        Arg::Col(name) => {
            let idx = resolve_col_index(cols, name)?;
            row.get(idx)
                .cloned()
                .ok_or_else(|| format!("row too short for {name}"))
        }
        Arg::Lit(v) => Ok(v.clone()),
        Arg::Scalar(expr) => eval_scalar(expr, cols, row),
    }
}

fn eval_scalar(expr: &ScalarExpr, cols: &[ColMeta], row: &[OVal]) -> Result<OVal, String> {
    let mut values = Vec::with_capacity(expr.args.len());
    for arg in &expr.args {
        values.push(eval_arg(arg, cols, row)?);
    }
    match expr.func {
        ScalarFn::Lower | ScalarFn::Upper => match &values[0] {
            OVal::Null => Ok(OVal::Null),
            OVal::Text(s) => Ok(OVal::Text(if expr.func == ScalarFn::Lower {
                s.to_lowercase()
            } else {
                s.to_uppercase()
            })),
            other => Err(format!("non-text arg {:?}", other)),
        },
        ScalarFn::Length => match &values[0] {
            OVal::Null => Ok(OVal::Null),
            OVal::Text(s) => Ok(OVal::Int(s.chars().count() as i64)),
            other => Err(format!("non-text arg {:?}", other)),
        },
        ScalarFn::Abs => match &values[0] {
            OVal::Null => Ok(OVal::Null),
            OVal::Int(v) => Ok(OVal::Int(v.abs())),
            OVal::Float(v) => Ok(OVal::Float(v.abs())),
            other => Err(format!("non-numeric arg {:?}", other)),
        },
        ScalarFn::Round => {
            let digits = if values.len() == 2 {
                match &values[1] {
                    OVal::Null => return Ok(OVal::Null),
                    OVal::Int(v) => *v as i32,
                    other => return Err(format!("bad round digits {:?}", other)),
                }
            } else {
                0
            };
            match &values[0] {
                OVal::Null => Ok(OVal::Null),
                OVal::Int(v) => {
                    if digits >= 0 {
                        Ok(OVal::Int(*v))
                    } else {
                        let factor = 10f64.powi(-digits);
                        let rounded = ((*v as f64 / factor).round() * factor) as i64;
                        Ok(OVal::Int(rounded))
                    }
                }
                OVal::Float(v) => {
                    let factor = 10f64.powi(digits);
                    Ok(OVal::Float((v * factor).round() / factor))
                }
                other => Err(format!("bad round arg {:?}", other)),
            }
        }
        ScalarFn::Coalesce => Ok(values
            .into_iter()
            .find(|v| !v.is_null())
            .unwrap_or(OVal::Null)),
        ScalarFn::Concat => {
            let mut out = String::new();
            for v in values {
                match v {
                    OVal::Null => {}
                    OVal::Text(s) => out.push_str(&s),
                    other => return Err(format!("bad concat arg {:?}", other)),
                }
            }
            Ok(OVal::Text(out))
        }
        ScalarFn::Substr => {
            if values[0].is_null() || values[1].is_null() {
                return Ok(OVal::Null);
            }
            let text = expect_text(&values[0])?;
            let start = expect_i64(&values[1])?;
            let length = if values.len() == 3 {
                if values[2].is_null() {
                    return Ok(OVal::Null);
                }
                let n = expect_i64(&values[2])?;
                if n < 0 {
                    return Err("substr length must be non-negative".to_string());
                }
                Some(n as usize)
            } else {
                None
            };
            let start = if start <= 1 { 0 } else { (start - 1) as usize };
            let chars: Vec<char> = text.chars().collect();
            if start >= chars.len() {
                Ok(OVal::Text(String::new()))
            } else {
                let end = length
                    .map(|len| start.saturating_add(len).min(chars.len()))
                    .unwrap_or(chars.len());
                Ok(OVal::Text(chars[start..end].iter().collect()))
            }
        }
        ScalarFn::Trim | ScalarFn::Ltrim | ScalarFn::Rtrim => {
            if values[0].is_null() || (values.len() == 2 && values[1].is_null()) {
                return Ok(OVal::Null);
            }
            let text = expect_text(&values[0])?;
            let set: Option<Vec<char>> = if values.len() == 2 {
                Some(expect_text(&values[1])?.chars().collect())
            } else {
                None
            };
            let should_trim = |ch: char| match &set {
                Some(set) => set.contains(&ch),
                None => ch.is_whitespace(),
            };
            let mut chars: Vec<char> = text.chars().collect();
            if matches!(expr.func, ScalarFn::Trim | ScalarFn::Ltrim) {
                let start = chars
                    .iter()
                    .position(|c| !should_trim(*c))
                    .unwrap_or(chars.len());
                chars.drain(..start);
            }
            if matches!(expr.func, ScalarFn::Trim | ScalarFn::Rtrim) {
                while chars.last().is_some_and(|c| should_trim(*c)) {
                    chars.pop();
                }
            }
            Ok(OVal::Text(chars.into_iter().collect()))
        }
    }
}

fn eval_aggregate(
    kind: &AggKind,
    cols: &[ColMeta],
    rows: &[Vec<OVal>],
    indices: &[usize],
) -> Result<OVal, String> {
    match kind {
        AggKind::CountStar => Ok(OVal::Int(indices.len() as i64)),
        AggKind::Count(col) => {
            let idx = resolve_col_index(cols, col)?;
            Ok(OVal::Int(
                indices.iter().filter(|&&i| !rows[i][idx].is_null()).count() as i64,
            ))
        }
        AggKind::Sum(col) => {
            let idx = resolve_col_index(cols, col)?;
            let non_null: Vec<&OVal> = indices
                .iter()
                .map(|&i| &rows[i][idx])
                .filter(|v| !v.is_null())
                .collect();
            if non_null.is_empty() {
                Ok(OVal::Null)
            } else if non_null.iter().all(|v| matches!(v, OVal::Int(_))) {
                let mut sum = 0i64;
                for v in non_null {
                    if let OVal::Int(n) = v {
                        sum += *n;
                    }
                }
                Ok(OVal::Int(sum))
            } else {
                let mut sum = 0f64;
                for v in non_null {
                    match v {
                        OVal::Int(n) => sum += *n as f64,
                        OVal::Float(f) => sum += *f,
                        _ => return Err(format!("sum over non-numeric {:?}", v)),
                    }
                }
                Ok(OVal::Float(sum))
            }
        }
        AggKind::Min(col) | AggKind::Max(col) => {
            let idx = resolve_col_index(cols, col)?;
            let want_min = matches!(kind, AggKind::Min(_));
            let mut best: Option<OVal> = None;
            for &i in indices {
                let v = &rows[i][idx];
                if v.is_null() {
                    continue;
                }
                best = Some(match best {
                    None => v.clone(),
                    Some(cur) => {
                        let ord = v.cmp(&cur);
                        if (want_min && ord == Ordering::Less)
                            || (!want_min && ord == Ordering::Greater)
                        {
                            v.clone()
                        } else {
                            cur
                        }
                    }
                });
            }
            Ok(best.unwrap_or(OVal::Null))
        }
        AggKind::Avg(col) => {
            let idx = resolve_col_index(cols, col)?;
            let mut total = 0f64;
            let mut count = 0usize;
            for &i in indices {
                match &rows[i][idx] {
                    OVal::Null => {}
                    OVal::Int(n) => {
                        total += *n as f64;
                        count += 1;
                    }
                    OVal::Float(f) => {
                        total += *f;
                        count += 1;
                    }
                    other => return Err(format!("avg over non-numeric {:?}", other)),
                }
            }
            if count == 0 {
                Ok(OVal::Null)
            } else {
                Ok(OVal::Float(total / count as f64))
            }
        }
    }
}

fn having_matches(
    having: &[Having],
    cols: &[ColMeta],
    matched: &[Vec<OVal>],
    row_indices: &[usize],
    group_indices: &[usize],
) -> Result<bool, String> {
    for pred in having {
        match pred {
            Having::AggCmp { kind, op, val } => {
                let agg = eval_aggregate(kind, cols, matched, row_indices)?;
                if agg.is_null() || val.is_null() {
                    return Ok(false);
                }
                if !op.matches(agg.cmp(val)) {
                    return Ok(false);
                }
            }
            Having::AggIsNull { kind, negated } => {
                let agg = eval_aggregate(kind, cols, matched, row_indices)?;
                let is_null = agg.is_null();
                if *negated == is_null {
                    return Ok(false);
                }
            }
            Having::ColCmp { col, op, val } => {
                let idx = resolve_col_index(cols, col)?;
                if !group_indices.contains(&idx) {
                    return Err(format!("HAVING column {col} not grouped"));
                }
                let Some(&first) = row_indices.first() else {
                    return Ok(false);
                };
                let cell = &matched[first][idx];
                if cell.is_null() || val.is_null() {
                    return Ok(false);
                }
                if !op.matches(cell.cmp(val)) {
                    return Ok(false);
                }
            }
            Having::ColIsNull { col, negated } => {
                let idx = resolve_col_index(cols, col)?;
                if !group_indices.contains(&idx) {
                    return Err(format!("HAVING column {col} not grouped"));
                }
                let Some(&first) = row_indices.first() else {
                    return Ok(false);
                };
                let is_null = matched[first][idx].is_null();
                if *negated == is_null {
                    return Ok(false);
                }
            }
            Having::ColLike {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let idx = resolve_col_index(cols, col)?;
                if !group_indices.contains(&idx) {
                    return Err(format!("HAVING column {col} not grouped"));
                }
                let Some(&first) = row_indices.first() else {
                    return Ok(false);
                };
                let OVal::Text(text) = &matched[first][idx] else {
                    return Ok(false);
                };
                let ok = like_match(text, pattern, *case_insensitive);
                if *negated == ok {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

// ---------------------------------------------------------------------------
// Deterministic dataset generation
// ---------------------------------------------------------------------------

pub struct Dataset {
    pub users: Vec<Vec<OVal>>,
    pub orders: Vec<Vec<OVal>>,
    pub t1: Vec<Vec<OVal>>,
    pub t2: Vec<Vec<OVal>>,
}

pub const DATASET_SCHEMA_SQL: &str = "\
CREATE TABLE users (
    id INT PRIMARY KEY,
    name TEXT,
    dept TEXT,
    age INT,
    score FLOAT,
    active BOOL
);
CREATE TABLE orders (
    id INT PRIMARY KEY,
    user_id INT,
    amount INT,
    qty INT,
    status TEXT,
    created INT
);
CREATE TABLE t1 (id INT PRIMARY KEY, tag TEXT);
CREATE TABLE t2 (id INT PRIMARY KEY, tag TEXT);
";

pub fn generate_dataset(seed: u64, n_users: usize, n_orders: usize) -> Dataset {
    let mut rng = DeterministicRng::new(seed);
    let names = [
        "Alice", "alice", "ALICE", "Bob", "bobby", "Carol", "dave", "Émile", "a_b", "100%",
        "O'Brien", "Zed",
    ];
    let depts = ["eng", "sales", "ops"];
    let statuses = ["new", "paid", "done", "void"];
    let tags = ["a", "b", "c", "d"];

    let mut users = Vec::with_capacity(n_users);
    for i in 1..=n_users {
        let name = if rng.gen_bool(1, 7) {
            OVal::Null
        } else {
            OVal::Text(names[rng.gen_range(names.len() as u64) as usize].to_string())
        };
        let dept = if rng.gen_bool(1, 6) {
            OVal::Null
        } else {
            OVal::Text(depts[rng.gen_range(depts.len() as u64) as usize].to_string())
        };
        let age = if rng.gen_bool(1, 5) {
            OVal::Null
        } else {
            OVal::Int(18 + rng.gen_range(35) as i64)
        };
        let score = if rng.gen_bool(1, 5) {
            OVal::Null
        } else {
            OVal::Float((rng.gen_range(24) as i64 - 4) as f64 * 0.25)
        };
        let active = if rng.gen_bool(1, 5) {
            OVal::Null
        } else {
            OVal::Bool(rng.gen_bool(1, 2))
        };
        users.push(vec![
            OVal::Int(i as i64),
            name,
            dept,
            age,
            score,
            active,
        ]);
    }

    let mut orders = Vec::with_capacity(n_orders);
    for j in 0..n_orders {
        let id = 100 + j as i64;
        let user_id = if rng.gen_bool(1, 7) || n_users == 0 {
            OVal::Null
        } else {
            // Leave the final user (or a few) without orders often enough to
            // exercise LEFT JOIN null extension.
            let pool = if n_users > 1 { n_users - 1 } else { 1 };
            OVal::Int(1 + rng.gen_range(pool as u64) as i64)
        };
        let amount = if rng.gen_bool(1, 6) {
            OVal::Null
        } else {
            OVal::Int(rng.gen_range(120) as i64 - 20)
        };
        let qty = if rng.gen_bool(1, 6) {
            OVal::Null
        } else {
            OVal::Int(1 + rng.gen_range(5) as i64)
        };
        let status = if rng.gen_bool(1, 6) {
            OVal::Null
        } else {
            OVal::Text(statuses[rng.gen_range(statuses.len() as u64) as usize].to_string())
        };
        let created = OVal::Int(rng.gen_range(30) as i64);
        orders.push(vec![
            OVal::Int(id),
            user_id,
            amount,
            qty,
            status,
            created,
        ]);
    }

    let mut t1 = Vec::new();
    for id in 1..=12i64 {
        let tag = if rng.gen_bool(1, 5) {
            OVal::Null
        } else {
            OVal::Text(tags[rng.gen_range(tags.len() as u64) as usize].to_string())
        };
        t1.push(vec![OVal::Int(id), tag]);
    }
    let mut t2 = Vec::new();
    for id in 5..=16i64 {
        let tag = if rng.gen_bool(1, 5) {
            OVal::Null
        } else {
            OVal::Text(tags[rng.gen_range(tags.len() as u64) as usize].to_string())
        };
        t2.push(vec![OVal::Int(id), tag]);
    }

    Dataset {
        users,
        orders,
        t1,
        t2,
    }
}

pub fn rows_sql(table: &str, rows: &[Vec<OVal>]) -> String {
    let mut sql = String::new();
    for chunk in rows.chunks(8) {
        let rendered: Vec<String> = chunk
            .iter()
            .map(|row| {
                let vals: Vec<String> = row.iter().map(OVal::sql).collect();
                format!("({})", vals.join(", "))
            })
            .collect();
        sql.push_str(&format!(
            "INSERT INTO {table} VALUES {};\n",
            rendered.join(", ")
        ));
    }
    sql
}

pub fn dataset_insert_sql(ds: &Dataset) -> String {
    let mut sql = String::new();
    sql.push_str(&rows_sql("users", &ds.users));
    sql.push_str(&rows_sql("orders", &ds.orders));
    sql.push_str(&rows_sql("t1", &ds.t1));
    sql.push_str(&rows_sql("t2", &ds.t2));
    sql
}

pub fn oracle_db_from_dataset(ds: &Dataset) -> OracleDb {
    let mut db = OracleDb::new();
    db.create_table(
        "users",
        &[
            ("id", OType::Int),
            ("name", OType::Text),
            ("dept", OType::Text),
            ("age", OType::Int),
            ("score", OType::Float),
            ("active", OType::Bool),
        ],
    );
    db.create_table(
        "orders",
        &[
            ("id", OType::Int),
            ("user_id", OType::Int),
            ("amount", OType::Int),
            ("qty", OType::Int),
            ("status", OType::Text),
            ("created", OType::Int),
        ],
    );
    db.create_table("t1", &[("id", OType::Int), ("tag", OType::Text)]);
    db.create_table("t2", &[("id", OType::Int), ("tag", OType::Text)]);
    db.insert_rows("users", ds.users.clone());
    db.insert_rows("orders", ds.orders.clone());
    db.insert_rows("t1", ds.t1.clone());
    db.insert_rows("t2", ds.t2.clone());
    db
}

pub fn open_seeded_engine(
    env: &mut SimEnv,
    prefix: &str,
    ds: &Dataset,
) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, prefix).unwrap();
    engine.execute_sql(DATASET_SCHEMA_SQL).unwrap();
    engine.execute_sql(&dataset_insert_sql(ds)).unwrap();
    engine
}

pub fn engine_query(
    engine: &mut TableEngine<SimEnv>,
    query: &Query,
) -> Result<(Vec<String>, Vec<Vec<OVal>>), String> {
    let sql = query.sql();
    let results = engine
        .execute_sql(&sql)
        .map_err(|e| format!("engine error for `{sql}`: {e:?}"))?;
    if results.len() != 1 {
        return Err(format!("expected one result for `{sql}`"));
    }
    match &results[0] {
        QueryResult::Rows {
            columns, rows, ..
        } => Ok((
            columns.iter().map(|(name, _)| name.clone()).collect(),
            rows.iter()
                .map(|row| row.iter().map(OVal::from_value).collect())
                .collect(),
        )),
        other => Err(format!("expected rows for `{sql}`, got {other:?}")),
    }
}

fn cell_matches(actual: &OVal, expected: &OVal) -> bool {
    match (actual, expected) {
        (OVal::Float(a), OVal::Float(b)) => {
            let a = norm_float(*a);
            let b = norm_float(*b);
            (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
        }
        _ => actual == expected,
    }
}

fn rows_match(actual: &[Vec<OVal>], expected: &[Vec<OVal>]) -> bool {
    if actual.len() != expected.len() {
        return false;
    }
    actual.iter().zip(expected).all(|(a_row, e_row)| {
        a_row.len() == e_row.len()
            && a_row
                .iter()
                .zip(e_row)
                .all(|(a, e)| cell_matches(a, e))
    })
}

pub fn assert_query_matches(
    engine: &mut TableEngine<SimEnv>,
    oracle: &OracleDb,
    query: &Query,
    context: &str,
) {
    let sql = query.sql();
    let expected = oracle
        .eval(query)
        .unwrap_or_else(|e| panic!("oracle error for `{sql}` ({context}): {e}"));
    let (actual_cols, mut actual_rows) = engine_query(engine, query)
        .unwrap_or_else(|e| panic!("{e} ({context})"));
    assert_eq!(
        actual_cols, expected.columns,
        "column name mismatch for `{sql}` ({context})"
    );
    if query.order_by.is_empty() {
        actual_rows.sort();
        let mut expected_rows = expected.rows.clone();
        expected_rows.sort();
        assert!(
            rows_match(&actual_rows, &expected_rows),
            "row mismatch for `{sql}` ({context})\n actual: {actual_rows:?}\n expected: {expected_rows:?}"
        );
    } else {
        assert!(
            rows_match(&actual_rows, &expected.rows),
            "ordered row mismatch for `{sql}` ({context})\n actual: {actual_rows:?}\n expected: {:?}",
            expected.rows
        );
    }
}

pub fn assert_set_matches(
    engine: &mut TableEngine<SimEnv>,
    oracle: &OracleDb,
    set: &SetQuery,
    context: &str,
) {
    let sql = set.sql();
    let expected = oracle
        .eval_set(set)
        .unwrap_or_else(|e| panic!("oracle error for `{sql}` ({context}): {e}"));
    let results = engine
        .execute_sql(&sql)
        .unwrap_or_else(|e| panic!("engine error for `{sql}` ({context}): {e:?}"));
    let (actual_cols, mut actual_rows) = match &results[0] {
        QueryResult::Rows {
            columns, rows, ..
        } => (
            columns.iter().map(|(name, _)| name.clone()).collect::<Vec<_>>(),
            rows.iter()
                .map(|r| r.iter().map(OVal::from_value).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected rows for `{sql}` ({context}), got {other:?}"),
    };
    assert_eq!(
        actual_cols, expected.columns,
        "column name mismatch for set query `{sql}` ({context})"
    );
    if set.order_by.is_empty() {
        actual_rows.sort();
        let mut expected_rows = expected.rows.clone();
        expected_rows.sort();
        assert!(
            rows_match(&actual_rows, &expected_rows),
            "row mismatch for set query `{sql}` ({context})\n actual: {actual_rows:?}\n expected: {expected_rows:?}"
        );
    } else {
        assert!(
            rows_match(&actual_rows, &expected.rows),
            "ordered row mismatch for set query `{sql}` ({context})\n actual: {actual_rows:?}\n expected: {:?}",
            expected.rows
        );
    }
}

pub fn lossless_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}
