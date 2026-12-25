//! Deterministic, dependency-free rule optimizer for SQL queries.
//!
//! The optimizer uses a small Cascades-style memo: each group holds
//! equivalent logical plans for a single SELECT block, rules explore those
//! groups in a fixed order, and the cheapest plan in the root group wins.
//! All rewrites are semantics preserving for SQL three-valued logic.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::sql::{
    CmpOp, HavingPred, JoinType, KeyExpr, Predicate, Projection, ScalarArg, SelectItem,
    WindowFunc,
};
use crate::types::{cmp_value, ColumnType, TextCollation, Value};

/// Optimizer switches. All rules are enabled by default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizerConfig {
    pub predicate_simplification: bool,
    pub predicate_pushdown: bool,
    pub projection_pruning: bool,
    pub join_reordering: bool,
}

impl Default for OptimizerConfig {
    fn default() -> Self {
        Self::all()
    }
}

impl OptimizerConfig {
    pub fn all() -> Self {
        Self {
            predicate_simplification: true,
            predicate_pushdown: true,
            projection_pruning: true,
            join_reordering: true,
        }
    }

    pub fn disabled() -> Self {
        Self {
            predicate_simplification: false,
            predicate_pushdown: false,
            projection_pruning: false,
            join_reordering: false,
        }
    }
}

/// Deterministic summary of what the optimizer did to one SELECT block.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OptimizationReport {
    pub applied_rules: Vec<String>,
    pub simplified_predicates: usize,
    pub pushed_predicates: usize,
    pub residual_predicates: usize,
    pub always_false: bool,
    pub join_order: Option<Vec<usize>>,
    pub required_columns: BTreeMap<String, Vec<String>>,
}

impl OptimizationReport {
    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        parts.push(format!("rules={}", self.applied_rules.join(",")));
        parts.push(format!("pushed={}", self.pushed_predicates));
        parts.push(format!("residual={}", self.residual_predicates));
        if self.always_false {
            parts.push("empty=true".to_string());
        }
        if let Some(order) = &self.join_order {
            let order = order
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            parts.push(format!("join_order={order}"));
        }
        if !self.required_columns.is_empty() {
            let cols = self
                .required_columns
                .iter()
                .map(|(source, cols)| format!("{source}:{}", cols.join("+")))
                .collect::<Vec<_>>()
                .join(",");
            parts.push(format!("columns={cols}"));
        }
        parts.join("; ")
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SourceColumn {
    pub(crate) name: String,
    pub(crate) col_type: ColumnType,
    pub(crate) collation: TextCollation,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SourceNode {
    pub(crate) source_id: usize,
    pub(crate) table: String,
    pub(crate) alias: Option<String>,
    pub(crate) columns: Vec<SourceColumn>,
    pub(crate) rows: Option<u64>,
    pub(crate) pushed: Vec<Predicate>,
    pub(crate) required_columns: Option<BTreeSet<String>>,
}

impl SourceNode {
    pub(crate) fn qualifier(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }

    pub(crate) fn has_column(&self, name: &str) -> bool {
        self.columns.iter().any(|col| col.name == name)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JoinNode {
    pub(crate) source: SourceNode,
    pub(crate) join_type: JoinType,
    pub(crate) on: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlanShape {
    pub(crate) projection: Projection,
    pub(crate) group_by: Vec<KeyExpr>,
    pub(crate) having: Vec<HavingPred>,
    pub(crate) order_by: Vec<(KeyExpr, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SelectNode {
    pub(crate) base: SourceNode,
    pub(crate) joins: Vec<JoinNode>,
    pub(crate) filters: Vec<Predicate>,
    pub(crate) shape: PlanShape,
}

impl SelectNode {
    fn all_sources(&self) -> Vec<&SourceNode> {
        let mut out = Vec::with_capacity(1 + self.joins.len());
        out.push(&self.base);
        for join in &self.joins {
            out.push(&join.source);
        }
        out
    }

    fn find_source_mut(&mut self, id: usize) -> Option<&mut SourceNode> {
        if self.base.source_id == id {
            Some(&mut self.base)
        } else {
            self.joins
                .iter_mut()
                .find(|join| join.source.source_id == id)
                .map(|join| &mut join.source)
        }
    }

    fn nullable_sources(&self) -> BTreeSet<usize> {
        self.joins
            .iter()
            .filter(|join| join.join_type == JoinType::Left)
            .map(|join| join.source.source_id)
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LogicalPlan {
    Select(Box<SelectNode>),
}

impl LogicalPlan {
    fn select(&self) -> &SelectNode {
        match self {
            LogicalPlan::Select(node) => node,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct GroupId(pub(crate) usize);

#[derive(Debug, Clone)]
pub(crate) struct Group {
    pub(crate) expressions: Vec<LogicalPlan>,
}

/// Cascades-style memo holding equivalent plans per group.
#[derive(Debug, Default)]
pub(crate) struct Memo {
    groups: BTreeMap<GroupId, Group>,
    root: Option<GroupId>,
    next_id: usize,
}

impl Memo {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn insert_root(&mut self, plan: LogicalPlan) -> GroupId {
        let id = GroupId(self.next_id);
        self.next_id += 1;
        self.groups.insert(
            id,
            Group {
                expressions: vec![plan],
            },
        );
        self.root = Some(id);
        id
    }

    /// Inserts a plan into a group if it is not already present.
    pub(crate) fn add_expression(&mut self, group: GroupId, plan: LogicalPlan) -> bool {
        let Some(group) = self.groups.get_mut(&group) else {
            return false;
        };
        if group.expressions.iter().any(|existing| existing == &plan) {
            return false;
        }
        group.expressions.push(plan);
        true
    }

    pub(crate) fn group_ids(&self) -> Vec<GroupId> {
        self.groups.keys().copied().collect()
    }

    pub(crate) fn expressions(&self, group: GroupId) -> &[LogicalPlan] {
        self.groups
            .get(&group)
            .map(|group| group.expressions.as_slice())
            .unwrap_or(&[])
    }

    /// Picks the cheapest expression in the root group. Ties keep the earlier
    /// expression so rule/deterministic ordering is stable.
    pub(crate) fn best(&self, group: GroupId) -> Option<LogicalPlan> {
        let expressions = self.expressions(group);
        let mut best: Option<(&LogicalPlan, (u64, usize))> = None;
        for expr in expressions {
            let objective = plan_objective(expr);
            match best {
                Some((_, best_obj)) if best_obj <= objective => {}
                _ => best = Some((expr, objective)),
            }
        }
        best.map(|(expr, _)| expr.clone())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RuleContext {
    pub(crate) _config: OptimizerConfig,
}

pub(crate) trait Rule {
    fn name(&self) -> &'static str;
    fn apply(&self, plan: &LogicalPlan, ctx: &RuleContext) -> Vec<LogicalPlan>;
}

pub(crate) struct Optimizer {
    config: OptimizerConfig,
}

impl Optimizer {
    pub(crate) fn new(config: OptimizerConfig) -> Self {
        Self { config }
    }

    pub(crate) fn optimize(&self, initial: LogicalPlan) -> (LogicalPlan, OptimizationReport) {
        let ctx = RuleContext {
            _config: self.config.clone(),
        };
        let rules = self.active_rules();
        let original_predicate_terms = predicate_term_count(initial.select());
        let mut memo = Memo::new();
        let root = memo.insert_root(initial.clone());
        let mut applied_rules: Vec<&'static str> = Vec::new();
        let max_rounds = 8usize;
        let mut processed: BTreeMap<(usize, GroupId), usize> = BTreeMap::new();
        for _ in 0..max_rounds {
            let mut changed = false;
            for (rule_idx, rule) in rules.iter().enumerate() {
                let group_ids = memo.group_ids();
                for group in group_ids {
                    let expressions = memo.expressions(group).to_vec();
                    let start = processed
                        .get(&(rule_idx, group))
                        .copied()
                        .unwrap_or(0);
                    processed.insert((rule_idx, group), expressions.len());
                    for expr in expressions.into_iter().skip(start) {
                        for candidate in rule.apply(&expr, &ctx) {
                            if memo.add_expression(group, candidate) {
                                changed = true;
                                let name = rule.name();
                                if !applied_rules.contains(&name) {
                                    applied_rules.push(name);
                                }
                            }
                        }
                    }
                }
            }
            if !changed {
                break;
            }
        }
        let optimized_best = memo.best(root);
        let same_as_initial = optimized_best.as_ref().map_or(true, |best| best == &initial);
        let optimized = optimized_best.unwrap_or(initial);
        if same_as_initial {
            applied_rules.clear();
        }
        let report = build_report(
            optimized.select(),
            &applied_rules,
            original_predicate_terms,
        );
        (optimized, report)
    }

    fn active_rules(&self) -> Vec<Box<dyn Rule>> {
        let mut rules: Vec<Box<dyn Rule>> = Vec::new();
        if self.config.predicate_simplification {
            rules.push(Box::new(SimplifyPredicatesRule));
        }
        if self.config.predicate_pushdown {
            rules.push(Box::new(PredicatePushdownRule));
        }
        if self.config.projection_pruning {
            rules.push(Box::new(ProjectionPruningRule));
        }
        if self.config.join_reordering {
            rules.push(Box::new(JoinReorderingRule));
        }
        rules
    }
}

#[cfg(test)]
fn plan_signature(plan: &LogicalPlan) -> String {
    format!("{plan:?}")
}

fn plan_objective(plan: &LogicalPlan) -> (u64, usize) {
    let unpruned = plan
        .select()
        .all_sources()
        .iter()
        .filter(|source| source.required_columns.is_none())
        .count();
    (plan_cost(plan), unpruned)
}

fn plan_cost(plan: &LogicalPlan) -> u64 {
    let node = plan.select();
    let mut est = estimate_source_rows(&node.base);
    let mut cost = source_cost(&node.base, est);
    for join in &node.joins {
        let right = estimate_source_rows(&join.source);
        let join_rows = estimate_join_rows(est, right);
        // Weight the probe side slightly higher so equal-cardinality plans
        // deterministically keep the smaller intermediate on the left.
        cost = cost
            .saturating_add(((2.0 * est + right + join_rows).ceil().max(0.0)) as u64 * 10);
        est = join_rows;
        cost = cost.saturating_add(source_cost(&join.source, right));
    }
    cost.saturating_add((est * node.filters.len() as f64).ceil().max(0.0) as u64)
}

fn source_cost(source: &SourceNode, est: f64) -> u64 {
    let cols = source
        .required_columns
        .as_ref()
        .map(|cols| cols.len())
        .unwrap_or(source.columns.len())
        .max(1);
    let rows = est.ceil().max(0.0) as u64;
    rows.saturating_mul(cols as u64)
        .saturating_add(rows.saturating_mul(source.pushed.len() as u64))
}

pub(crate) fn estimate_source_rows(source: &SourceNode) -> f64 {
    let base = source.rows.unwrap_or(1000) as f64;
    let mut factor = 1.0f64;
    for predicate in &source.pushed {
        factor *= predicate_selectivity(predicate);
    }
    (base * factor).max(0.0)
}

fn estimate_join_rows(left: f64, right: f64) -> f64 {
    if left <= 0.0 || right <= 0.0 {
        0.0
    } else {
        (left * right) / left.max(right)
    }
}

fn predicate_selectivity(predicate: &Predicate) -> f64 {
    match predicate {
        Predicate::Const(Some(true)) => 1.0,
        Predicate::Const(Some(false)) | Predicate::Const(None) => 0.0,
        Predicate::Cmp { op, .. } | Predicate::ScalarCmp { op, .. } => match op {
            CmpOp::Eq => 0.1,
            CmpOp::Neq => 0.9,
            CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge => 0.33,
        },
        Predicate::CmpColumn { op, .. } => match op {
            CmpOp::Eq => 0.1,
            CmpOp::Neq => 0.9,
            _ => 0.33,
        },
        Predicate::IsNull { .. } => 0.05,
        Predicate::IsBool { .. } => 0.5,
        Predicate::Like { .. } => 0.25,
        Predicate::InList { values, .. } => {
            (values.len() as f64 * 0.1).min(0.5).max(0.01)
        }
        Predicate::Between { .. } => 0.1,
        Predicate::ExprBool { .. } => 0.5,
        Predicate::And(subs) => subs
            .iter()
            .map(predicate_selectivity)
            .product::<f64>()
            .max(0.0),
        Predicate::Or(subs) => {
            let none = subs
                .iter()
                .map(|sub| 1.0 - predicate_selectivity(sub))
                .product::<f64>();
            (1.0 - none).clamp(0.0, 1.0)
        }
        Predicate::Not(sub) => 1.0 - predicate_selectivity(sub),
        Predicate::InSubquery { .. } | Predicate::CmpSubquery { .. } | Predicate::Exists { .. } => {
            0.25
        }
    }
}

fn predicate_term_count(node: &SelectNode) -> usize {
    let mut count = node.filters.len();
    for join in &node.joins {
        count += join.source.pushed.len();
    }
    count += node.base.pushed.len();
    count
}

fn build_report(
    node: &SelectNode,
    applied_rules: &[&'static str],
    original_terms: usize,
) -> OptimizationReport {
    let mut pushed = 0usize;
    let mut required_columns = BTreeMap::new();
    for source in node.all_sources() {
        pushed += source.pushed.len();
        if let Some(cols) = &source.required_columns {
            let qualifier = source.qualifier();
            let key = if required_columns.contains_key(qualifier) {
                format!("{qualifier}#{}", source.source_id)
            } else {
                qualifier.to_string()
            };
            required_columns.insert(
                key,
                cols.iter().cloned().collect::<Vec<_>>(),
            );
        }
    }
    let residual = node.filters.len();
    let always_false = node
        .filters
        .iter()
        .any(|predicate| matches!(predicate, Predicate::Const(Some(false)) | Predicate::Const(None)));
    let current_terms = pushed + residual;
    let simplified = original_terms.saturating_sub(current_terms);
    let join_order = if node.joins.is_empty() {
        None
    } else {
        let mut order = Vec::with_capacity(1 + node.joins.len());
        order.push(node.base.source_id);
        for join in &node.joins {
            order.push(join.source.source_id);
        }
        Some(order)
    };
    OptimizationReport {
        applied_rules: applied_rules.iter().map(|rule| rule.to_string()).collect(),
        simplified_predicates: simplified,
        pushed_predicates: pushed,
        residual_predicates: residual,
        always_false,
        join_order,
        required_columns,
    }
}

// ---------------------------------------------------------------------------
// Predicate simplification
// ---------------------------------------------------------------------------

fn value_key(value: &Value) -> String {
    format!("{value:?}")
}

#[cfg(test)]
fn scalar_arg_key(arg: &ScalarArg) -> String {
    match arg {
        ScalarArg::Column(name) => format!("c:{name}"),
        ScalarArg::Literal(value) => format!("l:{}", value_key(value)),
        ScalarArg::Param(idx) => format!("p:{idx}"),
        ScalarArg::Scalar { func, args } => format!(
            "s:{:?}({})",
            func,
            args.iter().map(scalar_arg_key).collect::<Vec<_>>().join(",")
        ),
        ScalarArg::Binary { op, left, right } => format!(
            "b:{op:?}({},{})",
            scalar_arg_key(left),
            scalar_arg_key(right)
        ),
        ScalarArg::Neg(expr) => format!("neg({})", scalar_arg_key(expr)),
        ScalarArg::Cast { expr, target } => {
            format!("cast:{}:{}", scalar_arg_key(expr), target.to_tag())
        }
        ScalarArg::Collate { expr, collation } => {
            format!("collate:{collation:?}:{}", scalar_arg_key(expr))
        }
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => format!(
            "case({};{};{})",
            operand.as_ref().map_or_else(String::new, |e| scalar_arg_key(e)),
            whens
                .iter()
                .map(|(c, r)| format!("{}:{}", scalar_arg_key(c), scalar_arg_key(r)))
                .collect::<Vec<_>>()
                .join(","),
            else_expr
                .as_ref()
                .map_or_else(String::new, |e| scalar_arg_key(e))
        ),
        ScalarArg::Compare { left, op, right } => format!(
            "cmp:{}:{}:{}",
            scalar_arg_key(left),
            cmp_op_key(op),
            scalar_arg_key(right)
        ),
        ScalarArg::LogicalAnd(left, right) => {
            format!("and({},{})", scalar_arg_key(left), scalar_arg_key(right))
        }
        ScalarArg::LogicalOr(left, right) => {
            format!("or({},{})", scalar_arg_key(left), scalar_arg_key(right))
        }
        ScalarArg::LogicalNot(expr) => format!("not({})", scalar_arg_key(expr)),
        ScalarArg::IsNull { expr, negated } => {
            format!("isnull:{negated}:{}", scalar_arg_key(expr))
        }
        ScalarArg::IsBool {
            expr,
            value,
            negated,
        } => format!("isbool:{value}:{negated}:{}", scalar_arg_key(expr)),
        ScalarArg::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => format!(
            "like:{case_insensitive}:{negated}:{}:{}",
            scalar_arg_key(expr),
            scalar_arg_key(pattern)
        ),
        ScalarArg::InList {
            expr,
            values,
            negated,
        } => format!(
            "in:{negated}:{}:{}",
            scalar_arg_key(expr),
            values
                .iter()
                .map(scalar_arg_key)
                .collect::<Vec<_>>()
                .join(",")
        ),
        ScalarArg::Between {
            expr,
            low,
            high,
            negated,
        } => format!(
            "between:{negated}:{}:{}:{}",
            scalar_arg_key(expr),
            scalar_arg_key(low),
            scalar_arg_key(high)
        ),
        ScalarArg::Aggregate { func, args } => format!(
            "agg:{func:?}:{}",
            args.iter()
                .map(scalar_arg_key)
                .collect::<Vec<_>>()
                .join(",")
        ),
        ScalarArg::Subquery(stmt) => format!("subq:{stmt:?}"),
    }
}

#[cfg(test)]
fn cmp_op_key(op: &CmpOp) -> &'static str {
    match op {
        CmpOp::Eq => "=",
        CmpOp::Neq => "<>",
        CmpOp::Lt => "<",
        CmpOp::Le => "<=",
        CmpOp::Gt => ">",
        CmpOp::Ge => ">=",
    }
}

#[cfg(test)]
pub(crate) fn predicate_key(predicate: &Predicate) -> String {
    match predicate {
        Predicate::Const(value) => format!("const:{value:?}"),
        Predicate::Cmp { col, op, val } => {
            format!("cmp:{col}:{}:{}", cmp_op_key(op), value_key(val))
        }
        Predicate::CmpColumn { left, op, right } => {
            format!("cmpcol:{left}:{}:{right}", cmp_op_key(op))
        }
        Predicate::IsNull { col, negated } => format!("isnull:{col}:{negated}"),
        Predicate::IsBool {
            col,
            value,
            negated,
        } => format!("isbool:{col}:{value}:{negated}"),
        Predicate::Like {
            col,
            pattern,
            case_insensitive,
            negated,
        } => format!("like:{col}:{pattern}:{case_insensitive}:{negated}"),
        Predicate::ScalarCmp {
            func,
            args,
            op,
            val,
        } => format!(
            "scmp:{:?}:{}:{}:{}",
            func,
            args.iter().map(scalar_arg_key).collect::<Vec<_>>().join(","),
            cmp_op_key(op),
            value_key(val)
        ),
        Predicate::And(subs) => format!(
            "and({})",
            subs.iter().map(predicate_key).collect::<Vec<_>>().join("&")
        ),
        Predicate::Or(subs) => format!(
            "or({})",
            subs.iter().map(predicate_key).collect::<Vec<_>>().join("|")
        ),
        Predicate::Not(sub) => format!("not({})", predicate_key(sub)),
        Predicate::InList {
            col,
            negated,
            values,
        } => format!(
            "in:{col}:{negated}:{}",
            values.iter().map(value_key).collect::<Vec<_>>().join(",")
        ),
        Predicate::Between {
            col,
            negated,
            low,
            high,
        } => format!(
            "between:{col}:{negated}:{}:{}",
            value_key(low),
            value_key(high)
        ),
        Predicate::InSubquery { col, negated, stmt } => {
            format!("insub:{col}:{negated}:{stmt:?}")
        }
        Predicate::CmpSubquery { col, op, stmt } => {
            format!("cmpsub:{col}:{}:{stmt:?}", cmp_op_key(op))
        }
        Predicate::Exists { negated, stmt } => format!("exists:{negated}:{stmt:?}"),
        Predicate::ExprBool { expr } => format!("expr:{}", scalar_arg_key(expr)),
    }
}

fn op_holds(op: &CmpOp, ord: Ordering) -> bool {
    match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::Neq => ord != Ordering::Equal,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::Le => ord != Ordering::Greater,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::Ge => ord != Ordering::Less,
    }
}

fn dedup_predicates(preds: Vec<Predicate>) -> Vec<Predicate> {
    let mut out: Vec<Predicate> = Vec::with_capacity(preds.len());
    for pred in preds {
        if !out.iter().any(|existing| existing == &pred) {
            out.push(pred);
        }
    }
    out
}

/// Exact three-valued simplification for a predicate in any polarity.
fn simplify_predicate(predicate: &Predicate) -> Predicate {
    match predicate {
        Predicate::Const(_) => predicate.clone(),
        Predicate::Not(sub) => {
            let inner = simplify_predicate(sub);
            match inner {
                Predicate::Const(value) => Predicate::Const(value.map(|v| !v)),
                Predicate::Not(double) => simplify_predicate(&double),
                other => Predicate::Not(Box::new(other)),
            }
        }
        Predicate::And(subs) => {
            let mut terms = Vec::new();
            for sub in subs {
                let simplified = simplify_predicate(sub);
                match simplified {
                    Predicate::And(nested) => terms.extend(nested),
                    other => terms.push(other),
                }
            }
            fold_and(terms)
        }
        Predicate::Or(subs) => {
            let mut terms = Vec::new();
            for sub in subs {
                let simplified = simplify_predicate(sub);
                match simplified {
                    Predicate::Or(nested) => terms.extend(nested),
                    other => terms.push(other),
                }
            }
            fold_or(terms)
        }
        Predicate::Cmp { val, .. } if val.is_null() => Predicate::Const(None),
        Predicate::Between {
            col,
            negated,
            low,
            high,
        } => {
            if !low.is_null() && !high.is_null() && cmp_value(low, high) == Ordering::Equal {
                Predicate::Cmp {
                    col: col.clone(),
                    op: if *negated { CmpOp::Neq } else { CmpOp::Eq },
                    val: low.clone(),
                }
            } else {
                predicate.clone()
            }
        }
        Predicate::InList {
            col,
            negated,
            values,
        } => {
            let mut seen = BTreeSet::new();
            let mut unique = Vec::with_capacity(values.len());
            for value in values {
                if seen.insert(value_key(value)) {
                    unique.push(value.clone());
                }
            }
            if unique.len() == 1 {
                Predicate::Cmp {
                    col: col.clone(),
                    op: if *negated { CmpOp::Neq } else { CmpOp::Eq },
                    val: unique[0].clone(),
                }
            } else if unique.len() != values.len() {
                Predicate::InList {
                    col: col.clone(),
                    negated: *negated,
                    values: unique,
                }
            } else {
                predicate.clone()
            }
        }
        _ => predicate.clone(),
    }
}

fn fold_and(terms: Vec<Predicate>) -> Predicate {
    if terms
        .iter()
        .any(|term| matches!(term, Predicate::Const(Some(false))))
    {
        return Predicate::Const(Some(false));
    }
    let mut kept = Vec::new();
    for term in terms {
        if matches!(term, Predicate::Const(Some(true))) {
            continue;
        }
        kept.push(term);
    }
    let mut kept = dedup_predicates(kept);
    // Duplicate folding may have exposed true; keep exact ordering.
    if kept.is_empty() {
        Predicate::Const(Some(true))
    } else if kept.len() == 1 {
        kept.pop().unwrap()
    } else {
        Predicate::And(kept)
    }
}

fn fold_or(terms: Vec<Predicate>) -> Predicate {
    if terms
        .iter()
        .any(|term| matches!(term, Predicate::Const(Some(true))))
    {
        return Predicate::Const(Some(true));
    }
    let mut kept = Vec::new();
    for term in terms {
        if matches!(term, Predicate::Const(Some(false))) {
            continue;
        }
        kept.push(term);
    }
    let mut kept = dedup_predicates(kept);
    if kept.is_empty() {
        Predicate::Const(Some(false))
    } else if kept.len() == 1 {
        kept.pop().unwrap()
    } else {
        Predicate::Or(kept)
    }
}

/// Simplifies a top-level WHERE conjunction (positive filter context, where
/// UNKNOWN and FALSE both reject the row).
pub(crate) fn normalize_filter_predicates(predicates: &[Predicate]) -> Vec<Predicate> {
    if predicates.is_empty() {
        return Vec::new();
    }
    if predicates.len() == 1 {
        match &predicates[0] {
            Predicate::Cmp { val, .. } if !val.is_null() => return predicates.to_vec(),
            Predicate::CmpColumn { .. }
            | Predicate::IsNull { .. }
            | Predicate::IsBool { .. }
            | Predicate::Like { .. }
            | Predicate::ScalarCmp { .. }
            | Predicate::ExprBool { .. }
            | Predicate::InSubquery { .. }
            | Predicate::CmpSubquery { .. }
            | Predicate::Exists { .. } => return predicates.to_vec(),
            _ => {}
        }
    }
    let mut terms: Vec<Predicate> = Vec::new();
    for predicate in predicates {
        let simplified = simplify_predicate(predicate);
        match simplified {
            Predicate::And(subs) => {
                for sub in subs {
                    expand_top_level_term(sub, &mut terms);
                }
            }
            other => expand_top_level_term(other, &mut terms),
        }
    }
    // In filter context UNKNOWN and FALSE are equivalent.
    let mut filtered = Vec::new();
    for term in terms {
        match term {
            Predicate::Const(Some(true)) => {}
            Predicate::Const(Some(false)) | Predicate::Const(None) => {
                return vec![Predicate::Const(Some(false))];
            }
            Predicate::And(subs) => {
                for sub in subs {
                    if matches!(sub, Predicate::Const(Some(false)) | Predicate::Const(None)) {
                        return vec![Predicate::Const(Some(false))];
                    }
                    if !matches!(sub, Predicate::Const(Some(true))) {
                        filtered.push(sub);
                    }
                }
            }
            other => filtered.push(other),
        }
    }
    let mut terms = dedup_predicates(filtered);
    loop {
        if terms.iter().any(is_never_true) {
            return vec![Predicate::Const(Some(false))];
        }
        let mut changed = false;
        'outer: for i in 0..terms.len() {
            for j in (i + 1)..terms.len() {
                match combine_pair(&terms[i], &terms[j]) {
                    PairAction::None => {}
                    PairAction::Contradiction => {
                        return vec![Predicate::Const(Some(false))];
                    }
                    PairAction::DropFirst => {
                        terms.remove(i);
                        changed = true;
                        break 'outer;
                    }
                    PairAction::DropSecond => {
                        terms.remove(j);
                        changed = true;
                        break 'outer;
                    }
                    PairAction::ReplaceFirst(new_pred) => {
                        if new_pred == terms[i] {
                            continue;
                        }
                        terms[i] = new_pred;
                        changed = true;
                        break 'outer;
                    }
                    PairAction::ReplaceSecond(new_pred) => {
                        if new_pred == terms[j] {
                            continue;
                        }
                        terms[j] = new_pred;
                        changed = true;
                        break 'outer;
                    }
                    PairAction::ReplaceBoth(new_pred) => {
                        terms[i] = new_pred;
                        terms.remove(j);
                        changed = true;
                        break 'outer;
                    }
                }
            }
        }
        let deduped = dedup_predicates(std::mem::take(&mut terms));
        terms = deduped;
        if !changed {
            break;
        }
    }
    terms
}

fn expand_top_level_term(term: Predicate, out: &mut Vec<Predicate>) {
    match term {
        Predicate::Between {
            col,
            negated: false,
            low,
            high,
        } if !low.is_null() && !high.is_null() && cmp_value(&low, &high) != Ordering::Equal => {
            out.push(Predicate::Cmp {
                col: col.clone(),
                op: CmpOp::Ge,
                val: low,
            });
            out.push(Predicate::Cmp {
                col,
                op: CmpOp::Le,
                val: high,
            });
        }
        other => out.push(other),
    }
}

fn is_never_true(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Const(Some(true)) => false,
        Predicate::Const(Some(false)) | Predicate::Const(None) => true,
        Predicate::Not(sub) => is_always_true(sub),
        Predicate::And(subs) => subs.iter().any(is_never_true),
        Predicate::Or(subs) => subs.iter().all(is_never_true),
        Predicate::Cmp { val, .. } if val.is_null() => true,
        Predicate::InList {
            negated,
            values,
            ..
        } => {
            if *negated {
                values.iter().any(|value| value.is_null())
            } else {
                !values.iter().any(|value| !value.is_null())
            }
        }
        Predicate::Between {
            negated,
            low,
            high,
            ..
        } => {
            if *negated {
                low.is_null() && high.is_null()
            } else {
                low.is_null() || high.is_null() || cmp_value(low, high) == Ordering::Greater
            }
        }
        _ => false,
    }
}

fn is_always_true(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Const(Some(true)) => true,
        Predicate::Not(sub) => is_never_true(sub),
        Predicate::And(subs) => subs.iter().all(is_always_true),
        Predicate::Or(subs) => subs.iter().any(is_always_true),
        _ => false,
    }
}

enum PairAction {
    None,
    Contradiction,
    DropFirst,
    DropSecond,
    ReplaceFirst(Predicate),
    ReplaceSecond(Predicate),
    ReplaceBoth(Predicate),
}

fn nonnull_requirement(predicate: &Predicate) -> Option<&str> {
    match predicate {
        Predicate::Cmp { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => Some(col.as_str()),
        _ => None,
    }
}

fn combine_pair(first: &Predicate, second: &Predicate) -> PairAction {
    // IS NULL / IS NOT NULL interactions.
    match (first, second) {
        (
            Predicate::IsNull {
                col: c1,
                negated: n1,
            },
            Predicate::IsNull {
                col: c2,
                negated: n2,
            },
        ) if c1 == c2 => {
            if n1 == n2 {
                return PairAction::DropSecond;
            }
            return PairAction::Contradiction;
        }
        (Predicate::IsNull { col, negated }, other)
            if nonnull_requirement(other) == Some(col.as_str()) =>
        {
            return if *negated {
                PairAction::DropFirst
            } else {
                PairAction::Contradiction
            };
        }
        (other, Predicate::IsNull { col, negated })
            if nonnull_requirement(other) == Some(col.as_str()) =>
        {
            return if *negated {
                PairAction::DropSecond
            } else {
                PairAction::Contradiction
            };
        }
        _ => {}
    }

    // Boolean IS predicate interactions.
    if let (
        Predicate::IsBool {
            col: c1,
            value: v1,
            negated: n1,
        },
        Predicate::IsBool {
            col: c2,
            value: v2,
            negated: n2,
        },
    ) = (first, second)
    {
        if c1 == c2 {
            let allowed_a = bool_allowed(*v1, *n1);
            let allowed_b = bool_allowed(*v2, *n2);
            let inter: Vec<bool> = allowed_a
                .iter()
                .zip(allowed_b.iter())
                .map(|(a, b)| *a && *b)
                .collect();
            if !inter.iter().any(|v| *v) {
                return PairAction::Contradiction;
            }
            if inter == allowed_a {
                return PairAction::DropSecond;
            }
            if inter == allowed_b {
                return PairAction::DropFirst;
            }
        }
    }

    // Comparison range merging and contradictions.
    if let (
        Predicate::Cmp {
            col: c1,
            op: op1,
            val: v1,
        },
        Predicate::Cmp {
            col: c2,
            op: op2,
            val: v2,
        },
    ) = (first, second)
    {
        if c1 != c2 {
            return PairAction::None;
        }
        if v1.is_null() || v2.is_null() {
            return PairAction::Contradiction;
        }
        if matches!(op1, CmpOp::Eq) && matches!(op2, CmpOp::Eq) {
            return if cmp_value(v1, v2) == Ordering::Equal {
                PairAction::DropSecond
            } else {
                PairAction::Contradiction
            };
        }
        if matches!(op1, CmpOp::Eq) {
            return if op_holds(op2, cmp_value(v1, v2)) {
                PairAction::DropSecond
            } else {
                PairAction::Contradiction
            };
        }
        if matches!(op2, CmpOp::Eq) {
            return if op_holds(op1, cmp_value(v2, v1)) {
                PairAction::DropFirst
            } else {
                PairAction::Contradiction
            };
        }
        if matches!(op1, CmpOp::Neq) && matches!(op2, CmpOp::Neq) {
            return PairAction::None;
        }
        if matches!(op1, CmpOp::Neq) || matches!(op2, CmpOp::Neq) {
            let (neq_val, range_op, range_val) = if matches!(op1, CmpOp::Neq) {
                (v1, op2, v2)
            } else {
                (v2, op1, v1)
            };
            // A one-sided strict/non-strict bound implies != if the excluded
            // value lies outside the admitted range.
            let ord = cmp_value(neq_val, range_val);
            let excludes = match range_op {
                CmpOp::Gt => ord != Ordering::Greater,
                CmpOp::Ge => ord == Ordering::Less,
                CmpOp::Lt => ord != Ordering::Less,
                CmpOp::Le => ord == Ordering::Greater,
                _ => false,
            };
            if excludes {
                return if matches!(op1, CmpOp::Neq) {
                    PairAction::DropFirst
                } else {
                    PairAction::DropSecond
                };
            }
            return PairAction::None;
        }
        let lower1 = lower_bound(op1, v1);
        let lower2 = lower_bound(op2, v2);
        let upper1 = upper_bound(op1, v1);
        let upper2 = upper_bound(op2, v2);
        if lower1.is_some() && lower2.is_some() {
            let (a, b) = (lower1.unwrap(), lower2.unwrap());
            let (strong, weak) = match cmp_value(&a.0, &b.0) {
                Ordering::Greater => (a, b),
                Ordering::Less => (b, a),
                Ordering::Equal => {
                    if a.1 == b.1 {
                        (a, b)
                    } else if !a.1 {
                        (a, b)
                    } else {
                        (b, a)
                    }
                }
            };
            if cmp_value(&strong.0, &weak.0) == Ordering::Equal && strong.1 == weak.1 {
                return PairAction::DropSecond;
            }
            let strong_pred = Predicate::Cmp {
                col: c1.clone(),
                op: if strong.1 { CmpOp::Ge } else { CmpOp::Gt },
                val: strong.0,
            };
            return if strong_pred == *first {
                PairAction::DropSecond
            } else {
                PairAction::DropFirst
            };
        }
        if upper1.is_some() && upper2.is_some() {
            let (a, b) = (upper1.unwrap(), upper2.unwrap());
            let (strong, weak) = match cmp_value(&a.0, &b.0) {
                Ordering::Less => (a, b),
                Ordering::Greater => (b, a),
                Ordering::Equal => {
                    if a.1 == b.1 {
                        (a, b)
                    } else if !a.1 {
                        (a, b)
                    } else {
                        (b, a)
                    }
                }
            };
            if cmp_value(&strong.0, &weak.0) == Ordering::Equal && strong.1 == weak.1 {
                return PairAction::DropSecond;
            }
            let strong_pred = Predicate::Cmp {
                col: c1.clone(),
                op: if strong.1 { CmpOp::Le } else { CmpOp::Lt },
                val: strong.0,
            };
            return if strong_pred == *first {
                PairAction::DropSecond
            } else {
                PairAction::DropFirst
            };
        }
        // One lower and one upper bound.
        let (lower_val, lower_inc) = lower1.or(lower2).unwrap();
        let (upper_val, upper_inc) = upper1.or(upper2).unwrap();
        match cmp_value(&lower_val, &upper_val) {
            Ordering::Greater => return PairAction::Contradiction,
            Ordering::Equal => {
                if lower_inc && upper_inc {
                    return PairAction::ReplaceBoth(Predicate::Cmp {
                        col: c1.clone(),
                        op: CmpOp::Eq,
                        val: lower_val,
                    });
                }
                return PairAction::Contradiction;
            }
            Ordering::Less => {}
        }
    }

    // IN-list with an equality comparison on the same column.
    match (first, second) {
        (
            Predicate::Cmp {
                col: c1,
                op: op @ (CmpOp::Eq | CmpOp::Neq),
                val,
            },
            Predicate::InList {
                col: c2,
                negated,
                values,
            },
        )
        | (
            Predicate::InList {
                col: c2,
                negated,
                values,
            },
            Predicate::Cmp {
                col: c1,
                op: op @ (CmpOp::Eq | CmpOp::Neq),
                val,
            },
        ) if c1 == c2 => {
            let cmp_first = matches!(first, Predicate::Cmp { .. });
            let contains = values
                .iter()
                .any(|v| !v.is_null() && cmp_value(v, val) == Ordering::Equal);
            let has_null = values.iter().any(|v| v.is_null());
            let eq = matches!(op, CmpOp::Eq);
            if eq {
                if *negated {
                    if contains || has_null {
                        return PairAction::Contradiction;
                    }
                    // x = v implies x NOT IN values when v is absent.
                    return if cmp_first {
                        PairAction::DropSecond
                    } else {
                        PairAction::DropFirst
                    };
                }
                if contains {
                    return if cmp_first {
                        PairAction::DropSecond
                    } else {
                        PairAction::DropFirst
                    };
                }
                return PairAction::Contradiction;
            }
            // x <> v combined with x IN/NOT IN list.
            if !*negated {
                if contains {
                    // Remove v from IN list; still must match another value.
                    let remaining: Vec<Value> = values
                        .iter()
                        .filter(|x| x.is_null() || cmp_value(x, val) != Ordering::Equal)
                        .cloned()
                        .collect();
                    if remaining.is_empty() {
                        return PairAction::Contradiction;
                    }
                    let new_in = Predicate::InList {
                        col: c2.clone(),
                        negated: *negated,
                        values: remaining,
                    };
                    return if cmp_first {
                        PairAction::ReplaceSecond(new_in)
                    } else {
                        PairAction::ReplaceFirst(new_in)
                    };
                }
            }
        }
        _ => {}
    }

    PairAction::None
}

fn bool_allowed(value: bool, negated: bool) -> Vec<bool> {
    // States: NULL, TRUE, FALSE. IS predicate never returns UNKNOWN.
    [None, Some(true), Some(false)]
        .into_iter()
        .map(|state| {
            let matched = state == Some(value);
            if negated {
                !matched
            } else {
                matched
            }
        })
        .collect()
}

fn lower_bound(op: &CmpOp, value: &Value) -> Option<(Value, bool)> {
    match op {
        CmpOp::Gt => Some((value.clone(), false)),
        CmpOp::Ge => Some((value.clone(), true)),
        _ => None,
    }
}

fn upper_bound(op: &CmpOp, value: &Value) -> Option<(Value, bool)> {
    match op {
        CmpOp::Lt => Some((value.clone(), false)),
        CmpOp::Le => Some((value.clone(), true)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Rules
// ---------------------------------------------------------------------------

struct SimplifyPredicatesRule;

impl Rule for SimplifyPredicatesRule {
    fn name(&self) -> &'static str {
        "predicate_simplification"
    }

    fn apply(&self, plan: &LogicalPlan, _ctx: &RuleContext) -> Vec<LogicalPlan> {
        let original = plan.select();
        if original.filters.is_empty()
            && original.base.pushed.is_empty()
            && original
                .joins
                .iter()
                .all(|join| join.source.pushed.is_empty())
        {
            return Vec::new();
        }
        let filters = normalize_filter_predicates(&original.filters);
        let base_pushed = normalize_filter_predicates(&original.base.pushed);
        let join_pushed: Vec<Vec<Predicate>> = original
            .joins
            .iter()
            .map(|join| normalize_filter_predicates(&join.source.pushed))
            .collect();
        let changed = filters != original.filters
            || base_pushed != original.base.pushed
            || original.joins.iter().zip(&join_pushed).any(|(join, pushed)| {
                join.source.pushed != *pushed
            });
        if !changed {
            return Vec::new();
        }
        let mut candidate = original.clone();
        candidate.filters = filters;
        candidate.base.pushed = base_pushed;
        for (join, pushed) in candidate.joins.iter_mut().zip(join_pushed) {
            join.source.pushed = pushed;
        }
        vec![LogicalPlan::Select(Box::new(candidate))]
    }
}

fn resolve_column_source_ids(sources: &[&SourceNode], col: &str) -> Option<Vec<usize>> {
    let mut ids = Vec::new();
    if let Some((qualifier, column)) = col.split_once('.') {
        for source in sources {
            if source.qualifier() == qualifier && source.has_column(column) {
                ids.push(source.source_id);
            }
        }
    } else {
        for source in sources {
            if source.has_column(col) {
                ids.push(source.source_id);
            }
        }
    }
    if ids.is_empty() {
        None
    } else {
        Some(ids)
    }
}

fn collect_scalar_arg_columns(arg: &ScalarArg, out: &mut Vec<String>) {
    match arg {
        ScalarArg::Column(name) => out.push(name.clone()),
        ScalarArg::Literal(_) | ScalarArg::Param(_) => {}
        ScalarArg::Scalar { args, .. } => {
            for arg in args {
                collect_scalar_arg_columns(arg, out);
            }
        }
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            collect_scalar_arg_columns(left, out);
            collect_scalar_arg_columns(right, out);
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            collect_scalar_arg_columns(left, out);
            collect_scalar_arg_columns(right, out);
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => collect_scalar_arg_columns(expr, out),
        ScalarArg::Like { expr, pattern, .. } => {
            collect_scalar_arg_columns(expr, out);
            collect_scalar_arg_columns(pattern, out);
        }
        ScalarArg::InList { expr, values, .. } => {
            collect_scalar_arg_columns(expr, out);
            for value in values {
                collect_scalar_arg_columns(value, out);
            }
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            collect_scalar_arg_columns(expr, out);
            collect_scalar_arg_columns(low, out);
            collect_scalar_arg_columns(high, out);
        }
        ScalarArg::Aggregate { args, .. } => {
            for arg in args {
                collect_scalar_arg_columns(arg, out);
            }
        }
        ScalarArg::Subquery(_) => {}
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(expr) = operand {
                collect_scalar_arg_columns(expr, out);
            }
            for (cond, result) in whens {
                collect_scalar_arg_columns(cond, out);
                collect_scalar_arg_columns(result, out);
            }
            if let Some(expr) = else_expr {
                collect_scalar_arg_columns(expr, out);
            }
        }
    }
}

fn collect_window_columns(func: &WindowFunc, out: &mut Vec<String>) {
    match func {
        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::CountStar => {}
        WindowFunc::Count(arg)
        | WindowFunc::Sum(arg)
        | WindowFunc::Min(arg)
        | WindowFunc::Max(arg)
        | WindowFunc::Avg(arg) => out.push(arg.clone()),
    }
}

fn collect_key_columns(key: &KeyExpr, out: &mut Vec<String>) {
    match key {
        KeyExpr::Column(name) => out.push(name.clone()),
        KeyExpr::Scalar { args, .. } => {
            for arg in args {
                collect_scalar_arg_columns(arg, out);
            }
        }
        KeyExpr::Expr(expr) => collect_scalar_arg_columns(expr, out),
        KeyExpr::Ordinal(_) => {}
    }
}

fn collect_having_columns(having: &HavingPred, out: &mut Vec<String>) {
    match having {
        HavingPred::AggCmp { func, .. } | HavingPred::AggIsNull { func, .. } => {
            collect_window_columns(func, out);
        }
        HavingPred::Cmp { col, .. }
        | HavingPred::IsNull { col, .. }
        | HavingPred::Like { col, .. } => out.push(col.clone()),
        HavingPred::ExprBool { expr } => collect_scalar_arg_columns(expr, out),
    }
}

fn collect_shape_columns(shape: &PlanShape, out: &mut Vec<String>, all: &mut bool) {
    match &shape.projection {
        Projection::All => *all = true,
        Projection::Columns(names) => out.extend(names.iter().cloned()),
        Projection::Items(items) => {
            for item in items {
                match item {
                    SelectItem::Column { name, .. } => out.push(name.clone()),
                    SelectItem::Aggregate { func, .. } => {
                        collect_window_columns(func, out);
                    }
                    SelectItem::Scalar { args, .. } => {
                        for arg in args {
                            collect_scalar_arg_columns(arg, out);
                        }
                    }
                    SelectItem::Expr { expr, .. } => collect_scalar_arg_columns(expr, out),
                    SelectItem::Window { expr, .. } => {
                        collect_window_columns(&expr.func, out);
                        out.extend(expr.partition_by.iter().cloned());
                        for (col, _) in &expr.order_by {
                            out.push(col.clone());
                        }
                    }
                }
            }
        }
    }
    for key in &shape.group_by {
        collect_key_columns(key, out);
    }
    for having in &shape.having {
        collect_having_columns(having, out);
    }
    for (key, _) in &shape.order_by {
        collect_key_columns(key, out);
    }
}

fn collect_predicate_columns(predicate: &Predicate) -> Option<Vec<String>> {
    let mut out = Vec::new();
    if !predicate_columns_into(predicate, &mut out) {
        return None;
    }
    Some(out)
}

fn predicate_columns_into(predicate: &Predicate, out: &mut Vec<String>) -> bool {
    match predicate {
        Predicate::Const(_) => true,
        Predicate::Cmp { col, .. }
        | Predicate::IsNull { col, .. }
        | Predicate::IsBool { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => {
            out.push(col.clone());
            true
        }
        Predicate::CmpColumn { left, right, .. } => {
            out.push(left.clone());
            out.push(right.clone());
            true
        }
        Predicate::ScalarCmp { args, .. } => {
            for arg in args {
                collect_scalar_arg_columns(arg, out);
            }
            true
        }
        Predicate::ExprBool { expr } => {
            collect_scalar_arg_columns(expr, out);
            true
        }
        Predicate::And(subs) | Predicate::Or(subs) => {
            for sub in subs {
                if !predicate_columns_into(sub, out) {
                    return false;
                }
            }
            true
        }
        Predicate::Not(sub) => predicate_columns_into(sub, out),
        Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. } => false,
    }
}

fn predicate_single_source_id(
    predicate: &Predicate,
    sources: &[&SourceNode],
) -> Option<usize> {
    if !is_pushdown_safe(predicate) {
        return None;
    }
    let cols = collect_predicate_columns(predicate)?;
    if cols.is_empty() {
        return None;
    }
    let mut source_ids = BTreeSet::new();
    for col in cols {
        let ids = resolve_column_source_ids(sources, &col)?;
        if ids.len() != 1 {
            return None;
        }
        source_ids.insert(ids[0]);
    }
    if source_ids.len() == 1 {
        source_ids.into_iter().next()
    } else {
        None
    }
}

fn is_pushdown_safe(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Cmp { .. }
        | Predicate::CmpColumn { .. }
        | Predicate::IsNull { .. }
        | Predicate::IsBool { .. }
        | Predicate::Like { .. }
        | Predicate::InList { .. }
        | Predicate::Between { .. } => true,
        Predicate::Const(_) => false,
        Predicate::ScalarCmp { .. } => false,
        Predicate::ExprBool { .. } => false,
        Predicate::And(subs) | Predicate::Or(subs) => subs.iter().all(is_pushdown_safe),
        Predicate::Not(sub) => is_pushdown_safe(sub),
        Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. } => false,
    }
}

struct PredicatePushdownRule;

impl Rule for PredicatePushdownRule {
    fn name(&self) -> &'static str {
        "predicate_pushdown"
    }

    fn apply(&self, plan: &LogicalPlan, _ctx: &RuleContext) -> Vec<LogicalPlan> {
        let node = plan.select();
        if node.filters.is_empty() {
            return Vec::new();
        }
        let sources = node.all_sources();
        let source_refs: Vec<&SourceNode> = sources;
        let nullable = node.nullable_sources();
        let mut assignments: Vec<(usize, Option<usize>)> = Vec::new();
        let mut any_push = false;
        for (idx, predicate) in node.filters.iter().enumerate() {
            match predicate_single_source_id(predicate, &source_refs) {
                Some(source_id) => {
                    if !nullable.contains(&source_id) {
                        any_push = true;
                    }
                    assignments.push((idx, Some(source_id)));
                }
                None => assignments.push((idx, None)),
            }
        }
        if !any_push {
            return Vec::new();
        }
        let mut candidate = node.clone();
        let mut residual = Vec::new();
        for (idx, assignment) in assignments {
            let predicate = node.filters[idx].clone();
            if let Some(source_id) = assignment.filter(|id| !nullable.contains(id)) {
                if let Some(source) = candidate.find_source_mut(source_id) {
                    if !source.pushed.iter().any(|existing| existing == &predicate) {
                        source.pushed.push(predicate.clone());
                    }
                }
                // Predicate was removed from the post-join filter only for
                // non-nullable sources (inner joins and the preserved side).
            } else {
                residual.push(predicate);
            }
        }
        candidate.filters = residual;
        if candidate == *node {
            Vec::new()
        } else {
            vec![LogicalPlan::Select(Box::new(candidate))]
        }
    }
}

struct ProjectionPruningRule;

impl Rule for ProjectionPruningRule {
    fn name(&self) -> &'static str {
        "projection_pruning"
    }

    fn apply(&self, plan: &LogicalPlan, _ctx: &RuleContext) -> Vec<LogicalPlan> {
        let node = plan.select();
        let sources = node.all_sources();
        let mut all = false;
        let mut refs = Vec::new();
        collect_shape_columns(&node.shape, &mut refs, &mut all);
        for predicate in &node.filters {
            if let Some(cols) = collect_predicate_columns(predicate) {
                refs.extend(cols);
            } else {
                all = true;
            }
        }
        let join_on: Vec<(String, String)> = node
            .joins
            .iter()
            .flat_map(|join| join.on.iter().cloned())
            .collect();
        for (left, right) in join_on {
            refs.push(left);
            refs.push(right);
        }
        let pushed_preds: Vec<Predicate> = sources
            .iter()
            .flat_map(|source| source.pushed.iter().cloned())
            .collect();
        for predicate in &pushed_preds {
            if let Some(cols) = collect_predicate_columns(predicate) {
                refs.extend(cols);
            } else {
                all = true;
            }
        }

        let mut required: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
        for source in &sources {
            let mut cols = BTreeSet::new();
            if all {
                for col in &source.columns {
                    cols.insert(col.name.clone());
                }
            } else {
                required.insert(source.source_id, BTreeSet::new());
            }
            if all {
                required.insert(source.source_id, cols);
            }
        }
        if !all {
            for reference in refs {
                match resolve_column_source_ids(&sources, &reference) {
                    Some(ids) if !ids.is_empty() => {
                        let column_name = reference
                            .split_once('.')
                            .map(|(_, col)| col.to_string())
                            .unwrap_or(reference);
                        for id in ids {
                            if let Some(set) = required.get_mut(&id) {
                                set.insert(column_name.clone());
                            }
                        }
                    }
                    _ => {
                        // Alias / ordinal / unknown ref: be conservative.
                        for source in &sources {
                            if let Some(set) = required.get_mut(&source.source_id) {
                                for col in &source.columns {
                                    set.insert(col.name.clone());
                                }
                            }
                        }
                        break;
                    }
                }
            }
        }
        let mut changed_sources = Vec::new();
        for (source_id, cols) in required {
            let existing = if node.base.source_id == source_id {
                node.base.required_columns.as_ref()
            } else {
                node.joins
                    .iter()
                    .find(|join| join.source.source_id == source_id)
                    .and_then(|join| join.source.required_columns.as_ref())
            };
            if existing != Some(&cols) {
                changed_sources.push((source_id, cols));
            }
        }
        if changed_sources.is_empty() {
            return Vec::new();
        }
        let mut candidate = node.clone();
        for (source_id, cols) in changed_sources {
            if let Some(source) = candidate.find_source_mut(source_id) {
                source.required_columns = Some(cols);
            }
        }
        vec![LogicalPlan::Select(Box::new(candidate))]
    }
}

#[derive(Debug, Clone)]
struct JoinEdge {
    lhs: String,
    rhs: String,
    left_source: usize,
    right_source: usize,
    emitted: bool,
}

fn endpoint_source_id(
    sources: &[&SourceNode],
    endpoint: &str,
) -> Option<usize> {
    let ids = resolve_column_source_ids(sources, endpoint)?;
    if ids.len() == 1 {
        Some(ids[0])
    } else {
        None
    }
}

fn collect_join_edges(node: &SelectNode) -> Option<Vec<JoinEdge>> {
    let sources = node.all_sources();
    let mut edges = Vec::new();
    for join in &node.joins {
        for (lhs, rhs) in &join.on {
            let left_source = endpoint_source_id(&sources, lhs)?;
            let right_source = endpoint_source_id(&sources, rhs)?;
            if left_source == right_source {
                return None;
            }
            edges.push(JoinEdge {
                lhs: lhs.clone(),
                rhs: rhs.clone(),
                left_source,
                right_source,
                emitted: false,
            });
        }
    }
    Some(edges)
}

fn choose_join_order(node: &SelectNode, edges: &[JoinEdge]) -> Option<Vec<usize>> {
    let sources = node.all_sources();
    if sources.len() <= 1 {
        return None;
    }
    let mut rows = BTreeMap::new();
    for source in &sources {
        source.rows?;
        rows.insert(source.source_id, estimate_source_rows(source).max(1.0));
    }
    let mut adjacency: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for source in &sources {
        adjacency.insert(source.source_id, BTreeSet::new());
    }
    for edge in edges {
        adjacency
            .get_mut(&edge.left_source)?
            .insert(edge.right_source);
        adjacency
            .get_mut(&edge.right_source)?
            .insert(edge.left_source);
    }
    let mut best: Option<(f64, Vec<f64>, Vec<usize>)> = None;
    for source in &sources {
        let start = source.source_id;
        let mut order = vec![start];
        let mut selected = BTreeSet::new();
        selected.insert(start);
        let mut est = rows[&start].max(1.0);
        let mut cost = 0.0f64;
        while order.len() < sources.len() {
            let mut candidates = BTreeSet::new();
            for id in &selected {
                if let Some(neighbors) = adjacency.get(id) {
                    for neighbor in neighbors {
                        if !selected.contains(neighbor) {
                            candidates.insert(*neighbor);
                        }
                    }
                }
            }
            if candidates.is_empty() {
                break;
            }
            let next = candidates
                .into_iter()
                .min_by(|a, b| {
                    let ra = rows[a];
                    let rb = rows[b];
                    ra.total_cmp(&rb).then_with(|| a.cmp(b))
                })
                .unwrap();
            let next_rows = rows[&next].max(1.0);
            cost += est + next_rows;
            est = estimate_join_rows(est, next_rows);
            selected.insert(next);
            order.push(next);
        }
        if order.len() != sources.len() {
            continue;
        }
        let order_rows: Vec<f64> = order.iter().map(|id| rows[id]).collect();
        let better = match &best {
            None => true,
            Some((best_cost, best_rows, best_order)) => {
                match cost.total_cmp(best_cost) {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => {
                        let mut cmp = Ordering::Equal;
                        for (a, b) in order_rows.iter().zip(best_rows.iter()) {
                            cmp = a.total_cmp(b);
                            if cmp != Ordering::Equal {
                                break;
                            }
                        }
                        if cmp == Ordering::Equal {
                            order < *best_order
                        } else {
                            cmp == Ordering::Less
                        }
                    }
                }
            }
        };
        if better {
            best = Some((cost, order_rows, order));
        }
    }
    let (_, _, order) = best?;
    let original: Vec<usize> = sources.iter().map(|source| source.source_id).collect();
    if order == original {
        None
    } else {
        Some(order)
    }
}

fn rebuild_join_order(node: &SelectNode, order: &[usize], mut edges: Vec<JoinEdge>) -> Option<SelectNode> {
    let mut source_map: BTreeMap<usize, SourceNode> = BTreeMap::new();
    source_map.insert(node.base.source_id, node.base.clone());
    for join in &node.joins {
        source_map.insert(join.source.source_id, join.source.clone());
    }
    let first_id = *order.first()?;
    let first = source_map.remove(&first_id)?;
    let mut selected = BTreeSet::new();
    selected.insert(first_id);
    let mut joins = Vec::with_capacity(order.len().saturating_sub(1));
    for &source_id in order.iter().skip(1) {
        let mut on = Vec::new();
        for edge in edges.iter_mut() {
            if edge.emitted {
                continue;
            }
            let touches_new = edge.left_source == source_id || edge.right_source == source_id;
            let other = if edge.left_source == source_id {
                edge.right_source
            } else {
                edge.left_source
            };
            if touches_new && selected.contains(&other) {
                on.push((edge.lhs.clone(), edge.rhs.clone()));
                edge.emitted = true;
            }
        }
        if on.is_empty() {
            return None;
        }
        joins.push(JoinNode {
            source: source_map.remove(&source_id)?,
            join_type: JoinType::Inner,
            on,
        });
        selected.insert(source_id);
    }
    if edges.iter().any(|edge| !edge.emitted) {
        return None;
    }
    Some(SelectNode {
        base: first,
        joins,
        filters: node.filters.clone(),
        shape: node.shape.clone(),
    })
}

struct JoinReorderingRule;

impl Rule for JoinReorderingRule {
    fn name(&self) -> &'static str {
        "join_reordering"
    }

    fn apply(&self, plan: &LogicalPlan, _ctx: &RuleContext) -> Vec<LogicalPlan> {
        let node = plan.select();
        if node.joins.is_empty()
            || node
                .joins
                .iter()
                .any(|join| join.join_type != JoinType::Inner)
        {
            return Vec::new();
        }
        let edges = match collect_join_edges(node) {
            Some(edges) => edges,
            None => return Vec::new(),
        };
        let Some(order) = choose_join_order(node, &edges) else {
            return Vec::new();
        };
        match rebuild_join_order(node, &order, edges) {
            Some(rebuilt) => vec![LogicalPlan::Select(Box::new(rebuilt))],
            None => Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers used by the SQL executor
// ---------------------------------------------------------------------------

/// Simplifies a predicate list for execution and returns the normalized list.
pub(crate) fn simplify_filter_predicates(predicates: &[Predicate]) -> Vec<Predicate> {
    normalize_filter_predicates(predicates)
}

/// Builds a source node used by the executor's logical plan.
pub(crate) fn make_source_node(
    source_id: usize,
    table: String,
    alias: Option<String>,
    columns: Vec<(String, ColumnType, TextCollation)>,
    rows: Option<u64>,
) -> SourceNode {
    SourceNode {
        source_id,
        table,
        alias,
        columns: columns
            .into_iter()
            .map(|(name, col_type, collation)| SourceColumn {
                name,
                col_type,
                collation,
            })
            .collect(),
        rows,
        pushed: Vec::new(),
        required_columns: None,
    }
}

/// Runs the memo/rule optimizer over a prepared SELECT plan.
pub(crate) fn optimize_select_plan(
    base: SourceNode,
    joins: Vec<JoinNode>,
    filters: Vec<Predicate>,
    shape: PlanShape,
    config: OptimizerConfig,
) -> (LogicalPlan, OptimizationReport) {
    let plan = LogicalPlan::Select(Box::new(SelectNode {
        base,
        joins,
        filters,
        shape,
    }));
    Optimizer::new(config).optimize(plan)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmp(col: &str, op: CmpOp, val: Value) -> Predicate {
        Predicate::Cmp {
            col: col.to_string(),
            op,
            val,
        }
    }

    fn shape(columns: &[&str]) -> PlanShape {
        PlanShape {
            projection: Projection::Columns(
                columns.iter().map(|name| name.to_string()).collect(),
            ),
            group_by: Vec::new(),
            having: Vec::new(),
            order_by: Vec::new(),
        }
    }

    fn source(
        id: usize,
        table: &str,
        columns: &[(&str, ColumnType)],
        rows: u64,
    ) -> SourceNode {
        make_source_node(
            id,
            table.to_string(),
            None,
            columns
                .iter()
                .map(|(name, ty)| (name.to_string(), *ty, TextCollation::Binary))
                .collect(),
            Some(rows),
        )
    }

    #[test]
    fn predicate_normalization_folds_constants_duplicates_and_ranges() {
        let duplicate = normalize_filter_predicates(&[
            cmp("id", CmpOp::Eq, Value::Int(5)),
            cmp("id", CmpOp::Eq, Value::Int(5)),
        ]);
        assert_eq!(duplicate.len(), 1);
        assert_eq!(predicate_key(&duplicate[0]), predicate_key(&cmp("id", CmpOp::Eq, Value::Int(5))));

        let contradiction = normalize_filter_predicates(&[
            cmp("id", CmpOp::Eq, Value::Int(5)),
            cmp("id", CmpOp::Eq, Value::Int(6)),
        ]);
        assert_eq!(contradiction.len(), 1);
        assert!(matches!(contradiction[0], Predicate::Const(Some(false))));

        let tighter = normalize_filter_predicates(&[
            cmp("score", CmpOp::Ge, Value::Int(10)),
            cmp("score", CmpOp::Gt, Value::Int(10)),
        ]);
        assert_eq!(tighter.len(), 1);
        assert_eq!(
            predicate_key(&tighter[0]),
            predicate_key(&cmp("score", CmpOp::Gt, Value::Int(10)))
        );

        let point = normalize_filter_predicates(&[
            cmp("score", CmpOp::Ge, Value::Int(50)),
            cmp("score", CmpOp::Le, Value::Int(50)),
        ]);
        assert_eq!(point.len(), 1);
        assert_eq!(
            predicate_key(&point[0]),
            predicate_key(&cmp("score", CmpOp::Eq, Value::Int(50)))
        );

        let empty_range = normalize_filter_predicates(&[
            cmp("score", CmpOp::Gt, Value::Int(50)),
            cmp("score", CmpOp::Le, Value::Int(50)),
        ]);
        assert!(matches!(empty_range[0], Predicate::Const(Some(false))));

        let null_conflict = normalize_filter_predicates(&[
            Predicate::IsNull {
                col: "nickname".to_string(),
                negated: false,
            },
            cmp("nickname", CmpOp::Eq, Value::Int(1)),
        ]);
        assert!(matches!(null_conflict[0], Predicate::Const(Some(false))));

        let universe = normalize_filter_predicates(&[
            Predicate::Const(Some(true)),
            cmp("id", CmpOp::Eq, Value::Int(1)),
        ]);
        assert_eq!(universe.len(), 1);
        assert!(matches!(universe[0], Predicate::Cmp { .. }));

        let unknown = normalize_filter_predicates(&[Predicate::Const(None)]);
        assert!(matches!(unknown[0], Predicate::Const(Some(false))));

        let tautology_or = normalize_filter_predicates(&[Predicate::Or(vec![
            cmp("id", CmpOp::Eq, Value::Int(1)),
            cmp("id", CmpOp::Eq, Value::Int(1)),
        ])]);
        assert_eq!(tautology_or.len(), 1);
        assert!(matches!(tautology_or[0], Predicate::Cmp { .. }));

        let singleton_in = normalize_filter_predicates(&[Predicate::InList {
            col: "id".to_string(),
            negated: false,
            values: vec![Value::Int(5)],
        }]);
        assert_eq!(
            predicate_key(&singleton_in[0]),
            predicate_key(&cmp("id", CmpOp::Eq, Value::Int(5)))
        );

        let not_unknown = normalize_filter_predicates(&[Predicate::Not(Box::new(
            cmp("id", CmpOp::Eq, Value::Null),
        ))]);
        assert!(matches!(not_unknown[0], Predicate::Const(Some(false))));

        let never_in = normalize_filter_predicates(&[Predicate::InList {
            col: "id".to_string(),
            negated: true,
            values: vec![Value::Int(1), Value::Null],
        }]);
        assert!(matches!(never_in[0], Predicate::Const(Some(false))));
    }

    #[test]
    fn memo_rules_rewrite_pushdown_columns_and_join_order_deterministically() {
        let build = || {
            let base = source(
                0,
                "users",
                &[("id", ColumnType::Int), ("v", ColumnType::Int)],
                1000,
            );
            let joins = vec![
                JoinNode {
                    source: source(
                        1,
                        "orders",
                        &[("id", ColumnType::Int), ("aid", ColumnType::Int)],
                        10,
                    ),
                    join_type: JoinType::Inner,
                    on: vec![("users.id".to_string(), "orders.aid".to_string())],
                },
                JoinNode {
                    source: source(
                        2,
                        "items",
                        &[("id", ColumnType::Int), ("bid", ColumnType::Int)],
                        5,
                    ),
                    join_type: JoinType::Inner,
                    on: vec![("orders.id".to_string(), "items.bid".to_string())],
                },
            ];
            let filters = vec![
                cmp("v", CmpOp::Eq, Value::Int(7)),
                cmp("v", CmpOp::Eq, Value::Int(7)),
                cmp("orders.aid", CmpOp::Eq, Value::Int(1)),
                cmp("items.id", CmpOp::Gt, Value::Int(0)),
            ];
            (base, joins, filters)
        };

        let (base, joins, filters) = build();
        let (plan_a, report_a) = optimize_select_plan(
            base,
            joins,
            filters,
            shape(&["users.v"]),
            OptimizerConfig::all(),
        );
        let (base, joins, filters) = build();
        let (plan_b, report_b) = optimize_select_plan(
            base,
            joins,
            filters,
            shape(&["users.v"]),
            OptimizerConfig::all(),
        );
        assert_eq!(plan_signature(&plan_a), plan_signature(&plan_b));
        assert_eq!(report_a, report_b);
        assert!(report_a
            .applied_rules
            .contains(&"predicate_simplification".to_string()));
        assert!(report_a
            .applied_rules
            .contains(&"predicate_pushdown".to_string()));
        assert!(report_a
            .applied_rules
            .contains(&"projection_pruning".to_string()));
        assert!(report_a
            .applied_rules
            .contains(&"join_reordering".to_string()));
        assert_eq!(report_a.join_order, Some(vec![1, 2, 0]));
        assert!(report_a.pushed_predicates >= 3);
        assert!(report_a.required_columns.contains_key("users"));
        let user_cols = report_a.required_columns.get("users").unwrap();
        assert!(user_cols.contains(&"id".to_string()));
        assert!(user_cols.contains(&"v".to_string()));
        let node = plan_a.select();
        assert_eq!(node.base.source_id, 1);
        assert_eq!(
            node.joins
                .iter()
                .map(|join| join.source.source_id)
                .collect::<Vec<_>>(),
            vec![2, 0]
        );
        assert!(node.filters.is_empty());
    }

    #[test]
    fn left_join_nullable_filter_stays_residual_and_disabled_is_noop() {
        let base = source(
            0,
            "users",
            &[("id", ColumnType::Int), ("v", ColumnType::Int)],
            100,
        );
        let joins = vec![JoinNode {
            source: source(
                1,
                "orders",
                &[("id", ColumnType::Int), ("aid", ColumnType::Int)],
                10,
            ),
            join_type: JoinType::Left,
            on: vec![("users.id".to_string(), "orders.aid".to_string())],
        }];
        let filters = vec![
            Predicate::IsNull {
                col: "orders.id".to_string(),
                negated: false,
            },
            cmp("users.v", CmpOp::Eq, Value::Int(2)),
        ];
        let (plan, report) = optimize_select_plan(
            base.clone(),
            joins.clone(),
            filters.clone(),
            shape(&["users.id"]),
            OptimizerConfig::all(),
        );
        let node = plan.select();
        assert_eq!(node.filters.len(), 1);
        assert!(node.joins[0].source.pushed.is_empty());
        assert_eq!(node.base.pushed.len(), 1);
        assert!(report.join_order == Some(vec![0, 1]));

        let (disabled_plan, disabled_report) = optimize_select_plan(
            base,
            joins,
            filters,
            shape(&["users.id"]),
            OptimizerConfig::disabled(),
        );
        assert!(disabled_report.applied_rules.is_empty());
        assert_eq!(disabled_plan.select().filters.len(), 2);
        assert!(disabled_plan.select().base.pushed.is_empty());
        assert!(disabled_plan.select().joins[0].source.pushed.is_empty());
        assert!(disabled_plan.select().base.required_columns.is_none());
    }
}
