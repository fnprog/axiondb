//! Structured, machine-readable `EXPLAIN QUERY PLAN` data (EQP JSON v1).

use std::collections::BTreeMap;

use axion_json::JsonValue;

use crate::optimizer::OptimizationReport;

pub const EQP_JSON_VERSION: i64 = 1;

/// One source/operator estimate included in EQP plan-tree output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EqpSourceEstimate {
    pub role: String,
    pub table: String,
    pub alias: Option<String>,
    pub estimated_rows: Option<u64>,
}

/// Builds the deterministic EQP JSON document for an explained statement.
/// Object keys are emitted in sorted order by `JsonValue::write_json`.
pub fn eqp_json(
    operation: &str,
    plan: &str,
    table: Option<&str>,
    alias: Option<&str>,
    estimated_rows: Option<u64>,
    report: Option<&OptimizationReport>,
) -> String {
    eqp_json_with_plan(
        operation,
        plan,
        table,
        alias,
        estimated_rows,
        report,
        &[],
    )
}

/// Builds EQP JSON including a `plan_tree` with per-source row estimates.
pub fn eqp_json_with_plan(
    operation: &str,
    plan: &str,
    table: Option<&str>,
    alias: Option<&str>,
    estimated_rows: Option<u64>,
    report: Option<&OptimizationReport>,
    sources: &[EqpSourceEstimate],
) -> String {
    let mut root = BTreeMap::new();
    root.insert("version".to_string(), JsonValue::Int(EQP_JSON_VERSION));
    root.insert("operation".to_string(), JsonValue::from(operation));
    root.insert("node".to_string(), JsonValue::from(plan));
    let mut plan_obj = BTreeMap::new();
    plan_obj.insert("type".to_string(), JsonValue::from(plan));
    if let Some(table) = table {
        plan_obj.insert("table".to_string(), JsonValue::from(table));
    }
    if let Some(alias) = alias {
        plan_obj.insert("alias".to_string(), JsonValue::from(alias));
    }
    if let Some(rows) = estimated_rows {
        plan_obj.insert("estimated_rows".to_string(), JsonValue::Uint(rows));
    }
    root.insert("plan".to_string(), JsonValue::Object(plan_obj));
    let mut tree = Vec::with_capacity(sources.len() + 1);
    let mut root_node = BTreeMap::new();
    root_node.insert("node".to_string(), JsonValue::from(plan));
    root_node.insert("role".to_string(), JsonValue::from("plan"));
    if let Some(table) = table {
        root_node.insert("table".to_string(), JsonValue::from(table));
    }
    if let Some(alias) = alias {
        root_node.insert("alias".to_string(), JsonValue::from(alias));
    }
    if let Some(rows) = estimated_rows {
        root_node.insert("estimated_rows".to_string(), JsonValue::Uint(rows));
    }
    tree.push(JsonValue::Object(root_node));
    for source in sources {
        let mut node = BTreeMap::new();
        node.insert("node".to_string(), JsonValue::from("scan"));
        node.insert("role".to_string(), JsonValue::from(source.role.as_str()));
        node.insert("table".to_string(), JsonValue::from(source.table.as_str()));
        if let Some(alias) = &source.alias {
            node.insert("alias".to_string(), JsonValue::from(alias.as_str()));
        }
        if let Some(rows) = source.estimated_rows {
            node.insert("estimated_rows".to_string(), JsonValue::Uint(rows));
        }
        tree.push(JsonValue::Object(node));
    }
    root.insert("plan_tree".to_string(), JsonValue::Array(tree));

    if let Some(report) = report {
        let mut opt = BTreeMap::new();
        opt.insert(
            "applied_rules".to_string(),
            JsonValue::Array(
                report
                    .applied_rules
                    .iter()
                    .map(|rule| JsonValue::from(rule.as_str()))
                    .collect(),
            ),
        );
        opt.insert(
            "simplified_predicates".to_string(),
            JsonValue::Uint(report.simplified_predicates as u64),
        );
        opt.insert(
            "pushed_predicates".to_string(),
            JsonValue::Uint(report.pushed_predicates as u64),
        );
        opt.insert(
            "residual_predicates".to_string(),
            JsonValue::Uint(report.residual_predicates as u64),
        );
        opt.insert("always_false".to_string(), JsonValue::Bool(report.always_false));
        if let Some(order) = &report.join_order {
            opt.insert(
                "join_order".to_string(),
                JsonValue::Array(
                    order
                        .iter()
                        .map(|id| JsonValue::Uint(*id as u64))
                        .collect(),
                ),
            );
        }
        let mut cols = BTreeMap::new();
        for (source, names) in &report.required_columns {
            cols.insert(
                source.clone(),
                JsonValue::Array(
                    names
                        .iter()
                        .map(|name| JsonValue::from(name.as_str()))
                        .collect(),
                ),
            );
        }
        opt.insert("required_columns".to_string(), JsonValue::Object(cols));
        root.insert("optimization".to_string(), JsonValue::Object(opt));
    }
    JsonValue::Object(root).to_json_string()
}

/// Minimal structured view consumed by advisor/workload tracking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EqpSummary {
    pub operation: String,
    pub node: String,
    pub table: Option<String>,
    pub estimated_rows: Option<u64>,
    pub plan_tree_len: usize,
    pub required_columns: Vec<String>,
}

/// Parses the stable v1 EQP subset, failing closed on malformed documents.
pub fn parse_eqp_json(json: &str) -> Result<EqpSummary, String> {
    let value = axion_json::parse(json).map_err(|err| format!("invalid EQP JSON: {err}"))?;
    let obj = value
        .as_object()
        .ok_or_else(|| "EQP JSON root must be an object".to_string())?;
    let version = obj
        .get("version")
        .and_then(JsonValue::as_i64)
        .ok_or_else(|| "EQP JSON missing integer version".to_string())?;
    if version != EQP_JSON_VERSION {
        return Err(format!("unsupported EQP JSON version {version}"));
    }
    let operation = obj
        .get("operation")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| "EQP JSON missing operation".to_string())?
        .to_string();
    let node = obj
        .get("node")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| "EQP JSON missing node".to_string())?
        .to_string();
    let plan = obj
        .get("plan")
        .and_then(JsonValue::as_object)
        .ok_or_else(|| "EQP JSON missing plan object".to_string())?;
    let table = plan
        .get("table")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let estimated_rows = plan.get("estimated_rows").and_then(JsonValue::as_u64);
    let plan_tree_len = obj
        .get("plan_tree")
        .and_then(JsonValue::as_array)
        .map_or(0, <[JsonValue]>::len);
    let mut required_columns = Vec::new();
    if let Some(opt) = obj.get("optimization").and_then(JsonValue::as_object) {
        if let Some(map) = opt.get("required_columns").and_then(JsonValue::as_object) {
            for columns in map.values() {
                if let Some(list) = columns.as_array() {
                    for col in list {
                        if let Some(name) = col.as_str() {
                            if !required_columns.iter().any(|c| c == name) {
                                required_columns.push(name.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    required_columns.sort();
    Ok(EqpSummary {
        operation,
        node,
        table,
        estimated_rows,
        plan_tree_len,
        required_columns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eqp_json_roundtrips_summary() {
        let report = OptimizationReport {
            applied_rules: vec!["constant_folding".to_string()],
            simplified_predicates: 1,
            pushed_predicates: 1,
            residual_predicates: 0,
            always_false: false,
            join_order: Some(vec![0, 1]),
            required_columns: BTreeMap::from([(
                "t".to_string(),
                vec!["id".to_string(), "name".to_string()],
            )]),
        };
        let json = eqp_json("select", "IndexScan", Some("t"), None, Some(42), Some(&report));
        assert!(json.contains("\"version\":1"));
        let summary = parse_eqp_json(&json).unwrap();
        assert_eq!(summary.operation, "select");
        assert_eq!(summary.node, "IndexScan");
        assert_eq!(summary.table.as_deref(), Some("t"));
        assert_eq!(summary.required_columns, vec!["id".to_string(), "name".to_string()]);
        assert!(parse_eqp_json("{\"version\":2,\"operation\":\"select\",\"node\":\"x\",\"plan\":{}}").is_err());
        assert!(parse_eqp_json("not json").is_err());
    }
}
