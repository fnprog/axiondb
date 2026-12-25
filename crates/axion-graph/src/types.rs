//! Property graph data model: typed ids, labels, properties, and filters.

use std::collections::BTreeMap;
use std::fmt;

use axion_schema::Value;

pub type GraphResult<T> = crate::error::GraphResult<T>;

/// Deterministic node/edge identifier: either a signed integer or a non-empty string.
///
/// Ordering is total and deterministic: all integer ids sort before string ids.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GraphId {
    Int(i64),
    Str(String),
}

impl GraphId {
    pub fn int(value: i64) -> Self {
        GraphId::Int(value)
    }

    pub fn str(value: impl Into<String>) -> Self {
        GraphId::Str(value.into())
    }

    pub fn is_valid(&self) -> bool {
        match self {
            GraphId::Int(_) => true,
            GraphId::Str(value) => !value.is_empty(),
        }
    }
}

impl fmt::Display for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GraphId::Int(value) => write!(f, "{value}"),
            GraphId::Str(value) => write!(f, "{value:?}"),
        }
    }
}

impl From<i64> for GraphId {
    fn from(value: i64) -> Self {
        GraphId::Int(value)
    }
}

impl From<i32> for GraphId {
    fn from(value: i32) -> Self {
        GraphId::Int(value as i64)
    }
}

impl From<&str> for GraphId {
    fn from(value: &str) -> Self {
        GraphId::Str(value.to_string())
    }
}

impl From<String> for GraphId {
    fn from(value: String) -> Self {
        GraphId::Str(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Direction {
    #[default]
    Out,
    In,
    Both,
}

/// Node with a type label and property map. Properties are sorted by key.
#[derive(Debug, Clone)]
pub struct Node {
    pub id: GraphId,
    pub label: String,
    pub properties: BTreeMap<String, Value>,
}

impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.label == other.label && props_eq(&self.properties, &other.properties)
    }
}

/// Directed edge with a type label, endpoints, and property map.
#[derive(Debug, Clone)]
pub struct Edge {
    pub id: GraphId,
    pub label: String,
    pub from: GraphId,
    pub to: GraphId,
    pub properties: BTreeMap<String, Value>,
}

impl PartialEq for Edge {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.label == other.label
            && self.from == other.from
            && self.to == other.to
            && props_eq(&self.properties, &other.properties)
    }
}

/// Strict typed equality for property values (integer 1 != float 1.0).
pub fn value_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Int(x), Value::Int(y)) => x == y,
        (Value::Float(x), Value::Float(y)) => x == y,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Blob(x), Value::Blob(y)) => x == y,
        (Value::Date(x), Value::Date(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::TimestampTz(x), Value::TimestampTz(y)) => x == y,
        (Value::Uuid(x), Value::Uuid(y)) => x == y,
        (Value::Jsonb(x), Value::Jsonb(y)) => x == y,
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(a, b)| value_eq(a, b))
        }
        (Value::Inet(x), Value::Inet(y)) => x == y,
        _ => false,
    }
}

pub(crate) fn props_eq(
    a: &BTreeMap<String, Value>,
    b: &BTreeMap<String, Value>,
) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|((ka, va), (kb, vb))| ka == kb && value_eq(va, vb))
}

#[derive(Debug, Clone)]
pub enum PropPredicate {
    Eq(Value),
    Ne(Value),
    Exists,
}

impl PropPredicate {
    pub fn matches(&self, properties: &BTreeMap<String, Value>, key: &str) -> bool {
        match self {
            PropPredicate::Eq(expected) => {
                let actual = properties.get(key).unwrap_or(&Value::Null);
                value_eq(actual, expected)
            }
            PropPredicate::Ne(other) => {
                let actual = properties.get(key).unwrap_or(&Value::Null);
                !value_eq(actual, other)
            }
            PropPredicate::Exists => properties.contains_key(key),
        }
    }
}

/// Optional label and property predicate filter for nodes.
#[derive(Debug, Clone, Default)]
pub struct NodeFilter {
    pub label: Option<String>,
    pub props: BTreeMap<String, PropPredicate>,
}

impl NodeFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn label(label: impl Into<String>) -> Self {
        Self {
            label: Some(label.into()),
            props: BTreeMap::new(),
        }
    }

    pub fn with_prop(mut self, key: impl Into<String>, predicate: PropPredicate) -> Self {
        self.props.insert(key.into(), predicate);
        self
    }

    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn matches(&self, node: &Node) -> bool {
        if let Some(label) = &self.label {
            if &node.label != label {
                return false;
            }
        }
        self.props
            .iter()
            .all(|(key, pred)| pred.matches(&node.properties, key))
    }
}

/// Options shared by deterministic breadth/depth-first traversal.
#[derive(Debug, Clone)]
pub struct TraversalOptions {
    pub max_depth: usize,
    pub direction: Direction,
    pub edge_label: Option<String>,
    pub node_filter: Option<NodeFilter>,
    pub limit: Option<usize>,
}

impl Default for TraversalOptions {
    fn default() -> Self {
        Self::new(0)
    }
}

impl TraversalOptions {
    pub fn new(max_depth: usize) -> Self {
        Self {
            max_depth,
            direction: Direction::Out,
            edge_label: None,
            node_filter: None,
            limit: None,
        }
    }

    pub fn with_direction(mut self, direction: Direction) -> Self {
        self.direction = direction;
        self
    }

    pub fn with_edge_label(mut self, label: impl Into<String>) -> Self {
        self.edge_label = Some(label.into());
        self
    }

    pub fn with_node_filter(mut self, filter: NodeFilter) -> Self {
        self.node_filter = Some(filter);
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisitedNode {
    pub id: GraphId,
    pub depth: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TraversalResult {
    pub nodes: Vec<VisitedNode>,
}

impl TraversalResult {
    pub fn ids(&self) -> Vec<GraphId> {
        self.nodes.iter().map(|node| node.id.clone()).collect()
    }
}

#[derive(Debug, Clone)]
pub struct ShortestPath {
    pub nodes: Vec<GraphId>,
    pub edges: Vec<GraphId>,
    pub cost: f64,
}

impl PartialEq for ShortestPath {
    fn eq(&self, other: &Self) -> bool {
        self.nodes == other.nodes
            && self.edges == other.edges
            && self.cost.to_bits() == other.cost.to_bits()
    }
}

/// Edge weight selector: integer/float property values (non-negative, finite) or a default.
#[derive(Debug, Clone, PartialEq)]
pub struct WeightSpec {
    pub property: Option<String>,
    pub default: f64,
}

impl WeightSpec {
    pub fn unit() -> Self {
        Self {
            property: None,
            default: 1.0,
        }
    }

    pub fn property(name: impl Into<String>) -> Self {
        Self {
            property: Some(name.into()),
            default: 1.0,
        }
    }

    pub fn with_default(mut self, default: f64) -> Self {
        self.default = default;
        self
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PageRankConfig {
    pub damping: f64,
    pub max_iterations: usize,
    pub tolerance: f64,
}

impl Default for PageRankConfig {
    fn default() -> Self {
        Self {
            damping: 0.85,
            max_iterations: 100,
            tolerance: 1e-12,
        }
    }
}

/// Validate a property map and canonicalize -0.0 floats to +0.0.
pub(crate) fn normalize_properties(
    properties: &BTreeMap<String, Value>,
) -> GraphResult<BTreeMap<String, Value>> {
    let mut normalized = BTreeMap::new();
    for (key, value) in properties {
        if key.is_empty() {
            return Err(crate::GraphError::InvalidProperty(
                "property key must not be empty".to_string(),
            ));
        }
        normalized.insert(key.clone(), normalize_value(value)?);
    }
    Ok(normalized)
}

pub(crate) fn normalize_value(value: &Value) -> GraphResult<Value> {
    match value {
        Value::Float(f) => {
            if !f.is_finite() {
                return Err(crate::GraphError::InvalidProperty(
                    "float property must be finite".to_string(),
                ));
            }
            let canonical = if *f == 0.0 { 0.0 } else { *f };
            Ok(Value::Float(canonical))
        }
        other => Ok(other.clone()),
    }
}

pub(crate) fn validate_label(label: &str) -> GraphResult<()> {
    if label.is_empty() {
        return Err(crate::GraphError::InvalidLabel(
            "label must not be empty".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_id(id: &GraphId) -> GraphResult<()> {
    if !id.is_valid() {
        return Err(crate::GraphError::InvalidId(
            "string id must not be empty".to_string(),
        ));
    }
    Ok(())
}
