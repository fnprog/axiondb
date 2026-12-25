//! Deterministic property graph store with lazily rebuilt CSR adjacency caches.

use std::collections::BTreeMap;

use axion_schema::Value;

use crate::error::{GraphError, GraphResult};
use crate::types::{
    normalize_properties, validate_id, validate_label, Direction, Edge, GraphId, LabelSchema,
    Node,
};
use crate::wal::{GraphWalOp, GraphWalRecord};

/// CSR adjacency over dense node slots; each entry is a deterministic edge id.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LabelCsr {
    offsets: Vec<usize>,
    entries: Vec<GraphId>,
}

impl LabelCsr {
    fn build(node_count: usize, lists: Vec<Vec<(GraphId, GraphId)>>) -> Self {
        debug_assert_eq!(lists.len(), node_count);
        let mut offsets = Vec::with_capacity(node_count + 1);
        let mut entries = Vec::new();
        offsets.push(0);
        for mut list in lists {
            // Deterministic adjacency order: neighbor id, then edge id.
            list.sort();
            for (_, edge_id) in list {
                entries.push(edge_id);
            }
            offsets.push(entries.len());
        }
        Self { offsets, entries }
    }

    fn slice(&self, slot: usize) -> &[GraphId] {
        &self.entries[self.offsets[slot]..self.offsets[slot + 1]]
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Indices {
    pub(crate) node_ids: Vec<GraphId>,
    node_slot: BTreeMap<GraphId, usize>,
    outgoing: LabelCsr,
    incoming: LabelCsr,
    outgoing_by_label: BTreeMap<String, LabelCsr>,
    incoming_by_label: BTreeMap<String, LabelCsr>,
    nodes_by_label: BTreeMap<String, Vec<GraphId>>,
    edges_by_label: BTreeMap<String, Vec<GraphId>>,
}

impl Indices {
    fn out_csr(&self, label: Option<&str>) -> Option<&LabelCsr> {
        match label {
            None => Some(&self.outgoing),
            Some(label) => self.outgoing_by_label.get(label),
        }
    }

    fn in_csr(&self, label: Option<&str>) -> Option<&LabelCsr> {
        match label {
            None => Some(&self.incoming),
            Some(label) => self.incoming_by_label.get(label),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphStats {
    pub node_count: usize,
    pub edge_count: usize,
    pub node_labels: usize,
    pub edge_labels: usize,
    pub indices_ready: bool,
    pub version: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct GraphData {
    nodes: BTreeMap<GraphId, Node>,
    edges: BTreeMap<GraphId, Edge>,
    node_label_catalog: BTreeMap<String, LabelSchema>,
    edge_label_catalog: BTreeMap<String, LabelSchema>,
    version: u64,
    journal_len: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct GraphTxn {
    base: GraphData,
    savepoints: Vec<(String, GraphData)>,
    pub(crate) aborted: bool,
}

/// Deterministic typed property graph.
///
/// Nodes and edges live in `BTreeMap`s keyed by [`GraphId`]. Adjacency caches are built
/// lazily on the first query after a mutation and discarded on every mutation, so deleted
/// elements never survive in stale CSR entries. Explicit transaction state (`BEGIN`/
/// `COMMIT`/`ROLLBACK`/savepoints via the SQL/PGQ layer or the methods below) keeps a
/// base snapshot in memory; the snapshot codec/persistence paths never include txn state.
#[derive(Debug, Clone)]
pub struct Graph {
    pub(crate) nodes: BTreeMap<GraphId, Node>,
    pub(crate) edges: BTreeMap<GraphId, Edge>,
    pub(crate) node_label_catalog: BTreeMap<String, LabelSchema>,
    pub(crate) edge_label_catalog: BTreeMap<String, LabelSchema>,
    pub(crate) indices: Option<Indices>,
    version: u64,
    pub(crate) txn: Option<GraphTxn>,
    pub(crate) journal: Vec<GraphWalRecord>,
    pub(crate) persist_seq: u64,
    pub(crate) persist_epoch: u64,
}

impl Default for Graph {
    fn default() -> Self {
        Self::new()
    }
}

impl PartialEq for Graph {
    fn eq(&self, other: &Self) -> bool {
        self.nodes == other.nodes
            && self.edges == other.edges
            && self.node_label_catalog == other.node_label_catalog
            && self.edge_label_catalog == other.edge_label_catalog
    }
}

impl Graph {
    pub fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
            edges: BTreeMap::new(),
            node_label_catalog: BTreeMap::new(),
            edge_label_catalog: BTreeMap::new(),
            indices: None,
            version: 0,
            txn: None,
            journal: Vec::new(),
            persist_seq: 0,
            persist_epoch: 1,
        }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn contains_node(&self, id: &GraphId) -> bool {
        self.nodes.contains_key(id)
    }

    pub fn contains_edge(&self, id: &GraphId) -> bool {
        self.edges.contains_key(id)
    }

    pub fn node(&self, id: &GraphId) -> Option<&Node> {
        self.nodes.get(id)
    }

    pub fn edge(&self, id: &GraphId) -> Option<&Edge> {
        self.edges.get(id)
    }

    /// Nodes in ascending id order.
    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        self.nodes.values()
    }

    /// Edges in ascending id order.
    pub fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.edges.values()
    }

    pub fn node_ids(&self) -> Vec<GraphId> {
        self.nodes.keys().cloned().collect()
    }

    pub fn edge_ids(&self) -> Vec<GraphId> {
        self.edges.keys().cloned().collect()
    }

    pub fn stats(&self) -> GraphStats {
        let node_labels = self
            .nodes
            .values()
            .map(|node| node.label.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        let edge_labels = self
            .edges
            .values()
            .map(|edge| edge.label.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        GraphStats {
            node_count: self.nodes.len(),
            edge_count: self.edges.len(),
            node_labels,
            edge_labels,
            indices_ready: self.indices.is_some(),
            version: self.version,
        }
    }

    fn touch(&mut self) {
        self.indices = None;
        self.version = self.version.wrapping_add(1);
    }

    pub(crate) fn data_snapshot(&self) -> GraphData {
        GraphData {
            nodes: self.nodes.clone(),
            edges: self.edges.clone(),
            node_label_catalog: self.node_label_catalog.clone(),
            edge_label_catalog: self.edge_label_catalog.clone(),
            version: self.version,
            journal_len: self.journal.len(),
        }
    }

    pub(crate) fn restore_data(&mut self, data: GraphData) {
        self.nodes = data.nodes;
        self.edges = data.edges;
        self.node_label_catalog = data.node_label_catalog;
        self.edge_label_catalog = data.edge_label_catalog;
        self.version = data.version;
        self.indices = None;
        if data.journal_len < self.journal.len() {
            self.journal.truncate(data.journal_len);
        }
    }

    pub(crate) fn record_wal(&mut self, record: GraphWalRecord) {
        self.journal.push(record);
    }

    /// Pending durable WAL records recorded since the last commit/checkpoint.
    pub fn pending_wal_records(&self) -> usize {
        self.journal.len()
    }

    pub fn has_pending_wal(&self) -> bool {
        !self.journal.is_empty()
    }

    /// Stable sequence of the last durable WAL frame (0 for fresh/legacy snapshots).
    pub fn persisted_seq(&self) -> u64 {
        self.persist_seq
    }

    pub fn persisted_epoch(&self) -> u64 {
        self.persist_epoch
    }

    pub fn clear_wal_journal(&mut self) {
        self.journal.clear();
    }

    /// True while an explicit graph transaction is active.
    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    /// True when the active graph transaction was marked aborted by a failed statement.
    pub fn transaction_aborted(&self) -> bool {
        self.txn.as_ref().is_some_and(|txn| txn.aborted)
    }

    pub(crate) fn txn_has_data_changes(&self) -> bool {
        self.txn.as_ref().is_some_and(|txn| {
            txn.base.nodes != self.nodes
                || txn.base.edges != self.edges
                || txn.base.node_label_catalog != self.node_label_catalog
                || txn.base.edge_label_catalog != self.edge_label_catalog
        })
    }

    pub(crate) fn mark_txn_aborted(&mut self) {
        if let Some(txn) = self.txn.as_mut() {
            txn.aborted = true;
        }
    }

    /// Begins an explicit deterministic graph transaction. Fails if one is already active.
    pub fn begin_transaction(&mut self) -> GraphResult<()> {
        if self.txn.is_some() {
            return Err(crate::GraphError::Sql(
                "graph transaction already active".to_string(),
            ));
        }
        let mut base = self.data_snapshot();
        self.journal.push(GraphWalRecord::BeginTxn);
        base.journal_len = self.journal.len();
        self.txn = Some(GraphTxn {
            base,
            savepoints: Vec::new(),
            aborted: false,
        });
        Ok(())
    }

    /// Commits the active transaction (keeping mutations). Fails if none is active or the
    /// transaction is aborted.
    pub fn commit_transaction(&mut self) -> GraphResult<()> {
        let Some(txn) = &self.txn else {
            return Err(crate::GraphError::Sql(
                "no active graph transaction to commit".to_string(),
            ));
        };
        if txn.aborted {
            return Err(crate::GraphError::Sql(
                "graph transaction is aborted; ROLLBACK required".to_string(),
            ));
        }
        self.journal.push(GraphWalRecord::CommitTxn);
        self.txn = None;
        Ok(())
    }

    /// Rolls back the active transaction to its base snapshot.
    pub fn rollback_transaction(&mut self) -> GraphResult<()> {
        let Some(txn) = self.txn.take() else {
            return Err(crate::GraphError::Sql(
                "no active graph transaction to roll back".to_string(),
            ));
        };
        self.restore_data(txn.base);
        self.journal.push(GraphWalRecord::RollbackTxn);
        Ok(())
    }

    /// Creates (or rejects duplicate) named savepoint in the active transaction.
    pub fn savepoint(&mut self, name: &str) -> GraphResult<()> {
        if name.is_empty() {
            return Err(crate::GraphError::Sql(
                "savepoint name must not be empty".to_string(),
            ));
        }
        let Some(txn) = self.txn.as_mut() else {
            return Err(crate::GraphError::Sql(
                "SAVEPOINT requires an active graph transaction".to_string(),
            ));
        };
        if txn.savepoints.iter().any(|(existing, _)| existing == name) {
            return Err(crate::GraphError::Sql(format!(
                "savepoint `{name}` already exists"
            )));
        }
        let snapshot = GraphData {
            nodes: self.nodes.clone(),
            edges: self.edges.clone(),
            node_label_catalog: self.node_label_catalog.clone(),
            edge_label_catalog: self.edge_label_catalog.clone(),
            version: self.version,
            journal_len: self.journal.len(),
        };
        txn.savepoints.push((name.to_string(), snapshot));
        Ok(())
    }

    /// Rolls back to a named savepoint, discarding savepoints created after it.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> GraphResult<()> {
        let Some(txn) = self.txn.as_mut() else {
            return Err(crate::GraphError::Sql(
                "ROLLBACK TO SAVEPOINT requires an active graph transaction".to_string(),
            ));
        };
        let Some(pos) = txn
            .savepoints
            .iter()
            .rposition(|(existing, _)| existing == name)
        else {
            return Err(crate::GraphError::Sql(format!(
                "savepoint `{name}` not found"
            )));
        };
        let snapshot = txn.savepoints[pos].1.clone();
        txn.savepoints.truncate(pos + 1);
        txn.aborted = false;
        self.restore_data(snapshot);
        Ok(())
    }

    /// Releases a named savepoint and any savepoints created after it.
    pub fn release_savepoint(&mut self, name: &str) -> GraphResult<()> {
        let Some(txn) = self.txn.as_mut() else {
            return Err(crate::GraphError::Sql(
                "RELEASE SAVEPOINT requires an active graph transaction".to_string(),
            ));
        };
        let Some(pos) = txn
            .savepoints
            .iter()
            .rposition(|(existing, _)| existing == name)
        else {
            return Err(crate::GraphError::Sql(format!(
                "savepoint `{name}` not found"
            )));
        };
        txn.savepoints.truncate(pos);
        Ok(())
    }


    /// Declares a node label in the graph catalog. `None` declares an open label
    /// (dynamic properties allowed); `Some(schema)` enforces a fixed property schema on
    /// all existing and future nodes with this label. Fails if already declared or if
    /// existing nodes violate the schema.
    pub fn declare_node_label(
        &mut self,
        label: &str,
        schema: Option<LabelSchema>,
    ) -> GraphResult<()> {
        validate_label(label)?;
        if self.node_label_catalog.contains_key(label) {
            return Err(GraphError::InvalidLabel(format!(
                "node label `{label}` is already declared"
            )));
        }
        let schema = schema.unwrap_or_else(LabelSchema::open);
        if schema.constrained {
            for name in schema.fields.keys() {
                if name.is_empty() {
                    return Err(GraphError::InvalidProperty(
                        "label field name must not be empty".to_string(),
                    ));
                }
            }
            for node in self.nodes.values().filter(|node| node.label == label) {
                schema.validate_properties("node", label, &node.properties)?;
            }
        }
        self.node_label_catalog.insert(label.to_string(), schema.clone());
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DeclareNodeLabel {
            label: label.to_string(),
            schema,
        }));
        Ok(())
    }

    /// Declares an edge label; see [`Graph::declare_node_label`].
    pub fn declare_edge_label(
        &mut self,
        label: &str,
        schema: Option<LabelSchema>,
    ) -> GraphResult<()> {
        validate_label(label)?;
        if self.edge_label_catalog.contains_key(label) {
            return Err(GraphError::InvalidLabel(format!(
                "edge label `{label}` is already declared"
            )));
        }
        let schema = schema.unwrap_or_else(LabelSchema::open);
        if schema.constrained {
            for name in schema.fields.keys() {
                if name.is_empty() {
                    return Err(GraphError::InvalidProperty(
                        "label field name must not be empty".to_string(),
                    ));
                }
            }
            for edge in self.edges.values().filter(|edge| edge.label == label) {
                schema.validate_properties("edge", label, &edge.properties)?;
            }
        }
        self.edge_label_catalog.insert(label.to_string(), schema.clone());
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DeclareEdgeLabel {
            label: label.to_string(),
            schema,
        }));
        Ok(())
    }

    /// Drops a declared node label if no node still uses it.
    pub fn drop_node_label(&mut self, label: &str) -> GraphResult<()> {
        validate_label(label)?;
        if !self.node_label_catalog.contains_key(label) {
            return Err(GraphError::InvalidLabel(format!(
                "node label `{label}` is not declared"
            )));
        }
        let in_use = self.nodes.values().filter(|node| node.label == label).count();
        if in_use > 0 {
            return Err(GraphError::InvalidLabel(format!(
                "cannot drop node label `{label}`: {in_use} node(s) still use it"
            )));
        }
        self.node_label_catalog.remove(label);
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DropNodeLabel {
            label: label.to_string(),
        }));
        Ok(())
    }

    /// Drops a declared edge label if no edge still uses it.
    pub fn drop_edge_label(&mut self, label: &str) -> GraphResult<()> {
        validate_label(label)?;
        if !self.edge_label_catalog.contains_key(label) {
            return Err(GraphError::InvalidLabel(format!(
                "edge label `{label}` is not declared"
            )));
        }
        let in_use = self.edges.values().filter(|edge| edge.label == label).count();
        if in_use > 0 {
            return Err(GraphError::InvalidLabel(format!(
                "cannot drop edge label `{label}`: {in_use} edge(s) still use it"
            )));
        }
        self.edge_label_catalog.remove(label);
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DropEdgeLabel {
            label: label.to_string(),
        }));
        Ok(())
    }

    pub fn node_label_schema(&self, label: &str) -> Option<&LabelSchema> {
        self.node_label_catalog.get(label)
    }

    pub fn edge_label_schema(&self, label: &str) -> Option<&LabelSchema> {
        self.edge_label_catalog.get(label)
    }

    pub fn node_label_catalog(&self) -> &BTreeMap<String, LabelSchema> {
        &self.node_label_catalog
    }

    pub fn edge_label_catalog(&self) -> &BTreeMap<String, LabelSchema> {
        &self.edge_label_catalog
    }

    /// Resets and loads a schema catalog entry; snapshot decode uses this after structural checks.
    pub(crate) fn insert_decoded_label(
        &mut self,
        edge: bool,
        label: String,
        schema: LabelSchema,
    ) -> GraphResult<()> {
        validate_label(&label)?;
        if label.is_empty() {
            return Err(GraphError::CorruptSnapshot(
                "schema label must not be empty".to_string(),
            ));
        }
        let catalog = if edge {
            &mut self.edge_label_catalog
        } else {
            &mut self.node_label_catalog
        };
        if catalog.insert(label.clone(), schema).is_some() {
            return Err(GraphError::CorruptSnapshot(format!(
                "duplicate label schema {label:?}"
            )));
        }
        Ok(())
    }

    pub fn add_node(
        &mut self,
        id: impl Into<GraphId>,
        label: impl Into<String>,
        properties: BTreeMap<String, Value>,
    ) -> GraphResult<()> {
        let id = id.into();
        validate_id(&id)?;
        if self.nodes.contains_key(&id) {
            return Err(GraphError::NodeAlreadyExists(id));
        }
        let label = label.into();
        validate_label(&label)?;
        let properties = normalize_properties(&properties)?;
        if let Some(schema) = self.node_label_catalog.get(&label) {
            schema.validate_properties("node", &label, &properties)?;
        }
        self.nodes.insert(
            id.clone(),
            Node {
                id: id.clone(),
                label: label.clone(),
                properties: properties.clone(),
            },
        );
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::AddNode {
            id,
            label,
            properties,
        }));
        Ok(())
    }

    pub fn add_edge(
        &mut self,
        id: impl Into<GraphId>,
        label: impl Into<String>,
        from: impl Into<GraphId>,
        to: impl Into<GraphId>,
        properties: BTreeMap<String, Value>,
    ) -> GraphResult<()> {
        let id = id.into();
        validate_id(&id)?;
        if self.edges.contains_key(&id) {
            return Err(GraphError::EdgeAlreadyExists(id));
        }
        let label = label.into();
        validate_label(&label)?;
        let from = from.into();
        let to = to.into();
        if !self.nodes.contains_key(&from) {
            return Err(GraphError::NodeNotFound(from));
        }
        if !self.nodes.contains_key(&to) {
            return Err(GraphError::NodeNotFound(to));
        }
        let properties = normalize_properties(&properties)?;
        if let Some(schema) = self.edge_label_catalog.get(&label) {
            schema.validate_properties("edge", &label, &properties)?;
        }
        self.edges.insert(
            id.clone(),
            Edge {
                id: id.clone(),
                label: label.clone(),
                from: from.clone(),
                to: to.clone(),
                properties: properties.clone(),
            },
        );
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::AddEdge {
            id,
            label,
            from,
            to,
            properties,
        }));
        Ok(())
    }

    pub fn set_node_label(&mut self, id: &GraphId, label: &str) -> GraphResult<()> {
        validate_label(label)?;
        let existing = self
            .nodes
            .get(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        if let Some(schema) = self.node_label_catalog.get(label) {
            schema.validate_properties("node", label, &existing.properties)?;
        }
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        node.label = label.to_string();
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::SetNodeLabel {
            id: id.clone(),
            label: label.to_string(),
        }));
        Ok(())
    }

    pub fn set_node_properties(
        &mut self,
        id: &GraphId,
        properties: BTreeMap<String, Value>,
    ) -> GraphResult<()> {
        let normalized = normalize_properties(&properties)?;
        let existing = self
            .nodes
            .get(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        if let Some(schema) = self.node_label_catalog.get(&existing.label) {
            schema.validate_properties("node", &existing.label, &normalized)?;
        }
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        node.properties = normalized.clone();
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::SetNodeProperties {
            id: id.clone(),
            properties: normalized,
        }));
        Ok(())
    }

    pub fn set_edge_label(&mut self, id: &GraphId, label: &str) -> GraphResult<()> {
        validate_label(label)?;
        let existing = self
            .edges
            .get(id)
            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?;
        if let Some(schema) = self.edge_label_catalog.get(label) {
            schema.validate_properties("edge", label, &existing.properties)?;
        }
        let edge = self
            .edges
            .get_mut(id)
            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?;
        edge.label = label.to_string();
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::SetEdgeLabel {
            id: id.clone(),
            label: label.to_string(),
        }));
        Ok(())
    }

    pub fn set_edge_properties(
        &mut self,
        id: &GraphId,
        properties: BTreeMap<String, Value>,
    ) -> GraphResult<()> {
        let normalized = normalize_properties(&properties)?;
        let existing = self
            .edges
            .get(id)
            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?;
        if let Some(schema) = self.edge_label_catalog.get(&existing.label) {
            schema.validate_properties("edge", &existing.label, &normalized)?;
        }
        let edge = self
            .edges
            .get_mut(id)
            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?;
        edge.properties = normalized.clone();
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::SetEdgeProperties {
            id: id.clone(),
            properties: normalized,
        }));
        Ok(())
    }

    pub fn delete_edge(&mut self, id: &GraphId) -> GraphResult<Edge> {
        let edge = self
            .edges
            .remove(id)
            .ok_or_else(|| GraphError::EdgeNotFound(id.clone()))?;
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DeleteEdge {
            id: id.clone(),
        }));
        Ok(edge)
    }

    /// Deletes a node only if no incident edge references it.
    pub fn delete_node(&mut self, id: &GraphId) -> GraphResult<Node> {
        if !self.nodes.contains_key(id) {
            return Err(GraphError::NodeNotFound(id.clone()));
        }
        let incident_edges = self
            .edges
            .values()
            .filter(|edge| &edge.from == id || &edge.to == id)
            .count();
        if incident_edges > 0 {
            return Err(GraphError::ReferentialIntegrity {
                node: id.clone(),
                incident_edges,
            });
        }
        let node = self
            .nodes
            .remove(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DeleteNode {
            id: id.clone(),
            cascade: false,
        }));
        Ok(node)
    }

    /// Deletes a node and all incident edges (returned in ascending edge id order).
    pub fn delete_node_cascade(&mut self, id: &GraphId) -> GraphResult<(Node, Vec<Edge>)> {
        if !self.nodes.contains_key(id) {
            return Err(GraphError::NodeNotFound(id.clone()));
        }
        let incident_ids: Vec<GraphId> = self
            .edges
            .values()
            .filter(|edge| &edge.from == id || &edge.to == id)
            .map(|edge| edge.id.clone())
            .collect();
        let mut removed = Vec::with_capacity(incident_ids.len());
        for edge_id in incident_ids {
            if let Some(edge) = self.edges.remove(&edge_id) {
                removed.push(edge);
            }
        }
        let node = self
            .nodes
            .remove(id)
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))?;
        self.touch();
        self.record_wal(GraphWalRecord::Op(GraphWalOp::DeleteNode {
            id: id.clone(),
            cascade: true,
        }));
        Ok((node, removed))
    }

    fn build_indices(&self) -> Indices {
        let node_ids: Vec<GraphId> = self.nodes.keys().cloned().collect();
        let node_slot: BTreeMap<GraphId, usize> = node_ids
            .iter()
            .enumerate()
            .map(|(slot, id)| (id.clone(), slot))
            .collect();
        let node_count = node_ids.len();

        let mut outgoing_lists: Vec<Vec<(GraphId, GraphId)>> = vec![Vec::new(); node_count];
        let mut incoming_lists: Vec<Vec<(GraphId, GraphId)>> = vec![Vec::new(); node_count];
        let mut outgoing_label_lists: BTreeMap<String, Vec<Vec<(GraphId, GraphId)>>> =
            BTreeMap::new();
        let mut incoming_label_lists: BTreeMap<String, Vec<Vec<(GraphId, GraphId)>>> =
            BTreeMap::new();
        let mut edges_by_label: BTreeMap<String, Vec<GraphId>> = BTreeMap::new();

        for (edge_id, edge) in &self.edges {
            let from_slot = node_slot[&edge.from];
            let to_slot = node_slot[&edge.to];
            outgoing_lists[from_slot].push((edge.to.clone(), edge_id.clone()));
            incoming_lists[to_slot].push((edge.from.clone(), edge_id.clone()));
            outgoing_label_lists
                .entry(edge.label.clone())
                .or_insert_with(|| vec![Vec::new(); node_count])[from_slot]
                .push((edge.to.clone(), edge_id.clone()));
            incoming_label_lists
                .entry(edge.label.clone())
                .or_insert_with(|| vec![Vec::new(); node_count])[to_slot]
                .push((edge.from.clone(), edge_id.clone()));
            edges_by_label
                .entry(edge.label.clone())
                .or_insert_with(Vec::new)
                .push(edge_id.clone());
        }

        let mut nodes_by_label: BTreeMap<String, Vec<GraphId>> = BTreeMap::new();
        for node in self.nodes.values() {
            nodes_by_label
                .entry(node.label.clone())
                .or_insert_with(Vec::new)
                .push(node.id.clone());
        }

        Indices {
            node_ids,
            node_slot,
            outgoing: LabelCsr::build(node_count, outgoing_lists),
            incoming: LabelCsr::build(node_count, incoming_lists),
            outgoing_by_label: outgoing_label_lists
                .into_iter()
                .map(|(label, lists)| (label, LabelCsr::build(node_count, lists)))
                .collect(),
            incoming_by_label: incoming_label_lists
                .into_iter()
                .map(|(label, lists)| (label, LabelCsr::build(node_count, lists)))
                .collect(),
            nodes_by_label,
            edges_by_label,
        }
    }

    pub(crate) fn ensure_indices(&mut self) {
        if self.indices.is_none() {
            self.indices = Some(self.build_indices());
        }
    }

    /// Explicitly rebuild adjacency/label caches (queries do this lazily after mutations).
    pub fn rebuild_indices(&mut self) {
        self.indices = Some(self.build_indices());
    }

    pub fn indices_ready(&self) -> bool {
        self.indices.is_some()
    }

    pub(crate) fn slot_of(&self, id: &GraphId) -> GraphResult<usize> {
        let indices = self
            .indices
            .as_ref()
            .expect("indices must be ensured before slot lookup");
        indices
            .node_slot
            .get(id)
            .copied()
            .ok_or_else(|| GraphError::NodeNotFound(id.clone()))
    }

    /// Adjacency entry edge ids for a node in deterministic order: (neighbor id, edge id).
    ///
    /// Caller must have ensured indices.
    pub(crate) fn adjacent_edge_ids(
        &self,
        node_id: &GraphId,
        direction: Direction,
        edge_label: Option<&str>,
    ) -> GraphResult<Vec<GraphId>> {
        let slot = self.slot_of(node_id)?;
        let indices = self.indices.as_ref().expect("indices ensured");
        match direction {
            Direction::Out => Ok(indices
                .out_csr(edge_label)
                .map(|csr| csr.slice(slot).to_vec())
                .unwrap_or_default()),
            Direction::In => Ok(indices
                .in_csr(edge_label)
                .map(|csr| csr.slice(slot).to_vec())
                .unwrap_or_default()),
            Direction::Both => {
                let mut pairs: Vec<(GraphId, GraphId)> = Vec::new();
                if let Some(csr) = indices.out_csr(edge_label) {
                    for edge_id in csr.slice(slot) {
                        let edge = self.edges.get(edge_id).expect("csr edge exists");
                        pairs.push((edge.to.clone(), edge_id.clone()));
                    }
                }
                if let Some(csr) = indices.in_csr(edge_label) {
                    for edge_id in csr.slice(slot) {
                        let edge = self.edges.get(edge_id).expect("csr edge exists");
                        pairs.push((edge.from.clone(), edge_id.clone()));
                    }
                }
                pairs.sort();
                pairs.dedup();
                Ok(pairs.into_iter().map(|(_, edge_id)| edge_id).collect())
            }
        }
    }

    pub(crate) fn other_endpoint(edge: &Edge, node: &GraphId, direction: Direction) -> GraphId {
        match direction {
            Direction::Out => edge.to.clone(),
            Direction::In => edge.from.clone(),
            Direction::Both => {
                if &edge.from == node {
                    edge.to.clone()
                } else {
                    edge.from.clone()
                }
            }
        }
    }

    /// Node ids with the given label in ascending id order.
    pub fn node_ids_by_label(&mut self, label: &str) -> Vec<GraphId> {
        self.ensure_indices();
        let indices = self.indices.as_ref().expect("indices ensured");
        indices
            .nodes_by_label
            .get(label)
            .cloned()
            .unwrap_or_default()
    }

    /// Edge ids with the given label in ascending edge id order.
    pub fn edge_ids_by_label(&mut self, label: &str) -> Vec<GraphId> {
        self.ensure_indices();
        let indices = self.indices.as_ref().expect("indices ensured");
        indices
            .edges_by_label
            .get(label)
            .cloned()
            .unwrap_or_default()
    }

    /// Outgoing edge ids in deterministic adjacency order: (target node, edge id).
    pub fn outgoing_edge_ids(
        &mut self,
        node: &GraphId,
        edge_label: Option<&str>,
    ) -> GraphResult<Vec<GraphId>> {
        self.ensure_indices();
        self.adjacent_edge_ids(node, Direction::Out, edge_label)
    }

    /// Incoming edge ids in deterministic adjacency order: (source node, edge id).
    pub fn incoming_edge_ids(
        &mut self,
        node: &GraphId,
        edge_label: Option<&str>,
    ) -> GraphResult<Vec<GraphId>> {
        self.ensure_indices();
        self.adjacent_edge_ids(node, Direction::In, edge_label)
    }
}
