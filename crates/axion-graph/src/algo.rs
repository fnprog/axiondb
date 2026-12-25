//! Deterministic graph queries and algorithms over [`Graph`].

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

use axion_schema::Value;

use crate::error::{GraphError, GraphResult};
use crate::graph::Graph;
use crate::types::{
    Direction, GraphId, NodeFilter, PageRankConfig, ShortestPath, TraversalOptions,
    TraversalResult, VisitedNode, WeightSpec,
};

impl Graph {
    fn node_passes(&self, id: &GraphId, filter: Option<&NodeFilter>) -> bool {
        match filter {
            None => true,
            Some(filter) => self
                .nodes
                .get(id)
                .map(|node| filter.matches(node))
                .unwrap_or(false),
        }
    }

    /// Distinct 1-hop neighbors sorted by id. Self-loops include the node itself.
    pub fn neighbors(
        &mut self,
        node: &GraphId,
        direction: Direction,
        edge_label: Option<&str>,
        node_filter: Option<&NodeFilter>,
        limit: Option<usize>,
    ) -> GraphResult<Vec<GraphId>> {
        self.ensure_indices();
        self.slot_of(node)?;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let mut out = BTreeSet::new();
        for edge_id in self.adjacent_edge_ids(node, direction, edge_label)? {
            let edge = self.edges.get(&edge_id).expect("csr edge exists");
            let other = Graph::other_endpoint(edge, node, direction);
            if !self.node_passes(&other, node_filter) {
                continue;
            }
            out.insert(other);
            if let Some(limit) = limit {
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Deterministic breadth-first traversal; adjacency order is (neighbor id, edge id).
    pub fn bfs(
        &mut self,
        start: &GraphId,
        options: &TraversalOptions,
    ) -> GraphResult<TraversalResult> {
        self.ensure_indices();
        self.slot_of(start)?;
        let limit = options.limit.unwrap_or(usize::MAX);
        let mut result = TraversalResult::default();
        if limit == 0 {
            return Ok(result);
        }
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        visited.insert(start.clone());
        queue.push_back((start.clone(), 0usize));
        while let Some((id, depth)) = queue.pop_front() {
            if result.nodes.len() >= limit {
                break;
            }
            result.nodes.push(VisitedNode {
                id: id.clone(),
                depth,
            });
            if depth >= options.max_depth {
                continue;
            }
            for edge_id in self.adjacent_edge_ids(
                &id,
                options.direction,
                options.edge_label.as_deref(),
            )? {
                let edge = self.edges.get(&edge_id).expect("csr edge exists");
                let other = Graph::other_endpoint(edge, &id, options.direction);
                if !self.node_passes(&other, options.node_filter.as_ref()) {
                    continue;
                }
                if visited.insert(other.clone()) {
                    queue.push_back((other, depth + 1));
                }
            }
        }
        Ok(result)
    }

    /// Deterministic pre-order depth-first traversal; adjacency order is (neighbor id, edge id).
    pub fn dfs(
        &mut self,
        start: &GraphId,
        options: &TraversalOptions,
    ) -> GraphResult<TraversalResult> {
        self.ensure_indices();
        self.slot_of(start)?;
        let limit = options.limit.unwrap_or(usize::MAX);
        let mut result = TraversalResult::default();
        if limit == 0 {
            return Ok(result);
        }
        let mut visited = BTreeSet::new();
        let mut stack = vec![(start.clone(), 0usize)];
        while let Some((id, depth)) = stack.pop() {
            if result.nodes.len() >= limit {
                break;
            }
            if !visited.insert(id.clone()) {
                continue;
            }
            result.nodes.push(VisitedNode {
                id: id.clone(),
                depth,
            });
            if depth >= options.max_depth {
                continue;
            }
            let adjacency =
                self.adjacent_edge_ids(&id, options.direction, options.edge_label.as_deref())?;
            for edge_id in adjacency.into_iter().rev() {
                let edge = self.edges.get(&edge_id).expect("csr edge exists");
                let other = Graph::other_endpoint(edge, &id, options.direction);
                if !self.node_passes(&other, options.node_filter.as_ref()) {
                    continue;
                }
                if !visited.contains(&other) {
                    stack.push((other, depth + 1));
                }
            }
        }
        Ok(result)
    }

    /// Unweighted shortest path via deterministic BFS. Node filter applies to every node
    /// except the start node.
    pub fn shortest_path(
        &mut self,
        from: &GraphId,
        to: &GraphId,
        edge_label: Option<&str>,
        node_filter: Option<&NodeFilter>,
    ) -> GraphResult<Option<ShortestPath>> {
        self.ensure_indices();
        self.slot_of(from)?;
        self.slot_of(to)?;
        if from == to {
            return Ok(Some(ShortestPath {
                nodes: vec![from.clone()],
                edges: Vec::new(),
                cost: 0.0,
            }));
        }
        if !self.node_passes(to, node_filter) {
            return Ok(None);
        }
        let mut visited = BTreeSet::new();
        let mut parent: BTreeMap<GraphId, (GraphId, GraphId)> = BTreeMap::new();
        let mut queue = VecDeque::new();
        visited.insert(from.clone());
        queue.push_back(from.clone());
        while let Some(node) = queue.pop_front() {
            for edge_id in self.adjacent_edge_ids(&node, Direction::Out, edge_label)? {
                let edge = self.edges.get(&edge_id).expect("csr edge exists");
                let other = edge.to.clone();
                if !self.node_passes(&other, node_filter) {
                    continue;
                }
                if !visited.insert(other.clone()) {
                    continue;
                }
                parent.insert(other.clone(), (node.clone(), edge_id));
                if &other == to {
                    return Ok(Some(reconstruct_path(from, to, &parent, None)));
                }
                queue.push_back(other);
            }
        }
        Ok(None)
    }

    /// Non-negative weighted shortest path via deterministic Dijkstra.
    ///
    /// Equal-cost ties keep the first path discovered in (distance, node id) heap order.
    pub fn shortest_path_weighted(
        &mut self,
        from: &GraphId,
        to: &GraphId,
        edge_label: Option<&str>,
        node_filter: Option<&NodeFilter>,
        weights: &WeightSpec,
    ) -> GraphResult<Option<ShortestPath>> {
        self.ensure_indices();
        self.slot_of(from)?;
        self.slot_of(to)?;
        validate_default_weight(weights)?;
        if from == to {
            return Ok(Some(ShortestPath {
                nodes: vec![from.clone()],
                edges: Vec::new(),
                cost: 0.0,
            }));
        }
        if !self.node_passes(to, node_filter) {
            return Ok(None);
        }
        let mut dist: BTreeMap<GraphId, f64> = BTreeMap::new();
        let mut parent: BTreeMap<GraphId, (GraphId, GraphId)> = BTreeMap::new();
        let mut settled: BTreeSet<GraphId> = BTreeSet::new();
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
        dist.insert(from.clone(), 0.0);
        heap.push(HeapEntry {
            cost: 0.0,
            node: from.clone(),
        });
        while let Some(entry) = heap.pop() {
            if settled.contains(&entry.node) {
                continue;
            }
            if let Some(best) = dist.get(&entry.node) {
                if entry.cost > *best {
                    continue;
                }
            } else {
                continue;
            }
            settled.insert(entry.node.clone());
            if &entry.node == to {
                let cost = *dist.get(to).expect("target has distance");
                return Ok(Some(reconstruct_path(from, to, &parent, Some(cost))));
            }
            for edge_id in self.adjacent_edge_ids(&entry.node, Direction::Out, edge_label)? {
                let edge = self.edges.get(&edge_id).expect("csr edge exists");
                let other = edge.to.clone();
                if !self.node_passes(&other, node_filter) {
                    continue;
                }
                let weight = edge_weight(edge, weights)?;
                let new_cost = entry.cost + weight;
                if !new_cost.is_finite() {
                    return Err(GraphError::InvalidWeight(format!(
                        "path cost overflow at edge {edge_id}"
                    )));
                }
                let improves = match dist.get(&other) {
                    None => true,
                    Some(old) => new_cost < *old,
                };
                if improves {
                    dist.insert(other.clone(), new_cost);
                    parent.insert(other.clone(), (entry.node.clone(), edge_id));
                    heap.push(HeapEntry {
                        cost: new_cost,
                        node: other,
                    });
                }
            }
        }
        Ok(None)
    }

    /// Weakly connected components over the undirected view of edges.
    ///
    /// Each component and the component list are sorted by ascending node id.
    pub fn weak_components(
        &mut self,
        node_filter: Option<&NodeFilter>,
    ) -> GraphResult<Vec<Vec<GraphId>>> {
        self.ensure_indices();
        let node_ids = {
            let indices = self.indices.as_ref().expect("indices ensured");
            indices.node_ids.clone()
        };
        let included: BTreeSet<GraphId> = node_ids
            .iter()
            .filter(|id| self.node_passes(id, node_filter))
            .cloned()
            .collect();
        let mut visited = BTreeSet::new();
        let mut components = Vec::new();
        for start in &node_ids {
            if !included.contains(start) || !visited.insert(start.clone()) {
                continue;
            }
            let mut component = Vec::new();
            let mut stack = vec![start.clone()];
            while let Some(node) = stack.pop() {
                component.push(node.clone());
                for edge_id in self.adjacent_edge_ids(&node, Direction::Both, None)? {
                    let edge = self.edges.get(&edge_id).expect("csr edge exists");
                    let other = Graph::other_endpoint(edge, &node, Direction::Both);
                    if included.contains(&other) && visited.insert(other.clone()) {
                        stack.push(other);
                    }
                }
            }
            component.sort();
            components.push(component);
        }
        components.sort_by(|a, b| a.first().cmp(&b.first()));
        Ok(components)
    }

    /// Strongly connected components (Kosaraju) over directed edges.
    pub fn strong_components(
        &mut self,
        node_filter: Option<&NodeFilter>,
    ) -> GraphResult<Vec<Vec<GraphId>>> {
        self.ensure_indices();
        let node_ids = {
            let indices = self.indices.as_ref().expect("indices ensured");
            indices.node_ids.clone()
        };
        let included: BTreeSet<GraphId> = node_ids
            .iter()
            .filter(|id| self.node_passes(id, node_filter))
            .cloned()
            .collect();

        let mut visited = BTreeSet::new();
        let mut finish_order = Vec::new();
        for start in &node_ids {
            if !included.contains(start) || visited.contains(start) {
                continue;
            }
            let mut stack = vec![(start.clone(), false)];
            while let Some((node, expanded)) = stack.pop() {
                if expanded {
                    finish_order.push(node);
                    continue;
                }
                if !visited.insert(node.clone()) {
                    continue;
                }
                stack.push((node.clone(), true));
                let mut neighbors = Vec::new();
                for edge_id in self.adjacent_edge_ids(&node, Direction::Out, None)? {
                    let edge = self.edges.get(&edge_id).expect("csr edge exists");
                    if included.contains(&edge.to) && !visited.contains(&edge.to) {
                        neighbors.push(edge.to.clone());
                    }
                }
                neighbors.sort();
                neighbors.dedup();
                for neighbor in neighbors.into_iter().rev() {
                    stack.push((neighbor, false));
                }
            }
        }

        let mut assigned = BTreeSet::new();
        let mut components = Vec::new();
        for start in finish_order.into_iter().rev() {
            if !assigned.insert(start.clone()) {
                continue;
            }
            let mut component = Vec::new();
            let mut stack = vec![start];
            while let Some(node) = stack.pop() {
                component.push(node.clone());
                for edge_id in self.adjacent_edge_ids(&node, Direction::In, None)? {
                    let edge = self.edges.get(&edge_id).expect("csr edge exists");
                    if included.contains(&edge.from) && assigned.insert(edge.from.clone()) {
                        stack.push(edge.from.clone());
                    }
                }
            }
            component.sort();
            components.push(component);
        }
        components.sort_by(|a, b| a.first().cmp(&b.first()));
        Ok(components)
    }

    /// Deterministic PageRank. Returns `(node id, score)` sorted by descending score then id.
    ///
    /// Dangling nodes distribute their mass uniformly across all included nodes. Parallel
    /// edges count as separate links; self-loops are allowed.
    pub fn page_rank(
        &mut self,
        config: &PageRankConfig,
        edge_label: Option<&str>,
        node_filter: Option<&NodeFilter>,
    ) -> GraphResult<Vec<(GraphId, f64)>> {
        validate_page_rank_config(config)?;
        self.ensure_indices();
        let all_ids = {
            let indices = self.indices.as_ref().expect("indices ensured");
            indices.node_ids.clone()
        };
        let included: Vec<GraphId> = all_ids
            .into_iter()
            .filter(|id| self.node_passes(id, node_filter))
            .collect();
        let count = included.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        let slot_of: BTreeMap<GraphId, usize> = included
            .iter()
            .enumerate()
            .map(|(slot, id)| (id.clone(), slot))
            .collect();
        let mut links: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (slot, id) in included.iter().enumerate() {
            let mut targets = Vec::new();
            for edge_id in self.adjacent_edge_ids(id, Direction::Out, edge_label)? {
                let edge = self.edges.get(&edge_id).expect("csr edge exists");
                if let Some(target_slot) = slot_of.get(&edge.to) {
                    targets.push(*target_slot);
                }
            }
            links[slot] = targets;
        }

        let n = count as f64;
        let mut ranks = vec![1.0 / n; count];
        let base = (1.0 - config.damping) / n;
        for _ in 0..config.max_iterations {
            let dangling_mass: f64 = links
                .iter()
                .enumerate()
                .filter(|(slot, targets)| targets.is_empty() && *slot < count)
                .map(|(slot, _)| ranks[slot])
                .sum();
            let dangling_share = config.damping * dangling_mass / n;
            let mut next = vec![base + dangling_share; count];
            for (slot, targets) in links.iter().enumerate() {
                if targets.is_empty() {
                    continue;
                }
                let share = config.damping * ranks[slot] / targets.len() as f64;
                for &target in targets {
                    next[target] += share;
                }
            }
            let diff: f64 = ranks
                .iter()
                .zip(next.iter())
                .map(|(old, new)| (old - new).abs())
                .sum();
            ranks = next;
            if diff <= config.tolerance {
                break;
            }
        }
        let mut ranked: Vec<(GraphId, f64)> = included.into_iter().zip(ranks).collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(ranked)
    }

    /// Counts undirected triangles (simple graph: self-loops and parallel edges ignored).
    pub fn triangle_count(&mut self, node_filter: Option<&NodeFilter>) -> GraphResult<u64> {
        let mut included = BTreeSet::new();
        for node in self.nodes.values() {
            if node_filter.map_or(true, |filter| filter.matches(node)) {
                included.insert(node.id.clone());
            }
        }
        let mut adjacency: BTreeMap<GraphId, BTreeSet<GraphId>> = included
            .iter()
            .map(|id| (id.clone(), BTreeSet::new()))
            .collect();
        for edge in self.edges.values() {
            if edge.from == edge.to {
                continue;
            }
            if included.contains(&edge.from) && included.contains(&edge.to) {
                adjacency
                    .get_mut(&edge.from)
                    .expect("included source")
                    .insert(edge.to.clone());
                adjacency
                    .get_mut(&edge.to)
                    .expect("included target")
                    .insert(edge.from.clone());
            }
        }

        let mut order: Vec<GraphId> = adjacency.keys().cloned().collect();
        order.sort_by(|a, b| {
            adjacency[a]
                .len()
                .cmp(&adjacency[b].len())
                .then_with(|| a.cmp(b))
        });
        let rank: BTreeMap<GraphId, usize> = order
            .iter()
            .enumerate()
            .map(|(index, id)| (id.clone(), index))
            .collect();
        let mut oriented: BTreeMap<GraphId, Vec<GraphId>> = BTreeMap::new();
        for (node, neighbors) in &adjacency {
            let own_rank = rank[node];
            let mut higher: Vec<GraphId> = neighbors
                .iter()
                .filter(|neighbor| rank[*neighbor] > own_rank)
                .cloned()
                .collect();
            higher.sort();
            oriented.insert(node.clone(), higher);
        }

        let mut count = 0u64;
        for node in &order {
            let first = oriented.get(node).expect("node oriented");
            for middle in first {
                let second = oriented.get(middle).expect("middle oriented");
                let (mut i, mut j) = (0usize, 0usize);
                while i < first.len() && j < second.len() {
                    match first[i].cmp(&second[j]) {
                        Ordering::Less => i += 1,
                        Ordering::Greater => j += 1,
                        Ordering::Equal => {
                            count += 1;
                            i += 1;
                            j += 1;
                        }
                    }
                }
            }
        }
        Ok(count)
    }
}

fn reconstruct_path(
    from: &GraphId,
    to: &GraphId,
    parent: &BTreeMap<GraphId, (GraphId, GraphId)>,
    cost: Option<f64>,
) -> ShortestPath {
    let mut nodes = vec![to.clone()];
    let mut edges = Vec::new();
    let mut current = to.clone();
    while &current != from {
        let (previous, edge_id) = parent.get(&current).expect("parent chain reaches from");
        edges.push(edge_id.clone());
        nodes.push(previous.clone());
        current = previous.clone();
    }
    nodes.reverse();
    edges.reverse();
    let cost = cost.unwrap_or(edges.len() as f64);
    ShortestPath { nodes, edges, cost }
}

fn validate_default_weight(weights: &WeightSpec) -> GraphResult<()> {
    if !weights.default.is_finite() || weights.default < 0.0 {
        return Err(GraphError::InvalidWeight(format!(
            "default weight must be finite and non-negative, got {}",
            weights.default
        )));
    }
    Ok(())
}

fn edge_weight(edge: &crate::types::Edge, weights: &WeightSpec) -> GraphResult<f64> {
    let Some(property) = &weights.property else {
        return Ok(weights.default);
    };
    let weight = match edge.properties.get(property) {
        None | Some(Value::Null) => weights.default,
        Some(Value::Int(value)) if *value >= 0 => *value as f64,
        Some(Value::Float(value)) if value.is_finite() && *value >= 0.0 => *value,
        Some(other) => {
            return Err(GraphError::InvalidWeight(format!(
                "edge {} property {property:?} must be a non-negative integer/float, got {other:?}",
                edge.id
            )))
        }
    };
    if !weight.is_finite() || weight < 0.0 {
        return Err(GraphError::InvalidWeight(format!(
            "edge {} has invalid weight {weight}",
            edge.id
        )));
    }
    Ok(weight)
}

fn validate_page_rank_config(config: &PageRankConfig) -> GraphResult<()> {
    if !config.damping.is_finite() || !(0.0..=1.0).contains(&config.damping) {
        return Err(GraphError::InvalidConfig(format!(
            "PageRank damping must be within [0, 1], got {}",
            config.damping
        )));
    }
    if config.max_iterations == 0 {
        return Err(GraphError::InvalidConfig(
            "PageRank max_iterations must be >= 1".to_string(),
        ));
    }
    if !config.tolerance.is_finite() || config.tolerance < 0.0 {
        return Err(GraphError::InvalidConfig(format!(
            "PageRank tolerance must be finite and non-negative, got {}",
            config.tolerance
        )));
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct HeapEntry {
    cost: f64,
    node: GraphId,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cost.to_bits() == other.cost.to_bits() && self.node == other.node
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap order: lower cost first, then smaller node id.
        other
            .cost
            .total_cmp(&self.cost)
            .then_with(|| other.node.cmp(&self.node))
    }
}
