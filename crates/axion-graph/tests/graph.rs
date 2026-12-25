use std::collections::{BTreeMap, BTreeSet, VecDeque};

use axion_graph::{
    value_eq, Direction, Edge, Graph, GraphCapability, GraphError, GraphId, GraphOperation,
    GraphPlanRequest, NodeFilter, PageRankConfig, PlannerRoute, PropPredicate, TraversalOptions,
    WeightSpec, CAPABILITY_NAME, CAPABILITY_VERSION, PLANNER_SLOT, SNAPSHOT_VERSION,
};
use axion_schema::Value;

fn props(pairs: Vec<(&str, Value)>) -> BTreeMap<String, Value> {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn graph_with_nodes() -> Graph {
    let mut graph = Graph::new();
    graph
        .add_node(1i64, "Person", props(vec![("age", Value::Int(30))]))
        .unwrap();
    graph
        .add_node(2i64, "Person", props(vec![("age", Value::Int(20))]))
        .unwrap();
    graph
        .add_node(3i64, "Company", props(vec![("name", Value::Text("axon".into()))]))
        .unwrap();
    graph
        .add_node("ada", "Person", props(vec![("age", Value::Int(40))]))
        .unwrap();
    graph
}

#[test]
fn validation_updates_and_deterministic_ids() {
    let mut graph = graph_with_nodes();
    assert_eq!(
        graph.node_ids(),
        vec![
            GraphId::Int(1),
            GraphId::Int(2),
            GraphId::Int(3),
            GraphId::Str("ada".into())
        ]
    );
    assert!(matches!(
        graph.add_node(1i64, "Person", BTreeMap::new()),
        Err(GraphError::NodeAlreadyExists(GraphId::Int(1)))
    ));
    assert!(matches!(
        graph.add_node("", "Person", BTreeMap::new()),
        Err(GraphError::InvalidId(_))
    ));
    assert!(matches!(
        graph.add_node("x", "", BTreeMap::new()),
        Err(GraphError::InvalidLabel(_))
    ));
    assert!(matches!(
        graph.add_node("x", "Person", props(vec![("", Value::Int(1))])),
        Err(GraphError::InvalidProperty(_))
    ));
    assert!(matches!(
        graph.add_node("x", "Person", props(vec![("f", Value::Float(f64::NAN))])),
        Err(GraphError::InvalidProperty(_))
    ));
    assert!(matches!(
        graph.add_node(
            "x",
            "Person",
            props(vec![("f", Value::Float(f64::INFINITY))])
        ),
        Err(GraphError::InvalidProperty(_))
    ));

    graph
        .add_node("negzero", "T", props(vec![("f", Value::Float(-0.0))]))
        .unwrap();
    match graph.node(&GraphId::Str("negzero".into())).unwrap().properties["f"] {
        Value::Float(f) => assert!(f.is_sign_positive() && f == 0.0),
        _ => panic!("expected float"),
    }

    assert!(matches!(
        graph.add_edge(10i64, "KNOWS", 1i64, 99i64, BTreeMap::new()),
        Err(GraphError::NodeNotFound(GraphId::Int(99)))
    ));
    graph.add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new()).unwrap();
    assert!(matches!(
        graph.add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new()),
        Err(GraphError::EdgeAlreadyExists(GraphId::Int(10)))
    ));
    assert!(matches!(
        graph.add_edge(11i64, "", 1i64, 2i64, BTreeMap::new()),
        Err(GraphError::InvalidLabel(_))
    ));
    graph
        .add_edge("e2", "WORKS_AT", 1i64, 3i64, props(vec![("w", Value::Int(5))]))
        .unwrap();

    // Mutations invalidate caches; next read rebuilds with updated label/property indexes.
    assert!(!graph.indices_ready());
    assert_eq!(
        graph.node_ids_by_label("Person"),
        vec![
            GraphId::Int(1),
            GraphId::Int(2),
            GraphId::Str("ada".into())
        ]
    );
    assert!(graph.indices_ready());
    let version = graph.version();
    graph.set_node_label(&GraphId::Int(2), "Company").unwrap();
    graph
        .set_node_properties(
            &GraphId::Int(1),
            props(vec![("age", Value::Int(31)), ("active", Value::Bool(true))]),
        )
        .unwrap();
    graph.set_edge_label(&GraphId::Int(10), "FRIEND").unwrap();
    graph
        .set_edge_properties(
            &GraphId::Int(10),
            props(vec![("since", Value::Date(19_000))]),
        )
        .unwrap();
    assert!(graph.version() > version);
    assert!(!graph.indices_ready());
    assert_eq!(
        graph.node_ids_by_label("Person"),
        vec![GraphId::Int(1), GraphId::Str("ada".into())]
    );
    assert_eq!(graph.node_ids_by_label("Company").len(), 2);
    assert_eq!(
        graph.edge_ids_by_label("FRIEND"),
        vec![GraphId::Int(10)]
    );
    assert!(graph.edge_ids_by_label("KNOWS").is_empty());
    assert_eq!(
        graph.outgoing_edge_ids(&GraphId::Int(1), Some("FRIEND")).unwrap(),
        vec![GraphId::Int(10)]
    );
    let edge = graph.edge(&GraphId::Int(10)).unwrap();
    assert_eq!(edge.properties["since"], Value::Date(19_000));
    assert!(matches!(
        graph.set_node_label(&GraphId::Int(99), "X"),
        Err(GraphError::NodeNotFound(_))
    ));
    assert!(matches!(
        graph.set_edge_label(&GraphId::Int(99), "X"),
        Err(GraphError::EdgeNotFound(_))
    ));
    assert_eq!(
        graph.stats(),
        axion_graph::GraphStats {
            node_count: 5,
            edge_count: 2,
            node_labels: 3,
            edge_labels: 2,
            indices_ready: true,
            version: graph.version(),
        }
    );
}

#[test]
fn deletions_referential_checks_and_cache_invalidation() {
    let mut graph = graph_with_nodes();
    graph.add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new()).unwrap();
    graph.add_edge(11i64, "KNOWS", 2i64, 1i64, BTreeMap::new()).unwrap();
    graph.add_edge(12i64, "WORKS_AT", 1i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(13i64, "SELF", 3i64, 3i64, BTreeMap::new()).unwrap();
    assert_eq!(
        graph.outgoing_edge_ids(&GraphId::Int(1), None).unwrap(),
        vec![GraphId::Int(10), GraphId::Int(12)]
    );

    let removed = graph.delete_edge(&GraphId::Int(10)).unwrap();
    assert_eq!(removed.id, GraphId::Int(10));
    assert!(matches!(
        graph.delete_edge(&GraphId::Int(10)),
        Err(GraphError::EdgeNotFound(_))
    ));
    // Stale CSR entries from before deletion must not be observable.
    assert_eq!(
        graph.outgoing_edge_ids(&GraphId::Int(1), None).unwrap(),
        vec![GraphId::Int(12)]
    );
    assert_eq!(
        graph.incoming_edge_ids(&GraphId::Int(2), None).unwrap(),
        Vec::<GraphId>::new()
    );

    assert_eq!(
        graph.delete_node(&GraphId::Int(1)),
        Err(GraphError::ReferentialIntegrity {
            node: GraphId::Int(1),
            incident_edges: 2
        })
    );
    assert!(graph.contains_node(&GraphId::Int(1)));

    // Cascade counts a self-loop once and removes all incident edges in id order.
    let (node, edges) = graph.delete_node_cascade(&GraphId::Int(3)).unwrap();
    assert_eq!(node.id, GraphId::Int(3));
    assert_eq!(
        edges.iter().map(|e| e.id.clone()).collect::<Vec<_>>(),
        vec![GraphId::Int(12), GraphId::Int(13)]
    );
    assert!(!graph.contains_node(&GraphId::Int(3)));
    assert_eq!(graph.edge_ids(), vec![GraphId::Int(11)]);
    graph.delete_edge(&GraphId::Int(11)).unwrap();
    assert!(graph.edge_ids().is_empty());
    assert!(matches!(
        graph.delete_node(&GraphId::Int(3)),
        Err(GraphError::NodeNotFound(_))
    ));
    // Re-adding a deleted id succeeds; the old node was fully tombstoned.
    graph.add_node(3i64, "Company", BTreeMap::new()).unwrap();
    assert!(graph.node_ids_by_label("Company").contains(&GraphId::Int(3)));
    // Delete remaining isolated nodes.
    for id in [GraphId::Int(1), GraphId::Int(2), GraphId::Int(3), GraphId::Str("ada".into())] {
        graph.delete_node(&id).unwrap();
    }
    assert!(graph.is_empty());
    assert_eq!(graph.node_count(), 0);
    assert_eq!(graph.edge_count(), 0);
}

#[test]
fn neighbors_filters_edges_and_limits_are_deterministic() {
    let mut graph = Graph::new();
    for id in 1..=6i64 {
        let label = if id % 2 == 0 { "Even" } else { "Odd" };
        graph
            .add_node(
                id,
                label,
                if id > 2 {
                    props(vec![("rank", Value::Int(id)), ("flag", Value::Bool(true))])
                } else {
                    props(vec![("rank", Value::Int(id))])
                },
            )
            .unwrap();
    }
    graph.add_edge(20i64, "R", 1i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(21i64, "R", 1i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(22i64, "R", 1i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(23i64, "S", 1i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(24i64, "R", 1i64, 1i64, BTreeMap::new()).unwrap();
    graph.add_edge(25i64, "R", 5i64, 1i64, props(vec![("w", Value::Float(2.5))])).unwrap();
    graph.add_edge(26i64, "R", 2i64, 1i64, BTreeMap::new()).unwrap();

    let one = GraphId::Int(1);
    // Outgoing CSR order: target id then edge id.
    assert_eq!(
        graph.outgoing_edge_ids(&one, Some("R")).unwrap(),
        vec![
            GraphId::Int(24),
            GraphId::Int(21),
            GraphId::Int(20),
            GraphId::Int(22)
        ]
    );
    // Incoming CSR order: source id then edge id.
    assert_eq!(
        graph.incoming_edge_ids(&one, Some("R")).unwrap(),
        vec![GraphId::Int(24), GraphId::Int(26), GraphId::Int(25)]
    );
    assert_eq!(
        graph.neighbors(&one, Direction::Out, Some("R"), None, None).unwrap(),
        vec![
            GraphId::Int(1),
            GraphId::Int(3),
            GraphId::Int(4)
        ]
    );
    assert_eq!(
        graph.neighbors(&one, Direction::In, Some("R"), None, None).unwrap(),
        vec![
            GraphId::Int(1),
            GraphId::Int(2),
            GraphId::Int(5)
        ]
    );
    assert_eq!(
        graph.neighbors(&one, Direction::Both, Some("R"), None, None).unwrap(),
        vec![
            GraphId::Int(1),
            GraphId::Int(2),
            GraphId::Int(3),
            GraphId::Int(4),
            GraphId::Int(5)
        ]
    );
    // Limit is applied after deterministic sorting/dedup.
    assert_eq!(
        graph.neighbors(&one, Direction::Out, None, None, Some(2)).unwrap(),
        vec![GraphId::Int(1), GraphId::Int(3)]
    );
    assert!(graph.neighbors(&one, Direction::Out, None, None, Some(0)).unwrap().is_empty());
    // Label + property filters; missing property behaves as Null.
    let even = NodeFilter::label("Even").with_prop("rank", PropPredicate::Ne(Value::Int(6)));
    assert_eq!(
        graph.neighbors(&one, Direction::Both, Some("R"), Some(&even), None).unwrap(),
        vec![GraphId::Int(2), GraphId::Int(4)]
    );
    let exists = NodeFilter::new().with_prop("flag", PropPredicate::Exists);
    assert_eq!(
        graph.neighbors(&one, Direction::Out, Some("R"), Some(&exists), None).unwrap(),
        vec![GraphId::Int(3), GraphId::Int(4)]
    );
    let null_eq = NodeFilter::new().with_prop("missing", PropPredicate::Eq(Value::Null));
    assert_eq!(
        graph.neighbors(&one, Direction::In, Some("R"), Some(&null_eq), None).unwrap(),
        vec![GraphId::Int(1), GraphId::Int(2), GraphId::Int(5)]
    );
    assert_eq!(
        graph.neighbors(&one, Direction::Both, Some("S"), None, None).unwrap(),
        vec![GraphId::Int(4)]
    );
    assert!(matches!(
        graph.neighbors(&GraphId::Int(99), Direction::Out, None, None, None),
        Err(GraphError::NodeNotFound(_))
    ));
    assert!(matches!(
        graph.outgoing_edge_ids(&GraphId::Int(99), None),
        Err(GraphError::NodeNotFound(_))
    ));
}

#[test]
fn bfs_and_dfs_semantics() {
    let mut graph = Graph::new();
    for id in 0..=5i64 {
        graph
            .add_node(id, if id == 4 { "Blocked" } else { "Open" }, BTreeMap::new())
            .unwrap();
    }
    graph.add_edge(100i64, "E", 0i64, 1i64, BTreeMap::new()).unwrap();
    graph.add_edge(101i64, "E", 0i64, 2i64, BTreeMap::new()).unwrap();
    graph.add_edge(102i64, "E", 1i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(103i64, "E", 2i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(104i64, "E", 3i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(105i64, "E", 0i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(106i64, "X", 1i64, 5i64, BTreeMap::new()).unwrap();
    graph.add_edge(107i64, "E", 3i64, 0i64, BTreeMap::new()).unwrap();

    let bfs = graph.bfs(&GraphId::Int(0), &TraversalOptions::new(3)).unwrap();
    assert_eq!(
        bfs.nodes,
        vec![
            axion_graph::VisitedNode { id: GraphId::Int(0), depth: 0 },
            axion_graph::VisitedNode { id: GraphId::Int(1), depth: 1 },
            axion_graph::VisitedNode { id: GraphId::Int(2), depth: 1 },
            axion_graph::VisitedNode { id: GraphId::Int(4), depth: 1 },
            axion_graph::VisitedNode { id: GraphId::Int(3), depth: 2 },
            axion_graph::VisitedNode { id: GraphId::Int(5), depth: 2 },
        ]
    );
    let depth1 = graph
        .bfs(&GraphId::Int(0), &TraversalOptions::new(1).with_edge_label("E"))
        .unwrap();
    assert_eq!(depth1.ids(), vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2), GraphId::Int(4)]);
    let filtered = graph
        .bfs(
            &GraphId::Int(0),
            &TraversalOptions::new(2)
                .with_node_filter(NodeFilter::label("Open"))
                .with_limit(2),
        )
        .unwrap();
    assert_eq!(filtered.ids(), vec![GraphId::Int(0), GraphId::Int(1)]);
    let limited = graph
        .bfs(&GraphId::Int(0), &TraversalOptions::new(5).with_limit(3))
        .unwrap();
    assert_eq!(limited.ids(), vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2)]);
    assert!(graph
        .bfs(&GraphId::Int(0), &TraversalOptions::new(5).with_limit(0))
        .unwrap()
        .nodes
        .is_empty());
    assert!(matches!(
        graph.bfs(&GraphId::Int(99), &TraversalOptions::new(1)),
        Err(GraphError::NodeNotFound(_))
    ));

    let dfs = graph.dfs(&GraphId::Int(0), &TraversalOptions::new(3)).unwrap();
    assert_eq!(
        dfs.ids(),
        vec![
            GraphId::Int(0),
            GraphId::Int(1),
            GraphId::Int(3),
            GraphId::Int(4),
            GraphId::Int(5),
            GraphId::Int(2)
        ]
    );
    let dfs_reverse = graph
        .dfs(
            &GraphId::Int(0),
            &TraversalOptions::new(2).with_direction(Direction::In),
        )
        .unwrap();
    assert_eq!(
        dfs_reverse.ids(),
        vec![
            GraphId::Int(0),
            GraphId::Int(3),
            GraphId::Int(1),
            GraphId::Int(2)
        ]
    );
    let both = graph
        .dfs(
            &GraphId::Int(0),
            &TraversalOptions::new(1).with_direction(Direction::Both),
        )
        .unwrap();
    assert_eq!(both.ids(), vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2), GraphId::Int(3), GraphId::Int(4)]);
    // Repeated calls are identical.
    assert_eq!(
        graph.dfs(&GraphId::Int(0), &TraversalOptions::new(3)).unwrap(),
        dfs
    );
}

#[test]
fn shortest_paths_unweighted_and_weighted() {
    let mut graph = Graph::new();
    for id in ["a", "b", "c", "d", "e"] {
        graph.add_node(id, "N", BTreeMap::new()).unwrap();
    }
    graph
        .add_edge("ab", "E", "a", "b", props(vec![("w", Value::Int(1))]))
        .unwrap();
    graph
        .add_edge("ac", "E", "a", "c", props(vec![("w", Value::Int(1))]))
        .unwrap();
    graph
        .add_edge("bd", "E", "b", "d", props(vec![("w", Value::Int(2))]))
        .unwrap();
    graph
        .add_edge("cd", "E", "c", "d", props(vec![("w", Value::Int(2))]))
        .unwrap();
    graph
        .add_edge("ad", "W", "a", "d", props(vec![("w", Value::Int(10))]))
        .unwrap();
    graph
        .add_edge("de", "E", "d", "e", props(vec![("w", Value::Float(0.5))]))
        .unwrap();
    graph.add_edge("ea", "E", "e", "a", BTreeMap::new()).unwrap();

    let a = GraphId::Str("a".into());
    let d = GraphId::Str("d".into());
    let e = GraphId::Str("e".into());

    let unweighted = graph
        .shortest_path(&a, &d, Some("E"), None)
        .unwrap()
        .unwrap();
    assert_eq!(unweighted.nodes, vec![a.clone(), GraphId::Str("b".into()), d.clone()]);
    assert_eq!(unweighted.edges, vec![GraphId::Str("ab".into()), GraphId::Str("bd".into())]);
    assert_eq!(unweighted.cost, 2.0);
    // Shortest unweighted path prefers the 2-hop all-edge route a->d->e over 3-hop a->b->d->e.
    assert_eq!(
        graph.shortest_path(&a, &e, None, None).unwrap().unwrap().nodes,
        vec![a.clone(), d.clone(), e.clone()]
    );
    assert_eq!(
        graph.shortest_path(&a, &e, Some("E"), None).unwrap().unwrap().nodes,
        vec![a.clone(), GraphId::Str("b".into()), d.clone(), e.clone()]
    );
    assert_eq!(
        graph.shortest_path(&a, &a, None, None).unwrap().unwrap().cost,
        0.0
    );
    assert!(graph
        .shortest_path(&a, &d, Some("NOPE"), None)
        .unwrap()
        .is_none());
    assert!(matches!(
        graph.shortest_path(&a, &GraphId::Str("zz".into()), None, None),
        Err(GraphError::NodeNotFound(_))
    ));
    let no_d = NodeFilter::new().with_prop("x", PropPredicate::Exists);
    assert!(graph.shortest_path(&a, &d, Some("E"), Some(&no_d)).unwrap().is_none());

    let weighted = graph
        .shortest_path_weighted(&a, &e, Some("E"), None, &WeightSpec::property("w"))
        .unwrap()
        .unwrap();
    assert_eq!(weighted.cost, 3.5);
    assert_eq!(weighted.nodes, vec![a.clone(), GraphId::Str("b".into()), d.clone(), e.clone()]);
    // Label filter includes the direct heavy edge; "a->d" costs 10 + 0.5 to e.
    let heavy_filtered = graph
        .shortest_path_weighted(&a, &d, Some("W"), None, &WeightSpec::property("w"))
        .unwrap()
        .unwrap();
    assert_eq!(heavy_filtered.cost, 10.0);
    // Missing weight property falls back to default.
    let with_default = graph
        .shortest_path_weighted(
            &a,
            &e,
            Some("E"),
            None,
            &WeightSpec::property("missing").with_default(0.0),
        )
        .unwrap()
        .unwrap();
    assert_eq!(with_default.cost, 0.0);
    assert!(matches!(
        graph.shortest_path_weighted(&a, &e, Some("E"), None, &WeightSpec::unit().with_default(-1.0)),
        Err(GraphError::InvalidWeight(_))
    ));

    // Invalid weight type/negative edge property is rejected deterministically.
    graph
        .add_edge("bad", "BAD", "a", "d", props(vec![("w", Value::Int(-3))]))
        .unwrap();
    assert!(matches!(
        graph.shortest_path_weighted(&a, &d, Some("BAD"), None, &WeightSpec::property("w")),
        Err(GraphError::InvalidWeight(_))
    ));
    graph
        .add_edge("bad2", "BAD", "a", "d", props(vec![("w", Value::Text("x".into()))]))
        .unwrap();
    assert!(matches!(
        graph.shortest_path_weighted(&a, &d, Some("BAD"), None, &WeightSpec::property("w")),
        Err(GraphError::InvalidWeight(_))
    ));
    // Self path ignores weights.
    assert_eq!(
        graph
            .shortest_path_weighted(&a, &a, None, None, &WeightSpec::unit())
            .unwrap()
            .unwrap()
            .cost,
        0.0
    );
}

#[test]
fn components_pagerank_and_triangles() {
    let mut graph = Graph::new();
    for id in 0..=5i64 {
        graph
            .add_node(
                id,
                if id <= 2 { "Core" } else { "Tail" },
                props(vec![("id", Value::Int(id))]),
            )
            .unwrap();
    }
    graph.add_edge(10i64, "E", 0i64, 1i64, BTreeMap::new()).unwrap();
    graph.add_edge(11i64, "E", 1i64, 2i64, BTreeMap::new()).unwrap();
    graph.add_edge(12i64, "E", 2i64, 0i64, BTreeMap::new()).unwrap();
    graph.add_edge(13i64, "E", 2i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(14i64, "E", 3i64, 4i64, BTreeMap::new()).unwrap();
    graph.add_edge(15i64, "E", 4i64, 3i64, BTreeMap::new()).unwrap();
    graph.add_edge(16i64, "E", 3i64, 3i64, BTreeMap::new()).unwrap();

    let weak = graph.weak_components(None).unwrap();
    assert_eq!(
        weak,
        vec![
            vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2), GraphId::Int(3), GraphId::Int(4)],
            vec![GraphId::Int(5)]
        ]
    );
    let strong = graph.strong_components(None).unwrap();
    assert_eq!(
        strong,
        vec![
            vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2)],
            vec![GraphId::Int(3), GraphId::Int(4)],
            vec![GraphId::Int(5)]
        ]
    );
    let core_only = graph.weak_components(Some(&NodeFilter::label("Core"))).unwrap();
    assert_eq!(
        core_only,
        vec![vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2)]]
    );
    let strong_core = graph.strong_components(Some(&NodeFilter::label("Core"))).unwrap();
    assert_eq!(
        strong_core,
        vec![vec![GraphId::Int(0), GraphId::Int(1), GraphId::Int(2)]]
    );

    let ranks = graph.page_rank(&PageRankConfig::default(), None, None).unwrap();
    assert_eq!(ranks.len(), 6);
    let total: f64 = ranks.iter().map(|(_, score)| *score).sum();
    assert!((total - 1.0).abs() < 1e-9, "rank sum {total}");
    for pair in ranks.windows(2) {
        assert!(
            pair[0].1 > pair[1].1 || (pair[0].1 == pair[1].1 && pair[0].0 < pair[1].0),
            "rank order"
        );
    }
    let core_ranks = graph
        .page_rank(&PageRankConfig::default(), None, Some(&NodeFilter::label("Core")))
        .unwrap();
    assert_eq!(core_ranks.len(), 3);
    let core_total: f64 = core_ranks.iter().map(|(_, score)| *score).sum();
    assert!((core_total - 1.0).abs() < 1e-9);

    let mut empty_graph = Graph::new();
    assert!(empty_graph
        .page_rank(&PageRankConfig::default(), None, None)
        .unwrap()
        .is_empty());
    assert!(matches!(
        graph.page_rank(
            &PageRankConfig {
                damping: 1.2,
                ..PageRankConfig::default()
            },
            None,
            None
        ),
        Err(GraphError::InvalidConfig(_))
    ));
    assert!(matches!(
        graph.page_rank(
            &PageRankConfig {
                max_iterations: 0,
                ..PageRankConfig::default()
            },
            None,
            None
        ),
        Err(GraphError::InvalidConfig(_))
    ));
    assert!(matches!(
        graph.page_rank(
            &PageRankConfig {
                tolerance: f64::NAN,
                ..PageRankConfig::default()
            },
            None,
            None
        ),
        Err(GraphError::InvalidConfig(_))
    ));

    // Triangles: 0-1, 1-2, 2-0 is the only triangle (3-4 pair and self-loop ignored).
    assert_eq!(graph.triangle_count(None).unwrap(), 1);
    assert_eq!(
        graph
            .triangle_count(Some(&NodeFilter::label("Core")))
            .unwrap(),
        1
    );
    let mut clique = Graph::new();
    for id in 0..4i64 {
        clique.add_node(id, "K", BTreeMap::new()).unwrap();
    }
    for i in 0..4i64 {
        for j in 0..4i64 {
            if i != j {
                clique.add_edge((i * 4 + j) as i64, "E", i, j, BTreeMap::new()).unwrap();
            }
        }
    }
    assert_eq!(clique.triangle_count(None).unwrap(), 4);
    assert_eq!(Graph::new().triangle_count(None).unwrap(), 0);
}

#[test]
fn incremental_mutations_reindex_matches_fresh_graph() {
    let mut graph = Graph::new();
    for id in 0..6i64 {
        graph
            .add_node(id, if id % 2 == 0 { "Even" } else { "Odd" }, BTreeMap::new())
            .unwrap();
    }
    for id in 0..8i64 {
        graph
            .add_edge(
                100 + id,
                "E",
                id % 6,
                (id * 2 + 1) % 6,
                props(vec![("w", Value::Int(id + 1))]),
            )
            .unwrap();
    }
    // Exercise every cache-invalidating mutation path, including lazy rebuilds between edits.
    let _ = graph.neighbors(&GraphId::Int(0), Direction::Out, None, None, None).unwrap();
    graph.set_node_label(&GraphId::Int(1), "Even").unwrap();
    let _ = graph.bfs(&GraphId::Int(0), &TraversalOptions::new(2)).unwrap();
    graph
        .set_node_properties(&GraphId::Int(2), props(vec![("marked", Value::Bool(true))]))
        .unwrap();
    graph.set_edge_label(&GraphId::Int(100), "F").unwrap();
    graph
        .set_edge_properties(&GraphId::Int(101), props(vec![("w", Value::Int(9))]))
        .unwrap();
    let _ = graph.weak_components(None).unwrap();
    graph.delete_edge(&GraphId::Int(102)).unwrap();
    let _ = graph.strong_components(None).unwrap();
    graph.delete_node_cascade(&GraphId::Int(3)).unwrap();
    let _ = graph.triangle_count(None).unwrap();
    graph
        .add_node(3i64, "Replacement", props(vec![("marked", Value::Bool(true))]))
        .unwrap();
    graph
        .add_edge(200i64, "NEW", 3i64, 0i64, props(vec![("w", Value::Float(0.5))]))
        .unwrap();
    graph.add_edge(201i64, "NEW", 0i64, 3i64, BTreeMap::new()).unwrap();

    let mut fresh = Graph::new();
    for node in graph.nodes() {
        fresh
            .add_node(node.id.clone(), node.label.clone(), node.properties.clone())
            .unwrap();
    }
    for edge in graph.edges() {
        fresh
            .add_edge(
                edge.id.clone(),
                edge.label.clone(),
                edge.from.clone(),
                edge.to.clone(),
                edge.properties.clone(),
            )
            .unwrap();
    }
    assert_eq!(graph, fresh);
    assert_eq!(graph.encode_snapshot(), fresh.encode_snapshot());

    graph.rebuild_indices();
    let start = GraphId::Int(0);
    let options = TraversalOptions::new(3);
    assert_eq!(graph.neighbors(&start, Direction::Both, None, None, None).unwrap(), fresh.neighbors(&start, Direction::Both, None, None, None).unwrap());
    assert_eq!(graph.bfs(&start, &options).unwrap(), fresh.bfs(&start, &options).unwrap());
    assert_eq!(graph.dfs(&start, &options).unwrap(), fresh.dfs(&start, &options).unwrap());
    assert_eq!(graph.weak_components(None).unwrap(), fresh.weak_components(None).unwrap());
    assert_eq!(graph.strong_components(None).unwrap(), fresh.strong_components(None).unwrap());
    assert_eq!(graph.triangle_count(None).unwrap(), fresh.triangle_count(None).unwrap());
    assert_eq!(
        graph.page_rank(&PageRankConfig::default(), None, None).unwrap(),
        fresh.page_rank(&PageRankConfig::default(), None, None).unwrap()
    );
    assert_eq!(
        graph
            .shortest_path_weighted(&start, &GraphId::Int(3), None, None, &WeightSpec::property("w"))
            .unwrap()
            .map(|p| p.nodes),
        fresh
            .shortest_path_weighted(&start, &GraphId::Int(3), None, None, &WeightSpec::property("w"))
            .unwrap()
            .map(|p| p.nodes)
    );
}

#[test]
fn capability_metadata_and_planner_hook() {
    let capability = GraphCapability::new();
    assert_eq!(capability, GraphCapability);
    assert_eq!(capability, axion_graph::graph_capability());
    assert_eq!(CAPABILITY_NAME, "graph");
    assert_eq!(CAPABILITY_VERSION, 1);
    assert_eq!(PLANNER_SLOT, "Graph");
    assert_eq!(capability.name(), "graph");
    assert_eq!(capability.version(), 1);
    assert_eq!(capability.snapshot_version(), SNAPSHOT_VERSION);
    assert_eq!(capability.operations(), GraphOperation::ALL);
    for op in GraphOperation::ALL {
        assert!(capability.supports(*op));
        assert!(!op.name().is_empty());
        let hint = capability.plan(&GraphPlanRequest {
            operation: *op,
            has_label_filter: true,
            has_property_filter: true,
            weighted: *op == GraphOperation::ShortestPathWeighted,
        });
        assert_eq!(hint.capability, "graph");
        assert_eq!(hint.backend, "Graph");
        assert_eq!(hint.route, PlannerRoute::Graph);
        assert!(!hint.algorithm.is_empty());
        assert!(!hint.reason.is_empty());
    }
}

// --- independent naive oracle / seeded fuzz checks ---

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn naive_adjacency(graph: &Graph) -> (BTreeMap<GraphId, Vec<GraphId>>, BTreeMap<GraphId, Vec<GraphId>>) {
    let mut out: BTreeMap<GraphId, Vec<GraphId>> = graph
        .node_ids()
        .into_iter()
        .map(|id| (id, Vec::new()))
        .collect();
    let mut incoming = out.clone();
    for edge in graph.edges() {
        out.get_mut(&edge.from).unwrap().push(edge.to.clone());
        incoming.get_mut(&edge.to).unwrap().push(edge.from.clone());
    }
    for neighbors in out.values_mut() {
        neighbors.sort();
    }
    for neighbors in incoming.values_mut() {
        neighbors.sort();
    }
    (out, incoming)
}

fn naive_bfs_distances(
    start: &GraphId,
    out: &BTreeMap<GraphId, Vec<GraphId>>,
    max_depth: usize,
) -> BTreeMap<GraphId, usize> {
    let mut dist = BTreeMap::new();
    let mut queue = VecDeque::new();
    dist.insert(start.clone(), 0usize);
    queue.push_back(start.clone());
    while let Some(node) = queue.pop_front() {
        let depth = dist[&node];
        if depth >= max_depth {
            continue;
        }
        for next in &out[&node] {
            if !dist.contains_key(next) {
                dist.insert(next.clone(), depth + 1);
                queue.push_back(next.clone());
            }
        }
    }
    dist
}

fn naive_dfs_preorder(
    node: &GraphId,
    depth: usize,
    max_depth: usize,
    out: &BTreeMap<GraphId, Vec<GraphId>>,
    visited: &mut BTreeSet<GraphId>,
    order: &mut Vec<(GraphId, usize)>,
) {
    if !visited.insert(node.clone()) {
        return;
    }
    order.push((node.clone(), depth));
    if depth >= max_depth {
        return;
    }
    for next in &out[node] {
        naive_dfs_preorder(next, depth + 1, max_depth, out, visited, order);
    }
}

fn naive_shortest_hops(
    from: &GraphId,
    to: &GraphId,
    out: &BTreeMap<GraphId, Vec<GraphId>>,
) -> Option<usize> {
    let dist = naive_bfs_distances(from, out, usize::MAX);
    dist.get(to).copied()
}

fn naive_dijkstra(
    from: &GraphId,
    to: &GraphId,
    graph: &Graph,
    weight_key: &str,
) -> Option<f64> {
    let mut dist: BTreeMap<GraphId, f64> = BTreeMap::new();
    let mut settled: BTreeSet<GraphId> = BTreeSet::new();
    dist.insert(from.clone(), 0.0);
    loop {
        let next = dist
            .iter()
            .filter(|(id, _)| !settled.contains(*id))
            .min_by(|a, b| a.1.total_cmp(b.1).then_with(|| a.0.cmp(b.0)))
            .map(|(id, cost)| (id.clone(), *cost));
        let Some((node, cost)) = next else { break };
        settled.insert(node.clone());
        if &node == to {
            return Some(cost);
        }
        for edge in graph.edges() {
            if edge.from != node {
                continue;
            }
            let weight = match edge.properties.get(weight_key) {
                Some(Value::Int(v)) => *v as f64,
                Some(Value::Float(v)) => *v,
                None => 1.0,
                _ => panic!("unexpected weight"),
            };
            let candidate = cost + weight;
            let better = dist
                .get(&edge.to)
                .map_or(true, |old| candidate < *old);
            if better {
                dist.insert(edge.to.clone(), candidate);
            }
        }
    }
    None
}

fn naive_weak_components(
    node_ids: &[GraphId],
    edges: &[(GraphId, GraphId)],
) -> Vec<Vec<GraphId>> {
    let mut adjacency: BTreeMap<GraphId, BTreeSet<GraphId>> = node_ids
        .iter()
        .map(|id| (id.clone(), BTreeSet::new()))
        .collect();
    for (from, to) in edges {
        if from != to {
            adjacency.get_mut(from).unwrap().insert(to.clone());
            adjacency.get_mut(to).unwrap().insert(from.clone());
        }
    }
    let mut visited = BTreeSet::new();
    let mut components = Vec::new();
    for start in node_ids {
        if !visited.insert(start.clone()) {
            continue;
        }
        let mut comp = Vec::new();
        let mut stack = vec![start.clone()];
        while let Some(node) = stack.pop() {
            comp.push(node.clone());
            for next in &adjacency[&node] {
                if visited.insert(next.clone()) {
                    stack.push(next.clone());
                }
            }
        }
        comp.sort();
        components.push(comp);
    }
    components.sort_by(|a, b| a.first().cmp(&b.first()));
    components
}

fn naive_triangles(node_ids: &[GraphId], edges: &[(GraphId, GraphId)]) -> u64 {
    let mut adjacency: BTreeMap<GraphId, BTreeSet<GraphId>> = node_ids
        .iter()
        .map(|id| (id.clone(), BTreeSet::new()))
        .collect();
    for (from, to) in edges {
        if from != to {
            adjacency.get_mut(from).unwrap().insert(to.clone());
            adjacency.get_mut(to).unwrap().insert(from.clone());
        }
    }
    let mut count = 0;
    for i in 0..node_ids.len() {
        for j in (i + 1)..node_ids.len() {
            if !adjacency[&node_ids[i]].contains(&node_ids[j]) {
                continue;
            }
            for k in (j + 1)..node_ids.len() {
                if adjacency[&node_ids[i]].contains(&node_ids[k])
                    && adjacency[&node_ids[j]].contains(&node_ids[k])
                {
                    count += 1;
                }
            }
        }
    }
    count
}

#[test]
fn seeded_fuzz_matches_naive_oracles() {
    for seed in [1u64, 7, 42, 99, 2026] {
        let mut rng = Rng(seed);
        let n = 24 + (rng.below(8) as usize);
        let mut graph = Graph::new();
        let mut node_ids = Vec::new();
        for i in 0..n {
            let id = if i % 7 == 0 {
                GraphId::Str(format!("n{i}"))
            } else {
                GraphId::Int(i as i64)
            };
            graph
                .add_node(
                    id.clone(),
                    if i % 3 == 0 { "A" } else { "B" },
                    props(vec![("i", Value::Int(i as i64))]),
                )
                .unwrap();
            node_ids.push(id);
        }
        node_ids.sort();

        let edge_total = (n * 3) + rng.below(n as u64) as usize;
        let mut edges = Vec::new();
        for e in 0..edge_total {
            let from = node_ids[rng.below(n as u64) as usize].clone();
            let to = node_ids[rng.below(n as u64) as usize].clone();
            let weight = Value::Float(1.0 + rng.below(5) as f64);
            graph
                .add_edge(
                    format!("e{e}"),
                    if e % 4 == 0 { "W" } else { "E" },
                    from.clone(),
                    to.clone(),
                    props(vec![("w", weight), ("tag", Value::Int((e % 3) as i64))]),
                )
                .unwrap();
            edges.push((from, to));
        }

        let (out, incoming) = naive_adjacency(&graph);
        let starts = [node_ids[0].clone(), node_ids[n / 2].clone(), node_ids[n - 1].clone()];

        for start in &starts {
            for max_depth in [0usize, 2, 4] {
                let options = TraversalOptions::new(max_depth);
                let bfs = graph.bfs(start, &options).unwrap();
                let got: BTreeMap<_, _> = bfs
                    .nodes
                    .iter()
                    .map(|v| (v.id.clone(), v.depth))
                    .collect();
                let expected = naive_bfs_distances(start, &out, max_depth);
                assert_eq!(got, expected, "seed {seed} bfs from {start:?} depth {max_depth}");

                let dfs = graph.dfs(start, &options).unwrap();
                let mut expected_order = Vec::new();
                let mut visited = BTreeSet::new();
                naive_dfs_preorder(
                    start,
                    0,
                    max_depth,
                    &out,
                    &mut visited,
                    &mut expected_order,
                );
                let got_order: Vec<(GraphId, usize)> = dfs
                    .nodes
                    .iter()
                    .map(|v| (v.id.clone(), v.depth))
                    .collect();
                assert_eq!(got_order, expected_order, "seed {seed} dfs from {start:?} depth {max_depth}");

                // Limit yields a deterministic prefix of the full traversal.
                let limited = graph
                    .dfs(start, &TraversalOptions::new(max_depth).with_limit(5))
                    .unwrap();
                assert_eq!(
                    limited.nodes,
                    dfs.nodes.iter().take(5).cloned().collect::<Vec<_>>()
                );
            }

            // 1-hop neighbors match naive adjacency.
            let expected_out: BTreeSet<GraphId> = out[start].iter().cloned().collect();
            let got_out: BTreeSet<GraphId> = graph
                .neighbors(start, Direction::Out, None, None, None)
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(got_out, expected_out, "seed {seed} neighbors from {start:?}");
            let expected_in: BTreeSet<GraphId> = incoming[start].iter().cloned().collect();
            let got_in: BTreeSet<GraphId> = graph
                .neighbors(start, Direction::In, None, None, None)
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(got_in, expected_in);

            for target in &starts {
                let expected_hops = naive_shortest_hops(start, target, &out);
                let path = graph.shortest_path(start, target, None, None).unwrap();
                match (expected_hops, path) {
                    (None, None) => {}
                    (Some(hops), Some(path)) => {
                        assert_eq!(path.edges.len(), hops);
                        assert_eq!(path.nodes.first(), Some(start));
                        assert_eq!(path.nodes.last(), Some(target));
                        assert_eq!(path.nodes.len(), hops + 1);
                        for (i, edge_id) in path.edges.iter().enumerate() {
                            let edge = graph.edge(edge_id).unwrap();
                            assert_eq!(&edge.from, &path.nodes[i]);
                            assert_eq!(&edge.to, &path.nodes[i + 1]);
                        }
                    }
                    (expected, path) => panic!("seed {seed} shortest mismatch {expected:?} {path:?}"),
                }

                let expected_cost = naive_dijkstra(start, target, &graph, "w");
                let weighted = graph
                    .shortest_path_weighted(
                        start,
                        target,
                        None,
                        None,
                        &WeightSpec::property("w").with_default(1.0),
                    )
                    .unwrap();
                match (expected_cost, weighted) {
                    (None, None) => {}
                    (Some(cost), Some(path)) => {
                        assert!(
                            (path.cost - cost).abs() < 1e-9,
                            "seed {seed} dijkstra cost {} != {cost}",
                            path.cost
                        );
                        let mut sum = 0.0;
                        for (i, edge_id) in path.edges.iter().enumerate() {
                            let edge = graph.edge(edge_id).unwrap();
                            assert_eq!(&edge.from, &path.nodes[i]);
                            assert_eq!(&edge.to, &path.nodes[i + 1]);
                            sum += match edge.properties.get("w") {
                                Some(Value::Int(v)) => *v as f64,
                                Some(Value::Float(v)) => *v,
                                None => 1.0,
                                _ => panic!("weight"),
                            };
                        }
                        assert!((sum - path.cost).abs() < 1e-9);
                    }
                    (expected, path) => panic!("seed {seed} weighted mismatch {expected:?} {path:?}"),
                }
            }
        }

        // Components and triangles against naive implementations.
        assert_eq!(
            graph.weak_components(None).unwrap(),
            naive_weak_components(&node_ids, &edges)
        );
        let strong = graph.strong_components(None).unwrap();
        assert_eq!(
            strong.iter().flatten().cloned().collect::<BTreeSet<_>>(),
            node_ids.iter().cloned().collect::<BTreeSet<_>>()
        );
        // Every SCC must be strongly connected and maximal wrt the naive reachability relation.
        for component in &strong {
            let set: BTreeSet<_> = component.iter().cloned().collect();
            for node in component {
                let reach = naive_bfs_distances(node, &out, usize::MAX)
                    .into_keys()
                    .collect::<BTreeSet<_>>();
                let reverse_reach = naive_bfs_distances(node, &incoming, usize::MAX)
                    .into_keys()
                    .collect::<BTreeSet<_>>();
                let scc: BTreeSet<_> = reach.intersection(&reverse_reach).cloned().collect();
                assert_eq!(scc, set, "seed {seed} scc for {node:?}");
            }
        }
        assert_eq!(
            graph.triangle_count(None).unwrap(),
            naive_triangles(&node_ids, &edges)
        );

        // PageRank matches independent power iteration.
        let config = PageRankConfig {
            damping: 0.85,
            max_iterations: 200,
            tolerance: 1e-13,
        };
        let ranked = graph.page_rank(&config, None, None).unwrap();
        let got: BTreeMap<GraphId, f64> = ranked.into_iter().collect();
        let mut expected: BTreeMap<GraphId, f64> =
            node_ids.iter().map(|id| (id.clone(), 1.0 / n as f64)).collect();
        for _ in 0..400 {
            let mut next: BTreeMap<GraphId, f64> =
                node_ids.iter().map(|id| (id.clone(), (1.0 - 0.85) / n as f64)).collect();
            let mut dangling = 0.0;
            for id in &node_ids {
                if out[id].is_empty() {
                    dangling += expected[id];
                }
            }
            let dangling_share = 0.85 * dangling / n as f64;
            for score in next.values_mut() {
                *score += dangling_share;
            }
            for id in &node_ids {
                if out[id].is_empty() {
                    continue;
                }
                let share = 0.85 * expected[id] / out[id].len() as f64;
                for target in &out[id] {
                    *next.get_mut(target).unwrap() += share;
                }
            }
            expected = next;
        }
        for id in &node_ids {
            assert!(
                (got[id] - expected[id]).abs() < 1e-9,
                "seed {seed} pagerank {id:?}: {} vs {}",
                got[id],
                expected[id]
            );
        }

        // Snapshot roundtrip and deterministic canonical encoding.
        let bytes = graph.encode_snapshot();
        let decoded = Graph::decode_snapshot(&bytes).unwrap();
        assert_eq!(decoded, graph);
        assert_eq!(decoded.encode_snapshot(), bytes);
        // Queries work after reload (indices rebuild) and produce identical answers.
        let mut reopened = decoded;
        assert_eq!(
            reopened.bfs(&node_ids[0], &TraversalOptions::new(3)).unwrap(),
            graph.bfs(&node_ids[0], &TraversalOptions::new(3)).unwrap()
        );
    }
}

#[test]
fn edge_value_equality_is_strictly_typed() {
    assert!(value_eq(&Value::Null, &Value::Null));
    assert!(value_eq(&Value::Int(1), &Value::Int(1)));
    assert!(!value_eq(&Value::Int(1), &Value::Float(1.0)));
    assert!(value_eq(
        &Value::Blob(vec![1, 2]),
        &Value::Blob(vec![1, 2])
    ));
    assert!(!value_eq(
        &Value::Timestamp(1),
        &Value::Timestamp(2)
    ));
    let _ = std::mem::size_of::<Edge>();
}
