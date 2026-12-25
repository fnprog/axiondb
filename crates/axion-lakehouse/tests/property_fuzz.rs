use std::collections::BTreeMap;

use axion_columnar::{AggFunc, ColumnPredicate, FilterExpr};
use axion_lakehouse::{
    rows_from_batch, ColumnSpec, Lakehouse, MemoryObjectStore, TableRef,
};
use axion_schema::{cmp_value, ColumnType, Value};

struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(7))
    }
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn bool(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

fn base_schema() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("name", ColumnType::Text, false),
        ColumnSpec::new("score", ColumnType::Float, true),
        ColumnSpec::new("flag", ColumnType::Bool, true),
    ]
}

fn sample_value(rng: &mut Lcg, ty: ColumnType, nullable: bool) -> Value {
    if nullable && rng.below(4) == 0 {
        return Value::Null;
    }
    match ty {
        ColumnType::Int => Value::Int(rng.below(41) as i64 - 20),
        ColumnType::Float => Value::Float((rng.below(41) as f64 - 20.0) / 2.0),
        ColumnType::Bool => Value::Bool(rng.bool()),
        ColumnType::Text => {
            let words = ["alpha", "beta", "", "gamma", "z"];
            Value::Text(words[rng.below(words.len() as u64) as usize].to_string())
        }
        _ => unreachable!(),
    }
}

fn random_row(rng: &mut Lcg, schema: &[ColumnSpec]) -> Vec<Value> {
    let mut row = Vec::with_capacity(schema.len());
    for (idx, spec) in schema.iter().enumerate() {
        if idx == 0 {
            row.push(Value::Int(1 + rng.below(25) as i64));
        } else {
            row.push(sample_value(rng, spec.col_type, spec.nullable));
        }
    }
    row
}

fn default_for(ty: ColumnType) -> Value {
    match ty {
        ColumnType::Int => Value::Int(3),
        ColumnType::Float => Value::Float(-1.5),
        ColumnType::Bool => Value::Bool(true),
        ColumnType::Text => Value::Text("dflt".to_string()),
        _ => unreachable!(),
    }
}

fn rand_leaf(rng: &mut Lcg, schema: &[ColumnSpec]) -> ColumnPredicate {
    let col = rng.below(schema.len() as u64) as usize;
    let spec = &schema[col];
    if rng.below(6) == 0 {
        return if rng.bool() {
            ColumnPredicate::IsNull(col)
        } else {
            ColumnPredicate::IsNotNull(col)
        };
    }
    let value = sample_value(rng, spec.col_type, spec.nullable);
    match rng.below(6) {
        0 => ColumnPredicate::Eq(col, value),
        1 => ColumnPredicate::Neq(col, value),
        2 => ColumnPredicate::Lt(col, value),
        3 => ColumnPredicate::Le(col, value),
        4 => ColumnPredicate::Gt(col, value),
        _ => ColumnPredicate::Ge(col, value),
    }
}

fn rand_filter(rng: &mut Lcg, schema: &[ColumnSpec], depth: usize) -> FilterExpr {
    if depth >= 2 || rng.below(10) < 6 {
        return FilterExpr::pred(rand_leaf(rng, schema));
    }
    let children = (0..(1 + rng.below(3)))
        .map(|_| rand_filter(rng, schema, depth + 1))
        .collect();
    match rng.below(3) {
        0 => FilterExpr::and(children),
        1 => FilterExpr::or(children),
        _ => FilterExpr::not(rand_filter(rng, schema, depth + 1)),
    }
}

fn oracle_pred(pred: &ColumnPredicate, row: &[Value]) -> Option<bool> {
    let (col, op) = match pred {
        ColumnPredicate::Eq(c, _) => (*c, "eq"),
        ColumnPredicate::Neq(c, _) => (*c, "ne"),
        ColumnPredicate::Lt(c, _) => (*c, "lt"),
        ColumnPredicate::Le(c, _) => (*c, "le"),
        ColumnPredicate::Gt(c, _) => (*c, "gt"),
        ColumnPredicate::Ge(c, _) => (*c, "ge"),
        ColumnPredicate::IsNull(c) => return Some(row[*c].is_null()),
        ColumnPredicate::IsNotNull(c) => return Some(!row[*c].is_null()),
        _ => return None,
    };
    let rhs = match pred {
        ColumnPredicate::Eq(_, v)
        | ColumnPredicate::Neq(_, v)
        | ColumnPredicate::Lt(_, v)
        | ColumnPredicate::Le(_, v)
        | ColumnPredicate::Gt(_, v)
        | ColumnPredicate::Ge(_, v) => v,
        _ => unreachable!(),
    };
    if row[col].is_null() || rhs.is_null() {
        return None;
    }
    let ord = cmp_value(&row[col], rhs);
    Some(match op {
        "eq" => ord == std::cmp::Ordering::Equal,
        "ne" => ord != std::cmp::Ordering::Equal,
        "lt" => ord == std::cmp::Ordering::Less,
        "le" => ord != std::cmp::Ordering::Greater,
        "gt" => ord == std::cmp::Ordering::Greater,
        "ge" => ord != std::cmp::Ordering::Less,
        _ => unreachable!(),
    })
}

fn oracle_filter(expr: &FilterExpr, row: &[Value]) -> Option<bool> {
    match expr {
        FilterExpr::Pred(p) => oracle_pred(p, row),
        FilterExpr::Not(inner) => oracle_filter(inner, row).map(|v| !v),
        FilterExpr::And(children) => {
            let mut acc = Some(true);
            for child in children {
                acc = match (acc, oracle_filter(child, row)) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
            }
            acc
        }
        FilterExpr::Or(children) => {
            let mut acc = Some(false);
            for child in children {
                acc = match (acc, oracle_filter(child, row)) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                };
            }
            acc
        }
        _ => None,
    }
}

#[derive(Clone, PartialEq, Eq)]
struct State {
    schema: Vec<ColumnSpec>,
    rows: BTreeMap<i64, Vec<Value>>,
}

impl State {
    fn sorted_rows(&self) -> Vec<Vec<Value>> {
        self.rows.values().cloned().collect()
    }
}

fn verify_state(
    lh: &mut Lakehouse<MemoryObjectStore>,
    table: &str,
    r: &TableRef,
    expected: &State,
) {
    let scan = lh.scan_rows(table, r).unwrap();
    assert_eq!(scan.schema, expected.schema);
    assert_eq!(scan.rows, expected.sorted_rows());
}

#[test]
fn randomized_lakehouse_mutations_branches_tags_and_time_travel_match_oracle() {
    for seed in 0..5u64 {
        let mut rng = Lcg::new(0x1A4E + seed);
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        let table = "items";
        let schema = base_schema();
        lh.create_table(table, schema.clone(), "id").unwrap();
        let empty = State {
            schema: schema.clone(),
            rows: BTreeMap::new(),
        };
        let mut branches: BTreeMap<String, State> = BTreeMap::new();
        let mut branch_ids: BTreeMap<String, u64> = BTreeMap::new();
        branches.insert("main".to_string(), empty.clone());
        branch_ids.insert("main".to_string(), 1);
        let mut tags: BTreeMap<String, (u64, State)> = BTreeMap::new();
        let mut snapshots: BTreeMap<u64, State> = BTreeMap::new();
        snapshots.insert(1, empty);
        let mut column_seq = 0usize;
        let mut tag_seq = 0usize;
        let mut branch_seq = 0usize;

        for step in 0..90 {
            let branch = branches.keys().nth(rng.below(branches.len() as u64) as usize).unwrap().clone();
            let cur = branches.get(&branch).unwrap().clone();
            let op = rng.below(12);
            let commit: bool;
            match op {
                0..=2 => {
                    // Append with possible duplicate keys (must atomically reject).
                    let rows: Vec<Vec<Value>> = (0..rng.below(5))
                        .map(|_| random_row(&mut rng, &cur.schema))
                        .collect();
                    let mut candidate = cur.clone();
                    let mut seen = std::collections::BTreeSet::new();
                    let mut duplicate = false;
                    for row in &rows {
                        let id = match row[0] {
                            Value::Int(v) => v,
                            _ => unreachable!(),
                        };
                        if candidate.rows.contains_key(&id) || !seen.insert(id) {
                            duplicate = true;
                            break;
                        }
                        candidate.rows.insert(id, row.clone());
                    }
                    let result = lh.append_rows(table, &branch, rows);
                    if duplicate {
                        assert!(matches!(result, Err(axion_lakehouse::LakehouseError::DuplicateKey)));
                        commit = false;
                    } else {
                        let id = result.unwrap();
                        if candidate != cur {
                            snapshots.insert(id, candidate.clone());
                            branches.insert(branch.clone(), candidate.clone());
                            branch_ids.insert(branch.clone(), id);
                            commit = true;
                        } else {
                            assert_eq!(id, *branch_ids.get(&branch).unwrap());
                            commit = false;
                        }
                    }
                }
                3..=5 => {
                    // Upsert; duplicate ids in one batch resolve last-write-wins.
                    let rows: Vec<Vec<Value>> = (0..rng.below(5))
                        .map(|_| random_row(&mut rng, &cur.schema))
                        .collect();
                    let mut candidate = cur.clone();
                    for row in &rows {
                        if let Value::Int(id) = row[0] {
                            candidate.rows.insert(id, row.clone());
                        }
                    }
                    let nonempty = !rows.is_empty();
                    let id = lh.upsert_rows(table, &branch, rows).unwrap();
                    if nonempty {
                        snapshots.insert(id, candidate.clone());
                        branches.insert(branch.clone(), candidate);
                        branch_ids.insert(branch.clone(), id);
                        commit = true;
                    } else {
                        assert_eq!(id, *branch_ids.get(&branch).unwrap());
                        commit = false;
                    }
                }
                6..=7 => {
                    let keys: Vec<Value> = (0..rng.below(4))
                        .map(|_| Value::Int(1 + rng.below(30) as i64))
                        .collect();
                    let mut candidate = cur.clone();
                    if !keys.is_empty() {
                        for key in &keys {
                            if let Value::Int(id) = key {
                                candidate.rows.remove(id);
                            }
                        }
                    }
                    let nonempty = !keys.is_empty();
                    let id = lh.delete_keys(table, &branch, keys).unwrap();
                    if nonempty {
                        // Even a delete that removes no existing keys commits a new manifest.
                        snapshots.insert(id, candidate.clone());
                        branches.insert(branch.clone(), candidate);
                        branch_ids.insert(branch.clone(), id);
                        commit = true;
                    } else {
                        assert_eq!(id, *branch_ids.get(&branch).unwrap());
                        commit = false;
                    }
                }
                8 if branches.len() < 6 => {
                    // Create a new branch from a random branch/tag/snapshot.
                    let name = format!("b{}", branch_seq);
                    branch_seq += 1;
                    let choice = rng.below(3);
                    let (source_ref, source_state) = match choice {
                        0 => {
                            let src = branches.keys().nth(rng.below(branches.len() as u64) as usize).unwrap().clone();
                            (TableRef::branch(src.clone()), branches.get(&src).unwrap().clone())
                        }
                        1 if !tags.is_empty() => {
                            let tag = tags.keys().nth(rng.below(tags.len() as u64) as usize).unwrap().clone();
                            (TableRef::tag(tag.clone()), tags.get(&tag).unwrap().1.clone())
                        }
                        _ => {
                            let sid = *snapshots.keys().nth(rng.below(snapshots.len() as u64) as usize).unwrap();
                            (TableRef::snapshot(sid), snapshots.get(&sid).unwrap().clone())
                        }
                    };
                    lh.create_branch(table, &name, &source_ref).unwrap();
                    let head_id = lh.resolve_manifest(table, &source_ref).unwrap().id;
                    branch_ids.insert(name.clone(), head_id);
                    branches.insert(name, source_state);
                    commit = false;
                }
                9 if tags.len() < 8 => {
                    let name = format!("t{}", tag_seq);
                    tag_seq += 1;
                    let sid = *snapshots.keys().nth(rng.below(snapshots.len() as u64) as usize).unwrap();
                    lh.create_tag(table, &name, &TableRef::snapshot(sid)).unwrap();
                    tags.insert(name, (sid, snapshots.get(&sid).unwrap().clone()));
                    commit = false;
                }
                10 if column_seq < 4 => {
                    let name = format!("extra{}", column_seq);
                    column_seq += 1;
                    let ty = match rng.below(4) {
                        0 => ColumnType::Int,
                        1 => ColumnType::Float,
                        2 => ColumnType::Bool,
                        _ => ColumnType::Text,
                    };
                    let nullable = rng.bool();
                    let mut spec = ColumnSpec::new(name.clone(), ty, nullable);
                    let default = if !nullable || rng.bool() {
                        let d = default_for(ty);
                        spec.default = Some(d.clone());
                        Some(d)
                    } else {
                        None
                    };
                    let id = lh.add_column(table, &branch, spec.clone()).unwrap();
                    let mut candidate = cur.clone();
                    candidate.schema.push(spec);
                    for row in candidate.rows.values_mut() {
                        row.push(default.clone().unwrap_or(Value::Null));
                    }
                    snapshots.insert(id, candidate.clone());
                    branches.insert(branch.clone(), candidate);
                    branch_ids.insert(branch.clone(), id);
                    commit = true;
                }
                _ => {
                    // Query-only step: validate filters/projections/aggregates below.
                    commit = false;
                }
            }
            let _ = commit;

            // Verify the mutated branch and a random historical reference.
            let branch_state = branches.get(&branch).unwrap().clone();
            verify_state(&mut lh, table, &TableRef::branch(branch.clone()), &branch_state);
            let head_id = lh.resolve_manifest(table, &TableRef::branch(&branch)).unwrap().id;
            assert_eq!(head_id, *branch_ids.get(&branch).unwrap(), "seed={seed} step={step}");

            let filter_branch = branches.keys().nth(rng.below(branches.len() as u64) as usize).unwrap().clone();
            let state = branches.get(&filter_branch).unwrap().clone();
            let expr = rand_filter(&mut rng, &state.schema, 0);
            let expected_rows: Vec<Vec<Value>> = state
                .sorted_rows()
                .into_iter()
                .filter(|row| oracle_filter(&expr, row) == Some(true))
                .collect();
            let scan_batch = lh
                .scan_batch(table, &TableRef::branch(&filter_branch), Some(&expr), None)
                .unwrap();
            assert_eq!(
                rows_from_batch(&scan_batch),
                expected_rows,
                "filter mismatch seed={seed} step={step} branch={filter_branch} expr={expr:?}"
            );
            let proj: Vec<String> = state
                .schema
                .iter()
                .enumerate()
                .filter(|(i, _)| *i == 0 || rng.bool())
                .map(|(_, c)| c.name.clone())
                .collect();
            let projected = lh
                .scan_batch(table, &TableRef::branch(&filter_branch), Some(&expr), Some(&proj))
                .unwrap();
            let proj_rows: Vec<Vec<Value>> = expected_rows
                .iter()
                .map(|row| {
                    proj.iter()
                        .map(|name| {
                            let idx = state.schema.iter().position(|c| &c.name == name).unwrap();
                            row[idx].clone()
                        })
                        .collect()
                })
                .collect();
            assert_eq!(rows_from_batch(&projected), proj_rows);

            // Aggregate over the same filtered state against a row oracle.
            let aggs = vec![
                AggFunc::Count,
                AggFunc::Sum(2),
                AggFunc::Min(2),
                AggFunc::Max(2),
                AggFunc::Avg(2),
            ];
            let got = lh
                .aggregate(table, &TableRef::branch(&filter_branch), Some(&expr), &aggs)
                .unwrap();
            let mut count = 0i64;
            let mut sum = 0.0f64;
            let mut float_count = 0usize;
            let mut min: Option<Value> = None;
            let mut max: Option<Value> = None;
            for row in &expected_rows {
                count += 1;
                let v = &row[2];
                if !v.is_null() {
                    let f = match v {
                        Value::Float(f) => *f,
                        Value::Int(i) => *i as f64,
                        _ => unreachable!(),
                    };
                    sum += f;
                    float_count += 1;
                    min = match min {
                        None => Some(v.clone()),
                        Some(cur) if cmp_value(v, &cur) == std::cmp::Ordering::Less => Some(v.clone()),
                        Some(cur) => Some(cur),
                    };
                    max = match max {
                        None => Some(v.clone()),
                        Some(cur) if cmp_value(v, &cur) == std::cmp::Ordering::Greater => Some(v.clone()),
                        Some(cur) => Some(cur),
                    };
                }
            }
            assert_eq!(got[0], Value::Int(count));
            let expected_sum = if float_count == 0 { Value::Null } else { Value::Float(sum) };
            match (&got[1], &expected_sum) {
                (Value::Float(a), Value::Float(b)) => assert!((a - b).abs() < 1e-9),
                (a, b) => assert_eq!(a, b),
            }
            assert_eq!(got[2], min.unwrap_or(Value::Null));
            assert_eq!(got[3], max.unwrap_or(Value::Null));
            if float_count == 0 {
                assert_eq!(got[4], Value::Null);
            } else {
                let Value::Float(avg) = got[4] else { panic!("avg not float") };
                assert!((avg - sum / float_count as f64).abs() < 1e-9);
            }

            if step % 17 == 0 {
                for (tag, (_, tag_state)) in &tags {
                    verify_state(&mut lh, table, &TableRef::tag(tag), tag_state);
                }
                let keys: Vec<u64> = snapshots.keys().copied().collect();
                if !keys.is_empty() {
                    let sid = keys[rng.below(keys.len() as u64) as usize];
                    verify_state(
                        &mut lh,
                        table,
                        &TableRef::snapshot(sid),
                        snapshots.get(&sid).unwrap(),
                    );
                }
            }
        }

        // Persistence: cloning the in-memory store retains all versions and refs.
        let store = lh.into_store();
        let mut reopened = Lakehouse::new(store.clone());
        for (name, state) in &branches {
            verify_state(&mut reopened, table, &TableRef::branch(name), state);
        }
        for (name, (_, state)) in &tags {
            verify_state(&mut reopened, table, &TableRef::tag(name), state);
        }
    }
}
