use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::types::parse_date;
use axion_schema::{QueryResult, TableEngine, Value};
use axion_tpch_bench::{
    generate_dataset, open_with_dataset, run_benchmark, Dataset, DateDays, LineItem, QUERIES,
    TableCounts,
};

const TEST_SCALE: f64 = 0.002;
const TEST_SEED: u64 = 42;

fn query_sql(name: &str) -> &'static str {
    QUERIES
        .iter()
        .find(|(n, _)| *n == name)
        .unwrap_or_else(|| panic!("missing query {name}"))
        .1
}

fn select(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn run_named(engine: &mut TableEngine<SimEnv>, name: &str) -> Vec<Vec<Value>> {
    select(engine, query_sql(name))
}

fn approx(actual: &Value, expected: f64, label: &str) {
    match actual {
        Value::Float(v) => {
            let tol = 1e-6 * expected.abs().max(1.0);
            assert!(
                (v - expected).abs() <= tol,
                "{label}: expected {expected}, got {v}"
            );
        }
        other => panic!("{label}: expected Float({expected}), got {other:?}"),
    }
}

fn day(text: &str) -> DateDays {
    DateDays(parse_date(text).unwrap())
}

fn in_date_range(d: DateDays, low: &str, high: &str) -> bool {
    d.0 >= day(low).0 && d.0 < day(high).0
}

#[test]
fn dataset_is_deterministic_and_counts_match_spec() {
    let expected = TableCounts::for_scale(TEST_SCALE);
    let a = generate_dataset(TEST_SCALE, TEST_SEED);
    let b = generate_dataset(TEST_SCALE, TEST_SEED);
    let other = generate_dataset(TEST_SCALE, TEST_SEED + 1);

    assert_eq!(a.counts(), expected);
    assert_eq!(b.counts(), expected);
    assert_eq!(a.checksum(), b.checksum());
    assert_ne!(a.checksum(), other.checksum());

    let mut env = SimEnv::new(TEST_SEED, FaultConfig::lossless());
    let mut engine = open_with_dataset(&mut env, "tpch_det", &a).unwrap();
    for (table, expected_rows) in expected.entries() {
        let count = select(&mut engine, &format!("SELECT COUNT(*) FROM {table};"));
        assert_eq!(
            count,
            vec![vec![Value::Int(expected_rows as i64)]],
            "count mismatch for {table}"
        );
    }
}

#[test]
fn query_outputs_match_independent_rust_expectations() {
    let data = generate_dataset(TEST_SCALE, TEST_SEED);
    let mut env = SimEnv::new(TEST_SEED, FaultConfig::lossless());
    let mut engine = open_with_dataset(&mut env, "tpch_expect", &data).unwrap();

    // Q1: filtered group-by with aggregates.
    let cutoff = day("1998-12-01").0;
    let mut groups: BTreeMap<(String, String), Vec<&LineItem>> = BTreeMap::new();
    for item in &data.lineitem {
        if item.l_shipdate.0 <= cutoff {
            groups
                .entry((item.l_returnflag.clone(), item.l_linestatus.clone()))
                .or_default()
                .push(item);
        }
    }
    let q1 = run_named(&mut engine, "Q1");
    assert_eq!(q1.len(), groups.len());
    for (row, ((flag, status), items)) in q1.iter().zip(groups.iter()) {
        assert_eq!(row[0], Value::Text(flag.clone()));
        assert_eq!(row[1], Value::Text(status.clone()));
        let n = items.len() as i64;
        let sum_qty: i64 = items.iter().map(|i| i.l_quantity).sum();
        let sum_base: f64 = items.iter().map(|i| i.l_extendedprice).sum();
        let sum_net: f64 = items.iter().map(|i| i.l_net_price).sum();
        let sum_charge: f64 = items.iter().map(|i| i.l_charge).sum();
        let avg_qty = sum_qty as f64 / n as f64;
        let avg_price = sum_base / n as f64;
        let avg_disc = items.iter().map(|i| i.l_discount).sum::<f64>() / n as f64;
        assert_eq!(row[2], Value::Int(sum_qty));
        approx(&row[3], sum_base, "Q1 sum_base_price");
        approx(&row[4], sum_net, "Q1 sum_disc_price");
        approx(&row[5], sum_charge, "Q1 sum_charge");
        approx(&row[6], avg_qty, "Q1 avg_qty");
        approx(&row[7], avg_price, "Q1 avg_price");
        approx(&row[8], avg_disc, "Q1 avg_disc");
        assert_eq!(row[9], Value::Int(n));
    }

    // Q3: three-table join, filtered group-by, order + limit.
    let building_customers: BTreeSet<i64> = data
        .customer
        .iter()
        .filter(|c| c.c_mktsegment == "BUILDING")
        .map(|c| c.c_custkey)
        .collect();
    let q3_threshold = day("1995-03-15").0;
    let qualifying_orders: BTreeMap<i64, (DateDays, i64)> = data
        .orders
        .iter()
        .filter(|o| {
            building_customers.contains(&o.o_custkey) && o.o_orderdate.0 < q3_threshold
        })
        .map(|o| (o.o_orderkey, (o.o_orderdate, o.o_shippriority)))
        .collect();
    let mut q3_sums: BTreeMap<i64, f64> = BTreeMap::new();
    for item in &data.lineitem {
        if item.l_shipdate.0 > q3_threshold && qualifying_orders.contains_key(&item.l_orderkey) {
            *q3_sums.entry(item.l_orderkey).or_insert(0.0) += item.l_net_price;
        }
    }
    let mut q3_expected: Vec<(i64, f64, DateDays, i64)> = q3_sums
        .into_iter()
        .map(|(orderkey, revenue)| {
            let (orderdate, shippriority) = qualifying_orders[&orderkey];
            (orderkey, revenue, orderdate, shippriority)
        })
        .collect();
    q3_expected.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap()
            .then_with(|| a.2 .0.cmp(&b.2 .0))
            .then_with(|| a.0.cmp(&b.0))
    });
    q3_expected.truncate(10);
    let q3 = run_named(&mut engine, "Q3");
    assert_eq!(q3.len(), q3_expected.len());
    assert!(q3.len() <= 10);
    for (row, (orderkey, revenue, orderdate, shippriority)) in q3.iter().zip(q3_expected.iter()) {
        assert_eq!(row[0], Value::Int(*orderkey));
        approx(&row[1], *revenue, "Q3 revenue");
        assert_eq!(row[2], Value::Date(orderdate.0));
        assert_eq!(row[3], Value::Int(*shippriority));
    }

    // Q5: multi-table join over Asia nations in 1994, grouped by nation.
    let nation_by_key: BTreeMap<i64, (&str, i64)> = data
        .nation
        .iter()
        .map(|n| (n.n_nationkey, (n.n_name.as_str(), n.n_regionkey)))
        .collect();
    let asia_regions: BTreeSet<i64> = data
        .region
        .iter()
        .filter(|r| r.r_name == "ASIA")
        .map(|r| r.r_regionkey)
        .collect();
    let supplier_nation: BTreeMap<i64, i64> = data
        .supplier
        .iter()
        .map(|s| (s.s_suppkey, s.s_nationkey))
        .collect();
    let customer_nation: BTreeMap<i64, i64> = data
        .customer
        .iter()
        .map(|c| (c.c_custkey, c.c_nationkey))
        .collect();
    let orders_q5: BTreeMap<i64, (i64, DateDays)> = data
        .orders
        .iter()
        .filter(|o| in_date_range(o.o_orderdate, "1994-01-01", "1995-01-01"))
        .map(|o| (o.o_orderkey, (o.o_custkey, o.o_orderdate)))
        .collect();
    let mut q5_sums: BTreeMap<&str, f64> = BTreeMap::new();
    for item in &data.lineitem {
        let Some((custkey, _)) = orders_q5.get(&item.l_orderkey) else {
            continue;
        };
        let Some(cust_nationkey) = customer_nation.get(custkey) else {
            continue;
        };
        let Some(supp_nationkey) = supplier_nation.get(&item.l_suppkey) else {
            continue;
        };
        if cust_nationkey != supp_nationkey {
            continue;
        }
        let Some((nation_name, region_key)) = nation_by_key.get(cust_nationkey) else {
            continue;
        };
        if !asia_regions.contains(region_key) {
            continue;
        }
        *q5_sums.entry(nation_name).or_insert(0.0) += item.l_net_price;
    }
    let mut q5_expected: Vec<(&str, f64)> = q5_sums.into_iter().collect();
    q5_expected.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap()
            .then_with(|| a.0.cmp(b.0))
    });
    let q5 = run_named(&mut engine, "Q5");
    assert_eq!(q5.len(), q5_expected.len());
    assert!(!q5.is_empty());
    for (row, (nation, revenue)) in q5.iter().zip(q5_expected.iter()) {
        assert_eq!(row[0], Value::Text((*nation).to_string()));
        approx(&row[1], *revenue, "Q5 revenue");
    }

    // Q6: date/discount/quantity filter over lineitem.
    let mut q6_sum = 0.0f64;
    let mut q6_count = 0usize;
    for item in &data.lineitem {
        if in_date_range(item.l_shipdate, "1994-01-01", "1995-01-01")
            && item.l_discount >= 0.05
            && item.l_discount <= 0.07
            && item.l_quantity < 24
        {
            q6_sum += item.l_discount_amount;
            q6_count += 1;
        }
    }
    assert!(q6_count > 0);
    let q6 = run_named(&mut engine, "Q6");
    assert_eq!(q6.len(), 1);
    approx(&q6[0][0], q6_sum, "Q6 revenue");

    // Q14: promo part join filtered to September 1995 (SUBSTR adaptation).
    let part_by_key: BTreeMap<i64, &axion_tpch_bench::Part> =
        data.part.iter().map(|p| (p.p_partkey, p)).collect();
    let mut q14_sum = 0.0f64;
    let mut q14_count = 0i64;
    for item in &data.lineitem {
        let part = part_by_key[&item.l_partkey];
        if in_date_range(item.l_shipdate, "1995-09-01", "1995-10-01")
            && part.p_type.starts_with("PROMO")
        {
            q14_sum += item.l_net_price;
            q14_count += 1;
        }
    }
    assert!(q14_count > 0);
    let q14 = run_named(&mut engine, "Q14");
    assert_eq!(q14.len(), 1);
    approx(&q14[0][0], q14_sum, "Q14 promo_revenue");
    assert_eq!(q14[0][1], Value::Int(q14_count));

    // Q19: multi-branch IN/BETWEEN join predicate.
    let mut q19_sum = 0.0f64;
    let mut q19_count = 0usize;
    for item in &data.lineitem {
        let part = part_by_key[&item.l_partkey];
        let mode_ok = item.l_shipmode == "AIR" || item.l_shipmode == "AIR REG";
        let instruct_ok = item.l_shipinstruct == "DELIVER IN PERSON";
        if !(mode_ok && instruct_ok) {
            continue;
        }
        let branch1 = part.p_brand == "Brand#12"
            && matches!(part.p_container.as_str(), "SM CASE" | "SM BOX" | "SM PACK" | "SM PKG")
            && (1..=11).contains(&item.l_quantity)
            && (1..=5).contains(&part.p_size);
        let branch2 = part.p_brand == "Brand#23"
            && matches!(
                part.p_container.as_str(),
                "MED BAG" | "MED BOX" | "MED PKG" | "MED PACK"
            )
            && (10..=20).contains(&item.l_quantity)
            && (1..=10).contains(&part.p_size);
        let branch3 = part.p_brand == "Brand#34"
            && matches!(
                part.p_container.as_str(),
                "LG CASE" | "LG BOX" | "LG PACK" | "LG PKG"
            )
            && (20..=30).contains(&item.l_quantity)
            && (1..=15).contains(&part.p_size);
        if branch1 || branch2 || branch3 {
            q19_sum += item.l_net_price;
            q19_count += 1;
        }
    }
    assert!(q19_count > 0, "Q19 should match at scale {TEST_SCALE}");
    let q19 = run_named(&mut engine, "Q19");
    assert_eq!(q19.len(), 1);
    approx(&q19[0][0], q19_sum, "Q19 revenue");
}

#[test]
fn benchmark_verifies_counts_checksums_and_repeat_determinism() {
    let first = run_benchmark(0.001, TEST_SEED, 2).unwrap();
    let second = run_benchmark(0.001, TEST_SEED, 1).unwrap();

    assert_eq!(first.tables.len(), 8);
    for table in &first.tables {
        assert_eq!(table.actual_rows, table.expected_rows as i64);
    }
    assert_eq!(first.dataset_checksum, second.dataset_checksum);
    assert_eq!(first.queries.len(), QUERIES.len());
    for (a, b) in first.queries.iter().zip(second.queries.iter()) {
        assert_eq!(a.name, b.name);
        assert_eq!(a.rows, b.rows);
        assert_eq!(a.checksum, b.checksum);
        assert_eq!(a.repeats, 2);
        assert!(a.total_ms >= a.min_ms);
    }
    assert!(first.queries.iter().any(|q| q.rows > 0));
    // Different seed changes the dataset and at least one query result.
    let other_seed = run_benchmark(0.001, TEST_SEED + 1, 1).unwrap();
    assert_ne!(first.dataset_checksum, other_seed.dataset_checksum);
    assert!(first
        .queries
        .iter()
        .zip(other_seed.queries.iter())
        .any(|(a, b)| a.checksum != b.checksum));

    assert!(run_benchmark(0.0, TEST_SEED, 1).is_err());
    assert!(run_benchmark(0.001, TEST_SEED, 0).is_err());

    // Row counts are checked independently of `Dataset::checksum`.
    let data: Dataset = generate_dataset(0.001, TEST_SEED);
    assert_eq!(data.lineitem.len(), 6000);
}
