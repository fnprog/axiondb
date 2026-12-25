use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ColumnType, OptimizerConfig, QueryResult, RowFilter, TableEngine, Value,
};

struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1))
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
    fn pick<'a>(&mut self, items: &'a [&'a str]) -> &'a str {
        items[self.below(items.len() as u64) as usize]
    }
}

fn rows(result: &QueryResult) -> (&Vec<(String, ColumnType)>, &Vec<Vec<Value>>) {
    match result {
        QueryResult::Rows { columns, rows, .. } => (columns, rows),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn run(engine: &mut TableEngine<SimEnv>, sql: &str, optimized: bool, filters: &[RowFilter]) -> QueryResult {
    let config = if optimized {
        OptimizerConfig::all()
    } else {
        OptimizerConfig::disabled()
    };
    engine
        .execute_sql_with_row_filters_and_optimizer_config(sql, filters, config)
        .unwrap_or_else(|err| panic!("query failed optimized={optimized} filters={filters:?}: {sql}: {err:?}"))
        .pop()
        .unwrap()
}

fn assert_same(engine: &mut TableEngine<SimEnv>, sql: &str, filters: &[RowFilter]) {
    let opt = run(engine, sql, true, filters);
    let raw = run(engine, sql, false, filters);
    let (opt_cols, opt_rows) = rows(&opt);
    let (raw_cols, raw_rows) = rows(&raw);
    assert_eq!(opt_cols, raw_cols, "column mismatch: {sql}");
    assert_eq!(opt_rows, raw_rows, "row mismatch for `{sql}` filters={filters:?}");
}

fn int_expr(rng: &mut Lcg, depth: usize, qual: &str, cols: &[&str]) -> String {
    if depth > 2 || rng.below(10) < 5 {
        return match rng.below(6) {
            0 | 1 | 2 => format!("{qual}{}", rng.pick(cols)),
            3 => format!("{}", rng.below(41) as i64 - 20),
            4 => format!("{}", rng.below(5) as i64),
            _ => "NULL".to_string(),
        };
    }
    let op = rng.pick(&["+", "-", "*"]);
    let l = int_expr(rng, depth + 1, qual, cols);
    let r = int_expr(rng, depth + 1, qual, cols);
    let expr = format!("({l} {op} {r})");
    if rng.below(10) == 0 {
        format!("(-{expr})")
    } else {
        expr
    }
}

fn text_expr(
    rng: &mut Lcg,
    depth: usize,
    qual: &str,
    int_cols: &[&str],
    text_cols: &[&str],
    bool_cols: &[&str],
) -> String {
    if depth > 1 || rng.below(10) < 6 {
        return match rng.below(6) {
            0 | 1 | 2 => format!("{qual}{}", rng.pick(text_cols)),
            3 => format!("'{}'", rng.pick(&["A", "B", "C", "x", "", "alpha", "bob"])),
            4 => "NULL".to_string(),
            _ => format!("{}", rng.pick(&["'a'", "'c'", "'A'"])),
        };
    }
    match rng.below(6) {
        0 => format!("UPPER({qual}{})", rng.pick(text_cols)),
        1 => format!("LOWER({qual}{})", rng.pick(text_cols)),
        2 => format!(
            "SUBSTR({qual}{}, {}, {})",
            text_cols[0],
            1 + rng.below(2),
            rng.below(4)
        ),
        3 => format!("COALESCE({qual}{}, 'none')", rng.pick(text_cols)),
        4 => format!(
            "(CASE WHEN {} THEN {} ELSE {} END)",
            pred(rng, 1, qual, int_cols, text_cols, bool_cols, text_cols),
            text_expr(rng, 2, qual, int_cols, text_cols, bool_cols),
            text_expr(rng, 2, qual, int_cols, text_cols, bool_cols)
        ),
        _ => format!("CAST({qual}{} AS TEXT)", rng.pick(int_cols)),
    }
}

fn pred(
    rng: &mut Lcg,
    depth: usize,
    qual: &str,
    int_cols: &[&str],
    text_cols: &[&str],
    bool_cols: &[&str],
    _all_text_cols: &[&str],
) -> String {
    if depth > 2 || rng.below(10) < 4 {
        return match rng.below(11) {
            0 => {
                let c = format!("{qual}{}", rng.pick(int_cols));
                let op = rng.pick(&["=", "<>", "<", "<=", ">", ">="]);
                let rhs = match rng.below(4) {
                    0 => format!("{}", rng.below(41) as i64 - 20),
                    1 => "NULL".to_string(),
                    2 => format!("{qual}{}", rng.pick(int_cols)),
                    _ => format!("({})", int_expr(rng, 2, qual, int_cols)),
                };
                format!("({c} {op} {rhs})")
            }
            1 => {
                let c = format!("{qual}{}", rng.pick(text_cols));
                let op = rng.pick(&["=", "<>", "<", "<=", ">", ">="]);
                let rhs = match rng.below(3) {
                    0 => format!("'{}'", rng.pick(&["A", "B", "C", "x", "alpha"])),
                    1 => "NULL".to_string(),
                    _ => format!("{qual}{}", rng.pick(text_cols)),
                };
                format!("({c} {op} {rhs})")
            }
            2 => {
                let all: Vec<&str> = int_cols.iter().chain(text_cols).chain(bool_cols).copied().collect();
                format!(
                    "({qual}{} IS {}NULL)",
                    rng.pick(&all),
                    if rng.below(2) == 0 { "NOT " } else { "" }
                )
            }
            3 => {
                let c = format!("{qual}{}", rng.pick(int_cols));
                let vals: Vec<String> = (0..1 + rng.below(3))
                    .map(|_| {
                        if rng.below(5) == 0 {
                            "NULL".to_string()
                        } else {
                            format!("{}", rng.below(11) as i64 - 5)
                        }
                    })
                    .collect();
                format!(
                    "({c} {}IN ({}))",
                    if rng.below(3) == 0 { "NOT " } else { "" },
                    vals.join(", ")
                )
            }
            4 => {
                let c = format!("{qual}{}", rng.pick(int_cols));
                let low = if rng.below(5) == 0 { "NULL".to_string() } else { format!("{}", rng.below(15) as i64 - 10) };
                let high = if rng.below(5) == 0 { "NULL".to_string() } else { format!("{}", rng.below(25) as i64 - 5) };
                format!(
                    "({c} {}BETWEEN {low} AND {high})",
                    if rng.below(3) == 0 { "NOT " } else { "" }
                )
            }
            5 => {
                let c = format!("{qual}{}", rng.pick(text_cols));
                let pat = rng.pick(&["'A%'", "'a%'", "'%b%'", "'____%'", "'%x'", "'_%'"]);
                format!(
                    "({c} {}LIKE {pat})",
                    if rng.below(3) == 0 { "NOT " } else { "" }
                )
            }
            6 => {
                if bool_cols.is_empty() {
                    rng.pick(&["TRUE", "FALSE"]).to_string()
                } else {
                    format!(
                        "({qual}{} = {})",
                        rng.pick(bool_cols),
                        rng.pick(&["TRUE", "FALSE"])
                    )
                }
            }
            7 => rng.pick(&["TRUE", "FALSE"]).to_string(),
            8 => {
                let c = format!("{qual}{}", rng.pick(int_cols));
                let rhs = format!("{qual}{}", rng.pick(int_cols));
                format!("({c} {} {rhs})", rng.pick(&["=", "<>", "<", "<=", ">", ">="]))
            }
            9 => {
                let c = format!("{qual}{}", rng.pick(text_cols));
                format!(
                    "({c} {}IN ('A', 'x', NULL))",
                    if rng.below(3) == 0 { "NOT " } else { "" }
                )
            }
            _ => {
                if bool_cols.is_empty() {
                    rng.pick(&["TRUE", "FALSE"]).to_string()
                } else {
                    format!(
                        "({qual}{} = {})",
                        rng.pick(bool_cols),
                        rng.pick(&["TRUE", "FALSE"])
                    )
                }
            }
        };
    }
    let a = pred(rng, depth + 1, qual, int_cols, text_cols, bool_cols, _all_text_cols);
    let b = pred(rng, depth + 1, qual, int_cols, text_cols, bool_cols, _all_text_cols);
    if rng.below(5) == 0 {
        format!("(NOT {a})")
    } else {
        format!("({a} {} {b})", rng.pick(&["AND", "OR"]))
    }
}

fn gen_query(rng: &mut Lcg) -> String {
    let kind = rng.below(12);
    let ints = ["id", "a", "b"];
    let texts = ["c"];
    let bools = ["flag"];
    match kind {
        0 | 1 => {
            let mut parts = Vec::new();
            for j in 0..1 + rng.below(4) {
                let expr = match rng.below(3) {
                    0 => int_expr(rng, 0, "", &ints),
                    1 => text_expr(rng, 0, "", &ints, &texts, &bools),
                    _ => pred(rng, 0, "", &ints, &texts, &bools, &texts),
                };
                parts.push(format!("{expr} AS x{j}"));
            }
            format!("SELECT id, {} FROM t ORDER BY id", parts.join(", "))
        }
        2 | 3 => {
            let p = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            if rng.below(3) == 0 {
                format!(
                    "SELECT COUNT(*) AS n, COUNT(a) AS ca, SUM(a) AS s, MIN(a) AS mn, MAX(a) AS mx, AVG(a) AS av \
                     FROM t WHERE {p}"
                )
            } else {
                format!("SELECT id, a, b, c, flag FROM t WHERE {p} ORDER BY id")
            }
        }
        4 => {
            let p = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            let group = rng.pick(&["c", "flag", "a", "c, flag"]);
            let having = match rng.below(4) {
                0 => String::new(),
                1 => format!(" HAVING COUNT(*) {} {}", rng.pick(&[">=", ">", "<", "="]), rng.below(5)),
                2 => format!(" HAVING SUM(a) {} {}", rng.pick(&[">", ">=", "<"]), rng.below(80) as i64 - 20),
                _ => format!(" HAVING MIN(a) {} {}", rng.pick(&["<", "<="]), rng.below(20) as i64 - 10),
            };
            format!(
                "SELECT {group}, COUNT(*) AS n, COUNT(a) AS ca, SUM(a) AS s, MIN(a) AS mn, MAX(a) AS mx, \
                 AVG(a) AS av FROM t WHERE {p} GROUP BY {group}{having} ORDER BY {group}"
            )
        }
        5 => {
            let p = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            let cols = rng.pick(&["c", "flag", "a", "c, flag"]);
            format!("SELECT DISTINCT {cols} FROM t WHERE {p} ORDER BY {cols}")
        }
        6 => {
            let expr = int_expr(rng, 0, "", &ints);
            format!(
                "SELECT id, {expr} AS v, a, b, c FROM t ORDER BY {} LIMIT {} OFFSET {}",
                rng.pick(&["id", "v", "a DESC, id ASC", "c ASC, id DESC"]),
                rng.below(15),
                rng.below(5)
            )
        }
        7 => {
            let expr = int_expr(rng, 0, "t.", &ints);
            let p = pred(rng, 0, "t.", &ints, &texts, &bools, &texts);
            format!("SELECT t.id, t.c, {expr} AS v FROM t WHERE {p} ORDER BY t.id")
        }
        8 => {
            let on = rng.pick(&[
                "t.id = u.tid",
                "t.id = u.id",
                "t.a = u.amount",
                "t.id = u.tid AND t.id = u.id",
            ]);
            let jt = if rng.below(3) == 0 { "LEFT JOIN" } else { "JOIN" };
            let p = pred(rng, 0, "t.", &ints, &texts, &bools, &bools);
            // add some u-column predicates
            let up = match rng.below(4) {
                0 => "u.amount > 0".to_string(),
                1 => "u.amount IS NOT NULL".to_string(),
                2 => "u.label <> 'x'".to_string(),
                _ => "TRUE".to_string(),
            };
            format!(
                "SELECT t.id, u.id, t.a + COALESCE(u.amount, 0) AS total \
                 FROM t {jt} u ON {on} WHERE ({p} OR TRUE) AND ({up}) ORDER BY t.id, u.id \
                 LIMIT {}",
                rng.below(40) + 1
            )
        }
        9 => {
            let p = pred(rng, 0, "t.", &ints, &texts, &bools, &texts);
            let on = rng.pick(&["t.id = u.tid", "t.id = u.id"]);
            let jt = if rng.below(2) == 0 { "LEFT JOIN" } else { "JOIN" };
            let g = rng.pick(&["t.c", "t.flag", "u.label"]);
            format!(
                "SELECT {g}, COUNT(*) AS n, SUM(t.a) AS s, MIN(u.amount) AS mn \
                 FROM t {jt} u ON {on} WHERE {p} GROUP BY {g} ORDER BY {g}"
            )
        }
        10 => {
            let p1 = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            let p2 = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            format!(
                "WITH f AS (SELECT id, a, b, c, flag FROM t WHERE {p1}) \
                 SELECT id, a, c FROM f WHERE {p2} ORDER BY id"
            )
        }
        _ => {
            let p1 = pred(rng, 0, "", &ints, &texts, &bools, &texts);
            let p2 = pred(rng, 0, "", &["tid", "id", "amount"], &["label"], &[], &[]);
            let op = rng.pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
            format!(
                "SELECT a AS x FROM t WHERE {p1} {op} \
                 SELECT amount AS x FROM u WHERE {p2} ORDER BY x"
            )
        }
    }
}

fn setup_readonly(env: &mut SimEnv, prefix: &str) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, prefix).unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c TEXT, flag BOOL);",
        )
        .unwrap();
    let mut rng = Lcg::new(0xDEAD_BEEF);
    let texts = ["A", "B", "C", "x", "alpha", "bob"];
    let mut values = Vec::new();
    for id in 1..=36i64 {
        let a = if rng.below(6) == 0 {
            "NULL".to_string()
        } else {
            (rng.below(41) as i64 - 20).to_string()
        };
        let b = if rng.below(5) == 0 {
            "NULL".to_string()
        } else {
            (rng.below(31) as i64 - 15).to_string()
        };
        let c = if rng.below(7) == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'", rng.pick(&texts))
        };
        let flag = if rng.below(8) == 0 { "NULL" } else { rng.pick(&["TRUE", "FALSE"]) };
        values.push(format!("({id}, {a}, {b}, {c}, {flag})"));
    }
    engine
        .execute_sql(&format!("INSERT INTO t VALUES {};", values.join(", ")))
        .unwrap();
    engine
        .execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, tid INT, amount INT, label TEXT);",
        )
        .unwrap();
    let mut uvals = Vec::new();
    for id in 1..=30i64 {
        let tid = rng.below(40) as i64 + 1;
        let amount = if rng.below(6) == 0 {
            "NULL".to_string()
        } else {
            (rng.below(21) as i64 - 10).to_string()
        };
        let label = if rng.below(6) == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'", rng.pick(&texts))
        };
        uvals.push(format!("({id}, {tid}, {amount}, {label})"));
    }
    engine
        .execute_sql(&format!("INSERT INTO u VALUES {};", uvals.join(", ")))
        .unwrap();
    engine
}

#[test]
fn randomized_optimizer_and_stats_equivalence_matches_unoptimized() {
    let mut env = SimEnv::new(2026_1225, FaultConfig::lossless());
    let mut engine = setup_readonly(&mut env, "sql_property_optimizer");
    let mut rng = Lcg::new(0xC0FFEE);
    for i in 0..350 {
        let sql = gen_query(&mut rng);
        assert_same(&mut engine, &sql, &[]);
        if i % 70 == 69 {
            // Re-analyzing must not change results of previously verified queries.
            engine.execute_sql("ANALYZE TABLE t; ANALYZE TABLE u;").unwrap();
            let again = gen_query(&mut rng);
            assert_same(&mut engine, &again, &[]);
        }
    }
    // Explicit three-valued BETWEEN NULL regression through both optimizer paths.
    for sql in [
        "SELECT id FROM t WHERE a NOT BETWEEN NULL AND 0 ORDER BY id",
        "SELECT id FROM t WHERE a BETWEEN NULL AND 0 ORDER BY id",
        "SELECT id, a NOT BETWEEN 0 AND NULL AS v FROM t ORDER BY id",
        "SELECT COUNT(*) FROM t WHERE a NOT BETWEEN NULL AND NULL",
    ] {
        assert_same(&mut engine, sql, &[]);
    }

    // Row-level security filters must produce identical optimized/unoptimized results.
    for value in ["A", "B", "x", "missing"] {
        let filters = vec![RowFilter {
            table: "t".to_string(),
            column: "c".to_string(),
            value: Value::Text(value.to_string()),
        }];
        for _ in 0..20 {
            let sql = gen_query(&mut rng);
            // Some generated queries reference u; RLS only applies to t so that is fine.
            assert_same(&mut engine, &sql, &filters);
        }
    }
}

#[test]
fn aggregate_expressions_and_scalar_subqueries_match_across_optimizer_modes() {
    let mut env = SimEnv::new(2026_1227, FaultConfig::lossless());
    let mut engine = setup_readonly(&mut env, "sql_property_expr_gaps");
    let mut rng = Lcg::new(0xA661_0E5);
    for i in 0..120 {
        let p = pred(&mut rng, 0, "", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
        let q = match i % 8 {
            0 => format!(
                "SELECT COUNT(*) * 2 + 1 AS c, COALESCE(SUM(a), 0) AS s, \
                 SUM(a) - MIN(a) AS spread, CAST(SUM(b) AS TEXT) AS sb \
                 FROM t WHERE {p}"
            ),
            1 => format!(
                "SELECT c, SUM(a) + 1 AS sa, COUNT(*) * 2 AS cn, \
                 COALESCE(SUM(b), 0) AS sb0, MIN(a) + MAX(b) AS mm \
                 FROM t WHERE {p} GROUP BY c \
                 HAVING COALESCE(SUM(a), 0) >= -50 AND COUNT(*) * 2 >= 0 \
                 ORDER BY SUM(a) DESC, c ASC LIMIT 20"
            ),
            2 => format!(
                "SELECT t.id, (SELECT MAX(x.amount) FROM u x) AS max_amount, \
                 (SELECT COUNT(*) FROM u x WHERE x.tid = t.id) + 1 AS n_plus \
                 FROM t WHERE {p} ORDER BY t.id"
            ),
            3 => format!(
                "SELECT t.id, COALESCE((SELECT SUM(x.amount) FROM u x \
                 WHERE x.tid = t.id), 0) AS total, \
                 (SELECT MIN(x.label) FROM u x WHERE x.tid = t.id) AS label \
                 FROM t WHERE {p} ORDER BY t.id DESC LIMIT 25"
            ),
            4 => {
                let jp = pred(&mut rng, 0, "t.", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
                format!(
                    "SELECT t.c, SUM(t.a) + SUM(u.amount) AS total, \
                     COUNT(u.id) * 2 AS n2, COALESCE(AVG(t.a), 0) AS avg_a \
                     FROM t LEFT JOIN u ON t.id = u.tid WHERE {jp} \
                     GROUP BY t.c HAVING COALESCE(SUM(t.a), 0) + COUNT(*) > -100 \
                     ORDER BY t.c"
                )
            }
            5 => format!(
                "SELECT t.id, CASE WHEN SUM(t.a) > 0 THEN 'pos' ELSE 'nonpos' END AS bucket \
                 FROM t JOIN u ON t.id = u.tid GROUP BY t.id \
                 HAVING SUM(t.a) * 2 >= -2000 ORDER BY t.id LIMIT 15"
            ),
            6 => format!(
                "SELECT id, (SELECT COUNT(*) FROM t x WHERE x.a = t.a) AS same_a, \
                 COALESCE((SELECT MAX(x.amount) FROM u x WHERE x.tid = t.id), -1) AS m \
                 FROM t WHERE {p} ORDER BY id"
            ),
            _ => {
                format!(
                    "SELECT c, SUM(a) + 2 AS sa FROM t WHERE {p} GROUP BY c \
                     HAVING SUM(a) + 2 IS NOT NULL ORDER BY SUM(a) + 2 DESC, c LIMIT 10 OFFSET 1"
                )
            }
        };
        assert_same(&mut engine, &q, &[]);
        if i % 10 == 9 {
            let filter = vec![RowFilter {
                table: "t".to_string(),
                column: "c".to_string(),
                value: Value::Text("A".to_string()),
            }];
            assert_same(&mut engine, &q, &filter);
        }
    }
}

#[test]
fn randomized_dml_matches_oracle_and_reopen_preserves_rows() {
    let mut env = SimEnv::new(2026_1226, FaultConfig::lossless());
    let prefix = "sql_property_dml";
    let mut engine = TableEngine::open(&mut env, prefix).unwrap();
    engine
        .execute_sql(
            "CREATE TABLE d (id INT PRIMARY KEY, a INT, b INT, c TEXT, flag BOOL);",
        )
        .unwrap();
    let mut oracle: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    let texts = ["A", "B", "C", "x", ""];
    let mut rng = Lcg::new(0xD311);

    fn fetch(engine: &mut TableEngine<SimEnv>) -> Vec<Vec<Value>> {
        let result = engine
            .execute_sql("SELECT id, a, b, c, flag FROM d ORDER BY id;")
            .unwrap();
        rows(&result[0]).1.clone()
    }
    fn oracle_rows(oracle: &BTreeMap<i64, Vec<Value>>) -> Vec<Vec<Value>> {
        oracle.values().cloned().collect()
    }
    fn checksum(rows: &[Vec<Value>]) -> u64 {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for row in rows {
            for value in row {
                let bytes = format!("{value:?}").into_bytes();
                hash ^= bytes.len() as u64;
                hash = hash.wrapping_mul(0x100_0000_01b3);
                for byte in bytes {
                    hash ^= byte as u64;
                    hash = hash.wrapping_mul(0x100_0000_01b3);
                }
            }
        }
        hash
    }
    for step in 0..180 {
        let op = rng.below(10);
        if op < 4 {
            let id = if oracle.len() < 15 && rng.below(3) != 0 {
                (1..=40i64).find(|id| !oracle.contains_key(id)).unwrap()
            } else if oracle.len() < 40 {
                (1..=40i64).find(|id| !oracle.contains_key(id)).unwrap_or(rng.below(40) as i64 + 1)
            } else {
                rng.below(40) as i64 + 1
            };
            if oracle.contains_key(&id) {
                continue;
            }
            let a = if rng.below(4) == 0 { None } else { Some(rng.below(61) as i64 - 30) };
            let b = if rng.below(4) == 0 { None } else { Some(rng.below(61) as i64 - 30) };
            let c = if rng.below(5) == 0 { None } else { Some(texts[rng.below(texts.len() as u64) as usize]) };
            let flag = if rng.below(5) == 0 { None } else { Some(rng.below(2) == 0) };
            let sql = format!(
                "INSERT INTO d VALUES ({id}, {}, {}, {}, {});",
                a.map_or("NULL".to_string(), |v| v.to_string()),
                b.map_or("NULL".to_string(), |v| v.to_string()),
                c.map_or("NULL".to_string(), |s| format!("'{s}'")),
                flag.map_or("NULL".to_string(), |v| if v { "TRUE" } else { "FALSE" }.to_string()),
            );
            engine.execute_sql(&sql).unwrap();
            oracle.insert(
                id,
                vec![
                    Value::Int(id),
                    a.map_or(Value::Null, Value::Int),
                    b.map_or(Value::Null, Value::Int),
                    c.map_or(Value::Null, |s| Value::Text(s.to_string())),
                    flag.map_or(Value::Null, Value::Bool),
                ],
            );
        } else if op < 7 {
            // UPDATE with column comparison predicates and literal/expression assignments.
            if oracle.is_empty() {
                continue;
            }
            let id = *oracle.keys().nth(rng.below(oracle.len() as u64) as usize).unwrap();
            let cond = if rng.below(2) == 0 {
                format!("id = {id}")
            } else {
                "id > 0 AND a > b".to_string()
            };
            let cond_matches = |row: &Vec<Value>| {
                if cond == format!("id = {id}") {
                    matches!(row[0], Value::Int(v) if v == id)
                } else {
                    match (&row[1], &row[2]) {
                        (Value::Int(a), Value::Int(b)) => *a > *b,
                        _ => false,
                    }
                }
            };
            let variant = rng.below(4);
            if variant == 0 {
                let new_a = if rng.below(4) == 0 { None } else { Some(rng.below(61) as i64 - 30) };
                let new_c = if rng.below(4) == 0 { None } else { Some(texts[rng.below(texts.len() as u64) as usize]) };
                let sql = format!(
                    "UPDATE d SET a = {}, c = {} WHERE {cond};",
                    new_a.map_or("NULL".to_string(), |v| v.to_string()),
                    new_c.map_or("NULL".to_string(), |s| format!("'{s}'")),
                );
                engine.execute_sql(&sql).unwrap();
                for row in oracle.values_mut() {
                    if cond_matches(row) {
                        row[1] = new_a.map_or(Value::Null, Value::Int);
                        row[3] = new_c.map_or(Value::Null, |s| Value::Text(s.to_string()));
                    }
                }
            } else if variant == 1 {
                let k = rng.below(7) as i64 + 1;
                let sql = format!(
                    "UPDATE d SET a = a + {k}, b = COALESCE(b, 0) - {k} WHERE {cond};"
                );
                engine.execute_sql(&sql).unwrap();
                for row in oracle.values_mut() {
                    if cond_matches(row) {
                        row[1] = match row[1] {
                            Value::Int(v) => Value::Int(v + k),
                            _ => Value::Null,
                        };
                        let base = match row[2] {
                            Value::Int(v) => v,
                            _ => 0,
                        };
                        row[2] = Value::Int(base - k);
                    }
                }
            } else if variant == 2 {
                let k = rng.below(5) as i64 + 1;
                let sql = format!(
                    "UPDATE d SET a = ABS(a) + {k}, c = UPPER(c) WHERE {cond};"
                );
                engine.execute_sql(&sql).unwrap();
                for row in oracle.values_mut() {
                    if cond_matches(row) {
                        row[1] = match row[1] {
                            Value::Int(v) => Value::Int(v.abs() + k),
                            _ => Value::Null,
                        };
                        row[3] = match &row[3] {
                            Value::Text(text) => Value::Text(text.to_uppercase()),
                            _ => Value::Null,
                        };
                    }
                }
            } else {
                let sql = format!(
                    "UPDATE d SET a = CASE WHEN a > b THEN a - b ELSE COALESCE(b, 0) + 1 END, \
                     flag = NOT flag WHERE {cond};"
                );
                engine.execute_sql(&sql).unwrap();
                for row in oracle.values_mut() {
                    if cond_matches(row) {
                        let new_a = match (&row[1], &row[2]) {
                            (Value::Int(a), Value::Int(b)) if a > b => Some(a - b),
                            (_, Value::Int(b)) => Some(b + 1),
                            _ => Some(1),
                        };
                        row[1] = Value::Int(new_a.unwrap());
                        row[4] = match row[4] {
                            Value::Bool(v) => Value::Bool(!v),
                            _ => Value::Null,
                        };
                    }
                }
            }
        } else if op < 9 {
            let cond = match rng.below(3) {
                0 => {
                    let id = rng.below(42) as i64;
                    format!("id = {id}")
                }
                1 => "a > b".to_string(),
                _ => "b IS NULL".to_string(),
            };
            engine.execute_sql(&format!("DELETE FROM d WHERE {cond};")).unwrap();
            oracle.retain(|_, row| {
                let keep = match cond.as_str() {
                    c if c.starts_with("id = ") => {
                        let id: i64 = c[5..].parse().unwrap();
                        matches!(row[0], Value::Int(v) if v != id)
                    }
                    "a > b" => !matches!((&row[1], &row[2]), (Value::Int(a), Value::Int(b)) if a > b),
                    "b IS NULL" => !row[2].is_null(),
                    _ => unreachable!(),
                };
                keep
            });
        } else {
            engine.execute_sql("ANALYZE TABLE d;").unwrap();
        }

        let actual = fetch(&mut engine);
        let expected = oracle_rows(&oracle);
        assert_eq!(actual, expected, "step {step}");
        assert_eq!(
            actual.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            oracle.keys().map(|id| Value::Int(*id)).collect::<Vec<_>>()
        );
        if step % 45 == 44 {
            let before = checksum(&actual);
            drop(engine);
            env.crash();
            engine = TableEngine::open(&mut env, prefix).unwrap();
            let after = checksum(&fetch(&mut engine));
            assert_eq!(after, before, "checksum changed across reopen at step {step}");
            let analyzed = engine
                .execute_sql("SELECT COUNT(*) FROM d;")
                .unwrap();
            assert_eq!(rows(&analyzed[0]).1[0][0], Value::Int(expected.len() as i64));
        }
    }
}
#[test]
fn distinct_count_collate_and_upsert_expressions_match_optimizer_modes() {
    let mut env = SimEnv::new(2026_1228, FaultConfig::lossless());
    let mut engine = setup_readonly(&mut env, "sql_property_sqlgap2");
    let mut rng = Lcg::new(0x5A11_0002);
    for i in 0..120 {
        let p = pred(&mut rng, 0, "", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
        let q = match i % 10 {
            0 => format!(
                "SELECT COUNT(*) AS n, COUNT(DISTINCT c) AS dc, \
                 COUNT(DISTINCT c COLLATE NOCASE) AS dcn, COUNT(DISTINCT a, c) AS dac \
                 FROM t WHERE {p}"
            ),
            1 => format!(
                "SELECT c, COUNT(DISTINCT a) AS da, COUNT(DISTINCT b) AS db, \
                 COUNT(DISTINCT CASE WHEN a IS NULL THEN c ELSE CAST(a AS TEXT) END) AS dx \
                 FROM t WHERE {p} GROUP BY c COLLATE NOCASE \
                 HAVING COUNT(DISTINCT a) >= 0 ORDER BY c COLLATE NOCASE"
            ),
            2 => format!(
                "SELECT DISTINCT c COLLATE NOCASE AS c FROM t WHERE {p} \
                 ORDER BY c COLLATE NOCASE"
            ),
            3 => format!(
                "SELECT id, c FROM t WHERE {p} AND c COLLATE NOCASE = 'a' \
                 ORDER BY c COLLATE NOCASE, id"
            ),
            4 => format!(
                "SELECT id FROM t WHERE c COLLATE NOCASE IN ('A', 'b', 'x') \
                 AND {p} ORDER BY id"
            ),
            5 => format!(
                "SELECT c COLLATE NOCASE AS c, COUNT(*) AS n FROM t WHERE {p} \
                 GROUP BY c COLLATE NOCASE ORDER BY COUNT(*) DESC, c COLLATE NOCASE"
            ),
            6 => format!(
                "SELECT c COLLATE NOCASE AS c FROM t WHERE {p} \
                 ORDER BY c COLLATE NOCASE DESC, id DESC LIMIT 12 OFFSET 2"
            ),
            7 => {
                let l = pred(&mut rng, 0, "", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
                format!(
                    "WITH f AS (SELECT id, a, b, c, flag FROM t WHERE {p}) \
                     SELECT COUNT(DISTINCT c COLLATE NOCASE) AS dc, \
                     COUNT(DISTINCT c, a) AS dca FROM f WHERE {l}"
                )
            }
            8 => {
                let p8 = pred(&mut rng, 0, "t.", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
                let l = pred(&mut rng, 0, "t.", &["id", "a", "b"], &["c"], &["flag"], &["c"]);
                format!(
                    "SELECT t.c COLLATE NOCASE AS c, COUNT(DISTINCT u.amount) AS da \
                     FROM t LEFT JOIN u ON t.id = u.tid WHERE {p8} AND {l} \
                     GROUP BY t.c COLLATE NOCASE ORDER BY t.c COLLATE NOCASE"
                )
            }
            _ => format!(
                "SELECT id FROM t WHERE {p} ORDER BY c COLLATE NOCASE, id"
            ),
        };
        assert_same(&mut engine, &q, &[]);
        if i % 9 == 8 {
            let filter = vec![RowFilter {
                table: "t".to_string(),
                column: "c".to_string(),
                value: Value::Text("A".to_string()),
            }];
            assert_same(&mut engine, &q, &filter);
        }
    }
    for sql in [
        "INSERT INTO t VALUES (100, 1, 2, 'A', TRUE) ON CONFLICT (id) DO UPDATE SET a = excluded.a + t.a, c = LOWER(excluded.c)",
        "INSERT INTO t VALUES (1, 5, 6, 'b', FALSE) ON CONFLICT (id) DO UPDATE SET a = CASE WHEN excluded.a > a THEN excluded.a ELSE a + 1 END, c = COALESCE(excluded.c, c)",
    ] {
        let opt = engine
            .execute_sql_with_optimizer_config(sql, OptimizerConfig::all())
            .unwrap();
        let raw = engine
            .execute_sql_with_optimizer_config(sql, OptimizerConfig::disabled())
            .unwrap();
        assert_eq!(opt, raw, "optimizer mismatch: {sql}");
    }
    for sql in [
        "SELECT id, a, b, c, flag FROM t ORDER BY id",
        "SELECT COUNT(DISTINCT c COLLATE NOCASE) AS n FROM t",
    ] {
        assert_same(&mut engine, sql, &[]);
    }
}

