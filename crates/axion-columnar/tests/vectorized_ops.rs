use std::cmp::Ordering;
use std::collections::BTreeMap;

use axion_columnar::{
    aggregate, eval_expr, filter_batch, filter_batch_expr, filter_bitmap, filter_bitmap_expr,
    group_by_aggregate, hash_group_by_aggregate, hash_join, hash_join_batch, hash_join_indices,
    project_batch, project_batch_named, project_batch_selected, sort_batch, sort_indices,
    sort_selection, take_batch, top_k, top_k_batch, AggFunc, BinaryOp, ColumnArray, ColumnBatch,
    ColumnPredicate, FilterExpr, JoinResult, JoinType, NullBitmap, ScalarExpr, ScalarFunc,
    SelectionBitmap, SortKey,
};
use axion_hal::IoResult;
use axion_schema::{cmp_value, ColumnType, Value};

fn make_batch(schema: &[(&str, ColumnType)], rows: &[Vec<Value>]) -> ColumnBatch {
    let mut columns = Vec::with_capacity(schema.len());
    for (col_idx, &(_, ty)) in schema.iter().enumerate() {
        let mut validity = NullBitmap::new_empty();
        let col = match ty {
            ColumnType::Int => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Int(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("bad Int value {other:?}"),
                    }
                }
                ColumnArray::Int64 { values, validity }
            }
            ColumnType::Float => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0.0);
                        }
                        Value::Float(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("bad Float value {other:?}"),
                    }
                }
                ColumnArray::Float64 { values, validity }
            }
            ColumnType::Bool => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(false);
                        }
                        Value::Bool(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("bad Bool value {other:?}"),
                    }
                }
                ColumnArray::Bool { values, validity }
            }
            ColumnType::Text => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => validity.push(false),
                        Value::Text(s) => {
                            validity.push(true);
                            data.extend_from_slice(s.as_bytes());
                        }
                        other => panic!("bad Text value {other:?}"),
                    }
                    offsets.push(data.len() as u32);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Blob => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => validity.push(false),
                        Value::Blob(b) => {
                            validity.push(true);
                            data.extend_from_slice(b);
                        }
                        other => panic!("bad Blob value {other:?}"),
                    }
                    offsets.push(data.len() as u32);
                }
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Date => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Date(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("bad Date value {other:?}"),
                    }
                }
                ColumnArray::Date32 { values, validity }
            }
            ColumnType::Timestamp => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Timestamp(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("bad Timestamp value {other:?}"),
                    }
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            other => panic!("legacy test does not build column type {other:?}"),
        };
        columns.push(col);
    }
    ColumnBatch::new(
        schema.iter().map(|(n, t)| (n.to_string(), *t)).collect(),
        columns,
        rows.len(),
    )
}

fn rows_of(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    (0..batch.num_rows)
        .map(|row| {
            (0..batch.columns.len())
                .map(|col| batch.get_value(col, row))
                .collect()
        })
        .collect()
}

fn test_rows_all_types() -> Vec<Vec<Value>> {
    vec![
        vec![
            Value::Int(1),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("Alpha".into()),
            Value::Blob(vec![1, 2]),
            Value::Date(0),
            Value::Timestamp(100),
        ],
        vec![
            Value::Null,
            Value::Float(-0.0),
            Value::Null,
            Value::Text("  beta  ".into()),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        vec![
            Value::Int(-4),
            Value::Float(2.0),
            Value::Bool(false),
            Value::Text("".into()),
            Value::Blob(vec![]),
            Value::Date(40),
            Value::Timestamp(-50),
        ],
        vec![
            Value::Int(1),
            Value::Float(-3.25),
            Value::Bool(true),
            Value::Text("żółw".into()),
            Value::Blob(vec![9]),
            Value::Date(0),
            Value::Timestamp(100),
        ],
        vec![
            Value::Null,
            Value::Null,
            Value::Bool(false),
            Value::Null,
            Value::Blob(vec![0, 255]),
            Value::Date(-1),
            Value::Timestamp(0),
        ],
        vec![
            Value::Int(7),
            Value::Float(0.0),
            Value::Bool(true),
            Value::Text("abc".into()),
            Value::Blob(vec![1, 2]),
            Value::Date(40),
            Value::Timestamp(100),
        ],
    ]
}

fn all_types_schema() -> Vec<(&'static str, ColumnType)> {
    vec![
        ("i", ColumnType::Int),
        ("f", ColumnType::Float),
        ("b", ColumnType::Bool),
        ("t", ColumnType::Text),
        ("bl", ColumnType::Blob),
        ("d", ColumnType::Date),
        ("ts", ColumnType::Timestamp),
    ]
}

// ---------- Oracle helpers ----------

fn oracle_pred(pred: &ColumnPredicate, row: &[Value]) -> Option<bool> {
    let col = match pred {
        ColumnPredicate::Eq(c, _)
        | ColumnPredicate::Neq(c, _)
        | ColumnPredicate::Lt(c, _)
        | ColumnPredicate::Le(c, _)
        | ColumnPredicate::Gt(c, _)
        | ColumnPredicate::Ge(c, _)
        | ColumnPredicate::IsNotNull(c)
        | ColumnPredicate::IsNull(c) => *c,
        _ => return None,
    };
    match pred {
        ColumnPredicate::IsNotNull(_) => Some(!row[col].is_null()),
        ColumnPredicate::IsNull(_) => Some(row[col].is_null()),
        _ => {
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
            Some(match pred {
                ColumnPredicate::Eq(_, _) => ord == Ordering::Equal,
                ColumnPredicate::Neq(_, _) => ord != Ordering::Equal,
                ColumnPredicate::Lt(_, _) => ord == Ordering::Less,
                ColumnPredicate::Le(_, _) => ord != Ordering::Greater,
                ColumnPredicate::Gt(_, _) => ord == Ordering::Greater,
                ColumnPredicate::Ge(_, _) => ord != Ordering::Less,
                _ => unreachable!(),
            })
        }
    }
}

fn oracle_filter_expr(expr: &FilterExpr, row: &[Value]) -> Option<bool> {
    match expr {
        FilterExpr::Pred(p) => oracle_pred(p, row),
        FilterExpr::Not(inner) => oracle_filter_expr(inner, row).map(|b| !b),
        FilterExpr::And(children) => {
            let mut unknown = false;
            for child in children {
                match oracle_filter_expr(child, row) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown {
                None
            } else {
                Some(true)
            }
        }
        FilterExpr::Or(children) => {
            let mut unknown = false;
            for child in children {
                match oracle_filter_expr(child, row) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown {
                None
            } else {
                Some(false)
            }
        }
        _ => None,
    }
}

fn oracle_filter_rows(batch: &ColumnBatch, expr: &FilterExpr) -> Vec<usize> {
    let rows = rows_of(batch);
    (0..batch.num_rows)
        .filter(|&r| oracle_filter_expr(expr, &rows[r]) == Some(true))
        .collect()
}

fn oracle_arithmetic(op: BinaryOp, l: Value, r: Value) -> IoResult<Value> {
    if l.is_null() || r.is_null() {
        return Ok(Value::Null);
    }
    let is_float = matches!(l, Value::Float(_)) || matches!(r, Value::Float(_));
    if is_float {
        let lf = match l {
            Value::Int(v) => v as f64,
            Value::Float(v) => v,
            _ => panic!("bad numeric"),
        };
        let rf = match r {
            Value::Int(v) => v as f64,
            Value::Float(v) => v,
            _ => panic!("bad numeric"),
        };
        Ok(Value::Float(match op {
            BinaryOp::Add => lf + rf,
            BinaryOp::Sub => lf - rf,
            BinaryOp::Mul => lf * rf,
            BinaryOp::Div => lf / rf,
            BinaryOp::Mod => lf % rf,
        }))
    } else {
        let (Value::Int(a), Value::Int(b)) = (l, r) else {
            panic!("bad int")
        };
        let out = match op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            BinaryOp::Div => {
                if b == 0 {
                    return Err(axion_hal::IoError::InvalidInput("div0".into()));
                }
                a.checked_div(b)
            }
            BinaryOp::Mod => {
                if b == 0 {
                    return Err(axion_hal::IoError::InvalidInput("div0".into()));
                }
                a.checked_rem(b)
            }
        }
        .ok_or_else(|| axion_hal::IoError::InvalidInput("overflow".into()))?;
        Ok(Value::Int(out))
    }
}

fn oracle_round(v: &Value, digits: Value) -> Value {
    if v.is_null() || digits.is_null() {
        return Value::Null;
    }
    let d = match digits {
        Value::Int(i) => i as i32,
        _ => panic!("bad digits"),
    };
    match v {
        Value::Int(i) => {
            if d >= 0 {
                Value::Int(*i)
            } else {
                let factor = 10f64.powi(-d);
                Value::Int(((*i as f64 / factor).round() * factor) as i64)
            }
        }
        Value::Float(f) => {
            let factor = 10f64.powi(d);
            Value::Float((f * factor).round() / factor)
        }
        _ => panic!("bad round"),
    }
}

fn oracle_expr(row: &[Value], expr: &ScalarExpr) -> Value {
    match expr {
        ScalarExpr::Column(idx) => row[*idx].clone(),
        ScalarExpr::Literal(v) => v.clone(),
        ScalarExpr::Neg(inner) => match oracle_expr(row, inner) {
            Value::Null => Value::Null,
            Value::Int(v) => Value::Int(v.checked_neg().expect("overflow")),
            Value::Float(v) => Value::Float(-v),
            other => panic!("bad neg {other:?}"),
        },
        ScalarExpr::Binary { op, left, right } => {
            let l = oracle_expr(row, left);
            let r = oracle_expr(row, right);
            oracle_arithmetic(*op, l, r).expect("oracle arithmetic")
        }
        ScalarExpr::Func { func, args } => {
            let vals: Vec<Value> = args.iter().map(|a| oracle_expr(row, a)).collect();
            match func {
                ScalarFunc::Lower => match &vals[0] {
                    Value::Null => Value::Null,
                    Value::Text(s) => Value::Text(s.to_lowercase()),
                    other => panic!("bad lower {other:?}"),
                },
                ScalarFunc::Upper => match &vals[0] {
                    Value::Null => Value::Null,
                    Value::Text(s) => Value::Text(s.to_uppercase()),
                    other => panic!("bad upper {other:?}"),
                },
                ScalarFunc::Length => match &vals[0] {
                    Value::Null => Value::Null,
                    Value::Text(s) => Value::Int(s.chars().count() as i64),
                    Value::Blob(b) => Value::Int(b.len() as i64),
                    other => panic!("bad length {other:?}"),
                },
                ScalarFunc::Abs => match &vals[0] {
                    Value::Null => Value::Null,
                    Value::Int(v) => Value::Int(v.checked_abs().expect("overflow")),
                    Value::Float(v) => Value::Float(v.abs()),
                    other => panic!("bad abs {other:?}"),
                },
                ScalarFunc::Round => {
                    let digits = vals.get(1).cloned().unwrap_or(Value::Int(0));
                    oracle_round(&vals[0], digits)
                }
                ScalarFunc::Coalesce => vals
                    .into_iter()
                    .find(|v| !v.is_null())
                    .unwrap_or(Value::Null),
                ScalarFunc::Concat => {
                    let mut out = String::new();
                    for v in vals {
                        if let Value::Text(s) = v {
                            out.push_str(&s);
                        } else if !v.is_null() {
                            panic!("bad concat {v:?}");
                        }
                    }
                    Value::Text(out)
                }
                ScalarFunc::Substr => {
                    if vals.iter().any(|v| v.is_null()) {
                        return Value::Null;
                    }
                    let Value::Text(s) = &vals[0] else {
                        panic!("bad substr")
                    };
                    let Value::Int(start) = vals[1] else {
                        panic!("bad substr start")
                    };
                    let len = if vals.len() == 3 {
                        let Value::Int(n) = vals[2] else {
                            panic!("bad substr len")
                        };
                        assert!(n >= 0);
                        Some(n as usize)
                    } else {
                        None
                    };
                    let start_idx = if start <= 1 { 0 } else { (start - 1) as usize };
                    let chars: Vec<char> = s.chars().collect();
                    if start_idx >= chars.len() {
                        Value::Text(String::new())
                    } else {
                        let end = len
                            .map(|l| start_idx.saturating_add(l).min(chars.len()))
                            .unwrap_or(chars.len());
                        Value::Text(chars[start_idx..end].iter().collect())
                    }
                }
                ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
                    if vals.iter().any(|v| v.is_null()) {
                        return Value::Null;
                    }
                    let Value::Text(s) = &vals[0] else {
                        panic!("bad trim")
                    };
                    let set: Option<Vec<char>> = vals.get(1).map(|v| match v {
                        Value::Text(chars) => chars.chars().collect(),
                        _ => panic!("bad trim chars"),
                    });
                    let should_trim = |ch: char| match &set {
                        Some(set) => set.contains(&ch),
                        None => ch.is_whitespace(),
                    };
                    let mut chars: Vec<char> = s.chars().collect();
                    if matches!(func, ScalarFunc::Trim | ScalarFunc::Ltrim) {
                        let start = chars
                            .iter()
                            .position(|c| !should_trim(*c))
                            .unwrap_or(chars.len());
                        chars.drain(..start);
                    }
                    if matches!(func, ScalarFunc::Trim | ScalarFunc::Rtrim) {
                        while chars.last().is_some_and(|c| should_trim(*c)) {
                            chars.pop();
                        }
                    }
                    Value::Text(chars.into_iter().collect())
                }
            }
        }
        _ => panic!("oracle_expr unsupported: {expr:?}"),
    }
}

#[derive(Clone)]
enum OracleAcc {
    Count(i64),
    Sum {
        int_sum: i64,
        float_sum: f64,
        is_float: bool,
        count: usize,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        sum: f64,
        count: usize,
    },
}

impl OracleAcc {
    fn new(func: AggFunc) -> Self {
        match func {
            AggFunc::Count | AggFunc::CountCol(_) => OracleAcc::Count(0),
            AggFunc::CountDistinct(_) => OracleAcc::Count(0),
            AggFunc::Sum(_) => OracleAcc::Sum {
                int_sum: 0,
                float_sum: 0.0,
                is_float: false,
                count: 0,
            },
            AggFunc::Min(_) => OracleAcc::Min(None),
            AggFunc::Max(_) => OracleAcc::Max(None),
            AggFunc::Avg(_) => OracleAcc::Avg { sum: 0.0, count: 0 },
        }
    }

    fn feed(&mut self, row: &[Value], func: AggFunc) {
        match (self, func) {
            (OracleAcc::Count(c), AggFunc::Count) => *c += 1,
            (OracleAcc::Count(c), AggFunc::CountCol(col)) => {
                if !row[col].is_null() {
                    *c += 1;
                }
            }
            (OracleAcc::Count(_), AggFunc::CountDistinct(_)) => {}
            (
                OracleAcc::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggFunc::Sum(col),
            ) => match &row[col] {
                Value::Int(v) => {
                    *int_sum += v;
                    *count += 1;
                }
                Value::Float(v) => {
                    *is_float = true;
                    *float_sum += v;
                    *count += 1;
                }
                _ => {}
            },
            (OracleAcc::Avg { sum, count }, AggFunc::Avg(col)) => match &row[col] {
                Value::Int(v) => {
                    *sum += *v as f64;
                    *count += 1;
                }
                Value::Float(v) => {
                    *sum += v;
                    *count += 1;
                }
                _ => {}
            },
            (OracleAcc::Min(cur), AggFunc::Min(col)) => {
                if !row[col].is_null()
                    && cur
                        .as_ref()
                        .is_none_or(|v| cmp_value(&row[col], v) == Ordering::Less)
                {
                    *cur = Some(row[col].clone());
                }
            }
            (OracleAcc::Max(cur), AggFunc::Max(col)) => {
                if !row[col].is_null()
                    && cur
                        .as_ref()
                        .is_none_or(|v| cmp_value(&row[col], v) == Ordering::Greater)
                {
                    *cur = Some(row[col].clone());
                }
            }
            _ => unreachable!(),
        }
    }

    fn finish(self) -> Value {
        match self {
            OracleAcc::Count(c) => Value::Int(c),
            OracleAcc::Sum {
                int_sum,
                float_sum,
                is_float,
                count,
            } => {
                if count == 0 {
                    Value::Null
                } else if is_float {
                    Value::Float(float_sum + int_sum as f64)
                } else {
                    Value::Int(int_sum)
                }
            }
            OracleAcc::Min(v) | OracleAcc::Max(v) => v.unwrap_or(Value::Null),
            OracleAcc::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / count as f64)
                }
            }
        }
    }
}

fn oracle_aggregate(rows: &[Vec<Value>], selected: &[usize], aggs: &[AggFunc]) -> Vec<Value> {
    let mut accs: Vec<OracleAcc> = aggs.iter().copied().map(OracleAcc::new).collect();
    for &row_idx in selected {
        for (acc, &func) in accs.iter_mut().zip(aggs) {
            acc.feed(&rows[row_idx], func);
        }
    }
    accs.into_iter().map(OracleAcc::finish).collect()
}

fn oracle_grouped(
    rows: &[Vec<Value>],
    selected: &[usize],
    group_cols: &[usize],
    aggs: &[AggFunc],
) -> Vec<(Vec<Value>, Vec<Value>)> {
    let mut groups: BTreeMap<Vec<Value>, Vec<OracleAcc>> = BTreeMap::new();
    for &row_idx in selected {
        let row = &rows[row_idx];
        let key: Vec<Value> = group_cols.iter().map(|&c| row[c].clone()).collect();
        let accs = groups
            .entry(key)
            .or_insert_with(|| aggs.iter().copied().map(OracleAcc::new).collect());
        for (acc, &func) in accs.iter_mut().zip(aggs) {
            acc.feed(row, func);
        }
    }
    groups
        .into_iter()
        .map(|(k, accs)| (k, accs.into_iter().map(OracleAcc::finish).collect()))
        .collect()
}

fn oracle_cmp_rows(batch: &ColumnBatch, a: usize, b: usize, keys: &[SortKey]) -> Ordering {
    for key in keys {
        let av = batch.get_value(key.col, a);
        let bv = batch.get_value(key.col, b);
        let ord = match (av.is_null(), bv.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if key.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if key.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let ord = cmp_value(&av, &bv);
                if key.ascending {
                    ord
                } else {
                    ord.reverse()
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

// ---------- Tests ----------

#[test]
fn test_selection_bitmap_operations() {
    let mut b = SelectionBitmap::new_all(130);
    assert_eq!(b.len(), 130);
    assert_eq!(b.count(), 130);
    assert!(b.is_all_set());
    assert_eq!(b.indices().len(), 130);
    // Padding bits past len must stay zero.
    assert_eq!(b.words().last().copied().unwrap() >> 2, 0);

    let complement = b.complement();
    assert_eq!(complement.count(), 0);
    b.clear();
    assert_eq!(b.count(), 0);

    let mut a = SelectionBitmap::from_indices(130, &[0, 63, 64, 129]).unwrap();
    let c = SelectionBitmap::from_indices(130, &[64, 65, 129]).unwrap();
    a.and_assign(&c);
    assert_eq!(a.indices(), vec![64, 129]);
    a.or_assign(&c);
    assert_eq!(a.indices(), vec![64, 65, 129]);
    assert_ne!(a.complement().count(), 0);
    assert!(SelectionBitmap::from_indices(10, &[10]).is_err());

    let mut mask = SelectionBitmap::new_none(5);
    mask.set(1, true);
    assert!(mask.get(1));
    assert!(!mask.get(2));
    mask.set_all();
    assert_eq!(mask.count(), 5);
}

#[test]
fn test_filter_predicates_trees_and_selection_match_oracle() {
    let rows = test_rows_all_types();
    let batch = make_batch(&all_types_schema(), &rows);

    let predicates = vec![
        ColumnPredicate::Eq(0, Value::Int(1)),
        ColumnPredicate::Neq(0, Value::Int(1)),
        ColumnPredicate::Lt(0, Value::Int(2)),
        ColumnPredicate::Le(0, Value::Int(1)),
        ColumnPredicate::Gt(0, Value::Int(-5)),
        ColumnPredicate::Ge(0, Value::Int(1)),
        ColumnPredicate::IsNotNull(0),
        ColumnPredicate::IsNull(0),
        ColumnPredicate::Eq(1, Value::Float(0.0)),
        ColumnPredicate::Lt(1, Value::Int(2)),
        ColumnPredicate::Ge(1, Value::Float(2.0)),
        ColumnPredicate::Eq(2, Value::Bool(true)),
        ColumnPredicate::Neq(2, Value::Bool(true)),
        ColumnPredicate::Eq(3, Value::Text("abc".into())),
        ColumnPredicate::Lt(3, Value::Text("b".into())),
        ColumnPredicate::IsNull(3),
        ColumnPredicate::Eq(4, Value::Blob(vec![1, 2])),
        ColumnPredicate::Ge(4, Value::Blob(vec![1, 2])),
        ColumnPredicate::Eq(5, Value::Date(0)),
        ColumnPredicate::Lt(5, Value::Date(1)),
        ColumnPredicate::Eq(6, Value::Timestamp(100)),
        ColumnPredicate::Ge(6, Value::Timestamp(0)),
    ];

    for pred in &predicates {
        let expr = FilterExpr::Pred(pred.clone());
        let expected = oracle_filter_rows(&batch, &expr);
        assert_eq!(filter_batch_expr(&batch, &expr), expected, "{pred:?}");
        assert_eq!(
            filter_bitmap_expr(&batch, &expr, None).indices(),
            expected,
            "{pred:?}"
        );
        assert_eq!(filter_batch(&batch, std::slice::from_ref(pred)), expected);
    }

    let trees = vec![
        FilterExpr::and(vec![
            FilterExpr::pred(ColumnPredicate::Ge(0, Value::Int(1))),
            FilterExpr::pred(ColumnPredicate::IsNotNull(3)),
        ]),
        FilterExpr::or(vec![
            FilterExpr::pred(ColumnPredicate::Eq(0, Value::Int(1))),
            FilterExpr::pred(ColumnPredicate::Eq(3, Value::Text("abc".into()))),
        ]),
        FilterExpr::not(FilterExpr::pred(ColumnPredicate::Eq(0, Value::Int(1)))),
        FilterExpr::not(FilterExpr::pred(ColumnPredicate::Gt(0, Value::Int(100)))),
        FilterExpr::and(vec![
            FilterExpr::or(vec![
                FilterExpr::pred(ColumnPredicate::Lt(0, Value::Int(0))),
                FilterExpr::pred(ColumnPredicate::IsNull(0)),
            ]),
            FilterExpr::not(FilterExpr::pred(ColumnPredicate::Eq(1, Value::Float(2.0)))),
        ]),
        // Empty AND/OR identities.
        FilterExpr::and(vec![]),
        FilterExpr::or(vec![]),
        FilterExpr::not(FilterExpr::and(vec![])),
    ];

    for expr in &trees {
        let expected = oracle_filter_rows(&batch, expr);
        assert_eq!(filter_batch_expr(&batch, expr), expected, "{expr:?}");
        assert_eq!(
            filter_bitmap_expr(&batch, expr, None).indices(),
            expected,
            "{expr:?}"
        );
    }

    // Selection bitmap fast path.
    let selection = SelectionBitmap::from_indices(batch.num_rows, &[1, 3, 4, 5]).unwrap();
    for expr in &trees {
        let mut expected: Vec<usize> = oracle_filter_rows(&batch, expr)
            .into_iter()
            .filter(|r| matches!(*r, 1 | 3 | 4 | 5))
            .collect();
        expected.sort_unstable();
        assert_eq!(
            filter_bitmap_expr(&batch, expr, Some(&selection)).indices(),
            expected,
            "{expr:?}"
        );
    }

    // Comparison with a NULL literal is UNKNOWN (even NOT keeps it filtered out).
    let null_cmp = FilterExpr::not(FilterExpr::pred(ColumnPredicate::Eq(0, Value::Null)));
    assert!(filter_batch_expr(&batch, &null_cmp).is_empty());
    assert!(filter_bitmap(&batch, &[]).is_all_set());
}

#[test]
fn test_projection_and_scalar_expressions_match_oracle() {
    let rows = test_rows_all_types();
    let batch = make_batch(&all_types_schema(), &rows);

    let col = |i: usize| ScalarExpr::col(i);
    let lit = |v: Value| ScalarExpr::lit(v);
    let func = |f: ScalarFunc, args: Vec<ScalarExpr>| ScalarExpr::func(f, args);

    let projections: Vec<(String, ScalarExpr)> = vec![
        (
            "arith_int".to_string(),
            ScalarExpr::add(col(0), ScalarExpr::mul(col(0), lit(Value::Int(3)))),
        ),
        (
            "arith_float".to_string(),
            ScalarExpr::sub(
                ScalarExpr::mul(col(1), lit(Value::Float(2.5))),
                ScalarExpr::div(col(0), lit(Value::Int(2))),
            ),
        ),
        (
            "mod_neg".to_string(),
            ScalarExpr::binary(BinaryOp::Mod, col(0), lit(Value::Int(3))),
        ),
        ("neg_int".to_string(), ScalarExpr::neg(col(0))),
        (
            "null_arith".to_string(),
            ScalarExpr::add(col(0), lit(Value::Null)),
        ),
        ("lower".to_string(), func(ScalarFunc::Lower, vec![col(3)])),
        ("upper".to_string(), func(ScalarFunc::Upper, vec![col(3)])),
        (
            "len_text".to_string(),
            func(ScalarFunc::Length, vec![col(3)]),
        ),
        (
            "len_blob".to_string(),
            func(ScalarFunc::Length, vec![col(4)]),
        ),
        ("abs_int".to_string(), func(ScalarFunc::Abs, vec![col(0)])),
        ("abs_float".to_string(), func(ScalarFunc::Abs, vec![col(1)])),
        (
            "round_float".to_string(),
            func(ScalarFunc::Round, vec![col(1), lit(Value::Int(1))]),
        ),
        (
            "round_int".to_string(),
            func(ScalarFunc::Round, vec![col(0), lit(Value::Int(-1))]),
        ),
        (
            "concat".to_string(),
            func(
                ScalarFunc::Concat,
                vec![col(3), lit(Value::Text("-".into())), col(3)],
            ),
        ),
        (
            "substr".to_string(),
            func(
                ScalarFunc::Substr,
                vec![col(3), lit(Value::Int(2)), lit(Value::Int(3))],
            ),
        ),
        ("trim".to_string(), func(ScalarFunc::Trim, vec![col(3)])),
        (
            "ltrim_custom".to_string(),
            func(
                ScalarFunc::Ltrim,
                vec![col(3), lit(Value::Text(" a".into()))],
            ),
        ),
        (
            "rtrim_custom".to_string(),
            func(
                ScalarFunc::Rtrim,
                vec![col(3), lit(Value::Text(" a".into()))],
            ),
        ),
        (
            "coalesce_text".to_string(),
            func(
                ScalarFunc::Coalesce,
                vec![
                    col(3),
                    lit(Value::Null),
                    lit(Value::Text("fallback".into())),
                ],
            ),
        ),
        (
            "coalesce_int".to_string(),
            func(
                ScalarFunc::Coalesce,
                vec![col(0), lit(Value::Null), lit(Value::Int(-1))],
            ),
        ),
        ("multi_col".to_string(), ScalarExpr::add(col(0), col(0))),
    ];

    let projected = project_batch_named(&batch, None, &projections).unwrap();
    assert_eq!(projected.num_rows, batch.num_rows);
    assert_eq!(projected.schema.len(), projections.len());
    for (p_idx, (name, expr)) in projections.iter().enumerate() {
        assert_eq!(projected.schema[p_idx].0, *name);
        for row_idx in 0..batch.num_rows {
            let expected = oracle_expr(&rows[row_idx], expr);
            let actual = projected.get_value(p_idx, row_idx);
            assert_eq!(actual, expected, "{name} row {row_idx}");
        }
    }

    // Split multi-column projection via project_batch defaults.
    let simple = project_batch(
        &batch,
        &[col(3), col(0), ScalarExpr::add(col(0), lit(Value::Int(1)))],
    )
    .unwrap();
    assert_eq!(simple.schema[0].0, "t");
    assert_eq!(simple.schema[1].0, "i");
    assert_eq!(simple.schema[2].0, "expr_2");
    for row_idx in 0..batch.num_rows {
        assert_eq!(simple.get_value(0, row_idx), rows[row_idx][3]);
        assert_eq!(simple.get_value(1, row_idx), rows[row_idx][0]);
        assert_eq!(
            simple.get_value(2, row_idx),
            oracle_expr(&rows[row_idx], &ScalarExpr::add(col(0), lit(Value::Int(1))))
        );
    }

    // Selection projection.
    let selection = [5usize, 1, 2, 5];
    let selected = project_batch_selected(&batch, &selection, &[col(3), col(0)]).unwrap();
    assert_eq!(selected.num_rows, selection.len());
    for (out_row, &src_row) in selection.iter().enumerate() {
        assert_eq!(selected.get_value(0, out_row), rows[src_row][3]);
        assert_eq!(selected.get_value(1, out_row), rows[src_row][0]);
    }

    // evaluate single expr on selection.
    let eval = eval_expr(&batch, Some(&selection), &ScalarExpr::add(col(0), col(0))).unwrap();
    for (out_row, &src_row) in selection.iter().enumerate() {
        assert_eq!(
            eval.get_value(out_row),
            oracle_expr(&rows[src_row], &ScalarExpr::add(col(0), col(0)))
        );
    }

    // Empty batch projection.
    let empty = make_batch(&all_types_schema(), &[]);
    let empty_proj = project_batch(&empty, &[col(0), ScalarExpr::add(col(0), col(0))]).unwrap();
    assert_eq!(empty_proj.num_rows, 0);
    assert_eq!(empty_proj.columns[0].len(), 0);

    // Error paths.
    let div_zero = ScalarExpr::div(col(0), lit(Value::Int(0)));
    assert!(project_batch(&batch, &[div_zero]).is_err());
    let wrong_type = func(ScalarFunc::Lower, vec![col(0)]);
    assert!(project_batch(&batch, &[wrong_type]).is_err());
    assert!(project_batch(&batch, &[col(99)]).is_err());
    assert!(project_batch_selected(&batch, &[99], &[col(0)]).is_err());
    assert!(project_batch(
        &batch,
        &[func(
            ScalarFunc::Abs,
            vec![func(ScalarFunc::Lower, vec![col(3)])]
        )]
    )
    .is_err());
}

#[test]
fn test_hash_group_aggregate_matches_oracle() {
    let schema = vec![
        ("grp_text", ColumnType::Text),
        ("grp_int", ColumnType::Int),
        ("val_int", ColumnType::Int),
        ("val_float", ColumnType::Float),
        ("val_text", ColumnType::Text),
        ("flag", ColumnType::Bool),
    ];
    let mut rows = Vec::new();
    // 40 rows, duplicates, null keys, null values.
    for i in 0..40i64 {
        let g = match i % 7 {
            0 => Value::Text("a".into()),
            1 => Value::Text("b".into()),
            2 => Value::Text("".into()),
            3 => Value::Null,
            4 => Value::Text("żółw".into()),
            5 => Value::Text("dup".into()),
            _ => Value::Text("dup".into()),
        };
        let gi = match i % 5 {
            0 => Value::Null,
            1 => Value::Int(1),
            2 => Value::Int(1),
            3 => Value::Int(2),
            _ => Value::Int(-3),
        };
        let vi = if i % 4 == 0 {
            Value::Null
        } else {
            Value::Int((i * 7) % 23 - 11)
        };
        let vf = if i % 6 == 0 {
            Value::Null
        } else {
            Value::Float((i as f64) * 1.25 - 10.0)
        };
        let vt = if i % 8 == 0 {
            Value::Null
        } else {
            Value::Text(format!("s{:02}", i % 9))
        };
        let flag = if i % 3 == 0 {
            Value::Bool(true)
        } else if i % 11 == 0 {
            Value::Null
        } else {
            Value::Bool(false)
        };
        rows.push(vec![g, gi, vi, vf, vt, flag]);
    }
    let batch = make_batch(&schema, &rows);
    let aggs = vec![
        AggFunc::Count,
        AggFunc::Sum(2),
        AggFunc::Avg(2),
        AggFunc::Sum(3),
        AggFunc::Avg(3),
        AggFunc::Min(2),
        AggFunc::Max(2),
        AggFunc::Min(4),
        AggFunc::Max(4),
    ];

    let all_indices: Vec<usize> = (0..batch.num_rows).collect();
    let selections: Vec<Option<Vec<usize>>> = vec![
        None,
        Some(all_indices.clone()),
        Some(vec![0, 2, 5, 7, 11, 17, 22, 33, 39]),
        Some(vec![]),
    ];

    for group_cols in [vec![0usize], vec![0, 1], vec![4, 5, 2]] {
        for selection in &selections {
            let selected: Vec<usize> = match selection {
                Some(sel) => sel.clone(),
                None => all_indices.clone(),
            };
            let expected = oracle_grouped(&rows, &selected, &group_cols, &aggs);
            let actual = hash_group_by_aggregate(&batch, &group_cols, selection.as_deref(), &aggs);
            assert_eq!(actual, expected, "cols={group_cols:?} sel={selection:?}");
        }
    }

    // Existing single-column BTreeMap API matches the oracle.
    let expected_map: BTreeMap<Value, Vec<Value>> =
        oracle_grouped(&rows, &all_indices, &[0], &aggs)
            .into_iter()
            .map(|(mut k, v)| (k.pop().unwrap(), v))
            .collect();
    assert_eq!(group_by_aggregate(&batch, 0, None, &aggs), expected_map);

    // Global aggregate matches oracle.
    for selection in &selections {
        let selected: Vec<usize> = match selection {
            Some(sel) => sel.clone(),
            None => all_indices.clone(),
        };
        let expected = oracle_aggregate(&rows, &selected, &aggs);
        let actual = aggregate(&batch, selection.as_deref(), &aggs);
        assert_eq!(actual, expected, "global sel={selection:?}");
    }
    assert_eq!(
        aggregate(&batch, Some(&[]), &aggs),
        oracle_aggregate(&rows, &[], &aggs)
    );

    // Empty batch.
    let empty = make_batch(&schema, &[]);
    assert!(hash_group_by_aggregate(&empty, &[0], None, &aggs).is_empty());
    assert!(group_by_aggregate(&empty, 0, None, &aggs).is_empty());
    assert_eq!(
        aggregate(
            &empty,
            None,
            &[
                AggFunc::Count,
                AggFunc::Sum(2),
                AggFunc::Avg(3),
                AggFunc::Min(4),
                AggFunc::Max(4)
            ]
        ),
        vec![
            Value::Int(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null
        ]
    );

    // Force hash-table growth beyond initial capacity (> 16 groups).
    let many_rows: Vec<Vec<Value>> = (0..200i64)
        .map(|i| {
            vec![
                Value::Text(format!("g{}", i % 53)),
                Value::Int(i % 53),
                Value::Int(i),
                Value::Float(i as f64 / 2.0),
                Value::Text(format!("v{}", i % 53)),
                Value::Bool(i % 2 == 0),
            ]
        })
        .collect();
    let many_batch = make_batch(&schema, &many_rows);
    let many_indices: Vec<usize> = (0..many_batch.num_rows).collect();
    assert_eq!(
        hash_group_by_aggregate(&many_batch, &[0, 1], None, &aggs),
        oracle_grouped(&many_rows, &many_indices, &[0, 1], &aggs)
    );
}

#[test]
fn test_sort_top_k_and_take_match_oracle() {
    let rows = test_rows_all_types();
    let batch = make_batch(&all_types_schema(), &rows);

    let key_sets = vec![
        vec![SortKey::asc(0)],
        vec![SortKey::desc(0)],
        vec![SortKey::asc_nulls_first(0)],
        vec![SortKey::desc_nulls_last(0)],
        vec![SortKey::asc(3), SortKey::desc(0)],
        vec![
            SortKey::asc(1),
            SortKey::asc_nulls_first(6),
            SortKey::desc(2),
        ],
        vec![SortKey::desc(4), SortKey::asc(5)],
        vec![SortKey::asc(0), SortKey::asc(0)], // duplicate key
    ];

    for keys in &key_sets {
        let mut expected: Vec<usize> = (0..batch.num_rows).collect();
        expected.sort_by(|&a, &b| oracle_cmp_rows(&batch, a, b, keys).then(a.cmp(&b)));
        assert_eq!(sort_indices(&batch, keys), expected, "{keys:?}");

        for k in [0usize, 1, 2, 4, batch.num_rows, batch.num_rows + 3] {
            let expected_top: Vec<usize> = expected.iter().copied().take(k).collect();
            assert_eq!(top_k(&batch, keys, k), expected_top, "k={k} {keys:?}");
        }

        let sorted_batch = sort_batch(&batch, keys).unwrap();
        assert_eq!(sorted_batch.num_rows, batch.num_rows);
        for (out_row, &src_row) in expected.iter().enumerate() {
            for col in 0..batch.columns.len() {
                assert_eq!(
                    sorted_batch.get_value(col, out_row),
                    batch.get_value(col, src_row)
                );
            }
        }

        let top_batch = top_k_batch(&batch, keys, 3).unwrap();
        assert_eq!(top_batch.num_rows, 3.min(batch.num_rows));
        for (out_row, &src_row) in expected.iter().take(3).enumerate() {
            for col in 0..batch.columns.len() {
                assert_eq!(
                    top_batch.get_value(col, out_row),
                    batch.get_value(col, src_row)
                );
            }
        }

        // Selection sort preserves selection order for ties.
        let selection = vec![5usize, 1, 2, 4, 0];
        let mut selected: Vec<(usize, usize)> = selection
            .iter()
            .copied()
            .enumerate()
            .map(|(pos, row)| (row, pos))
            .collect();
        selected
            .sort_by(|&(a, ap), &(b, bp)| oracle_cmp_rows(&batch, a, b, keys).then(ap.cmp(&bp)));
        let expected_selected: Vec<usize> = selected.into_iter().map(|(row, _)| row).collect();
        assert_eq!(
            sort_selection(&batch, &selection, keys).unwrap(),
            expected_selected
        );
    }

    // take_batch with duplicates and reversed order.
    let order = [5usize, 0, 5, 2];
    let taken = take_batch(&batch, &order).unwrap();
    assert_eq!(taken.num_rows, order.len());
    for (out_row, &src_row) in order.iter().enumerate() {
        for col in 0..batch.columns.len() {
            assert_eq!(taken.get_value(col, out_row), batch.get_value(col, src_row));
        }
    }
    assert!(take_batch(&batch, &[99]).is_err());

    // Empty batch.
    let empty = make_batch(&all_types_schema(), &[]);
    assert!(sort_indices(&empty, &[SortKey::asc(0)]).is_empty());
    assert!(top_k(&empty, &[SortKey::asc(0)], 5).is_empty());
    assert_eq!(take_batch(&empty, &[]).unwrap().num_rows, 0);
    assert_eq!(sort_batch(&empty, &[SortKey::asc(0)]).unwrap().num_rows, 0);
}

fn oracle_join(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
    join_type: JoinType,
) -> JoinResult {
    let mut result = JoinResult {
        left_rows: Vec::new(),
        right_rows: Vec::new(),
    };
    for lrow in 0..left.num_rows {
        let mut matched = false;
        for rrow in 0..right.num_rows {
            let mut equal = true;
            for (&lk, &rk) in left_keys.iter().zip(right_keys) {
                let lv = left.get_value(lk, lrow);
                let rv = right.get_value(rk, rrow);
                if lv.is_null() || rv.is_null() || cmp_value(&lv, &rv) != Ordering::Equal {
                    equal = false;
                    break;
                }
            }
            if equal {
                result.left_rows.push(lrow);
                result.right_rows.push(Some(rrow));
                matched = true;
            }
        }
        if !matched && join_type == JoinType::Left {
            result.left_rows.push(lrow);
            result.right_rows.push(None);
        }
    }
    result
}

fn check_join(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
    join_type: JoinType,
) {
    let expected = oracle_join(left, right, left_keys, right_keys, join_type);
    let actual = hash_join_indices(left, right, left_keys, right_keys, join_type).unwrap();
    assert_eq!(actual, expected);
    let out = hash_join_batch(left, right, left_keys, right_keys, join_type).unwrap();
    assert_eq!(out.num_rows, expected.len());
    assert_eq!(out.schema.len(), left.schema.len() + right.schema.len());
    for (out_row, (&lrow, rrow)) in actual.left_rows.iter().zip(&actual.right_rows).enumerate() {
        for lcol in 0..left.columns.len() {
            assert_eq!(out.get_value(lcol, out_row), left.get_value(lcol, lrow));
        }
        for rcol in 0..right.columns.len() {
            let actual_val = out.get_value(left.columns.len() + rcol, out_row);
            match rrow {
                Some(rrow) => {
                    assert_eq!(actual_val, right.get_value(rcol, *rrow))
                }
                None => assert!(actual_val.is_null()),
            }
        }
    }
}

#[test]
fn test_hash_join_inner_left_matches_oracle() {
    // Multi-column key with all key types, duplicates, and NULL keys.
    let left_schema = vec![
        ("k1", ColumnType::Int),
        ("k2", ColumnType::Text),
        ("kf", ColumnType::Float),
        ("kb", ColumnType::Bool),
        ("kd", ColumnType::Date),
        ("kts", ColumnType::Timestamp),
        ("kblob", ColumnType::Blob),
        ("lv", ColumnType::Text),
    ];
    let right_schema = vec![
        ("rk1", ColumnType::Int),
        ("rk2", ColumnType::Text),
        ("rkf", ColumnType::Float),
        ("rkb", ColumnType::Bool),
        ("rkd", ColumnType::Date),
        ("rkts", ColumnType::Timestamp),
        ("rkblob", ColumnType::Blob),
        ("kv", ColumnType::Text),
        ("lv", ColumnType::Int), // name collision with left "lv"
    ];
    let key_rows: Vec<(Value, Value, Value, Value, Value, Value, Value)> = vec![
        (
            Value::Int(1),
            Value::Text("a".into()),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Date(0),
            Value::Timestamp(10),
            Value::Blob(vec![1]),
        ),
        (
            Value::Int(1),
            Value::Text("a".into()),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Date(0),
            Value::Timestamp(10),
            Value::Blob(vec![1]),
        ),
        (
            Value::Int(2),
            Value::Text("b".into()),
            Value::Float(-0.0),
            Value::Bool(false),
            Value::Date(-2),
            Value::Timestamp(-5),
            Value::Blob(vec![]),
        ),
        (
            Value::Null,
            Value::Text("a".into()),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Date(0),
            Value::Timestamp(10),
            Value::Blob(vec![1]),
        ),
        (
            Value::Int(1),
            Value::Null,
            Value::Float(1.5),
            Value::Bool(true),
            Value::Date(0),
            Value::Timestamp(10),
            Value::Blob(vec![1]),
        ),
        (
            Value::Int(3),
            Value::Text("c".into()),
            Value::Float(0.0),
            Value::Bool(true),
            Value::Date(7),
            Value::Timestamp(99),
            Value::Blob(vec![0, 255]),
        ),
    ];
    let left_rows: Vec<Vec<Value>> = key_rows
        .iter()
        .enumerate()
        .map(|(i, k)| {
            vec![
                k.0.clone(),
                k.1.clone(),
                k.2.clone(),
                k.3.clone(),
                k.4.clone(),
                k.5.clone(),
                k.6.clone(),
                Value::Text(format!("L{i}")),
            ]
        })
        .collect();
    let right_rows: Vec<Vec<Value>> = key_rows
        .iter()
        .enumerate()
        .map(|(i, k)| {
            vec![
                k.0.clone(),
                k.1.clone(),
                k.2.clone(),
                k.3.clone(),
                k.4.clone(),
                k.5.clone(),
                k.6.clone(),
                Value::Text(format!("R{i}")),
                Value::Int(i as i64),
            ]
        })
        .collect();
    let left = make_batch(&left_schema, &left_rows);
    let right = make_batch(&right_schema, &right_rows);
    let left_keys = [0usize, 1, 2, 3, 4, 5, 6];
    let right_keys = [0usize, 1, 2, 3, 4, 5, 6];

    check_join(&left, &right, &left_keys, &right_keys, JoinType::Inner);
    check_join(&left, &right, &left_keys, &right_keys, JoinType::Left);
    assert_eq!(
        hash_join(&left, &right, &left_keys, &right_keys).unwrap(),
        hash_join_batch(&left, &right, &left_keys, &right_keys, JoinType::Inner).unwrap()
    );

    // Name collision suffixing is deterministic.
    let joined = hash_join(&left, &right, &left_keys, &right_keys).unwrap();
    assert_eq!(joined.schema[7].0, "lv");
    assert_eq!(joined.schema[16].0, "lv_right");

    // -0.0 and 0.0 match under deterministic Value equality; NULL keys do not match.
    let zero_left = make_batch(
        &[("k", ColumnType::Float), ("v", ColumnType::Int)],
        &[
            vec![Value::Float(-0.0), Value::Int(1)],
            vec![Value::Float(0.0), Value::Int(2)],
            vec![Value::Null, Value::Int(3)],
        ],
    );
    let zero_right = make_batch(
        &[("k", ColumnType::Float), ("v", ColumnType::Int)],
        &[
            vec![Value::Float(0.0), Value::Int(10)],
            vec![Value::Null, Value::Int(20)],
        ],
    );
    check_join(&zero_left, &zero_right, &[0], &[0], JoinType::Inner);
    check_join(&zero_left, &zero_right, &[0], &[0], JoinType::Left);

    // Single-column join over each key type, small batches.
    for ty in [
        ColumnType::Int,
        ColumnType::Float,
        ColumnType::Bool,
        ColumnType::Text,
        ColumnType::Blob,
        ColumnType::Date,
        ColumnType::Timestamp,
    ] {
        let vals = match ty {
            ColumnType::Int => vec![Value::Int(1), Value::Int(2), Value::Null],
            ColumnType::Float => vec![Value::Float(1.5), Value::Float(-2.0), Value::Null],
            ColumnType::Bool => vec![Value::Bool(true), Value::Bool(false), Value::Null],
            ColumnType::Text => vec![
                Value::Text("x".into()),
                Value::Text("y".into()),
                Value::Null,
            ],
            ColumnType::Blob => vec![Value::Blob(vec![1]), Value::Blob(vec![2]), Value::Null],
            ColumnType::Date => vec![Value::Date(1), Value::Date(2), Value::Null],
            ColumnType::Timestamp => {
                vec![Value::Timestamp(1), Value::Timestamp(2), Value::Null]
            }
            other => panic!("legacy test does not cover {other:?}"),
        };
        let lrows: Vec<Vec<Value>> = vals
            .iter()
            .enumerate()
            .map(|(i, v)| vec![v.clone(), Value::Int(i as i64)])
            .collect();
        let rrows: Vec<Vec<Value>> = vals
            .iter()
            .rev()
            .enumerate()
            .map(|(i, v)| vec![v.clone(), Value::Int(100 + i as i64)])
            .collect();
        let lb = make_batch(&[("k", ty), ("v", ColumnType::Int)], &lrows);
        let rb = make_batch(&[("k", ty), ("v", ColumnType::Int)], &rrows);
        check_join(&lb, &rb, &[0], &[0], JoinType::Inner);
        check_join(&lb, &rb, &[0], &[0], JoinType::Left);

        // Empty sides.
        let empty = make_batch(&[("k", ty), ("v", ColumnType::Int)], &[]);
        check_join(&lb, &empty, &[0], &[0], JoinType::Inner);
        check_join(&lb, &empty, &[0], &[0], JoinType::Left);
        check_join(&empty, &rb, &[0], &[0], JoinType::Inner);
        check_join(&empty, &rb, &[0], &[0], JoinType::Left);
    }

    // Validation errors.
    let small_l = make_batch(&[("a", ColumnType::Int), ("b", ColumnType::Text)], &[]);
    let small_r = make_batch(&[("c", ColumnType::Int), ("d", ColumnType::Text)], &[]);
    assert!(hash_join_indices(&small_l, &small_r, &[], &[], JoinType::Inner).is_err());
    assert!(hash_join_indices(&small_l, &small_r, &[0], &[1], JoinType::Inner).is_err());
    assert!(hash_join_indices(&small_l, &small_r, &[0], &[0], JoinType::Inner).is_ok());
    assert!(hash_join_indices(&small_l, &small_r, &[5], &[0], JoinType::Inner).is_err());
}

#[test]
fn test_coalesce_all_column_types() {
    let rows = vec![
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        vec![
            Value::Int(1),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("a".into()),
            Value::Blob(vec![1]),
            Value::Date(3),
            Value::Timestamp(4),
        ],
        vec![
            Value::Null,
            Value::Float(-2.0),
            Value::Bool(false),
            Value::Text("b".into()),
            Value::Blob(vec![2, 3]),
            Value::Date(-1),
            Value::Timestamp(-9),
        ],
    ];
    let batch = make_batch(&all_types_schema(), &rows);
    let exprs = vec![
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(0), ScalarExpr::lit(Value::Int(99))],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(1), ScalarExpr::lit(Value::Float(0.25))],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(2), ScalarExpr::lit(Value::Bool(false))],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![
                ScalarExpr::col(3),
                ScalarExpr::lit(Value::Null),
                ScalarExpr::lit(Value::Text("z".into())),
            ],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(4), ScalarExpr::lit(Value::Blob(vec![7]))],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(5), ScalarExpr::lit(Value::Date(8))],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(6), ScalarExpr::lit(Value::Timestamp(12))],
        ),
    ];
    let out = project_batch(&batch, &exprs).unwrap();
    for (col, expr) in exprs.iter().enumerate() {
        for row in 0..batch.num_rows {
            assert_eq!(
                out.get_value(col, row),
                oracle_expr(&rows[row], expr),
                "col {col} row {row}"
            );
        }
    }
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0
    }

    fn range(&mut self, n: u64) -> u64 {
        (self.next() >> 16) % n
    }

    fn bool(&mut self, num: u64, den: u64) -> bool {
        self.range(den) < num
    }
}

fn random_value(rng: &mut Lcg, ty: ColumnType) -> Value {
    if rng.bool(1, 5) {
        return Value::Null;
    }
    match ty {
        ColumnType::Int => Value::Int(rng.range(21) as i64 - 10),
        ColumnType::Float => {
            let raw = rng.range(17) as f64 - 8.0;
            Value::Float(raw * 0.5)
        }
        ColumnType::Bool => Value::Bool(rng.bool(1, 2)),
        ColumnType::Text => {
            let samples = ["", "a", "abc", "  pad  ", "żółw", "dup", "dup"];
            Value::Text(samples[rng.range(samples.len() as u64) as usize].to_string())
        }
        ColumnType::Blob => {
            let len = rng.range(4) as usize;
            let bytes: Vec<u8> = (0..len).map(|_| rng.range(256) as u8).collect();
            Value::Blob(bytes)
        }
        ColumnType::Date => Value::Date(rng.range(11) as i32 - 5),
        ColumnType::Timestamp => Value::Timestamp(rng.range(21) as i64 - 10),
        other => panic!("legacy test does not generate {other:?}"),
    }
}

fn random_batch(rng: &mut Lcg, rows: usize) -> Vec<Vec<Value>> {
    let schema = all_types_schema();
    (0..rows)
        .map(|_| {
            schema
                .iter()
                .map(|&(_, ty)| random_value(rng, ty))
                .collect()
        })
        .collect()
}

fn random_pred(rng: &mut Lcg, schema: &[(&str, ColumnType)]) -> ColumnPredicate {
    let col = rng.range(schema.len() as u64) as usize;
    let ty = schema[col].1;
    match rng.range(8) {
        0 => ColumnPredicate::IsNotNull(col),
        1 => ColumnPredicate::IsNull(col),
        _ => {
            let rhs = match ty {
                ColumnType::Int => Value::Int(rng.range(21) as i64 - 10),
                ColumnType::Float => Value::Float((rng.range(17) as f64 - 8.0) * 0.5),
                ColumnType::Bool => Value::Bool(rng.bool(1, 2)),
                ColumnType::Text => {
                    Value::Text(["", "a", "abc", "dup", "żółw"][rng.range(5) as usize].to_string())
                }
                ColumnType::Blob => Value::Blob(vec![rng.range(3) as u8]),
                ColumnType::Date => Value::Date(rng.range(11) as i32 - 5),
                ColumnType::Timestamp => Value::Timestamp(rng.range(21) as i64 - 10),
                other => panic!("legacy test does not generate {other:?}"),
            };
            match rng.range(6) {
                0 => ColumnPredicate::Eq(col, rhs),
                1 => ColumnPredicate::Neq(col, rhs),
                2 => ColumnPredicate::Lt(col, rhs),
                3 => ColumnPredicate::Le(col, rhs),
                4 => ColumnPredicate::Gt(col, rhs),
                _ => ColumnPredicate::Ge(col, rhs),
            }
        }
    }
}

fn random_filter_tree(rng: &mut Lcg, schema: &[(&str, ColumnType)], depth: usize) -> FilterExpr {
    if depth == 0 {
        return FilterExpr::Pred(random_pred(rng, schema));
    }
    match rng.range(4) {
        0 => FilterExpr::Pred(random_pred(rng, schema)),
        1 => FilterExpr::and(vec![
            random_filter_tree(rng, schema, depth - 1),
            random_filter_tree(rng, schema, depth - 1),
        ]),
        2 => FilterExpr::or(vec![
            random_filter_tree(rng, schema, depth - 1),
            random_filter_tree(rng, schema, depth - 1),
        ]),
        _ => FilterExpr::not(random_filter_tree(rng, schema, depth - 1)),
    }
}

#[test]
fn test_randomized_vectorized_ops_match_row_oracle() {
    let schema = all_types_schema();
    let mut rng = Lcg(0xA11C_0FFE_1234_5678);
    for case in 0..24 {
        let rows = random_batch(&mut rng, 6 + (case as usize * 3) % 35);
        let batch = make_batch(&schema, &rows);
        let indices: Vec<usize> = (0..batch.num_rows).collect();

        // Filters with selection bitmap.
        let filter = random_filter_tree(&mut rng, &schema, 2);
        let expected = oracle_filter_rows(&batch, &filter);
        assert_eq!(filter_batch_expr(&batch, &filter), expected, "case {case}");
        if !indices.is_empty() {
            let selected_rows: Vec<usize> =
                indices.iter().copied().filter(|_| rng.bool(1, 2)).collect();
            let selection = SelectionBitmap::from_indices(batch.num_rows, &selected_rows).unwrap();
            let mut expected_sel: Vec<usize> = expected
                .iter()
                .copied()
                .filter(|r| selected_rows.contains(r))
                .collect();
            expected_sel.sort_unstable();
            assert_eq!(
                filter_bitmap_expr(&batch, &filter, Some(&selection)).indices(),
                expected_sel,
                "case {case}"
            );
        }

        // Projections.
        let exprs = vec![
            ScalarExpr::add(
                ScalarExpr::col(0),
                ScalarExpr::mul(ScalarExpr::col(0), ScalarExpr::lit(Value::Int(3))),
            ),
            ScalarExpr::div(ScalarExpr::col(0), ScalarExpr::lit(Value::Int(4))),
            ScalarExpr::binary(
                BinaryOp::Sub,
                ScalarExpr::mul(ScalarExpr::col(1), ScalarExpr::lit(Value::Float(1.5))),
                ScalarExpr::col(0),
            ),
            ScalarExpr::func(ScalarFunc::Lower, vec![ScalarExpr::col(3)]),
            ScalarExpr::func(
                ScalarFunc::Substr,
                vec![
                    ScalarExpr::col(3),
                    ScalarExpr::lit(Value::Int(2)),
                    ScalarExpr::lit(Value::Int(3)),
                ],
            ),
            ScalarExpr::func(ScalarFunc::Trim, vec![ScalarExpr::col(3)]),
            ScalarExpr::func(
                ScalarFunc::Coalesce,
                vec![
                    ScalarExpr::col(3),
                    ScalarExpr::lit(Value::Text("fb".into())),
                ],
            ),
            ScalarExpr::func(ScalarFunc::Length, vec![ScalarExpr::col(4)]),
            ScalarExpr::func(
                ScalarFunc::Round,
                vec![ScalarExpr::col(1), ScalarExpr::lit(Value::Int(2))],
            ),
            ScalarExpr::func(ScalarFunc::Abs, vec![ScalarExpr::col(1)]),
        ];
        let out = project_batch(&batch, &exprs).unwrap();
        for (col, expr) in exprs.iter().enumerate() {
            for row in 0..batch.num_rows {
                assert_eq!(
                    out.get_value(col, row),
                    oracle_expr(&rows[row], expr),
                    "case {case} col {col} row {row}"
                );
            }
        }

        // Hash grouping + global aggregation.
        let g1 = rng.range(schema.len() as u64) as usize;
        let g2 = rng.range(schema.len() as u64) as usize;
        let aggs = vec![
            AggFunc::Count,
            AggFunc::Sum(0),
            AggFunc::Avg(1),
            AggFunc::Min(3),
            AggFunc::Max(3),
            AggFunc::Min(6),
            AggFunc::Max(6),
        ];
        let sel: Option<Vec<usize>> = if rng.bool(1, 2) {
            None
        } else {
            Some(indices.iter().copied().filter(|_| rng.bool(1, 2)).collect())
        };
        let selected_rows = match &sel {
            Some(s) => s.clone(),
            None => indices.clone(),
        };
        let group_cols = if g1 == g2 { vec![g1] } else { vec![g1, g2] };
        assert_eq!(
            hash_group_by_aggregate(&batch, &group_cols, sel.as_deref(), &aggs),
            oracle_grouped(&rows, &selected_rows, &group_cols, &aggs),
            "case {case} group {group_cols:?}"
        );
        assert_eq!(
            aggregate(&batch, sel.as_deref(), &aggs),
            oracle_aggregate(&rows, &selected_rows, &aggs),
            "case {case} global"
        );

        // Sort and top-K.
        let key_count = 1 + rng.range(2) as usize;
        let mut keys = Vec::new();
        for _ in 0..key_count {
            let col = rng.range(schema.len() as u64) as usize;
            keys.push(match rng.range(4) {
                0 => SortKey::asc(col),
                1 => SortKey::desc(col),
                2 => SortKey::asc_nulls_first(col),
                _ => SortKey::desc_nulls_last(col),
            });
        }
        let mut expected_sorted = indices.clone();
        expected_sorted.sort_by(|&a, &b| oracle_cmp_rows(&batch, a, b, &keys).then(a.cmp(&b)));
        assert_eq!(sort_indices(&batch, &keys), expected_sorted, "case {case}");
        let k = rng.range((batch.num_rows + 2) as u64) as usize;
        assert_eq!(
            top_k(&batch, &keys, k),
            expected_sorted.iter().copied().take(k).collect::<Vec<_>>(),
            "case {case} topk {k}"
        );

        // Hash join against another random batch (keys: Int, Text).
        let right_rows = random_batch(&mut rng, 4 + (case as usize * 2) % 23);
        let right = make_batch(&schema, &right_rows);
        check_join(&batch, &right, &[0, 3], &[0, 3], JoinType::Inner);
        check_join(&batch, &right, &[0, 3], &[0, 3], JoinType::Left);
        check_join(&batch, &right, &[1, 6], &[1, 6], JoinType::Left);
    }
}
