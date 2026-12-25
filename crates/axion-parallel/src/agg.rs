//! Deterministic aggregate accumulators shared by row and columnar helpers.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use axion_columnar::AggFunc;
use axion_schema::{cmp_value, codec, Value};

pub(crate) enum AggAccum {
    Count(i64),
    CountDistinct(BTreeSet<Vec<u8>>),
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

pub(crate) fn new_accums(aggs: &[AggFunc]) -> Vec<AggAccum> {
    aggs.iter().copied().map(AggAccum::new).collect()
}

impl AggAccum {
    pub(crate) fn new(func: AggFunc) -> Self {
        match func {
            AggFunc::Count | AggFunc::CountCol(_) => AggAccum::Count(0),
            AggFunc::CountDistinct(_) => AggAccum::CountDistinct(BTreeSet::new()),
            AggFunc::Sum(_) => AggAccum::Sum {
                int_sum: 0,
                float_sum: 0.0,
                is_float: false,
                count: 0,
            },
            AggFunc::Min(_) => AggAccum::Min(None),
            AggFunc::Max(_) => AggAccum::Max(None),
            AggFunc::Avg(_) => AggAccum::Avg { sum: 0.0, count: 0 },
        }
    }

    pub(crate) fn feed_value(&mut self, func: AggFunc, value: &Value) {
        match (self, func) {
            (AggAccum::Count(count), AggFunc::Count) => {
                *count += 1;
            }
            (AggAccum::Count(count), AggFunc::CountCol(_)) => {
                if !value.is_null() {
                    *count += 1;
                }
            }
            (AggAccum::CountDistinct(seen), AggFunc::CountDistinct(_)) => {
                if !value.is_null() {
                    seen.insert(codec::encode_key_value(value));
                }
            }
            (
                AggAccum::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggFunc::Sum(_),
            ) => match value {
                Value::Int(i) => {
                    *int_sum += *i;
                    *count += 1;
                }
                Value::Float(f) => {
                    *is_float = true;
                    *float_sum += *f;
                    *count += 1;
                }
                _ => {}
            },
            (AggAccum::Min(current), AggFunc::Min(_)) => {
                if !value.is_null() {
                    match current {
                        None => *current = Some(value.clone()),
                        Some(existing) => {
                            if cmp_value(value, existing) == Ordering::Less {
                                *existing = value.clone();
                            }
                        }
                    }
                }
            }
            (AggAccum::Max(current), AggFunc::Max(_)) => {
                if !value.is_null() {
                    match current {
                        None => *current = Some(value.clone()),
                        Some(existing) => {
                            if cmp_value(value, existing) == Ordering::Greater {
                                *existing = value.clone();
                            }
                        }
                    }
                }
            }
            (AggAccum::Avg { sum, count }, AggFunc::Avg(_)) => match value {
                Value::Int(i) => {
                    *sum += *i as f64;
                    *count += 1;
                }
                Value::Float(f) => {
                    *sum += *f;
                    *count += 1;
                }
                _ => {}
            },
            _ => unreachable!("aggregate function and accumulator mismatch"),
        }
    }

    /// Merges `other` into `self`. Callers process chunks in index order so partial
    /// reductions combine deterministically.
    pub(crate) fn merge(&mut self, other: AggAccum) {
        match (self, other) {
            (AggAccum::Count(a), AggAccum::Count(b)) => *a += b,
            (AggAccum::CountDistinct(a), AggAccum::CountDistinct(b)) => {
                a.extend(b);
            }
            (
                AggAccum::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggAccum::Sum {
                    int_sum: oi,
                    float_sum: of,
                    is_float: oif,
                    count: oc,
                },
            ) => {
                *int_sum += oi;
                *float_sum += of;
                *is_float |= oif;
                *count += oc;
            }
            (AggAccum::Min(a), AggAccum::Min(b)) => {
                if let Some(candidate) = b {
                    match a {
                        None => *a = Some(candidate),
                        Some(existing) => {
                            if cmp_value(&candidate, existing) == Ordering::Less {
                                *existing = candidate;
                            }
                        }
                    }
                }
            }
            (AggAccum::Max(a), AggAccum::Max(b)) => {
                if let Some(candidate) = b {
                    match a {
                        None => *a = Some(candidate),
                        Some(existing) => {
                            if cmp_value(&candidate, existing) == Ordering::Greater {
                                *existing = candidate;
                            }
                        }
                    }
                }
            }
            (AggAccum::Avg { sum, count }, AggAccum::Avg { sum: os, count: oc }) => {
                *sum += os;
                *count += oc;
            }
            _ => unreachable!("aggregate accumulator merge mismatch"),
        }
    }

    pub(crate) fn finish(self) -> Value {
        match self {
            AggAccum::Count(count) => Value::Int(count),
            AggAccum::CountDistinct(seen) => Value::Int(seen.len() as i64),
            AggAccum::Sum {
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
            AggAccum::Min(value) | AggAccum::Max(value) => value.unwrap_or(Value::Null),
            AggAccum::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / count as f64)
                }
            }
        }
    }
}

pub(crate) fn merge_partials(parts: Vec<Vec<AggAccum>>) -> Vec<AggAccum> {
    let mut parts = parts.into_iter();
    let Some(mut combined) = parts.next() else {
        return Vec::new();
    };
    for part in parts {
        for (dst, src) in combined.iter_mut().zip(part) {
            dst.merge(src);
        }
    }
    combined
}
