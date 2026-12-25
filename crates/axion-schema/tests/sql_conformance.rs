mod support;

use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};
use support::*;

fn fixed_single_table_queries() -> Vec<Query> {
    use CmpOp::*;
    use SelectExpr as S;

    let mut qs = Vec::new();
    qs.push(Query::star("users").order(OrderBy::Source("id".into()), true));
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("name"), S::col("dept")])
            .filter(Pred::cmp("dept", Eq, OVal::Text("eng".into())))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("age"), S::col("name")])
            .filter(Pred::cmp("age", Ge, OVal::Int(30)))
            .filter(Pred::cmp("age", Lt, OVal::Int(50)))
            .order(OrderBy::Output("age".into()), false)
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("score")])
            .filter(Pred::cmp("score", Gt, OVal::Float(2.5)))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("name", Eq, OVal::Text("Alice".into())))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("name", Neq, OVal::Text("alice".into())))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("active", Eq, OVal::Bool(true)))
            .order_asc("id"),
    );
    for (value, negated) in [(true, false), (true, true), (false, false), (false, true)] {
        qs.push(
            Query::new("users", vec![S::col("id")])
                .filter(Pred::is_bool("active", value, negated))
                .order_asc("id"),
        );
    }
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::is_null("name", false))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::is_null("dept", true))
            .order_asc("id"),
    );

    for (pattern, ci, negated) in [
        ("A%", false, false),
        ("al%", true, false),
        ("%a%", false, true),
        ("a\\_b", false, false),
        ("100\\%", false, false),
        ("_lice", false, false),
        ("%É%", true, false),
        ("z%", true, true),
        ("%", false, false),
        ("%", true, true),
    ] {
        qs.push(
            Query::new("users", vec![S::col("id")])
                .filter(Pred::like("name", pattern, ci, negated))
                .order_asc("id"),
        );
    }

    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::in_list(
                "age",
                false,
                vec![OVal::Int(18), OVal::Int(25), OVal::Int(30), OVal::Int(99)],
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::in_list(
                "dept",
                false,
                vec![
                    OVal::Text("eng".into()),
                    OVal::Text("ops".into()),
                    OVal::Null,
                ],
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::in_list(
                "dept",
                true,
                vec![OVal::Text("eng".into()), OVal::Text("sales".into())],
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::in_list("age", true, vec![OVal::Int(1), OVal::Null]))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::in_list(
                "name",
                false,
                vec![OVal::Text("Bob".into()), OVal::Text("Carol".into())],
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::between("age", false, OVal::Int(20), OVal::Int(35)))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::between(
                "name",
                false,
                OVal::Text("A".into()),
                OVal::Text("C".into()),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::between(
                "score",
                false,
                OVal::Float(-1.0),
                OVal::Float(2.0),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::between("age", true, OVal::Int(25), OVal::Int(40)))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::between(
                "age",
                true,
                OVal::Null,
                OVal::Int(40),
            ))
            .order_asc("id"),
    );

    // Three-valued logic with NULL cells.
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::or(vec![
                Pred::cmp("dept", Eq, OVal::Text("eng".into())),
                Pred::cmp("age", Lt, OVal::Int(25)),
            ]))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::not(Pred::or(vec![
                Pred::cmp("dept", Eq, OVal::Text("eng".into())),
                Pred::is_null("age", false),
            ])))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::not(Pred::and(vec![
                Pred::cmp("age", Ge, OVal::Int(30)),
                Pred::is_null("name", true),
            ])))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::and(vec![
                Pred::or(vec![
                    Pred::like("name", "a%", false, false),
                    Pred::like("name", "b%", true, false),
                ]),
                Pred::not(Pred::cmp("dept", Eq, OVal::Text("ops".into()))),
            ]))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::and(vec![
                Pred::or(vec![
                    Pred::is_bool("active", true, false),
                    Pred::is_null("active", false),
                ]),
                Pred::is_null("age", true),
            ]))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("name", Eq, OVal::Null))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("name", Neq, OVal::Null))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp_col("age", Ge, "id"))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp_col("name", Lt, "dept"))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::cmp("age", Ge, OVal::Int(20)))
            .filter(Pred::cmp("age", Le, OVal::Int(45)))
            .filter(Pred::cmp("score", Neq, OVal::Float(0.0)))
            .order_desc("id"),
    );

    // Scalar expressions in WHERE and projections.
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::col(ScalarFn::Lower, "name"),
                Eq,
                OVal::Text("alice".into()),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::col(ScalarFn::Length, "name"),
                Ge,
                OVal::Int(5),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::col(ScalarFn::Abs, "age"),
                Gt,
                OVal::Int(20),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::new(
                    ScalarFn::Round,
                    vec![Arg::Col("score".into()), Arg::Lit(OVal::Int(1))],
                ),
                Ge,
                OVal::Float(2.5),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::new(
                    ScalarFn::Coalesce,
                    vec![
                        Arg::Col("name".into()),
                        Arg::Lit(OVal::Text("none".into())),
                    ],
                ),
                Eq,
                OVal::Text("Bob".into()),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::new(
                    ScalarFn::Substr,
                    vec![
                        Arg::Col("name".into()),
                        Arg::Lit(OVal::Int(1)),
                        Arg::Lit(OVal::Int(3)),
                    ],
                ),
                Eq,
                OVal::Text("Ali".into()),
            ))
            .order_asc("id"),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .filter(Pred::scalar_cmp(
                ScalarExpr::new(
                    ScalarFn::Concat,
                    vec![
                        Arg::Col("dept".into()),
                        Arg::Lit(OVal::Text("!".into())),
                    ],
                ),
                Eq,
                OVal::Text("eng!".into()),
            ))
            .order_asc("id"),
    );

    qs.push(
        Query::new(
            "users",
            vec![
                S::col("id"),
                S::scalar(ScalarExpr::col(ScalarFn::Lower, "name"), "lo"),
                S::scalar(ScalarExpr::col(ScalarFn::Upper, "name"), "up"),
                S::scalar(ScalarExpr::col(ScalarFn::Length, "name"), "len"),
                S::scalar(ScalarExpr::col(ScalarFn::Abs, "age"), "aabs"),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Round,
                        vec![Arg::Col("score".into()), Arg::Lit(OVal::Int(1))],
                    ),
                    "rounded",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Coalesce,
                        vec![
                            Arg::Col("name".into()),
                            Arg::Lit(OVal::Text("unknown".into())),
                        ],
                    ),
                    "display",
                ),
            ],
        )
        .order_asc("id"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("id"),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Upper,
                        vec![Arg::Scalar(Box::new(ScalarExpr::new(
                            ScalarFn::Coalesce,
                            vec![
                                Arg::Col("name".into()),
                                Arg::Lit(OVal::Text("none".into())),
                            ],
                        )))],
                    ),
                    "uname",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Concat,
                        vec![
                            Arg::Scalar(Box::new(ScalarExpr::new(
                                ScalarFn::Lower,
                                vec![Arg::Scalar(Box::new(ScalarExpr::new(
                                    ScalarFn::Coalesce,
                                    vec![
                                        Arg::Col("dept".into()),
                                        Arg::Lit(OVal::Text("na".into())),
                                    ],
                                )))],
                            ))),
                            Arg::Lit(OVal::Text("/".into())),
                            Arg::Scalar(Box::new(ScalarExpr::new(
                                ScalarFn::Coalesce,
                                vec![
                                    Arg::Col("name".into()),
                                    Arg::Lit(OVal::Text("x".into())),
                                ],
                            ))),
                        ],
                    ),
                    "label",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Substr,
                        vec![
                            Arg::Col("name".into()),
                            Arg::Lit(OVal::Int(2)),
                            Arg::Lit(OVal::Int(3)),
                        ],
                    ),
                    "sub",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Trim,
                        vec![Arg::Col("name".into()), Arg::Lit(OVal::Text("Ae".into()))],
                    ),
                    "trimmed",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Ltrim,
                        vec![
                            Arg::Lit(OVal::Text("xxabcxy".into())),
                            Arg::Lit(OVal::Text("xy".into())),
                        ],
                    ),
                    "left_trim",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Rtrim,
                        vec![
                            Arg::Lit(OVal::Text("xxabcxy".into())),
                            Arg::Lit(OVal::Text("xy".into())),
                        ],
                    ),
                    "right_trim",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Trim,
                        vec![Arg::Lit(OVal::Text("  hi  ".into()))],
                    ),
                    "trim_lit",
                ),
            ],
        )
        .order_asc("id"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("id"),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Round,
                        vec![Arg::Col("age".into()), Arg::Lit(OVal::Int(-1))],
                    ),
                    "rounded_age",
                ),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Coalesce,
                        vec![
                            Arg::Lit(OVal::Null),
                            Arg::Col("name".into()),
                            Arg::Lit(OVal::Text("fallback".into())),
                        ],
                    ),
                    "coalesced",
                ),
            ],
        )
        .order_asc("rounded_age")
        .order_asc("id"),
    );

    // DISTINCT and pagination / NULL ordering.
    qs.push(
        Query::new("users", vec![S::col("dept")])
            .distinct()
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::col("active")])
            .distinct()
            .order_asc("dept")
            .order_asc("active"),
    );
    qs.push(
        Query::new("orders", vec![S::col("status")])
            .distinct()
            .order_asc("status"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept")])
            .distinct()
            .order_desc("dept")
            .limit(2)
            .offset(1),
    );
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("age"), S::col("name")])
            .order(OrderBy::Output("age".into()), true)
            .order_desc("id")
            .limit(5),
    );
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("age"), S::col("name")])
            .order(OrderBy::Output("age".into()), false)
            .order_asc("id")
            .limit(4)
            .offset(2),
    );
    qs.push(
        Query::new("users", vec![S::col("id"), S::col("age"), S::col("name")])
            .order(OrderBy::Ordinal(2), false)
            .order(OrderBy::Ordinal(1), true)
            .limit(6)
            .offset(1),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .order_asc("id")
            .limit(0),
    );
    qs.push(
        Query::new("users", vec![S::col("id")])
            .order_asc("id")
            .offset(1000)
            .limit(5),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("id"),
                S::scalar(ScalarExpr::col(ScalarFn::Lower, "name"), "lo"),
            ],
        )
        .order_desc("lo")
        .order_asc("id")
        .limit(5)
        .offset(1),
    );

    // Single-table GROUP BY / HAVING / aggregates.
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("dept"),
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Count("age".into()), "n_age"),
                S::agg(AggKind::Sum("age".into()), "sum_age"),
                S::agg(AggKind::Min("age".into()), "min_age"),
                S::agg(AggKind::Max("age".into()), "max_age"),
                S::agg(AggKind::Avg("age".into()), "avg_age"),
            ],
        )
        .group_by(&["dept"])
        .order_asc("dept"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("dept"),
                S::col("active"),
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Sum("age".into()), "s"),
            ],
        )
        .group_by(&["dept", "active"])
        .order_asc("dept")
        .order_asc("active"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Count("age".into()), "na"),
                S::agg(AggKind::Sum("age".into()), "sa"),
                S::agg(AggKind::Min("age".into()), "mina"),
                S::agg(AggKind::Max("age".into()), "maxa"),
                S::agg(AggKind::Avg("age".into()), "avga"),
            ],
        )
        .filter(Pred::cmp("id", CmpOp::Gt, OVal::Int(10_000))),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Count("score".into()), "ns"),
                S::agg(AggKind::Sum("score".into()), "ss"),
                S::agg(AggKind::Min("score".into()), "mins"),
                S::agg(AggKind::Max("score".into()), "maxs"),
                S::agg(AggKind::Avg("score".into()), "avgs"),
            ],
        )
        .filter(Pred::cmp("id", CmpOp::Gt, OVal::Int(100))),
    );
    qs.push(
        Query::new(
            "users",
            vec![S::col("dept"), S::agg(AggKind::CountStar, "n")],
        )
        .group_by(&["dept"])
        .having(Having::agg_cmp(
            AggKind::CountStar,
            CmpOp::Gt,
            OVal::Int(2),
        ))
        .order_asc("dept"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("dept"),
                S::agg(AggKind::Sum("age".into()), "total"),
                S::agg(AggKind::Count("age".into()), "na"),
            ],
        )
        .group_by(&["dept"])
        .having(Having::agg_cmp(
            AggKind::Sum("age".into()),
            CmpOp::Ge,
            OVal::Int(100),
        ))
        .having(Having::agg_cmp(
            AggKind::Count("age".into()),
            CmpOp::Gt,
            OVal::Int(0),
        ))
        .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::CountStar, "n")])
            .group_by(&["dept"])
            .having(Having::col_is_null("dept", true))
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::CountStar, "n")])
            .group_by(&["dept"])
            .having(Having::col_like("dept", "e%", false, false))
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::CountStar, "n")])
            .group_by(&["dept"])
            .having(Having::col_like("dept", "%s%", true, false))
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::Avg("score".into()), "a")])
            .group_by(&["dept"])
            .having(Having::agg_is_null(
                AggKind::Avg("score".into()),
                false,
            ))
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::Count("score".into()), "c")])
            .group_by(&["dept"])
            .having(Having::agg_cmp(
                AggKind::Count("score".into()),
                CmpOp::Eq,
                OVal::Int(0),
            ))
            .order_asc("dept"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept"), S::agg(AggKind::Sum("age".into()), "s")])
            .group_by(&["dept"])
            .having(Having::agg_is_null(AggKind::Sum("age".into()), false))
            .order_asc("dept"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::scalar(
                    ScalarExpr::col(ScalarFn::Upper, "dept"),
                    "d",
                ),
                S::agg(AggKind::CountStar, "n"),
            ],
        )
        .group_by(&["dept"])
        .order_asc("d"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("dept"),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Concat,
                        vec![
                            Arg::Scalar(Box::new(ScalarExpr::new(
                                ScalarFn::Coalesce,
                                vec![
                                    Arg::Col("dept".into()),
                                    Arg::Lit(OVal::Text("none".into())),
                                ],
                            ))),
                            Arg::Lit(OVal::Text("!".into())),
                        ],
                    ),
                    "label",
                ),
                S::agg(AggKind::CountStar, "n"),
            ],
        )
        .group_by(&["dept"])
        .order_asc("label"),
    );
    qs.push(
        Query::new("users", vec![S::col("dept")])
            .distinct()
            .group_by(&["dept", "active"])
            .order_asc("dept"),
    );
    qs
}

fn fixed_join_queries() -> Vec<Query> {
    use CmpOp::*;
    use JoinKind::{Inner, Left};
    use SelectExpr as S;

    let mut qs = Vec::new();
    qs.push(
        Query::new(
            "users",
            vec![
                S::col_as("u.id", "uid"),
                S::col("u.name"),
                S::col_as("o.id", "oid"),
                S::col("o.amount"),
            ],
        )
        .alias("u")
        .join(Inner, "orders", Some("o"), &[("u.id", "o.user_id")])
        .filter(Pred::cmp("o.amount", Gt, OVal::Int(50)))
        .order_asc("uid")
        .order_asc("oid"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col_as("u.id", "uid"),
                S::col("u.name"),
                S::col_as("o.id", "oid"),
                S::col("o.amount"),
                S::col("o.status"),
            ],
        )
        .alias("u")
        .join(Left, "orders", Some("o"), &[("u.id", "o.user_id")])
        .order_asc("uid")
        .order_asc("oid"),
    );
    qs.push(
        Query::new(
            "users",
            vec![S::col_as("u.id", "uid"), S::col("u.name")],
        )
        .alias("u")
        .join(Left, "orders", Some("o"), &[("u.id", "o.user_id")])
        .filter(Pred::is_null("o.id", false))
        .order_asc("uid"),
    );
    qs.push(
        Query::new(
            "t1",
            vec![S::col_as("a.id", "aid"), S::col_as("b.id", "bid")],
        )
        .alias("a")
        .join(Inner, "t2", Some("b"), &[("a.id", "b.id"), ("a.tag", "b.tag")])
        .order_asc("aid"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("u.dept"),
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Sum("o.amount".into()), "total"),
                S::agg(AggKind::Min("o.amount".into()), "lo"),
                S::agg(AggKind::Max("o.amount".into()), "hi"),
                S::agg(AggKind::Avg("o.amount".into()), "avg_amt"),
            ],
        )
        .alias("u")
        .join(Inner, "orders", Some("o"), &[("u.id", "o.user_id")])
        .group_by(&["u.dept"])
        .order_asc("dept"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col("u.dept"),
                S::agg(AggKind::CountStar, "n"),
                S::agg(AggKind::Count("o.id".into()), "n_orders"),
            ],
        )
        .alias("u")
        .join(Left, "orders", Some("o"), &[("u.id", "o.user_id")])
        .group_by(&["u.dept"])
        .having(Having::agg_cmp(
            AggKind::CountStar,
            CmpOp::Ge,
            OVal::Int(2),
        ))
        .having(Having::col_is_null("dept", true))
        .order_asc("dept"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col_as("u.id", "uid"),
                S::col("u.name"),
                S::col_as("o.id", "oid"),
            ],
        )
        .alias("u")
        .join(Inner, "orders", Some("o"), &[("u.id", "o.user_id")])
        .filter(Pred::cmp_col("u.id", Ge, "o.user_id"))
        .filter(Pred::cmp("o.status", Eq, OVal::Text("paid".into())))
        .order_asc("uid")
        .order_asc("oid"),
    );
    qs.push(
        Query::new(
            "orders",
            vec![
                S::col_as("o.id", "oid"),
                S::col("o.amount"),
                S::col("u.dept"),
            ],
        )
        .alias("o")
        .join(Left, "users", Some("u"), &[("o.user_id", "u.id")])
        .filter(Pred::or(vec![
            Pred::is_null("u.dept", false),
            Pred::cmp("u.dept", Eq, OVal::Text("sales".into())),
        ]))
        .order_desc("oid"),
    );
    qs.push(
        Query::new(
            "users",
            vec![
                S::col_as("u.id", "uid"),
                S::scalar(
                    ScalarExpr::new(
                        ScalarFn::Coalesce,
                        vec![
                            Arg::Col("o.status".into()),
                            Arg::Lit(OVal::Text("none".into())),
                        ],
                    ),
                    "st",
                ),
            ],
        )
        .alias("u")
        .join(Left, "orders", Some("o"), &[("u.id", "o.user_id")])
        .order_asc("uid")
        .order_asc("st"),
    );
    qs
}

fn fixed_set_queries() -> Vec<(String, SetQuery)> {
    let mut out = Vec::new();
    let mut push = |label: &str, q: SetQuery| out.push((label.to_string(), q));

    let left_plain = || Query::new("t1", vec![SelectExpr::col("id"), SelectExpr::col("tag")]);
    let right_plain = || Query::new("t2", vec![SelectExpr::col("id"), SelectExpr::col("tag")]);

    push(
        "union",
        SetQuery::new(SetOpKind::Union, left_plain(), right_plain())
            .order_asc("id")
            .order_asc("tag"),
    );
    push(
        "union_all",
        SetQuery::new(SetOpKind::UnionAll, left_plain(), right_plain())
            .order_asc("id")
            .order_asc("tag"),
    );
    push(
        "union_tag",
        SetQuery::new(
            SetOpKind::Union,
            Query::new("t1", vec![SelectExpr::col("tag")]),
            Query::new("t2", vec![SelectExpr::col("tag")]),
        )
        .order_asc("tag"),
    );
    push(
        "intersect",
        SetQuery::new(SetOpKind::Intersect, left_plain(), right_plain())
            .order_asc("id")
            .order_asc("tag"),
    );
    push(
        "intersect_all_tag",
        SetQuery::new(
            SetOpKind::IntersectAll,
            Query::new("t1", vec![SelectExpr::col("tag")]),
            Query::new("t2", vec![SelectExpr::col("tag")]),
        )
        .order_asc("tag"),
    );
    push(
        "except",
        SetQuery::new(SetOpKind::Except, left_plain(), right_plain())
            .order_asc("id")
            .order_asc("tag"),
    );
    push(
        "except_all_tag",
        SetQuery::new(
            SetOpKind::ExceptAll,
            Query::new("t1", vec![SelectExpr::col("tag")]),
            Query::new("t2", vec![SelectExpr::col("tag")]),
        )
        .order_asc("tag"),
    );
    push(
        "union_filtered_paged",
        SetQuery::new(
            SetOpKind::Union,
            Query::new("t1", vec![SelectExpr::col("id"), SelectExpr::col("tag")])
                .filter(Pred::cmp("id", CmpOp::Le, OVal::Int(8))),
            Query::new("t2", vec![SelectExpr::col("id"), SelectExpr::col("tag")])
                .filter(Pred::cmp("id", CmpOp::Ge, OVal::Int(10))),
        )
        .order_desc("id")
        .limit(5)
        .offset(1),
    );
    push(
        "union_ordinal",
        SetQuery::new(SetOpKind::Union, left_plain(), right_plain())
            .order(OrderBy::Ordinal(1), false)
            .order(OrderBy::Ordinal(2), true)
            .limit(4)
            .offset(1),
    );
    push(
        "union_scalar_exprs",
        SetQuery::new(
            SetOpKind::UnionAll,
            Query::new(
                "t1",
                vec![
                    SelectExpr::col("id"),
                    SelectExpr::scalar(
                        ScalarExpr::new(
                            ScalarFn::Lower,
                            vec![Arg::Col("tag".into())],
                        ),
                        "tag",
                    ),
                ],
            ),
            Query::new(
                "t2",
                vec![
                    SelectExpr::col("id"),
                    SelectExpr::scalar(
                        ScalarExpr::new(
                            ScalarFn::Lower,
                            vec![Arg::Col("tag".into())],
                        ),
                        "tag",
                    ),
                ],
            ),
        )
        .order_asc("id")
        .order_asc("tag"),
    );
    out
}

#[test]
fn fixed_query_matrix_matches_oracle() {
    let mut env = lossless_env(7301);
    let ds = generate_dataset(7301, 28, 60);
    let oracle = oracle_db_from_dataset(&ds);
    let mut engine = open_seeded_engine(&mut env, "conformance_fixed", &ds);

    for query in fixed_single_table_queries() {
        assert_query_matches(&mut engine, &oracle, &query, "fixed single table");
    }
    for query in fixed_join_queries() {
        assert_query_matches(&mut engine, &oracle, &query, "fixed join");
    }
    for (label, set) in fixed_set_queries() {
        assert_set_matches(&mut engine, &oracle, &set, &format!("fixed set {label}"));
    }

    // Extra targeted cases kept close to the fixed matrix.
    let distinct_count = Query::new(
        "users",
        vec![SelectExpr::agg(AggKind::CountStar, "n")],
    )
    .distinct();
    assert_query_matches(
        &mut engine,
        &oracle,
        &distinct_count,
        "fixed distinct aggregate",
    );

    let empty_agg_scalar = Query::new(
        "users",
        vec![
            SelectExpr::agg(AggKind::CountStar, "n"),
            SelectExpr::scalar(
                ScalarExpr::new(
                    ScalarFn::Lower,
                    vec![Arg::Lit(OVal::Text("CONST".into()))],
                ),
                "lo",
            ),
        ],
    )
    .filter(Pred::cmp("id", CmpOp::Gt, OVal::Int(100_000)));
    assert_query_matches(
        &mut engine,
        &oracle,
        &empty_agg_scalar,
        "fixed empty global aggregate scalar",
    );

}

#[test]
fn regression_empty_group_scalar_and_nested_group_validation() {
    let mut env = lossless_env(7302);
    let mut engine = TableEngine::open(&mut env, "conformance_reg").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, dept TEXT, age INT);
             INSERT INTO t VALUES (1, 'eng', 10), (2, 'sales', 20);",
        )
        .unwrap();

    // Regression: scalar projection over an empty global aggregate group must
    // not panic; literal-only functions evaluate normally.
    let res = engine
        .execute_sql(
            "SELECT COUNT(*) AS n, LOWER('CONST') AS lo
             FROM t WHERE id > 100;",
        )
        .unwrap();
    match &res[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Int(0));
            assert_eq!(rows[0][1], Value::Text("const".into()));
        }
        other => panic!("unexpected result {other:?}"),
    }

    // Regression: nested scalar arguments over non-grouped columns are rejected
    // instead of silently reading an arbitrary row from the group.
    for sql in [
        "SELECT dept, LOWER(LOWER(dept)) AS x FROM t GROUP BY age;",
        "SELECT dept, CONCAT(LOWER(dept), '!') AS x FROM t GROUP BY age;",
        "SELECT dept, COALESCE(LOWER(dept), 'x') AS x FROM t GROUP BY age;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(err, SchemaError::ParseError(_)),
            "sql: {sql}, err: {err:?}"
        );
    }

    // Nested scalar functions over grouped columns remain valid.
    let ok = engine
        .execute_sql(
            "SELECT LOWER(dept) AS d, COUNT(*) AS n
             FROM t GROUP BY dept ORDER BY d;",
        )
        .unwrap();
    match &ok[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], Value::Text("eng".into()));
        }
        other => panic!("unexpected result {other:?}"),
    }
}

#[test]
fn regression_set_operation_order_by_ordinal() {
    let mut env = lossless_env(7303);
    let mut engine = TableEngine::open(&mut env, "conformance_set_ord").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY);
             INSERT INTO a VALUES (3), (1), (2);
             CREATE TABLE b (id INT PRIMARY KEY);
             INSERT INTO b VALUES (2), (4);",
        )
        .unwrap();
    let res = engine
        .execute_sql("SELECT id FROM a UNION SELECT id FROM b ORDER BY 1 DESC;")
        .unwrap();
    match &res[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            let ids: Vec<i64> = rows
                .iter()
                .map(|r| match r[0] {
                    Value::Int(v) => v,
                    _ => panic!("expected int"),
                })
                .collect();
            assert_eq!(ids, vec![4, 3, 2, 1]);
        }
        other => panic!("unexpected result {other:?}"),
    }
    let err = engine
        .execute_sql("SELECT id FROM a UNION SELECT id FROM b ORDER BY 3;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}

// ---------------------------------------------------------------------------
// Deterministic randomized differential queries
// ---------------------------------------------------------------------------

fn pick<T: Clone>(rng: &mut DeterministicRng, items: &[T]) -> T {
    items[rng.gen_range(items.len() as u64) as usize].clone()
}

fn random_text(rng: &mut DeterministicRng) -> OVal {
    let texts = [
        "Alice", "alice", "eng", "sales", "ops", "Bob", "bobby", "done", "paid", "a_b",
        "100%", "Émile", "O'Brien", "none", "a", "z",
    ];
    if rng.gen_bool(1, 12) {
        OVal::Null
    } else {
        OVal::Text(pick(rng, &texts).to_string())
    }
}

fn random_typed_lit(rng: &mut DeterministicRng, ty: OType, allow_null: bool) -> OVal {
    if allow_null && rng.gen_bool(1, 6) {
        return OVal::Null;
    }
    match ty {
        OType::Int => OVal::Int(rng.gen_range(60) as i64 - 10),
        OType::Float => OVal::Float((rng.gen_range(40) as i64 - 10) as f64 * 0.25),
        OType::Bool => OVal::Bool(rng.gen_bool(1, 2)),
        OType::Text => random_text(rng),
    }
}

fn random_cmp_op(rng: &mut DeterministicRng, ty: OType) -> CmpOp {
    let ops: &[CmpOp] = match ty {
        OType::Bool => &[CmpOp::Eq, CmpOp::Neq],
        _ => &[
            CmpOp::Eq,
            CmpOp::Neq,
            CmpOp::Lt,
            CmpOp::Le,
            CmpOp::Gt,
            CmpOp::Ge,
        ],
    };
    pick(rng, ops)
}

#[derive(Clone, Copy)]
struct ColSpec {
    name: &'static str,
    ty: OType,
}

fn random_predicate(
    rng: &mut DeterministicRng,
    cols: &[ColSpec],
    depth: usize,
) -> Pred {
    if depth > 0 && rng.gen_bool(1, 3) {
        let roll = rng.gen_range(3);
        return match roll {
            0 => Pred::and(vec![
                random_predicate(rng, cols, depth - 1),
                random_predicate(rng, cols, depth - 1),
            ]),
            1 => Pred::or(vec![
                random_predicate(rng, cols, depth - 1),
                random_predicate(rng, cols, depth - 1),
            ]),
            _ => Pred::not(random_predicate(rng, cols, depth - 1)),
        };
    }
    let col = pick(rng, cols);
    let kind = rng.gen_range(10);
    match kind {
        0 => {
            let op = random_cmp_op(rng, col.ty);
            let val = random_typed_lit(rng, col.ty, true);
            Pred::cmp(col.name, op, val)
        }
        1 => Pred::is_null(col.name, rng.gen_bool(1, 2)),
        2 if col.ty == OType::Bool => {
            Pred::is_bool(col.name, rng.gen_bool(1, 2), rng.gen_bool(1, 2))
        }
        2 | 3 if col.ty == OType::Text => {
            let patterns = [
                "A%", "a%", "al%", "%a%", "a_b", "a\\_b", "100\\%", "_lice", "%É%",
                "eng", "%s", "z%", "%",
            ];
            let pattern = pick(rng, &patterns);
            Pred::like(
                col.name,
                pattern,
                rng.gen_bool(1, 2),
                rng.gen_bool(1, 3),
            )
        }
        3 | 4 if col.ty != OType::Bool => {
            let n = 1 + rng.gen_range(4) as usize;
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                values.push(random_typed_lit(rng, col.ty, true));
            }
            Pred::in_list(col.name, rng.gen_bool(1, 3), values)
        }
        4 | 5 if col.ty != OType::Bool => {
            let low = random_typed_lit(rng, col.ty, true);
            let high = random_typed_lit(rng, col.ty, true);
            Pred::between(col.name, rng.gen_bool(1, 3), low, high)
        }
        5 | 6 if col.ty == OType::Text => {
            let expr = match rng.gen_range(5) {
                0 => ScalarExpr::col(ScalarFn::Lower, col.name),
                1 => ScalarExpr::col(ScalarFn::Upper, col.name),
                2 => ScalarExpr::col(ScalarFn::Length, col.name),
                3 => ScalarExpr::new(
                    ScalarFn::Coalesce,
                    vec![
                        Arg::Col(col.name.to_string()),
                        Arg::Lit(OVal::Text("none".into())),
                    ],
                ),
                _ => ScalarExpr::new(
                    ScalarFn::Substr,
                    vec![
                        Arg::Col(col.name.to_string()),
                        Arg::Lit(OVal::Int(1)),
                        Arg::Lit(OVal::Int(2)),
                    ],
                ),
            };
            if matches!(expr.func, ScalarFn::Length) {
                let rhs = OVal::Int(rng.gen_range(8) as i64);
                Pred::scalar_cmp(expr, random_cmp_op(rng, OType::Int), rhs)
            } else {
                let rhs = OVal::Text(
                    pick(
                        rng,
                        &[
                            "alice", "ALICE", "eng", "none", "nonexistent", "Al", "abc",
                        ],
                    )
                    .to_string(),
                );
                Pred::scalar_cmp(expr, random_cmp_op(rng, OType::Text), rhs)
            }
        }
        6 | 7 if matches!(col.ty, OType::Int | OType::Float) => {
            let expr = match (col.ty, rng.gen_range(4)) {
                (OType::Int, 0) => ScalarExpr::col(ScalarFn::Abs, col.name),
                (OType::Int, 1) => ScalarExpr::new(
                    ScalarFn::Round,
                    vec![Arg::Col(col.name.to_string()), Arg::Lit(OVal::Int(-1))],
                ),
                (OType::Float, 0) => ScalarExpr::col(ScalarFn::Abs, col.name),
                (OType::Float, _) => ScalarExpr::new(
                    ScalarFn::Round,
                    vec![Arg::Col(col.name.to_string()), Arg::Lit(OVal::Int(1))],
                ),
                _ => ScalarExpr::new(
                    ScalarFn::Coalesce,
                    vec![
                        Arg::Col(col.name.to_string()),
                        Arg::Lit(random_typed_lit(rng, col.ty, false)),
                    ],
                ),
            };
            let rhs = random_typed_lit(rng, col.ty, true);
            Pred::scalar_cmp(expr, random_cmp_op(rng, col.ty), rhs)
        }
        _ => {
            let op = random_cmp_op(rng, col.ty);
            let val = random_typed_lit(rng, col.ty, true);
            Pred::cmp(col.name, op, val)
        }
    }
}

fn maybe_distinct_limit_offset(
    rng: &mut DeterministicRng,
    mut q: Query,
    allow_distinct: bool,
) -> Query {
    if allow_distinct && rng.gen_bool(1, 4) {
        q = q.distinct();
    }
    if rng.gen_bool(1, 2) {
        let limit = rng.gen_range(12) as usize;
        q = q.limit(limit);
    }
    if rng.gen_bool(1, 4) {
        let offset = rng.gen_range(8) as usize;
        q = q.offset(offset);
    }
    q
}

fn random_single_table_query(rng: &mut DeterministicRng) -> Query {
    let users_cols = [
        ColSpec { name: "id", ty: OType::Int },
        ColSpec { name: "name", ty: OType::Text },
        ColSpec { name: "dept", ty: OType::Text },
        ColSpec { name: "age", ty: OType::Int },
        ColSpec { name: "score", ty: OType::Float },
        ColSpec { name: "active", ty: OType::Bool },
    ];
    let orders_cols = [
        ColSpec { name: "id", ty: OType::Int },
        ColSpec { name: "user_id", ty: OType::Int },
        ColSpec { name: "amount", ty: OType::Int },
        ColSpec { name: "qty", ty: OType::Int },
        ColSpec { name: "status", ty: OType::Text },
        ColSpec { name: "created", ty: OType::Int },
    ];
    let (table, cols): (&str, &[ColSpec]) = if rng.gen_bool(1, 2) {
        ("users", &users_cols)
    } else {
        ("orders", &orders_cols)
    };
    let mode = rng.gen_range(10);
    if mode < 4 {
        // Grouped/aggregate query.
        let group_candidates: Vec<&ColSpec> = cols
            .iter()
            .filter(|c| matches!(c.ty, OType::Text | OType::Bool | OType::Int))
            .collect();
        let g1 = pick(rng, &group_candidates);
        let mut group_cols = vec![g1.name.to_string()];
        if rng.gen_bool(1, 3) {
            let g2 = pick(rng, &group_candidates);
            if g2.name != g1.name {
                group_cols.push(g2.name.to_string());
            }
        }
        let mut items = Vec::new();
        for g in &group_cols {
            items.push(SelectExpr::col(g));
        }
        if rng.gen_bool(1, 3) {
            if g1.ty == OType::Text {
                items.push(SelectExpr::scalar(
                    ScalarExpr::new(
                        ScalarFn::Upper,
                        vec![Arg::Col(g1.name.to_string())],
                    ),
                    "group_scalar",
                ));
            } else if matches!(g1.ty, OType::Int | OType::Float) {
                items.push(SelectExpr::scalar(
                    ScalarExpr::col(ScalarFn::Abs, g1.name),
                    "group_scalar",
                ));
            }
        }
        let numeric_cols: Vec<&ColSpec> = cols
            .iter()
            .filter(|c| matches!(c.ty, OType::Int | OType::Float))
            .collect();
        let agg_count = 1 + rng.gen_range(3) as usize;
        for i in 0..agg_count {
            let alias = format!("a{i}");
            let kind = match rng.gen_range(6) {
                0 => AggKind::CountStar,
                1 => AggKind::Count(pick(rng, cols).name.to_string()),
                2 => AggKind::Sum(pick(rng, &numeric_cols).name.to_string()),
                3 => AggKind::Min(pick(rng, cols).name.to_string()),
                4 => AggKind::Max(pick(rng, cols).name.to_string()),
                _ => AggKind::Avg(pick(rng, &numeric_cols).name.to_string()),
            };
            items.push(SelectExpr::agg(kind, &alias));
        }
        let mut q = Query::new(table, items.clone()).group_by(
            &group_cols.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        for _ in 0..rng.gen_range(3) {
            q = q.filter(random_predicate(rng, cols, 1));
        }
        let having_n = rng.gen_range(3);
        for _ in 0..having_n {
            let h = match rng.gen_range(4) {
                0 => {
                    let kind = match rng.gen_range(4) {
                        0 => AggKind::CountStar,
                        1 => AggKind::Count(pick(rng, cols).name.to_string()),
                        2 => AggKind::Sum(pick(rng, &numeric_cols).name.to_string()),
                        _ => AggKind::Avg(pick(rng, &numeric_cols).name.to_string()),
                    };
                    let rhs = match kind {
                        AggKind::CountStar | AggKind::Count(_) => {
                            OVal::Int(rng.gen_range(6) as i64)
                        }
                        AggKind::Sum(_) | AggKind::Avg(_) => {
                            OVal::Float((rng.gen_range(200) as f64) / 4.0)
                        }
                        _ => OVal::Int(0),
                    };
                    Having::agg_cmp(kind, random_cmp_op(rng, OType::Int), rhs)
                }
                1 => Having::col_is_null(g1.name, rng.gen_bool(1, 2)),
                2 if g1.ty == OType::Text => {
                    Having::col_like(g1.name, pick(rng, &["%a%", "e%", "%s", "_"]), rng.gen_bool(1, 2), rng.gen_bool(1, 3))
                }
                3 => Having::agg_is_null(
                    AggKind::Avg(pick(rng, &numeric_cols).name.to_string()),
                    rng.gen_bool(1, 2),
                ),
                _ => Having::col_is_null(g1.name, true),
            };
            q = q.having(h);
        }
        q = q.order_asc(&group_cols[0]);
        // Make ordering deterministic when the key has ties.
        for g in group_cols.iter().skip(1) {
            q = q.order_asc(g);
        }
        if items.len() > group_cols.len() && !matches!(items.last().unwrap(), SelectExpr::Col { .. }) {
            // Add a stable final key on a projected item where possible.
            let name = match items.last().unwrap() {
                SelectExpr::Scalar { alias, .. } | SelectExpr::Agg { alias, .. } => alias.clone(),
                SelectExpr::Col { .. } => unreachable!(),
            };
            q = q.order_asc(&name);
        }
        return maybe_distinct_limit_offset(rng, q, false);
    }

    // Non-grouped projection: plain columns and/or scalar expressions.
    let item_count = 1 + rng.gen_range(3) as usize;
    let mut items = Vec::new();
    let mut output_names = Vec::new();
    for i in 0..item_count {
        if rng.gen_bool(1, 2) {
            let c = pick(rng, cols);
            if rng.gen_bool(1, 2) {
                items.push(SelectExpr::col(c.name));
                output_names.push(c.name.to_string());
            } else {
                let alias = format!("col{i}");
                items.push(SelectExpr::col_as(c.name, &alias));
                output_names.push(alias);
            }
        } else {
            let c = pick(rng, cols);
            let (expr, alias) = match c.ty {
                OType::Text => {
                    let expr = match rng.gen_range(5) {
                        0 => ScalarExpr::col(ScalarFn::Lower, c.name),
                        1 => ScalarExpr::col(ScalarFn::Upper, c.name),
                        2 => ScalarExpr::col(ScalarFn::Length, c.name),
                        3 => ScalarExpr::new(
                            ScalarFn::Coalesce,
                            vec![
                                Arg::Col(c.name.to_string()),
                                Arg::Lit(OVal::Text("none".into())),
                            ],
                        ),
                        _ => ScalarExpr::new(
                            ScalarFn::Trim,
                            vec![Arg::Col(c.name.to_string())],
                        ),
                    };
                    (expr, format!("expr{i}"))
                }
                OType::Int => {
                    let expr = if rng.gen_bool(1, 2) {
                        ScalarExpr::col(ScalarFn::Abs, c.name)
                    } else {
                        ScalarExpr::new(
                            ScalarFn::Round,
                            vec![Arg::Col(c.name.to_string()), Arg::Lit(OVal::Int(-1))],
                        )
                    };
                    (expr, format!("expr{i}"))
                }
                OType::Float => {
                    let expr = if rng.gen_bool(1, 2) {
                        ScalarExpr::col(ScalarFn::Abs, c.name)
                    } else {
                        ScalarExpr::new(
                            ScalarFn::Round,
                            vec![Arg::Col(c.name.to_string()), Arg::Lit(OVal::Int(1))],
                        )
                    };
                    (expr, format!("expr{i}"))
                }
                OType::Bool => {
                    // Keep boolean projection simple via a scalar text concat is
                    // invalid; use plain column with an alias instead.
                    items.push(SelectExpr::col_as(c.name, &format!("col{i}")));
                    output_names.push(format!("col{i}"));
                    continue;
                }
            };
            items.push(SelectExpr::scalar(expr, &alias));
            output_names.push(alias);
        }
    }
    // Always include a unique tie-breaker source column for deterministic paging.
    let tie = "id";
    let mut q = Query::new(table, items);
    let pred_n = rng.gen_range(4);
    for _ in 0..pred_n {
        q = q.filter(random_predicate(rng, cols, 2));
    }
    let distinct = rng.gen_bool(1, 5);
    if distinct {
        // Order only by projected output columns so DISTINCT ordering is stable.
        let first = pick(rng, &output_names);
        q = q.order_asc(&first);
        if output_names.len() > 1 {
            let second = pick(rng, &output_names);
            if second != first {
                q = q.order_asc(&second);
            }
        }
    } else {
        let first = pick(rng, &output_names);
        if rng.gen_bool(1, 2) {
            q = q.order_asc(&first);
        } else {
            q = q.order_desc(&first);
        }
        q = q.order_asc(tie);
    }
    maybe_distinct_limit_offset(rng, q, distinct)
}

fn random_join_query(rng: &mut DeterministicRng) -> Query {
    use JoinKind::{Inner, Left};
    let joined_cols = [
        ColSpec { name: "u.id", ty: OType::Int },
        ColSpec { name: "u.name", ty: OType::Text },
        ColSpec { name: "u.dept", ty: OType::Text },
        ColSpec { name: "u.age", ty: OType::Int },
        ColSpec { name: "u.score", ty: OType::Float },
        ColSpec { name: "u.active", ty: OType::Bool },
        ColSpec { name: "o.id", ty: OType::Int },
        ColSpec { name: "o.user_id", ty: OType::Int },
        ColSpec { name: "o.amount", ty: OType::Int },
        ColSpec { name: "o.qty", ty: OType::Int },
        ColSpec { name: "o.status", ty: OType::Text },
        ColSpec { name: "o.created", ty: OType::Int },
    ];
    let kind = if rng.gen_bool(1, 2) { Inner } else { Left };
    if rng.gen_bool(1, 3) {
        // Joined aggregate.
        let group = if rng.gen_bool(1, 2) { "u.dept" } else { "o.status" };
        let items = vec![
            SelectExpr::col(group),
            SelectExpr::agg(AggKind::CountStar, "n"),
            SelectExpr::agg(AggKind::Sum("o.amount".into()), "total"),
            SelectExpr::agg(AggKind::Avg("u.age".into()), "avg_age"),
        ];
        let mut q = Query::new("users", items)
            .alias("u")
            .join(kind, "orders", Some("o"), &[("u.id", "o.user_id")])
            .group_by(&[group]);
        for _ in 0..rng.gen_range(3) {
            q = q.filter(random_predicate(rng, &joined_cols[..6], 1));
        }
        if rng.gen_bool(1, 2) {
            q = q.having(Having::agg_cmp(
                AggKind::CountStar,
                CmpOp::Ge,
                OVal::Int(rng.gen_range(4) as i64),
            ));
        }
        q = q.order_asc(group.rsplit('.').next().unwrap());
        return maybe_distinct_limit_offset(rng, q, false);
    }

    let projections = [
        (SelectExpr::col_as("u.id", "uid"), "uid"),
        (SelectExpr::col("u.name"), "name"),
        (SelectExpr::col("u.dept"), "dept"),
        (SelectExpr::col("u.age"), "age"),
        (SelectExpr::col_as("o.id", "oid"), "oid"),
        (SelectExpr::col("o.amount"), "amount"),
        (SelectExpr::col("o.status"), "status"),
        (SelectExpr::col("o.created"), "created"),
    ];
    let mut chosen = Vec::new();
    let mut output_names = Vec::new();
    for _ in 0..(1 + rng.gen_range(4)) {
        let (expr, name) = pick(rng, &projections);
        chosen.push(expr);
        output_names.push(name.to_string());
    }
    let mut q = Query::new("users", chosen)
        .alias("u")
        .join(kind, "orders", Some("o"), &[("u.id", "o.user_id")]);
    for _ in 0..rng.gen_range(4) {
        q = q.filter(random_predicate(rng, &joined_cols, 2));
    }
    let distinct = rng.gen_bool(1, 5);
    if distinct {
        let first = pick(rng, &output_names);
        q = q.order_asc(&first);
    } else {
        let first = pick(rng, &output_names);
        if rng.gen_bool(1, 2) {
            q = q.order_asc(&first);
        } else {
            q = q.order_desc(&first);
        }
        // Stable deterministic tie-breakers.
        q = q.order_asc("u.id").order_asc("o.id");
    }
    maybe_distinct_limit_offset(rng, q, distinct)
}

fn random_set_query(rng: &mut DeterministicRng) -> SetQuery {
    let cols1 = [
        ColSpec { name: "id", ty: OType::Int },
        ColSpec { name: "tag", ty: OType::Text },
    ];
    let cols2 = cols1.clone();
    let shape = rng.gen_range(3);
    let (left, right) = match shape {
        0 => (
            Query::new("t1", vec![SelectExpr::col("id"), SelectExpr::col("tag")])
                .filter(random_predicate(rng, &cols1, 1)),
            Query::new("t2", vec![SelectExpr::col("id"), SelectExpr::col("tag")])
                .filter(random_predicate(rng, &cols2, 1)),
        ),
        1 => (
            Query::new("t1", vec![SelectExpr::col("tag")])
                .filter(random_predicate(rng, &cols1, 1)),
            Query::new("t2", vec![SelectExpr::col("tag")])
                .filter(random_predicate(rng, &cols2, 1)),
        ),
        _ => (
            Query::new(
                "t1",
                vec![
                    SelectExpr::col("id"),
                    SelectExpr::scalar(
                        ScalarExpr::new(
                            ScalarFn::Lower,
                            vec![Arg::Col("tag".into())],
                        ),
                        "tag",
                    ),
                ],
            )
            .filter(random_predicate(rng, &cols1, 1)),
            Query::new(
                "t2",
                vec![
                    SelectExpr::col("id"),
                    SelectExpr::scalar(
                        ScalarExpr::new(
                            ScalarFn::Upper,
                            vec![Arg::Col("tag".into())],
                        ),
                        "tag",
                    ),
                ],
            )
            .filter(random_predicate(rng, &cols2, 1)),
        ),
    };
    let op = match rng.gen_range(6) {
        0 => SetOpKind::Union,
        1 => SetOpKind::UnionAll,
        2 => SetOpKind::Intersect,
        3 => SetOpKind::IntersectAll,
        4 => SetOpKind::Except,
        _ => SetOpKind::ExceptAll,
    };
    let mut q = SetQuery::new(op, left, right);
    if shape == 1 {
        if rng.gen_bool(1, 2) {
            q = q.order_asc("tag");
        } else {
            q = q.order_desc("tag");
        }
    } else if rng.gen_bool(1, 3) {
        q = q.order(OrderBy::Ordinal(1), rng.gen_bool(1, 2));
        if shape == 0 {
            q = q.order(OrderBy::Ordinal(2), rng.gen_bool(1, 2));
        }
    } else {
        q = q.order_asc("id");
        if shape == 0 {
            q = q.order_asc("tag");
        }
    }
    if rng.gen_bool(1, 3) {
        q = q.limit(rng.gen_range(10) as usize);
    }
    if rng.gen_bool(1, 4) {
        q = q.offset(rng.gen_range(6) as usize);
    }
    q
}

#[test]
fn randomized_query_differential_oracle() {
    let seeds = [0xC0DE_1001u64, 0xC0DE_1002, 0xC0DE_1003];
    for seed in seeds {
        let mut env = lossless_env(seed);
        let ds = generate_dataset(seed ^ 0xA5A5_1234, 24, 48);
        let oracle = oracle_db_from_dataset(&ds);
        let mut engine = open_seeded_engine(&mut env, "conformance_random", &ds);
        let mut rng = DeterministicRng::new(seed ^ 0x55AA_9876);
        for case in 0..38 {
            let roll = rng.gen_range(10);
            if roll < 3 {
                let q = random_join_query(&mut rng);
                assert_query_matches(
                    &mut engine,
                    &oracle,
                    &q,
                    &format!("random join seed={seed} case={case}"),
                );
            } else if roll < 6 {
                let set = random_set_query(&mut rng);
                assert_set_matches(
                    &mut engine,
                    &oracle,
                    &set,
                    &format!("random set seed={seed} case={case}"),
                );
            } else {
                let q = random_single_table_query(&mut rng);
                assert_query_matches(
                    &mut engine,
                    &oracle,
                    &q,
                    &format!("random single seed={seed} case={case}"),
                );
            }
        }
    }
}


// ---------------------------------------------------------------------------
// Constraints: defaults, checks, primary/unique keys, foreign keys
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParentRow {
    code: String,
    quota: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CascadeRow {
    pid: Option<i64>,
    note: String,
    score: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SetNullRow {
    pid: Option<i64>,
    label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RestrictRow {
    pid: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CodeRow {
    pcode: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpErr {
    NotNull,
    Check,
    Fk,
    Pk,
    Unique,
}

#[derive(Clone, Debug, Default)]
struct ConstraintModel {
    parents: BTreeMap<i64, ParentRow>,
    cascades: BTreeMap<i64, CascadeRow>,
    setnulls: BTreeMap<i64, SetNullRow>,
    restricts: BTreeMap<i64, RestrictRow>,
    codes: BTreeMap<i64, CodeRow>,
}

impl ConstraintModel {
    fn insert_parent(&mut self, id: i64, code: Option<String>, quota: Option<i64>) -> Result<(), ExpErr> {
        // Engine validation order: NOT NULL, CHECK, FK, PK, UNIQUE.
        let code = code.ok_or(ExpErr::NotNull)?;
        let quota = quota.ok_or(ExpErr::NotNull)?;
        if quota < 0 {
            return Err(ExpErr::Check);
        }
        if self.parents.contains_key(&id) {
            return Err(ExpErr::Pk);
        }
        if self.parents.values().any(|r| r.code == code) {
            return Err(ExpErr::Unique);
        }
        self.parents.insert(id, ParentRow { code, quota });
        Ok(())
    }

    fn insert_cascade(
        &mut self,
        id: i64,
        pid: Option<i64>,
        note: Option<String>,
        note_omitted: bool,
        score: Option<i64>,
        score_omitted: bool,
    ) -> Result<(), ExpErr> {
        let note = if note_omitted {
            "auto".to_string()
        } else {
            note.ok_or(ExpErr::NotNull)?
        };
        let score = if score_omitted { Some(3) } else { score };
        if let Some(s) = score {
            if s > 100 {
                return Err(ExpErr::Check);
            }
        }
        if let Some(p) = pid {
            if !self.parents.contains_key(&p) {
                return Err(ExpErr::Fk);
            }
        }
        if self.cascades.contains_key(&id) {
            return Err(ExpErr::Pk);
        }
        self.cascades.insert(id, CascadeRow { pid, note, score });
        Ok(())
    }

    fn insert_setnull(
        &mut self,
        id: i64,
        pid: Option<i64>,
        label: Option<String>,
        label_omitted: bool,
    ) -> Result<(), ExpErr> {
        let label = if label_omitted {
            Some("x".to_string())
        } else {
            label
        };
        if let Some(p) = pid {
            if !self.parents.contains_key(&p) {
                return Err(ExpErr::Fk);
            }
        }
        if self.setnulls.contains_key(&id) {
            return Err(ExpErr::Pk);
        }
        self.setnulls.insert(id, SetNullRow { pid, label });
        Ok(())
    }

    fn insert_restrict(&mut self, id: i64, pid: Option<i64>) -> Result<(), ExpErr> {
        let pid = pid.ok_or(ExpErr::NotNull)?;
        if !self.parents.contains_key(&pid) {
            return Err(ExpErr::Fk);
        }
        if self.restricts.contains_key(&id) {
            return Err(ExpErr::Pk);
        }
        self.restricts.insert(id, RestrictRow { pid });
        Ok(())
    }

    fn insert_code(&mut self, id: i64, pcode: Option<String>) -> Result<(), ExpErr> {
        if let Some(code) = &pcode {
            if !self.parents.values().any(|r| r.code == *code) {
                return Err(ExpErr::Fk);
            }
        }
        if self.codes.contains_key(&id) {
            return Err(ExpErr::Pk);
        }
        self.codes.insert(id, CodeRow { pcode });
        Ok(())
    }

    fn delete_parent(&mut self, id: i64) -> Result<(), ExpErr> {
        let Some(parent) = self.parents.get(&id).cloned() else {
            return Ok(());
        };
        if self.restricts.values().any(|r| r.pid == id)
            || self
                .codes
                .values()
                .any(|c| c.pcode.as_deref() == Some(parent.code.as_str()))
        {
            return Err(ExpErr::Fk);
        }
        self.parents.remove(&id);
        self.cascades.retain(|_, r| r.pid != Some(id));
        for row in self.setnulls.values_mut() {
            if row.pid == Some(id) {
                row.pid = None;
            }
        }
        Ok(())
    }

    fn update_parent_quota(&mut self, id: i64, quota: Option<i64>) -> Result<(), ExpErr> {
        let Some(row) = self.parents.get_mut(&id) else {
            return Ok(());
        };
        let quota = quota.ok_or(ExpErr::NotNull)?;
        if quota < 0 {
            return Err(ExpErr::Check);
        }
        row.quota = quota;
        Ok(())
    }

    fn update_parent_code(&mut self, id: i64, code: Option<String>) -> Result<(), ExpErr> {
        let Some(old) = self.parents.get(&id).cloned() else {
            return Ok(());
        };
        let code = code.ok_or(ExpErr::NotNull)?;
        let changed = old.code != code;
        if changed
            && self
                .codes
                .values()
                .any(|c| c.pcode.as_deref() == Some(old.code.as_str()))
        {
            return Err(ExpErr::Fk);
        }
        if code != old.code {
            // Unique index checks exclude the old key of the same row; any other
            // parent with this code conflicts.
            if self
                .parents
                .values()
                .filter(|r| r.code == code)
                .count()
                > 0
            {
                return Err(ExpErr::Unique);
            }
        }
        if let Some(row) = self.parents.get_mut(&id) {
            row.code = code;
        }
        Ok(())
    }

    fn update_cascade(
        &mut self,
        id: i64,
        new_pid: Option<Option<i64>>,
        new_note: Option<Option<String>>,
        new_score: Option<Option<i64>>,
    ) -> Result<(), ExpErr> {
        let Some(old) = self.cascades.get(&id).cloned() else {
            return Ok(());
        };
        let mut row = old;
        if let Some(pid) = new_pid {
            row.pid = pid;
        }
        if let Some(note) = new_note {
            row.note = note.ok_or(ExpErr::NotNull)?;
        }
        if let Some(score) = new_score {
            row.score = score;
        }
        if let Some(s) = row.score {
            if s > 100 {
                return Err(ExpErr::Check);
            }
        }
        if let Some(p) = row.pid {
            if !self.parents.contains_key(&p) {
                return Err(ExpErr::Fk);
            }
        }
        self.cascades.insert(id, row);
        Ok(())
    }

    fn delete_cascade(&mut self, id: i64) {
        self.cascades.remove(&id);
    }
    fn delete_setnull(&mut self, id: i64) {
        self.setnulls.remove(&id);
    }
    fn delete_restrict(&mut self, id: i64) {
        self.restricts.remove(&id);
    }
    fn delete_code(&mut self, id: i64) {
        self.codes.remove(&id);
    }
}

fn err_matches(err: &SchemaError, expected: ExpErr) -> bool {
    matches!(
        (err, expected),
        (SchemaError::NotNullViolation { .. }, ExpErr::NotNull)
            | (SchemaError::CheckViolation { .. }, ExpErr::Check)
            | (SchemaError::ForeignKeyViolation { .. }, ExpErr::Fk)
            | (SchemaError::PrimaryKeyViolation { .. }, ExpErr::Pk)
            | (SchemaError::UniqueViolation { .. }, ExpErr::Unique)
    )
}

fn apply_constraint_sql(
    engine: &mut TableEngine<SimEnv>,
    model: &mut ConstraintModel,
    sql: &str,
    candidate: Result<ConstraintModel, ExpErr>,
    context: &str,
) {
    match candidate {
        Ok(next) => {
            let res = engine.execute_sql(sql);
            assert!(res.is_ok(), "expected OK for `{sql}` ({context}), got {res:?}");
            *model = next;
        }
        Err(exp) => {
            let err = engine
                .execute_sql(sql)
                .expect_err(&format!("expected error for `{sql}` ({context})"));
            assert!(
                err_matches(&err, exp),
                "wrong error for `{sql}` ({context}): {err:?}, expected {exp:?}"
            );
        }
    }
}

fn ovals_from_sql(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<OVal>> {
    let results = engine.execute_sql(sql).unwrap();
    match &results[0] {
        axion_schema::QueryResult::Rows { rows, .. } => rows
            .iter()
            .map(|r| r.iter().map(OVal::from_value).collect())
            .collect(),
        other => panic!("expected rows for `{sql}`, got {other:?}"),
    }
}

fn verify_constraint_model(engine: &mut TableEngine<SimEnv>, model: &ConstraintModel, context: &str) {
    let opts = |v: Option<i64>| match v {
        Some(n) => OVal::Int(n),
        None => OVal::Null,
    };
    let parents: Vec<Vec<OVal>> = model
        .parents
        .iter()
        .map(|(id, r)| {
            vec![
                OVal::Int(*id),
                OVal::Text(r.code.clone()),
                OVal::Int(r.quota),
            ]
        })
        .collect();
    assert_eq!(
        ovals_from_sql(engine, "SELECT id, code, quota FROM parent ORDER BY id;"),
        parents,
        "parent mismatch ({context})"
    );
    let cascades: Vec<Vec<OVal>> = model
        .cascades
        .iter()
        .map(|(id, r)| {
            vec![
                OVal::Int(*id),
                opts(r.pid),
                OVal::Text(r.note.clone()),
                match r.score {
                    Some(s) => OVal::Int(s),
                    None => OVal::Null,
                },
            ]
        })
        .collect();
    assert_eq!(
        ovals_from_sql(
            engine,
            "SELECT id, pid, note, score FROM child_cascade ORDER BY id;"
        ),
        cascades,
        "cascade mismatch ({context})"
    );
    let setnulls: Vec<Vec<OVal>> = model
        .setnulls
        .iter()
        .map(|(id, r)| {
            vec![
                OVal::Int(*id),
                opts(r.pid),
                match &r.label {
                    Some(l) => OVal::Text(l.clone()),
                    None => OVal::Null,
                },
            ]
        })
        .collect();
    assert_eq!(
        ovals_from_sql(engine, "SELECT id, pid, label FROM child_setnull ORDER BY id;"),
        setnulls,
        "setnull mismatch ({context})"
    );
    let restricts: Vec<Vec<OVal>> = model
        .restricts
        .iter()
        .map(|(id, r)| vec![OVal::Int(*id), OVal::Int(r.pid)])
        .collect();
    assert_eq!(
        ovals_from_sql(engine, "SELECT id, pid FROM child_restrict ORDER BY id;"),
        restricts,
        "restrict mismatch ({context})"
    );
    let codes: Vec<Vec<OVal>> = model
        .codes
        .iter()
        .map(|(id, r)| {
            vec![
                OVal::Int(*id),
                match &r.pcode {
                    Some(s) => OVal::Text(s.clone()),
                    None => OVal::Null,
                },
            ]
        })
        .collect();
    assert_eq!(
        ovals_from_sql(engine, "SELECT id, pcode FROM child_code ORDER BY id;"),
        codes,
        "code mismatch ({context})"
    );
}

#[test]
fn constraints_foreign_keys_checks_defaults_oracle() {
    let mut env = lossless_env(9101);
    let mut engine = TableEngine::open(&mut env, "conformance_constraints").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parent (
                id INT PRIMARY KEY,
                code TEXT UNIQUE NOT NULL,
                quota INT NOT NULL DEFAULT 10 CHECK (quota >= 0)
             );
             CREATE TABLE child_cascade (
                id INT PRIMARY KEY,
                pid INT REFERENCES parent(id) ON DELETE CASCADE,
                note TEXT NOT NULL DEFAULT 'auto',
                score INT DEFAULT 3 CHECK (score <= 100)
             );
             CREATE TABLE child_setnull (
                id INT PRIMARY KEY,
                pid INT REFERENCES parent(id) ON DELETE SET NULL,
                label TEXT DEFAULT 'x'
             );
             CREATE TABLE child_restrict (
                id INT PRIMARY KEY,
                pid INT NOT NULL REFERENCES parent(id)
             );
             CREATE TABLE child_code (
                id INT PRIMARY KEY,
                pcode TEXT REFERENCES parent(code) ON DELETE RESTRICT
             );",
        )
        .unwrap();

    let mut model = ConstraintModel::default();
    let mut rng = DeterministicRng::new(0xC0DE_9101);
    let mut code_seq = 1u64;

    let fresh_code = |seq: &mut u64| {
        let c = format!("c{}", *seq);
        *seq += 1;
        c
    };
    let pick_parent_code = |rng: &mut DeterministicRng,
                            model: &ConstraintModel,
                            seq: &mut u64|
     -> Option<String> {
        let roll = rng.gen_range(10);
        if roll < 1 {
            None
        } else if roll < 4 {
            if model.parents.is_empty() {
                Some(format!("c-no-parent-{}", *seq))
            } else {
                let idx = rng.gen_range(model.parents.len() as u64) as usize;
                Some(model.parents.values().nth(idx).unwrap().code.clone())
            }
        } else {
            Some(fresh_code(seq))
        }
    };
    let rand_pid = |rng: &mut DeterministicRng| -> Option<i64> {
        match rng.gen_range(10) {
            0 | 1 => None,
            2 => Some(99),
            _ => Some(1 + rng.gen_range(7) as i64),
        }
    };
    let pid_sql = |v: Option<i64>| match v {
        Some(n) => OVal::Int(n).sql(),
        None => "NULL".to_string(),
    };
    let quota_sql = |v: Option<i64>| match v {
        Some(n) => OVal::Int(n).sql(),
        None => "NULL".to_string(),
    };

    for iter in 0..180 {
        let roll = rng.gen_range(120);
        if roll < 18 {
            let id = 1 + rng.gen_range(7) as i64;
            let code = pick_parent_code(&mut rng, &model, &mut code_seq);
            let code_sql = match &code {
                Some(c) => OVal::Text(c.clone()).sql(),
                None => "NULL".to_string(),
            };
            let omit_quota = rng.gen_bool(1, 2);
            let quota_val = if rng.gen_bool(1, 8) {
                None
            } else {
                Some(rng.gen_range(22) as i64 - 2)
            };
            let sql = if omit_quota {
                format!("INSERT INTO parent (id, code) VALUES ({id}, {code_sql});")
            } else {
                format!(
                    "INSERT INTO parent VALUES ({id}, {code_sql}, {});",
                    quota_sql(quota_val)
                )
            };
            let mut candidate = model.clone();
            let res = candidate.insert_parent(
                id,
                code,
                if omit_quota { Some(10) } else { quota_val },
            );
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("insert parent iter {iter}"),
            );
        } else if roll < 40 {
            let id = 1 + rng.gen_range(14) as i64;
            let pid = rand_pid(&mut rng);
            let omit_note = rng.gen_bool(1, 2);
            let note_val = match rng.gen_range(8) {
                0 => None,
                1..=4 => Some(format!("n{}", rng.gen_range(5))),
                _ => Some("auto".to_string()),
            };
            let omit_score = rng.gen_bool(1, 2);
            let score_val = match rng.gen_range(8) {
                0 | 1 => None,
                2 => Some(101),
                _ => Some(rng.gen_range(101) as i64 - 10),
            };
            let mut cols = vec!["id", "pid"];
            let mut vals = vec![id.to_string(), pid_sql(pid)];
            if !omit_note {
                cols.push("note");
                vals.push(match &note_val {
                    Some(n) => OVal::Text(n.clone()).sql(),
                    None => "NULL".to_string(),
                });
            }
            if !omit_score {
                cols.push("score");
                vals.push(match score_val {
                    Some(n) => OVal::Int(n).sql(),
                    None => "NULL".to_string(),
                });
            }
            let sql = format!(
                "INSERT INTO child_cascade ({}) VALUES ({});",
                cols.join(", "),
                vals.join(", ")
            );
            let mut candidate = model.clone();
            let res = candidate.insert_cascade(
                id,
                pid,
                note_val,
                omit_note,
                score_val,
                omit_score,
            );
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("insert cascade iter {iter}"),
            );
        } else if roll < 56 {
            let id = 1 + rng.gen_range(12) as i64;
            let pid = rand_pid(&mut rng);
            let omit_label = rng.gen_bool(1, 2);
            let label = if rng.gen_bool(1, 4) {
                None
            } else {
                Some(format!("l{}", rng.gen_range(4)))
            };
            let sql = if omit_label {
                format!(
                    "INSERT INTO child_setnull (id, pid) VALUES ({id}, {});",
                    pid_sql(pid)
                )
            } else {
                format!(
                    "INSERT INTO child_setnull VALUES ({id}, {}, {});",
                    pid_sql(pid),
                    match &label {
                        Some(l) => OVal::Text(l.clone()).sql(),
                        None => "NULL".to_string(),
                    }
                )
            };
            let mut candidate = model.clone();
            let res = candidate.insert_setnull(id, pid, label, omit_label);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("insert setnull iter {iter}"),
            );
        } else if roll < 68 {
            let id = 1 + rng.gen_range(10) as i64;
            let pid = rand_pid(&mut rng);
            let sql = format!(
                "INSERT INTO child_restrict VALUES ({id}, {});",
                pid_sql(pid)
            );
            let mut candidate = model.clone();
            let res = candidate.insert_restrict(id, pid);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("insert restrict iter {iter}"),
            );
        } else if roll < 78 {
            let id = 1 + rng.gen_range(12) as i64;
            let pcode = pick_parent_code(&mut rng, &model, &mut code_seq);
            let sql = format!(
                "INSERT INTO child_code VALUES ({id}, {});",
                match &pcode {
                    Some(c) => OVal::Text(c.clone()).sql(),
                    None => "NULL".to_string(),
                }
            );
            let mut candidate = model.clone();
            let res = candidate.insert_code(id, pcode);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("insert code iter {iter}"),
            );
        } else if roll < 96 {
            let id = 1 + rng.gen_range(7) as i64;
            let sql = format!("DELETE FROM parent WHERE id = {id};");
            let mut candidate = model.clone();
            let res = candidate.delete_parent(id);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("delete parent iter {iter}"),
            );
        } else if roll < 104 {
            let id = 1 + rng.gen_range(9) as i64;
            let quota = if rng.gen_bool(1, 6) {
                None
            } else {
                Some(rng.gen_range(22) as i64 - 2)
            };
            let sql = format!(
                "UPDATE parent SET quota = {} WHERE id = {id};",
                quota_sql(quota)
            );
            let mut candidate = model.clone();
            let res = candidate.update_parent_quota(id, quota);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("update quota iter {iter}"),
            );
        } else if roll < 112 {
            let id = 1 + rng.gen_range(7) as i64;
            let code = if rng.gen_bool(1, 10) {
                None
            } else if rng.gen_bool(1, 3)
                && model.parents.values().next().is_some()
            {
                let idx = rng.gen_range(model.parents.len() as u64) as usize;
                Some(model.parents.values().nth(idx).unwrap().code.clone())
            } else {
                Some(fresh_code(&mut code_seq))
            };
            let sql = format!(
                "UPDATE parent SET code = {} WHERE id = {id};",
                match &code {
                    Some(c) => OVal::Text(c.clone()).sql(),
                    None => "NULL".to_string(),
                }
            );
            let mut candidate = model.clone();
            let res = candidate.update_parent_code(id, code);
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res.map(|_| candidate),
                &format!("update code iter {iter}"),
            );
        } else if roll < 126 {
            // Update one field of an existing (or missing) cascade child.
            let id = 1 + rng.gen_range(14) as i64;
            let which = rng.gen_range(3);
            let (sql, candidate, res) = match which {
                0 => {
                    let pid = rand_pid(&mut rng);
                    let sql = format!(
                        "UPDATE child_cascade SET pid = {} WHERE id = {id};",
                        pid_sql(pid)
                    );
                    let mut c = model.clone();
                    let r = c.update_cascade(id, Some(pid), None, None);
                    (sql, c, r)
                }
                1 => {
                    let note = if rng.gen_bool(1, 6) {
                        None
                    } else {
                        Some(format!("u{}", rng.gen_range(4)))
                    };
                    let sql = format!(
                        "UPDATE child_cascade SET note = {} WHERE id = {id};",
                        match &note {
                            Some(n) => OVal::Text(n.clone()).sql(),
                            None => "NULL".to_string(),
                        }
                    );
                    let mut c = model.clone();
                    let r = c.update_cascade(id, None, Some(note), None);
                    (sql, c, r)
                }
                _ => {
                    let score = match rng.gen_range(6) {
                        0 => None,
                        1 => Some(101),
                        _ => Some(rng.gen_range(101) as i64 - 10),
                    };
                    let sql = format!(
                        "UPDATE child_cascade SET score = {} WHERE id = {id};",
                        score_sql(score)
                    );
                    let mut c = model.clone();
                    let r = c.update_cascade(id, None, None, Some(score));
                    (sql, c, r)
                }
            };
            let res = match res {
                Ok(_) => Ok(candidate),
                Err(e) => Err(e),
            };
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                res,
                &format!("update cascade iter {iter}"),
            );
        } else if roll < 136 {
            let id = 1 + rng.gen_range(14) as i64;
            let table = match rng.gen_range(4) {
                0 => "child_cascade",
                1 => "child_setnull",
                2 => "child_restrict",
                _ => "child_code",
            };
            let sql = format!("DELETE FROM {table} WHERE id = {id};");
            let mut candidate = model.clone();
            match table {
                "child_cascade" => candidate.delete_cascade(id),
                "child_setnull" => candidate.delete_setnull(id),
                "child_restrict" => candidate.delete_restrict(id),
                _ => candidate.delete_code(id),
            }
            apply_constraint_sql(
                &mut engine,
                &mut model,
                &sql,
                Ok(candidate),
                &format!("delete child iter {iter}"),
            );
        } else {
            // Explicit multi-row insert with defaults: valid row plus duplicate PK
            // rejects atomically.
            let id = 50 + (iter % 3);
            let sql = format!(
                "INSERT INTO parent (id, code) VALUES ({id}, 'multi-{iter}-a'), ({id}, 'multi-{iter}-b');"
            );
            let err = engine.execute_sql(&sql).unwrap_err();
            assert!(err_matches(&err, ExpErr::Pk));
            verify_constraint_model(&mut engine, &model, &format!("multi-row atomic iter {iter}"));
        }
        if iter % 9 == 0 || iter == 179 {
            verify_constraint_model(&mut engine, &model, &format!("iter {iter}"));
        }
    }

    // Defaults and explicit NULL override behavior are visible in the model rows.
    let parent_default = engine
        .execute_sql(
            "INSERT INTO parent (id, code) VALUES (200, 'defaulted');
             SELECT id, code, quota FROM parent WHERE id = 200;",
        )
        .unwrap();
    match &parent_default[1] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows[0][2], Value::Int(10));
        }
        other => panic!("unexpected {other:?}"),
    }
    let cascade_default = engine
        .execute_sql(
            "INSERT INTO child_cascade (id, pid) VALUES (200, 200);
             SELECT id, pid, note, score FROM child_cascade WHERE id = 200;",
        )
        .unwrap();
    match &cascade_default[1] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows[0][2], Value::Text("auto".into()));
            assert_eq!(rows[0][3], Value::Int(3));
        }
        other => panic!("unexpected {other:?}"),
    }

    // Reopen keeps all constraints; verify a few violations still fire.
    engine.execute_sql("INSERT INTO parent VALUES (210, 'persist', 5);").unwrap();
    drop(engine);
    env.crash();
    let mut reopened = TableEngine::open(&mut env, "conformance_constraints").unwrap();
    let err = reopened
        .execute_sql("INSERT INTO child_cascade VALUES (210, 999, 'x', 1);")
        .unwrap_err();
    assert!(err_matches(&err, ExpErr::Fk));
    let err = reopened
        .execute_sql("INSERT INTO parent VALUES (211, 'bad', -1);")
        .unwrap_err();
    assert!(err_matches(&err, ExpErr::Check));
    reopened
        .execute_sql("INSERT INTO child_restrict VALUES (200, 200);")
        .unwrap();
    let err = reopened
        .execute_sql("DELETE FROM parent WHERE id = 200;")
        .unwrap_err();
    assert!(err_matches(&err, ExpErr::Fk));
    // Removing the restricting child allows the delete; cascade still removes
    // the cascade child and the parent.
    reopened
        .execute_sql("DELETE FROM child_restrict WHERE id = 200; DELETE FROM parent WHERE id = 200;")
        .unwrap();
    let ok = reopened
        .execute_sql("SELECT COUNT(*) FROM parent WHERE id = 200; SELECT COUNT(*) FROM child_cascade WHERE pid = 200;")
        .unwrap();
    for res in &ok {
        match res {
            axion_schema::QueryResult::Rows { rows, .. } => {
                assert_eq!(rows[0][0], Value::Int(0));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

fn score_sql(score: Option<i64>) -> String {
    match score {
        Some(s) => OVal::Int(s).sql(),
        None => "NULL".to_string(),
    }
}

// ---------------------------------------------------------------------------
// Views, replacement, and persistence/crash checks
// ---------------------------------------------------------------------------

fn view_queries() -> Vec<Query> {
    let active_users = Query::new(
        "users",
        vec![
            SelectExpr::col("id"),
            SelectExpr::col("name"),
            SelectExpr::col("dept"),
        ],
    )
    .filter(Pred::is_bool("active", true, false))
    .order_asc("id");

    let dept_totals = Query::new(
        "users",
        vec![
            SelectExpr::col("dept"),
            SelectExpr::agg(AggKind::CountStar, "n"),
            SelectExpr::agg(AggKind::Sum("age".into()), "total"),
        ],
    )
    .group_by(&["dept"])
    .order_asc("dept");

    let user_orders = Query::new(
        "users",
        vec![
            SelectExpr::col_as("u.id", "uid"),
            SelectExpr::col("u.name"),
            SelectExpr::col_as("o.id", "oid"),
            SelectExpr::col("o.amount"),
        ],
    )
    .alias("u")
    .join(
        JoinKind::Inner,
        "orders",
        Some("o"),
        &[("u.id", "o.user_id")],
    )
    .filter(Pred::cmp("o.amount", CmpOp::Gt, OVal::Int(20)))
    .order_asc("uid")
    .order_asc("oid");

    let top_depts = Query::new("users", vec![SelectExpr::col("dept")])
        .distinct()
        .order_desc("dept")
        .limit(2);

    let eng_orders = Query::new(
        "active_users",
        vec![
            SelectExpr::col_as("a.id", "uid"),
            SelectExpr::col_as("o.id", "oid"),
            SelectExpr::col("o.amount"),
        ],
    )
    .alias("a")
    .join(
        JoinKind::Inner,
        "orders",
        Some("o"),
        &[("a.id", "o.user_id")],
    )
    .order_asc("uid")
    .order_asc("oid");

    vec![
        active_users,
        dept_totals,
        user_orders,
        top_depts,
        eng_orders,
    ]
}

fn outer_view_queries() -> Vec<Query> {
    vec![
        Query::new(
            "active_users",
            vec![
                SelectExpr::col("id"),
                SelectExpr::col("name"),
                SelectExpr::col("dept"),
            ],
        )
        .order_asc("id"),
        Query::new(
            "active_users",
            vec![SelectExpr::col("id"), SelectExpr::col("name")],
        )
        .filter(Pred::is_null("name", true))
        .filter(Pred::is_null("dept", true))
        .order_asc("id"),
        Query::new(
            "dept_totals",
            vec![
                SelectExpr::col("dept"),
                SelectExpr::col("n"),
                SelectExpr::col("total"),
            ],
        )
        .filter(Pred::cmp("n", CmpOp::Ge, OVal::Int(2)))
        .order_asc("dept"),
        Query::star("dept_totals").order(OrderBy::Source("dept".into()), true),
        Query::new(
            "user_orders",
            vec![
                SelectExpr::col("uid"),
                SelectExpr::col("name"),
                SelectExpr::col("oid"),
                SelectExpr::col("amount"),
            ],
        )
        .filter(Pred::cmp("amount", CmpOp::Ge, OVal::Int(50)))
        .order_asc("uid")
        .order_asc("oid"),
        Query::new(
            "active_users",
            vec![
                SelectExpr::col_as("a.id", "uid"),
                SelectExpr::col_as("o.id", "oid"),
            ],
        )
        .alias("a")
        .join(
            JoinKind::Inner,
            "orders",
            Some("o"),
            &[("a.id", "o.user_id")],
        )
        .filter(Pred::cmp("o.amount", CmpOp::Gt, OVal::Int(0)))
        .order_asc("uid")
        .order_asc("oid"),
        Query::star("top_depts").order(OrderBy::Source("dept".into()), true),
        Query::new(
            "eng_orders",
            vec![
                SelectExpr::col("uid"),
                SelectExpr::col("oid"),
                SelectExpr::col("amount"),
            ],
        )
        .filter(Pred::cmp("amount", CmpOp::Gt, OVal::Int(100)))
        .order_asc("uid")
        .order_asc("oid"),
    ]
}

#[test]
fn views_oracle_replace_and_persistence_crash() {
    let mut env = lossless_env(8101);
    let ds = generate_dataset(8101, 26, 55);
    let mut oracle = oracle_db_from_dataset(&ds);
    let mut engine = open_seeded_engine(&mut env, "conformance_views", &ds);

    let names = [
        "active_users",
        "dept_totals",
        "user_orders",
        "top_depts",
        "eng_orders",
    ];
    for (name, query) in names.iter().zip(view_queries()) {
        engine
            .execute_sql(&format!("CREATE VIEW {name} AS {};", query.sql()))
            .unwrap();
        oracle.create_view(name, query);
    }

    for q in outer_view_queries() {
        assert_query_matches(&mut engine, &oracle, &q, "views initial");
    }

    // IF NOT EXISTS is a no-op; duplicate creation without it errors.
    let replacement = Query::new(
        "users",
        vec![
            SelectExpr::col("id"),
            SelectExpr::col("name"),
            SelectExpr::col("dept"),
        ],
    )
    .filter(Pred::cmp("dept", CmpOp::Eq, OVal::Text("sales".into())))
    .order_asc("id");
    engine
        .execute_sql(&format!(
            "CREATE VIEW IF NOT EXISTS active_users AS {};",
            replacement.sql()
        ))
        .unwrap();
    // Still the old definition.
    assert_query_matches(
        &mut engine,
        &oracle,
        &outer_view_queries()[0],
        "view IF NOT EXISTS no-op",
    );
    let err = engine
        .execute_sql("CREATE VIEW active_users AS SELECT id FROM users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ViewAlreadyExists(_)));
    let err = engine
        .execute_sql("CREATE VIEW users AS SELECT id FROM users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // CREATE OR REPLACE updates engine and oracle.
    engine
        .execute_sql(&format!(
            "CREATE OR REPLACE VIEW active_users AS {};",
            replacement.sql()
        ))
        .unwrap();
    oracle.create_view("active_users", replacement.clone());
    assert_query_matches(
        &mut engine,
        &oracle,
        &outer_view_queries()[0],
        "views after replace",
    );
    assert_query_matches(
        &mut engine,
        &oracle,
        &outer_view_queries()[1],
        "views after replace filter",
    );

    // Persistence: checkpoint, crash, reopen, and compare view queries.
    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    env.crash();
    let mut reopened = TableEngine::open(&mut env, "conformance_views").unwrap();
    let mut names_now = reopened.list_views().unwrap();
    names_now.sort();
    assert_eq!(
        names_now,
        oracle.views.keys().cloned().collect::<Vec<_>>()
    );
    for q in outer_view_queries() {
        assert_query_matches(&mut reopened, &oracle, &q, "views after crash/reopen");
    }

    // Dropping a view removes it from the catalog and queries fail cleanly.
    reopened.execute_sql("DROP VIEW top_depts;").unwrap();
    oracle.views.remove("top_depts");
    let mut names_after = reopened.list_views().unwrap();
    names_after.sort();
    assert_eq!(
        names_after,
        oracle.views.keys().cloned().collect::<Vec<_>>()
    );
    let err = reopened
        .execute_sql("SELECT * FROM top_depts ORDER BY dept;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));
    reopened.execute_sql("DROP VIEW top_depts;").unwrap_err();
    reopened.execute_sql("DROP VIEW IF EXISTS top_depts;").unwrap();
}


#[test]
fn expression_gap_conformance_against_independent_dataset_oracle() {
    let mut env = lossless_env(7311);
    let ds = generate_dataset(7311, 12, 24);
    let mut engine = open_seeded_engine(&mut env, "conformance_expr_gaps", &ds);

    let mut ages: Vec<i64> = Vec::new();
    for user in &ds.users {
        if let Some(age) = user[3].as_i64() {
            ages.push(age);
        }
    }
    let sum_age: i64 = ages.iter().sum();
    let min_age = *ages.iter().min().unwrap();
    let max_age = *ages.iter().max().unwrap();
    let avg_x2 = (sum_age as f64 / ages.len() as f64) * 2.0;
    let max_amount = ds
        .orders
        .iter()
        .filter_map(|row| row[2].as_i64())
        .max();

    let agg = engine
        .execute_sql(
            "SELECT COUNT(*) + 1, COUNT(age) * 2, COALESCE(SUM(age), 0), \
             MIN(age) + MAX(age), AVG(age) * 2 FROM users;",
        )
        .unwrap();
    let QueryResult::Rows { rows: agg_rows, .. } = &agg[0] else {
        panic!("expected rows");
    };
    assert_eq!(
        agg_rows[0],
        vec![
            Value::Int(ds.users.len() as i64 + 1),
            Value::Int(ages.len() as i64 * 2),
            Value::Int(sum_age),
            Value::Int(min_age + max_age),
            Value::Float(avg_x2),
        ]
    );

    let mut expected = Vec::new();
    for user in &ds.users {
        let uid = user[0].as_i64().unwrap();
        let user_orders: Vec<&Vec<OVal>> = ds
            .orders
            .iter()
            .filter(|o| o[1].as_i64() == Some(uid))
            .collect();
        let total: i64 = user_orders
            .iter()
            .filter_map(|o| o[2].as_i64())
            .sum();
        expected.push(vec![
            Value::Int(uid),
            max_amount.map_or(Value::Null, Value::Int),
            Value::Int(user_orders.len() as i64),
            Value::Int(total),
        ]);
    }
    let correlated = engine
        .execute_sql(
            "SELECT u.id, \
                    (SELECT MAX(o.amount) FROM orders o) AS max_amount, \
                    (SELECT COUNT(*) FROM orders o WHERE o.user_id = u.id) AS n_orders, \
                    COALESCE((SELECT SUM(o.amount) FROM orders o \
                              WHERE o.user_id = u.id), 0) AS total \
             FROM users u ORDER BY u.id;",
        )
        .unwrap();
    let QueryResult::Rows { rows: correlated_rows, .. } = &correlated[0] else {
        panic!("expected rows");
    };
    assert_eq!(correlated_rows, &expected);

    // UPDATE SET expression conformance against a direct row oracle.
    let mut t1_expected: Vec<Vec<Value>> = ds
        .t1
        .iter()
        .map(|r| {
            let id = r[0].as_i64().unwrap();
            let tag = if id <= 2 {
                match &r[1] {
                    OVal::Null => Value::Text("x".into()),
                    OVal::Text(s) => Value::Text(s.to_uppercase()),
                    other => panic!("unexpected tag {other:?}"),
                }
            } else {
                match &r[1] {
                    OVal::Null => Value::Null,
                    OVal::Text(s) => Value::Text(s.clone()),
                    other => panic!("unexpected tag {other:?}"),
                }
            };
            let id = if id <= 2 { id + 100 } else { id };
            vec![Value::Int(id), tag]
        })
        .collect();
    t1_expected.sort_by(|a, b| match (&a[0], &b[0]) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        _ => unreachable!(),
    });
    engine
        .execute_sql(
            "UPDATE t1 SET id = id + 100, tag = COALESCE(UPPER(tag), 'x') WHERE id <= 2;",
        )
        .unwrap();
    let after = engine.execute_sql("SELECT id, tag FROM t1 ORDER BY id;").unwrap();
    let QueryResult::Rows { rows: after_rows, .. } = &after[0] else {
        panic!("expected rows");
    };
    assert_eq!(after_rows, &t1_expected);
}
