# axion-tpch-bench

Deterministic TPC-H-style SQL benchmark and validation harness for AxionDB.

- Generates `region`, `nation`, `supplier`, `customer`, `part`, `partsupp`,
  `orders`, and `lineitem` at a configurable scale factor from a seeded
  `axion_hal::DeterministicRng` (`seed 42` by default).
- Loads the schema and rows through the SQL engine (`axion-schema`), builds
  secondary indexes, verifies per-table row counts against the scale formula,
  and runs six analytical queries (`Q1`, `Q3`, `Q5`, `Q6`, `Q14`, `Q19`).
- Prints deterministic dataset/query checksums plus per-query rows and
  timings. Repeats must return the same result checksum; otherwise the harness
  fails.
- Only timings depend on the machine; rows, checksums, and query outputs are
  deterministic for a given `(scale, seed)`.

## Usage

```bash
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
CARGO_TARGET_DIR=/dev/shm/axion-target-tpch \
cargo run -p axion-tpch-bench -- --scale 0.01 --seed 42 --repeats 1

CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
CARGO_TARGET_DIR=/dev/shm/axion-target-tpch \
cargo test -p axion-tpch-bench
```

Defaults: `--scale 0.01 --seed 42 --repeats 1`.

Row counts at scale `s`:

| table | rows |
|---|---|
| `region` | 5 |
| `nation` | 25 |
| `supplier` | `max(1, round(10_000 * s))` |
| `customer` | `max(1, round(150_000 * s))` |
| `part` | `max(1, round(200_000 * s))` |
| `partsupp` | `4 * part` |
| `orders` | `max(1, round(1_500_000 * s))` |
| `lineitem` | `4 * orders` |

At `scale 0.01` this is 100 suppliers, 1,500 customers, 2,000 parts, 8,000
partsupp, 15,000 orders, and 60,000 lineitems. `scale 0.002` is used by the
integration tests (~12,000 lineitems, completes in about a second in dev mode).

## TPC-H adaptations and deviations

The engine's SQL subset lacks arithmetic expressions, `CASE`, decimal types,
and composite primary keys, and requires exactly one single-column primary key.
The harness therefore documents these adaptations:

- **Schema**: TPC-H columns and types are kept (with `FLOAT` for money and
  `DATE` for dates; `l_quantity` is `INT`). `partsupp` and `lineitem` use
  surrogate `ps_id` / `l_id` primary keys instead of composite keys. Foreign
  key constraints are omitted to keep load cost focused on analytics; the
  generator still populates valid key domains, and secondary indexes cover
  join/filter columns (`orders(o_custkey, o_orderdate)`,
  `lineitem(l_orderkey, l_partkey, l_suppkey, l_shipdate)`,
  `customer(nationkey, mktsegment)`, `supplier(nationkey)`,
  `part(brand, type)`, `nation(regionkey)`, `partsupp(partkey, suppkey)`).
- **Lineitem distribution**: each order always has exactly four lineitems
  (TPC-H uses 1-7) so expected row counts are a simple closed formula.
- **Derived columns**: because the SQL subset has no arithmetic in projections
  or `CASE`, `lineitem` stores precomputed `l_net_price =
  l_extendedprice * (1 - l_discount)`, `l_charge = l_net_price * (1 + l_tax)`,
  and `l_discount_amount = l_extendedprice * l_discount`, populated
  deterministically during data generation.
- **Q1**: same grouping/filter/aggregates, using `SUM(l_net_price)` for
  `sum_disc_price`, `SUM(l_charge)` for `sum_charge`, and deterministic
  `ORDER BY l_returnflag, l_linestatus`.
- **Q3**: same three-table join, filter, group-by, order, and `LIMIT 10`,
  using `SUM(l_net_price)` as revenue and adding `l_orderkey` as the final
  tie-breaker after `ORDER BY revenue DESC, o_orderdate, l_orderkey`.
- **Q5**: same six-table join and Asia/1994 filters, grouping by `n_name`,
  with `nation` joined on both `c_nationkey = n_nationkey` and
  `s_nationkey = n_nationkey`; tie-breaker `n_name` added after revenue.
- **Q6**: same date/discount/quantity `BETWEEN` filter, using
  `SUM(l_discount_amount)` as revenue instead of `SUM(l_extendedprice *
  l_discount)`.
- **Q14**: engine has no `CASE` or arithmetic, so instead of the promo/total
  ratio it returns `promo_revenue = SUM(l_net_price)` and `promo_lines =
  COUNT(*)` for September 1995 shipments where `SUBSTR(p_type, 1, 5) =
  'PROMO'` (equivalent to TPC-H's `p_type LIKE 'PROMO%'`, and also exercises a
  scalar predicate).
- **Q19**: same multi-branch `IN`/`BETWEEN`/join predicate and
  `SUM(l_net_price)` as revenue instead of the arithmetic expression.
