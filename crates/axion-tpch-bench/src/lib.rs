//! Deterministic TPC-H-style data generator, schema loader, and analytical
//! query benchmark for AxionDB.
//!
//! The dataset and query results are fully determined by `(scale, seed)`.
//! Only wall-clock timings vary between runs.

use std::time::Instant;

use axion_hal::{DeterministicRng, Environment, FaultConfig, SimEnv};
use axion_schema::types::{format_date, format_timestamp, parse_date};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

pub const DEFAULT_SCALE: f64 = 0.01;
pub const DEFAULT_SEED: u64 = 42;
pub const DEFAULT_REPEATS: usize = 1;

const INSERT_CHUNK: usize = 256;

/// Days since 1970-01-01, rendered as a SQL `DATE` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateDays(pub i32);

fn date(text: &str) -> DateDays {
    DateDays(parse_date(text).expect("valid TPC-H date"))
}

trait ToValue {
    fn to_value(&self) -> Value;
}

impl ToValue for i64 {
    fn to_value(&self) -> Value {
        Value::Int(*self)
    }
}

impl ToValue for f64 {
    fn to_value(&self) -> Value {
        Value::Float(*self)
    }
}

impl ToValue for String {
    fn to_value(&self) -> Value {
        Value::Text(self.clone())
    }
}

impl ToValue for DateDays {
    fn to_value(&self) -> Value {
        Value::Date(self.0)
    }
}

pub trait RowValues {
    fn values(&self) -> Vec<Value>;
}

macro_rules! define_row {
    ($name:ident { $($field:ident: $ty:ty),* $(,)? }) => {
        #[derive(Debug, Clone)]
        pub struct $name {
            $(pub $field: $ty),*
        }

        impl RowValues for $name {
            fn values(&self) -> Vec<Value> {
                vec![$(self.$field.to_value()),*]
            }
        }
    };
}

define_row!(Region {
    r_regionkey: i64,
    r_name: String,
    r_comment: String,
});

define_row!(Nation {
    n_nationkey: i64,
    n_name: String,
    n_regionkey: i64,
    n_comment: String,
});

define_row!(Supplier {
    s_suppkey: i64,
    s_name: String,
    s_address: String,
    s_nationkey: i64,
    s_phone: String,
    s_acctbal: f64,
    s_comment: String,
});

define_row!(Customer {
    c_custkey: i64,
    c_name: String,
    c_address: String,
    c_nationkey: i64,
    c_phone: String,
    c_acctbal: f64,
    c_mktsegment: String,
    c_comment: String,
});

define_row!(Part {
    p_partkey: i64,
    p_name: String,
    p_mfgr: String,
    p_brand: String,
    p_type: String,
    p_size: i64,
    p_container: String,
    p_retailprice: f64,
    p_comment: String,
});

define_row!(PartSupp {
    ps_id: i64,
    ps_partkey: i64,
    ps_suppkey: i64,
    ps_availqty: i64,
    ps_supplycost: f64,
    ps_comment: String,
});

define_row!(Orders {
    o_orderkey: i64,
    o_custkey: i64,
    o_orderstatus: String,
    o_totalprice: f64,
    o_orderdate: DateDays,
    o_orderpriority: String,
    o_clerk: String,
    o_shippriority: i64,
    o_comment: String,
});

define_row!(LineItem {
    l_id: i64,
    l_orderkey: i64,
    l_partkey: i64,
    l_suppkey: i64,
    l_linenumber: i64,
    l_quantity: i64,
    l_extendedprice: f64,
    l_discount: f64,
    l_tax: f64,
    l_returnflag: String,
    l_linestatus: String,
    l_shipdate: DateDays,
    l_commitdate: DateDays,
    l_receiptdate: DateDays,
    l_shipinstruct: String,
    l_shipmode: String,
    l_net_price: f64,
    l_charge: f64,
    l_discount_amount: f64,
    l_comment: String,
});

#[derive(Debug, Clone)]
pub struct Dataset {
    pub region: Vec<Region>,
    pub nation: Vec<Nation>,
    pub supplier: Vec<Supplier>,
    pub customer: Vec<Customer>,
    pub part: Vec<Part>,
    pub partsupp: Vec<PartSupp>,
    pub orders: Vec<Orders>,
    pub lineitem: Vec<LineItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableCounts {
    pub region: usize,
    pub nation: usize,
    pub supplier: usize,
    pub customer: usize,
    pub part: usize,
    pub partsupp: usize,
    pub orders: usize,
    pub lineitem: usize,
}

fn scaled(base: usize, scale: f64) -> usize {
    ((base as f64 * scale).round() as usize).max(1)
}

impl TableCounts {
    pub fn for_scale(scale: f64) -> Self {
        let supplier = scaled(10_000, scale);
        let customer = scaled(150_000, scale);
        let part = scaled(200_000, scale);
        let orders = scaled(1_500_000, scale);
        Self {
            region: 5,
            nation: 25,
            supplier,
            customer,
            part,
            partsupp: part * 4,
            orders,
            lineitem: orders * 4,
        }
    }

    pub fn entries(&self) -> [(&'static str, usize); 8] {
        [
            ("region", self.region),
            ("nation", self.nation),
            ("supplier", self.supplier),
            ("customer", self.customer),
            ("part", self.part),
            ("partsupp", self.partsupp),
            ("orders", self.orders),
            ("lineitem", self.lineitem),
        ]
    }
}

impl Dataset {
    pub fn counts(&self) -> TableCounts {
        TableCounts {
            region: self.region.len(),
            nation: self.nation.len(),
            supplier: self.supplier.len(),
            customer: self.customer.len(),
            part: self.part.len(),
            partsupp: self.partsupp.len(),
            orders: self.orders.len(),
            lineitem: self.lineitem.len(),
        }
    }

    /// Stable FNV-1a checksum over all generated table rows in table order.
    pub fn checksum(&self) -> u64 {
        let mut h = Checksum::new();
        fn hash_table<T: RowValues>(h: &mut Checksum, tag: u8, rows: &[T]) {
            h.write_u64(tag as u64);
            h.write_u64(rows.len() as u64);
            for row in rows {
                for value in row.values() {
                    h.write_value(&value);
                }
            }
        }
        hash_table(&mut h, 1, &self.region);
        hash_table(&mut h, 2, &self.nation);
        hash_table(&mut h, 3, &self.supplier);
        hash_table(&mut h, 4, &self.customer);
        hash_table(&mut h, 5, &self.part);
        hash_table(&mut h, 6, &self.partsupp);
        hash_table(&mut h, 7, &self.orders);
        hash_table(&mut h, 8, &self.lineitem);
        h.finish()
    }
}

const REGION_NAMES: [&str; 5] = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];

const NATIONS: [(&str, i64); 25] = [
    ("ALGERIA", 0),
    ("ARGENTINA", 1),
    ("BRAZIL", 1),
    ("CANADA", 1),
    ("EGYPT", 4),
    ("ETHIOPIA", 0),
    ("FRANCE", 3),
    ("GERMANY", 3),
    ("INDIA", 2),
    ("INDONESIA", 2),
    ("IRAN", 4),
    ("IRAQ", 4),
    ("JAPAN", 2),
    ("JORDAN", 4),
    ("KENYA", 0),
    ("MOROCCO", 0),
    ("MOZAMBIQUE", 0),
    ("PERU", 1),
    ("CHINA", 2),
    ("ROMANIA", 3),
    ("SAUDI ARABIA", 4),
    ("VIETNAM", 2),
    ("RUSSIA", 3),
    ("UNITED KINGDOM", 3),
    ("UNITED STATES", 1),
];

const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "HOUSEHOLD",
    "MACHINERY",
];

const PART_TYPES: [&str; 16] = [
    "STANDARD ANODIZED TIN",
    "STANDARD ANODIZED STEEL",
    "STANDARD BRUSHED COPPER",
    "STANDARD BURNISHED NICKEL",
    "SMALL ANODIZED BRASS",
    "SMALL ANODIZED COPPER",
    "SMALL PLATED TIN",
    "SMALL POLISHED STEEL",
    "MEDIUM ANODIZED TIN",
    "MEDIUM BRUSHED STEEL",
    "MEDIUM BURNISHED COPPER",
    "MEDIUM PLATED BRASS",
    "LARGE ANODIZED NICKEL",
    "LARGE BRUSHED TIN",
    "LARGE PLATED STEEL",
    "LARGE POLISHED COPPER",
];

const CONTAINERS: [&str; 16] = [
    "SM CASE", "SM BOX", "SM PACK", "SM PKG", "MED BAG", "MED BOX", "MED PKG",
    "MED PACK", "LG CASE", "LG BOX", "LG PACK", "LG PKG", "SM DRUM", "MED DRUM",
    "LG DRUM", "JUMBO BAG",
];

const ORDER_PRIORITIES: [&str; 5] = [
    "1-URGENT",
    "2-HIGH",
    "3-MEDIUM",
    "4-NOT SPECIFIED",
    "5-LOW",
];

const SHIP_INSTRUCTS: [&str; 4] = [
    "DELIVER IN PERSON",
    "COLLECT COD",
    "NONE",
    "TAKE BACK RETURN",
];

const SHIP_MODES: [&str; 8] = [
    "REG AIR", "AIR", "AIR REG", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB",
];

pub fn generate_dataset(scale: f64, seed: u64) -> Dataset {
    assert!(
        scale.is_finite() && scale > 0.0,
        "scale must be a positive finite number"
    );
    let counts = TableCounts::for_scale(scale);
    let mut rng = DeterministicRng::new(seed);

    let order_base = date("1992-01-01").0;

    let region = REGION_NAMES
        .iter()
        .enumerate()
        .map(|(i, name)| Region {
            r_regionkey: i as i64,
            r_name: (*name).to_string(),
            r_comment: format!("region comment {i}"),
        })
        .collect();

    let nation = NATIONS
        .iter()
        .enumerate()
        .map(|(i, (name, region_key))| Nation {
            n_nationkey: i as i64,
            n_name: (*name).to_string(),
            n_regionkey: *region_key,
            n_comment: format!("nation comment {i}"),
        })
        .collect();

    let mut supplier = Vec::with_capacity(counts.supplier);
    for i in 1..=counts.supplier {
        let key = i as i64;
        supplier.push(Supplier {
            s_suppkey: key,
            s_name: format!("Supplier#{i:09}"),
            s_address: format!("supplier address {}", rng.gen_range(100_000)),
            s_nationkey: rng.gen_range(25) as i64,
            s_phone: format!(
                "{:02}-{:03}-{:03}-{:04}",
                rng.gen_range(90) + 10,
                rng.gen_range(1000),
                rng.gen_range(1000),
                rng.gen_range(10000)
            ),
            s_acctbal: (rng.gen_range(1_100_000) as f64 - 100_000.0) / 100.0,
            s_comment: format!("supplier comment {i}"),
        });
    }

    let mut customer = Vec::with_capacity(counts.customer);
    for i in 1..=counts.customer {
        let key = i as i64;
        customer.push(Customer {
            c_custkey: key,
            c_name: format!("Customer#{i:09}"),
            c_address: format!("customer address {}", rng.gen_range(100_000)),
            c_nationkey: rng.gen_range(25) as i64,
            c_phone: format!(
                "{:02}-{:03}-{:03}-{:04}",
                rng.gen_range(90) + 10,
                rng.gen_range(1000),
                rng.gen_range(1000),
                rng.gen_range(10000)
            ),
            c_acctbal: (rng.gen_range(1_100_000) as f64 - 100_000.0) / 100.0,
            c_mktsegment: SEGMENTS[rng.gen_range(SEGMENTS.len() as u64) as usize].to_string(),
            c_comment: format!("customer comment {i}"),
        });
    }

    let mut part = Vec::with_capacity(counts.part);
    for i in 1..=counts.part {
        let key = i as i64;
        let mfgr = rng.gen_range(5) + 1;
        let brand_variant = rng.gen_range(5) + 1;
        let mut p_type = PART_TYPES[rng.gen_range(PART_TYPES.len() as u64) as usize].to_string();
        if rng.gen_bool(1, 5) {
            p_type = format!("PROMO {p_type}");
        }
        part.push(Part {
            p_partkey: key,
            p_name: format!("part {i}"),
            p_mfgr: format!("Manufacturer#{mfgr}"),
            p_brand: format!("Brand#{mfgr}{brand_variant}"),
            p_type,
            p_size: (rng.gen_range(50) + 1) as i64,
            p_container: CONTAINERS[rng.gen_range(CONTAINERS.len() as u64) as usize].to_string(),
            p_retailprice: (rng.gen_range(11_000) + 900) as f64 / 100.0,
            p_comment: format!("part comment {i}"),
        });
    }

    let mut partsupp = Vec::with_capacity(counts.partsupp);
    let mut ps_id = 1i64;
    for p in &part {
        for _ in 0..4 {
            partsupp.push(PartSupp {
                ps_id,
                ps_partkey: p.p_partkey,
                ps_suppkey: rng.gen_range(counts.supplier as u64) as i64 + 1,
                ps_availqty: (rng.gen_range(9_999) + 1) as i64,
                ps_supplycost: (rng.gen_range(9_900) + 100) as f64 / 100.0,
                ps_comment: format!("partsupp comment {ps_id}"),
            });
            ps_id += 1;
        }
    }

    let mut orders = Vec::with_capacity(counts.orders);
    let mut lineitem = Vec::with_capacity(counts.lineitem);
    let mut l_id = 1i64;
    for i in 1..=counts.orders {
        let orderkey = i as i64;
        let orderdate = order_base + rng.gen_range(2400) as i32;
        let custkey = rng.gen_range(counts.customer as u64) as i64 + 1;
        let mut totalprice = 0.0f64;

        for linenumber in 1..=4usize {
            let partkey = rng.gen_range(counts.part as u64) as i64 + 1;
            let suppkey = rng.gen_range(counts.supplier as u64) as i64 + 1;
            let quantity = (rng.gen_range(50) + 1) as i64;
            let discount = rng.gen_range(11) as f64 / 100.0;
            let tax = rng.gen_range(9) as f64 / 100.0;
            let extendedprice = part[(partkey - 1) as usize].p_retailprice * quantity as f64;
            let net_price = extendedprice * (1.0 - discount);
            let charge = net_price * (1.0 + tax);
            let discount_amount = extendedprice * discount;
            let shipdate = orderdate + 1 + rng.gen_range(120) as i32;
            let commitdate = orderdate + 30 + rng.gen_range(60) as i32;
            let receiptdate = shipdate + 1 + rng.gen_range(30) as i32;
            totalprice += charge;

            lineitem.push(LineItem {
                l_id,
                l_orderkey: orderkey,
                l_partkey: partkey,
                l_suppkey: suppkey,
                l_linenumber: linenumber as i64,
                l_quantity: quantity,
                l_extendedprice: extendedprice,
                l_discount: discount,
                l_tax: tax,
                l_returnflag: ["A", "N", "R"][rng.gen_range(3) as usize].to_string(),
                l_linestatus: if shipdate <= date("1998-12-01").0 {
                    "F".to_string()
                } else {
                    "O".to_string()
                },
                l_shipdate: DateDays(shipdate),
                l_commitdate: DateDays(commitdate),
                l_receiptdate: DateDays(receiptdate),
                l_shipinstruct: SHIP_INSTRUCTS[rng.gen_range(SHIP_INSTRUCTS.len() as u64) as usize]
                    .to_string(),
                l_shipmode: SHIP_MODES[rng.gen_range(SHIP_MODES.len() as u64) as usize]
                    .to_string(),
                l_net_price: net_price,
                l_charge: charge,
                l_discount_amount: discount_amount,
                l_comment: format!("lineitem {l_id}"),
            });
            l_id += 1;
        }

        orders.push(Orders {
            o_orderkey: orderkey,
            o_custkey: custkey,
            o_orderstatus: ["F", "O", "P"][rng.gen_range(3) as usize].to_string(),
            o_totalprice: totalprice,
            o_orderdate: DateDays(orderdate),
            o_orderpriority: ORDER_PRIORITIES
                [rng.gen_range(ORDER_PRIORITIES.len() as u64) as usize]
                .to_string(),
            o_clerk: format!("Clerk#{:09}", rng.gen_range(1000)),
            o_shippriority: rng.gen_range(2) as i64,
            o_comment: format!("order comment {i}"),
        });
    }

    Dataset {
        region,
        nation,
        supplier,
        customer,
        part,
        partsupp,
        orders,
        lineitem,
    }
}

pub const SCHEMA_SQL: &str = "\
CREATE TABLE region (
    r_regionkey INT PRIMARY KEY,
    r_name TEXT NOT NULL,
    r_comment TEXT
);
CREATE TABLE nation (
    n_nationkey INT PRIMARY KEY,
    n_name TEXT NOT NULL,
    n_regionkey INT NOT NULL,
    n_comment TEXT
);
CREATE TABLE supplier (
    s_suppkey INT PRIMARY KEY,
    s_name TEXT NOT NULL,
    s_address TEXT,
    s_nationkey INT NOT NULL,
    s_phone TEXT,
    s_acctbal FLOAT,
    s_comment TEXT
);
CREATE TABLE customer (
    c_custkey INT PRIMARY KEY,
    c_name TEXT NOT NULL,
    c_address TEXT,
    c_nationkey INT NOT NULL,
    c_phone TEXT,
    c_acctbal FLOAT,
    c_mktsegment TEXT NOT NULL,
    c_comment TEXT
);
CREATE TABLE part (
    p_partkey INT PRIMARY KEY,
    p_name TEXT,
    p_mfgr TEXT,
    p_brand TEXT,
    p_type TEXT,
    p_size INT,
    p_container TEXT,
    p_retailprice FLOAT,
    p_comment TEXT
);
CREATE TABLE partsupp (
    ps_id INT PRIMARY KEY,
    ps_partkey INT NOT NULL,
    ps_suppkey INT NOT NULL,
    ps_availqty INT,
    ps_supplycost FLOAT,
    ps_comment TEXT
);
CREATE TABLE orders (
    o_orderkey INT PRIMARY KEY,
    o_custkey INT NOT NULL,
    o_orderstatus TEXT,
    o_totalprice FLOAT,
    o_orderdate DATE NOT NULL,
    o_orderpriority TEXT,
    o_clerk TEXT,
    o_shippriority INT,
    o_comment TEXT
);
CREATE TABLE lineitem (
    l_id INT PRIMARY KEY,
    l_orderkey INT NOT NULL,
    l_partkey INT NOT NULL,
    l_suppkey INT NOT NULL,
    l_linenumber INT NOT NULL,
    l_quantity INT NOT NULL,
    l_extendedprice FLOAT NOT NULL,
    l_discount FLOAT NOT NULL,
    l_tax FLOAT NOT NULL,
    l_returnflag TEXT NOT NULL,
    l_linestatus TEXT NOT NULL,
    l_shipdate DATE NOT NULL,
    l_commitdate DATE NOT NULL,
    l_receiptdate DATE NOT NULL,
    l_shipinstruct TEXT,
    l_shipmode TEXT,
    l_net_price FLOAT NOT NULL,
    l_charge FLOAT NOT NULL,
    l_discount_amount FLOAT NOT NULL,
    l_comment TEXT
);
";

pub const INDEX_SQL: &str = "\
CREATE INDEX idx_nation_regionkey ON nation (n_regionkey);
CREATE INDEX idx_supplier_nationkey ON supplier (s_nationkey);
CREATE INDEX idx_customer_nationkey ON customer (c_nationkey);
CREATE INDEX idx_customer_mktsegment ON customer (c_mktsegment);
CREATE INDEX idx_part_brand ON part (p_brand);
CREATE INDEX idx_part_type ON part (p_type);
CREATE INDEX idx_partsupp_partkey ON partsupp (ps_partkey);
CREATE INDEX idx_partsupp_suppkey ON partsupp (ps_suppkey);
CREATE INDEX idx_orders_custkey ON orders (o_custkey);
CREATE INDEX idx_orders_orderdate ON orders (o_orderdate);
CREATE INDEX idx_lineitem_orderkey ON lineitem (l_orderkey);
CREATE INDEX idx_lineitem_partkey ON lineitem (l_partkey);
CREATE INDEX idx_lineitem_suppkey ON lineitem (l_suppkey);
CREATE INDEX idx_lineitem_shipdate ON lineitem (l_shipdate);
";

fn format_sql_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => format!("{v:?}"),
        Value::Bool(v) => if *v { "true" } else { "false" }.to_string(),
        Value::Text(v) => format!("'{}'", v.replace('\'', "''")),
        Value::Date(d) => format!("DATE '{}'", format_date(*d)),
        Value::Timestamp(t) => format!("TIMESTAMP '{}'", format_timestamp(*t)),
        Value::Jsonb(v) => format!("'{}'::jsonb", v.to_json_string().replace('\'', "''")),
        Value::TimestampTz(us) => format!("TIMESTAMPTZ '{}'", axion_schema::format_timestamptz(*us)),
        Value::Uuid(bytes) => format!("UUID '{}'", axion_schema::format_uuid(bytes)),
        Value::Array(items) => format!("'{}'::text[]", axion_schema::format_array(items).replace('\'', "''")),
        Value::Inet(addr) => format!("INET '{}'", axion_schema::format_inet(addr)),
        Value::Blob(bytes) => {
            let mut out = String::from("'\\x");
            for b in bytes {
                out.push_str(&format!("{b:02x}"));
            }
            out.push('\'');
            out
        }
    }
}

fn insert_rows<E: Environment, T: RowValues>(
    engine: &mut TableEngine<E>,
    table: &str,
    rows: &[T],
) -> Result<(), SchemaError> {
    for chunk in rows.chunks(INSERT_CHUNK) {
        let mut sql = format!("INSERT INTO {table} VALUES ");
        for (idx, row) in chunk.iter().enumerate() {
            if idx > 0 {
                sql.push(',');
            }
            sql.push('(');
            for (col_idx, value) in row.values().iter().enumerate() {
                if col_idx > 0 {
                    sql.push(',');
                }
                sql.push_str(&format_sql_value(value));
            }
            sql.push(')');
        }
        sql.push(';');
        engine.execute_sql(&sql)?;
    }
    Ok(())
}

/// Opens a fresh engine in `env` and loads the schema, dataset, and indexes.
pub fn open_with_dataset(
    env: &mut SimEnv,
    prefix: &str,
    data: &Dataset,
) -> Result<TableEngine<SimEnv>, SchemaError> {
    let mut engine = TableEngine::open(env, prefix)?;
    engine.execute_sql(SCHEMA_SQL)?;
    insert_rows(&mut engine, "region", &data.region)?;
    insert_rows(&mut engine, "nation", &data.nation)?;
    insert_rows(&mut engine, "supplier", &data.supplier)?;
    insert_rows(&mut engine, "customer", &data.customer)?;
    insert_rows(&mut engine, "part", &data.part)?;
    insert_rows(&mut engine, "partsupp", &data.partsupp)?;
    insert_rows(&mut engine, "orders", &data.orders)?;
    insert_rows(&mut engine, "lineitem", &data.lineitem)?;
    engine.execute_sql(INDEX_SQL)?;
    Ok(engine)
}

/// Adapted TPC-H queries using only SQL features supported by `axion-schema`.
pub const QUERIES: [(&str, &str); 6] = [
    (
        "Q1",
        "SELECT l_returnflag, l_linestatus,
                SUM(l_quantity) AS sum_qty,
                SUM(l_extendedprice) AS sum_base_price,
                SUM(l_net_price) AS sum_disc_price,
                SUM(l_charge) AS sum_charge,
                AVG(l_quantity) AS avg_qty,
                AVG(l_extendedprice) AS avg_price,
                AVG(l_discount) AS avg_disc,
                COUNT(*) AS count_order
         FROM lineitem
         WHERE l_shipdate <= DATE '1998-12-01'
         GROUP BY l_returnflag, l_linestatus
         ORDER BY l_returnflag, l_linestatus;",
    ),
    (
        "Q3",
        "SELECT l_orderkey,
                SUM(l_net_price) AS revenue,
                o_orderdate,
                o_shippriority
         FROM customer
         JOIN orders ON c_custkey = o_custkey
         JOIN lineitem ON l_orderkey = o_orderkey
         WHERE c_mktsegment = 'BUILDING'
           AND o_orderdate < DATE '1995-03-15'
           AND l_shipdate > DATE '1995-03-15'
         GROUP BY l_orderkey, o_orderdate, o_shippriority
         ORDER BY revenue DESC, o_orderdate, l_orderkey
         LIMIT 10;",
    ),
    (
        "Q5",
        "SELECT n_name, SUM(l_net_price) AS revenue
         FROM customer
         JOIN orders ON c_custkey = o_custkey
         JOIN lineitem ON l_orderkey = o_orderkey
         JOIN supplier ON l_suppkey = s_suppkey
         JOIN nation ON c_nationkey = n_nationkey AND s_nationkey = n_nationkey
         JOIN region ON n_regionkey = r_regionkey
         WHERE r_name = 'ASIA'
           AND o_orderdate >= DATE '1994-01-01'
           AND o_orderdate < DATE '1995-01-01'
         GROUP BY n_name
         ORDER BY revenue DESC, n_name;",
    ),
    (
        "Q6",
        "SELECT SUM(l_discount_amount) AS revenue
         FROM lineitem
         WHERE l_shipdate >= DATE '1994-01-01'
           AND l_shipdate < DATE '1995-01-01'
           AND l_discount BETWEEN 0.05 AND 0.07
           AND l_quantity < 24;",
    ),
    (
        "Q14",
        "SELECT SUM(l_net_price) AS promo_revenue, COUNT(*) AS promo_lines
         FROM part
         JOIN lineitem ON p_partkey = l_partkey
         WHERE l_shipdate >= DATE '1995-09-01'
           AND l_shipdate < DATE '1995-10-01'
           AND SUBSTR(p_type, 1, 5) = 'PROMO';",
    ),
    (
        "Q19",
        "SELECT SUM(l_net_price) AS revenue
         FROM part
         JOIN lineitem ON p_partkey = l_partkey
         WHERE l_shipmode IN ('AIR', 'AIR REG')
           AND l_shipinstruct = 'DELIVER IN PERSON'
           AND (
               (p_brand = 'Brand#12'
                AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
                AND l_quantity >= 1 AND l_quantity <= 11
                AND p_size BETWEEN 1 AND 5)
               OR (p_brand = 'Brand#23'
                   AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
                   AND l_quantity >= 10 AND l_quantity <= 20
                   AND p_size BETWEEN 1 AND 10)
               OR (p_brand = 'Brand#34'
                   AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
                   AND l_quantity >= 20 AND l_quantity <= 30
                   AND p_size BETWEEN 1 AND 15)
           );",
    ),
];

#[derive(Clone)]
pub struct Checksum(u64);

impl Checksum {
    pub fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= b as u64;
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.write_bytes(&value.to_le_bytes());
    }

    fn write_value(&mut self, value: &Value) {
        match value {
            Value::Null => self.write_bytes(&[0]),
            Value::Int(v) => {
                self.write_bytes(&[1]);
                self.write_u64(*v as u64);
            }
            Value::Float(v) => {
                self.write_bytes(&[2]);
                self.write_u64(v.to_bits());
            }
            Value::Bool(v) => self.write_bytes(&[3, *v as u8]),
            Value::Text(s) => {
                self.write_bytes(&[4]);
                self.write_u64(s.len() as u64);
                self.write_bytes(s.as_bytes());
            }
            Value::Blob(b) => {
                self.write_bytes(&[5]);
                self.write_u64(b.len() as u64);
                self.write_bytes(b);
            }
            Value::Date(d) => {
                self.write_bytes(&[6]);
                self.write_u64(*d as i64 as u64);
            }
            Value::Timestamp(t) => {
                self.write_bytes(&[7]);
                self.write_u64(*t as u64);
            }
            Value::Jsonb(v) => {
                let bytes = v.to_json_string();
                self.write_bytes(&[8]);
                self.write_u64(bytes.len() as u64);
                self.write_bytes(bytes.as_bytes());
            }
            Value::TimestampTz(t) => {
                self.write_bytes(&[9]);
                self.write_u64(*t as u64);
            }
            Value::Uuid(bytes) => {
                self.write_bytes(&[10]);
                self.write_bytes(bytes);
            }
            Value::Array(items) => {
                let text = axion_schema::format_array(items);
                self.write_bytes(&[11]);
                self.write_u64(text.len() as u64);
                self.write_bytes(text.as_bytes());
            }
            Value::Inet(addr) => {
                let text = axion_schema::format_inet(addr);
                self.write_bytes(&[12]);
                self.write_u64(text.len() as u64);
                self.write_bytes(text.as_bytes());
            }
        }
    }

    pub fn finish(&self) -> u64 {
        self.0
    }
}

impl Default for Checksum {
    fn default() -> Self {
        Self::new()
    }
}

pub fn rows_checksum(rows: &[Vec<Value>]) -> u64 {
    let mut h = Checksum::new();
    h.write_u64(rows.len() as u64);
    for row in rows {
        h.write_u64(row.len() as u64);
        for value in row {
            h.write_value(value);
        }
    }
    h.finish()
}

fn execute_select<E: Environment>(
    engine: &mut TableEngine<E>,
    sql: &str,
) -> Result<Vec<Vec<Value>>, String> {
    let results = engine
        .execute_sql(sql)
        .map_err(|err| format!("SQL failed: {err:?}\nSQL: {sql}"))?;
    match results.into_iter().next() {
        Some(QueryResult::Rows { rows, .. }) => Ok(rows),
        other => Err(format!("expected rows result, got {other:?}\nSQL: {sql}")),
    }
}

#[derive(Debug, Clone)]
pub struct TableStat {
    pub table: &'static str,
    pub expected_rows: usize,
    pub actual_rows: i64,
}

#[derive(Debug, Clone)]
pub struct QueryStat {
    pub name: &'static str,
    pub sql: &'static str,
    pub repeats: usize,
    pub rows: usize,
    pub checksum: u64,
    pub min_ms: f64,
    pub mean_ms: f64,
    pub total_ms: f64,
}

#[derive(Debug, Clone)]
pub struct BenchReport {
    pub scale: f64,
    pub seed: u64,
    pub repeats: usize,
    pub counts: TableCounts,
    pub dataset_checksum: u64,
    pub generate_ms: f64,
    pub setup_ms: f64,
    pub tables: Vec<TableStat>,
    pub queries: Vec<QueryStat>,
}

/// Generates the dataset, loads it, verifies row counts, and runs all queries.
pub fn run_benchmark(scale: f64, seed: u64, repeats: usize) -> Result<BenchReport, String> {
    if !scale.is_finite() || scale <= 0.0 {
        return Err(format!("scale must be a positive finite number, got {scale}"));
    }
    if repeats == 0 {
        return Err("repeats must be at least 1".to_string());
    }

    let start = Instant::now();
    let data = generate_dataset(scale, seed);
    let counts = data.counts();
    let dataset_checksum = data.checksum();
    let generate_ms = start.elapsed().as_secs_f64() * 1000.0;

    let setup_start = Instant::now();
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine =
        open_with_dataset(&mut env, "tpch_bench", &data).map_err(|err| format!("{err:?}"))?;
    let setup_ms = setup_start.elapsed().as_secs_f64() * 1000.0;

    let expected = TableCounts::for_scale(scale);
    let mut tables = Vec::new();
    for (table, expected_rows) in expected.entries() {
        let rows = execute_select(&mut engine, &format!("SELECT COUNT(*) FROM {table};"))?;
        let actual_rows = match rows.first().and_then(|row| row.first()) {
            Some(Value::Int(v)) => *v,
            other => return Err(format!("unexpected COUNT(*) result for {table}: {other:?}")),
        };
        if actual_rows != expected_rows as i64 {
            return Err(format!(
                "row count mismatch for {table}: expected {expected_rows}, got {actual_rows}"
            ));
        }
        tables.push(TableStat {
            table,
            expected_rows,
            actual_rows,
        });
    }

    let mut queries = Vec::with_capacity(QUERIES.len());
    for (name, sql) in QUERIES {
        let mut first_checksum = None;
        let mut rows_count = 0;
        let mut timings = Vec::with_capacity(repeats);
        for repeat in 0..repeats {
            let query_start = Instant::now();
            let rows = execute_select(&mut engine, sql)?;
            timings.push(query_start.elapsed().as_secs_f64() * 1000.0);
            let checksum = rows_checksum(&rows);
            if let Some(prev) = first_checksum {
                if prev != checksum {
                    return Err(format!(
                        "non-deterministic result checksum for {name} on repeat {repeat}: {prev:#x} vs {checksum:#x}"
                    ));
                }
            } else {
                first_checksum = Some(checksum);
                rows_count = rows.len();
            }
        }
        let total_ms: f64 = timings.iter().sum();
        let min_ms = timings.iter().cloned().fold(f64::INFINITY, f64::min);
        queries.push(QueryStat {
            name,
            sql,
            repeats,
            rows: rows_count,
            checksum: first_checksum.unwrap_or(0),
            min_ms,
            mean_ms: total_ms / repeats as f64,
            total_ms,
        });
    }

    Ok(BenchReport {
        scale,
        seed,
        repeats,
        counts,
        dataset_checksum,
        generate_ms,
        setup_ms,
        tables,
        queries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_counts_are_predictable_and_nonzero() {
        let c = TableCounts::for_scale(0.0002);
        assert_eq!(c.region, 5);
        assert_eq!(c.nation, 25);
        assert_eq!(c.supplier, 2);
        assert_eq!(c.customer, 30);
        assert_eq!(c.part, 40);
        assert_eq!(c.partsupp, 160);
        assert_eq!(c.orders, 300);
        assert_eq!(c.lineitem, 1200);
        assert!(TableCounts::for_scale(1e-9).lineitem >= 4);
    }
}
