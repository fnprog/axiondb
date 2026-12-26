import { useState } from "react";

type Recipe = {
  id: string;
  label: string;
  heading: string;
  fixes: string;
  filename: string;
  code: string;
};

const RECIPES: Recipe[] = [
  {
    id: "embedded",
    label: "Embedded",
    heading: "Ship a full SQL database inside your app",
    fixes:
      "Stop provisioning a server just to prototype or deploy desktop, edge, and CLI apps. Open a local directory and get real SQL, transactions, and secondary indexes immediately.",
    filename: "main.rs",
    code: `use axion::Axion;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Axion::open("./app")?;
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")?;
    db.execute_sql("INSERT INTO items VALUES (1, 'widget')")?;
    let rows = db.query("SELECT name FROM items WHERE id = 1")?;
    println!("{rows:?}");
    Ok(())
}`,
  },
  {
    id: "pgwire",
    label: "Postgres wire",
    heading: "Use psql and the drivers you already know",
    fixes:
      "Skip the migration when your local app needs concurrent network access. Start the same data directory behind Postgres Wire v3 and connect from psql, ORMs, or HTTP.",
    filename: "terminal",
    code: `# serve the same data over Postgres Wire v3 + HTTP
cargo run -p axion-cli -- serve \\
  --addr 127.0.0.1:5432 \\
  --data-dir ./axion_data

# connect with standard psql or any pg driver
psql "host=127.0.0.1 port=5432" \\
  -c "SELECT id, name FROM items ORDER BY id;"`,
  },
  {
    id: "search",
    label: "Search & vectors",
    heading: "Full-text and vector search next to your rows",
    fixes:
      "Eliminate the fragile pipeline keeping Elasticsearch or a vector SaaS in sync with your primary database. Query BM25 keywords, semantic vectors, and SQL filters together.",
    filename: "search.sql",
    code: `CREATE TABLE docs (
  id INT PRIMARY KEY,
  title TEXT NOT NULL,
  body TEXT NOT NULL
);

CREATE SEARCH INDEX docs_idx ON docs (title, body);

-- lexical + filter query straight from SQL
SEARCH docs USING docs_idx
  QUERY 'zero rewrite database'
  LIMIT 10;`,
  },
  {
    id: "sync",
    label: "Offline sync",
    heading: "Instant local writes that sync when back online",
    fixes:
      "Stop writing fragile retry queues and custom conflict resolvers. AxionDB ships query subscriptions, offline pending commits, E2EE helpers, and a TypeScript browser client.",
    filename: "sync.sh",
    code: `# start the sync authority (HTTP, WebSocket & SSE)
cargo run -p axion-sync-server

# includes a working offline-first notes demo:
# http://127.0.0.1:8787/examples/sync-notes/

# enable sync right alongside PGWire on one server:
axion serve --profile server,sync \\
  --sync-addr 127.0.0.1:8787 \\
  --sync-data-dir ./axion_data/sync`,
  },
  {
    id: "analytics",
    label: "Analytics",
    heading: "Fast aggregates without nightly ETL",
    fixes:
      "Keep transactional writes hot while warm columnar projections and cold lakehouse tiers accelerate analytical queries. Keep writing normal SQL — the engine routes reads automatically.",
    filename: "analytics.sql",
    code: `-- normal SQL routed across row, columnar & cold tiers
SELECT region, COUNT(*) AS orders, SUM(total) AS revenue
FROM orders
WHERE created_at >= '2026-01-01'
GROUP BY region
ORDER BY revenue DESC;

-- or fetch Arrow IPC directly over HTTP
curl -X POST http://127.0.0.1:8080/query-arrow \\
  -d '{"sql": "SELECT region, SUM(total) FROM orders GROUP BY region"}'`,
  },
];

export default function CodeShowcase() {
  const [active, setActive] = useState(RECIPES[0].id);
  const [copied, setCopied] = useState(false);
  const recipe = RECIPES.find((r) => r.id === active) ?? RECIPES[0];

  async function copy() {
    try {
      await navigator.clipboard.writeText(recipe.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      setCopied(false);
    }
  }

  return (
    <div className="border border-line bg-surface">
      {/* Tabs */}
      <div className="flex flex-wrap items-center justify-between gap-4 border-b border-line px-4 py-3 sm:px-6">
        <div
          className="flex flex-wrap gap-x-6 gap-y-2"
          role="tablist"
          aria-label="AxionDB code examples"
        >
          {RECIPES.map((item) => {
            const selected = item.id === active;
            return (
              <button
                key={item.id}
                role="tab"
                type="button"
                aria-selected={selected}
                aria-controls={`code-panel-${item.id}`}
                id={`code-tab-${item.id}`}
                onClick={() => {
                  setActive(item.id);
                  setCopied(false);
                }}
                className={`border-b-2 pb-1.5 font-mono text-[11px] uppercase tracking-[0.1em] transition-colors ${
                  selected
                    ? "border-accent text-ink"
                    : "border-transparent text-faint hover:text-muted"
                }`}
              >
                {item.label}
              </button>
            );
          })}
        </div>

        <span className="hidden font-mono text-[10px] uppercase tracking-[0.14em] text-faint sm:inline">
          {recipe.filename}
        </span>
      </div>

      {/* Content */}
      <div
        id={`code-panel-${recipe.id}`}
        role="tabpanel"
        aria-labelledby={`code-tab-${recipe.id}`}
        className="grid lg:grid-cols-[1.55fr_1fr]"
      >
        <div className="relative min-w-0 border-b border-line bg-bg lg:border-b-0 lg:border-r">
          <pre className="code-scroll overflow-x-auto p-6 font-mono text-[12.5px] leading-[1.7] text-ink/90 sm:p-7 sm:text-[13.5px]">
            <code>{recipe.code}</code>
          </pre>
          <button
            type="button"
            onClick={copy}
            className="absolute right-4 top-4 border border-line bg-surface px-3 py-1 font-mono text-[10px] uppercase tracking-[0.12em] text-muted transition-colors hover:border-line-strong hover:text-ink"
          >
            {copied ? "Copied" : "Copy"}
          </button>
        </div>

        <div className="flex flex-col justify-between gap-8 p-6 sm:p-8">
          <div>
            <p className="font-mono text-[10px] uppercase tracking-[0.14em] text-accent">
              What this fixes
            </p>
            <h3 className="mt-3 text-xl font-medium leading-snug tracking-[-0.025em] text-ink sm:text-2xl">
              {recipe.heading}
            </h3>
            <p className="mt-4 text-sm leading-relaxed text-muted">
              {recipe.fixes}
            </p>
          </div>
          <div className="border-t border-line pt-4">
            <p className="font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
              Same data directory · Same SQL engine
            </p>
          </div>
        </div>
      </div>
    </div>
  );
}
