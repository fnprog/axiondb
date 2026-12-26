import { useState } from "react";

type LegacyRow = {
  name: string;
  role: string;
  pain: string;
  widthPct: number;
  color: string;
};

const LEGACY_STACK: LegacyRow[] = [
  { name: "SQLite", role: "Embedded", pain: "Hits a wall when you need a network", widthPct: 54, color: "#939690" },
  { name: "Postgres", role: "Primary OLTP", pain: "Full rewrite + migration from local", widthPct: 84, color: "#7c9eff" },
  { name: "Elasticsearch", role: "Full-text search", pain: "Stale async index & dual-writes", widthPct: 72, color: "#e5a648" },
  { name: "Pinecone", role: "Vector index", pain: "Another vendor, key & monthly bill", widthPct: 60, color: "#b688ff" },
  { name: "Neo4j", role: "Relationships", pain: "Second schema & query language", widthPct: 66, color: "#3dd68c" },
  { name: "Snowflake", role: "Analytics", pain: "Brittle nightly ETL pipelines", widthPct: 92, color: "#df6a45" },
];

const UNIFIED_LAYERS = [
  { label: "SQL & PGWire", detail: "Drop-in Postgres clients & local embedded library" },
  { label: "Search & Vectors", detail: "BM25 + HNSW hybrid ranking right beside your rows" },
  { label: "Offline-First Sync", detail: "Local writes, subscriptions, conflict merge & E2EE" },
  { label: "Graph & Analytics", detail: "SQL/PGQ traversals & columnar cold tiering" },
];

export default function StackCompare() {
  const [mode, setMode] = useState<"before" | "after">("before");

  return (
    <div className="border border-line bg-surface">
      {/* Control bar */}
      <div className="flex flex-wrap items-center justify-between gap-4 border-b border-line px-5 py-4 sm:px-7">
        <div
          className="inline-flex border border-line-strong bg-bg p-1"
          role="tablist"
          aria-label="Compare stack architecture"
        >
          <button
            type="button"
            role="tab"
            aria-selected={mode === "before"}
            onClick={() => setMode("before")}
            className={`px-4 py-2 font-mono text-[11px] uppercase tracking-[0.12em] transition-colors ${
              mode === "before"
                ? "bg-ink text-bg font-semibold"
                : "text-muted hover:text-ink"
            }`}
          >
            Before · 6 databases
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={mode === "after"}
            onClick={() => setMode("after")}
            className={`px-4 py-2 font-mono text-[11px] uppercase tracking-[0.12em] transition-colors ${
              mode === "after"
                ? "bg-accent text-ink font-semibold"
                : "text-muted hover:text-ink"
            }`}
          >
            After · AxionDB
          </button>
        </div>

        <p className="font-mono text-[11px] uppercase tracking-[0.12em] text-faint">
          {mode === "before"
            ? "6 engines · 5 sync pipelines · constant drift"
            : "1 binary · 1 data directory · zero dual-writes"}
        </p>
      </div>

      {/* Stage */}
      <div className="p-6 sm:p-10">
        {mode === "before" ? (
          <div className="space-y-4">
            {LEGACY_STACK.map((row) => (
              <div
                key={row.name}
                className="grid items-center gap-3 md:grid-cols-[170px_1fr_280px] md:gap-6"
              >
                <div className="flex items-baseline justify-between gap-2 md:block">
                  <div className="text-[15px] font-medium text-ink">{row.name}</div>
                  <div className="font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                    {row.role}
                  </div>
                </div>
                <div className="h-7 w-full bg-bg">
                  <div
                    className="h-full transition-all duration-700 ease-out"
                    style={{
                      width: `${row.widthPct}%`,
                      backgroundColor: row.color,
                      opacity: 0.9,
                    }}
                  />
                </div>
                <p className="font-mono text-[11px] text-muted">{row.pain}</p>
              </div>
            ))}

            <div className="mt-8 grid grid-cols-2 gap-6 border-t border-line pt-7 sm:grid-cols-4">
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ink">6</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Systems to run
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ink">5×</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Sync pipelines
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ink">4×</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Cloud invoices
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-accent">∞</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Drift bugs
                </div>
              </div>
            </div>
          </div>
        ) : (
          <div className="space-y-8">
            <div className="border border-accent/60 bg-bg p-6 sm:p-8">
              <div className="flex flex-wrap items-baseline justify-between gap-4">
                <div>
                  <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-accent">
                    Unified process
                  </span>
                  <h3 className="mt-2 text-2xl font-medium tracking-[-0.035em] text-ink sm:text-3xl">
                    AxionDB
                  </h3>
                </div>
                <code className="border border-line bg-surface px-3 py-1.5 font-mono text-[12px] text-ink">
                  axion serve --profile server,search,sync,hybrid
                </code>
              </div>

              <div className="mt-7 h-9 w-full bg-accent transition-all duration-700" />

              <div className="mt-7 grid gap-5 sm:grid-cols-2 lg:grid-cols-4">
                {UNIFIED_LAYERS.map((layer) => (
                  <div key={layer.label} className="border-t border-line pt-4">
                    <div className="text-sm font-medium text-ink">{layer.label}</div>
                    <p className="mt-1.5 text-xs leading-relaxed text-muted">{layer.detail}</p>
                  </div>
                ))}
              </div>
            </div>

            <div className="grid grid-cols-2 gap-6 border-t border-line pt-7 sm:grid-cols-4">
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ink">1</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Binary to ship
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ok">0</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Sync pipelines
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-ink">1</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  Source of truth
                </div>
              </div>
              <div>
                <div className="text-3xl font-medium tracking-[-0.04em] text-accent">SQL</div>
                <div className="mt-1 font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
                  One query language
                </div>
              </div>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
