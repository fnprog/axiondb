import { useState } from "react";

type Capability = {
  id: string;
  label: string;
  description: string;
  hint?: string;
  experimental?: boolean;
};

const CAPABILITIES: Capability[] = [
  {
    id: "search",
    label: "search",
    description: "BM25, vector/HNSW, hybrid fusion, and SQL SEARCH.",
  },
  {
    id: "sync",
    label: "sync",
    description: "Local-first sync authority, HTTP/WS/SSE, SQL mirror.",
    hint: "starts when --sync-addr is set",
  },
  {
    id: "graph",
    label: "graph",
    description: "Property graph, CSR algorithms, bounded SQL/PGQ.",
  },
  {
    id: "hybrid",
    label: "hybrid",
    description: "Route eligible SELECTs across row, columnar, and cold tiers.",
    experimental: true,
  },
  {
    id: "analytics",
    label: "analytics",
    description: "Read-only JSON/Arrow analytics listener + lakehouse hooks.",
    hint: "starts when --analytics-addr is set",
    experimental: true,
  },
  {
    id: "ha",
    label: "ha",
    description: "Synchronous majority WAL replication and failover.",
    hint: "requires complete --ha-* config",
  },
  {
    id: "cluster",
    label: "cluster",
    description: "Sharded SQL HTTP frontend over local disk shards.",
    hint: "requires cluster_* options; dedicated frontend",
    experimental: true,
  },
];

export default function ProfileComposer() {
  const [selected, setSelected] = useState<string[]>(["search"]);
  const [copied, setCopied] = useState(false);

  const ordered = ["server", ...CAPABILITIES.map((c) => c.id).filter((id) => selected.includes(id))];
  const profile = ordered.join(",");
  const command = `cargo run -p axion-cli -- serve --profile ${profile}`;
  const activeHints = CAPABILITIES.filter((c) => selected.includes(c.id) && c.hint).map(
    (c) => `${c.label}: ${c.hint}`
  );

  function toggle(id: string) {
    setSelected((current) =>
      current.includes(id) ? current.filter((item) => item !== id) : [...current, id]
    );
    setCopied(false);
  }

  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      setCopied(false);
    }
  }

  return (
    <div className="grid gap-0 border border-ink bg-paper-light ink-shadow lg:grid-cols-[1.2fr_1fr]">
      <div className="border-b border-ink p-5 sm:p-6 lg:border-b-0 lg:border-r">
        <div className="flex items-baseline justify-between gap-4">
          <h3 className="font-display text-2xl font-bold tracking-tight">Compose a profile</h3>
          <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-ink-faint">
            compile-time gates
          </span>
        </div>
        <p className="mt-2 max-w-xl text-sm leading-relaxed text-ink-soft">
          Capabilities are compiled into the binary and declared per process. Requesting an
          uncompiled or unknown capability fails closed before binding.
        </p>

        <div className="mt-5 flex flex-wrap items-center gap-2">
          <span className="inline-flex items-center gap-2 border border-ink bg-ink px-3 py-2 font-mono text-[11px] text-paper">
            server <span className="text-paper/45">base</span>
          </span>
          <span className="font-mono text-[11px] text-ink-faint">auto: embedded, sql-http</span>
        </div>

        <div className="mt-5 grid gap-2 sm:grid-cols-2" role="group" aria-label="Optional capabilities">
          {CAPABILITIES.map((cap) => {
            const on = selected.includes(cap.id);
            return (
              <button
                key={cap.id}
                type="button"
                aria-pressed={on}
                onClick={() => toggle(cap.id)}
                className={`group border p-3 text-left transition-colors ${
                  on
                    ? "border-ink bg-paper shadow-[3px_3px_0_0_var(--color-ink)]"
                    : "border-rule-dark bg-paper-light hover:border-ink"
                }`}
              >
                <span className="flex items-center justify-between gap-2">
                  <span className="font-mono text-[12px] font-semibold text-ink">
                    {on ? "■" : "□"} {cap.label}
                  </span>
                  {cap.experimental ? (
                    <span className="font-mono text-[9px] uppercase tracking-[0.12em] text-vermilion-dark">
                      exp
                    </span>
                  ) : null}
                </span>
                <span className="mt-1.5 block text-xs leading-relaxed text-ink-soft">
                  {cap.description}
                </span>
              </button>
            );
          })}
        </div>
      </div>

      <div className="flex flex-col justify-between bg-moss-dark p-5 text-paper sm:p-6">
        <div>
          <div className="flex items-center justify-between gap-3">
            <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-gold">
              Generated command
            </span>
            <button
              type="button"
              onClick={copy}
              className="border border-paper/25 px-2.5 py-1.5 font-mono text-[10px] uppercase tracking-[0.1em] text-paper/75 transition-colors hover:border-paper hover:text-paper"
            >
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
          <pre className="code-scroll mt-3 overflow-x-auto border border-paper/15 bg-black/20 p-4 font-mono text-[12px] leading-relaxed text-paper/90">
            <code>{command}</code>
          </pre>

          <div className="mt-4 space-y-2">
            {activeHints.length > 0 ? (
              activeHints.map((hint) => (
                <p key={hint} className="flex gap-2 font-mono text-[10px] leading-relaxed text-paper/60">
                  <span className="text-vermilion" aria-hidden="true">
                    →
                  </span>
                  {hint}
                </p>
              ))
            ) : (
              <p className="font-mono text-[10px] leading-relaxed text-paper/50">
                Base server profile: PGWire + SQL HTTP over one shared engine.
              </p>
            )}
          </div>
        </div>

        <p className="mt-6 border-t border-paper/15 pt-4 text-xs leading-relaxed text-paper/55">
          Profiles are declarative surface gates, not benchmarks. Some capabilities are marked
          experimental and still carry documented limits — check the docs before production use.
        </p>
      </div>
    </div>
  );
}
