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
    description: "Full-text, vector and hybrid search in the same SQL database.",
  },
  {
    id: "sync",
    label: "sync",
    description: "Offline-first sync for apps that need to work without a network.",
    hint: "starts when --sync-addr is set",
  },
  {
    id: "graph",
    label: "graph",
    description: "Store relationships and ask graph questions without another system.",
  },
  {
    id: "hybrid",
    label: "hybrid",
    description: "Route eligible queries across row, columnar and cold storage automatically.",
    experimental: true,
  },
  {
    id: "analytics",
    label: "analytics",
    description: "A read-only JSON and Arrow endpoint over the same data.",
    hint: "starts when --analytics-addr is set",
    experimental: true,
  },
  {
    id: "ha",
    label: "ha",
    description: "Synchronous replication and failover for when uptime matters.",
    hint: "requires complete --ha-* config",
  },
  {
    id: "cluster",
    label: "cluster",
    description: "Sharded SQL serving across local disk shards.",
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
    <div className="grid border border-line lg:grid-cols-[1.2fr_1fr]">
      <div className="border-b border-line p-5 sm:p-6 lg:border-b-0 lg:border-r">
        <div className="flex items-baseline justify-between gap-4">
          <h3 className="font-display text-xl font-medium tracking-[-0.03em] text-ink">
            Build the database you need
          </h3>
          <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-faint">
            start with server
          </span>
        </div>
        <p className="mt-3 max-w-xl text-sm leading-relaxed text-muted">
          AxionDB is one binary with optional capabilities. Turn on only what the process should
          expose; leave the rest out. Asking for something that was not compiled in fails before
          the listener opens.
        </p>

        <div className="mt-6 flex flex-wrap items-center gap-2 font-mono text-[11px] text-muted">
          <span className="border border-line px-2.5 py-1 text-ink">server</span>
          <span className="text-faint">base · auto-includes embedded, sql-http</span>
        </div>

        <div className="mt-5 grid gap-px border border-line bg-line sm:grid-cols-2" role="group" aria-label="Optional capabilities">
          {CAPABILITIES.map((cap) => {
            const on = selected.includes(cap.id);
            return (
              <button
                key={cap.id}
                type="button"
                aria-pressed={on}
                onClick={() => toggle(cap.id)}
                className={`p-3 text-left transition-colors ${
                  on ? "bg-bg" : "bg-surface hover:bg-bg"
                }`}
              >
                <span className="flex items-center justify-between gap-2">
                  <span className="font-mono text-[11px] text-ink">
                    <span className={on ? "text-accent" : "text-faint"}>{on ? "■" : "□"}</span>{" "}
                    {cap.label}
                  </span>
                  {cap.experimental ? (
                    <span className="font-mono text-[9px] uppercase tracking-[0.12em] text-faint">
                      exp
                    </span>
                  ) : null}
                </span>
                <span className="mt-1.5 block text-xs leading-relaxed text-muted">
                  {cap.description}
                </span>
              </button>
            );
          })}
        </div>
      </div>

      <div className="flex flex-col justify-between bg-surface p-5 sm:p-6">
        <div>
          <div className="flex items-center justify-between gap-3">
            <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-faint">
              Generated command
            </span>
            <button
              type="button"
              onClick={copy}
              className="font-mono text-[10px] uppercase tracking-[0.12em] text-muted transition-colors hover:text-ink"
            >
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
          <pre className="code-scroll mt-3 overflow-x-auto border border-line bg-bg p-4 font-mono text-[12px] leading-relaxed text-muted">
            <code>{command}</code>
          </pre>

          <div className="mt-4 space-y-2">
            {activeHints.length > 0 ? (
              activeHints.map((hint) => (
                <p key={hint} className="flex gap-2 font-mono text-[10px] leading-relaxed text-faint">
                  <span className="text-accent" aria-hidden="true">
                    →
                  </span>
                  {hint}
                </p>
              ))
            ) : (
              <p className="font-mono text-[10px] leading-relaxed text-faint">
                Base server profile: Postgres wire + SQL HTTP over one shared engine.
              </p>
            )}
          </div>
        </div>

        <p className="mt-8 border-t border-line pt-4 text-xs leading-relaxed text-faint">
          Capabilities are surface gates, not promises. Some are marked experimental and still
          carry documented limits — check the docs before putting real data behind them.
        </p>
      </div>
    </div>
  );
}
