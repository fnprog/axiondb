import { useState } from "react";

type Capability = {
  id: string;
  label: string;
  description: string;
  hint?: string;
};

const CAPABILITIES: Capability[] = [
  {
    id: "search",
    label: "search",
    description: "BM25 full-text, vector similarity, and hybrid SQL queries.",
  },
  {
    id: "sync",
    label: "sync",
    description: "Offline-first writes, live subscriptions, and conflict merge.",
    hint: "starts when --sync-addr is set",
  },
  {
    id: "graph",
    label: "graph",
    description: "Property graph traversal and SQL/PGQ over your existing data.",
  },
  {
    id: "hybrid",
    label: "hybrid",
    description: "Automatic row, columnar, and cold lakehouse query routing.",
  },
  {
    id: "analytics",
    label: "analytics",
    description: "Read-only JSON and Apache Arrow IPC endpoint.",
    hint: "starts when --analytics-addr is set",
  },
  {
    id: "ha",
    label: "ha",
    description: "Synchronous quorum replication and automatic failover.",
    hint: "configured via --ha-* flags or JSON config",
  },
  {
    id: "cluster",
    label: "cluster",
    description: "Sharded SQL routing and online resharding across nodes.",
    hint: "uses dedicated cluster_* listener options",
  },
];

export default function ProfileComposer() {
  const [selected, setSelected] = useState<string[]>(["search", "sync"]);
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
    <div className="grid border border-line bg-surface lg:grid-cols-[1.25fr_1fr]">
      <div className="border-b border-line p-6 sm:p-8 lg:border-b-0 lg:border-r">
        <div className="flex flex-wrap items-baseline justify-between gap-4">
          <h3 className="font-display text-xl font-medium tracking-[-0.03em] text-ink sm:text-2xl">
            Compose your binary profile
          </h3>
          <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-accent">
            Base: server
          </span>
        </div>
        <p className="mt-3 max-w-xl text-sm leading-relaxed text-muted">
          Enable only what your product needs right now. Keep the binary lean on day one, then flip
          on more capabilities as requirements arrive.
        </p>

        <div className="mt-6 grid gap-px border border-line bg-line sm:grid-cols-2" role="group" aria-label="Optional capabilities">
          {CAPABILITIES.map((cap) => {
            const on = selected.includes(cap.id);
            return (
              <button
                key={cap.id}
                type="button"
                aria-pressed={on}
                onClick={() => toggle(cap.id)}
                className={`p-4 text-left transition-colors ${
                  on ? "bg-card" : "bg-bg hover:bg-card"
                }`}
              >
                <span className="flex items-center justify-between gap-2 font-mono text-[12px] text-ink">
                  <span className="flex items-center gap-2">
                    <span className={on ? "text-accent" : "text-faint"}>{on ? "■" : "□"}</span>
                    {cap.label}
                  </span>
                  <span className={`text-[10px] uppercase tracking-[0.1em] ${on ? "text-accent" : "text-faint"}`}>
                    {on ? "on" : "off"}
                  </span>
                </span>
                <span className="mt-2 block text-xs leading-relaxed text-muted">
                  {cap.description}
                </span>
              </button>
            );
          })}
        </div>
      </div>

      <div className="flex flex-col justify-between bg-bg p-6 sm:p-8">
        <div>
          <div className="flex items-center justify-between gap-3">
            <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-faint">
              Launch command
            </span>
            <button
              type="button"
              onClick={copy}
              className="border border-line px-3 py-1 font-mono text-[10px] uppercase tracking-[0.12em] text-muted transition-colors hover:border-line-strong hover:text-ink"
            >
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
          <pre className="code-scroll mt-4 overflow-x-auto border border-line bg-surface p-5 font-mono text-[12.5px] leading-relaxed text-ink">
            <code>{command}</code>
          </pre>

          <div className="mt-5 space-y-2">
            {activeHints.length > 0 ? (
              activeHints.map((hint) => (
                <p key={hint} className="flex gap-2 font-mono text-[11px] leading-relaxed text-muted">
                  <span className="text-accent" aria-hidden="true">→</span>
                  {hint}
                </p>
              ))
            ) : (
              <p className="font-mono text-[11px] leading-relaxed text-muted">
                Serves Postgres Wire v3 and SQL-over-HTTP over one embedded engine.
              </p>
            )}
          </div>
        </div>

        <p className="mt-8 border-t border-line pt-4 font-mono text-[11px] leading-relaxed text-faint">
          Same data directory across every profile — no export or schema rewrite.
        </p>
      </div>
    </div>
  );
}
