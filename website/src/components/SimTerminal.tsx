import { useState } from "react";

type Field = { label: string; value: string };

const FIELDS: Field[] = [
  { label: "seed", value: "42" },
  { label: "ops", value: "100000" },
  { label: "crashes", value: "13102" },
  { label: "recovered_records", value: "731245" },
  { label: "torn_writes_injected", value: "3270" },
  { label: "corrupted_tails", value: "1013" },
  { label: "io_errors_injected", value: "2543" },
];

const COMMAND = "cargo run -p axion-cli -- sim --cycles 100000 --seed 42";

export default function SimTerminal() {
  const [runKey, setRunKey] = useState(0);
  const [copied, setCopied] = useState(false);

  async function copy() {
    try {
      await navigator.clipboard.writeText(COMMAND);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      setCopied(false);
    }
  }

  return (
    <div className="border border-line bg-surface">
      <div className="flex items-center justify-between gap-3 border-b border-line px-4 py-3 font-mono text-[10px] uppercase tracking-[0.14em] text-faint">
        <span className="flex items-center gap-2">
          <span className="h-1.5 w-1.5 bg-accent" aria-hidden="true" />
          WAL / crash recovery
        </span>
        <span>debug run · seed 42</span>
      </div>

      <div className="border-b border-line px-4 py-3 font-mono text-[11px] leading-relaxed text-muted">
        <span className="select-none text-accent">$ </span>
        {COMMAND}
      </div>

      <div key={runKey} className="px-4 py-4 font-mono text-[11px] leading-relaxed">
        <div className="term-line text-ink" style={{ animationDelay: "0ms" }}>
          AxionDB WAL DST PASSED
        </div>
        <dl className="mt-3 space-y-1.5">
          {FIELDS.map((field, index) => (
            <div
              key={field.label}
              className="term-line flex items-baseline justify-between gap-4"
              style={{ animationDelay: `${60 + index * 45}ms` }}
            >
              <dt className="text-faint">{field.label}</dt>
              <dd className="tabular-nums text-muted">{field.value}</dd>
            </div>
          ))}
        </dl>
        <p
          className="term-line mt-4 border-t border-line pt-3 text-[10px] leading-relaxed text-faint"
          style={{ animationDelay: "420ms" }}
        >
          Deterministic for this seed and operation count; elapsed_ms omitted (machine-dependent).
          Same seed, same failure schedule.
        </p>
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-line px-4 py-3">
        <div className="flex gap-4 font-mono text-[10px] uppercase tracking-[0.12em]">
          <button
            type="button"
            onClick={() => setRunKey((k) => k + 1)}
            className="text-muted transition-colors hover:text-ink"
          >
            Replay sequence
          </button>
          <button
            type="button"
            onClick={copy}
            className="text-muted transition-colors hover:text-ink"
          >
            {copied ? "Copied" : "Copy command"}
          </button>
        </div>
        <span className="font-mono text-[10px] uppercase tracking-[0.12em] text-faint">
          invariant · no ack before durability
        </span>
      </div>
    </div>
  );
}
