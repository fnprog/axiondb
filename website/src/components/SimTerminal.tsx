import { useState } from "react";

type Field = { label: string; value: string; accent?: boolean };

const FIELDS: Field[] = [
  { label: "seed", value: "42" },
  { label: "ops", value: "100000" },
  { label: "epochs", value: "400" },
  { label: "crashes", value: "13102" },
  { label: "appended_records", value: "67812" },
  { label: "synced_records", value: "40709" },
  { label: "recovered_records", value: "731245", accent: true },
  { label: "truncated_bytes", value: "143659" },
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
    <div className="border border-ink bg-moss-dark text-paper shadow-[8px_8px_0_0_var(--color-vermilion)]">
      <div className="flex items-center justify-between gap-3 border-b border-paper/15 px-4 py-3">
        <div className="flex items-center gap-2">
          <span className="h-2.5 w-2.5 bg-vermilion" aria-hidden="true" />
          <span className="h-2.5 w-2.5 border border-paper/40" aria-hidden="true" />
          <span className="h-2.5 w-2.5 border border-paper/40" aria-hidden="true" />
        </div>
        <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-paper/55">
          WAL / crash recovery · debug run
        </span>
      </div>

      <div className="border-b border-paper/15 bg-black/15 px-4 py-3 font-mono text-[11px] leading-relaxed text-paper/80 sm:text-xs">
        <span className="select-none text-vermilion">$ </span>
        {COMMAND}
      </div>

      <div key={runKey} className="px-4 py-4 font-mono text-[11px] leading-relaxed sm:text-xs">
        <div className="term-line flex items-center gap-2 font-semibold text-gold" style={{ animationDelay: "0ms" }}>
          <span className="inline-block h-2 w-2 bg-gold" aria-hidden="true" />
          AxionDB WAL DST PASSED
        </div>
        <dl className="mt-3 grid grid-cols-1 gap-x-6 gap-y-1.5 sm:grid-cols-[auto_1fr]">
          {FIELDS.map((field, index) => (
            <div
              key={field.label}
              className="term-line contents"
              style={{ animationDelay: `${70 + index * 45}ms` }}
            >
              <dt className="text-paper/50">{field.label}:</dt>
              <dd className={`text-right tabular-nums sm:text-left ${field.accent ? "text-vermilion" : "text-paper/90"}`}>
                {field.value}
              </dd>
            </div>
          ))}
        </dl>
        <p className="term-line mt-4 border-t border-paper/15 pt-3 text-[10px] leading-relaxed text-paper/45" style={{ animationDelay: "620ms" }}>
          Counts above are deterministic for this seed and operation count; elapsed_ms is omitted
          because it varies by machine. Same seed, same failure schedule, every time.
        </p>
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-paper/15 px-4 py-3">
        <div className="flex gap-2">
          <button
            type="button"
            onClick={() => setRunKey((k) => k + 1)}
            className="border border-paper/30 px-3 py-1.5 font-mono text-[10px] uppercase tracking-[0.12em] text-paper transition-colors hover:border-paper hover:bg-paper hover:text-ink"
          >
            Replay sequence
          </button>
          <button
            type="button"
            onClick={copy}
            className="border border-paper/30 px-3 py-1.5 font-mono text-[10px] uppercase tracking-[0.12em] text-paper transition-colors hover:border-paper hover:bg-paper hover:text-ink"
          >
            {copied ? "Copied" : "Copy command"}
          </button>
        </div>
        <span className="font-mono text-[10px] uppercase tracking-[0.12em] text-paper/40">
          invariant · no ack before durability
        </span>
      </div>
    </div>
  );
}
