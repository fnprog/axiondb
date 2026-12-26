import { useEffect, useRef, useState } from "react";

type Bench = {
  label: string;
  axion: string;
  sqlite: string;
  axionPct: number;
  speedup: string;
};

const BENCHMARKS: Bench[] = [
  { label: "Single-row INSERT", axion: "2.38 µs", sqlite: "25.55 µs", axionPct: 9.3, speedup: "10.7× faster" },
  { label: "COUNT(*)", axion: "0.86 µs", sqlite: "6.71 µs", axionPct: 12.8, speedup: "7.8× faster" },
  { label: "Mixed Read / Write", axion: "3.35 µs", sqlite: "15.52 µs", axionPct: 21.6, speedup: "4.6× faster" },
  { label: "GROUP BY Aggregate", axion: "1.04 ms", sqlite: "2.00 ms", axionPct: 52.3, speedup: "1.9× faster" },
];

export default function BenchmarkBars() {
  const ref = useRef<HTMLDivElement>(null);
  const [shown, setShown] = useState(false);

  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    if (
      window.matchMedia("(prefers-reduced-motion: reduce)").matches ||
      !("IntersectionObserver" in window)
    ) {
      setShown(true);
      return;
    }
    const io = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          setShown(true);
          io.disconnect();
        }
      },
      { threshold: 0.25 }
    );
    io.observe(el);
    return () => io.disconnect();
  }, []);

  return (
    <div ref={ref} className="border border-line bg-surface p-6 sm:p-10">
      <div className="flex flex-wrap items-center justify-between gap-4 border-b border-line pb-5">
        <div className="flex items-center gap-6 font-mono text-[11px] uppercase tracking-[0.12em]">
          <span className="flex items-center gap-2 text-ink">
            <span className="inline-block h-2.5 w-2.5 bg-accent" aria-hidden="true" />
            AxionDB
          </span>
          <span className="flex items-center gap-2 text-muted">
            <span className="inline-block h-2.5 w-2.5 bg-[#3e423d]" aria-hidden="true" />
            SQLite prepared
          </span>
        </div>
        <span className="font-mono text-[10px] uppercase tracking-[0.14em] text-faint">
          p50 latency · lower is faster
        </span>
      </div>

      <div className="mt-8 space-y-8">
        {BENCHMARKS.map((row) => (
          <div key={row.label}>
            <div className="mb-3 flex flex-wrap items-baseline justify-between gap-2">
              <span className="text-[15px] font-medium text-ink">{row.label}</span>
              <span className="font-mono text-sm font-semibold text-accent">{row.speedup}</span>
            </div>

            <div className="space-y-2">
              <div className="flex items-center gap-4">
                <div className="h-5 flex-1 bg-bg">
                  <div
                    className="h-full bg-accent transition-all duration-700 ease-out"
                    style={{ width: shown ? `${row.axionPct}%` : "0%" }}
                  />
                </div>
                <span className="w-20 text-right font-mono text-[12px] font-semibold tabular-nums text-ink">
                  {row.axion}
                </span>
              </div>

              <div className="flex items-center gap-4">
                <div className="h-4 flex-1 bg-bg">
                  <div
                    className="h-full bg-[#3e423d] transition-all duration-700 ease-out"
                    style={{ width: shown ? "100%" : "0%" }}
                  />
                </div>
                <span className="w-20 text-right font-mono text-[12px] tabular-nums text-muted">
                  {row.sqlite}
                </span>
              </div>
            </div>
          </div>
        ))}
      </div>

      <div className="mt-9 flex flex-wrap items-center justify-between gap-3 border-t border-line pt-5 font-mono text-[11px] text-faint">
        <span>In-process release build · 10,000 rows · verified identical checksums</span>
        <a
          href="https://github.com/fnprog/axiondb/blob/main/docs/benchmarks-and-status.md"
          className="text-muted underline decoration-line-strong underline-offset-4 transition-colors hover:text-ink hover:decoration-accent"
        >
          Methodology &amp; full matrix ↗
        </a>
      </div>
    </div>
  );
}
