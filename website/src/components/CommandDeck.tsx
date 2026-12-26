import { useState } from "react";

type Tab = {
  id: string;
  label: string;
  kicker: string;
  note: string;
  code: string;
};

const TABS: Tab[] = [
  {
    id: "embedded",
    label: "Embedded Rust",
    kicker: "01 · Library",
    note: "The default build is pure std: no async runtime, no network dependency. The workspace crates are not published to crates.io yet — use a path or git dependency.",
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
    id: "server",
    label: "Server + psql",
    kicker: "02 · PGWire",
    note: "From the repository root. This loopback example is plaintext and unauthenticated; for production use the strict JSON config with TLS and auth in the deployment docs.",
    code: `# terminal 1 — start a local PGWire + SQL HTTP server
cargo run -p axion-cli -- serve \\
  --addr 127.0.0.1:5432 \\
  --data-dir ./axion_data

# terminal 2 — connect with any PostgreSQL client
psql "host=127.0.0.1 port=5432" \\
  -c "CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"

psql "host=127.0.0.1 port=5432" \\
  -c "INSERT INTO items VALUES (1, 'widget')"

psql "host=127.0.0.1 port=5432" \\
  -c "SELECT name FROM items WHERE id = 1"`,
  },
  {
    id: "sim",
    label: "Simulator",
    kicker: "03 · DST",
    note: "Replay a deterministic crash-recovery schedule: 100,000 operations, injected crashes, torn writes, corrupted tails, and I/O errors. Same seed, same counts every time.",
    code: `cargo run -p axion-cli -- sim --cycles 100000 --seed 42

# also try the 5-node Raft network simulator:
cargo run -p axion-cli -- cluster-sim --nodes 5 --ticks 2000 --seed 42`,
  },
  {
    id: "sync",
    label: "Sync notes",
    kicker: "04 · Local-first",
    note: "Runs the sync authority server with the bundled browser example: offline edits, query subscriptions, AccessLost eviction, and counter CRDT merge.",
    code: `# from the repository root
cargo run -p axion-sync-server

# then open:
# http://127.0.0.1:8787/examples/sync-notes/

# run the differential / load harnesses locally:
python3 scripts/sql_diff_sqlite.py --self-check
./target/debug/axion-loadtest --clients 2 --ops-per-client 100 --workload mixed --seed 42`,
  },
];

export default function CommandDeck() {
  const [active, setActive] = useState(TABS[0].id);
  const [copied, setCopied] = useState(false);
  const tab = TABS.find((item) => item.id === active) ?? TABS[0];

  async function copy() {
    try {
      await navigator.clipboard.writeText(tab.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      setCopied(false);
    }
  }

  return (
    <div className="border border-ink bg-paper-light ink-shadow">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-ink bg-paper-deep px-4 py-3 sm:px-5">
        <div className="flex flex-wrap gap-2" role="tablist" aria-label="Quickstart recipes">
          {TABS.map((item) => {
            const selected = item.id === active;
            return (
              <button
                key={item.id}
                role="tab"
                aria-selected={selected}
                aria-controls={`panel-${item.id}`}
                id={`tab-${item.id}`}
                type="button"
                onClick={() => {
                  setActive(item.id);
                  setCopied(false);
                }}
                className={`border px-3 py-2 font-mono text-[11px] uppercase tracking-[0.08em] transition-colors ${
                  selected
                    ? "border-ink bg-ink text-paper"
                    : "border-rule-dark bg-paper-light text-ink-soft hover:border-ink hover:text-ink"
                }`}
              >
                {item.label}
              </button>
            );
          })}
        </div>
        <span className="hidden font-mono text-[10px] uppercase tracking-[0.14em] text-ink-faint md:inline">
          {tab.kicker}
        </span>
      </div>

      <div
        id={`panel-${tab.id}`}
        role="tabpanel"
        aria-labelledby={`tab-${tab.id}`}
        className="grid gap-0 lg:grid-cols-[1.55fr_1fr]"
      >
        <div className="relative min-w-0 border-b border-ink bg-moss-dark lg:border-b-0 lg:border-r">
          <pre className="code-scroll max-h-[420px] overflow-auto p-5 font-mono text-[12px] leading-relaxed text-paper/90 sm:p-6 sm:text-[13px]">
            <code>{tab.code}</code>
          </pre>
          <button
            type="button"
            onClick={copy}
            className="absolute right-4 top-4 border border-paper/25 bg-moss-dark/90 px-2.5 py-1.5 font-mono text-[10px] uppercase tracking-[0.1em] text-paper/75 transition-colors hover:border-paper hover:text-paper"
          >
            {copied ? "Copied" : "Copy"}
          </button>
        </div>
        <div className="flex flex-col justify-between gap-6 p-5 sm:p-6">
          <div>
            <p className="font-mono text-[10px] font-semibold uppercase tracking-[0.16em] text-vermilion">
              {tab.kicker}
            </p>
            <p className="mt-3 text-sm leading-relaxed text-ink-soft">{tab.note}</p>
          </div>
          <div className="border-t border-rule pt-4">
            <p className="font-mono text-[10px] uppercase tracking-[0.12em] text-ink-faint">
              Running from the repo
            </p>
            <p className="mt-1.5 text-sm leading-relaxed text-ink-soft">
              Clone the repository first, or download the latest Linux archive from{" "}
              <a
                className="font-medium text-ink underline decoration-vermilion decoration-2 underline-offset-2 hover:text-vermilion-dark"
                href="https://github.com/fnprog/axiondb/releases"
              >
                GitHub Releases
              </a>
              .
            </p>
          </div>
        </div>
      </div>
    </div>
  );
}
