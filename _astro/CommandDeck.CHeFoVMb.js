import{t}from"./react.D-UTsEVe.js";import{t as e}from"./jsx-runtime.BvvAYCHB.js";var n=t(),r=e(),i=[{id:`embedded`,label:`Embedded Rust`,kicker:`01 · Library`,note:`The default build is pure std: no async runtime, no network dependency. The workspace crates are not published to crates.io yet — use a path or git dependency.`,code:`use axion::Axion;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Axion::open("./app")?;
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")?;
    db.execute_sql("INSERT INTO items VALUES (1, 'widget')")?;
    let rows = db.query("SELECT name FROM items WHERE id = 1")?;
    println!("{rows:?}");
    Ok(())
}`},{id:`server`,label:`Server + psql`,kicker:`02 · PostgreSQL wire`,note:`From the repository root. This loopback example is plaintext and unauthenticated; for production, use the strict JSON config with TLS and auth in the deployment docs.`,code:`# terminal 1 — start a local PGWire + SQL HTTP server
cargo run -p axion-cli -- serve \\
  --addr 127.0.0.1:5432 \\
  --data-dir ./axion_data

# terminal 2 — connect with any PostgreSQL client
psql "host=127.0.0.1 port=5432" \\
  -c "CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"

psql "host=127.0.0.1 port=5432" \\
  -c "INSERT INTO items VALUES (1, 'widget')"

psql "host=127.0.0.1 port=5432" \\
  -c "SELECT name FROM items WHERE id = 1"`},{id:`sim`,label:`Simulator`,kicker:`03 · Deterministic tests`,note:`Replay a deterministic crash-recovery schedule: 100,000 operations, injected crashes, torn writes, corrupted tails, and I/O errors. Same seed, same counts every time.`,code:`cargo run -p axion-cli -- sim --cycles 100000 --seed 42

# also try the 5-node Raft network simulator:
cargo run -p axion-cli -- cluster-sim --nodes 5 --ticks 2000 --seed 42`},{id:`sync`,label:`Sync notes`,kicker:`04 · Local-first`,note:`Runs the sync authority server with the bundled browser example: offline edits, query subscriptions, AccessLost eviction, and counter CRDT merge.`,code:`# from the repository root
cargo run -p axion-sync-server

# then open:
# http://127.0.0.1:8787/examples/sync-notes/

# run the differential / load harnesses locally:
python3 scripts/sql_diff_sqlite.py --self-check
./target/debug/axion-loadtest --clients 2 --ops-per-client 100 --workload mixed --seed 42`}];function a(){let[t,e]=n.useState(i[0].id),[a,o]=n.useState(!1),s=i.find(e=>e.id===t)??i[0];return r.jsxs(`div`,{className:`border border-line`,children:[r.jsxs(`div`,{className:`flex flex-wrap items-center justify-between gap-4 border-b border-line px-4 py-3 sm:px-5`,children:[r.jsx(`div`,{className:`flex flex-wrap gap-x-5 gap-y-2`,role:`tablist`,"aria-label":`Quickstart recipes`,children:i.map(n=>{let i=n.id===t;return r.jsx(`button`,{role:`tab`,"aria-selected":i,"aria-controls":`panel-${n.id}`,id:`tab-${n.id}`,type:`button`,onClick:()=>{e(n.id),o(!1)},className:`border-b pb-1 font-mono text-[11px] uppercase tracking-[0.08em] transition-colors ${i?`border-accent text-ink`:`border-transparent text-faint hover:text-muted`}`,children:n.label},n.id)})}),r.jsx(`span`,{className:`hidden font-mono text-[10px] uppercase tracking-[0.14em] text-faint md:inline`,children:s.kicker})]}),r.jsxs(`div`,{id:`panel-${s.id}`,role:`tabpanel`,"aria-labelledby":`tab-${s.id}`,className:`grid lg:grid-cols-[1.55fr_1fr]`,children:[r.jsxs(`div`,{className:`relative min-w-0 border-b border-line bg-surface lg:border-b-0 lg:border-r`,children:[r.jsx(`pre`,{className:`code-scroll max-h-[420px] overflow-auto p-5 font-mono text-[12px] leading-relaxed text-muted sm:p-6 sm:text-[13px]`,children:r.jsx(`code`,{children:s.code})}),r.jsx(`button`,{type:`button`,onClick:async function(){try{await navigator.clipboard.writeText(s.code),o(!0),window.setTimeout(()=>o(!1),1600)}catch{o(!1)}},className:`absolute right-4 top-4 font-mono text-[10px] uppercase tracking-[0.12em] text-faint transition-colors hover:text-ink`,children:a?`Copied`:`Copy`})]}),r.jsxs(`div`,{className:`flex flex-col justify-between gap-8 p-5 sm:p-6`,children:[r.jsxs(`div`,{children:[r.jsx(`p`,{className:`font-mono text-[10px] uppercase tracking-[0.14em] text-accent`,children:s.kicker}),r.jsx(`p`,{className:`mt-3 text-sm leading-relaxed text-muted`,children:s.note})]}),r.jsxs(`div`,{className:`border-t border-line pt-4`,children:[r.jsx(`p`,{className:`font-mono text-[10px] uppercase tracking-[0.12em] text-faint`,children:`Running from the repo`}),r.jsxs(`p`,{className:`mt-2 text-sm leading-relaxed text-muted`,children:[`Clone the repository first, or download the latest Linux archive from`,` `,r.jsx(`a`,{className:`text-ink underline decoration-line-strong underline-offset-4 transition-colors hover:decoration-accent`,href:`https://github.com/fnprog/axiondb/releases`,children:`GitHub Releases`}),`.`]})]})]})]})]})}export{a as default};