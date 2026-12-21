# Helpdesk PGWire Example

Multi-tenant helpdesk over AxionDB's PostgreSQL wire server:
- SCRAM-SHA-256 authenticated admin/agent/read-only roles
- per-user row-level security policies on `tickets.owner`
- simple and extended query protocol with bound parameters
- structured audit log of successful and denied statements

Run tests: `cargo test -p helpdesk-pgwire`
Run demo: `cargo run -p helpdesk-pgwire`
