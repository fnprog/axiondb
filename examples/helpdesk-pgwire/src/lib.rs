//! Multi-tenant helpdesk configuration and schema helpers for AxionDB PGWire.

use std::collections::BTreeMap;

use axion_pgwire::{PgAuthConfig, PgRole, PgServerConfig};
use axion_schema::Value;

pub const HELP_DESK_SCHEMA: &str = "CREATE TABLE tickets (
    id INT PRIMARY KEY,
    owner TEXT NOT NULL,
    subject TEXT NOT NULL,
    status TEXT NOT NULL
);";

/// Admin sees all tickets; agents/customers are restricted to rows they own.
pub fn helpdesk_config() -> PgServerConfig {
    PgServerConfig {
        auth: Some(
            PgAuthConfig::new()
                .with_user_role("admin", "admin-pw", PgRole::Admin)
                .with_user_role("alice", "alice-pw", PgRole::ReadWrite)
                .with_user_role("bob", "bob-pw", PgRole::ReadOnly),
        ),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    }
    .with_row_policy("alice", "tickets", "owner", Value::Text("alice".into()))
    .with_row_policy("bob", "tickets", "owner", Value::Text("bob".into()))
}

pub const SEED_SQL: &str = "INSERT INTO tickets VALUES
    (1, 'alice', 'VPN access', 'open'),
    (2, 'bob', 'Billing question', 'open');";
