mod common;

use std::thread;
use std::time::Duration;

use axion_ha::HaRole;
use common::*;

#[test]
fn concurrent_transactions_replicate_identically_across_cluster() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a = Node::start(StartOpts::new(
        "a",
        temp_dir("conc_a"),
        a_addr.clone(),
        peers.clone(),
        HaRole::Primary {
            promote: false,
            force_promote: false,
        },
    ));
    let mut ob = StartOpts::new("b", temp_dir("conc_b"), b_addr, peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", temp_dir("conc_c"), c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE ledger (id INT PRIMARY KEY, worker INT NOT NULL, note TEXT NOT NULL);");

    let mut handles = Vec::new();
    let pg_addr = a.pg_addr;
    for worker in 0..4 {
        handles.push(thread::spawn(move || {
            for j in 0..8 {
                let id = worker * 100 + j;
                let mut client = axion_pgwire::PgClient::connect(
                    std::net::TcpStream::connect(pg_addr).unwrap(),
                    "postgres",
                    "axiondb",
                    false,
                )
                .unwrap();
                for sql in [
                    "BEGIN;".to_string(),
                    format!("INSERT INTO ledger VALUES ({id}, {worker}, 'w{worker}-{j}');"),
                    format!(
                        "INSERT INTO ledger VALUES ({}, {worker}, 'second-{worker}-{j}');",
                        id + 50
                    ),
                ] {
                    let out = client.query(&sql).unwrap();
                    assert!(out.error.is_none(), "{sql}: {:?}", out.error);
                }
                let commit = client.query("COMMIT;").unwrap();
                assert!(commit.error.is_none(), "{:?}", commit.error);
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let out = a.expect_ok("SELECT COUNT(*) AS n FROM ledger;");
    assert_eq!(row_text(&out, 0, 0), "64");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(10), "standbys converge on concurrent writes", || {
        b.latest_lsn() == lsn && c.latest_lsn() == lsn
    });
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(c.checksum(), a.checksum());
    let out_b = b.expect_ok("SELECT COUNT(*) AS n FROM ledger;");
    assert_eq!(row_text(&out_b, 0, 0), "64");
    let out_c = c.expect_ok("SELECT COUNT(*) AS n FROM ledger;");
    assert_eq!(row_text(&out_c, 0, 0), "64");
    assert_eq!(b.status().last_index, a.status().last_index);
    assert_eq!(c.status().last_index, a.status().last_index);
}
