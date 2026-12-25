use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use axion_pgwire::ldap::encode_filter;
use axion_pgwire::{ApiKeySpec, ApiKeyStore, JwtConfig, PgRole};

fn temp_file(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_bughunt2_auth_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("keys.json")
}

fn next_rand(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn ldap_filter_encoder_fuzz_and_malformed_edges() {
    for bad in [
        "",
        "(",
        ")",
        "()",
        "(&)",
        "(|)",
        "(!)",
        "(=b)",
        "(a\\2)",
        "(a=\\zz)",
        "(!(a=b)(c=d))",
        "(a=b)(c=d)",
        "(a=(b))",
        " (a=b) trailing",
        "(a b=c)",
        "(a=b",
    ] {
        assert!(encode_filter(bad).is_err(), "accepted malformed filter {bad:?}");
    }
    assert!(encode_filter("(cn=*)").is_ok());
    assert!(encode_filter("(cn=al\\2ace)").is_ok());
    assert!(encode_filter("(&(uid=a)(|(cn=b*)(mail=*@x.org))(!(disabled=TRUE)))").is_ok());
    // Careful with Rust string escaping above: the \2a is raw? use raw strings below.
    assert!(encode_filter(r"(cn=al\2ace)").is_ok());
    assert!(encode_filter(r"(cn=al\2ace)").unwrap().len() < 100);

    let alphabet: Vec<char> =
        "()&|!=~<>\\*abcXYZ0123 \t\r\n\0éλ😀-_.".chars().collect();
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    for _ in 0..1500 {
        let len = (next_rand(&mut state) % 64) as usize;
        let mut input = String::new();
        for _ in 0..len {
            let idx = (next_rand(&mut state) as usize) % alphabet.len();
            input.push(alphabet[idx]);
        }
        if let Ok(encoded) = encode_filter(&input) {
            assert!(encoded.len() <= 65_536);
        }
    }
}

#[test]
fn jwt_and_jwks_malformed_fuzz_never_panics() {
    let cfg = JwtConfig::new()
        .with_hs256_secret(b"fuzz-secret")
        .with_issuer("issuer")
        .with_audience("aud");
    let alphabet: Vec<char> =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.=~+/\\\"{}[]é😀"
            .chars()
            .collect();
    let mut state = 0x0F5E_ED1C_0FFE_EE01u64;
    for _ in 0..1200 {
        let len = (next_rand(&mut state) % 120) as usize;
        let mut token = String::new();
        for _ in 0..len {
            token.push(alphabet[(next_rand(&mut state) as usize) % alphabet.len()]);
        }
        let _ = cfg.validate(&token, 1_000);
        let _ = JwtConfig::new().with_jwks_json(&token);
    }
    // Deeply nested payload JSON should be rejected by the bounded JSON parser.
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    let deep = format!("{{\"a\":{}}}", "[".repeat(200) + &"]".repeat(200));
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(b"{\"alg\":\"HS256\"}"),
        URL_SAFE_NO_PAD.encode(deep.as_bytes()),
        URL_SAFE_NO_PAD.encode(b"sig")
    );
    assert!(cfg.validate(&token, 1_000).is_err());

    for bad in [
        "a.b.c",
        "..",
        "a.b",
        "a.b.c.d",
        "eyJhbGciOiJub25lIn0.e30.",
        "eyJhbGciOiJIUzI1NiJ9.bm90LWpzb24.c2ln",
    ] {
        assert!(cfg.validate(bad, 1_000).is_err(), "accepted {bad:?}");
    }
}

#[test]
fn api_key_store_persistence_is_serialized_under_concurrent_mutation() {
    let path = temp_file("persist_race");
    let store = Arc::new(ApiKeyStore::load_or_create_file(&path, 64).unwrap());
    let mut handles = Vec::new();
    for t in 0..6 {
        let store = Arc::clone(&store);
        handles.push(thread::spawn(move || {
            for i in 0..20 {
                let id = format!("k{t}-{i}");
                store
                    .create(
                        ApiKeySpec::new(format!("user-{t}"), PgRole::ReadOnly)
                            .with_id(id)
                            .with_tables(["docs"]),
                    )
                    .unwrap();
                if i % 3 == 0 {
                    // Simulates periodic/admin flush racing with key mutations.
                    store.persist_configured().unwrap();
                }
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    store.persist_configured().unwrap();
    assert_eq!(store.len(), 120);
    let reloaded = ApiKeyStore::load_file(&path).unwrap();
    assert_eq!(reloaded.len(), 120);
    for t in 0..6 {
        for i in 0..20 {
            assert!(
                reloaded.get(&format!("k{t}-{i}")).is_some(),
                "key k{t}-{i} lost from persisted store"
            );
        }
    }
    // Concurrent revocations + flush must also leave a consistent persisted view.
    let mut handles = Vec::new();
    for t in 0..6 {
        let store = Arc::clone(&store);
        handles.push(thread::spawn(move || {
            for i in 0..10 {
                assert!(store.revoke_checked(&format!("k{t}-{i}")).unwrap());
                if i % 2 == 0 {
                    store.persist_configured().unwrap();
                }
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    store.persist_configured().unwrap();
    let reloaded = ApiKeyStore::load_file(&path).unwrap();
    for t in 0..6 {
        for i in 0..20 {
            let meta = reloaded.get(&format!("k{t}-{i}")).unwrap();
            assert_eq!(meta.revoked, i < 10);
        }
    }
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}
