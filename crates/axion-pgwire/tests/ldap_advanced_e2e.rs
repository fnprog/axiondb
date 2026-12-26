use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use axion_pgwire::{AuthError, LdapAuthenticator, LdapConfig, PasswordAuthenticator, PgRole};

const PAGED_OID: &str = "1.2.840.113556.1.4.319";

fn ber_len(len: usize) -> Vec<u8> {
    if len < 0x80 {
        vec![len as u8]
    } else if len <= 0xFF {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, (len & 0xFF) as u8]
    }
}

fn ber_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&ber_len(content.len()));
    out.extend_from_slice(content);
    out
}

fn ber_int(value: u32) -> Vec<u8> {
    let mut bytes = value.to_be_bytes().to_vec();
    while bytes.len() > 1 && bytes[0] == 0 {
        bytes.remove(0);
    }
    if bytes[0] & 0x80 != 0 {
        bytes.insert(0, 0);
    }
    ber_tlv(0x02, &bytes)
}

fn parse_tlv<'a>(bytes: &'a [u8], pos: &mut usize) -> (u8, &'a [u8]) {
    let tag = bytes[*pos];
    *pos += 1;
    let first = bytes[*pos];
    *pos += 1;
    let len = if first & 0x80 == 0 {
        first as usize
    } else {
        let count = (first & 0x7F) as usize;
        let mut len = 0usize;
        for _ in 0..count {
            len = (len << 8) | bytes[*pos] as usize;
            *pos += 1;
        }
        len
    };
    let content = &bytes[*pos..*pos + len];
    *pos += len;
    (tag, content)
}

fn read_ldap(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut tag = [0u8; 1];
    reader.read_exact(&mut tag)?;
    if tag[0] != 0x30 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a SEQUENCE"));
    }
    let mut first = [0u8; 1];
    reader.read_exact(&mut first)?;
    let len = if first[0] & 0x80 == 0 {
        first[0] as usize
    } else {
        let count = (first[0] & 0x7F) as usize;
        let mut len_bytes = vec![0u8; count];
        reader.read_exact(&mut len_bytes)?;
        len_bytes
            .iter()
            .fold(0usize, |acc, byte| (acc << 8) | *byte as usize)
    };
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body)?;
    Ok(body)
}

fn split_message(body: &[u8]) -> (Vec<u8>, u8, Vec<u8>, Vec<u8>) {
    let mut pos = 0usize;
    let (tag, id) = parse_tlv(body, &mut pos);
    assert_eq!(tag, 0x02);
    let (op_tag, op) = parse_tlv(body, &mut pos);
    let control_bytes = if pos < body.len() {
        let (ctag, content) = parse_tlv(body, &mut pos);
        assert_eq!(ctag, 0xA0);
        content.to_vec()
    } else {
        Vec::new()
    };
    (id.to_vec(), op_tag, op.to_vec(), control_bytes)
}

fn ldap_result(message_id: &[u8], op_tag: u8, code: u8) -> Vec<u8> {
    let mut op = Vec::new();
    op.extend_from_slice(&ber_tlv(0x0A, &[code]));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    let mut message = ber_tlv(0x02, message_id);
    message.extend_from_slice(&ber_tlv(op_tag, &op));
    ber_tlv(0x30, &message)
}

fn paged_control_tlv(cookie: &[u8]) -> Vec<u8> {
    let mut request = Vec::new();
    request.extend_from_slice(&ber_int(0));
    request.extend_from_slice(&ber_tlv(0x04, cookie));
    let value = ber_tlv(0x30, &request);
    let mut control = ber_tlv(0x04, PAGED_OID.as_bytes());
    control.extend_from_slice(&ber_tlv(0x04, &value));
    ber_tlv(0x30, &control)
}

fn ldap_result_with_control(
    message_id: &[u8],
    op_tag: u8,
    code: u8,
    cookie: &[u8],
) -> Vec<u8> {
    let mut op = Vec::new();
    op.extend_from_slice(&ber_tlv(0x0A, &[code]));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    let mut message = ber_tlv(0x02, message_id);
    message.extend_from_slice(&ber_tlv(op_tag, &op));
    let control = paged_control_tlv(cookie);
    message.extend_from_slice(&ber_tlv(0xA0, &control));
    ber_tlv(0x30, &message)
}

fn search_entry(message_id: &[u8], dn: &str, attrs: &[(String, Vec<String>)]) -> Vec<u8> {
    let mut content = ber_tlv(0x04, dn.as_bytes());
    let mut attrs_body = Vec::new();
    for (name, values) in attrs {
        let mut partial = ber_tlv(0x04, name.as_bytes());
        let mut vals_body = Vec::new();
        for value in values {
            vals_body.extend_from_slice(&ber_tlv(0x04, value.as_bytes()));
        }
        partial.extend_from_slice(&ber_tlv(0x31, &vals_body));
        attrs_body.extend_from_slice(&ber_tlv(0x30, &partial));
    }
    content.extend_from_slice(&ber_tlv(0x30, &attrs_body));
    let mut message = ber_tlv(0x02, message_id);
    message.extend_from_slice(&ber_tlv(0x64, &content));
    ber_tlv(0x30, &message)
}

fn search_reference(message_id: &[u8], url: &str) -> Vec<u8> {
    let mut message = ber_tlv(0x02, message_id);
    // One SearchResultReference with the supplied URL.
    message.extend_from_slice(&ber_tlv(0x73, &ber_tlv(0x04, url.as_bytes())));
    ber_tlv(0x30, &message)
}

fn parse_bind_request(content: &[u8]) -> (String, String) {
    let mut pos = 0usize;
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x02);
    let (tag, dn) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x04);
    let (tag, password) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x80);
    (
        String::from_utf8_lossy(dn).into_owned(),
        String::from_utf8_lossy(password).into_owned(),
    )
}

fn parse_search_filter_tag(content: &[u8]) -> u8 {
    let mut pos = 0usize;
    for _ in 0..6 {
        let _ = parse_tlv(content, &mut pos);
    }
    // BER search fields: base(4), scope(10), deref(10), sizeLimit(2), timeLimit(2), typesOnly(1)
    // parse_tlv returns one TLV each; after 6 fields the next TLV is the filter.
    let (filter_tag, _) = parse_tlv(content, &mut pos);
    filter_tag
}

fn parse_paged_cookie(controls: &[u8]) -> Option<Vec<u8>> {
    let mut pos = 0usize;
    while pos < controls.len() {
        let (tag, control) = parse_tlv(controls, &mut pos);
        assert_eq!(tag, 0x30);
        let mut inner = 0usize;
        let (oid_tag, oid) = parse_tlv(control, &mut inner);
        assert_eq!(oid_tag, 0x04);
        if oid != PAGED_OID.as_bytes() {
            continue;
        }
        let mut value = &[][..];
        while inner < control.len() {
            let (field_tag, field) = parse_tlv(control, &mut inner);
            if field_tag == 0x04 {
                value = field;
            }
        }
        let mut vpos = 0usize;
        let (seq_tag, seq) = parse_tlv(value, &mut vpos);
        assert_eq!(seq_tag, 0x30);
        let mut spos = 0usize;
        let _ = parse_tlv(seq, &mut spos);
        let (cookie_tag, cookie) = parse_tlv(seq, &mut spos);
        assert_eq!(cookie_tag, 0x04);
        return Some(cookie.to_vec());
    }
    None
}

fn parse_search_request_base(content: &[u8]) -> String {
    let mut pos = 0usize;
    let (tag, base) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x04);
    String::from_utf8_lossy(base).into_owned()
}

#[test]
fn ldap_paged_search_follows_cookies_and_maps_groups() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let paged_requests = Arc::new(AtomicUsize::new(0));
    let paged_counter = Arc::clone(&paged_requests);
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let group_dn = "uid=alice,dc=example,dc=org";
        loop {
            let body = match read_ldap(&mut stream) {
                Ok(body) => body,
                Err(_) => return,
            };
            let (message_id, op_tag, op, controls) = split_message(&body);
            match op_tag {
                0x60 => {
                    let (dn, password) = parse_bind_request(&op);
                    let code = if dn == group_dn && password == "secret" {
                        0
                    } else {
                        49
                    };
                    stream
                        .write_all(&ldap_result(&message_id, 0x61, code))
                        .unwrap();
                    stream.flush().unwrap();
                }
                0x63 => {
                    let base = parse_search_request_base(&op);
                    assert_eq!(base, "ou=groups,dc=example,dc=org");
                    let cookie = parse_paged_cookie(&controls).expect("paged control");
                    if cookie.is_empty() {
                        paged_counter.fetch_add(1, Ordering::SeqCst);
                        let entry = search_entry(
                            &message_id,
                            "cn=devs,ou=groups,dc=example,dc=org",
                            &[("cn".to_string(), vec!["devs".to_string()])],
                        );
                        stream.write_all(&entry).unwrap();
                        let done = ldap_result_with_control(&message_id, 0x65, 0, b"page-2");
                        stream.write_all(&done).unwrap();
                    } else {
                        assert_eq!(cookie, b"page-2");
                        paged_counter.fetch_add(1, Ordering::SeqCst);
                        let entry = search_entry(
                            &message_id,
                            "cn=ops,ou=groups,dc=example,dc=org",
                            &[("cn".to_string(), vec!["ops".to_string()])],
                        );
                        stream.write_all(&entry).unwrap();
                        let done = ldap_result_with_control(&message_id, 0x65, 0, b"");
                        stream.write_all(&done).unwrap();
                    }
                    stream.flush().unwrap();
                }
                0x42 => return,
                _ => return,
            }
        }
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_bind_template("uid={user},{base_dn}")
            .with_group_search("ou=groups,dc=example,dc=org", "(member={dn})", "cn")
            .with_page_size(1)
            .with_group_role("devs", PgRole::ReadWrite)
            .with_group_role("ops", PgRole::Admin)
            .with_group_tenant("devs", "acme")
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::Admin);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));
    assert_eq!(
        identity.claims.get("groups").map(String::as_str),
        Some("devs,ops")
    );
    assert_eq!(paged_requests.load(Ordering::SeqCst), 2);
    server.join().unwrap();
}

#[test]
fn ldap_paged_search_enforces_entry_and_page_limits() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (bind_id, bind_tag, _, _) = split_message(&body);
        assert_eq!(bind_tag, 0x60);
        stream.write_all(&ldap_result(&bind_id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (message_id, op_tag, _op, _controls) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        let entry = search_entry(
            &message_id,
            "uid=alice,dc=example,dc=org",
            &[("uid".to_string(), vec!["alice".to_string()])],
        );
        stream.write_all(&entry).unwrap();
        let done = ldap_result_with_control(&message_id, 0x65, 0, b"again");
        stream.write_all(&done).unwrap();
        stream.flush().unwrap();
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_bind_template("uid={user},{base_dn}")
            .with_group_search("ou=groups,dc=example,dc=org", "(member={dn})", "cn")
            .with_page_size(1)
            .with_max_search_pages(1)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(matches!(err, AuthError::Denied(ref msg) if msg.contains("page")), "{err}");
    // Server thread ends when the client closes after the error.
    let _ = server.join();

    // Entry-count cap fails closed as well.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (bind_id, bind_tag, _, _) = split_message(&body);
        assert_eq!(bind_tag, 0x60);
        stream.write_all(&ldap_result(&bind_id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (message_id, op_tag, _op, _controls) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        for (dn, group) in [
            ("cn=a,ou=groups", "a"),
            ("cn=b,ou=groups", "b"),
        ] {
            let entry = search_entry(
                &message_id,
                dn,
                &[("cn".to_string(), vec![group.to_string()])],
            );
            stream.write_all(&entry).unwrap();
        }
        let done = ldap_result_with_control(&message_id, 0x65, 0, b"");
        stream.write_all(&done).unwrap();
        stream.flush().unwrap();
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_bind_template("uid={user},{base_dn}")
            .with_group_search("ou=groups,dc=example,dc=org", "(member={dn})", "cn")
            .with_page_size(10)
            .with_max_search_entries(1)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(matches!(err, AuthError::Denied(ref msg) if msg.contains("too many entries")), "{err}");
    let _ = server.join();
}

#[test]
fn ldap_compound_filter_is_sent_and_user_search_succeeds() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        stream
            .write_all(&ldap_result(&id, 0x61, 0))
            .unwrap();
        stream.flush().unwrap();

        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        assert_eq!(parse_search_filter_tag(&op), 0xA0);
        let entry = search_entry(
            &id,
            "uid=alice,ou=people,dc=example,dc=org",
            &[("memberOf".to_string(), vec!["editors".to_string()])],
        );
        stream.write_all(&entry).unwrap();
        stream
            .write_all(&ldap_result(&id, 0x65, 0))
            .unwrap();
        stream.flush().unwrap();

        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        let code = if dn == "uid=alice,ou=people,dc=example,dc=org" && password == "secret" {
            0
        } else {
            49
        };
        stream
            .write_all(&ldap_result(&id, 0x61, code))
            .unwrap();
        stream.flush().unwrap();
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_user_search(
                "ou=people,dc=example,dc=org",
                "(&(uid={user})(objectClass=person))",
            )
            .with_group_role("editors", PgRole::ReadWrite)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(
        identity.claims.get("groups").map(String::as_str),
        Some("editors")
    );
    server.join().unwrap();
}

#[test]
fn ldap_referrals_ignored_by_default_and_followed_anonymously_when_enabled() {
    let referral_seen_binds = Arc::new(AtomicUsize::new(0));
    let referral_counter = Arc::clone(&referral_seen_binds);
    let referral_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let referral_addr = referral_listener.local_addr().unwrap();
    let referral_server = thread::spawn(move || {
        let (mut stream, _) = referral_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        assert!(dn.is_empty() && password.is_empty(), "credentials leaked on referral: {dn:?} {password:?}");
        referral_counter.fetch_add(1, Ordering::SeqCst);
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();

        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        assert_eq!(parse_search_request_base(&op), "ou=people,dc=example,dc=org");
        let entry = search_entry(
            &id,
            "uid=alice,ou=people,dc=example,dc=org",
            &[("memberOf".to_string(), vec!["editors".to_string()])],
        );
        stream.write_all(&entry).unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();
    });

    let main_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let main_addr = main_listener.local_addr().unwrap();
    let referral_url = format!(
        "ldap://127.0.0.1:{}/ou=people,dc=example,dc=org",
        referral_addr.port()
    );
    let main_server = thread::spawn(move || {
        let (mut stream, _) = main_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();

        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _op, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        stream.write_all(&search_reference(&id, &referral_url)).unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();

        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        let code = if dn == "uid=alice,ou=people,dc=example,dc=org" && password == "secret" {
            0
        } else {
            49
        };
        stream.write_all(&ldap_result(&id, 0x61, code)).unwrap();
        stream.flush().unwrap();
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(main_addr.to_string(), "dc=example,dc=org")
            .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
            .with_follow_referrals(true)
            .with_group_role("editors", PgRole::ReadWrite)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(referral_seen_binds.load(Ordering::SeqCst), 1);
    main_server.join().unwrap();
    referral_server.join().unwrap();

    // Default policy ignores SearchResultReference and never connects to it.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let discarded_ref = TcpListener::bind("127.0.0.1:0").unwrap();
    let discarded_addr = discarded_ref.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, _, _, _) = split_message(&body);
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _op, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        let url = format!("ldap://{discarded_addr}/ou=people,dc=example,dc=org");
        stream.write_all(&search_reference(&id, &url)).unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();
    });
    discarded_ref.set_nonblocking(true).unwrap();
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert_eq!(err, AuthError::InvalidCredentials);
    assert!(discarded_ref.accept().is_err(), "referral followed by default");
    server.join().unwrap();
}

#[test]
fn ldap_recursive_referrals_follow_chain_and_fail_closed_on_loop() {
    // Chain: root -> mid -> leaf, with anonymous binds at each referral hop.
    let leaf_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let leaf_addr = leaf_listener.local_addr().unwrap();
    let leaf = thread::spawn(move || {
        let (mut stream, _) = leaf_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        assert!(dn.is_empty() && password.is_empty());
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        assert_eq!(parse_search_request_base(&op), "ou=people,dc=example,dc=org");
        stream
            .write_all(&search_entry(
                &id,
                "uid=alice,ou=people,dc=example,dc=org",
                &[("memberOf".to_string(), vec!["editors".to_string()])],
            ))
            .unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();
    });
    let mid_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mid_addr = mid_listener.local_addr().unwrap();
    let leaf_url = format!(
        "ldap://127.0.0.1:{}/ou=people,dc=example,dc=org",
        leaf_addr.port()
    );
    let mid = thread::spawn(move || {
        let (mut stream, _) = mid_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        assert!(dn.is_empty() && password.is_empty());
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        stream.write_all(&search_reference(&id, &leaf_url)).unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();
    });
    let root_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let root_addr = root_listener.local_addr().unwrap();
    let mid_url = format!(
        "ldap://127.0.0.1:{}/ou=people,dc=example,dc=org",
        mid_addr.port()
    );
    let root = thread::spawn(move || {
        let (mut stream, _) = root_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, _, _) = split_message(&body);
        assert_eq!(op_tag, 0x63);
        stream.write_all(&search_reference(&id, &mid_url)).unwrap();
        stream.write_all(&ldap_result(&id, 0x65, 0)).unwrap();
        stream.flush().unwrap();
        let body = read_ldap(&mut stream).unwrap();
        let (id, op_tag, op, _) = split_message(&body);
        assert_eq!(op_tag, 0x60);
        let (dn, password) = parse_bind_request(&op);
        assert_eq!(dn, "uid=alice,ou=people,dc=example,dc=org");
        assert_eq!(password, "secret");
        stream.write_all(&ldap_result(&id, 0x61, 0)).unwrap();
        stream.flush().unwrap();
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(root_addr.to_string(), "dc=example,dc=org")
            .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
            .with_follow_referrals(true)
            .with_group_role("editors", PgRole::ReadWrite)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::ReadWrite);
    root.join().unwrap();
    mid.join().unwrap();
    leaf.join().unwrap();

    // Loop: A refers B and B refers back to A with the same base/filter.
    let listener_a = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let url_a = format!(
        "ldap://127.0.0.1:{}/ou=people,dc=example,dc=org",
        addr_a.port()
    );
    let url_b = format!(
        "ldap://127.0.0.1:{}/ou=people,dc=example,dc=org",
        addr_b.port()
    );
    listener_a.set_nonblocking(true).unwrap();
    listener_b.set_nonblocking(true).unwrap();
    let stop_a = Arc::new(AtomicBool::new(false));
    let stop_b = Arc::new(AtomicBool::new(false));
    let stop_a_thread = Arc::clone(&stop_a);
    let stop_b_thread = Arc::clone(&stop_b);
    let url_a_thread = url_a.clone();
    let url_b_thread = url_b.clone();
    let a_thread = thread::spawn(move || {
        while !stop_a_thread.load(Ordering::SeqCst) {
            match listener_a.accept() {
                Ok((mut stream, _)) => {
                    let url = url_b_thread.clone();
                    let _ = thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let Ok(body) = read_ldap(&mut stream) else { return };
                        let (id, op_tag, _, _) = split_message(&body);
                        assert_eq!(op_tag, 0x60);
                        let _ = stream.write_all(&ldap_result(&id, 0x61, 0));
                        let _ = stream.flush();
                        let Ok(body) = read_ldap(&mut stream) else { return };
                        let (id, op_tag, _, _) = split_message(&body);
                        assert_eq!(op_tag, 0x63);
                        let _ = stream.write_all(&search_reference(&id, &url));
                        let _ = stream.write_all(&ldap_result(&id, 0x65, 0));
                        let _ = stream.flush();
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    let b_thread = thread::spawn(move || {
        while !stop_b_thread.load(Ordering::SeqCst) {
            match listener_b.accept() {
                Ok((mut stream, _)) => {
                    let url = url_a_thread.clone();
                    let _ = thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let Ok(body) = read_ldap(&mut stream) else { return };
                        let (id, op_tag, _, _) = split_message(&body);
                        assert_eq!(op_tag, 0x60);
                        let _ = stream.write_all(&ldap_result(&id, 0x61, 0));
                        let _ = stream.flush();
                        let Ok(body) = read_ldap(&mut stream) else { return };
                        let (id, op_tag, _, _) = split_message(&body);
                        assert_eq!(op_tag, 0x63);
                        let _ = stream.write_all(&search_reference(&id, &url));
                        let _ = stream.write_all(&ldap_result(&id, 0x65, 0));
                        let _ = stream.flush();
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    let ldap_loop = LdapAuthenticator::new(
        LdapConfig::new(addr_a.to_string(), "dc=example,dc=org")
            .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
            .with_follow_referrals(true)
            .with_connect_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(2)),
    );
    let err = ldap_loop.authenticate("alice", "secret").unwrap_err();
    let message = err.to_string();
    assert!(message.contains("referral loop detected"), "{message}");
    stop_a.store(true, Ordering::SeqCst);
    stop_b.store(true, Ordering::SeqCst);
    a_thread.join().unwrap();
    b_thread.join().unwrap();
}
