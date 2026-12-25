use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use axion_pgwire::{
    load_client_tls_config, load_tls_config, AuthError, LdapAuthenticator, LdapConfig, LdapTlsMode,
    PasswordAuthenticator, PgRole,
};

fn ber_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(content.len() + 4);
    out.push(tag);
    let len = content.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xFF {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xFF) as u8);
    }
    out.extend_from_slice(content);
    out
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

fn split_message(body: &[u8]) -> (Vec<u8>, u8, Vec<u8>) {
    let mut pos = 0usize;
    let (tag, id) = parse_tlv(body, &mut pos);
    assert_eq!(tag, 0x02);
    let (op_tag, op) = parse_tlv(body, &mut pos);
    (id.to_vec(), op_tag, op.to_vec())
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

enum BindAuth {
    Simple { dn: String, password: String },
    SaslPlain { authcid: String, password: String },
}

fn parse_bind_request(content: &[u8]) -> BindAuth {
    let mut pos = 0usize;
    let (tag, _version) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x02);
    let (tag, dn) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x04);
    let (tag, auth) = parse_tlv(content, &mut pos);
    match tag {
        0x80 => BindAuth::Simple {
            dn: String::from_utf8_lossy(dn).into_owned(),
            password: String::from_utf8_lossy(auth).into_owned(),
        },
        0xA3 => {
            let mut inner = 0usize;
            let (tag, mechanism) = parse_tlv(auth, &mut inner);
            assert_eq!(tag, 0x04);
            assert_eq!(mechanism, b"PLAIN");
            let (tag, credentials) = parse_tlv(auth, &mut inner);
            assert_eq!(tag, 0x04);
            let mut parts = credentials.split(|b| *b == 0);
            assert_eq!(parts.next(), Some(&b""[..]));
            let authcid = String::from_utf8_lossy(parts.next().unwrap()).into_owned();
            let password = String::from_utf8_lossy(parts.next().unwrap()).into_owned();
            assert!(parts.next().is_none());
            BindAuth::SaslPlain { authcid, password }
        }
        other => panic!("unexpected bind auth tag 0x{other:02x}"),
    }
}

struct SearchRequest {
    base: String,
    filter_attr: String,
    filter_value: String,
}

fn parse_search_request(content: &[u8]) -> SearchRequest {
    let mut pos = 0usize;
    let (tag, base) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x04);
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x0A);
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x0A);
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x02);
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x02);
    let (tag, _) = parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x01);
    let (filter_tag, filter_content) = parse_tlv(content, &mut pos);
    let (filter_attr, filter_value) = match filter_tag {
        0x87 => (
            String::from_utf8_lossy(filter_content).into_owned(),
            "*".to_string(),
        ),
        0xA3 => {
            let mut inner = 0usize;
            let (tag, attr) = parse_tlv(filter_content, &mut inner);
            assert_eq!(tag, 0x04);
            let (tag, value) = parse_tlv(filter_content, &mut inner);
            assert_eq!(tag, 0x04);
            (
                String::from_utf8_lossy(attr).into_owned(),
                String::from_utf8_lossy(value).into_owned(),
            )
        }
        other => panic!("unexpected filter tag 0x{other:02x}"),
    };
    SearchRequest {
        base: String::from_utf8_lossy(base).into_owned(),
        filter_attr,
        filter_value,
    }
}

struct MockUser {
    uid: String,
    dn: String,
    password: String,
    attributes: Vec<(String, Vec<String>)>,
}

struct MockGroup {
    dn: String,
    cn: String,
    members: Vec<String>,
}

struct MockDirectory {
    service_dn: String,
    service_password: String,
    user_base: String,
    group_base: String,
    users: Vec<MockUser>,
    groups: Vec<MockGroup>,
    allow_anonymous: bool,
}

impl MockDirectory {
    fn demo() -> Self {
        let alice_dn = "uid=alice,ou=people,dc=example,dc=org".to_string();
        Self {
            service_dn: "cn=svc,dc=example,dc=org".to_string(),
            service_password: "svc-pw".to_string(),
            user_base: "ou=people,dc=example,dc=org".to_string(),
            group_base: "ou=groups,dc=example,dc=org".to_string(),
            allow_anonymous: true,
            users: vec![MockUser {
                uid: "alice".to_string(),
                dn: alice_dn.clone(),
                password: "secret".to_string(),
                attributes: vec![
                    ("uid".to_string(), vec!["alice".to_string()]),
                    ("memberOf".to_string(), vec!["editors".to_string()]),
                    ("tenant".to_string(), vec!["acme".to_string()]),
                ],
            }],
            groups: vec![
                MockGroup {
                    dn: "cn=devs,ou=groups,dc=example,dc=org".to_string(),
                    cn: "devs".to_string(),
                    members: vec![alice_dn.clone()],
                },
                MockGroup {
                    dn: "cn=ops,ou=groups,dc=example,dc=org".to_string(),
                    cn: "ops".to_string(),
                    members: vec![alice_dn],
                },
            ],
        }
    }
}

fn handle_directory<S: Read + Write>(stream: &mut S, directory: &MockDirectory) {
    loop {
        let body = match read_ldap(stream) {
            Ok(body) => body,
            Err(_) => return,
        };
        let (message_id, op_tag, op_content) = split_message(&body);
        match op_tag {
            0x60 => {
                let ok = match parse_bind_request(&op_content) {
                    BindAuth::Simple { dn, password } => {
                        if dn.is_empty() && password.is_empty() {
                            directory.allow_anonymous
                        } else if dn == directory.service_dn
                            && password == directory.service_password
                        {
                            true
                        } else {
                            directory
                                .users
                                .iter()
                                .any(|user| user.dn == dn && user.password == password)
                        }
                    }
                    BindAuth::SaslPlain { authcid, password } => directory
                        .users
                        .iter()
                        .any(|user| user.uid == authcid && user.password == password),
                };
                let response = ldap_result(&message_id, 0x61, if ok { 0 } else { 49 });
                if stream.write_all(&response).is_err() {
                    return;
                }
                let _ = stream.flush();
            }
            0x63 => {
                let request = parse_search_request(&op_content);
                if request.base == directory.user_base {
                    for user in &directory.users {
                        if request.filter_attr.eq_ignore_ascii_case("uid")
                            && request.filter_value == user.uid
                        {
                            let response = search_entry(&message_id, &user.dn, &user.attributes);
                            if stream.write_all(&response).is_err() {
                                return;
                            }
                        }
                    }
                    let done = ldap_result(&message_id, 0x65, 0);
                    if stream.write_all(&done).is_err() {
                        return;
                    }
                    let _ = stream.flush();
                } else if request.base == directory.group_base {
                    if request.filter_attr.eq_ignore_ascii_case("member") {
                        for group in &directory.groups {
                            if group.members.iter().any(|m| m == &request.filter_value) {
                                let attrs = vec![
                                    ("cn".to_string(), vec![group.cn.clone()]),
                                    ("member".to_string(), group.members.clone()),
                                ];
                                let response = search_entry(&message_id, &group.dn, &attrs);
                                if stream.write_all(&response).is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    let done = ldap_result(&message_id, 0x65, 0);
                    if stream.write_all(&done).is_err() {
                        return;
                    }
                    let _ = stream.flush();
                } else {
                    let done = ldap_result(&message_id, 0x65, 32);
                    if stream.write_all(&done).is_err() {
                        return;
                    }
                    let _ = stream.flush();
                }
            }
            0x42 => return,
            _ => return,
        }
    }
}

fn serve_starttls(
    listener: TcpListener,
    directory: MockDirectory,
    tls_config: Arc<rustls::ServerConfig>,
    connections: usize,
    starttls_code: u8,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        for _ in 0..connections {
            let (mut tcp, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(_) => return,
            };
            let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
            let body = match read_ldap(&mut tcp) {
                Ok(body) => body,
                Err(_) => continue,
            };
            let (message_id, op_tag, _) = split_message(&body);
            assert_eq!(op_tag, 0x77);
            let response = ldap_result(&message_id, 0x78, starttls_code);
            if tcp.write_all(&response).is_err() || tcp.flush().is_err() {
                continue;
            }
            if starttls_code != 0 {
                continue;
            }
            let conn = match rustls::ServerConnection::new(Arc::clone(&tls_config)) {
                Ok(conn) => conn,
                Err(_) => continue,
            };
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            handle_directory(&mut tls, &directory);
        }
    })
}

fn serve_ldaps(
    listener: TcpListener,
    directory: MockDirectory,
    tls_config: Arc<rustls::ServerConfig>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let (tcp, _) = match listener.accept() {
            Ok(pair) => pair,
            Err(_) => return,
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let conn = match rustls::ServerConnection::new(tls_config) {
            Ok(conn) => conn,
            Err(_) => return,
        };
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        handle_directory(&mut tls, &directory);
    })
}

#[test]
fn ldap_starttls_search_bind_tenant_attribute_and_errors() {
    let client_tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let server_tls = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_starttls(
        listener,
        MockDirectory::demo(),
        Arc::clone(&server_tls),
        3,
        0,
    );
    let config = LdapConfig::new(addr.to_string(), "dc=example,dc=org")
        .with_starttls(client_tls)
        .with_search_bind("cn=svc,dc=example,dc=org", "svc-pw")
        .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
        .with_user_groups_attribute("memberOf")
        .with_tenant_attribute("tenant")
        .with_group_role("editors", PgRole::ReadWrite)
        .with_group_role("admins", PgRole::Admin)
        .with_group_tenant("editors", "ignored-group-tenant")
        .with_service_class("high");
    let ldap = LdapAuthenticator::new(config);
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.user, "alice");
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));
    assert_eq!(
        identity.claims.get("groups").map(String::as_str),
        Some("editors")
    );
    assert_eq!(identity.service_class.as_deref(), Some("high"));
    assert_eq!(
        ldap.authenticate("alice", "wrong").unwrap_err(),
        AuthError::InvalidCredentials
    );
    assert_eq!(
        ldap.authenticate("nobody", "secret").unwrap_err(),
        AuthError::InvalidCredentials
    );
    server.join().unwrap();
}

#[test]
fn ldap_ldaps_direct_bind_group_search_mapping() {
    let client_tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let server_tls = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_ldaps(listener, MockDirectory::demo(), server_tls);
    let config = LdapConfig::new(addr.to_string(), "dc=example,dc=org")
        .with_bind_template("uid={user},ou=people,{base_dn}")
        .with_ldaps(client_tls)
        .with_group_search("ou=groups,dc=example,dc=org", "(member={dn})", "cn")
        .with_group_role("devs", PgRole::ReadWrite)
        .with_group_role("ops", PgRole::Admin)
        .with_group_tenant("devs", "acme")
        .with_group_tenant("ops", "beta");
    let ldap = LdapAuthenticator::new(config);
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::Admin);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));
    assert_eq!(
        identity.claims.get("groups").map(String::as_str),
        Some("devs,ops")
    );
    server.join().unwrap();
}

#[test]
fn ldap_ldaps_sasl_plain_bind() {
    let client_tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let server_tls = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_ldaps(listener, MockDirectory::demo(), server_tls);
    let config = LdapConfig::new(addr.to_string(), "dc=example,dc=org")
        .with_bind_template("uid={user},ou=people,{base_dn}")
        .with_ldaps(client_tls)
        .with_sasl_plain()
        .with_group_search("ou=groups,dc=example,dc=org", "(member={dn})", "cn")
        .with_group_role("devs", PgRole::ReadWrite)
        .with_group_role("ops", PgRole::Admin)
        .with_group_tenant("devs", "acme");
    let ldap = LdapAuthenticator::new(config);
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::Admin);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));
    server.join().unwrap();
}

#[test]
fn ldap_starttls_anonymous_search_then_user_bind() {
    let client_tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let server_tls = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_starttls(listener, MockDirectory::demo(), server_tls, 1, 0);
    let config = LdapConfig::new(addr.to_string(), "dc=example,dc=org")
        .with_starttls(client_tls)
        .with_user_search("ou=people,dc=example,dc=org", "(uid={user})")
        .with_group_role("editors", PgRole::ReadWrite);
    let ldap = LdapAuthenticator::new(config);
    let identity = ldap.authenticate("alice", "secret").unwrap();
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(
        identity.claims.get("groups").map(String::as_str),
        Some("editors")
    );
    server.join().unwrap();
}

#[test]
fn ldap_starttls_rejection_missing_tls_config_cert_verification_and_timeout() {
    let client_tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let server_tls = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();

    // StartTLS refused by server.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_starttls(
        listener,
        MockDirectory::demo(),
        Arc::clone(&server_tls),
        1,
        2,
    );
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org").with_starttls(client_tls.clone()),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(matches!(&err, AuthError::Unavailable(msg) if msg.contains("StartTLS")));
    server.join().unwrap();

    // TLS requested without a client config fails clearly before handshake.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_tls_mode(LdapTlsMode::Ldaps, None),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(matches!(&err, AuthError::Unavailable(msg) if msg.contains("tls_client_config")));

    // Certificate verification failure via server-name mismatch.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = serve_ldaps(listener, MockDirectory::demo(), Arc::clone(&server_tls));
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_ldaps(client_tls)
            .with_tls_server_name("wrong.example"),
    );
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(matches!(&err, AuthError::Unavailable(msg) if msg.contains("TLS handshake")));
    server.join().unwrap();

    // Socket timeout produces a clear unavailable error.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        thread::sleep(Duration::from_millis(400));
        drop(stream);
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_io_timeout(Duration::from_millis(50))
            .with_connect_timeout(Duration::from_secs(1)),
    );
    let started = Instant::now();
    let err = ldap.authenticate("alice", "secret").unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(350));
    assert!(matches!(&err, AuthError::Unavailable(msg) if msg.contains("LDAP read")));
    server.join().unwrap();
}
