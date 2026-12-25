use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;

use super::*;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axion_sync_server_search_{tag}_{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn test_server(dir: &Path) -> Arc<Server> {
    fs::create_dir_all(dir).unwrap();
    let mut env = ServerEnv::open(dir, None, CryptoAlgorithm::XChaCha20Poly1305).unwrap();
    let authority = SyncAuthority::open(&mut env, "search_test_auth").unwrap();
    Arc::new(Server {
        authority: Arc::new(Mutex::new(authority)),
        chunks: Mutex::new(ChunkAssembler::new()),
        sse_subscribers: Mutex::new(Vec::new()),
        static_root: PathBuf::from("."),
        data_dir: dir.to_path_buf(),
        search_lock: Mutex::new(()),
        shutdown: Arc::new(AtomicBool::new(false)),
        active: Mutex::new(0),
        active_cv: Condvar::new(),
        tls: RwLock::new(None),
        auth_limiter: Arc::new(SyncAuthLimiter::new(0, 60, 20)),
        mirror_sync_lock: Mutex::new(()),
        auth_hash: None,
        data_key: None,
        data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        mirror: None,
        mirror_error: Mutex::new(None),
    })
}

fn start_server(
    server: Arc<Server>,
    expected_requests: usize,
) -> (std::net::SocketAddr, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for stream in listener.incoming().take(expected_requests) {
            if let Ok(stream) = stream {
                handle_connection(stream, Arc::clone(&server));
            }
        }
    });
    (addr, handle)
}

fn http(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("missing HTTP header terminator")
        + 4;
    let headers = String::from_utf8_lossy(&response[..split]);
    let status = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, response[split..].to_vec())
}

fn json_body(bytes: &[u8]) -> Json {
    Json::parse(std::str::from_utf8(bytes).unwrap()).unwrap()
}

fn err_message(bytes: &[u8]) -> String {
    let value = json_body(bytes);
    let map = value.object().unwrap();
    map.get("error")
        .and_then(Json::as_str)
        .unwrap_or("")
        .to_string()
}

#[test]
fn http_search_upsert_query_hybrid_filter_delete_and_persistence() {
    let dir = temp_dir("flow");
    let server = test_server(&dir);
    let (addr, handle) = start_server(Arc::clone(&server), 12);

    let (status, body) = http(
        addr,
        "POST",
        "/search/index",
        r#"{"index":"docs","metric":"cosine","k1":1.2,"b":0.75}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        json_body(&body).object().unwrap().get("ok"),
        Some(&Json::Bool(true))
    );

    for (id, text, vector, lang, price) in [
        ("1", "quick brown walrus", "[1.0, 0.0]", "en", 10),
        ("2", "walrus walrus walrus", "[0.0, 1.0]", "fr", 20),
        ("3", "slow turtle", "[0.9, 0.1]", "en", 30),
    ] {
        let payload = format!(
            r#"{{"index":"docs","id":"{id}","text":"{text}","vector":{vector},"attributes":{{"lang":"{lang}","price":{price}}}}}"#
        );
        let (status, body) = http(addr, "POST", "/search/upsert", &payload);
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let map = json_body(&body);
        assert_eq!(
            map.object().unwrap().get("documents"),
            Some(&Json::Int(id.parse::<i64>().unwrap()))
        );
    }

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","limit":5}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let hits = match json_body(&body) {
        Json::Obj(map) => match map.get("hits") {
            Some(Json::Arr(hits)) => hits.clone(),
            other => panic!("missing hits: {other:?}"),
        },
        other => panic!("expected object: {other:?}"),
    };
    assert_eq!(hits.len(), 2);
    let first_id = hits[0]
        .object()
        .unwrap()
        .get("id")
        .and_then(Json::as_str)
        .unwrap();
    let second_id = hits[1]
        .object()
        .unwrap()
        .get("id")
        .and_then(Json::as_str)
        .unwrap();
    assert_eq!(first_id, "2");
    assert_eq!(second_id, "1");
    assert_eq!(
        hits[0].object().unwrap().get("text").and_then(Json::as_str),
        Some("walrus walrus walrus")
    );
    assert_eq!(
        hits[0].object().unwrap().get("vector_score"),
        Some(&Json::Null)
    );

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","filter":"lang = 'en' AND price >= 10","limit":5}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let filtered = json_body(&body);
    let hits = match filtered.object().unwrap().get("hits").unwrap() {
        Json::Arr(hits) => hits,
        _ => panic!("expected hits"),
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].object().unwrap().get("id").and_then(Json::as_str),
        Some("1")
    );

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","vector":[1.0,0.0],"filter":"lang != 'fr'","limit":2}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let vector = json_body(&body);
    let hits = match vector.object().unwrap().get("hits").unwrap() {
        Json::Arr(hits) => hits,
        _ => panic!("expected hits"),
    };
    assert_eq!(hits.len(), 2);
    assert_eq!(
        hits[0].object().unwrap().get("id").and_then(Json::as_str),
        Some("1")
    );
    assert_eq!(
        hits[0].object().unwrap().get("text_score"),
        Some(&Json::Null)
    );

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","vector":[1.0,0.0],"hybrid":{"method":"weighted","vector_weight":0.0,"text_weight":1.0},"filter":"lang = 'fr'","limit":2}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let weighted = json_body(&body);
    let hits = match weighted.object().unwrap().get("hits").unwrap() {
        Json::Arr(hits) => hits,
        _ => panic!("expected hits"),
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].object().unwrap().get("id").and_then(Json::as_str),
        Some("2")
    );
    assert!(hits[0].object().unwrap().get("vector_score").is_some());

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","vector":[1.0,0.0],"hybrid":"rrf","k":10,"limit":2}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));

    let (status, body) = http(addr, "GET", "/search/indexes", "");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let listed = json_body(&body);
    assert_eq!(
        listed.object().unwrap().get("indexes"),
        Some(&Json::Arr(vec![Json::Str("docs".to_string())]))
    );

    let (status, body) = http(
        addr,
        "POST",
        "/search/delete",
        r#"{"index":"docs","id":"2"}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        json_body(&body).object().unwrap().get("documents"),
        Some(&Json::Int(2))
    );

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","limit":5}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let after_delete = json_body(&body);
    let hits = match after_delete.object().unwrap().get("hits").unwrap() {
        Json::Arr(hits) => hits,
        _ => panic!("expected hits"),
    };
    assert_eq!(hits.len(), 1);

    handle.join().unwrap();

    // A fresh server instance over the same data directory reads the persisted snapshot.
    let reopened = test_server(&dir);
    let (addr2, handle2) = start_server(reopened, 1);
    let (status, body) = http(
        addr2,
        "POST",
        "/search/query",
        r#"{"index":"docs","text":"walrus","limit":5}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let hits = match json_body(&body) {
        Json::Obj(map) => match map.get("hits") {
            Some(Json::Arr(hits)) => hits.clone(),
            other => panic!("missing hits: {other:?}"),
        },
        other => panic!("expected object: {other:?}"),
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].object().unwrap().get("id").and_then(Json::as_str),
        Some("1")
    );
    handle2.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn http_search_validation_and_error_paths() {
    let dir = temp_dir("errors");
    let server = test_server(&dir);
    let (addr, handle) = start_server(server, 15);

    let (status, body) = http(
        addr,
        "POST",
        "/search/index",
        r#"{"index":"bad","nprobe":0}"#,
    );
    assert_eq!(status, 400);
    assert!(
        err_message(&body).contains("nprobe"),
        "{}",
        err_message(&body)
    );

    let (status, body) = http(addr, "POST", "/search/index", r#"{"index":"../bad"}"#);
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("invalid search index name"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/upsert",
        r#"{"index":"missing","id":"1","text":"x"}"#,
    );
    assert_eq!(status, 404);
    assert!(err_message(&body).contains("does not exist"));

    let (status, body) = http(addr, "POST", "/search/index", r#"{"index":"idx"}"#);
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let (status, body) = http(addr, "POST", "/search/index", r#"{"index":"idx"}"#);
    assert_eq!(status, 409);
    assert!(err_message(&body).contains("already exists"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/upsert",
        r#"{"index":"idx","text":"x"}"#,
    );
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("id"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/upsert",
        r#"{"index":"idx","id":"1","vector":["x"]}"#,
    );
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("numbers"));

    let (status, body) = http(addr, "POST", "/search/query", r#"{"index":"idx"}"#);
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("text"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"idx","text":"x","filter":"lang = "}"#,
    );
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("expected literal value"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/upsert",
        r#"{"index":"idx","id":"a","text":"alpha beta","vector":[1.0,0.0],"attributes":{"lang":"en","ok":true}}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"idx","vector":[1.0]}"#,
    );
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("dimension mismatch"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"idx","text":"alpha","limit":-1}"#,
    );
    assert_eq!(status, 400);
    assert!(err_message(&body).contains("limit"));

    let (status, body) = http(
        addr,
        "POST",
        "/search/delete",
        r#"{"index":"idx","id":"missing"}"#,
    );
    assert_eq!(status, 404);
    assert!(err_message(&body).contains("not found"));

    let (status, body) = http(addr, "GET", "/search/indexes", "");
    assert_eq!(status, 200);
    assert_eq!(
        json_body(&body).object().unwrap().get("indexes"),
        Some(&Json::Arr(vec![Json::Str("idx".to_string())]))
    );

    // Metadata filter on boolean attribute still works after validation errors.
    let (status, body) = http(
        addr,
        "POST",
        "/search/query",
        r#"{"index":"idx","text":"alpha","filter":"lang = 'en' AND ok = true"}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let hits = match json_body(&body) {
        Json::Obj(map) => match map.get("hits") {
            Some(Json::Arr(hits)) => hits.clone(),
            other => panic!("missing hits: {other:?}"),
        },
        other => panic!("expected object: {other:?}"),
    };
    assert_eq!(hits.len(), 1);

    handle.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}
