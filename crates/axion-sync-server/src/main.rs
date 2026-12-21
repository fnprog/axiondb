//! Tiny std-only HTTP sync authority server used by the local-first web example.
//!
//! Endpoints:
//! - `POST /sync`: length-prefixed binary batch of `axion_sync::SyncMessage`s.
//! - `GET /health`: JSON authority status.
//! - `GET /...`: static files under `--static-root` (defaults to the repo root),
//!   with `/` redirecting to `/examples/sync-notes/`.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

mod ws;

use axion_hal::OsEnv;
use axion_sync::{
    decode_message, encode_message, ChunkAssembler, MergeStrategy, SyncAuthority,
};

struct Config {
    addr: String,
    data_dir: PathBuf,
    static_root: PathBuf,
}

fn parse_args() -> Result<Config, String> {
    let mut addr = "127.0.0.1:8787".to_string();
    let mut data_dir = PathBuf::from("./axion_sync_data");
    let mut static_root = PathBuf::from(".");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                addr = args.get(i).ok_or("missing --addr value")?.clone();
            }
            "--data-dir" => {
                i += 1;
                data_dir = PathBuf::from(args.get(i).ok_or("missing --data-dir value")?);
            }
            "--static-root" => {
                i += 1;
                static_root = PathBuf::from(args.get(i).ok_or("missing --static-root value")?);
            }
            "--help" | "-h" => {
                println!(
                    "axion-sync-server [--addr <host:port>] [--data-dir <path>] [--static-root <path>]\n\
                     defaults: addr=127.0.0.1:8787 data-dir=./axion_sync_data static-root=."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok(Config {
        addr,
        data_dir,
        static_root,
    })
}

fn encode_batch(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

fn decode_batch(mut body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    const MAX_FRAME: usize = 16 * 1024 * 1024;
    let mut frames = Vec::new();
    while !body.is_empty() {
        if body.len() < 4 {
            return Err("truncated frame length".to_string());
        }
        let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        if len > MAX_FRAME {
            return Err("frame exceeds size limit".to_string());
        }
        if body.len() < 4 + len {
            return Err("truncated frame body".to_string());
        }
        frames.push(body[4..4 + len].to_vec());
        body = &body[4 + len..];
    }
    Ok(frames)
}

struct Server {
    authority: Arc<Mutex<SyncAuthority<OsEnv>>>,
    chunks: Mutex<ChunkAssembler>,
    sse_subscribers: Mutex<Vec<mpsc::Sender<Vec<u8>>>>,
    static_root: PathBuf,
}

fn main() {
    let config = match parse_args() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    let mut env = match OsEnv::new(config.data_dir.clone()) {
        Ok(env) => env,
        Err(err) => {
            eprintln!("failed to open data dir: {err}");
            std::process::exit(1);
        }
    };
    let mut authority = match SyncAuthority::open(&mut env, "sync_auth") {
        Ok(authority) => authority,
        Err(err) => {
            eprintln!("failed to open authority store: {err}");
            std::process::exit(1);
        }
    };
    if let Err(err) = authority.set_merge_strategy("notes", "likes", MergeStrategy::Counter) {
        eprintln!("failed to configure merge strategy: {err}");
        std::process::exit(1);
    }

    let listener = match TcpListener::bind(&config.addr) {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("failed to bind {}: {err}", config.addr);
            std::process::exit(1);
        }
    };
    let server = Arc::new(Server {
        authority: Arc::new(Mutex::new(authority)),
        chunks: Mutex::new(ChunkAssembler::new()),
        sse_subscribers: Mutex::new(Vec::new()),
        static_root: config.static_root,
    });
    println!(
        "Axion sync server listening on http://{}/examples/sync-notes/ (data: {}, static: {})",
        config.addr,
        config.data_dir.display(),
        server.static_root.display()
    );
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let server = Arc::clone(&server);
                thread::spawn(move || handle_connection(stream, server));
            }
            Err(err) => eprintln!("accept error: {err}"),
        }
    }
}

fn handle_connection(mut stream: TcpStream, server: Arc<Server>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut reader = match stream.try_clone() {
        Ok(clone) => BufReader::new(clone),
        Err(_) => return,
    };
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();

    let mut content_length = 0usize;
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).unwrap_or(0);
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if name == "content-length" {
                content_length = value.parse().unwrap_or(0);
            }
            headers.insert(name, value);
        }
    }
    let path = target.split('?').next().unwrap_or("/");
    if method == "GET" && path == "/ws" {
        ws::handle_websocket(&mut stream, &mut reader, &server, &headers);
        return;
    }
    if content_length > 16 * 1024 * 1024 {
        respond(&mut stream, "413 Payload Too Large", "text/plain", b"payload too large", &[]);
        return;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }
    if method == "OPTIONS" {
        respond(&mut stream, "204 No Content", "text/plain", b"", &[]);
        return;
    }
    match (method.as_str(), path) {
        ("POST", "/sync") => handle_sync(&mut stream, &server, &body),
        ("POST", "/sync/chunked") => handle_sync_chunked(&mut stream, &server, &body),
        ("GET", "/sync/sse") => handle_sse(&mut stream, &server),
        ("GET", "/health") => handle_health(&mut stream, &server),
        ("GET", "/") => {
            respond(
                &mut stream,
                "302 Found",
                "text/plain",
                b"",
                &[("Location", "/examples/sync-notes/")],
            );
        }
        ("GET", _) => handle_static(&mut stream, &server.static_root, path),
        _ => respond(&mut stream, "405 Method Not Allowed", "text/plain", b"method not allowed", &[]),
    }
}

fn handle_sync(stream: &mut TcpStream, server: &Server, body: &[u8]) {
    let frames = match decode_batch(body) {
        Ok(frames) => frames,
        Err(err) => {
            respond(stream, "400 Bad Request", "text/plain", err.as_bytes(), &[]);
            return;
        }
    };
    let mut messages = Vec::with_capacity(frames.len());
    for frame in &frames {
        match decode_message(frame) {
            Ok(msg) => messages.push(msg),
            Err(err) => {
                respond(
                    stream,
                    "400 Bad Request",
                    "text/plain",
                    format!("decode error: {err}").as_bytes(),
                    &[],
                );
                return;
            }
        }
    }
    let mut replies = Vec::new();
    {
        let mut authority = match server.authority.lock() {
            Ok(guard) => guard,
            Err(_) => {
                respond(stream, "500 Internal Server Error", "text/plain", b"lock poisoned", &[]);
                return;
            }
        };
        for msg in messages {
            match authority.handle_message(msg) {
                Ok(out) => {
                    for reply in out {
                        replies.push(encode_message(&reply));
                    }
                }
                Err(err) => {
                    respond(
                        stream,
                        "400 Bad Request",
                        "text/plain",
                        format!("sync error: {err}").as_bytes(),
                        &[],
                    );
                    return;
                }
            }
        }
    }
    let body = encode_batch(&replies);
    broadcast_sse(server, &body);
    respond(
        stream,
        "200 OK",
        "application/octet-stream",
        &body,
        &[],
    );
}

fn broadcast_sse(server: &Server, body: &[u8]) {
    if body.is_empty() {
        return;
    }
    let mut subscribers = match server.sse_subscribers.lock() {
        Ok(guard) => guard,
        Err(_) => return,
    };
    subscribers.retain(|tx| tx.send(body.to_vec()).is_ok());
}

fn handle_sse(stream: &mut TcpStream, server: &Server) {
    let (tx, rx) = mpsc::channel();
    {
        let mut subscribers = match server.sse_subscribers.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        subscribers.push(tx);
    }
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
    if stream.write_all(header.as_bytes()).is_err() || stream.flush().is_err() {
        return;
    }
    while let Ok(body) = rx.recv() {
        let mut hex = String::with_capacity(body.len() * 2);
        for byte in &body {
            hex.push_str(&format!("{byte:02x}"));
        }
        let event = format!("event: sync\ndata: {hex}\n\n");
        if stream.write_all(event.as_bytes()).is_err() || stream.flush().is_err() {
            return;
        }
    }
}

fn handle_sync_chunked(stream: &mut TcpStream, server: &Server, body: &[u8]) {
    let frames = match decode_batch(body) {
        Ok(frames) => frames,
        Err(err) => {
            respond(stream, "400 Bad Request", "text/plain", err.as_bytes(), &[]);
            return;
        }
    };
    let mut completed = Vec::new();
    {
        let mut assembler = match server.chunks.lock() {
            Ok(guard) => guard,
            Err(_) => {
                respond(stream, "500 Internal Server Error", "text/plain", b"lock poisoned", &[]);
                return;
            }
        };
        for frame in frames {
            match assembler.push(&frame) {
                Ok(Some(message)) => completed.push(message),
                Ok(None) => {}
                Err(err) => {
                    respond(
                        stream,
                        "400 Bad Request",
                        "text/plain",
                        format!("chunk error: {err}").as_bytes(),
                        &[],
                    );
                    return;
                }
            }
        }
    }
    if completed.is_empty() {
        respond(stream, "202 Accepted", "application/octet-stream", &[], &[]);
        return;
    }
    let mut messages = Vec::with_capacity(completed.len());
    for frame in &completed {
        match decode_message(frame) {
            Ok(msg) => messages.push(msg),
            Err(err) => {
                respond(
                    stream,
                    "400 Bad Request",
                    "text/plain",
                    format!("decode error: {err}").as_bytes(),
                    &[],
                );
                return;
            }
        }
    }
    let mut replies = Vec::new();
    {
        let mut authority = match server.authority.lock() {
            Ok(guard) => guard,
            Err(_) => {
                respond(stream, "500 Internal Server Error", "text/plain", b"lock poisoned", &[]);
                return;
            }
        };
        for msg in messages {
            match authority.handle_message(msg) {
                Ok(out) => {
                    for reply in out {
                        replies.push(encode_message(&reply));
                    }
                }
                Err(err) => {
                    respond(
                        stream,
                        "400 Bad Request",
                        "text/plain",
                        format!("sync error: {err}").as_bytes(),
                        &[],
                    );
                    return;
                }
            }
        }
    }
    let body = encode_batch(&replies);
    broadcast_sse(server, &body);
    respond(
        stream,
        "200 OK",
        "application/octet-stream",
        &body,
        &[],
    );
}

fn handle_health(stream: &mut TcpStream, server: &Server) {
    let seq = server
        .authority
        .lock()
        .map(|auth| auth.seq())
        .unwrap_or(0);
    let body = format!("{{\"ok\":true,\"seq\":{seq}}}");
    respond(stream, "200 OK", "application/json", body.as_bytes(), &[]);
}

fn handle_static(stream: &mut TcpStream, root: &Path, url_path: &str) {
    let decoded = percent_decode(url_path);
    let mut relative = decoded.trim_start_matches('/').to_string();
    if relative.is_empty() || relative.ends_with('/') {
        relative.push_str("index.html");
    }
    let mut path = root.to_path_buf();
    for segment in relative.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." || segment.contains('\\') {
            respond(stream, "400 Bad Request", "text/plain", b"bad path", &[]);
            return;
        }
        path.push(segment);
    }
    match fs::read(&path) {
        Ok(bytes) => {
            let content_type = content_type_for(&path);
            respond(stream, "200 OK", content_type, &bytes, &[]);
        }
        Err(_) => respond(stream, "404 Not Found", "text/plain", b"not found", &[]),
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        _ => "application/octet-stream",
    }
}

fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra_headers: &[(&str, &str)],
) {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: content-type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        header.push_str(name);
        header.push_str(": ");
        header.push_str(value);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    let _ = stream.write_all(header.as_bytes());
    if !body.is_empty() {
        let _ = stream.write_all(body);
    }
    let _ = stream.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_batch_roundtrip_and_errors() {
        let batch = encode_batch(&[b"hello".to_vec(), vec![0, 1, 2, 255]]);
        assert_eq!(
            decode_batch(&batch).unwrap(),
            vec![b"hello".to_vec(), vec![0, 1, 2, 255]]
        );
        assert!(decode_batch(&[1, 2]).is_err());
        assert!(decode_batch(&[5, 0, 0, 0, 1]).is_err());
        assert!(decode_batch(&[]).unwrap().is_empty());
    }

    #[test]
    fn chunked_endpoint_streams_partial_and_reassembles() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_chunk_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let authority = SyncAuthority::open(&mut env, "chunk_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                if let Ok(stream) = stream {
                    let srv = Arc::clone(&srv);
                    thread::spawn(move || handle_connection(stream, srv));
                }
            }
        });
        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let chunks = axion_sync::encode_chunked_pokes(42, &wire, 3).unwrap();
        assert!(chunks.len() > 2);
        let post = |body: &[u8]| -> (String, Vec<u8>) {
            let mut stream = TcpStream::connect(addr).unwrap();
            let req = format!(
                "POST /sync/chunked HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            stream.write_all(req.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
            let mut response = Vec::new();
            stream.read_to_end(&mut response).unwrap();
            let text = String::from_utf8_lossy(&response).into_owned();
            let split = response
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .unwrap()
                + 4;
            (text[..split].to_string(), response[split..].to_vec())
        };
        let first = encode_batch(&chunks[..2]);
        let (headers, body) = post(&first);
        assert!(headers.starts_with("HTTP/1.1 202 Accepted"), "{headers}");
        assert!(body.is_empty());

        let rest = encode_batch(&chunks[2..]);
        let (headers, body) = post(&rest);
        assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
        let replies = decode_batch(&body).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(handle);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn websocket_transport_streams_sync_batches() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_ws_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let authority = SyncAuthority::open(&mut env, "ws_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                handle_connection(stream, srv);
            }
        });
        let mut stream = TcpStream::connect(addr).unwrap();
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let request = format!(
            "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut response_buf = [0u8; 512];
        let n = stream.read(&mut response_buf).unwrap();
        let response = String::from_utf8_lossy(&response_buf[..n]);
        assert!(response.contains("101 Switching Protocols"), "{response}");
        assert!(response.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), "{response}");

        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let body = encode_batch(&[wire]);
        let mask = [1u8, 2, 3, 4];
        let mut frame = vec![0x82];
        assert!(body.len() < 126);
        frame.push(0x80 | body.len() as u8);
        frame.extend_from_slice(&mask);
        for (i, byte) in body.iter().enumerate() {
            frame.push(byte ^ mask[i % 4]);
        }
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();

        let mut hdr = [0u8; 2];
        stream.read_exact(&mut hdr).unwrap();
        assert_eq!(hdr[0], 0x82);
        let mut len = (hdr[1] & 0x7F) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).unwrap();
            len = u16::from_be_bytes(ext) as usize;
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).unwrap();
        let replies = decode_batch(&payload).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(stream);
        let _ = handle.join();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sse_endpoint_streams_sync_reply_events() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_sse_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let authority = SyncAuthority::open(&mut env, "sse_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                if let Ok(stream) = stream {
                    let srv = Arc::clone(&srv);
                    thread::spawn(move || handle_connection(stream, srv));
                }
            }
        });
        let mut sse = TcpStream::connect(addr).unwrap();
        sse.write_all(b"GET /sync/sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut headers = Vec::new();
        let mut byte = [0u8; 1];
        while !headers.ends_with(b"\r\n\r\n") {
            sse.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&headers).contains("text/event-stream"));

        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let body = encode_batch(&[wire]);
        let mut client = TcpStream::connect(addr).unwrap();
        let req = format!(
            "POST /sync HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).unwrap();
        client.write_all(&body).unwrap();
        let mut post_reply = Vec::new();
        client.read_to_end(&mut post_reply).unwrap();
        assert!(String::from_utf8_lossy(&post_reply).starts_with("HTTP/1.1 200 OK"));

        let mut sse_buf = [0u8; 4096];
        let n = sse.read(&mut sse_buf).unwrap();
        let event = String::from_utf8_lossy(&sse_buf[..n]).into_owned();
        assert!(event.contains("event: sync\ndata: "), "{event}");
        let hex = event
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let decoded: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let replies = decode_batch(&decoded).unwrap();
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(sse);
        drop(client);
        let _ = handle.join();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn percent_decode_and_static_path_checks() {
        assert_eq!(percent_decode("/a%20b/c.js"), "/a b/c.js");
        assert_eq!(percent_decode("/bad%2"), "/bad%2");
    }
}
