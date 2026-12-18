//! PostgreSQL Wire Protocol v3 message codec, stream server, and lightweight test client.

use std::io::{self, ErrorKind, Read, Write};
use std::sync::{Arc, Mutex};

use axion_hal::Environment;
use axion_schema::{ColumnType, QueryResult, TableEngine};

const SSL_REQUEST_CODE: i32 = 80_877_103;
const CANCEL_REQUEST_CODE: i32 = 80_877_102;
const PROTOCOL_V3_CODE: i32 = 196_608; // 3.0

fn read_i32_be<R: Read>(r: &mut R) -> io::Result<i32> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf)?;
    Ok(i32::from_be_bytes(buf))
}

fn read_u8_opt<R: Read>(r: &mut R) -> io::Result<Option<u8>> {
    let mut buf = [0u8; 1];
    match r.read(&mut buf) {
        Ok(0) => Ok(None),
        Ok(_) => Ok(Some(buf[0])),
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_msg<W: Write>(w: &mut W, tag: u8, body: &[u8]) -> io::Result<()> {
    let len = i32::try_from(4 + body.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "message too large"))?;
    w.write_all(&[tag])?;
    w.write_all(&len.to_be_bytes())?;
    w.write_all(body)?;
    Ok(())
}

fn send_auth_ok<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'R', &0i32.to_be_bytes())
}

fn send_param_status<W: Write>(w: &mut W, name: &str, val: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(name.len() + val.len() + 2);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(val.as_bytes());
    body.push(0);
    write_msg(w, b'S', &body)
}

fn send_backend_key_data<W: Write>(w: &mut W, pid: i32, secret: i32) -> io::Result<()> {
    let mut body = [0u8; 8];
    body[0..4].copy_from_slice(&pid.to_be_bytes());
    body[4..8].copy_from_slice(&secret.to_be_bytes());
    write_msg(w, b'K', &body)
}

fn send_ready_for_query<W: Write>(w: &mut W, status: u8) -> io::Result<()> {
    write_msg(w, b'Z', &[status])
}

fn send_empty_query<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'I', &[])
}

fn send_command_complete<W: Write>(w: &mut W, tag: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(tag.len() + 1);
    body.extend_from_slice(tag.as_bytes());
    body.push(0);
    write_msg(w, b'C', &body)
}

fn send_error_response<W: Write>(w: &mut W, sqlstate: &str, message: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(32 + message.len());
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    write_msg(w, b'E', &body)
}

fn send_row_description<W: Write>(w: &mut W, columns: &[(String, ColumnType)]) -> io::Result<()> {
    let col_count = i16::try_from(columns.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(2 + columns.len() * 24);
    body.extend_from_slice(&col_count.to_be_bytes());
    for (name, col_type) in columns {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes()); // table OID
        body.extend_from_slice(&0i16.to_be_bytes()); // column attr num
        body.extend_from_slice(&col_type.pg_oid().to_be_bytes());
        body.extend_from_slice(&col_type.type_size().to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
        body.extend_from_slice(&0i16.to_be_bytes()); // text format
    }
    write_msg(w, b'T', &body)
}

fn send_data_row<W: Write>(w: &mut W, cells: &[Option<String>]) -> io::Result<()> {
    let col_count = i16::try_from(cells.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(2 + cells.len() * 12);
    body.extend_from_slice(&col_count.to_be_bytes());
    for cell in cells {
        match cell {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                let bytes = text.as_bytes();
                let len = i32::try_from(bytes.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "cell too large"))?;
                body.extend_from_slice(&len.to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }
    write_msg(w, b'D', &body)
}

/// Serves a single PostgreSQL Wire Protocol v3 connection over any `Read + Write` stream.
pub fn serve_stream<S: Read + Write, E: Environment>(
    mut stream: S,
    engine: &Arc<Mutex<TableEngine<E>>>,
) -> io::Result<()> {
    // 1. Handshake (SSLRequest / StartupMessage)
    loop {
        let len = match read_i32_be(&mut stream) {
            Ok(l) => l,
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        };
        if len < 8 || len > 1_048_576 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("invalid startup packet length: {len}"),
            ));
        }
        let code = read_i32_be(&mut stream)?;
        let rest_len = (len - 8) as usize;
        if rest_len > 0 {
            let mut rest = vec![0u8; rest_len];
            stream.read_exact(&mut rest)?;
        }

        if code == SSL_REQUEST_CODE {
            stream.write_all(b"N")?;
            stream.flush()?;
            continue;
        }
        if code == CANCEL_REQUEST_CODE {
            return Ok(());
        }
        if code != PROTOCOL_V3_CODE {
            send_error_response(&mut stream, "0A000", "unsupported protocol version")?;
            stream.flush()?;
            return Ok(());
        }
        break;
    }

    send_auth_ok(&mut stream)?;
    send_param_status(&mut stream, "server_version", "16.0 (AxionDB)")?;
    send_param_status(&mut stream, "client_encoding", "UTF8")?;
    send_param_status(&mut stream, "standard_conforming_strings", "on")?;
    send_backend_key_data(&mut stream, 1, 42)?;
    send_ready_for_query(&mut stream, b'I')?;
    stream.flush()?;

    // 2. Query message loop
    while let Some(tag) = read_u8_opt(&mut stream)? {
        let len = read_i32_be(&mut stream)?;
        if len < 4 || len > 16 * 1024 * 1024 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("invalid message length: {len}"),
            ));
        }
        let payload_len = (len - 4) as usize;
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            stream.read_exact(&mut payload)?;
        }

        match tag {
            b'X' => return Ok(()),
            b'Q' => {
                if payload.last() == Some(&0) {
                    payload.pop();
                }
                let sql = match String::from_utf8(payload) {
                    Ok(s) => s,
                    Err(e) => {
                        send_error_response(&mut stream, "22021", &format!("invalid UTF-8: {e}"))?;
                        send_ready_for_query(&mut stream, b'I')?;
                        stream.flush()?;
                        continue;
                    }
                };

                let exec_res = {
                    let mut guard = engine.lock().map_err(|_| {
                        io::Error::new(ErrorKind::Other, "TableEngine mutex poisoned")
                    })?;
                    guard.execute_sql(&sql)
                };

                match exec_res {
                    Ok(results) => {
                        if results.is_empty() {
                            send_empty_query(&mut stream)?;
                        } else {
                            for res in results {
                                match res {
                                    QueryResult::Rows { columns, rows, .. } => {
                                        send_row_description(&mut stream, &columns)?;
                                        let row_count = rows.len();
                                        for row in rows {
                                            let cells: Vec<Option<String>> = row
                                                .iter()
                                                .map(|v| v.format_pg_text())
                                                .collect();
                                            send_data_row(&mut stream, &cells)?;
                                        }
                                        send_command_complete(
                                            &mut stream,
                                            &format!("SELECT {row_count}"),
                                        )?;
                                    }
                                    QueryResult::Command { tag } => {
                                        send_command_complete(&mut stream, &tag)?;
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        send_error_response(&mut stream, err.sqlstate(), &err.to_string())?;
                    }
                }
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
            b'S' => {
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
            _ => {
                send_error_response(
                    &mut stream,
                    "0A000",
                    &format!("unsupported frontend message '{}'", tag as char),
                )?;
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
        }
    }

    Ok(())
}

/// Decoded result of a simple query executed via `PgClient`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgQueryOutput {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub commands: Vec<String>,
    pub error: Option<(String, String)>, // (sqlstate, message)
}

/// Minimal PostgreSQL Wire Protocol v3 client for integration testing.
pub struct PgClient<S: Read + Write> {
    stream: S,
}

impl<S: Read + Write> PgClient<S> {
    /// Performs optional SSL negotiation followed by the v3.0 `StartupMessage` handshake.
    pub fn connect(mut stream: S, user: &str, database: &str, try_ssl: bool) -> io::Result<Self> {
        if try_ssl {
            let mut ssl_pkt = Vec::with_capacity(8);
            ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
            ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(&ssl_pkt)?;
            stream.flush()?;
            let mut reply = [0u8; 1];
            stream.read_exact(&mut reply)?;
            if reply[0] != b'N' {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "unexpected SSL reply",
                ));
            }
        }

        let mut params = Vec::new();
        params.extend_from_slice(b"user\0");
        params.extend_from_slice(user.as_bytes());
        params.push(0);
        params.extend_from_slice(b"database\0");
        params.extend_from_slice(database.as_bytes());
        params.push(0);
        params.push(0);

        let total_len = (8 + params.len()) as i32;
        stream.write_all(&total_len.to_be_bytes())?;
        stream.write_all(&PROTOCOL_V3_CODE.to_be_bytes())?;
        stream.write_all(&params)?;
        stream.flush()?;

        // Drain startup messages until ReadyForQuery ('Z').
        loop {
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr)?;
            let tag = hdr[0];
            let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                stream.read_exact(&mut body)?;
            }
            if tag == b'Z' {
                break;
            }
            if tag == b'E' {
                return Err(io::Error::new(
                    ErrorKind::PermissionDenied,
                    "startup rejected by server",
                ));
            }
        }

        Ok(Self { stream })
    }

    pub fn query(&mut self, sql: &str) -> io::Result<PgQueryOutput> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        write_msg(&mut self.stream, b'Q', &payload)?;
        self.stream.flush()?;

        let mut out = PgQueryOutput::default();
        loop {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr)?;
            let tag = hdr[0];
            let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                self.stream.read_exact(&mut body)?;
            }

            match tag {
                b'T' => out.columns = decode_row_description(&body)?,
                b'D' => out.rows.push(decode_data_row(&body)?),
                b'C' => {
                    let s = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .to_string();
                    out.commands.push(s);
                }
                b'E' => out.error = Some(decode_error_response(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(out)
    }

    pub fn close(mut self) -> io::Result<()> {
        write_msg(&mut self.stream, b'X', &[])?;
        self.stream.flush()
    }
}

fn decode_row_description(body: &[u8]) -> io::Result<Vec<String>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "bad RowDescription"))?;
        let name = String::from_utf8_lossy(&body[pos..pos + nul]).to_string();
        pos += nul + 1 + 18; // skip fixed 18-byte column metadata
        cols.push(name);
    }
    Ok(cols)
}

fn decode_data_row(body: &[u8]) -> io::Result<Vec<Option<String>>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            row.push(None);
        } else {
            let l = len as usize;
            let text = String::from_utf8_lossy(&body[pos..pos + l]).to_string();
            pos += l;
            row.push(Some(text));
        }
    }
    Ok(row)
}

fn decode_error_response(body: &[u8]) -> (String, String) {
    let mut pos = 0usize;
    let mut code = String::new();
    let mut msg = String::new();
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(body.len() - pos);
        let val = String::from_utf8_lossy(&body[pos..pos + nul]).to_string();
        pos += nul + 1;
        match field {
            b'C' => code = val,
            b'M' => msg = val,
            _ => {}
        }
    }
    (code, msg)
}
