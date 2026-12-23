//! Environment-backed read-only row table helper.
//!
//! File I/O goes exclusively through `axion_hal::Environment` and is deterministic.
//! `read_env_rows` loads an immutable `Vec<Row>` snapshot through the HAL (so it works
//! with both `SimEnv` and `OsEnv` without requiring `StorageFile: Sync`); callers then
//! run the ordered parallel row helpers over that in-memory snapshot.

use axion_hal::{Environment, IoError, IoResult, StorageFile};
use axion_schema::codec::{decode_row, encode_row};

use crate::row::Row;

const MAGIC: &[u8; 6] = b"AXROW1";

fn take_u32(buf: &[u8], pos: &mut usize) -> IoResult<u32> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| IoError::InvalidInput("Environment row offset overflow".to_string()))?;
    let bytes = buf
        .get(*pos..end)
        .ok_or_else(|| IoError::InvalidInput("truncated Environment row table".to_string()))?;
    *pos = end;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

fn parse_env_rows(buf: &[u8]) -> IoResult<Vec<Row>> {
    if buf.len() < MAGIC.len() + 4 || &buf[..MAGIC.len()] != MAGIC {
        return Err(IoError::InvalidInput(
            "invalid Environment row table header".to_string(),
        ));
    }
    let mut pos = MAGIC.len();
    let count = take_u32(buf, &mut pos)? as usize;
    let remaining = buf.len() - pos;
    if count > remaining / 4 {
        return Err(IoError::InvalidInput(
            "Environment row table count exceeds file length".to_string(),
        ));
    }
    let mut rows = Vec::with_capacity(count.min(1024 * 1024));
    for _ in 0..count {
        let len = take_u32(buf, &mut pos)? as usize;
        let end = pos
            .checked_add(len)
            .ok_or_else(|| IoError::InvalidInput("Environment row length overflow".to_string()))?;
        let encoded = buf
            .get(pos..end)
            .ok_or_else(|| IoError::InvalidInput("truncated encoded row".to_string()))?;
        let row = decode_row(encoded)
            .map_err(|err| IoError::InvalidInput(format!("invalid encoded row: {err}")))?;
        rows.push(row);
        pos = end;
    }
    if pos != buf.len() {
        return Err(IoError::InvalidInput(
            "trailing bytes in Environment row table".to_string(),
        ));
    }
    Ok(rows)
}

/// Writes rows to an Environment-backed read-only table file in the canonical
/// `AXROW1` framing (magic, u32 row count, then u32-length-prefixed `encode_row` bytes).
pub fn write_env_rows<E: Environment>(env: &mut E, path: &str, rows: &[Row]) -> IoResult<()> {
    let count = u32::try_from(rows.len())
        .map_err(|_| IoError::InvalidInput("too many rows for Environment table".to_string()))?;
    let mut buf = Vec::with_capacity(MAGIC.len() + 4 + rows.len().saturating_mul(32));
    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(&count.to_le_bytes());
    for row in rows {
        let encoded = encode_row(row);
        let len = u32::try_from(encoded.len())
            .map_err(|_| IoError::InvalidInput("encoded row too large".to_string()))?;
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(&encoded);
    }
    let mut file = env.open_file(path)?;
    file.set_len(0)?;
    file.write_all_at(0, &buf)?;
    file.sync_all()?;
    Ok(())
}

/// Loads an Environment-backed row table written by [`write_env_rows`].
///
/// Returns deterministic `IoError::InvalidInput` for malformed framing or encoded rows.
pub fn read_env_rows<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<Row>> {
    let file = env.open_file(path)?;
    let len_u64 = file.len()?;
    let len = usize::try_from(len_u64)
        .map_err(|_| IoError::InvalidInput("Environment row table too large".to_string()))?;
    let mut buf = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut buf)?;
    }
    parse_env_rows(&buf)
}
