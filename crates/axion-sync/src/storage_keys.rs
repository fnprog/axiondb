//! Shared private key-layout helpers for authority and replica storage.

use crate::model::{RowKey, TxId};

pub(crate) fn tx_id_key_bytes(tx: &TxId) -> [u8; 24] {
    let mut out = [0u8; 24];
    out[..8].copy_from_slice(&tx.time.0.to_be_bytes());
    out[8..].copy_from_slice(&tx.node.0);
    out
}

pub(crate) fn row_key_suffix(key: &RowKey) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + key.table.len() + key.key.len());
    out.extend_from_slice(&(key.table.len() as u32).to_be_bytes());
    out.extend_from_slice(key.table.as_bytes());
    out.extend_from_slice(&(key.key.len() as u32).to_be_bytes());
    out.extend_from_slice(&key.key);
    out
}

pub(crate) fn prefixed_row_key(prefix: &[u8], key: &RowKey) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 8 + key.table.len() + key.key.len());
    out.extend_from_slice(prefix);
    out.extend_from_slice(&row_key_suffix(key));
    out
}

pub(crate) fn prefix_bounds(prefix: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return (prefix.to_vec(), end);
        }
    }
    end.push(0xFF);
    (prefix.to_vec(), end)
}

pub(crate) fn parse_u64(bytes: &[u8]) -> Option<u64> {
    bytes.try_into().ok().map(u64::from_le_bytes)
}

/// Parses a row key encoded by `row_key_suffix`.
pub(crate) fn parse_row_key_suffix(bytes: &[u8]) -> Option<RowKey> {
    if bytes.len() < 8 {
        return None;
    }
    let table_len = u32::from_be_bytes(bytes[..4].try_into().ok()?) as usize;
    let table_end = 4usize.checked_add(table_len)?;
    if bytes.len() < table_end + 4 {
        return None;
    }
    let table = String::from_utf8(bytes[4..table_end].to_vec()).ok()?;
    let key_len = u32::from_be_bytes(bytes[table_end..table_end + 4].try_into().ok()?) as usize;
    let key_start = table_end + 4;
    let key_end = key_start.checked_add(key_len)?;
    if key_end != bytes.len() {
        return None;
    }
    Some(RowKey {
        table,
        key: bytes[key_start..key_end].to_vec(),
    })
}
