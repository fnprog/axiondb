//! Field-level end-to-end encryption for `axion-sync` cells.
//!
//! Declared `(table, column)` pairs are sealed client-side into authenticated
//! `Value::Blob` envelopes before upload; authority/replica stores only
//! ciphertext, while metadata/query columns remain plaintext so query sync
//! filters and membership maintenance continue to work. Decryption happens
//! only on clients holding the key.

mod paillier;
pub use paillier::{
    homomorphic_sum_encrypted, PaillierKeypair, PAILLIER_MAGIC, PAILLIER_VERSION,
};

use std::collections::BTreeSet;

use axion_crypto::{open_bytes, seal_bytes, CryptoKey, Nonce, KEY_SIZE, NONCE_SIZE};
use axion_hal::{Environment, IoError, IoResult};
use axion_schema::{cmp_value, Value};
use axion_sync::{AggregateSpec, LocalRow, RowImage, RowKey, RowPatch};
use ring::hmac;

pub const E2EE_MAGIC: u32 = 0x4158_4532; // "AXE2"
pub const E2EE_VERSION: u8 = 1;
const HEADER_LEN: usize = 4 + 1 + NONCE_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptedFilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl EncryptedFilterOp {
    fn matches(self, ord: std::cmp::Ordering) -> bool {
        match self {
            EncryptedFilterOp::Eq => ord == std::cmp::Ordering::Equal,
            EncryptedFilterOp::Ne => ord != std::cmp::Ordering::Equal,
            EncryptedFilterOp::Lt => ord == std::cmp::Ordering::Less,
            EncryptedFilterOp::Le => ord != std::cmp::Ordering::Greater,
            EncryptedFilterOp::Gt => ord == std::cmp::Ordering::Greater,
            EncryptedFilterOp::Ge => ord != std::cmp::Ordering::Less,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedFilter {
    pub column: String,
    pub op: EncryptedFilterOp,
    pub value: Value,
}

impl EncryptedFilter {
    pub fn new(column: impl Into<String>, op: EncryptedFilterOp, value: Value) -> Self {
        Self {
            column: column.into(),
            op,
            value,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedQueryResult {
    pub rows: Vec<LocalRow>,
    pub aggregate: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct E2eeSession {
    key: CryptoKey,
    encrypted_columns: BTreeSet<(String, String)>,
}

impl E2eeSession {
    pub fn new(key: [u8; KEY_SIZE]) -> Self {
        Self {
            key,
            encrypted_columns: BTreeSet::new(),
        }
    }

    pub fn with_column(mut self, table: impl Into<String>, column: impl Into<String>) -> Self {
        self.encrypted_columns
            .insert((table.into(), column.into()));
        self
    }

    pub fn add_column(&mut self, table: impl Into<String>, column: impl Into<String>) {
        self.encrypted_columns
            .insert((table.into(), column.into()));
    }

    pub fn encrypts(&self, table: &str, column: &str) -> bool {
        self.encrypted_columns
            .contains(&(table.to_string(), column.to_string()))
    }

    fn aad(table: &str, column: &str, row_key: &RowKey) -> Vec<u8> {
        let mut aad = Vec::new();
        aad.extend_from_slice(b"axion-sync-e2ee-v1\0");
        aad.extend_from_slice(table.as_bytes());
        aad.push(0);
        aad.extend_from_slice(column.as_bytes());
        aad.push(0);
        aad.extend_from_slice(&(row_key.key.len() as u32).to_le_bytes());
        aad.extend_from_slice(&row_key.key);
        aad
    }

    pub fn seal_value<E: Environment>(
        &self,
        env: &mut E,
        row_key: &RowKey,
        column: &str,
        value: &Value,
    ) -> IoResult<Value> {
        if value.is_null() {
            return Ok(Value::Null);
        }
        let aad = Self::aad(&row_key.table, column, row_key);
        let nonce = axion_crypto::generate_nonce(env);
        let plaintext = encode_value(value);
        let ciphertext = seal_bytes(&self.key, &nonce, &aad, &plaintext)?;
        let mut envelope = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        envelope.extend_from_slice(&E2EE_MAGIC.to_le_bytes());
        envelope.push(E2EE_VERSION);
        envelope.extend_from_slice(&nonce);
        envelope.extend_from_slice(&ciphertext);
        Ok(Value::Blob(envelope))
    }

    pub fn open_value(
        &self,
        row_key: &RowKey,
        column: &str,
        value: &Value,
    ) -> IoResult<Value> {
        match value {
            Value::Null => Ok(Value::Null),
            Value::Blob(bytes) => {
                if bytes.len() < HEADER_LEN + 16 {
                    return Err(IoError::InvalidInput(
                        "encrypted sync value too small".to_string(),
                    ));
                }
                let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
                if magic != E2EE_MAGIC {
                    return Err(IoError::InvalidInput(
                        "invalid encrypted sync value magic".to_string(),
                    ));
                }
                if bytes[4] != E2EE_VERSION {
                    return Err(IoError::InvalidInput(format!(
                        "unsupported encrypted sync value version {}",
                        bytes[4]
                    )));
                }
                let mut nonce: Nonce = [0u8; NONCE_SIZE];
                nonce.copy_from_slice(&bytes[5..5 + NONCE_SIZE]);
                let aad = Self::aad(&row_key.table, column, row_key);
                let plaintext = open_bytes(
                    &self.key,
                    &nonce,
                    &aad,
                    &bytes[HEADER_LEN..],
                )?;
                decode_value(&plaintext)
            }
            other => Err(IoError::InvalidInput(format!(
                "expected encrypted blob for {}.{}, got {other:?}",
                row_key.table, column
            ))),
        }
    }

    /// Deterministic keyed blind-index token for server-blind equality lookup
    /// of an encrypted column. The token is bound to table and column but not
    /// to the row key, so clients can compute the same query token anywhere.
    pub fn blind_index(&self, table: &str, column: &str, value: &Value) -> Value {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.key);
        let mut ctx = hmac::Context::with_key(&key);
        ctx.update(b"axion-sync-e2ee-bidx-v1\0");
        ctx.update(table.as_bytes());
        ctx.update(&[0]);
        ctx.update(column.as_bytes());
        ctx.update(&[0]);
        ctx.update(&encode_value(value));
        let tag = ctx.sign();
        let mut out = Vec::with_capacity(4 + tag.as_ref().len());
        out.extend_from_slice(b"AXBI");
        out.extend_from_slice(tag.as_ref());
        Value::Blob(out)
    }

    pub fn blind_index_column(column: &str) -> String {
        format!("{column}__bidx")
    }

    /// Seals all declared encrypted cells in a patch. Non-declared metadata
    /// columns and deletion/counter operations are left untouched.
    pub fn seal_patch<E: Environment>(&self, env: &mut E, patch: &RowPatch) -> IoResult<RowPatch> {
        let mut sealed = patch.clone();
        for column in patch.cells.keys() {
            if self.encrypts(&patch.key.table, column) {
                let value = patch.cells.get(column).unwrap();
                let sealed_value = self.seal_value(env, &patch.key, column, value)?;
                sealed.cells.insert(column.clone(), sealed_value);
            }
        }
        Ok(sealed)
    }

    /// Seals declared cells and also inserts deterministic `<column>__bidx`
    /// blind-index cells so the authority can serve equality filters without
    /// seeing plaintext. Range/order/aggregate queries on encrypted columns
    /// remain unsupported.
    pub fn seal_patch_with_blind_index<E: Environment>(
        &self,
        env: &mut E,
        patch: &RowPatch,
    ) -> IoResult<RowPatch> {
        let mut sealed = self.seal_patch(env, patch)?;
        for column in patch.cells.keys() {
            if self.encrypts(&patch.key.table, column) {
                let value = patch.cells.get(column).unwrap();
                if !value.is_null() {
                    let token = self.blind_index(&patch.key.table, column, value);
                    sealed
                        .cells
                        .insert(Self::blind_index_column(column), token);
                }
            }
        }
        Ok(sealed)
    }

    pub fn decrypt_local_rows(&self, rows: &[LocalRow]) -> IoResult<Vec<LocalRow>> {
        rows.iter().map(|row| self.decrypt_local_row(row)).collect()
    }

    /// Client-side evaluation of range/order/aggregate queries over decrypted
    /// rows. Metadata filtering can still be done server-side via plaintext
    /// query columns; encrypted columns are evaluated locally by key holders.
    pub fn evaluate_local_query(
        &self,
        rows: &[LocalRow],
        filters: &[EncryptedFilter],
        order_by: Option<(&str, bool)>,
        aggregate: Option<&AggregateSpec>,
    ) -> IoResult<EncryptedQueryResult> {
        let mut matched = Vec::new();
        for row in rows {
            if row.deleted {
                continue;
            }
            let decrypted = self.decrypt_local_row(row)?;
            let keep = filters.iter().all(|filter| {
                let Some(cell) = decrypted.cells.get(&filter.column) else {
                    return false;
                };
                if cell.is_null() || filter.value.is_null() {
                    return false;
                }
                filter.op.matches(cmp_value(cell, &filter.value))
            });
            if keep {
                matched.push(decrypted);
            }
        }
        if let Some((column, ascending)) = order_by {
            matched.sort_by(|a, b| {
                let av = a.cells.get(column).cloned().unwrap_or(Value::Null);
                let bv = b.cells.get(column).cloned().unwrap_or(Value::Null);
                let ord = cmp_value(&av, &bv);
                if ascending {
                    ord
                } else {
                    ord.reverse()
                }
            });
        }
        let aggregate_value = match aggregate {
            Some(spec) => Some(compute_aggregate(&matched, spec)),
            None => None,
        };
        Ok(EncryptedQueryResult {
            rows: matched,
            aggregate: aggregate_value,
        })
    }

    pub fn decrypt_cells(
        &self,
        row_key: &RowKey,
        cells: &std::collections::BTreeMap<String, Value>,
    ) -> IoResult<std::collections::BTreeMap<String, Value>> {
        let mut out = cells.clone();
        for column in cells.keys() {
            if self.encrypts(&row_key.table, column) {
                let value = cells.get(column).unwrap();
                out.insert(
                    column.clone(),
                    self.open_value(row_key, column, value)?,
                );
            }
        }
        Ok(out)
    }

    pub fn decrypt_row_image(&self, image: &RowImage) -> IoResult<RowImage> {
        let mut out = image.clone();
        out.cells = self.decrypt_cells(&image.key, &image.cells)?;
        Ok(out)
    }

    pub fn decrypt_local_row(&self, row: &LocalRow) -> IoResult<LocalRow> {
        let mut out = row.clone();
        out.cells = self.decrypt_cells(&row.key, &row.cells)?;
        Ok(out)
    }
}

fn compute_aggregate(rows: &[LocalRow], spec: &AggregateSpec) -> Value {
    match spec {
        AggregateSpec::Count => Value::Int(rows.len() as i64),
        AggregateSpec::Sum(column)
        | AggregateSpec::Min(column)
        | AggregateSpec::Max(column)
        | AggregateSpec::Avg(column) => {
            let values: Vec<&Value> = rows
                .iter()
                .filter_map(|row| row.cells.get(column))
                .filter(|value| !value.is_null())
                .collect();
            if values.is_empty() {
                return Value::Null;
            }
            match spec {
                AggregateSpec::Sum(_) => {
                    if values.iter().all(|v| matches!(v, Value::Int(_))) {
                        Value::Int(
                            values
                                .iter()
                                .map(|v| match v {
                                    Value::Int(x) => *x,
                                    _ => 0,
                                })
                                .sum(),
                        )
                    } else {
                        Value::Float(
                            values
                                .iter()
                                .map(|v| match v {
                                    Value::Int(x) => *x as f64,
                                    Value::Float(x) => *x,
                                    _ => 0.0,
                                })
                                .sum(),
                        )
                    }
                }
                AggregateSpec::Min(_) | AggregateSpec::Max(_) => {
                    let want_min = matches!(spec, AggregateSpec::Min(_));
                    let mut best = values[0];
                    for value in values.iter().skip(1) {
                        let ord = cmp_value(value, best);
                        if (want_min && ord == std::cmp::Ordering::Less)
                            || (!want_min && ord == std::cmp::Ordering::Greater)
                        {
                            best = value;
                        }
                    }
                    best.clone()
                }
                AggregateSpec::Avg(_) => {
                    let mut sum = 0.0;
                    let mut count = 0usize;
                    for value in &values {
                        match value {
                            Value::Int(x) => {
                                sum += *x as f64;
                                count += 1;
                            }
                            Value::Float(x) => {
                                sum += *x;
                                count += 1;
                            }
                            _ => {}
                        }
                    }
                    if count == 0 {
                        Value::Null
                    } else {
                        Value::Float(sum / count as f64)
                    }
                }
                AggregateSpec::Count => unreachable!(),
            }
        }
    }
}

fn encode_value(value: &Value) -> Vec<u8> {
    let mut buf = Vec::new();
    match value {
        Value::Null => buf.push(0),
        Value::Bool(v) => {
            buf.push(1);
            buf.push(u8::from(*v));
        }
        Value::Int(v) => {
            buf.push(2);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            buf.push(3);
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::Text(v) => {
            buf.push(4);
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v.as_bytes());
        }
        Value::Blob(v) => {
            buf.push(5);
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v);
        }
        Value::Date(v) => {
            buf.push(6);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Timestamp(v) => {
            buf.push(7);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Jsonb(v) => {
            let text = v.to_json_string();
            buf.push(8);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
        Value::TimestampTz(v) => {
            let text = axion_schema::format_timestamptz(*v);
            buf.push(9);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
        Value::Uuid(v) => {
            let text = axion_schema::format_uuid(v);
            buf.push(10);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
        Value::Array(v) => {
            let text = axion_schema::format_array(v);
            buf.push(11);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
        Value::Inet(v) => {
            let text = axion_schema::format_inet(v);
            buf.push(12);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
    }
    buf
}

fn decode_value(bytes: &[u8]) -> IoResult<Value> {
    let mut pos: usize;
    fn read<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> IoResult<&'a [u8]> {
        let end = pos
            .checked_add(len)
            .ok_or_else(|| IoError::InvalidInput("encrypted value length overflow".to_string()))?;
        if end > bytes.len() {
            return Err(IoError::InvalidInput(
                "truncated encrypted value".to_string(),
            ));
        }
        let slice = &bytes[*pos..end];
        *pos = end;
        Ok(slice)
    }
    fn read_u32(bytes: &[u8], pos: &mut usize) -> IoResult<u32> {
        Ok(u32::from_le_bytes(read(bytes, pos, 4)?.try_into().unwrap()))
    }
    if bytes.is_empty() {
        return Err(IoError::InvalidInput("empty encrypted value".to_string()));
    }
    let tag = bytes[0];
    pos = 1;
    let value = match tag {
        0 => Value::Null,
        1 => Value::Bool(read(bytes, &mut pos, 1)?[0] != 0),
        2 => Value::Int(i64::from_le_bytes(read(bytes, &mut pos, 8)?.try_into().unwrap())),
        3 => Value::Float(f64::from_bits(u64::from_le_bytes(
            read(bytes, &mut pos, 8)?.try_into().unwrap(),
        ))),
        4 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            Value::Text(
                String::from_utf8(raw.to_vec())
                    .map_err(|_| IoError::InvalidInput("invalid encrypted text UTF-8".to_string()))?,
            )
        }
        5 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            Value::Blob(read(bytes, &mut pos, len)?.to_vec())
        }
        6 => Value::Date(i32::from_le_bytes(
            read(bytes, &mut pos, 4)?.try_into().unwrap(),
        )),
        7 => Value::Timestamp(i64::from_le_bytes(
            read(bytes, &mut pos, 8)?.try_into().unwrap(),
        )),
        8 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| IoError::InvalidInput("invalid encrypted jsonb UTF-8".to_string()))?;
            let value = axion_json::parse(text)
                .map_err(|e| IoError::InvalidInput(format!("invalid encrypted jsonb: {e}")))?;
            Value::Jsonb(value)
        }
        9 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| IoError::InvalidInput("invalid encrypted timestamptz UTF-8".to_string()))?;
            Value::TimestampTz(axion_schema::parse_timestamptz(text).ok_or_else(|| {
                IoError::InvalidInput("invalid encrypted timestamptz".to_string())
            })?)
        }
        10 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| IoError::InvalidInput("invalid encrypted uuid UTF-8".to_string()))?;
            Value::Uuid(axion_schema::parse_uuid(text).ok_or_else(|| {
                IoError::InvalidInput("invalid encrypted uuid".to_string())
            })?)
        }
        11 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| IoError::InvalidInput("invalid encrypted array UTF-8".to_string()))?;
            Value::Array(
                axion_schema::parse_array_text(text)
                    .ok_or_else(|| IoError::InvalidInput("invalid encrypted array".to_string()))?
                    .into_iter()
                    .map(Value::Text)
                    .collect(),
            )
        }
        12 => {
            let len = read_u32(bytes, &mut pos)? as usize;
            let raw = read(bytes, &mut pos, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| IoError::InvalidInput("invalid encrypted inet UTF-8".to_string()))?;
            Value::Inet(axion_schema::parse_inet(text).ok_or_else(|| {
                IoError::InvalidInput("invalid encrypted inet".to_string())
            })?)
        }
        other => {
            return Err(IoError::InvalidInput(format!(
                "unknown encrypted value tag {other}"
            )))
        }
    };
    if pos != bytes.len() {
        return Err(IoError::InvalidInput(
            "trailing bytes in encrypted value".to_string(),
        ));
    }
    Ok(value)
}
