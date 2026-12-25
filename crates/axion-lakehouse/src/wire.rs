//! Internal bounds-checked binary helpers shared by manifests and segments.

use axion_schema::codec::{decode_row, encode_row};
use axion_schema::Value;

use crate::error::LakehouseError;

pub(crate) fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

pub(crate) fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(bytes);
}

pub(crate) fn put_opt_bytes(buf: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        None => buf.push(0),
        Some(bytes) => {
            buf.push(1);
            put_bytes(buf, bytes);
        }
    }
}

pub(crate) fn encode_value(value: &Value) -> Vec<u8> {
    encode_row(std::slice::from_ref(value))
}

pub(crate) fn decode_value(bytes: &[u8]) -> Result<Value, LakehouseError> {
    let mut row = decode_row(bytes).map_err(|e| LakehouseError::Corrupt(e.to_string()))?;
    if row.len() != 1 {
        return Err(LakehouseError::Corrupt(
            "encoded value did not contain exactly one value".to_string(),
        ));
    }
    Ok(row.remove(0))
}

pub(crate) fn put_opt_value(buf: &mut Vec<u8>, value: &Option<Value>) {
    match value {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            let encoded = encode_value(v);
            put_bytes(buf, &encoded);
        }
    }
}

pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], LakehouseError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| LakehouseError::Corrupt("read overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(LakehouseError::Corrupt(
                "unexpected end of object".to_string(),
            ));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, LakehouseError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32, LakehouseError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, LakehouseError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(crate) fn string(&mut self) -> Result<String, LakehouseError> {
        let len = self.u32()? as usize;
        let raw = self.take(len)?;
        String::from_utf8(raw.to_vec())
            .map_err(|e| LakehouseError::Corrupt(format!("invalid UTF-8 string: {e}")))
    }

    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>, LakehouseError> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    pub(crate) fn skip_bytes(&mut self) -> Result<(), LakehouseError> {
        let len = self.u32()? as usize;
        let _ = self.take(len)?;
        Ok(())
    }

    pub(crate) fn opt_bytes(&mut self) -> Result<Option<Vec<u8>>, LakehouseError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.bytes()?)),
            tag => Err(LakehouseError::Corrupt(format!(
                "invalid optional-bytes tag {tag}"
            ))),
        }
    }

    pub(crate) fn opt_value(&mut self) -> Result<Option<Value>, LakehouseError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(decode_value(&self.bytes()?)?)),
            tag => Err(LakehouseError::Corrupt(format!(
                "invalid optional-value tag {tag}"
            ))),
        }
    }

    pub(crate) fn finish(self) -> Result<(), LakehouseError> {
        if self.pos != self.bytes.len() {
            return Err(LakehouseError::Corrupt(
                "trailing bytes in lakehouse object".to_string(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn split_crc<'a>(bytes: &'a [u8], what: &str) -> Result<&'a [u8], LakehouseError> {
    if bytes.len() < 4 {
        return Err(LakehouseError::Corrupt(format!(
            "{what} too short for checksum"
        )));
    }
    let body_len = bytes.len() - 4;
    let expected = axion_hal::crc32c(&bytes[..body_len]);
    let actual = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if expected != actual {
        return Err(LakehouseError::Corrupt(format!("{what} checksum mismatch")));
    }
    Ok(&bytes[..body_len])
}

pub(crate) fn append_crc(buf: &mut Vec<u8>) {
    let crc = axion_hal::crc32c(buf);
    buf.extend_from_slice(&crc.to_le_bytes());
}
