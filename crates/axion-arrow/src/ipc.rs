//! Deterministic std-only Arrow IPC stream writer.
//!
//! Emits the Arrow IPC metadata FlatBuffers directly (no external crates) so the
//! default workspace build stays dependency-free. Output is a valid Arrow IPC
//! stream: schema message, one record batch message, and an end-of-stream marker.
//! External Arrow readers (`--features arrow`) verify this format in tests.

use axion_hal::{IoError, IoResult};
use axion_schema::{ColumnType, Value};

const CONTINUATION_MARKER: [u8; 4] = [0xFF, 0xFF, 0xFF, 0xFF];
const ALIGNMENT: usize = 8;

/// Encodes query-result columns and rows as a deterministic Arrow IPC stream.
pub fn rows_to_ipc_stream(
    columns: &[(String, ColumnType)],
    rows: &[Vec<Value>],
) -> IoResult<Vec<u8>> {
    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != columns.len() {
            return Err(IoError::InvalidInput(format!(
                "row {row_idx} has {} values but schema has {} columns",
                row.len(),
                columns.len()
            )));
        }
    }

    let mut prepared = Vec::with_capacity(columns.len());
    for (col_idx, (name, col_type)) in columns.iter().enumerate() {
        prepared.push(encode_column(name, *col_type, col_idx, rows)?);
    }

    let mut body = Vec::new();
    let mut nodes = Vec::with_capacity(columns.len() * 16);
    let mut buffers = Vec::new();
    let row_count = i64::try_from(rows.len())
        .map_err(|_| IoError::InvalidInput("too many rows for Arrow IPC".to_string()))?;
    for col in &prepared {
        nodes.extend_from_slice(&row_count.to_le_bytes());
        nodes.extend_from_slice(&col.null_count.to_le_bytes());
        for buffer in &col.buffers {
            let offset = i64::try_from(body.len())
                .map_err(|_| IoError::InvalidInput("IPC body too large".to_string()))?;
            let length = i64::try_from(buffer.len())
                .map_err(|_| IoError::InvalidInput("IPC buffer too large".to_string()))?;
            buffers.extend_from_slice(&offset.to_le_bytes());
            buffers.extend_from_slice(&length.to_le_bytes());
            body.extend_from_slice(buffer);
            pad_to_alignment(&mut body);
        }
    }

    let mut out = Vec::new();
    let schema_meta = encode_schema_message(columns);
    append_message(&mut out, &schema_meta, &[]);
    let batch_meta = encode_record_batch_message(row_count, &nodes, &buffers, body.len());
    append_message(&mut out, &batch_meta, &body);
    out.extend_from_slice(&CONTINUATION_MARKER);
    out.extend_from_slice(&0i32.to_le_bytes());
    Ok(out)
}

struct PreparedColumn {
    null_count: i64,
    buffers: Vec<Vec<u8>>,
}

fn encode_column(
    name: &str,
    col_type: ColumnType,
    col_idx: usize,
    rows: &[Vec<Value>],
) -> IoResult<PreparedColumn> {
    let mut validity = vec![0u8; rows.len().div_ceil(8)];
    let mut null_count = 0i64;
    let mut set_valid = |idx: usize, valid: bool| {
        if valid {
            validity[idx / 8] |= 1 << (idx % 8);
        } else {
            null_count += 1;
        }
    };
    let mismatch = |row: usize, value: &Value| {
        IoError::InvalidInput(format!(
            "value {value:?} in row {row} does not match column '{name}' type {col_type:?}"
        ))
    };

    let mut buffers = Vec::new();
    match col_type {
        ColumnType::Int => {
            let mut values = Vec::with_capacity(rows.len() * 8);
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => {
                        set_valid(row_idx, false);
                        values.extend_from_slice(&0i64.to_le_bytes());
                    }
                    Value::Int(v) => {
                        set_valid(row_idx, true);
                        values.extend_from_slice(&v.to_le_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
        ColumnType::Float => {
            let mut values = Vec::with_capacity(rows.len() * 8);
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => {
                        set_valid(row_idx, false);
                        values.extend_from_slice(&0.0f64.to_le_bytes());
                    }
                    Value::Float(v) => {
                        set_valid(row_idx, true);
                        values.extend_from_slice(&v.to_le_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
        ColumnType::Bool => {
            let mut values = vec![0u8; rows.len().div_ceil(8)];
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Bool(v) => {
                        set_valid(row_idx, true);
                        if *v {
                            values[row_idx / 8] |= 1 << (row_idx % 8);
                        }
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
        ColumnType::Text => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 4);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0i32.to_le_bytes());
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Text(text) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(text.as_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
                let offset = i32::try_from(data.len())
                    .map_err(|_| IoError::InvalidInput("text column exceeds IPC limit".into()))?;
                offsets.extend_from_slice(&offset.to_le_bytes());
            }
            buffers.push(validity);
            buffers.push(offsets);
            buffers.push(data);
        }
        ColumnType::TimestampTz => {
            let mut values = Vec::with_capacity(rows.len() * 8);
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => {
                        set_valid(row_idx, false);
                        values.extend_from_slice(&0i64.to_le_bytes());
                    }
                    Value::TimestampTz(v) => {
                        set_valid(row_idx, true);
                        values.extend_from_slice(&v.to_le_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
        ColumnType::Uuid => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 4);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0i32.to_le_bytes());
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Uuid(bytes) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(axion_schema::format_uuid(bytes).as_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
                let offset = i32::try_from(data.len())
                    .map_err(|_| IoError::InvalidInput("uuid column exceeds IPC limit".into()))?;
                offsets.extend_from_slice(&offset.to_le_bytes());
            }
            buffers.push(validity);
            buffers.push(offsets);
            buffers.push(data);
        }
        ColumnType::Array | ColumnType::Inet => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 4);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0i32.to_le_bytes());
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Array(items) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(axion_schema::format_array(items).as_bytes());
                    }
                    Value::Inet(addr) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(axion_schema::format_inet(addr).as_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
                let offset = i32::try_from(data.len())
                    .map_err(|_| IoError::InvalidInput("array column exceeds IPC limit".into()))?;
                offsets.extend_from_slice(&offset.to_le_bytes());
            }
            buffers.push(validity);
            buffers.push(offsets);
            buffers.push(data);
        }
        ColumnType::Jsonb => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 4);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0i32.to_le_bytes());
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Jsonb(value) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(value.to_json_string().as_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
                let offset = i32::try_from(data.len())
                    .map_err(|_| IoError::InvalidInput("jsonb column exceeds IPC limit".into()))?;
                offsets.extend_from_slice(&offset.to_le_bytes());
            }
            buffers.push(validity);
            buffers.push(offsets);
            buffers.push(data);
        }
        ColumnType::Blob => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 4);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0i32.to_le_bytes());
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => set_valid(row_idx, false),
                    Value::Blob(bytes) => {
                        set_valid(row_idx, true);
                        data.extend_from_slice(bytes);
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
                let offset = i32::try_from(data.len())
                    .map_err(|_| IoError::InvalidInput("blob column exceeds IPC limit".into()))?;
                offsets.extend_from_slice(&offset.to_le_bytes());
            }
            buffers.push(validity);
            buffers.push(offsets);
            buffers.push(data);
        }
        ColumnType::Date => {
            let mut values = Vec::with_capacity(rows.len() * 4);
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => {
                        set_valid(row_idx, false);
                        values.extend_from_slice(&0i32.to_le_bytes());
                    }
                    Value::Date(v) => {
                        set_valid(row_idx, true);
                        values.extend_from_slice(&v.to_le_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
        ColumnType::Timestamp => {
            let mut values = Vec::with_capacity(rows.len() * 8);
            for (row_idx, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    Value::Null => {
                        set_valid(row_idx, false);
                        values.extend_from_slice(&0i64.to_le_bytes());
                    }
                    Value::Timestamp(v) => {
                        set_valid(row_idx, true);
                        values.extend_from_slice(&v.to_le_bytes());
                    }
                    other => return Err(mismatch(row_idx, other)),
                }
            }
            buffers.push(validity);
            buffers.push(values);
        }
    }

    Ok(PreparedColumn {
        null_count,
        buffers,
    })
}

fn pad_to_alignment(out: &mut Vec<u8>) {
    let pad = (ALIGNMENT - out.len() % ALIGNMENT) % ALIGNMENT;
    out.resize(out.len() + pad, 0);
}

fn append_message(out: &mut Vec<u8>, metadata: &[u8], body: &[u8]) {
    let padded_metadata_len = metadata.len().div_ceil(ALIGNMENT) * ALIGNMENT;
    out.extend_from_slice(&CONTINUATION_MARKER);
    out.extend_from_slice(&(padded_metadata_len as i32).to_le_bytes());
    out.extend_from_slice(metadata);
    out.resize(out.len() + (padded_metadata_len - metadata.len()), 0);
    out.extend_from_slice(body);
}

fn encode_schema_message(columns: &[(String, ColumnType)]) -> Vec<u8> {
    let mut fb = Fb::new();
    let message = fb.write_table(&[
        (4, FVal::I16(4)), // MetadataVersion::V5
        (6, FVal::U8(1)),  // MessageHeader::Schema
        (8, FVal::Offset),
        (10, FVal::I64(0)),
    ]);
    let schema = fb.write_table(&[(4, FVal::I16(0)), (6, FVal::Offset)]);
    fb.set_offset(message.slot(8), schema.pos);
    let fields = fb.write_offset_vector(columns.len());
    fb.set_offset(schema.slot(6), fields);
    for (idx, (name, col_type)) in columns.iter().enumerate() {
        let field = write_field(&mut fb, name, *col_type);
        fb.set_vector_offset(fields, idx, field.pos);
    }
    fb.finish(message.pos)
}

fn write_field(fb: &mut Fb, name: &str, col_type: ColumnType) -> TableRef {
    let field = fb.write_table(&[
        (4, FVal::Offset), // name
        (6, FVal::U8(1)),  // nullable = true
        (8, FVal::U8(type_tag(col_type))),
        (10, FVal::Offset), // type table
        (14, FVal::Offset), // children (empty for primitives)
    ]);
    let name_pos = fb.write_string(name);
    fb.set_offset(field.slot(4), name_pos);
    let type_table = match col_type {
        ColumnType::Int => fb.write_table(&[(4, FVal::I32(64)), (6, FVal::U8(1))]),
        ColumnType::Float => fb.write_table(&[(4, FVal::I16(2))]), // DOUBLE
        ColumnType::Bool => fb.write_table(&[]),
        ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            fb.write_table(&[])
        }
        ColumnType::Blob => fb.write_table(&[]),
        ColumnType::Date => fb.write_table(&[(4, FVal::I16(0))]), // DAY
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            fb.write_table(&[(4, FVal::I16(2))]) // MICROSECOND
        }
    };
    fb.set_offset(field.slot(10), type_table.pos);
    let children = fb.write_offset_vector(0);
    fb.set_offset(field.slot(14), children);
    field
}

fn type_tag(col_type: ColumnType) -> u8 {
    match col_type {
        ColumnType::Int => 2,
        ColumnType::Float => 3,
        ColumnType::Blob => 4,
        ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => 5,
        ColumnType::Bool => 6,
        ColumnType::Date => 8,
        ColumnType::Timestamp | ColumnType::TimestampTz => 10,
    }
}

fn encode_record_batch_message(
    row_count: i64,
    nodes: &[u8],
    buffers: &[u8],
    body_len: usize,
) -> Vec<u8> {
    let mut fb = Fb::new();
    let message = fb.write_table(&[
        (4, FVal::I16(4)), // MetadataVersion::V5
        (6, FVal::U8(3)),  // MessageHeader::RecordBatch
        (8, FVal::Offset),
        (10, FVal::I64(body_len as i64)),
    ]);
    let batch = fb.write_table(&[
        (4, FVal::I64(row_count)),
        (6, FVal::Offset),
        (8, FVal::Offset),
    ]);
    fb.set_offset(message.slot(8), batch.pos);
    let nodes_vec = fb.write_struct_vector(nodes);
    fb.set_offset(batch.slot(6), nodes_vec);
    let buffers_vec = fb.write_struct_vector(buffers);
    fb.set_offset(batch.slot(8), buffers_vec);
    fb.finish(message.pos)
}

#[derive(Clone, Copy)]
enum FVal {
    U8(u8),
    I16(i16),
    I32(i32),
    I64(i64),
    Offset,
}

impl FVal {
    fn layout(self) -> (usize, usize) {
        match self {
            FVal::U8(_) => (1, 1),
            FVal::I16(_) => (2, 2),
            FVal::I32(_) => (4, 4),
            FVal::I64(_) => (8, 8),
            FVal::Offset => (4, 4),
        }
    }
}

struct TableRef {
    pos: usize,
    slots: Vec<(u16, usize)>,
}

impl TableRef {
    fn slot(&self, voffset: u16) -> usize {
        self.slots
            .iter()
            .find(|(id, _)| *id == voffset)
            .map(|(_, pos)| *pos)
            .expect("table field slot exists")
    }
}

/// Minimal forward-only FlatBuffers writer for the Arrow IPC metadata tables.
struct Fb {
    buf: Vec<u8>,
}

impl Fb {
    fn new() -> Self {
        Self {
            buf: vec![0; 4], // root uoffset placeholder
        }
    }

    fn align_to(&mut self, alignment: usize) {
        while self.buf.len() % alignment != 0 {
            self.buf.push(0);
        }
    }

    fn write_table(&mut self, fields: &[(u16, FVal)]) -> TableRef {
        let mut ordered = fields.to_vec();
        ordered.sort_by_key(|(voffset, _)| *voffset);
        let max_voffset = ordered.iter().map(|(id, _)| *id).max().unwrap_or(0);
        let slot_count = if max_voffset == 0 {
            0
        } else {
            ((max_voffset - 4) / 2 + 1) as usize
        };
        let mut voffsets = vec![0u16; slot_count];
        let mut cursor = 4usize;
        let mut max_align = 4usize;
        let mut placed = Vec::with_capacity(ordered.len());
        for (voffset, value) in &ordered {
            let (size, align) = value.layout();
            max_align = max_align.max(align);
            cursor = cursor.div_ceil(align) * align;
            voffsets[((voffset - 4) / 2) as usize] = cursor as u16;
            placed.push((*voffset, cursor, *value));
            cursor += size;
        }
        let table_size = cursor.div_ceil(max_align) * max_align;
        let vtable_len = 4 + slot_count * 2;
        self.align_to(2);
        let vtable_pos = self.buf.len();
        self.buf
            .extend_from_slice(&(vtable_len as u16).to_le_bytes());
        self.buf
            .extend_from_slice(&(table_size as u16).to_le_bytes());
        for offset in &voffsets {
            self.buf.extend_from_slice(&offset.to_le_bytes());
        }
        self.align_to(max_align);
        let table_pos = self.buf.len();
        let soffset = (table_pos - vtable_pos) as i32;
        self.buf.extend_from_slice(&soffset.to_le_bytes());
        self.buf.resize(table_pos + table_size, 0);

        let mut slots = Vec::with_capacity(placed.len());
        for (voffset, offset, value) in placed {
            let field_pos = table_pos + offset;
            match value {
                FVal::U8(v) => self.buf[field_pos] = v,
                FVal::I16(v) => {
                    self.buf[field_pos..field_pos + 2].copy_from_slice(&v.to_le_bytes())
                }
                FVal::I32(v) => {
                    self.buf[field_pos..field_pos + 4].copy_from_slice(&v.to_le_bytes())
                }
                FVal::I64(v) => {
                    self.buf[field_pos..field_pos + 8].copy_from_slice(&v.to_le_bytes())
                }
                FVal::Offset => {}
            }
            slots.push((voffset, field_pos));
        }
        TableRef {
            pos: table_pos,
            slots,
        }
    }

    fn set_offset(&mut self, field_pos: usize, target: usize) {
        let relative = u32::try_from(target - field_pos).expect("forward flatbuffer offset");
        self.buf[field_pos..field_pos + 4].copy_from_slice(&relative.to_le_bytes());
    }

    fn set_vector_offset(&mut self, vector_pos: usize, index: usize, target: usize) {
        let slot = vector_pos + 4 + index * 4;
        self.set_offset(slot, target);
    }

    fn write_string(&mut self, value: &str) -> usize {
        self.align_to(4);
        let pos = self.buf.len();
        self.buf
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.buf.extend_from_slice(value.as_bytes());
        self.buf.push(0);
        pos
    }

    fn write_offset_vector(&mut self, count: usize) -> usize {
        self.align_to(4);
        let pos = self.buf.len();
        self.buf.extend_from_slice(&(count as u32).to_le_bytes());
        self.buf.resize(pos + 4 + count * 4, 0);
        pos
    }

    fn write_struct_vector(&mut self, data: &[u8]) -> usize {
        debug_assert_eq!(data.len() % 16, 0);
        while (self.buf.len() + 4) % 8 != 0 {
            self.buf.push(0);
        }
        let pos = self.buf.len();
        self.buf
            .extend_from_slice(&((data.len() / 16) as u32).to_le_bytes());
        self.buf.extend_from_slice(data);
        pos
    }

    fn finish(mut self, root_pos: usize) -> Vec<u8> {
        let relative = u32::try_from(root_pos).expect("root flatbuffer offset");
        self.buf[0..4].copy_from_slice(&relative.to_le_bytes());
        self.buf
    }
}
