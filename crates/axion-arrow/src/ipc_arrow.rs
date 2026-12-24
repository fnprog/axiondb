//! Apache Arrow IPC stream reader/writer helpers behind the `arrow` feature.

use std::io::Cursor;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use axion_hal::{IoError, IoResult};

fn ipc_err(err: impl std::fmt::Display) -> IoError {
    IoError::InvalidInput(format!("Arrow IPC error: {err}"))
}

/// Encodes an Arrow `RecordBatch` as an Arrow IPC stream using Apache Arrow.
pub fn record_batch_to_ipc_stream(batch: &RecordBatch) -> IoResult<Vec<u8>> {
    let mut out = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut out, &batch.schema()).map_err(ipc_err)?;
        writer.write(batch).map_err(ipc_err)?;
        writer.finish().map_err(ipc_err)?;
    }
    Ok(out)
}

/// Decodes all `RecordBatch` values from an Arrow IPC stream.
pub fn ipc_stream_to_record_batches(bytes: &[u8]) -> IoResult<Vec<RecordBatch>> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(ipc_err)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.map_err(ipc_err)?);
    }
    Ok(batches)
}
