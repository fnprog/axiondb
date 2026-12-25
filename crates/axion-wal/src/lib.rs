//! Write-Ahead Log (`axion-wal`) built over `axion-hal`.
//!
//! File header (8 bytes, little-endian): `magic` (`0x4158_5746`, `"AXWF"`), `version` (`u32`).
//!
//! Frame layout (little-endian):
//! - `magic`:  4 bytes (`0x4158_574C`, `"AXWL"`)
//! - `lsn`:    8 bytes (`u64`, 1-based contiguous sequence number)
//! - `len`:    4 bytes (`u32`, payload byte length)
//! - `crc32c`: 4 bytes (`u32`, Castagnoli CRC32C over `[magic || lsn || len || payload]`)
//! - `payload`: `len` bytes

use std::time::Instant;

use axion_hal::{
    Crc32c, DeterministicRng, Environment, FaultConfig, IoError, IoResult, SimEnv, StorageFile,
};

pub const WAL_FILE_MAGIC: u32 = 0x4158_5746; // "AXWF"
pub const WAL_FILE_VERSION: u32 = 1;
pub const FILE_HEADER_SIZE: usize = 8;
pub const WAL_MAGIC: u32 = 0x4158_574C;
pub const HEADER_SIZE: usize = 20;
const MAX_SIM_PAYLOAD: usize = 128;

fn encode_file_header() -> [u8; FILE_HEADER_SIZE] {
    let mut header = [0u8; FILE_HEADER_SIZE];
    header[0..4].copy_from_slice(&WAL_FILE_MAGIC.to_le_bytes());
    header[4..8].copy_from_slice(&WAL_FILE_VERSION.to_le_bytes());
    header
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub lsn: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecoveryStats {
    pub recovered_records: usize,
    pub truncated_bytes: u64,
    pub corruption_detected: bool,
}

pub struct Wal<E: Environment> {
    file: E::File,
    start_lsn: u64,
    offset: u64,
    next_lsn: u64,
    record_end_offsets: Vec<u64>,
    deferred_tail: bool,
    frame_buf: Vec<u8>,
}

impl<E: Environment> std::fmt::Debug for Wal<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wal")
            .field("start_lsn", &self.start_lsn)
            .field("offset", &self.offset)
            .field("next_lsn", &self.next_lsn)
            .finish()
    }
}

fn compute_frame_crc(magic: u32, lsn: u64, len: u32, payload: &[u8]) -> u32 {
    let mut hasher = Crc32c::new();
    hasher.update(&magic.to_le_bytes());
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&len.to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

/// Non-mutating inspection summary for a WAL segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalInspection {
    pub file_exists: bool,
    pub file_len: u64,
    pub valid_bytes: u64,
    pub torn_bytes: u64,
    pub records: usize,
    pub last_lsn: Option<u64>,
    pub corruption_detected: bool,
    pub header_valid: bool,
}

/// Scans a WAL segment without truncating or modifying it, reporting valid prefix,
/// torn tail bytes, and header/frame corruption for scrub/repair tooling.
pub fn inspect_wal<E: Environment>(
    env: &mut E,
    path: &str,
    start_lsn: u64,
) -> IoResult<WalInspection> {
    if start_lsn == 0 {
        return Err(IoError::InvalidInput(
            "WAL start_lsn must be >= 1".to_string(),
        ));
    }
    if !env.file_exists(path) {
        return Ok(WalInspection::default());
    }
    let file = env.open_file(path)?;
    let file_len = file.len()?;
    let mut inspection = WalInspection {
        file_exists: true,
        file_len,
        header_valid: false,
        ..WalInspection::default()
    };
    if file_len < FILE_HEADER_SIZE as u64 {
        inspection.torn_bytes = file_len;
        inspection.corruption_detected = file_len > 0;
        return Ok(inspection);
    }
    let mut file_header = [0u8; FILE_HEADER_SIZE];
    file.read_exact_at(0, &mut file_header)?;
    let magic = u32::from_le_bytes(file_header[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(file_header[4..8].try_into().unwrap());
    if magic != WAL_FILE_MAGIC || version != WAL_FILE_VERSION {
        inspection.corruption_detected = true;
        inspection.torn_bytes = file_len;
        return Ok(inspection);
    }
    inspection.header_valid = true;

    let mut valid_offset = FILE_HEADER_SIZE as u64;
    let mut expected_lsn = start_lsn;
    let mut header_buf = [0u8; HEADER_SIZE];
    while valid_offset + (HEADER_SIZE as u64) <= file_len {
        file.read_exact_at(valid_offset, &mut header_buf)?;
        let frame_magic = u32::from_le_bytes(header_buf[0..4].try_into().unwrap());
        let lsn = u64::from_le_bytes(header_buf[4..12].try_into().unwrap());
        let len = u32::from_le_bytes(header_buf[12..16].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(header_buf[16..20].try_into().unwrap());
        if frame_magic != WAL_MAGIC || lsn != expected_lsn {
            inspection.corruption_detected = true;
            break;
        }
        let payload_offset = valid_offset + (HEADER_SIZE as u64);
        let frame_end = match payload_offset.checked_add(len as u64) {
            Some(end) if end <= file_len => end,
            _ => break,
        };
        let mut payload = vec![0u8; len as usize];
        if !payload.is_empty() {
            file.read_exact_at(payload_offset, &mut payload)?;
        }
        if stored_crc != compute_frame_crc(frame_magic, lsn, len, &payload) {
            inspection.corruption_detected = true;
            break;
        }
        inspection.records += 1;
        inspection.last_lsn = Some(lsn);
        valid_offset = frame_end;
        expected_lsn = lsn.saturating_add(1);
    }
    inspection.valid_bytes = valid_offset;
    inspection.torn_bytes = file_len.saturating_sub(valid_offset);
    Ok(inspection)
}

impl<E: Environment> Wal<E> {
    /// Opens an existing WAL or creates a new one expecting LSNs starting at `1`,
    /// recovering valid records and truncating any torn or corrupted tail.
    pub fn open(env: &mut E, path: &str) -> IoResult<(Self, Vec<WalRecord>, RecoveryStats)> {
        Self::open_from(env, path, 1)
    }

    /// Opens an existing WAL segment or creates a new one expecting LSNs starting at `start_lsn`.
    pub fn open_from(
        env: &mut E,
        path: &str,
        start_lsn: u64,
    ) -> IoResult<(Self, Vec<WalRecord>, RecoveryStats)> {
        Self::open_from_impl(env, path, start_lsn, false)
    }

    /// Like `open_from`, but if a corrupted frame (bad magic/LSN/CRC) is detected the
    /// invalid tail is left in place instead of being truncated. The caller must later
    /// repair/discard it; before the next append the tail is truncated automatically.
    pub fn open_from_preserve_corruption(
        env: &mut E,
        path: &str,
        start_lsn: u64,
    ) -> IoResult<(Self, Vec<WalRecord>, RecoveryStats)> {
        Self::open_from_impl(env, path, start_lsn, true)
    }

    fn open_from_impl(
        env: &mut E,
        path: &str,
        start_lsn: u64,
        preserve_corruption: bool,
    ) -> IoResult<(Self, Vec<WalRecord>, RecoveryStats)> {
        if start_lsn == 0 {
            return Err(IoError::InvalidInput(
                "WAL start_lsn must be >= 1".to_string(),
            ));
        }
        if start_lsn == u64::MAX {
            return Err(IoError::InvalidInput(
                "WAL start_lsn leaves no room for a record LSN".to_string(),
            ));
        }

        let mut file = env.open_file(path)?;
        let file_len = file.len()?;

        let mut truncated_bytes = 0u64;
        if file_len < FILE_HEADER_SIZE as u64 {
            // New/empty WAL or a torn header from an interrupted creation: establish a
            // durable file header before any frames can be written.
            truncated_bytes += file_len;
            let header = encode_file_header();
            loop {
                match file.write_all_at(0, &header).and_then(|()| file.sync_all()) {
                    Ok(()) => break,
                    Err(IoError::Interrupted) => continue,
                    Err(err) => return Err(err),
                }
            }
        } else {
            let mut file_header = [0u8; FILE_HEADER_SIZE];
            file.read_exact_at(0, &mut file_header)?;
            let magic = u32::from_le_bytes(file_header[0..4].try_into().unwrap());
            let version = u32::from_le_bytes(file_header[4..8].try_into().unwrap());
            if magic != WAL_FILE_MAGIC {
                return Err(IoError::InvalidInput(
                    "invalid WAL file header magic".to_string(),
                ));
            }
            if version != WAL_FILE_VERSION {
                return Err(IoError::InvalidInput(format!(
                    "unsupported WAL format version {version}, expected {WAL_FILE_VERSION}"
                )));
            }
        }

        let mut records = Vec::new();
        let mut record_end_offsets = Vec::new();
        let mut valid_offset: u64 = FILE_HEADER_SIZE as u64;
        let mut expected_lsn: u64 = start_lsn;
        let mut header_buf = [0u8; HEADER_SIZE];
        let mut corruption_detected = false;

        while valid_offset + (HEADER_SIZE as u64) <= file_len {
            file.read_exact_at(valid_offset, &mut header_buf)?;

            let magic = u32::from_le_bytes(header_buf[0..4].try_into().unwrap());
            let lsn = u64::from_le_bytes(header_buf[4..12].try_into().unwrap());
            let len = u32::from_le_bytes(header_buf[12..16].try_into().unwrap());
            let stored_crc = u32::from_le_bytes(header_buf[16..20].try_into().unwrap());

            if magic != WAL_MAGIC || lsn != expected_lsn {
                corruption_detected = true;
                break;
            }

            let payload_offset = valid_offset + (HEADER_SIZE as u64);
            let frame_end = match payload_offset.checked_add(len as u64) {
                Some(end) if end <= file_len => end,
                _ => break,
            };

            let mut payload = vec![0u8; len as usize];
            if !payload.is_empty() {
                file.read_exact_at(payload_offset, &mut payload)?;
            }

            let expected_crc = compute_frame_crc(magic, lsn, len, &payload);
            if stored_crc != expected_crc {
                corruption_detected = true;
                break;
            }

            records.push(WalRecord { lsn, payload });
            record_end_offsets.push(frame_end);
            valid_offset = frame_end;
            expected_lsn += 1;
        }

        assert_eq!(records.len(), record_end_offsets.len());
        assert_eq!(
            valid_offset,
            record_end_offsets
                .last()
                .copied()
                .unwrap_or(FILE_HEADER_SIZE as u64),
            "WAL valid offset must equal the end of the last valid frame"
        );
        let torn_tail_bytes = file_len.saturating_sub(valid_offset);
        truncated_bytes += torn_tail_bytes;
        let deferred_tail = preserve_corruption && corruption_detected && torn_tail_bytes > 0;
        if torn_tail_bytes > 0 && !deferred_tail {
            file.set_len(valid_offset)?;
            file.sync_all()?;
        }

        let stats = RecoveryStats {
            recovered_records: records.len(),
            truncated_bytes,
            corruption_detected,
        };

        Ok((
            Self {
                file,
                start_lsn,
                offset: valid_offset,
                next_lsn: expected_lsn,
                record_end_offsets,
                deferred_tail,
                frame_buf: Vec::new(),
            },
            records,
            stats,
        ))
    }

    pub fn has_deferred_tail(&self) -> bool {
        self.deferred_tail
    }

    /// Truncates and syncs a corrupted tail that was preserved by
    /// `open_from_preserve_corruption`.
    pub fn discard_deferred_tail(&mut self) -> IoResult<()> {
        if self.deferred_tail {
            self.file.set_len(self.offset)?;
            self.file.sync_all()?;
            self.deferred_tail = false;
        }
        Ok(())
    }

    /// Appends a framed record to the WAL without calling `sync_all`.
    pub fn append(&mut self, payload: &[u8]) -> IoResult<u64> {
        self.append_with(payload.len(), |frame| {
            frame.extend_from_slice(payload);
            Ok(())
        })
    }

    /// Appends a framed record whose payload is encoded directly into the frame buffer,
    /// avoiding a separate payload allocation. The closure appends payload bytes to `frame`.
    pub fn append_with<F>(&mut self, payload_capacity: usize, encode_payload: F) -> IoResult<u64>
    where
        F: FnOnce(&mut Vec<u8>) -> IoResult<()>,
    {
        assert_eq!(
            self.offset,
            self.record_end_offsets
                .last()
                .copied()
                .unwrap_or(FILE_HEADER_SIZE as u64),
            "WAL append offset must match the previous frame end"
        );
        assert_eq!(
            self.start_lsn.checked_add(self.record_end_offsets.len() as u64),
            Some(self.next_lsn),
            "WAL next LSN must equal start LSN plus recorded frame count"
        );
        if self.deferred_tail {
            self.file.set_len(self.offset)?;
            self.deferred_tail = false;
        }
        let lsn = self.next_lsn;
        let next_lsn = lsn
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("WAL LSN overflow".to_string()))?;
        self.frame_buf.clear();
        self.frame_buf
            .reserve(HEADER_SIZE.saturating_add(payload_capacity));
        self.frame_buf.extend_from_slice(&WAL_MAGIC.to_le_bytes());
        self.frame_buf.extend_from_slice(&lsn.to_le_bytes());
        self.frame_buf.extend_from_slice(&0u32.to_le_bytes());
        self.frame_buf.extend_from_slice(&0u32.to_le_bytes());
        encode_payload(&mut self.frame_buf)?;
        let len = u32::try_from(self.frame_buf.len() - HEADER_SIZE)
            .map_err(|_| IoError::InvalidInput("payload exceeds u32::MAX".to_string()))?;
        self.frame_buf[12..16].copy_from_slice(&len.to_le_bytes());
        let crc = compute_frame_crc(WAL_MAGIC, lsn, len, &self.frame_buf[HEADER_SIZE..]);
        self.frame_buf[16..20].copy_from_slice(&crc.to_le_bytes());

        self.file.write_all_at(self.offset, &self.frame_buf)?;
        self.offset += self.frame_buf.len() as u64;
        self.record_end_offsets.push(self.offset);
        self.next_lsn = next_lsn;
        Ok(lsn)
    }

    /// Truncates and syncs the WAL so only records with `lsn <= keep_lsn` remain.
    pub fn truncate_after(&mut self, keep_lsn: u64) -> IoResult<()> {
        if keep_lsn >= self.last_lsn() {
            return Ok(());
        }
        let keep_count = if keep_lsn < self.start_lsn {
            0
        } else {
            (keep_lsn - self.start_lsn + 1) as usize
        };
        assert!(
            keep_count <= self.record_end_offsets.len(),
            "WAL truncate keep count exceeds recorded frame count"
        );
        let new_offset = if keep_count == 0 {
            FILE_HEADER_SIZE as u64
        } else {
            self.record_end_offsets[keep_count - 1]
        };

        self.file.set_len(new_offset)?;
        self.file.sync_all()?;

        self.record_end_offsets.truncate(keep_count);
        self.offset = new_offset;
        self.next_lsn = self.start_lsn + keep_count as u64;
        self.deferred_tail = false;
        assert_eq!(self.record_end_offsets.len(), keep_count);
        assert_eq!(
            self.offset,
            self.record_end_offsets
                .last()
                .copied()
                .unwrap_or(FILE_HEADER_SIZE as u64)
        );
        Ok(())
    }

    /// Flushes staged writes to durable storage.
    pub fn sync(&mut self) -> IoResult<()> {
        self.file.sync_all()
    }

    /// Appends a record and immediately syncs it to durable storage.
    pub fn append_and_sync(&mut self, payload: &[u8]) -> IoResult<u64> {
        let lsn = self.append(payload)?;
        self.sync()?;
        Ok(lsn)
    }

    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    pub fn last_lsn(&self) -> u64 {
        self.next_lsn.saturating_sub(1)
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }
}

/// Summary metrics emitted by `run_wal_crash_simulation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimReport {
    pub seed: u64,
    pub total_ops: usize,
    pub epochs: usize,
    pub crashes: u64,
    pub appended_records: u64,
    pub synced_records: u64,
    pub recovered_records: u64,
    pub truncated_bytes: u64,
    pub torn_writes_injected: u64,
    pub corrupted_tails_injected: u64,
    pub io_errors_injected: u64,
    pub elapsed_ms: u128,
}

fn recover_and_verify(
    env: &mut SimEnv,
    wal_path: &str,
    durable_oracle: &mut Vec<(u64, Vec<u8>)>,
    in_flight_oracle: &mut Vec<(u64, Vec<u8>)>,
    report: &mut SimReport,
) -> Wal<SimEnv> {
    loop {
        env.crash();
        report.crashes += 1;

        match Wal::open(env, wal_path) {
            Ok((wal, recovered, stats)) => {
                report.truncated_bytes += stats.truncated_bytes;
                report.recovered_records += stats.recovered_records as u64;

                assert!(
                    recovered.len() >= durable_oracle.len(),
                    "seed {}: lost committed records! expected at least {}, got {}",
                    report.seed,
                    durable_oracle.len(),
                    recovered.len()
                );

                for (idx, (exp_lsn, exp_payload)) in durable_oracle.iter().enumerate() {
                    assert_eq!(
                        recovered[idx].lsn, *exp_lsn,
                        "seed {}: LSN mismatch at committed index {}",
                        report.seed, idx
                    );
                    assert_eq!(
                        &recovered[idx].payload, exp_payload,
                        "seed {}: payload mismatch at committed index {}",
                        report.seed, idx
                    );
                }

                let tail = &recovered[durable_oracle.len()..];
                assert!(
                    tail.len() <= in_flight_oracle.len(),
                    "seed {}: resurrected {} extra records beyond in-flight oracle {}",
                    report.seed,
                    tail.len(),
                    in_flight_oracle.len()
                );

                for (offset, rec) in tail.iter().enumerate() {
                    let (exp_lsn, exp_payload) = &in_flight_oracle[offset];
                    assert_eq!(
                        rec.lsn, *exp_lsn,
                        "seed {}: in-flight tail LSN mismatch at offset {}",
                        report.seed, offset
                    );
                    assert_eq!(
                        &rec.payload, exp_payload,
                        "seed {}: in-flight tail payload mismatch at offset {}",
                        report.seed, offset
                    );
                    durable_oracle.push((rec.lsn, rec.payload.clone()));
                }

                in_flight_oracle.clear();
                return wal;
            }
            Err(IoError::Interrupted) => {
                report.io_errors_injected += 1;
            }
            Err(other) => {
                panic!("seed {}: unexpected recovery error: {}", report.seed, other);
            }
        }
    }
}

/// Runs a deterministic WAL crash-recovery simulation for `total_ops` operations.
///
/// If `rotate_epoch_ops` is `Some(n)`, the simulated disk is reset every `n` ops after
/// verifying crash recovery, keeping long runs (e.g. 100,000 ops) fast in debug builds.
pub fn run_wal_crash_simulation_with_options(
    seed: u64,
    total_ops: usize,
    rotate_epoch_ops: Option<usize>,
) -> SimReport {
    let start = Instant::now();
    let wal_path = "sim.wal";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut workload_rng = DeterministicRng::new(seed ^ 0x51A7_E570_0000_0001);

    let mut report = SimReport {
        seed,
        total_ops,
        epochs: 1,
        crashes: 0,
        appended_records: 0,
        synced_records: 0,
        recovered_records: 0,
        truncated_bytes: 0,
        torn_writes_injected: 0,
        corrupted_tails_injected: 0,
        io_errors_injected: 0,
        elapsed_ms: 0,
    };

    let (mut wal, initial, _) = Wal::open(&mut env, wal_path).expect("initial open failed");
    assert!(initial.is_empty());

    let mut durable_oracle: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut in_flight_oracle: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut ops_in_epoch = 0usize;

    for op_idx in 0..total_ops {
        let roll = workload_rng.gen_range(100);
        if roll < 70 {
            let payload_len = 1 + workload_rng.gen_range(MAX_SIM_PAYLOAD as u64) as usize;
            let mut payload = vec![0u8; payload_len];
            workload_rng.fill_bytes(&mut payload);

            let expected_lsn = wal.next_lsn();
            match wal.append(&payload) {
                Ok(lsn) => {
                    assert_eq!(lsn, expected_lsn);
                    in_flight_oracle.push((lsn, payload));
                    report.appended_records += 1;
                }
                Err(IoError::Interrupted) => {
                    report.io_errors_injected += 1;
                    // Write may have partially landed in staged storage; treat as in-flight before crashing.
                    in_flight_oracle.push((expected_lsn, payload));
                    wal = recover_and_verify(
                        &mut env,
                        wal_path,
                        &mut durable_oracle,
                        &mut in_flight_oracle,
                        &mut report,
                    );
                }
                Err(other) => panic!("seed {}: unexpected append error: {}", seed, other),
            }
        } else if roll < 90 {
            match wal.sync() {
                Ok(()) => {
                    report.synced_records += in_flight_oracle.len() as u64;
                    durable_oracle.append(&mut in_flight_oracle);
                }
                Err(IoError::Interrupted) => {
                    report.io_errors_injected += 1;
                    wal = recover_and_verify(
                        &mut env,
                        wal_path,
                        &mut durable_oracle,
                        &mut in_flight_oracle,
                        &mut report,
                    );
                }
                Err(other) => panic!("seed {}: unexpected sync error: {}", seed, other),
            }
        } else {
            wal = recover_and_verify(
                &mut env,
                wal_path,
                &mut durable_oracle,
                &mut in_flight_oracle,
                &mut report,
            );
        }

        ops_in_epoch += 1;
        if let Some(epoch_limit) = rotate_epoch_ops {
            if ops_in_epoch >= epoch_limit && op_idx + 1 < total_ops {
                wal = recover_and_verify(
                    &mut env,
                    wal_path,
                    &mut durable_oracle,
                    &mut in_flight_oracle,
                    &mut report,
                );
                drop(wal);
                env.reset_disk();
                durable_oracle.clear();
                in_flight_oracle.clear();
                let (fresh_wal, fresh_recs, _) =
                    Wal::open(&mut env, wal_path).expect("epoch open failed");
                assert!(fresh_recs.is_empty());
                wal = fresh_wal;
                ops_in_epoch = 0;
                report.epochs += 1;
            }
        }
    }

    // Ensure at least one final sync + crash recovery check on the final state.
    if wal.sync().is_ok() {
        report.synced_records += in_flight_oracle.len() as u64;
        durable_oracle.append(&mut in_flight_oracle);
    }
    let _wal = recover_and_verify(
        &mut env,
        wal_path,
        &mut durable_oracle,
        &mut in_flight_oracle,
        &mut report,
    );

    report.torn_writes_injected = env.torn_writes_injected();
    report.corrupted_tails_injected = env.corrupted_tails_injected();
    report.elapsed_ms = start.elapsed().as_millis();
    report
}

/// Runs the default 250-op epoch-rotated deterministic WAL crash-recovery simulation.
pub fn run_wal_crash_simulation(seed: u64, total_ops: usize) -> SimReport {
    run_wal_crash_simulation_with_options(seed, total_ops, Some(250))
}
