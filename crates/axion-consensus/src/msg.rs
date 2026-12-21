//! Wire message encoding and log types for `axion-consensus`.

use axion_hal::{IoError, IoResult};

pub type NodeId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftMessage {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        term: u64,
        vote_granted: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResp {
        term: u64,
        success: bool,
        match_index: u64,
        conflict_index: u64,
    },
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
    },
    InstallSnapshotResp {
        term: u64,
        match_index: u64,
    },
}

const TAG_REQUEST_VOTE: u8 = 1;
const TAG_REQUEST_VOTE_RESP: u8 = 2;
const TAG_APPEND_ENTRIES: u8 = 3;
const TAG_APPEND_ENTRIES_RESP: u8 = 4;
const TAG_INSTALL_SNAPSHOT: u8 = 5;
const TAG_INSTALL_SNAPSHOT_RESP: u8 = 6;

impl RaftMessage {
    pub fn term(&self) -> u64 {
        match self {
            RaftMessage::RequestVote { term, .. }
            | RaftMessage::RequestVoteResp { term, .. }
            | RaftMessage::AppendEntries { term, .. }
            | RaftMessage::AppendEntriesResp { term, .. }
            | RaftMessage::InstallSnapshot { term, .. }
            | RaftMessage::InstallSnapshotResp { term, .. } => *term,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        match self {
            RaftMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                out.push(TAG_REQUEST_VOTE);
                out.extend_from_slice(&term.to_le_bytes());
                out.extend_from_slice(&candidate_id.to_le_bytes());
                out.extend_from_slice(&last_log_index.to_le_bytes());
                out.extend_from_slice(&last_log_term.to_le_bytes());
            }
            RaftMessage::RequestVoteResp { term, vote_granted } => {
                out.push(TAG_REQUEST_VOTE_RESP);
                out.extend_from_slice(&term.to_le_bytes());
                out.push(u8::from(*vote_granted));
            }
            RaftMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                out.push(TAG_APPEND_ENTRIES);
                out.extend_from_slice(&term.to_le_bytes());
                out.extend_from_slice(&leader_id.to_le_bytes());
                out.extend_from_slice(&prev_log_index.to_le_bytes());
                out.extend_from_slice(&prev_log_term.to_le_bytes());
                out.extend_from_slice(&leader_commit.to_le_bytes());
                out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
                for entry in entries {
                    out.extend_from_slice(&entry.index.to_le_bytes());
                    out.extend_from_slice(&entry.term.to_le_bytes());
                    out.extend_from_slice(&(entry.command.len() as u32).to_le_bytes());
                    out.extend_from_slice(&entry.command);
                }
            }
            RaftMessage::AppendEntriesResp {
                term,
                success,
                match_index,
                conflict_index,
            } => {
                out.push(TAG_APPEND_ENTRIES_RESP);
                out.extend_from_slice(&term.to_le_bytes());
                out.push(u8::from(*success));
                out.extend_from_slice(&match_index.to_le_bytes());
                out.extend_from_slice(&conflict_index.to_le_bytes());
            }
            RaftMessage::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                data,
            } => {
                out.push(TAG_INSTALL_SNAPSHOT);
                out.extend_from_slice(&term.to_le_bytes());
                out.extend_from_slice(&leader_id.to_le_bytes());
                out.extend_from_slice(&last_included_index.to_le_bytes());
                out.extend_from_slice(&last_included_term.to_le_bytes());
                out.extend_from_slice(&(data.len() as u32).to_le_bytes());
                out.extend_from_slice(data);
            }
            RaftMessage::InstallSnapshotResp { term, match_index } => {
                out.push(TAG_INSTALL_SNAPSHOT_RESP);
                out.extend_from_slice(&term.to_le_bytes());
                out.extend_from_slice(&match_index.to_le_bytes());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> IoResult<Self> {
        let mut r = Reader { bytes, pos: 0 };
        let tag = r.read_u8()?;
        let msg = match tag {
            TAG_REQUEST_VOTE => RaftMessage::RequestVote {
                term: r.read_u64()?,
                candidate_id: r.read_u64()?,
                last_log_index: r.read_u64()?,
                last_log_term: r.read_u64()?,
            },
            TAG_REQUEST_VOTE_RESP => RaftMessage::RequestVoteResp {
                term: r.read_u64()?,
                vote_granted: r.read_u8()? != 0,
            },
            TAG_APPEND_ENTRIES => {
                let term = r.read_u64()?;
                let leader_id = r.read_u64()?;
                let prev_log_index = r.read_u64()?;
                let prev_log_term = r.read_u64()?;
                let leader_commit = r.read_u64()?;
                let count = r.read_u32()? as usize;
                let mut entries = Vec::with_capacity(count.min(256));
                for _ in 0..count {
                    let index = r.read_u64()?;
                    let entry_term = r.read_u64()?;
                    let cmd_len = r.read_u32()? as usize;
                    let command = r.read_bytes(cmd_len)?.to_vec();
                    entries.push(LogEntry {
                        index,
                        term: entry_term,
                        command,
                    });
                }
                RaftMessage::AppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                }
            }
            TAG_APPEND_ENTRIES_RESP => RaftMessage::AppendEntriesResp {
                term: r.read_u64()?,
                success: r.read_u8()? != 0,
                match_index: r.read_u64()?,
                conflict_index: r.read_u64()?,
            },
            TAG_INSTALL_SNAPSHOT => {
                let term = r.read_u64()?;
                let leader_id = r.read_u64()?;
                let last_included_index = r.read_u64()?;
                let last_included_term = r.read_u64()?;
                let data_len = r.read_u32()? as usize;
                let data = r.read_bytes(data_len)?.to_vec();
                RaftMessage::InstallSnapshot {
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    data,
                }
            }
            TAG_INSTALL_SNAPSHOT_RESP => RaftMessage::InstallSnapshotResp {
                term: r.read_u64()?,
                match_index: r.read_u64()?,
            },
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unknown RaftMessage tag: {other}"
                )))
            }
        };
        if r.pos != bytes.len() {
            return Err(IoError::InvalidInput(
                "trailing bytes in RaftMessage".to_string(),
            ));
        }
        Ok(msg)
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn read_bytes(&mut self, len: usize) -> IoResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| IoError::InvalidInput("message read overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(IoError::UnexpectedEof);
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> IoResult<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u32(&mut self) -> IoResult<u32> {
        Ok(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> IoResult<u64> {
        Ok(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_raft_message_roundtrip() {
        let msgs = vec![
            RaftMessage::RequestVote {
                term: 5,
                candidate_id: 2,
                last_log_index: 12,
                last_log_term: 4,
            },
            RaftMessage::RequestVoteResp {
                term: 5,
                vote_granted: true,
            },
            RaftMessage::AppendEntries {
                term: 6,
                leader_id: 1,
                prev_log_index: 10,
                prev_log_term: 5,
                entries: vec![LogEntry {
                    index: 11,
                    term: 6,
                    command: b"set x=1".to_vec(),
                }],
                leader_commit: 9,
            },
            RaftMessage::AppendEntriesResp {
                term: 6,
                success: false,
                match_index: 0,
                conflict_index: 8,
            },
            RaftMessage::InstallSnapshot {
                term: 7,
                leader_id: 1,
                last_included_index: 40,
                last_included_term: 6,
                data: vec![1, 2, 3, 4, 5],
            },
            RaftMessage::InstallSnapshotResp {
                term: 7,
                match_index: 40,
            },
        ];

        for m in msgs {
            let encoded = m.encode();
            let decoded = RaftMessage::decode(&encoded).unwrap();
            assert_eq!(m, decoded);
        }
    }

    #[test]
    fn test_raft_message_decoder_fuzz_never_panics() {
        let mut rng = axion_hal::DeterministicRng::new(0xF00D_0427);
        for _ in 0..5_000u64 {
            let len = rng.gen_range(160) as usize;
            let mut bytes = vec![0u8; len];
            rng.fill_bytes(&mut bytes);
            let _ = RaftMessage::decode(&bytes);
        }

        let seeds = [
            RaftMessage::RequestVote {
                term: 5,
                candidate_id: 2,
                last_log_index: 12,
                last_log_term: 4,
            },
            RaftMessage::AppendEntries {
                term: 6,
                leader_id: 1,
                prev_log_index: 10,
                prev_log_term: 5,
                entries: vec![LogEntry {
                    index: 11,
                    term: 6,
                    command: b"set x=1".to_vec(),
                }],
                leader_commit: 9,
            },
            RaftMessage::InstallSnapshot {
                term: 7,
                leader_id: 1,
                last_included_index: 40,
                last_included_term: 6,
                data: vec![1, 2, 3, 4],
            },
        ];
        for seed in seeds {
            let encoded = seed.encode();
            for _ in 0..200u64 {
                let mut mutated = encoded.clone();
                let idx = rng.gen_range(mutated.len() as u64) as usize;
                mutated[idx] ^= (1 + rng.gen_range(255)) as u8;
                let _ = RaftMessage::decode(&mutated);
            }
        }
    }
}
