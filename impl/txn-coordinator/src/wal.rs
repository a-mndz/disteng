//! Durable coordinator write-ahead log: CRC-framed `WalRecord`s behind the
//! `TxnLog` trait, with an in-memory implementation and a write-through file
//! implementation that quarantines corrupt tails on replay (keep the valid
//! prefix — the same contract as the broker's segments).

use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::crc32::crc32;

// ---------------------------------------------------------------- records ---

/// One durable state transition. Decisions are recorded BEFORE the matching
/// effects are emitted (durability before acknowledge).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRecord {
    TxnStarted {
        id: u128,
        participants: Vec<String>,
    },
    PrepareSent {
        id: u128,
    },
    Prepared {
        id: u128,
        participant: String,
    },
    VoteAbort {
        id: u128,
        participant: String,
    },
    DecisionCommit {
        id: u128,
    },
    DecisionAbort {
        id: u128,
    },
    CommittedAck {
        id: u128,
        participant: String,
    },
    AbortedAck {
        id: u128,
        participant: String,
    },
    TxnClosed {
        id: u128,
        error: bool,
    },
    SagaStarted {
        id: u128,
        steps: Vec<(String, String)>,
    },
    SagaStepStarted {
        id: u128,
        step: usize,
    },
    SagaStepDone {
        id: u128,
        step: usize,
    },
    SagaStepFailed {
        id: u128,
        step: usize,
        reason: String,
    },
    SagaCompensationStarted {
        id: u128,
        step: usize,
    },
    SagaCompensationDone {
        id: u128,
        step: usize,
    },
    SagaCompensationFailed {
        id: u128,
        step: usize,
        reason: String,
    },
    SagaDlq {
        id: u128,
        step: usize,
        reason: String,
    },
}

fn tag_of(r: &WalRecord) -> u8 {
    match r {
        WalRecord::TxnStarted { .. } => 1,
        WalRecord::PrepareSent { .. } => 2,
        WalRecord::Prepared { .. } => 3,
        WalRecord::VoteAbort { .. } => 4,
        WalRecord::DecisionCommit { .. } => 5,
        WalRecord::DecisionAbort { .. } => 6,
        WalRecord::CommittedAck { .. } => 7,
        WalRecord::AbortedAck { .. } => 8,
        WalRecord::TxnClosed { .. } => 9,
        WalRecord::SagaStarted { .. } => 10,
        WalRecord::SagaStepStarted { .. } => 11,
        WalRecord::SagaStepDone { .. } => 12,
        WalRecord::SagaStepFailed { .. } => 13,
        WalRecord::SagaCompensationStarted { .. } => 14,
        WalRecord::SagaCompensationDone { .. } => 15,
        WalRecord::SagaCompensationFailed { .. } => 16,
        WalRecord::SagaDlq { .. } => 17,
    }
}

struct Enc(Vec<u8>);
impl Enc {
    fn u8(mut self, v: u8) -> Self {
        self.0.push(v);
        self
    }
    fn u16(mut self, v: u16) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u128(mut self, v: u128) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn b(self, v: bool) -> Self {
        self.u8(u8::from(v))
    }
    fn s(mut self, v: &str) -> Self {
        self.0.extend_from_slice(&(v.len() as u32).to_le_bytes());
        self.0.extend_from_slice(v.as_bytes());
        self
    }
    fn ss(mut self, v: &[(String, String)]) -> Self {
        self.0.extend_from_slice(&(v.len() as u16).to_le_bytes());
        for (a, b) in v {
            self = self.s(a).s(b);
        }
        self
    }
}

struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Dec<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Dec { buf, pos: 0 }
    }
    fn u8(&mut self) -> Result<u8, WalError> {
        if self.pos + 1 > self.buf.len() {
            return Err(WalError::Malformed);
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }
    fn u16(&mut self) -> Result<u16, WalError> {
        if self.pos + 2 > self.buf.len() {
            return Err(WalError::Malformed);
        }
        let v = u16::from_le_bytes(self.buf[self.pos..self.pos + 2].try_into().unwrap());
        self.pos += 2;
        Ok(v)
    }
    fn u128(&mut self) -> Result<u128, WalError> {
        if self.pos + 16 > self.buf.len() {
            return Err(WalError::Malformed);
        }
        let v = u128::from_le_bytes(self.buf[self.pos..self.pos + 16].try_into().unwrap());
        self.pos += 16;
        Ok(v)
    }
    fn b(&mut self) -> Result<bool, WalError> {
        Ok(self.u8()? != 0)
    }
    fn s(&mut self) -> Result<String, WalError> {
        if self.pos + 4 > self.buf.len() {
            return Err(WalError::Malformed);
        }
        let len = u32::from_le_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap()) as usize;
        self.pos += 4;
        if self.pos + len > self.buf.len() {
            return Err(WalError::Malformed);
        }
        let v = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec())
            .map_err(|_| WalError::Malformed)?;
        self.pos += len;
        Ok(v)
    }
    fn ss(&mut self) -> Result<Vec<(String, String)>, WalError> {
        let n = self.u16()? as usize;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let a = self.s()?;
            let b = self.s()?;
            v.push((a, b));
        }
        Ok(v)
    }
}

impl WalRecord {
    pub fn encode(&self) -> Vec<u8> {
        let e = Enc(Vec::new());
        let body = match self {
            WalRecord::TxnStarted { id, participants } => {
                let mut e = e.u8(tag_of(self)).u128(*id);
                e.0.extend_from_slice(&(participants.len() as u32).to_le_bytes());
                for p in participants {
                    e = e.s(p);
                }
                e
            }
            WalRecord::PrepareSent { id } => e.u8(tag_of(self)).u128(*id),
            WalRecord::Prepared { id, participant } => e.u8(tag_of(self)).u128(*id).s(participant),
            WalRecord::VoteAbort { id, participant } => e.u8(tag_of(self)).u128(*id).s(participant),
            WalRecord::DecisionCommit { id } => e.u8(tag_of(self)).u128(*id),
            WalRecord::DecisionAbort { id } => e.u8(tag_of(self)).u128(*id),
            WalRecord::CommittedAck { id, participant } => {
                e.u8(tag_of(self)).u128(*id).s(participant)
            }
            WalRecord::AbortedAck { id, participant } => {
                e.u8(tag_of(self)).u128(*id).s(participant)
            }
            WalRecord::TxnClosed { id, error } => e.u8(tag_of(self)).u128(*id).b(*error),
            WalRecord::SagaStarted { id, steps } => e.u8(tag_of(self)).u128(*id).ss(steps),
            WalRecord::SagaStepStarted { id, step } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16)
            }
            WalRecord::SagaStepDone { id, step } => e.u8(tag_of(self)).u128(*id).u16(*step as u16),
            WalRecord::SagaStepFailed { id, step, reason } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16).s(reason)
            }
            WalRecord::SagaCompensationStarted { id, step } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16)
            }
            WalRecord::SagaCompensationDone { id, step } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16)
            }
            WalRecord::SagaCompensationFailed { id, step, reason } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16).s(reason)
            }
            WalRecord::SagaDlq { id, step, reason } => {
                e.u8(tag_of(self)).u128(*id).u16(*step as u16).s(reason)
            }
        };
        body.0
    }

    pub fn decode(buf: &[u8]) -> Result<WalRecord, WalError> {
        let mut d = Dec::new(buf);
        let tag = d.u8()?;
        let r = match tag {
            1 => {
                let id = d.u128()?;
                if d.pos + 4 > d.buf.len() {
                    return Err(WalError::Malformed);
                }
                let n = u32::from_le_bytes(d.buf[d.pos..d.pos + 4].try_into().unwrap()) as usize;
                d.pos += 4;
                let mut participants = Vec::with_capacity(n);
                for _ in 0..n {
                    participants.push(d.s()?);
                }
                WalRecord::TxnStarted { id, participants }
            }
            2 => WalRecord::PrepareSent { id: d.u128()? },
            3 => WalRecord::Prepared {
                id: d.u128()?,
                participant: d.s()?,
            },
            4 => WalRecord::VoteAbort {
                id: d.u128()?,
                participant: d.s()?,
            },
            5 => WalRecord::DecisionCommit { id: d.u128()? },
            6 => WalRecord::DecisionAbort { id: d.u128()? },
            7 => WalRecord::CommittedAck {
                id: d.u128()?,
                participant: d.s()?,
            },
            8 => WalRecord::AbortedAck {
                id: d.u128()?,
                participant: d.s()?,
            },
            9 => WalRecord::TxnClosed {
                id: d.u128()?,
                error: d.b()?,
            },
            10 => WalRecord::SagaStarted {
                id: d.u128()?,
                steps: d.ss()?,
            },
            11 => WalRecord::SagaStepStarted {
                id: d.u128()?,
                step: d.u16()? as usize,
            },
            12 => WalRecord::SagaStepDone {
                id: d.u128()?,
                step: d.u16()? as usize,
            },
            13 => WalRecord::SagaStepFailed {
                id: d.u128()?,
                step: d.u16()? as usize,
                reason: d.s()?,
            },
            14 => WalRecord::SagaCompensationStarted {
                id: d.u128()?,
                step: d.u16()? as usize,
            },
            15 => WalRecord::SagaCompensationDone {
                id: d.u128()?,
                step: d.u16()? as usize,
            },
            16 => WalRecord::SagaCompensationFailed {
                id: d.u128()?,
                step: d.u16()? as usize,
                reason: d.s()?,
            },
            17 => WalRecord::SagaDlq {
                id: d.u128()?,
                step: d.u16()? as usize,
                reason: d.s()?,
            },
            _ => return Err(WalError::Malformed),
        };
        Ok(r)
    }
}

// ------------------------------------------------------------------ errors ---

#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    /// Frame-level corruption (CRC/magic/structure) at a byte position.
    Corrupt {
        position: u64,
    },
    Malformed,
}

impl std::fmt::Display for WalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalError::Io(e) => write!(f, "io: {e}"),
            WalError::Corrupt { position } => write!(f, "corrupt frame at {position}"),
            WalError::Malformed => write!(f, "malformed record"),
        }
    }
}

impl std::error::Error for WalError {}

impl From<io::Error> for WalError {
    fn from(e: io::Error) -> Self {
        WalError::Io(e)
    }
}

// -------------------------------------------------------------------- log ---

const FRAME_MAGIC: u32 = 0x5458_4E57; // "TXNW"

/// Durable log contract. `append` must make the record durable before
/// returning (or buffer + `sync` per the group-commit caller).
pub trait TxnLog {
    fn append(&mut self, rec: &WalRecord) -> Result<(), WalError>;
    fn replay(&mut self) -> Result<Vec<WalRecord>, WalError>;
    fn sync(&mut self) -> Result<(), WalError>;
}

pub struct InMemoryLog {
    frames: Vec<Vec<u8>>,
}

impl InMemoryLog {
    pub fn new() -> Self {
        InMemoryLog { frames: Vec::new() }
    }
}

impl Default for InMemoryLog {
    fn default() -> Self {
        Self::new()
    }
}

impl TxnLog for InMemoryLog {
    fn append(&mut self, rec: &WalRecord) -> Result<(), WalError> {
        self.frames.push(frame_bytes(&rec.encode()));
        Ok(())
    }

    fn replay(&mut self) -> Result<Vec<WalRecord>, WalError> {
        let mut out = Vec::new();
        for f in &self.frames {
            out.push(WalRecord::decode(&f[12..])?);
        }
        Ok(out)
    }

    fn sync(&mut self) -> Result<(), WalError> {
        Ok(())
    }
}

fn frame_bytes(payload: &[u8]) -> Vec<u8> {
    let mut f = Vec::with_capacity(payload.len() + 12);
    f.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
    f.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    f.extend_from_slice(&crc32(payload).to_le_bytes());
    f.extend_from_slice(payload);
    f
}

pub struct FileLog {
    file: fs::File,
    path: PathBuf,
}

impl FileLog {
    pub fn open(path: &Path) -> io::Result<FileLog> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        Ok(FileLog {
            file,
            path: path.to_path_buf(),
        })
    }
}

impl TxnLog for FileLog {
    fn append(&mut self, rec: &WalRecord) -> Result<(), WalError> {
        let frame = frame_bytes(&rec.encode());
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&frame)?;
        self.file.flush()?;
        Ok(())
    }

    /// Decode frames until the first corrupt/torn one; truncate the file to
    /// the last good frame boundary (quarantine the tail) and return the
    /// valid prefix.
    fn replay(&mut self) -> Result<Vec<WalRecord>, WalError> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut raw = Vec::new();
        self.file.read_to_end(&mut raw)?;
        let mut out = Vec::new();
        let mut pos = 0usize;
        loop {
            if pos == raw.len() {
                return Ok(out);
            }
            if pos + 12 > raw.len() {
                break; // torn header
            }
            let magic = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
            let len = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
            if magic != FRAME_MAGIC || pos + 12 + len > raw.len() {
                break;
            }
            let payload = &raw[pos + 12..pos + 12 + len];
            if crc32(payload) != crc {
                break;
            }
            match WalRecord::decode(payload) {
                Ok(r) => out.push(r),
                Err(_) => break,
            }
            pos += 12 + len;
        }
        // Truncate to the valid prefix.
        let good = pos as u64;
        self.file.set_len(good)?;
        self.file.seek(SeekFrom::Start(good))?;
        let _ = &self.path;
        Ok(out)
    }

    fn sync(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_codec_roundtrip_every_variant() {
        let recs = vec![
            WalRecord::TxnStarted {
                id: 1,
                participants: vec!["a".into(), "b".into()],
            },
            WalRecord::PrepareSent { id: 2 },
            WalRecord::Prepared {
                id: 3,
                participant: "x".into(),
            },
            WalRecord::VoteAbort {
                id: 4,
                participant: "y".into(),
            },
            WalRecord::DecisionCommit { id: 5 },
            WalRecord::DecisionAbort { id: 6 },
            WalRecord::CommittedAck {
                id: 7,
                participant: "z".into(),
            },
            WalRecord::AbortedAck {
                id: 8,
                participant: "w".into(),
            },
            WalRecord::TxnClosed { id: 9, error: true },
            WalRecord::SagaStarted {
                id: 10,
                steps: vec![("s1".into(), "c1".into()), ("s2".into(), "c2".into())],
            },
            WalRecord::SagaStepStarted { id: 11, step: 2 },
            WalRecord::SagaStepDone { id: 12, step: 0 },
            WalRecord::SagaStepFailed {
                id: 13,
                step: 1,
                reason: "boom".into(),
            },
            WalRecord::SagaCompensationStarted { id: 14, step: 1 },
            WalRecord::SagaCompensationDone { id: 15, step: 0 },
            WalRecord::SagaCompensationFailed {
                id: 16,
                step: 1,
                reason: "nope".into(),
            },
            WalRecord::SagaDlq {
                id: 17,
                step: 1,
                reason: "poison".into(),
            },
        ];
        for r in &recs {
            assert_eq!(&WalRecord::decode(&r.encode()).unwrap(), r);
        }
    }

    #[test]
    fn in_memory_log_roundtrip() {
        let mut log = InMemoryLog::new();
        log.append(&WalRecord::DecisionCommit { id: 42 }).unwrap();
        log.append(&WalRecord::TxnClosed {
            id: 42,
            error: false,
        })
        .unwrap();
        assert_eq!(
            log.replay().unwrap(),
            vec![
                WalRecord::DecisionCommit { id: 42 },
                WalRecord::TxnClosed {
                    id: 42,
                    error: false
                },
            ]
        );
    }
}
