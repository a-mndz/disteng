//! CommitLog: the segmented log a broker shard owns. Owns offset assignment,
//! segment rolling, retention (time + total-bytes), capacity bounding, and the
//! group-commit pattern (`append_unflushed` + `flush`).

use std::fmt;
use std::io;
use std::path::PathBuf;

use crate::record::RecordBatch;
use crate::segment::{scan_segment_bases, Segment};

#[derive(Debug, Clone)]
pub struct LogConfig {
    /// `None` ⇒ pure in-memory log (tests, replay determinism).
    pub dir: Option<PathBuf>,
    pub max_segment_bytes: u64,
    pub retention_ms: u64,
    /// Hard cap on total live bytes; appends past it fail `LogFull`.
    pub max_total_bytes: u64,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            dir: None,
            max_segment_bytes: 64 * 1024 * 1024,
            retention_ms: 7 * 24 * 3600 * 1000,
            max_total_bytes: 1024 * 1024 * 1024,
        }
    }
}

#[derive(Debug)]
pub enum LogError {
    LogFull,
    CorruptSegment { segment: u64, position: u64 },
    Io(io::Error),
    OffsetNotFound(u64),
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogError::LogFull => write!(f, "log at configured capacity"),
            LogError::CorruptSegment { segment, position } => {
                write!(f, "corrupt segment {segment} at position {position}")
            }
            LogError::Io(e) => write!(f, "io error: {e}"),
            LogError::OffsetNotFound(o) => write!(f, "offset {o} not found"),
        }
    }
}

impl std::error::Error for LogError {}

impl From<io::Error> for LogError {
    fn from(e: io::Error) -> Self {
        LogError::Io(e)
    }
}

pub struct CommitLog {
    cfg: LogConfig,
    segments: Vec<Segment>,
    next_offset: u64,
}

impl CommitLog {
    pub fn open(cfg: LogConfig) -> Result<CommitLog, LogError> {
        let mut segments = Vec::new();
        let mut next_offset = 0u64;
        match &cfg.dir {
            None => segments.push(Segment::create_in_memory(0)),
            Some(dir) => {
                std::fs::create_dir_all(dir)?;
                let bases = scan_segment_bases(dir)?;
                if bases.is_empty() {
                    segments.push(Segment::open_or_create(dir, 0)?);
                } else {
                    for base in bases {
                        let seg = Segment::open_or_create(dir, base)?;
                        next_offset = next_offset.max(seg.next_offset);
                        segments.push(seg);
                    }
                }
            }
        }
        if next_offset == 0 {
            next_offset = segments.last().map(|s| s.next_offset).unwrap_or(0);
        }
        Ok(CommitLog {
            cfg,
            segments,
            next_offset,
        })
    }

    fn active(&mut self) -> &mut Segment {
        self.segments.last_mut().expect("always one segment")
    }

    fn total_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.size_bytes).sum()
    }

    /// Group-commit friendly append: encodes and writes the batch but leaves
    /// fsync to an explicit [`CommitLog::flush`].
    pub fn append_unflushed(
        &mut self,
        records: Vec<Vec<u8>>,
        now_ms: u64,
    ) -> Result<u64, LogError> {
        if records.is_empty() {
            return Ok(self.next_offset);
        }
        let incoming = RecordBatch::encoded_len(&records) as u64;
        if self.total_bytes() + incoming > self.cfg.max_total_bytes {
            return Err(LogError::LogFull);
        }
        // Roll when the active segment would exceed its size bound.
        let active_bytes = self.segments.last().map(|s| s.size_bytes).unwrap_or(0);
        if active_bytes + incoming > self.cfg.max_segment_bytes {
            let base = self.next_offset;
            let seg = match &self.cfg.dir {
                None => Segment::create_in_memory(base),
                Some(dir) => Segment::open_or_create(dir, base)?,
            };
            self.segments.push(seg);
        }
        let base_offset = self.next_offset;
        let count = records.len() as u32;
        let bytes = RecordBatch::encode(&records, base_offset, 0);
        {
            let seg = self.active();
            seg.append(&bytes, base_offset, count)?;
            seg.last_append_ms = now_ms;
        }
        self.next_offset += u64::from(count);
        self.enforce_retention(now_ms);
        Ok(base_offset)
    }

    /// Plain append = write + fsync (durability before acknowledge).
    pub fn append(&mut self, records: Vec<Vec<u8>>, now_ms: u64) -> Result<u64, LogError> {
        let base = self.append_unflushed(records, now_ms)?;
        self.flush()?;
        Ok(base)
    }

    /// fsync the active segment (file mode). Batch many `append_unflushed`
    /// calls under one flush for group commit.
    pub fn flush(&mut self) -> Result<(), LogError> {
        self.active().sync()?;
        Ok(())
    }

    /// Drop whole closed segments that are too old, or the oldest ones when
    /// over the byte cap. The active segment is never dropped.
    fn enforce_retention(&mut self, now_ms: u64) {
        if self.segments.len() <= 1 {
            return;
        }
        // Time-based: closed segments idle past retention_ms.
        let mut drop_until = 0usize;
        for (i, seg) in self.segments[..self.segments.len() - 1].iter().enumerate() {
            let idle = now_ms.saturating_sub(seg.last_append_ms);
            if idle > self.cfg.retention_ms {
                drop_until = i + 1;
            }
        }
        // Size-based: oldest-first until under the cap.
        let mut total = self.total_bytes();
        let mut i = 0usize;
        while total > self.cfg.max_total_bytes && i < self.segments.len().saturating_sub(1) {
            total -= self.segments[i].size_bytes;
            drop_until = drop_until.max(i + 1);
            i += 1;
        }
        if drop_until > 0 {
            for mut seg in self.segments.drain(..drop_until) {
                let _ = seg.delete_self();
            }
        }
    }

    /// Read the single record at `offset`.
    pub fn read(&mut self, offset: u64) -> Result<Option<Vec<u8>>, LogError> {
        let idx = self
            .segments
            .partition_point(|s| s.base_offset <= offset)
            .saturating_sub(1);
        if idx >= self.segments.len() {
            return Ok(None);
        }
        match self.segments[idx].read_at(offset)? {
            Some(r) => Ok(Some(r)),
            None if idx + 1 < self.segments.len() => {
                self.segments[idx + 1].read_at(offset).map_err(LogError::Io)
            }
            None => Ok(None),
        }
    }

    pub fn last_offset(&self) -> Option<u64> {
        (self.next_offset > 0).then(|| self.next_offset - 1)
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn segments_count(&self) -> usize {
        self.segments.len()
    }

    pub fn bytes_total(&self) -> u64 {
        self.total_bytes()
    }

    pub fn base_offsets(&self) -> Vec<u64> {
        self.segments.iter().map(|s| s.base_offset).collect()
    }
}
