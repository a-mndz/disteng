//! Segment: one append-only file (or in-memory buffer) holding RecordBatch
//! frames back-to-back, plus a sparse index (one entry per ~4 KiB) mapping
//! offsets to file positions for batch lookup.

use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::record::{RecordBatch, RecordError};

pub const INDEX_INTERVAL_BYTES: u64 = 4096;

#[derive(Debug)]
pub enum Storage {
    InMemory(Vec<u8>),
    File(fs::File, PathBuf),
}

/// A decoded frame plus its position inside the segment.
#[derive(Debug, Clone)]
pub struct Frame {
    pub position: u64,
    pub batch: RecordBatch,
}

#[derive(Debug)]
pub struct Segment {
    pub base_offset: u64,
    storage: Storage,
    pub size_bytes: u64,
    /// Sorted `(first_offset_in_batch, position)` entries; always begins with
    /// `(base_offset, 0)`.
    pub sparse_index: Vec<(u64, u64)>,
    /// Next offset to assign (base + all appended records so far).
    pub next_offset: u64,
    /// Logical time of the last append (drives retention).
    pub last_append_ms: u64,
    bytes_since_index: u64,
}

fn segment_file_name(base_offset: u64) -> String {
    format!("{base_offset:020}.log")
}

impl Segment {
    pub fn create_in_memory(base_offset: u64) -> Segment {
        Segment {
            base_offset,
            storage: Storage::InMemory(Vec::new()),
            size_bytes: 0,
            sparse_index: vec![(base_offset, 0)],
            next_offset: base_offset,
            last_append_ms: 0,
            bytes_since_index: 0,
        }
    }

    pub fn open_or_create(dir: &Path, base_offset: u64) -> io::Result<Segment> {
        let path = dir.join(segment_file_name(base_offset));
        let exists = path.exists();
        // truncate(false): recovery may need the existing bytes.
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let size = file.metadata()?.len();
        let mut seg = Segment {
            base_offset,
            storage: Storage::File(file, path),
            size_bytes: size,
            sparse_index: Vec::new(),
            next_offset: base_offset,
            last_append_ms: 0,
            bytes_since_index: 0,
        };
        if exists && size > 0 {
            seg.recover()?;
        } else {
            seg.sparse_index.push((base_offset, 0));
        }
        Ok(seg)
    }

    /// Scan the whole segment, decode frames, rebuild the sparse index, and
    /// truncate any corrupt/torn tail. This is the recovery path: keep the
    /// valid prefix, quarantine the rest.
    pub fn recover(&mut self) -> io::Result<()> {
        let bytes = self.read_all_bytes()?;
        let mut frames: Vec<Frame> = Vec::new();
        let mut pos = 0u64;
        while (pos as usize) < bytes.len() {
            let rest = &bytes[pos as usize..];
            match decode_frame(rest) {
                Ok((batch, consumed)) => {
                    frames.push(Frame {
                        position: pos,
                        batch,
                    });
                    pos += consumed as u64;
                }
                Err(RecordError::BadMagic | RecordError::Malformed) => break, // tail garbage
                Err(RecordError::Truncated | RecordError::CrcMismatch { .. }) => break,
            }
        }
        // Rebuild index/offsets from the valid prefix.
        self.sparse_index.clear();
        self.size_bytes = 0;
        self.next_offset = self.base_offset;
        for f in &frames {
            self.index_frame(&f.batch, f.position);
            self.next_offset = f.batch.next_offset();
            self.size_bytes = f.position + f.batch.total_bytes() as u64;
        }
        if self.sparse_index.is_empty() {
            self.sparse_index.push((self.base_offset, 0));
        }
        // Truncate the file to the valid prefix.
        if pos < bytes.len() as u64 {
            self.truncate_to(pos)?;
        }
        Ok(())
    }

    fn index_frame(&mut self, batch: &RecordBatch, position: u64) {
        if self
            .sparse_index
            .last()
            .map(|&(off, _)| off < batch.base_offset)
            .unwrap_or(true)
            && self.bytes_since_index >= INDEX_INTERVAL_BYTES
        {
            self.sparse_index.push((batch.base_offset, position));
            self.bytes_since_index = 0;
        } else if self.sparse_index.is_empty() {
            self.sparse_index.push((batch.base_offset, position));
        }
        self.bytes_since_index += batch.total_bytes() as u64;
    }

    fn truncate_to(&mut self, len: u64) -> io::Result<()> {
        match &mut self.storage {
            Storage::InMemory(buf) => buf.truncate(len as usize),
            Storage::File(f, _) => f.set_len(len)?,
        }
        self.size_bytes = len;
        Ok(())
    }

    pub fn append(&mut self, batch_bytes: &[u8], base_offset: u64, count: u32) -> io::Result<()> {
        debug_assert_eq!(base_offset, self.next_offset);
        match &mut self.storage {
            Storage::InMemory(buf) => buf.extend_from_slice(batch_bytes),
            Storage::File(f, _) => {
                f.seek(SeekFrom::End(0))?;
                f.write_all(batch_bytes)?;
                // Write-through; fsync batching is the group-commit caller's
                // concern (CommitLog::flush).
            }
        }
        // Index bookkeeping uses a lightweight decoded header view.
        if let Ok((batch, _)) = decode_frame(batch_bytes) {
            let position = self.size_bytes;
            self.index_frame(&batch, position);
        }
        self.size_bytes += batch_bytes.len() as u64;
        self.next_offset += u64::from(count);
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        if let Storage::File(f, _) = &mut self.storage {
            f.flush()?;
            f.sync_data()?;
        }
        Ok(())
    }

    fn read_all_bytes(&mut self) -> io::Result<Vec<u8>> {
        match &mut self.storage {
            Storage::InMemory(buf) => Ok(buf.clone()),
            Storage::File(f, _) => {
                f.seek(SeekFrom::Start(0))?;
                let mut out = Vec::new();
                f.read_to_end(&mut out)?;
                Ok(out)
            }
        }
    }

    /// All decodable frames (valid prefix) with their positions.
    pub fn read_frames(&mut self) -> io::Result<Vec<Frame>> {
        let bytes = self.read_all_bytes()?;
        let mut frames = Vec::new();
        let mut pos = 0u64;
        while (pos as usize) < bytes.len() {
            match decode_frame(&bytes[pos as usize..]) {
                Ok((batch, consumed)) => {
                    frames.push(Frame {
                        position: pos,
                        batch,
                    });
                    pos += consumed as u64;
                }
                Err(_) => break,
            }
        }
        Ok(frames)
    }

    /// Fetch the single record at `offset` (linear scan of the ONE batch that
    /// contains it, located via the sparse index binary search).
    pub fn read_at(&mut self, offset: u64) -> io::Result<Option<Vec<u8>>> {
        if offset < self.base_offset || offset >= self.next_offset {
            return Ok(None);
        }
        let start = self
            .sparse_index
            .partition_point(|&(off, _)| off <= offset)
            .saturating_sub(1);
        let (_, mut pos) = self.sparse_index[start];
        loop {
            let bytes = self.read_all_bytes()?;
            if pos as usize >= bytes.len() {
                return Ok(None);
            }
            match decode_frame(&bytes[pos as usize..]) {
                Ok((batch, consumed)) => {
                    if offset >= batch.base_offset && offset < batch.next_offset() {
                        return Ok(Some(
                            batch.records[(offset - batch.base_offset) as usize].clone(),
                        ));
                    }
                    pos += consumed as u64;
                }
                Err(_) => return Ok(None),
            }
        }
    }

    pub fn path(&self) -> Option<&Path> {
        match &self.storage {
            Storage::File(_, p) => Some(p.as_path()),
            Storage::InMemory(_) => None,
        }
    }

    pub fn delete_self(&mut self) -> io::Result<()> {
        if let Storage::File(_, p) = &self.storage {
            fs::remove_file(p)?;
        }
        Ok(())
    }
}

/// Decode one frame from the front of `buf`, returning the batch and the
/// exact number of bytes consumed.
pub fn decode_frame(buf: &[u8]) -> Result<(RecordBatch, usize), RecordError> {
    if buf.len() < 26 {
        return Err(RecordError::Truncated);
    }
    let magic = u16::from_le_bytes([buf[0], buf[1]]);
    if magic != crate::record::MAGIC {
        return Err(RecordError::BadMagic);
    }
    let count = u32::from_le_bytes(buf[2..6].try_into().unwrap()) as usize;
    // Walk record lengths to find the full frame size without decoding.
    let mut pos = 26usize;
    for _ in 0..count {
        if pos + 4 > buf.len() {
            return Err(RecordError::Truncated);
        }
        let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4 + len;
        if pos > buf.len() {
            return Err(RecordError::Truncated);
        }
    }
    let total = pos;
    let batch = RecordBatch::decode(&buf[..total])?;
    Ok((batch, total))
}

/// List segment base offsets present in a directory, sorted ascending.
pub fn scan_segment_bases(dir: &Path) -> io::Result<Vec<u64>> {
    let mut bases = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(".log") {
            if stem.len() == 20 {
                if let Ok(base) = stem.parse::<u64>() {
                    bases.push(base);
                }
            }
        }
    }
    bases.sort_unstable();
    Ok(bases)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_index_binary_search_boundaries() {
        let mut seg = Segment::create_in_memory(100);
        // 20 batches of real size so index entries actually appear.
        for _ in 0..20u64 {
            let recs = vec![vec![7u8; 512]; 8];
            let bytes = RecordBatch::encode(&recs, seg.next_offset, 1);
            seg.append(&bytes, seg.next_offset, recs.len() as u32)
                .unwrap();
        }
        assert!(seg.sparse_index.len() >= 3, "sparse index must stay sparse");
        assert_eq!(seg.sparse_index[0], (100, 0));
        // Every offset resolves.
        for off in 100..seg.next_offset {
            assert!(seg.read_at(off).unwrap().is_some(), "offset {off} missing");
        }
        assert!(seg.read_at(99).unwrap().is_none());
        assert!(seg.read_at(seg.next_offset).unwrap().is_none());
    }
}
