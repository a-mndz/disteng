//! RecordBatch codec — the on-disk framing unit.
//!
//! Layout (all integers little-endian):
//! ```text
//! +--------+--------+-------------+------------+---------+------------------+
//! | magic  | count  | base_offset | first_term | crc32   | records...       |
//! | u16    | u32    | u64         | u64        | u32     | count × (u32 len |
//! | 0x4C42 |        |             |            |         |        + bytes)  |
//! +--------+--------+-------------+------------+---------+------------------+
//! ```
//! The CRC covers every byte AFTER the crc field. A truncated or corrupted
//! frame fails decode with a precise error, which drives recovery semantics
//! (quarantine the tail, keep the valid prefix).

use crate::crc32::{crc32, Crc32};

pub const MAGIC: u16 = 0x4C42;

const HEADER_LEN: usize = 2 + 4 + 8 + 8 + 4; // magic, count, base, term, crc

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordBatch {
    pub base_offset: u64,
    pub first_term: u64,
    pub records: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordError {
    /// Buffer ends inside a frame — the classic torn write.
    Truncated,
    BadMagic,
    CrcMismatch {
        expected: u32,
        actual: u32,
    },
    /// Structurally impossible (record length past the frame, etc.).
    Malformed,
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecordError::Truncated => write!(f, "truncated batch frame"),
            RecordError::BadMagic => write!(f, "bad magic"),
            RecordError::CrcMismatch { expected, actual } => {
                write!(f, "crc mismatch: expected {expected:#x}, got {actual:#x}")
            }
            RecordError::Malformed => write!(f, "malformed batch"),
        }
    }
}

impl std::error::Error for RecordError {}

impl RecordBatch {
    pub fn encode(records: &[Vec<u8>], base_offset: u64, first_term: u64) -> Vec<u8> {
        let mut body = Vec::with_capacity(HEADER_LEN + records.len() * 8);
        body.extend_from_slice(&MAGIC.to_le_bytes());
        body.extend_from_slice(&(records.len() as u32).to_le_bytes());
        body.extend_from_slice(&base_offset.to_le_bytes());
        body.extend_from_slice(&first_term.to_le_bytes());
        let crc_pos = body.len();
        body.extend_from_slice(&0u32.to_le_bytes()); // placeholder
        for r in records {
            body.extend_from_slice(&(r.len() as u32).to_le_bytes());
            body.extend_from_slice(r);
        }
        let crc = crc32(&body[crc_pos + 4..]);
        body[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
        body
    }

    /// Total encoded size for this batch's content (records + header).
    pub fn encoded_len(records: &[Vec<u8>]) -> usize {
        HEADER_LEN + records.iter().map(|r| 4 + r.len()).sum::<usize>()
    }

    pub fn decode(buf: &[u8]) -> Result<RecordBatch, RecordError> {
        if buf.len() < HEADER_LEN {
            return Err(RecordError::Truncated);
        }
        let magic = u16::from_le_bytes([buf[0], buf[1]]);
        if magic != MAGIC {
            return Err(RecordError::BadMagic);
        }
        let count = u32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]) as usize;
        let base_offset = u64::from_le_bytes(buf[6..14].try_into().unwrap());
        let first_term = u64::from_le_bytes(buf[14..22].try_into().unwrap());
        let expected_crc = u32::from_le_bytes(buf[22..26].try_into().unwrap());

        // Structure first (truncation detection), CRC second.
        let mut pos = HEADER_LEN;
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(count);
        for _ in 0..count {
            if pos + 4 > buf.len() {
                return Err(RecordError::Truncated);
            }
            let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + len > buf.len() {
                return Err(RecordError::Truncated);
            }
            spans.push((pos, len));
            pos += len;
        }
        if pos != buf.len() {
            return Err(RecordError::Malformed);
        }

        let mut c = Crc32::new();
        c.update(&buf[26..]);
        let actual = c.finalize();
        if actual != expected_crc {
            return Err(RecordError::CrcMismatch {
                expected: expected_crc,
                actual,
            });
        }

        let records = spans
            .into_iter()
            .map(|(start, len)| buf[start..start + len].to_vec())
            .collect();
        Ok(RecordBatch {
            base_offset,
            first_term,
            records,
        })
    }

    /// Offset just past this batch's last record (`base + count`).
    pub fn next_offset(&self) -> u64 {
        self.base_offset + self.records.len() as u64
    }

    pub fn total_bytes(&self) -> usize {
        Self::encoded_len(&self.records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;

    fn sample(count: usize, seed: u64) -> Vec<Vec<u8>> {
        let mut rng = Rng::seed(seed);
        (0..count).map(|_| rng.payload(64)).collect()
    }

    #[test]
    fn roundtrip_every_size() {
        for n in [0usize, 1, 7, 64] {
            let recs = sample(n, 100 + n as u64);
            let buf = RecordBatch::encode(&recs, 42, 5);
            let back = RecordBatch::decode(&buf).expect("decodes");
            assert_eq!(back.records, recs);
            assert_eq!(back.base_offset, 42);
            assert_eq!(back.first_term, 5);
            assert_eq!(back.next_offset(), 42 + n as u64);
        }
    }

    #[test]
    fn rejects_bad_magic() {
        let buf = RecordBatch::encode(&sample(2, 1), 0, 0);
        let mut bad = buf.clone();
        bad[0] = 0x00;
        assert_eq!(RecordBatch::decode(&bad), Err(RecordError::BadMagic));
    }

    #[test]
    fn rejects_truncated_at_every_prefix() {
        let buf = RecordBatch::encode(&sample(5, 2), 0, 0);
        for cut in 0..buf.len() {
            assert_eq!(
                RecordBatch::decode(&buf[..cut]),
                Err(RecordError::Truncated),
                "prefix of len {cut} must not decode"
            );
        }
    }

    #[test]
    fn rejects_corruption_anywhere_after_header() {
        let buf = RecordBatch::encode(&sample(5, 3), 0, 0);
        for pos in HEADER_LEN..buf.len() {
            let mut bad = buf.clone();
            bad[pos] ^= 0x80;
            assert!(
                RecordBatch::decode(&bad).is_err(),
                "corruption at {pos} must be rejected (CRC or structure)"
            );
        }
    }

    #[test]
    fn encoded_len_is_exact() {
        let recs = sample(9, 4);
        let buf = RecordBatch::encode(&recs, 0, 0);
        assert_eq!(buf.len(), RecordBatch::encoded_len(&recs));
        assert_eq!(buf.len(), RecordBatch::decode(&buf).unwrap().total_bytes());
    }
}
