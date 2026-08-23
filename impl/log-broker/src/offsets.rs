//! Consumer-group offset coordinator with regression protection and a
//! CRC-framed snapshot format.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::Path;

use crate::crc32::crc32;

#[derive(Debug)]
pub enum OffsetError {
    /// Committed offset would move backwards for the group/partition.
    Regression {
        current: u64,
        attempted: u64,
    },
    CorruptSnapshot,
    Io(std::io::Error),
}

impl PartialEq for OffsetError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Regression {
                    current: a,
                    attempted: b,
                },
                Self::Regression {
                    current: c,
                    attempted: d,
                },
            ) => a == c && b == d,
            (Self::CorruptSnapshot, Self::CorruptSnapshot) => true,
            _ => false, // Io errors compare by variant only; not needed in tests
        }
    }
}

impl std::fmt::Display for OffsetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OffsetError::Regression { current, attempted } => {
                write!(f, "offset regression: {current} -> {attempted}")
            }
            OffsetError::CorruptSnapshot => write!(f, "corrupt snapshot"),
            OffsetError::Io(e) => write!(f, "io error: {e}"),
        }
    }
}

impl std::error::Error for OffsetError {}

impl From<io::Error> for OffsetError {
    fn from(e: io::Error) -> Self {
        OffsetError::Io(e)
    }
}

type Key = (String, String, u64);

#[derive(Debug, Default)]
pub struct OffsetCoordinator {
    offsets: HashMap<Key, u64>,
}

impl OffsetCoordinator {
    pub fn new() -> Self {
        OffsetCoordinator::default()
    }

    pub fn commit(
        &mut self,
        group: &str,
        topic: &str,
        partition: u64,
        offset: u64,
    ) -> Result<(), OffsetError> {
        let key = (group.to_string(), topic.to_string(), partition);
        if let Some(&cur) = self.offsets.get(&key) {
            if offset < cur {
                return Err(OffsetError::Regression {
                    current: cur,
                    attempted: offset,
                });
            }
        }
        self.offsets.insert(key, offset);
        Ok(())
    }

    /// Administrative reset (the only path allowed to move backwards).
    pub fn force_reset(&mut self, group: &str, topic: &str, partition: u64, offset: u64) {
        self.offsets
            .insert((group.to_string(), topic.to_string(), partition), offset);
    }

    pub fn fetch(&self, group: &str, topic: &str, partition: u64) -> Option<u64> {
        self.offsets
            .get(&(group.to_string(), topic.to_string(), partition))
            .copied()
    }

    pub fn groups(&self) -> Vec<String> {
        let mut g: Vec<String> = self.offsets.keys().map(|(grp, _, _)| grp.clone()).collect();
        g.sort();
        g.dedup();
        g
    }

    /// Snapshot format: magic u32, count u32, entries (len-prefixed strings,
    /// u64 partition, u64 offset), crc32 trailing over the body.
    pub fn snapshot_to(&self, path: &Path) -> Result<(), OffsetError> {
        let mut body = Vec::new();
        body.extend_from_slice(&0x4F465343u32.to_le_bytes()); // "OFSC"
        body.extend_from_slice(&(self.offsets.len() as u32).to_le_bytes());
        let mut keys: Vec<(&Key, &u64)> = self.offsets.iter().collect();
        keys.sort();
        for ((g, t, p), o) in keys {
            write_str(&mut body, g);
            write_str(&mut body, t);
            body.extend_from_slice(&p.to_le_bytes());
            body.extend_from_slice(&o.to_le_bytes());
        }
        let crc = crc32(&body);
        let mut file = Vec::with_capacity(body.len() + 4);
        file.extend_from_slice(&body);
        file.extend_from_slice(&crc.to_le_bytes());
        fs::write(path, file)?;
        Ok(())
    }

    pub fn restore(path: &Path) -> Result<OffsetCoordinator, OffsetError> {
        let file = fs::read(path)?;
        if file.len() < 8 {
            return Err(OffsetError::CorruptSnapshot);
        }
        let (body, crc_bytes) = file.split_at(file.len() - 4);
        if crc32(body) != u32::from_le_bytes(crc_bytes.try_into().unwrap()) {
            return Err(OffsetError::CorruptSnapshot);
        }
        if body.len() < 8 || u32::from_le_bytes(body[0..4].try_into().unwrap()) != 0x4F465343 {
            return Err(OffsetError::CorruptSnapshot);
        }
        let count = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
        let mut pos = 8usize;
        let mut offsets = HashMap::new();
        for _ in 0..count {
            let g = read_str(body, &mut pos)?;
            let t = read_str(body, &mut pos)?;
            if pos + 16 > body.len() {
                return Err(OffsetError::CorruptSnapshot);
            }
            let p = u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap());
            let o = u64::from_le_bytes(body[pos + 8..pos + 16].try_into().unwrap());
            pos += 16;
            offsets.insert((g, t, p), o);
        }
        Ok(OffsetCoordinator { offsets })
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_str(buf: &[u8], pos: &mut usize) -> Result<String, OffsetError> {
    if *pos + 4 > buf.len() {
        return Err(OffsetError::CorruptSnapshot);
    }
    let len = u32::from_le_bytes(buf[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    if *pos + len > buf.len() {
        return Err(OffsetError::CorruptSnapshot);
    }
    let s = String::from_utf8(buf[*pos..*pos + len].to_vec())
        .map_err(|_| OffsetError::CorruptSnapshot)?;
    *pos += len;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_fetch_and_regress() {
        let mut c = OffsetCoordinator::new();
        assert_eq!(c.fetch("g", "t", 0), None);
        c.commit("g", "t", 0, 10).unwrap();
        assert_eq!(c.fetch("g", "t", 0), Some(10));
        c.commit("g", "t", 0, 11).unwrap();
        assert_eq!(
            c.commit("g", "t", 0, 5),
            Err(OffsetError::Regression {
                current: 11,
                attempted: 5
            })
        );
        c.force_reset("g", "t", 0, 3);
        assert_eq!(c.fetch("g", "t", 0), Some(3));
        assert_eq!(c.groups(), vec!["g".to_string()]);
    }

    #[test]
    fn snapshot_restore_roundtrip() {
        let mut c = OffsetCoordinator::new();
        c.commit("alpha", "orders", 0, 100).unwrap();
        c.commit("alpha", "orders", 1, 250).unwrap();
        c.commit("beta", "payments", 3, 7).unwrap();
        let dir = std::env::temp_dir().join(format!("lb-off-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("snap.bin");
        c.snapshot_to(&path).unwrap();
        let back = OffsetCoordinator::restore(&path).unwrap();
        assert_eq!(back.fetch("alpha", "orders", 1), Some(250));
        assert_eq!(back.fetch("beta", "payments", 3), Some(7));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_detects_corruption() {
        let mut c = OffsetCoordinator::new();
        c.commit("g", "t", 0, 1).unwrap();
        let dir = std::env::temp_dir().join(format!("lb-offc-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("snap2.bin");
        c.snapshot_to(&path).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            OffsetCoordinator::restore(&path),
            Err(OffsetError::CorruptSnapshot)
        ));
        let _ = fs::remove_dir_all(&dir);
    }
}
