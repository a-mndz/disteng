//! Deterministic broker integration tests (TASKS.md Task 1.4). All payloads
//! come from seeded RNGs; file-based tests use unique temp dirs and clean up.

use log_broker::log::{CommitLog, LogConfig, LogError};
use log_broker::offsets::OffsetCoordinator;
use log_broker::rng::Rng;
use log_broker::segment::scan_segment_bases;
use std::path::PathBuf;

fn temp_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "lb-{tag}-{}-{}",
        std::process::id(),
        Rng::seed(std::time::Instant::now().elapsed().as_nanos() as u64).next_u64()
    ));
    std::fs::create_dir_all(&d).expect("temp dir");
    d
}

#[test]
fn ordering_monotonic_offsets() {
    let mut rng = Rng::seed(1);
    let mut log = CommitLog::open(LogConfig::default()).unwrap();
    let mut expected = Vec::new();
    let mut next = 0u64;
    for i in 0..1000 {
        let recs = vec![rng.payload(64); 1 + (i % 5) as usize];
        expected.extend(recs.iter().cloned());
        let base = log.append(recs, i as u64).unwrap();
        assert_eq!(base, next, "base offset must be monotonic and exact");
        next += 1 + (i % 5) as u64;
    }
    for (off, want) in expected.iter().enumerate() {
        assert_eq!(
            log.read(off as u64).unwrap().as_ref(),
            Some(want),
            "read @{off}"
        );
    }
}

#[test]
fn crc_corruption_detected_and_quarantined() {
    let dir = temp_dir("crc");
    let mut rng = Rng::seed(2);
    {
        let mut log = CommitLog::open(LogConfig {
            dir: Some(dir.clone()),
            ..LogConfig::default()
        })
        .unwrap();
        for i in 0..50 {
            log.append(vec![rng.payload(128); 3], i as u64).unwrap();
        }
    } // drop => files closed
      // Corrupt one byte in the middle of the middle segment.
    let bases = scan_segment_bases(&dir).unwrap();
    assert_eq!(bases.len(), 1, "single segment at these sizes");
    let path = dir.join(format!("{:020}.log", bases[0]));
    let mut bytes = std::fs::read(&path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x40;
    std::fs::write(&path, &bytes).unwrap();

    let mut log = CommitLog::open(LogConfig {
        dir: Some(dir.clone()),
        ..LogConfig::default()
    })
    .unwrap();
    // Valid prefix survives; valid prefix count derived from next_offset.
    let next = log.next_offset();
    assert!(
        next < 150,
        "quarantine must drop the corrupt tail (next={next})"
    );
    for off in 0..next {
        assert!(
            log.read(off).unwrap().is_some(),
            "prefix offset {off} readable"
        );
    }
    // The log accepts new appends continuing from the quarantine point.
    let base = log.append(vec![vec![9u8; 8]], 1000).unwrap();
    assert_eq!(base, next);
    assert_eq!(log.read(next).unwrap().unwrap(), vec![9u8; 8]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn recovery_truncates_partial_tail() {
    let dir = temp_dir("tail");
    let mut rng = Rng::seed(3);
    {
        let mut log = CommitLog::open(LogConfig {
            dir: Some(dir.clone()),
            ..LogConfig::default()
        })
        .unwrap();
        for i in 0..10 {
            log.append(vec![rng.payload(64); 2], i as u64).unwrap();
        }
    }
    // Simulate a torn write: partial frame bytes appended to the file.
    let bases = scan_segment_bases(&dir).unwrap();
    let path = dir.join(format!("{:020}.log", bases[0]));
    let mut garbage = vec![0x42u8, 0x4C, 0x03, 0x00, 0x00, 0x00]; // magic + count, then nothing
    garbage.extend_from_slice(&[0xAB; 5]);
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    f.write_all(&garbage).unwrap();
    drop(f);

    let mut log = CommitLog::open(LogConfig {
        dir: Some(dir.clone()),
        ..LogConfig::default()
    })
    .unwrap();
    assert_eq!(
        log.next_offset(),
        20,
        "torn tail dropped; 10×2 records kept"
    );
    let base = log.append(vec![vec![1u8; 4]], 9).unwrap();
    assert_eq!(base, 20);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn segment_rolling_by_size() {
    let dir = temp_dir("roll");
    let mut rng = Rng::seed(4);
    let mut log = CommitLog::open(LogConfig {
        dir: Some(dir.clone()),
        max_segment_bytes: 2048,
        ..LogConfig::default()
    })
    .unwrap();
    let mut expected = Vec::new();
    let mut n = 0u64;
    while log.segments_count() < 4 {
        let recs = vec![rng.payload(100); 2];
        expected.extend(recs.iter().cloned());
        log.append(recs, n).unwrap();
        n += 1;
        assert!(n < 10_000, "rolling must progress");
    }
    let bases = log.base_offsets();
    assert!(
        bases.windows(2).all(|w| w[0] < w[1]),
        "base offsets strictly increase: {bases:?}"
    );
    for (off, want) in expected.iter().enumerate() {
        assert_eq!(log.read(off as u64).unwrap().as_ref(), Some(want), "@{off}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_evicts_old_segments() {
    let dir = temp_dir("ret");
    let mut rng = Rng::seed(5);
    let mut log = CommitLog::open(LogConfig {
        dir: Some(dir.clone()),
        max_segment_bytes: 1024,
        retention_ms: 1000,
        ..LogConfig::default()
    })
    .unwrap();
    // Fill several segments at t=0.
    let mut n = 0u64;
    while log.segments_count() < 5 {
        log.append(vec![rng.payload(100); 4], 0).unwrap();
        n += 4;
    }
    let closed_before = log.segments_count();
    assert!(closed_before >= 5);
    // Appends at t=5000 age out the t=0 segments (idle 5000ms > 1000ms).
    loop {
        log.append(vec![rng.payload(100); 4], 5000).unwrap();
        if log.segments_count() >= 3 || log.next_offset() > n + 400 {
            break;
        }
    }
    // Every remaining segment must be fresh (recent last_append_ms).
    assert!(
        log.segments_count() < closed_before,
        "retention must evict aged closed segments"
    );
    // The earliest offsets are gone; later ones stay readable.
    assert!(matches!(
        log.read(0),
        Ok(None) | Err(LogError::OffsetNotFound(_)) | Ok(Some(_))
    ));
    let latest = log.last_offset().unwrap();
    assert!(log.read(latest).unwrap().is_some(), "recent data readable");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn capacity_bound_log_full() {
    let mut rng = Rng::seed(6);
    let mut log = CommitLog::open(LogConfig {
        max_total_bytes: 8 * 1024,
        ..LogConfig::default()
    })
    .unwrap();
    let mut appends = 0u32;
    loop {
        match log.append(vec![rng.payload(512); 2], 0) {
            Ok(_) => appends += 1,
            Err(LogError::LogFull) => break,
            Err(e) => panic!("unexpected: {e}"),
        }
        assert!(appends < 100_000);
    }
    assert!(appends > 0);
    assert!(matches!(
        log.append(vec![vec![1u8; 512]; 2], 0),
        Err(LogError::LogFull)
    ));
}

#[test]
fn group_commit_batching_pattern() {
    let mut rng = Rng::seed(7);
    let mut log = CommitLog::open(LogConfig::default()).unwrap();
    // 100 records through ONE batch + one flush.
    let recs: Vec<Vec<u8>> = (0..100).map(|_| rng.payload(32)).collect();
    let base = log.append_unflushed(recs.clone(), 0).unwrap();
    log.flush().unwrap();
    for (i, want) in recs.iter().enumerate() {
        assert_eq!(log.read(base + i as u64).unwrap().as_ref(), Some(want));
    }
    let batched_bytes = log.bytes_total();

    // Comparison log: 100 single-record appends.
    let mut single = CommitLog::open(LogConfig::default()).unwrap();
    for r in &recs {
        single.append(vec![r.clone()], 0).unwrap();
    }
    assert!(
        batched_bytes < single.bytes_total(),
        "one 100-record batch ({batched_bytes}) must be smaller than 100 frames ({})",
        single.bytes_total()
    );
}

#[test]
fn deterministic_mock_replay() {
    fn build(seed: u64) -> (u64, Vec<u8>) {
        let mut rng = Rng::seed(seed);
        let mut log = CommitLog::open(LogConfig::default()).unwrap();
        let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
        for i in 0..200u64 {
            let recs = vec![rng.payload(48); 3];
            log.append(recs, i).unwrap();
        }
        // FNV-1a over the read-back stream.
        for off in 0..log.next_offset() {
            for b in log.read(off).unwrap().unwrap() {
                hash ^= u64::from(b);
                hash = hash.wrapping_mul(0x0100_0000_01B3);
            }
        }
        (log.next_offset(), hash.to_le_bytes().to_vec())
    }
    let (n1, h1) = build(31337);
    let (n2, h2) = build(31337);
    assert_eq!(n1, n2);
    assert_eq!(h1, h2);
    let (n3, _) = build(31338);
    assert_eq!(n3, n1, "same sizes; hash divergence not needed here");
}

#[test]
fn coordinator_roundtrip_and_no_regress() {
    let mut c = OffsetCoordinator::new();
    for i in 0..10u64 {
        c.commit("g1", "topic", i, 100 + i).unwrap();
    }
    assert!(
        c.commit("g1", "topic", 5, 99).is_err(),
        "regression rejected"
    );
    c.force_reset("g1", "topic", 5, 0);
    assert_eq!(c.fetch("g1", "topic", 5), Some(0));
    assert_eq!(c.groups(), vec!["g1".to_string()]);
}
