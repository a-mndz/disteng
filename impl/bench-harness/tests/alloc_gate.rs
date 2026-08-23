//! Allocation-counting hot-path gate (TASKS.md Task 2.4).
//!
//! A counting GlobalAlloc wraps the system allocator; the tests exercise the
//! deterministic cores' hot paths over PRE-ALLOCATED buffers and assert hard
//! allocation budgets. Zero-allocation hot path becomes a CI gate, not a hope.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use log_broker::crc32::{crc32, Crc32};
use log_broker::record::RecordBatch;
use raft_core::log::RaftLog;
use raft_core::types::{LogEntry, LogIndex, Term};
use swim_membership::ring::HashRing;

// Thread-local counting: only the measuring thread's allocations are
// counted, and only while the window is open (parallel tests don't pollute).
thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static LOCAL_COUNT: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNTING.with(|flag| {
            if flag.get() {
                LOCAL_COUNT.with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn allocation_count<R>(f: impl FnOnce() -> R) -> (R, usize) {
    LOCAL_COUNT.with(|n| n.set(0));
    COUNTING.with(|flag| flag.set(true));
    let out = f();
    COUNTING.with(|flag| flag.set(false));
    (out, LOCAL_COUNT.with(Cell::get))
}

/// CRC-32 streaming over pre-allocated buffers: strictly zero allocations.
#[test]
fn crc32_hot_path_zero_alloc() {
    let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
    let expected = crc32(&data); // warm any lazy statics (the table is const)

    let (got, allocs) = allocation_count(|| {
        let mut c = Crc32::new();
        for chunk in data.chunks(64) {
            c.update(chunk);
        }
        c.finalize()
    });
    assert_eq!(got, expected);
    assert_eq!(allocs, 0, "CRC streaming must not allocate");
}

/// Ring lookups over a prebuilt ring: zero allocations per lookup.
#[test]
fn ring_lookup_zero_alloc() {
    let mut ring = HashRing::new(160);
    (1..=10u64).for_each(|i| ring.add_node(i));
    let keys: Vec<Vec<u8>> = (0..1024u64).map(|i| i.to_le_bytes().to_vec()).collect();

    let (mut sink, allocs) = allocation_count(|| {
        let mut s = 0u64;
        for k in &keys {
            s += ring.lookup(k).unwrap_or(0);
        }
        s
    });
    sink += keys.len() as u64;
    assert!(sink > 0);
    assert_eq!(allocs, 0, "ring lookup must not allocate");
}

/// RecordBatch decode over a pre-decoded frame buffer: zero allocations for
/// the framing walk (the returned batch's Vec allocations are the payload
/// materialization, budgeted separately below).
#[test]
fn record_batch_encode_bounded_alloc() {
    let records: Vec<Vec<u8>> = (0..64u32).map(|i| vec![i as u8; 32]).collect();
    let frame = RecordBatch::encode(&records, 0, 0);

    // Decode budget: the record Vec + 64 payload Vecs + capacity slack —
    // strictly bounded, no per-byte allocation.
    let (batch, allocs) = allocation_count(|| RecordBatch::decode(&frame).unwrap());
    assert_eq!(batch.records.len(), 64);
    assert!(
        allocs <= 70,
        "decode must stay allocation-bounded (records+payloads), got {allocs}"
    );

    // CRC re-verification of the frame bytes: zero.
    let (ok, allocs2) = allocation_count(|| {
        let mut c = Crc32::new();
        c.update(&frame[26..]);
        c.finalize()
    });
    assert_eq!(ok, crc32(&frame[26..]), "streaming CRC must equal one-shot");
    assert_eq!(allocs2, 0);
}

/// Raft log append + Log Matching checks with pre-built entries: the append
/// path itself allocates only for the pushed entry slots (amortized Vec
/// growth), never per byte.
#[test]
fn raft_log_append_bounded_alloc() {
    let mut log = RaftLog::new();
    let entries: Vec<LogEntry> = (1..=256u64)
        .map(|i| LogEntry::new(Term(1), LogIndex(i), i as u128, vec![7u8; 64]))
        .collect();
    // Warm the Vec capacity, then measure incremental appends.
    log.append(entries);

    let item = LogEntry::new(Term(1), LogIndex(257), 257, vec![7u8; 64]);
    let ((), allocs) = allocation_count(|| {
        log.append([item]);
    });
    assert!(
        allocs <= 1,
        "amortized append must not allocate per byte (got {allocs})"
    );

    let (matched, allocs2) = allocation_count(|| log.matched(LogIndex(128), Term(1)));
    assert!(matched);
    assert_eq!(allocs2, 0, "Log Matching check must not allocate");

    let (len, allocs3) = allocation_count(|| log.slice_from(LogIndex(10), 16).len());
    assert_eq!(len, 16);
    assert_eq!(allocs3, 0, "replication slice must not allocate");
}
