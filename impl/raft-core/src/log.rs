//! In-memory Raft log with 1-based indexing (`entries[i - 1]` holds index `i`).
//!
//! Compaction/snapshotting is deliberately out of scope for this core (Phase 2+);
//! everything here is the real, complete append/truncate/slice behavior.

use crate::types::{LogEntry, LogIndex, Term};

#[derive(Debug, Clone, Default)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
}

impl RaftLog {
    pub fn new() -> Self {
        RaftLog {
            entries: Vec::new(),
        }
    }

    /// Index of the last entry; `LogIndex(0)` when empty.
    pub fn last_index(&self) -> LogIndex {
        LogIndex(self.entries.len() as u64)
    }

    /// Term of the last entry; `Term(0)` when empty.
    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(Term(0), |e| e.term)
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index.0 == 0 || index.0 > self.entries.len() as u64 {
            None
        } else {
            Some(self.entries[index.0 as usize - 1].term)
        }
    }

    pub fn entry(&self, index: LogIndex) -> Option<&LogEntry> {
        if index.0 == 0 || index.0 > self.entries.len() as u64 {
            None
        } else {
            Some(&self.entries[index.0 as usize - 1])
        }
    }

    /// Append entries. Incoming indices must continue exactly from `last_index + 1`.
    pub fn append(&mut self, entries: impl IntoIterator<Item = LogEntry>) {
        let mut next = self.last_index().0 + 1;
        for e in entries {
            debug_assert_eq!(e.index.0, next, "log append must be contiguous");
            next = next.saturating_add(1);
            self.entries.push(e);
        }
    }

    /// Drop every entry at `index` and beyond (conflict resolution).
    pub fn truncate_from(&mut self, index: LogIndex) {
        if index.0 >= 1 && index.0 <= self.entries.len() as u64 {
            self.entries.truncate(index.0 as usize - 1);
        }
    }

    /// Log Matching check: does our log have `prev_index` carrying `prev_term`?
    /// `prev_index == 0` matches trivially (start of log).
    pub fn matched(&self, prev_index: LogIndex, prev_term: Term) -> bool {
        if prev_index.0 == 0 {
            true
        } else {
            self.term_at(prev_index) == Some(prev_term)
        }
    }

    /// Up to `max` entries starting at `from` (inclusive). Empty when `from`
    /// points past the log — callers treat that as "nothing new to send".
    pub fn slice_from(&self, from: LogIndex, max: usize) -> &[LogEntry] {
        let start = from.0.saturating_sub(1) as usize;
        if start >= self.entries.len() {
            &[]
        } else {
            let end = (start + max).min(self.entries.len());
            &self.entries[start..end]
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &LogEntry> {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// First index of the term that owns `index`, scanning backwards. Used for
    /// conflict-index backtracking: the follower tells the leader the earliest
    /// position it can possibly agree at.
    pub fn first_index_of_term_at(&self, index: LogIndex) -> Option<LogIndex> {
        let term = self.term_at(index)?;
        let mut i = index.0;
        while i > 1 {
            if self.term_at(LogIndex(i - 1)) != Some(term) {
                break;
            }
            i -= 1;
        }
        Some(LogIndex(i))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::LogEntry;

    fn ent(term: u64, index: u64) -> LogEntry {
        LogEntry::new(
            Term(term),
            LogIndex(index),
            index as u128,
            vec![index as u8],
        )
    }

    #[test]
    fn append_and_index() {
        let mut log = RaftLog::new();
        log.append([ent(1, 1), ent(1, 2), ent(2, 3)]);
        assert_eq!(log.last_index(), LogIndex(3));
        assert_eq!(log.last_term(), Term(2));
        assert_eq!(log.term_at(LogIndex(2)), Some(Term(1)));
        assert_eq!(log.term_at(LogIndex(9)), None);
        assert_eq!(log.term_at(LogIndex(0)), None);
    }

    #[test]
    fn truncate_removes_suffix_only() {
        let mut log = RaftLog::new();
        log.append([ent(1, 1), ent(1, 2), ent(2, 3), ent(2, 4)]);
        log.truncate_from(LogIndex(3));
        assert_eq!(log.last_index(), LogIndex(2));
        assert_eq!(log.term_at(LogIndex(3)), None);
        // Truncating beyond the end is a no-op; truncating at 0 is ignored
        // (index 0 does not exist).
        log.truncate_from(LogIndex(99));
        assert_eq!(log.last_index(), LogIndex(2));
        log.truncate_from(LogIndex(0));
        assert_eq!(log.last_index(), LogIndex(2));
    }

    #[test]
    fn matched_semantics() {
        let mut log = RaftLog::new();
        assert!(log.matched(LogIndex(0), Term(0)));
        log.append([ent(1, 1), ent(2, 2)]);
        assert!(log.matched(LogIndex(1), Term(1)));
        assert!(log.matched(LogIndex(2), Term(2)));
        assert!(!log.matched(LogIndex(2), Term(1)));
        assert!(!log.matched(LogIndex(5), Term(1)));
    }

    #[test]
    fn slice_bounded() {
        let mut log = RaftLog::new();
        for i in 1..=10 {
            log.append([ent(1, i)]);
        }
        let s = log.slice_from(LogIndex(3), 4);
        assert_eq!(s.len(), 4);
        assert_eq!(s[0].index, LogIndex(3));
        assert_eq!(s[3].index, LogIndex(6));
        let tail = log.slice_from(LogIndex(9), 4);
        assert_eq!(tail.len(), 2);
        assert!(log.slice_from(LogIndex(11), 4).is_empty());
    }

    #[test]
    fn conflict_backtrack_finds_term_start() {
        let mut log = RaftLog::new();
        log.append([
            ent(1, 1),
            ent(1, 2),
            ent(1, 3),
            ent(2, 4),
            ent(2, 5),
            ent(3, 6),
        ]);
        assert_eq!(log.first_index_of_term_at(LogIndex(5)), Some(LogIndex(4)));
        assert_eq!(log.first_index_of_term_at(LogIndex(4)), Some(LogIndex(4)));
        assert_eq!(log.first_index_of_term_at(LogIndex(3)), Some(LogIndex(1)));
        assert_eq!(log.first_index_of_term_at(LogIndex(1)), Some(LogIndex(1)));
        assert_eq!(log.first_index_of_term_at(LogIndex(7)), None);
    }
}
