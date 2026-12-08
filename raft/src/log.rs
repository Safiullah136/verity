//! The replicated, ordered log of Raft commands.
//!
//! This module is intentionally *pure and boring*: it holds a sequence of
//! [`Entry`]s and exposes the small set of invariants that the rest of Raft relies
//! on. Keeping it free of network and I/O makes it directly tractable for formal
//! verification (see the `verus-proofs` crate, which mirrors these predicates in
//! Verus and proves key properties).

use serde::{Deserialize, Serialize};

/// An index into the log. Raft uses 1-based indices.
pub type LogIndex = u64;

/// The term in which a log entry was received by the leader.
pub type Term = u64;

/// A single command stored in the log, opaque to the consensus layer.
pub type Command = Vec<u8>;

/// A single entry in the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// 1-based index of this entry in the log.
    pub index: LogIndex,
    /// The term in which the entry was originally created.
    pub term: Term,
    /// The command payload.
    pub command: Command,
}

/// Invariant helpers shared by the node state.
impl Entry {
    pub fn new(index: LogIndex, term: Term, command: Command) -> Self {
        Entry { index, term, command }
    }
}

/// An ordered log of entries (not necessarily contiguous, in general Raft avoids
/// gaps by truncating conflicting suffixes).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Log {
    entries: Vec<Entry>,
}

impl Log {
    /// The index just after the last entry (i.e. one past the back of the log).
    /// An empty log has `next_index == 1`.
    pub fn next_index(&self) -> LogIndex {
        self.entries.len() as LogIndex + 1
    }

    /// The index of the last entry, or 0 if the log is empty.
    pub fn last_index(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    /// The term of the last entry, or 0 for an empty log.
    pub fn last_term(&self) -> Term {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    /// The term of the entry at `index`, or 0 if `index` is out of range.
    pub fn term_at(&self, index: LogIndex) -> Term {
        if index == 0 {
            return 0;
        }
        self.entries
            .get((index - 1) as usize)
            .map(|e| e.term)
            .unwrap_or(0)
    }

    /// The entry at `index`.
    pub fn get(&self, index: LogIndex) -> Option<&Entry> {
        if index == 0 {
            return None;
        }
        self.entries.get((index - 1) as usize)
    }

    /// Append an entry to the end of the log.
    pub fn push(&mut self, entry: Entry) {
        debug_assert_eq!(entry.index, self.next_index());
        self.entries.push(entry);
    }

    /// Truncate the log to length `len` entries (dropping indices `len+1..`).
    pub fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }

    /// The number of entries currently stored.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate over all stored entries in order.
    pub fn iter(&self) -> impl Iterator<Item = &Entry> {
        self.entries.iter()
    }

    /// The slice of entries with indices `start_index..` (1-based inclusive).
    pub fn from(&self, start_index: LogIndex) -> &[Entry] {
        if start_index <= 1 {
            &self.entries
        } else {
            let skip = (start_index - 1).min(self.entries.len() as u64) as usize;
            &self.entries[skip..]
        }
    }

    /// Returns true if the entry at `index` exists and has term `term`.
    pub fn matches(&self, index: LogIndex, term: Term) -> bool {
        if index == 0 {
            term == 0
        } else {
            self.get(index).map(|e| e.term == term).unwrap_or(false)
        }
    }

    /// Returns true if the log is empty or the entry at `index` has term `term`.
    /// This is the condition an AppendEntries receiver checks before appending.
    pub fn has_prefix(&self, index: LogIndex, term: Term) -> bool {
        self.matches(index, term)
    }
}

/// A snapshot helper: compact the log up to and including `snapshot_index`.
/// Returns the compacted prefix (for storage / testing) and leaves the log
/// containing entries with index `> snapshot_index`. Only meaningful when the
/// snapshot is taken at a committed index.
pub fn compact(entries: Vec<Entry>, snapshot_index: LogIndex) -> (Vec<Entry>, Log) {
    let keep_from = (snapshot_index as usize).min(entries.len());
    let dropped: Vec<Entry> = entries[..keep_from].to_vec();
    let mut log = Log {
        entries: entries[keep_from..].to_vec(),
    };
    // Rebase nothing here: Raft normally carries last_included_index/term.
    // For our purpose we note the dropped prefix length implicitly.
    log.entries = entries[keep_from..].to_vec();
    (dropped, log)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(i: LogIndex, t: Term) -> Entry {
        Entry::new(i, t, format!("cmd{i}").into_bytes())
    }

    #[test]
    fn empty_log_props() {
        let l = Log::default();
        assert_eq!(l.next_index(), 1);
        assert_eq!(l.last_index(), 0);
        assert_eq!(l.last_term(), 0);
        assert!(l.is_empty());
        assert!(l.matches(0, 0));
        assert!(!l.matches(1, 0));
    }

    #[test]
    fn push_updates_indices() {
        let mut l = Log::default();
        l.push(e(1, 1));
        l.push(e(2, 1));
        l.push(e(3, 2));
        assert_eq!(l.next_index(), 4);
        assert_eq!(l.last_index(), 3);
        assert_eq!(l.last_term(), 2);
        assert_eq!(l.term_at(2), 1);
        assert_eq!(l.len(), 3);
    }

    #[test]
    fn matching_and_truncation() {
        let mut l = Log::default();
        l.push(e(1, 1));
        l.push(e(2, 1));
        l.push(e(3, 2));
        assert!(l.has_prefix(2, 1));
        assert!(!l.has_prefix(2, 2));
        assert!(!l.has_prefix(4, 2));
        l.truncate(2);
        assert_eq!(l.len(), 2);
        assert_eq!(l.next_index(), 3);
    }

    #[test]
    fn from_yields_suffix() {
        let mut l = Log::default();
        l.push(e(1, 1));
        l.push(e(2, 1));
        l.push(e(3, 2));
        let suffix = l.from(2);
        assert_eq!(suffix.len(), 2);
        assert_eq!(suffix[0].index, 2);
    }
}