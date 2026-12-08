//! The deterministic key/value state machine applied by every replica.
//!
//! The store tracks committed values and also a set of *tentative* writes staged
//! by open distributed transactions. Only the coordinator-committed writes become
//! visible to ordinary reads; tentative writes are isolated per transaction.

use std::collections::{BTreeMap, HashMap};

use crate::command::{KVCommand, KVOp, TransactionCmd};

/// A committed (visible) or tentative (not yet committed) value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueState {
    /// A committed, visible value.
    Committed(String),
    /// A value staged by transaction `txn_id` but not yet made visible to reads.
    Tentative { txn_id: u64, value: String },
}

/// The replicated, deterministic key/value store.
#[derive(Debug, Clone, Default)]
pub struct KVStore {
    committed: BTreeMap<String, String>,
    tentative: HashMap<u64, HashMap<String, String>>,
}

impl KVStore {
    pub fn new() -> Self {
        KVStore::default()
    }

    /// Apply a committed K/V command from the log. Deterministic on every node
    /// with the same input.
    pub fn apply_command(&mut self, cmd: &KVCommand) {
        match cmd {
            KVCommand::Op(op) => self.apply_op(op),
            KVCommand::Multi(ops) => {
                for op in ops {
                    self.apply_op(op);
                }
            }
        }
    }

    fn apply_op(&mut self, op: &KVOp) {
        match op {
            KVOp::Put { key, value } => {
                self.committed.insert(key.clone(), value.clone());
            }
            KVOp::Delete { key } => {
                self.committed.remove(key);
            }
        }
    }

    /// Apply a transaction command from the log.
    pub fn apply_transaction(&mut self, cmd: &TransactionCmd) {
        match cmd {
            TransactionCmd::Prepare { txn_id, writes } => {
                let slot = self.tentative.entry(*txn_id).or_default();
                for (k, v) in writes {
                    slot.insert(k.clone(), v.clone());
                }
            }
            TransactionCmd::Commit { txn_id } => {
                if let Some(slot) = self.tentative.remove(txn_id) {
                    for (k, v) in slot {
                        self.committed.insert(k, v);
                    }
                }
            }
            TransactionCmd::Abort { txn_id } => {
                self.tentative.remove(txn_id);
            }
        }
    }

    /// Read a committed value.
    pub fn get(&self, key: &str) -> Option<&String> {
        self.committed.get(key)
    }

    /// The committed value of `key`, or the tentative value of `txn` if the key
    /// is staged by that transaction and not yet committed.
    pub fn get_for_txn(&self, key: &str, txn: u64) -> Option<String> {
        if let Some(v) = self.committed.get(key) {
            return Some(v.clone());
        }
        if let Some(t) = self.tentative.get(&txn) {
            if let Some(v) = t.get(key) {
                return Some(v.clone());
            }
        }
        None
    }

    /// True if `key` is staged by any uncommitted transaction.
    pub fn is_tentative(&self, key: &str) -> bool {
        self.tentative
            .values()
            .any(|slot| slot.contains_key(key))
    }

    /// All committed entries.
    pub fn entries(&self) -> impl Iterator<Item = (&String, &String)> {
        self.committed.iter()
    }

    pub fn len(&self) -> usize {
        self.committed.len()
    }

    pub fn is_empty(&self) -> bool {
        self.committed.is_empty()
    }

    /// Snapshot of the committed map (useful for equality across replicas).
    pub fn snapshot(&self) -> BTreeMap<String, String> {
        self.committed.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_replay() {
        let mut a = KVStore::new();
        let mut b = KVStore::new();
        let cmds = vec![
            KVCommand::Op(KVOp::Put { key: "x".into(), value: "1".into() }),
            KVCommand::Op(KVOp::Put { key: "y".into(), value: "2".into() }),
            KVCommand::Multi(vec![
                KVOp::Put { key: "z".into(), value: "3".into() },
                KVOp::Delete { key: "x".into() },
            ]),
        ];
        for c in &cmds {
            a.apply_command(c);
            b.apply_command(c);
        }
        assert_eq!(a.snapshot(), b.snapshot());
        assert_eq!(a.get("x"), None);
        assert_eq!(a.get("y").unwrap(), "2");
        assert_eq!(a.get("z").unwrap(), "3");
    }

    #[test]
    fn transactions_isolated_until_commit() {
        let mut s = KVStore::new();
        s.apply_command(&KVCommand::Op(KVOp::Put { key: "a".into(), value: "1".into() }));
        // Stage a tentative write for txn 42.
        s.apply_transaction(&TransactionCmd::Prepare {
            txn_id: 42,
            writes: vec![("b".into(), "9".into())],
        });
        // Not visible to normal reads...
        assert_eq!(s.get("b"), None);
        // ...but visible to the owning txn.
        assert_eq!(s.get_for_txn("b", 42), Some("9".into()));
        // Commit makes it visible.
        s.apply_transaction(&TransactionCmd::Commit { txn_id: 42 });
        assert_eq!(s.get("b").unwrap(), "9");
    }

    #[test]
    fn abort_discards_tentative() {
        let mut s = KVStore::new();
        s.apply_transaction(&TransactionCmd::Prepare { txn_id: 7, writes: vec![("k".into(), "v".into())] });
        assert!(s.is_tentative("k"));
        s.apply_transaction(&TransactionCmd::Abort { txn_id: 7 });
        assert!(!s.is_tentative("k"));
        assert_eq!(s.get("k"), None);
    }
}