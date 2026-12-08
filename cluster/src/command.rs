//! The commands submitted to the replicated state machine of a cluster.
//!
//! These serialize to the same `Vec<u8>` payload used by the Raft log, so a
//! cluster is just a K/V state machine over a Raft log.

use serde::{Deserialize, Serialize};

/// A single key/value operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KVOp {
    /// Sets `key` to `value`.
    Put { key: String, value: String },
    /// Deletes `key`.
    Delete { key: String },
}

/// A batch of operations to apply atomically (as one log entry).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KVCommand {
    /// A single operation.
    Op(KVOp),
    /// Several operations applied together atomically within this cluster.
    Multi(Vec<KVOp>),
}

/// A transaction coordinator's intent, embedded as a command.
///
/// Distributed transactions **prepare** writes on each participating cluster
/// and later **commit** or **abort** them. Clusters keep tentative (uncommitted)
/// writes isolated until the coordinator commits or aborts, so participating
/// replicas stay consistent even though no single cluster sees the whole
/// transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionCmd {
    /// Stage a set of (key, value) writes for a transaction on this cluster.
    /// Returns immediately; the writes are only visible to the owning txn.
    Prepare {
        txn_id: u64,
        writes: Vec<(String, String)>,
    },
    /// Make the staged writes of `txn_id` visible.
    Commit { txn_id: u64 },
    /// Discard the staged writes of `txn_id`.
    Abort { txn_id: u64 },
}

/// Helpers to encode / decode commands as raw log payloads.
impl KVCommand {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("encode KVCommand")
    }
    pub fn decode(bytes: &[u8]) -> Option<KVCommand> {
        bincode::deserialize(bytes).ok()
    }
}

/// Helpers to encode / decode transaction commands as raw log payloads.
impl TransactionCmd {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("encode TransactionCmd")
    }
    pub fn decode(bytes: &[u8]) -> Option<TransactionCmd> {
        bincode::deserialize(bytes).ok()
    }
}