//! Distributed transactions across three Raft clusters.
//!
//! The system shards a logical keyspace across three replicated clusters. A
//! [`DistributedTransaction`] writes keys that may live on different clusters and
//! needs to commit **atomically** across all of them: either every key becomes
//! visible or none do.
//!
//! We implement a two-phase commit (2PC) protocol on top of the clusters:
//!
//! 1. **Prepare**: the coordinator stages every key's write on its owning cluster
//!    via a `TransactionCmd::Prepare`. Each cluster keeps the write tentative and
//!    isolated from ordinary reads.
//! 2. **Decide**: if every participate returned success, the coordinator sends
//!    `Commit` to all; otherwise it sends `Abort` to all.
//!
//! Because each cluster is itself a replicated Raft group, a prepare/commit/abort
//! is durable once the cluster's Raft log commits it. The coordinator therefore
//! provides classic 2PC **atomicity** (all sites agree) and **isolation**
//! (tentative writes are invisible until commit). Failure of any single cluster
//! is tolerated by Raft at the replica level.
//!
//! The coordinator also enforces a total `sequence` number per transaction that
//! lets replicas reject stale/lost messages (idempotency & ordering).

pub mod coordinator;
pub mod ledger;
pub mod system;

pub use coordinator::{rpc_coordinator, sim_coordinator, Coordinator, Transaction, TxStatus};
pub use ledger::{LedgerCommand, LedgerMachine, LedgerPhase, LedgerStore};
pub use system::{System, SystemFactory};

/// Number of clusters in the system.
pub const NUM_CLUSTERS: u32 = 3;

/// Choose the owning cluster for a key by a stable hash.
pub fn hash_cluster(key: &str) -> u32 {
    ((fnv1a(key) % NUM_CLUSTERS as u64) + 1) as u32
}

/// FNV-1a 32-bit hash (deterministic across runs).
pub fn fnv1a(input: &str) -> u64 {
    let mut hash: u64 = 0x811c9dc5;
    for b in input.bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_is_stable() {
        let k1 = "account-a";
        let k2 = "account-b";
        assert_eq!(hash_cluster(k1), hash_cluster(k1));
        assert_eq!(hash_cluster(k2), hash_cluster(k2));
        assert!(hash_cluster(k1) >= 1 && hash_cluster(k1) <= 3);
    }
}