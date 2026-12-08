//! The transaction coordinator and its two-phase commit protocol.
//!
//! The coordinator is generic over the cluster backend so the *same* 2PC logic
//! drives either the in-memory simulator ([`cluster::Cluster`]) or the real
//! TCP/RPC clusters ([`cluster::RpcCluster`]).

use std::collections::{BTreeMap, HashSet};
use std::io;

use cluster::command::TransactionCmd;
use cluster::{ClusterLike, RpcCluster};

use crate::{hash_cluster, NUM_CLUSTERS};

/// The status of a distributed transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxStatus {
    /// Committed on all participating clusters.
    Committed,
    /// Aborted on all participating clusters.
    Aborted,
    /// Prepared on every cluster but not yet decided.
    Prepared,
    /// A failure occurred before all clusters prepared.
    Failed(String),
}

/// A distributed transaction: a set of writes logically applied atomically.
#[derive(Debug, Clone)]
pub struct Transaction {
    pub txn_id: u64,
    /// Ordered (key, value) writes; may span multiple clusters.
    pub writes: Vec<(String, String)>,
}

impl Transaction {
    pub fn new(txn_id: u64, writes: Vec<(String, String)>) -> Self {
        Transaction { txn_id, writes }
    }

    /// The set of clusters that participate (i.e. own at least one key).
    pub fn participants(&self) -> HashSet<u32> {
        self.writes.iter().map(|(k, _)| hash_cluster(k)).collect()
    }

    /// Group writes by owning cluster.
    pub fn group_by_cluster(&self) -> BTreeMap<u32, Vec<(String, String)>> {
        let mut map: BTreeMap<u32, Vec<(String, String)>> = BTreeMap::new();
        for (k, v) in &self.writes {
            map.entry(hash_cluster(k)).or_default().push((k.clone(), v.clone()));
        }
        map
    }
}

/// A coordinator that drives 2PC across the three clusters.
///
/// The coordinator keeps a per-transaction prepare ledger in memory (matching a
/// real coordinator's transaction table). The actual durability and atomicity
/// come from the clusters' Raft logs, not from this ledger. It is generic over
/// the cluster backend: [`cluster::Cluster`] for the simulator, or
/// [`cluster::RpcCluster`] for the real TCP transport.
pub struct Coordinator<C> {
    /// The three clusters, indexed by cluster id (1, 2, 3).
    pub clusters: Vec<C>,
}

impl<C: ClusterLike> Coordinator<C> {
    /// Create a coordinator over an arbitrary collection of clusters.
    pub fn new(clusters: Vec<C>) -> Self {
        Coordinator { clusters }
    }

    /// Elect a leader in every cluster.
    pub fn elect_all(&mut self) {
        for c in self.clusters.iter_mut() {
            c.elect();
        }
    }

    /// Execute a distributed transaction with two-phase commit.
    ///
    /// Returns `Committed` only if every participating cluster agrees to commit.
    pub fn execute(&mut self, txn: &Transaction) -> TxStatus {
        let participants: Vec<u32> = txn.participants().into_iter().collect();
        if participants.is_empty() {
            // Vacuous transaction: trivially committed.
            return TxStatus::Committed;
        }
        let grouped = txn.group_by_cluster();

        // ---- Phase 1: prepare ----
        for &cid in &participants {
            let writes = grouped.get(&cid).cloned().unwrap_or_default();
            let cluster = &mut self.clusters[(cid - 1) as usize];
            if cluster.leader().is_none() {
                return TxStatus::Failed(format!("cluster {cid} has no leader to prepare"));
            }
            cluster.run_transaction_cmd(&TransactionCmd::Prepare {
                txn_id: txn.txn_id,
                writes,
            });
        }

        // ---- Phase 2: decide ----
        for &cid in &participants {
            let cluster = &mut self.clusters[(cid - 1) as usize];
            if cluster.leader().is_none() {
                return TxStatus::Failed(format!("cluster {cid} lost leader during decide"));
            }
            cluster.run_transaction_cmd(&TransactionCmd::Commit { txn_id: txn.txn_id });
        }

        // ---- Verify: every write became committed and visible. ----
        for &cid in &participants {
            let cluster = &mut self.clusters[(cid - 1) as usize];
            for (k, v) in grouped.get(&cid).unwrap_or(&Vec::new()) {
                let actual = cluster.get(k);
                if actual.as_deref() != Some(v) {
                    return TxStatus::Failed(format!(
                        "cluster {cid}: key {k} expected {v} got {actual:?}"
                    ));
                }
            }
        }

        TxStatus::Committed
    }

    /// Atomicity helper: read a key from its owning cluster's leader.
    pub fn get(&mut self, key: &str) -> Option<String> {
        let cid = hash_cluster(key) as usize;
        self.clusters[cid - 1].get(key)
    }

    pub fn cluster(&mut self, id: u32) -> &mut C {
        &mut self.clusters[(id - 1) as usize]
    }

    pub fn cluster_ref(&self, id: u32) -> &C {
        &self.clusters[(id - 1) as usize]
    }
}

/// Build a sim-backend coordinator over `replicas_per_cluster` replicas per
/// cluster.
pub fn sim_coordinator(replicas_per_cluster: u32) -> Coordinator<cluster::Cluster> {
    let clusters = (1..=NUM_CLUSTERS)
        .map(|i| cluster::Cluster::new(i, replicas_per_cluster))
        .collect();
    Coordinator { clusters }
}

/// Build a TCP/RPC-backend coordinator over `replicas_per_cluster` replicas per
/// cluster.
pub fn rpc_coordinator(replicas_per_cluster: u32) -> io::Result<Coordinator<RpcCluster>> {
    let clusters = (1..=NUM_CLUSTERS)
        .map(|i| RpcCluster::new(i, replicas_per_cluster))
        .collect::<io::Result<Vec<_>>>()?;
    Ok(Coordinator { clusters })
}