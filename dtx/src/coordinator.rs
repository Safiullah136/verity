//! The transaction coordinator and its two-phase commit protocol.
//!
//! The coordinator is generic over the cluster backend so the *same* 2PC logic
//! drives either the in-memory simulator ([`cluster::Cluster`]) or the real
//! TCP/RPC clusters ([`cluster::RpcCluster`]).
//!
//! The **coordinator itself runs on Raft**: its per-transaction decisions are
//! appended to the coordinator's own replicated Raft group (see [`crate::ledger`])
//! *before* it acts on the data clusters. Thus both layers of the system — data
//! clusters and coordinator — are replicated state machines on Raft.

use std::collections::{BTreeMap, HashSet};
use std::io;

use cluster::command::TransactionCmd;
use cluster::{Backend, ClusterLike, ReplicatedGroup, RpcCluster};

use crate::ledger::{LedgerCommand, LedgerMachine};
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
/// The coordinator keeps a per-transaction ledger replicated as its own Raft
/// group (`self.ledger`). Every decision is appended there — getting Raft
/// consensus — *before* the corresponding message is sent to the data clusters.
/// This makes the coordinator itself a replicated, consensus-secured entity
/// rather than a single in-memory object. It is generic over the data-cluster
/// backend: [`cluster::Cluster`] for the simulator, or [`cluster::RpcCluster`]
/// for the real TCP transport.
pub struct Coordinator<C> {
    /// The three data clusters, indexed by cluster id (1, 2, 3).
    pub clusters: Vec<C>,
    /// The coordinator's own replicated Raft group: an append-only log of
    /// per-transaction decisions. Running it on Raft is exactly what makes the
    /// coordinator fault-tolerant.
    pub ledger: ReplicatedGroup<LedgerMachine>,
}

impl<C: ClusterLike> Coordinator<C> {
    /// Create a coordinator over an arbitrary collection of clusters, backed by
    /// a coordinator Raft group on `ledger_backend` with `ledger_replicas`
    /// replicas.
    pub fn new(clusters: Vec<C>, ledger_backend: Backend, ledger_replicas: u32) -> io::Result<Self> {
        let ledger = ReplicatedGroup::new(
            0, // group id for the coordinator itself
            ledger_replicas,
            ledger_backend,
            &LedgerMachine::new,
        )?;
        Ok(Coordinator { clusters, ledger })
    }

    /// Elect a leader in every data cluster and in the coordinator group.
    pub fn elect_all(&mut self) {
        for c in self.clusters.iter_mut() {
            c.elect();
        }
        self.ledger.elect();
    }

    /// Append a decision to the coordinator's replicated Raft log (reaching
    /// consensus on it) before acting on the data clusters.
    fn decide(&mut self, cmd: &LedgerCommand) -> TxStatus {
        self.ledger.submit(&cmd.encode());
        if self.ledger.leader().is_none() {
            return TxStatus::Failed("coordinator group lost its leader".into());
        }
        TxStatus::Prepared
    }

    /// Execute a distributed transaction with two-phase commit.
    ///
    /// Each phase transition is first appended to the coordinator's Raft log, so
    /// the coordinator's intent is durable/consensus-secured before it touches
    /// the data clusters.
    pub fn execute(&mut self, txn: &Transaction) -> TxStatus {
        let participants: Vec<u32> = txn.participants().into_iter().collect();
        if participants.is_empty() {
            // Vacuous transaction: trivially committed.
            return TxStatus::Committed;
        }
        let grouped = txn.group_by_cluster();

        // ---- Record the beginning of the transaction in the coordinator log. ----
        if let TxStatus::Failed(e) = self.decide(&LedgerCommand::BeginPrepare { txn_id: txn.txn_id }) {
            return TxStatus::Failed(e);
        }

        // ---- Phase 1: prepare on every participant. ----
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

        // ---- Record that all participants prepared. ----
        if let TxStatus::Failed(e) = self.decide(&LedgerCommand::MarkPrepared { txn_id: txn.txn_id }) {
            return TxStatus::Failed(e);
        }

        // ---- Phase 2: decide (commit). ----
        if let TxStatus::Failed(e) = self.decide(&LedgerCommand::Commit { txn_id: txn.txn_id }) {
            return TxStatus::Failed(e);
        }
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

    /// Abort a transaction (after a failure): record the abort decision in the
    /// coordinator log, then abort on every participant.
    pub fn abort(&mut self, txn_id: u64, participants: &[u32]) -> TxStatus {
        if let TxStatus::Failed(e) = self.decide(&LedgerCommand::Abort { txn_id }) {
            return TxStatus::Failed(e);
        }
        for &cid in participants {
            let cluster = &mut self.clusters[(cid - 1) as usize];
            cluster.run_transaction_cmd(&TransactionCmd::Abort { txn_id });
        }
        TxStatus::Aborted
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
/// cluster, with a sim-backed coordinator Raft group of the same size.
pub fn sim_coordinator(replicas_per_cluster: u32) -> Coordinator<cluster::Cluster> {
    let clusters = (1..=NUM_CLUSTERS)
        .map(|i| cluster::Cluster::new(i, replicas_per_cluster))
        .collect();
    let ledger = ReplicatedGroup::new(0, replicas_per_cluster, Backend::Sim, &LedgerMachine::new).expect("ledger");
    Coordinator { clusters, ledger }
}

/// Build a TCP/RPC-backend coordinator over `replicas_per_cluster` replicas per
/// cluster, with an RPC-backed coordinator Raft group of the same size.
pub fn rpc_coordinator(replicas_per_cluster: u32) -> io::Result<Coordinator<RpcCluster>> {
    let clusters = (1..=NUM_CLUSTERS)
        .map(|i| RpcCluster::new(i, replicas_per_cluster))
        .collect::<io::Result<Vec<_>>>()?;
    let ledger = ReplicatedGroup::new(0, replicas_per_cluster, Backend::Rpc, &LedgerMachine::new)?;
    Ok(Coordinator { clusters, ledger })
}