//! A common interface over a replicated cluster, so the distributed-transaction
//! coordinator can drive either the in-memory simulator cluster or the real
//! TCP/RPC cluster with one implementation of two-phase commit.

use crate::command::TransactionCmd;
use crate::{Cluster, RpcCluster};

/// The operations the coordinator needs from a cluster.
pub trait ClusterLike {
    /// This cluster's id (1-based, 1..=`NUM_CLUSTERS`).
    fn cluster_id(&self) -> u32;
    /// Block until a leader emerges (deterministic for the simulator, timed poll
    /// for the RPC transport).
    fn elect(&mut self);
    /// The current leader id, or `None`.
    fn leader(&self) -> Option<u32>;
    /// Submit a transaction command (prepare/commit/abort) via the leader.
    fn run_transaction_cmd(&mut self, cmd: &TransactionCmd);
    /// Read the committed value of a key.
    fn get(&mut self, key: &str) -> Option<String>;
}

impl ClusterLike for Cluster {
    fn cluster_id(&self) -> u32 {
        self.cluster_id
    }
    fn elect(&mut self) {
        Cluster::elect(self, 20);
    }
    fn leader(&self) -> Option<u32> {
        Cluster::leader(self)
    }
    fn run_transaction_cmd(&mut self, cmd: &TransactionCmd) {
        self.run_transaction(cmd);
    }
    fn get(&mut self, key: &str) -> Option<String> {
        self.get(key)
    }
}

impl ClusterLike for RpcCluster {
    fn cluster_id(&self) -> u32 {
        self.cluster_id
    }
    fn elect(&mut self) {
        RpcCluster::elect(self, 30);
    }
    fn leader(&self) -> Option<u32> {
        RpcCluster::leader(self)
    }
    fn run_transaction_cmd(&mut self, cmd: &TransactionCmd) {
        RpcCluster::run_transaction(self, cmd);
    }
    fn get(&mut self, key: &str) -> Option<String> {
        RpcCluster::get(self, key)
    }
}