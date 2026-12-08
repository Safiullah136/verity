//! Top-level system facade: three clusters plus a transaction coordinator.
//!
//! Generic over the backend so the same entry points run on the simulator or
//! the real TCP/RPC transport.

use cluster::{Cluster, ClusterLike, RpcCluster};

use crate::coordinator::{rpc_coordinator, sim_coordinator, Coordinator, Transaction, TxStatus};

/// A full running system: coordinator over three replicated clusters.
pub struct System<C> {
    pub coordinator: Coordinator<C>,
}

impl<C: ClusterLike> System<C> {
    /// Run a distributed transaction.
    pub fn run(&mut self, txn: &Transaction) -> TxStatus {
        self.coordinator.execute(txn)
    }

    /// Read a key (from its owning cluster).
    pub fn get(&mut self, key: &str) -> Option<String> {
        self.coordinator.get(key)
    }

    pub fn cluster_count(&self) -> usize {
        self.coordinator.clusters.len()
    }

    /// Convenience: create a transaction.
    pub fn tx(txn_id: u64, writes: Vec<(&str, &str)>) -> Transaction {
        Transaction::new(
            txn_id,
            writes.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        )
    }
}

/// Builds a ready (leader-elected) system. Implemented per concrete backend so
/// the shared [`System`] impl stays generic and non-overlapping.
pub trait SystemFactory {
    fn build(replicas_per_cluster: u32) -> Self;
}

impl SystemFactory for System<Cluster> {
    /// Simulator-backed system.
    fn build(replicas_per_cluster: u32) -> Self {
        let mut coordinator = sim_coordinator(replicas_per_cluster);
        coordinator.elect_all();
        System { coordinator }
    }
}

impl SystemFactory for System<RpcCluster> {
    /// TCP/RPC-backed system: each of the 3×`replicas_per_cluster` replicas runs
    /// on its own ephemeral localhost address (separate-machines is the same code
    /// with explicit addresses).
    fn build(replicas_per_cluster: u32) -> Self {
        let mut coordinator = rpc_coordinator(replicas_per_cluster).expect("rpc coordinator");
        coordinator.elect_all();
        System { coordinator }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sim_single_cluster_transaction() {
        let mut sys = System::<Cluster>::build(3);
        let t = System::<Cluster>::tx(1, vec![("alpha", "1")]);
        assert_eq!(sys.run(&t), TxStatus::Committed);
        assert_eq!(sys.get("alpha").as_deref(), Some("1"));
    }

    #[test]
    fn sim_cross_cluster_transaction_commits_atomically() {
        let mut sys = System::<Cluster>::build(3);
        let (a, b) = distinct_cluster_keys();
        let t = System::<Cluster>::tx(2, vec![(&a, "x"), (&b, "y")]);
        assert_eq!(sys.run(&t), TxStatus::Committed);
        assert_eq!(sys.get(&a).as_deref(), Some("x"));
        assert_eq!(sys.get(&b).as_deref(), Some("y"));
    }

    #[test]
    fn rpc_system_commits_transactions() {
        let mut sys = System::<RpcCluster>::build(3);
        let (a, b) = distinct_cluster_keys();
        let t = System::<RpcCluster>::tx(1, vec![(&a, "ra"), (&b, "rb")]);
        assert_eq!(sys.run(&t), TxStatus::Committed);
        assert_eq!(sys.get(&a).as_deref(), Some("ra"));
        assert_eq!(sys.get(&b).as_deref(), Some("rb"));
    }

    fn distinct_cluster_keys() -> (String, String) {
        let mut a = "a0".to_string();
        let mut b = "b0".to_string();
        let mut i = 0;
        while crate::hash_cluster(&a) == crate::hash_cluster(&b) {
            i += 1;
            a = format!("a{i}");
            b = format!("b{i}");
            assert!(i < 100, "could not find keys on different clusters");
        }
        (a, b)
    }
}