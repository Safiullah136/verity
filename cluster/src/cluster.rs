//! A replicated key/value cluster: several replicas share one Raft log, and each
//! applies committed entries to its local [`KVStore`].

use raft::sim::SimCluster;

use crate::command::{KVCommand, TransactionCmd};
use crate::store::KVStore;

/// A logical replicated K/V cluster (a single Raft group of `cluster_size`
/// replicas). `cluster_id` distinguishes the three clusters the system spans.
pub struct Cluster {
    pub cluster_id: u32,
    sim: SimCluster,
}

/// A single replica within a cluster (for inspecting per-replica state).
pub struct Replica<'a> {
    pub cluster_id: u32,
    pub node_id: u32,
    sim: &'a mut SimCluster,
}

impl Cluster {
    /// Create a new replicated cluster with `cluster_size` replicas.
    pub fn new(cluster_id: u32, cluster_size: u32) -> Self {
        Cluster {
            cluster_id,
            sim: SimCluster::new(cluster_size),
        }
    }

    /// Drive the cluster until a stable leader is elected.
    pub fn elect(&mut self, ticks: u64) -> Option<u32> {
        self.sim.run(ticks);
        self.sim.leader()
    }

    /// The id of the current leader (if any).
    pub fn leader(&self) -> Option<u32> {
        self.sim.leader()
    }

    /// Submit a committed K/V command, waiting for it to be applied.
    pub fn run_command(&mut self, cmd: &KVCommand) {
        let payload = cmd.encode();
        self.sim.client(payload);
    }

    /// Submit a transaction command (prepare/commit/abort) via the leader.
    pub fn run_transaction(&mut self, cmd: &TransactionCmd) {
        let payload = cmd.encode();
        self.sim.client(payload);
    }

    /// Read the committed value of a key on the leader replica.
    pub fn get(&mut self, key: &str) -> Option<String> {
        self.replica(self.leader().unwrap_or(1)).store_get(key)
    }

    /// The replicated committed snapshot on the leader.
    pub fn snapshot(&mut self) -> std::collections::BTreeMap<String, String> {
        self.replica(self.leader().unwrap_or(1)).store().snapshot()
    }

    /// Access a specific replica.
    pub fn replica(&mut self, node_id: u32) -> Replica<'_> {
        Replica { cluster_id: self.cluster_id, node_id, sim: &mut self.sim }
    }

    /// The leader's committed index (how many commands are durable).
    pub fn committed_index(&self) -> u64 {
        self.sim.leader_commit()
    }

    /// Number of replicas in this cluster.
    pub fn size(&self) -> u32 {
        self.sim.nodes.len() as u32
    }

    pub fn sim(&self) -> &SimCluster {
        &self.sim
    }

    pub fn sim_mut(&mut self) -> &mut SimCluster {
        &mut self.sim
    }

    /// The committed K/V store on a given replica.
    pub fn store_of(&mut self, node_id: u32) -> KVStore {
        // Rebuild the store by replaying the applied commands tracked by the sim.
        // The sim records applied (index, command) payloads; we replay them.
        let mut store = KVStore::new();
        let applied: Vec<Vec<u8>> = self
            .sim
            .applied_on(node_id)
            .iter()
            .map(|(_, c)| c.clone())
            .collect();
        for payload in applied {
            if let Some(kv) = KVCommand::decode(&payload) {
                store.apply_command(&kv);
            } else if let Some(t) = TransactionCmd::decode(&payload) {
                store.apply_transaction(&t);
            }
        }
        store
    }
}

impl<'a> Replica<'a> {
    /// Read the committed value of a key on this replica's store.
    pub fn store_get(&mut self, key: &str) -> Option<String> {
        self.store().get(key).cloned()
    }

    /// Reconstruct this replica's committed state machine.
    pub fn store(&mut self) -> KVStore {
        let mut store = KVStore::new();
        let applied: Vec<Vec<u8>> = self
            .sim
            .applied_on(self.node_id)
            .iter()
            .map(|(_, c)| c.clone())
            .collect();
        for payload in applied {
            if let Some(kv) = KVCommand::decode(&payload) {
                store.apply_command(&kv);
            } else if let Some(t) = TransactionCmd::decode(&payload) {
                store.apply_transaction(&t);
            }
        }
        store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::KVOp;

    #[test]
    fn replicated_writes_converge() {
        let mut c = Cluster::new(1, 3);
        let leader = c.elect(15).expect("leader");
        assert!(leader >= 1);
        for i in 0..4 {
            c.run_command(&KVCommand::Op(KVOp::Put {
                key: format!("k{i}"),
                value: format!("v{i}"),
            }));
        }
assert_eq!(c.committed_index(), 4);
        // All three replicas must converge to identical stores.
        let snap0 = c.store_of(1).snapshot();
        assert_eq!(snap0.len(), 4);
        assert_eq!(c.store_of(2).snapshot(), snap0);
        assert_eq!(c.store_of(3).snapshot(), snap0);
    }

    #[test]
    fn transaction_commands_replicate() {
        let mut c = Cluster::new(2, 3);
        c.elect(15);
        c.run_transaction(&TransactionCmd::Prepare {
            txn_id: 1,
            writes: vec![("x".into(), "q".into())],
        });
        c.run_transaction(&TransactionCmd::Commit { txn_id: 1 });
        let snap = c.snapshot();
        assert_eq!(snap.get("x").unwrap(), "q");
    }
}