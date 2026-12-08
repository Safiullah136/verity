//! Replicated key/value stores, one per logical cluster.
//!
//! A [`cluster::Cluster`] pairs a Raft node with a deterministic key/value state
//! machine. Commands appended to the Raft log are applied to the store; because
//! the store is deterministic and every node applies the same committed log in
//! the same order, all replicas converge to identical state.
//!
//! The design supports three separate clusters (e.g. cluster IDs `1`, `2`, `3`),
//! each sharding a disjoint keyspace, and exposes transactional [KV commands]
//! that the distributed-transaction layer (`dtx`) drives across clusters.

pub mod cluster;
pub mod clusterlike;
pub mod command;
pub mod replicated;
pub mod rpc;
pub mod store;

pub use cluster::{Cluster, Replica};
pub use clusterlike::ClusterLike;
pub use command::{KVCommand, KVOp, TransactionCmd};
pub use replicated::{Backend, ReplicatedGroup};
pub use rpc::{KvMachine, RpcCluster};
pub use store::KVStore;

#[cfg(test)]
mod rpc_tests {
    use super::*;

    #[test]
    fn rpc_cluster_replicates_commands_over_tcp() {
        let c = RpcCluster::new(1, 3).expect("cluster");
        let leader = c.elect(15).expect("leader over TCP");
        assert!((1..=3).contains(&leader));

        for i in 0..4 {
            c.run_command(&KVCommand::Op(KVOp::Put {
                key: format!("r{i}"),
                value: format!("v{i}"),
            }));
        }

        // Wait for replication then confirm each key is readable on every replica.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        for i in 0..4 {
            let key = format!("r{i}");
            loop {
                if c.get(&key).as_deref() == Some(format!("v{i}").as_str()) {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "key {key} not committed");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        // Verify all three replicas converged to the same committed value.
        std::thread::sleep(std::time::Duration::from_millis(50));
        for i in 0..4 {
            for id in 1..=3u32 {
                assert_eq!(
                    c.get_on(id, &format!("r{i}")).as_deref(),
                    Some(format!("v{i}").as_str()),
                    "replica {id} diverged on r{i}"
                );
            }
        }
    }

    #[test]
    fn rpc_cluster_replicates_transaction_commands() {
        let c = RpcCluster::new(2, 3).expect("cluster");
        c.elect(15).expect("leader");
        c.run_transaction(&TransactionCmd::Prepare {
            txn_id: 42,
            writes: vec![("txkey".into(), "txval".into())],
        });
        c.run_transaction(&TransactionCmd::Commit { txn_id: 42 });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while c.get("txkey").as_deref() != Some("txval") {
            assert!(std::time::Instant::now() < deadline, "tx not committed");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // And abort is isolated / discarded.
        c.run_transaction(&TransactionCmd::Prepare {
            txn_id: 7,
            writes: vec![("gone".into(), "x".into())],
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        c.run_transaction(&TransactionCmd::Abort { txn_id: 7 });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(c.get("gone"), None, "aborted write must not be committed");
    }
}