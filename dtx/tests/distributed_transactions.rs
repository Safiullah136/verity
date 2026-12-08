//! Integration tests for distributed transactions spanning all three clusters.

use cluster::{Cluster, KVCommand, KVOp};
use dtx::{System, SystemFactory, Transaction, TxStatus, NUM_CLUSTERS};

/// A sim-backed system (the deterministic-simulator tests below).
fn sim_system() -> System<Cluster> {
    System::<Cluster>::build(3)
}

/// Find `n` keys that shard to a given cluster.
fn keys_for_cluster(cid: u32, n: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while out.len() < n {
        let k = format!("cluster{cid}-key{i}");
        if dtx::hash_cluster(&k) == cid {
            out.push(k);
        }
        i += 1;
        assert!(i < 1000, "could not find keys for cluster {cid}");
    }
    out
}

/// A transaction that writes one key on *every* cluster. Each transaction uses a
/// distinct key so writes never overwrite one another.
fn all_clusters_txn(id: u64) -> Transaction {
    let mut writes = Vec::new();
    for cid in 1..=NUM_CLUSTERS {
        let k = key_for_cluster(cid, id);
        writes.push((k, format!("txn-{id}")));
    }
    Transaction::new(id, writes)
}

/// Return a stable key that resides on cluster `cid` and is unique per `idx`.
fn key_for_cluster(cid: u32, idx: u64) -> String {
    let mut i = 0u64;
    loop {
        let k = format!("k{cid}-{idx}-{i}");
        if dtx::hash_cluster(&k) == cid {
            return k;
        }
        i += 1;
        assert!(i < 1000, "could not find key for cluster {cid}");
    }
}

#[test]
fn atomic_commit_across_all_three_clusters() {
    let mut sys = sim_system();
    for id in 1..=10u64 {
        let txn = all_clusters_txn(id);
        assert_eq!(sys.run(&txn), TxStatus::Committed, "txn {id} must commit");
    }
    // Every key from every committed transaction must be visible.
    for id in 1..=10u64 {
        let txn = all_clusters_txn(id);
        for (k, v) in &txn.writes {
            assert_eq!(sys.get(k).as_deref(), Some(v.as_str()), "key {k} should be committed");
        }
    }
}

#[test]
fn each_cluster_replicates_txn_writes() {
    let mut sys = sim_system();
    // Commit one transaction writing to all three clusters.
    let txn = all_clusters_txn(77);
    assert_eq!(sys.run(&txn), TxStatus::Committed);

    // For each cluster, verify the leader and *all* its replicas applied the
    // same committed writes (replication within the cluster).
    for cid in 1..=NUM_CLUSTERS {
        let keys: Vec<&String> = txn.writes.iter().filter(|(k, _)| dtx::hash_cluster(k) == cid).map(|(k, _)| k).collect();
        assert!(!keys.is_empty(), "cluster {cid} must be a participant");
        // Snapshot on every replica of this cluster.
        let leader = sys.coordinator.cluster(cid).leader().unwrap_or(1);
        let snap_leader = sys.coordinator.cluster(cid).store_of(leader).snapshot();
        for r in 1..=3u32 {
            let snap = sys.coordinator.cluster(cid).store_of(r).snapshot();
            assert_eq!(snap, snap_leader, "cluster {cid} replica {r} diverged from leader");
        }
    }
}

#[test]
fn concurrent_txns_on_different_clusters_do_not_interfere() {
    // Writes to disjoint keys on different clusters should all commit and not
    // clobber each other, even when interleaved by txn id.
    let mut sys = sim_system();
    for id in 1..=20u64 {
        let txn = all_clusters_txn(id);
        let _ = sys.run(&txn);
    }
    // Verify each key holds exactly its own value.
    for id in 1..=20u64 {
        let txn = all_clusters_txn(id);
        for (k, v) in &txn.writes {
            assert_eq!(sys.get(k).as_deref(), Some(v.as_str()));
        }
    }
}

#[test]
fn direct_kv_ops_coexist_with_transactions() {
    let mut sys = sim_system();
    // An ordinary replicated K/V op.
    let k = keys_for_cluster(1, 1)[0].clone();
    {
        let cluster: &mut Cluster = sys.coordinator.cluster(1);
        cluster.run_command(&KVCommand::Op(KVOp::Put { key: k.clone(), value: "plain".into() }));
    }
    // Then a transaction that also touches cluster 1 on a different key.
    let mut writes = vec![(keys_for_cluster(1, 2)[1].clone(), "tx".to_string())];
    writes.push((keys_for_cluster(2, 1)[0].clone(), "tx2".to_string()));
    let t = Transaction::new(5, writes);
    assert_eq!(sys.run(&t), TxStatus::Committed);
    assert_eq!(sys.get(&k).as_deref(), Some("plain"));
}

#[test]
fn reads_reflect_committed_only() {
    // Simulation: a transaction should not be partially visible. Since our
    // execute() is all-or-nothing and runs to completion, we assert that a
    // committed transaction's write is not visible on any cluster before commit
    // is signalled in a manual 2PC. To observe isolation, we simulate a prepare
    // without commit and verify reads still return the old value.
    let mut sys = sim_system();
    // Baseline committed value via a plain op.
    let k = keys_for_cluster(1, 1)[0].clone();
    let _ = sys.run(&Transaction::new(1, vec![(k.clone(), "old".into())]));

    // Now use the coordinator's cluster to stage a prepare on cluster 1 for a new
    // value WITHOUT committing, and check a read still sees the old committed value.
    let old = sys.get(&k);
    assert_eq!(old.as_deref(), Some("old"));
    sys.coordinator.cluster(1).run_transaction(&cluster::TransactionCmd::Prepare {
        txn_id: 999,
        writes: vec![(k.clone(), "new".into())],
    });
    // Normal reads must still see the committed (old) value: tentative write is invisible.
    assert_eq!(sys.get(&k).as_deref(), Some("old"), "tentative write leaked to reads");
    // Clean up: abort it.
    sys.coordinator.cluster(1).run_transaction(&cluster::TransactionCmd::Abort { txn_id: 999 });
    assert_eq!(sys.get(&k).as_deref(), Some("old"));
}