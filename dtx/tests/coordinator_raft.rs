//! Tests that the coordinator itself runs on Raft: its per-transaction decisions
//! are written to a replicated Raft group, so every coordinator replica
//! converges on the same ledger.

use cluster::{Backend, ReplicatedGroup};
use dtx::ledger::{LedgerCommand, LedgerMachine, LedgerPhase};
use dtx::{rpc_coordinator, sim_coordinator, Transaction, TxStatus};

/// Pick two keys on different clusters and a transaction writing both.
fn two_cluster_txn(id: u64) -> Transaction {
    let mut a: String = "a0".into();
    let mut b: String = "b0".into();
    let mut i = 0;
    while dtx::hash_cluster(&a) == dtx::hash_cluster(&b) {
        i += 1;
        a = format!("a{i}");
        b = format!("b{i}");
    }
    Transaction::new(id, vec![(a, "x".to_string()), (b, "y".to_string())])
}

/// Read a coordinator replica's replicated ledger state.
fn ledger_phase(group: &mut ReplicatedGroup<LedgerMachine>, replica: u32, txn: u64) -> Option<LedgerPhase> {
    let s = group.read(replica, &format!("phase:{txn}"))?;
    Some(match s.as_str() {
        "Preparing" => LedgerPhase::Preparing,
        "Prepared" => LedgerPhase::Prepared,
        "CommitDecided" => LedgerPhase::CommitDecided,
        "AbortDecided" => LedgerPhase::AbortDecided,
        other => panic!("unknown phase {other}"),
    })
}

#[test]
fn sim_coordinator_ledger_is_replicated_to_all_replicas() {
    let mut c = sim_coordinator(3);
    c.elect_all();

    let txn = two_cluster_txn(1);
    assert_eq!(c.execute(&txn), TxStatus::Committed);

    // After a committed transaction, every coordinator replica must have
    // "CommitDecided" for that txn (the decision reached consensus on Raft).
    for replica in 1..=3u32 {
        let phase = ledger_phase(&mut c.ledger, replica, txn.txn_id)
            .expect("ledger must record the transaction on every replica");
        assert!(
            phase == LedgerPhase::CommitDecided,
            "coordinator replica {replica} did not settle to CommitDecided, got {phase:?}"
        );
    }
}

#[test]
fn sim_coordinator_ledger_records_abort() {
    let mut c = sim_coordinator(3);
    c.elect_all();

    let txn = two_cluster_txn(2);
    let participants: Vec<u32> = txn.participants().into_iter().collect();
    // Simulate a failure after prepare by aborting: coordinator logs AbortDecided
    // on every replica.
    assert_eq!(c.abort(txn.txn_id, &participants), TxStatus::Aborted);
    for replica in 1..=3u32 {
        let phase = ledger_phase(&mut c.ledger, replica, txn.txn_id).unwrap();
        assert_eq!(phase, LedgerPhase::AbortDecided);
    }
}

#[test]
fn rpc_coordinator_ledger_is_replicated_to_all_replicas() {
    let mut c = rpc_coordinator(3).expect("rpc coordinator");
    c.elect_all();

    let txn = two_cluster_txn(7);
    assert_eq!(c.execute(&txn), TxStatus::Committed);

    // On the RPC backend, the coordinator replicas are real TCP servers; the
    // committed decision must be readable back from each one.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    for replica in 1..=3u32 {
        loop {
            if let Some(phase) = ledger_phase(&mut c.ledger, replica, txn.txn_id) {
                if phase == LedgerPhase::CommitDecided {
                    break;
                }
            }
            assert!(std::time::Instant::now() < deadline, "replica {replica} not settled");
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }
}

#[test]
fn coordinator_group_uses_raft_consensus() {
    // Build a standalone coordinator Raft group directly and confirm it reaches
    // consensus (a single leader) and applies a deterministic ledger.
    let mut group = ReplicatedGroup::<LedgerMachine>::new(9, 3, Backend::Sim, &LedgerMachine::new).unwrap();
    group.elect();
    assert!(group.leader().is_some());
    assert_eq!(group.size(), 3);

    group.submit(&LedgerCommand::BeginPrepare { txn_id: 42 }.encode());
    group.submit(&LedgerCommand::MarkPrepared { txn_id: 42 }.encode());
    group.submit(&LedgerCommand::Commit { txn_id: 42 }.encode());

    for replica in 1..=3u32 {
        let phase = ledger_phase(&mut group, replica, 42).unwrap();
        assert_eq!(phase, LedgerPhase::CommitDecided);
    }
}