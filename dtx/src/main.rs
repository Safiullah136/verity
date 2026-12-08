//! Demo binary: three Raft clusters with distributed transactions.
//!
//! Usage: `cargo run -p dtx --bin dc [replicas]`
//!
//! Runs the real TCP/RPC backend: every replica of every cluster is its own
//! replicated server on its own ephemeral localhost address (the same code would
//! run on separate machines with explicit addresses). A leader is elected in
//! each of the three clusters, then a set of distributed transactions whose keys
//! are sharded across all three clusters is executed, demonstrating atomic
//! cross-cluster commit over real network RPCs.
//!
//! To also exercise the in-memory simulator backend, see the test suite.

fn main() {
    let replicas: u32 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);

    let mut coordinator = dtx::rpc_coordinator(replicas).expect("rpc coordinator");
    coordinator.elect_all();

    println!("=== Piscou: three raft clusters + distributed transactions ===");
    println!("backend: rpc (TCP), replicas per cluster: {replicas}");

    for c in 1..=3u32 {
        let id = coordinator.cluster_ref(c).leader().unwrap_or(0);
        println!("cluster {c}: leader elected = node {id}");
    }

    // A transfer-style transaction spanning clusters: debit `payer`, credit
    // `payee`. The keys are deliberately named to land on different clusters.
    let mut n = 0;
    for i in 0..3u32 {
        for j in 1..=3u32 {
            let payer = format!("payer-{i}-{j}");
            let payee = format!("payee-{i}-{j}");
            let t = dtx::Transaction::new(
                n + j as u64,
                vec![(payer.clone(), "debit-a".into()), (payee.clone(), "credit-b".into())],
            );
            let status = coordinator.execute(&t);
            println!(
                "txn {} ({} cluster {}, {} cluster {}) -> {:?}",
                n + j as u64,
                payer,
                dtx::hash_cluster(&payer),
                payee,
                dtx::hash_cluster(&payee),
                status
            );
        }
        n += 3;
    }

    // Verify a sample of the writes committed across all three clusters.
    let mut committed = 0;
    for j in 1..=3u32 {
        let payer = format!("payer-0-{j}");
        if coordinator.get(&payer).as_deref() == Some("debit-a") {
            committed += 1;
        }
    }
    println!(
        "sample committed payers on cluster {}: {committed}/3",
        dtx::hash_cluster("payer-0-1")
    );
    println!("done.");
}