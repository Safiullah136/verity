//! A runnable simulation of a small Raft cluster.
//!
//! Usage: `cargo run -p raft --example sim`

use raft::sim::SimCluster;

fn main() {
    let mut cluster = SimCluster::new(3);
    // Run long enough for elections to settle and a leader to emerge.
    cluster.run(20);
    let leader = match cluster.leader() {
        Some(l) => l,
        None => {
            println!("no leader elected after 20 ticks");
            return;
        }
    };
    println!("leader elected: node {leader} (term {}, single_leader={})", cluster.node(leader).current_term, cluster.single_leader());

    // Submit a few client commands.
    for i in 0..5 {
        cluster.client(format!("cmd-{i}").into_bytes());
    }
    let leader_commit = cluster.leader_commit();
    println!("after 5 commands, leader commit index = {leader_commit}");

    // Check that at least a quorum of nodes applied the same commands.
    for id in 1..=3u32 {
        let applied = cluster.applied_on(id);
        println!("node {id} applied {} entries, last = {:?}", applied.len(), applied.last().map(|(_, c)| String::from_utf8_lossy(c)));
    }
    let all_same = (1..=3u32).all(|id| {
        cluster.applied_on(id) == cluster.applied_on(1)
    });
    println!("all cluster nodes applied identical command sequence: {all_same}");
}