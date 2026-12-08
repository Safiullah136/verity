//! A single standalone replica process for one Raft cluster.
//!
//! Run one process per replica, on as many machines as you like. Each process is
//! told its cluster id, its own id, the TCP address to listen on, and the
//! `id:addr` of every other replica in its cluster. It then runs a replicated K/V
//! replica and accepts client/peer RPCs.
//!
//! Example (three machines, cluster 2):
//!   machine A: cluster/examples/node 2 1 10.0.0.1:7001 2:10.0.0.2:7002 3:10.0.0.3:7003
//!   machine B: cluster/examples/node 2 2 10.0.0.2:7002 1:10.0.0.1:7001 3:10.0.0.3:7003
//!   machine C: cluster/examples/node 2 3 10.0.0.3:7003 1:10.0.0.1:7001 2:10.0.0.2:7002
//!
//! To try it locally on one machine, use distinct ports on 127.0.0.1 and run
//! three processes. The process blocks forever once started.

use std::net::SocketAddr;
use std::process::exit;

use raft::{ReplicaAddr, RpcReplica};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    // Usage: node <cluster_id> <node_id> <listen_addr> <peer:addr>...
    if args.len() < 4 {
        eprintln!("usage: {} <cluster_id> <node_id> <listen_addr> <peer_id:addr>...", args[0]);
        exit(2);
    }
    let _cluster_id: u32 = args[1].parse().expect("cluster id");
    let node_id: u32 = args[2].parse().expect("node id");
    let bind: SocketAddr = args[3].parse().expect("listen address");

    let mut peers: Vec<ReplicaAddr> = Vec::new();
    for a in &args[4..] {
        let (id, addr) = a.split_once(':').expect("peer must be id:addr");
        peers.push(ReplicaAddr {
            id: id.parse().expect("peer id"),
            addr: addr.parse().expect("peer addr"),
        });
    }

    let mut replica = RpcReplica::<cluster::KvMachine>::new(
        node_id,
        peers.len() as u32 + 1,
        bind,
        &peers,
        cluster::KvMachine::new(),
    )
    .expect("create replica");
    replica.set_election_timeout(5);
    replica.start().expect("start replica");
    println!("replica {} listening on {} (cluster peers: {:?})", node_id, bind, peers);
    // Block forever, serving RPCs and advancing consensus on the ticker thread.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}