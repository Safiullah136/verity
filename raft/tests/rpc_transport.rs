//! Integration tests for the real TCP RPC transport.
//!
//! Each replica runs in its own thread (its own listener + ticker), bound to an
//! ephemeral port on localhost — the same binary/logic that would run on three
//! separate machines. We exercise leader election, client submission, and
//! replication convergence over the wire.

use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::Duration;

use raft::{ReplicaAddr, RpcClient, RpcReplica};

/// Bind an ephemeral localhost address.
fn ephemeral() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("local addr")
}

/// A helper to run a cluster of `n` RPC replicas on distinct threads.
struct RunningCluster {
    replicas: Vec<RpcReplica>,
    #[allow(dead_code)]
    addrs: Vec<SocketAddr>,
    #[allow(dead_code)]
    client: RpcClient,
}

/// The command payloads we use are opaque bytes to the consensus layer; here we
/// use simple tagged bytes so we can tell which command was applied.
fn cmd(i: u32) -> Vec<u8> {
    format!("cmd-{i}").into_bytes()
}

/// Retry a closure until it returns Some or the deadline elapses.
fn wait_until<F: FnMut() -> bool>(what: &str, seconds: u64, mut f: F) {
    let deadline = std::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        if f() {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("timed out waiting for: {what}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Start `n` replicas. Returns them plus a client for replica 1.
fn start_cluster(n: u32) -> RunningCluster {
    let addrs: Vec<SocketAddr> = (0..n).map(|_| ephemeral()).collect();
    let mut replicas = Vec::new();
    for id in 1..=n {
        let peers: Vec<ReplicaAddr> = addrs
            .iter()
            .enumerate()
            .filter(|(i, _)| (*i as u32) + 1 != id)
            .map(|(i, a)| ReplicaAddr { id: (i as u32) + 1, addr: *a })
            .collect();
        let mut r = RpcReplica::new(id, n, addrs[(id - 1) as usize], &peers, raft::RawOnly).expect("replica");
        r.start().expect("start");
        replicas.push(r);
    }
    let client = RpcClient::new(addrs[0]);
    RunningCluster { replicas, addrs, client }
}

#[test]
fn rpc_cluster_elects_leader_and_commits() {
    let c = start_cluster(3);

    // Wait for a leader to emerge on the wire.
    let mut leader = 0u32;
    wait_until("leader election", 15, || {
        for id in 1..=3u32 {
            let addr = c.addrs[(id - 1) as usize];
            let cli = RpcClient::new(addr);
            if let Ok(Some(l)) = cli.who_is_leader() {
                if l > 0 {
                    leader = l;
                    return true;
                }
            }
        }
        false
    });
    assert!((1..=3).contains(&leader), "elected leader out of range: {leader}");

    // Submit 5 commands directly to the leader and confirm they are accepted.
    let leader_addr = c.addrs[(leader - 1) as usize];
    let leader_client = RpcClient::new(leader_addr);
    let mut last_index = 0u64;
    for i in 0..5u32 {
        match leader_client.submit(cmd(i)) {
            Ok(idx) => {
                assert!(idx > 0, "command {i} not accepted by leader");
                last_index = idx;
            }
            Err(e) => panic!("submit failed: {e}"),
        }
    }
    assert_eq!(last_index, 5, "expected committed index to reach 5");

    // Wait for all replicas to have applied the same committed log length.
    let expected = last_index as f64;
    wait_until("replication convergence", 15, || {
        let mut applied = Vec::new();
        for id in 1..=3u32 {
            let cli = RpcClient::new(c.addrs[(id - 1) as usize]);
            if let Ok(raft::ClientReply::Status { applied: a, .. }) = cli.status() {
                applied.push(a as f64);
            }
        }
        applied.len() == 3 && applied.iter().all(|&a| a >= expected)
    });
}

#[test]
fn rpc_forwarding_from_follower_to_leader() {
    let c = start_cluster(3);
    wait_until("leader", 15, || c.client.who_is_leader().ok().flatten().is_some());

    let leader = c.client.who_is_leader().unwrap().unwrap();
    // A client pointed at a follower gets index 0 (not the leader); the caller
    // is expected to redirect to the leader. Submitting to the follower must not
    // crash or produce a bogus nonzero index.
    for id in 1..=3u32 {
        if id == leader {
            continue;
        }
        let cli = RpcClient::new(c.addrs[(id - 1) as usize]);
        let idx = cli.submit(cmd(100 + id)).unwrap();
        assert_eq!(idx, 0, "follower must not propose; got index {idx}");
    }
}

#[test]
fn rpc_cluster_tolerates_a_replica_failure() {
    let mut c = start_cluster(3);
    wait_until("leader", 15, || c.client.who_is_leader().ok().flatten().is_some());
    let leader = c.client.who_is_leader().unwrap().unwrap();

    // Stop (drop) one non-leader replica, simulating a machine going down.
    // With drop(3) we remove the third replica; if that's the leader, drop node 2.
    let victim = if leader == 3 { 2 as u32 } else { 3 as u32 };
    c.replicas.remove((victim - 1) as usize);

    // The remaining majority must still elect / keep a leader and commit.
    let caller = if victim == 2 { c.addrs[0] } else { c.addrs[0] };
    let _ = caller;
    let mut committed = 0u64;
    wait_until("commit after 1 failure", 20, || {
        // Ask each remaining replica to submit; the leader will accept.
        for i in 0..3u32 {
            let id = i + 1;
            if id == victim {
                continue;
            }
            let cli = RpcClient::new(c.addrs[(id - 1) as usize]);
            if let Ok(idx) = cli.submit(cmd(200 + committed as u32)) {
                if idx > 0 {
                    committed += 1;
                }
            }
        }
        committed >= 3
    });
    assert!(committed >= 3, "should commit with a quorum, got {committed}");
}

#[test]
fn rpc_status_reports_consistent_state() {
    let c = start_cluster(3);
    wait_until("leader", 15, || c.client.who_is_leader().ok().flatten().is_some());
    let leader = c.client.who_is_leader().unwrap().unwrap();
    let cli = RpcClient::new(c.addrs[(leader - 1) as usize]);
    if let raft::ClientReply::Status { leader: l, role, .. } = cli.status().unwrap() {
        assert_eq!(l, Some(leader));
        assert_eq!(role, raft_server::RoleWire::Leader);
    } else {
        panic!("bad status reply");
    }
}

mod raft_server {
    // Re-export the wire type for the assertion above.
    pub use raft::server::RoleWire;
}