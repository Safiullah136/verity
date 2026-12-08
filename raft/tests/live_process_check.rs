//! Manual check against live replica processes (see run_cluster.sh).
//! Run: cargo test -p raft --test live_process_check -- --ignored --nocapture

use std::thread;
use std::time::Duration;

use raft::RpcClient;

#[test]
#[ignore]
fn live_processes_agree_on_commit() {
    // The run_cluster.sh launched cluster 1 on ports 7001..7003.
    let addrs = ["127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"];

    // Wait for a leader among the live processes.
    let mut leader: Option<std::net::SocketAddr> = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while std::time::Instant::now() < deadline {
        for a in &addrs {
            if let Ok(cli) = RpcClient::new(a.parse().unwrap()).who_is_leader() {
                if let Some(id) = cli {
                    leader = Some(addrs[id as usize - 1].parse().unwrap());
                    break;
                }
            }
        }
        if leader.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let leader = leader.expect("no leader among live processes in 20s");
    println!("leader among live processes found on {leader:?}");

    let cli = RpcClient::new(leader);
    for i in 0..5u32 {
        let idx = cli.submit(format!("proc-{i}").into_bytes()).unwrap();
        assert!(idx > 0, "leader rejected command {i}");
    }

    // All three live replicas must eventually report applied >= 5.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let mut ok = 0;
        for a in &addrs {
            if let Ok(raft::ClientReply::Status { applied, .. }) = RpcClient::new(a.parse().unwrap()).status() {
                if applied >= 5 {
                    ok += 1;
                }
            }
        }
        if ok == 3 {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "replicas not converged: {ok}/3 applied>=5");
        thread::sleep(Duration::from_millis(50));
    }
    println!("all 3 live replicas converged to committed index >= 5");
}