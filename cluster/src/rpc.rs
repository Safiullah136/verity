//! A fully network-based (RPC/TCP) replicated key/value cluster.
//!
//! This is the counterpart of the [`crate::Cluster`] (simulator-backed) for the
//! real transport: each replica is an [`RpcReplica`] running on its own node
//! and its own TCP address, applying committed commands to a [`KVStore`]. Because
//! the replicas speak only TCP, they can just as easily run in separate
//! processes or machines — the code is identical; only the addresses differ.
//!
//! Clients use an [`RpcClient`] pointed at the leader to submit commands and
//! read committed values.

use std::io;
use std::net::{SocketAddr, TcpListener};

use raft::{Machine, ReplicaAddr, RpcClient, RpcReplica};

use crate::command::{KVCommand, TransactionCmd};
use crate::store::KVStore;

/// The application state machine a replica runs: a [`KVStore`] that decodes
/// committed log payloads as either K/V commands or transaction commands.
#[derive(Default)]
pub struct KvMachine {
    store: KVStore,
}

impl KvMachine {
    pub fn new() -> Self {
        KvMachine { store: KVStore::new() }
    }
}

impl Machine for KvMachine {
    fn apply(&mut self, command: &[u8]) {
        if let Some(kv) = KVCommand::decode(command) {
            self.store.apply_command(&kv);
        } else if let Some(txn) = TransactionCmd::decode(command) {
            self.store.apply_transaction(&txn);
        }
    }

    fn get(&mut self, key: &str) -> Option<String> {
        self.store.get(key).cloned()
    }
}

/// A replicated K/V cluster over real TCP RPCs. One [`RpcReplica`] per node.
pub struct RpcCluster {
    pub cluster_id: u32,
    addrs: Vec<SocketAddr>,
    replicas: Vec<RpcReplica<KvMachine>>,
}

impl RpcCluster {
    /// Create (but do not start) a network cluster of `cluster_size` replicas.
    /// Each replica is bound to an ephemeral localhost port (for tests all in
    /// one process); pass explicit addresses to run across machines.
    pub fn new(cluster_id: u32, cluster_size: u32) -> io::Result<Self> {
        Self::bind_on(cluster_id, cluster_size, |_id| ephemeral())
    }

    /// Create a network cluster whose replicas bind the addresses returned by
    /// `addr_for(id)` (1-based). Use this to pin replicas to specific
    /// hosts/ports.
    pub fn bind_on<F>(cluster_id: u32, cluster_size: u32, addr_for: F) -> io::Result<Self>
    where
        F: Fn(u32) -> SocketAddr,
    {
        let addrs: Vec<SocketAddr> = (1..=cluster_size).map(addr_for).collect();
        let mut replicas = Vec::new();
        for id in 1..=cluster_size {
            let peers: Vec<ReplicaAddr> = addrs
                .iter()
                .enumerate()
                .filter(|(i, _)| (*i as u32) + 1 != id)
                .map(|(i, a)| ReplicaAddr { id: (i as u32) + 1, addr: *a })
                .collect();
            let mut r = RpcReplica::new(id, cluster_size, addrs[(id - 1) as usize], &peers, KvMachine::new())?;
            r.start()?;
            replicas.push(r);
        }
        Ok(RpcCluster { cluster_id, addrs, replicas })
    }

    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addrs
    }

    pub fn size(&self) -> u32 {
        self.replicas.len() as u32
    }

    pub fn replica_addr(&self, id: u32) -> SocketAddr {
        self.addrs[(id - 1) as usize]
    }

    /// Wait until a leader emerges, polling each replica.
    pub fn elect(&self, timeout_secs: u64) -> Option<u32> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
        while std::time::Instant::now() < deadline {
            for id in 1..=self.size() {
                let cli = RpcClient::new(self.addrs[(id - 1) as usize]);
                if let Ok(Some(l)) = cli.who_is_leader() {
                    if (1..=self.size()).contains(&l) {
                        return Some(l);
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        None
    }

    /// The current leader id, or `None`.
    pub fn leader(&self) -> Option<u32> {
        for id in 1..=self.size() {
            let cli = RpcClient::new(self.addrs[(id - 1) as usize]);
            if let Ok(Some(l)) = cli.who_is_leader() {
                if (1..=self.size()).contains(&l) {
                    return Some(l);
                }
            }
        }
        None
    }

    fn leader_client(&self) -> Option<(RpcClient, u32)> {
        let l = self.leader()?;
        Some((RpcClient::new(self.addrs[(l - 1) as usize]), l))
    }

    /// Submit a K/V command via the current leader.
    pub fn run_command(&self, cmd: &KVCommand) {
        let (client, _) = self
            .leader_client()
            .expect("cluster leader required to run_command");
        let _ = client.submit(cmd.encode());
    }

    /// Submit a transaction command (prepare/commit/abort) via the leader.
    pub fn run_transaction(&self, cmd: &TransactionCmd) {
        let (client, _) = self
            .leader_client()
            .expect("cluster leader required to run_transaction");
        let _ = client.submit(cmd.encode());
    }

    /// Read the committed value of a key from the leader.
    pub fn get(&self, key: &str) -> Option<String> {
        let (client, _) = self.leader_client()?;
        client.read(key).ok().flatten()
    }

    /// Read a key from a specific replica (for verifying cross-replica state).
    pub fn get_on(&self, id: u32, key: &str) -> Option<String> {
        let cli = RpcClient::new(self.addrs[(id - 1) as usize]);
        cli.read(key).ok().flatten()
    }

    /// The leader's committed index (0 if none).
    pub fn committed_index(&self) -> u64 {
        if let Some((_, l)) = self.leader_client() {
            let cli = RpcClient::new(self.addrs[(l - 1) as usize]);
            if let Ok(raft::ClientReply::Status { commit_index, .. }) = cli.status() {
                return commit_index;
            }
        }
        0
    }
}

/// Bind an ephemeral localhost address.
fn ephemeral() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("local addr")
}