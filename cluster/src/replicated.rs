//! A generic replicated Raft group.
//!
//! [`ReplicatedGroup<M>`] is a Raft log of raw byte commands whose state machine
//! is `M`. It abstracts the two transports so that *any* replicated group — a
//! data cluster, or (crucially) the distributed-transaction coordinator's own
//! decision log — is "a replicated state machine on Raft", with the exact same
//! consensus guarantees. The coordinator uses this so it too runs on Raft rather
//! than as a single in-memory object.
//!
//! Backends:
//! * [`Sim`](Backend::Sim) — an in-memory, deterministic [`raft::sim::SimCluster`].
//! * [`Rpc`](Backend::Rpc) — a set of threaded TCP replicas, one per node.

use std::io;
use std::net::{SocketAddr, TcpListener};

use raft::{Machine, NodeId, ReplicaAddr, RpcClient, RpcReplica, SimCluster};

/// Which transport a [`ReplicatedGroup`] runs on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Backend {
    /// Threadless, deterministic simulator.
    Sim,
    /// Threaded TCP replicas (each on its own address; separate machines possible).
    Rpc,
}

/// A replicated Raft group applying raw commands through machine `M`.
pub struct ReplicatedGroup<M: Machine> {
    pub group_id: u32,
    backend: Backend,
    sim: Option<SimCluster>,
    rpc: Option<Vec<RpcReplica<M>>>,
    addrs: Vec<SocketAddr>,
}

impl<M: Machine + Default> ReplicatedGroup<M> {
    fn ephemeral() -> SocketAddr {
        TcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral")
            .local_addr()
            .expect("local addr")
    }

    /// Build a new (un-elected) replicated group on a given backend with
    /// `size` replicas. `make_machine` creates the initial state machine for
    /// each replica.
    pub fn new(group_id: u32, size: u32, backend: Backend, make_machine: &impl Fn() -> M) -> io::Result<Self> {
        match backend {
            Backend::Sim => {
                let sim = SimCluster::new(size);
                Ok(ReplicatedGroup { group_id, backend, sim: Some(sim), rpc: None, addrs: vec![] })
            }
            Backend::Rpc => {
                let addrs: Vec<SocketAddr> = (0..size).map(|_| Self::ephemeral()).collect();
                let mut rpc = Vec::new();
                for id in 1..=size {
                    let peers: Vec<ReplicaAddr> = addrs
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| (*i as u32) + 1 != id)
                        .map(|(i, a)| ReplicaAddr { id: (i as u32) + 1, addr: *a })
                        .collect();
                    let mut r = RpcReplica::new(id, size, addrs[(id - 1) as usize], &peers, make_machine())?;
                    r.start()?;
                    rpc.push(r);
                }
                Ok(ReplicatedGroup { group_id, backend, sim: None, rpc: Some(rpc), addrs })
            }
        }
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    pub fn size(&self) -> u32 {
        match self.backend {
            Backend::Sim => self.sim.as_ref().unwrap().nodes.len() as u32,
            Backend::Rpc => self.rpc.as_ref().unwrap().len() as u32,
        }
    }

    /// Elect a leader, waiting as needed.
    pub fn elect(&mut self) {
        match self.backend {
            Backend::Sim => {
                let sim = self.sim.as_mut().unwrap();
                sim.run(20);
            }
            Backend::Rpc => {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
                while std::time::Instant::now() < deadline {
                    if self.leader().is_some() {
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
            }
        }
    }

    /// The current leader id, or `None`.
    pub fn leader(&self) -> Option<NodeId> {
        match self.backend {
            Backend::Sim => self.sim.as_ref().unwrap().leader(),
            Backend::Rpc => {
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
        }
    }

    /// Append a raw command to the group's Raft log via the leader, blocking
    /// until the leader has accepted it. In the simulator this drives the log to
    /// commit; over RPC it submits to the leader replica (which replicates it).
    pub fn submit(&mut self, cmd: &[u8]) -> u64 {
        match self.backend {
            Backend::Sim => {
                self.sim.as_mut().unwrap().client(cmd.to_vec());
                self.sim.as_ref().unwrap().leader_commit()
            }
            Backend::Rpc => {
                let l = self.leader().expect("leader required to submit");
                let cli = RpcClient::new(self.addrs[(l - 1) as usize]);
                cli.submit(cmd.to_vec()).unwrap_or(0)
            }
        }
    }

    /// Submit a transaction command to the group (used by data clusters).
    pub fn submit_transaction(&mut self, cmd: &crate::command::TransactionCmd) -> u64 {
        let payload = cmd.encode();
        self.submit(&payload)
    }

    /// The number of commands committed to the group's log.
    pub fn committed_index(&self) -> u64 {
        match self.backend {
            Backend::Sim => self.sim.as_ref().unwrap().leader_commit(),
            Backend::Rpc => {
                if let Some(l) = self.leader() {
                    let cli = RpcClient::new(self.addrs[(l - 1) as usize]);
                    if let Ok(raft::ClientReply::Status { commit_index, .. }) = cli.status() {
                        return commit_index;
                    }
                }
                0
            }
        }
    }

    /// Reconstruct a replica's applied state machine (sim) or … (rpc reads the
    /// internals indirectly). For sim we replay committed commands onto a fresh
    /// machine; the result is the replica's committed state.
    pub fn machine_on(&mut self, node_id: NodeId) -> M {
        let mut m = M::default();
        match self.backend {
            Backend::Sim => {
                let applied = self
                    .sim
                    .as_ref()
                    .unwrap()
                    .applied_on(node_id)
                    .iter()
                    .map(|(_, c)| c.clone())
                    .collect::<Vec<_>>();
                for cmd in applied {
                    m.apply(&cmd);
                }
            }
            Backend::Rpc => { /* machine lives inside the replica; exposed via read */ }
        }
        m
    }

    /// Generic read through the machine: fetch from a node by key (RPC reads are
    /// served by the replica's machine). On sim we reconstruct and query.
    pub fn read(&mut self, node_id: NodeId, key: &str) -> Option<String> {
        match self.backend {
            Backend::Sim => self.machine_on(node_id).get(key),
            Backend::Rpc => {
                let cli = RpcClient::new(self.addrs[(node_id - 1) as usize]);
                cli.read(key).ok().flatten()
            }
        }
    }

    /// Apply an opaque snapshot read on the leader via the machine's `get`.
    pub fn leader_read(&mut self, key: &str) -> Option<String> {
        let l = self.leader().unwrap_or(1);
        self.read(l, key)
    }
}