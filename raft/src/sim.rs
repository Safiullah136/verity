//! A deterministic, in-memory simulation harness for Raft.
//!
//! The simulator runs any number of [`RaftNode`]s with reliable, FIFO message
//! delivery and a global logical clock. It exposes helpers to tick the cluster,
//! deliver messages, submit client commands, and inspect the committed log.
//!
//! Messages are carried as explicit `(from, to, Message)` envelopes, which
//! mirrors a real network and removes any ambiguity about reply routing.

use std::collections::{HashMap, VecDeque};

use crate::log::Command;
use crate::message::{Message, NodeId};
use crate::state::{Effects, Role, RaftNode};

/// A message in flight between two nodes.
#[derive(Debug, Clone)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

/// A simulated cluster of `n` raft nodes with FIFO delivery.
pub struct SimCluster {
    pub nodes: Vec<RaftNode>,
    pub queue: VecDeque<Envelope>,
    /// Node id -> applied (index, command) in order.
    pub applied: HashMap<NodeId, Vec<(u64, Command)>>,
    /// Optional packet drop: fn(source, dest) -> bool (true = drop).
    pub drop_fn: Option<fn(NodeId, NodeId) -> bool>,
    clock: u64,
}

impl SimCluster {
    pub fn new(n: u32) -> Self {
        let nodes = (1..=n)
            .map(|id| {
                let mut node = RaftNode::new(id, n);
                // Stagger election timeouts so nodes do not collide: node `id`
                // times out at a different tick than its peers, breaking the
                // otherwise-common split-vote stall.
                node.election_timeout = 4 + (id as u64) * 2;
                node
            })
            .collect();
        SimCluster {
            nodes,
            queue: VecDeque::new(),
            applied: HashMap::new(),
            drop_fn: None,
            clock: 0,
        }
    }

    pub fn node(&self, id: NodeId) -> &RaftNode {
        &self.nodes[(id - 1) as usize]
    }

    pub fn node_mut(&mut self, id: NodeId) -> &mut RaftNode {
        &mut self.nodes[(id - 1) as usize]
    }

    fn record_applied(&mut self, id: NodeId, fx: &Effects) {
        if fx.applied.is_empty() {
            return;
        }
        let e = self.applied.entry(id).or_default();
        for (idx, cmd) in &fx.applied {
            e.push((*idx, cmd.clone()));
        }
    }

    fn inject(&mut self, from: NodeId, to: NodeId, m: Message) {
        self.queue.push_back(Envelope { from, to, msg: m });
    }

    /// Deliver one message from the front of the queue.
    fn deliver_one(&mut self) {
        let Some(env) = self.queue.pop_front() else {
            return;
        };
        if let Some(drop) = self.drop_fn {
            if drop(env.from, env.to) {
                return;
            }
        }
        let idx = (env.to as usize).saturating_sub(1);
        let Some(node) = self.nodes.get_mut(idx) else {
            return;
        };
        let id = node.id;
        let fx = node.step(env.msg);
        self.record_applied(id, &fx);
        for (to, m) in fx.out {
            self.inject(id, to, m);
        }
    }

    /// Advance the logical clock by one tick on every node.
    pub fn tick(&mut self) {
        self.clock += 1;
        for i in 0..self.nodes.len() {
            let id = self.nodes[i].id;
            let fx = self.nodes[i].step(Message::Tick);
            self.record_applied(id, &fx);
            for (to, m) in fx.out {
                self.inject(id, to, m);
            }
        }
    }

    /// Deliver messages until the queue is empty.
    pub fn drain(&mut self) {
        while !self.queue.is_empty() {
            self.deliver_one();
        }
    }

    /// Run `ticks` clock steps with draining after each.
    pub fn run(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.tick();
            self.drain();
        }
    }

    /// Submit a client command via the current leader (no-op if none).
    pub fn client(&mut self, cmd: Command) {
        let leader = self
            .nodes
            .iter()
            .find(|n| n.role == Role::Leader)
            .map(|n| n.id);
        if let Some(id) = leader {
            let fx = self.node_mut(id).step(Message::ClientCommand(cmd));
            self.record_applied(id, &fx);
            for (to, m) in fx.out {
                self.inject(id, to, m);
            }
            self.drain();
        }
    }

    pub fn leader_commit(&self) -> u64 {
        self.nodes
            .iter()
            .find(|n| n.role == Role::Leader)
            .map(|n| n.commit_index)
            .unwrap_or(0)
    }

    pub fn applied_on(&self, id: NodeId) -> &[(u64, Command)] {
        self.applied.get(&id).map(|v| v.as_slice()).unwrap_or(&[])
    }

    pub fn single_leader(&self) -> bool {
        self.nodes.iter().filter(|n| n.role == Role::Leader).count() == 1
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.nodes.iter().find(|n| n.role == Role::Leader).map(|n| n.id)
    }

    pub fn clock(&self) -> u64 {
        self.clock
    }
}