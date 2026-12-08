//! A Raft consensus library.
//!
//! This crate implements the core of the [Raft](https://raft.github.io/) consensus
//! algorithm. It is structured so the pure, deterministic parts (the replicated
//! log, the state machine, and the leader election / log matching rules) can be
//! tested rigorously, simulated in a threadless harness, and reasoned about by
//! formal verification tools such as Verus.
//!
//! The crate is organized as follows:
//!
//! * [`log`] – the replicated, ordered log of commands.
//! * [`state`] – the candidate / follower / leader state machine of one peer.
//! * [`message`] – the RPCs exchanged between peers.
//! * [`server`] – a real, threaded RPC transport per replica (TCP), plus a
//!   client facade; each replica can run on a separate machine.
//! * [`sim`] – an in-memory, deterministic simulation harness for testing.
//!
//! # Safety properties
//!
//! Raft guarantees **log matching** (AppendEntries carries `prev_log_index` /
//! `prev_log_term` so entries agree), **election safety** (at most one leader per
//! term), **leader completeness** (a leader's log contains all committed entries),
//! **state machine safety** (a server never applies an entry twice), and
//! **log monoticity**. The pure invariants these properties depend on are
//! captured as named predicates in [`log`], and several are proven by hand in the
//! Verus proofs crate.

pub mod log;
pub mod message;
pub mod server;
pub mod sim;
pub mod state;

pub use log::{Entry, Log};
pub use message::{AppendEntries, AppendEntriesReply, Message, NodeId, RequestVote, RequestVoteReply};
pub use server::{
    ClientReply, ClientRequest, Machine, RawOnly, ReplicaAddr, RpcClient, RpcReplica, WireEnvelope,
};
pub use sim::SimCluster;
pub use state::{RaftNode, Role};