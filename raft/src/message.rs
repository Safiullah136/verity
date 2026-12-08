//! The messages exchanged between Raft peers.
//!
//! All messages are plain serde-serializable structs

use serde::{Deserialize, Serialize};

use crate::log::{Command, LogIndex, Term};

pub type NodeId = u32;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVote {
    pub term: Term,
    pub candidate_id: NodeId,
    /// Index of the candidate's last log entry.
    pub last_log_index: LogIndex,
    /// Term of the candidate's last log entry.
    pub last_log_term: Term,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteReply {
    pub server_id: NodeId,
    /// The term of the responding server (its current term).
    pub term: Term,
    /// True if the candidate received the vote.
    pub vote_granted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntries {
    pub term: Term,
    pub leader_id: NodeId,
    /// Index of the log entry immediately preceding the new entries.
    pub prev_log_index: LogIndex,
    /// Term of `prev_log_index`.
    pub prev_log_term: Term,
    /// The entries to store (empty for heartbeat).
    pub entries: Vec<Entry>,
    /// The leader's commit index.
    pub leader_commit: LogIndex,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesReply {
    pub server_id: NodeId,
    pub term: Term,
    /// True if the follower accepted the append.
    pub success: bool,
    /// The last index accepted / matched (mirrors the follower's match index).
    pub match_index: LogIndex,
    /// For failed appends when term < leader's term: the term of the conflicting
    /// entry at `prev_log_index`
    pub conflict_term: Option<Term>,
    /// The first index where `conflict_term` appears in the follower's log.
    pub conflict_index: LogIndex,
}

impl AppendEntriesReply {
    pub fn accepted(server_id: NodeId, term: Term, match_index: LogIndex) -> Self {
        AppendEntriesReply {
            server_id,
            term,
            success: true,
            match_index,
            conflict_term: None,
            conflict_index: 0,
        }
    }
}

pub type Entry = crate::log::Entry;

/// The union of all RPCs a peer can send or receive.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    RequestVote(RequestVote),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntries),
    AppendEntriesReply(AppendEntriesReply),
    /// A client command to be replicated (used by tests / the K/V facade).
    ClientCommand(Command),
    /// Notify the node it may act (tick / timeout trigger).
    Tick,
}