//! The per-server Raft state machine: follower / candidate / leader plus the
//! pure transition logic. This module holds no network state, so it can be driven
//! deterministically by the test and simulation harnesses (and reasoned about by
//! Verus).

use crate::log::{Command, Entry, Log, LogIndex, Term};
use crate::message::{
    AppendEntries, AppendEntriesReply, Message, RequestVote, RequestVoteReply,
};
use crate::message::NodeId;

/// The role of a Raft server, together with the term it believes itself to be in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// The output of processing a message: the messages to emit (with explicit
/// targets), plus any local effects (applied state machine commands, state
/// changes).
#[derive(Debug, Default)]
pub struct Effects {
    /// Outbound messages, each with the id of the peer it is addressed to.
    pub out: Vec<(NodeId, Message)>,
    /// Commands that have become safe to apply (in order).
    pub applied: Vec<(LogIndex, Command)>,
    /// The new role after processing (if changed).
    pub role: Option<Role>,
}

impl Effects {
    fn send(&mut self, to: NodeId, m: Message) {
        self.out.push((to, m));
    }
}

/// The state of a single Raft server.
#[derive(Debug, Clone)]
pub struct RaftNode {
    /// This server's id.
    pub id: NodeId,
    /// Number of nodes in the cluster.
    pub cluster_size: u32,
    /// Current term.
    pub current_term: Term,
    /// Node voted for in this term (None = hasn't voted).
    pub voted_for: Option<NodeId>,
    /// The replicated log.
    pub log: Log,
    /// Index of the highest applied command.
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    /// Volatile leader state.
    pub leader: Option<LeaderState>,
    /// The role.
    pub role: Role,
    /// The current leader id (from election / append messages), if known.
    pub known_leader: Option<NodeId>,
    /// Election timeout baseline (used by callers for randomization).
    pub election_ticks: u64,
    /// Number of votes received in the current term.
    pub votes_received: u32,
    /// Ids of servers that have already granted a vote in the current term
    /// (dedup, so a duplicated vote reply is not tallied twice).
    pub votes_seen: std::collections::HashSet<NodeId>,
    /// Number of ticks before a follower/candidate times out and starts an
    /// election. Callers stagger this to avoid split votes.
    pub election_timeout: u64,
}

/// The volatile state maintained on a leader.
#[derive(Debug, Clone)]
pub struct LeaderState {
    /// Next log index to send to each peer.
    pub next_index: Vec<(NodeId, LogIndex)>,
    /// Highest log index known to be replicated on each peer.
    pub match_index: Vec<(NodeId, LogIndex)>,
}

impl RaftNode {
    pub fn new(id: NodeId, cluster_size: u32) -> Self {
        RaftNode {
            id,
            cluster_size,
            current_term: 0,
            voted_for: None,
            log: Log::default(),
            commit_index: 0,
            last_applied: 0,
            leader: None,
            role: Role::Follower,
            known_leader: None,
            election_ticks: 0,
            votes_received: 0,
            votes_seen: std::collections::HashSet::new(),
            election_timeout: 5,
        }
    }

    /// The minimum number of votes (including its own) a candidate needs.
    pub fn quorum(&self) -> u32 {
        self.cluster_size / 2 + 1
    }

    // ---- message processing ----

    /// Process a message and return the effects. This is the single entry point
    /// for mutable server behavior.
    pub fn step(&mut self, msg: Message) -> Effects {
        match msg {
            Message::RequestVote(rv) => self.on_request_vote(rv),
            Message::AppendEntries(ae) => self.on_append_entries(ae),
            Message::RequestVoteReply(rr) => self.on_vote_reply(rr),
            Message::AppendEntriesReply(ar) => self.on_append_reply(ar),
            Message::ClientCommand(cmd) => self.on_client_command(cmd),
            Message::Tick => self.on_tick(),
        }
    }

    fn bump_term(&mut self, term: Term) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
            self.role = Role::Follower;
            self.leader = None;
        }
    }

    fn on_request_vote(&mut self, rv: RequestVote) -> Effects {
        let mut fx = Effects::default();
        self.bump_term(rv.term);
        let up_to_date = rv.last_log_term > self.log.last_term()
            || (rv.last_log_term == self.log.last_term()
                && rv.last_log_index >= self.log.last_index());
        let can_vote = rv.term >= self.current_term
            && (self.voted_for.is_none() || self.voted_for == Some(rv.candidate_id) || rv.term > self.current_term)
            && up_to_date;
        if can_vote {
            self.voted_for = Some(rv.candidate_id);
            self.role = Role::Follower;
        }
        fx.send(
            rv.candidate_id,
            Message::RequestVoteReply(RequestVoteReply {
                server_id: self.id,
                term: self.current_term,
                vote_granted: can_vote,
            }),
        );
        fx
    }

    fn on_append_entries(&mut self, ae: AppendEntries) -> Effects {
        let mut fx = Effects::default();
        self.bump_term(ae.term);
        let success = ae.term >= self.current_term && self.log.has_prefix(ae.prev_log_index, ae.prev_log_term);

        let mut match_index = self.log.last_index();
        if success {
            self.known_leader = Some(ae.leader_id);
            // A valid heartbeat / append resets the election timer.
            self.election_ticks = 0;
            if !ae.entries.is_empty() {
                // Robust truncation: if any incoming entry conflicts with local,
                // cut the local suffix from the first conflicting index.
                let first_conflict = ae.entries.iter().find(|e| {
                    self.log.get(e.index).map(|le| le.term) != Some(e.term)
                });
                if let Some(c) = first_conflict {
                    let cut = (c.index - 1) as usize;
                    self.log.truncate(cut);
                }
                for e in &ae.entries {
                    if e.index == self.log.next_index() {
                        self.log.push(e.clone());
                    }
                }
                match_index = self.log.last_index();
            }
            if ae.leader_commit > self.commit_index {
                let commit_limit = (ae.leader_commit).min(self.log.last_index());
                self.commit_index = commit_limit;
            }
        }

        fx.send(
            ae.leader_id,
            Message::AppendEntriesReply({
                if success {
                    AppendEntriesReply::accepted(self.id, ae.term, match_index)
                } else {
                    // Provide backtrack info.
                    let conflict_term = self.log.term_at(ae.prev_log_index);
                    let conflict_index = if conflict_term == 0 {
                        self.log.last_index() + 1
                    } else {
                        // first index where the conflicting term appears
                        self.first_index_of_term(conflict_term)
                    };
                    AppendEntriesReply {
                        server_id: self.id,
                        term: self.current_term,
                        success: false,
                        match_index,
                        conflict_term: Some(conflict_term),
                        conflict_index,
                    }
                }
            }),
        );

        self.apply_committed(&mut fx);
        fx
    }

    /// First (lowest) index holding the given term, or 0 if absent.
    fn first_index_of_term(&self, term: Term) -> LogIndex {
        self.log
            .iter()
            .find(|e| e.term == term)
            .map(|e| e.index)
            .unwrap_or(self.log.last_index() + 1)
    }

    /// Move entries from commit_index to the state machine as they become safe.
    fn apply_committed(&mut self, fx: &mut Effects) {
        while self.last_applied < self.commit_index {
            let idx = self.last_applied + 1;
            if let Some(entry) = self.log.get(idx) {
                fx.applied.push((idx, entry.command.clone()));
                self.last_applied = idx;
            } else {
                break;
            }
        }
    }

    fn on_client_command(&mut self, cmd: Command) -> Effects {
        let mut fx = Effects::default();
        match self.role {
            Role::Leader => {
                let index = self.log.next_index();
                let term = self.current_term;
                self.log.push(Entry::new(index, term, cmd));
                self.replicate(&mut fx);
            }
            _ => {
                // Not the leader: forward to the known leader if we have one.
                if let Some(leader) = self.known_leader {
                    fx.send(leader, Message::ClientCommand(cmd.clone()));
                }
            }
        }
        fx
    }

    /// A leader pushes append entries to all followers.
    fn replicate(&mut self, fx: &mut Effects) {
        let peers: Vec<NodeId> = (1..=self.cluster_size)
            .filter(|&n| n != self.id)
            .collect();
        for p in peers {
            let next = self.next_index_for(p);
            let prev = next.saturating_sub(1);
            let prev_term = self.log.term_at(prev);
            let entries = self.log.from(next).to_vec();
            fx.send(
                p,
                Message::AppendEntries(AppendEntries {
                    term: self.current_term,
                    leader_id: self.id,
                    prev_log_index: prev,
                    prev_log_term: prev_term,
                    entries,
                    leader_commit: self.commit_index,
                }),
            );
        }
    }

    fn next_index_for(&self, peer: NodeId) -> LogIndex {
        if let Some(ls) = &self.leader {
            ls.next_index
                .iter()
                .find(|(id, _)| *id == peer)
                .map(|(_, i)| *i)
                .unwrap_or(self.log.last_index() + 1)
        } else {
            self.log.last_index() + 1
        }
    }

    /// On becoming leader, initialize volatile leader state.
    pub fn become_leader(&mut self) {
        let next = self.log.last_index() + 1;
        let mut ni = Vec::new();
        let mut mi = Vec::new();
        for n in 1..=self.cluster_size {
            if n != self.id {
                ni.push((n, next));
                mi.push((n, 0));
            }
        }
        self.leader = Some(LeaderState { next_index: ni, match_index: mi });
        self.role = Role::Leader;
    }

    fn on_vote_reply(&mut self, rr: RequestVoteReply) -> Effects {
        let mut fx = Effects::default();
        if rr.term > self.current_term {
            self.bump_term(rr.term);
            return fx;
        }
        if self.role != Role::Candidate || rr.term < self.current_term {
            return fx;
        }
        // Count each distinct granting server exactly once: over the wire a reply
        // may be duplicated, so tally by responder id rather than a bare counter.
        if rr.vote_granted && self.votes_seen.insert(rr.server_id) {
            self.votes_received += 1;
        }
        if self.votes_received >= self.quorum() {
            self.become_leader();
            fx.role = Some(Role::Leader);
            // Heartbeat to assert leadership.
            self.replicate(&mut fx);
        }
        fx
    }

    fn on_append_reply(&mut self, ar: AppendEntriesReply) -> Effects {
        let mut fx = Effects::default();
        if ar.term > self.current_term {
            self.bump_term(ar.term);
            return fx;
        }
        if self.role != Role::Leader || ar.term < self.current_term {
            return fx;
        }
        if ar.success {
            // The reply names its sender (needed on the wire where there is no
            // connection identity), so attribute success to that follower.
            let sender = ar.server_id;
            if let Some(entry) = self.leader.as_mut() {
                if let Some((_, m)) = entry.match_index.iter_mut().find(|(id, _)| *id == sender) {
                    *m = ar.match_index;
                }
                if let Some((_, n)) = entry.next_index.iter_mut().find(|(id, _)| *id == sender) {
                    *n = ar.match_index + 1;
                }
            }
            // Advance commit index if a majority of match_index dominate it.
            self.advance_commit(&mut fx);
        } else {
            // Conflict: back up the next_index for the failing follower using the
            // fast-backtrack info. If the follower reported a conflict term and an
            // index, jump `next_index` to that follower-conflict index; otherwise
            // fall back one entry at a time.
            let sender = ar.server_id;
            if let Some(entry) = self.leader.as_mut() {
                if let Some((_, n)) = entry.next_index.iter_mut().find(|(id, _)| *id == sender) {
                    let conflict_index = if let Some(ct) = ar.conflict_term {
                        if ct > 0 {
                            // First index of the conflicting term on the
                            // follower (its first_index_of_term). If it is 0,
                            // the follower's log was shorter.
                            ar.conflict_index
                        } else {
                            // Follower had no entry at prev_log_index (its log
                            // ended before that): back up one.
                            (*n).saturating_sub(1).max(1)
                        }
                    } else {
                        (*n).saturating_sub(1).max(1)
                    };
                    let conflict_index = if conflict_index == 0 {
                        (*n).saturating_sub(1).max(1)
                    } else {
                        conflict_index
                    };
                    *n = conflict_index.min(self.log.last_index().max(1));
                }
            }
            // Re-replicate to back off.
            self.replicate(&mut fx);
        }
        fx
    }

    /// Advance commit index when a majority of match_index entries are >= a
    /// candidate index holding the leader's current term.
    fn advance_commit(&mut self, fx: &mut Effects) {
        let leader = match &self.leader {
            Some(l) => l.clone(),
            None => return,
        };
        let matches: Vec<LogIndex> = leader.match_index.iter().map(|(_, m)| *m).collect();
        // Try each index from last_applied+1 .. last_index descending.
        for candidate in (self.last_applied + 1..=self.log.last_index()).rev() {
            let term = self.log.term_at(candidate);
            if term != self.current_term {
                continue;
            }
            let count = 1 + matches.iter().filter(|&&m| m >= candidate).count();
            if count >= self.quorum() as usize && candidate > self.commit_index {
                self.commit_index = candidate;
                self.apply_committed(fx);
                // Replicate commit to followers.
                self.replicate(fx);
                break;
            }
        }
    }

    fn on_tick(&mut self) -> Effects {
        let mut fx = Effects::default();
        self.election_ticks += 1;
        match self.role {
            Role::Leader => {
                // Periodic heartbeat.
                self.replicate(&mut fx);
            }
            _ => {
                if self.election_ticks >= self.election_timeout {
                    self.start_election(&mut fx);
                }
            }
        }
        fx
    }

    /// Become a candidate and request votes.
    pub fn start_election(&mut self, fx: &mut Effects) {
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.role = Role::Candidate;
        self.votes_received = 1; // vote for self
        self.votes_seen.clear(); // start a fresh term's tallies
        self.election_ticks = 0;
        let m = Message::RequestVote(RequestVote {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        });
        // Broadcast the request to every other peer.
        for peer in 1..=self.cluster_size {
            if peer != self.id {
                fx.send(peer, m.clone());
            }
        }
    }

    /// The highest index known to be committed by a majority (via commit advance).
    pub fn committed_index(&self) -> LogIndex {
        self.commit_index
    }
}

pub use Effects as RaftEffects;