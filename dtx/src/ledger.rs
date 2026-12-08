//! The coordinator's replicated decision log.
//!
//! In this architecture the *coordinator itself runs on Raft*: its per-
//! transaction decisions are entries of a replicated Raft group, just like the
//! data clusters are replicated groups. [`LedgerCommand`] is the set of intents
//! the coordinator appends to that group (getting consensus before it acts on
//! the data clusters), and [`LedgerStore`] is the deterministic state machine the
//! group applies — encoding, for each transaction, the point it has reached in
//! two-phase commit.
//!
//! Making the ledger a replicated Raft state machine means a coordinator failure
//! cannot silently lose or reorder a decision: the next leader re-applies the
//! same committed log and knows exactly which transactions were prepared and
//! which were committed/aborted.

use std::collections::{BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

/// A transaction id (logical, chosen by the client).
pub type TxnId = u64;

/// The point a distributed transaction has reached in the coordinator's ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerPhase {
    /// The coordinator recorded that it intends to prepare this transaction.
    Preparing,
    /// Every participating data cluster has acknowledged a prepare.
    Prepared,
    /// The coordinator decided to commit.
    CommitDecided,
    /// The coordinator decided to abort.
    AbortDecided,
}

/// One entry of the coordinator's replicated Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerCommand {
    /// Record that transaction `txn_id` is being prepared (invitation to phase 1).
    BeginPrepare { txn_id: TxnId },
    /// Record that every participant prepared; a commit may follow.
    MarkPrepared { txn_id: TxnId },
    /// Decide to commit the transaction.
    Commit { txn_id: TxnId },
    /// Decide to abort the transaction.
    Abort { txn_id: TxnId },
}

impl LedgerCommand {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("encode LedgerCommand")
    }
    pub fn decode(bytes: &[u8]) -> Option<LedgerCommand> {
        bincode::deserialize(bytes).ok()
    }
}

/// The deterministic state machine of the coordinator's Raft group.
#[derive(Debug, Clone, Default)]
pub struct LedgerStore {
    phases: HashMap<TxnId, LedgerPhase>,
    /// Documents every prepared transaction, for recovery / verification.
    prepared: BTreeSet<TxnId>,
}

impl LedgerStore {
    pub fn new() -> Self {
        LedgerStore::default()
    }

    pub fn apply(&mut self, cmd: &LedgerCommand) {
        match cmd {
            LedgerCommand::BeginPrepare { txn_id } => {
                self.phases.insert(*txn_id, LedgerPhase::Preparing);
            }
            LedgerCommand::MarkPrepared { txn_id } => {
                self.phases.insert(*txn_id, LedgerPhase::Prepared);
                self.prepared.insert(*txn_id);
            }
            LedgerCommand::Commit { txn_id } => {
                self.phases.insert(*txn_id, LedgerPhase::CommitDecided);
            }
            LedgerCommand::Abort { txn_id } => {
                self.phases.remove(txn_id);
                self.phases.insert(*txn_id, LedgerPhase::AbortDecided);
            }
        }
    }

    pub fn phase(&self, txn_id: &TxnId) -> Option<&LedgerPhase> {
        self.phases.get(txn_id)
    }

    pub fn is_prepared(&self, txn_id: &TxnId) -> bool {
        self.prepared.contains(txn_id)
    }

    /// All transactions known to the ledger.
    pub fn txn_ids(&self) -> impl Iterator<Item = &TxnId> {
        self.phases.keys()
    }

    pub fn len(&self) -> usize {
        self.phases.len()
    }
}

/// The Raft [`Machine`] wrapper: applies [`LedgerCommand`]s to a [`LedgerStore`]
/// and serves lookups keyed by transaction id.
#[derive(Default)]
pub struct LedgerMachine {
    pub ledger: LedgerStore,
}

impl LedgerMachine {
    pub fn new() -> Self {
        LedgerMachine { ledger: LedgerStore::new() }
    }
}

impl raft::Machine for LedgerMachine {
    fn apply(&mut self, command: &[u8]) {
        if let Some(cmd) = LedgerCommand::decode(command) {
            self.ledger.apply(&cmd);
        }
    }

    /// `get("phase:<txn_id>")` returns the serialized phase; `get("prepared:<id>")`
    /// returns "true"/"false". This lets the coordinator query the replicated
    /// ledger through the generic machine interface.
    fn get(&mut self, key: &str) -> Option<String> {
        if let Some(rest) = key.strip_prefix("phase:") {
            if let Ok(id) = rest.parse::<u64>() {
                return self.ledger.phase(&id).map(|p| format!("{:?}", p));
            }
        } else if let Some(rest) = key.strip_prefix("prepared:") {
            if let Ok(id) = rest.parse::<u64>() {
                return Some(self.ledger.is_prepared(&id).to_string());
            }
        }
        None
    }
}