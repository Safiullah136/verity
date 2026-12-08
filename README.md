# piscou

Three Raft clusters with distributed transactions, verified with [Verus](https://verus-lang.github.io/verus/).

This project is a from-scratch implementation of:

1. **Raft** — the consensus protocol (leader election, log replication, commit),
   in the `raft` crate.
2. **Three replication clusters** — each a replicated key/value state machine in
   the `cluster` crate.
3. **Distributed transactions** — two-phase commit across the three clusters in
   the `dtx` crate.
4. **Verus proofs** — machine-checked proofs of the key safety properties in
   `verus-proofs/`.

Every layer works in **two functional deployment modes**, sharing the same
consensus logic:

- **Simulator mode** — a deterministic, in-memory, threadless harness
  (`raft/src/sim.rs`). Great for unit/integration tests and reproducibility.
- **RPC mode** — real network transport. Each replica is a threaded TCP server
  (`raft/src/server.rs`) speaking framed RPCs; replicas of a cluster can run in
  separate processes or on separate machines. Distributed transactions run
  unchanged over either backend via the generic `ClusterLike` coordinator.

**Architecture: clusters *and* the coordinator run on Raft.**

- Each data cluster is a replicated Raft group (`cluster::ReplicatedGroup`),
  holding a key/value state machine.
- The distributed-transaction **coordinator is itself a replicated Raft group**
  (`dtx::ledger`): its per-transaction decisions (begin prepare, prepared,
  commit, abort) are appended to the coordinator's own Raft log before it acts on
  the data clusters. So a coordinator failure cannot lose or reorder a decision —
  the next leader re-applies the same committed log. This is the layered design:
  `cluster → raft` and `coordinator → raft`.

## Layout

```
raft/            Raft consensus core (pure log, per-node state machine, simulator, TCP/RPC transport)
cluster/         Replicated K/V store: one Raft group per logical cluster (sim + RPC backends)
dtx/             Distributed transactions: generic 2PC coordinator + demo binary `dc`
verus-proofs/    Verus specifications and proofs
Makefile         build / test / verify targets
run_cluster.sh   launch three replica processes for one cluster (process-per-machine demo)
```

## Building

```sh
cargo build --workspace
```

## Testing (Rust)

```sh
make test          # == cargo test --workspace (sim + unit + RPC transport tests)
make sim           # run the deterministic Raft simulator example
cargo run -p dtx --bin dc   # run the RPC three-cluster distributed-transaction demo
```

The test suite covers, in both modes: single-leader election, log replication &
commit, consensus under a replica failure, state-machine safety (no
double-applying), RPC leader election / forwarding / status, distributed
transactions committing atomically across all three clusters, inter-cluster
replication, isolation of tentative (uncommitted) writes, and (over RPC)
cross-replica convergence.

## Running the RPC system across processes / machines

Each replica runs as its own process with its own TCP address:

```sh
# Build the standalone replica binary, then start three replicas of one cluster:
make run-cluster   # or: ./run_cluster.sh 2 7000  (cluster 2 on ports 7001-7003)

# Distributed-transaction demo over real RPC (default backend):
cargo run -p dtx --bin dc
```

To deploy across real machines, give each replica a specific address (see
`cluster/examples/node.rs`). The wires all use framed TCP RPCs; there is no
shared memory between replicas.

## Verification (Verus)

Verus verifies safety proofs (29 checks, all pass):

```sh
make verify-raft   # Raft log-matching & state-machine safety
make verify-dtx    # Distributed-transaction atomicity
make verify-rpc    # RPC framing: self-delimitation, order-preservation, injectivity
make verify-ledger # Replicated coordinator ledger: determinism & single decision
```

### Requirements

- Verus is checked in under `verus-x86-linux/` (release `0.2026.11.29.f823b28`).
- Verus requires Rust toolchain `1.100.0-x86_64-unknown-linux-gnu`, which is
  selected via `RUSTUP_TOOLCHAIN=1.100.0-x86_64-unknown-linux-gnu` in the
  Makefile.

```sh
rustup toolchain install 1.100.0-x86_64-unknown-linux-gnu
make verify
```

## What is proven

`verus-proofs/src/raft_log_proof.rs` proves two Raft invariants:

- **Log matching**: if a follower's log agrees with the leader's on a prefix,
  a valid `AppendEntries` (matching `prev_log_index`/`prev_log_term`) preserves
  agreement on a longer prefix. This is the induction step behind the Raft
  guarantee that two logs that agree at a matched index never diverge there.
- **State-machine safety**: advancing a monotone `last_applied` counter applies
  strictly increasing, distinct indices — no log entry is ever applied twice, and
  none is skipped.

`verus-proofs/src/transaction_proof.rs` proves, for two-phase commit:

- **Atomicity (all-or-nothing)**: under the rule "commit only if every
  participant voted commit", the commit status is uniform across participants —
  a transaction is never partially committed.
- **Decision determinism / idempotency**: re-evaluating or re-delivering a
  decision never changes the outcome (basis for tolerating lost/duplicated
  decision messages), and committing requires every participant's affirmative
  vote.

`verus-proofs/src/rpc_proof.rs` proves the RPC frame protocol:

- **Self-delimitation**: a frame `[4-byte length][body]` has length `4 + |body|`,
  so consecutive frames on the stream never overlap — a receiver that cuts at a
  frame boundary loses exactly one whole message, never part of another.
- **Order preservation**: writing a sequence of messages produces the
  concatenation of their frames, so they are reassembled in sending order.
- **Injectivity**: equal frames imply equal bodies.

Together these are the integrity and ordering guarantees that make the reliable
(TCP) transport deliver committed commands once, intact, and in order — the
precondition the Raft log-matching proofs rely on.

`verus-proofs/src/ledger_proof.rs` proves the coordinator's replicated ledger
(`dtx::ledger`), the layer that makes the coordinator itself run on Raft:

- **Determinism**: a transaction's final decision is a pure function of its
  applied decision history, so every coordinator replica that applies the same
  committed Raft log derives the same decision.
- **Single decision / mutual exclusion**: the "committed" and "aborted"
  predicates for a transaction are opposites; a transaction can never be left
  simultaneously committed and aborted by the coordinator.

## Design notes

- The Raft core (`raft/src/state.rs`) is pure and deterministic: network and
  clock effects are injected, so the *same* logic drives the in-memory simulator
  and the real TCP/RPC transport. Reply messages carry their sender id
  (`server_id`), since TCP provides no stable connection identity — the
  attribute necessary to apply append/vote replies to the right peer.
- Both the data clusters and the coordinator use the same underlying
  [`cluster::ReplicatedGroup`] primitive, so each is "a replicated state machine
  on Raft". The coordinator is generic over a `ClusterLike` backend, so two-phase
  commit is written once and runs on top of either the simulator clusters or the
  RPC clusters.
- A transaction's writes are sharded to clusters by `fnv1a(key) % 3`. Each
  cluster stages `Prepare` writes as *tentative* (isolated from reads) until the
  coordinator broadcasts `Commit`/`Abort`. Because each cluster is itself a Raft
  group, a prepare/commit/abort becomes durable once the cluster commits it; and
  because the coordinator's decisions live in its own Raft group, the decisions
  are durable and consensus-secured too.