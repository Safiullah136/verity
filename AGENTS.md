# AGENTS.md

This workspace is a Rust Cargo workspace: `raft`, `cluster`, `dtx` crates plus a
`verus-proofs/` directory of Verus proofs.

## Common commands

- Build everything: `cargo build --workspace`
- Run all Rust tests: `cargo test --workspace` (or `make test`)
- Raft simulator example: `cargo run -p raft --example sim` (or `make sim`)
- Distributed transaction demo (RPC backend): `cargo run -p dtx --bin dc`
- Launch 3 replica processes for one cluster: `make run-cluster` (or `./run_cluster.sh <id> <port>`)
- Verify Verus proofs:
  `make verify` (all four), or `make verify-raft` / `make verify-dtx` / `make verify-rpc` / `make verify-ledger`

## Two deployment modes

The consensus logic is shared; only the transport differs:

- **Simulator**: `raft/src/sim.rs` (threadless, deterministic). Used by most unit
  and integration tests.
- **RPC (real network)**: `raft/src/server.rs` provides a threaded TCP transport
  (`RpcReplica`, `RpcClient`) so each replica runs on its own process/machine.
  The cluster/`dtx` layer is generic over the backend via the `ClusterLike`
  trait, so distributed transactions run unchanged on either.

Wire protocol: framed RPCs (`[u32-le len][bincode]`). Reply messages carry
`server_id` because TCP has no stable connection identity.

The RPC `rpc_proof.rs` Verus proof covers the framing guarantees; the
process-per-machine deployment is exercised by `raft/tests/live_process_check.rs`
(ignored; requires `./run_cluster.sh` first).

## Architecture: clusters and coordinator both run on Raft

- Each data cluster is a replicated Raft group (`cluster::ReplicatedGroup`, in
  `cluster/src/replicated.rs`) over a key/value machine.
- The coordinator is **also a replicated Raft group**: its per-transaction
  decisions (`dtx::ledger::LedgerCommand`) are appended to its own
  `ReplicatedGroup<LedgerMachine>` before it acts on the data clusters
  (`dtx/src/coordinator.rs`). This makes the coordinator fault-tolerant; the
  `ledger_proof.rs` Verus proof covers its determinism / single-decision.
- `cluster::ReplicatedGroup<M: Machine + Default>` is the reusable primitive;
  keep new replicated components on top of it rather than hand-rolling consensus.

## Verus

- Verus binary: `verus-x86-linux/verus` (checked in).
- It needs Rust toolchain `1.100.0-x86_64-unknown-linux-gnu`, selected with
  `RUSTUP_TOOLCHAIN=1.100.0-x86_64-unknown-linux-gnu`.
- Never edit the proofs' `verus!` boundaries carelessly; after changing any
  Rust code, re-run `make verify` and `cargo test --workspace`.
- Proof files must be plain Verus `.rs` files; they are NOT members of the Cargo
  workspace (Verus provides its own toolchain).

## Conventions

- The Raft core (`raft/src/state.rs`) must stay deterministic and free of network
  I/O; transport lives in `raft/src/server.rs`, determinism is exercised via
  `raft/src/sim.rs`.
- After implementing anything, run the full suite: `make test && make verify`.