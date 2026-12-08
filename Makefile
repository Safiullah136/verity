VERUS := $(CURDIR)/verus-x86-linux/verus
VERUS_CHECK := RUSTUP_TOOLCHAIN=1.100.0-x86_64-unknown-linux-gnu $(VERUS)

# Number of verification iterations for --rlimit (crude throughput knob).
RLIMIT ?= 20000000

.PHONY: build test sim verify-raft verify-dtx verify-rpc verify-ledger verify check help

help:
	@echo "Targets:"
	@echo "  build         build all Cargo crates"
	@echo "  test          run all Cargo tests (raft + cluster + dtx)"
	@echo "  sim           run the deterministic raft simulation"
	@echo "  verify-raft   run Verus proofs for raft log safety"
	@echo "  verify-dtx    run Verus proofs for transaction safety"
	@echo "  verify-rpc    run Verus proofs for the RPC framing protocol"
	@echo "  verify-ledger run Verus proofs for the replicated coordinator ledger"
	@echo "  verify        run all Verus proofs"
	@echo "  check         cargo check all crates"

build:
	cargo build --workspace

test:
	cargo test --workspace

sim:
	cargo run -p raft --example sim

# Launch three replica processes for a cluster on localhost ports.
run-cluster:
	bash ./run_cluster.sh 1 7000

verify:
	$(MAKE) verify-raft
	$(MAKE) verify-dtx
	$(MAKE) verify-rpc
	$(MAKE) verify-ledger

verify-raft:
	$(VERUS_CHECK) --rlimit $(RLIMIT) \
		verus-proofs/src/raft_log_proof.rs

verify-dtx:
	$(VERUS_CHECK) --rlimit $(RLIMIT) \
		verus-proofs/src/transaction_proof.rs

verify-rpc:
	$(VERUS_CHECK) --rlimit $(RLIMIT) \
		verus-proofs/src/rpc_proof.rs

verify-ledger:
	$(VERUS_CHECK) --rlimit $(RLIMIT) \
		verus-proofs/src/ledger_proof.rs

check:
	cargo check --workspace