#!/usr/bin/env bash
# Launch three replica processes for one Raft cluster on localhost. Each process
# is the same binary that would run on a separate machine; here we place them on
# distinct ports of 127.0.0.1.
#
# Usage: ./run_cluster.sh <cluster_id> <base_port>
#   e.g. ./run_cluster.sh 1 7000
# Stops all three on Ctrl-C.

set -euo pipefail

CLUSTER_ID="${1:-1}"
BASE="${2:-7000}"

BIN="$(cd "$(dirname "$0")" && cargo build -p cluster --example node 2>/dev/null >&2 && pwd)/target/debug/examples/node"

pids=()
cleanup() {
  for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done
}
trap cleanup EXIT

for i in 1 2 3; do
  ADDR="127.0.0.1:$((BASE + i))"
  peers=()
  for j in 1 2 3; do
    if [ "$i" -ne "$j" ]; then
      peers+=("$j:127.0.0.1:$((BASE + j))")
    fi
  done
  echo "starting node $i of cluster $CLUSTER_ID on $ADDR"
  "$BIN" "$CLUSTER_ID" "$i" "$ADDR" "${peers[@]}" &
  pids+=("$!")
done

echo "cluster $CLUSTER_ID running: nodes on ports $((BASE+1))..$((BASE+3)). Press Ctrl-C to stop."
wait