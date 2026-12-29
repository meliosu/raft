#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
cargo build --locked --bin raft --target-dir target
mkdir -p logs

# Give each node its own process group so only the launcher receives Ctrl-C.
set -m
pids=()

shutdown() {
    trap '' INT TERM
    kill -INT "${pids[@]}" 2>/dev/null || true
    wait
}
trap shutdown EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for node in node1 node2 node3; do
    ./target/debug/raft --config "config/$node.yaml" --log-file "logs/$node.log" &
    pids+=("$!")
done

# Stop the other nodes if one exits, including on startup failure.
wait -n
