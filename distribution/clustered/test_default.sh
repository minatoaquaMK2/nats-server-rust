#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Run the original differential fixture and the config-only client tests on
# the same binary. Each invocation needs a new output directory.
set -eu
if [ "$(uname -s)" != Linux ] || [ "$(uname -m)" != x86_64 ]; then
    echo "blocked: the pinned Go v2.15.4 oracle requires Linux x86-64" >&2
    exit 77
fi
if [ "$#" -ne 3 ]; then
    echo "usage: $0 ordinary-nats-server pinned-go-v2.15.4 new-results-dir" >&2
    exit 2
fi
rust=$(realpath "$1")
go=$(realpath "$2")
mkdir -m 700 "$3"
out=$(realpath "$3")
cd "$(dirname "$0")/../.."
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
uname -a
sha256sum "$rust" "$go" parity/topology_cases.py
for round in 1 2 3; do
    echo "Ordinary broker round $round"
    # Only synthetic ephemeral state lives in this directory. Keep no keys.
    home=$(mktemp -d)
    trap 'rm -rf -- "$home"' EXIT
    HOME="$home" python3 -B parity/parity.py --go "$go" --rust "$rust" \
        --suite replicas.failover --report "$out/stock-$round.json"
    rm -rf -- "$home"
    trap - EXIT
    python3 -B distribution/clustered/verify_default.py "$rust" --trace-dir "$out/trace-$round"
done
