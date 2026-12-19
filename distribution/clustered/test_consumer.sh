#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Exercise the ordinary CLI. Only the Python harness sees --oracle.
set -eu
if [ "$(uname -s)" != Linux ] || [ "$(uname -m)" != x86_64 ]; then
    echo 'blocked: the pinned Go v2.15.4 oracle requires Linux x86-64' >&2
    exit 77
fi
if [ "$#" -ne 3 ]; then
    echo "usage: $0 ordinary-nats-server pinned-go-v2.15.4 new-results-dir" >&2
    exit 2
fi
rust=$(realpath "$1")
go=$(realpath "$2")
test -x "$rust"
test -x "$go"
umask 077
mkdir "$3"
out=$(realpath "$3")
cd "$(dirname "$0")"
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG NATS_GO_ORACLE
uname -a
sha256sum "$rust" "$go" consumer_fixture.py verify_consumer.py verify_redelivery.py
run_pair() {
    echo "Running $1"
    python3 -B "$2" "$go" "$out/$1-go" --oracle
    python3 -B "$2" "$rust" "$out/$1-rust"
}
run_pair probe consumer_fixture.py
run_pair redelivery verify_redelivery.py
for round in 1 2 3; do
    run_pair "failover-$round" verify_consumer.py
done
