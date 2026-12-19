#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run serially on a disposable offline Linux host with no other brokers.
set -euo pipefail
umask 077
if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo 'usage: bash check.sh PINNED_GO_SOURCE NEW_EXTERNAL_OUTPUT [RUNS]' >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(id -u) == 0 || ! -r /proc/self/status ]]; then
    echo 'BLOCKED: use non-root disposable Linux with procfs' >&2
    exit 77
fi
suite=$(cd "$(dirname "$0")" && pwd)
cd "$suite/../.."
oracle=$(realpath "$1")
out=$(realpath -m "$2")
runs=1
if [[ $# == 3 ]]; then runs=$3; fi
[[ $runs =~ ^([1-9]|10)$ ]]
case "$out/" in "$PWD/"*|"$oracle/"*) echo 'keep output outside both source trees' >&2; exit 2;; esac
mkdir -m 700 "$out"
trap 'echo "$?" > "$out/exit"' EXIT
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$out/target" RUST_TEST_THREADS=1
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOENV=off GOFLAGS='' PYTHONDONTWRITEBYTECODE=1 TZ=UTC
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
rustc -V | grep '^rustc 1\.88\.0 ' > "$out/toolchain.log"
cargo -V >> "$out/toolchain.log"
go version | grep ' go1\.27\.5 ' >> "$out/toolchain.log"
uname -a >> "$out/toolchain.log"
check_inputs() {
    sha256sum -c verification/r3-read-latency/sync.sha256
    sha256sum -c "$suite/sync.sha256"
}
check_inputs > "$out/source-before.log"
python3 -Bu "$suite/oracle.py" "$oracle" "$out/oracle" 2>&1 | tee "$out/oracle.log"
cargo build --locked --offline --release --bin nats-server 2>&1 | tee "$out/build.log"
broker="$CARGO_TARGET_DIR/release/nats-server"
sha256sum "$broker" > "$out/binary.sha256"
python3 -Bu "$suite/live.py" "$oracle" "$broker" "$out/live" --runs "$runs" 2>&1 | tee "$out/live.log"
python3 -Bu "$suite/formal.py" "$out/formal" 2>&1 | tee "$out/formal.log"
python3 -Bu "$suite/diagnose.py" "$oracle" "$broker" "$out/diagnostic" 2>&1 | tee "$out/diagnostic.log"
python3 -Bu "$suite/test_receipts.py" "$out/live" "$out/diagnostic" 2>&1 | tee "$out/controls.log"
python3 -Bu "$suite/score.py" "$out/live" > "$out/rescored.log"
sha256sum -c "$out/binary.sha256"
check_inputs > "$out/source-after.log"
cmp "$out/source-before.log" "$out/source-after.log"
echo 'PASS pinned oracle, stock SDK, bounded models, queue and diagnostic checks'
