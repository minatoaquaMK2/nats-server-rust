#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Keep each raw observation. Any failed phase makes this invocation fail.
set -euo pipefail
umask 077
if [[ $# -ne 2 ]]; then
    echo 'usage: bash run.sh PRISTINE_GO_SOURCE NEW_EXTERNAL_OUTPUT' >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(id -u) -eq 0 ]]; then
    echo 'BLOCKED: run as a non-root user on disposable Linux with procfs' >&2
    exit 77
fi
cd "$(dirname "$0")/../.."
suite="$PWD/verification/r3-leader-transfer"
oracle=$(realpath "$1")
out=$(realpath -m "$2")
case "$out/" in "$PWD/"*|"$oracle/"*) echo 'keep results outside both source trees' >&2; exit 2;; esac
mkdir -m 700 "$out"
trap 'echo "$?" > "$out/exit"' EXIT
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off CARGO_NET_OFFLINE=true
export RUST_TEST_THREADS=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
if [[ -z "${CARGO_TARGET_DIR:-}" ]]; then
    export CARGO_TARGET_DIR="$out/target"
fi
export CARGO_TARGET_DIR=$(realpath -m "$CARGO_TARGET_DIR")
{
    uname -a
    id
    rustc -Vv
    cargo -Vv
    go version
    python3 --version
} | tee "$out/environment.log"
sha256sum -c "$suite/sync.sha256" | tee "$out/source-check.log"
python3 -Bu "$suite/test_audit.py" -v 2>&1 | tee "$out/scorer-tests.log"
cargo test --locked --offline --lib cli_tests 2>&1 | tee "$out/cli.log"
cargo test --locked --offline --manifest-path experiments/openraft/Cargo.toml \
    -p nats-openraft-apply --features local-enrollment --lib handoff 2>&1 | tee "$out/handoff.log"
grep -q 'test result: ok. [1-9]' "$out/cli.log"
grep -q 'test result: ok. [1-9]' "$out/handoff.log"
python3 -Bu "$suite/check.py" --out "$out/model" 2>&1 | tee "$out/model.log"
cargo build --offline --locked --release --bin nats-server 2>&1 | tee "$out/release.log"
bin="$CARGO_TARGET_DIR/release/nats-server"
sha256sum "$bin" | tee "$out/server.sha256"
bash verification/go-r3-failover/check.sh "$oracle" "$out/live" "$bin" --rounds 6 \
    2>&1 | tee "$out/compare.log"
python3 -Bu "$suite/audit.py" "$out/live" --rounds 6 --save "$out/strict.json" \
    2>&1 | tee "$out/audit.log"
python3 -Bu "$suite/window.py" "$oracle" "$bin" "$out/window" 2>&1 | tee "$out/window.log"
sha256sum -c "$out/server.sha256"
sha256sum -c "$suite/sync.sha256" > "$out/source-after.log"
echo 'PASS leader transfer, original six pairs, overlapping SDK calls and bounded shutdown'
