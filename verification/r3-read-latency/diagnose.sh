#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Keep extra diagnostic pairs separate from release receipts.
set -euo pipefail
umask 077
if [[ $# != 4 || ( "$4" != logged && "$4" != read-index ) ]]; then
    echo 'usage: bash diagnose.sh SOURCE PINNED_GO_SOURCE NEW_EXTERNAL_OUTPUT logged|read-index' >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(id -u) -eq 0 ]]; then
    echo 'BLOCKED: use a disposable non-root Linux account with procfs' >&2
    exit 77
fi
suite=$(cd "$(dirname "$0")" && pwd)
src=$(realpath "$1")
oracle=$(realpath "$2")
out=$(realpath -m "$3")
for root in "$src" "$oracle" "$(realpath "$suite/../..")"; do
    case "$out/" in "$root/"*) echo "keep results outside source trees" >&2; exit 2;; esac
done
mkdir -m 700 "$out"
tmp=$(mktemp -d "$out/scratch-XXXXXXXX")
trap 'rc=$?; echo "$rc" > "$out/exit"; rm -rf -- "$tmp"' EXIT
export CARGO_TARGET_DIR="$tmp/target" CARGO_NET_OFFLINE=true RUST_TEST_THREADS=1
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off PYTHONDONTWRITEBYTECODE=1 TZ=UTC
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
rustc -V | grep '^rustc 1\.88\.0 ' > "$out/toolchain.log"
python3 -Bu "$suite/instrument.py" "$src" "$tmp/src"
diff -ur -x .git -x target -x local -x __pycache__ -x '.venv*' "$src" "$tmp/src" \
    > "$out/trace.diff" || [[ $? == 1 ]]
test -s "$out/trace.diff"
cd "$tmp/src"
cargo build --locked --offline --release --bin nats-server 2>&1 | tee "$out/build.log"
bin="$CARGO_TARGET_DIR/release/nats-server"
sha256sum "$bin" | tee "$out/bin.sha256"
bash verification/go-r3-failover/check.sh "$oracle" "$out/live" "$bin" --rounds 2 \
    2>&1 | tee "$out/receipts.log"
python3 -Bu "$suite/timings.py" "$out/live" --mode "$4" --rounds 2 \
    --save "$out/timing.json" 2>&1 | tee "$out/timing.log"
sha256sum -c "$out/bin.sha256"
echo 'PASS diagnostic pairs only'
