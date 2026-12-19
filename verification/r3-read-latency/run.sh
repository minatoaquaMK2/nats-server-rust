#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# No instrumented broker or SDK is used by the primary six-pair comparison.
set -euo pipefail
umask 077
if [[ $# != 2 ]]; then
    echo 'usage: bash run.sh PINNED_GO_SOURCE NEW_EXTERNAL_OUTPUT' >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(id -u) -eq 0 ]]; then
    echo 'BLOCKED: a disposable non-root Linux account and procfs are required' >&2
    exit 77
fi
cd "$(dirname "$0")/../.."
suite="$PWD/verification/r3-read-latency"
oracle=$(realpath "$1")
out=$(realpath -m "$2")
target=$(realpath -m "${CARGO_TARGET_DIR:-$out/target}")
for path in "$target" "$out"; do
    case "$path/" in "$PWD/"*|"$oracle/"*) echo "keep outputs outside the two sources" >&2; exit 2;; esac
done
[[ ! -e "$target" ]] || { echo 'choose a new build target' >&2; exit 2; }
mkdir -m 700 "$out"
trap 'echo "$?" > "$out/exit"' EXIT
export CARGO_TARGET_DIR="$target" CARGO_NET_OFFLINE=true RUST_TEST_THREADS=1
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off PYTHONDONTWRITEBYTECODE=1 TZ=UTC
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
rustc -V | grep '^rustc 1\.88\.0 ' > "$out/toolchain.log"
sha256sum -c "$suite/sync.sha256" > "$out/source-before.log"
python3 -Bu "$suite/test_timings.py" -v 2>&1 | tee "$out/tests.log"
python3 -Bu "$suite/test_profile.py" -v 2>&1 | tee "$out/profile-tests.log"
python3 -Bu "$suite/test_incomplete.py" -v 2>&1 | tee "$out/incomplete-tests.log"
python3 -Bu "$suite/test_logic.py" --out "$out/logic" 2>&1 | tee "$out/logic.log"
python3 -Bu "$suite/check.py" --out "$out/model" 2>&1 | tee "$out/model.log"
python3 -Bu "$suite/test_graph.py" "$out/model" 2>&1 | tee "$out/graph.log"
bash verification/r3-leader-transfer/run.sh "$oracle" "$out/primary" 2>&1 | tee "$out/primary.log"
status=0
python3 -Bu "$suite/timings.py" "$out/primary/live" --mode release --rounds 6 \
    --save "$out/six.json" 2>&1 | tee "$out/six.log" || status=$?
sha256sum -c "$out/primary/server.sha256"
python3 -Bu "$suite/test_images.py" "$target/release/nats-server" "$out/images" \
    2>&1 | tee "$out/images.log"
python3 -Bu "$suite/test_images.py" serial "$target/release/nats-server" "$out/serial" \
    2>&1 | tee "$out/serial.log"
sha256sum -c "$out/primary/server.sha256"
sha256sum -c "$suite/sync.sha256" > "$out/source-after.log"
if [[ $status != 0 ]]; then exit "$status"; fi
echo 'PASS six unmodified pairs, logic controls and bounded verification'
