#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Separate build and run so an independent observer can attach to this one
# disposable executable. Never execute a broker or this driver as root.
set -euo pipefail
umask 077
usage() {
    cat >&2 <<'EOF'
bash profile.sh build SOURCE NEW_EXTERNAL_BUILD
bash profile.sh run PINNED_GO_SOURCE BUILD NEW_EXTERNAL_RESULTS [PAIRS]
bash profile.sh join RESULTS BPF_STDOUT BPF_STDERR
EOF
    exit 2
}
[[ $# -ge 3 ]] || usage
suite=$(cd "$(dirname "$0")" && pwd)
if [[ $(uname -s) != Linux || $(id -u) -eq 0 ]]; then
    echo 'BLOCKED use a disposable non-root Linux account with procfs' >&2
    exit 77
fi
export CARGO_NET_OFFLINE=true GOWORK=off GOPROXY=off GOTOOLCHAIN=local TZ=UTC PYTHONDONTWRITEBYTECODE=1
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG
fresh() {
    local dst=$1 root
    shift
    for root in "$@" "$(realpath "$suite/../..")"; do
        case "$dst/" in "$root/"*) echo 'use new external directories' >&2; exit 2;; esac
    done
    mkdir -m 700 "$dst"
}
case "$1" in
build)
    [[ $# == 3 ]] || usage
    src=$(realpath "$2")
    build=$(realpath -m "$3")
    [[ $build =~ ^/[A-Za-z0-9._/-]+$ ]] || { echo 'use a simple path for bpftrace' >&2; exit 2; }
    fresh "$build" "$src"
    trap 'echo "$?" > "$build/build.exit"' EXIT
    rustc -V | grep '^rustc 1\.88\.0 ' > "$build/toolchain.log"
    python3 -Bu "$suite/profile_copy.py" "$src" "$build/src"
    diff -ur -x .git -x target -x local -x __pycache__ -x '.venv*' "$src" "$build/src" \
        > "$build/trace.diff" || [[ $? == 1 ]]
    test -s "$build/trace.diff"
    cd "$build/src"
    export CARGO_TARGET_DIR="$build/target"
    cargo build --release --locked --offline --bin nats-server 2>&1 | tee "$build/build.log"
    bin="$build/target/release/nats-server"
    nm "$bin" | grep ' T nats_r3_diagnostic_span$' | tee "$build/symbol"
    sha256sum "$bin" | tee "$build/bin.sha256"
    sed -e "s|@BROKER@|$bin|g" -e "s|@RUNNER@|$(id -u)|g" "$suite/profile.bt" > "$build/observer.bt"
    ;;
run)
    [[ $# == 4 || $# == 5 ]] || usage
    go=$(realpath "$2")
    build=$(realpath "$3")
    out=$(realpath -m "$4")
    n=2
    if [[ $# == 5 ]]; then n=$5; fi
    [[ $n =~ ^[1-9][0-9]*$ ]] || usage
    [[ $(cat "$build/build.exit") == 0 ]]
    fresh "$out" "$go" "$build"
    trap 'echo "$?" > "$out/exit"' EXIT
    echo "$n" > "$out/pairs"
    cd "$build/src"
    bin="$build/target/release/nats-server"
    sha256sum "$bin" | tee "$out/bin.sha256"
    cmp "$build/bin.sha256" "$out/bin.sha256"
    bash verification/go-r3-failover/check.sh "$go" "$out/live" "$bin" --rounds "$n" \
        2>&1 | tee "$out/receipts.log"
    python3 -Bu "$suite/timings.py" "$out/live" --mode read-index --rounds "$n" \
        --save "$out/timing.json" 2>&1 | tee "$out/timing.log"
    python3 -Bu "$suite/profile_report.py" "$out/live" --rounds "$n" \
        --save "$out/profile.json" 2>&1 | tee "$out/profile.log"
    sha256sum -c "$out/bin.sha256"
    ;;
join)
    [[ $# == 4 ]] || usage
    out=$(realpath "$2")
    [[ $(cat "$out/exit") == 0 && -f $4 && ! -s $4 && ! -e $out/ebpf.log ]] || {
        echo 'require successful SDK capture, clean bpftrace stderr and fresh output' >&2
        exit 1
    }
    python3 -Bu "$suite/profile_report.py" "$out/live" --rounds "$(cat "$out/pairs")" \
        --bpf "$3" --save "$out/ebpf.json" 2>&1 | tee "$out/ebpf.log"
    ;;
*) usage;;
esac
