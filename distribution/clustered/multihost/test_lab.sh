#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Run only inside the isolated driver guest. Never reuse an output directory.
set -euo pipefail
if [ "$(uname -s)" != Linux ] || [ "$(id -u)" != 1000 ] ||
   ! grep -qw 'nats_vm=0' /proc/cmdline || [ ! -c /dev/hvc3 ]; then
    echo 'blocked: the disposable Linux controller and three voters are required' >&2
    exit 77
fi
if [ "$#" -ne 5 ]; then
    echo "usage: $0 CANDIDATE PINNED_GO PREVIOUS KEYGEN NEW_OUTPUT_DIR" >&2
    exit 2
fi
rust=$1 go=$2 previous=$3 keygen=$4 out=$5
dir=$(dirname "$0")
umask 077
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG NATS_GO_ORACLE
mkdir "$out"
sha256sum "$rust" "$go" "$previous" "$keygen" "$dir"/*.py > "$out/inputs.sha256"
run() {
    local name=$1 rc=0
    shift
    printf '%q ' "$@" > "$out/$name.command"
    echo >> "$out/$name.command"
    printf 'start %s %s\n' "$(date -u +%FT%T)" "$name" | tee -a "$out/sequence"
    timeout -k 10 600 "$@" > "$out/$name.log" 2>&1 || rc=$?
    echo "$rc" > "$out/$name.rc"
    printf 'end %s %s %s\n' "$(date -u +%FT%T)" "$name" "$rc" | tee -a "$out/sequence"
    if [ "$rc" -ne 0 ]; then
        tail -20 "$out/$name.log" >&2
        return "$rc"
    fi
    sha256sum --quiet -c "$out/inputs.sha256"
}
case_run() {
    local name=$1 program=$2 server=$3
    shift 3
    run "$name" python3 -B -u "$dir/lab.py" "$program" "$server" "$keygen" "$out/$name" "$@"
}
run logic python3 -B "$dir/test_lab.py" -v
case_run go go "$go"
case_run previous previous "$previous"
case_run roster candidate "$rust" --guard roster
case_run renewed-cert candidate "$rust" --guard renewed-cert
for i in 1 2 3; do
    case_run "failover-$i" candidate "$rust"
    case_run "partition-$i" candidate "$rust" --partition
done
