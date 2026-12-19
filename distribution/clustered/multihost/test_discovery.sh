#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Each case owns new credentials and data on the isolated guests.
set -euo pipefail
if [ "$(uname -s)" != Linux ] || [ "$(id -u)" != 1000 ] ||
   ! grep -qw 'nats_vm=0' /proc/cmdline || [ ! -c /dev/hvc3 ]; then
    echo 'blocked: the disposable Linux controller and three voters are required' >&2
    exit 77
fi
if [ "$#" -ne 4 ]; then
    echo "usage: $0 CANDIDATE PINNED_GO KEYGEN NEW_OUTPUT_DIR" >&2
    exit 2
fi
rust=$1 go=$2 key=$3 out=$4
dir=$(dirname "$0")
umask 077
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG NATS_GO_ORACLE
mkdir "$out"
sha256sum "$rust" "$go" "$key" "$0" "$dir"/*.py "$dir"/../consumer_fixture.py > "$out/inputs.sha256"
run() {
    local name=$1-$2${3:+-$3} rc=0 binary=$rust
    if [ "$1" = go ]; then binary=$go; fi
    local cmd=(python3 -B -u "$dir/discovery.py" "$1" "$2" "$binary" "$key" "$out/$name")
    printf '%q ' "${cmd[@]}" > "$out/$name.command"
    echo >> "$out/$name.command"
    printf 'start %s %s\n' "$(date -u +%FT%T)" "$name" | tee -a "$out/sequence"
    timeout -k 10 180 "${cmd[@]}" > "$out/$name.log" 2>&1 || rc=$?
    echo "$rc" > "$out/$name.rc"
    printf 'end %s %s %s\n' "$(date -u +%FT%T)" "$name" "$rc" | tee -a "$out/sequence"
    if [ "$rc" -ne 0 ]; then tail -20 "$out/$name.log" >&2; return "$rc"; fi
    sha256sum --quiet -c "$out/inputs.sha256"
}
for program in go candidate; do
    if [ "$program" = go ]; then
        for scenario in plain default alias hidden-alias; do run go "$scenario"; done
    else
        run candidate split-roster
    fi
    for scenario in explicit hidden mixed suppressed alone ip-only; do
        run "$program" "$scenario"
    done
    for round in 1 2 3; do
        for scenario in late-join joined restart; do run "$program" "$scenario" "$round"; done
    done
done
