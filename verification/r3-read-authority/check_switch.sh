#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Optional. Run only inside the existing isolated four-guest switch lab.
set -euo pipefail
umask 077
if [[ $# -lt 4 || $# -gt 5 ]]; then
    echo 'usage: bash check_switch.sh RUST GO LOCAL_KEYGEN NEW_EXTERNAL_OUTPUT [RUNS]' >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(id -u) != 1000 || ! -c /dev/hvc3 ]] ||
   ! grep -qw 'nats_vm=0' /proc/cmdline; then
    echo 'BLOCKED: requires the isolated Linux controller and three disposable voters' >&2
    exit 77
fi
suite=$(cd "$(dirname "$0")" && pwd)
rust=$(realpath "$1")
go=$(realpath "$2")
keygen=$(realpath "$3")
out=$(realpath -m "$4")
runs=1
if [[ $# == 5 ]]; then runs=$5; fi
[[ $runs =~ ^([1-9]|10)$ ]]
cd "$suite/../.."
case "$out/" in "$PWD/"*) echo 'keep output outside the source tree' >&2; exit 2;; esac
unset NATS_R3_LOCAL_OWNER NATS_RUST_EXPERIMENTAL_RAFT_CONFIG NATS_GO_ORACLE
export PYTHONDONTWRITEBYTECODE=1
mkdir "$out"
trap 'echo "$?" > "$out/exit"' EXIT
sha256sum -c "$suite/switch.sha256" > "$out/inputs.log"
sha256sum "$rust" "$go" "$keygen" > "$out/programs.sha256"
echo "$runs" > "$out/runs"
status=0
for ((run=1; run<=runs; run++)); do
    for target in stream consumer; do
        for kind in go candidate; do
            server=$rust
            if [[ $kind == go ]]; then server=$go; fi
            name=$run-$kind-$target
            cmd=(python3 -Bu "$suite/switch_lab.py" "$kind" "$target" "$server" "$keygen" "$out/$name")
            printf '%q ' "${cmd[@]}" > "$out/$name.command"
            echo "START $name"
            rc=0
            timeout -k 15s 240s "${cmd[@]}" > "$out/$name.log" 2>&1 || rc=$?
            echo "$rc" > "$out/$name.rc"
            if [[ $rc != 0 ]]; then
                status=1
                echo "FAIL $name ($rc)" >&2
                tail -12 "$out/$name.log" >&2
            else
                tail -1 "$out/$name.log"
            fi
        done
    done
done
sha256sum -c "$out/programs.sha256"
if [[ "$status" != 0 ]]; then exit "$status"; fi
python3 -B "$suite/switch_score.py" "$out"/[1-9]*-{go,candidate}-{stream,consumer} > "$out/replay.log"
python3 -B "$suite/test_switch.py" "$out" 2>&1 | tee "$out/controls.log"
echo 'PASS four-guest switch, progress, continuity and receipts'
