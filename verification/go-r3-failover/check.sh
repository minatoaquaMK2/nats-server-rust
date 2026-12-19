#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Preserve all receipts even if scoring or an offline control fails.
set -euo pipefail
umask 077
suite=$(cd "$(dirname "$0")" && pwd)
if [ "$#" -lt 3 ]; then
    echo "usage: bash check.sh GO_SRC NEW_OUTPUT RUST_SERVER [--rounds N] [--download]" >&2
    exit 2
fi
oracle=$1
out=$2
rust=$3
shift 3
python3 -Bu "$suite/collect.py" "$oracle" "$out" --rust "$rust" "$@"
python3 -Bu "$suite/receipts.py" "$out" --out "$out/results.json" | tee "$out/score.log"
python3 -Bu "$suite/controls.py" "$out" | tee "$out/controls.log"
