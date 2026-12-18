#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Run on Linux with the minimum toolchain on PATH. Leave the default binary last.
set -eu
cd "$(dirname "$0")/.."

cargo metadata --locked --format-version 1 --no-deps | python3 -c '
import json, sys
root = next(p for p in json.load(sys.stdin)["packages"] if p["name"] == "nats-server-rust")
if root["rust_version"] != "1.88":
    sys.exit("expected nats-server-rust rust-version 1.88, got %s" % root["rust_version"])
if "local-enrollment" not in root["features"]["default"]:
    sys.exit("local-enrollment must be enabled by default")
'

if [ "$(uname -s)" != Linux ]; then
    echo "blocked: the default clustered build requires Linux" >&2
    exit 77
fi
export RUSTC="${RUSTC:-rustc}"
for tool in "$RUSTC" cargo; do
    version=$("$tool" --version)
    echo "$version"
    case "$version" in
        *" 1.88.0 "*) ;;
        *) echo "expected Rust 1.88.0 and Cargo 1.88.0" >&2; exit 1 ;;
    esac
done

cargo build --locked --release --bin nats-server --no-default-features
cargo build --locked --release --bin nats-server
