#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# No oracle process, client sockets or pre-existing input store needed.
set -eu
if [ "$(uname -s)" != Linux ]; then
    echo "blocked: the bound store, Go FileStore writer and failure tests require Linux" >&2
    exit 77
fi
cd "$(dirname "$0")/../.."
if [ -z "${CARGO_TARGET_DIR:-}" ]; then
    export CARGO_TARGET_DIR="$PWD/target/store-logic"
fi
rustc -V
cargo test --locked --offline -p nats-server-rust --lib -- storage_guard::tests:: config::handoff_ js_dispatch::go_file_tests::
cargo test --locked --offline -p nats-rust-jetstream --lib -- storage::
cargo test --locked --offline --manifest-path maintenance/store-compat/Cargo.toml
cargo test --locked --offline --manifest-path maintenance/store-compat/native-bridge/Cargo.toml
