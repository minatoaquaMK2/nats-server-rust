#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Focused Rust logic tests across the four Cargo workspaces. No external servers.
set -eu
if [ "$(uname -s)" != Linux ]; then
    echo 'blocked: staged owner and broker logic tests require Linux' >&2
    exit 77
fi
cd "$(dirname "$0")/../.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target/staged-logic}"
cargo test --offline --locked --lib -- \
    config::private_tests:: config::local_candidate:: replica_ingress:: cli_tests:: storage_guard::tests::
cargo test --offline --locked --bin nats-server -- local::tests::
cargo test --offline --locked -p nats-rust-transports --features private-routes --lib -- tls::peer::tests::
cargo test --offline --locked -p nats-rust-routes --features private-routes --lib
cargo test --offline --locked -p nats-rust-jetstream --features replica-apply --lib -- replica::tests::
cargo test --offline --locked --manifest-path distribution/local-owner-catalog/Cargo.toml \
    --lib -- pinned::tests:: publication::tests:: broker::tests:: broker::managed_tests:: enrollment::budget_tests::
cargo test --offline --locked --manifest-path experiments/openraft/Cargo.toml \
    -p nats-openraft-apply --features local-enrollment --lib
cargo test --offline --locked --manifest-path distribution/clustered/Cargo.toml \
    --features local-enrollment --bin nats-server -- local::tests::
