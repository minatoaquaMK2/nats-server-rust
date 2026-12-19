#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Build a disposable SDK/route probe source tree, keeping both original trees unchanged."""

import argparse
import shutil
from pathlib import Path

import instrument

SUITE = Path(__file__).resolve().parent
SCOPE = "nats_rust_routes::profile_span::Span"


def change(code, anchor, replacement):
    if code.count(anchor) != 1:
        raise ValueError(f"profile adapter no longer matches {anchor!r}")
    return code.replace(anchor, replacement)


def surround(code, stage, statement):
    return change(
        code,
        statement,
        f"\nlet prof_{stage} = {SCOPE}::start({stage});\n" + statement + f"\nprof_{stage}.finish();\n",
    )


def profile(src, dst):
    if dst.is_relative_to(src) or dst.is_relative_to(SUITE.parents[1]):
        raise ValueError("use a new, external scratch folder")
    shutil.copytree(
        src, dst, ignore=shutil.ignore_patterns(".git", "target", "local", "__pycache__", ".venv*")
    )
    instrument.probe(dst)
    routes = dst / "crates/nats-rust-routes/src"
    shutil.copyfile(SUITE / "profile_span.rs", routes / "profile_span.rs")
    with (routes / "lib.rs").open("a") as f:
        f.write("\npub mod profile_span;\n")
    path = routes / "control.rs"
    code = change(
        path.read_text(),
        """let sig = self
            .own
            .sign_control(&digest(&self.tx, serial, data))
            .map_err(|_| bad("failed to sign control message"))?;""",
        """
        let hash = crate::profile_span::Span::start(3);
        let message = digest(&self.tx, serial, data);
        let hash = hash.end();
        let signature = crate::profile_span::Span::start(4);
        let sig = self.own.sign_control(&message);
        let signature = signature.end();
        let sig = sig.map_err(|_| bad("failed to sign control message"))?;
        crate::profile_span::link(data, serial, hash, signature);""",
    )
    code = change(
        code,
        """self.peer
            .verify(&digest(&self.rx, serial, &data), &p.payload[8..OVERHEAD])
            .map_err(|_| bad("invalid control signature"))?;""",
        """
        let hash = crate::profile_span::Span::start(5);
        let message = digest(&self.rx, serial, &data);
        let hash = hash.end();
        let signature = crate::profile_span::Span::start(6);
        let verified = self.peer.verify(&message, &p.payload[8..OVERHEAD]);
        let signature = signature.end();
        verified.map_err(|_| bad("invalid control signature"))?;
        crate::profile_span::link(&data, serial, hash, signature);""",
    )
    path.write_text(code)
    raft = dst / "experiments/openraft/src/r3"
    path = raft / "metadata.rs"
    code = surround(path.read_text(), 1, "let read = read_index(raft).await.map(position);")
    code = surround(
        code,
        2,
        """let reply: Option<ApplyResult> =
                    map.call(target.id, rpc, INGRESS_LIMIT).await.ok()?;""",
    )
    path.write_text(code)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    a = parser.parse_args()
    profile(a.source.resolve(strict=True), a.destination.resolve())
