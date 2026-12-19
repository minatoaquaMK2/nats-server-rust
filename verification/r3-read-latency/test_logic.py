#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Linux only. Exercise the product's native tests and prove they reject controlled mistakes."""
import argparse
from hashlib import sha256
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from check import CONTROLS, DECISION, ROOT, require, write

NATIVE = ["--manifest-path", "experiments/openraft/Cargo.toml", "-p", "nats-openraft-apply",
          "--features", "local-enrollment"]
JS = ["-p", "nats-rust-jetstream", "--features", "replica-apply"]
AUTH = "metadata_checks_authority_and_the_exact_returned_image"
REPORT = "metadata_never_uses_a_prior_session_prior_request_or_the_read_floor_for_a_newer_result"
ROSTER = "metadata_requires_the_committed_vote_and_pinned_roster"
READERS = "metadata_matches_ordered_info_without_changing_clock_deadlines_or_ack_holes"
MODULE = "experiments/openraft/src/r3/metadata.rs"


def mutations():
    for key, (old, new, rule) in CONTROLS.items():
        test = REPORT if rule in {"NewRequest", "SameSession", "CoversReply"} else AUTH
        yield key, DECISION, old, new, test
    yield "vote", MODULE, "&& m.vote.is_committed()", "", ROSTER
    yield "ack-is-read", MODULE, "op: ConsumerOp::Info,", \
        "op: ConsumerOp::Info | ConsumerOp::Ack { .. },", "metadata_excludes_every_mutation_and_fetch"
    yield "matched-is-applied", MODULE[:-3] + "/progress.rs", ".then_some(applied)", \
        ".then_some(matched)", ROSTER
    yield "mixed-readers", "crates/nats-rust-jetstream/src/replica.rs", \
        "replicated::info(s, &self.histories, stream, name, now)", \
        'replicated::info(s, &self.histories, stream, "WORK", now)', READERS


def run(work, out, label, crate, test=None):
    args = ["cargo", "test", "--offline", "--locked", *crate, "--lib", "--", test or "metadata_"]
    path = out / (label + ".log")
    with path.open("xb") as log:
        p = subprocess.run(args, cwd=work, stdout=log, stderr=subprocess.STDOUT, timeout=360)
    data = path.read_text()
    write(out / (label + ".json"), dict(command=args, exit=p.returncode))
    if test:
        require(p.returncode == 101 and f"::{test} ... FAILED" in data and
                "test result: FAILED. 0 passed; 1 failed; 0 ignored" in data and
                "panicked at" in data and "assertion" in data, f"unexpected control result, see {path}")
        print("DETECTED", label, test)
    else:
        count = 6 if crate == NATIVE else 3
        require(p.returncode == 0 and f"test result: ok. {count} passed; 0 failed; 0 ignored" in data,
                f"unexpected test result, see {path}")
        print("PASS", label, count)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    if sys.platform != "linux":
        print("BLOCKED Linux local-enrollment tests required", file=sys.stderr)
        sys.exit(77)
    out = args.out.resolve()
    require(not out.is_relative_to(ROOT), "use an external output")
    out.mkdir(parents=True)
    os.environ.update(CARGO_NET_OFFLINE="true", CARGO_TERM_COLOR="never", RUST_TEST_THREADS="1")
    with tempfile.TemporaryDirectory(prefix="r3-logic-") as tmp:
        work = Path(tmp) / "src"
        os.environ["CARGO_TARGET_DIR"] = str(Path(tmp) / "target")
        shutil.copytree(ROOT, work, ignore=shutil.ignore_patterns(".git", "target", "local",
                                                                "__pycache__", ".venv*"))
        run(work, out, "initial-native", NATIVE)
        run(work, out, "initial-jetstream", JS)
        edits = {}
        for key, rel, old, new, test in mutations():
            clean = (ROOT / rel).read_text()
            path = work / rel
            require(clean == path.read_text() and clean.count(old) == 1, f"review {key}")
            try:
                path.write_text(clean.replace(old, new))
                edits[key] = dict(file=rel, test=test, original=sha256(clean.encode()).hexdigest(),
                                  changed=sha256(path.read_bytes()).hexdigest())
                run(work, out, key, JS if test == READERS else NATIVE, test)
            finally:
                path.write_text(clean)
                require(path.read_bytes() == (ROOT / rel).read_bytes(), f"restore {rel}")
        write(out / "edits.json", edits)
        run(work, out, "restored-native", NATIVE)
        run(work, out, "restored-jetstream", JS)
        print(f"PASS {len(edits)} disposable controls, original and restored tests agree")


if __name__ == "__main__":
    main()
