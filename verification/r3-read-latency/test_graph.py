#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the complete metadata graph checker using only recorded DOT files."""
import argparse
from pathlib import Path
import re

from check_graph import check_graph


def controls(dot):
    lines = dot.splitlines()
    old = r'phase = \"Return\"'
    new = r'phase = \"Refused\"'
    changed = [line.replace(old, new) if r'path = \"Forwarded\"' in line else line
               for line in lines]
    yield "all-forwarded-refused", "\n".join(changed), "InTransit"

    removed = {line.split()[0] for line in lines
               if r'image = \"Advanced\"' in line and r'evidence = \"Floor\"' in line}
    keep = []
    for line in lines:
        if line.startswith("{rank = same;"):
            continue
        pair = re.match(r'^(-?\d+)(?: -> (-?\d+))? ', line)
        if not pair or removed.isdisjoint(pair.groups()):
            keep.append(line)
    yield "missing-advanced-floor", "\n".join(keep), "Checking"

    yield "wrong-action", dot.replace('label="Receive"', 'label="Finish"', 1), "InTransit"
    yield "missing-terminal-loop", re.sub(
        r'^-?\d+ -> -?\d+ \[label="Done".*\n', '', dot, count=1, flags=re.M
    ), "Done"


def verify_controls(dot):
    for label, variant, expected in controls(dot):
        try:
            check_graph(variant)
        except ValueError as e:
            if expected not in str(e) or "missing " not in str(e):
                raise
            print(f"DETECTED {label} at {expected}")
        else:
            raise ValueError(f"accepted {label}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="check.py --out directory")
    args = parser.parse_args()
    clean = (args.directory / "clean/graph.dot").read_text()
    for label in ("clean", "restored"):
        dot = (args.directory / label / "graph.dot").read_text()
        states, actions = check_graph(dot)
        print(f"PASS {label} {states} states, {sum(actions.values())} steps, {dict(actions)}")
    verify_controls(clean)


if __name__ == "__main__":
    main()
