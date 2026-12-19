#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compute the takeover receipt from an independently trusted offline manifest.

Accept only a JSON manifest on stdin (see read_stream.manifest). This helper
never opens a store, changes permissions, stops services or approves a disk.
"""
import hashlib
import json
from pathlib import PurePosixPath
import stat
import struct
import sys


def digest(files):
    items = set(files) - {"."}
    if "jetstream" not in items or len(items) > 24:
        raise ValueError("expected one bounded jetstream tree")
    root = files["."]
    if not stat.S_ISDIR(root["mode"]):
        raise ValueError("expected store directory")
    result = hashlib.sha256(b"NATS-GO-TAKEOVER\x01")
    result.update(struct.pack("<QQ", root["dev"], root["ino"]))
    for name in sorted(items, key=lambda s: PurePosixPath(s).parts):
        path = PurePosixPath(name)
        if (path.parts[0] != "jetstream" or ".." in path.parts or str(path) != name
                or str(path.parent) not in files or not stat.S_ISDIR(files[str(path.parent)]["mode"])):
            raise ValueError("unexpected path")
        entry = files[name]
        rel = "/".join(path.parts[1:]).encode("utf-8")
        result.update(struct.pack("<I", len(rel)))
        result.update(rel)
        result.update(struct.pack("<QQ", entry["dev"], entry["ino"]))
        if stat.S_ISDIR(entry["mode"]) and entry["sha256"] is None:
            result.update(b"D")
        elif stat.S_ISREG(entry["mode"]) and entry["nlink"] == 1:
            content = bytes.fromhex(entry["sha256"])
            if len(content) != 32:
                raise ValueError("expected SHA-256 per file")
            result.update(b"F" + content)
        else:
            raise ValueError("unexpected entry")
    return result.hexdigest()


if __name__ == "__main__":
    print(digest(json.load(sys.stdin)))
