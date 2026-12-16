#!/usr/bin/env python3
"""Install only the pinned official NATS release binary for the local comparison."""
from __future__ import annotations

import argparse
import hashlib
import io
import os
from pathlib import Path
import tarfile
import tempfile
from urllib.request import urlopen

VERSION = "2.15.4"
TAG_OBJECT = "13a6ce7eca8cbbe13beb27d85e6c63ba3cbed3af"
COMMIT = "0045630c9d65e23d6173642b071d4c5d78d0de87"
ARCHIVE_SHA = "f18e89a0646174fef4eae3ba9f6e8bec96f277657f089f1c2e6b51d3f37b9d85"
ORACLE_SHA = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
HERE = Path(__file__).resolve().parent
STEM = f"nats-server-v{VERSION}-linux-amd64"
URL = f"https://github.com/nats-io/nats-server/releases/download/v{VERSION}/{STEM}.tar.gz"


def check_digest(payload, expected):
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected:
        raise ValueError(f"SHA-256 mismatch: observed {actual}, expected {expected}")


def binary(data):
    check_digest(data, ARCHIVE_SHA)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        member = archive.getmember(STEM + "/nats-server")
        if not member.isfile():
            raise ValueError("expected the official regular file")
        with archive.extractfile(member) as f:
            data = f.read()
    check_digest(data, ORACLE_SHA)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="existing official tar.gz for offline provisioning")
    parser.add_argument("--output", type=Path, default=HERE / "oracle/nats-server")
    args = parser.parse_args()
    dest = args.output
    if dest.exists():
        check_digest(dest.read_bytes(), ORACLE_SHA)
        if not os.access(dest, os.X_OK):
            parser.error(f"pinned binary exists but is not executable: {dest}")
        print(f"verified {dest} sha256:{ORACLE_SHA}")
        return
    if args.archive:
        archive = args.archive.read_bytes()
    else:
        with urlopen(URL, timeout=60) as response:
            archive = response.read()
    payload = binary(archive)
    dest.parent.mkdir(parents=True, exist_ok=True)
    # Link a fully verified file; fail rather than overwrite a concurrently created path.
    with tempfile.TemporaryDirectory(dir=dest.parent) as d:
        temp = Path(d) / "nats-server"
        temp.write_bytes(payload)
        temp.chmod(0o755)
        os.link(temp, dest)
    print(f"installed {dest} sha256:{ORACLE_SHA}")


if __name__ == "__main__":
    main()
