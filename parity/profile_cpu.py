#!/usr/bin/env python3
"""Read real native CPU samples through the advertised loopback profile endpoint.

Requires Linux x86-64, Python 3.11+, and the Go toolchain's standalone pprof
reader as an independent test dependency, not a server runtime dependency.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import http.client
import json
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import urlsplit
from wire import check, publish, run, same


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--pprof", type=Path, required=True)
    args = parser.parse_args()
    exe = args.rust.resolve()
    with tempfile.TemporaryDirectory() as root, run(
            exe, args=["--profile", "-1", "--ports_file_dir", root], directory=root) as start:
        client = start()
        data = json.loads((Path(root) / f"{exe.name}_{start.process.pid}.ports").read_text())
        addr = urlsplit(data["profile"][0])
        same(addr.hostname, "127.0.0.1")

        def get(path, status):
            connection = http.client.HTTPConnection(addr.hostname, addr.port, timeout=45)
            try:
                connection.request("GET", "/debug/pprof/" + path)
                response = connection.getresponse()
                same(response.status, status, path)
                return response.read()
            finally:
                connection.close()

        check(b"profile?seconds" in get("", 200), "missing index")
        get("profile?seconds=0", 400)
        get("heap", 404)
        batch = publish("sample", b"abc") * 256
        count = 0
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(get, "profile?seconds=3", 200)
            while not result.done():
                same(client.flush(batch), [])
                count += 256
            profile = result.result()
        check(count > 0, "did not drive traffic during sampling")
        check(gzip.decompress(profile), "empty CPU profile")
        path = Path(root) / "native.pb.gz"
        path.write_bytes(profile)
        text = subprocess.check_output([args.pprof.resolve(), "-top", "-cum", "-nodecount=0",
                                        "-nodefraction=0", path], timeout=30).decode()
        totals = re.search(r"Total samples = ([0-9.]+)(\w+)", text)
        check(totals and float(totals.group(1)) > 0, "no samples from independent pprof reader")
        check("nats_server" in text, "missing server frames; use a non-stripped binary")
        print(json.dumps({"published": count, "bytes": len(profile),
                          "total_samples": "".join(totals.groups()), "server_frames": True,
                          "rust_sha256": hashlib.file_digest(exe.open("rb"), "sha256").hexdigest()}))


if __name__ == "__main__":
    main()
