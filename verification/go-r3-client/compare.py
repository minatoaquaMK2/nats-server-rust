#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check both raw SDK traces, then compare each semantically stable observation."""
import argparse
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
READERS = ("WORK", "AUDIT")
SDK = "github.com/nats-io/nats.go"
VERSION = "v1.55.0"
PIN = "h1:Ng8QKHdvdHIWoaiq0+d/aH1BWkxvcJxWJ0Y/9BPKx3M="
FIELDS = ("DeliveredConsumer", "DeliveredStream", "AckConsumer", "AckStream", "Pending", "Outstanding")


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(file):
    return json.loads(file.read_bytes())


def position(snapshot, identity, cursors, where):
    check([snapshot["StreamCreated"], *snapshot["Created"]] == identity, f"{where}: identity changed")
    rows = snapshot["Positions"]
    check(len(rows) == 2, f"{where}: durable count")
    result = {}
    for i, name in enumerate(READERS):
        at = cursors[i]
        want = [at, at, at, at, 5 - at, 0]
        actual = [rows[i][field] for field in FIELDS]
        for key, value, expected in zip(FIELDS, actual, want):
            check(type(value) is int and value == expected, f"{where} {name} {key}: {value} != {expected}")
        result[name] = actual
    return result


def clients(directory, side):
    paths = directory / side
    configs = read(paths / "config.json")
    check(set(configs) == set("ABC"), f"{side}: three configs")
    for name, config in configs.items():
        check(config.startswith(f'server_name: {name}\nhost: "127.0.0.1"\nport: ')
              and 'jetstream { store_dir: "store" }' in config
              and 'listen: "127.0.0.1:' in config and config.count("nats-route://127.0.0.1:") == 2,
              f"{side} {name}: expected same-host fixed group")
    port = configs["A"].splitlines()[2].split()[-1]
    client_bin = None
    state_file = None
    result = []
    cursors = [0, 0]
    identity = None
    last = None
    proc_ids = set()
    binary = None
    for phase, readers in (("before", (0, 1, 0)), ("resume", (1, 0))):
        label = f"{side}/{phase}"
        check(not (paths / (phase + ".stderr")).read_bytes(), f"{label}: nonempty client stderr")
        meta = read(paths / (phase + "-processes.json"))
        argv = meta["client"]
        if client_bin is None:
            client_bin, state_file = argv[0], argv[-1]
        check(argv == [client_bin, "-phase", phase, "-port", port, "-state", state_file]
              and state_file.endswith(f"/{side}/before.json"), f"{label}: client command changed")
        check([v["server"] for v in meta["voters"]] == list("ABC"), f"{label}: voters")
        for v in meta["voters"]:
            check(v["exit"] == 0 and not v.get("forced"), f"{label}: clean stop of {v['server']}")
            check(v["argv"][1:] == ["-c", "server.conf"], f"{label}: ordinary invocation")
            if binary is None:
                binary = v["argv"][0]
            check(binary == v["argv"][0], f"{label}: changed server")
            check(v["pid"] not in proc_ids, f"{label}: require evidence of new processes")
            proc_ids.add(v["pid"])
        trace = [json.loads(line) for line in (paths / (phase + ".ndjson")).read_bytes().splitlines()]
        check(len(trace) == (9 if phase == "before" else 3), f"{label}: trace length")
        if phase == "before":
            for seq in range(1, 6):
                event = trace.pop(0)
                check(event == {"published": seq, "body": f"order-{seq}"}, f"{label}: PubAck {seq}")
                result.append(event)
        binding = trace.pop(0)
        check(binding["phase"] == phase, f"{label}: phase tag")
        snap = binding["bound"]
        if phase == "before":
            identity = [snap["StreamCreated"], *snap["Created"]]
            check(len(identity) == 3 and all(str(x).endswith("Z") for x in identity), f"{label}: timestamps")
        else:
            check(last == read(paths / "before.json") == snap, f"{label}: saved state differs")
        result.append({"bind": phase, "positions": position(snap, identity, cursors, label)})
        for event, index in zip(trace, readers, strict=True):
            name = READERS[index]
            cursors[index] += 1
            n = cursors[index]
            tag = f"{label} {name} ACK {n}"
            check((event["reader"], event["acked"], event["body"]) == (name, n, f"order-{n}"),
                  f"{tag}: delivery order or content")
            last = event["snapshot"]
            result.append({"reader": name, "ack": n, "body": event["body"],
                           "positions": position(last, identity, cursors, tag)})
    disks = read(paths / "stores.json")
    check(set(disks) == set("ABC") and len({tuple(v) for v in disks.values()}) == 3, f"{side}: three stores")
    return result


def compare(directory):
    summary = read(directory / "summary.json")
    build = read(directory / "build.json")
    check((build["sdk"], build["version"]) == (SDK, VERSION), "SDK selection")
    check(build["GOPROXY"] == "off" and (directory / "build.rc").read_text().strip() == "0",
          "offline build missing")
    for name in ("client.go", "positions.go", "positions_test.go"):
        check(hashlib.sha256((HERE / name).read_bytes()).hexdigest() == build["go_files"][name],
              f"source changed: {name}")
    check(f"\tdep\t{SDK}\t{VERSION}\t{PIN}" in (directory / "client.version").read_text(),
          "client binary version and checksum")
    for side in ("go", "rust"):
        check(summary[side]["status"] == "PASS" and read(directory / side / "status.json") == summary[side],
              f"{side}: incomplete or failed run")
    check(summary["go"]["client_sha256"] == summary["rust"]["client_sha256"], "different SDK binaries")
    for name, sha in (("client", summary["go"]["client_sha256"]), ("go-server", summary["go"]["sha256"])):
        if (directory / name).exists():
            check(hashlib.sha256((directory / name).read_bytes()).hexdigest() == sha,
                  f"{name} does not match recorded binary")
    go, rust = (clients(directory, side) for side in ("go", "rust"))
    for i, (left, right) in enumerate(zip(go, rust, strict=True), 1):
        check(left == right, f"first difference at event {i}: Go {left}, Rust {right}")
    return {"match": True, "client_sha256": summary["go"]["client_sha256"],
            "go_sha256": summary["go"]["sha256"], "rust_sha256": summary["rust"]["sha256"],
            "events": go}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+")
    parser.add_argument("--out", type=Path, help="new JSON file for the common observations")
    opts = parser.parse_args()
    check(len({x.resolve() for x in opts.runs}) == len(opts.runs), "duplicate run directory")
    witness = None
    for directory in opts.runs:
        try:
            actual = compare(directory)
            check(witness is None or witness == actual, "different binaries or observations across runs")
        except (OSError, ValueError, KeyError, TypeError, IndexError) as e:
            raise SystemExit(f"FAIL {directory}: {e}") from e
        print(f"MATCH {directory.name}: 5 PubAcks, 2 binds, 5 confirmed pulls, 12 clean process exits")
        witness = actual
    if opts.out:
        with opts.out.open("x") as f:
            json.dump({"runs": [d.name for d in opts.runs], **witness}, f, indent=2)
            f.write("\n")


if __name__ == "__main__":
    main()
