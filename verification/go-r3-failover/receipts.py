#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independently rescore SDK, lifecycle, local socket and original-store records."""
import argparse
from calendar import timegm
from collections import Counter, deque
from datetime import datetime
import json
from pathlib import Path
import re

from lab import NODES, tcp_endpoint
from compare import READERS, SDK, VERSION, PIN, check, position, read
from check_replay import rust_row
from verify import GO_SOURCE, MODULE_PIN
from run import write

# Explicit oracle, independent of the Go call plan. Order is WORK, AUDIT.
CURSORS = {
    "setup": (0, 0), "initial": (0, 0), "WORK-1": (1, 0), "AUDIT-1": (1, 1),
    "WORK-2": (2, 1), "before": (2, 1), "elected": (2, 1), "AUDIT-2": (2, 2),
    "WORK-3": (3, 2), "advanced": (3, 2), "joined": (3, 2), "returned": (3, 2),
    "final": (3, 2), "disk": (3, 2),
}
TWO_UP = {"elected", "AUDIT-2", "WORK-3", "advanced"}


def trace(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def take(rows, kind, **fields):
    check(rows, f"missing {kind} {fields}")
    row = rows.popleft()
    for k, v in dict(event=kind, **fields).items():
        check(row.get(k) == v, f"expected {kind} {k}={v}, got {row.get(k)}")
    return row


def cluster(group, down):
    lead = group["leader"]
    peers = group["replicas"]
    check(group["name"] == "triple" and lead != down and len(peers) == 2
          and {lead, *(p["name"] for p in peers)} == set(NODES), "incorrect leadership or membership")
    for p in peers:
        current = p["current"] and not p.get("offline", False)
        check(current == (p["name"] != down), "replica readiness contradicts process state")
    return lead


def sequence(pair, n):
    return (pair["consumer_seq"], pair["stream_seq"]) == (n, n)


def check_read(v, stage, created, missing=None):
    """Cross-check actual SDK fields, including successful portions of a read."""
    want = CURSORS[stage]
    stream = v["Stream"]
    readers = v["Consumers"]
    check(len(readers) == 2, "wrong consumer count")
    if missing is not None:
        count = ["StreamInfo", "ConsumerInfo/WORK", "ConsumerInfo/AUDIT"].index(missing)
        check([obj is not None for obj in [stream, *readers]] == [i < count for i in range(3)],
              "partial read order")
        if not count:
            return
    else:
        position(v["State"], created, want, stage)
    cfg, state = stream["config"], stream["state"]
    check(stream["created"] == created[0] and cfg["name"] == "ORDERS" and cfg["storage"] == "file"
          and cfg["subjects"] == ["orders.events"] and cfg["num_replicas"] == 3, f"{stage} stream identity")
    check([state[k] for k in ("first_seq", "last_seq", "messages", "consumer_count")] == [1, 5, 5, 2],
          f"{stage} stream state")
    for i, name in enumerate(READERS):
        c, n = readers[i], want[i]
        if c is None and missing is not None:
            continue
        config = c["config"]
        check(c["name"] == config["durable_name"] == name and c["stream_name"] == "ORDERS"
              and c["created"] == created[i+1] and config["num_replicas"] == 3
              and config["ack_policy"] == "explicit" and not config.get("deliver_subject")
              and config["filter_subject"] == "orders.events", f"{stage} {name} identity")
        check(sequence(c["delivered"], n) and sequence(c["ack_floor"], n)
              and c["num_pending"] == 5-n and c["num_ack_pending"] == c["num_redelivered"] == 0,
              f"{stage} {name} SDK position")


def sdk(session, disk, ports, pick):
    rows = deque(session)
    conns, pids, leaders, snapshots, errors = {}, {}, {}, {}, []
    waiting = Counter()
    old = ""

    def dial(role, name):
        event = take(rows, "dial", role=role, allow_reconnect=False)
        c = event["connection"]
        check(c["Server"] == name and c["ID"] and c["CID"] > 0 and c["Remote"] == ports[name]
              and all(c[k] == 0 for k in ("Reconnects", "Disconnects", "Reconnected", "Closed", "AsyncErrors")),
              f"{role} connection")
        conns[role], pids[role] = c, event["pid"]

    def snapshot(stage, kind="barrier", role="retained"):
        while rows and rows[0]["event"] in ("read-error", "converging"):
            entry = rows.popleft()
            check(entry["stage"] == stage, "unexpected transition stage")
            if entry["event"] == "read-error":
                check(stage in {"elected", "joined", "returned", "disk"}, "read failure during stable operations")
                check_read(entry["partial"], stage, created, entry["api"])
                if "response" in entry:
                    check(entry["response"]["code"] == 503, "unexpected API error")
                else:
                    check(entry["error"] in ("context deadline exceeded", "nats: timeout",
                                             "nats: no responders available for request"),
                          "unexpected SDK error")
                errors.append({k: v for k, v in entry.items() if k not in ("partial", "event")})
            else:
                check_read(entry["view"], stage, created)
                waiting[stage] += 1
        kwargs = {} if kind == "setup" else {"role": role} if kind == "observer" else {"stage": stage}
        event = take(rows, kind, **kwargs)
        if kind != "setup":
            check(event["connection"] == conns[role], f"{stage} SDK connection changed")
        v = event["view"]
        check_read(v, stage, created)
        down = old if stage in TWO_UP else ""
        leaders[stage] = [cluster(obj["cluster"], down) for obj in (v["Stream"], *v["Consumers"])]
        snapshots[stage] = v["State"]

    def consume(stage):
        who, seq = stage.split("-")
        n = int(seq)
        delivery = take(rows, "delivery", stage=stage, subject="orders.events", body=f"order-{n}")
        m = delivery["metadata"]
        check(m["Stream"] == "ORDERS" and m["Consumer"] == who and m["NumDelivered"] == 1
              and m["NumPending"] == 5-n and sequence(m["Sequence"], n), f"{stage} delivery")
        take(rows, "confirmed", stage=stage)
        snapshot(stage, "progress")

    dial("setup", "A")
    created = [take(rows, "stream")["info"]["created"]]
    for name in READERS:
        info = take(rows, "consumer")["info"]
        check(info["name"] == name, "creation order")
        created.append(info["created"])
    check(all(created), "missing creation times")
    for i in range(1, 6):
        ack = take(rows, "published", body=f"order-{i}")["receipt"]
        check(ack["stream"] == "ORDERS" and ack["seq"] == i and not ack.get("duplicate"), "publish receipt")
    snapshot("setup", "setup")
    old = leaders["setup"][0]
    dial("retained", sorted(set(NODES) - {old})[pick])
    for name in READERS:
        take(rows, "bound", name=name)
    snapshot("initial")
    for stage in ("WORK-1", "AUDIT-1", "WORK-2"):
        consume(stage)
    snapshot("before")
    check(all(v[0] == old for v in leaders.values()), "leader changed before signal")
    snapshot("elected")
    for stage in ("AUDIT-2", "WORK-3"):
        consume(stage)
    snapshot("advanced")
    check(len({leaders[s][0] for s in TWO_UP}) == 1, "unstable new leader")
    snapshot("joined")
    dial("returned", old)
    snapshot("returned", "observer", "returned")
    snapshot("final")
    take(rows, "done")
    check(not rows, "extra SDK operations")
    rows = deque(disk)
    dial("disk", old)
    snapshot("disk", "observer", "disk")
    take(rows, "done")
    check(not rows, "extra disk operations")
    return dict(connections=conns, pids=pids, leaders=leaders, states=snapshots,
                transient_reads=errors, converging=dict(waiting))


def timestamp(row):
    # SDK emits RFC3339Nano in UTC. Avoid rounding the barrier to milliseconds.
    stamp = row["at"]
    check(stamp.endswith("Z"), "expected UTC")
    whole, _, fraction = stamp[:-1].partition(".")
    return timegm(datetime.fromisoformat(whole).timetuple()) * 10**9 + int(fraction.ljust(9, "0"))


def chronology(session, disk, records):
    # The driver releases the client only after it has acted on that barrier.
    # Cross-check both sides of the pipe using the same guest clock.
    for events, mode in ((session, "session"), (disk, "disk")):
        times = [timestamp(row) for row in events]
        check(times == sorted(times), "SDK chronology")
        end = next(r for r in records if r["event"] == "client-exit" and r["mode"] == mode)
        check(times[-1] <= end["utc_ns"], "SDK trace after client exit")
        if mode == "disk":
            cold = next(r for r in records if r.get("phase") == "disk")
            check(times[0] > cold["utc_ns"], "disk check before restart")
        for i, row in enumerate(events):
            if row["event"] != "barrier":
                continue
            stage = row["stage"]
            times_at = {r["event"]: r["utc_ns"] for r in records if r.get("stage") == stage}
            check(times[i] <= times_at["socket"] <= times_at["release"] <= times[i+1],
                  f"{stage} SDK/supervisor chronology")


def lifecycle(records, obs, paths, ports, pick):
    """Replay the supervisor as a state machine. No gap allows a replacement client."""
    rows = deque(records)
    check(all(a["clock"] < b["clock"] for a, b in zip(records, records[1:])), "lifecycle chronology")
    live, starts, seen = {}, {}, set()
    storage, samples = [], []
    retained = obs["connections"]["retained"]
    old, new = (obs["leaders"][s][0] for s in ("before", "elected"))
    root = Path(records[0]["cwd"]).parent

    def start(names, phase):
        for name in names:
            r = take(rows, "start", phase=phase, name=name, cwd=str(root / name),
                     argv=[paths["server"], "-c", "server.conf"])
            pid = r["pid"]
            check(pid > 0 and pid not in seen and name not in live, "server process reused")
            seen.add(pid)
            live[name] = starts[phase, name] = pid
        return r["clock"]

    def stop(names, reason):
        for name in names:
            signalled = take(rows, "signal", name=name, reason=reason, pid=live[name], signal="SIGTERM")
        for name in names:
            stopped = take(rows, "exit", name=name, reason=reason, pid=live.pop(name), code=0, forced=False)
        return signalled["clock"], stopped["clock"]

    def disk(stage):
        stores = take(rows, "disks", stage=stage)["stores"]
        check(set(stores) == set(NODES) and len({tuple(v) for v in stores.values()}) == 3,
              "expected three distinct stores")
        check(not storage or storage[0] == stores, "store identity changed")
        storage.append(stores)

    def client(mode):
        pid = obs["pids"]["retained" if mode == "session" else "disk"]
        check(pid > 0 and pid not in seen, "client PID reused")
        seen.add(pid)
        flags = ["-pick", str(pick)] if mode == "session" else ["-disk-read", old]
        cmd = [paths["client"], "-ports", ",".join(ports[n].split(":")[1] for n in NODES), *flags]
        take(rows, "client", mode=mode, pid=pid, argv=cmd)
        return pid

    def observe(stage):
        pair = take(rows, "socket", stage=stage, live=live, connection=retained)["sockets"]
        check(len(pair) == 2 and pair[0]["inode"] != pair[1]["inode"], "missing socket ends")
        check(not samples or pair == samples[0], f"{stage} original TCP socket changed")
        local, remote = tcp_endpoint(retained["Local"]), tcp_endpoint(retained["Remote"])
        for end, pid in zip(pair, [main_pid, live[retained["Server"]]]):
            check(end["pid"] == pid and end["fd"] >= 0 and end["inode"] > 0 and end["state"] == "01"
                  and end["uid"] == paths["uid"] and (end["local"], end["remote"]) == (local, remote),
                  "wrong established socket owner or tuple")
            local, remote = remote, local
        samples.append(pair)
        if stage != "stopped":
            row = take(rows, "observe", stage=stage, leader=obs["leaders"][stage][0],
                       positions=obs["states"][stage])
            return row["clock"]

    start(NODES, "start")
    main_pid = client("session")
    check(main_pid == obs["pids"]["setup"] == obs["pids"]["returned"], "SDK session PID changed")
    observe("initial")
    take(rows, "release", stage="initial")
    observe("before")
    disk("before")
    sent, exited = stop([old], "leader")
    observe("stopped")
    take(rows, "release", stage="before")
    elected = observe("elected")
    take(rows, "release", stage="elected")
    observe("advanced")
    disk("restart")
    restarted = start([old], "return")
    take(rows, "release", stage="advanced")
    joined = observe("joined")
    disk("joined")
    take(rows, "release", stage="joined")
    observe("final")
    disk("final")
    take(rows, "release", stage="final")
    take(rows, "client-exit", mode="session", pid=main_pid, code=0, complete=True)
    stop(NODES, "after-session")
    disk("cold")
    start(NODES, "disk")
    cold_pid = client("disk")
    take(rows, "client-exit", mode="disk", pid=cold_pid, code=0, complete=True)
    disk("verified")
    stop(NODES, "complete")
    check(not rows, "unexpected process action")
    ms = dict(term_to_exit=exited-sent, exit_to_observation=elected-exited, start_to_join=joined-restarted)
    summary = dict(old=old, new=new, retained=retained["Server"], cid=retained["CID"],
                   tcp_inodes=[s["inode"] for s in samples[0]])
    return dict(summary=summary, sockets=samples[0], socket_samples=len(samples), root=str(root),
                elapsed_ms={k: round(v / 1e6, 3) for k, v in ms.items()}, stores=storage[0]), starts


def go_handoff(base, starts, summary):
    def at(name, text):
        pid = starts["start", name]
        lines = (base / f"start-{name}.log").read_text().splitlines()
        matches = [line.split() for line in lines if line.startswith(f"[{pid}] ") and text in line]
        check(matches, f"missing Go log for {name}: {text}")
        return datetime.strptime(" ".join(matches[0][1:3]), "%Y/%m/%d %H:%M:%S.%f")

    old, new = summary["old"], summary["new"]
    label = "JetStream cluster new stream leader for '$G > ORDERS'"
    initial, trapped = at(old, label), at(old, 'Trapped "terminated" signal')
    elected, exited = at(new, label), at(old, "Server Exiting..")
    check(initial <= trapped <= exited, "old leader log order")
    # This interval is diagnostic, not a required ordering or a duration bound.
    return {"initial": str(initial), "trapped": str(trapped), "new_leader": str(elected),
            "exiting": str(exited), "new_minus_exiting_ms": round((elected-exited).total_seconds()*1e3, 3)}


def recovery(base, side, old, starts):
    results = {}
    for phase, name in [("return", old), *(("disk", n) for n in NODES)]:
        key = f"{phase}-{name}"
        pid = starts[phase, name]
        lines = (base / f"{key}.log").read_text().splitlines()
        if side == "go":
            for text in ("Restored 5 messages for stream '$G > ORDERS'",
                         "Recovering 2 consumers for stream - '$G > ORDERS'"):
                check(sum(line.startswith(f"[{pid}] ") and text in line for line in lines) == 1,
                      f"{key} missing {text}")
            results[key] = dict(pid=pid, messages=5, consumers=2)
        else:
            records = [json.loads(s) for s in lines if s.startswith("{")]
            check(len(records) == 1, f"{key} missing or ambiguous local replay")
            row = records[0]
            cursor = CURSORS["before" if phase == "return" else "disk"]
            rust_row(row, pid, {k: [x, x, x, x, 5-x, 0] for k, x in zip(READERS, cursor)})
            results[key] = row
    if side == "rust":
        cold = [results[f"disk-{n}"] for n in NODES]
        check(len({r["image_sha256"] for r in cold}) == 1, "quiescent replay images differ")
        check(all(r["committed"]["index"] > results[f"return-{old}"]["committed"]["index"] for r in cold),
              "no local progress after rejoin")
    return results


def addresses(configs):
    check(set(configs) == set(NODES), "three server configs required")
    ports, routes = {}, {}
    for n in NODES:
        lines = configs[n].splitlines()
        check(lines[0] == f"server_name: {n}" and lines[1] == 'host: "127.0.0.1"'
              and lines[3:6] == ['jetstream { store_dir: "store" }', 'cluster {', '  name: triple']
              and lines[8:] == ['  pool_size: -1', '  compression: off', '}'], "unexpected config")
        ports[n] = "127.0.0.1:" + re.fullmatch(r"port: (\d+)", lines[2])[1]
        routes[n] = re.fullmatch(r'  listen: "(127\.0\.0\.1:\d+)"', lines[6])[1]
        tcp_endpoint(ports[n])
        tcp_endpoint(routes[n])
    check(len(set(ports.values()) | set(routes.values())) == 6, "duplicate address")
    for n in NODES:
        expected = ["nats-route://" + routes[k] for k in NODES if k != n]
        check(configs[n].splitlines()[7] == "  routes: " + json.dumps(expected), "unexpected routes")
    return ports


def inspect(base, side, pick, paths):
    for mode in ("session", "disk"):
        check(not (base / (mode + ".stderr")).read_bytes(), "unexpected SDK stderr")
    ports = addresses(read(base / "config.json"))
    session, disk, records = (trace(base / f"{n}.ndjson") for n in ("session", "disk", "processes"))
    obs = sdk(session, disk, ports, pick)
    result, starts = lifecycle(records, obs, paths, ports, pick)
    chronology(session, disk, records)
    check(result["summary"] == read(base / "session.json"), "collection summary disagrees")
    result["restore"] = recovery(base, side, result["summary"]["old"], starts)
    if side == "go":
        result["go_handoff"] = go_handoff(base, starts, result["summary"])
    result.update(obs)
    return result


def score(out):
    status = read(out / "status.json")
    check(status["state"] == "COLLECTED" and status["oracle"] == GO_SOURCE and status["uid"] > 0,
          "incomplete collection")
    logs = out / "preflight"
    sdk_pin = read(logs / "sdk.log")
    check([sdk_pin[k] for k in ("Path", "Version", "Sum", "GoModSum")] == [SDK, VERSION, PIN, MODULE_PIN],
          "SDK pin mismatch")
    build = [line.split() for line in (logs / "client-version.log").read_text().splitlines()]
    check(["dep", SDK, VERSION, PIN] in build and build[0][-1] == "go1.27.5", "client build metadata")
    for label in ("version", "sdk", "verify", "tests", "vet", "leader-tests", "leader-vet",
                  "go-build", "client-build", "client-version", "go-version"):
        check(read(logs / (label+".json"))["exit"] == 0, f"failed {label}")
    bins = status["binaries"]
    check(len({v["sha256"] for v in bins.values() if re.fullmatch("[0-9a-f]{64}", v["sha256"])}) == 3,
          "build fingerprints")
    runs, roots, pairs = deque(status["runs"]), set(), []
    check(status["target"] >= 1, "no runs")
    for i in range(1, status["target"]+1):
        pick = (i-1) % 2
        results = {}
        for side in ("go", "rust"):
            record = runs.popleft()
            check((record["pair"], record["side"], record["pick"]) == (i, side, pick), "pair order")
            paths = dict(server=bins[side]["path"], client=bins["client"]["path"], uid=status["uid"])
            item = inspect(out / f"pair-{i}" / side, side, pick, paths)
            check(item["summary"] == record["observed"], "unexpected observation")
            check(item["root"] not in roots, "reused test directory")
            roots.add(item["root"])
            results[side] = item
            s = item["summary"]
            print(f"{i} {side} {s['old']}->{s['new']} retained={s['retained']} CID={s['cid']} "
                  f"inodes={s['tcp_inodes']} read_errors={len(item['transient_reads'])} {item['elapsed_ms']}")
        for stage in CURSORS:
            a, b = (results[side]["states"][stage]["Positions"] for side in ("go", "rust"))
            check(a == b, f"{i} {stage} positions differ")
        pairs.append(results)
    check(not runs, "extra collection records")
    return dict(binaries=bins, sdk=VERSION, pairs=pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", type=Path)
    parser.add_argument("--out", type=Path, help="new verified result file")
    args = parser.parse_args()
    results = score(args.collection)
    if args.out:
        check(not args.out.exists(), "refusing to overwrite previous evidence")
        write(args.out, results)
    print(f"MATCH {len(results['pairs'])} pair(s): retained connection, both ACK positions and original stores. "
          "Read availability is reported separately.")


if __name__ == "__main__":
    main()
