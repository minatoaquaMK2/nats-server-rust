#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official nats-py, fresh local v2.15.4 reference and one Rust candidate.

Exercise a client that requires a server protocol level, then falls back
explicitly to the supported level. All resources are per-process test data.
"""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import recovered_pause as fixture
import public_api as api
from recovered_pause import GO, sha
from public_api import encode, require

KEY = "Nats-Required-Api-Level"
TOPIC = "forecast.daily"
CONTENT = bytes(range(256)) * 10
REQUIRED = {"code": 412, "err_code": 10185, "description": "JetStream minimum api level required"}


async def call(c, path, data, level):
    raw = b"" if data is None else encode(data)
    return await c.request("$JS.API." + path, raw, headers={KEY: str(level)}, timeout=2)


async def response(c, path, data, level, expect_error=False):
    m = await call(c, path, data, level)
    require(not m.headers, "unexpected status instead of JSON")
    d = json.loads(m.data)
    require(d.get("error") == (REQUIRED if expect_error else None), (path, d.get("error")))
    return d


async def status(c, path, data, level):
    m = await call(c, path, data, level)
    require(not m.data and m.headers.get("Status") == "412", path)
    require(m.headers.get("Description") == "Required Api Level", path)


async def round_trip(server, c):
    js = c.jetstream()
    cfg = {"name": "WEATHER", "storage": "file", "subjects": [TOPIC], "allow_direct": True}
    created = await response(c, "STREAM.CREATE.WEATHER", cfg, 5)
    require(created["config"]["name"] == "WEATHER", "compatible version did not create stream")
    await response(c, "STREAM.INFO.WEATHER", None, 6, expect_error=True)
    current = await response(c, "STREAM.INFO.WEATHER", None, 5)
    require(current["config"]["name"] == "WEATHER", "compatible stream read")
    # Ordinary data is not a management request. Verify this user header
    # survives both storage and delivery with byte-identical application data.
    published = await js.publish(TOPIC, CONTENT, headers={KEY: "6", "Nats-Msg-Id": "D1"})
    require(published.seq == 1, "expected first record")
    await status(c, "DIRECT.GET.WEATHER", {"seq": 1}, 6)
    direct = await call(c, "DIRECT.GET.WEATHER", {"seq": 1}, 5)
    require(direct.data == CONTENT and direct.headers[KEY] == "6", "direct read")
    consumer = {"stream_name": "WEATHER", "config": {"durable_name": "OBS", "ack_policy": "explicit"}}
    await response(c, "CONSUMER.CREATE.WEATHER.OBS", consumer, 5)
    ci = await js.consumer_info("WEATHER", "OBS")
    require((ci.num_waiting, ci.num_pending, ci.num_ack_pending, ci.delivered.stream_seq) == (0, 1, 0, 0),
            "out-of-range pull must leave no waiter and must not advance")
    await response(c, "CONSUMER.INFO.WEATHER.OBS", None, 6, expect_error=True)
    check = await response(c, "CONSUMER.INFO.WEATHER.OBS", None, 5)
    require(check["name"] == "OBS" and check["num_pending"] == 1, "compatible consumer info")
    # Graceful restart, then use the same durable in one ordinary round trip.
    await c.close()
    server.stop()
    server.start()
    async with server.connection() as c2:
        check = await response(c2, "CONSUMER.INFO.WEATHER.OBS", None, 5)
        require(check["name"] == "OBS" and check["num_pending"] == 1, "restore position")
        js2 = c2.jetstream()
        sub = await js2.pull_subscribe(TOPIC, durable="OBS", stream="WEATHER")
        messages = await sub.fetch(batch=1, timeout=2)
        require(len(messages) == 1, "ordinary pull")
        m = messages[0]
        require(m.data == CONTENT and m.headers[KEY] == "6", "ordinary delivery")
        require(m.metadata.sequence.stream == 1 and m.metadata.num_delivered == 1, "first delivery")
        await m.ack_sync(timeout=2)
        ci = await js2.consumer_info("WEATHER", "OBS")
        require((ci.ack_floor.stream_seq, ci.num_ack_pending, ci.num_pending) == (1, 0, 0), "ack floor")
    return {"level_6_stream_and_consumer_reads": 412, "level_5_reads": "accepted",
            "direct_at_6": 412, "direct_at_5": len(CONTENT),
            "position_retained_after_restart": True,
            "first_sequence": 1, "attempt": 1, "ack_floor": 1, "data_header": "6"}


async def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--go", type=Path, required=True)
    ap.add_argument("--rust", type=Path, required=True)
    ap.add_argument("--report", type=Path, required=True)
    ap.add_argument("--repeat", type=int, default=1)
    a = ap.parse_args()
    go, rust = a.go.resolve(), a.rust.resolve()
    candidate_sha = sha(rust)
    require(a.repeat > 0 and not a.report.exists(), "fresh report and positive round count required")
    require(sha(go) == GO and candidate_sha != GO, "expected pinned oracle and distinct candidate")
    report = {"go_sha256": GO, "rust_sha256": candidate_sha,
              "script_sha256": sha(__file__), "helper_sha256": sha(api.__file__),
              "runner_sha256": sha(fixture.__file__), "client": "nats-py " + version("nats-py"), "rows": []}
    for i in range(a.repeat):
        row = {"round": i + 1}
        with TemporaryDirectory(prefix="nats-version-") as d:
            for label, exe in (("oracle", go), ("candidate", rust)):
                try:
                    row[label] = await fixture.one(exe, round_trip, Path(d) / label)
                except Exception as exc:
                    row[label + "_error"] = type(exc).__name__ + ": " + str(exc)[:240]
        row["status"] = ("ORACLE_ERROR" if "oracle_error" in row else
                         "CANDIDATE_ERROR" if "candidate_error" in row else
                         "MATCH" if row["oracle"] == row["candidate"] else "DIFFERENT")
        report["rows"].append(row)
        print(row["round"], row["status"], row.get("oracle_error", ""), row.get("candidate_error", ""))
    require(sha(go) == GO and sha(rust) == candidate_sha, "executable changed")
    a.report.write_text(json.dumps(report, indent=2) + "\n")
    require(all(r["status"] == "MATCH" for r in report["rows"]), "version compatibility comparison failed")


if __name__ == "__main__":
    asyncio.run(main())
