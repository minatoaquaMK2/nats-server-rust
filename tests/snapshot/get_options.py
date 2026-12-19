#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Standalone message selection and header projection vs pinned Go, using nats-py."""
import argparse
import asyncio
from base64 import b64decode
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.js.api import ConsumerConfig
from direct_get_batch import BODY, DIRECT, GET, RAW_HEADER, S, TOPICS, collect, seed, stream_state
from public_api import encode, request, require
from recovered_pause import GO, one, quiet, sha, sub


async def stored(c, query):
    response = await request(c, GET, query, "stream_msg_get")
    require("message" in response and "error" not in response, (query, response.get("error")))
    return response["message"]


async def selected(c, n, selector):
    original = await stored(c, {"seq": n})
    require(original["subject"] == TOPICS[n-1] and original["seq"] == n and
            b64decode(original["hdrs"]) == RAW_HEADER and b64decode(original["data"]) == BODY + bytes([n]),
            "original subject, raw header and binary body")
    for flag in (None, False, True):
        expected = dict(original)
        if flag:
            del expected["hdrs"]
        actual = await stored(c, dict(selector, no_hdr=flag))
        require(actual == expected, (selector, flag, actual.keys()))
    require(await stored(c, {"seq": n}) == original, "stored header and timestamp unchanged")
    return n


async def json_get(server, c):
    await seed(c)
    before = await stream_state(c)
    rows = [await selected(c, 2, {"seq": 2}),
            await selected(c, 8, {"last_by_subj": "events.keep.a"}),
            await selected(c, 4, {"seq": 4, "next_by_subj": "events.keep.*"})]
    require(await stream_state(c) == before, "read must not change state")
    return rows


async def timed(server, c):
    await seed(c)
    t = (await stored(c, {"seq": 3}))["time"]
    return [await selected(c, 3, {"start_time": t}),
            await selected(c, 4, {"start_time": t, "next_by_subj": "events.keep.a"}),
            await selected(c, 1, {"start_time": "2000-01-01T01:00:00+01:00"})]


async def bare(c, query, sequences, pending=None):
    inbox = await sub(c)
    try:
        await c.publish(DIRECT, encode(dict(query, no_hdr=True)), reply=inbox.subject)
        for n in sequences:
            m = await inbox.next_msg(timeout=2)
            require(m.subject == inbox.subject and not m.reply and not m.headers and
                    m.data == BODY + bytes([n]), (query, n, m.headers))
        if pending is not None:
            end = await inbox.next_msg(timeout=2)
            expected = {"Status": "204", "Description": "EOB", "Nats-Num-Pending": str(pending),
                        "Nats-Last-Sequence": str(sequences[-1])}
            require(end.subject == inbox.subject and not end.reply and not end.data and
                    end.headers == expected, (query, end.headers, expected))
        await quiet(inbox, .05)
    finally:
        await inbox.unsubscribe()
    return dict(sequences=sequences, pending=pending)


async def unary(server, c):
    src = await seed(c)
    t = (await stored(c, {"seq": 5}))["time"]
    rows = [await bare(c, {"seq": 1}, [1]),
            await bare(c, {"seq": 2, "next_by_subj": "events.keep.*"}, [3]),
            await bare(c, {"last_by_subj": "events.keep.a"}, [8]),
            await bare(c, {"start_time": t}, [5])]
    rows.append(await collect(c, {"seq": 1, "no_hdr": False}, src, single=True))
    return rows


async def pages(server, c):
    src = await seed(c)
    cost = len(TOPICS[0]) + len(RAW_HEADER) + len(BODY) + 1
    return [await bare(c, {"seq": 1, "batch": 3}, [1, 2, 3], 8),
            await bare(c, {"seq": 1, "batch": 8, "max_bytes": cost}, [1], 8),
            await bare(c, {"next_by_subj": "events.keep.*", "seq": 3, "batch": 2}, [3, 4], 4),
            await collect(c, {"multi_last": ["events.keep.a"], "no_hdr": True}, src)]


async def invalid(server, c):
    await seed(c)
    result = []
    for query, err in [
        ({"seq": 1, "no_hdr": "true"}, 10025), ({"seq": 1, "no_hdr": 1}, 10025),
        ({"start_time": "bad"}, 10025), ({"seq": 99, "no_hdr": True}, 10037),
        ({"start_time": "2100-01-01T00:00:00Z"}, 10037),
        ({"start_time": "2020-01-01T00:00:00Z", "seq": 1}, 10003),
        ({"no_hdr": True}, 10003), ({"seq": 1, "batch": 2, "no_hdr": True}, 10003),
    ]:
        response = await request(c, GET, query, "stream_msg_get")
        code = response.get("error", {})
        require("message" not in response and code.get("err_code") == err and
                code.get("code") == (404 if err == 10037 else 400), (query, code))
        result.append(err)
    for query, status, description in [
        ({"seq": 1, "no_hdr": "true"}, "408", "Malformed Request"),
        ({"no_hdr": True}, "408", "Empty Request"),
        ({"seq": 0, "no_hdr": True}, "408", "Empty Request"),
        ({"seq": None, "no_hdr": True}, "408", "Empty Request"),
        ({"last_by_subj": "", "start_time": None, "no_hdr": True}, "408", "Empty Request"),
        ({"next_by_subj": None, "no_hdr": True}, "408", "Empty Request"),
        ({"seq": 99, "no_hdr": True}, "404", "Message Not Found"),
    ]:
        msg = await c.request(DIRECT, encode(query), timeout=2)
        require(not msg.data and msg.headers == {"Status": status, "Description": description},
                (query, msg.headers))
        result.append([status, description])
    return result


async def restart(server, c):
    await seed(c, file=True)
    await c.jetstream().add_consumer(S, ConsumerConfig(durable_name="R", ack_policy="explicit"))
    t = (await stored(c, {"seq": 2}))["time"]
    before = await stream_state(c)
    await bare(c, {"seq": 2, "batch": 1}, [2], 7)
    await c.close()
    server.stop()
    server.start()
    async with server.connection() as resumed:
        require(await stream_state(resumed) == before, "file state after restart")
        await selected(resumed, 2, {"start_time": t})
        await bare(resumed, {"start_time": t}, [2])
        info = await resumed.jetstream().consumer_info(S, "R")
        require((info.delivered.stream_seq, info.ack_floor.stream_seq, info.num_pending) == (0, 0, 8),
                "consumer unchanged")
        pull = await resumed.jetstream().pull_subscribe_bind(consumer="R", stream=S)
        [msg] = await pull.fetch(1, timeout=2)
        require(msg.data == BODY + b"\x01" and msg.headers["Color"] == "violet", "header preserved")
        await msg.ack_sync(timeout=2)
    return {"messages": before[2], "first_pull": 1}


async def zero_body(server, c):
    await seed(c, TOPICS[:1])
    ack = await c.jetstream().publish("events.empty", b"", headers={"Color": "violet"})
    require(ack.seq == 2, "stored empty body")
    original = await stored(c, {"seq": 2})
    require("data" not in original and b64decode(original["hdrs"]) == RAW_HEADER, original)
    got = await stored(c, {"seq": 2, "no_hdr": True})
    require(got == {k: v for k, v in original.items() if k != "hdrs"}, got)
    inbox = await sub(c)
    try:
        await c.publish(DIRECT, encode({"seq": 2, "no_hdr": True}), reply=inbox.subject)
        msg = await inbox.next_msg(timeout=2)
        require(msg.data == b"" and not msg.headers and msg.subject == inbox.subject, msg)
        await quiet(inbox, .05)
    finally:
        await inbox.unsubscribe()
    regular = await c.request(DIRECT, encode({"seq": 2}), timeout=2)
    require(regular.headers["Color"] == "violet" and regular.headers["Nats-Sequence"] == "2",
            "ordinary frame after header suppression")
    return {"data_bytes": 0, "kept_header": regular.headers["Color"]}


CASES = (json_get, timed, unary, pages, invalid, restart, zero_body)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("go", "rust", "report"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=1)
    args = parser.parse_args()
    go, rust = args.go.resolve(), args.rust.resolve()
    require(sha(go) == GO and sha(rust) != GO and args.repeat > 0 and not args.report.exists()
            and version("nats-py") == "2.17.0", "pinned input, fresh report and official client")
    report = dict(go=GO, rust=sha(rust), fixture=sha(__file__), nats_py=version("nats-py"), rows=[])
    for trial in range(1, args.repeat + 1):
        for test in CASES:
            row = dict(trial=trial, case=test.__name__)
            for label, path in (("go", go), ("rust", rust)):
                with TemporaryDirectory(prefix="get-options-") as tmp:
                    try:
                        row[label] = await one(path, test, Path(tmp))
                    except Exception as e:
                        row[label + "_error"] = f"{type(e).__name__}: {e}"[:360]
            row["status"] = ("ORACLE_ERROR" if "go_error" in row else
                             "CANDIDATE_ERROR" if "rust_error" in row else
                             "MATCH" if row["go"] == row["rust"] else "DIFFERENT")
            print(trial, test.__name__, row["status"], row.get("go_error", ""), row.get("rust_error", ""), flush=True)
            report["rows"].append(row)
    with args.report.open("x") as dst:
        json.dump(report, dst, indent=2)
    require(sha(go) == GO and sha(rust) == report["rust"], "immutable binaries")
    require(all(r["status"] == "MATCH" for r in report["rows"]), "comparison did not match")


if __name__ == "__main__":
    asyncio.run(main())
