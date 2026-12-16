"""JetStream API, delivery and disposable persistence tests. No external clients."""
from __future__ import annotations

import base64
import contextlib
import json
import tempfile
import time

from wire import Message as M, check, enc, publish, run, same
from ops_cases import fields

PREFIX = "io.nats.jetstream.api.v1."
ARGS = ["-js", "-sd", "store"]


@contextlib.contextmanager
def js(exe, directory=None):
    with run(exe, args=ARGS, directory=directory) as clients:
        c = clients(no_responders=True)
        same(c.info.get("jetstream"), True, "INFO.jetstream")
        yield c


def answer(c, subject, payload=b"", hdr=b""):
    r = c.request(subject, payload if isinstance(payload, bytes) else enc(payload), hdr)
    check(not r.header or b"NATS/1.0 " not in r.header, f"{subject}: {r.header!r}")
    check(r.body, f"empty JSON response for {subject}")
    return json.loads(r.body)


def api(c, path, kind, payload=b"", error=None):
    data = answer(c, "$JS.API." + path, payload)
    same(data.get("type"), PREFIX + kind + "_response", path + " type")
    if error is not None:
        return api_error(data, error, path)
    check("error" not in data, f"{path} returned {data.get('error')!r}")
    return data


def api_error(data, expected, path="publish"):
    err = data["error"]
    same((err["code"], err["err_code"]), expected, path + " code")
    check(isinstance(err["description"], str) and err["description"], path + " error description")
    return fields(err, "code", "err_code", "description")


def create(c, **opts):
    cfg = dict(name="CASE", subjects=["events.>"], storage="memory")
    cfg.update(opts)
    out = api(c, "STREAM.CREATE.CASE", "stream_create", cfg)
    same(out["config"]["name"], "CASE")
    same(out["config"]["storage"], cfg["storage"])
    return out


def put(c, seq, payload=b"payload", subject="events.a", header=b"", duplicate=False):
    ack = answer(c, subject, payload, header)
    expected = {"stream": "CASE", "seq": seq}
    if duplicate:
        expected["duplicate"] = True
    return same(ack, expected, subject + " puback")


def state(c):
    d = api(c, "STREAM.INFO.CASE", "stream_info")["state"]
    return fields(d, "messages", "first_seq", "last_seq", "consumer_count")


def get(c, request, seq, subject, body, header=b""):
    m = api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", request)["message"]
    return same([m["seq"], m["subject"], base64.b64decode(m.get("data", ""), validate=True),
                 base64.b64decode(m.get("hdrs", ""), validate=True)], [seq, subject, body, header])


def durable(c, **opts):
    config = dict(durable_name="C", ack_policy="explicit", deliver_policy="all")
    config.update(opts)
    resp = api(c, "CONSUMER.DURABLE.CREATE.CASE.C", "consumer_create",
               {"stream_name": "CASE", "config": config})
    same(fields(resp, "name", "stream_name"), {"name": "C", "stream_name": "CASE"})
    same(resp["config"]["ack_policy"], config["ack_policy"])
    return resp


def fetch(c, request=None):
    # The inbox determines the subscription; delivered messages retain their original subject.
    if not hasattr(c, "pull_sub"):
        same(c.flush(b"SUB _INBOX.pull p\r\n"), [])
        c.pull_sub = True
    if request is None:
        request = {"batch": 1, "no_wait": True}
    c.send(publish("$JS.API.CONSUMER.MSG.NEXT.CASE.C", enc(request), "_INBOX.pull"))
    return c.event()


def delivery(ev, *, seq=1, delivered=1, attempt=1, pending=0, body=b"payload",
             subject="events.a", sid="p", header=b""):
    check(isinstance(ev, M), f"expected message, got {ev!r}")
    same(ev._replace(reply=""), M(subject, sid, header=header, body=body), "delivery")
    parts = ev.reply.split(".")
    same(parts[:4], ["$JS", "ACK", "CASE", "C"], "ack address")
    same(len(parts), 9, "ack metadata length")
    metadata = list(map(int, parts[4:]))
    check(metadata[3] > 0, "ack timestamp")
    same(metadata[:3] + metadata[4:], [attempt, seq, delivered, pending], "ack metadata")
    return {"subject": ev.subject, "header": ev.header, "body": ev.body,
            "ack": metadata[:3] + metadata[4:]}


def commit(c, ev):
    same(c.request(ev.reply, b"+ACK"), M("_INBOX.parity", "req"), "double ack response")


def consumer_state(c):
    data = api(c, "CONSUMER.INFO.CASE.C", "consumer_info")
    return {k: fields(data[k], "consumer_seq", "stream_seq") for k in ("delivered", "ack_floor")} | \
        fields(data, "num_ack_pending", "num_pending")


def acked(c, seq, pending=0):
    expected = {"consumer_seq": seq, "stream_seq": seq}
    return same(consumer_state(c), {"delivered": expected, "ack_floor": expected,
                                   "num_ack_pending": 0, "num_pending": pending}, "durable floor")


def persistence(writer, reader, durable_ack):
    # Never inspect or modify an existing store. Writer and reader use the same
    # isolated directory only inside this one fixture, and never concurrently.
    with tempfile.TemporaryDirectory() as directory:
        with js(writer, directory) as c:
            create(c, storage="file")
            put(c, 1, b"one")
            put(c, 2, b"\x00\xff\r\ntwo", "events.b")
            if durable_ack:
                durable(c)
                first = fetch(c)
                delivery(first, body=b"one", pending=1)
                commit(c, first)
                acked(c, 1, 1)
        with js(reader, directory) as c:
            result = [same(state(c), dict(messages=2, first_seq=1, last_seq=2,
                                          consumer_count=int(durable_ack)), "restarted state"),
                      get(c, {"seq": 1}, 1, "events.a", b"one"),
                      get(c, {"seq": 2}, 2, "events.b", b"\x00\xff\r\ntwo")]
            if durable_ack:
                result.append(acked(c, 1, 1))
                following = fetch(c)
                result.append(delivery(following, seq=2, delivered=2, body=b"\x00\xff\r\ntwo",
                                       subject="events.b"))
                commit(c, following)
                result.append(acked(c, 2))
            result.append(put(c, 3, b"three"))
            return result


def install(case):
    @case("js")
    def account_info(exe):
        with js(exe) as c:
            data = api(c, "INFO", "account_info")
            return [same(fields(data, "memory", "storage", "streams", "consumers"),
                         dict(memory=0, storage=0, streams=0, consumers=0)), data["api"]["level"],
                    fields(data["limits"], "max_streams", "max_consumers", "max_ack_pending")]

    @case("js")
    def stream_lifecycle(exe):
        with js(exe) as c:
            data = create(c)
            cfg = fields(data["config"], "name", "subjects", "storage", "retention", "max_msgs",
                         "num_replicas", "discard", "allow_direct")
            same(data["state"]["messages"], 0)
            update = api(c, "STREAM.UPDATE.CASE", "stream_update",
                         dict(name="CASE", subjects=["events.>"], storage="memory", max_msgs=2))
            same(update["config"]["max_msgs"], 2)
            names = api(c, "STREAM.NAMES", "stream_names")
            same(names["streams"], ["CASE"])
            listed = api(c, "STREAM.LIST", "stream_list")
            same([entry["config"]["name"] for entry in listed["streams"]], ["CASE"])
            same(api(c, "STREAM.DELETE.CASE", "stream_delete")["success"], True)
            error = api(c, "STREAM.INFO.CASE", "stream_info", error=(404, 10059))
            return [cfg, fields(names, "total", "offset", "limit", "streams"), error]

    @case("js")
    def subject_overlap(exe):
        with js(exe) as c:
            create(c)
            return api(c, "STREAM.CREATE.OVERLAP", "stream_create",
                       dict(name="OVERLAP", storage="memory", subjects=["events.a"]), error=(400, 10065))

    @case("js")
    def publish_read(exe):
        with js(exe) as c:
            create(c)
            hdr = b"NATS/1.0\r\nX-Parity: true\r\n\r\n"
            body = b"\x00\xff\r\n"
            return [put(c, 1, body, header=hdr), put(c, 2, b"", "events.b"),
                    get(c, {"seq": 1}, 1, "events.a", body, hdr),
                    get(c, {"last_by_subj": "events.b"}, 2, "events.b", b""),
                    api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": 3}, error=(404, 10037))]

    @case("js")
    def duplicate_ids(exe):
        with js(exe) as c:
            create(c)
            hdr = b"NATS/1.0\r\nNats-Msg-Id: first\r\n\r\n"
            one = put(c, 1, header=hdr)
            dup = put(c, 1, b"not-stored", header=hdr, duplicate=True)
            same(state(c)["messages"], 1)
            return [one, dup, get(c, {"seq": 1}, 1, "events.a", b"payload", hdr), put(c, 2)]

    @case("js")
    def expected_sequence(exe):
        with js(exe) as c:
            create(c)
            put(c, 1)
            hdr = b"NATS/1.0\r\nNats-Expected-Last-Sequence: 0\r\n\r\n"
            err = api_error(answer(c, "events.a", b"stale", hdr), (400, 10071))
            same(state(c)["last_seq"], 1)
            return [err, put(c, 2, header=hdr.replace(b": 0", b": 1"))]

    @case("js")
    def max_msgs(exe):
        with js(exe) as c:
            create(c, max_msgs=2)
            for i in range(1, 4):
                put(c, i, bytes([i]))
            return [same(state(c), dict(messages=2, first_seq=2, last_seq=3, consumer_count=0)),
                    api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": 1}, error=(404, 10037)),
                    get(c, {"seq": 2}, 2, "events.a", b"\x02")]

    @case("js")
    def subject_limits(exe):
        with js(exe) as c:
            create(c, max_msgs_per_subject=1)
            for i, name in enumerate(["a", "b", "a"], 1):
                put(c, i, bytes([i]), "events." + name)
            return [same(state(c), dict(messages=2, first_seq=2, last_seq=3, consumer_count=0)),
                    get(c, {"last_by_subj": "events.a"}, 3, "events.a", b"\x03")]

    @case("js")
    def delete_purge(exe):
        with js(exe) as c:
            create(c)
            for i in range(1, 5):
                put(c, i)
            same(api(c, "STREAM.MSG.DELETE.CASE", "stream_msg_delete", {"seq": 2})["success"], True)
            err = api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": 2}, error=(404, 10037))
            purge = api(c, "STREAM.PURGE.CASE", "stream_purge", {"keep": 1})
            same(fields(purge, "success", "purged"), dict(success=True, purged=2))
            return [err, same(state(c), dict(messages=1, first_seq=4, last_seq=4, consumer_count=0)), put(c, 5)]

    @case("js")
    def durable_lifecycle(exe):
        with js(exe) as c:
            create(c)
            data = durable(c)
            same(state(c)["consumer_count"], 1)
            names = api(c, "CONSUMER.NAMES.CASE", "consumer_names")
            same(names["consumers"], ["C"])
            listed = api(c, "CONSUMER.LIST.CASE", "consumer_list")
            same([v["name"] for v in listed["consumers"]], ["C"])
            same(api(c, "CONSUMER.DELETE.CASE.C", "consumer_delete")["success"], True)
            same(state(c)["consumer_count"], 0)
            return [fields(data["config"], "durable_name", "ack_policy", "deliver_policy", "ack_wait",
                           "replay_policy", "max_ack_pending"),
                    api(c, "CONSUMER.INFO.CASE.C", "consumer_info", error=(404, 10014))]

    @case("js")
    def pull_ack(exe):
        with js(exe) as c:
            create(c)
            durable(c)
            put(c, 1)
            ev = fetch(c)
            seen = delivery(ev)
            same(consumer_state(c)["num_ack_pending"], 1)
            commit(c, ev)
            return [seen, acked(c, 1)]

    @case("js")
    def pull_empty(exe):
        with js(exe) as c:
            create(c)
            durable(c)
            return same(fetch(c), M("_INBOX.pull", "p", header=b"NATS/1.0 404 No Messages\r\n\r\n"))

    @case("js")
    def pull_filter(exe):
        with js(exe) as c:
            create(c)
            put(c, 1)
            put(c, 2, b"match", "events.b")
            durable(c, filter_subject="events.b")
            ev = fetch(c)
            seen = delivery(ev, seq=2, body=b"match", subject="events.b")
            commit(c, ev)
            return [seen, consumer_state(c)]

    @case("js")
    def negative_ack(exe):
        with js(exe) as c:
            create(c)
            put(c, 1)
            durable(c)
            ev = fetch(c)
            delivery(ev)
            same(c.request(ev.reply, b"-NAK"), M("_INBOX.parity", "req"))
            next_ev = fetch(c, {"batch": 1, "expires": 1000000000})
            seen = delivery(next_ev, delivered=2, attempt=2)
            commit(c, next_ev)
            return [seen, consumer_state(c)]

    @case("js")
    def push_ack(exe):
        with js(exe) as manager:
            create(manager)
            same(manager.flush(b"SUB _DELIVER.test d\r\n"), [])
            durable(manager, deliver_subject="_DELIVER.test")
            # Publish from an independent connection to avoid ordering assumptions
            # about whether an async delivery or the publication ack arrives first.
            import socket
            from wire import Wire, TIMEOUT
            with Wire(socket.create_connection(manager.sock.getpeername(), timeout=TIMEOUT)) as sender:
                sender.connect(no_responders=True)
                put(sender, 1)
            ev = manager.event()
            seen = delivery(ev, sid="d")
            commit(manager, ev)
            return [seen, acked(manager, 1)]

    @case("storage")
    def self_restart(exe):
        return persistence(exe, exe, False)

    @case("storage")
    def durable_restart(exe):
        return persistence(exe, exe, True)

    @case("interop", paired=True)
    def reads_go_store(exe, oracle):
        return persistence(oracle, exe, False)

    @case("interop", paired=True)
    def writes_go_store(exe, oracle):
        return persistence(exe, oracle, False)

    @case("interop", paired=True)
    def reads_go_durable(exe, oracle):
        return persistence(oracle, exe, True)

    @case("interop", paired=True)
    def writes_go_durable(exe, oracle):
        return persistence(exe, oracle, True)
