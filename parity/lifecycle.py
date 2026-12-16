#!/usr/bin/env python3
"""Local, synthetic process comparison of advisory routing and isolation."""
import argparse
import hashlib
import json
from pathlib import Path
from wire import Message, check, publish, run, same

CFG = """
accounts {
  SYS {users:[{user: observer, password: observer-example}]}
  A {users:[{user: tenant, password: tenant-example}]}
  B {users:[{user: bystander, password: bystander-example}]}
}
system_account: SYS
"""


def observe(exe):
    with run(exe, config=CFG) as start:
        system = start(user="observer", **{"pass": "observer-example"})
        other = start(user="bystander", **{"pass": "bystander-example"})
        sub = b"SUB $SYS.ACCOUNT.A.CONNECT 1\r\nSUB $SYS.ACCOUNT.A.DISCONNECT 2\r\n"
        same(system.flush(sub), [])
        same(other.flush(sub), [])
        actor = start(user="tenant", **{"pass": "tenant-example"})
        events = []

        def event(name, sid):
            msg = system.event()
            check(isinstance(msg, Message), "missing system event")
            same((msg.subject, msg.sid), ("$SYS.ACCOUNT.A." + name, sid))
            check(b"tenant-example" not in msg.body, "unexpected connection secret")
            data = json.loads(msg.body)
            same(data["type"], "io.nats.server.advisory.v1.client_" + name.lower())
            check(len(data["id"]) == 22, "unexpected event ID")
            check(data["timestamp"] and data["server"]["time"], "missing timestamp")
            same(data["server"]["id"], system.info["server_id"])
            client = data["client"]
            same(client["id"], actor.info["client_id"])
            selection = {key: client[key] for key in ("acc", "name", "user", "lang", "ver", "kind", "client_type")}
            check("start" in client, "missing start time")
            if name == "DISCONNECT":
                check("stop" in client, "missing stop time")
                same(data["sent"], {"msgs": 1, "bytes": 3})
                same(data["received"], {"msgs": 1, "bytes": 3})
                same(data["reason"], "Client Closed")
            events.append((name, selection))
            return data

        connect = event("CONNECT", "1")
        result = actor.flush(b"SUB fixture local\r\n" + publish("fixture", b"abc"))
        same(result, [Message("fixture", "local", "", b"", b"abc")])
        actor.sock.close()
        disconnect = event("DISCONNECT", "2")
        check(connect["id"] != disconnect["id"], "non-unique ID")
        check(connect["server"]["seq"] < disconnect["server"]["seq"], "sequence failed to advance")
        same(other.flush(), [], "events must be isolated to SYS")
        return events


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, required=True)
    p.add_argument("--rust", type=Path, required=True)
    args = p.parse_args()
    go, rust = args.go.resolve(), args.rust.resolve()
    reference, candidate = observe(go), observe(rust)
    same(reference, candidate)
    print(json.dumps({"events": candidate, "isolation": True,
                      "go_sha256": hashlib.file_digest(go.open("rb"), "sha256").hexdigest(),
                      "rust_sha256": hashlib.file_digest(rust.open("rb"), "sha256").hexdigest()}))


if __name__ == "__main__":
    main()
