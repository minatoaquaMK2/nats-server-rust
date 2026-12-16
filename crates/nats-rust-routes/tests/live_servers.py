"""Integrated NATS server checks. Runtime dependency: Python + this repo's parity/wire.py.

Each case starts real independent binaries on ephemeral loopback TCP ports and
uses only client and monitoring protocols. Authentication values below belong
solely to these temporary, synthetic test accounts; route auth remains off.
"""
from __future__ import annotations
import argparse
import contextlib
import http.client
import json
from pathlib import Path
import sys
import time


def options():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--parity", required=True, type=Path, help="directory containing parity wire.py")
    p.add_argument("--rust", required=True, type=Path, help="integrated native Rust binary")
    p.add_argument("--go", required=True, type=Path, help="reference v2.15.4 binary")
    p.add_argument("--topology", choices=["route","leaf","gateway","all"], default="route")
    return p.parse_args()


def conf(name, port, seed=None):
    route = f'routes: ["nats-route://127.0.0.1:{seed}"]' if seed else ""
    return f"""server_name: {name}
cluster {{
  name: mixed
  listen: "127.0.0.1:{port}"
  pool_size: -1
  compression: off
  {route}
}}
accounts {{
  RED {{users: [{{user: red, password: redlocal}}]}}
  BLUE {{users: [{{user: blue, password: bluelocal}}]}}
}}
"""


def routez(server,path="/routez"):
    c = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=3)
    try:
        c.request("GET", path)
        r = c.getresponse()
        same(r.status, 200, "route monitor")
        return json.loads(r.read())
    finally:
        c.close()


def red(server):
    return server(user="red", **{"pass": "redlocal"}, no_responders=True)


def blue(server):
    return server(user="blue", **{"pass": "bluelocal"})


def until(test, description, wait=6):
    end = time.monotonic() + wait
    while time.monotonic() < end:
        if test():
            return
        time.sleep(0.01)
    raise TimeoutError(description)


def barrier(sender, receiver, subject):
    # A fresh marker following each set of SUBs is also an RS+ ordering fence.
    expected = Message(subject, "marker", body=b"ready")
    same(receiver.flush(f"SUB {subject} marker\r\n".encode()), [])
    def ready():
        same(sender.flush(publish(subject, b"ready")), [])
        time.sleep(0.015)
        seen = receiver.flush()
        if seen:
            same(seen, [expected] * len(seen), "interest sync")
            return True
        return False
    until(ready, "route interest did not propagate")
    same(receiver.flush(b"UNSUB marker\r\n"), [])


def named_account_checks(a, b):
    sender, receiver = red(a), red(b)
    other_author, other_reader = blue(a), blue(b)
    same(receiver.flush(b"SUB app.* red\r\nUNSUB red 1\r\n"), [])
    same(other_reader.flush(b"SUB app.* blue\r\n"), [])
    same(sender.flush(b"SUB answers.* reply\r\n"), [])
    barrier(sender, receiver, "ready.red")
    barrier(other_author, other_reader, "ready.blue")
    barrier(receiver, sender, "ready.reply")
    headers = b"NATS/1.0\r\nOrigin: test\r\n\r\n"
    same(sender.flush(publish("app.call", b"red\x00\xff\r\n", "answers.one", headers)), [])
    same(receiver.event(), Message("app.call", "red", "answers.one", headers, b"red\x00\xff\r\n"))
    same(receiver.flush(publish("answers.one", b"response")), [])
    same(sender.event(), Message("answers.one", "reply", body=b"response"))
    same(other_reader.flush(), [], "red must not fan out to blue")
    same(other_author.flush(publish("app.call", b"blue")), [])
    same(other_reader.event(), Message("app.call", "blue", body=b"blue"))
    same(receiver.flush(), [], "blue must not fan out to red")
    # The sole matching RED subscriber was auto-unsubscribed. Confirm that its
    # removal was propagated. BLUE still has an active sub on the same subject.
    barrier(sender, receiver, "ready.after")
    sender.send(publish("app.call", b"later", "answers.two"))
    error = sender.event()
    same((error.subject, error.sid), ("answers.two", "reply"))
    check(error.header.startswith(b"NATS/1.0 503"), "expected no-responders after auto-unsub")
    same(other_reader.flush(), [], "red request crossed account boundary")
    return sender.info["server_id"], receiver.info["server_id"]


def competing_queues(origin, target, tag):
    writer = red(origin)
    local = red(origin)
    remote = red(target)
    same(local.flush(b"SUB jobs.* Q local\r\n"), [])
    same(remote.flush(b"SUB jobs.* Q remote\r\nSUB jobs.* Q second\r\nSUB jobs.> copy\r\n"), [])
    barrier(writer, remote, f"ready.queue.{tag}")
    count = 128
    bodies = [i.to_bytes(2, "big") for i in range(count)]
    same(writer.flush(b"".join(publish("jobs.send", value) for value in bodies)), [])
    near, far, copies = [], [], []
    def arrived():
        for event in local.flush():
            same((event.subject, event.sid), ("jobs.send", "local"))
            near.append(event.body)
        for event in remote.flush():
            same(event.subject, "jobs.send")
            check(event.sid in ("copy", "remote", "second"), "unexpected SID")
            (copies if event.sid == "copy" else far).append(event.body)
        return len(near) + len(far) >= count and len(copies) >= count
    until(arrived, "missing queue or ordinary delivery")
    same(sorted(near + far), bodies, "exactly one queue winner per publication")
    same(copies, bodies, "ordinary delivery must neither duplicate nor reorder")
    check(near and far, "local and remote members should both participate")
    same(local.flush(b"UNSUB local\r\n"), [])
    same(remote.flush(b"UNSUB remote\r\nUNSUB second\r\nUNSUB copy\r\n"), [])
    barrier(writer, remote, f"ready.queue.done.{tag}")
    return {"local": len(near), "remote": len(far), "ordinary": len(copies)}


def exercise(first, second, label):
    x, y, p, q = ports(4)
    with contextlib.ExitStack() as active:
        host = active.enter_context(contextlib.ExitStack())
        a = host.enter_context(run(first, config=conf("Accept",x), client_port=p, monitor=True))
        b = active.enter_context(run(second, config=conf("Dial",y,x), client_port=q, monitor=True))
        first_id, second_id = named_account_checks(a, b)
        forward = competing_queues(a,b,"forward")
        back = competing_queues(b,a,"back")
        for side, remote, solicited in [(a,second_id,False),(b,first_id,True)]:
            result = routez(side)
            same(result["num_routes"],1)
            peer = result["routes"][0]
            same((peer["remote_id"], peer["did_solicit"]), (remote, solicited))
            for key in ["in_msgs","out_msgs","in_bytes","out_bytes"]:
                check(peer[key] > 0, f"empty route counter: {key}")
        # Stop the acceptor, keep the dialer's subscription alive and restart
        # on exactly the same route address with a fresh server identity.
        persistent = red(b)
        same(persistent.flush(b"SUB restart.* back\r\n"), [])
        host.close()
        until(lambda:routez(b)["num_routes"] == 0,"stale route survived disconnect")
        replacement = active.enter_context(run(first, config=conf("Replacement",x), client_port=p, monitor=True))
        new = red(replacement)
        check(new.info["server_id"] != first_id, "expected a distinct restarted process")
        until(lambda:routez(b)["num_routes"] == 1,"dialer did not reconnect",12)
        barrier(new, persistent, "ready.restart")
        same(new.flush(publish("restart.verify", b"restored")), [])
        same(persistent.event(), Message("restart.verify", "back", body=b"restored"))
        same(routez(b)["routes"][0]["remote_id"],new.info["server_id"])
        print(json.dumps(dict(topology=label,accept_to_dial=forward,dial_to_accept=back,
              accounts=True,request_reply=True,auto_unsub_503=True,routez=True,restart=True)), flush=True)


def edge_queues(origin, target, tag):
    writer, local, remote = origin(), origin(), target()
    same(local.flush(b"SUB jobs.* Q local\r\n"), [])
    same(remote.flush(b"SUB jobs.* Q remote\r\nSUB jobs.> copy\r\n"), [])
    barrier(writer, remote, f"ready.{tag}.first")
    values = [i.to_bytes(2,"big") for i in range(32)]
    same(writer.flush(b"".join(publish("jobs.send",x) for x in values)), [])
    same([local.event() for _ in values], [Message("jobs.send","local",body=x) for x in values], "home queue priority")
    same(local.flush(),[])
    for value in values:
        same(remote.event(),Message("jobs.send","copy",body=value),"nonqueue remote copy")
    same(remote.flush(),[])
    same(local.flush(b"UNSUB local\r\n"), [])
    for value in values:
        writer.send(publish("jobs.send",value))
        matches = [remote.event(),remote.event()]
        same(sorted((m.sid,m.body) for m in matches), [("copy",value),("remote",value)],
             "one ordinary and one remote queue delivery")
    same(remote.flush(b"UNSUB remote\r\nUNSUB copy\r\n"), [])
    barrier(writer, remote, f"ready.{tag}.last")
    same(local.flush(),[])


def edge_request_reply(origin, target, tag):
    writer, reader = origin(no_responders=True), target()
    same(writer.flush(b"SUB _INBOX.1 back\r\n"), [])
    same(reader.flush(b"SUB service.* call\r\nUNSUB call 1\r\n"), [])
    barrier(writer,reader,f"ready.{tag}.receiver")
    barrier(reader,writer,f"ready.{tag}.sender")
    headers = b"NATS/1.0\r\nCategory: live\r\n\r\n"
    writer.send(publish("service.now",b"one\x00\xff","_INBOX.1",headers))
    same(reader.event(),Message("service.now","call","_INBOX.1",headers,b"one\x00\xff"))
    reader.send(publish("_INBOX.1",b"done"))
    same(writer.event(),Message("_INBOX.1","back",body=b"done"))
    barrier(writer,reader,f"ready.{tag}.unsub")
    writer.send(publish("service.now",b"later","_INBOX.1"))
    error=writer.event()
    same((error.subject,error.sid),("_INBOX.1","back"))
    check(error.header.startswith(b"NATS/1.0 503"),"missing no responders")
    same(writer.flush(b"UNSUB back\r\n"),[])
    barrier(reader,writer,f"ready.{tag}.replydone")


def leaf_check(first,second,label):
    x,p,q=ports(3)
    listener=f"leafnodes {{listen:'127.0.0.1:{x}'}}"
    remote=f"leafnodes {{remotes:[{{url:'nats://127.0.0.1:{x}'}}]}}"
    with contextlib.ExitStack() as active:
        host=active.enter_context(contextlib.ExitStack())
        a=host.enter_context(run(first,config="server_name: Hub\n"+listener+"\n",client_port=p,monitor=True))
        b=active.enter_context(run(second,config="server_name: Spoke\n"+remote+"\n",client_port=q,monitor=True))
        until(lambda:routez(b,"/leafz")["leafnodes"]==1,"leaf connect")
        for origin,target,tag in [(a,b,"hub"),(b,a,"spoke")]:
            edge_queues(origin,target,tag)
            edge_request_reply(origin,target,tag)
        for side,remote_name,spoke in [(a,"Spoke",False),(b,"Hub",True)]:
            result=routez(side,"/leafz")
            same(result["leafnodes"],1)
            peer=result["leafs"][0]
            same((peer["name"],peer["is_spoke"],peer["account"]),(remote_name,spoke,"$G"))
            for field in ["in_msgs","out_msgs","in_bytes","out_bytes"]:
                check(peer[field]>0,f"empty leaf field {field}")
            same(routez(side)["num_routes"],0,"leaf reported as a route")
        kept=b()
        same(kept.flush(b"SUB restored ok\r\n"),[])
        host.close()
        until(lambda:routez(b,"/leafz")["leafnodes"]==0,"stale leaf after disconnect")
        a=active.enter_context(run(first,config="server_name: Replacement\n"+listener+"\n",client_port=p,monitor=True))
        until(lambda:routez(b,"/leafz")["leafnodes"]==1,"leaf did not reconnect",12)
        replacement=a()
        barrier(replacement,kept,"restart.marker")
        replacement.send(publish("restored",b"alive"))
        same(kept.event(),Message("restored","ok",body=b"alive"))
        same(routez(b,"/leafz")["leafs"][0]["name"],"Replacement")
        print(json.dumps(dict(topology="leaf: "+label,queues=True,request_reply=True,auto_unsub_503=True,
                               leafz=True,restart=True)),flush=True)


def gateway_check(first,second,label):
    x,y,p,q=ports(4)
    listener=f"gateway {{ name: A, listen: '127.0.0.1:{x}' }}"
    remote=(f"gateway {{ name: B, listen: '127.0.0.1:{y}', "
            f"gateways: [{{name:A,urls:['nats://127.0.0.1:{x}']}}] }}")
    def linked(server,other):
        result=routez(server,"/gatewayz")
        return other in result["outbound_gateways"] and len(result["inbound_gateways"].get(other,[]))==1
    with contextlib.ExitStack() as active:
        host=active.enter_context(contextlib.ExitStack())
        a=host.enter_context(run(first,config="server_name: Left\n"+listener+"\n",client_port=p,monitor=True))
        b=active.enter_context(run(second,config="server_name: Right\n"+remote+"\n",client_port=q,monitor=True))
        until(lambda:linked(a,"B") and linked(b,"A"),"two reciprocal gateway connections",12)
        for origin,target,tag in [(a,b,"left"),(b,a,"right")]:
            edge_queues(origin,target,tag)
            edge_request_reply(origin,target,tag)
        for side,name,other in [(a,"A","B"),(b,"B","A")]:
            result=routez(side,"/gatewayz")
            same(result["name"],name)
            outbound=result["outbound_gateways"][other]
            inbound=result["inbound_gateways"][other][0]
            check(outbound["connection"]["out_msgs"]>0,"gateway had no outgoing traffic")
            check(inbound["connection"]["in_msgs"]>0,"gateway had no incoming traffic")
            same(routez(side)["num_routes"],0,"gateway reported as a route")
            same(routez(side,"/leafz")["leafnodes"],0,"gateway reported as a leaf")
        kept=b()
        same(kept.flush(b"SUB restored ok\r\n"),[])
        host.close()
        until(lambda:not linked(b,"A"),"stale gateway after disconnect")
        a=active.enter_context(run(first,config="server_name: Replacement\n"+listener+"\n",client_port=p,monitor=True))
        until(lambda:linked(a,"B") and linked(b,"A"),"gateway did not reconnect",15)
        replacement=a()
        barrier(replacement,kept,"restart.marker")
        replacement.send(publish("restored",b"alive"))
        same(kept.event(),Message("restored","ok",body=b"alive"))
        print(json.dumps(dict(topology="gateway: "+label,queues=True,request_reply=True,auto_unsub_503=True,
                               gatewayz=True,restart=True)),flush=True)


if __name__ == "__main__":
    options = options()
    sys.path.insert(0, str(options.parity.resolve()))
    from wire import Message, check, ports, publish, run, same
    go = options.go.resolve(strict=True)
    rust = options.rust.resolve(strict=True)
    for first, second, label in [(go,go,"go-go control"),(go,rust,"go accepts rust"),
                                  (rust,go,"rust accepts go"),(rust,rust,"rust-rust")]:
        if options.topology in ("route","all"):
            exercise(first,second,label)
        if options.topology in ("leaf","all"):
            leaf_check(first,second,label)
        if options.topology in ("gateway","all"):
            gateway_check(first,second,label)
