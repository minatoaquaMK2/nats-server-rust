#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Ordinary pull byte budget, covering exact emitted NATS status frames."""
import argparse
import json
from pathlib import Path
import time

from fetch_oracle import ORACLE_SHA
from js_cases import api, create, js, put
from parity import compare, digest
from wire import Message, check, enc, publish, run, same

BODY=bytes(range(256))*4
HEADER=b"NATS/1.0\r\nColor: violet\r\nX-Sample: A\r\n\r\n"
INBOX="_INBOX.budget"
COUNT="Nats-Pending-Messages"
BYTES="Nats-Pending-Bytes"


def add(c,n,body=BODY,subject="events.a",header=HEADER):
    return put(c,n,body,subject=subject,header=header)


def consumer(c,name,**opts):
    cfg=dict(durable_name=name,ack_policy="explicit",**opts)
    return api(c,f"CONSUMER.CREATE.CASE.{name}","consumer_create",{"stream_name":"CASE","config":cfg})


def arm(c,inbox=INBOX,sid="budget"):
    same(c.flush(f"SUB {inbox} {sid}\r\n".encode()),[],"subscription")
    return inbox


def ask(c,who,batch,limit=None,*,inbox=INBOX,expiry=0,no_wait=True):
    opts={"batch":batch,"no_wait":no_wait}
    if limit is not None:
        opts["max_bytes"]=limit
    if expiry:
        opts["expires"]=expiry
    c.send(publish(f"$JS.API.CONSUMER.MSG.NEXT.CASE.{who}",enc(opts),inbox))


def normal(c,seq,*,body=BODY,subject="events.a",header=HEADER):
    m=c.event()
    check(isinstance(m,Message) and m.subject==subject and m.body==body,"correct data")
    if header is not None:
        same(m.header,header,"header bytes preserved")
    same(int(m.reply.split(".")[5]),seq,"server-issued stream sequence")
    return m


def frame_size(m):
    return sum(map(len,[m.subject.encode(),m.reply.encode(),m.header,m.body]))


def status(c,code,desc,n,b,*,inbox=INBOX,sid="budget"):
    x=Message(inbox,sid,header=(
        f"NATS/1.0 {code} {desc}\r\n{COUNT}: {n}\r\n{BYTES}: {b}\r\n\r\n"
    ).encode())
    same(c.event(),x,"terminal frame, before consuming more data")


def end_of_request(c,cid,seq):
    same(c.flush(),[],"no extra status")
    i=api(c,f"CONSUMER.INFO.CASE.{cid}","consumer_info")
    same((i["num_waiting"],i["delivered"]["stream_seq"]),(0,seq),"cursor, no waiter left")


def completion(exe):
    with js(exe) as c:
        create(c)
        add(c,1)
        add(c,2,body=BODY+b"two",subject="events.long_subject")
        consumer(c,"BUD")
        arm(c)
        budget=8000
        ask(c,"BUD",2,budget)
        a=normal(c,1)
        b=normal(c,2,body=BODY+b"two",subject="events.long_subject")
        left=budget-frame_size(a)-frame_size(b)
        check(left>0,"actual body and metadata fit in this budget")
        status(c,409,"Batch Completed",0,left)
        end_of_request(c,"BUD",2)
    return {"body_and_header_cost":"exact","count":2,"completion":409,"remainder":"positive"}


def exact(exe):
    with js(exe) as c:
        create(c)
        add(c,1)
        add(c,2,body=BODY+b"two")
        consumer(c,"CAL")
        consumer(c,"BUD")
        arm(c)
        ask(c,"CAL",1)
        budget=frame_size(normal(c,1))
        ask(c,"BUD",2,budget)
        real=normal(c,1)
        same(frame_size(real),budget,"match parser-visible wire bytes")
        end_of_request(c,"BUD",1)
        ask(c,"BUD",1)
        normal(c,2,body=BODY+b"two")
        end_of_request(c,"BUD",2)
    return {"zero_budget_terminal_frames":0,"first":1,"next_request":2}


def too_small(exe):
    with js(exe) as c:
        create(c)
        add(c,1)
        add(c,2,body=BODY*2)
        consumer(c,"CAL")
        consumer(c,"BUD")
        arm(c)
        ask(c,"CAL",1)
        w=frame_size(normal(c,1))
        ask(c,"BUD",2,w-1)
        status(c,409,"Message Size Exceeds MaxBytes",2,w-1)
        end_of_request(c,"BUD",0)
        ask(c,"BUD",2,w+73)
        same(frame_size(normal(c,1)),w)
        status(c,409,"Message Size Exceeds MaxBytes",1,73)
        end_of_request(c,"BUD",1)
        ask(c,"BUD",1)
        normal(c,2,body=BODY*2)
    return {"too_small":409,"initial_remaining_count":2,"partial_remaining_count":1,
            "partial_remaining_bytes":73,"retry_cursor":2}


def expiration(exe):
    with js(exe) as c:
        create(c)
        add(c,1)
        consumer(c,"BUD")
        arm(c)
        total=9500
        ask(c,"BUD",3,total,expiry=440_000_000,no_wait=False)
        first=normal(c,1)
        status(c,408,"Request Timeout",2,total-frame_size(first))
        end_of_request(c,"BUD",1)
    return {"pending_batch":2,"bytes_cost_exact":True,"expired":408}


def headers_only(exe):
    with js(exe) as c:
        create(c)
        add(c,1)
        consumer(c,"BUD",headers_only=True)
        arm(c)
        total=2500
        ask(c,"BUD",1,total)
        msg=normal(c,1,body=b"",header=None)
        check(b"Color: violet\r\n" in msg.header and
              f"Nats-Msg-Size: {len(BODY)}\r\n".encode() in msg.header,"headers-only projection")
        status(c,409,"Batch Completed",0,total-frame_size(msg))
        end_of_request(c,"BUD",1)
    return {"headers_only":True,"original_bytes":len(BODY),"projected_body":0,"completion":409}


def independent(exe):
    with run(exe,args=["-js","-sd","store"]) as clients:
        a,b,pub=clients(no_responders=True),clients(no_responders=True),clients(no_responders=True)
        create(a);consumer(a,"BUD")
        arm(a);arm(b,"_INBOX.second","second")
        ask(a,"BUD",1,100,expiry=2_500_000_000,no_wait=False)
        same(a.flush(),[],"small request enqueued before publish")
        ask(b,"BUD",1,5000,inbox="_INBOX.second",expiry=2_500_000_000,no_wait=False)
        same(b.flush(),[],"other request subscribed before publish")
        # Reference dispatch can enqueue NEXT asynchronously after PONG.
        # Verify both requests are actually visible before the independent
        # publisher sends anything, then compare each terminal reply once.
        for _ in range(60):
            info=api(pub,"CONSUMER.INFO.CASE.BUD","consumer_info")
            if info["num_waiting"]==2:
                break
            time.sleep(.01)
        else:
            raise AssertionError("both ordinary requests were not enqueued")
        add(pub,1)
        status(a,409,"Message Size Exceeds MaxBytes",1,100)
        selected=normal(b,1)
        status(b,409,"Batch Completed",0,5000-frame_size(selected),inbox="_INBOX.second",sid="second")
        end_of_request(b,"BUD",1)
    return {"requests":2,"first_status":"too small","second_seq":1,"second_status":"complete"}


CASES={"count_completion":completion,"exact_exhaustion":exact,"too_small":too_small,
       "remaining_on_expiry":expiration,"headers_only":headers_only,"independent_requests":independent}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    check(digest(g)==ORACLE_SHA and (r is None or digest(r)!=ORACLE_SHA) and not a.report.exists(),
          "pinned distinct and fresh inputs")
    for fn in CASES.values():
        fn.paired=False
    rc=compare(p,a,{ "pull_bytes."+name: fn for name,fn in CASES.items()},g,r)
    report=json.loads(a.report.read_bytes())
    check(r is None or digest(r)==report["rust_sha256"],"candidate changed")
    report["byte_budget_probe_sha256"]=digest(Path(__file__))
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    return rc


if __name__=="__main__":
    raise SystemExit(main())
