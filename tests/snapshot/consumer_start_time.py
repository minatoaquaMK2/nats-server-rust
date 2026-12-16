#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official nats-py start-time consumer app contract on private test stores."""
import argparse
import asyncio
from datetime import datetime, timedelta
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from public_api import request, require
from recovered_pause import GO, sha, one, sub

S="HISTORY"
TOPIC="reading"
BODY=bytes(range(256))*4
FUTURE="2088-01-01T00:00:00Z"
ZERO="0001-01-01T00:00:00Z"


async def stream(c, **opts):
    return await c.jetstream().add_stream(name=S,subjects=[TOPIC+".*"],storage="file",**opts)


async def put(c,suffix,n):
    a=await c.jetstream().publish(TOPIC+"."+suffix,BODY+bytes([n]),headers={"Nats-Msg-Id":f"record-{n}"})
    require(a.seq==n,"fixture sequence")


async def record_time(c,n):
    r=await request(c,f"$JS.API.STREAM.MSG.GET.{S}",{"seq":n},"stream_msg_get")
    return r["message"]["time"]


def plus_one_nanosecond(stamp):
    s=stamp.removesuffix("Z")
    sec,_,fract=s.partition(".")
    n=int(fract.ljust(9,"0") or "0")+1
    if n==10**9:
        sec=(datetime.fromisoformat(sec)+timedelta(seconds=1)).isoformat()
        n=0
    return sec+"."+f"{n:09d}"+"Z"


def plus_one_hour_offset(stamp):
    s=stamp.removesuffix("Z")
    sec,dot,frac=s.partition(".")
    sec=(datetime.fromisoformat(sec)+timedelta(hours=1)).isoformat()
    return sec+dot+frac+"+01:00"


async def make(c,name,t=None,*,policy="by_start_time",action=None,**options):
    cfg={"durable_name":name,"ack_policy":"explicit","deliver_policy":policy,**options}
    if t is not None:
        cfg["opt_start_time"]=t
    raw={"stream_name":S,"config":cfg}
    if action is not None:
        raw["action"]=action
    return await request(c,f"$JS.API.CONSUMER.CREATE.{S}.{name}",raw,"consumer_create")


async def info(c,name):
    return await request(c,f"$JS.API.CONSUMER.INFO.{S}.{name}",b"","consumer_info")


async def want(c,name,subject,n,*,pending=None):
    target=await c.jetstream().pull_subscribe(TOPIC+".*",durable=name,stream=S)
    [m]=await target.fetch(timeout=2,batch=1)
    require(m.subject==TOPIC+"."+subject and m.data==BODY+bytes([n]),"selected data")
    require(m.metadata.sequence.stream==n and m.metadata.num_delivered==1,"selected sequence")
    require(m.headers.get("Nats-Msg-Id")==f"record-{n}","persisted application header")
    if pending is not None:
        require(m.metadata.num_pending==pending,"pending count")
    await m.ack_sync(timeout=2)
    await target.unsubscribe()
    return m.metadata.sequence.stream


async def exact(s,c):
    await stream(c)
    for n,name in enumerate(("east","west","south","north"),1):
        await put(c,name,n)
    cutoff=await record_time(c,2)
    later=plus_one_nanosecond(cutoff)
    require(cutoff!=await record_time(c,3),"distinct recorded clocks")
    i=await make(c,"EXACT",cutoff)
    j=await make(c,"LATE",later)
    require("error" not in i and "error" not in j,[i.get("error"),j.get("error")])
    require(i["config"]["opt_start_time"]==cutoff and
            i["ack_floor"]["stream_seq"]==1 and i["num_pending"]==3,"cutoff cursor")
    require(j["ack_floor"]["stream_seq"]==2 and j["num_pending"]==2,"one nanosecond excludes prior")
    data=[await want(c,"EXACT","west",2,pending=2),await want(c,"LATE","south",3,pending=1)]
    return {"inclusive":data[0],"one_nanosecond_later":data[1],"initial_floors":[1,2]}


async def filters(s,c):
    await stream(c,max_msgs_per_subject=1)
    await put(c,"west",1)
    cutoff=await record_time(c,1)
    for n,name in enumerate(("east","south","west","north"),2):
        await put(c,name,n)
    si=await c.jetstream().stream_info(S)
    require(si.state.first_seq==2 and si.state.messages==4,"retained history only")
    r=await make(c,"FILTERED",cutoff,filter_subjects=[TOPIC+".east",TOPIC+".north"])
    require("error" not in r,r.get("error"))
    require(r["num_pending"]==2 and r["ack_floor"]["stream_seq"]==1,"filtered retained start")
    selected=[await want(c,"FILTERED","east",2,pending=1),
              await want(c,"FILTERED","north",5,pending=0)]
    return {"retained_first":2,"filter_pick":selected}


async def future(s,c):
    await stream(c)
    made=await make(c,"EMPTY",FUTURE)
    require("error" not in made and made["num_pending"]==0,made.get("error"))
    await put(c,"east",1)
    require(await want(c,"EMPTY","east",1)==1,"empty stream first new publication")
    picked=await make(c,"PRESENT",FUTURE)
    require("error" not in picked and picked["num_pending"]==0,picked.get("error"))
    await put(c,"west",2)
    require(await want(c,"PRESENT","west",2,pending=0)==2,"cutoff after existing history")
    return {"future_cutoff":"initial cursor only","empty_first":1,"populated_new":2}


async def config(s,c):
    await stream(c)
    for i,(t,pol,opts,code) in enumerate([
        (None,"by_start_time",{},10094),
        (FUTURE,"all",{},10094),
        (FUTURE,"by_start_time",{"opt_start_seq":2},10094),
        (FUTURE,"by_start_sequence",{"opt_start_seq":2},10094),
        ("not-a-timestamp","by_start_time",{},10025),
    ]):
        x=await make(c,"V"+str(i),t,policy=pol,**opts)
        require(x.get("error",{}).get("err_code")==code,x.get("error"))
    z=await make(c,"ZERO",ZERO)
    require("error" not in z and z["config"]["opt_start_time"]==ZERO,z.get("error"))
    x=await make(c,"LIVE",FUTURE)
    require("error" not in x,x.get("error"))
    same=plus_one_hour_offset(FUTURE)
    x=await make(c,"LIVE",same,action="update",description="same moment")
    require("error" not in x and x["config"]["description"]=="same moment",x.get("error"))
    # The Go config carries the offset supplied on the last equivalent update.
    require(x["config"]["opt_start_time"]==same,"RFC 3339 offset representation")
    y=await make(c,"LIVE",plus_one_nanosecond(FUTURE),action="update")
    require(y.get("error",{}).get("err_code")==10012,y.get("error"))
    read=await info(c,"LIVE")
    require(read["config"]["opt_start_time"]==same,"reject different start instant")
    return {"bad_policy":10094,"invalid_time":10025,"immutable_time":10012,
            "zero_time":True,"equivalent_offset_update":True}


async def restart(s,c):
    await stream(c)
    for n,suffix in enumerate(("east","west","south","north"),1):
        await put(c,suffix,n)
    at=await record_time(c,2)
    made=await make(c,"DURABLE",at)
    require("error" not in made,made.get("error"))
    await want(c,"DURABLE","west",2,pending=2)
    await c.close()
    s.stop();s.start()
    async with s.connection() as next_client:
        i=await info(next_client,"DURABLE")
        require(i["config"]["opt_start_time"]==at and i["ack_floor"]["stream_seq"]==2,
                "durable configured time and ACK floor after restart")
        seq=await want(next_client,"DURABLE","south",3,pending=1)
    return {"durable_start_time":True,"ack_before_shutdown":2,"first_after_shutdown":seq}


async def push(s,c):
    await stream(c)
    for n,suffix in enumerate(("east","west","south"),1):
        await put(c,suffix,n)
    cutoff=await record_time(c,2)
    to=await sub(c)
    made=await make(c,"PUSH",cutoff,deliver_subject=to.subject)
    require("error" not in made,made.get("error"))
    found=[]
    for expected in (2,3):
        msg=await to.next_msg(timeout=2)
        require(msg.data==BODY+bytes([expected]) and msg.metadata.sequence.stream==expected,
                "ordinary push delivers at cutoff")
        found.append(msg.metadata.sequence.stream)
        await msg.ack_sync(timeout=2)
    return {"push_selected":found}


CASES={"config":config,"inclusive_cutoff":exact,"retention_and_filters":filters,
       "future_and_empty":future,"orderly_restart":restart,"push_cutoff":push}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--rounds",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO)
            and not a.report.exists() and a.rounds>0,"pinned and fresh inputs")
    report={"go_sha256":GO,"rust_sha256":sha(r) if r else None,
            "script_sha256":sha(__file__),"nats_py":version("nats-py"),"rows":[]}
    for n in range(1,a.rounds+1):
        for k in a.case or CASES:
            row={"case":k,"round":n}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                try:
                    with TemporaryDirectory(prefix="nats-start-time-") as d:
                        row[label]=await one(exe,CASES[k],Path(d))
                except Exception as e:
                    row[label+"_error"]=type(e).__name__+": "+str(e)[:195]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else
                           "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            report["rows"].append(row)
            print(n,k,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==report["rust_sha256"]),"binary changed")
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    require(all(x["status"] in ("MATCH","ORACLE_OK") for x in report["rows"]),"oracle or candidate failed")

if __name__=="__main__":
    asyncio.run(main())
