#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read-only JetStream version checks and one ordinary client round trip.

The stream and consumer are ordinary synthetic fixture setup. The probes
send no maintenance/delete/purge requests. Reference/candidate run separately
on loopback, with distinct disposable stores. Never run against external hosts.
"""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from js_cases import create, durable, js, put
from parity import compare, digest
from fetch_oracle import ORACLE_SHA
from wire import check, enc, Message, same

H = b"Nats-Required-Api-Level"
ERR = {"code":412,"err_code":10185,"description":"JetStream minimum api level required"}
PREFIX = "io.nats.jetstream.api.v1."
STATUS = b"NATS/1.0 412 Required Api Level\r\n\r\n"
DATA = bytes(range(256))


def hdr(value, key=H):
    return b"NATS/1.0\r\n"+key+b": "+value+b"\r\n\r\n"


def query(client, path, body, header, kind):
    out = client.request("$JS.API."+path,body,header)
    same(out.header,b"",path)
    value=json.loads(out.body)
    same(value["type"],PREFIX+kind+"_response",path)
    return value


def seed(client):
    create(client,storage="file",allow_direct=True)
    put(client,1,DATA)
    durable(client)


def settings(exe):
    with js(exe) as c:
        same(c.info["api_lvl"],5)
        seed(c)
        levels=[
            ("absent",b"",True),("empty",hdr(b""),True),("spaces",hdr(b"   "),True),
            ("explicit",hdr(b"5"),True),("future",hdr(b"6"),False),("negative",hdr(b"-1"),True),
            ("plus",hdr(b"+05"),True),("prefix_spaces",hdr(b" 5"),True),
            ("trailing_space",hdr(b"5 "),False),("tab",hdr(b"\t5"),False),
            ("lowercase",hdr(b"6",H.lower()),True),("other_key",hdr(b"6",b"Application-"+H),True),
            ("first_ok",hdr(b"5\r\n"+H+b": 6"),True),
            ("first_reject",hdr(b"6\r\n"+H+b": 5"),False),
            ("malformed",hdr(b"five"),False),("float",hdr(b"5.0"),False),
            ("signed_floor",hdr(b"-9223372036854775808"),True),
            ("underflow",hdr(b"-9223372036854775809"),False),
            ("overflow",hdr(b"9223372036854775808"),False),
        ]
        out={}
        for label,head,success in levels:
            value=query(c,"INFO",b"",head,"account_info")
            if success:
                same(value.get("error"),None,label)
                same(value["streams"],1,label)
            else:
                same(value.get("error"),ERR,label)
            out[label]="accepted" if success else "412/10185"
        return out


def readers(exe):
    with js(exe) as c:
        seed(c)
        paths=[
            ("INFO","account_info",b""),
            ("STREAM.INFO.CASE","stream_info",b""),
            ("STREAM.NAMES","stream_names",b""),
            ("STREAM.LIST","stream_list",b""),
            ("STREAM.MSG.GET.CASE","stream_msg_get",enc({"seq":1})),
            ("CONSUMER.INFO.CASE.C","consumer_info",b""),
            ("CONSUMER.NAMES.CASE","consumer_names",b""),
            ("CONSUMER.LIST.CASE","consumer_list",b""),
        ]
        out={}
        for path,kind,payload in paths:
            value=query(c,path,payload,hdr(b"5"),kind)
            same(value.get("error"),None,path)
            wrong=query(c,path,payload,hdr(b"6"),kind)
            same(wrong.get("error"),ERR,path)
            if kind in ("stream_info","stream_names","stream_list","consumer_names","consumer_list"):
                same([wrong["total"],wrong["offset"],wrong["limit"]],[0,0,0],path)
            out[path]=[kind,5,412,10185]
        return out


def direct(exe):
    with js(exe) as c:
        seed(c)
        for path,body in (("DIRECT.GET.CASE",enc({"seq":1})),("DIRECT.GET.CASE.events.a",b"")):
            m=c.request("$JS.API."+path,body,hdr(b"6"))
            same(m,Message("_INBOX.parity","req",header=STATUS),path)
            good=c.request("$JS.API."+path,body,hdr(b"5"))
            same(good.body,DATA,path)
        return {"direct_get":412,"last_by_subject":412,"accepted_record_length":len(DATA)}


def envelope(exe):
    with js(exe) as c:
        seed(c)
        v=query(c,"CONSUMER.INFO.CASE.C",enc({"unexpected":0}),hdr(b"6"),"consumer_info")
        same(v.get("error",{}).get("err_code"),10038)
        v=query(c,"CONSUMER.INFO.CASE.C",b" { } ",hdr(b"6"),"consumer_info")
        same(v.get("error"),ERR)
        v=query(c,"STREAM.INFO.CASE",b"{",hdr(b"6"),"stream_info")
        same(v.get("error"),ERR)
    return {"consumer_nonempty":10038,"consumer_empty":10185,"stream_bad_json":10185}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    check(not a.report.exists() and g.is_file() and (r is None or r.is_file()),"fresh and valid paths")
    check(digest(g)==ORACLE_SHA and (r is None or digest(r)!=ORACLE_SHA),"pinned reference")
    tests={"level.read_headers":settings,"level.management_reads":readers,
           "level.direct_get":direct,"level.read_precedence":envelope}
    for test in tests.values():
        test.paired=False
    rc=compare(p,a,tests,g,r)
    report=json.loads(a.report.read_bytes())
    check(r is None or digest(r)==report["rust_sha256"],"candidate changed mid-run")
    report["level_probe_sha256"]=digest(Path(__file__))
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    return rc


if __name__=="__main__":
    raise SystemExit(main())
