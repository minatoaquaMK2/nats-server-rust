#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official Go v2.15.4 and native Rust exchange public snapshot archives."""
from __future__ import annotations
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import tempfile

from public_api import Server, seed, snapshot, begin, upload, read_back, record_time, require

ORACLE_SHA="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
MAGIC=b"\xff\x06\x00\x00S2sTwO"


def sha(b):
    return hashlib.sha256(b).hexdigest()


async def mixed(root,native,oracle,with_consumer):
    rust_src=Server(native,root/"rs-source")
    rust_dest=Server(native,root/"rs-dest")
    go_src=Server(oracle,root/"go-source")
    go_dest=Server(oracle,root/"go-dest")
    bad_dest=Server(native,root/"invalid-go")
    children=(rust_src,rust_dest,go_src,go_dest,bad_dest)
    try:
        for s in children: s.start()
        async with go_src.connection() as go:
            await seed(go,with_consumer=with_consumer,trailing_gap=True)
            go_time=await record_time(go,4)
            ref_meta,ref_archive,ref_chunks=await snapshot(go,"BACKUP",exclude=not with_consumer)
        require(ref_archive.startswith(MAGIC),"official archive format drift")
        # Verify exact Go bytes enter the real Rust server via public chunks.
        async with rust_dest.connection() as dest:
            result=await upload(dest,await begin(dest,ref_meta),ref_archive)
            require("error" not in result,result)
        rust_dest.stop(hard=True);rust_dest.start()
        async with rust_dest.connection() as recovered:
            await read_back(recovered,with_consumer,trailing_gap=True,time_from=go_time)
        async with bad_dest.connection() as malformed:
            corrupted=bytearray(ref_archive);corrupted[14]^=1
            before=bad_dest.image_sha()
            result=await upload(malformed,await begin(malformed,ref_meta),bytes(corrupted))
            require(result.get("error",{}).get("err_code")==10062,result)
            require(bad_dest.image_sha()==before,"corrupted Go archive changed final store")
        # Ordinary SNAPSHOT/RESTORE JSON on both sides, no archive extension.
        async with rust_src.connection() as src:
            await seed(src,with_consumer=with_consumer,trailing_gap=True)
            rust_time=await record_time(src,4)
            meta,archive,chunks=await snapshot(src,"BACKUP",exclude=not with_consumer)
        require(archive.startswith(MAGIC),"expected Go-compatible Rust response")
        async with go_dest.connection() as go:
            result=await upload(go,await begin(go,meta),archive)
            require("error" not in result,result)
        go_dest.stop(hard=True);go_dest.start()
        async with go_dest.connection() as recovered:
            await read_back(recovered,with_consumer,trailing_gap=True,time_from=rust_time)
        return {"go_to_rust":True,"rust_to_go":True,"go_source_compressed":ref_archive[10]==0,
                "native_framed_uncompressed":archive[10]==1,"go_chunks":ref_chunks,
                "rust_chunks":chunks,"both_destinations_restart":True,"corrupt_go_crc_failed_closed":True,
                "portable_explicit_pull_durable_ack_floor_pending_resumes":with_consumer,
                "state":"file stream, nanosecond timestamp, binary body, headers, internal/trailing deleted sequence gaps, Nats-Msg-Id dedup and next sequence",
                "scope":"nonempty nonexpiring limits-retention plain file stream with " +
                ("an explicit pull durable" if with_consumer else "no durable consumer state")}
    except Exception:
        for s in children:
            if s.log.exists(): print(s.root.name,s.log.read_text()[-1600:])
        raise
    finally:
        for s in children: s.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("rust",type=Path)
    p.add_argument("official_go",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--durable",action="store_true",help="transfer an unacked delivery and durable ACK floor")
    p.add_argument("--report", type=Path)
    a=p.parse_args()
    rust,go=a.rust.resolve(strict=True),a.official_go.resolve(strict=True)
    require(a.repeat>=1,"positive --repeat")
    rsha=sha(rust.read_bytes())
    require(sha(go.read_bytes())==ORACLE_SHA,"wrong official Go release")
    results=[]
    for i in range(a.repeat):
        with tempfile.TemporaryDirectory(prefix="nats-go-snap-") as d:
            results.append(await mixed(Path(d),rust,go,a.durable))
            print(f"PASS exact public Go↔Rust snapshot archive round trip ({i+1})",flush=True)
    require(sha(rust.read_bytes())==rsha and sha(go.read_bytes())==ORACLE_SHA,"tested executable changed")
    if a.report:
        with a.report.open("x") as f:
            json.dump(dict(rust_sha256=rsha,go_sha256=ORACLE_SHA,client="nats-py 2.17.0",runs=results),f,indent=2)
            f.write("\n")


if __name__=="__main__":
    asyncio.run(main())
