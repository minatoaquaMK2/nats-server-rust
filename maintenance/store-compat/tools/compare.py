# SPDX-License-Identifier: Apache-2.0
"""Read-only oracle comparisons, no existing or user data."""
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess


def eq(a,b,note):
    if a!=b:
        raise AssertionError(f"{note}: expected {b!r}, got {a!r}")


def timestamp(ts):
    """Convert oracle RFC3339Nano to an integer without floats."""
    if ts=="0001-01-01T00:00:00Z":
        return None
    m=re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z",ts)
    if not m:
        raise AssertionError(f"unexpected timestamp {ts!r}")
    t=datetime.fromisoformat(m[1]).replace(tzinfo=timezone.utc)
    delta=t-datetime(1970,1,1,tzinfo=timezone.utc)
    return (delta.days*86400+delta.seconds)*1_000_000_000+int((m[2] or "").ljust(9,"0"))


def fingerprint(path):
    out={}
    for f in sorted(path.rglob("*")):
        st=f.lstat()
        if f.is_symlink():
            content=str(f.readlink())
        elif f.is_file():
            content=hashlib.sha256(f.read_bytes()).hexdigest()
        else:
            content=None
        out[str(f.relative_to(path))]=(st.st_dev,st.st_ino,st.st_mode,st.st_mtime_ns,content)
    return out


def compare_one(exe, path, expected):
    observed=json.loads(subprocess.check_output([exe,path],timeout=20))
    eq(observed["format"],"nats-go-filestore-reader-v1","normalized snapshot version")
    eq(observed["name"],path.name,"stream identity")
    eq(observed["created"],expected["created"],"creation timestamp")
    eq(observed["metadata"],json.loads((path/"meta.inf").read_text()),"raw parsed stream metadata")
    xs=expected["state"]
    ys=observed["state"]
    eq(ys["first_sequence"],xs["first_seq"],"first retained sequence")
    eq(ys["last_sequence"],xs["last_seq"],"high-water sequence")
    eq(ys["first_timestamp_nanoseconds"],timestamp(xs["first_ts"]),"first time")
    eq(ys["last_timestamp_nanoseconds"],timestamp(xs["last_ts"]),"high-water stream time")
    eq(ys["live_bytes"],xs["bytes"],"live storage bytes")
    eq(ys["subject_counts"],xs.get("subjects",{}),"subject counts")
    range_count=sum(d["last"]-d["first"]+1 for d in ys["deleted_ranges"])
    eq(range_count,len(xs.get("deleted", [])),"deleted cardinality")
    ds=[x for d in ys["deleted_ranges"] for x in range(d["first"],d["last"]+1)]
    eq(ds,xs.get("deleted",[]),"deleted sequences")
    eq(len(observed["messages"]),xs["messages"],"live message count")
    eq(len(observed["consumers"]),xs["consumer_count"],"durable consumer count")
    for got in observed["messages"]:
        i=got["sequence"]
        want=expected["messages"][i]
        eq(got["subject"],want["subject"],f"subject for seq={i}")
        eq(bytes(got["headers"]),base64.b64decode(want.get("hdrs","")),f"headers for seq={i}")
        eq(bytes(got["payload"]),base64.b64decode(want.get("data","")),f"body for seq={i}")
        eq(got["timestamp_nanoseconds"],timestamp(want["time"]),f"timestamp for seq={i}")
    return observed


def expect_refusal(exe, source, cases):
    """Only damage copies of synthetic fixtures; binary must emit no snapshot."""
    def flip(path, off):
        b=bytearray(path.read_bytes())
        b[off]^=1
        path.write_bytes(b)
    def truncate(path):
        b=path.read_bytes()
        path.write_bytes(b[:-1])
    def extra(path,data=b"x"):
        path.write_bytes(data)
    changes={
        "bad-meta":lambda d:flip(d/"meta.inf",0),
        "bad-index":lambda d:flip(d/"msgs/index.db",-1),
        "bad-record":lambda d:flip(d/"msgs/1.blk",25),
        "bad-o-dat":lambda d:truncate(d/"obs/reader/o.dat"),
        "bad-consumer-sum":lambda d:flip(d/"obs/reader/meta.sum",3),
        "bad-block-length":lambda d:flip(d/"msgs/1.blk",3),
        "truncated-block":lambda d:truncate(d/"msgs/1.blk"),
        "missing-index":lambda d:(d/"msgs/index.db").unlink(),
        "extra-block":lambda d:extra(d/"msgs/2.blk",b""),
        "encrypted-layout":lambda d:extra(d/"meta.key"),
        "staged-meta":lambda d:extra(d/"meta.inf.new"),
        "compressed-block":lambda d:extra(d/"msgs/1.blk",b"cmp\x01\x01"),
    }
    for case,change in changes.items():
        mutant=cases/case/"DATA"
        mutant.parent.mkdir(parents=True)
        shutil.copytree(source,mutant)
        change(mutant)
        before=fingerprint(mutant)
        run=subprocess.run([exe,mutant],capture_output=True,timeout=5)
        if run.returncode!=1 or run.stdout or not run.stderr:
            raise AssertionError(f"{case}: expected explicit refusal and no partial output")
        eq(fingerprint(mutant),before,f"no source writes for {case}")
        print(f"REFUSED {case}")
    synthetic=(cases/"bad-meta"/"DATA/meta.inf").resolve()
    mutant=cases/"symlink"/"DATA"
    mutant.parent.mkdir(parents=True)
    shutil.copytree(source,mutant)
    (mutant/"meta.inf").unlink()
    (mutant/"meta.inf").symlink_to(synthetic)
    before=fingerprint(mutant)
    run=subprocess.run([exe,mutant],capture_output=True,timeout=5)
    eq((run.returncode,run.stdout),(1,b""),"symlink refusal")
    eq(fingerprint(mutant),before,"no source writes for symlink case")
    print("REFUSED symlink")
    return len(changes)+1


def check_importer(exe, streams, wanted, tmp):
    before=fingerprint(streams)
    observed={}
    for name,expected in wanted["streams"].items():
        observed[name]=compare_one(exe,streams/name,expected)
        print(f"MATCH {name}")
    reader=observed["DATA"]["consumers"]["reader"]
    expected=wanted["consumers"]["reader"]
    eq(reader["metadata"],json.loads((streams/"DATA/obs/reader/meta.inf").read_text()),"consumer metadata")
    eq(reader["created"],expected["created"],"consumer creation time")
    for kind in ["delivered", "ack_floor"]:
        for count in ["stream","consumer"]:
            eq(reader[kind][count],expected[kind][f"{count}_seq"],f"consumer {kind} {count}")
    eq(len(reader["pending"]),expected["num_ack_pending"],"ACK-pending count")
    eq(set(reader["pending"]),{"2","3"},"pending stream sequences")
    for i in ("2","3"):
        eq(reader["pending"][i]["consumer_sequence"],int(i),"pending consumer sequence")
        eq(reader["pending"][i]["timestamp_nanoseconds"]%1_000_000_000,0,"pending second resolution")
    eq(len(reader["redelivered"]),expected["num_redelivered"],"redelivered count")
    retry=observed["DATA"]["consumers"]["retry"]
    want_retry=wanted["consumers"]["retry"]
    eq(len(retry["pending"]),want_retry["num_ack_pending"],"retried ACK-pending count")
    eq(set(retry["pending"]),{"1"},"retried pending stream sequence")
    eq(retry["pending"]["1"]["consumer_sequence"],1,"pending uses original delivery ID")
    eq(retry["redelivered"],{"1":1},"persisted redelivery count")
    eq(len(retry["redelivered"]),want_retry["num_redelivered"],"redelivery API subject count")
    eq(observed["DATA"]["state"]["physical_tombstones"],3,"physical tombstone count")
    eq(observed["DATA"]["state"]["physical_erased_records"],1,"physical erase count")
    eq(observed["PURGED"]["state"]["physical_tombstones"],1,"purge high-water marker")
    eq(fingerprint(streams),before,"read-only; identities, modes, mtimes and contents unchanged")
    n=expect_refusal(exe,streams/"DATA",tmp/"negative")
    print(f"{len(observed)} Go stores matched, {n} incompatible/damaged copies refused, no writes observed.")
