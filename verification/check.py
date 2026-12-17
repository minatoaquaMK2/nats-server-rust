#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run fresh NATS validation; no stored reports are used as test results."""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "parity"
SNAP = ROOT / "tests" / "snapshot"
sys.path.insert(0, str(PARITY))

import extra
import parity
import pull_byte_budget
import write_timeout
from fetch_oracle import COMMIT, ORACLE_SHA, TAG_OBJECT, VERSION

CLIENT = "2.17.0"
BASE = "1a605335c5a032100d8d591222717a9f0c1a434c"
VERSION_BANNER = f"nats-server: v{VERSION}"
REFUSAL = "nats-server: refusing incompatible JetStream data at store: the Rust snapshot format cannot read the upstream Go store; choose an empty -sd directory"
ABSENT = "AssertionError: STREAM.INFO.CASE returned {'code': 404, 'err_code': 10059, 'description': 'stream not found'}"
NO_RAFT = "nats-server: routes require headers and do not yet support clustered JetStream"
GAPS = {
    "interop.reads_go_store": (REFUSAL, "ordinary Rust startup cannot read raw Go FileStore"),
    "interop.writes_go_store": (ABSENT, "ordinary Go startup cannot read the Rust snapshot store"),
    "interop.reads_go_durable": (REFUSAL, "no direct Go-to-Rust durable raw-store handoff"),
    "interop.writes_go_durable": (ABSENT, "no direct Rust-to-Go durable raw-store handoff"),
    "replicas.failover": (NO_RAFT, "regular Rust broker has no standard replicated JetStream failover"),
}
STATUSES = {"PASS", "EXPECTED_GAP", "UNSUPPORTED", "SKIPPED", "FAIL", "ERROR"}


class Prerequisite(Exception):
    """An input was unavailable or untrusted; no behavioral evidence."""


@dataclass(frozen=True)
class Gate:
    track: str
    mode: str
    script: str = ""
    rounds_arg: str = "--repeat"
    cases: tuple[str, ...] = ()
    fixed_arg: tuple[str, ...] = ()
    seconds: int = 160


def paired(script, *cases, rounds_arg="--repeat", track="clients"):
    return Gate(track, "client-pair", script, rounds_arg, cases)


GATES = {
    "runner-policy": Gate("quick", "unit", "verification/test_check.py", seconds=30),
    "wire-harness-policy": Gate("quick", "unit", "parity/test_harness.py", seconds=30),
    "cargo-workspace": Gate("quick", "cargo", seconds=1200),
    "wire-core": Gate("quick", "native", cases=(
        "core.greeting", "core.connect_null_options", "core.binary_and_empty", "core.fragmented",
        "core.wildcard_overlap", "core.request_reply", "core.unsubscribe_total", "core.header_downgrade")),
    "wire-cli": Gate("quick", "native", cases=("cli.version", "cli.config_check")),
    "wire-jetstream": Gate("quick", "native", cases=(
        "js.publish_read", "js.pull_ack", "storage.self_restart", "storage.durable_restart")),
    "baseline": Gate("differential", "baseline", "parity.py", seconds=360),
    "extended": Gate("differential", "extended", "extra.py", seconds=360),
    "go-store-refusal": Gate("differential", "guard", "check_store_guard.py", seconds=30),
    "pull-byte-wire": Gate("differential", "byte-wire", "pull_byte_budget.py", seconds=60),
    "pause": paired("recovered_pause.py", "@CASES"),
    "api-level": paired("recovered_level_client.py"),
    "backoff": paired("consumer_backoff.py", "@CASES"),
    "consumer-inactivity": paired("consumer_inactivity.py", "@CASES"),
    "start-time": paired("consumer_start_time.py", "@CASES", rounds_arg="--rounds"),
    "ack-all": paired("cumulative_ack_sync.py", "@CASES", rounds_arg="--rounds"),
    "pull-byte-client": paired("pull_byte_budget_client.py"),
    "replay-original": paired("replay_original.py", "@CASES"),
    "replay-precision": paired("replay_original_precision.py", "@CHECKS"),
    "last-per-subject": paired("last_per_subject_boundary.py", "@CASES"),
    "pull-caps": paired("pull_request_limits.py", "@CASES"),
    "direct-sequence": paired("direct_get_batch.py", "@CASES"),
    "direct-timestamp": paired("direct_get_start_time.py", "@CASES"),
    "direct-multilast": paired("direct_get_multilast.py", "@CASES"),
    "route-failure-reports": paired("route_failure_reports.py", "@CASES"),
    "edge-failure-reports": paired("edge_failure_reports.py", "@CASES"),
    "default-js-domain": paired("default_js_domain.py", "@CASES"),
    "archive-native": Gate("archive", "native-transfer", "public_api.py", seconds=120),
    "archive-portable": Gate("archive", "mixed-transfer", "go_interop.py", fixed_arg=("--durable",), seconds=180),
    "archive-pause": Gate("archive", "consumer-transfer", "recovered_pause_archive.py", seconds=160),
    "archive-backoff": Gate("archive", "native-archive", "consumer_backoff_archive.py", seconds=160),
    "archive-backoff-portable": Gate("archive", "consumer-transfer", "consumer_backoff_portable.py", seconds=160),
    "archive-start-time": Gate("archive", "native-archive", "consumer_start_time_archive.py", "--rounds", seconds=160),
    "archive-replay": Gate("archive", "native-archive", "replay_original_archive.py", seconds=160),
    "archive-replay-portable": Gate("archive", "consumer-transfer", "replay_original_portable.py", seconds=160),
    "archive-replay-running": Gate("archive", "consumer-transfer", "replay_original_portable.py", fixed_arg=("--without-restart",), seconds=160),
    "repeat-direct-time": paired("direct_get_start_time.py", "@CASES", track="repeat"),
    "repeat-replay-precision": paired("replay_original_precision.py", "@CHECKS", track="repeat"),
    "write-deadline": Gate("fault", "write-deadline", "write_timeout.py", seconds=100),
}

GO_MODES = {"baseline", "extended", "guard", "byte-wire", "client-pair", "mixed-transfer",
            "consumer-transfer", "write-deadline"}
CLIENT_MODES = {"client-pair", "native-transfer", "mixed-transfer", "consumer-transfer", "native-archive"}
NO_BINARY = {"unit", "cargo"}


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as source:
        for piece in iter(lambda: source.read(1024 * 1024), b""):
            h.update(piece)
    return h.hexdigest()


def script_case_keys(script: Path, variable: str) -> tuple[str, ...]:
    """Read the checked-in fixture registration without importing its client."""
    import ast
    for node in ast.parse(script.read_text()).body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == variable for t in node.targets):
            val = node.value
            if isinstance(val, ast.Dict) and val.keys and all(isinstance(key, ast.Constant)
                    and isinstance(key.value, str) for key in val.keys):
                keys = tuple(key.value for key in val.keys)
                if len(keys) == len(set(keys)):
                    return keys
    raise ValueError(f"{script.name}: no nonempty literal {variable} fixture registry")


def known_gap(name, row):
    marker, reason = GAPS[name]
    error = row.get("candidate", {}).get("error", "")
    if row.get("verdict") == "MATCH":
        return "FAIL", "known incompatibility unexpectedly passed; review before removing or changing the expectation"
    if row.get("verdict") == "CANDIDATE_ERROR" and (
        error == marker if marker == ABSENT else
        isinstance(error, str) and error.startswith("RuntimeError: ") and error.splitlines()[-1] == "server log: " + marker
    ):
        return "EXPECTED_GAP", reason
    return "FAIL", "existing case changed failure mode; not the recorded incompatibility"


def score_differential(data, expected, rust_sha, rc, *, baseline=False):
    if (data.get("schema") != 2 or data.get("mode") != "differential"
            or data.get("reference") != f"v{VERSION}" or data.get("commit") != COMMIT
            or data.get("tag_object") != TAG_OBJECT or data.get("oracle_sha256") != ORACLE_SHA
            or data.get("rust_sha256") != rust_sha or data.get("harness_sha256") != parity.harness_digest()):
        raise ValueError("differential report does not bind the requested harness/reference/candidate")
    rows = data.get("cases", {})
    if not isinstance(rows, dict) or set(rows) != set(expected) or not rows:
        raise ValueError("differential case inventory differs from the checked-in suite")
    allowed = {"MATCH", "CANDIDATE_ERROR", "DIFFERENT", "ORACLE_ERROR"}
    raw = Counter(row.get("verdict") for row in rows.values())
    if not set(raw) <= allowed or dict(raw) != data.get("counts"):
        raise ValueError("inconsistent differential verdicts")
    want = 2 if raw["ORACLE_ERROR"] else int(bool(raw["CANDIDATE_ERROR"] or raw["DIFFERENT"]))
    if rc != want:
        raise ValueError(f"differential exit {rc} disagrees with recorded verdicts ({want})")
    results = {}
    for key, row in rows.items():
        verdict = row["verdict"]
        reference = row.get("reference", {})
        candidate = row.get("candidate", {})
        if verdict == "ORACLE_ERROR":
            if not reference.get("error"):
                raise ValueError("oracle failure must include a diagnostic")
            status, why = "ERROR", reference["error"]
        elif "observed" not in reference or "error" in reference:
            raise ValueError("differential case lacks successful oracle evidence")
        elif verdict == "CANDIDATE_ERROR" and not candidate.get("error"):
            raise ValueError("candidate failure must include a diagnostic")
        elif verdict in {"MATCH", "DIFFERENT"} and (
            "observed" not in candidate or "error" in candidate
            or (reference["observed"] == candidate["observed"]) != (verdict == "MATCH")
        ):
            raise ValueError("differential verdict does not match observations")
        elif baseline and key in GAPS:
            status, why = known_gap(key, row)
        elif verdict == "MATCH":
            status, why = "PASS", None
        else:
            status, why = "FAIL", candidate.get("error", "observations differ")
        results[key] = {"status": status, "raw_verdict": verdict, "reason": why}
    return results


def score_rows(data, expected, rounds, rc, *, kind, rust_sha, needs_go):
    if data.get("rust_sha256") != rust_sha or (needs_go and data.get("go_sha256") != ORACLE_SHA):
        raise ValueError("fixture report does not bind candidate/oracle")
    version = data.get("nats_py", data.get("tools", {}).get("nats_py"))
    if version is None and data.get("client") == f"nats-py {CLIENT}":
        version = CLIENT
    # The precision scenario uses the pinned client too, but does not emit its version.
    if version is not None and version != CLIENT:
        raise ValueError("fixture used a different client version")
    rows = data.get("rows")
    if not isinstance(rows, list):
        raise ValueError("missing fixture rows")
    key_field = "topology" if kind == "consumer-transfer" else "case"
    keys = [(row.get("round"), row.get(key_field)) for row in rows]
    want = {(i, case) for i in range(1, rounds + 1) for case in expected}
    if len(keys) != len(want) or set(keys) != want:
        raise ValueError("report omitted, repeated or added a fixture row")
    pass_label = "MATCH" if kind == "client-pair" else "PASS"
    allowed = ({"MATCH","DIFFERENT","CANDIDATE_ERROR","ORACLE_ERROR"} if kind == "client-pair"
               else {"PASS", "ERROR", "ORACLE_ERROR"})
    by = {}
    for row, (turn, case) in zip(rows, keys):
        verdict = row.get("status")
        if verdict not in allowed:
            raise ValueError(f"unexpected fixture verdict {verdict!r}")
        if verdict == pass_label:
            if kind == "client-pair":
                sides = ("oracle","candidate") if "oracle" in row else ("go","rust")
                if (any(k not in row for k in sides) or not isinstance(row[sides[0]],dict)
                        or not row[sides[0]] or row[sides[0]] != row[sides[1]]):
                    raise ValueError("matching fixture omitted its observations")
            elif not isinstance(row.get("observed"), dict) or not row["observed"]:
                raise ValueError("archive did not record observed behavior")
        status = "PASS" if verdict == pass_label else "ERROR" if verdict == "ORACLE_ERROR" else "FAIL"
        why = next((str(row[k]) for k in ("go_error","oracle_error","rust_error","candidate_error","error") if k in row), None)
        by[f"{turn}:{case or 'round'}"] = {"status":status,"raw_verdict":verdict,"reason":why}
    if (rc == 0) != all(x["status"] == "PASS" for x in by.values()):
        raise ValueError("fixture exit and response disagree")
    return by


def combine(rows):
    states={row["status"] for row in rows}
    if not states <= STATUSES:
        raise ValueError("unknown check status")
    return 2 if "ERROR" in states else 1 if "FAIL" in states else 0


def run_child(cmd, *, env, log, seconds, cwd=ROOT):
    start = time.monotonic()
    with log.open("xb") as f:
        child = subprocess.Popen(cmd, env=env, cwd=cwd, stdin=subprocess.DEVNULL, stdout=f,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        try:
            rc = child.wait(timeout=seconds)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            try:
                os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait(timeout=5)
            raise
    return rc, round(1000 * (time.monotonic() - start))


def result_status(cases):
    code = combine(cases.values())
    return ("ERROR" if code == 2 else "FAIL" if code == 1 else
            "EXPECTED_GAP" if any(row["status"] == "EXPECTED_GAP" for row in cases.values()) else "PASS")


def load_json(path):
    value = json.loads(path.read_text())
    if not isinstance(value, dict):
        raise ValueError("expected structured JSON result")
    return value


def validate_candidate(src, dest, *, expected=None):
    src = src.resolve(strict=True)
    if not src.is_file() or not os.access(src, os.X_OK):
        raise Prerequisite(f"missing/non-executable binary: {src.name}")
    shutil.copyfile(src, dest)
    dest.chmod(0o700)
    dig = sha(dest)
    if expected is not None and dig != expected:
        raise Prerequisite(f"{src.name}: SHA-256 {dig} does not match the pinned digest")
    if expected is None and dig == ORACLE_SHA:
        raise Prerequisite("candidate cannot be the Go oracle")
    return dig


def version(path, env):
    r = subprocess.run([str(path), "--version"], capture_output=True, timeout=10,
                       stdin=subprocess.DEVNULL, env=env, cwd=Path(env["TMPDIR"]))
    s = (r.stdout+r.stderr).decode(errors="replace").strip()
    if r.returncode or len(s)>300 or not re.fullmatch(r"nats-server: v[0-9]+[.][0-9]+[.][0-9]+(?:[-+][A-Za-z0-9._-]+)?", s):
        raise Prerequisite("expected a successful nats-server version banner")
    return s


def cargo_cmd(a, kind):
    return [a.cargo, kind, "--locked", "--target-dir", str(a.target_dir)] + (["--offline"] if a.offline else [])


def ensure_candidate(a, scratch, env, out, meta):
    if a.rust is None:
        cmd = cargo_cmd(a, "build") + ["--bin", "nats-server"]
        rc, ms = run_child(cmd,env=env,log=out/"build.log",seconds=1200)
        meta["build"] = {"exit":rc,"elapsed_ms":ms,"log":"build.log"}
        if rc:
            raise Prerequisite("candidate build failed; inspect build.log")
    exe = scratch/"candidate"
    dig = validate_candidate(a.rust or a.target_dir/"debug"/"nats-server",exe)
    ver = version(exe,env)
    meta["candidate"]={"sha256":dig,"version":ver,"origin":"provided binary" if a.rust else "built checkout"}
    return exe, dig


def ensure_oracle(a, scratch, env, meta):
    if a.go is None:
        raise Prerequisite("this selected gate requires --go /path/to/the pinned official Linux amd64 binary")
    if (sys.platform, platform.machine()) != ("linux","x86_64"):
        raise Prerequisite("this oracle is pinned for Linux x86_64")
    ref=scratch/"oracle"
    dig=validate_candidate(a.go,ref,expected=ORACLE_SHA)
    ver=version(ref,env)
    if ver != VERSION_BANNER:
        raise Prerequisite("oracle version disagrees with the pinned executable")
    meta["oracle"]={"sha256":dig,"version":ver,"commit":COMMIT,"tag_object":TAG_OBJECT}
    return ref


def execute_gate(name,g,a,rt,ref,rd,env,out):
    path=out/f"{name}.json"
    log=out/f"{name}.log"
    round_count=a.rounds or (3 if g.track=="repeat" else 1)
    cmd=[sys.executable,"-B"]
    cases=None
    attributes={}
    if g.mode=="unit":
        cmd += ["-O","-m","unittest","discover","-s",str((ROOT/g.script).parent),
                "-p",Path(g.script).name,"-v"]
    elif g.mode=="cargo":
        cmd=cargo_cmd(a,"test")+["--workspace","--no-fail-fast"]
    elif g.mode=="native":
        cmd += [str(Path(__file__).resolve()),"--_native",str(rt),str(path),*g.cases]
    elif g.mode in {"baseline","extended","byte-wire","guard","write-deadline"}:
        script=PARITY/g.script
        cmd += [str(script),"--rust",str(rt),"--go",str(ref)]
        if g.mode!="guard":
            cmd += ["--report",str(path)]
    else:
        script=SNAP/g.script
        cmd += [str(script)]
        if g.mode=="native-transfer":
            cmd += [str(rt)]
        elif g.mode=="mixed-transfer":
            cmd += [str(rt),str(ref)]
        else:
            cmd += ["--rust",str(rt)]
            if g.mode in GO_MODES:
                cmd += ["--go",str(ref)]
        cmd += [g.rounds_arg,str(round_count),"--report",str(path),*g.fixed_arg]
        if g.mode=="client-pair":
            cases=script_case_keys(script,g.cases[0][1:]) if g.cases else (None,)
        elif g.mode=="consumer-transfer":
            cases=("GG","GR","RG","RR","RR-native")
        else:
            cases=(None,)
    if g.script:
        script = ROOT/g.script if g.mode=="unit" else PARITY/g.script if g.mode in GO_MODES-CLIENT_MODES else SNAP/g.script
        attributes["script_sha256"]=sha(script)
    rc,ms=run_child(cmd,env=env,log=log,seconds=g.seconds*max(1,round_count if g.mode in CLIENT_MODES else 1))
    attrs={"exit":rc,"elapsed_ms":ms,"log":log.name,**attributes}
    if g.mode=="cargo":
        attrs["test_result_lines"]=[s for s in log.read_text(errors="replace").splitlines() if s.startswith("test result:")]
        if rc==0 and not any(re.search(r" [1-9][0-9]* passed",s) for s in attrs["test_result_lines"]):
            raise ValueError("Cargo reported no passing tests")
    if g.mode in {"unit","cargo"}:
        if g.mode=="unit" and rc==0 and not re.search(r"Ran [1-9][0-9]* tests? in",log.read_text()):
            raise ValueError("policy runner reported no executed tests")
        return {"status":"PASS" if rc==0 else "FAIL",**attrs}
    if g.mode=="guard":
        if rc!=0:
            return {"status":"FAIL","reason":"standalone store refusal probe failed",**attrs}
        d=load_json(log)
        if (d.get("rust_sha256")!=rd or d.get("reference_sha256")!=ORACLE_SHA
                or d.get("raw_interoperability") is not False
                or d.get("no_added_or_removed_paths") is not True
                or d.get("go_next_publish_sequence")!=3):
            raise ValueError("Go refusal guard is missing expected unchanged-store evidence")
        return {"status":"PASS","scope":"refusal only; not raw store interoperability",**attrs}
    if not path.is_file():
        return {"status":"FAIL" if rc>0 else "ERROR","reason":"runner exited without its required report",**attrs}
    d=load_json(path)
    attrs["report"]=path.name
    declared_source=next((d[k] for k in ("source_sha256","fixture_sha256","script_sha256") if k in d),
                         d.get("tools",{}).get("fixture_sha256"))
    if declared_source is not None and declared_source!=attrs.get("script_sha256"):
        raise ValueError("fixture report named a different source file")
    if g.mode=="native":
        if d.get("rust_sha256")!=rd or set(d.get("cases",{}))!=set(g.cases):
            raise ValueError("native smoke result lacks exact case/binary binding")
        rows=d["cases"]
        if rc != (1 if any(x["status"]=="FAIL" for x in rows.values()) else 0):
            raise ValueError("wire smoke exit and observations disagree")
    elif g.mode in {"baseline","extended","byte-wire"}:
        if g.mode=="baseline":
            expected=tuple(parity.CASES)
            if len(expected)<83 or not GAPS.keys()<=parity.CASES.keys():
                raise ValueError("baseline dropped prior checks or a known-gap case")
        elif g.mode=="extended":
            expected=tuple(extra.TESTS)
            if len(expected)<54 or d.get("extended_script_sha256")!=sha(PARITY/g.script):
                raise ValueError("extended inventory dropped checks or changed source")
        else:
            expected=tuple("pull_bytes."+name for name in pull_byte_budget.CASES)
        rows=score_differential(d,expected,rd,rc,baseline=g.mode=="baseline")
    elif g.mode=="write-deadline":
        if d.get("rust_sha256")!=rd or d.get("go_sha256")!=ORACLE_SHA or set(d.get("cases",{}))!=set(k for k,_ in write_timeout.cases()):
            raise ValueError("missing exact write deadline case/binary bindings")
        rows={}
        for label,x in d["cases"].items():
            raw=x.get("status")
            if raw not in {"MATCH","ORACLE_ERROR","CANDIDATE_ERROR","DIFFERENT"}:
                raise ValueError("invalid write deadline verdict")
            if raw=="MATCH" and ("actual" not in x or x["actual"]!=x.get("expected")):
                raise ValueError("write deadline missing observation")
            rows[label]={"status":"PASS" if raw=="MATCH" else "ERROR" if raw=="ORACLE_ERROR" else "FAIL",
                         "reason":x.get("error"),"raw_verdict":raw}
        if (rc==0)!=all(x["status"]=="PASS" for x in rows.values()):
            raise ValueError("write deadline exit disagrees with evidence")
    elif g.mode in {"native-transfer","mixed-transfer"}:
        if d.get("sha256" if g.mode=="native-transfer" else "rust_sha256")!=rd or d.get("client")!=f"nats-py {CLIENT}":
            raise ValueError("archive run lacks exact candidate/client binding")
        if g.mode=="mixed-transfer" and d.get("go_sha256")!=ORACLE_SHA:
            raise ValueError("archive run did not use pinned Go")
        fields=("native_native","sigkill_after_terminal_answer") if g.mode=="native-transfer" else (
            "go_to_rust","rust_to_go","both_destinations_restart",
            "portable_explicit_pull_durable_ack_floor_pending_resumes")
        if rc!=0 or len(d.get("runs",[]))!=round_count or not all(
                all(row.get(f) is True for f in fields) for row in d["runs"]):
            raise ValueError("missing archive round or receipt-boundary/transfer witness")
        rows={str(n):{"status":"PASS"} for n in range(1,round_count+1)}
    else:
        rows=score_rows(d,cases,round_count,rc,kind=g.mode,rust_sha=rd,needs_go=g.mode in GO_MODES)
    return {"status":result_status(rows),"cases":rows,**attrs}


def child_native():
    rust,out,*names=sys.argv[2:]
    d={}
    for name in names:
        probe=parity.CASES[name]
        if probe.paired:
            raise ValueError("a mixed-engine case cannot run as native-only")
        data=parity.observe(probe,Path(rust),None)
        d[name]={"status":"FAIL" if "error" in data else "PASS",**data}
        print(d[name]["status"],name,flush=True)
    with Path(out).open("x") as f:
        json.dump({"rust_sha256":sha(Path(rust)),"cases":d},f,indent=2)
        f.write("\n")
    return int(any("error" in x for x in d.values()))


def externals(args):
    declared = load_json(ROOT/"verification"/"external-tracks.json")
    if set(declared)!= {"raw-filestore-lab","mixed-go-raft","openraft","anneal-mac"}:
        raise ValueError("unexpected external track inventory")
    result={k:{"status":"UNSUPPORTED","reason":v["scope"],"input":"not supplied"}
            for k,v in declared.items()}
    seen=set()
    for name,file,want in args.bundle or []:
        if name not in declared or name in seen or not re.fullmatch("[0-9a-f]{64}",want):
            raise Prerequisite("each bundle needs a unique documented track and lowercase SHA-256")
        seen.add(name)
        path=Path(file).resolve(strict=True)
        if not path.is_file() or sha(path)!=want:
            raise Prerequisite(f"{name}: external bundle missing or SHA-256 mismatch")
        result[name].update(input="SHA-256 verified, not run",file=path.name,sha256=want)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--track",action="append",choices=sorted({g.track for g in GATES.values()}))
    parser.add_argument("--only",action="append",choices=GATES,help="restrict selected tracks to one or more gates")
    parser.add_argument("--list",action="store_true",help="show gate names without running")
    parser.add_argument("--out",type=Path,help="fresh report directory; never overwritten")
    parser.add_argument("--rust",type=Path,help="existing candidate to freeze (default: build the checkout)")
    parser.add_argument("--go",type=Path,help="exact pinned official v2.15.4 Linux amd64 executable")
    parser.add_argument("--offline",action="store_true",help="disallow Cargo network use")
    parser.add_argument("--cargo",default="cargo")
    parser.add_argument("--target-dir",type=Path,default=ROOT/"target")
    parser.add_argument("--rounds",type=int,choices=range(1,6),default=None)
    parser.add_argument("--bundle",action="append",nargs=3,metavar=("TRACK","FILE","SHA256"),
                        help="record a checksum-verified external experiment input, never execute it")
    a=parser.parse_args()
    if a.list:
        for name,g in GATES.items():
            print(f"{g.track:12} {name}")
        print("Specialized optional probes: see verification/specialized/README.md")
        return 0
    if not a.out:
        parser.error("--out must name a fresh directory")
    tracks=set(a.track or ["quick"])
    selected={k for k,g in GATES.items() if g.track in tracks}
    if a.only:
        if not set(a.only)<=selected:
            parser.error("--only must pick gates from explicit/default --track values")
        selected=set(a.only)
    out=a.out.absolute()
    try:
        if out.is_symlink():
            raise ValueError("report directory may not be a symlink")
        out.mkdir(parents=True,exist_ok=False)
    except (OSError, ValueError) as e:
        parser.error(f"cannot create fresh --out: {e}")
    a.target_dir=a.target_dir.resolve()
    meta={"schema":1,"baseline_origin":BASE,"platform":platform.platform(),
          "runner_sha256":sha(Path(__file__)),"tracks":sorted(tracks),"checks":{}}
    try:
        meta["source_commit"]=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True,stderr=subprocess.DEVNULL).strip()
        meta["tracked_dirty"]=bool(subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],cwd=ROOT))
    except (OSError,subprocess.CalledProcessError):
        meta["source_commit"]=None
    outcome=meta["checks"]
    for k in GATES:
        outcome[k]={"status":"SKIPPED","reason":"not selected"} if k not in selected else {"status":"ERROR","reason":"not run"}
    terminal_error=None
    try:
        meta["external"]=externals(a)
        with tempfile.TemporaryDirectory(prefix="nats-validation-") as tmp:
            scratch=Path(tmp)
            env=dict(os.environ)
            for key in ("NATS_GO_ORACLE","NATS_URL","NATS_SERVER_URL"):
                env.pop(key,None)
            env.update(TMPDIR=str(scratch),PYTHONDONTWRITEBYTECODE="1")
            ref=rt=rd=None
            ref_error=rust_error=None
            for key,g in GATES.items():
                if key not in selected:
                    continue
                try:
                    if g.mode in CLIENT_MODES:
                        try:
                            actual=importlib.metadata.version("nats-py")
                        except importlib.metadata.PackageNotFoundError:
                            actual=None
                        if actual!=CLIENT:
                            raise Prerequisite(f"requires nats-py=={CLIENT} in this Python environment (found {actual})")
                        meta["nats_py"]=actual
                    if g.mode in GO_MODES and ref is None:
                        if ref_error:
                            raise Prerequisite(ref_error)
                        try:
                            ref=ensure_oracle(a,scratch,env,meta)
                        except (OSError,Prerequisite,subprocess.SubprocessError) as e:
                            ref_error=str(e)
                            raise
                    if g.mode not in NO_BINARY and rt is None:
                        if rust_error:
                            raise Prerequisite(rust_error)
                        try:
                            rt,rd=ensure_candidate(a,scratch,env,out,meta)
                        except (OSError,Prerequisite,subprocess.SubprocessError) as e:
                            rust_error=str(e)
                            raise
                    row=execute_gate(key,g,a,rt,ref,rd,env,out)
                    if (rt is not None and sha(rt)!=rd) or (ref is not None and sha(ref)!=ORACLE_SHA):
                        raise ValueError("frozen binary changed")
                except (OSError,Prerequisite,ValueError,TypeError,KeyError,AttributeError,subprocess.SubprocessError) as e:
                    row={"status":"ERROR","reason":f"{type(e).__name__}: {e}"}
                    for suffix in ("log","json"):
                        file=out/f"{key}.{suffix}"
                        if file.is_file():
                            row["log" if suffix=="log" else "report"]=file.name
                outcome[key]=row
                print(f'{row["status"]:12} {key}: {row.get("reason","")}',flush=True)
    except (OSError,Prerequisite,ValueError,KeyboardInterrupt) as e:
        terminal_error=f"{type(e).__name__}: {e}"
        meta["error"]=terminal_error
    rc=2 if terminal_error else combine(outcome.values())
    counts=Counter(x["status"] for x in outcome.values())
    meta.update(exit=rc,counts=dict(counts),
                status="ERROR" if rc==2 else "FAIL" if rc else "PASS_WITH_EXPECTED_GAPS" if counts["EXPECTED_GAP"] else "PASS")
    with (out/"summary.json").open("x") as f:
        json.dump(meta,f,indent=2,sort_keys=True)
        f.write("\n")
    print(f"{meta['status']}: {out/'summary.json'} ({dict(counts)})")
    return rc


if __name__=="__main__":
    raise SystemExit(child_native() if len(sys.argv)>1 and sys.argv[1]=="--_native" else main())
