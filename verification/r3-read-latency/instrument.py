#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Add timing probes to a *new disposable copy*. Never time a modified comparison as acceptance."""
import argparse
import shutil
from pathlib import Path


def append(source, anchor, text, before=False):
    if source.count(anchor) != 1:
        raise ValueError(f"expected one occurrence of {anchor!r}")
    return source.replace(anchor, text + anchor if before else anchor + text)


def rpc(code):
    """Trace one logical request ID across the existing route and its reply."""
    path = code / "r3/route_rpc.rs"
    src = path.read_text()
    extra = 'Request::ReadInfo(..) => "read",' if (code / "r3/metadata.rs").exists() else ""
    src += """
fn rpc_name(req: &Request) -> &'static str {
    match req {
        Request::Append(p) if p.entries.is_empty() => "heartbeat",
        Request::ConfirmQuorum(..) => "confirm",
        Request::Forward(..) => "forward",
        Request::Applied(..) => "applied",
        """ + extra + """
        _ => "other",
    }
}
fn rpc_event(kind: &str, id: u64, event: &str) {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    eprintln!("R3RPC {kind} {id} {event} {now}");
}
"""
    for anchor, name, before in (
        ("let (tx, rx) = oneshot::channel();", "start", True),
        ("routes.send_control(&peer, &data)?;", "request", True),
        ("let result = rx.await.map_err(err)?.map_err(err)?;", "done", False),
        ("Packet::Request(id, req) => {", "dispatch", False),
        ("let process = async {", "service", True),
        ("let result=timeout(Duration::from_secs(4),process).await;", "handled", False),
        ("let _=routes.send_control(&packet.from,&buf);", "reply", True),
    ):
        label = "let measured_kind = rpc_name(&req);" if name in ("start", "dispatch") else ""
        src = append(src, anchor, f'\n{label}rpc_event(measured_kind, id, "{name}");\n', before)
    path.write_text(src)


def probe(root):
    # No extra SDK calls, deadlines or sleeps. The barrier records just the last
    # three calls. The scorer must still reject any error or resampled election.
    client = root / "verification/go-r3-failover/client.go"
    src = client.read_text()
    src = append(src, "const bound = 8 * time.Second", "\nvar sdkTiming [3][2]int64\n")
    for i, call in (("0", "v.Stream, err = s.js.StreamInfo(stream, wait())"),
                    ("i+1", "v.Consumers[i], err = s.js.ConsumerInfo(stream, name, wait())")):
        src = append(src, call, "begin := time.Now()\n\t", True)
        src = append(src, call, f"\n\tsdkTiming[{i}] = [2]int64{{begin.UnixNano(), time.Since(begin).Nanoseconds()}}")
    src = append(src, 'emit("barrier", map[string]any{', '"timing_ns": sdkTiming, ')
    client.write_text(src)
    observer = client.with_name("lab.py")
    src = append(observer.read_text(), 'rows = Path(f"/proc/{client.pid}/net/tcp")',
                 "start = time.monotonic_ns()\n        ", True)
    src = append(src, 'a, b = identity["Local"], identity["Remote"]',
                 "\n        read = time.monotonic_ns()")
    old = "return [owner(client.pid, socket_row(rows, a, b)), owner(server.pid, socket_row(rows, b, a))]"
    src = append(src, old, "\n        measured = dict(rows=len(rows), read_ns=read-start,"
                 " match_ns=time.monotonic_ns()-read)\n        return pair, measured")
    src = src.replace(old, old.replace("return ", "pair = "))
    src = append(src, "pair = sockets(p, self.procs[name], identity)",
                 "\n        pair, measured = pair")
    src = append(src, 'self.record("socket", ', "proc=measured, ")
    observer.write_text(src)
    code = root / "experiments/openraft/src"
    rpc(code)
    with (code / "lib.rs").open("a") as dest:
        dest.write("""
struct Measured(&'static str, u128, std::time::Instant);
fn measured(label: &'static str) -> Measured {
    Measured(label, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(), std::time::Instant::now())
}
impl Drop for Measured {
    fn drop(&mut self) {
        eprintln!("R3TIME {} {} {}", self.0, self.1, self.2.elapsed().as_nanos());
    }
}
""")
    def start(name):
        return f'\nlet _{name} = crate::measured("{name}");\n'

    def end(name):
        return f"\ndrop(_{name});\n"

    routes = root / "crates/nats-rust-routes/src"
    markers = (code / "lib.rs").read_text().split("\nstruct Measured(", 1)[1]
    with (routes / "lib.rs").open("a") as dest:
        dest.write("\nstruct Measured(" + markers)
    session = routes / "control.rs"
    src = append(session.read_text(), "fn seal(&self, serial: u64, data: &[u8]) -> io::Result<Bytes> {",
                 start("seal"))
    src = append(src, "fn open(&self, p: &Publication, last: &mut u64) -> io::Result<Bytes> {",
                 start("open"))
    session.write_text(src)

    enrolled = code / "native/enrolled.rs"
    src = append(enrolled.read_text(), "pub async fn submit_local(&self, command: Command) -> IngressReply {",
                 start("submit") + start("admission"))
    gate = "if let Some(query) = super::transport::metadata::Query::from_command(&command) {"
    old = "if !self.confirm_quorum().await {"
    src = append(src, gate if gate in src else old, end("admission"), True)
    src = append(src, old, start("quorum"), True)
    src = append(src, "self.submit_admitted(command).await", end("quorum"), True)
    enrolled.write_text(src)

    transport = code / "r3/transport.rs"
    src = append(transport.read_text(), "let committed = timeout(", start("write"), True)
    src = append(src, "let mut result = committed.data.result", end("write"), True)
    src = append(src, "let seen = futures_util::future::join_all(checks).await;", start("applied"), True)
    src = append(src, "let seen = futures_util::future::join_all(checks).await;", end("applied"))
    progress = "if since.is_some_and(|start| metadata::reported(peers, id, start, log)) {"
    if progress in src:
        src = append(src, progress, start("piggyback"))
        src = append(src, "let log = log.clone();\n        async move {", start("peer"))
    else:
        src = append(src, "let seen = peers", start("peer"), True)
    src = append(src, "Request::Applied(log) => {", start("follower"))
    src = append(src, "async fn commit_here(raft: &Server, map: &PeerMap, operation: Command) -> ApplyResult {",
                 start("leader"))
    src = append(src, "async fn confirm_here(raft: &Server, map: &PeerMap, term: u64) -> bool {",
                 start("readindex"))
    transport.write_text(src)

    metadata = code / "r3/metadata.rs"
    if metadata.exists():
        src = append(metadata.read_text(), "let expected = Leader {", start("leader"), True)
        mark = "let read = read_index(raft).await.map(position);"
        src = append(src, mark, start("quorum"), True)
        src = append(src, mark, end("quorum"))
        src = append(src, "let (through, members, mut result) = raft", start("image"), True)
        src = append(src, "let roster = super::super::durable::checkpoint::membership", end("image"), True)
        metadata.write_text(src)

    durable = code / "r3/durable.rs"
    src = append(durable.read_text(), "let trailing = next.persist(guard.owner.as_ref(), false)?;",
                 start("persist"), True)
    src = append(src, "let trailing = next.persist(guard.owner.as_ref(), false)?;", end("persist"))
    for name in ("append", "save_committed"):
        mark = "async fn " + name
        body = src.index("{", src.index(mark))
        src = append(src, src[src.index(mark):body + 1], start(name))
    durable.write_text(src)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("scratch", type=Path)
    args = parser.parse_args()
    if args.scratch.resolve().is_relative_to(args.source.resolve()):
        parser.error("use a new external path")
    shutil.copytree(args.source, args.scratch,
                    ignore=shutil.ignore_patterns(".git", "target", "__pycache__", "local", ".venv*"))
    probe(args.scratch)
