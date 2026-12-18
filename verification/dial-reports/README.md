# Peer connection error report cadence

The top-level `connect_error_reports` and `reconnect_error_reports` options
now affect the server's retry logs, not just configuration admission.
The first failed TCP attempt in each episode is an error. Thereafter
multiples of the configured count are errors, and other attempts are
debug messages. Defaults are 3600 for initial connects and 1 for
reconnects; zero selects the default. A configuration reload changes
which attempts are reported without restarting the attempt count,
connections, or the existing retry schedule.

The dial loops pass failures to the active server logger, including the
configured sink and debug policy. The change makes no changes to which
peers are dialed, authentication, handshakes or delivery. It does not
claim exact matching of all log wording, name lookup, retry delay,
gateway or leaf reconnection behavior, or failed protocol handshakes.
Live tests cover a restarted ordinary explicit cluster route, and
initial TCP failures on explicit leaf and gateway remotes. The lab uses
only owned processes and reserved loopback endpoints.

Upstream: [pinned Go report rule](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L5246-L5261),
[defaults](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/const.go#L196-L207),
and [reload behavior](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/reload.go#L1237-L1257).

## Run the live checks

Use the official v2.15.4 Linux amd64 reference with SHA-256
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`
and unmodified nats-py 2.17.0.

```sh
cargo build --locked --bin nats-server
python3 -B -O verification/check.py --track clients \
  --only route-failure-reports --only edge-failure-reports \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server \
  --out target/dial-report-live-fresh
```

The tests compare severity at explicit attempt indices, not the number
of failures in a narrow wall-clock interval. The route cases establish
live Core request/reply over the recovered route with the same source
client, both after start and after restarting the second broker. The
edge cases verify the configured startup cadence and a working local
Core connection.

## Verified evidence

- [Pinned Go controls](go-controls.json), [prior behavior](before.json),
  [live route tests](route-scored.json) and [leaf/gateway tests](edge-scored.json).
  These include startup, reconnect, reload without counter restart, and
  normal client traffic.
- [Merged quick and live checks](merged.json), with separately
  [registered route](route-registered.json) and [registered edge](edge-registered.json)
  results. Eight live comparisons completed on the same exact candidate.
- [Old config inventory](surface-before.json) and [new config/CLI inventory](surface-after.json):
  **74→76 / 101** config examples, exactly these two option changes.
  The CLI validation inventory remains **65 / 65**. Inventory checks alone
  are not live feature verification.
- [83 baseline](baseline.json) and [54 extended](extended.json) cases
  preserve all **132** successful projections and the five known
  [raw-store](guard.json) and clustered JetStream gaps.


The first unchanged-candidate combined run conservatively failed one known
raw-store refusal row. It observed the socket reset before the child
diagnostic appeared in the report. [Original gate](first-attempt.json)
and [original baseline rows](first-attempt-baseline.json) are retained.
An unchanged full rerun captured the explicit refusal and passed the
classified gate. The independent guard confirmed in both runs that the
fixture's store stayed byte-for-byte unchanged and Go recovered normally.
This is not raw-store interoperability, and the runner did not weaken
its required error classification.

`python3 -B -O verification/dial-reports/verify.py` audits the saved
receipts, exact input hashes and scoped outcomes. It does not boot a
server. No formal proof or deployment certification is claimed.
