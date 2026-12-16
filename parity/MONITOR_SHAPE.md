# Selected monitoring response shapes

This supplementary comparison measures response structure, not runtime correctness, and is not part of the fixed 137 operational checks. Place monitor_shape.py next to parity.py and inventory.json.

    python3 -B monitor_shape.py --oracle-only --samples 3 --report report-shape-go.json
    python3 -B monitor_shape.py --rust ../target/debug/nats-server \
      --report report-shape.json --markdown report-shape.md

Each path is measured on at least two independent local process pairs by default. The --samples argument is the exact number of clean starts per side per path (1–5). An unstable shape within one side fails that side rather than silently ignoring fields. The script verifies that the selected and excluded paths account for all 16 monitor registrations in the upstream inventory.

## Fixture and output

The fixture creates a fresh, single-node JetStream file store and a durable, publishes two records, verifies the first delivery and commits its ACK. It then starts ordinary and queue subscriptions with a bounded delivery count and verifies both copies of one test message. The script issues one monitoring request on that child only. None of the fixtures use a real user's stores, monitoring ports or credentials.

- 12 JSON requests and one standalone /raftz response are checked. The latter must be a **specific** no-Raft-nodes 404, not an unknown endpoint. The HTML root, /stacksz and /debug/vars are excluded; no stack or debug-variable data is requested. The JSON result lists exact query templates, including CID selection and the detailed JetStream view.
- Only media type and JSON paths/types are compared for successful object responses. JSON pointer escaping is used for property names; an asterisk represents **any** array element, not a positional match. Numbers use the JSON number type. The root path is the empty string. Container paths and their children are listed separately, so one absent object may account for many missing paths.
- The fixture verifies the process identity where present and does not retain scalar field values from successful responses. The main and extended suites separately check selected message counters, identity and runtime behavior. Equal shape does not show that values, sorting, pagination, subscription scopes, event timing, or valid field combinations are equivalent.
- Some Go-specific fields, such as the Go version and scheduler process count, do not naturally have a Rust meaning. Report them as differences rather than filling in fictitious values. Other observed paths may describe optional fields present only for the selected fixture; this is not an inferred schema for every deployment.
- Case failures remain explicit. A failed request does not become an empty object. Missing/extra paths are not disjoint feature counts. Do not add them together or derive a completion percentage.
