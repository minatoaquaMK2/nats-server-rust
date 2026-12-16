# Upstream trace and release gates

Reference: [NATS Server v2.15.4](https://github.com/nats-io/nats-server/releases/tag/v2.15.4) · [peeled commit 0045630c9d65](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87).

This is a named-probe inventory, **not a completion percentage**. A green row covers the listed observations, not the entire subsystem. A missing implementation, timeout or unexpected JSON field is a failed checkpoint. An invalid oracle makes a comparison inconclusive, never a pass.

- Source: 128 non-test Go files (158,375 lines), 130 test files (351,803 lines) and 4,800 top-level `Test...` declarations. The count includes files with build constraints; no claim that these upstream tests ran against Rust.
- Options: 65 registered CLI names including aliases; 101 top-level config names in 76 case groups. Nested options are outside this count.
- Monitoring: 16 registered HTTP paths including root and aliases. JetStream: 28 entries in the two ordinary dispatcher lists, 74 `$JS.API` literal constants (also prefixes, templates and aliases), 227 entries in `server/errors.json`. Dispatcher lists exclude separately routed subjects; constants are **not** an endpoint count.
- [Machine-readable inventory](inventory.json) contains per-file counts, exact names, line numbers, case IDs and related upstream test anchors.

## Executed snapshot

Candidate SHA-256: `8209987ec6000063f7c28efb4af7fa2a094ccd5101c5ab2ab5350fa3d8a6abdb`

CANDIDATE_ERROR: 5 · DIFFERENT: 1 · MATCH: 77

## Operational gates

| Area | Probes | Result | What is observed | Additional evidence required |
|---|---:|---|---|---|
| Core client protocol | 14 | 14 matched | Real TCP; negotiated INFO, null client options, partial writes, wildcard and queue fan-out, binary payloads, headers, echo, reply and no-responders. | Full parser option matrix, delivery under backpressure, slow consumers, reconnect load. |
| Process and configuration | 12 | 11 matched, 1 failed | Selected CLI shape, config validation and digest, reload classification, live SIGHUP, include, flag precedence, subject mappings, PID/ports lifecycle. | Unexercised flags and aliases, nested options, full reload matrix, platform services, log rotation. |
| Identity and account boundaries | 7 | 7 matched | Synthetic user/token fixtures, required auth, subject permissions, account isolation and stream/service import routing. | Operator/JWT resolver lifecycle, account limits, callouts, distributed revocation and service latency. |
| HTTP monitoring | 10 | 10 matched | Selected JSON fields for health, counters and subscriptions, and endpoint shapes on an idle node. | Complete JSON schemas, sorted/query variants, profiler/runtime-specific output and live system events. |
| Alternate transports | 9 | 9 matched | TLS after INFO and handshake-first; WebSocket and WSS upgrade plus binary traffic; MQTT 3.1.1 QoS 0/1/2 publication to NATS, subscription and retained delivery. | TLS policy variants and rotation, compressed WebSockets, long-lived MQTT sessions, wills, MQTT clusters. |
| Server-to-server topology | 9 | 9 matched | Two-way ordered HPUB over isolated route, leaf and gateway pairs, both native and Go listening or dialing the candidate. | Route pools, compression, account pinning, mesh discovery, queue redistribution, reconnection storms. |
| JetStream API and delivery | 15 | 15 matched | Account info, stream lifecycle, overlap/errors, sequence expectations, deduplication, limits, purge, durable filters, pull and push, +ACK and -NAK. | Every API variant and error, flow control, heartbeats, retention policies, mirrors/sources, republish, KV/object store workflows and advanced batching. |
| Local and cross-version storage | 6 | 2 matched, 4 failed | Clean process restart on the same directory; binary message data, next sequence and durable ACK floor, including Go-to-candidate and candidate-to-Go handoff. | All block/index versions, encryption, compression, snapshots, crash recovery, disk-full behavior and larger migration histories. |
| Replication | 1 | 0 matched, 1 failed | Real three-replica file stream, confirmed current followers, stop the leader, elect a different leader, read the pre-handoff write and commit the next write. | Mixed-version quorum, partitions, minority behavior, snapshot catch-up, placement and membership changes. |
| Embedding and portability | 0 | Not instrumented | None. These checks execute processes rather than testing an embedded library API. | Go embedding API is not a Rust source-compatible interface. Define and test the library contract, platform adapters, resource and performance targets separately. |

## Source and probe map

### Core client protocol

[parse](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/parser.go#L140), [processConnect](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2370), [processSub](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3145), [processInboundClientMsg](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4593), [TestProtoBasics](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/test/proto_test.go#L34), [TestQueueSub](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/test/proto_test.go#L98)

`core.binary_and_empty`, `core.connect_null_options`, `core.echo_off`, `core.fragmented`, `core.greeting`, `core.header_downgrade`, `core.header_passthrough`, `core.inline_ping`, `core.no_responders`, `core.queues`, `core.request_reply`, `core.unsubscribe_total`, `core.verbose`, `core.wildcard_overlap`


### Process and configuration

[ConfigureOptions](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6489), [processConfigFileLine](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1192), [Reload](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/reload.go#L1943), [TestConfigReloadUnsupported](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/reload_test.go#L133)

`cli.config_check`, `cli.config_unknown_key`, `cli.help_options`, `cli.pid_file`, `cli.ports_file`, `cli.reloadable`, `cli.restart_required`, `cli.version`, `config.include`, `config.precedence`, `config.reload_sighup`, `config.subject_mapping`

- `cli.help_options`: DIFFERENT

### Identity and account boundaries

[checkAuthentication](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L421), [isClientAuthorized](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L438), [parseAccounts](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L3855), [parseAuthorization](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L4770), [TestMultiAccountsIsolation](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/accounts_test.go#L307)

`accounts.isolation`, `accounts.service_import`, `accounts.stream_import`, `auth.permissions`, `auth.required`, `auth.token`, `auth.user_pass`


### HTTP monitoring

[StartMonitoring](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3837), [HandleVarz](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/monitor.go#L2064), [TestMonitorVarzSubscriptionsResetProperly](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/monitor_test.go#L260)

`monitor.accountz`, `monitor.accstatz`, `monitor.connz`, `monitor.gatewayz`, `monitor.healthz`, `monitor.jsz`, `monitor.leafz`, `monitor.routez`, `monitor.subsz`, `monitor.varz`


### Alternate transports

[parseTLS](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L5329), [startWebsocketServer](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/websocket.go#L1265), [mqttParse](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/mqtt.go#L807), [TestWSPubSub](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/websocket_test.go#L2243), [TestMQTTPublish](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/mqtt_test.go#L2723)

`mqtt.bridge_qos0`, `mqtt.bridge_qos1`, `mqtt.bridge_qos2`, `mqtt.retained`, `mqtt.subscribe`, `transport.tls_after_info`, `transport.tls_first`, `transport.websocket`, `transport.websocket_tls`


### Server-to-server topology

[createRoute](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/route.go#L1973), [createLeafNode](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/leafnode.go#L1367), [createGateway](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/gateway.go#L785), [TestServerRoutesWithClients](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/routes_test.go#L217), [TestGatewayBasic](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/gateway_test.go#L399)

`mixed.gateway_dialer`, `mixed.gateway_listener`, `mixed.leaf_dialer`, `mixed.leaf_listener`, `mixed.route_dialer`, `mixed.route_listener`, `topology.gateway`, `topology.leaf`, `topology.route`


### JetStream API and delivery

[jsStreamCreateRequest](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_api.go#L1542), [processNextMsgReq](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L4714), [processAckMsg](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L3866), [StoreMsg](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/memstore.go#L408), [TestJetStreamPubAck](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_test.go#L482)

`js.account_info`, `js.delete_purge`, `js.duplicate_ids`, `js.durable_lifecycle`, `js.expected_sequence`, `js.max_msgs`, `js.negative_ack`, `js.publish_read`, `js.pull_ack`, `js.pull_empty`, `js.pull_filter`, `js.push_ack`, `js.stream_lifecycle`, `js.subject_limits`, `js.subject_overlap`


### Local and cross-version storage

[newFileStore](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L408), [StoreMsg](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L5794), [LoadMsg](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L9770), [TestFileStoreBasicWriteMsgsAndRestore](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore_test.go#L183)

`interop.reads_go_durable`, `interop.reads_go_store`, `interop.writes_go_durable`, `interop.writes_go_store`, `storage.durable_restart`, `storage.self_restart`

- `interop.reads_go_durable`: CANDIDATE_ERROR
- `interop.reads_go_store`: CANDIDATE_ERROR
- `interop.writes_go_durable`: CANDIDATE_ERROR
- `interop.writes_go_store`: CANDIDATE_ERROR

### Replication

[startRaftNode](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L732), [createRaftGroup](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_cluster.go#L4059), [TestJetStreamClusterLeader](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_cluster_1_test.go#L74), [TestNRGSimple](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft_test.go#L39)

`replicas.failover`

- `replicas.failover`: CANDIDATE_ERROR

### Embedding and portability

[NewServer](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L756), [InProcessConn](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3699), [Run](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/service.go#L20)
