# Selected monitoring response shapes

Candidate SHA-256: `e4a9d7def86e303b5eca57f1435bd3d3a8dfd2837e8bfc0e96f462b0602f687d`.
Independent process pairs per path: 2. Identical field shapes do not prove identical counters, filtering, or runtime semantics. See [reproduction and limits](MONITOR_SHAPE.md).

| Path | Result | Missing paths | Extra paths | Changed types |
|---|---|---:|---:|---:|
| [`/varz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3965) | DIFFERENT | 20 | 1 | 0 |
| [`/connz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3967) | MATCH | 0 | 0 | 0 |
| [`/routez`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3969) | MATCH | 0 | 0 | 0 |
| [`/gatewayz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3971) | MATCH | 0 | 0 | 0 |
| [`/leafz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3973) | MATCH | 0 | 0 | 0 |
| [`/subsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3975) | MATCH | 0 | 0 | 0 |
| [`/subscriptionsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3977) | MATCH | 0 | 0 | 0 |
| [`/accountz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3981) | MATCH | 0 | 0 | 0 |
| [`/accstatz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3983) | MATCH | 0 | 0 | 0 |
| [`/jsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3985) | DIFFERENT | 1 | 1 | 0 |
| [`/healthz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3987) | MATCH | 0 | 0 | 0 |
| [`/ipqueuesz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3989) | MATCH | 0 | 0 | 0 |
| [`/raftz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3991) | MATCH | 0 | 0 | 0 |

### /varz

- Missing: `/disk_io_wait_stats`, `/disk_io_wait_stats/max_wait_time`, `/disk_io_wait_stats/wait_time`, `/disk_io_wait_stats/waiters`, `/disk_io_wait_stats/waits`, `/feature_flags`, `/feature_flags/js_ack_fc_v2`, `/feature_flags/js_api_reply_v2`, `/feature_flags/js_raft_delete_range`, `/feature_flags/js_snapshot_sources`, `/git_commit`, `/gomaxprocs`, `/jetstream/config/sync_interval`, `/slow_consumer_stats/gateways`, `/slow_consumer_stats/leafs`, `/slow_consumer_stats/routes`, `/stale_connection_stats/gateways`, `/stale_connection_stats/leafs`, `/stale_connection_stats/routes`, `/stalled_clients`
- Extra: `/jetstream/config/sync_always`

### /jsz

- Missing: `/config/sync_interval`
- Extra: `/config/sync_always`
