# Selected monitoring response shapes

Candidate SHA-256: `cbe492250587f4663b2845c435ecdce8db34d2d99b4047c409b9cb161d9d2a2d`.
Independent process pairs per path: 2. Identical field shapes do not prove identical counters, filtering, or runtime semantics. See [reproduction and limits](MONITOR_SHAPE.md).

| Path | Result | Missing paths | Extra paths | Changed types |
|---|---|---:|---:|---:|
| [`/varz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3965) | DIFFERENT | 53 | 29 | 1 |
| [`/connz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3967) | DIFFERENT | 1 | 2 | 0 |
| [`/routez`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3969) | MATCH | 0 | 0 | 0 |
| [`/gatewayz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3971) | MATCH | 0 | 0 | 0 |
| [`/leafz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3973) | MATCH | 0 | 0 | 0 |
| [`/subsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3975) | DIFFERENT | 8 | 0 | 0 |
| [`/subscriptionsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3977) | DIFFERENT | 8 | 0 | 0 |
| [`/accountz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3981) | DIFFERENT | 27 | 3 | 0 |
| [`/accstatz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3983) | DIFFERENT | 21 | 1 | 0 |
| [`/jsz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3985) | DIFFERENT | 52 | 7 | 0 |
| [`/healthz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3987) | MATCH | 0 | 0 | 0 |
| [`/ipqueuesz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3989) | CANDIDATE_ERROR | n/a | n/a | n/a |
| [`/raftz`](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L3991) | CANDIDATE_ERROR | n/a | n/a | n/a |

### /varz

- Missing: `/cluster`, `/cpu`, `/disk_io_wait_stats`, `/disk_io_wait_stats/max_wait_time`, `/disk_io_wait_stats/wait_time`, `/disk_io_wait_stats/waiters`, `/disk_io_wait_stats/waits`, `/feature_flags`, `/feature_flags/js_ack_fc_v2`, `/feature_flags/js_api_reply_v2`, `/feature_flags/js_raft_delete_range`, `/feature_flags/js_snapshot_sources`, `/gateway`, `/git_commit`, `/gomaxprocs`, `/http_base_path`, `/http_req_stats`, `/http_req_stats/~1varz`, `/in_client_bytes`, `/in_client_msgs`, `/jetstream/config`, `/jetstream/config/max_memory`, `/jetstream/config/max_storage`, `/jetstream/config/store_dir`, `/jetstream/config/strict`, `/jetstream/config/sync_interval`, `/jetstream/limits`, `/jetstream/limits/default_max_consumers`, `/jetstream/stats/ha_assets`, `/key_algorithms`, `/key_algorithms/*`, `/leaf`, `/leafnodes`, `/max_connect_line`, `/mem`, `/mqtt`, `/out_client_bytes`, `/out_client_msgs`, `/slow_consumer_stats`, `/slow_consumer_stats/clients`, `/slow_consumer_stats/gateways`, `/slow_consumer_stats/leafs`, `/slow_consumer_stats/routes`, `/stale_connection_stats`, `/stale_connection_stats/clients`, `/stale_connection_stats/gateways`, `/stale_connection_stats/leafs`, `/stale_connection_stats/routes`, `/stale_connections`, `/stalled_clients`, `/system_account`, `/tls_timeout`, `/websocket`
- Extra: `/api_lvl`, `/auth_required`, `/headers`, `/jetstream/stats/account_details`, `/jetstream/stats/account_details/*`, `/jetstream/stats/account_details/*/accounts`, `/jetstream/stats/account_details/*/api`, `/jetstream/stats/account_details/*/api/errors`, `/jetstream/stats/account_details/*/api/level`, `/jetstream/stats/account_details/*/api/total`, `/jetstream/stats/account_details/*/bytes`, `/jetstream/stats/account_details/*/consumers`, `/jetstream/stats/account_details/*/ha_assets`, `/jetstream/stats/account_details/*/memory`, `/jetstream/stats/account_details/*/messages`, `/jetstream/stats/account_details/*/name`, `/jetstream/stats/account_details/*/reserved_memory`, `/jetstream/stats/account_details/*/reserved_storage`, `/jetstream/stats/account_details/*/storage`, `/jetstream/stats/account_details/*/streams`, `/jetstream/stats/account_details/*/total`, `/jetstream/stats/bytes`, `/jetstream/stats/consumers`, `/jetstream/stats/disabled`, `/jetstream/stats/messages`, `/jetstream/stats/now`, `/jetstream/stats/server_id`, `/jetstream/stats/server_name`, `/jetstream/stats/streams`
- `/config_digest`: string → null

### /connz

- Missing: `/connections/*/rtt`
- Extra: `/connections/*/account`, `/connections/*/subscriptions_list_detail/*/account`

### /subsz

- Missing: `/avg_fanout`, `/cache_hit_rate`, `/max_fanout`, `/num_cache`, `/num_inserts`, `/num_matches`, `/num_removes`, `/subscriptions_list/*/account_tag`

### /subscriptionsz

- Missing: `/avg_fanout`, `/cache_hit_rate`, `/max_fanout`, `/num_cache`, `/num_inserts`, `/num_matches`, `/num_removes`, `/subscriptions_list/*/account_tag`

### /accountz

- Missing: `/account_detail/client_connections`, `/account_detail/complete`, `/account_detail/expired`, `/account_detail/imports`, `/account_detail/imports/*`, `/account_detail/imports/*/account`, `/account_detail/imports/*/invalid`, `/account_detail/imports/*/local_subject`, `/account_detail/imports/*/share`, `/account_detail/imports/*/subject`, `/account_detail/imports/*/to`, `/account_detail/imports/*/tracking`, `/account_detail/imports/*/type`, `/account_detail/jetstream_enabled`, `/account_detail/leafnode_connections`, `/account_detail/name_tag`, `/account_detail/sublist_stats`, `/account_detail/sublist_stats/avg_fanout`, `/account_detail/sublist_stats/cache_hit_rate`, `/account_detail/sublist_stats/max_fanout`, `/account_detail/sublist_stats/num_cache`, `/account_detail/sublist_stats/num_inserts`, `/account_detail/sublist_stats/num_matches`, `/account_detail/sublist_stats/num_removes`, `/account_detail/sublist_stats/num_subscriptions`, `/account_detail/subscriptions`, `/account_detail/update_time`
- Extra: `/account_detail/clients`, `/account_detail/clients/*`, `/account_detail/jetstream`

### /accstatz

- Missing: `/account_statz/*/leafnodes`, `/account_statz/*/name`, `/account_statz/*/num_subscriptions`, `/account_statz/*/received/gateways`, `/account_statz/*/received/gateways/bytes`, `/account_statz/*/received/gateways/msgs`, `/account_statz/*/received/leafs`, `/account_statz/*/received/leafs/bytes`, `/account_statz/*/received/leafs/msgs`, `/account_statz/*/received/routes`, `/account_statz/*/received/routes/bytes`, `/account_statz/*/received/routes/msgs`, `/account_statz/*/sent/gateways`, `/account_statz/*/sent/gateways/bytes`, `/account_statz/*/sent/gateways/msgs`, `/account_statz/*/sent/leafs`, `/account_statz/*/sent/leafs/bytes`, `/account_statz/*/sent/leafs/msgs`, `/account_statz/*/sent/routes`, `/account_statz/*/sent/routes/bytes`, `/account_statz/*/sent/routes/msgs`
- Extra: `/account_statz/*/subscriptions`

### /jsz

- Missing: `/account_details/*/id`, `/account_details/*/stream_detail/*/cluster`, `/account_details/*/stream_detail/*/cluster/leader`, `/account_details/*/stream_detail/*/config`, `/account_details/*/stream_detail/*/config/allow_direct`, `/account_details/*/stream_detail/*/config/allow_msg_ttl`, `/account_details/*/stream_detail/*/config/allow_rollup_hdrs`, `/account_details/*/stream_detail/*/config/compression`, `/account_details/*/stream_detail/*/config/consumer_limits`, `/account_details/*/stream_detail/*/config/deny_delete`, `/account_details/*/stream_detail/*/config/deny_purge`, `/account_details/*/stream_detail/*/config/discard`, `/account_details/*/stream_detail/*/config/duplicate_window`, `/account_details/*/stream_detail/*/config/max_age`, `/account_details/*/stream_detail/*/config/max_bytes`, `/account_details/*/stream_detail/*/config/max_consumers`, `/account_details/*/stream_detail/*/config/max_msg_size`, `/account_details/*/stream_detail/*/config/max_msgs`, `/account_details/*/stream_detail/*/config/max_msgs_per_subject`, `/account_details/*/stream_detail/*/config/metadata`, `/account_details/*/stream_detail/*/config/metadata/_nats.req.level`, `/account_details/*/stream_detail/*/config/mirror_direct`, `/account_details/*/stream_detail/*/config/name`, `/account_details/*/stream_detail/*/config/num_replicas`, `/account_details/*/stream_detail/*/config/retention`, `/account_details/*/stream_detail/*/config/sealed`, `/account_details/*/stream_detail/*/config/storage`, `/account_details/*/stream_detail/*/config/subjects`, `/account_details/*/stream_detail/*/config/subjects/*`, `/account_details/*/stream_detail/*/consumer_detail/*/config`, `/account_details/*/stream_detail/*/consumer_detail/*/config/ack_policy`, `/account_details/*/stream_detail/*/consumer_detail/*/config/ack_wait`, `/account_details/*/stream_detail/*/consumer_detail/*/config/deliver_policy`, `/account_details/*/stream_detail/*/consumer_detail/*/config/durable_name`, `/account_details/*/stream_detail/*/consumer_detail/*/config/max_ack_pending`, `/account_details/*/stream_detail/*/consumer_detail/*/config/max_deliver`, `/account_details/*/stream_detail/*/consumer_detail/*/config/max_waiting`, `/account_details/*/stream_detail/*/consumer_detail/*/config/metadata`, `/account_details/*/stream_detail/*/consumer_detail/*/config/metadata/_nats.req.level`, `/account_details/*/stream_detail/*/consumer_detail/*/config/name`, `/account_details/*/stream_detail/*/consumer_detail/*/config/num_replicas`, `/account_details/*/stream_detail/*/consumer_detail/*/config/replay_policy`, `/config`, `/config/max_memory`, `/config/max_storage`, `/config/store_dir`, `/config/strict`, `/config/sync_interval`, `/ha_assets`, `/limits`, `/limits/default_max_consumers`, `/total`
- Extra: `/account_details/*/bytes`, `/account_details/*/consumers`, `/account_details/*/messages`, `/account_details/*/streams`, `/account_details/*/total`, `/disabled`, `/server_name`

### /ipqueuesz

`AssertionError: /ipqueuesz status: got 404, expected 200`

### /raftz

`AssertionError: specific no-Raft response: got False, expected True`
