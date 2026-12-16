# Validation and alias effects

Candidate SHA-256: `cbe492250587f4663b2845c435ecdce8db34d2d99b4047c409b9cb161d9d2a2d`

These are individual fixture results, **not** full feature or production readiness scores. They are not part of the fixed 137 checks. See [scope and reproduction](OPTION_SURFACE.md).

- CLI: Match: 65.
- Top-level config: Match: 68; Mixed listener unsupported: 1; Rejected field: 32.
- Live alias checks: Match: 13.

## CLI invocations

| Name | Check | Outcome | Source |
|---|---|---|---|
| `-h` | banner | Match | [6503](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6503) |
| `--help` | banner | Match | [6504](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6504) |
| `--port` | config-validation | Match | [6505](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6505) |
| `-p` | config-validation | Match | [6506](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6506) |
| `-n` | config-validation | Match | [6507](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6507) |
| `--name` | config-validation | Match | [6508](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6508) |
| `--server_name` | config-validation | Match | [6509](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6509) |
| `--addr` | config-validation | Match | [6510](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6510) |
| `-a` | config-validation | Match | [6511](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6511) |
| `--net` | config-validation | Match | [6512](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6512) |
| `--client_advertise` | config-validation | Match | [6513](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6513) |
| `-D` | config-validation | Match | [6514](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6514) |
| `--debug` | config-validation | Match | [6515](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6515) |
| `-V` | config-validation | Match | [6516](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6516) |
| `-VV` | config-validation | Match | [6517](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6517) |
| `--trace` | config-validation | Match | [6518](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6518) |
| `-DV` | config-validation | Match | [6519](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6519) |
| `-DVV` | config-validation | Match | [6520](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6520) |
| `-T` | config-validation | Match | [6521](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6521) |
| `--logtime` | config-validation | Match | [6522](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6522) |
| `--logtime_utc` | config-validation | Match | [6523](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6523) |
| `--user` | config-validation | Match | [6524](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6524) |
| `--pass` | config-validation | Match | [6525](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6525) |
| `--auth` | config-validation | Match | [6526](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6526) |
| `-m` | config-validation | Match | [6527](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6527) |
| `--http_port` | config-validation | Match | [6528](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6528) |
| `-ms` | config-validation | Match | [6529](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6529) |
| `--https_port` | config-validation | Match | [6530](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6530) |
| `-c` | config-validation | Match | [6531](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6531) |
| `--config` | config-validation | Match | [6532](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6532) |
| `-t` | config-validation | Match | [6533](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6533) |
| `--test_reload` | config-validation | Match | [6534](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6534) |
| `-sl` | owned-child-reload | Match | [6535](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6535) |
| `--signal` | owned-child-reload | Match | [6536](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6536) |
| `-P` | config-validation | Match | [6537](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6537) |
| `--pid` | config-validation | Match | [6538](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6538) |
| `--ports_file_dir` | config-validation | Match | [6539](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6539) |
| `-l` | config-validation | Match | [6540](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6540) |
| `--log` | config-validation | Match | [6541](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6541) |
| `--log_size_limit` | config-validation | Match | [6542](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6542) |
| `-s` | config-validation | Match | [6543](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6543) |
| `--syslog` | config-validation | Match | [6544](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6544) |
| `-r` | config-validation | Match | [6545](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6545) |
| `--remote_syslog` | config-validation | Match | [6546](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6546) |
| `--version` | banner | Match | [6547](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6547) |
| `-v` | banner | Match | [6548](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6548) |
| `--profile` | config-validation | Match | [6549](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6549) |
| `--routes` | config-validation | Match | [6550](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6550) |
| `--cluster` | config-validation | Match | [6551](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6551) |
| `--cluster_listen` | config-validation | Match | [6552](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6552) |
| `--cluster_advertise` | config-validation | Match | [6553](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6553) |
| `--no_advertise` | config-validation | Match | [6554](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6554) |
| `--connect_retries` | config-validation | Match | [6555](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6555) |
| `--cluster_name` | config-validation | Match | [6556](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6556) |
| `--help_tls` | banner | Match | [6557](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6557) |
| `--tls` | config-validation | Match | [6558](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6558) |
| `--tlsverify` | config-validation | Match | [6559](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6559) |
| `--tlscert` | config-validation | Match | [6571](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6571) |
| `--tlskey` | config-validation | Match | [6572](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6572) |
| `--tlscacert` | config-validation | Match | [6573](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6573) |
| `--max_traced_msg_len` | config-validation | Match | [6574](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6574) |
| `-js` | config-validation | Match | [6575](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6575) |
| `--jetstream` | config-validation | Match | [6576](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6576) |
| `-sd` | config-validation | Match | [6577](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6577) |
| `--store_dir` | config-validation | Match | [6578](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6578) |

## Configuration names

One row per top-level name. A neutral example is a name-recognition test, not an active operator, resolver, logging or security-policy test. An empty live-effect cell means that only validation, not the runtime effect, was measured here.

| Name | Group | Example | Validation | Live effect | Source |
|---|---|---|---|---|---|
| `listen` | listen | Configured | Match |  | [1198](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1198) |
| `client_advertise` | client_advertise | Configured | Match |  | [1206](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1206) |
| `port` | port | Configured | Match |  | [1208](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1208) |
| `server_name` | server_name | Configured | Match |  | [1210](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1210) |
| `host` | host | Configured | Match |  | [1218](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1218) |
| `net` | host | Configured | Match |  | [1218](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1218) |
| `debug` | debug | Configured | Match |  | [1220](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1220) |
| `trace` | trace | Configured | Match |  | [1223](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1223) |
| `trace_verbose` | trace_verbose | Configured | Match |  | [1226](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1226) |
| `trace_headers` | trace_headers | Configured | Match |  | [1231](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1231) |
| `logtime` | logtime | Neutral | Match |  | [1236](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1236) |
| `logtime_utc` | logtime_utc | Configured | Match |  | [1239](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1239) |
| `mappings` | mappings | Configured | Match | Match | [1242](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1242) |
| `maps` | mappings | Configured | Match | Match | [1242](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1242) |
| `disable_sublist_cache` | disable_sublist_cache | Configured | Rejected field |  | [1250](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1250) |
| `no_sublist_cache` | disable_sublist_cache | Configured | Rejected field |  | [1250](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1250) |
| `accounts` | accounts | Configured | Match |  | [1252](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1252) |
| `default_sentinel` | default_sentinel | Neutral | Rejected field |  | [1258](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1258) |
| `authorization` | authorization | Configured | Match |  | [1260](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1260) |
| `http` | http | Configured | Match |  | [1325](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1325) |
| `https` | https | Configured | Match |  | [1334](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1334) |
| `http_port` | http_port | Configured | Match | Match | [1343](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1343) |
| `monitor_port` | http_port | Configured | Match | Match | [1343](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1343) |
| `https_port` | https_port | Configured | Match |  | [1345](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1345) |
| `http_base_path` | http_base_path | Configured | Match |  | [1347](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1347) |
| `cluster` | cluster | Configured | Match |  | [1349](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1349) |
| `gateway` | gateway | Configured | Match |  | [1355](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1355) |
| `leaf` | leaf | Configured | Match |  | [1360](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1360) |
| `leafnodes` | leaf | Configured | Match |  | [1360](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1360) |
| `store_dir` | store_dir | Configured | Match | Match | [1366](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1366) |
| `storedir` | store_dir | Configured | Match | Match | [1366](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1366) |
| `jetstream` | jetstream | Configured | Match |  | [1373](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1373) |
| `logfile` | logfile | Configured | Match |  | [1379](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1379) |
| `log_file` | logfile | Configured | Match |  | [1379](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1379) |
| `logfile_size_limit` | logfile_size_limit | Configured | Match |  | [1381](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1381) |
| `log_size_limit` | logfile_size_limit | Configured | Match |  | [1381](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1381) |
| `logfile_max_num` | logfile_max_num | Configured | Match |  | [1383](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1383) |
| `log_max_num` | logfile_max_num | Configured | Match |  | [1383](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1383) |
| `syslog` | syslog | Neutral | Match |  | [1385](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1385) |
| `remote_syslog` | remote_syslog | Configured | Match |  | [1388](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1388) |
| `pidfile` | pidfile | Configured | Match | Match | [1390](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1390) |
| `pid_file` | pidfile | Configured | Match | Match | [1390](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1390) |
| `ports_file_dir` | ports_file_dir | Configured | Match |  | [1392](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1392) |
| `prof_port` | prof_port | Configured | Match |  | [1394](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1394) |
| `prof_block_rate` | prof_block_rate | Configured | Rejected field |  | [1396](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1396) |
| `max_control_line` | max_control_line | Configured | Match |  | [1398](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1398) |
| `max_connect_line` | max_connect_line | Configured | Rejected field |  | [1405](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1405) |
| `allowed_algorithms` | allowed_algorithms | Configured | Rejected field |  | [1417](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1417) |
| `max_payload` | max_payload | Configured | Match |  | [1432](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1432) |
| `max_pending` | max_pending | Configured | Match |  | [1439](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1439) |
| `proxy_protocol` | proxy_protocol | Configured | Rejected field |  | [1441](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1441) |
| `max_connections` | max_connections | Configured | Match |  | [1443](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1443) |
| `max_conn` | max_connections | Configured | Match |  | [1443](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1443) |
| `max_traced_msg_len` | max_traced_msg_len | Configured | Match |  | [1447](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1447) |
| `max_subscriptions` | max_subscriptions | Configured | Match |  | [1449](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1449) |
| `max_subs` | max_subscriptions | Configured | Match |  | [1449](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1449) |
| `max_sub_tokens` | max_sub_tokens | Configured | Match |  | [1451](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1451) |
| `max_subscription_tokens` | max_sub_tokens | Configured | Match |  | [1451](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1451) |
| `ping_interval` | ping_interval | Configured | Match |  | [1463](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1463) |
| `ping_max` | ping_max | Configured | Match |  | [1465](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1465) |
| `tls` | tls | Configured | Match |  | [1467](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1467) |
| `ocsp` | ocsp | Neutral | Rejected field |  | [1488](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1488) |
| `allow_non_tls` | allow_non_tls | Configured | Mixed listener unsupported |  | [1555](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1555) |
| `write_deadline` | write_deadline | Configured | Match |  | [1557](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1557) |
| `write_timeout` | write_timeout | Configured | Rejected field |  | [1559](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1559) |
| `lame_duck_duration` | lame_duck_duration | Configured | Match |  | [1561](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1561) |
| `lame_duck_grace_period` | lame_duck_grace_period | Configured | Match |  | [1574](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1574) |
| `operator` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `operators` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `roots` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `root` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `root_operators` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `root_operator` | operator | Neutral | Rejected field |  | [1587](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1587) |
| `resolver` | resolver | Configured | Rejected field |  | [1650](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1650) |
| `account_resolver` | resolver | Configured | Rejected field |  | [1650](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1650) |
| `accounts_resolver` | resolver | Configured | Rejected field |  | [1650](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1650) |
| `resolver_tls` | resolver_tls | Configured | Rejected field |  | [1787](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1787) |
| `resolver_preload` | resolver_preload | Neutral | Rejected field |  | [1803](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1803) |
| `resolver_pinned_accounts` | resolver_pinned_accounts | Neutral | Rejected field |  | [1833](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1833) |
| `no_auth_user` | no_auth_user | Configured | Match |  | [1860](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1860) |
| `system_account` | system_account | Configured | Match | Match | [1862](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1862) |
| `system` | system_account | Configured | Match | Match | [1862](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1862) |
| `no_system_account` | no_system_account | Configured | Match | Match | [1866](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1866) |
| `no_system` | no_system_account | Configured | Match | Match | [1866](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1866) |
| `no_sys_acc` | no_system_account | Configured | Match | Match | [1866](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1866) |
| `no_header_support` | no_header_support | Configured | Match |  | [1868](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1868) |
| `trusted` | trusted | Neutral | Rejected field |  | [1870](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1870) |
| `trusted_keys` | trusted | Neutral | Rejected field |  | [1870](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1870) |
| `connect_error_reports` | connect_error_reports | Configured | Rejected field |  | [1900](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1900) |
| `reconnect_error_reports` | reconnect_error_reports | Configured | Rejected field |  | [1902](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1902) |
| `websocket` | websocket | Configured | Match |  | [1904](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1904) |
| `ws` | websocket | Configured | Match |  | [1904](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1904) |
| `mqtt` | mqtt | Configured | Match |  | [1909](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1909) |
| `server_tags` | server_tags | Configured | Rejected field |  | [1914](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1914) |
| `server_metadata` | server_metadata | Configured | Rejected field |  | [1942](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1942) |
| `feature_flags` | feature_flags | Configured | Rejected field |  | [1960](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1960) |
| `default_js_domain` | default_js_domain | Neutral | Rejected field |  | [1983](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1983) |
| `ocsp_cache` | ocsp_cache | Neutral | Rejected field |  | [1995](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1995) |
| `no_fast_producer_stall` | no_fast_producer_stall | Configured | Rejected field |  | [2023](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L2023) |
| `max_closed_clients` | max_closed_clients | Configured | Match |  | [2025](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L2025) |
| `proxies` | proxies | Neutral | Rejected field |  | [2027](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L2027) |
