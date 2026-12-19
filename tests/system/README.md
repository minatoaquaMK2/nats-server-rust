# System account read points

Use a fresh output directory for each broker and nats-py 2.17.0. The
official Go v2.15.4 binary is a test oracle. Each run is local to
loopback and uses only synthetic accounts and temporary directories.

```sh
cargo test --locked --offline -p nats-server-rust --lib -- statsz_tests
out=$(mktemp -d)
python3 -B tests/system/statsz.py "$GO_NATS" "$out/go"
python3 -B tests/system/statsz.py "$CANDIDATE" "$out/rust"
cmp "$out/go/stock.json" "$out/rust/stock.json"
cmp "$out/go/results.json" "$out/rust/results.json"
```

First the driver calls the unmodified `system.ping_statsz` case, including
its short-lived TCP readiness connection and CONNZ barrier. A failure ends
that run. The driver then starts two new brokers for controlled observations.
Each step records all connection IDs and one STATSZ reply. The driver
checks current connections, distinct active accounts, active servers and
the cumulative registration count, then reads all CONNZ rows again.
Account events identify each authenticated application client. Only a
CONNZ check that synchronizes an explicit close may poll.

A successful CONNZ response fixes the view at that read. Another socket
can register before the next STATSZ, including one still waiting for
CONNECT. The direct Rust tests exercise both read orders and the change
from the default account at login. A historical count alone cannot
identify the extra connection or establish the order of those two reads.
