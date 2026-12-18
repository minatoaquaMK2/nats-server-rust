# Post-reset source recovery: standalone Consumer Pause

See [the verified recovered candidate](verification/consumer-pause-recovered/README.md) for fresh tests and source-bound receipts. This note records the first source-only package.

This is a new reconstruction on verified base df9a22ea957be8b1ce894bf74e6c4ad76015bc9f.
It is not source identity for the lost c5bb8ba branch or its old executable.
Do not use historical passing reports as evidence for this new candidate.

The small source delta covers standalone consumer-create pause, explicit
PAUSE/resume, live info, separation of status/heartbeats from data,
account-local advisory routing, removed pull inboxes and stored deadlines.
The absolute deadline is serialized with existing consumer configuration.
The one-shot advisory and open pull state stay transient; the native file
and bounded public snapshot restore paths rehydrate the pause timer after
validation. No change to replication or Go raw-store admission.

First recovery checkpoint: reviewable implementation and narrow regression
fixtures. At the time this initial package was cut, only the Git patch,
Python fixture syntax (if included), archive integrity and source presence
had been checked. A rebuilt candidate and fresh test evidence, if later
available, will be issued separately. There is no accepted formal claim.

For the current checkout, use the [server build prerequisites](README.md#try-it-locally) in a disposable environment.
```sh
cargo test --locked -p nats-rust-jetstream
cargo build --locked
```
