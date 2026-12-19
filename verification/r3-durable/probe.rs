// SPDX-License-Identifier: Apache-2.0
//! Compile as a temporary example of the actual JetStream crate with replica-apply.
//! No server or wire protocol. Opaque delivery replies never leave this process.
use nats_rust_jetstream::replica::{Command, ConsumerOp, Delivery, Replica};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const STREAM: &str = "ORDERS";
const SUBJECT: &str = "orders.events";
const NAMES: [&str; 2] = ["WORK", "AUDIT"];
const N: usize = 5;
const NOW: u64 = 1_700_000_001_000_000_000;
type Position = [usize; 2];
type Row = [u64; 8];

#[derive(Clone)]
struct Pair {
    raft: Replica,
    replies: [Option<String>; 2],
    last: [u64; 2],
    stream_time: Value,
    created: [Value; 2],
}

fn consumer(index: usize, op: ConsumerOp) -> Command {
    Command::Consumer {
        stream: STREAM.into(),
        name: NAMES[index].into(),
        op,
    }
}

impl Pair {
    fn new() -> Self {
        let mut raft = Replica::catalog();
        let stream = raft.apply(NOW-100, &Command::Create {
            name: STREAM.into(),
            config: json!({"name":STREAM,"subjects":[SUBJECT],"storage":"file","num_replicas":3}),
        }).unwrap();
        let stream_time = stream["created"].clone();
        let created = std::array::from_fn(|i| {
            let cfg = json!({"durable_name":NAMES[i],"ack_policy":"explicit",
                             "num_replicas":3,"filter_subject":SUBJECT});
            let reply = raft
                .apply(
                    NOW - 90 + i as u64,
                    &consumer(i, ConsumerOp::propose_create(cfg)),
                )
                .unwrap();
            reply["created"].clone()
        });
        assert!(stream_time.is_string() && created.iter().all(Value::is_string));
        assert_ne!(created[0], created[1]);
        for seq in 1..=N {
            let result = raft
                .apply(
                    NOW - 80 + seq as u64,
                    &Command::Publish {
                        subject: SUBJECT.into(),
                        headers: vec![],
                        payload: format!("order-{seq}").into_bytes(),
                    },
                )
                .unwrap();
            assert_eq!(result["seq"], seq);
        }
        raft.apply(
            NOW,
            &Command::Info {
                name: STREAM.into(),
            },
        )
        .unwrap();
        Pair {
            raft,
            replies: [None, None],
            last: [0, 0],
            stream_time,
            created,
        }
    }

    fn observe(&self) -> [Row; 2] {
        let mut probe = self.raft.clone();
        let stream = probe
            .apply(
                NOW,
                &Command::Info {
                    name: STREAM.into(),
                },
            )
            .unwrap();
        assert_eq!(self.raft.catalog_info(STREAM, None, NOW).unwrap(), stream);
        assert_eq!(stream["state"]["messages"], N);
        assert_eq!(stream["state"]["consumer_count"], 2);
        let rows = std::array::from_fn(|i| {
            let info = probe.apply(NOW, &consumer(i, ConsumerOp::Info)).unwrap();
            assert_eq!(
                self.raft.catalog_info(STREAM, Some(NAMES[i]), NOW).unwrap(),
                info
            );
            let identity = stream["created"] == self.stream_time
                && info["created"] == self.created[i]
                && info["name"] == NAMES[i]
                && info["stream_name"] == STREAM
                && info["config"]["durable_name"] == NAMES[i]
                && info["config"]["ack_policy"] == "explicit"
                && info["config"]["num_replicas"] == 3;
            [
                info["delivered"]["consumer_seq"].as_u64().unwrap(),
                info["delivered"]["stream_seq"].as_u64().unwrap(),
                info["ack_floor"]["consumer_seq"].as_u64().unwrap(),
                info["ack_floor"]["stream_seq"].as_u64().unwrap(),
                info["num_pending"].as_u64().unwrap(),
                info["num_ack_pending"].as_u64().unwrap(),
                u64::from(identity),
                self.last[i],
            ]
        });
        assert_eq!(
            probe.checkpoint().unwrap(),
            self.raft.checkpoint().unwrap(),
            "INFO changed state"
        );
        rows
    }

    fn advance(&mut self, i: usize) {
        if let Some(token) = self.replies[i].take() {
            let ack = self
                .raft
                .apply(NOW, &consumer(i, ConsumerOp::Ack { token }))
                .unwrap();
            assert_eq!(ack["acknowledged"], true);
        } else {
            let result = self
                .raft
                .apply(NOW, &consumer(i, ConsumerOp::Pull))
                .unwrap();
            let item: Delivery = serde_json::from_value(result).unwrap();
            assert_eq!(item.subject, SUBJECT);
            assert!(!item.reply.is_empty());
            self.last[i] = (1..=N)
                .find(|n| item.data == format!("order-{n}").as_bytes())
                .expect("unknown message body") as u64;
            self.replies[i] = Some(item.reply);
        }
    }

    fn reopen(&self) -> Self {
        let image = self.raft.checkpoint().unwrap();
        let mut loaded = self.clone();
        loaded.raft = Replica::restore(&image).unwrap();
        loaded
    }

    fn identical(&self, other: &Self) -> bool {
        self.raft.checkpoint().unwrap() == other.raft.checkpoint().unwrap()
            && self.replies == other.replies
            && self.last == other.last
    }
}

// The key counts alternating Pull, Ack application events for each named reader.
// Both coordinates grow. Row-major traversal therefore visits every predecessor
// before its successors. A merge requires equal full images, not just equal INFO.
fn tables() -> Value {
    let mut seen = BTreeMap::<Position, Pair>::from([([0, 0], Pair::new())]);
    let (mut edges, mut joins) = (0, 0);
    let mut entries = vec![];
    for w in 0..=2 * N {
        for a in 0..=2 * N {
            let key = [w, a];
            let pair = seen[&key].clone();
            let recovered = pair.reopen();
            let same = pair.identical(&recovered);
            let current = pair.observe();
            let after = recovered.observe();
            entries.push(json!({"key":key,"current":current,"reopened":after,"same":same}));
            for i in 0..2 {
                if key[i] == 2 * N {
                    continue;
                }
                let mut target = key;
                target[i] += 1;
                let mut next = pair.clone();
                next.advance(i);
                edges += 1;
                if same {
                    let mut other = recovered.clone();
                    other.advance(i);
                    assert!(
                        other.identical(&next),
                        "reopen changed next transition {key:?} -> {target:?}"
                    );
                }
                if let Some(earlier) = seen.get(&target) {
                    assert!(
                        earlier.identical(&next),
                        "order-dependent state at {target:?}"
                    );
                    joins += 1;
                } else {
                    seen.insert(target, next);
                }
            }
        }
    }
    json!({"messages":N, "states":entries, "edges":edges, "joins":joins})
}

fn replay(actions: &[String]) {
    let mut s = Pair::new();
    let mut phase = "live";
    let mut wait = [false; 2];
    let mut step = [0usize; 2];
    let mut bytes = None;
    println!("{}", json!({"action":"Init","rows":s.observe()}));
    for name in actions {
        match name.as_str() {
            "Stop" => {
                assert_eq!(phase, "live");
                assert_eq!(wait, [false; 2]);
                assert_eq!(s.replies, [None, None]);
                bytes = Some(s.raft.checkpoint().unwrap());
                phase = "stopped";
            }
            "Reopen" => {
                assert_eq!(phase, "stopped");
                s.raft = Replica::restore(bytes.as_deref().unwrap()).unwrap();
                phase = "reopened";
            }
            "Bind" => {
                assert_eq!(phase, "reopened");
                phase = "resumed";
            }
            _ => {
                assert!(matches!(phase, "live" | "resumed"));
                let i = if name.ends_with("Work") { 0 } else { 1 };
                let verb = ["Pull", "Apply", "Confirm"][step[i] % 3];
                assert_eq!(name, &format!("{}{}", verb, ["Work", "Audit"][i]));
                match step[i] % 3 {
                    0 => {
                        assert!(s.replies[i].is_none() && !wait[i]);
                        s.advance(i);
                    }
                    1 => {
                        assert!(s.replies[i].is_some());
                        s.advance(i);
                        wait[i] = true;
                    }
                    _ => {
                        assert!(wait[i]);
                        wait[i] = false;
                    }
                }
                step[i] += 1;
            }
        }
        let rows = if phase == "stopped" {
            None
        } else {
            Some(s.observe())
        };
        let same_image =
            (phase == "reopened").then(|| s.raft.checkpoint().unwrap() == *bytes.as_ref().unwrap());
        println!(
            "{}",
            json!({"action":name,"phase":phase,"progress":step,
                              "rows":rows,"same_image":same_image})
        );
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("tables") => println!("{}", tables()),
        Some("replay") => replay(&args[1..]),
        _ => panic!("expected tables or replay followed by actions"),
    }
}
