// SPDX-License-Identifier: Apache-2.0
// Compiled inside native::enrolled::tests in a temporary source copy.
// For each prefix, persist the whole log, commit only the prefix, then reopen.
// A reader's index counts alternating Pull and Ack applications, not SDK replies.
#[tokio::test]
async fn r3_durable_two_readers_replay_only_the_committed_pair() {
    use nats_rust_jetstream::replica::{ConsumerOp, Delivery, Replica};
    use openraft::StorageHelper;

    const READERS: [&str; 2] = ["WORK", "AUDIT"];
    const SUBJECT: &str = "orders.events";
    const COUNT: usize = 5;
    let consumer = |i: usize, op| Command::Consumer {
        stream: "ORDERS".into(),
        name: READERS[i].into(),
        op,
    };
    let profile = map();
    for work in 0..=2 * COUNT {
        for audit in 0..=2 * COUNT {
            let key = [work, audit];
            let dir = tempfile::tempdir().unwrap();
            let open = |fresh| durable::Store::open(dir.path(), 1, &profile.group, fresh).unwrap();
            let mut entries = vec![EntryOf::<Kind>::new_membership(id(0), voters(&[1, 2, 3]))];
            let mut application = Replica::catalog();
            let mut record = |cmd, apply: &mut Replica| {
                let index = entries.len() as u64;
                let response = apply.apply(index, &cmd).unwrap();
                entries.push(app(index, cmd));
                response
            };
            record(create("ORDERS", SUBJECT), &mut application);
            for (i, name) in READERS.iter().enumerate() {
                let config = json!({"durable_name":name,"filter_subject":SUBJECT,
                                    "num_replicas":3,"ack_policy":"explicit"});
                let created = record(
                    consumer(i, ConsumerOp::propose_create(config)),
                    &mut application,
                );
                assert_eq!(created["name"], *name);
            }
            for seq in 1..=COUNT {
                let published = record(
                    Command::Publish {
                        subject: SUBJECT.into(),
                        headers: vec![],
                        payload: format!("order-{seq}").into_bytes(),
                    },
                    &mut application,
                );
                assert_eq!(published["seq"], seq);
            }

            let mut replies = [None, None];
            let mut expected = vec![];
            for committed in [true, false] {
                for seq in 1..=COUNT {
                    for i in 0..2 {
                        for event in [2 * seq - 1, 2 * seq] {
                            if (event <= key[i]) != committed {
                                continue;
                            }
                            if event % 2 == 1 {
                                let value = record(consumer(i, ConsumerOp::Pull), &mut application);
                                let item: Delivery = serde_json::from_value(value).unwrap();
                                assert_eq!(item.subject, SUBJECT);
                                assert_eq!(item.data, format!("order-{seq}").as_bytes());
                                assert!(replies[i].replace(item.reply).is_none());
                            } else {
                                let token = replies[i].take().unwrap();
                                let reply = record(
                                    consumer(i, ConsumerOp::Ack { token }),
                                    &mut application,
                                );
                                assert_eq!(reply["acknowledged"], true);
                            }
                        }
                    }
                }
                if committed {
                    expected = application.checkpoint().unwrap();
                }
            }
            let through = (3 + COUNT + work + audit) as u64;
            let end = (3 + COUNT + 4 * COUNT) as u64;
            assert_eq!(entries.len() as u64, end + 1);
            let mut log = open(true);
            log.save_vote(&VoteOf::<Kind>::new_committed(1, 1))
                .await
                .unwrap();
            let (tx, rx) = Kind::oneshot();
            log.append(entries, IOFlushed::signal(tx)).await.unwrap();
            rx.await.unwrap().unwrap();
            log.save_committed(Some(id(through))).await.unwrap();
            drop(log);

            let mut recovered = open(false);
            let mut machine = crate::Machine::catalog();
            StorageHelper::<Kind, _, _>::new(&mut recovered, &mut machine)
                .with_id(1)
                .get_initial_state()
                .await
                .unwrap();
            assert_eq!(machine.applied_state().await.unwrap().0, Some(id(through)));
            assert_eq!(
                recovered.get_log_state().await.unwrap().last_log_id,
                Some(id(end))
            );
            let image = machine.0.lock().await.applied.replica.checkpoint().unwrap();
            assert!(image == expected, "wrong replay image at {key:?}");
            let report = machine.catalog_startup_evidence().await.unwrap();
            assert_eq!(report["voters"], json!([1, 2, 3]));
            let stream = &report["streams"]["ORDERS"];
            assert_eq!(stream["last_seq"], COUNT);
            let states = &stream["consumers"];
            assert_eq!(states.as_object().unwrap().len(), 2);
            for i in 0..2 {
                let state = &states[READERS[i]];
                let delivered = key[i].div_ceil(2);
                let acked = key[i] / 2;
                assert_eq!(state["delivered"], json!([delivered, delivered]));
                assert_eq!(state["ack_floor"], json!([acked, acked]));
                assert_eq!(state["num_ack_pending"], delivered - acked);
                assert_eq!(state["num_pending"], COUNT - delivered);
            }
            println!(
                "R3_PREFIX {}",
                json!({"key":key,"through":through,"last":end,"consumers":states})
            );
        }
    }
}
