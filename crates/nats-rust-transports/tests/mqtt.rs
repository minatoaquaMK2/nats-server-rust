use bytes::Bytes;
use nats_rust_transports::mqtt::{
    decision::{inbound_qos2_step, DELIVER_AND_COMP, REPEAT_COMP, REPEAT_REC, STAGE_AND_REC},
    patterns, subject, topic, Decoder, Flow, Packet, Publish, QoS,
};
use std::time::Duration;
use tokio::time::Instant;

#[test]
fn inbound_qos2_transition_is_exhaustive() {
    for (staged, rel, want) in [
        (false, false, STAGE_AND_REC),
        (true, false, REPEAT_REC),
        (true, true, DELIVER_AND_COMP),
        (false, true, REPEAT_COMP),
    ] {
        assert_eq!(inbound_qos2_step(staged, rel), want);
    }
}

#[test]
fn qos2_delivers_once_at_release_not_at_stage() {
    let mut f = Flow::new(2, 4096, Duration::from_secs(5));
    let mut publish = Publish::new("devices/x", QoS::ExactlyOnce, vec![4, 5, 6]);
    publish.pkid = 32;
    let ack = f.stage(publish.clone()).unwrap();
    assert_eq!(ack.as_ref(), &[0x50, 2, 0, 32]);
    publish.dup = true;
    assert_eq!(f.stage(publish.clone()).unwrap(), ack);
    assert!(f.release(31).is_none());
    assert_eq!(f.release(32).unwrap().payload.as_ref(), &[4, 5, 6]);
    assert!(f.release(32).is_none());
    publish.dup = false;
    publish.payload = Bytes::from_static(b"new");
    f.stage(publish).unwrap();
    assert_eq!(f.release(32).unwrap().payload.as_ref(), b"new");
}

#[test]
fn outgoing_retries_publish_then_pubrel_until_pubcomp() {
    let mut f = Flow::new(1, 4096, Duration::from_secs(1));
    let data = f
        .deliver("a".into(), Bytes::from_static(b"test"), 2, false)
        .unwrap();
    assert_eq!(data[0], 0x34);
    assert!(f.deliver("a".into(), Bytes::new(), 2, false).is_err());
    let resend = f.retry(Instant::now() + Duration::from_secs(2));
    assert_eq!(resend[0][0], 0x3c);
    assert_eq!(&resend[0][1..], &data[1..]);
    let release = f.received(0x50, 1).unwrap().unwrap();
    assert_eq!(release.as_ref(), &[0x62, 2, 0, 1]);
    assert_eq!(f.received(0x50, 1).unwrap().unwrap(), release);
    assert_eq!(
        f.retry(Instant::now() + Duration::from_secs(2)),
        vec![release]
    );
    assert!(f.received(0x70, 1).unwrap().is_none());
    assert!(f.next_retry().is_none());
    assert!(f.deliver("a".into(), Bytes::new(), 1, false).is_ok());
    assert!(f.received(0x40, 2).unwrap().is_none());
    assert!(f.next_retry().is_none());
}

#[test]
fn topic_conversion_preserves_empty_levels_dots_and_unicode() {
    for (name, expected) in [
        ("foo/bar", "foo.bar"),
        ("/foo/bar", "/.foo.bar"),
        ("foo//bar", "foo./.bar"),
        ("/", "/./"),
        ("foo/", "foo./"),
        ("a.b", "a//b"),
        ("现场/温度.1", "现场.温度//1"),
    ] {
        assert_eq!(subject(name, false).unwrap(), expected);
        assert_eq!(topic(expected).unwrap(), name);
    }
    assert_eq!(patterns("foo/+/#").unwrap(), vec!["foo.*.>", "foo.*"]);
    assert_eq!(patterns("#").unwrap(), vec![">"]);
    for invalid in ["a #", "a/#/b", "a/+b", "a/*", "a/>", "$MQTT/x", ""] {
        assert!(patterns(invalid).is_err());
    }
    assert!(subject("test/+", false).is_err());
    assert!(subject("test/#", false).is_err());
}

#[tokio::test]
async fn consecutive_packets_are_decoded_once() {
    let mut input = &b"\x10\x10\x00\x04MQTT\x04\x02\x00\x3c\x00\x04demo\xc0\x00\xe0\x00"[..];
    let mut decoder = Decoder::new(2048);
    let Packet::Connect(handshake) = decoder.next(&mut input).await.unwrap() else {
        panic!()
    };
    assert_eq!(handshake.client_id, "demo");
    assert_eq!(decoder.next(&mut input).await.unwrap(), Packet::PingReq);
    assert_eq!(decoder.next(&mut input).await.unwrap(), Packet::Disconnect);
}

#[tokio::test]
async fn partial_packet_survives_cancel_and_then_resumes() {
    use tokio::io::AsyncWriteExt;
    let (mut socket, mut writer) = tokio::io::duplex(64);
    let mut decoder = Decoder::new(128);
    writer.write_all(b"\x30\x06\x00\x01t").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), decoder.next(&mut socket))
            .await
            .is_err()
    );
    writer.write_all(b"xyz").await.unwrap();
    let Packet::Publish(p) = decoder.next(&mut socket).await.unwrap() else {
        panic!()
    };
    assert_eq!(p.topic, "t");
    assert_eq!(p.payload.as_ref(), b"xyz");
}
