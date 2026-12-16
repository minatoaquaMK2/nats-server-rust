// SPDX-License-Identifier: Apache-2.0
//! Transient selection and pacing for historical replay. None of these
//! timers, reply inboxes, or selected-but-unsent positions are durable.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Replay {
    pub boundary: Option<u64>,
    previous: Option<u64>,
    pub selected: Option<Selection>,
}
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Selection {
    pub deadline: u64,
    pub seq: u64,
    pub attempt: u64,
    pub inbox: Option<String>,
    pub pending: usize,
    pub received_in_pull: bool,
}
impl Replay {
    pub fn start(enabled: bool, cursor: u64, boundary: u64) -> Self {
        Self {
            boundary: (enabled && cursor < boundary).then_some(boundary),
            ..Self::default()
        }
    }
    pub fn deadline(&self, record_at: u64, now: u64) -> Option<u64> {
        self.boundary?;
        let gap = record_at.saturating_sub(self.previous?);
        (gap > 1_000_000).then(|| now.saturating_add(gap))
    }
    pub fn delivered(&mut self, record_at: u64) {
        self.selected = None;
        if self.boundary.is_some() {
            self.previous = Some(record_at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::{Consumer, Pull, Stream};
    use serde_json::json;
    #[test]
    fn pacing_starts_from_a_delivered_record_and_uses_the_admission_clock() {
        let mut r = Replay::start(true, 0, 7);
        assert_eq!(r.deadline(700_000_000, 1_000_000_000), None);
        r.delivered(100_000_000);
        assert_eq!(r.deadline(120_000_000, 1_000_000_000), Some(1_020_000_000));
        assert_eq!(r.deadline(120_000_000, 1_200_000_000), Some(1_220_000_000));
        assert_eq!(r.deadline(101_000_000, 1_000_000_000), None);
        assert_eq!(r.deadline(99_000_000, 1_000_000_000), None);
        assert!(Replay::start(false, 1, 7).boundary.is_none());
        assert!(Replay::start(true, 7, 7).boundary.is_none());
    }

    #[test]
    fn selected_ordinary_pull_does_not_advance_or_expire_during_the_historical_gap() {
        let cfg = crate::config::stream(
            "EVENTS",
            &json!({"name":"EVENTS", "subjects":["events"], "storage":"memory"}),
        )
        .unwrap();
        let mut s = Stream::new(cfg, 1);
        s.append("events", &[], b"a", 10_000_000).unwrap();
        s.append("events", &[], b"b", 160_000_000).unwrap();
        let c = crate::config::consumer(
            "READER",
            &json!({"durable_name":"READER", "ack_policy":"explicit", "replay_policy":"original"}),
        )
        .unwrap();
        let mut c = Consumer::new(c, &s, 500_000_000);
        let first_at = 700_000_000;
        let deadline = first_at + 150_000_000;
        let req = Pull::parse(
            "ordinary.reply",
            br#"{"batch":2,"expires":45000000}"#,
            &c.config,
            first_at,
        )
        .unwrap();
        c.enqueue(req, first_at).unwrap();
        let out = c.pump("EVENTS", &s.messages, first_at);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].payload, b"a");
        assert_eq!(c.replay_wakeup(first_at), Some(deadline));
        assert_eq!(c.cursor, 1);
        assert_eq!(c.pending.len(), 1);
        assert!(!c.ready(&s.messages, deadline - 1));
        assert!(c.ready(&s.messages, deadline));
        let out = c.pump("EVENTS", &s.messages, deadline);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].payload, b"b");
        assert_eq!(c.cursor, 2);
        assert_eq!(c.pending.len(), 2);
        assert_eq!(c.stream_floor, 0);
        assert!(c.waiting.is_empty() && c.replay.boundary.is_none());
        assert!(!c.ready(&s.messages, deadline + 1));
    }

    #[test]
    fn cancelled_receiver_clears_the_selection_without_delivering_it() {
        let cfg = crate::config::stream(
            "EVENTS",
            &json!({"name":"EVENTS", "subjects":["events"], "storage":"memory"}),
        )
        .unwrap();
        let mut s = Stream::new(cfg, 1);
        s.append("events", &[], b"a", 10_000_000).unwrap();
        s.append("events", &[], b"b", 260_000_000).unwrap();
        let j =
            json!({"durable_name":"READER", "ack_policy":"explicit", "replay_policy":"original"});
        let mut c = Consumer::new(
            crate::config::consumer("READER", &j).unwrap(),
            &s,
            500_000_000,
        );
        let at = 700_000_000;
        let req = Pull::parse("old.inbox", br#"{"batch":2}"#, &c.config, at).unwrap();
        c.enqueue(req, at).unwrap();
        assert_eq!(c.pump("EVENTS", &s.messages, at).len(), 1);
        assert!(c.replay.selected.is_some());
        c.retain_waiting(&mut |_| false);
        assert!(c.replay.selected.is_none());
        assert_eq!(c.cursor, 1);
        assert!(!c.ready(&s.messages, 1_050_000_000));
        let at = 1_100_000_000;
        let req = Pull::parse("new.inbox", b"", &c.config, at).unwrap();
        c.enqueue(req, at).unwrap();
        assert!(c.pump("EVENTS", &s.messages, at).is_empty());
        assert_eq!(c.replay_wakeup(at), Some(1_350_000_000));
        let out = c.pump("EVENTS", &s.messages, 1_350_000_000);
        assert_eq!(out.len(), 1);
        assert_eq!(
            (out[0].subject.as_str(), out[0].payload.as_slice()),
            ("new.inbox", &b"b"[..])
        );
        assert_eq!(c.cursor, 2);
    }
}
