// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::config::{flag, int, only};
use crate::go_snapshot::{GoConsumerState, GoPending, GoSequencePair};
use std::collections::{BTreeSet, VecDeque};

#[cfg(test)]
mod archive_tests;
#[cfg(test)]
mod inactivity_tests;
mod pull_limit;
#[cfg(feature = "replica-apply")]
pub(crate) mod replicated;
mod replay;
use replay::{Replay, Selection};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct Pending {
    first_delivery: u64,
    deliveries: u64,
    deadline: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Pull {
    pub reply: String,
    batch: u64,
    expires: u64,
    no_wait: bool,
    max_bytes: u64,
    heartbeat: u64,
    next_heartbeat: u64,
}
impl Pull {
    pub fn parse(reply: &str, payload: &[u8], config: &Value, now: u64) -> Answer<Self> {
        let req = if payload.is_empty() {
            json!({"batch":1})
        } else {
            serde_json::from_slice(payload).map_err(|_| bad("bad pull request"))?
        };
        let req = if req.is_number() {
            json!({"batch":req})
        } else {
            req
        };
        only(
            &req,
            &["batch", "expires", "no_wait", "max_bytes", "idle_heartbeat"],
        )?;
        let count = int(&req, "batch", 1)?;
        let age = int(&req, "expires", 0)?;
        let bytes = int(&req, "max_bytes", 0)?;
        let beat = int(&req, "idle_heartbeat", 0)?;
        if count <= 0 || age < 0 || bytes < 0 || beat < 0 || (beat > 0 && beat > age / 2) {
            return Err(bad("invalid pull request"));
        }
        pull_limit::enforce(config, count, age, bytes)?;
        Ok(Self {
            reply: reply.into(),
            batch: count as u64,
            expires: if age == 0 {
                u64::MAX
            } else {
                now.saturating_add(age as u64)
            },
            no_wait: flag(&req, "no_wait")?,
            max_bytes: bytes as u64,
            heartbeat: beat as u64,
            next_heartbeat: now.saturating_add(beat as u64),
        })
    }
    fn status(&self, status: &str) -> Message {
        Message::status(
            &self.reply,
            &format!(
                "{status}\r\nNats-Pending-Messages: {}\r\nNats-Pending-Bytes: {}",
                self.batch, self.max_bytes
            ),
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Consumer {
    pub config: Value,
    pub created: u64,
    cursor: u64,
    delivery: u64,
    floor: u64,
    stream_floor: u64,
    last_seen: u64,
    #[serde(skip)]
    pull_idle_jitter: u64,
    last_delivery: u64,
    last_ack: u64,
    skips: BTreeSet<u64>,
    pending: BTreeMap<u64, Pending>,
    #[serde(skip)]
    pub waiting: VecDeque<Pull>,
    #[serde(skip)]
    pub push_bound: bool,
    #[serde(skip)]
    pub flow: flow::Flow,
    #[serde(skip)]
    pub pause: pause::Clock,
    #[serde(skip)]
    replay: Replay,
}
fn pass(config: &Value, s: &str) -> bool {
    if let Some(f) = config["filter_subject"].as_str() {
        return subject::matches(f, s);
    }
    if let Some(filters) = config["filter_subjects"].as_array() {
        return filters
            .iter()
            .filter_map(Value::as_str)
            .any(|f| subject::matches(f, s));
    }
    true
}
impl Consumer {
    pub(crate) fn valid_for_snapshot(&self, last: u64, first: u64) -> bool {
        let floor_limit = if self.config["deliver_policy"] == "by_start_sequence" {
            self.config["opt_start_seq"]
                .as_u64()
                .unwrap_or(first)
                .saturating_sub(1)
                .max(last)
        } else {
            last
        };
        self.cursor <= floor_limit
            && self.floor <= self.delivery
            && self.delivery < u64::MAX
            && self.stream_floor <= self.cursor
            && self.pending.len() <= 65_536
            && self.pending.iter().all(|(&seq, p)| {
                seq > 0
                    && seq <= last
                    && p.first_delivery > 0
                    && p.first_delivery <= self.delivery
                    && p.deliveries > 0
                    && p.deliveries <= self.delivery
            })
            && self.skips.len() <= 65_536
            && self.skips.iter().all(|seq| *seq > 0 && *seq <= last)
    }
    fn go_retry_profile(config: &Value) -> bool {
        if !config["ack_wait"].as_u64().is_some_and(|n| n > 0) {
            return false;
        }
        if config["backoff"].is_null() {
            return config["max_deliver"] == -1;
        }
        let Some(steps) = config["backoff"].as_array().filter(|s| !s.is_empty()) else {
            return false;
        };
        // Keep zero intervals (including the dormant first timer) on the
        // native path. The portable BackOff profile has only active steps.
        steps[0] == config["ack_wait"]
            && steps.iter().all(|v| v.as_i64().is_some_and(|n| n > 0))
            && (config["max_deliver"] == -1
                || config["max_deliver"]
                    .as_u64()
                    .is_some_and(|cap| cap >= steps.len() as u64))
    }
    // Export only the overlapping file-backed explicit pull/DeliverAll
    // contract. Exclude push, filters, headers-only and advanced delivery
    // policies rather than silently changing their delivery/floor semantics.
    fn go_profile(config: &Value) -> bool {
        // An Original replay archive carries the durable position and record
        // times, not the previous replay timer or pull. Keep advanced combined
        // policies outside the portable profile until separately calibrated.
        let replay = config["replay_policy"] == "instant"
            || (config["replay_policy"] == "original"
                && config["backoff"].is_null()
                && config["pause_until"].is_null());
        config["durable_name"].is_string()
            && config["deliver_policy"] == "all"
            && config["ack_policy"] == "explicit"
            && replay
            && config["deliver_subject"].is_null()
            && config["filter_subject"].is_null()
            && config["filter_subjects"].is_null()
            && config["headers_only"].is_null()
            && config["inactive_threshold"].is_null()
            && config["mem_storage"].is_null()
            && Self::go_retry_profile(config)
    }
    pub(crate) fn go_state(&self, stream: &Stream) -> Option<GoConsumerState> {
        if !Self::go_profile(&self.config)
            || !self.valid_for_snapshot(stream.seq, stream.first())
            || !self.skips.is_empty()
            || self.pending.len() > crate::go_snapshot::MAX_GO_PENDING
        {
            return None;
        }
        let mut pending = BTreeMap::new();
        let mut redelivered = BTreeMap::new();
        for (&seq, value) in &self.pending {
            if !stream.messages.contains_key(&seq) {
                return None;
            }
            // NATSARC1 records the absolute last timer base (not the
            // deadline). Go indexes BackOff by redelivered count; Rust uses
            // total deliveries. Both describe the same in-flight attempt.
            let delay = backoff::delay(&self.config, value.deliveries)?;
            pending.insert(
                seq,
                GoPending {
                    sequence: value.first_delivery,
                    timestamp: i64::try_from(value.deadline.checked_sub(delay)?).ok()?,
                },
            );
            if value.deliveries > 1 {
                redelivered.insert(seq, value.deliveries - 1);
            }
        }
        Some(GoConsumerState {
            delivered: GoSequencePair {
                consumer: self.delivery,
                stream: self.cursor,
            },
            ack_floor: GoSequencePair {
                consumer: self.floor,
                stream: self.stream_floor,
            },
            pending,
            redelivered,
        })
    }
    pub(crate) fn from_go_state(
        config: Value,
        state: GoConsumerState,
        stream: &Stream,
        now: u64,
    ) -> Option<Self> {
        if !Self::go_profile(&config)
            || state.delivered.consumer == u64::MAX
            || state.delivered.stream > stream.seq
            || state.ack_floor.stream > state.delivered.stream
            || state.ack_floor.consumer > state.delivered.consumer
            || state.pending.len() > crate::go_snapshot::MAX_GO_PENDING
            || state.redelivered.len() > state.pending.len()
        {
            return None;
        }
        let mut c = Self::new(config, stream, now);
        c.delivery = state.delivered.consumer;
        c.cursor = state.delivered.stream;
        c.floor = state.ack_floor.consumer;
        c.stream_floor = state.ack_floor.stream;
        for (&seq, &count) in &state.redelivered {
            if count == 0 || count >= c.delivery || !state.pending.contains_key(&seq) {
                return None;
            }
        }
        let mut seen_delivery = BTreeSet::new();
        for (seq, p) in state.pending {
            if seq <= c.stream_floor
                || seq > c.cursor
                || !stream.messages.contains_key(&seq)
                || p.sequence <= c.floor
                || p.sequence > c.delivery
                || !seen_delivery.insert(p.sequence)
            {
                return None;
            }
            let ts = u64::try_from(p.timestamp).ok()?;
            let deliveries = state.redelivered.get(&seq).copied().unwrap_or(0) + 1;
            let deadline = ts.checked_add(backoff::delay(&c.config, deliveries)?)?;
            c.pending.insert(
                seq,
                Pending {
                    first_delivery: p.sequence,
                    deliveries,
                    deadline,
                },
            );
        }
        // Interpret the restored position against the archived high-water
        // mark, not the starting cursor computed for a brand-new consumer.
        c.reset_replay(stream.seq);
        c.valid_for_snapshot(stream.seq, stream.first())
            .then_some(c)
    }
    fn time_cursor(config: &Value, stream: &Stream) -> u64 {
        let Some(cutoff) = start_time::nanos(&config["opt_start_time"]) else {
            // The config decoder and durable image guard validate this
            // value. None cannot initialize an earlier history cursor.
            return stream.seq;
        };
        let first = stream
            .messages
            .iter()
            .find(|(_, record)| i128::from(record.time) >= cutoff)
            .map(|(&seq, _)| seq);
        let Some(next) = first else {
            // Go clamps future timestamps to the current stream end.
            // Later publications are not compared to the initial cutoff.
            return stream.seq;
        };
        let filters = config["filter_subject"].as_str().into_iter().chain(
            config["filter_subjects"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str),
        );
        let mut position = stream.seq;
        for filter in filters {
            let first_for_filter = stream
                .messages
                .iter()
                .find(|(_, msg)| subject::matches(filter, &msg.subject))
                .map(|(&seq, _)| seq);
            if let Some(seq) = first_for_filter.filter(|seq| next <= *seq) {
                position = position.min(seq);
            }
        }
        let next = if position < stream.seq {
            position
        } else {
            next
        };
        next.saturating_sub(1)
    }

    pub fn new(config: Value, stream: &Stream, now: u64) -> Self {
        let mut skips = BTreeSet::new();
        let start = stream.first().saturating_sub(1);
        let cursor = match config["deliver_policy"].as_str().unwrap() {
            "new" => stream.seq,
            "last" => stream
                .messages
                .iter()
                .rev()
                .find(|(_, m)| pass(&config, &m.subject))
                .map(|(k, _)| k - 1)
                .unwrap_or(stream.seq),
            // With at most one record per subject, there is no initial
            // last-per-subject snapshot to skip through.
            "last_per_subject" if stream.config["max_msgs_per_subject"] == 1 => start,
            "last_per_subject" => {
                let mut names = BTreeSet::new();
                // If no existing subject matches, Go starts at the last
                // stored sequence (or the stream's lower bound if empty).
                let mut selected = stream.seq;
                for (&seq, m) in stream.messages.iter().rev() {
                    if pass(&config, &m.subject) {
                        if names.insert(m.subject.as_str()) {
                            selected = seq;
                        } else {
                            skips.insert(seq);
                        }
                    }
                }
                // Both initial stream positions precede the first selected
                // record. Consumer delivery and ACK counts remain zero.
                let cursor = selected.saturating_sub(1).max(start);
                skips.retain(|seq| *seq > cursor);
                cursor
            }
            "by_start_time" => Self::time_cursor(&config, stream),
            "by_start_sequence" => config["opt_start_seq"]
                .as_u64()
                .unwrap()
                .saturating_sub(1)
                .max(start),
            _ => start,
        };
        Self {
            replay: Replay::start(config["replay_policy"] == "original", cursor, stream.seq),
            pause: pause::Clock::from_config(&config, now),
            pull_idle_jitter: Self::sample_pull_idle_jitter(&config),
            config,
            created: now,
            cursor,
            delivery: 0,
            floor: 0,
            stream_floor: cursor,
            last_seen: now,
            last_delivery: 0,
            last_ack: 0,
            skips,
            pending: BTreeMap::new(),
            waiting: VecDeque::new(),
            push_bound: false,
            flow: flow::Flow::default(),
        }
    }
    pub fn interested(&self, seq: u64, subject: &str) -> bool {
        self.pending.contains_key(&seq)
            || (seq > self.cursor && !self.skips.contains(&seq) && pass(&self.config, subject))
    }
    pub fn pending(&self, seq: u64) -> bool {
        self.pending.contains_key(&seq)
    }
    fn tally(&self, records: &BTreeMap<u64, Record>) -> usize {
        records
            .range((
                std::ops::Bound::Excluded(self.cursor),
                std::ops::Bound::Unbounded,
            ))
            .filter(|(k, r)| !self.skips.contains(k) && pass(&self.config, &r.subject))
            .count()
    }
    pub fn info(&self, stream: &str, records: &BTreeMap<u64, Record>, now: u64) -> Value {
        let mut x = json!({"stream_name":stream,"name":self.config["name"],"created":timestamp(self.created),"config":self.config,
          "delivered":{"consumer_seq":self.delivery,"stream_seq":self.cursor},
          "ack_floor":{"consumer_seq":self.floor,"stream_seq":self.stream_floor},
          "num_ack_pending":self.pending.len(),"num_redelivered":self.pending.values().filter(|p|p.deliveries>1).count(),
          "num_waiting":self.waiting.len(),"num_pending":self.tally(records),"ts":timestamp(now)});
        self.pause.annotate(&mut x, now);
        if self.push_bound {
            x["push_bound"] = json!(true);
        }
        if self.last_delivery > 0 {
            x["delivered"]["last_active"] = json!(timestamp(self.last_delivery));
        }
        if self.last_ack > 0 {
            x["ack_floor"]["last_active"] = json!(timestamp(self.last_ack));
        }
        x
    }
    fn sample_pull_idle_jitter(config: &Value) -> u64 {
        use rand::Rng;
        if config["deliver_subject"].is_null()
            && config["inactive_threshold"].as_u64().is_some_and(|t| t > 0)
        {
            rand::thread_rng().gen_range(100_u64..1000) * 1_000_000
        } else {
            0
        }
    }
    pub fn reset_pull_idle_jitter(&mut self) {
        self.pull_idle_jitter = Self::sample_pull_idle_jitter(&self.config);
    }
    pub fn expired(&self, now: u64) -> bool {
        let Some(threshold) = self.config["inactive_threshold"]
            .as_u64()
            .filter(|&t| t > 0)
        else {
            return false;
        };
        if self.push_bound || !self.waiting.is_empty() {
            return false;
        }
        let mut idle_since = self.last_seen;
        if self.config["deliver_subject"].is_null() {
            // A pull consumer without waiting demand can still be processing
            // its deliveries. Keep at least the ACK window plus idle grace.
            // A dormant BackOff timer is not an infinite processing claim.
            idle_since = self
                .pending
                .values()
                .map(|p| p.deadline)
                .filter(|&deadline| deadline != u64::MAX)
                .fold(idle_since, u64::max);
        }
        now.saturating_sub(idle_since) >= threshold.saturating_add(self.pull_idle_jitter)
    }
    fn note_pull_timeout(&mut self, expires: u64) {
        if self.config["inactive_threshold"]
            .as_u64()
            .is_some_and(|t| t > 0)
            && expires != u64::MAX
        {
            // Anchor on the request's deadline, not a late broker tick.
            self.last_seen = self.last_seen.max(expires);
        }
    }
    fn advance_floor(&mut self) {
        if let Some((seq, p)) = self.pending.first_key_value() {
            self.floor = self.floor.max(p.first_delivery.saturating_sub(1));
            self.stream_floor = self.stream_floor.max(seq.saturating_sub(1));
        } else {
            self.floor = self.delivery;
            self.stream_floor = self.cursor;
        }
    }
    pub fn clear_missing(&mut self, records: &BTreeMap<u64, Record>) {
        let n = self.pending.len();
        self.pending.retain(|k, _| records.contains_key(k));
        self.skips.retain(|k| records.contains_key(k));
        if n != self.pending.len() {
            self.advance_floor();
        }
    }
    /// A confirmation for a delivery already settled by another reader in
    /// this consumer is a no-op. Require an ordinary ACK and positions
    /// within this consumer's previously delivered range.
    pub(crate) fn confirms_settled_ack_all(&self, seq: u64, delivery: u64, payload: &[u8]) -> bool {
        self.config["ack_policy"] == "all"
            && matches!(payload, b"" | b"+ACK" | b"+OK")
            && seq > 0
            && delivery > 0
            && seq <= self.cursor
            && delivery <= self.delivery
            && (seq <= self.stream_floor || delivery <= self.floor)
            && !self.pending(seq)
    }

    pub fn ack(&mut self, seq: u64, payload: &[u8], now: u64) -> bool {
        let Some(p) = self.pending.get_mut(&seq) else {
            return false;
        };
        if payload == b"+WPI" {
            p.deadline = backoff::deadline(&self.config, p.deliveries, now);
        } else if let Some(extra) = payload.strip_prefix(b"-NAK") {
            let requested = serde_json::from_slice::<Value>(extra)
                .ok()
                .and_then(|v| v["delay"].as_u64());
            p.deadline = match requested {
                // Go translates a delayed NAK to a shifted timestamp,
                // using the first time step as the configured AckWait.
                Some(delay) if backoff::has_schedule(&self.config) => {
                    let first = self.config["ack_wait"].as_u64().unwrap_or_default();
                    let at = now.saturating_sub(first).saturating_add(delay);
                    backoff::deadline(&self.config, p.deliveries, at)
                }
                Some(delay) => now.saturating_add(delay),
                None => now,
            };
        } else if payload.is_empty()
            || matches!(payload, b"+ACK" | b"+OK")
            || payload.starts_with(b"+TERM")
            || payload.starts_with(b"+NXT")
        {
            if self.config["ack_policy"] == "all" {
                self.pending.retain(|k, _| *k > seq);
            } else {
                self.pending.remove(&seq);
            }
            self.advance_floor();
            self.last_ack = now;
        } else {
            return false;
        }
        self.last_seen = now;
        true
    }
    pub(crate) fn exhausted_backoff_due(&self, now: u64) -> bool {
        if let Some(cap) = self.config["max_deliver"].as_u64() {
            backoff::has_schedule(&self.config)
                && self
                    .pending
                    .values()
                    .any(|p| p.deliveries >= cap && p.deadline <= now)
        } else {
            false
        }
    }

    pub(crate) fn expire_exhausted_backoff(&mut self, now: u64) {
        if self.exhausted_backoff_due(now) {
            let cap = self.config["max_deliver"].as_u64().unwrap();
            self.pending
                .retain(|_, p| p.deliveries < cap || p.deadline > now);
            self.advance_floor();
        }
    }

    pub(crate) fn replace_config(&mut self, config: Value, now: u64) {
        if (self.config["backoff"] != config["backoff"]
            || self.config["ack_wait"] != config["ack_wait"])
            && (backoff::has_schedule(&self.config) || backoff::has_schedule(&config))
        {
            for p in self.pending.values_mut() {
                // An already due retry (including immediate NAK) remains
                // due. Rebase timers still pending from their original base.
                if p.deadline <= now {
                    continue;
                }
                let at = backoff::delay(&self.config, p.deliveries)
                    .map_or(now, |wait| p.deadline.saturating_sub(wait));
                p.deadline = backoff::deadline(&config, p.deliveries, at);
            }
        }
        if self.config["inactive_threshold"] != config["inactive_threshold"]
            || self.config["deliver_subject"].is_null() != config["deliver_subject"].is_null()
        {
            self.pull_idle_jitter = Self::sample_pull_idle_jitter(&config);
        }
        self.config = config;
    }

    pub fn enqueue(&mut self, pull: Pull, now: u64) -> Answer<()> {
        if self.waiting.len() >= self.config["max_waiting"].as_u64().unwrap_or(512) as usize {
            return Err(err(409, 0, "Exceeded MaxWaiting"));
        }
        self.last_seen = now;
        self.waiting.push_back(pull);
        Ok(())
    }
    fn next(&mut self, records: &BTreeMap<u64, Record>, now: u64) -> Option<(u64, u64)> {
        let max = self.config["max_deliver"].as_u64().unwrap_or(u64::MAX);
        while let Some((&s, p)) = self.pending.iter().find(|(_, p)| p.deadline <= now) {
            if p.deliveries < max {
                return Some((s, p.deliveries + 1));
            }
            self.pending.remove(&s);
            self.advance_floor();
        }
        if self.pending.len() as u64 >= self.config["max_ack_pending"].as_u64().unwrap_or(u64::MAX)
        {
            return None;
        }
        records
            .range((
                std::ops::Bound::Excluded(self.cursor),
                std::ops::Bound::Unbounded,
            ))
            .find(|(k, r)| !self.skips.contains(k) && pass(&self.config, &r.subject))
            .map(|(k, _)| (*k, 1))
    }
    pub fn reset_replay(&mut self, stream_last: u64) {
        self.replay = Replay::start(
            self.config["replay_policy"] == "original",
            self.cursor,
            stream_last,
        );
    }
    pub fn retain_waiting(&mut self, interested: &mut impl FnMut(&str) -> bool) {
        self.waiting.retain(|p| interested(&p.reply));
        if let Some(owner) = self
            .replay
            .selected
            .as_ref()
            .and_then(|m| m.inbox.as_deref())
        {
            if self.waiting.front().map(|r| r.reply.as_str()) != Some(owner) {
                self.replay.selected = None;
            }
        }
    }
    pub fn replay_wakeup(&self, now: u64) -> Option<u64> {
        (!self.pause.paused(now) && !self.flow.stalled())
            .then(|| self.replay.selected.as_ref().map(|s| s.deadline))
            .flatten()
    }
    pub fn set_bound(&mut self, bound: bool, now: u64) {
        if self.push_bound != bound {
            if !bound
                && self
                    .replay
                    .selected
                    .as_ref()
                    .is_some_and(|m| m.inbox.is_none())
            {
                self.replay.selected = None;
            }
            self.push_bound = bound;
            self.last_seen = now;
            self.flow = flow::Flow::default();
            self.flow.next_heartbeat =
                now.saturating_add(self.config["idle_heartbeat"].as_u64().unwrap_or(u64::MAX));
        }
    }
    pub fn ready(&self, records: &BTreeMap<u64, Record>, now: u64) -> bool {
        if let Some(m) = &self.replay.selected {
            return self
                .replay_wakeup(now)
                .is_some_and(|t| t <= now || !records.contains_key(&m.seq));
        }
        if self
            .waiting
            .iter()
            .any(|r| r.no_wait || r.expires <= now || (r.heartbeat > 0 && r.next_heartbeat <= now))
        {
            return true;
        }
        if !self.push_bound && self.waiting.is_empty() {
            return false;
        }
        if self.flow.next_heartbeat <= now {
            return true;
        }
        if !pause_gate::may_emit_data(self.pause.paused(now), self.flow.stalled()) {
            return false;
        }
        self.pending.values().any(|p| p.deadline <= now)
            || ((self.pending.len() as u64)
                < self.config["max_ack_pending"].as_u64().unwrap_or(u64::MAX)
                && records
                    .range((
                        std::ops::Bound::Excluded(self.cursor),
                        std::ops::Bound::Unbounded,
                    ))
                    .any(|(k, m)| !self.skips.contains(k) && pass(&self.config, &m.subject)))
    }
    pub fn pump(&mut self, name: &str, records: &BTreeMap<u64, Record>, now: u64) -> Vec<Message> {
        if self.replay.selected.as_ref().is_some_and(|m| {
            !records.contains_key(&m.seq) || (m.attempt > 1 && !self.pending.contains_key(&m.seq))
        }) {
            self.replay.selected = None;
        }
        let mut selected = self.replay.selected.take();
        // Push and pull share the same delivery and ack bookkeeping. Push
        // credits are bounded per call and only granted while there is interest.
        if self.push_bound {
            if let Some(dest) = self.config["deliver_subject"].as_str() {
                self.waiting.push_back(Pull {
                    reply: dest.into(),
                    batch: 256,
                    expires: u64::MAX,
                    no_wait: false,
                    max_bytes: 0,
                    heartbeat: 0,
                    next_heartbeat: 0,
                });
            }
        }
        let mut out = Vec::new();
        // Compute filtered backlog once per pump, not once per delivered
        // message. Retransmissions do not advance the stream cursor.
        let paused = self.pause.paused(now);
        let mut backlog = if paused { 0 } else { self.tally(records) };
        for _ in 0..self.waiting.len() {
            let mut req = self.waiting.pop_front().unwrap();
            let initial = selected.take();
            if req.expires <= now && initial.is_none() {
                self.note_pull_timeout(req.expires);
                out.push(req.status("408 Request Timeout"));
                continue;
            }
            let mut prior = initial;
            let mut sent = usize::from(prior.as_ref().is_some_and(|m| m.received_in_pull));
            while req.batch > 0 && pause_gate::may_emit_data(paused, self.flow.stalled()) {
                let scheduled = prior.take();
                if scheduled.is_none() && req.expires <= now {
                    self.note_pull_timeout(req.expires);
                    out.push(req.status("408 Request Timeout"));
                    req.batch = 0;
                    break;
                }
                // Like the upstream delivery loop, schedule after choosing the
                // pull and checking the budget, but do not advance positions
                // or start ACK timers before the actual delivery.
                let candidate = scheduled
                    .as_ref()
                    .map(|m| (m.seq, m.attempt))
                    .or_else(|| self.next(records, now));
                let Some((seq, count)) = candidate else {
                    break;
                };
                let record = &records[&seq];
                let mut headers = record.headers.clone();
                let mut payload = record.data.clone();
                if self.config["headers_only"] == true {
                    if headers.is_empty() {
                        headers.extend_from_slice(b"NATS/1.0\r\n");
                    } else if headers.ends_with(b"\r\n") {
                        headers.truncate(headers.len() - 2);
                    }
                    headers.extend_from_slice(
                        format!("Nats-Msg-Size: {}\r\n\r\n", payload.len()).as_bytes(),
                    );
                    payload.clear();
                }
                let delivery = self.delivery + 1;
                let pending = backlog.saturating_sub(usize::from(count == 1));
                let ack = format!(
                    "$JS.ACK.{}.{}.{}.{}.{}.{}.{}",
                    name,
                    self.config["name"].as_str().unwrap(),
                    count,
                    seq,
                    delivery,
                    record.time,
                    scheduled.as_ref().map_or(pending, |m| m.pending)
                );
                let n = (headers.len() + payload.len() + record.subject.len() + ack.len()) as u64;
                if req.max_bytes != 0 && n > req.max_bytes {
                    out.push(req.status("409 Message Size Exceeds MaxBytes"));
                    req.batch = 0;
                    break;
                }
                if scheduled.is_none() {
                    if let Some(deadline) = self.replay.deadline(record.time, now) {
                        self.replay.selected = Some(Selection {
                            deadline,
                            seq,
                            attempt: count,
                            inbox: (!self.push_bound).then(|| req.reply.clone()),
                            pending,
                            received_in_pull: sent > 0,
                        });
                        if !self.push_bound {
                            self.waiting.push_front(req);
                        }
                        return out;
                    }
                }
                self.replay.delivered(record.time);
                let bytes_done = req.max_bytes > 0 && n == req.max_bytes;
                req.max_bytes = req.max_bytes.saturating_sub(n);
                backlog = pending;
                self.delivery = delivery;
                self.last_delivery = now;
                self.last_seen = now;
                if count == 1 {
                    self.cursor = seq;
                    self.skips.retain(|k| *k > seq);
                }
                if self.config["ack_policy"] != "none" {
                    let deadline = backoff::deadline(&self.config, count, now);
                    let first_delivery = self
                        .pending
                        .get(&seq)
                        .map(|p| p.first_delivery)
                        .unwrap_or(delivery);
                    self.pending.insert(
                        seq,
                        Pending {
                            first_delivery,
                            deliveries: count,
                            deadline,
                        },
                    );
                } else {
                    self.advance_floor();
                }
                out.push(Message {
                    target_client: 0,
                    subject: req.reply.clone(),
                    original_subject: Some(record.subject.clone()),
                    reply: Some(ack),
                    headers,
                    payload,
                });
                if self.config["flow_control"] == true {
                    if let Some(m) = self.flow.sent(
                        name,
                        self.config["name"].as_str().unwrap(),
                        &req.reply,
                        delivery,
                        now,
                        n,
                    ) {
                        out.push(m);
                    }
                }
                req.batch -= 1;
                sent += 1;
                if bytes_done {
                    req.batch = 0;
                } else if req.batch == 0 && req.max_bytes > 0 {
                    // Count finished before the byte budget. Report its residue
                    // after the last data frame, not as a new delivery.
                    out.push(req.status("409 Batch Completed"));
                }
            }
            if self.push_bound {
                if let Some(period) = self.config["idle_heartbeat"].as_u64() {
                    if self.flow.next_heartbeat <= now && sent == 0 {
                        out.push(self.flow.heartbeat(&req.reply, self.delivery, self.cursor));
                    }
                    if sent > 0 || self.flow.next_heartbeat <= now {
                        self.flow.next_heartbeat = now.saturating_add(period);
                    }
                }
                continue;
            }
            if req.batch == 0 {
                continue;
            }
            if req.no_wait {
                if sent == 0 {
                    out.push(Message::status(&req.reply, "404 No Messages"));
                } else {
                    out.push(req.status("408 Request Timeout"));
                }
                continue;
            }
            if req.heartbeat > 0 && (sent > 0 || req.next_heartbeat <= now) {
                if sent == 0 {
                    out.push(Message::status(&req.reply, "100 Idle Heartbeat"));
                }
                req.next_heartbeat = now.saturating_add(req.heartbeat);
            }
            self.waiting.push_back(req);
        }
        if let Some(boundary) = self.replay.boundary {
            if self.cursor >= boundary
                || !records
                    .range((
                        std::ops::Bound::Excluded(self.cursor),
                        std::ops::Bound::Included(boundary),
                    ))
                    .any(|(key, record)| {
                        !self.skips.contains(key) && pass(&self.config, &record.subject)
                    })
            {
                self.replay = Replay::default();
            }
        }
        out
    }
}
