// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::config::{flag, int, only};
use crate::go_snapshot::{GoConsumerState, GoPending, GoSequencePair};
use std::collections::{BTreeSet, VecDeque};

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
        for (k, n) in [
            ("max_batch", count),
            ("max_expires", age),
            ("max_bytes", bytes),
        ] {
            if let Some(limit) = config[k].as_i64() {
                if n > limit {
                    return Err(bad(&format!("exceeded consumer {k}")));
                }
            }
        }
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
    // Export only the overlapping file-backed explicit pull/DeliverAll
    // contract. Exclude push, filters, headers-only and advanced delivery
    // policies rather than silently changing their delivery/floor semantics.
    fn go_profile(config: &Value) -> bool {
        config["durable_name"].is_string()
            && config["deliver_policy"] == "all"
            && config["ack_policy"] == "explicit"
            && config["replay_policy"] == "instant"
            && config["deliver_subject"].is_null()
            && config["filter_subject"].is_null()
            && config["filter_subjects"].is_null()
            && config["headers_only"].is_null()
            && config["inactive_threshold"].is_null()
            && config["mem_storage"].is_null()
            && config["max_deliver"] == -1
            && config["ack_wait"].as_u64().is_some_and(|n| n > 0)
    }
    pub(crate) fn go_state(&self, stream: &Stream) -> Option<GoConsumerState> {
        if !Self::go_profile(&self.config)
            || !self.valid_for_snapshot(stream.seq, stream.first())
            || !self.skips.is_empty()
            || self.pending.len() > crate::go_snapshot::MAX_GO_PENDING
        {
            return None;
        }
        let ack_wait = self.config["ack_wait"].as_u64()?;
        let mut pending = BTreeMap::new();
        let mut redelivered = BTreeMap::new();
        for (&seq, value) in &self.pending {
            if !stream.messages.contains_key(&seq) {
                return None;
            }
            pending.insert(
                seq,
                GoPending {
                    sequence: value.first_delivery,
                    timestamp: i64::try_from(value.deadline.checked_sub(ack_wait)?).ok()?,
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
        let ack_wait = config["ack_wait"].as_u64()?;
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
            let deadline = ts.checked_add(ack_wait)?;
            let deliveries = state.redelivered.get(&seq).copied().unwrap_or(0) + 1;
            c.pending.insert(
                seq,
                Pending {
                    first_delivery: p.sequence,
                    deliveries,
                    deadline,
                },
            );
        }
        c.valid_for_snapshot(stream.seq, stream.first())
            .then_some(c)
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
            "last_per_subject" => {
                let mut names = BTreeSet::new();
                for (k, m) in stream.messages.iter().rev() {
                    if pass(&config, &m.subject) && !names.insert(&m.subject) {
                        skips.insert(*k);
                    }
                }
                start
            }
            "by_start_sequence" => config["opt_start_seq"]
                .as_u64()
                .unwrap()
                .saturating_sub(1)
                .max(start),
            _ => start,
        };
        Self {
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
    pub fn expired(&self, now: u64) -> bool {
        !self.push_bound
            && self.waiting.is_empty()
            && self.config["inactive_threshold"]
                .as_u64()
                .is_some_and(|t| t > 0 && now.saturating_sub(self.last_seen) >= t)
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
    pub fn ack(&mut self, seq: u64, payload: &[u8], now: u64) -> bool {
        let Some(p) = self.pending.get_mut(&seq) else {
            return false;
        };
        if payload == b"+WPI" {
            p.deadline =
                now.saturating_add(self.config["ack_wait"].as_u64().unwrap_or(30_000_000_000));
        } else if let Some(extra) = payload.strip_prefix(b"-NAK") {
            let delay = serde_json::from_slice::<Value>(extra)
                .ok()
                .and_then(|v| v["delay"].as_u64())
                .unwrap_or_default();
            p.deadline = now.saturating_add(delay);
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
    pub fn enqueue(&mut self, pull: Pull, now: u64) -> Answer<()> {
        if self.waiting.len() >= self.config["max_waiting"].as_u64().unwrap_or(512) as usize {
            return Err(bad("Exceeded MaxWaiting"));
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
    pub fn set_bound(&mut self, bound: bool, now: u64) {
        if self.push_bound != bound {
            self.push_bound = bound;
            self.last_seen = now;
            self.flow = flow::Flow::default();
            self.flow.next_heartbeat =
                now.saturating_add(self.config["idle_heartbeat"].as_u64().unwrap_or(u64::MAX));
        }
    }
    pub fn ready(&self, records: &BTreeMap<u64, Record>, now: u64) -> bool {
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
        if self.flow.stalled() {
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
        let mut backlog = self.tally(records);
        for _ in 0..self.waiting.len() {
            let mut req = self.waiting.pop_front().unwrap();
            if req.expires <= now {
                out.push(req.status("408 Request Timeout"));
                continue;
            }
            let mut sent = 0;
            while req.batch > 0 && !self.flow.stalled() {
                let Some((seq, count)) = self.next(records, now) else {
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
                    pending
                );
                let n = (headers.len() + payload.len() + record.subject.len() + ack.len()) as u64;
                if req.max_bytes != 0 && n > req.max_bytes {
                    out.push(req.status("409 Message Size Exceeds MaxBytes"));
                    req.batch = 0;
                    break;
                }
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
                    let deadline = now
                        .saturating_add(self.config["ack_wait"].as_u64().unwrap_or(30_000_000_000));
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
        out
    }
}
