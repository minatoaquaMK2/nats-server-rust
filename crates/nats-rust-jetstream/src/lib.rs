// SPDX-License-Identifier: Apache-2.0
//! Native single-node JetStream engine. No code from the Go runtime is used.
mod backoff;
mod flow;
mod go_snapshot;
mod minimum;
pub use minimum::API_LEVEL;
mod pause;
mod pause_gate;
#[cfg(test)]
mod pause_tests;
#[cfg(feature = "replica-apply")]
pub mod replica;
mod restore_gate;
mod sequence_step;
mod snapshot;
mod start_time;
mod subject;
mod transform;
mod ttl;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// Zero for ordinary account routing; otherwise only the owning client.
    pub target_client: u64,
    pub subject: String,
    pub original_subject: Option<String>,
    pub reply: Option<String>,
    pub headers: Vec<u8>,
    pub payload: Vec<u8>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub handled: bool,
    pub messages: Vec<Message>,
}
#[cfg(test)]
mod ack_sync_tests;
mod api;
mod config;
mod consumer;
mod direct_batch;
#[cfg(test)]
mod get_tests;
mod storage;
#[cfg(target_os = "linux")]
pub use storage::{
    go_file::{GoTakeover, GO_PENDING_PREFIX},
    handoff,
};
mod stream;
use consumer::{Consumer, Pull};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use storage::Store;
use stream::{Record, Stream};
type Answer<T> = Result<T, Value>;
fn err(code: u16, err_code: u32, desc: &str) -> Value {
    json!({"code":code,"err_code":err_code,"description":desc})
}
fn bad(desc: &str) -> Value {
    err(500, 10052, desc)
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
fn timestamp(n: u64) -> String {
    if n == 0 {
        return "0001-01-01T00:00:00Z".into();
    }
    time::OffsetDateTime::from_unix_timestamp_nanos(n.into())
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}
impl Message {
    fn status(reply: &str, status: &str) -> Self {
        Self {
            subject: reply.into(),
            headers: format!("NATS/1.0 {status}\r\n\r\n").into_bytes(),
            ..Default::default()
        }
    }
    fn json(reply: &str, j: Value) -> Self {
        Self {
            subject: reply.into(),
            payload: serde_json::to_vec(&j).unwrap(),
            ..Default::default()
        }
    }
}
impl Outcome {
    fn json(reply: Option<&str>, j: Value) -> Self {
        Self {
            handled: true,
            messages: reply.map(|r| Message::json(r, j)).into_iter().collect(),
        }
    }
    fn handled() -> Self {
        Self {
            handled: true,
            messages: vec![],
        }
    }
    fn single(m: Message) -> Self {
        Self {
            handled: true,
            messages: vec![m],
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    streams: BTreeMap<String, Stream>,
}
impl State {
    fn valid_image(&self) -> bool {
        self.streams.iter().all(|(name, s)| {
            s.file()
                && config::stream(name, &s.config).is_ok_and(|cfg| cfg == s.config)
                && s.messages.iter().all(|(&seq, m)| {
                    seq > 0
                        && seq <= s.seq
                        && subject::valid(&m.subject)
                        && !m.subject.contains(['*', '>'])
                })
                && s.dedup.values().all(|(seq, _)| *seq != 0 && *seq <= s.seq)
                && s.consumers.iter().all(|(key, c)| {
                    c.config["durable_name"] == *key
                        && config::consumer(key, &c.config).is_ok_and(|cfg| cfg == c.config)
                })
        })
    }
    /// Only file streams participate in the persistence boundary. In
    /// particular a large in-memory stream isn't copied on every message.
    fn files(&self) -> State {
        State {
            streams: self
                .streams
                .iter()
                .filter(|(_, s)| s.file())
                .map(|(name, s)| (name.clone(), s.clone()))
                .collect(),
        }
    }
    fn file_changed(&self, before: &Self) -> bool {
        self.streams
            .iter()
            .filter(|(_, s)| s.file())
            .ne(before.streams.iter().filter(|(_, s)| s.file()))
    }
    fn expire(&mut self, now: u64) {
        for stream in self.streams.values_mut() {
            stream.expire(now);
            stream.consumers.retain(|_, c| !c.expired(now));
            for c in stream.consumers.values_mut() {
                c.expire_exhausted_backoff(now);
            }
        }
    }
    fn pause_advisories(&mut self, now: u64) -> Vec<Message> {
        let mut out = Vec::new();
        for (name, stream) in &mut self.streams {
            for c in stream.consumers.values_mut() {
                if c.pause.take_expiry(now) {
                    out.push(pause::advisory(name, &c.config, false, now));
                }
            }
        }
        out
    }
    fn sync_mirrors(&mut self, now: u64) {
        // Mirrors are independent copies, not views. A source purge or
        // deletion never implicitly erases a mirror's retained data.
        let waiting: Vec<_> = self
            .streams
            .iter()
            .filter_map(|(name, mirror)| {
                let source = mirror.config["mirror"]["name"].as_str()?;
                let upstream = self.streams.get(source)?;
                if upstream.seq <= mirror.seq {
                    return None;
                }
                let data = upstream
                    .messages
                    .range((
                        std::ops::Bound::Excluded(mirror.seq),
                        std::ops::Bound::Unbounded,
                    ))
                    .map(|(&seq, m)| (seq, m.clone()))
                    .collect::<Vec<_>>();
                Some((name.clone(), upstream.seq, upstream.last_time, data))
            })
            .collect();
        for (name, seq, last_time, data) in waiting {
            let mirror = self.streams.get_mut(&name).unwrap();
            mirror.seq = seq;
            mirror.last_time = last_time;
            mirror.messages.extend(data);
            mirror.prune();
            mirror.expire(now);
        }
    }
    fn pump(&mut self, now: u64) -> (Vec<Message>, Option<u64>) {
        self.sync_mirrors(now);
        let mut out = Vec::new();
        let mut wake: Option<u64> = None;
        for (name, stream) in &mut self.streams {
            for c in stream.consumers.values_mut() {
                if c.ready(&stream.messages, now) {
                    out.extend(c.pump(name, &stream.messages, now));
                }
                if let Some(at) = c.replay_wakeup(now) {
                    wake = Some(wake.map_or(at, |old| old.min(at)));
                }
            }
            stream.release_uninterested();
        }
        (out, wake)
    }
}
/// Single-account, serialized JetStream state. The caller must route generated
/// messages directly to subscriber interest, not back into this engine.
pub struct Engine {
    state: State,
    store: Store,
    transfers: snapshot::Transfers,
    leader: String,
    api_total: u64,
    api_errors: u64,
    fault: Option<String>,
    replay_at: Option<u64>,
    direct_budget: usize,
}
/// Go v2.15.4 uses this limit if neither the stream nor its account has a
/// positive cap. Explicit stream values override it; account limits are not
/// configurable in this subset.
pub const DEFAULT_MAX_CONSUMERS: u64 = 1000;

impl Engine {
    /// Open one exclusively locked store. File streams and durable consumer
    /// positions resume here; memory streams and outstanding pulls do not.
    pub fn open(store_dir: impl AsRef<Path>) -> io::Result<Self> {
        let (store, state) = Store::open(store_dir.as_ref())?;
        Ok(Self::from_store(store, state))
    }

    fn from_store(store: Store, mut state: State) -> Self {
        let opened = now();
        for stream in state.streams.values_mut() {
            for c in stream.consumers.values_mut() {
                c.pause = pause::Clock::from_config(&c.config, opened);
                c.reset_replay(stream.seq);
                c.reset_pull_idle_jitter();
            }
        }
        Self {
            store,
            transfers: snapshot::Transfers::default(),
            state,
            leader: "NATIVE-RUST".into(),
            api_total: 0,
            api_errors: 0,
            fault: None,
            replay_at: None,
            direct_budget: direct_batch::DEFAULT_PENDING_BYTES,
        }
    }
    /// Refresh delivery interest before a publish or tick. The host supplies
    /// only account-local subscription matches. A removed pull inbox cannot
    /// silently consume a data item when the consumer becomes eligible.
    pub fn update_interest(&mut self, mut interested: impl FnMut(&str) -> bool) {
        let at = now();
        for s in self.state.streams.values_mut() {
            for c in s.consumers.values_mut() {
                let bound = c.config["deliver_subject"]
                    .as_str()
                    .is_some_and(&mut interested);
                if bound != c.push_bound {
                    c.set_bound(bound, at);
                }
                c.retain_waiting(&mut interested);
            }
        }
    }
    /// Bound ordinary direct-read pages by the host's client queue size.
    pub fn set_direct_pending_budget(&mut self, pending: usize) {
        self.direct_budget = pending.min(direct_batch::DEFAULT_PENDING_BYTES);
    }
    pub fn set_server_name(&mut self, name: impl Into<String>) {
        self.leader = name.into();
    }
    pub fn storage_error(&self) -> Option<&str> {
        self.fault.as_deref()
    }
    fn persist(&mut self, before: State) -> bool {
        let result = if self.state.file_changed(&before) {
            self.store.save(&self.state)
        } else {
            // A duplicate PubAck can succeed without changing any messages.
            self.store.validate_unchanged()
        };
        if let Err(e) = result {
            // The rename may already have committed. Do not attempt writes
            // in either direction until a new instance re-opens the store.
            self.state.streams.retain(|_, s| !s.file());
            self.state.streams.extend(before.streams);
            self.fault = Some(e.to_string());
            return false;
        }
        true
    }
    fn fault_reply(reply: Option<&str>) -> Outcome {
        Outcome::json(
            reply,
            json!({"error":err(503,10077,"JetStream store unavailable")}),
        )
    }
    /// Consume an inbound NATS publication. `handled` is internal responder
    /// interest, not a directive to skip normal core NATS subscriber routing.
    pub fn publish(
        &mut self,
        subject: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
    ) -> Outcome {
        self.publish_from(0, subject, reply, headers, payload)
    }

    pub fn publish_from(
        &mut self,
        owner: u64,
        subject: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
    ) -> Outcome {
        self.publish_from_with_snapshot_receiver(owner, subject, reply, headers, payload, |_| {
            Some(owner)
        })
    }
    /// The broker resolves the intended snapshot download receiver in the
    /// account before selecting one unicast binding for the download.
    pub fn publish_from_with_snapshot_receiver(
        &mut self,
        owner: u64,
        subject: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
        receiver: impl FnOnce(&str) -> Option<u64>,
    ) -> Outcome {
        if let Some(x) = self.transfer(owner, subject, reply, headers, payload, receiver) {
            return x;
        }
        let api = subject.strip_prefix("$JS.API.");
        let ack = subject.strip_prefix("$JS.ACK.");
        let flow_control = subject.strip_prefix("$JS.FC.");
        if api.is_none()
            && flow_control.is_none()
            && ack.is_none()
            && !self.state.streams.values().any(|s| s.matches(subject))
        {
            return Outcome::default();
        }
        if self.fault.is_some() {
            return Self::fault_reply(reply);
        }
        let now = now();
        let before = self.state.files();
        self.state.expire(now);
        let events = self.state.pause_advisories(now);
        let mut out = if let Some(request) = api {
            self.api(request, reply, headers, payload, now)
        } else if let Some(fc) = flow_control {
            let parts: Vec<_> = fc.split('.').collect();
            if let [name, key, _] = parts.as_slice() {
                if let Some(c) = self
                    .state
                    .streams
                    .get_mut(*name)
                    .and_then(|s| s.consumers.get_mut(*key))
                {
                    c.flow.confirm(subject);
                }
            }
            Outcome::handled()
        } else if let Some(ack) = ack {
            self.ack(ack, reply, payload, now)
        } else {
            let stream = self
                .state
                .streams
                .values_mut()
                .find(|s| s.matches(subject))
                .unwrap();
            let result = (|| {
                #[cfg(target_os = "linux")]
                if self.store.is_go() {
                    storage::go_file::check_publish(stream, subject, headers, payload)?;
                }
                let transformed = transform::apply(&stream.config["subject_transform"], subject);
                stream.append(
                    transformed.as_deref().unwrap_or(subject),
                    headers,
                    payload,
                    now,
                )
            })();
            let destination = if stream.config["no_ack"] == true {
                None
            } else {
                reply
            };
            Outcome::json(
                destination,
                result
                    .unwrap_or_else(|e| json!({"stream":stream.config["name"],"seq":0,"error":e})),
            )
        };
        if !events.is_empty() {
            out.messages.splice(0..0, events);
        }
        let (deliveries, wakeup) = self.state.pump(now);
        self.replay_at = wakeup;
        out.messages.extend(deliveries);
        if self.persist(before) {
            out
        } else {
            Self::fault_reply(reply)
        }
    }
    /// Next timed historical delivery, for event-loop integrations. No
    /// timer state is part of the durable stream image.
    pub fn replay_deadline(&self) -> Option<u64> {
        if self.fault.is_some() {
            None
        } else {
            self.replay_at
        }
    }
    pub fn replay_wait(&self) -> Option<Duration> {
        self.replay_deadline()
            .map(|at| Duration::from_nanos(at.saturating_sub(now())))
    }
    /// Poll from a host timer, including during periods with no new traffic.
    pub fn tick(&mut self) -> Vec<Message> {
        self.tick_at(now())
    }
    fn tick_at(&mut self, now: u64) -> Vec<Message> {
        let mut transfers = self.transfers.poll();
        if self.fault.is_some()
            || !self.state.streams.values().any(|s| {
                s.expiration_due(now)
                    || s.consumers.values().any(|c| {
                        c.ready(&s.messages, now)
                            || c.expired(now)
                            || c.pause.due(now)
                            || c.exhausted_backoff_due(now)
                    })
            })
        {
            // The host refreshes interest before ticking. A receiver may have
            // disappeared since scheduling the cached deadline; don't keep
            // waking for a reservation that no longer exists.
            if self.replay_at.is_some() {
                self.replay_at = self
                    .state
                    .streams
                    .values()
                    .flat_map(|s| s.consumers.values())
                    .filter_map(|c| c.replay_wakeup(now))
                    .min();
            }
            return transfers;
        }
        let before = self.state.files();
        self.state.expire(now);
        let events = self.state.pause_advisories(now);
        let (out, wakeup) = self.state.pump(now);
        self.replay_at = wakeup;
        if self.persist(before) {
            transfers.extend(events);
            transfers.extend(out);
            transfers
        } else {
            vec![]
        }
    }
}
impl Engine {
    /// Account-local /jsz counters. The host supplies server identity and limits.
    pub fn stats(&self) -> Value {
        let streams = &self.state.streams;
        let memory: u64 = streams
            .values()
            .filter(|s| !s.file())
            .map(Stream::bytes)
            .sum();
        let storage: u64 = streams
            .values()
            .filter(|s| s.file())
            .map(Stream::bytes)
            .sum();
        let reserve = |file: bool| {
            streams
                .values()
                .filter(|s| s.file() == file)
                .filter_map(|s| s.config["max_bytes"].as_u64())
                .fold(0u64, u64::saturating_add)
        };
        let consumers: usize = streams.values().map(|s| s.consumers.len()).sum();
        let messages: usize = streams.values().map(|s| s.messages.len()).sum();
        json!({"memory":memory,"storage":storage,"reserved_memory":reserve(false),"reserved_storage":reserve(true),
               "accounts":1,"ha_assets":0,"streams":streams.len(),"consumers":consumers,"messages":messages,
               "bytes":storage+memory,"total":1,"api":{"level":API_LEVEL,"total":self.api_total,"errors":self.api_errors}})
    }
}

impl Engine {
    /// Account-local stream and consumer summaries, excluding message data and
    /// metadata. Name-only queries do not traverse consumer state.
    pub fn stats_with_details(&self, streams: bool, consumers: bool) -> Value {
        self.stats_with_config(streams, consumers, false)
    }
    /// Only return stored public stream/consumer configurations on request.
    /// Never include message bodies, headers, pending inboxes or duplicate IDs.
    pub fn stats_with_config(&self, streams: bool, consumers: bool, config: bool) -> Value {
        let mut result = self.stats();
        if streams || consumers {
            let now = now();
            let mut details = Vec::new();
            for (name, s) in &self.state.streams {
                let mut detail = json!({"name": name,"created":timestamp(s.created),"state":s.info(now)["state"]});
                if !self.leader.is_empty() {
                    detail["cluster"] = json!({"leader":self.leader});
                }
                if config {
                    detail["config"] = s.config.clone();
                    config::list_meta(&mut detail);
                }
                if consumers && !s.consumers.is_empty() {
                    let mut list = Vec::new();
                    for c in s.consumers.values() {
                        let mut info = c.info(name, &s.messages, now);
                        if config {
                            config::list_meta(&mut info);
                        } else {
                            info.as_object_mut().unwrap().remove("config");
                        }
                        list.push(info);
                    }
                    detail["consumer_detail"] = json!(list);
                }
                details.push(detail);
            }
            result["stream_detail"] = json!(details);
        }
        result
    }
}

#[cfg(test)]
mod sequence_tests {
    use crate::sequence_step::sequence_step;
    #[test]
    fn sequence_cas_and_overflow_match_checked_model() {
        let samples = [
            0u64,
            1,
            2,
            255,
            256,
            u32::MAX as u64,
            u64::MAX / 2,
            u64::MAX - 1,
            u64::MAX,
        ];
        for current in samples {
            for expected in samples {
                for has_expected in [false, true] {
                    let oracle = current
                        .checked_add(1)
                        .filter(|_| !has_expected || current == expected)
                        .unwrap_or(current);
                    assert_eq!(sequence_step(current, has_expected, expected), oracle);
                }
            }
        }
    }
}
