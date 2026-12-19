// SPDX-License-Identifier: Apache-2.0
//! Up to two explicit-ACK durables per stream in the bounded R3 catalog.
//! Only deterministic operations, never subscriptions or inboxes, enter the log.
use super::*;
use crate::storage::wire_bytes;

mod catalog;
pub(crate) use catalog::{Histories, HistoryImage};

// Only the proposing leader promotes a new request to the current scope.
// Missing scope is part of the old log contract. Its 10026 decisions must
// survive a cold restart and reserialization of a retained suffix.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "StoredOp", into = "StoredOp")]
pub enum ConsumerOp {
    CreateRequest { config: Value },
    Create { config: Value },
    CreateDurable { config: Value },
    Delete,
    Info,
    Pull,
    ResumePull { created: u64 },
    Ack { token: String },
}

impl ConsumerOp {
    /// The leader binds new requests to the current rule before replication.
    /// Replayed operations must retain their recorded scope.
    pub fn propose_create(config: Value) -> Self {
        Self::CreateDurable { config }
    }
}

// Retain the Create.config path for log readers. An explicit, closed marker
// lets older readers reject new semantics instead of applying a different rule.
#[derive(Default, Serialize, Deserialize)]
enum Scope {
    #[default]
    #[serde(skip)]
    Legacy,
    #[serde(rename = "stream")]
    Stream,
    #[serde(rename = "durable")]
    Durable,
}

impl Scope {
    fn legacy(&self) -> bool {
        matches!(self, Self::Legacy)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum StoredOp {
    Create {
        config: Value,
        #[serde(default, skip_serializing_if = "Scope::legacy")]
        scope: Scope,
    },
    Delete,
    Info,
    Pull,
    ResumePull {
        created: u64,
    },
    Ack {
        token: String,
    },
}

impl From<ConsumerOp> for StoredOp {
    fn from(op: ConsumerOp) -> Self {
        match op {
            ConsumerOp::CreateRequest { config } => Self::Create {
                config,
                scope: Scope::Legacy,
            },
            ConsumerOp::Create { config } => Self::Create {
                config,
                scope: Scope::Stream,
            },
            ConsumerOp::CreateDurable { config } => Self::Create {
                config,
                scope: Scope::Durable,
            },
            ConsumerOp::Delete => Self::Delete,
            ConsumerOp::Info => Self::Info,
            ConsumerOp::Pull => Self::Pull,
            ConsumerOp::ResumePull { created } => Self::ResumePull { created },
            ConsumerOp::Ack { token } => Self::Ack { token },
        }
    }
}

impl From<StoredOp> for ConsumerOp {
    fn from(op: StoredOp) -> Self {
        match op {
            StoredOp::Create {
                config,
                scope: Scope::Legacy,
            } => Self::CreateRequest { config },
            StoredOp::Create {
                config,
                scope: Scope::Stream,
            } => Self::Create { config },
            StoredOp::Create {
                config,
                scope: Scope::Durable,
            } => Self::CreateDurable { config },
            StoredOp::Delete => Self::Delete,
            StoredOp::Info => Self::Info,
            StoredOp::Pull => Self::Pull,
            StoredOp::ResumePull { created } => Self::ResumePull { created },
            StoredOp::Ack { token } => Self::Ack { token },
        }
    }
}

/// The ingress supplies its own destination only after successful application.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    pub subject: String,
    pub reply: String,
    #[serde(with = "wire_bytes")]
    pub headers: Vec<u8>,
    #[serde(with = "wire_bytes")]
    pub data: Vec<u8>,
}

// One ticket per committed delivery, in consumer sequence order. This also
// matches a duplicate to the exact attempt that was issued, even
// after a later redelivery. It conveys no authority outside this consumer.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ticket {
    seq: u64,
    attempt: u64,
    pending: u64,
    at: u64,
    settled: Option<u64>,
}

// One compact first attempt per retained stream record. Its stream sequence
// is the vector index plus one. Store the original consumer sequence, issue
// time, backlog and optional settlement time, even across an early ACK hole.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Receipt(u64, u64, u64, Option<u64>);

impl Receipt {
    fn ticket(&self, i: usize) -> Ticket {
        Ticket {
            seq: i as u64 + 1,
            attempt: 1,
            at: self.1,
            pending: self.2,
            settled: self.3,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    pub(crate) stream: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    receipts: Vec<Receipt>,
    // Redeliveries and recent first attempts, in delivery order.
    issued: Vec<Ticket>,
}

// The original window still bounds every attempt that cannot be assigned
// to its own retained record. No retry proof is evicted.
const MAX_TICKETS: usize = 4096;

fn profile(s: &Stream, name: &str, v: &Value) -> Answer<Value> {
    // This profile never evicts messages or rewrites a delivered sequence.
    if s.config["max_msgs"] != -1
        || s.config["max_bytes"] != -1
        || s.config["max_msgs_per_subject"] != -1
        || s.config["allow_rollup_hdrs"] != false
        || s.config["first_seq"].as_u64().unwrap_or(1) != 1
        || s.seq != s.messages.len() as u64
    {
        return Err(bad(
            "R3 pull requires a contiguous, non-evicting limits stream",
        ));
    }
    let config = config::consumer_profile(name, v, 3)?;
    let mut expected = json!({
        "durable_name": name, "num_replicas": 3, "ack_policy": "explicit",
        "ack_wait": config["ack_wait"],
    });
    // A client-created binding can repeat the sole stream subject as a filter.
    if let Some(filter) = config.get("filter_subject") {
        if s.config["subjects"] != json!([filter]) {
            return Err(bad("R3 filter must cover the entire stream"));
        }
        expected["filter_subject"] = filter.clone();
    }
    if config != config::consumer_profile(name, &expected, 3)? {
        return Err(err(400, 10003, "expected R3 explicit-ACK pull durable"));
    }
    Ok(config)
}

// v2 ACK subjects have an empty domain, the default account's public
// short name (Go getHash("$G")), and an optional final token. Use the
// creation clock there for consumers born after the first deletion.
// Keep the record timestamp and all delivery metadata unchanged.
const ACCOUNT: &str = "szMpdrwD";

fn issued_token(token: String, generation: Option<u64>) -> Option<String> {
    match generation {
        None => Some(token),
        Some(created) => {
            let tail = token.strip_prefix("$JS.ACK.")?;
            Some(format!("$JS.ACK._.{ACCOUNT}.{tail}.{created}"))
        }
    }
}

fn parse_ack(token: &str) -> Option<(&str, &str, usize)> {
    let parts: Vec<_> = token
        .strip_prefix("$JS.ACK.")?
        .split('.')
        .take(11)
        .collect();
    let fields = match parts.len() {
        7 => parts.as_slice(),
        10 if parts[0] == "_" && parts[1] == ACCOUNT && parts[9].parse::<u64>().ok()? > 0 => {
            &parts[2..9]
        }
        _ => return None,
    };
    for s in &fields[2..] {
        s.parse::<u64>().ok()?;
    }
    Some((fields[0], fields[1], fields[4].parse().ok()?))
}

/// Ingress routing only. Application still checks the entire issued token.
pub fn ack_target(token: &str) -> Option<(&str, &str)> {
    parse_ack(token).map(|(stream, name, _)| (stream, name))
}

fn limit(s: &Stream) -> usize {
    // Stream configuration normalizes zero to -1 (unlimited).
    if s.config["max_consumers"] == 1 {
        1
    } else {
        2
    }
}

pub(crate) fn info(
    s: &Stream,
    histories: &Histories,
    stream: &str,
    name: &str,
    now: u64,
) -> Answer<Value> {
    let missing = || err(404, 10014, "consumer not found");
    histories
        .streams
        .get(stream)
        .and_then(|rows| rows.get(name))
        .ok_or_else(missing)?;
    let c = s.consumers.get(name).ok_or_else(missing)?;
    Ok(c.info(stream, &s.messages, now))
}

pub(crate) fn apply(
    state: &mut State,
    histories: &mut Histories,
    stream: &str,
    name: &str,
    op: &ConsumerOp,
    clock: &mut u64,
) -> Answer<Value> {
    let now = *clock;
    let s = state
        .streams
        .get_mut(stream)
        .ok_or_else(|| err(404, 10059, "stream not found"))?;
    if let ConsumerOp::Create { config }
    | ConsumerOp::CreateRequest { config }
    | ConsumerOp::CreateDurable { config } = op
    {
        let config = profile(s, name, config)?;
        if let Some(existing) = s.consumers.get(name) {
            if existing.config != config {
                return Err(err(400, 10148, "consumer already exists"));
            }
        } else {
            // Old committed requests replay with their original limit, even
            // when a newer leader would admit this name.
            let full = match op {
                ConsumerOp::CreateRequest { .. } => !histories.streams.is_empty(),
                ConsumerOp::Create { .. } => !s.consumers.is_empty(),
                _ => s.consumers.len() >= limit(s),
            };
            if full {
                return Err(err(400, 10026, "maximum consumers limit reached"));
            }
            let c = Consumer::new(config, s, now);
            let generation = histories.generation(stream, c.created);
            s.consumers.insert(name.to_owned(), c);
            histories
                .streams
                .entry(stream.to_owned())
                .or_default()
                .insert(
                    name.to_owned(),
                    History {
                        generation,
                        name: name.to_owned(),
                        stream: stream.to_owned(),
                        receipts: Vec::new(),
                        issued: Vec::new(),
                    },
                );
        }
    }
    let missing = || err(404, 10014, "consumer not found");
    let rows = histories.streams.get_mut(stream).ok_or_else(missing)?;
    let h = rows.get_mut(name).ok_or_else(missing)?;
    let c = s.consumers.get_mut(name).ok_or_else(missing)?;
    match op {
        ConsumerOp::Delete => {
            // A new incarnation must be distinguishable despite repeated
            // proposal times. Never advance the boundary for surviving peers.
            let next = now
                .checked_add(1)
                .ok_or_else(|| bad("catalog clock exhausted"))?;
            s.consumers.remove(name);
            rows.remove(name);
            if rows.is_empty() {
                histories.streams.remove(stream);
            }
            histories.retired.entry(stream.to_owned()).or_insert(now);
            *clock = next;
            Ok(json!({"success": true}))
        }
        ConsumerOp::Create { .. }
        | ConsumerOp::CreateRequest { .. }
        | ConsumerOp::CreateDurable { .. }
        | ConsumerOp::Info => Ok(c.info(stream, &s.messages, now)),
        ConsumerOp::ResumePull { created } if *created != c.created => Err(missing()),
        ConsumerOp::Pull | ConsumerOp::ResumePull { .. } => h.deliver(c, &s.messages, now),
        ConsumerOp::Ack { token } => h.ack(c, &s.messages, token, now),
    }
}

impl History {
    pub(crate) fn folded(&self) -> bool {
        !self.receipts.is_empty()
    }

    fn make_room(&mut self) -> Answer<()> {
        if self.issued.len() == MAX_TICKETS {
            // Every first attempt after the last fold follows all previously
            // folded first attempts. Count the interleaved retries as well.
            let mut delivery = self.receipts.len() as u64;
            self.issued.retain(|ticket| {
                delivery += 1;
                if ticket.attempt != 1 {
                    return true;
                }
                self.receipts
                    .push(Receipt(delivery, ticket.at, ticket.pending, ticket.settled));
                false
            });
        }
        if self.issued.len() >= MAX_TICKETS {
            return Err(err(503, 10008, "R3 delivery history full"));
        }
        Ok(())
    }

    fn deliver(
        &mut self,
        c: &mut Consumer,
        records: &BTreeMap<u64, Record>,
        now: u64,
    ) -> Answer<Value> {
        // Selection, deadline and advancement use the same explicit-ACK
        // implementation as standalone. A committed empty poll has no effect.
        let mut next = c.clone();
        let (seq, attempt) = next.next(records, now).ok_or_else(|| {
            let mut empty = err(404, 10037, "no message found");
            // Fence a waiting pull across a delete and same-name recreation.
            empty["created"] = json!(c.created);
            // The waiter may schedule a new attempt after this delay. Only
            // a subsequent committed timestamp can actually redeliver.
            if let Some(due) = c.pending.values().map(|p| p.deadline).min() {
                empty["retry_ns"] = json!(due.saturating_sub(now));
            }
            empty
        })?;
        next.enqueue(
            Pull::parse("", br#"{"batch":1,"no_wait":true}"#, &c.config, now)?,
            now,
        )?;
        let invalid = || bad("inconsistent R3 delivery");
        let [msg]: [Message; 1] = next
            .pump(&self.stream, records, now)
            .try_into()
            .map_err(|_| invalid())?;
        let delivery = Delivery {
            subject: msg.original_subject.ok_or_else(invalid)?,
            reply: msg
                .reply
                .and_then(|v| issued_token(v, self.generation))
                .ok_or_else(invalid)?,
            headers: msg.headers,
            data: msg.payload,
        };
        let result = serde_json::to_value(delivery).map_err(|_| invalid())?;
        self.make_room()?;
        self.issued.push(Ticket {
            seq,
            attempt,
            pending: next.tally(records) as u64,
            at: now,
            settled: None,
        });
        *c = next;
        Ok(result)
    }

    fn ack(
        &mut self,
        c: &mut Consumer,
        records: &BTreeMap<u64, Record>,
        token: &str,
        now: u64,
    ) -> Answer<Value> {
        let invalid = || err(400, 10003, "unknown R3 delivery");
        let (_, _, delivery) = parse_ack(token).ok_or_else(invalid)?;
        let index = delivery.checked_sub(1).ok_or_else(invalid)?;
        // Count first attempts strictly before this consumer sequence.
        // Removing them from the original delivery index locates the
        // exact retry or still-unfolded ticket in issued.
        let before = self.receipts.partition_point(|r| r.0 < delivery as u64);
        let (ticket, settlement) = if let Some(r) = self
            .receipts
            .get_mut(before)
            .filter(|r| r.0 == delivery as u64)
        {
            (r.ticket(before), &mut r.3)
        } else {
            let t = self
                .issued
                .get_mut(index.checked_sub(before).ok_or_else(invalid)?)
                .ok_or_else(invalid)?;
            (t.clone(), &mut t.settled)
        };
        let time = records.get(&ticket.seq).ok_or_else(invalid)?.time;
        let exact = format!(
            "$JS.ACK.{}.{}.{}.{}.{}.{}.{}",
            self.stream, self.name, ticket.attempt, ticket.seq, delivery, time, ticket.pending
        );
        if issued_token(exact, self.generation).as_deref() != Some(token) {
            return Err(invalid());
        }
        if c.pending(ticket.seq) {
            if !c.ack(ticket.seq, b"+ACK", now) {
                return Err(invalid());
            }
            *settlement = Some(now);
        }
        // An issued, already settled ACK is an idempotent success. It is
        // still a new quorum-ordered operation, including on a new leader.
        Ok(json!({"acknowledged":true}))
    }
}

/// Validate the normalized config and reconstruct positions independently
/// of the serialized consumer before accepting a versioned checkpoint.
fn valid_history(s: &Stream, h: &History, c: &Consumer, clock: u64) -> bool {
    if h.issued.len() > MAX_TICKETS
        || h.receipts.len() > s.messages.len()
        || !profile(s, &h.name, &c.config).is_ok_and(|cfg| cfg == c.config)
        || !c.valid_for_snapshot(s.seq, s.first())
        || c.created < s.created
        || c.created > clock
        || !c.skips.is_empty()
        || c.delivery != (h.receipts.len() + h.issued.len()) as u64
    {
        return false;
    }
    // Records are never evicted in this profile. Bound the backlog on
    // each delivery using the original append times, allowing equal
    // timestamps when several commands share the same replicated clock.
    let mut appended = s.created;
    for msg in s.messages.values() {
        if msg.time < appended {
            return false;
        }
        appended = msg.time;
    }
    let mut cursor = 0;
    let mut pending = BTreeMap::<u64, Pending>::new();
    let mut settled = BTreeMap::new();
    let mut last = c.created;
    let mut last_end = 0;
    let mut receipts = h.receipts.iter().enumerate().peekable();
    let mut issued = h.issued.iter();
    for index in 0..h.receipts.len() + h.issued.len() {
        let t = if let Some((i, r)) = receipts.next_if(|(_, r)| r.0 == index as u64 + 1) {
            r.ticket(i)
        } else if let Some(ticket) = issued.next() {
            ticket.clone()
        } else {
            // An unreachable, duplicate or out-of-order receipt.
            return false;
        };
        let Some(msg) = s.messages.get(&t.seq) else {
            return false;
        };
        if t.at < last || t.at < msg.time || t.at > clock || t.attempt == 0 {
            return false;
        }
        last = t.at;
        if t.attempt == 1 {
            if t.seq != cursor + 1 {
                return false;
            }
            cursor = t.seq;
        }
        let Some(end) = cursor.checked_add(t.pending) else {
            return false;
        };
        if end > s.seq
            || end < last_end
            || s.messages.get(&end).is_none_or(|last| last.time > t.at)
            || (end < s.seq
                && s.messages
                    .get(&(end + 1))
                    .is_none_or(|next| next.time < t.at))
        {
            return false;
        }
        last_end = end;
        let p = pending.entry(t.seq).or_insert(Pending {
            first_delivery: index as u64 + 1,
            deliveries: 0,
            deadline: 0,
        });
        if p.deliveries + 1 != t.attempt
            || t.at < p.deadline
            || settled.get(&t.seq).is_some_and(|when| *when < t.at)
        {
            return false;
        }
        p.deliveries = t.attempt;
        p.deadline = backoff::deadline(&c.config, t.attempt, t.at);
        if let Some(when) = t.settled {
            if when < t.at || when > clock || settled.insert(t.seq, when).is_some() {
                return false;
            }
        }
    }
    pending.retain(|seq, _| !settled.contains_key(seq));
    let (floor, stream_floor) = pending
        .first_key_value()
        .map_or((c.delivery, cursor), |(k, p)| (p.first_delivery - 1, k - 1));
    let last_ack = settled.values().copied().max().unwrap_or(0);
    c.cursor == cursor
        && c.floor == floor
        && c.stream_floor == stream_floor
        && c.pending == pending
        && c.last_ack == last_ack
        && c.last_delivery == if c.delivery == 0 { 0 } else { last }
        && c.last_seen == last.max(last_ack)
}
