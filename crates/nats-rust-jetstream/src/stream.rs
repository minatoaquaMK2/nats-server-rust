// SPDX-License-Identifier: Apache-2.0
// NATS v2.15.4 stream/filestore/memstore protocol and accounting, in Rust.
use super::*;
use crate::config::{flag, int, only, text};
use base64::{engine::general_purpose::STANDARD, Engine as _};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Record {
    pub subject: String,
    pub time: u64,
    #[serde(default)]
    pub ttl: u64,
    #[serde(with = "storage::wire_bytes")]
    pub headers: Vec<u8>,
    #[serde(with = "storage::wire_bytes")]
    pub data: Vec<u8>,
}
impl Record {
    fn expired(&self, now: u64, age: u64) -> bool {
        let elapsed = now.saturating_sub(self.time);
        self.ttl != u64::MAX
            && ((age > 0 && elapsed >= age) || (self.ttl > 0 && elapsed >= self.ttl))
    }
    fn size(&self, file: bool) -> u64 {
        let overhead = if file {
            if self.headers.is_empty() {
                30
            } else {
                34
            }
        } else {
            16
        };
        (overhead + self.subject.len() + self.headers.len() + self.data.len()) as u64
    }
    pub fn as_json(&self, seq: u64, no_headers: bool) -> Value {
        let mut r = json!({"subject":self.subject,"seq":seq,"time":timestamp(self.time)});
        if !no_headers && !self.headers.is_empty() {
            r["hdrs"] = json!(STANDARD.encode(&self.headers));
        }
        if !self.data.is_empty() {
            r["data"] = json!(STANDARD.encode(&self.data));
        }
        r
    }
    pub fn direct(&self, reply: &str, name: &str, seq: u64, no_headers: bool) -> Message {
        if no_headers {
            return Message {
                subject: reply.into(),
                payload: self.data.clone(),
                ..Default::default()
            };
        }
        let mut h = if self.headers.ends_with(b"\r\n\r\n") {
            self.headers[..self.headers.len() - 2].to_vec()
        } else {
            b"NATS/1.0\r\n".to_vec()
        };
        h.extend_from_slice(format!("Nats-Stream: {name}\r\nNats-Subject: {}\r\nNats-Sequence: {seq}\r\nNats-Time-Stamp: {}\r\n\r\n", self.subject, timestamp(self.time)).as_bytes());
        Message {
            subject: reply.into(),
            headers: h,
            payload: self.data.clone(),
            ..Default::default()
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Stream {
    pub config: Value,
    pub created: u64,
    pub seq: u64,
    pub last_time: u64,
    pub messages: BTreeMap<u64, Record>,
    pub consumers: BTreeMap<String, Consumer>,
    pub dedup: BTreeMap<String, (u64, u64)>,
    pub last_id: String,
}
// Header bytes are always preserved, including duplicate and binary-safe values.
fn header<'a>(headers: &'a [u8], name: &str) -> Option<&'a str> {
    headers.split(|&b| b == b'\n').find_map(|line| {
        let i = line.iter().position(|&b| b == b':')?;
        if !line[..i].eq_ignore_ascii_case(name.as_bytes()) {
            return None;
        }
        std::str::from_utf8(&line[i + 1..]).ok().map(str::trim)
    })
}
impl Stream {
    pub fn new(config: Value, now: u64) -> Self {
        let seq = config["first_seq"].as_u64().unwrap_or(1) - 1;
        Self {
            config,
            created: now,
            seq,
            last_time: 0,
            messages: BTreeMap::new(),
            consumers: BTreeMap::new(),
            dedup: BTreeMap::new(),
            last_id: String::new(),
        }
    }
    pub fn matches(&self, s: &str) -> bool {
        self.subjects().any(|p| subject::matches(p, s))
    }
    pub fn subjects(&self) -> impl Iterator<Item = &str> {
        self.config["subjects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
    }
    pub fn file(&self) -> bool {
        self.config["storage"] == "file"
    }
    pub fn bytes(&self) -> u64 {
        self.messages.values().map(|r| r.size(self.file())).sum()
    }
    pub fn first(&self) -> u64 {
        self.messages.keys().next().copied().unwrap_or_else(|| {
            if self.seq == 0 && self.config["first_seq"] != 1 {
                0
            } else {
                self.seq.saturating_add(1)
            }
        })
    }
    pub fn info(&self, now: u64) -> Value {
        let first = self.first();
        let mut state = json!({
            "messages":self.messages.len(),"bytes":self.bytes(),"first_seq":first,
            "first_ts":timestamp(self.messages.values().next().map(|m|m.time).unwrap_or(0)),
            "last_seq":self.seq,"last_ts":timestamp(self.last_time),
            "consumer_count":self.consumers.len()
        });
        if !self.messages.is_empty() {
            state["num_subjects"] = json!(self
                .messages
                .values()
                .map(|v| &v.subject)
                .collect::<std::collections::BTreeSet<_>>()
                .len());
            let del = self.seq - first + 1 - self.messages.len() as u64;
            if del > 0 {
                state["num_deleted"] = json!(del);
            }
        }
        let mut info = json!({"config":self.config,"created":timestamp(self.created),"state":state,"ts":timestamp(now)});
        if let Some(source) = self.config["mirror"]["name"].as_str() {
            info["mirror"] = json!({"name":source,"lag":0,"active":if self.last_time==0{-1}else{now.saturating_sub(self.last_time).min(i64::MAX as u64) as i64}});
        }
        info
    }
    pub fn detail(&self, v: &Value, now: u64, leader: &str) -> Answer<Value> {
        only(v, &["subjects_filter", "offset", "deleted_details"])?;
        let off = int(v, "offset", 0)?.max(0) as usize;
        let filter = text(v, "subjects_filter", "")?;
        let mut r = self.info(now);
        r["total"] = json!(0);
        r["offset"] = json!(0);
        r["limit"] = json!(0);
        r["cluster"] = json!({"leader":leader});
        if !filter.is_empty() {
            if !subject::valid(filter) {
                return Err(bad("invalid subject"));
            }
            let mut counts = BTreeMap::new();
            for m in self
                .messages
                .values()
                .filter(|m| subject::matches(filter, &m.subject))
            {
                *counts.entry(&m.subject).or_insert(0u64) += 1;
            }
            r["total"] = json!(counts.len());
            r["offset"] = json!(off);
            r["limit"] = json!(100000);
            if !counts.is_empty() {
                r["state"]["subjects"] = json!(counts
                    .into_iter()
                    .skip(off)
                    .take(100000)
                    .collect::<BTreeMap<_, _>>());
            }
        }
        if flag(v, "deleted_details")? && !self.messages.is_empty() {
            let mut deleted = Vec::new();
            let mut last = self.first();
            for seq in self
                .messages
                .keys()
                .copied()
                .chain(std::iter::once(self.seq.saturating_add(1)))
            {
                if seq.saturating_sub(last) > 100_000
                    || deleted.len() as u64 + seq.saturating_sub(last) > 100_000
                {
                    return Err(bad("deleted detail exceeds supported page"));
                }
                deleted.extend(last..seq);
                last = seq.saturating_add(1);
            }
            if !deleted.is_empty() {
                r["state"]["deleted"] = json!(deleted);
            }
        }
        Ok(r)
    }
    pub fn lookup(&self, v: &Value) -> Answer<(u64, &Record)> {
        only(
            v,
            &[
                "seq",
                "last_by_subj",
                "next_by_subj",
                "start_time",
                "no_hdr",
                "batch",
                "max_bytes",
            ],
        )?;
        let malformed = || err(400, 10025, "invalid JSON");
        let conflict = || err(400, 10003, "bad request");
        let number = |key: &str| match &v[key] {
            Value::Null => Ok(0),
            n => n.as_u64().ok_or_else(malformed),
        };
        let selector = |key: &str| match &v[key] {
            Value::Null => Ok(""),
            s => s.as_str().ok_or_else(malformed),
        };
        let mut seq = number("seq")?;
        let last = selector("last_by_subj")?;
        let next = selector("next_by_subj")?;
        let cutoff = match &v["start_time"] {
            Value::Null => None,
            t => Some(
                start_time::nanos(t)
                    .and_then(|n| i64::try_from(n).ok())
                    .ok_or_else(malformed)?,
            ),
        };
        if !matches!(v["no_hdr"], Value::Bool(_) | Value::Null) {
            return Err(malformed());
        }
        if number("batch")? > 0 || number("max_bytes")? > 0 {
            return Err(conflict());
        }
        if let Some(cutoff) = cutoff {
            if seq != 0 || !last.is_empty() {
                return Err(conflict());
            }
            seq = start_time::first_at_or_after(self, cutoff)
                .ok_or_else(|| err(404, 10037, "no message found"))?;
        }
        let (k, m) = if !last.is_empty() {
            if seq != 0 || !next.is_empty() || !subject::valid(last) {
                return Err(err(400, 10003, "bad request"));
            }
            self.messages
                .iter()
                .rev()
                .find(|(_, r)| subject::matches(last, &r.subject))
        } else if !next.is_empty() {
            if !subject::valid(next) {
                return Err(err(400, 10003, "bad request"));
            }
            self.messages
                .range(seq..)
                .find(|(_, r)| subject::matches(next, &r.subject))
        } else if seq > 0 {
            self.messages.get_key_value(&seq)
        } else {
            return Err(err(400, 10003, "bad request"));
        }
        .ok_or_else(|| err(404, 10037, "no message found"))?;
        Ok((*k, m))
    }
    pub fn delete(&mut self, v: &Value) -> Answer<Value> {
        only(v, &["seq", "no_erase"])?;
        let _ = flag(v, "no_erase")?;
        if self.config["deny_delete"] == true {
            return Err(err(500, 10057, "message delete not permitted"));
        }
        let seq = int(v, "seq", 0)?.max(0) as u64;
        if self.messages.remove(&seq).is_none() {
            return Err(err(
                500,
                10057,
                if seq > self.seq {
                    "stream store EOF"
                } else {
                    "message not found"
                },
            ));
        }
        self.clean_pending();
        Ok(json!({"success":true}))
    }
    pub fn purge(&mut self, v: &Value) -> Answer<Value> {
        only(v, &["seq", "keep", "filter"])?;
        if self.config["deny_purge"] == true {
            return Err(err(500, 10110, "stream purge not permitted"));
        }
        let seq = int(v, "seq", 0)?;
        let keep = int(v, "keep", 0)?;
        let filter = text(v, "filter", ">")?;
        if seq < 0 || keep < 0 || (seq > 0 && keep > 0) || !subject::valid(filter) {
            return Err(err(400, 10003, "bad request"));
        }
        let mut left = keep;
        let mut remove = vec![];
        for (&idx, m) in self.messages.iter().rev() {
            if subject::matches(filter, &m.subject) && (seq == 0 || idx < seq as u64) {
                if left > 0 {
                    left -= 1;
                } else {
                    remove.push(idx);
                }
            }
        }
        for idx in &remove {
            self.messages.remove(idx);
        }
        if filter == ">" && seq > 0 && seq as u64 > self.seq.saturating_add(1) {
            self.seq = seq as u64 - 1;
        }
        self.clean_pending();
        Ok(json!({"success":true,"purged":remove.len()}))
    }
    pub fn release_uninterested(&mut self) {
        if self.config["retention"] == "interest" {
            self.messages.retain(|&seq, m| {
                self.consumers
                    .values()
                    .any(|c| c.interested(seq, &m.subject))
            });
            self.clean_pending();
        }
    }
    fn clean_pending(&mut self) {
        for c in self.consumers.values_mut() {
            c.clear_missing(&self.messages);
        }
    }
    pub fn expiration_due(&self, now: u64) -> bool {
        let age = self.config["max_age"].as_u64().unwrap_or(0);
        if self.config["allow_msg_ttl"] == true {
            self.messages.values().any(|m| m.expired(now, age))
        } else {
            age > 0
                && self
                    .messages
                    .values()
                    .next()
                    .is_some_and(|m| m.expired(now, age))
        }
    }
    pub fn expire(&mut self, now: u64) {
        let age = self.config["max_age"].as_u64().unwrap_or(0);
        if age > 0 || self.config["allow_msg_ttl"] == true {
            self.messages.retain(|_, m| !m.expired(now, age));
            self.clean_pending();
        }
        let window = self.config["duplicate_window"].as_u64().unwrap_or(0);
        self.dedup
            .retain(|_, (_, time)| now.saturating_sub(*time) < window);
    }
    fn max(&self, k: &str) -> u64 {
        self.config[k].as_u64().unwrap_or(u64::MAX)
    }
    pub fn prune(&mut self) {
        let max_per = self.max("max_msgs_per_subject");
        let max_msgs = self.max("max_msgs");
        let max_bytes = self.max("max_bytes");
        if max_per == u64::MAX && max_bytes == u64::MAX {
            while self.messages.len() as u64 > max_msgs {
                self.messages.pop_first();
            }
            self.clean_pending();
            return;
        }
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        let mut size = 0u64;
        let mut total = 0u64;
        let file = self.file();
        let mut overflow = false;
        let mut remove = vec![];
        for (k, r) in self.messages.iter().rev() {
            let count = counts.entry(r.subject.clone()).or_default();
            *count += 1;
            if *count > max_per {
                remove.push(*k);
                continue;
            }
            size = size.saturating_add(r.size(file));
            total += 1;
            overflow |= size > max_bytes || total > max_msgs;
            if overflow {
                remove.push(*k);
            }
        }
        for k in remove {
            self.messages.remove(&k);
        }
        self.clean_pending();
    }
    pub fn append(
        &mut self,
        subject: &str,
        headers: &[u8],
        data: &[u8],
        now: u64,
    ) -> Answer<Value> {
        let name = self.config["name"].as_str().unwrap();
        let id = header(headers, "Nats-Msg-Id").unwrap_or("");
        if let Some((seq, _)) = self.dedup.get(id) {
            return Ok(json!({"stream":name,"seq":seq,"duplicate":true}));
        }
        if header(headers, "Nats-Expected-Stream").is_some_and(|x| x != name) {
            return Err(err(400, 10060, "expected stream does not match"));
        }
        if header(headers, "Nats-Expected-Last-Msg-Id").is_some_and(|x| x != self.last_id) {
            return Err(err(
                400,
                10070,
                &format!("wrong last msg ID: {}", self.last_id),
            ));
        }
        let stale = |seq| err(400, 10071, &format!("wrong last sequence: {seq}"));
        let expected = header(headers, "Nats-Expected-Last-Sequence")
            .map(str::parse::<u64>)
            .transpose()
            .map_err(|_| stale(self.seq))?;
        let next = crate::sequence_step::sequence_step(
            self.seq,
            expected.is_some(),
            expected.unwrap_or(0),
        );
        if next == self.seq {
            return Err(if expected.is_some_and(|value| value != self.seq) {
                stale(self.seq)
            } else {
                bad("stream sequence exhausted")
            });
        }
        let per = header(headers, "Nats-Expected-Last-Subject-Sequence-Subject").unwrap_or(subject);
        if let Some(value) = header(headers, "Nats-Expected-Last-Subject-Sequence") {
            let last = self
                .messages
                .iter()
                .rev()
                .find(|(_, m)| subject::matches(per, &m.subject))
                .map(|(k, _)| *k)
                .unwrap_or(0);
            if value.parse::<u64>().ok() != Some(last) {
                return Err(stale(last));
            }
        } else if per != subject {
            return Err(err(
                400,
                10193,
                "missing sequence for expected last sequence per subject",
            ));
        }
        if (headers.len() + data.len()) as u64 > self.max("max_msg_size") {
            return Err(err(400, 10054, "message size exceeds maximum allowed"));
        }
        for h in [
            "Nats-Incr",
            "Nats-Schedule",
            "Nats-Batch-Id",
            "Nats-Batch-Sequence",
            "Nats-Batch-Commit",
        ] {
            if header(headers, h).is_some() {
                return Err(bad(&format!("unsupported header: {h}")));
            }
        }
        let record = Record {
            subject: subject.into(),
            headers: headers.to_vec(),
            data: data.to_vec(),
            time: now,
            ttl: ttl::parse(
                header(headers, "Nats-TTL"),
                self.config["allow_msg_ttl"] == true,
            )?,
        };
        let size = record.size(self.file());
        if size > self.max("max_bytes") {
            return Err(err(503, 10077, "maximum bytes exceeded"));
        }
        if self.config["discard"] == "new" {
            let per_limit = self.max("max_msgs_per_subject");
            let replace = per_limit != u64::MAX
                && self
                    .messages
                    .values()
                    .filter(|m| m.subject == subject)
                    .count() as u64
                    >= per_limit;
            if replace && self.config["discard_new_per_subject"] == true {
                return Err(err(503, 10077, "maximum messages per subject exceeded"));
            }
            if !replace && self.messages.len() as u64 >= self.max("max_msgs") {
                return Err(err(503, 10077, "maximum messages exceeded"));
            }
            let old = if replace {
                self.messages
                    .values()
                    .find(|m| m.subject == subject)
                    .map(|m| m.size(self.file()))
                    .unwrap_or(0)
            } else {
                0
            };
            if self.max("max_bytes") != u64::MAX
                && self.bytes().saturating_sub(old).saturating_add(size) > self.max("max_bytes")
            {
                return Err(err(503, 10077, "maximum bytes exceeded"));
            }
        }
        if let Some(roll) = header(headers, "Nats-Rollup") {
            if self.config["allow_rollup_hdrs"] != true {
                return Err(err(400, 10111, "rollup not permitted"));
            }
            match roll {
                "sub" => self.messages.retain(|_, m| m.subject != subject),
                "all" => self.messages.clear(),
                _ => return Err(bad("invalid rollup header")),
            }
        }
        self.seq = next;
        self.last_time = now;
        self.last_id = id.into();
        if !id.is_empty() {
            self.dedup.insert(id.into(), (next, now));
        }
        self.messages.insert(next, record);
        self.prune();
        Ok(json!({"stream":self.config["name"],"seq":next}))
    }
}
