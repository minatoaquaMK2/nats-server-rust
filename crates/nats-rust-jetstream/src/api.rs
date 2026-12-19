// SPDX-License-Identifier: Apache-2.0
use super::*;
use config::{int, only, text};
fn missing_stream() -> Value {
    err(404, 10059, "stream not found")
}
fn missing_consumer() -> Value {
    err(404, 10014, "consumer not found")
}
fn bad_request() -> Value {
    err(400, 10003, "bad request")
}
fn parse(data: &[u8]) -> Answer<Value> {
    if data.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice::<Value>(data)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| err(400, 10025, "invalid JSON"))
}
impl Engine {
    pub(crate) fn ack(
        &mut self,
        path: &str,
        reply: Option<&str>,
        payload: &[u8],
        now: u64,
    ) -> Outcome {
        let parts: Vec<_> = path.split('.').collect();
        let [stream, name, count, seq, delivery, ts, remaining] = parts.as_slice() else {
            return Outcome::default();
        };
        if [count, seq, delivery, ts, remaining]
            .iter()
            .any(|v| v.parse::<u64>().is_err())
        {
            return Outcome::default();
        }
        let Some(s) = self.state.streams.get_mut(*stream) else {
            return Outcome::default();
        };
        let Some(c) = s.consumers.get_mut(*name) else {
            return Outcome::default();
        };
        let seq = seq.parse().unwrap();
        let delivery = delivery.parse().unwrap();
        if c.confirms_settled_ack_all(seq, delivery, payload) {
            // Do not re-apply an ACK, change retention, refresh the
            // consumer's activity, or enqueue a new pull for a confirmation.
            return match reply {
                Some(r) => Outcome::single(Message {
                    subject: r.into(),
                    ..Default::default()
                }),
                None => Outcome::handled(),
            };
        }
        if self.store.is_go() && payload.starts_with(b"-NAK") && payload != b"-NAK" {
            return Outcome::json(
                reply,
                json!({"error":err(400,10003,"delayed NAK outside the Go FileStore write profile")}),
            );
        }
        if !c.ack(seq, payload, now) {
            return Outcome::handled();
        }
        if s.config["retention"] == "workqueue" && !c.pending(seq) {
            s.messages.remove(&seq);
        }
        let Some(r) = reply else {
            return Outcome::handled();
        };
        if let Some(req) = payload.strip_prefix(b"+NXT") {
            return Self::pull(c, r, &[], req.trim_ascii(), now);
        }
        Outcome::single(Message {
            subject: r.into(),
            ..Default::default()
        })
    }
    fn pull(c: &mut Consumer, reply: &str, headers: &[u8], payload: &[u8], now: u64) -> Outcome {
        if c.config["deliver_subject"].is_string() {
            return Outcome::single(Message::status(reply, "409 Consumer is push based"));
        }
        if minimum::rejects(headers) {
            return Outcome::single(Message::status(reply, minimum::STATUS));
        }
        match Pull::parse(reply, payload, &c.config, now).and_then(|req| c.enqueue(req, now)) {
            Ok(()) => Outcome::handled(),
            Err(e) => {
                let desc = e["description"].as_str().unwrap_or("Bad Request");
                let code = if e["code"] == 409 { 409 } else { 400 };
                Outcome::single(Message::status(reply, &format!("{code} {desc}")))
            }
        }
    }
    fn pause_consumer(
        &mut self,
        stream: &str,
        name: &str,
        payload: &[u8],
        now: u64,
    ) -> Answer<(Value, Option<Message>)> {
        let requested = pause::request(payload)?;
        let s = self
            .state
            .streams
            .get_mut(stream)
            .ok_or_else(missing_stream)?;
        let c = s.consumers.get_mut(name).ok_or_else(missing_consumer)?;
        let deadline = requested.as_deref().unwrap_or(pause::ZERO);
        let mut reply = json!({"paused":false,"pause_until":deadline});
        let changed = c.config["pause_until"].as_str().unwrap_or(pause::ZERO) != deadline;
        if changed || (requested.is_none() && c.config.get("pause_until").is_some()) {
            pause::set(&mut c.config, requested);
            c.pause = pause::Clock::from_config(&c.config, now);
        }
        c.pause.annotate(&mut reply, now);
        let event = changed.then(|| pause::advisory(stream, &c.config, c.pause.paused(now), now));
        Ok((reply, event))
    }

    pub(crate) fn api(
        &mut self,
        path: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
        now: u64,
    ) -> Outcome {
        let parts: Vec<_> = path.split('.').collect();
        let p = parts.as_slice();
        if let ["CONSUMER", "MSG", "NEXT", stream, consumer] = p {
            let Some(c) = self
                .state
                .streams
                .get_mut(*stream)
                .and_then(|s| s.consumers.get_mut(*consumer))
            else {
                return Outcome::default();
            };
            return match reply {
                Some(r) => Self::pull(c, r, headers, payload, now),
                None => Outcome::handled(),
            };
        }
        if let ["DIRECT", "GET", stream, rest @ ..] = p {
            let Some(s) = self
                .state
                .streams
                .get(*stream)
                .filter(|s| s.config["allow_direct"] == true)
            else {
                return Outcome::default();
            };
            let Some(r) = reply else {
                return Outcome::handled();
            };
            if minimum::rejects(headers) {
                return Outcome::single(Message::status(r, minimum::STATUS));
            }
            let req = if rest.is_empty() {
                parse(payload)
            } else if payload.is_empty() {
                Ok(json!({"last_by_subj":rest.join(".")}))
            } else {
                Err(bad_request())
            };
            return match req {
                Ok(req) => crate::direct_batch::reply(s, stream, r, req, self.direct_budget),
                Err(_) if rest.is_empty() => {
                    Outcome::single(Message::status(r, "408 Malformed Request"))
                }
                Err(_) => Outcome::single(Message::status(r, "408 Bad Request")),
            };
        }
        let kind = match p {
            ["INFO"] => "account_info",
            ["STREAM", "CREATE", _] => "stream_create",
            ["STREAM", "UPDATE", _] => "stream_update",
            ["STREAM", "INFO", _] => "stream_info",
            ["STREAM", "DELETE", _] => "stream_delete",
            ["STREAM", "LIST"] => "stream_list",
            ["STREAM", "NAMES"] => "stream_names",
            ["STREAM", "PURGE", _] => "stream_purge",
            ["STREAM", "MSG", "GET", _] => "stream_msg_get",
            ["STREAM", "MSG", "DELETE", _] => "stream_msg_delete",
            ["CONSUMER", "CREATE", _, ..] | ["CONSUMER", "DURABLE", "CREATE", _, _] => {
                "consumer_create"
            }
            ["CONSUMER", "PAUSE", _, _] => "consumer_pause",
            ["CONSUMER", "INFO", _, _] => "consumer_info",
            ["CONSUMER", "DELETE", _, _] => "consumer_delete",
            ["CONSUMER", "LIST", _] => "consumer_list",
            ["CONSUMER", "NAMES", _] => "consumer_names",
            _ => return Outcome::default(),
        };
        let mut event = None;
        let answer = if minimum::rejects(headers) {
            Err(minimum::request_error(kind, payload))
        } else if self.store.is_go()
            && matches!(
                kind,
                "stream_update"
                    | "stream_purge"
                    | "stream_delete"
                    | "stream_msg_delete"
                    | "consumer_delete"
                    | "consumer_pause"
            )
        {
            Err(err(
                400,
                10003,
                "operation outside the Go FileStore write profile",
            ))
        } else if let ["CONSUMER", "PAUSE", stream, name] = p {
            self.pause_consumer(stream, name, payload, now)
                .map(|(v, advisory)| {
                    event = advisory;
                    v
                })
        } else {
            parse(payload).and_then(|v| self.request(p, &v, now))
        };
        let mut v = answer.unwrap_or_else(|e| {
            self.api_errors += 1;
            minimum::envelope(kind, e)
        });
        if kind == "consumer_create" && v["paused"] == true {
            event = Some(pause::advisory(
                v["stream_name"].as_str().unwrap_or_default(),
                &v["config"],
                true,
                now,
            ));
        }
        self.api_total += 1;
        v["type"] = json!(format!("io.nats.jetstream.api.v1.{kind}_response"));
        let mut out = Outcome::json(reply, v);
        out.messages.extend(event);
        out
    }
    fn request(&mut self, p: &[&str], v: &Value, now: u64) -> Answer<Value> {
        match p {
            ["INFO"] => {
                only(v, &[])?;
                let mut result = self.stats();
                let obj = result.as_object_mut().unwrap();
                for key in ["messages", "bytes", "accounts", "ha_assets", "total"] {
                    obj.remove(key);
                }
                result["limits"] = json!({"max_memory":-1,"max_storage":-1,"max_streams":-1,"max_consumers":-1,"max_ack_pending":-1,"memory_max_stream_bytes":-1,"storage_max_stream_bytes":-1,"max_bytes_required":false});
                Ok(result)
            }
            ["STREAM", op @ ("CREATE" | "UPDATE"), name] => {
                self.configure_stream(name, v, *op == "CREATE", now)
            }
            ["STREAM", "INFO", name] => self
                .state
                .streams
                .get(*name)
                .ok_or_else(missing_stream)?
                .detail(v, now, &self.leader),
            ["STREAM", "DELETE", name] => {
                only(v, &[])?;
                self.state
                    .streams
                    .remove(*name)
                    .ok_or_else(missing_stream)?;
                Ok(json!({"success":true}))
            }
            ["STREAM", "PURGE", name] => self
                .state
                .streams
                .get_mut(*name)
                .ok_or_else(missing_stream)?
                .purge(v),
            ["STREAM", "MSG", "GET", name] => {
                let (seq, r) = self
                    .state
                    .streams
                    .get(*name)
                    .ok_or_else(missing_stream)?
                    .lookup(v)?;
                Ok(json!({"message":r.as_json(seq, v["no_hdr"] == true)}))
            }
            ["STREAM", "MSG", "DELETE", name] => self
                .state
                .streams
                .get_mut(*name)
                .ok_or_else(missing_stream)?
                .delete(v),
            ["STREAM", op @ ("LIST" | "NAMES")] => {
                only(v, &["offset", "subject"])?;
                let filter = text(v, "subject", "")?;
                if !filter.is_empty() && !subject::valid(filter) {
                    return Err(bad_request());
                }
                let names = *op == "NAMES";
                let limit = if names { 1024 } else { 256 };
                let list: Vec<_> = self
                    .state
                    .streams
                    .iter()
                    .filter(|(_, s)| {
                        filter.is_empty() || s.subjects().any(|p| subject::overlaps(p, filter))
                    })
                    .collect();
                let total = list.len();
                let offset = (int(v, "offset", 0)?.max(0) as usize).min(total);
                let data: Vec<Value> = list
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(name, s)| {
                        if names {
                            json!(name)
                        } else {
                            let mut x = s.info(now);
                            config::list_meta(&mut x);
                            x
                        }
                    })
                    .collect();
                Ok(json!({"total":total,"offset":offset,"limit":limit,"streams":data}))
            }
            ["CONSUMER", "CREATE", name, tail @ ..] => {
                self.configure_consumer(name, tail, v, false, now)
            }
            ["CONSUMER", "DURABLE", "CREATE", name, key] => {
                self.configure_consumer(name, &[key], v, true, now)
            }
            ["CONSUMER", "INFO", name, key] => {
                only(v, &[])?;
                let s = self.state.streams.get(*name).ok_or_else(missing_stream)?;
                Ok(s.consumers
                    .get(*key)
                    .ok_or_else(missing_consumer)?
                    .info(name, &s.messages, now))
            }
            ["CONSUMER", "DELETE", name, key] => {
                only(v, &[])?;
                let s = self
                    .state
                    .streams
                    .get_mut(*name)
                    .ok_or_else(missing_stream)?;
                s.consumers.remove(*key).ok_or_else(missing_consumer)?;
                Ok(json!({"success":true}))
            }
            ["CONSUMER", op @ ("LIST" | "NAMES"), name] => {
                only(v, &["offset"])?;
                let s = self.state.streams.get(*name).ok_or_else(missing_stream)?;
                let total = s.consumers.len();
                let names = *op == "NAMES";
                let limit = if names { 1024 } else { 256 };
                let offset = (int(v, "offset", 0)?.max(0) as usize).min(total);
                let data: Vec<Value> = s
                    .consumers
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(key, c)| {
                        if names {
                            json!(key)
                        } else {
                            let mut x = c.info(name, &s.messages, now);
                            config::list_meta(&mut x);
                            x
                        }
                    })
                    .collect();
                Ok(json!({"total":total,"offset":offset,"limit":limit,"consumers":data}))
            }
            _ => Err(bad_request()),
        }
    }
    fn configure_stream(&mut self, name: &str, v: &Value, create: bool, now: u64) -> Answer<Value> {
        let config = config::stream(name, v)?;
        #[cfg(target_os = "linux")]
        if self.store.is_go() {
            storage::go_file::check_stream(&self.state, name, &config)?;
        }
        self.state.configure_stream(name, config, create, now)
    }
}

impl State {
    pub(crate) fn configure_stream(
        &mut self,
        name: &str,
        config: Value,
        create: bool,
        now: u64,
    ) -> Answer<Value> {
        let mut stream = Stream::new(config, now);
        let streams = &mut self.streams;
        if let Some(source) = stream.config["mirror"]["name"].as_str() {
            let origin = streams
                .get(source)
                .ok_or_else(|| bad("local mirror source must exist"))?;
            if origin.config["mirror"].is_object() || origin.config["retention"] != "limits" {
                return Err(bad("mirror source must be a local limits stream"));
            }
        }
        if let Some(old) = streams.get(name) {
            if create && old.config != stream.config {
                return Err(err(
                    400,
                    10058,
                    "stream name already in use with a different configuration",
                ));
            }
            if old.config["mirror"] != stream.config["mirror"] {
                return Err(bad("mirror configuration cannot be changed"));
            }
            if old.config["retention"] != stream.config["retention"] {
                if old.config["retention"] == "workqueue"
                    || stream.config["retention"] == "workqueue"
                {
                    return Err(bad("stream configuration update can not change retention policy to/from workqueue"));
                }
                if streams.values().any(|m| m.config["mirror"]["name"] == name) {
                    return Err(bad("cannot change retention while stream is mirrored"));
                }
            }
            if old.file() != stream.file() {
                return Err(bad(
                    "stream configuration update can not change storage type",
                ));
            }
            if old.config["max_consumers"] != stream.config["max_consumers"] {
                return Err(bad(
                    "stream configuration update can not change MaxConsumers",
                ));
            }
            if old.config["allow_msg_ttl"] == true && stream.config["allow_msg_ttl"] != true {
                return Err(bad("message TTL status can not be disabled"));
            }
            for key in ["deny_delete", "deny_purge"] {
                if old.config[key] == true && stream.config[key] != true {
                    return Err(bad(&format!("cannot unset {key}")));
                }
            }
        } else if !create {
            return Err(missing_stream());
        }
        if streams.iter().any(|(n, s)| {
            n != name
                && s.subjects()
                    .any(|a| stream.subjects().any(|b| subject::overlaps(a, b)))
        }) {
            return Err(err(400, 10065, "subjects overlap with an existing stream"));
        }
        if let Some(old) = streams.remove(name) {
            let config = stream.config;
            stream = old;
            stream.config = config;
            if !create {
                stream.prune();
                stream.expire(now);
            }
        }
        let mut out = stream.info(now);
        if create {
            out["did_create"] = json!(true);
        }
        streams.insert(name.into(), stream);
        Ok(out)
    }
}

impl Engine {
    fn configure_consumer(
        &mut self,
        stream: &str,
        tail: &[&str],
        v: &Value,
        legacy: bool,
        now: u64,
    ) -> Answer<Value> {
        only(v, &["stream_name", "config", "action"])?;
        if v["stream_name"] != stream {
            return Err(err(
                400,
                10056,
                "stream name in subject does not match request",
            ));
        }
        let s = self
            .state
            .streams
            .get_mut(stream)
            .ok_or_else(missing_stream)?;
        let cfg = &v["config"];
        let durable = text(cfg, "durable_name", "")?;
        if legacy && durable.is_empty() {
            return Err(err(
                400,
                10018,
                "consumer expected to be durable but no durable name set",
            ));
        }
        let action = text(v, "action", "")?;
        if !matches!(action, "" | "create" | "update") {
            return Err(bad_request());
        }
        let generated = format!("R{now:x}");
        let default_name = if durable.is_empty() {
            &generated
        } else {
            durable
        };
        let key = tail
            .first()
            .copied()
            .unwrap_or(text(cfg, "name", default_name)?);
        let mut config = config::consumer(key, cfg)?;
        #[cfg(target_os = "linux")]
        if self.store.is_go() {
            storage::go_file::check_consumer(s, key, &config)?;
        }
        if s.config["retention"] == "workqueue" {
            check_workqueue(s, key, &config)?;
        }
        if config["deliver_subject"]
            .as_str()
            .is_some_and(|dest| s.matches(dest))
        {
            return Err(err(400, 10081, "consumer deliver subject forms a cycle"));
        }
        if tail.len() > 1 && config["filter_subject"] != tail[1..].join(".") {
            return Err(err(
                400,
                10131,
                "consumer filter subject does not match API subject",
            ));
        }
        if let Some(old) = s.consumers.get_mut(key) {
            // Upstream allows creation with a deadline, but ordinary
            // updates must preserve it. The dedicated API owns transitions.
            let existing = old.config["pause_until"].as_str().map(str::to_owned);
            pause::set(&mut config, existing);
            if old.config != config {
                if action == "create" {
                    return Err(err(400, 10148, "consumer already exists"));
                }
                for k in [
                    "deliver_policy",
                    "opt_start_seq",
                    "ack_policy",
                    "durable_name",
                    "deliver_subject",
                ] {
                    if old.config[k] != config[k] {
                        return Err(bad(
                            "consumer update cannot change delivery or acknowledgment policy",
                        ));
                    }
                }
                if start_time::nanos(&old.config["opt_start_time"])
                    != start_time::nanos(&config["opt_start_time"])
                {
                    return Err(start_time::immutable_error());
                }
                if old.config["replay_policy"] != config["replay_policy"] {
                    return Err(err(500, 10012, "replay policy can not be updated"));
                }
                old.replace_config(config, now);
            }
            return Ok(old.info(stream, &s.messages, now));
        }
        if action == "update" {
            return Err(err(400, 10149, "consumer does not exist"));
        }
        let max = s.config["max_consumers"]
            .as_u64()
            .filter(|n| *n > 0)
            .unwrap_or(crate::DEFAULT_MAX_CONSUMERS);
        if s.consumers.len() as u64 >= max {
            return Err(err(400, 10026, "maximum consumers limit reached"));
        }
        let consumer = Consumer::new(config, s, now);
        let out = consumer.info(stream, &s.messages, now);
        s.consumers.insert(key.into(), consumer);
        Ok(out)
    }
}

fn filter_list(config: &Value) -> Vec<&str> {
    if let Some(s) = config["filter_subject"].as_str() {
        return vec![s];
    }
    config["filter_subjects"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}
fn check_workqueue(stream: &Stream, key: &str, cfg: &Value) -> Answer<()> {
    if cfg["ack_policy"] == "none" && !cfg["deliver_subject"].is_string() {
        return Err(err(
            400,
            10084,
            "consumer in pull mode requires explicit ack policy on workqueue stream",
        ));
    }
    if cfg["ack_policy"] != "explicit" {
        return Err(err(400, 10098, "workqueue stream requires explicit ack"));
    }
    if cfg["deliver_policy"] != "all" {
        return Err(err(
            400,
            10101,
            "consumer must be deliver all on workqueue stream",
        ));
    }
    let selected = filter_list(cfg);
    for (name, consumer) in &stream.consumers {
        if name == key {
            continue;
        }
        if selected.is_empty() {
            return Err(err(
                400,
                10099,
                "multiple non-filtered consumers not allowed on workqueue stream",
            ));
        }
        let existing = filter_list(&consumer.config);
        if existing.is_empty()
            || selected
                .iter()
                .any(|a| existing.iter().any(|b| subject::overlaps(a, b)))
        {
            return Err(err(
                400,
                10100,
                "filtered consumer not unique on workqueue stream",
            ));
        }
    }
    Ok(())
}
