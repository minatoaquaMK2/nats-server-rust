// SPDX-License-Identifier: Apache-2.0
use crate::{bad, err, json, subject, Answer, Value};
pub(crate) fn only(v: &Value, allowed: &[&str]) -> Answer<()> {
    let map = v.as_object().ok_or_else(|| bad("expected JSON object"))?;
    for k in map.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(bad(&format!("unsupported option: {k}")));
        }
    }
    Ok(())
}
pub(crate) fn int(v: &Value, k: &str, default: i64) -> Answer<i64> {
    if v.get(k).is_none() {
        return Ok(default);
    }
    v[k].as_i64()
        .ok_or_else(|| bad(&format!("expected integer: {k}")))
}
pub(crate) fn text<'a>(v: &'a Value, k: &str, default: &'a str) -> Answer<&'a str> {
    if v.get(k).is_none() {
        return Ok(default);
    }
    v[k].as_str()
        .ok_or_else(|| bad(&format!("expected string: {k}")))
}
pub(crate) fn flag(v: &Value, k: &str) -> Answer<bool> {
    if v.get(k).is_none() {
        return Ok(false);
    }
    v[k].as_bool()
        .ok_or_else(|| bad(&format!("expected boolean: {k}")))
}
fn section(v: &Value, k: &str) -> Answer<Vec<String>> {
    let Some(list) = v.get(k) else {
        return Ok(Vec::new());
    };
    let a = list
        .as_array()
        .ok_or_else(|| bad("expected subject list"))?;
    let mut ret: Vec<String> = Vec::new();
    for item in a {
        let s = item
            .as_str()
            .filter(|x| subject::valid(x))
            .ok_or_else(|| bad("invalid subject"))?;
        for prev in &ret {
            if subject::overlaps(prev, s) {
                return Err(bad(&format!("subject \"{prev}\" overlaps with \"{s}\"")));
            }
        }
        ret.push(s.into());
    }
    Ok(ret)
}
fn meta(input: &Value, output: &mut Value) -> Answer<()> {
    if let Some(m) = input.get("metadata") {
        if !m.is_object() || !m.as_object().unwrap().values().all(Value::is_string) {
            return Err(bad("expected string metadata"));
        }
        output["metadata"] = m.clone();
    } else {
        output["metadata"] = json!({});
    }
    output["metadata"]["_nats.req.level"] = json!("0");
    output["metadata"]["_nats.level"] = json!("5");
    output["metadata"]["_nats.ver"] = json!("2.15.4");
    let desc = text(input, "description", "")?;
    if !desc.is_empty() {
        output["description"] = json!(desc);
    }
    Ok(())
}
pub(crate) fn list_meta(info: &mut Value) {
    if let Some(map) = info["config"]["metadata"].as_object_mut() {
        map.remove("_nats.ver");
        map.remove("_nats.level");
    }
}
pub(crate) fn stream(name: &str, v: &Value) -> Answer<Value> {
    stream_profile(name, v, 1)
}
pub(crate) fn stream_profile(name: &str, v: &Value, replicas: u8) -> Answer<Value> {
    only(
        v,
        &[
            "name",
            "subjects",
            "retention",
            "first_seq",
            "subject_transform",
            "mirror",
            "max_consumers",
            "max_msgs",
            "max_bytes",
            "max_age",
            "max_msgs_per_subject",
            "max_msg_size",
            "discard",
            "storage",
            "num_replicas",
            "duplicate_window",
            "compression",
            "allow_direct",
            "mirror_direct",
            "sealed",
            "deny_delete",
            "deny_purge",
            "allow_rollup_hdrs",
            "consumer_limits",
            "allow_msg_ttl",
            "metadata",
            "description",
            "no_ack",
            "discard_new_per_subject",
        ],
    )?;
    if v["name"] != name {
        return Err(err(
            400,
            10056,
            "stream name in subject does not match request",
        ));
    }
    if !subject::valid_name(name) {
        return Err(bad("invalid stream name"));
    }
    let mut subs = section(v, "subjects")?;
    let mirror = v.get("mirror");
    if let Some(m) = mirror {
        only(m, &["name"])?;
        let source = text(m, "name", "")?;
        if !subject::valid_name(source) {
            return Err(bad("invalid mirror source"));
        }
        if source == name {
            return Err(bad("detected cycle"));
        }
        if !subs.is_empty() {
            return Err(err(400, 10034, "stream mirrors can not contain subjects"));
        }
        for key in ["subject_transform", "first_seq"] {
            if v.get(key).is_some() {
                return Err(bad(&format!("unsupported mirror option: {key}")));
            }
        }
    }
    if mirror.is_none() && subs.is_empty() {
        subs.push(name.to_string());
    }
    let no_ack = flag(v, "no_ack")?;
    if subs.iter().any(|x| x == ">") && !no_ack {
        return Err(bad("capturing all subjects requires no-ack to be true"));
    }
    for k in ["mirror_direct", "sealed"] {
        if flag(v, k)? {
            return Err(bad(&format!("unsupported option: {k}")));
        }
    }
    if v.get("consumer_limits").is_some() && v["consumer_limits"] != json!({}) {
        return Err(bad("unsupported consumer_limits"));
    }
    let retention = text(v, "retention", "limits")?;
    if !matches!(retention, "limits" | "interest" | "workqueue") {
        return Err(bad("unsupported retention policy"));
    }
    if text(v, "compression", "none")? != "none" {
        return Err(bad("unsupported stream compression"));
    }
    let storage = text(v, "storage", "file")?;
    if !matches!(storage, "memory" | "file") {
        return Err(bad("invalid storage"));
    }
    let discard = text(v, "discard", "old")?;
    if !matches!(discard, "new" | "old") {
        return Err(bad("invalid discard policy"));
    }
    let requested = int(v, "num_replicas", 1)?;
    if replicas == 3 && requested != 3 {
        return Err(err(400, 10074, "expected three replicas"));
    }
    if replicas == 1 && !matches!(requested, 0 | 1) {
        return Err(err(
            500,
            10074,
            "replicas > 1 not supported in non-clustered mode",
        ));
    }
    let age = int(v, "max_age", 0)?;
    if age < 0 || (age > 0 && age < 1_000_000) {
        return Err(bad("max age needs to be >= 1ms"));
    }
    let mut window = int(v, "duplicate_window", 0)?;
    if window == 0 {
        window = if age > 0 {
            age.min(120_000_000_000)
        } else {
            120_000_000_000
        };
    }
    if window < 0 || (age > 0 && window > age) {
        return Err(bad("duplicates window can not be larger then max age"));
    }
    let mut x = json!({
        "name": name, "subjects": subs, "retention": retention, "max_age": age,
        "discard": discard, "storage": storage, "num_replicas": replicas,
        "duplicate_window": window, "compression": "none",
        "allow_direct": flag(v,"allow_direct")?, "mirror_direct": false, "sealed": false,
        "deny_delete": flag(v,"deny_delete")?, "deny_purge": flag(v,"deny_purge")?,
        "allow_rollup_hdrs": flag(v,"allow_rollup_hdrs")?, "consumer_limits": {},
        "allow_msg_ttl": flag(v,"allow_msg_ttl")?
    });
    if let Some(m) = mirror {
        if retention != "limits" || discard != "old" {
            return Err(bad("mirror requires limits retention and discard old"));
        }
        x.as_object_mut().unwrap().remove("subjects");
        x["mirror"] = m.clone();
    }
    if let Some(t) = v.get("subject_transform") {
        crate::transform::validate(t)?;
        x["subject_transform"] = t.clone();
    }
    if let Some(n) = v.get("first_seq") {
        let start = n.as_u64().ok_or_else(|| bad("invalid first sequence"))?;
        if start > 0 {
            x["first_seq"] = json!(start);
        }
    }
    for k in [
        "max_msgs",
        "max_bytes",
        "max_consumers",
        "max_msgs_per_subject",
        "max_msg_size",
    ] {
        let n = int(v, k, -1)?;
        if n < -1 {
            return Err(bad(&format!("invalid limit: {k}")));
        }
        x[k] = json!(if n == 0 { -1 } else { n });
    }
    if flag(v, "discard_new_per_subject")? {
        if discard != "new" || x["max_msgs_per_subject"].as_i64().unwrap() <= 0 {
            return Err(bad(
                "discard new per subject requires a positive per-subject limit and discard new",
            ));
        }
        x["discard_new_per_subject"] = json!(true);
    }
    if no_ack {
        x["no_ack"] = json!(true);
    }
    if x["deny_purge"] == true && x["allow_rollup_hdrs"] == true {
        return Err(bad("roll-ups require the purge permission"));
    }
    meta(v, &mut x)?;
    Ok(x)
}
pub(crate) fn consumer(name: &str, v: &Value) -> Answer<Value> {
    consumer_profile(name, v, 1)
}

pub(crate) fn consumer_profile(name: &str, v: &Value, replicas: u8) -> Answer<Value> {
    only(
        v,
        &[
            "name",
            "durable_name",
            "description",
            "deliver_subject",
            "deliver_policy",
            "opt_start_seq",
            "opt_start_time",
            "ack_policy",
            "ack_wait",
            "backoff",
            "max_deliver",
            "filter_subject",
            "filter_subjects",
            "replay_policy",
            "idle_heartbeat",
            "flow_control",
            "max_waiting",
            "max_ack_pending",
            "headers_only",
            "num_replicas",
            "metadata",
            "pause_until",
            "inactive_threshold",
            "max_batch",
            "max_expires",
            "max_bytes",
            "mem_storage",
        ],
    )?;
    if !subject::valid_name(name) {
        return Err(bad("invalid consumer name"));
    }
    for key in ["name", "durable_name"] {
        let given = text(v, key, "")?;
        if !given.is_empty() && given != name {
            return Err(err(
                400,
                10017,
                "consumer name in subject does not match durable name in request",
            ));
        }
    }
    let durable = !text(v, "durable_name", "")?.is_empty();
    let push = text(v, "deliver_subject", "")?;
    if !push.is_empty() {
        if !subject::valid(push) || push.contains(['*', '>']) {
            return Err(err(400, 10079, "consumer deliver subject has wildcards"));
        }
        for key in ["max_waiting", "max_batch", "max_expires", "max_bytes"] {
            if int(v, key, 0)? != 0 {
                return Err(bad("push consumer does not support pull request limits"));
            }
        }
    }
    let policy = text(v, "ack_policy", "none")?;
    if !matches!(policy, "none" | "all" | "explicit") {
        return Err(err(400, 10181, "consumer ack policy invalid"));
    }
    let delivery = text(v, "deliver_policy", "all")?;
    if !matches!(
        delivery,
        "all" | "last" | "new" | "by_start_sequence" | "by_start_time" | "last_per_subject"
    ) {
        return Err(bad("unsupported delivery policy"));
    }
    let seq = int(v, "opt_start_seq", 0)?;
    let start_at = crate::start_time::canonical(&v["opt_start_time"])?;
    if delivery == "by_start_time" {
        if start_at.is_none() {
            return Err(err(400, 10094, "consumer delivery policy is deliver by start time, but optional start time is not set"));
        }
        if seq != 0 {
            return Err(err(400, 10094, "consumer delivery policy is deliver by start time, but optional start start sequence is also set"));
        }
    } else {
        if (delivery == "by_start_sequence") != (seq > 0) || seq < 0 {
            return Err(bad("invalid start sequence"));
        }
        if start_at.is_some() {
            let display = delivery.replace('_', " ");
            return Err(err(
                400,
                10094,
                &format!(
                "consumer delivery policy is deliver {display}, but optional start time is also set"
            ),
            ));
        }
    }
    let replay = text(v, "replay_policy", "instant")?;
    if !matches!(replay, "instant" | "original") {
        return Err(bad("unsupported replay policy"));
    }
    let heartbeat = int(v, "idle_heartbeat", 0)?;
    let fc = flag(v, "flow_control")?;
    let mem = flag(v, "mem_storage")?;
    if heartbeat != 0 && push.is_empty() {
        return Err(err(
            400,
            10088,
            "consumer idle heartbeat requires a push based consumer",
        ));
    }
    if fc && push.is_empty() {
        return Err(err(
            400,
            10089,
            "consumer flow control requires a push based consumer",
        ));
    }
    if fc && heartbeat == 0 {
        return Err(err(
            400,
            10108,
            "consumer with flow control also needs heartbeats",
        ));
    }
    if heartbeat != 0 && heartbeat < 100_000_000 {
        return Err(err(
            400,
            10083,
            "consumer idle heartbeat needs to be >= 100ms",
        ));
    }
    if mem && durable {
        return Err(bad("durable mem_storage consumers not supported"));
    }
    let requested = int(v, "num_replicas", 0)?;
    if !matches!((replicas, requested), (1, 0 | 1) | (3, 3)) {
        return Err(bad("unsupported consumer replica count"));
    }
    let single = text(v, "filter_subject", "")?;
    let many = section(v, "filter_subjects")?;
    if !single.is_empty() && (!subject::valid(single) || !many.is_empty()) {
        return Err(bad("invalid or conflicting filter subjects"));
    }
    let mut x = json!({"name":name,"deliver_policy":delivery,"ack_policy":policy,"max_deliver":-1,"replay_policy":replay,"max_waiting":512,"num_replicas":requested});
    if !push.is_empty() {
        x.as_object_mut().unwrap().remove("max_waiting");
        x["deliver_subject"] = json!(push);
        if heartbeat > 0 {
            x["idle_heartbeat"] = json!(heartbeat);
        }
        if fc {
            x["flow_control"] = json!(true);
        }
    }
    if mem {
        x["mem_storage"] = json!(true);
    }
    if delivery == "last_per_subject" && single.is_empty() && many.is_empty() {
        return Err(err(400,10094,"consumer delivery policy is deliver last per subject, but optional filter subject is not set"));
    }
    if durable {
        x["durable_name"] = json!(name);
    }
    if !single.is_empty() {
        x["filter_subject"] = json!(single);
    }
    if !many.is_empty() {
        x["filter_subjects"] = json!(many);
    }
    if seq > 0 {
        x["opt_start_seq"] = json!(seq);
    }
    if let Some(start_at) = start_at {
        x["opt_start_time"] = json!(start_at);
    }
    if flag(v, "headers_only")? {
        x["headers_only"] = json!(true);
    }
    if !durable {
        x["inactive_threshold"] = json!(5_000_000_000u64);
    }
    if policy != "none" {
        x["ack_wait"] = json!(30_000_000_000u64);
        x["max_ack_pending"] = json!(1000);
    }
    let schedule = crate::backoff::from_value(&v["backoff"])?;
    for k in [
        "ack_wait",
        "max_deliver",
        "max_waiting",
        "max_ack_pending",
        "inactive_threshold",
        "max_batch",
        "max_expires",
        "max_bytes",
    ] {
        let n = int(v, k, 0)?;
        // A valid timeout schedule overrides the raw AckWait, including
        // its defaulting and ordinary numeric range check.
        if k == "ack_wait" && !schedule.is_empty() {
            continue;
        }
        if n < 0 && !(n == -1 && matches!(k, "max_deliver" | "max_ack_pending")) {
            return Err(bad(&format!("invalid {k}")));
        }
        if n != 0 {
            x[k] = json!(n);
        }
    }
    crate::backoff::set(&mut x, schedule)?;
    if policy == "none" && x.get("max_ack_pending").is_some() {
        return Err(bad("consumer requires ack policy for max ack pending"));
    }
    meta(v, &mut x)?;
    crate::pause::set(&mut x, crate::pause::canonical(&v["pause_until"])?);
    Ok(x)
}
