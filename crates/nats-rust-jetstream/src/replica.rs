// SPDX-License-Identifier: Apache-2.0
//! Deterministic application state for an opt-in host, not a consensus protocol.
//! The host orders commands and persists the new image with its applied log ID
//! before returning a reply. This module neither elects a leader nor sends ACKs.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Create {
        name: String,
        config: Value,
    },
    Publish {
        subject: String,
        headers: Vec<u8>,
        payload: Vec<u8>,
    },
    Info {
        name: String,
    },
    Get {
        name: String,
        sequence: u64,
    },
}

// Host-side ingress disposition only; never part of the durable log.
pub enum IngressReply {
    Handled(Result<Value, Value>),
    CoreOnly,
    Unresolved,
}

#[derive(Clone, Debug, Default)]
pub struct Replica {
    catalog: bool,
    clock: u64,
    state: State,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    version: u8,
    clock: u64,
    state: State,
}

// Only application subjects participate in the catalog. Keep protocol and
// private reply namespaces out even through wildcard expansion.
fn catalog_pattern(pattern: &str) -> bool {
    let first = pattern.split('.').next().unwrap_or_default();
    subject::valid(pattern) && !first.starts_with('$')
        && !matches!(first, "*" | ">" | "_INBOX" | "_R_")
}
pub fn catalog_data_subject(s: &str) -> bool {
    catalog_pattern(s) && !s.contains(['*', '>'])
}

/// Immutable subjects of locally applied streams. A match can disambiguate
/// a failed publish from Core RPC. It never proves that a write can succeed.
#[derive(Clone, Default)]
pub struct CatalogSubjects(std::sync::Arc<[String]>);

impl CatalogSubjects {
    pub fn matches(&self, name: &str) -> bool {
        catalog_data_subject(name) && self.0.iter().any(|p| subject::matches(p, name))
    }
}

fn profile(catalog: bool, name: &str, config: &Value) -> Answer<Value> {
    if catalog
        && !config["subjects"].as_array().is_some_and(|patterns| {
            !patterns.is_empty()
                && patterns.iter().all(|p| p.as_str().is_some_and(catalog_pattern))
        })
    {
        return Err(err(400, 10052, "catalog requires non-reserved application subject patterns"));
    }
    let c = config::stream_profile(name, config, 3)?;
    if c["storage"] != "file"
        || c["retention"] != "limits"
        || c["allow_msg_ttl"] != false
        || c["max_age"] != 0
        || c.get("mirror").is_some()
        || c.get("subject_transform").is_some()
        || c["no_ack"] == true
        || !c["subjects"].as_array().is_some_and(|v| {
            !v.is_empty()
                && v.iter().all(|s| s.as_str().is_some_and(|x|
                    if catalog { catalog_pattern(x) } else { x.starts_with("events.") }))
        })
    {
        return Err(bad(if catalog { "expected R3 file limits stream on application subjects" }
            else { "expected R3 file limits stream on events.*" }));
    }
    Ok(c)
}

impl Replica {
    pub fn catalog() -> Self { Self { catalog: true, ..Self::default() } }
    pub fn is_catalog(&self) -> bool { self.catalog }
    pub fn catalog_matches(&self, subject: &str) -> bool {
        self.catalog && catalog_data_subject(subject)
            && self.state.streams.values().any(|s| s.matches(subject))
    }
    pub fn catalog_subjects(&self) -> CatalogSubjects {
        if !self.catalog {
            return CatalogSubjects::default();
        }
        CatalogSubjects(
            self.state.streams.values().flat_map(|s| s.subjects()).map(str::to_owned).collect()
        )
    }

    /// Only the host can bind this opaque image to an applied position.
    pub fn checkpoint(&self) -> io::Result<Vec<u8>> {
        serde_json::to_vec(&Image {
            version: if self.catalog { 2 } else { 1 },
            clock: self.clock,
            state: self.state.clone(),
        })
        .map_err(io::Error::other)
    }

    pub fn restore(bytes: &[u8]) -> io::Result<Self> {
        let Image {
            version,
            clock,
            state,
        } = serde_json::from_slice(bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "incompatible R3 checkpoint");
        let catalog = match version {
            1 => false,
            2 => true,
            _ => return Err(invalid()),
        };
        let mut subjects: Vec<&str> = Vec::new();
        for (name, stream) in &state.streams {
            if !profile(catalog, name, &stream.config).is_ok_and(|c| c == stream.config)
                || !stream.consumers.is_empty()
                || stream.created > clock
                || stream.last_time > clock
                || stream.messages.iter().any(|(&seq, m)| {
                    seq == 0
                        || seq > stream.seq
                        || m.time > clock
                        || !subject::valid(&m.subject)
                        || m.subject.contains(['*', '>'])
                        || !stream.matches(&m.subject)
                })
                || stream
                    .dedup
                    .values()
                    .any(|&(seq, time)| seq == 0 || seq > stream.seq || time > clock)
            {
                return Err(invalid());
            }
            for pattern in stream.subjects() {
                if subjects.iter().any(|p| subject::overlaps(p, pattern)) {
                    return Err(invalid());
                }
                subjects.push(pattern);
            }
        }
        Ok(Self { catalog, clock, state })
    }

    /// Caller supplies the replicated clock, not a local time or a timer.
    pub fn apply(&mut self, proposed_ns: u64, command: &Command) -> Result<Value, Value> {
        self.clock = self.clock.max(proposed_ns);
        let now = self.clock;
        self.state.expire(now);
        match command {
            Command::Create { name, config } => {
                self.state
                    .configure_stream(name, profile(self.catalog, name, config)?, true, now)
            }
            Command::Publish {
                subject,
                headers,
                payload,
            } => {
                if !subject::valid(subject) || subject.contains(['*', '>']) {
                    return Err(bad("invalid subject"));
                }
                let stream = self
                    .state
                    .streams
                    .values_mut()
                    .find(|s| s.matches(subject))
                    .ok_or_else(|| err(503, 10077, "no matching stream"))?;
                stream.append(subject, headers, payload, now)
            }
            Command::Info { name } => self
                .state
                .streams
                .get(name)
                .map(|s| s.info(now))
                .ok_or_else(|| err(404, 10059, "stream not found")),
            Command::Get { name, sequence } => {
                let stream = self
                    .state
                    .streams
                    .get(name)
                    .ok_or_else(|| err(404, 10059, "stream not found"))?;
                let (seq, record) = stream.lookup(&json!({"seq":sequence}))?;
                Ok(json!({"message":record.as_json(seq)}))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn create() -> Command {
        Command::Create {
            name: "E".into(),
            config: json!({"name":"E","num_replicas":3,"storage":"file","subjects":["events.*"]}),
        }
    }
    fn publish() -> Command {
        Command::Publish {
            subject: "events.a".into(),
            headers: b"NATS/1.0\r\nNats-Msg-Id: first\r\n\r\n".to_vec(),
            payload: vec![0, 255],
        }
    }

    #[test]
    fn rejects_other_profiles_and_overlapping_stream() {
        let mut app = Replica::default();
        app.apply(10, &create()).unwrap();
        let orig = app.checkpoint().unwrap();
        for config in [
            json!({"name":"S","num_replicas":1,"subjects":["events.b.x"]}),
            json!({"name":"S","num_replicas":3,"storage":"memory","subjects":["events.b.x"]}),
            json!({"name":"S","num_replicas":3,"subjects":["events.a"]}),
            json!({"name":"S","num_replicas":3,"subjects":["other.*"]}),
        ] {
            assert!(app
                .apply(
                    10,
                    &Command::Create {
                        name: "S".into(),
                        config
                    }
                )
                .is_err());
            assert_eq!(app.checkpoint().unwrap(), orig);
        }
    }

    #[test]
    fn dedup_expires_at_committed_time() {
        let mut app = Replica::default();
        app.apply(10, &create()).unwrap();
        app.apply(20, &publish()).unwrap();
        let mut app = Replica::restore(&app.checkpoint().unwrap()).unwrap();
        let expiry = 20 + 120_000_000_000;
        assert_eq!(
            app.apply(expiry - 1, &publish()).unwrap()["duplicate"],
            true
        );
        assert_eq!(app.apply(expiry, &publish()).unwrap()["seq"], 2);
        assert_eq!(app.apply(expiry - 5, &publish()).unwrap()["seq"], 2);
    }

    #[test]
    fn wrong_version_or_profile_refused() {
        let mut app = Replica::default();
        app.apply(10, &create()).unwrap();
        let mut image: Value = serde_json::from_slice(&app.checkpoint().unwrap()).unwrap();
        image["version"] = json!(3);
        assert!(Replica::restore(&serde_json::to_vec(&image).unwrap()).is_err());
        image["version"] = json!(1);
        image["state"]["streams"]["E"]["config"]["num_replicas"] = json!(1);
        assert!(Replica::restore(&serde_json::to_vec(&image).unwrap()).is_err());
    }

    #[test]
    fn catalog_has_disjoint_streams_and_versioned_recovery() {
        let mut app = Replica::catalog();
        let create = |name: &str, pattern: &str| Command::Create {
            name: name.into(),
            config: json!({"name": name, "storage":"file", "num_replicas":3,"subjects":[pattern]}),
        };
        let put = |subject: &str, payload: u8| Command::Publish {
            subject: subject.into(),
            payload: vec![payload],
            headers: b"NATS/1.0\r\nNats-Msg-Id: same\r\n\r\n".to_vec(),
        };
        app.apply(10, &create("CASE", "orders.>")).unwrap();
        app.apply(10, &create("RETURNS", "returns.*")).unwrap();
        assert!(app.catalog_matches("orders.a") && app.catalog_matches("returns.a"));
        assert!(!app.catalog_matches("orders") && !app.catalog_matches("other.a"));
        assert!(!app.catalog_matches("$JS.API.STREAM.INFO.CASE"));
        let a = app.apply(20, &put("orders.a", 1)).unwrap();
        let b = app.apply(20, &put("returns.b", 2)).unwrap();
        assert_eq!((a["stream"].as_str(), b["stream"].as_str()), (Some("CASE"), Some("RETURNS")));
        assert_eq!(a["seq"], 1);
        assert_eq!(b["seq"], 1);
        let before = app.checkpoint().unwrap();
        for (name, pattern) in [("OVERLAP","orders.*"), ("RSV","_INBOX.>"), ("WIDE","*.>"), ("SYS","$SYS.>")] {
            assert!(app.apply(20, &create(name, pattern)).is_err());
        }
        assert_eq!(app.checkpoint().unwrap(), before);
        let mut recovered = Replica::restore(&before).unwrap();
        assert!(recovered.is_catalog());
        assert!(recovered.catalog_matches("returns.b"));
        assert_eq!(recovered.apply(20, &put("returns.b", 3)).unwrap()["duplicate"], true);
        let mut incorrectly_downgraded: Value = serde_json::from_slice(&before).unwrap();
        incorrectly_downgraded["version"] = json!(1);
        assert!(Replica::restore(&serde_json::to_vec(&incorrectly_downgraded).unwrap()).is_err());
    }

    #[test]
    fn committed_replay() {
        let mut app = Replica::default();
        let create = create();
        if let Command::Create { config, .. } = &create {
            assert!(config::stream("E", config).is_err());
        }
        assert_eq!(
            app.apply(100, &create).unwrap()["config"]["num_replicas"],
            3
        );
        let publish = publish();
        assert_eq!(app.apply(90, &publish).unwrap()["seq"], 1);
        let image = app.checkpoint().unwrap();
        let mut recovered: Replica = Replica::restore(&image).unwrap();
        assert_eq!(recovered.apply(101, &publish).unwrap()["duplicate"], true);
        let get = Command::Get {
            name: "E".into(),
            sequence: 1,
        };
        let msg = recovered.apply(102, &get).unwrap();
        assert_eq!(msg["message"]["data"], "AP8=");
        assert_eq!(msg["message"]["time"], timestamp(100));
        assert_eq!(app.apply(102, &get).unwrap(), msg);
        assert_eq!(app.checkpoint().unwrap(), recovered.checkpoint().unwrap());
    }
}
