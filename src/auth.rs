//! Credentials and least-privilege account permissions. No secret is in a
//! Principal; that is the only object retained in the per-client session.
use crate::{fields::*, proto::Connect, subject};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use nats_conf::{Map, Value as V};
use nkeys::KeyPair;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
pub const DEFAULT_ACCOUNT: &str = "$G";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Listener {
    Tcp,
    WebSocket,
    Mqtt,
}

impl Listener {
    fn parse(s: &str) -> Res<Self> {
        match s.to_ascii_uppercase().as_str() {
            "STANDARD" => Ok(Self::Tcp),
            "WEBSOCKET" => Ok(Self::WebSocket),
            "MQTT" => Ok(Self::Mqtt),
            _ => Err("unsupported allowed_connection_types value".into()),
        }
    }
}

/// Durable MQTT metadata records the source of authority but never a
/// credential. Older snapshots are inherited policy, not listener overrides.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Authority {
    #[default]
    Inherited,
    ListenerCredentials,
    ListenerGuest,
}
impl Authority {
    pub fn is_inherited(&self) -> bool {
        *self == Self::Inherited
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct Auth {
    pub token: Option<String>,
    pub users: BTreeMap<String, Login>,
    pub anonymous: Option<String>,
    pub challenge: bool,
    /// Go distinguishes a standalone global username/password from
    /// authorization.users and named-account user lists.
    pub simple_user: bool,
}
#[derive(Clone, PartialEq, Eq)]
pub struct Login {
    pub secret: String,
    pub nkey: bool,
    pub identity: Arc<Principal>,
    pub allowed: Option<BTreeSet<Listener>>,
}

impl Login {
    pub fn permits(&self, listener: Listener) -> bool {
        self.allowed
            .as_ref()
            .is_none_or(|allowed| allowed.contains(&listener))
    }
}
#[derive(Clone, PartialEq, Eq)]
pub struct Principal {
    pub account: String,
    pub name: String,
    pub permissions: Permissions,
}
impl Default for Principal {
    fn default() -> Self {
        Self {
            account: DEFAULT_ACCOUNT.into(),
            name: String::new(),
            permissions: Default::default(),
        }
    }
}
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Permissions {
    pub publish: Policy,
    pub subscribe: Policy,
    pub response: Option<(usize, Duration)>,
}
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Policy {
    allow: Option<Vec<Rule>>,
    deny: Vec<Rule>,
}
#[derive(Clone, PartialEq, Eq)]
struct Rule {
    pattern: String,
    queue: Option<String>,
}
impl Rule {
    fn fits(&self, s: &str, q: Option<&str>) -> bool {
        subject::subset(s, &self.pattern)
            && self.queue.as_deref().map_or(true, |want| {
                q.is_some_and(|actual| subject::matches(want, actual))
            })
    }
    fn parse(v: &V, queues: bool) -> Res<Vec<Self>> {
        strings(v)?
            .into_iter()
            .map(|s| {
                let mut t = s.split_ascii_whitespace();
                let pattern = t.next().unwrap_or("");
                let q = t.next();
                if !subject::valid(pattern, false)
                    || q.is_some_and(|x| !queues || !subject::valid(x, false))
                    || t.next().is_some()
                {
                    return Err(format!("invalid subject permission {s:?}"));
                }
                Ok(Self {
                    pattern: pattern.into(),
                    queue: q.map(str::to_string),
                })
            })
            .collect()
    }
}
impl Policy {
    pub fn allowed(&self, s: &str, q: Option<&str>) -> bool {
        self.allow
            .as_ref()
            .map_or(true, |a| a.iter().any(|r| r.fits(s, q)))
            && !self.denied(s, q)
    }
    pub fn denied(&self, s: &str, q: Option<&str>) -> bool {
        self.deny.iter().any(|r| r.fits(s, q))
    }
    fn parse(v: &V, queues: bool) -> Res<Self> {
        if let V::Map(m) = v {
            check(m, &["allow", "deny"])?;
            let allow = field(m, &["allow"])
                .map(|v| Rule::parse(v, queues))
                .transpose()?;
            let deny = field(m, &["deny"])
                .map(|v| Rule::parse(v, queues))
                .transpose()?
                .unwrap_or_default();
            Ok(Self { allow, deny })
        } else {
            Ok(Self {
                allow: Some(Rule::parse(v, queues)?),
                deny: Vec::new(),
            })
        }
    }
}
impl Permissions {
    pub fn parse(v: &V) -> Res<Self> {
        let m = object(v)?;
        check(
            m,
            &[
                "publish",
                "pub",
                "subscribe",
                "sub",
                "allow_responses",
                "response",
                "responses",
            ],
        )?;
        let mut result = Self::default();
        if let Some(v) = field(m, &["pub", "publish"]) {
            result.publish = Policy::parse(v, false)?
        }
        if let Some(v) = field(m, &["sub", "subscribe"]) {
            result.subscribe = Policy::parse(v, true)?
        }
        if let Some(v) = field(m, &["allow_responses", "response", "responses"]) {
            let mut max = 1;
            let mut ttl = Duration::from_secs(120);
            if let V::Map(m) = v {
                check(m, &["max", "max_msgs", "ttl", "expires"])?;
                if let Some(n) = field(m, &["max", "max_msgs"]) {
                    max = number(n)?.max(1)
                }
                if let Some(t) = field(m, &["ttl", "expires"]) {
                    ttl = duration(t)?
                }
            } else if !boolean(v)? {
                return Ok(result);
            }
            result.response = Some((max, ttl));
            result.publish.allow.get_or_insert_with(Vec::new);
        }
        Ok(result)
    }
}
fn verify_secret(secret: &str, given: &str) -> bool {
    if secret.starts_with("$2") {
        return bcrypt::verify(given, secret).unwrap_or(false);
    }
    bool::from(secret.as_bytes().ct_eq(given.as_bytes()))
}
impl Auth {
    pub fn required(&self) -> bool {
        self.token.is_some() || !self.users.is_empty()
    }
    pub fn has_user_list(&self) -> bool {
        !self.users.is_empty() && (!self.simple_user || self.users.len() != 1)
    }
    pub fn user(&mut self, m: &Map, account: &str, defaults: &Permissions) -> Res<()> {
        check(
            m,
            &[
                "user",
                "username",
                "pass",
                "password",
                "permissions",
                "permission",
                "nkey",
                "allowed_connection_types",
                "connection_types",
                "clients",
            ],
        )?;
        let nkey = field(m, &["nkey"]).is_some();
        let name = required(m, &["user", "username", "nkey"])?;
        let secret = field(m, &["pass", "password"])
            .map(text)
            .transpose()?
            .unwrap_or_default();
        if nkey {
            if !name.starts_with('U')
                || KeyPair::from_public_key(&name).is_err()
                || !secret.is_empty()
                || field(m, &["user", "username"]).is_some()
            {
                return Err("invalid user nkey configuration".into());
            }
            self.challenge = true;
        }
        let permissions = field(m, &["permission", "permissions"])
            .map(Permissions::parse)
            .transpose()?
            .unwrap_or_else(|| defaults.clone());
        let mut scopes = m.iter().filter(|(k, _)| {
            ["allowed_connection_types", "connection_types", "clients"]
                .iter()
                .any(|a| k.eq_ignore_ascii_case(a))
        });
        let allowed = scopes
            .next()
            .map(|(_, v)| -> Res<BTreeSet<Listener>> {
                let mut types = BTreeSet::new();
                for entry in array(v)? {
                    let V::String(name) = entry else {
                        return Err("allowed_connection_types requires strings".into());
                    };
                    if !types.insert(Listener::parse(name)?) {
                        return Err("duplicate allowed_connection_types value".into());
                    }
                }
                if types.is_empty() {
                    return Err("allowed_connection_types cannot be empty".into());
                }
                Ok(types)
            })
            .transpose()?;
        if scopes.next().is_some() {
            return Err("duplicate allowed_connection_types field".into());
        }
        self.add(name.clone(), secret, nkey, account, permissions)?;
        if let Some(login) = self.users.get_mut(&name) {
            login.allowed = allowed;
        }
        Ok(())
    }
    pub fn add(
        &mut self,
        name: String,
        secret: String,
        nkey: bool,
        account: &str,
        permissions: Permissions,
    ) -> Res<()> {
        if name.is_empty() || self.users.contains_key(&name) {
            return Err("missing or duplicate user".into());
        }
        let identity = Arc::new(Principal {
            account: account.into(),
            name: name.clone(),
            permissions,
        });
        self.users.insert(
            name,
            Login {
                secret,
                nkey,
                identity,
                allowed: None,
            },
        );
        Ok(())
    }
    pub fn authenticate(
        &self,
        c: &Connect,
        nonce: &str,
        listener: Listener,
    ) -> Option<Arc<Principal>> {
        if let Some(token) = &self.token {
            return verify_secret(token, &c.auth_token).then(|| Arc::default());
        }
        if self.users.is_empty() {
            return Some(Arc::default());
        }
        if !c.jwt.is_empty() {
            return None;
        }
        let anon = c.user.is_empty()
            && c.pass.is_empty()
            && c.auth_token.is_empty()
            && c.nkey.is_empty()
            && c.sig.is_empty();
        let key = if anon {
            self.anonymous.as_deref()?
        } else if !c.nkey.is_empty() {
            &c.nkey
        } else {
            &c.user
        };
        let login = self.users.get(key)?;
        if !login.permits(listener) {
            return None;
        }
        if login.nkey {
            if c.nkey != key || nonce.is_empty() {
                return None;
            }
            let sig = URL_SAFE_NO_PAD
                .decode(&c.sig)
                .or_else(|_| STANDARD.decode(&c.sig))
                .ok()?;
            KeyPair::from_public_key(key)
                .ok()?
                .verify(nonce.as_bytes(), &sig)
                .ok()?;
        } else if !c.nkey.is_empty() || (!anon && !verify_secret(&login.secret, &c.pass)) {
            return None;
        }
        Some(login.identity.clone())
    }
}
impl Permissions {
    /// User identity replies intentionally exclude all credential material.
    pub fn public(&self) -> Option<serde_json::Value> {
        let mut out = serde_json::json!({});
        let rules = |list: &[Rule]| {
            list.iter()
                .map(|r| match &r.queue {
                    Some(q) => format!("{} {q}", r.pattern),
                    None => r.pattern.clone(),
                })
                .collect::<Vec<_>>()
        };
        for (name, policy) in [("publish", &self.publish), ("subscribe", &self.subscribe)] {
            if let Some(v) = &policy.allow {
                out[name]["allow"] = serde_json::json!(rules(v))
            }
            if !policy.deny.is_empty() {
                out[name]["deny"] = serde_json::json!(rules(&policy.deny))
            }
        }
        if let Some((max, ttl)) = self.response {
            out["allow_responses"] = serde_json::json!({"max":max,"ttl":ttl.as_nanos() as u64})
        }
        (!out.as_object().unwrap().is_empty()).then_some(out)
    }
}
