use crate::{
    accounts::{self, Account},
    auth::{Auth, Authority, Listener, Permissions, DEFAULT_ACCOUNT},
    fields::*,
};
use nats_conf::{Map, Value as V};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, env, path::PathBuf, sync::Arc, time::Duration};
#[derive(Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub monitor: Option<u16>,
    pub https: bool,
    pub profile: Option<u16>,
    pub client_name: Option<String>,
    pub http_host: Option<String>,
    pub http_base: String,
    pub max_closed: usize,
    pub name: Option<String>,
    pub max_payload: usize,
    pub max_line: usize,
    pub max_connect_line: usize,
    pub properties: crate::server_properties::ServerProperties,
    pub max_pending: usize,
    pub max_subs: usize,
    pub disable_sublist_cache: bool,
    pub max_clients: usize,
    pub max_tokens: usize,
    pub auth: Arc<Auth>,
    pub auth_timeout: Duration,
    pub ping_interval: Duration,
    pub max_pings: usize,
    pub timeout: Duration,
    pub write_timeout: crate::write_budget::Policy,
    pub headers: bool,
    pub pid: Option<String>,
    pub ports_dir: Option<PathBuf>,
    pub config_file: Option<String>,
    pub digest: Option<String>,
    pub accounts: BTreeMap<String, Account>,
    pub sys: Option<String>,
    pub jetstream: bool,
    pub store_dir: PathBuf,
    pub transports: crate::transport_config::TransportOptions,
    pub cluster: Option<nats_rust_routes::ServerConfig>,
    pub route_options: nats_rust_routes::RouteOptions,
    pub log: crate::logging::LogOptions,
    pub lame_duck: Duration,
    pub grace: Duration,
    pub leaf: Option<nats_rust_routes::LeafConfig>,
    pub gateway: Option<nats_rust_routes::GatewayConfig>,
    extras: Map,
}
impl Default for Config {
    fn default() -> Self {
        let mut accounts = BTreeMap::new();
        accounts.insert(DEFAULT_ACCOUNT.into(), Account::default());
        accounts.insert("$SYS".into(), Account::default());
        Self {
            host: "0.0.0.0".into(),
            port: 4222,
            monitor: None,
            https: false,
            profile: None,
            client_name: None,
            http_host: None,
            http_base: String::new(),
            max_closed: 10000,
            name: None,
            max_payload: 1 << 20,
            max_line: 4096,
            max_connect_line: 0,
            properties: Default::default(),
            max_pending: 64 << 20,
            max_subs: 0,
            disable_sublist_cache: false,
            max_clients: 65536,
            max_tokens: 0,
            auth: Arc::default(),
            auth_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_secs(120),
            max_pings: 2,
            timeout: Duration::from_secs(10),
            write_timeout: Default::default(),
            headers: true,
            pid: None,
            ports_dir: None,
            config_file: None,
            digest: None,
            accounts,
            sys: Some("$SYS".into()),
            jetstream: false,
            transports: Default::default(),
            cluster: None,
            route_options: Default::default(),
            log: Default::default(),
            lame_duck: Duration::from_secs(120),
            grace: Duration::from_secs(10),
            leaf: None,
            gateway: None,
            extras: Map::new(),
            store_dir: std::env::temp_dir().join("nats-rust"),
        }
    }
}
pub fn port(raw: &str) -> Res<u16> {
    match raw {
        "-1" => Ok(0),
        _ => raw.parse().map_err(|_| format!("invalid port: {raw}")),
    }
}
pub fn listen(raw: &str) -> Res<(Option<String>, u16)> {
    if let Some((host, p)) = raw.rsplit_once(':') {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        Ok(((!host.is_empty()).then(|| host.into()), port(p)?))
    } else {
        Ok((None, port(raw)?))
    }
}
const KEYS: &[&str] = &[
    "tls",
    "ws",
    "mqtt",
    "gateway",
    "leaf",
    "leafnodes",
    "websocket",
    "allow_non_tls",
    "cluster",
    "cluster_name",
    "client_advertise",
    "lame_duck_duration",
    "lame_duck_grace_period",
    "routes",
    "host",
    "addr",
    "net",
    "port",
    "listen",
    "server_name",
    "name",
    "max_payload",
    "max_control_line",
    "max_connect_line",
    "server_tags",
    "server_metadata",
    "max_pending",
    "max_subscriptions",
    "disable_sublist_cache",
    "no_sublist_cache",
    "max_subs",
    "max_connections",
    "max_conn",
    "max_subscription_tokens",
    "max_sub_tokens",
    "ping_interval",
    "ping_max",
    "max_pings_out",
    "write_deadline",
    "write_timeout",
    "headers",
    "no_header_support",
    "prof_port",
    "monitor_port",
    "https",
    "https_port",
    "maps",
    "storedir",
    "pidfile",
    "system",
    "no_system",
    "no_sys_acc",
    "http",
    "http_port",
    "http_host",
    "http_base_path",
    "max_closed_clients",
    "pid_file",
    "ports_file_dir",
    "authorization",
    "accounts",
    "no_auth_user",
    "system_account",
    "no_system_account",
    "mappings",
    "jetstream",
    "store_dir",
    "user",
    "username",
    "pass",
    "password",
    "token",
    "users",
    "permissions",
    "default_permissions",
    "allow",
    "deny",
    "subscribe",
    "publish",
    "exports",
    "imports",
    "nkey",
    "timeout",
];
impl Config {
    pub fn requires_auth(&self) -> bool {
        self.auth.required()
    }
    pub fn auth_for(&self, listener: Listener) -> &Arc<Auth> {
        match listener {
            Listener::Tcp => &self.auth,
            Listener::WebSocket => self
                .transports
                .ws_auth
                .policy
                .as_ref()
                .unwrap_or(&self.auth),
            Listener::Mqtt => self
                .transports
                .mqtt_auth
                .policy
                .as_ref()
                .unwrap_or(&self.auth),
        }
    }

    pub fn auth_timeout_for(&self, listener: Listener) -> Duration {
        match listener {
            Listener::Tcp => None,
            Listener::WebSocket => self.transports.ws_auth.timeout,
            Listener::Mqtt => self.transports.mqtt_auth.timeout,
        }
        .unwrap_or(self.auth_timeout)
    }

    pub fn authority_for(&self, listener: Listener) -> Authority {
        match listener {
            Listener::Tcp => Authority::Inherited,
            Listener::WebSocket => self.transports.ws_auth.authority,
            Listener::Mqtt => self.transports.mqtt_auth.authority,
        }
    }
    pub fn load(path: &str) -> Res<Self> {
        let parsed = nats_conf::parse_file_with_checks(path).map_err(|e| e.to_string())?;
        let digest = format!(
            "sha256:{:x}",
            Sha256::digest(nats_conf::digest_input(&parsed.values).map_err(|e| e.to_string())?)
        );
        let m = parsed.into_effective_map(|k| {
            KEYS.contains(&k.to_ascii_lowercase().as_str())
                || crate::logging::KEYS.contains(&k.to_ascii_lowercase().as_str())
        });
        let mut cfg = Self::from_map(&m)?;
        cfg.config_file = Some(path.into());
        cfg.digest = Some(digest);
        Ok(cfg)
    }
    pub fn from_map(m: &Map) -> Res<Self> {
        let mut c = Self::default();
        let mut auth = Auth::default();
        let mut defaults = Permissions::default();
        if let Some(v) = field(m, &["authorization"]) {
            let a = object(v)?;
            check(
                a,
                &[
                    "user",
                    "username",
                    "password",
                    "pass",
                    "token",
                    "users",
                    "permissions",
                    "default_permissions",
                    "timeout",
                ],
            )?;
            if let Some(t) = field(a, &["timeout"]) {
                c.auth_timeout = duration(t)?
            }
            if let Some(t) = field(a, &["token"]) {
                auth.token = Some(text(t)?)
            }
            if let Some(t) = field(a, &["permissions", "default_permissions"]) {
                defaults = Permissions::parse(t)?
            }
            if let Some(users) = field(a, &["users"]) {
                if field(a, &["user", "username", "pass", "password"]).is_some() {
                    return Err("cannot specify both user and users".into());
                }
                for user in array(users)? {
                    auth.user(object(user)?, DEFAULT_ACCOUNT, &defaults)?
                }
            } else if let Some(user) = field(a, &["user", "username"]) {
                let pass = field(a, &["pass", "password"])
                    .map(text)
                    .transpose()?
                    .unwrap_or_default();
                auth.add(text(user)?, pass, false, DEFAULT_ACCOUNT, defaults.clone())?;
                auth.simple_user = true;
            } else if field(a, &["pass", "password"]).is_some() {
                return Err("password requires user".into());
            }
        }
        for (k, v) in m {
            match k.to_ascii_lowercase().as_str() {
                key if crate::logging::KEYS.contains(&key) => c.log.set(key, v)?,
                "lame_duck_duration" => c.lame_duck = duration(v)?,
                "lame_duck_grace_period" => c.grace = duration(v)?,
                "host" | "addr" | "net" => c.host = text(v)?,
                "port" => c.port = port(&text(v)?)?,
                "listen" => {
                    let (h, p) = listen(&text(v)?)?;
                    if let Some(h) = h {
                        c.host = h
                    }
                    c.port = p
                }
                "server_name" | "name" => c.name = Some(text(v)?),
                "max_payload" => c.max_payload = number(v)?,
                "max_control_line" => c.max_line = number(v)?,
                "max_connect_line" => c.max_connect_line = number(v)?,
                "server_tags" => c.properties.set_tags(v)?,
                "server_metadata" => c.properties.set_metadata(v)?,
                "max_pending" => c.max_pending = number(v)?,
                "max_subscriptions" | "max_subs" => c.max_subs = number(v)?,
                "disable_sublist_cache" | "no_sublist_cache" => {
                    c.disable_sublist_cache = boolean(v)?
                }
                "max_connections" | "max_conn" => c.max_clients = number(v)?,
                "max_subscription_tokens" | "max_sub_tokens" => c.max_tokens = number(v)?,
                "ping_interval" => c.ping_interval = duration(v)?,
                "ping_max" | "max_pings_out" => c.max_pings = number(v)?,
                "write_deadline" => c.timeout = duration(v)?,
                "write_timeout" => c.write_timeout = crate::write_budget::Policy::parse(v)?,
                "headers" => c.headers = boolean(v)?,
                "no_header_support" => c.headers = !boolean(v)?,
                "http_port" | "http" | "monitor_port" | "https" | "https_port" => {
                    let (h, p) = listen(&text(v)?)?;
                    if h.is_some() {
                        c.http_host = h;
                    }
                    c.set_monitor(p, k.to_ascii_lowercase().starts_with("https"))?;
                }
                "prof_port" => {
                    c.profile = Some(port(&text(v)?)?)
                        .filter(|p| *p != 0 || text(v).ok().as_deref() == Some("-1"))
                }
                "http_host" => c.http_host = Some(text(v)?),
                "max_closed_clients" => c.max_closed = number(v)?,
                "http_base_path" => {
                    let raw = text(v)?;
                    if !raw
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || "/._-".contains(ch))
                        || raw.split('/').any(|x| x == "..")
                    {
                        return Err("invalid http_base_path".into());
                    }
                    let base = raw.trim_matches('/');
                    if !base.is_empty() {
                        c.http_base = format!("/{base}")
                    }
                }
                "pidfile" | "pid_file" => c.pid = Some(text(v)?),
                "ports_file_dir" => c.ports_dir = Some(text(v)?.into()),
                "authorization" => {}
                "client_advertise" | "mqtt" | "gateway" | "leaf" | "leafnodes" | "tls" | "ws"
                | "websocket" | "allow_non_tls" | "cluster" | "routes" | "cluster_name" => {
                    c.extras.insert(k.clone(), v.clone());
                }
                "accounts" => accounts::load(v, &mut c.accounts, &mut auth, &defaults)?,
                "no_auth_user" => auth.anonymous = Some(text(v)?),
                "system" | "system_account" => c.sys = Some(text(v)?),
                "no_system" | "no_sys_acc" | "no_system_account" => {
                    if boolean(v)? {
                        c.sys = None
                    }
                }
                "maps" | "mappings" => c
                    .accounts
                    .get_mut(DEFAULT_ACCOUNT)
                    .unwrap()
                    .load_mappings(v)?,
                "jetstream" => {
                    if let V::Map(js) = v {
                        check(js, &["store_dir", "store", "storedir", "enabled"])?;
                        if let Some(dir) = field(js, &["store_dir", "store", "storedir"]) {
                            c.store_dir = text(dir)?.into()
                        }
                        c.jetstream = field(js, &["enabled"])
                            .map(boolean)
                            .transpose()?
                            .unwrap_or(true)
                    } else {
                        c.jetstream = boolean(v)?
                    }
                }
                "storedir" | "store_dir" => c.store_dir = text(v)?.into(),
                _ => return Err(format!("unknown or unsupported field {k:?}")),
            }
        }
        c.auth = Arc::new(auth);
        Ok(c)
    }
    fn set_monitor(&mut self, port: u16, https: bool) -> Res<()> {
        if self.monitor.is_some() && self.https != https {
            return Err("cannot specify both HTTP and HTTPS ports".into());
        }
        self.https = https;
        self.monitor = Some(port);
        Ok(())
    }
    pub fn validate(&mut self) -> Res<()> {
        self.log.validate()?;
        if self.profile.is_some() {
            if !crate::profile::AVAILABLE {
                return Err("CPU profiling is supported on Linux x86-64 only".into());
            }
            crate::profile::profile_host(&self.host)?;
        }
        if self.lame_duck < Duration::from_secs(30)
            || self.grace.is_zero()
            || self.grace >= self.lame_duck
        {
            return Err(
                "lame duck duration must be at least 30s and grace must be positive and shorter"
                    .into(),
            );
        }
        if self.https && self.transports.tls.is_none() {
            return Err("TLS cert and key required for HTTPS".into());
        }
        if self.leaf.is_some() && self.gateway.is_some() {
            return Err("simultaneous leaf and gateway support is not yet available".into());
        }
        if (self.leaf.is_some() || self.gateway.is_some())
            && (self.cluster.is_some()
                || self.jetstream
                || !self.headers
                || self
                    .accounts
                    .keys()
                    .any(|k| !matches!(k.as_str(), "$G" | "$SYS")))
        {
            return Err("leaf or gateway mode requires standalone global account with headers, without JetStream or cluster".into());
        }
        if self.transports.mqtt.is_some() && !self.headers {
            return Err("MQTT requires NATS headers".into());
        }
        if self.cluster.is_some() && (self.jetstream || !self.headers) {
            return Err("routes require headers and do not yet support clustered JetStream".into());
        }
        if self.auth.token.as_ref().is_some_and(|s| s.is_empty()) {
            return Err("empty authorization tokens are not accepted".into());
        }
        if self.auth.token.is_some() && !self.auth.users.is_empty() {
            return Err("cannot configure both token and users".into());
        }
        if self
            .auth
            .anonymous
            .as_ref()
            .is_some_and(|name| !self.auth.users.contains_key(name))
        {
            return Err("no_auth_user does not exist".into());
        }
        self.transports.resolve_authorization(&self.auth)?;
        if self.max_line > i32::MAX as usize || self.max_connect_line > i32::MAX as usize {
            return Err(
                "max_control_line and max_connect_line must fit a signed 32-bit integer".into(),
            );
        }
        if self.max_line == 0 {
            self.max_line = 4096;
        }
        // Go's 64 KiB auto-expansion is for operator, auth-callout or
        // post-quantum configurations, all rejected by this implementation.
        if self.max_connect_line == 0 {
            self.max_connect_line = self.max_line;
        }
        if self.max_payload > i32::MAX as usize
            || self.max_payload == 0
            || self.max_payload > self.max_pending
            || self.max_clients == 0
            || self.max_pings == 0
        {
            return Err(
                "invalid server limits: max_payload must be positive and cannot exceed max_pending"
                    .into(),
            );
        }
        if self
            .name
            .as_ref()
            .is_some_and(|s| s.contains(char::is_whitespace))
        {
            return Err("invalid whitespace in server_name".into());
        }
        if self.sys.as_deref() != Some("$SYS") {
            self.accounts.remove("$SYS");
        }
        if self
            .sys
            .as_ref()
            .is_some_and(|s| !self.accounts.contains_key(s))
        {
            return Err("unknown system_account".into());
        }
        if self.jetstream
            && self
                .accounts
                .keys()
                .all(|n| n == DEFAULT_ACCOUNT || Some(n) == self.sys.as_ref())
        {
            self.accounts.get_mut(DEFAULT_ACCOUNT).unwrap().jetstream = true;
        }
        if !self.jetstream && self.accounts.values().any(|a| a.jetstream) {
            return Err("JetStream must be enabled at server level".into());
        }
        Ok(())
    }
    pub fn reloadable(&self, other: &Self) -> bool {
        self.gateway == other.gateway
            && self.leaf == other.leaf
            && self.cluster == other.cluster
            && self.route_options == other.route_options
            && self.extras == other.extras
            && self.host == other.host
            && self.port == other.port
            && self.profile == other.profile
            && self.write_timeout == other.write_timeout
            && self.monitor == other.monitor
            && self.client_name == other.client_name
            && self.https == other.https
            && self.http_host == other.http_host
            && self.sys == other.sys
            && self.jetstream == other.jetstream
            && self.store_dir == other.store_dir
            && self.name == other.name
            && self.pid == other.pid
            && self.ports_dir == other.ports_dir
            && self
                .accounts
                .iter()
                .filter(|(_, v)| v.jetstream)
                .map(|(k, _)| k)
                .eq(other
                    .accounts
                    .iter()
                    .filter(|(_, v)| v.jetstream)
                    .map(|(k, _)| k))
    }
    pub fn parse() -> Res<Option<Self>> {
        let mut cli = Vec::new();
        let mut path = None;
        let mut test = false;
        let mut reload = None;
        let mut args = env::args().skip(1);
        while let Some(a) = args.next() {
            let (k, v) = a
                .split_once('=')
                .map(|(k, v)| (k, Some(v.to_owned())))
                .unwrap_or((&a, None));
            let mut arg = || {
                v.clone()
                    .or_else(|| args.next())
                    .ok_or_else(|| format!("{k} requires a value"))
            };
            match k {
                "-v" | "--version" | "-version" | "version" => {
                    println!(
                        "nats-server: v{}-rust.{}",
                        crate::VERSION,
                        env!("CARGO_PKG_VERSION")
                    );
                    return Ok(None);
                }
                "--signal" | "-signal" | "-sl" => {
                    let signal = arg()?;
                    if !cli.is_empty()
                        || path.is_some()
                        || test
                        || reload.is_some()
                        || args.next().is_some()
                    {
                        return Err("send a signal as a separate command".into());
                    }
                    crate::control::dispatch(&signal)?;
                    return Ok(None);
                }
                "--profile" | "-profile" => cli.push(("profile".into(), arg()?)),
                "--help_tls" | "-help_tls" => {
                    print!("{}", include_str!("tls_help.txt"));
                    return Ok(None);
                }
                "-h" | "--help" | "-help" | "help" => {
                    print!("{}", include_str!("usage.txt"));
                    return Ok(None);
                }
                "-t" | "--test" => {
                    test = v
                        .as_deref()
                        .map(crate::logging::flag)
                        .transpose()?
                        .unwrap_or(true)
                }
                "--no_advertise" | "-no_advertise" | "-s" | "-syslog" | "--syslog" | "-D"
                | "-debug" | "--debug" | "-V" | "-trace" | "--trace" | "-VV" | "-DV" | "-DVV"
                | "-T" | "--logtime" | "-logtime" | "--logtime_utc" | "-logtime_utc" => {
                    cli.push((
                        k.trim_start_matches('-').into(),
                        v.unwrap_or_else(|| "true".into()),
                    ));
                }
                "--cluster_advertise"
                | "-cluster_advertise"
                | "--client_advertise"
                | "-client_advertise"
                | "--connect_retries"
                | "-connect_retries"
                | "-l"
                | "-log"
                | "--log"
                | "-r"
                | "-remote_syslog"
                | "--remote_syslog"
                | "--max_traced_msg_len"
                | "-max_traced_msg_len"
                | "--log_size_limit"
                | "-log_size_limit" => {
                    cli.push((k.trim_start_matches('-').into(), arg()?));
                }
                "-c" | "--config" | "-config" => path = Some(arg()?),
                "--test_reload" | "-test_reload" => reload = Some(arg()?),
                "--tls" | "-tls" | "-tlsverify" | "--tlsverify" => cli.push((
                    k.trim_start_matches('-').into(),
                    v.unwrap_or_else(|| "true".into()),
                )),
                "--tlscert" | "-tlscert" | "--tlskey" | "-tlskey" | "--tlscacert"
                | "-tlscacert" | "--routes" | "-routes" | "--cluster" | "-cluster"
                | "--cluster_listen" | "-cluster_listen" | "--cluster_name" | "-cluster_name" => {
                    cli.push((k.trim_start_matches('-').into(), arg()?))
                }
                "-js" | "--jetstream" | "-jetstream" => cli.push((
                    "jetstream".to_string(),
                    v.unwrap_or_else(|| "true".to_string()),
                )),
                "-a" | "--addr" | "-addr" | "--host" | "-host" | "--net" | "-net" | "-p"
                | "--port" | "-port" | "-ms" | "--https_port" | "-https_port" | "-m"
                | "--http_port" | "-http_port" | "-P" | "--pid" | "-pid" | "-n" | "--name"
                | "-name" | "--server_name" | "-server_name" | "-user" | "--user" | "-pass"
                | "--pass" | "-auth" | "--auth" | "--ports_file_dir" | "-ports_file_dir"
                | "-sd" | "--store_dir" | "-store_dir" => {
                    cli.push((k.trim_start_matches('-').into(), arg()?))
                }
                _ => return Err(format!("unsupported option: {k}")),
            }
        }
        let mut c = if let Some(path) = &path {
            Self::load(path)?
        } else {
            Self::default()
        };
        c.log.cli = true;
        c.apply(&cli)?;
        c.validate()?;
        if test {
            let path = path.ok_or("-t requires a configuration file")?;
            if let Some(other) = &reload {
                let mut next = Self::load(other)?;
                next.apply(&cli)?;
                next.validate()?;
                if !c.reloadable(&next) {
                    eprintln!("nats-server: configuration change requires restart");
                    std::process::exit(3)
                }
            }
            eprintln!(
                "nats-server: configuration file {path} is valid ({})",
                c.digest.as_ref().unwrap()
            );
            if let Some(other) = reload {
                eprintln!("nats-server: configuration file {other} can be reloaded");
            }
            return Ok(None);
        }
        if reload.is_some() {
            return Err("--test_reload requires -t".into());
        }
        Ok(Some(c))
    }
    pub(crate) fn apply(&mut self, cli: &[(String, String)]) -> Res<()> {
        let mut user = None;
        let mut pass = None;
        for (k, v) in cli {
            if self.log.apply(k, v)? {
                continue;
            }
            match k.as_str() {
                "cluster_advertise" | "client_advertise" | "connect_retries" | "no_advertise" => {}
                "profile" => self.profile = Some(port(v)?).filter(|p| *p != 0 || v == "-1"),
                "a" | "addr" | "host" | "net" => self.host = v.clone(),
                "p" | "port" => self.port = port(v)?,
                "m" | "http_port" => self.set_monitor(port(v)?, false)?,
                "ms" | "https_port" => self.set_monitor(port(v)?, true)?,
                "P" | "pid" => self.pid = Some(v.clone()),
                "n" | "name" | "server_name" => self.name = Some(v.clone()),
                "ports_file_dir" => self.ports_dir = Some(v.into()),
                "user" => user = Some(v.clone()),
                "pass" => pass = Some(v.clone()),
                "auth" => Arc::make_mut(&mut self.auth).token = Some(v.clone()),
                "tls" | "tlsverify" | "tlscert" | "tlskey" | "tlscacert" | "routes" | "cluster"
                | "cluster_listen" | "cluster_name" => {}
                "jetstream" => self.jetstream = v.parse().map_err(|_| "invalid jetstream value")?,
                "sd" | "store_dir" => self.store_dir = v.into(),
                _ => return Err(format!("unknown flag {k}")),
            }
        }
        self.transports
            .configure(&self.extras, cli, &self.host, self.max_payload)?;
        let advertised = cli
            .iter()
            .rev()
            .find(|(name, _)| name == "client_advertise")
            .map(|(_, v)| v.clone())
            .or_else(|| field(&self.extras, &["client_advertise"]).and_then(|v| text(v).ok()));
        self.client_name = advertised
            .as_deref()
            .and_then(|s| s.trim().split(':').next())
            .filter(|s| s.eq_ignore_ascii_case("localhost"))
            .map(str::to_owned);
        // Route pinning is based on account names, never authentication material.
        let mut route_top = self.extras.clone();
        if let Some(name) = &self.sys {
            route_top.insert("system_account".into(), V::String(name.clone()));
        } else {
            route_top.insert("no_system_account".into(), V::Bool(true));
        }
        route_top.insert(
            "accounts".into(),
            V::Map(
                self.accounts
                    .keys()
                    .map(|k| (k.clone(), V::Map(Map::new())))
                    .collect(),
            ),
        );
        (self.cluster, self.route_options) = crate::route_config::configure_with_options(
            &route_top,
            cli,
            &self.host,
            self.max_payload,
        )?;
        self.leaf = crate::leaf_config::configure(&self.extras, cli, &self.host, self.max_payload)?;
        self.gateway =
            crate::gateway_config::configure(&self.extras, cli, &self.host, self.max_payload)?;
        self.transports.validate_mqtt(
            self.jetstream,
            self.cluster.is_some() || self.leaf.is_some() || self.gateway.is_some(),
        )?;
        if let Some(u) = user {
            let auth = Arc::make_mut(&mut self.auth);
            if auth.users.len() > 1
                || auth
                    .users
                    .values()
                    .any(|l| l.identity.account != DEFAULT_ACCOUNT || l.nkey)
            {
                return Err("CLI user conflicts with config users".into());
            }
            let permissions = auth
                .users
                .values()
                .next()
                .map(|l| l.identity.permissions.clone())
                .unwrap_or_default();
            let secret = pass
                .or_else(|| auth.users.values().next().map(|l| l.secret.clone()))
                .unwrap_or_default();
            let allowed = auth.users.values().next().and_then(|l| l.allowed.clone());
            let was_list = auth.has_user_list();
            auth.users.clear();
            auth.add(u.clone(), secret, false, DEFAULT_ACCOUNT, permissions)?;
            if let Some(login) = auth.users.get_mut(&u) {
                login.allowed = allowed;
            }
            auth.simple_user = !was_list;
        } else if pass.is_some() {
            return Err("--pass requires --user".into());
        }
        Ok(())
    }
}
