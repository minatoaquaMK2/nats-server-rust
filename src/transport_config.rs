//! Broker-side TLS / WebSocket option conversion. Only explicitly supported
//! options are accepted: never silently omit an access policy or TLS setting.
use crate::fields::{boolean, check, duration, object, required, strings, text, Res};
use crate::{
    auth::{Auth, Listener},
    config::listen,
    listener_auth::ListenerAuth,
};
use nats_conf::{Map, Value as V};
use nats_rust_transports::{Tls, TlsConfig, TlsOptions, WsConfig};
use std::collections::BTreeMap;
use std::time::Duration;

pub const DEFAULT_TLS_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Default)]
pub struct TransportOptions {
    pub tls: Option<Tls>,
    pub ws: Option<(String, u16, WsConfig)>,
    pub mqtt: Option<MqttOptions>,
    pub ws_auth: ListenerAuth,
    pub mqtt_auth: ListenerAuth,
}

// Reject ambiguous spellings like both "verify" and "Verify". Case folding
// must never silently select the less restrictive value.
fn option<'a>(map: &'a Map, names: &[&str]) -> Res<Option<&'a V>> {
    let mut matched = map
        .iter()
        .filter(|(k, _)| names.iter().any(|n| k.eq_ignore_ascii_case(n)));
    let value = matched.next().map(|(_, v)| v);
    if matched.next().is_some() {
        return Err(format!("duplicate transport option {}", names[0]));
    }
    Ok(value)
}

fn flag(map: &Map, names: &[&str]) -> Res<bool> {
    Ok(option(map, names)?
        .map(boolean)
        .transpose()?
        .unwrap_or(false))
}

fn load_tls(map: &Map) -> Res<Tls> {
    check(
        map,
        &[
            "cert_file",
            "key_file",
            "ca_file",
            "verify",
            "verify_and_map",
            "insecure",
            "handshake_first",
            "first",
            "immediate",
            "timeout",
            "min_version",
        ],
    )?;
    if flag(map, &["verify_and_map"])? || flag(map, &["insecure"])? {
        return Err("unsupported TLS certificate identity mapping or insecure mode".into());
    }
    let mut extra = TlsOptions::default();
    let verify = match option(map, &["verify"])? {
        Some(V::String(value)) if value.eq_ignore_ascii_case("optional") => {
            extra.verify_optional = true;
            false
        }
        Some(value) => boolean(value)?,
        None => false,
    };
    if let Some(version) = option(map, &["min_version"])? {
        extra.tls13_only = match text(version)?.as_str() {
            "1.2" => false,
            "1.3" => true,
            _ => return Err("min_version must be \"1.2\" or \"1.3\"".into()),
        };
    }
    let first = match option(map, &["handshake_first", "first", "immediate"])? {
        None => false,
        Some(V::String(value))
            if matches!(
                value.to_ascii_lowercase().as_str(),
                "auto" | "auto_fallback"
            ) =>
        {
            extra.info_fallback = Some(Duration::from_millis(50));
            true
        }
        Some(value @ V::String(_)) if boolean(value).is_err() => {
            extra.info_fallback = Some(duration(value)?);
            true
        }
        Some(value) => boolean(value)?,
    };
    for field in ["cert_file", "key_file"] {
        option(map, &[field])?;
    }
    let config = TlsConfig {
        cert_file: required(map, &["cert_file"])?.into(),
        key_file: required(map, &["key_file"])?.into(),
        ca_file: option(map, &["ca_file"])?
            .map(text)
            .transpose()?
            .map(Into::into),
        verify,
        handshake_first: first,
        timeout: option(map, &["timeout"])?
            .map(duration)
            .transpose()?
            .unwrap_or(DEFAULT_TLS_TIMEOUT),
    };
    Tls::with_options(&config, extra).map_err(|e| format!("TLS configuration: {e}"))
}

fn headers(v: &V) -> Res<BTreeMap<String, String>> {
    object(v)?
        .iter()
        .map(|(key, v)| match v {
            V::String(value) => Ok((key.clone(), value.clone())),
            _ => Err("WebSocket response header values must be strings".into()),
        })
        .collect()
}

fn websocket(map: &Map, host: &str, max_payload: usize) -> Res<Option<(String, u16, WsConfig)>> {
    check(
        map,
        &[
            "listen",
            "port",
            "host",
            "net",
            "no_tls",
            "tls",
            "same_origin",
            "allowed_origins",
            "allowed_origin",
            "allow_origins",
            "allow_origin",
            "origins",
            "origin",
            "handshake_timeout",
            "headers",
            "compression",
            "compress",
            "authorization",
            "authentication",
            "no_auth_user",
        ],
    )?;
    let address = option(map, &["listen", "port"])?
        .map(text)
        .transpose()?
        .unwrap_or_else(|| "0".into());
    let (bind, port) = listen(&address)?;
    let named = option(map, &["host", "net"])?.map(text).transpose()?;
    if bind.is_some() && named.is_some() {
        return Err("websocket.host and host in websocket.listen are mutually exclusive".into());
    }
    let host = named.or(bind).unwrap_or_else(|| host.to_owned());
    let cfg = WsConfig {
        no_tls: flag(map, &["no_tls"])?,
        tls: option(map, &["tls"])?
            .map(|t| load_tls(object(t)?))
            .transpose()?,
        same_origin: flag(map, &["same_origin"])?,
        compression: flag(map, &["compress", "compression"])?,
        allowed_origins: option(
            map,
            &[
                "allowed_origins",
                "allowed_origin",
                "allow_origins",
                "allow_origin",
                "origins",
                "origin",
            ],
        )?
        .map(strings)
        .transpose()?
        .unwrap_or_default(),
        response_headers: option(map, &["headers"])?
            .map(headers)
            .transpose()?
            .unwrap_or_default(),
        // A WebSocket message can contain many NATS commands. Bound batches
        // separately while leaving room for framing and metadata.
        max_message_size: max_payload.saturating_add(64 << 10).max(8 << 20),
        timeout: option(map, &["handshake_timeout"])?
            .map(duration)
            .transpose()?
            .unwrap_or(Duration::from_secs(10)),
    };
    // NATS port 0 (or omitted) disables WS, while -1 requests an ephemeral port.
    if port == 0 && address.rsplit(':').next() != Some("-1") {
        return Ok(None);
    }
    cfg.validate().map_err(|e| e.to_string())?;
    Ok(Some((host, port, cfg)))
}

impl TransportOptions {
    pub fn configure(
        &mut self,
        top: &Map,
        cli: &[(String, String)],
        default_host: &str,
        max_payload: usize,
    ) -> Res<()> {
        if flag(top, &["allow_non_tls"])? {
            return Err("mixed TLS/plaintext listeners are not supported".into());
        }
        let mut tls = option(top, &["tls"])?
            .map(|v| load_tls(object(v)?))
            .transpose()?;
        let (ws, ws_auth) = match option(top, &["websocket", "ws"])? {
            Some(value) => {
                let map = object(value)?;
                let ws = websocket(map, default_host, max_payload)?;
                let auth = if ws.is_some() {
                    ListenerAuth::parse(map)?
                } else {
                    ListenerAuth::default()
                };
                (ws, auth)
            }
            None => (None, ListenerAuth::default()),
        };
        let mut enabled = None;
        let mut overrides = Map::new();
        for (key, value) in cli {
            let name = match key.as_str() {
                "tls" => {
                    enabled = Some(value.is_empty() || boolean(&V::String(value.clone()))?);
                    continue;
                }
                "tlscert" => "cert_file",
                "tlskey" => "key_file",
                "tlscacert" => "ca_file",
                "tlsverify" => "verify",
                other if other.starts_with("tls") => {
                    return Err(format!("unsupported TLS option {other}"))
                }
                _ => continue,
            };
            let value = if name == "verify" && value.is_empty() {
                V::Bool(true)
            } else {
                V::String(value.clone())
            };
            overrides.insert(name.into(), value);
        }
        // CLI material replaces rather than partially mutating a configured
        // TLS listener, as in nats-server's overrideTLS.
        if enabled == Some(false) {
            tls = None;
        } else if enabled == Some(true) || !overrides.is_empty() {
            tls = Some(load_tls(&overrides)?);
        }
        let (mqtt, mqtt_auth) = match option(top, &["mqtt"])? {
            Some(value) => {
                let map = object(value)?;
                let mqtt = mqtt(map, default_host)?;
                let auth = if mqtt.is_some() {
                    ListenerAuth::parse(map)?
                } else {
                    ListenerAuth::default()
                };
                (mqtt, auth)
            }
            None => (None, ListenerAuth::default()),
        };
        *self = Self {
            tls,
            ws,
            mqtt,
            ws_auth,
            mqtt_auth,
        };
        Ok(())
    }

    pub fn resolve_authorization(&mut self, global: &Auth) -> Res<()> {
        self.ws_auth
            .resolve(global, Listener::WebSocket)
            .map_err(|e| format!("websocket: {e}"))?;
        self.mqtt_auth
            .resolve(global, Listener::Mqtt)
            .map_err(|e| format!("mqtt: {e}"))?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct MqttOptions {
    pub host: String,
    pub port: u16,
    pub tls: Option<Tls>,
    pub ack_wait: Duration,
    pub max_pending: usize,
    pub reject_qos2: bool,
    pub downgrade_qos2: bool,
}

fn mqtt(map: &Map, default_host: &str) -> Res<Option<MqttOptions>> {
    check(
        map,
        &[
            "listen",
            "port",
            "host",
            "net",
            "tls",
            "ack_wait",
            "ackwait",
            "max_ack_pending",
            "max_pending",
            "max_inflight",
            "reject_qos2_publish",
            "downgrade_qos2_subscribe",
            "authorization",
            "authentication",
            "no_auth_user",
        ],
    )?;
    let address = option(map, &["listen", "port"])?
        .map(text)
        .transpose()?
        .unwrap_or_else(|| "0".into());
    let (bind, port) = listen(&address)?;
    let named = option(map, &["host", "net"])?.map(text).transpose()?;
    if bind.is_some() && named.is_some() {
        return Err("mqtt.host and host in mqtt.listen are mutually exclusive".into());
    }
    let host = named.or(bind).unwrap_or_else(|| default_host.to_owned());
    let count = option(map, &["max_ack_pending", "max_pending", "max_inflight"])?
        .map(crate::fields::number)
        .transpose()?
        .unwrap_or(0);
    if count > u16::MAX as usize {
        return Err("invalid MQTT max_ack_pending".into());
    }
    let options = MqttOptions {
        host,
        port,
        tls: option(map, &["tls"])?
            .map(|t| load_tls(object(t)?))
            .transpose()?,
        ack_wait: option(map, &["ack_wait", "ackwait"])?
            .map(duration)
            .transpose()?
            .unwrap_or(Duration::from_secs(30)),
        max_pending: if count == 0 { 1024 } else { count },
        reject_qos2: flag(map, &["reject_qos2_publish"])?,
        downgrade_qos2: flag(map, &["downgrade_qos2_subscribe"])?,
    };
    if port == 0 && address.rsplit(':').next() != Some("-1") {
        return Ok(None);
    }
    Ok(Some(options))
}

impl TransportOptions {
    pub fn validate_mqtt(&self, jetstream: bool, clustered: bool) -> Res<()> {
        if self.mqtt.is_some() {
            if !jetstream {
                return Err("MQTT requires JetStream to be enabled".into());
            }
            if clustered {
                return Err("clustered MQTT sessions are not supported".into());
            }
        }
        Ok(())
    }
}
