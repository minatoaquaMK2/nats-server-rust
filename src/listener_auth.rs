// SPDX-License-Identifier: Apache-2.0
//! Native WebSocket and MQTT listener authority. Parsing is separate from
//! commit-time selection so CLI/global validation is never bypassed.
use crate::{
    auth::{Auth, Authority, Listener, Permissions, DEFAULT_ACCOUNT},
    fields::{check, duration, object, Res},
};
use nats_conf::{Map, Value as V};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Default)]
pub struct ListenerAuth {
    pub policy: Option<Arc<Auth>>,
    pub authority: Authority,
    pub timeout: Option<Duration>,
    guest: Option<String>,
}

fn option<'a>(map: &'a Map, keys: &[&str]) -> Res<Option<&'a V>> {
    let mut fields = map
        .iter()
        .filter(|(key, _)| keys.iter().any(|name| key.eq_ignore_ascii_case(name)));
    let value = fields.next().map(|(_, v)| v);
    if fields.next().is_some() {
        return Err(format!(
            "duplicate listener authorization field {}",
            keys[0]
        ));
    }
    Ok(value)
}

fn credential(value: &V) -> Res<String> {
    match value {
        V::String(text) if !text.is_empty() && !text.contains('\0') => Ok(text.clone()),
        _ => Err("listener credentials must be nonempty strings".into()),
    }
}

impl ListenerAuth {
    pub fn parse(outer: &Map) -> Res<Self> {
        let fields = option(outer, &["authorization", "authentication"])?
            .map(object)
            .transpose()?;
        let guest = option(outer, &["no_auth_user"])?
            .map(credential)
            .transpose()?;
        let Some(fields) = fields else {
            return Ok(Self {
                guest,
                ..Default::default()
            });
        };
        check(
            fields,
            &["user", "username", "pass", "password", "token", "timeout"],
        )?;
        let user = option(fields, &["user", "username"])?
            .map(credential)
            .transpose()?;
        let pass = option(fields, &["pass", "password"])?
            .map(credential)
            .transpose()?;
        let token = option(fields, &["token"])?.map(credential).transpose()?;
        let timeout = match option(fields, &["timeout"])? {
            None | Some(V::Integer(0)) => None,
            Some(V::Float(seconds)) if *seconds == 0.0 => None,
            Some(t @ (V::Integer(_) | V::Float(_))) => Some(duration(t)?),
            _ => return Err("listener authorization timeout must be numeric seconds".into()),
        };
        if token.is_some() && (user.is_some() || pass.is_some())
            || guest.is_some() && (token.is_some() || user.is_some() || pass.is_some())
            || user.is_some() != pass.is_some()
        {
            return Err("conflicting or incomplete listener authorization".into());
        }

        let policy = if let Some(token) = token {
            Some(Arc::new(Auth {
                token: Some(token),
                ..Default::default()
            }))
        } else if let Some((name, secret)) = user.zip(pass) {
            let mut auth = Auth {
                simple_user: true,
                ..Default::default()
            };
            auth.add(name, secret, false, DEFAULT_ACCOUNT, Permissions::default())?;
            Some(Arc::new(auth))
        } else {
            None
        };
        let authority = if policy.is_some() {
            Authority::ListenerCredentials
        } else {
            Authority::Inherited
        };
        Ok(Self {
            policy,
            authority,
            timeout,
            guest,
        })
    }

    pub fn resolve(&mut self, global: &Auth, listener: Listener) -> Res<()> {
        if let Some(username) = &self.guest {
            // Go only resolves this field through user lists. It does not
            // provision a new identity or fall back on unsuccessful credentials.
            if !global.has_user_list() || global.token.is_some() {
                return Err(
                    "listener no_auth_user requires configured global/account users".into(),
                );
            }
            let Some(login) = global.users.get(username) else {
                return Err("listener no_auth_user does not exist".into());
            };
            if login.nkey || !login.permits(listener) {
                return Err("listener no_auth_user must be an eligible configured username".into());
            }
            let mut auth = global.clone();
            auth.anonymous = Some(username.clone());
            self.policy = Some(Arc::new(auth));
            self.authority = Authority::ListenerGuest;
        } else if self.policy.is_some() {
            if global.has_user_list() {
                return Err(
                    "listener credentials cannot override global/account user lists".into(),
                );
            }
            if global
                .users
                .values()
                .any(|u| u.identity.permissions != Permissions::default())
            {
                return Err(
                    "listener override conflicts with a global user permission policy".into(),
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::Connect;

    #[test]
    fn a_listener_user_uses_the_existing_bcrypt_verifier() {
        let pass = bcrypt::hash("synthetic fixture password", 4).unwrap();
        let config = nats_conf::parse(&format!(
            "authentication {{ username:\"fixture\", password:{pass:?}, timeout:0.3 }}"
        ))
        .unwrap();
        let mut opts = ListenerAuth::parse(&config).unwrap();
        opts.resolve(&Auth::default(), Listener::WebSocket).unwrap();
        assert_eq!(opts.timeout, Some(Duration::from_millis(300)));
        let policy = opts.policy.unwrap();
        let mut connect = Connect {
            user: "fixture".into(),
            pass: "synthetic fixture password".into(),
            ..Connect::default()
        };
        assert!(policy
            .authenticate(&connect, "", Listener::WebSocket)
            .is_some());
        connect.pass = "different synthetic password".into();
        assert!(policy
            .authenticate(&connect, "", Listener::WebSocket)
            .is_none());
    }
}
