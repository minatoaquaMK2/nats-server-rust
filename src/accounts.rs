//! Validate account graph once, before any listener can accept clients.
//! Stream imports copy matching publications; service imports use one-shot
//! reply translations rather than sharing the requester's inbox across accounts.
use crate::{
    auth::{Auth, Permissions},
    fields::*,
    subject,
};
use nats_conf::{Map, Value as V};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Account {
    pub mappings: Vec<(String, String)>,
    pub jetstream: bool,
    pub services: Vec<Transfer>,
    pub streams: Vec<Transfer>,
}
#[derive(Clone, PartialEq, Eq)]
pub struct Transfer {
    pub source: String,
    pub target: String,
    pub account: String,
}
struct Export {
    account: String,
    service: bool,
    subject: String,
    to: Option<BTreeSet<String>>,
}
impl Account {
    pub fn apply_mappings(&self, subject: &str) -> Option<String> {
        self.mappings
            .iter()
            .find_map(|(s, t)| subject::transform(s, t, subject))
    }
    pub fn load_mappings(&mut self, v: &V) -> Res<()> {
        for (src, dst) in object(v)? {
            let dst = text(dst)?;
            let example = src
                .split('.')
                .map(|t| if t == "*" || t == ">" { "token" } else { t })
                .collect::<Vec<_>>()
                .join(".");
            if !subject::valid(src, false)
                || subject::transform(src, &dst, &example).is_none()
                || dst.contains("{{") && !dst.contains("{{wildcard(")
            {
                return Err(format!("invalid or unsupported mapping {src:?} -> {dst:?}"));
            }
            self.mappings.push((src.clone(), dst));
        }
        self.mappings
            .sort_by_key(|(s, _)| s.split('.').any(|t| t == "*" || t == ">"));
        Ok(())
    }
}
fn read_exports(m: &Map, owner: &str, out: &mut Vec<Export>) -> Res<()> {
    if let Some(v) = field(m, &["exports"]) {
        for item in array(v)? {
            let m = object(item)?;
            check(m, &["stream", "service", "accounts"])?;
            let service = field(m, &["service"]).is_some();
            if service == field(m, &["stream"]).is_some() {
                return Err("export requires exactly one stream/service".into());
            }
            let subject = required(m, &["stream", "service"])?;
            if !subject::valid(&subject, false) {
                return Err("invalid export subject".into());
            }
            let to = field(m, &["accounts"])
                .map(strings)
                .transpose()?
                .map(|v| v.into_iter().collect());
            out.push(Export {
                account: owner.to_owned(),
                service,
                subject,
                to,
            });
        }
    }
    Ok(())
}
fn read_imports(
    m: &Map,
    owner: &str,
    exports: &[Export],
    accounts: &mut BTreeMap<String, Account>,
) -> Res<()> {
    let Some(imports) = field(m, &["imports"]) else {
        return Ok(());
    };
    for item in array(imports)? {
        let m = object(item)?;
        check(m, &["stream", "service", "prefix", "to", "subject"])?;
        let service = field(m, &["service"]).is_some();
        if service == field(m, &["stream"]).is_some() {
            return Err("import requires exactly one stream/service".into());
        }
        let remote = object(field(m, &["stream", "service"]).unwrap())?;
        check(remote, &["account", "subject"])?;
        let account = required(remote, &["account"])?;
        let subject = required(remote, &["subject"])?;
        if owner == account
            || !subject::valid(&subject, false)
            || !exports.iter().any(|e| {
                e.account == account
                    && e.service == service
                    && subject::subset(&subject, &e.subject)
                    && e.to
                        .as_ref()
                        .map_or(true, |allowed| allowed.contains(owner))
            })
        {
            return Err(format!(
                "account {owner:?} not authorized to import {subject:?} from {account:?}"
            ));
        }
        let target = if let Some(prefix) = field(m, &["prefix"]) {
            if service || field(m, &["to", "subject"]).is_some() {
                return Err("invalid prefix on account import".into());
            }
            format!("{}.{}", text(prefix)?.trim_end_matches('.'), subject)
        } else {
            field(m, &["to", "subject"])
                .map(text)
                .transpose()?
                .unwrap_or_else(|| subject.clone())
        };
        if !subject::valid(&target, false) {
            return Err("invalid account import destination".into());
        }
        if service {
            accounts.get_mut(owner).unwrap().services.push(Transfer {
                source: target,
                target: subject,
                account,
            })
        } else {
            accounts.get_mut(&account).unwrap().streams.push(Transfer {
                source: subject,
                target,
                account: owner.into(),
            })
        }
    }
    Ok(())
}
pub fn load(
    v: &V,
    accounts: &mut BTreeMap<String, Account>,
    auth: &mut Auth,
    defaults: &Permissions,
) -> Res<()> {
    if let V::Array(names) = v {
        for n in names {
            let name = text(n)?;
            if name.starts_with('$') || accounts.insert(name, Account::default()).is_some() {
                return Err("invalid or duplicate account".into());
            }
        }
        return Ok(());
    }
    let m = object(v)?;
    let mut exports = Vec::new();
    for (name, v) in m {
        if name.is_empty()
            || name == "$G"
            || name.contains(['.', '/', '\\'])
            || !subject::valid(name, true)
        {
            return Err(format!("invalid account {name:?}"));
        }
        let m = object(v)?;
        check(
            m,
            &[
                "users",
                "exports",
                "imports",
                "maps",
                "mappings",
                "jetstream",
                "default_permissions",
            ],
        )?;
        let mut a = Account::default();
        if let Some(v) = field(m, &["jetstream"]) {
            a.jetstream = boolean(v)?
        }
        if let Some(v) = field(m, &["mappings", "maps"]) {
            a.load_mappings(v)?
        }
        let own = field(m, &["default_permissions"])
            .map(Permissions::parse)
            .transpose()?;
        if let Some(users) = field(m, &["users"]) {
            for user in array(users)? {
                auth.user(object(user)?, name, own.as_ref().unwrap_or(defaults))?
            }
        }
        read_exports(m, name, &mut exports)?;
        accounts.insert(name.clone(), a);
    }
    for (name, v) in m {
        read_imports(object(v)?, name, &exports, accounts)?
    }
    Ok(())
}
