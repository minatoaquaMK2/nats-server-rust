//! Route pools with independently configured endpoint sizes. The announcing side fixes a lane index on
//! each physical socket. Standard lanes carry account-qualified frames; a
//! dedicated route carries only that account, with no account token on wire.
use super::{bad, wire, RouteOptions};
use serde_json::{json, Value};
use std::io;

pub(super) const MAX_SIZE: usize = 32;

/// Upstream's computeRoutePoolIdx uses 32-bit FNV-1a over account name bytes.
pub(super) fn index(name: &str, size: usize) -> usize {
    let hash = name.as_bytes().iter().fold(2_166_136_261u32, |hash, byte| {
        (hash ^ u32::from(*byte)).wrapping_mul(16_777_619)
    });
    hash as usize % size
}

#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub(super) enum Lane {
    #[default]
    Legacy,
    Shared {
        size: usize,
        slot: usize,
    },
    Dedicated {
        size: usize,
        account: String,
    },
}

impl Lane {
    pub(super) fn key(&self, id: &str) -> String {
        // Validated identity and account tokens cannot contain a NUL.
        match self {
            Self::Legacy => id.to_owned(),
            Self::Shared { slot, .. } => format!("{id}\0s{slot}"),
            Self::Dedicated { account, .. } => format!("{id}\0a{account}"),
        }
    }

    pub(super) fn account(&self) -> Option<&str> {
        match self {
            Self::Dedicated { account, .. } => Some(account),
            _ => None,
        }
    }

    /// Incoming interests use the *remote* width. Local interests and inbound
    /// messages use our configured width. A physical socket may therefore
    /// carry different account classes in opposite directions.
    pub(super) fn for_interests(&self, remote_size: usize) -> Self {
        match self {
            Self::Shared { slot, .. } => Self::Shared {
                slot: *slot,
                size: remote_size,
            },
            other => other.clone(),
        }
    }

    pub(super) fn permits(&self, account: &str, options: &RouteOptions) -> bool {
        match self {
            Self::Legacy => true,
            Self::Shared { size, slot } => {
                !options.pinned_accounts.iter().any(|name| name == account)
                    && index(account, *size) == *slot
            }
            Self::Dedicated {
                account: assigned, ..
            } => account == assigned,
        }
    }

    pub(super) fn add_info(&self, info: &mut Value) {
        match self {
            Self::Legacy => (),
            Self::Shared { size, slot } => {
                info["route_pool_size"] = json!(size);
                if *slot != 0 {
                    info["route_pool_idx"] = json!(slot);
                }
            }
            Self::Dedicated { size, account } => {
                info["route_pool_size"] = json!(size);
                info["route_account"] = json!(account);
            }
        }
    }
}

impl RouteOptions {
    pub(super) fn listener_lane(&self) -> Lane {
        self.pool_size
            .map(|size| Lane::Shared { size, slot: 0 })
            .unwrap_or_default()
    }

    pub(super) fn lanes(&self, remote: usize) -> Vec<Lane> {
        match self.pool_size {
            None => vec![Lane::Legacy],
            Some(size) => (0..size.max(remote))
                .map(|slot| Lane::Shared { size, slot })
                .chain(self.pinned_accounts.iter().map(|name| Lane::Dedicated {
                    size,
                    account: name.clone(),
                }))
                .collect(),
        }
    }

    pub(super) fn resolve_lane(
        &self,
        proposed: &Lane,
        dialed: bool,
        info: &Value,
    ) -> io::Result<Lane> {
        let number = |field: &str| -> io::Result<usize> {
            match info.get(field) {
                None => Ok(0),
                Some(value) => value
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| bad("invalid route pool number")),
            }
        };
        let remote_size = number("route_pool_size")?;
        let slot = number("route_pool_idx")?;
        let name = match info.get("route_account") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|name| wire::token(name))
                    .ok_or_else(|| bad("invalid dedicated account"))?,
            ),
        };
        let Some(size) = self.pool_size else {
            if name.is_some() || slot != 0 {
                return Err(bad("dedicated or indexed route on an unpooled server"));
            }
            return Ok(Lane::Legacy);
        };
        if remote_size == 0 {
            if slot != 0
                || name.is_some()
                || !matches!(proposed, Lane::Legacy | Lane::Shared { slot: 0, .. })
            {
                return Err(bad("unexpected lane on legacy route"));
            }
            // An old listener, or one that explicitly opted out of pools.
            // A single ordinary account-qualified connection handles all accounts.
            return Ok(Lane::Legacy);
        }
        let effective = size.max(remote_size);
        if remote_size > MAX_SIZE || slot >= effective {
            return Err(bad("pool size or lane index out of range"));
        }
        if dialed {
            if name.is_some()
                || slot != 0
                || matches!(proposed,Lane::Shared{slot,..} if *slot >=effective)
            {
                return Err(bad("listener cannot override chosen route"));
            }
            return Ok(proposed.clone());
        }
        if let Some(name) = name {
            if slot != 0 || !self.pinned_accounts.iter().any(|a| a == name) {
                return Err(bad("unsupported dedicated route account"));
            }
            return Ok(Lane::Dedicated {
                size,
                account: name.to_owned(),
            });
        }
        Ok(Lane::Shared { size, slot })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn go_reference_account_buckets() {
        let cases = [("A", 0), ("B", 0), ("C", 1), ("E", 1), ("G", 2), ("P", 1)];
        for (account, expected) in cases {
            assert_eq!(index(account, 3), expected);
        }
        let options = RouteOptions {
            pool_size: Some(3),
            pinned_accounts: vec!["P".to_owned()],
            ..Default::default()
        };
        for (account, _) in cases {
            assert_eq!(
                options
                    .lanes(3)
                    .iter()
                    .filter(|lane| lane.permits(account, &options))
                    .count(),
                1
            );
        }
    }
}
