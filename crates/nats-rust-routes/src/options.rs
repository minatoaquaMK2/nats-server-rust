//! Route configuration extensions kept separate from the original ServerConfig
//! struct to preserve struct-literal users of the embeddable server API.
use super::{bad, pool, wire, Inner, Lane, ServerConfig, State};
use bytes::Bytes;
use rand::{distributions::Alphanumeric, Rng};
use serde_json::Value;
use std::{io, net::SocketAddr};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RouteOptions {
    /// A port of 0 substitutes the actual bound route port.
    pub cluster_advertise: Option<SocketAddr>,
    /// A port of 0 substitutes the actual bound client port.
    pub client_advertise: Option<SocketAddr>,
    pub no_advertise: bool,
    /// Extra TCP attempts for implicitly discovered routes. Explicit routes
    /// continue reconnecting indefinitely, independently of this option.
    pub connect_retries: i32,
    pub pool_size: Option<usize>,
    pub pinned_accounts: Vec<String>,
}

impl RouteOptions {
    pub(super) fn validate(&self) -> io::Result<()> {
        if self
            .cluster_advertise
            .into_iter()
            .chain(self.client_advertise)
            .any(|addr| !addr.ip().is_loopback())
        {
            return Err(bad("only loopback advertisements are supported"));
        }
        if self
            .pool_size
            .is_some_and(|size| !(1..=pool::MAX_SIZE).contains(&size))
            || self.pinned_accounts.len() > pool::MAX_SIZE
            || self.pool_size.is_none() && !self.pinned_accounts.is_empty()
            || self
                .pinned_accounts
                .iter()
                .enumerate()
                .any(|(i, a)| !wire::token(a) || self.pinned_accounts[..i].contains(a))
        {
            return Err(bad("invalid route pool size or pinned accounts"));
        }
        Ok(())
    }
}

pub(super) fn generated_name() -> String {
    rand::thread_rng()
        .sample_iter(Alphanumeric)
        .take(22)
        .map(char::from)
        .collect()
}

impl State {
    pub(super) fn live_config(&self, config: &ServerConfig) -> ServerConfig {
        let mut current = config.clone();
        current.cluster_name.clone_from(&self.cluster_name);
        current
    }
}

impl Inner {
    pub(super) fn greeting(&self, dialed: bool, gossip: u8, lane: &Lane) -> Bytes {
        let state = self.state();
        let mut config = state.live_config(&self.config);
        if let Some(mut addr) = self.options.cluster_advertise {
            if addr.port() == 0 {
                addr.set_port(config.listen.port());
            }
            config.listen = addr;
        }
        wire::greeting(
            &config,
            dialed,
            self.local_client.as_deref(),
            gossip,
            state.dynamic,
            self.options.cluster_advertise.is_some(),
            lane,
        )
    }

    /// Static configuration wins over generated names. For two generated
    /// names both servers select the lexicographically larger one. A mismatched
    /// connection may need one reconnect to pick up the winning greeting.
    pub(super) fn negotiate(&self, info: &Value, connect: bool) -> io::Result<String> {
        let remote = info["cluster"]
            .as_str()
            .filter(|name| wire::token(name))
            .ok_or_else(|| bad("expected route cluster name"))?;
        let dynamic = info["cluster_dynamic"].as_bool().unwrap_or(false);
        let mut expected = self.config.clone();
        expected.cluster_name = remote.to_owned();
        let id = wire::validate_handshake(&expected, info, connect)?;
        let mut state = self.state();
        if state.cluster_name != remote {
            if !state.dynamic || dynamic && state.cluster_name.as_str() >= remote {
                return Err(bad("cluster name conflict"));
            }
            // Existing links negotiated against a different cluster cannot
            // continue carrying interest. Configured seeds will reconnect.
            for peer in state.peers.values() {
                peer.cancel.notify_one();
            }
            state.peers.clear();
            state.cluster_name = remote.to_owned();
            state.dynamic = dynamic;
            self.changed();
        } else if !dynamic {
            state.dynamic = false;
        }
        Ok(id)
    }
}
