// SPDX-License-Identifier: Apache-2.0
//! Closed TLS transport for provisioned control planes only.
use super::{bad, Reader, Writer};
use nats_rust_transports::PeerTls;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::{IpAddr, SocketAddr},
};
use tokio::{io::BufReader, net::TcpStream};

/// Exact socket and leaf-certificate pin for each of the three NKey identities.
pub struct PrivateRoutes {
    tls: PeerTls,
    pins: BTreeMap<SocketAddr, [u8; 32]>,
    pub(super) clients: ClientEndpoints,
}

/// Only roster-derived addresses can reach client INFO. A peer can withhold
/// its own address but cannot select a destination.
#[derive(Default)]
pub(super) struct ClientEndpoints(BTreeMap<SocketAddr, SocketAddr>);

impl ClientEndpoints {
    fn checked(
        pins: &BTreeMap<SocketAddr, [u8; 32]>,
        local: SocketAddr,
        clients: BTreeMap<SocketAddr, SocketAddr>,
    ) -> io::Result<Self> {
        if !clients.keys().eq(pins.keys())
            || !clients.values().any(|&client| client == local)
            || clients.iter().any(|(route, client)| {
                route.ip() != client.ip() || route == client || client.port() < 1024
            })
        {
            return Err(bad(
                "client endpoints do not match the pinned private routes",
            ));
        }
        Ok(Self(clients))
    }

    pub(super) fn local(&self, route: SocketAddr) -> Option<String> {
        self.0.get(&route).map(ToString::to_string)
    }

    pub(super) fn peer(
        &self,
        route: SocketAddr,
        offer: Option<SocketAddr>,
    ) -> io::Result<Vec<String>> {
        if self.0.is_empty() || offer.is_none() {
            return Ok(Vec::new());
        }
        match self.0.get(&route) {
            Some(client) if Some(*client) == offer => Ok(vec![client.to_string()]),
            _ => Err(bad("advertised client differs from pinned deployment")),
        }
    }
}

impl PrivateRoutes {
    pub fn new(
        tls: PeerTls,
        listen: SocketAddr,
        pins: BTreeMap<SocketAddr, [u8; 32]>,
    ) -> io::Result<Self> {
        let (ip, pin) = tls.identity();
        if listen.ip() != ip
            || pins.get(&listen) != Some(&pin)
            || pins.len() != 3
            || pins.values().collect::<BTreeSet<_>>().len() != 3
            || pins
                .keys()
                .map(SocketAddr::ip)
                .collect::<BTreeSet<_>>()
                .len()
                != 3
            || pins.keys().any(|addr| {
                addr.port() < 1024 || !matches!(addr.ip(), IpAddr::V4(v) if v.is_private())
            })
        {
            return Err(bad(
                "private routes require three distinct pinned hosts and certificates",
            ));
        }
        Ok(Self {
            tls,
            pins,
            clients: ClientEndpoints::default(),
        })
    }

    pub fn with_client_endpoints(
        mut self,
        local: SocketAddr,
        clients: BTreeMap<SocketAddr, SocketAddr>,
    ) -> io::Result<Self> {
        if local.ip() != self.tls.identity().0 {
            return Err(bad(
                "local client address differs from private TLS identity",
            ));
        }
        self.clients = ClientEndpoints::checked(&self.pins, local, clients)?;
        Ok(self)
    }

    pub(super) fn contains(&self, addr: SocketAddr) -> bool {
        self.pins.contains_key(&addr)
    }

    pub(super) fn accepts(&self, addr: SocketAddr) -> bool {
        addr.ip() != self.tls.identity().0
            && self.pins.keys().any(|endpoint| endpoint.ip() == addr.ip())
    }

    pub(super) async fn split(
        &self,
        stream: TcpStream,
        dialed: bool,
    ) -> io::Result<(Reader, Writer)> {
        let addr = stream.peer_addr()?;
        let (_, pin) = self
            .pins
            .iter()
            .find(|(endpoint, _)| endpoint.ip() == addr.ip() && (!dialed || **endpoint == addr))
            .ok_or_else(|| bad("route outside pinned addresses"))?;
        let tls = self.tls.wrap(stream, dialed, *pin).await?;
        let (read, writer) = tokio::io::split(tls);
        Ok((BufReader::new(Box::new(read)), Box::new(writer)))
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_discovery_binds_each_offer_to_its_own_provisioned_pair() {
        let [a, b, c] = ["10.77.0.11", "10.77.0.22", "10.77.0.33"]
            .map(|ip| format!("{ip}:6222").parse::<SocketAddr>().unwrap());
        let pins = BTreeMap::from([(a, [1; 32]), (b, [2; 32]), (c, [3; 32])]);
        let [x, y, z] = ["10.77.0.11:4222", "10.77.0.22:4229", "10.77.0.33:4433"]
            .map(|s| s.parse::<SocketAddr>().unwrap());
        let clients = BTreeMap::from([(a, x), (b, y), (c, z)]);
        let hidden = ClientEndpoints::default();
        assert_eq!(hidden.local(a), None);
        assert!(hidden.peer(b, Some(y)).unwrap().is_empty());
        let map = ClientEndpoints::checked(&pins, x, clients.clone()).unwrap();
        assert_eq!(map.local(a).unwrap(), x.to_string());
        assert!(map.peer(b, None).unwrap().is_empty());
        assert_eq!(map.peer(b, Some(y)).unwrap(), [y.to_string()]);
        for wrong in [x, z, b, "10.77.0.22:4222".parse().unwrap()] {
            assert!(map.peer(b, Some(wrong)).is_err());
        }
        assert!(map.peer(z, Some(z)).is_err());
        assert!(ClientEndpoints::checked(&pins, a, clients.clone()).is_err());
        for invalid in [
            BTreeMap::from([(a, x), (b, y)]),
            BTreeMap::from([(a, x), (b, z), (c, y)]),
            BTreeMap::from([(a, x), (b, b), (c, z)]),
            BTreeMap::from([(a, x), (b, "10.77.0.22:80".parse().unwrap()), (c, z)]),
            BTreeMap::from([(a, x), (b, y), (z, c)]),
        ] {
            assert!(ClientEndpoints::checked(&pins, x, invalid).is_err());
        }
    }
}
