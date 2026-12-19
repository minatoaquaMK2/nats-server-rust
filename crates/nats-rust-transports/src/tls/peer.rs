// SPDX-License-Identifier: Apache-2.0
//! One immutable TLS identity for the client listener and both route directions.
use super::{certificates, invalid, BoxIo, Tls};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufReader},
    net::{IpAddr, Ipv4Addr},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::net::TcpStream;
use tokio_rustls::{
    rustls::{
        self,
        client::{danger::ServerCertVerifier, WebPkiServerVerifier},
        pki_types::{CertificateDer, ServerName, UnixTime},
        server::WebPkiClientVerifier,
        ClientConfig, RootCertStore, ServerConfig,
    },
    TlsAcceptor, TlsConnector,
};

#[derive(Clone)]
pub struct PeerTls {
    addr: Ipv4Addr,
    pin: [u8; 32],
    accept: TlsAcceptor,
    connect: TlsConnector,
    verify: Arc<WebPkiServerVerifier>,
}

impl PeerTls {
    /// Preflight checks the key, IP SAN, both extended key usages and current
    /// chain. Client connections still speak NATS INFO followed by TLS.
    pub fn load(addr: Ipv4Addr, cert: &Path, key: &Path, ca: &Path) -> io::Result<(Self, Tls)> {
        if !addr.is_private() {
            return Err(invalid("dedicated private IPv4 address required"));
        }
        let chain = certificates(cert)?;
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
            .ok_or_else(|| invalid("missing TLS private key"))?;
        let mut roots = RootCertStore::empty();
        for root in certificates(ca)? {
            roots.add(root).map_err(invalid)?;
        }
        let roots = Arc::new(roots);
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verify = WebPkiServerVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(invalid)?;
        let client_auth = WebPkiClientVerifier::builder_with_provider(roots, provider.clone())
            .build()
            .map_err(invalid)?;
        let (leaf, intermediates) = chain
            .split_first()
            .ok_or_else(|| invalid("empty TLS chain"))?;
        let pin = Sha256::digest(leaf.as_ref()).into();
        let now = UnixTime::now();
        verify
            .verify_server_cert(
                leaf,
                intermediates,
                &ServerName::from(IpAddr::V4(addr)),
                &[],
                now,
            )
            .map_err(invalid)?;
        client_auth
            .verify_client_cert(leaf, intermediates, now)
            .map_err(invalid)?;

        let versions = &[&rustls::version::TLS13];
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(versions)
            .map_err(invalid)?;
        let client_port = server
            .clone()
            .with_no_client_auth()
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(invalid)?;
        let mut incoming = server
            .with_client_cert_verifier(client_auth)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(invalid)?;
        incoming.send_tls13_tickets = 0;
        let mut outgoing = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(invalid)?
            .with_webpki_verifier(verify.clone())
            .with_client_auth_cert(chain, key)
            .map_err(invalid)?;
        outgoing.resumption = rustls::client::Resumption::disabled();
        Ok((
            Self {
                addr,
                pin,
                verify,
                accept: TlsAcceptor::from(Arc::new(incoming)),
                connect: TlsConnector::from(Arc::new(outgoing)),
            },
            Tls {
                acceptor: TlsAcceptor::from(Arc::new(client_port)),
                verify: false,
                handshake_first: false,
                timeout: Duration::from_secs(2),
                info_fallback: None,
            },
        ))
    }

    pub fn identity(&self) -> (Ipv4Addr, [u8; 32]) {
        (self.addr, self.pin)
    }

    fn check(
        &self,
        certs: Option<&[CertificateDer<'_>]>,
        remote: IpAddr,
        expected: [u8; 32],
    ) -> io::Result<()> {
        let (leaf, intermediates) = certs
            .and_then(|c| c.split_first())
            .ok_or_else(|| invalid("missing peer certificate"))?;
        if Sha256::digest(leaf.as_ref())[..] != expected {
            return Err(invalid("route certificate differs from its deployment pin"));
        }
        // The TLS acceptor verified clientAuth. Also bind its certificate
        // to the observed source address, just as the dialer does.
        self.verify
            .verify_server_cert(
                leaf,
                intermediates,
                &ServerName::from(remote),
                &[],
                UnixTime::now(),
            )
            .map_err(invalid)?;
        Ok(())
    }

    /// The enclosing route handshake deadline also covers TLS. No INFO,
    /// CONNECT, subjects or control traffic passes before authentication.
    pub async fn wrap(&self, stream: TcpStream, dialed: bool, pin: [u8; 32]) -> io::Result<BoxIo> {
        let ip = stream.peer_addr()?.ip();
        if stream.local_addr()?.ip() != self.addr || ip == self.addr || pin == self.pin {
            return Err(invalid("unexpected private route endpoints"));
        }
        if dialed {
            let tls = self.connect.connect(ServerName::from(ip), stream).await?;
            self.check(tls.get_ref().1.peer_certificates(), ip, pin)?;
            Ok(Box::new(tls))
        } else {
            let tls = self.accept.accept(stream).await?;
            self.check(tls.get_ref().1.peer_certificates(), ip, pin)?;
            Ok(Box::new(tls))
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };
    use std::fs;

    #[test]
    fn peer_pin_adds_identity_to_chain_and_ip_checks() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("root");
        let cert = dir.path().join("cert");
        let key = dir.path().join("key");
        let root_key = KeyPair::generate().unwrap();
        let mut root = CertificateParams::default();
        root.distinguished_name.push(DnType::CommonName, "isolated");
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        fs::write(&ca, root.self_signed(&root_key).unwrap().pem()).unwrap();
        let signer = Issuer::new(root, root_key);
        let local = Ipv4Addr::new(10, 77, 0, 11);
        let peer = Ipv4Addr::new(10, 77, 0, 22);
        let issue = |ip: Ipv4Addr, usages| {
            let mut params = CertificateParams::new(vec![ip.to_string()]).unwrap();
            params.extended_key_usages = usages;
            let private = KeyPair::generate().unwrap();
            let signed = params.signed_by(&private, &signer).unwrap();
            fs::write(&cert, signed.pem()).unwrap();
            fs::write(&key, private.serialize_pem()).unwrap();
            let der = signed.der().clone();
            let pin: [u8; 32] = Sha256::digest(der.as_ref()).into();
            (vec![der], pin)
        };
        let (_, local_pin) = issue(local, vec![]);
        let (tls, _) = PeerTls::load(local, &cert, &key, &ca).unwrap();
        assert_eq!(tls.identity(), (local, local_pin));
        assert!(PeerTls::load(peer, &cert, &key, &ca).is_err());
        let (chain, expected) = issue(peer, vec![]);
        tls.check(Some(&chain), peer.into(), expected).unwrap();
        assert!(tls.check(Some(&chain), local.into(), expected).is_err());
        assert!(tls.check(None, peer.into(), expected).is_err());
        let (replacement, changed) = issue(peer, vec![]);
        tls.check(Some(&replacement), peer.into(), changed).unwrap();
        assert!(tls
            .check(Some(&replacement), peer.into(), expected)
            .is_err());
        for usage in [
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ] {
            issue(local, vec![usage]);
            assert!(PeerTls::load(local, &cert, &key, &ca).is_err());
        }
    }
}
