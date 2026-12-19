use super::{deadline, invalid, BoxIo};
#[cfg(feature = "private-routes")]
mod peer;
#[cfg(feature = "private-routes")]
pub use peer::PeerTls;
use std::fs::File;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::{
    rustls::{
        self, pki_types::CertificateDer, server::WebPkiClientVerifier, RootCertStore, ServerConfig,
    },
    TlsAcceptor,
};

#[derive(Clone, Debug)]
pub struct TlsConfig {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_file: Option<PathBuf>,
    pub verify: bool,
    pub handshake_first: bool,
    pub timeout: Duration,
}

/// Additional options, all explicitly disabled by default.
#[derive(Clone, Copy, Debug, Default)]
pub struct TlsOptions {
    /// Require any client certificate presented to validate, but allow no certificate.
    pub verify_optional: bool,
    /// Limit the server to TLS 1.3 instead of permitting TLS 1.2 and TLS 1.3.
    pub tls13_only: bool,
    /// Wait this long for a TLS-first client before sending an unencrypted INFO.
    /// The subsequent TLS handshake is mandatory in either order.
    pub info_fallback: Option<Duration>,
}

#[derive(Clone)]
pub struct Tls {
    acceptor: TlsAcceptor,
    verify: bool,
    handshake_first: bool,
    timeout: Duration,
    info_fallback: Option<Duration>,
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls")
            .field("handshake_first", &self.handshake_first)
            .field("timeout", &self.timeout)
            .field("info_fallback", &self.info_fallback)
            .finish_non_exhaustive()
    }
}

fn certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let mut file = BufReader::new(File::open(path)?);
    let certs = rustls_pemfile::certs(&mut file).collect::<io::Result<Vec<_>>>()?;
    if certs.is_empty() {
        return Err(invalid(format!("no certificates in {}", path.display())));
    }
    Ok(certs)
}

impl Tls {
    pub fn handshake_timeout(&self) -> Duration {
        self.timeout
    }

    pub fn new(config: &TlsConfig) -> io::Result<Self> {
        Self::with_options(config, TlsOptions::default())
    }

    /// Load all material before binding any listeners. Verification never
    /// silently falls back to a different CA or anonymous clients.
    pub fn with_options(config: &TlsConfig, options: TlsOptions) -> io::Result<Self> {
        if config.timeout.is_zero() {
            return Err(invalid("TLS timeout must be positive"));
        }
        if config.verify && options.verify_optional {
            return Err(invalid("verify and verify_optional are mutually exclusive"));
        }
        if let Some(wait) = options.info_fallback {
            if !config.handshake_first || wait.is_zero() {
                return Err(invalid(
                    "INFO fallback needs handshake_first and positive delay",
                ));
            }
        }
        let chain = certificates(&config.cert_file)?;
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(&config.key_file)?))?
            .ok_or_else(|| invalid("no private key in TLS key file"))?;
        let mut roots = RootCertStore::empty();
        if let Some(ca) = &config.ca_file {
            for root in certificates(ca)? {
                roots.add(root).map_err(invalid)?;
            }
        }

        // Select the provider locally, independent of process-wide defaults.
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone());
        let builder = if options.tls13_only {
            builder.with_protocol_versions(&[&rustls::version::TLS13])
        } else {
            builder.with_safe_default_protocol_versions()
        }
        .map_err(invalid)?;
        let builder = if config.verify || options.verify_optional {
            if roots.is_empty() {
                return Err(invalid("client certificate verification requires ca_file"));
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
            let verifier = if options.verify_optional {
                verifier.allow_unauthenticated()
            } else {
                verifier
            };
            builder.with_client_cert_verifier(verifier.build().map_err(invalid)?)
        } else {
            builder.with_no_client_auth()
        };
        let tls = builder.with_single_cert(chain, key).map_err(invalid)?;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(tls)),
            verify: config.verify,
            handshake_first: config.handshake_first,
            timeout: config.timeout,
            info_fallback: options.info_fallback,
        })
    }

    /// Whether this listener should advertise mandatory client certificate verification.
    pub fn requires_client_certificate(&self) -> bool {
        self.verify
    }

    /// Perform TLS only, suitable for WSS and callers handling INFO themselves.
    pub async fn wrap(&self, stream: TcpStream) -> io::Result<BoxIo> {
        let tls = deadline(
            self.timeout,
            "TLS handshake timed out",
            self.acceptor.accept(stream),
        )
        .await?;
        Ok(Box::new(tls))
    }

    /// Write a complete broker-generated INFO line exactly once. Its TLS flags
    /// must describe this listener. Never accept plaintext application data.
    pub async fn accept(&self, mut stream: TcpStream, info: &[u8]) -> io::Result<BoxIo> {
        let first = if let Some(wait) = self.info_fallback {
            // Peek leaves the ClientHello intact. No fallback on TLS errors.
            match tokio::time::timeout(wait, stream.peek(&mut [0])).await {
                Err(_) => false,
                Ok(Ok(0)) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(Ok(_)) => true,
                Ok(Err(error)) => return Err(error),
            }
        } else {
            self.handshake_first
        };
        deadline(self.timeout, "TLS handshake timed out", async {
            if !first {
                stream.write_all(info).await?;
                stream.flush().await?;
            }
            let mut tls = self.acceptor.accept(stream).await?;
            if first {
                tls.write_all(info).await?;
                tls.flush().await?;
            }
            Ok(Box::new(tls) as BoxIo)
        })
        .await
    }
}
