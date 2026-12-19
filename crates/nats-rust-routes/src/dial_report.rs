// SPDX-License-Identifier: Apache-2.0
//! A dial episode's logs are independent of transport retry and admission.
use super::{Inner, Protocol, HANDSHAKE};
use std::{io, net::SocketAddr, sync::Mutex};
use tokio::{net::TcpStream, time::timeout};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DialReportPolicy {
    pub connect: i64,
    pub reconnect: i64,
}

impl Default for DialReportPolicy {
    fn default() -> Self {
        Self {
            connect: 3600,
            reconnect: 1,
        }
    }
}

impl DialReportPolicy {
    pub fn normalized(self) -> Self {
        let default = Self::default();
        Self {
            connect: if self.connect == 0 {
                default.connect
            } else {
                self.connect
            },
            reconnect: if self.reconnect == 0 {
                default.reconnect
            } else {
                self.reconnect
            },
        }
    }

    fn level(self, connected: bool, attempt: u64) -> &'static str {
        let policy = self.normalized();
        let period = if connected {
            policy.reconnect
        } else {
            policy.connect
        }
        .unsigned_abs();
        if attempt == 1 || attempt % period == 0 {
            "ERR"
        } else {
            "DBG"
        }
    }
}

type Sink = dyn Fn(&'static str, &'static str, SocketAddr, u64, &io::Error) + Send + Sync;

/// Writable log policy shared with already running dial loops. The callback
/// receives a severity, transport name, endpoint, attempt index, and OS error.
pub struct DialReporter {
    policy: Mutex<DialReportPolicy>,
    sink: Box<Sink>,
}

impl DialReporter {
    pub fn new(
        policy: DialReportPolicy,
        sink: impl Fn(&'static str, &'static str, SocketAddr, u64, &io::Error) + Send + Sync + 'static,
    ) -> Self {
        Self {
            policy: Mutex::new(policy.normalized()),
            sink: Box::new(sink),
        }
    }

    pub fn update(&self, policy: DialReportPolicy) {
        *self.policy.lock().expect("dial report policy poisoned") = policy.normalized();
    }

    fn report(&self, protocol: Protocol, addr: SocketAddr, attempt: &DialAttempt, err: &io::Error) {
        let policy = *self.policy.lock().expect("dial report policy poisoned");
        let name = match protocol {
            Protocol::Route => "route",
            Protocol::Leaf => "leafnode",
            Protocol::Gateway => "gateway",
        };
        (self.sink)(
            policy.level(attempt.connected, attempt.failures),
            name,
            addr,
            attempt.failures,
            err,
        );
    }
}

#[derive(Default)]
pub(super) struct DialAttempt {
    failures: u64,
    connected: bool,
}

impl Inner {
    pub(super) fn observe_dial(
        &self,
        addr: SocketAddr,
        attempt: &mut DialAttempt,
        outcome: &io::Result<TcpStream>,
    ) {
        if let Some(report) = &self.dial_reporter {
            match outcome {
                Ok(_) => {
                    attempt.failures = 0;
                    attempt.connected = true;
                }
                Err(error) => {
                    attempt.failures = attempt.failures.saturating_add(1);
                    report.report(self.protocol, addr, attempt, error);
                }
            }
        }
    }

    pub(super) async fn timed_dial(
        &self,
        addr: SocketAddr,
        attempt: &mut DialAttempt,
    ) -> io::Result<TcpStream> {
        let dial = async {
            if self
                .control
                .as_ref()
                .is_some_and(super::control::Plane::private)
            {
                // Bind the source as well. Another NIC must never acquire a voter's identity.
                let socket = tokio::net::TcpSocket::new_v4()?;
                socket.bind(SocketAddr::new(self.config.listen.ip(), 0))?;
                return socket.connect(addr).await;
            }
            TcpStream::connect(addr).await
        };
        let result = timeout(HANDSHAKE, dial).await.unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "TCP connection timed out",
            ))
        });
        self.observe_dial(addr, attempt, &result);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_failure_and_multiples_use_the_current_phase_policy() {
        let defaults = DialReportPolicy::default();
        assert_eq!(defaults.level(false, 1), "ERR");
        assert_eq!(defaults.level(false, 2), "DBG");
        assert_eq!(defaults.level(false, 3600), "ERR");
        assert_eq!(defaults.level(true, 2), "ERR");
        let configured = DialReportPolicy {
            connect: 3,
            reconnect: 5,
        };
        assert_eq!(configured.level(false, 5), "DBG");
        assert_eq!(configured.level(true, 5), "ERR");
        let replaced = DialReportPolicy {
            connect: -5,
            reconnect: 0,
        };
        assert_eq!(replaced.level(false, 5), "ERR");
        assert_eq!(replaced.level(true, 2), "ERR");
    }
}
