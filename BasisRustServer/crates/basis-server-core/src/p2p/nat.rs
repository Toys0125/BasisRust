use super::{P2pBroker, P2pSession, P2pSessionTable, SessionState, MAX_SESSION_TOKEN_LEN};
use basis_transport::TransportHandle;
use std::{
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};
use tracing::warn;

pub(super) const INTRODUCTION_BURST: u8 = 4;
pub(super) const INTRODUCTION_WINDOW: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NatEndpoint {
    pub(super) internal: SocketAddr,
    pub(super) external: SocketAddr,
}

struct Introduction {
    initiator: NatEndpoint,
    target: NatEndpoint,
}

impl P2pBroker {
    pub async fn handle_nat_introduction_request(
        &self,
        transport: &TransportHandle,
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        token: String,
    ) {
        if token.is_empty() || token.len() > MAX_SESSION_TOKEN_LEN {
            return;
        }
        let introduction =
            self.table
                .lock()
                .prepare_introduction(transport, local_addr, remote_addr, &token);
        if let Some(introduction) = introduction {
            introduction.send(transport, &token).await;
        }
    }
}

impl P2pSessionTable {
    fn prepare_introduction(
        &mut self,
        transport: &TransportHandle,
        local: SocketAddr,
        remote: SocketAddr,
        token: &str,
    ) -> Option<Introduction> {
        let Some(session) = self.sessions.get_mut(token) else {
            warn!("[P2P] NAT request with unknown token {}", preview(token));
            return None;
        };
        if session.state == SessionState::Awaiting {
            warn!("[P2P] NAT request before session ready {}", preview(token));
            return None;
        }
        let initiator = transport.peer_addr(session.initiator_peer_id)?;
        let target = transport.peer_addr(session.target_peer_id)?;
        // The old endpoint must not be replaced if its peer ID has been reused.
        if session
            .initiator_endpoint
            .is_some_and(|endpoint| !same_endpoint(endpoint.external, initiator))
            || session
                .target_endpoint
                .is_some_and(|endpoint| !same_endpoint(endpoint.external, target))
        {
            return None;
        }
        // Bind slots to the transport participants, regardless of arrival order.
        // A retry (including an IPv4-mapped alias) can only update its own slot.
        match (
            same_endpoint(remote, initiator),
            same_endpoint(remote, target),
        ) {
            (true, false) => {
                session.initiator_endpoint = Some(NatEndpoint {
                    internal: local,
                    external: initiator,
                })
            }
            (false, true) => {
                session.target_endpoint = Some(NatEndpoint {
                    internal: local,
                    external: target,
                })
            }
            _ => {
                warn!(
                    "[P2P] NAT request endpoint does not match a unique session participant {}",
                    preview(token)
                );
                return None;
            }
        }
        let introduction = Introduction {
            initiator: session.initiator_endpoint?,
            target: session.target_endpoint?,
        };
        if !session.admit_introduction(Instant::now()) {
            return None;
        }
        session.state = SessionState::Punched;
        Some(introduction)
    }
}

impl P2pSession {
    fn admit_introduction(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.introduction_window_started) >= INTRODUCTION_WINDOW {
            self.introduction_window_started = now;
            self.introduction_sends_in_window = 0;
        }
        if self.introduction_sends_in_window >= INTRODUCTION_BURST {
            return false;
        }
        self.introduction_sends_in_window += 1;
        true
    }
}

impl Introduction {
    async fn send(self, transport: &TransportHandle, token: &str) {
        let (mut a, mut b) = (self.initiator, self.target);
        let prediction_count = prediction_count(a.external, b.external);
        if prediction_count == 0 && a.internal.ip().to_canonical() == b.internal.ip().to_canonical()
        {
            a.internal = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), a.internal.port());
            b.internal = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), b.internal.port());
        }
        // Responses are unacknowledged UDP. Either peer may have missed the
        // first introduction, so retries need the full prediction window too.
        if let Err(err) = transport
            .send_nat_introduce(
                a.internal,
                a.external,
                prediction_count,
                b.internal,
                b.external,
                prediction_count,
                token,
            )
            .await
        {
            warn!("[P2P] failed NAT introduce for {}: {err:#}", preview(token));
        }
    }
}

fn preview(token: &str) -> &str {
    token.get(..8).unwrap_or(token)
}

pub(super) fn same_endpoint(a: SocketAddr, b: SocketAddr) -> bool {
    a.port() == b.port() && a.ip().to_canonical() == b.ip().to_canonical()
}

pub(super) fn prediction_count(a_external: SocketAddr, b_external: SocketAddr) -> u8 {
    if a_external.ip().to_canonical() == b_external.ip().to_canonical() {
        0
    } else {
        32
    }
}
