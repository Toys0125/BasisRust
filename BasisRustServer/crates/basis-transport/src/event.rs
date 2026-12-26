//! Transport events and nonblocking event queue policies.
use crate::wire::DeliveryMethod;
use crate::{pre_auth, PeerSession};
use bytes::Bytes;
use std::net::SocketAddr;
use thiserror::Error;
use tokio::sync::mpsc;

pub type PeerId = u16;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("wire serialization error: {0}")]
    Write(#[from] basis_protocol::io::NetWriteError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("packet exceeds fixed MTU for its delivery method")]
    PacketTooLarge,
    #[error("event channel closed")]
    EventChannelClosed,
    #[error("peer ID namespace exhausted")]
    PeerIdExhausted,
    #[error("admission superseded or already accepted")]
    StaleAdmission,
    #[error("invalid reliable fragment sequence from peer {0}")]
    InvalidFragment(PeerId),
    #[error("peer reliable send queue is full")]
    ReliableQueueFull,
}

pub type Result<T> = std::result::Result<T, TransportError>;

#[derive(Debug, Clone)]
pub struct ConnectionRequest {
    pub remote_addr: SocketAddr,
    pub payload: Bytes,
    pub(crate) connection_number: u8,
    pub(crate) connect_time: i64,
    pub local_peer_id: i32,
}

#[derive(Debug, Clone)]
pub struct PeerSnapshot {
    pub id: PeerId,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone)]
pub enum DisconnectReason {
    Remote,
    Timeout,
    Rejected(String),
}

#[derive(Debug, Clone)]
pub enum ServerEvent {
    ConnectionRequest(ConnectionRequest),
    PeerConnected(PeerId),
    PeerDisconnected {
        peer: PeerId,
        session: PeerSession,
        reason: DisconnectReason,
    },
    Message {
        peer: PeerId,
        session: PeerSession,
        channel: u8,
        delivery: DeliveryMethod,
        payload: Bytes,
    },
    NetworkError(String),
    UnconnectedRequest {
        remote_addr: SocketAddr,
        nonce: u16,
        payload: Bytes,
    },
    NatIntroductionRequest {
        remote_addr: SocketAddr,
        local_addr: SocketAddr,
        token: String,
    },
}

pub struct LifecycleEventReceivers {
    pub connections: mpsc::Receiver<ServerEvent>,
    pub disconnects: mpsc::Receiver<ServerEvent>,
}

/// Return true when a message was consumed. Implementations must never block on capacity.
pub type RealtimeHandler = dyn Fn(&ServerEvent, PeerSession) -> bool + Send + Sync;

// Reserve without awaiting: unauthenticated work cannot stall receive workers or
// occupy more than this prefix of the shared queue. Authenticated event semantics stay unchanged.
pub(crate) fn enqueue_pre_auth_event(
    tx: &mpsc::Sender<ServerEvent>,
    event: ServerEvent,
) -> Result<bool> {
    let Some(mut permits) = reserve_pre_auth_events(tx, 1)? else {
        return Ok(false);
    };
    permits.next().unwrap().send(event);
    Ok(true)
}

pub(crate) fn reserve_pre_auth_events(
    tx: &mpsc::Sender<ServerEvent>,
    count: usize,
) -> Result<Option<mpsc::PermitIterator<'_, ServerEvent>>> {
    match tx.try_reserve_many(count) {
        Ok(permits) => {
            if tx.capacity()
                < tx.max_capacity()
                    .saturating_sub(pre_auth::MAX_PENDING_REQUESTS)
            {
                return Ok(None);
            }
            Ok(Some(permits))
        }
        Err(mpsc::error::TrySendError::Full(_)) => Ok(None),
        Err(mpsc::error::TrySendError::Closed(_)) => Err(TransportError::EventChannelClosed),
    }
}

pub(crate) fn try_reserve_lifecycle_event(
    tx: &mpsc::Sender<ServerEvent>,
) -> Result<Option<mpsc::Permit<'_, ServerEvent>>> {
    match tx.try_reserve() {
        Ok(permit) => Ok(Some(permit)),
        Err(mpsc::error::TrySendError::Full(())) => Ok(None),
        Err(mpsc::error::TrySendError::Closed(())) => cold_event_channel_closed(),
    }
}

pub(crate) fn enqueue_lossy_event(
    tx: &mpsc::Sender<ServerEvent>,
    event: ServerEvent,
) -> Result<()> {
    match tx.try_send(event) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
        Err(mpsc::error::TrySendError::Closed(_)) => cold_event_channel_closed(),
    }
}

#[cold]
fn cold_event_channel_closed<T>() -> Result<T> {
    Err(TransportError::EventChannelClosed)
}
