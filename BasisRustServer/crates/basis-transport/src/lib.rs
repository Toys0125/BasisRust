//! LiteNetLib-compatible transport for Basis.
//!
//! The socket-independent [wire] and [framing] modules expose borrowed packet views for clients.
//! [TransportHandle] manages sockets and sessions. Work queued for a connection
//! should retain its [PeerSession] so an ID reused later cannot receive it.

mod admission;
mod config;
mod event;
mod fragment;
pub mod framing;
mod handle;
mod lifecycle;
#[cfg(target_os = "linux")]
mod linux_udp;
mod loops;
mod mtu;
mod nat;
mod peer;
mod pre_auth;
mod receive;
mod reliable;
mod reorder_budget;
mod seal;
mod sealed_inbound;
mod session_gate;
mod stats;
mod unreliable;
pub mod wire;

pub use admission::{OrderedAdmissionConfig, OrderedAdmissionPermit, OrderedEvent};
pub use config::TransportConfig;
pub use event::{
    ConnectionRequest, DisconnectReason, LifecycleEventReceivers, PeerId, PeerSnapshot,
    RealtimeHandler, Result, ServerEvent, TransportError,
};
pub use fragment::MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES;
pub use handle::TransportHandle;
pub use peer::PeerSession;
pub use reorder_budget::ReorderBudgetSnapshot;
#[cfg(feature = "test-support")]
pub use seal::TestPacketCipher;
pub use seal::{OutboundSeal, SealError};
pub use session_gate::PeerSessionReadLease;
pub use stats::{TransportDepthSnapshot, TransportStatsSnapshot};
pub use unreliable::{clear_current_thread_send_scratch, UnreliablePacket};
pub use wire::{
    dotnet_utc_ticks, relative_sequence, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE,
    LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_FRAGMENTED_HEADER_SIZE,
    LITENETLIB_FRAGMENT_HEADER_SIZE, LITENETLIB_INITIAL_MTU, MAX_SEQUENCE,
    RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};

#[cfg(test)]
mod bench_branches;
#[cfg(test)]
mod tests;
