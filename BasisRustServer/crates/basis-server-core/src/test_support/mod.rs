//! Fixtures for tests that need direct access to server or transport state.
pub(crate) mod ingress;
mod loopback;

use crate::{upload_budget, ConnectedPeer, ReadyMessage};
use basis_transport::{PacketProperty, PeerId, PeerSession, ServerEvent, TransportHandle};
pub(crate) use loopback::*;
use parking_lot::Mutex;
use std::{
    net::SocketAddr,
    sync::{atomic::AtomicU64, Arc},
    time::Duration,
};
use tokio::{net::UdpSocket, sync::mpsc, time::timeout};

pub(crate) fn test_ready_message() -> ReadyMessage {
    ready_message("00000000-0000-0000-0000-000000000000", "test")
}

pub(crate) fn connected_peer(id: PeerId, ready: ReadyMessage) -> ConnectedPeer {
    ConnectedPeer {
        id,
        metadata: ready.player_meta_data_message.clone(),
        ready,
        session: None,
        identity_verified: false,
        scene_pending: Arc::new(AtomicU64::new(0)),
        upload_bucket: Arc::new(Mutex::new(upload_budget::Bucket::default())),
        runtime: Default::default(),
    }
}

pub(crate) fn test_connected_peer(id: PeerId) -> ConnectedPeer {
    connected_peer(id, test_ready_message())
}

pub(crate) fn peer_with_session(session: &PeerSession) -> ConnectedPeer {
    ConnectedPeer {
        session: Some(session.clone()),
        ..test_connected_peer(session.peer_id())
    }
}

pub(crate) async fn connect_transport(
    transport: &TransportHandle,
    events: &mut mpsc::Receiver<ServerEvent>,
) -> (UdpSocket, PeerSession) {
    connect_transport_at(transport, events, LOOPBACK, 1).await
}

/// Complete a transport-only handshake and drain the accept before the test sends data.
pub(crate) async fn connect_transport_at(
    transport: &TransportHandle,
    events: &mut mpsc::Receiver<ServerEvent>,
    bind: SocketAddr,
    stamp: i64,
) -> (UdpSocket, PeerSession) {
    let socket =
        loopback::send_connect_request(transport, bind, &loopback::connect_request(stamp)).await;
    let request = timeout(Duration::from_secs(2), async {
        loop {
            if let ServerEvent::ConnectionRequest(request) = events.recv().await.unwrap() {
                break request;
            }
        }
    })
    .await
    .expect("transport did not receive a connection request");
    let session = transport.accept_session(&request).await.unwrap();
    let mut packet = [0; 1024];
    let len = timeout(Duration::from_secs(2), socket.recv(&mut packet))
        .await
        .expect("client did not receive a connection acceptance")
        .unwrap();
    assert!(len > 0);
    assert_eq!(
        PacketProperty::from_byte(packet[0]),
        Some(PacketProperty::ConnectAccept)
    );
    (socket, session)
}

/// A real connection identity for tests that do not need a running transport.
pub(crate) async fn detached_session() -> PeerSession {
    let (transport, mut events) = TransportHandle::bind(LOOPBACK).await.unwrap();
    let (_, session) = connect_transport(&transport, &mut events).await;
    transport.shutdown();
    session
}
