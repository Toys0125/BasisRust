mod introductions;
mod lifecycle;
mod signaling;

use super::*;
use basis_transport::{PacketProperty, PeerSession, ServerEvent};
use std::{net::SocketAddr, time::Duration};
use tokio::{net::UdpSocket, time::timeout};

async fn connected_signal_peer(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<ServerEvent>,
) -> (UdpSocket, PeerSession) {
    connected_signal_peer_at(transport, events, "127.0.0.1:0".parse().unwrap()).await
}

async fn connected_signal_peer_at(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<ServerEvent>,
    bind: SocketAddr,
) -> (UdpSocket, PeerSession) {
    let socket = UdpSocket::bind(bind).await.unwrap();
    let mut request = NetWriter::new();
    request.put_u8(PacketProperty::ConnectRequest as u8);
    request.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
    request.put_i64(123);
    request.put_i32(0);
    request.put_u8(16);
    request.put_bytes(&[0; 16]);
    socket
        .send_to(request.as_slice(), transport.local_addr().unwrap())
        .await
        .unwrap();
    let request = timeout(Duration::from_secs(2), async {
        loop {
            if let ServerEvent::ConnectionRequest(request) = events.recv().await.unwrap() {
                break request;
            }
        }
    })
    .await
    .unwrap();
    let peer = transport.accept_session(&request).await.unwrap();
    let mut packet = [0; 1024];
    timeout(Duration::from_secs(2), socket.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        PacketProperty::from_byte(packet[0]),
        Some(PacketProperty::ConnectAccept)
    );
    (socket, peer)
}

async fn assert_no_signal_queued(transport: &TransportHandle, peer: &PeerSession) {
    timeout(Duration::from_secs(2), async {
        // reliable_idle takes the send-turn lock, so dispatch cannot hide
        // a packet while moving it between queued and pending state.
        while !transport.reliable_idle(peer) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unexpected reliable signal queued for peer");
}

async fn receive_signal(socket: &UdpSocket) -> Vec<u8> {
    timeout(Duration::from_secs(2), async {
        let mut packet = [0; 2048];
        loop {
            let (len, _) = socket.recv_from(&mut packet).await.unwrap();
            let mut frame = &packet[..len];
            if PacketProperty::from_byte(frame[0]) == Some(PacketProperty::Merged) {
                let mut reader = NetReader::new(&frame[1..]);
                let size = reader.get_u16().unwrap() as usize;
                frame = reader.get_bytes(size).unwrap();
            }
            if frame.len() >= 4
                && PacketProperty::from_byte(frame[0]) == Some(PacketProperty::Channeled)
            {
                assert_eq!(
                    frame[3],
                    DeliveryMethod::channel_id(channels::P2P, DeliveryMethod::ReliableOrdered)
                );
                return frame[4..].to_vec();
            }
        }
    })
    .await
    .expect("registered counterpart did not receive its P2P signal")
}

impl P2pBroker {
    #[track_caller]
    fn snapshot(&self, token: &str) -> P2pSession {
        let table = self.table.lock();
        let session = &table.sessions[token];
        for peer in [session.initiator_peer_id, session.target_peer_id] {
            assert!(table.peer_sessions[&peer].contains(token));
        }
        session.clone()
    }

    #[track_caller]
    fn assert_empty(&self) {
        let table = self.table.lock();
        assert!(table.sessions.is_empty());
        assert!(table.peer_sessions.is_empty());
        assert!(self.offloaded_pairs.is_empty());
    }

    fn claim_for_test(&self, token: &str, session: P2pSession) -> bool {
        self.table.lock().claim(token, session, |_| true)
    }
}

fn encode_signal(sub: u8, other_player_id: PeerId, token: &str) -> Vec<u8> {
    encode_signal_with_key(sub, other_player_id, token, None)
}

fn encode_signal_with_key(
    sub: u8,
    other_player_id: PeerId,
    token: &str,
    ephemeral_public_key: Option<[u8; 32]>,
) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(sub);
    BasisP2PSignalMessage {
        other_player_id,
        session_token: token.into(),
        ephemeral_public_key,
    }
    .serialize(&mut writer)
    .unwrap();
    writer.as_slice().to_vec()
}

fn ready_broker_for(token: &str, initiator: PeerId, target: PeerId) -> P2pBroker {
    let broker = P2pBroker::default();
    let mut session = P2pSession::new(initiator, target);
    session.state = SessionState::ReadyForPunch;
    assert!(broker.claim_for_test(token, session));
    broker
}
