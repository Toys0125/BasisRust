use super::loopback_addr;
use crate::fragment::MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES;
use crate::mtu::{try_send_mtu_probe, MtuProbeState, MAX_MTU_PROBE_ATTEMPTS, MTU_PROBE_INTERVAL};
use crate::wire::{DeliveryMethod, PacketProperty, LITENETLIB_INITIAL_MTU, LITENETLIB_MTU_STEPS};
use crate::{ConnectionRequest, DisconnectReason, ServerEvent, TransportError, TransportHandle};
use basis_protocol::channels;
use basis_protocol::config::ServerConfig;
use bytes::Bytes;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::time;

#[test]
fn mtu_probe_requires_exact_pending_echo_and_stops_after_timeout() {
    let now = Instant::now();
    let mut probe = MtuProbeState::new(now);
    assert!(probe.next_packet(now, 2).is_none());
    let first = probe.next_packet(now + MTU_PROBE_INTERVAL, 2).unwrap();
    assert_eq!(first.len(), 1164);
    assert_eq!(first[0], PacketProperty::MtuCheck as u8 | (2 << 5));
    let mut response = first.clone();
    response[0] = PacketProperty::MtuOk as u8 | (2 << 5);
    let mut forged = response.clone();
    forged[5] ^= 1;
    assert_eq!(probe.accept_response(&forged, 2), None);
    assert_eq!(probe.accept_response(&response, 1), None);
    assert_eq!(probe.accept_response(&response[..1163], 2), None);
    assert_eq!(probe.accept_response(&response, 2), Some(1164));
    assert_eq!(probe.accept_response(&response, 2), None);

    let mut failed = MtuProbeState::new(now);
    for attempt in 0..MAX_MTU_PROBE_ATTEMPTS {
        let packet = failed
            .next_packet(now + MTU_PROBE_INTERVAL * (u32::from(attempt) + 1), 0)
            .unwrap();
        assert_eq!(packet.len(), 1164);
    }
    assert!(failed
        .next_packet(
            now + MTU_PROBE_INTERVAL * (u32::from(MAX_MTU_PROBE_ATTEMPTS) + 1),
            0
        )
        .is_none());
    assert_eq!(failed.next_step, LITENETLIB_MTU_STEPS.len());
}

#[tokio::test]
async fn blocked_mtu_probes_do_not_use_attempts_or_replace_sent_token() {
    let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let addr = client.local_addr().unwrap();
    let now = Instant::now();
    let mut probe = MtuProbeState::new(now);
    server.hooks.blocked_send_addrs.write().insert(addr);
    for interval in 1..=MAX_MTU_PROBE_ATTEMPTS {
        try_send_mtu_probe(
            &mut probe,
            now + MTU_PROBE_INTERVAL * u32::from(interval),
            2,
            |packet| server.try_send_raw_to(packet, addr),
        )
        .unwrap();
        assert_eq!(probe.attempts, 0);
        assert_eq!(probe.pending, None);
        assert_eq!(probe.next_step, 1);
    }

    server.hooks.blocked_send_addrs.write().remove(&addr);
    server.wait_writable().await;
    try_send_mtu_probe(
        &mut probe,
        now + MTU_PROBE_INTERVAL * u32::from(MAX_MTU_PROBE_ATTEMPTS + 1),
        2,
        |packet| server.try_send_raw_to(packet, addr),
    )
    .unwrap();
    let mut received = [0u8; 2048];
    let (len, _) = time::timeout(Duration::from_secs(1), client.recv_from(&mut received))
        .await
        .unwrap()
        .unwrap();
    let mut response = received[..len].to_vec();
    response[0] = PacketProperty::MtuOk as u8 | (2 << 5);
    assert_eq!(probe.attempts, 1);
    let sent_token = probe.pending;

    server.hooks.blocked_send_addrs.write().insert(addr);
    try_send_mtu_probe(
        &mut probe,
        now + MTU_PROBE_INTERVAL * u32::from(MAX_MTU_PROBE_ATTEMPTS + 2),
        2,
        |packet| server.try_send_raw_to(packet, addr),
    )
    .unwrap();
    assert_eq!(probe.pending, sent_token);
    assert_eq!(probe.attempts, 1);
    let mut forged = response.clone();
    forged[5] ^= 1;
    assert_eq!(probe.accept_response(&forged, 2), None);
    assert_eq!(probe.accept_response(&response, 1), None);
    assert_eq!(probe.accept_response(&response, 2), Some(len));
    assert_eq!(probe.accept_response(&response, 2), None);
    server.shutdown();
}

#[tokio::test]
async fn configured_ping_timeout_and_fixed_mtu_reach_the_socket() {
    for (discovery, fixed_mtu) in [(false, 0), (true, 900)] {
        let config = ServerConfig {
            ping_interval: 35,
            disconnect_timeout: 350,
            mtu_discovery: discovery,
            mtu_override: fixed_mtu,
            ..ServerConfig::default()
        };
        let (server, mut events) =
            TransportHandle::bind_with_server_config(loopback_addr(0), &config)
                .await
                .unwrap();
        let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let session = server
            .accept_session(&ConnectionRequest {
                remote_addr: client.local_addr().unwrap(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
                payload: Bytes::new(),
            })
            .await
            .unwrap();
        let mtu = if fixed_mtu == 0 {
            LITENETLIB_INITIAL_MTU
        } else {
            fixed_mtu as usize
        };
        assert_eq!(server.peer_mtu(session.peer_id()), mtu);
        assert!(matches!(
            server
                .send_session(
                    &session,
                    1,
                    DeliveryMethod::ReliableOrdered,
                    &vec![0; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES + 1],
                )
                .await,
            Err(TransportError::PacketTooLarge)
        ));
        if fixed_mtu > 0 {
            assert!(matches!(
                server
                    .send_session(&session, 1, DeliveryMethod::Unreliable, &vec![0; mtu])
                    .await,
                Err(TransportError::PacketTooLarge)
            ));
            let mixed_voice = [(7, vec![0x31; 100], None), (7, vec![0x32; 1_000], None)];
            assert_eq!(
                server
                    .try_send_session_many_unreliable_packets(&session, &mixed_voice)
                    .unwrap(),
                1,
                "an oversized voice frame must not discard a fitting frame"
            );
            let mut voice_buf = [0u8; 2048];
            let len = time::timeout(Duration::from_secs(1), async {
                loop {
                    let len = client.recv(&mut voice_buf).await.unwrap();
                    if PacketProperty::from_byte(voice_buf[0]) == Some(PacketProperty::Unreliable) {
                        break len;
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(len, 102);
            assert!(matches!(
                server
                    .send_session(&session, 7, DeliveryMethod::Unreliable, &vec![0; 1_000])
                    .await,
                Err(TransportError::PacketTooLarge)
            ));
            server
                .send_session(&session, 1, DeliveryMethod::ReliableOrdered, &vec![0; mtu])
                .await
                .unwrap();
        }
        session.state.control.mtu_probe.lock().next_at = Instant::now();
        let mut packet = [0u8; 2048];
        time::timeout(Duration::from_secs(1), async {
            let mut pings = 0;
            while pings < 2 {
                let len = client.recv(&mut packet).await.unwrap();
                assert!(len <= mtu);
                let property = PacketProperty::from_byte(packet[0]);
                assert_ne!(property, Some(PacketProperty::MtuCheck));
                pings += usize::from(property == Some(PacketProperty::Ping));
            }
        })
        .await
        .unwrap();
        time::timeout(Duration::from_secs(2), async {
            while let Some(event) = events.recv().await {
                if matches!(
                    event,
                    ServerEvent::PeerDisconnected {
                        reason: DisconnectReason::Timeout,
                        ..
                    }
                ) {
                    return;
                }
            }
            panic!("transport event stream closed");
        })
        .await
        .unwrap();
        server.shutdown();
    }
}

#[tokio::test]
async fn non_multiple_ping_deadline_precedes_disconnect_timeout() {
    let config = ServerConfig {
        ping_interval: 151,
        disconnect_timeout: 190,
        ..ServerConfig::default()
    };
    let (server, mut events) = TransportHandle::bind_with_server_config(loopback_addr(0), &config)
        .await
        .unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let _session = server
        .accept_session_awaiting_seal(&ConnectionRequest {
            remote_addr: client.local_addr().unwrap(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
            payload: Bytes::new(),
        })
        .await
        .unwrap();
    let started = Instant::now();
    let mut buf = [0u8; 64];
    let len = time::timeout(Duration::from_millis(185), async {
        loop {
            let len = client.recv(&mut buf).await.unwrap();
            if PacketProperty::from_byte(buf[0]) == Some(PacketProperty::Ping) {
                break len;
            }
        }
    })
    .await
    .expect("keepalive ping should arrive before disconnect timeout");
    assert_eq!(len, 3, "keepalive framing stays the legacy three-byte Ping");
    assert_eq!(buf[0] & 0x1f, PacketProperty::Ping as u8);
    assert_eq!(u16::from_le_bytes([buf[1], buf[2]]), 0);
    assert_eq!(
        PacketProperty::from_byte(buf[0]),
        Some(PacketProperty::Ping)
    );
    assert!(started.elapsed() < Duration::from_millis(185));
    time::timeout(Duration::from_secs(1), async {
        while let Some(event) = events.recv().await {
            if matches!(
                event,
                ServerEvent::PeerDisconnected {
                    reason: DisconnectReason::Timeout,
                    ..
                }
            ) {
                return;
            }
        }
        panic!("transport event stream closed");
    })
    .await
    .unwrap();
    server.shutdown();
}

#[tokio::test]
async fn negotiated_mtu_allows_larger_merged_unreliable_datagram() {
    let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer = server
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 1,
            connect_time: 1,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    assert_eq!(server.peer_mtu(peer), LITENETLIB_INITIAL_MTU);

    let mut recv = vec![0u8; 2048];
    time::timeout(Duration::from_secs(5), async {
        while server.peer_mtu(peer) < 1392 {
            let (len, from) = client.recv_from(&mut recv).await.unwrap();
            if recv[0] & 0x1f != PacketProperty::MtuCheck as u8 {
                continue;
            }
            assert_eq!(from, server.local_addr().unwrap());
            assert!(LITENETLIB_MTU_STEPS.contains(&len));
            let mut response = recv[..len].to_vec();
            response[0] = (response[0] & 0xe0) | PacketProperty::MtuOk as u8;
            client.send_to(&response, from).await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(server.peer_mtu(peer) >= 1392);

    let packets = [
        (channels::CHAT, Bytes::from(vec![1u8; 650])),
        (channels::CHAT, Bytes::from(vec![2u8; 650])),
    ];
    assert_eq!(
        server
            .try_send_session_many_unreliable_packets(&server.peer_session(peer).unwrap(), &packets)
            .unwrap(),
        1
    );
    let len = time::timeout(Duration::from_secs(1), async {
        loop {
            let (len, _) = client.recv_from(&mut recv).await.unwrap();
            if recv[0] & 0x1f == PacketProperty::CompactMerged as u8 {
                break len;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(recv[0] & 0x1f, PacketProperty::CompactMerged as u8);
    // Compact entries strip the 2-byte Unreliable header; 650-byte payloads
    // need the long (tag + u16) form: 1 + 2 * (3 + 650).
    assert_eq!(len, 1 + 2 * (3 + 650));
    assert!(len <= server.peer_mtu(peer));
    server.shutdown();
}
