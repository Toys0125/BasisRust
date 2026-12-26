use super::{loopback_addr, test_peer_state};
use crate::event::enqueue_pre_auth_event;
use crate::nat::{write_litenet_endpoint, write_litenet_string, NAT_INTRODUCE_REQUEST_HASH};
use crate::receive::{process_packet, process_packet_in_place, try_dispatch_sync_datagram};
use crate::reliable::ack::build_ack_packet;
use crate::reliable::send::{build_outbound_packet, record_pending_reliable};
use crate::wire::{
    ack_bit, build_ping_packet, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE,
    LITENETLIB_CHANNELED_HEADER_SIZE,
};
#[cfg(target_os = "linux")]
use crate::{
    framing::build_send_datagrams,
    loops::{blocking_read_thread, spawn_receiver_sentinel},
    nat::build_nat_introduce_response,
    receive::is_valid_pong,
    reliable::ack::build_reliable_sequenced_ack,
};
use crate::{pre_auth, ConnectionRequest, ServerEvent, TransportError, TransportHandle};
use basis_protocol::channels;
use basis_protocol::server_info::{
    SERVER_INFO_MIN_REQUEST_BYTES, SERVER_INFO_PROTOCOL_VERSION, SERVER_INFO_QUERY_MAGIC,
};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
#[cfg(target_os = "linux")]
use tokio::sync::Notify;
use tokio::time;

#[tokio::test]
#[cfg(target_os = "linux")]
async fn blocked_ack_preserves_the_merged_unreliable_tail_even_with_a_full_queue() {
    for compact in [false, true] {
        for full in [false, true] {
            let (handle, tx, _rx) =
                TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                    .await
                    .unwrap();
            let peer = test_peer_state(1);
            let addr = peer.addr;
            handle.hooks.blocked_send_addrs.write().insert(addr);
            handle.by_addr.insert(addr, peer.id);
            handle.peers.insert(peer.id, peer);
            if full {
                tx.try_send(ServerEvent::PeerConnected(1)).unwrap();
            }
            let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let recorded = seen.clone();
            handle.set_realtime_handler(Some(Arc::new(move |event, _| {
                if let ServerEvent::Message { payload, .. } = event {
                    recorded.lock().push(payload[0]);
                }
                true
            })));
            let channel =
                DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
            let packets = build_send_datagrams(
                0,
                1200,
                compact,
                vec![
                    vec![PacketProperty::Channeled as u8, 1, 0, channel, 42],
                    vec![PacketProperty::Unreliable as u8, channels::VOICE, 43],
                ],
            );
            assert_eq!(packets.len(), 1);
            let property = if compact {
                PacketProperty::CompactMerged
            } else {
                PacketProperty::Merged
            };
            assert_eq!(packets[0][0], property as u8);
            time::timeout(
                Duration::from_secs(1),
                process_packet(&handle, &tx, addr, &packets[0]),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(*seen.lock(), [42, 43]);
            assert_eq!(handle.stats_snapshot().raw_send_would_block, 2);
            handle.shutdown();
        }
    }
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn nat_host_receives_introduction_while_the_client_send_is_blocked() {
    let (handle, _tx, _rx) = TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
        .await
        .unwrap();
    let host = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let a = host.local_addr().unwrap();
    let b = client.local_addr().unwrap();
    handle.hooks.blocked_send_addrs.write().insert(b);
    time::timeout(Duration::from_secs(2), async {
        let receive = async {
            let mut buf = [0; 256];
            let n = host.recv(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], build_nat_introduce_response(b, b, "token", 3));
            assert!(handle.stats_snapshot().raw_send_would_block > 0);
            handle.hooks.blocked_send_addrs.write().remove(&b);
            let n = client.recv(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], build_nat_introduce_response(a, a, "token", 2));
        };
        let (result, ()) = tokio::join!(
            handle.send_nat_introduce(a, a, 2, b, b, 3, "token"),
            receive
        );
        result.unwrap();
    })
    .await
    .unwrap();
    handle.shutdown();
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn blocked_ack_does_not_stall_other_peers_or_lose_a_sequenced_event() {
    let (handle, _tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
            .await
            .unwrap();
    let server = handle.local_addr().unwrap();
    let first = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let second = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    for (id, socket) in [(1, &first), (2, &second)] {
        let addr = socket.local_addr().unwrap();
        let mut peer = test_peer_state(id);
        Arc::get_mut(&mut peer).unwrap().addr = addr;
        handle.by_addr.insert(addr, id);
        handle.peers.insert(id, peer);
    }
    let addr = first.local_addr().unwrap();
    handle.hooks.blocked_send_addrs.write().insert(addr);
    let channel = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
    let packet = [PacketProperty::Channeled as u8, 1, 0, channel, 42];
    first.send_to(&packet, server).await.unwrap();
    let event = time::timeout(Duration::from_secs(1), events.recv())
        .await
        .unwrap();
    assert!(
        matches!(event, Some(ServerEvent::Message { peer: 1, payload, .. }) if payload[..] == [42])
    );

    second
        .send_to(&build_ping_packet(0, 7), server)
        .await
        .unwrap();
    let mut buf = [0; 32];
    let n = time::timeout(Duration::from_secs(1), second.recv(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf[..3], &[PacketProperty::Pong as u8, 7, 0]);
    assert!(is_valid_pong(&buf[..n]));
    assert_eq!(handle.stats_snapshot().raw_send_would_block, 2);

    handle.hooks.blocked_send_addrs.write().remove(&addr);
    first.send_to(&packet, server).await.unwrap();
    let n = time::timeout(Duration::from_secs(1), first.recv(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf[..n], &build_reliable_sequenced_ack(0, channel, 1));
    assert!(events.try_recv().is_err());
    handle.shutdown();
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn receiver_sentinel_exits_on_shutdown_even_before_first_poll() {
    for poll_first in [false, true] {
        let stopping = Arc::new(Notify::new());
        let (tx, rx) = tokio::sync::oneshot::channel();
        spawn_receiver_sentinel(stopping.clone(), tx);
        if poll_first {
            tokio::task::yield_now().await;
        }
        stopping.notify_waiters();
        // The Tokio runtime is still live. Only the sentinel can drop tx.
        assert!(time::timeout(Duration::from_secs(1), rx)
            .await
            .unwrap()
            .is_err());
    }
}

#[tokio::test]
async fn shutdown_releases_idle_receive_workers_without_network_traffic() {
    for workers in [1, 2] {
        let (handle, tx, mut rx) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, workers)
                .await
                .unwrap();
        drop(tx);
        tokio::task::yield_now().await;
        handle.shutdown();
        assert!(time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn sync_and_async_dispatch_distinguish_closed_from_full_lossy_queues() {
    let (handle, tx, rx) = TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 0)
        .await
        .unwrap();
    let peer = test_peer_state(1);
    let addr = peer.addr;
    handle.by_addr.insert(addr, peer.id);
    handle.peers.insert(peer.id, peer);
    let mut packet = [PacketProperty::Unreliable as u8, channels::VOICE, 42];
    tx.try_send(ServerEvent::PeerConnected(1)).unwrap();
    assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet).unwrap());
    process_packet_in_place(&handle, &tx, addr, &mut packet)
        .await
        .unwrap();
    drop(rx);
    assert!(matches!(
        try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet),
        Err(TransportError::EventChannelClosed)
    ));
    assert!(matches!(
        process_packet_in_place(&handle, &tx, addr, &mut packet).await,
        Err(TransportError::EventChannelClosed)
    ));
    handle.set_realtime_handler(Some(Arc::new(|_, _| true)));
    assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut packet).unwrap());
    handle.shutdown();
}

#[tokio::test]
async fn sync_dispatch_validates_pong_and_leaves_other_datagrams_for_async_dispatch() {
    let (handle, tx, mut rx) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 0)
            .await
            .unwrap();
    let peer = test_peer_state(1);
    let addr = peer.addr;
    handle.by_addr.insert(addr, peer.id);
    handle.peers.insert(peer.id, peer.clone());
    let before = Instant::now() - Duration::from_millis(10);
    *peer.control.last_seen.lock() = before;
    let mut pong = [PacketProperty::Pong as u8; 11];
    assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut pong[..10]).unwrap());
    assert_eq!(*peer.control.last_seen.lock(), before);
    assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut pong).unwrap());
    assert!(*peer.control.last_seen.lock() > before);
    let mut ping = build_ping_packet(0, 42);
    assert!(!try_dispatch_sync_datagram(&handle, &tx, addr, &mut ping).unwrap());
    assert_eq!(ping, build_ping_packet(0, 42));
    let mut query = vec![0; SERVER_INFO_MIN_REQUEST_BYTES];
    query[..4].copy_from_slice(&SERVER_INFO_QUERY_MAGIC.to_le_bytes());
    query[4..6].copy_from_slice(&SERVER_INFO_PROTOCOL_VERSION.to_le_bytes());
    assert!(try_dispatch_sync_datagram(&handle, &tx, addr, &mut query).unwrap());
    assert!(matches!(
        rx.try_recv(),
        Ok(ServerEvent::UnconnectedRequest { .. })
    ));
    handle.shutdown();
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn blocking_receiver_observes_runtime_drop_even_with_ready_datagrams() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let socket = std::net::UdpSocket::bind(loopback_addr(0)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let addr = socket.local_addr().unwrap();
    socket
        .send_to(&[PacketProperty::Unreliable as u8], addr)
        .unwrap();
    let (tx, _rx) = mpsc::channel(1);
    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
    drop(drop_tx);
    blocking_read_thread(
        handle.clone(),
        tx,
        Arc::new(socket),
        tokio::runtime::Handle::current(),
        drop_rx,
    );
    assert_eq!(handle.stats_snapshot().raw_packets_received, 0);
    handle.shutdown();
}

#[tokio::test]
async fn preauth_queue_is_bounded_without_blocking_receive_workers() {
    let (tx, mut rx) = mpsc::channel(8192);
    for _ in 0..pre_auth::MAX_PENDING_REQUESTS {
        assert!(enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
    }
    assert!(!enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
    assert_eq!(rx.len(), pre_auth::MAX_PENDING_REQUESTS);
    rx.recv().await.unwrap();
    assert!(enqueue_pre_auth_event(&tx, ServerEvent::PeerConnected(0)).unwrap());
}

#[tokio::test]
async fn preauth_info_and_nat_ingress_are_limited_without_changing_payloads() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let (tx, mut rx) = mpsc::channel(128);
    let mut query = vec![0; SERVER_INFO_MIN_REQUEST_BYTES];
    query[0..4].copy_from_slice(&SERVER_INFO_QUERY_MAGIC.to_le_bytes());
    query[4..6].copy_from_slice(&SERVER_INFO_PROTOCOL_VERSION.to_le_bytes());
    query[6..8].copy_from_slice(&0xCAFEu16.to_le_bytes());
    for port in 1..=32 {
        process_packet(&handle, &tx, loopback_addr(port), &query)
            .await
            .unwrap();
    }
    assert_eq!(rx.len(), 1);
    match rx.recv().await.unwrap() {
        ServerEvent::UnconnectedRequest { nonce, payload, .. } => {
            assert_eq!(nonce, 0xCAFE);
            assert_eq!(payload.as_ref(), query);
        }
        _ => panic!(),
    }
    let mut nat = vec![PacketProperty::NatMessage as u8];
    nat.extend_from_slice(&NAT_INTRODUCE_REQUEST_HASH.to_le_bytes());
    write_litenet_endpoint(&mut nat, loopback_addr(1234));
    write_litenet_string(&mut nat, "token");
    for port in 1..=100 {
        process_packet(&handle, &tx, loopback_addr(port), &nat)
            .await
            .unwrap();
    }
    assert_eq!(rx.len(), 32);
    handle.shutdown();
}

#[tokio::test]
async fn realtime_routing_bypasses_a_full_shared_event_queue() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.by_addr.insert(peer.addr, peer.id);
    let delivered = Arc::new(AtomicUsize::new(0));
    let counter = delivered.clone();
    handle.set_realtime_handler(Some(Arc::new(move |event, _| {
        if matches!(
            event,
            ServerEvent::Message {
                channel: channels::VOICE,
                ..
            }
        ) {
            counter.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    })));
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(ServerEvent::PeerConnected(peer.id)).unwrap();
    process_packet(
        &handle,
        &tx,
        peer.addr,
        &[
            PacketProperty::Unreliable as u8,
            channels::VOICE,
            7,
            0,
            0xf8,
        ],
    )
    .await
    .unwrap();
    assert_eq!(delivered.load(Ordering::Relaxed), 1);
    assert_eq!(rx.len(), 1);
    handle.set_realtime_handler(None);
}

#[tokio::test]
async fn saturated_events_do_not_block_udp_workers_and_reliable_packets_retry() {
    let (handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 2)
            .await
            .unwrap();
    let server_addr = handle.local_addr().unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 0x1234_5678,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();
    let session = handle.peer_session(peer_id).unwrap();
    let mut buf = vec![0; 2048];
    // Discard ConnectAccept before checking transport ACKs below.
    let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();

    let delivered_voice = Arc::new(AtomicUsize::new(0));
    let delivered_voice_handler = delivered_voice.clone();
    handle.set_realtime_handler(Some(Arc::new(move |event, _| {
        if matches!(
            event,
            ServerEvent::Message {
                channel: channels::VOICE,
                ..
            }
        ) {
            delivered_voice_handler.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    })));

    // Saturate the one-slot application queue, then send an expected reliable packet
    // followed by a future one. The first remains unACKed; the second is retained within
    // the bounded receive window. With two receiver workers, the former await-on-full path
    // pinned both workers before either could process the future packet or following voice.
    tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
    let reliable_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let reliable_zero = build_outbound_packet(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"retry-zero",
    )
    .bytes;
    let reliable_one = build_outbound_packet(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"retry-one",
    )
    .bytes;
    client.send_to(&reliable_zero, server_addr).await.unwrap();
    client.send_to(&reliable_one, server_addr).await.unwrap();
    // The full counter proves the expected packet reached event admission; the retained
    // budget proves the second packet reached ordered receive admission on another worker.
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.event_full_count.load(Ordering::Relaxed) < 1
            || handle.reorder_budget_snapshot().retained_packets != 1
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both reliable datagrams should reach admission while the queue is full");
    assert!(!peer
        .receive
        .outgoing_acks
        .lock()
        .get(&reliable_channel)
        .is_some_and(|ack| ack_bit(&ack.bits, 0)));
    assert!(peer
        .receive
        .outgoing_acks
        .lock()
        .get(&reliable_channel)
        .is_some_and(|ack| ack_bit(&ack.bits, 1)));
    assert_eq!(delivered_voice.load(Ordering::Relaxed), 0);
    client
        .send_to(
            &[
                PacketProperty::Unreliable as u8,
                channels::VOICE,
                7,
                0,
                0xf8,
            ],
            server_addr,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered_voice.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("voice should be received while reliable event capacity is full");
    assert_eq!(
        events.len(),
        1,
        "neither saturated ordinary reliable packet was enqueued"
    );

    // The rejected expected packet remains unACKed even though the future packet was
    // safely retained and acknowledged.
    let mut zero_ack_seen = false;
    while let Ok(Ok((len, _))) =
        tokio::time::timeout(Duration::from_millis(50), client.recv_from(&mut buf)).await
    {
        if len >= 5
            && buf[0] & 0x1f == PacketProperty::Ack as u8
            && buf[3] == reliable_channel
            && ack_bit(&buf[4..len], 0)
        {
            zero_ack_seen = true;
        }
    }
    assert!(
        !zero_ack_seen,
        "full queue must not ACK the expected packet"
    );

    // Realtime events still bypass event capacity even when carried reliably.
    let reliable_voice = build_outbound_packet(
        &peer,
        channels::VOICE,
        DeliveryMethod::ReliableOrdered,
        b"realtime-reliable",
    )
    .bytes;
    client.send_to(&reliable_voice, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered_voice.load(Ordering::Relaxed) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("realtime handler should bypass a full event queue");
    assert_eq!(events.len(), 1);
    let reliable_voice_channel =
        DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableOrdered);
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let (len, _) = client.recv_from(&mut buf).await.unwrap();
            if len >= LITENETLIB_CHANNELED_HEADER_SIZE
                && buf[0] & 0x1f == PacketProperty::Ack as u8
                && buf[3] == reliable_voice_channel
            {
                break;
            }
        }
    })
    .await
    .expect("realtime reliable packet should be acknowledged");
    let reliable_sequenced_voice_channel =
        DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
    let mut reliable_sequenced_voice = vec![
        PacketProperty::Channeled as u8,
        1,
        0,
        reliable_sequenced_voice_channel,
    ];
    reliable_sequenced_voice.extend_from_slice(b"realtime-sequenced");
    client
        .send_to(&reliable_sequenced_voice, server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered_voice.load(Ordering::Relaxed) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ReliableSequenced realtime should bypass a full event queue");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let (len, _) = client.recv_from(&mut buf).await.unwrap();
            if len == LITENETLIB_CHANNELED_HEADER_SIZE
                && buf[0] & 0x1f == PacketProperty::Ack as u8
                && u16::from_le_bytes([buf[1], buf[2]]) == 1
                && buf[3] == reliable_sequenced_voice_channel
            {
                break;
            }
        }
    })
    .await
    .expect("ReliableSequenced realtime bypass should be acknowledged");

    assert!(matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id));
    client.send_to(&reliable_zero, server_addr).await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap(),
        Some(ServerEvent::Message {
            peer,
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            ref payload,
            ..
        }) if peer == peer_id && payload.as_ref() == b"retry-zero"
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap(),
        Some(ServerEvent::Message {
            peer,
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableOrdered,
            ref payload,
            ..
        }) if peer == peer_id && payload.as_ref() == b"retry-one"
    ));
    let mut ack_seen = false;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !ack_seen {
            let (len, _) = client.recv_from(&mut buf).await.unwrap();
            ack_seen = len >= LITENETLIB_CHANNELED_HEADER_SIZE
                && buf[0] & 0x1f == PacketProperty::Ack as u8
                && buf[3] == reliable_channel;
        }
    })
    .await
    .expect("the admitted retransmission should be acknowledged");

    // ReliableSequenced must also leave its dedup cursor untouched while full,
    // then deliver and emit its header-only ACK when the sender retries.
    tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
    let sequenced_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
    let mut sequenced_packet = vec![PacketProperty::Channeled as u8, 1, 0, sequenced_channel];
    sequenced_packet.extend_from_slice(b"sequenced-retry");
    let sequenced_number = u16::from_le_bytes([sequenced_packet[1], sequenced_packet[2]]);
    client
        .send_to(&sequenced_packet, server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.event_full_count.load(Ordering::Relaxed) < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ReliableSequenced packet should reach full-queue admission");
    assert!(!peer
        .receive
        .remote_sequenced_sequence
        .lock()
        .contains_key(&sequenced_channel));
    assert!(matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id));
    client
        .send_to(&sequenced_packet, server_addr)
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap(),
        Some(ServerEvent::Message {
            peer,
            channel: channels::CHAT,
            delivery: DeliveryMethod::ReliableSequenced,
            ref payload,
            ..
        }) if peer == peer_id && payload.as_ref() == b"sequenced-retry"
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let (len, _) = client.recv_from(&mut buf).await.unwrap();
            if len == LITENETLIB_CHANNELED_HEADER_SIZE
                && buf[0] & 0x1f == PacketProperty::Ack as u8
                && u16::from_le_bytes([buf[1], buf[2]]) == sequenced_number
                && buf[3] == sequenced_channel
            {
                break;
            }
        }
    })
    .await
    .expect("ReliableSequenced retry should receive its header-only ACK");

    // Disconnect uses the same nonblocking admission rule: do not remove the peer
    // until its lifecycle event can be published, then the retry completes it.
    tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
    let mut disconnect = vec![PacketProperty::Disconnect as u8];
    disconnect.extend_from_slice(&peer.connect_time.to_le_bytes());
    client.send_to(&disconnect, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.event_full_count.load(Ordering::Relaxed) < 5 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("disconnect should reach full-queue admission");
    assert!(handle.is_current_session(&session));
    let mut shutdown_ok_seen = false;
    while let Ok(Ok((len, _))) =
        tokio::time::timeout(Duration::from_millis(50), client.recv_from(&mut buf)).await
    {
        shutdown_ok_seen |= len > 0 && buf[0] & 0x1f == PacketProperty::ShutdownOk as u8;
    }
    assert!(!shutdown_ok_seen);
    assert!(matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id));
    client.send_to(&disconnect, server_addr).await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap(),
        Some(ServerEvent::PeerDisconnected { peer, .. }) if peer == peer_id
    ));
    assert!(!handle.is_current_session(&session));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let (len, _) = client.recv_from(&mut buf).await.unwrap();
            if len > 0 && buf[0] & 0x1f == PacketProperty::ShutdownOk as u8 {
                break;
            }
        }
    })
    .await
    .expect("disconnect retry should receive ShutdownOk");
    handle.set_realtime_handler(None);
    handle.shutdown();
}

#[tokio::test]
async fn stale_connection_numbers_are_rejected_for_packets_and_wrappers() {
    let (handle, _tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 2)
            .await
            .unwrap();
    let server_addr = handle.local_addr().unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 2,
            connect_time: 42,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();
    let mut buf = vec![0; 2048];
    let _ = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let delivered = Arc::new(AtomicUsize::new(0));
    let delivered_counter = delivered.clone();
    handle.set_realtime_handler(Some(Arc::new(move |event, _| {
        if matches!(
            event,
            ServerEvent::Message {
                channel: channels::VOICE,
                ..
            }
        ) {
            delivered_counter.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    })));
    let mut stale_count = 0;
    let stale_counter = handle.hooks.clone();
    let wait_for_stale = |expected: usize| {
        let stale_counter = stale_counter.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(1), async {
                while stale_counter.stale_connection_count.load(Ordering::Relaxed) < expected {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("stale connection packet should be rejected");
        }
    };

    // A delayed direct packet cannot refresh the replacement peer's liveness or
    // deliver its payload through a handler that looks up the current session.
    let old_seen = Instant::now() - Duration::from_secs(20);
    *peer.control.last_seen.lock() = old_seen;
    client
        .send_to(
            &[
                PacketProperty::Unreliable as u8 | (1 << 5),
                channels::VOICE,
                7,
                0,
                0xf8,
            ],
            server_addr,
        )
        .await
        .unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(*peer.control.last_seen.lock(), old_seen);
    assert_eq!(delivered.load(Ordering::Relaxed), 0);

    let ordered_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let mut stale_ordered = vec![PacketProperty::Channeled as u8 | (1 << 5), 0, 0];
    stale_ordered.push(ordered_channel);
    stale_ordered.extend_from_slice(b"stale");
    client.send_to(&stale_ordered, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert!(!peer
        .receive
        .remote_ordered_sequence
        .lock()
        .contains_key(&ordered_channel));
    assert!(events.try_recv().is_err());

    client
        .send_to(
            &[
                PacketProperty::Unreliable as u8 | (2 << 5),
                channels::VOICE,
                7,
                0,
                0xf8,
            ],
            server_addr,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered.load(Ordering::Relaxed) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("current connection voice should reach its callback");

    // Old ACKs are rejected before they can retire the active connection's
    // reliable send window.
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let built = build_outbound_packet(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"pending",
    );
    let (pending_channel, pending_sequence) = built.reliable_key.unwrap();
    record_pending_reliable(&peer, pending_channel, pending_sequence, built.bytes, None);
    let mut ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    let pending_bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
    ack_bits[pending_bit / 8] |= 1 << (pending_bit % 8);
    let stale_ack = build_ack_packet(1, channel_id, 0, &ack_bits);
    let old_seen = Instant::now() - Duration::from_secs(20);
    *peer.control.last_seen.lock() = old_seen;
    client.send_to(&stale_ack, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(peer.total_pending(), 1);
    assert_eq!(*peer.control.last_seen.lock(), old_seen);
    let current_ack = build_ack_packet(2, channel_id, 0, &ack_bits);
    client.send_to(&current_ack, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while peer.total_pending() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("current connection ACK should retire pending reliable data");

    // Stale outer wrappers are rejected; current wrappers still validate each
    // inner raw packet's connection number before dispatching it.
    let mut stale_merged = vec![PacketProperty::Merged as u8 | (1 << 5)];
    stale_merged.extend_from_slice(&[5, 0]);
    stale_merged.extend_from_slice(&[
        PacketProperty::Unreliable as u8 | (2 << 5),
        channels::VOICE,
        7,
        0,
        0xf8,
    ]);
    client.send_to(&stale_merged, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(delivered.load(Ordering::Relaxed), 1);

    let mut current_merged_with_stale_child = vec![PacketProperty::Merged as u8 | (2 << 5)];
    current_merged_with_stale_child.extend_from_slice(&[5, 0]);
    current_merged_with_stale_child.extend_from_slice(&[
        PacketProperty::Unreliable as u8 | (1 << 5),
        channels::VOICE,
        7,
        0,
        0xf8,
    ]);
    client
        .send_to(&current_merged_with_stale_child, server_addr)
        .await
        .unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(delivered.load(Ordering::Relaxed), 1);

    let mut current_merged = vec![PacketProperty::Merged as u8 | (2 << 5)];
    current_merged.extend_from_slice(&[5, 0]);
    current_merged.extend_from_slice(&[
        PacketProperty::Unreliable as u8 | (2 << 5),
        channels::VOICE,
        7,
        0,
        0xf8,
    ]);
    client.send_to(&current_merged, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered.load(Ordering::Relaxed) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("current classic merged child should route");

    // Compact non-raw entries inherit the wrapper connection number. Compact raw
    // entries retain their own header, so both forms must be checked.
    let stale_compact = [
        PacketProperty::CompactMerged as u8 | (1 << 5),
        channels::VOICE,
        3,
        7,
        0,
        0xf8,
    ];
    client.send_to(&stale_compact, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(delivered.load(Ordering::Relaxed), 2);

    let mut stale_raw_ordered = vec![PacketProperty::Channeled as u8 | (1 << 5), 0, 0];
    stale_raw_ordered.push(ordered_channel);
    stale_raw_ordered.extend_from_slice(b"stale-compact");
    let mut compact_raw = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
    compact_raw.push(stale_raw_ordered.len() as u8);
    compact_raw.extend_from_slice(&stale_raw_ordered);
    client.send_to(&compact_raw, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert!(!peer
        .receive
        .remote_ordered_sequence
        .lock()
        .contains_key(&ordered_channel));
    assert_eq!(peer.total_pending(), 0);

    // Compact raw ACKs keep their own connection header, independent of the
    // current outer wrapper. A stale inner ACK cannot retire active send state.
    let built = build_outbound_packet(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"compact-pending",
    );
    let (pending_channel, pending_sequence) = built.reliable_key.unwrap();
    record_pending_reliable(&peer, pending_channel, pending_sequence, built.bytes, None);
    let mut compact_ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    let pending_bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
    compact_ack_bits[pending_bit / 8] |= 1 << (pending_bit % 8);
    let stale_raw_ack = build_ack_packet(1, channel_id, 0, &compact_ack_bits);
    let mut compact_raw_ack = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
    compact_raw_ack.push(stale_raw_ack.len() as u8);
    compact_raw_ack.extend_from_slice(&stale_raw_ack);
    client.send_to(&compact_raw_ack, server_addr).await.unwrap();
    stale_count += 1;
    wait_for_stale(stale_count).await;
    assert_eq!(peer.total_pending(), 1);

    let current_raw_ack = build_ack_packet(2, channel_id, 0, &compact_ack_bits);
    let mut compact_current_ack = vec![PacketProperty::CompactMerged as u8 | (2 << 5), 0x40];
    compact_current_ack.push(current_raw_ack.len() as u8);
    compact_current_ack.extend_from_slice(&current_raw_ack);
    client
        .send_to(&compact_current_ack, server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while peer.total_pending() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("current compact raw ACK should retire pending reliable data");

    // Current compact voice remains routable.
    let current_compact = [
        PacketProperty::CompactMerged as u8 | (2 << 5),
        channels::VOICE,
        3,
        7,
        0,
        0xf8,
    ];
    client.send_to(&current_compact, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while delivered.load(Ordering::Relaxed) != 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("current compact entry should route");
    assert!(events.try_recv().is_err());
    handle.set_realtime_handler(None);
    handle.shutdown();
}
