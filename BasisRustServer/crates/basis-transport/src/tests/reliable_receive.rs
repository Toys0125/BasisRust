use super::loopback_addr;
use crate::reliable::ack::AckState;
use crate::reliable::ordered::OrderedReceiveState;
use crate::reliable::receive::UnorderedReceiveState;
use crate::reorder_budget::{PeerReorderUsage, ReorderBudget, ReorderBudgetLimits};
use crate::wire::{
    ack_bit, DeliveryMethod, PacketProperty, ACK_BITMAP_SIZE, DEFAULT_WINDOW_SIZE, MAX_SEQUENCE,
};
use crate::{ConnectionRequest, ServerEvent, TransportHandle};
use basis_protocol::channels;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;

#[tokio::test]
async fn ordered_receive_retries_gaps_without_inverting_events_and_wraps() {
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
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let send_sequence = |sequence: u16| {
        let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(channel_id);
        packet.push(sequence as u8);
        packet
    };
    let recv_sequence = |event: ServerEvent, sequence: u16| {
        matches!(event,
                ServerEvent::Message {
                    peer,
                    channel: channels::CHAT,
                    delivery: DeliveryMethod::ReliableOrdered,
                    payload,
                    ..
                } if peer == peer_id && payload.as_ref() == [sequence as u8])
    };
    let ack_has = |sequence: u16| {
        peer.receive
            .outgoing_acks
            .lock()
            .get(&channel_id)
            .is_some_and(|ack| ack_bit(&ack.bits, sequence as usize % DEFAULT_WINDOW_SIZE))
    };

    // Establish the sender's initial receive cursor and history.
    for sequence in 0..10 {
        client
            .send_to(&send_sequence(sequence), server_addr)
            .await
            .unwrap();
        assert!(recv_sequence(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap()
                .unwrap(),
            sequence
        ));
    }

    // Sequence 10 cannot be committed while the ordinary event queue is full.
    tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
    client
        .send_to(&send_sequence(10), server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.event_full_count.load(Ordering::Relaxed) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sequence 10 should reach full-queue admission");
    assert!(!ack_has(10));

    // A later sequence is retained and ACKed, but is not dispatched before its gap closes.
    assert!(matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id));
    client
        .send_to(&send_sequence(11), server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.reorder_budget_snapshot().retained_packets != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("future sequence 11 should be retained within the bounded window");
    assert!(ack_has(11));
    assert!(events.try_recv().is_err());

    client
        .send_to(&send_sequence(10), server_addr)
        .await
        .unwrap();
    assert!(recv_sequence(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap(),
        10
    ));
    assert!(ack_has(10));
    assert!(recv_sequence(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap(),
        11
    ));
    assert!(ack_has(11));
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);

    // A committed duplicate is ACKed again but never emitted twice.
    client
        .send_to(&send_sequence(10), server_addr)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.ordered_duplicate_count.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("committed duplicate should be recognized");
    assert!(ack_has(10));
    assert!(events.try_recv().is_err());

    // An old-looking initial sequence is not history and cannot be ACKed.
    let wrap_channel =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
    packet.extend_from_slice(&(MAX_SEQUENCE - 1).to_le_bytes());
    packet.push(wrap_channel);
    packet.push(0x7f);
    client.send_to(&packet, server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.ordered_rejected_count.load(Ordering::Relaxed) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("uncommitted pre-wrap value should be rejected");
    assert!(!peer
        .receive
        .outgoing_acks
        .lock()
        .contains_key(&wrap_channel));

    peer.receive.remote_ordered_sequence.lock().insert(
        wrap_channel,
        OrderedReceiveState {
            expected: MAX_SEQUENCE - 1,
            committed: [None; DEFAULT_WINDOW_SIZE],
            future: HashMap::new(),
        },
    );
    peer.receive.outgoing_acks.lock().insert(
        wrap_channel,
        AckState {
            window_start: MAX_SEQUENCE - DEFAULT_WINDOW_SIZE as u16,
            bits: [0; ACK_BITMAP_SIZE],
            dirty: false,
        },
    );
    for (sequence, payload) in [(MAX_SEQUENCE - 1, 0x7f), (0, 0x00)] {
        let mut packet = vec![PacketProperty::Channeled as u8 | (2 << 5)];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(wrap_channel);
        packet.push(payload);
        client.send_to(&packet, server_addr).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .unwrap()
                .unwrap(),
            ServerEvent::Message {
                peer,
                channel: channels::META_DATA,
                delivery: DeliveryMethod::ReliableOrdered,
                payload: ref body,
                ..
            } if peer == peer_id && body.as_ref() == [payload]
        ));
    }
    assert!(peer
        .receive
        .outgoing_acks
        .lock()
        .get(&wrap_channel)
        .is_some_and(|ack| ack_bit(&ack.bits, (MAX_SEQUENCE - 1) as usize % DEFAULT_WINDOW_SIZE)));
    assert!(peer
        .receive
        .outgoing_acks
        .lock()
        .get(&wrap_channel)
        .is_some_and(|ack| ack_bit(&ack.bits, 0)));
    handle.shutdown();
}

#[tokio::test]
async fn reliable_unordered_retries_full_queue_and_suppresses_duplicates() {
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
            connection_number: 1,
            connect_time: 9,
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
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
    let packet = |sequence: u16, payload: u8| {
        let mut bytes = vec![PacketProperty::Channeled as u8 | (1 << 5)];
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.push(channel_id);
        bytes.push(payload);
        bytes
    };
    let ack_has = |sequence: u16| {
        peer.receive
            .outgoing_acks
            .lock()
            .get(&channel_id)
            .is_some_and(|ack| ack_bit(&ack.bits, sequence as usize % DEFAULT_WINDOW_SIZE))
    };

    // A full ordinary queue leaves the sequence uncommitted and unACKed. The sender's
    // retry is then admitted once capacity is available.
    tx.try_send(ServerEvent::PeerConnected(peer_id)).unwrap();
    client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.hooks.event_full_count.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sequence should reach the full event queue");
    assert!(!ack_has(0));
    assert!(matches!(events.recv().await, Some(ServerEvent::PeerConnected(id)) if id == peer_id));

    client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await.unwrap().unwrap(),
        ServerEvent::Message { peer, delivery: DeliveryMethod::ReliableUnordered, ref payload, .. }
            if peer == peer_id && payload.as_ref() == [0xa0]
    ));
    assert!(ack_has(0));

    // A repeated committed reliable packet is reACKed but delivered only once.
    client.send_to(&packet(0, 0xa0), server_addr).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.stats.unordered_duplicates.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("duplicate should be recognized and reACKed");
    assert!(ack_has(0));
    assert!(events.try_recv().is_err());

    let wrap_channel =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableUnordered);
    peer.receive.remote_unordered_sequence.lock().insert(
        wrap_channel,
        UnorderedReceiveState {
            expected: MAX_SEQUENCE - 1,
            received: [None; DEFAULT_WINDOW_SIZE],
        },
    );
    for sequence in [MAX_SEQUENCE - 1, 0] {
        let mut bytes = vec![PacketProperty::Channeled as u8 | (1 << 5)];
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.push(wrap_channel);
        bytes.push(sequence as u8);
        client.send_to(&bytes, server_addr).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await.unwrap().unwrap(),
            ServerEvent::Message {
                peer,
                channel: channels::META_DATA,
                delivery: DeliveryMethod::ReliableUnordered,
                ref payload,
                ..
            } if peer == peer_id && payload.as_ref() == [sequence as u8]
        ));
    }
    handle.shutdown();
}

#[test]
fn reorder_budget_enforces_packet_byte_peer_caps_and_releases_usage() {
    let budget = ReorderBudget::with_limits(ReorderBudgetLimits {
        packets: 2,
        bytes: 400,
        peer_packets: 1,
        peer_bytes: 240,
    });
    let peer_a = Arc::new(PeerReorderUsage::default());
    let peer_b = Arc::new(PeerReorderUsage::default());

    let first = budget.try_reserve(&peer_a, 40).expect("first reservation");
    assert!(
        budget.try_reserve(&peer_a, 1).is_none(),
        "per-peer packet cap"
    );
    let second = budget.try_reserve(&peer_b, 40).expect("global second slot");
    assert!(
        budget
            .try_reserve(&Arc::new(PeerReorderUsage::default()), 40)
            .is_none(),
        "global packet cap"
    );
    assert!(
        budget
            .try_reserve(&Arc::new(PeerReorderUsage::default()), 200)
            .is_none(),
        "global byte cap"
    );
    assert_eq!(budget.snapshot().retained_packets, 2);
    drop(first);
    assert_eq!(budget.snapshot().retained_packets, 1);
    drop(second);
    assert_eq!(budget.snapshot().retained_bytes, 0);
    assert_eq!(peer_a.retained_packets.load(Ordering::Relaxed), 0);
    assert_eq!(peer_b.retained_bytes.load(Ordering::Relaxed), 0);

    let byte_limited = ReorderBudget::with_limits(ReorderBudgetLimits {
        packets: 4,
        bytes: 300,
        peer_packets: 4,
        peer_bytes: 240,
    });
    let byte_peer = Arc::new(PeerReorderUsage::default());
    let retained = byte_limited
        .try_reserve(&byte_peer, 100)
        .expect("payload plus overhead fits byte limits");
    assert!(
        byte_limited.try_reserve(&byte_peer, 40).is_none(),
        "per-peer byte cap"
    );
    assert!(
        byte_limited
            .try_reserve(&Arc::new(PeerReorderUsage::default()), 100)
            .is_none(),
        "global byte cap"
    );
    drop(retained);
    assert_eq!(byte_limited.snapshot().retained_bytes, 0);
}
