use super::test_client;
use crate::transport::{parse_packet, ReliableSend};
use basis_transport::wire::{build_ack_packet, ACK_BITMAP_SIZE};
use basis_transport::{
    DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_FRAGMENT_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
    MAX_SEQUENCE, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::time;

#[tokio::test]
async fn reliable_packets_are_enqueued_before_first_datagram() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let pending_guard = client.transport.pending_reliable.lock().await;
    let sending = {
        let client = client.clone();
        tokio::spawn(async move { client.send_reliable_ordered(1, b"queued").await })
    };
    tokio::task::yield_now().await;

    let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut buffer))
            .await
            .is_err()
    );

    drop(pending_guard);
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    sending.await.unwrap().unwrap();
    assert_eq!(parse_packet(&buffer[..len]).unwrap().payload, b"queued");
}

#[tokio::test]
async fn fragmented_reliable_matches_litenetlib_wire_and_ack_lifecycle() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;

    let boundary_channel = 2;
    let boundary = vec![0x5a; LITENETLIB_INITIAL_MTU - LITENETLIB_CHANNELED_HEADER_SIZE];
    client
        .send_reliable_ordered(boundary_channel, &boundary)
        .await
        .unwrap();
    let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(len, LITENETLIB_INITIAL_MTU);
    assert_eq!(buffer[0] & 0x80, 0);
    assert_eq!(parse_packet(&buffer[..len]).unwrap().payload, boundary);
    let boundary_channel_id =
        DeliveryMethod::channel_id(boundary_channel, DeliveryMethod::ReliableOrdered);
    let mut boundary_ack = [0; ACK_BITMAP_SIZE];
    boundary_ack[0] = 1;
    client
        .handle_packet(&build_ack_packet(0, boundary_channel_id, 0, &boundary_ack))
        .await
        .unwrap();

    let channel = 1;
    let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
    let payload_len = RELIABLE_FRAGMENT_PAYLOAD_SIZE * 2 + 1;
    let payload = (0..payload_len)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    client
        .send_reliable_ordered(channel, &payload)
        .await
        .unwrap();

    assert_eq!(
        LITENETLIB_FRAGMENTED_HEADER_SIZE + RELIABLE_FRAGMENT_PAYLOAD_SIZE,
        LITENETLIB_INITIAL_MTU
    );
    let mut fragments = Vec::new();
    for _ in 0..3 {
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert!(len <= LITENETLIB_INITIAL_MTU);
        let packet = parse_packet(&buffer[..len]).unwrap();
        assert_eq!(packet.property, PacketProperty::Channeled);
        assert_eq!(packet.channel_id, Some(channel_id));
        assert_eq!(buffer[0] & 0x80, 0x80);
        assert!(packet.payload.len() >= LITENETLIB_FRAGMENT_HEADER_SIZE);
        let fragment_id = u16::from_le_bytes([packet.payload[0], packet.payload[1]]);
        let part = u16::from_le_bytes([packet.payload[2], packet.payload[3]]);
        let total = u16::from_le_bytes([packet.payload[4], packet.payload[5]]);
        fragments.push((
            part,
            total,
            fragment_id,
            packet.sequence.unwrap(),
            packet.payload[6..].to_vec(),
        ));
    }
    fragments.sort_by_key(|fragment| fragment.0);
    assert_eq!(fragments.len(), 3);
    let fragment_id = fragments[0].2;
    let mut reassembled = Vec::new();
    for (part, total, id, sequence, bytes) in &fragments {
        assert_eq!(*id, fragment_id);
        assert_eq!(*total, 3);
        assert_eq!(
            *part as usize,
            reassembled.len() / RELIABLE_FRAGMENT_PAYLOAD_SIZE
        );
        assert_eq!(*sequence, *part);
        reassembled.extend_from_slice(bytes);
    }
    assert_eq!(reassembled, payload);

    // ACK bits are absolute, and the window start is the oldest sequence still in the
    // window -- here 0, since nothing has been acknowledged yet. A window start ahead of
    // the sender's own would be rejected outright, exactly as LiteNetLib rejects it.
    let mut middle_ack = [0; ACK_BITMAP_SIZE];
    middle_ack[0] |= 1 << 1;
    client
        .handle_packet(&build_ack_packet(0, channel_id, 0, &middle_ack))
        .await
        .unwrap();
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 2);
    assert!(client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));

    let mut final_ack = [0; ACK_BITMAP_SIZE];
    final_ack[0] |= 1;
    final_ack[0] |= 1 << 2;
    client
        .handle_packet(&build_ack_packet(0, channel_id, 0, &final_ack))
        .await
        .unwrap();
    assert!(client.transport.pending_reliable.lock().await.is_empty());
    assert!(!client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
}

#[tokio::test]
async fn pending_reliable_flag_tracks_enqueue_and_final_ack() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client(0, server_addr).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);

    client.send_reliable_ordered(1, b"pending").await.unwrap();
    assert!(client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 1);

    let mut bits = [0; ACK_BITMAP_SIZE];
    bits[0] = 1;
    let ack = build_ack_packet(0, channel_id, 0, &bits);
    client.handle_packet(&ack[..ack.len() - 1]).await.unwrap();
    let mut long_ack = ack.to_vec();
    long_ack.push(0);
    client.handle_packet(&long_ack).await.unwrap();
    client
        .handle_packet(&build_ack_packet(0, channel_id, MAX_SEQUENCE, &bits))
        .await
        .unwrap();
    client
        .handle_packet(&build_ack_packet(1, channel_id, 0, &bits))
        .await
        .unwrap();
    assert_eq!(client.hooks.packet_diagnostics.snapshot()[3], 2);
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        1,
        "reject wrong ACK sizes, invalid sequence numbers and stale connection numbers"
    );

    client.handle_packet(&ack).await.unwrap();
    assert!(!client
        .transport
        .pending_reliable_active
        .load(Ordering::Relaxed));
    assert!(client.transport.pending_reliable.lock().await.is_empty());
}

#[tokio::test]
async fn reliable_window_promotion_bounds_large_queues_per_channel_and_wraps() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    let mut pending = (0..=32_769)
        .map(|_| ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        })
        .collect::<VecDeque<_>>();

    let promoted = client.promote_reliable_window(&mut pending);
    assert_eq!(promoted.len(), DEFAULT_WINDOW_SIZE);
    assert_eq!(promoted.first().unwrap().sequence, Some(0));
    assert_eq!(promoted.last().unwrap().sequence, Some(127));
    assert_eq!(pending.len(), 32_770);
    assert_eq!(
        pending
            .iter()
            .filter(|item| item.sequence.is_some())
            .count(),
        DEFAULT_WINDOW_SIZE
    );
    assert_eq!(
        client.transport.reliable_sequences[channel as usize].load(Ordering::Relaxed),
        128
    );

    let mut wrapped = VecDeque::from([
        ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        },
        ReliableSend {
            channel_id: channel,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel],
            last_sent: None,
        },
    ]);
    client.transport.reliable_sequences[channel as usize]
        .store(MAX_SEQUENCE - 1, Ordering::Relaxed);
    let promoted = client.promote_reliable_window(&mut wrapped);
    assert_eq!(
        promoted
            .iter()
            .map(|item| item.sequence)
            .collect::<Vec<_>>(),
        vec![Some(MAX_SEQUENCE - 1), Some(0)]
    );
    assert!(wrapped.iter().all(|item| item.sequence.is_some()));
}

#[tokio::test]
async fn reliable_sender_holds_seq128_until_missing_zero_is_acked() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel = 3;
    let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
    for _ in 0..=DEFAULT_WINDOW_SIZE {
        client
            .send_reliable_ordered(channel, b"queued")
            .await
            .unwrap();
    }

    let mut received = [0u8; 64];
    for expected in 0..DEFAULT_WINDOW_SIZE as u16 {
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for initial sequence {expected}"))
            .unwrap();
        let packet = parse_packet(&received[..len]).unwrap();
        assert_eq!(packet.sequence, Some(expected));
        assert_eq!(packet.channel_id, Some(channel_id));
    }
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        DEFAULT_WINDOW_SIZE + 1
    );

    let mut ack = [0; ACK_BITMAP_SIZE];
    for sequence in 1..DEFAULT_WINDOW_SIZE {
        ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client
        .handle_packet(&build_ack_packet(0, channel_id, 0, &ack))
        .await
        .unwrap();
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 2);
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut received))
            .await
            .is_err(),
        "the missing sequence zero keeps the 128-sequence span full"
    );

    ack.fill(0);
    for sequence in 0..DEFAULT_WINDOW_SIZE {
        ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client
        .handle_packet(&build_ack_packet(0, channel_id, 0, &ack))
        .await
        .unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    let packet = parse_packet(&received[..len]).unwrap();
    assert_eq!(packet.sequence, Some(DEFAULT_WINDOW_SIZE as u16));
    assert_eq!(client.transport.pending_reliable.lock().await.len(), 1);
}

#[tokio::test]
async fn delayed_ack_window_cannot_alias_newer_client_sequences() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    {
        let mut pending = client.transport.pending_reliable.lock().await;
        for sequence in 10..=137u16 {
            pending.push_back(ReliableSend {
                channel_id,
                sequence: Some(sequence),
                bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id],
                last_sent: Some(SystemTime::now()),
            });
        }
    }
    let mut old_ack = [0; ACK_BITMAP_SIZE];
    for sequence in 0..10 {
        old_ack[sequence / 8] |= 1 << (sequence % 8);
    }
    client
        .handle_packet(&build_ack_packet(0, channel_id, 0, &old_ack))
        .await
        .unwrap();
    let pending = client.transport.pending_reliable.lock().await;
    assert!((128..=137).all(|sequence| pending
        .iter()
        .any(|item| { item.channel_id == channel_id && item.sequence == Some(sequence) })));
}

#[tokio::test]
async fn reliable_resend_skips_unassigned_records_and_retries_reserved_slots() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(1, DeliveryMethod::ReliableOrdered);
    {
        let mut pending = client.transport.pending_reliable.lock().await;
        pending.push_back(ReliableSend {
            channel_id,
            sequence: Some(0),
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 7],
            last_sent: None, // reserved into the window, but its first send failed
        });
        pending.push_back(ReliableSend {
            channel_id,
            sequence: None,
            bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 8],
            last_sent: None, // still queued beyond the window
        });
    }

    client.resend_reliable().await.unwrap();
    let mut received = [0u8; 64];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parse_packet(&received[..len]).unwrap().sequence, Some(0));
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut received))
            .await
            .is_err(),
        "the unsent record has no sequence and must not be retried"
    );
}
