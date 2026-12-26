use super::{loopback_addr, MAX_MERGED_PACKET_SIZE};
use crate::framing::{
    build_compact_merged_datagrams, build_merged_datagrams, build_send_datagrams,
    COMPACT_LONG_LENGTH_FLAG, COMPACT_RAW_PACKET_FLAG,
};
use crate::receive::{process_compact_merged_packet, process_merged_packet};
use crate::reliable::ack::build_ack_packet;
use crate::reliable::send::{build_outbound_packet, record_pending_reliable};
use crate::reliable::staging::MergedDatagramBuilder;
use crate::wire::{DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE};
use crate::{ConnectionRequest, ServerEvent, TransportError, TransportHandle};
use basis_protocol::channels;
use bytes::Bytes;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time;

#[test]
fn payload_patch_is_applied_during_copy() {
    let payload = Bytes::from_static(&[1, 2, 3, 4]);
    let mut output = Vec::new();
    let packets = [(7, &payload, Some((2, 9))), (8, &payload, Some((99, 9)))];
    crate::framing::emit_unreliable(2, 7, true, &packets, |packet| {
        output.push(packet.to_vec());
        Ok(())
    })
    .unwrap();
    assert_eq!(output, [[0x40, 7, 1, 2, 9, 4], [0x40, 8, 1, 2, 3, 4]]);
    assert_eq!(&payload[..], &[1, 2, 3, 4]);
}

#[test]
fn classic_and_compact_scratch_preserve_singletons_and_recover_from_failed_emits() {
    let packets = [
        (5, Bytes::from_static(&[42])),
        (6, Bytes::from_static(&[43])),
    ];
    for compact in [true, false] {
        let failed = crate::framing::emit_unreliable(1, 6, compact, &packets, |_| {
            Err(TransportError::EventChannelClosed)
        });
        assert!(failed.is_err());
        let mut output = Vec::new();
        crate::framing::emit_unreliable(1, 6, compact, &packets, |packet| {
            output.push(packet.to_vec());
            Ok(())
        })
        .unwrap();
        if compact {
            assert_eq!(output, [[0x20, 5, 42], [0x20, 6, 43]]);
        } else {
            assert_eq!(
                output,
                [[0x2c, 3, 0, 0x20, 5, 42], [0x2c, 3, 0, 0x20, 6, 43]]
            );
        }
    }
}

#[test]
fn staging_keeps_the_minimum_generation_on_each_datagram() {
    let mut builder = MergedDatagramBuilder::new();
    builder.reset(3, 11);
    builder.push_with_generation(&[1, 2, 3], 9);
    builder.push_with_generation(&[4, 5, 6], 7);
    builder.push_with_generation(&[8; 12], 5);
    builder.push_with_generation(&[9], 11);
    builder.seal_datagram();
    let datagrams = builder.datagrams;
    assert_eq!(datagrams.len(), 3);
    assert_eq!(datagrams[0].bytes, [0x6c, 3, 0, 1, 2, 3, 3, 0, 4, 5, 6]);
    assert_eq!(datagrams[0].oldest_generation, 7);
    assert_eq!(datagrams[1].bytes, [8; 12]);
    assert_eq!(datagrams[1].oldest_generation, 5);
    assert_eq!(datagrams[2].bytes, [9]);
    assert_eq!(datagrams[2].oldest_generation, 11);
}

#[test]
fn multiple_small_packets_are_sent_as_litenetlib_merged_datagram() {
    let datagrams = build_merged_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        vec![
            vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1],
            vec![PacketProperty::Channeled as u8, 1, 0, 0x8a, 2],
        ],
    );

    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0], PacketProperty::Merged as u8);
    assert_eq!(u16::from_le_bytes([datagrams[0][1], datagrams[0][2]]), 5);
    assert_eq!(
        &datagrams[0][3..8],
        &[PacketProperty::Channeled as u8, 0, 0, 0x8a, 1]
    );
    assert_eq!(u16::from_le_bytes([datagrams[0][8], datagrams[0][9]]), 5);
    assert_eq!(
        &datagrams[0][10..15],
        &[PacketProperty::Channeled as u8, 1, 0, 0x8a, 2]
    );
}

#[test]
fn single_packet_batch_is_not_wrapped_as_merged() {
    let packet = vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1];
    let datagrams = build_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![packet.clone()]);
    assert_eq!(datagrams, vec![packet]);
}

#[test]
fn compact_merged_unreliable_batch_uses_short_and_long_framing() {
    let small = {
        let mut packet = vec![PacketProperty::Unreliable as u8, channels::CHAT];
        packet.extend_from_slice(&[1, 2, 3]);
        packet
    };
    let large_payload = vec![7u8; 300];
    let large = {
        let mut packet = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
        packet.extend_from_slice(&large_payload);
        packet
    };
    let datagrams = build_compact_merged_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        vec![small.clone(), large.clone()],
    );
    assert_eq!(datagrams.len(), 1);
    let datagram = &datagrams[0];
    assert_eq!(
        datagram[0],
        PacketProperty::CompactMerged as u8,
        "outer header must be CompactMerged"
    );
    // Short entry: [channel][u8 len][payload].
    assert_eq!(datagram[1], channels::CHAT);
    assert_eq!(datagram[2], 3);
    assert_eq!(&datagram[3..6], &[1, 2, 3]);
    // Long entry: [channel | LONG][u16 len][payload].
    assert_eq!(datagram[6], channels::AVATAR | COMPACT_LONG_LENGTH_FLAG);
    assert_eq!(u16::from_le_bytes([datagram[7], datagram[8]]), 300);
    assert_eq!(&datagram[9..309], large_payload.as_slice());
    // Compact must be smaller than classic Merged for the same batch.
    let merged = build_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![small, large]);
    assert_eq!(merged.len(), 1);
    assert!(datagram.len() < merged[0].len());
}

#[test]
fn compact_single_packet_batch_is_unwrapped_to_bare_unreliable() {
    let mut packet = vec![PacketProperty::Unreliable as u8 | (2 << 5), channels::CHAT];
    packet.extend_from_slice(&[9, 9]);
    let datagrams = build_compact_merged_datagrams(2, MAX_MERGED_PACKET_SIZE, vec![packet.clone()]);
    assert_eq!(datagrams, vec![packet]);
}

#[test]
fn compact_oversized_packet_travels_as_original_bytes() {
    let big_payload = vec![5u8; MAX_MERGED_PACKET_SIZE];
    let mut big = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
    big.extend_from_slice(&big_payload);
    let mut small = vec![PacketProperty::Unreliable as u8, channels::CHAT];
    small.extend_from_slice(&[1]);
    let datagrams =
        build_compact_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![small.clone(), big.clone()]);
    assert_eq!(datagrams.len(), 2);
    assert_eq!(datagrams[0], small);
    assert_eq!(datagrams[1], big);
}

#[test]
fn send_datagrams_prefers_compact_for_unreliable_and_mixed() {
    let unreliable = |channel: u8, payload: &[u8]| {
        let mut packet = vec![PacketProperty::Unreliable as u8, channel];
        packet.extend_from_slice(payload);
        packet
    };
    let all_unreliable = vec![
        unreliable(channels::CHAT, &[1, 2, 3]),
        unreliable(channels::AVATAR, &[4, 5]),
    ];
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, all_unreliable);
    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);

    // A Sequenced-style Channeled packet rides as a raw entry alongside
    // compact Unreliable entries instead of forcing legacy Merged.
    let mixed = vec![
        unreliable(channels::CHAT, &[1, 2, 3]),
        vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 2],
    ];
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, mixed);
    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);

    // Packets outside the compact/raw alphabet (Ping here) still fall
    // back to legacy Merged.
    let unencodable = vec![
        unreliable(channels::CHAT, &[1, 2, 3]),
        vec![PacketProperty::Ping as u8, 0, 0],
    ];
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, unencodable);
    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::Merged as u8);

    let single = vec![unreliable(channels::CHAT, &[1])];
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, single.clone());
    assert_eq!(datagrams, single);

    // The send toggle forces legacy Merged even for compact-eligible input.
    let datagrams = build_send_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        false,
        vec![
            unreliable(channels::CHAT, &[1, 2, 3]),
            unreliable(channels::AVATAR, &[4, 5]),
        ],
    );
    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::Merged as u8);
}

#[test]
fn compact_mixed_batch_frames_raw_channeled_verbatim() {
    let unreliable = vec![PacketProperty::Unreliable as u8, channels::CHAT, 1, 2, 3];
    let channeled = vec![PacketProperty::Channeled as u8, 9, 0, 0x8a, 4, 5];
    let large_payload = vec![8u8; 300];
    let mut large = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
    large.extend_from_slice(&large_payload);
    let datagrams = build_compact_merged_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        vec![unreliable.clone(), channeled.clone(), large.clone()],
    );
    assert_eq!(datagrams.len(), 1);
    let datagram = &datagrams[0];
    assert_eq!(datagram[0] & 0x1f, PacketProperty::CompactMerged as u8);
    // Compact short entry: [channel][u8 len][payload].
    assert_eq!(&datagram[1..6], &[channels::CHAT, 3, 1, 2, 3]);
    // Raw entry: [RAW][u8 len][verbatim Channeled packet].
    assert_eq!(datagram[6], COMPACT_RAW_PACKET_FLAG);
    assert_eq!(datagram[7], channeled.len() as u8);
    assert_eq!(&datagram[8..8 + channeled.len()], channeled.as_slice());
    // Compact long entry: [channel | LONG][u16 len][payload].
    let tail = 8 + channeled.len();
    assert_eq!(datagram[tail], channels::AVATAR | COMPACT_LONG_LENGTH_FLAG);
    assert_eq!(
        u16::from_le_bytes([datagram[tail + 1], datagram[tail + 2]]),
        300
    );
    assert_eq!(
        &datagram[tail + 3..tail + 3 + 300],
        large_payload.as_slice()
    );
    // The Unreliable entries still save bytes next to the raw entry:
    // classic Merged pays a u16 length plus the full inner headers.
    let merged = build_merged_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        vec![unreliable, channeled, large],
    );
    assert_eq!(merged.len(), 1);
    assert!(datagram.len() < merged[0].len());
}

#[test]
fn compact_single_raw_packet_batch_passes_through_untouched() {
    let channeled = vec![PacketProperty::Channeled as u8, 0, 0, 0x8a, 1];
    let datagrams =
        build_compact_merged_datagrams(0, MAX_MERGED_PACKET_SIZE, vec![channeled.clone()]);
    assert_eq!(datagrams, vec![channeled.clone()]);
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, vec![channeled.clone()]);
    assert_eq!(datagrams, vec![channeled]);
}

/// The staged and owned paths must select the same datagram boundaries.
#[test]
fn staged_and_owned_framing_match_across_mtu_boundaries() {
    let cases: Vec<Vec<Vec<u8>>> = vec![
        vec![],
        vec![vec![1, 2, 3]],
        vec![vec![1, 2, 3], vec![4, 5]],
        vec![vec![7u8; 600], vec![8u8; 600]],
        vec![vec![9u8; 1190]],
        vec![vec![9u8; 1190], vec![1]],
        vec![vec![1u8; 400]; 8],
        vec![vec![0xabu8; 1300], vec![0xcd, 0xef]],
    ];
    for (case_index, packets) in cases.iter().enumerate() {
        for connection_number in [0u8, 3] {
            let reference =
                build_merged_datagrams(connection_number, MAX_MERGED_PACKET_SIZE, packets.clone());
            let mut builder = MergedDatagramBuilder::new();
            builder.reset(connection_number, MAX_MERGED_PACKET_SIZE);
            for packet in packets.iter() {
                builder.push(packet);
            }
            builder.seal_datagram();
            let built: Vec<_> = builder.datagrams.drain(..).map(|d| d.bytes).collect();
            assert_eq!(
                built, reference,
                "framing diverged for case {case_index} at connection number {connection_number}"
            );
        }
    }
}

#[tokio::test]
async fn split_singleton_compact_entries_rewrite_to_bare_unreliable() {
    // Loopback rather than a wildcard address: dual-stack wildcard binds with an ephemeral port
    // fail on Windows with AddrNotAvailable (10049).
    let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer = server
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 7,
            local_peer_id: 0,
        })
        .await
        .unwrap();

    // Two payloads that cannot share the default 1200-byte datagram: each
    // needs 3 framing bytes + 700 payload bytes, so the MTU-split flush
    // and the trailing datagram each hold exactly one entry. Both must
    // arrive as bare Unreliable packets (payload + 2) rather than
    // single-entry CompactMerged wrappers (payload + 3), mirroring
    // `build_compact_merged_datagrams` and BasisVR `SendMerged`.
    let packets = [
        (channels::CHAT, Bytes::from(vec![1u8; 700])),
        (channels::AVATAR, Bytes::from(vec![2u8; 700])),
    ];
    assert_eq!(
        server
            .try_send_session_many_unreliable_packets(&server.peer_session(peer).unwrap(), &packets)
            .unwrap(),
        2
    );

    let mut recv = vec![0u8; 2048];
    let mut seen = Vec::new();
    time::timeout(Duration::from_secs(5), async {
        while seen.len() < 2 {
            let (len, _) = client.recv_from(&mut recv).await.unwrap();
            if recv[0] & 0x1f != PacketProperty::Unreliable as u8 {
                continue;
            }
            seen.push(recv[..len].to_vec());
        }
    })
    .await
    .unwrap();
    assert_eq!(seen.len(), 2);
    for (datagram, (channel, payload)) in seen.iter().zip([
        (channels::CHAT, vec![1u8; 700]),
        (channels::AVATAR, vec![2u8; 700]),
    ]) {
        assert_eq!(datagram[0] & 0x1f, PacketProperty::Unreliable as u8);
        assert_eq!(datagram.len(), payload.len() + 2);
        assert_eq!(datagram[1], channel);
        assert_eq!(&datagram[2..], payload.as_slice());
    }
    server.shutdown();
}

#[tokio::test]
async fn compact_toggle_off_sends_legacy_merged_on_fast_path() {
    let (server, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer = server
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 7,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    assert!(server.compact_merge_send());
    server.set_compact_merge_send(false);
    assert!(!server.compact_merge_send());

    let packets = [
        (channels::CHAT, Bytes::from(vec![1u8; 10])),
        (channels::AVATAR, Bytes::from(vec![2u8; 10])),
    ];
    assert_eq!(
        server
            .try_send_session_many_unreliable_packets(&server.peer_session(peer).unwrap(), &packets)
            .unwrap(),
        1
    );

    let mut recv = vec![0u8; 2048];
    let len = time::timeout(Duration::from_secs(5), async {
        loop {
            let (len, _) = client.recv_from(&mut recv).await.unwrap();
            let property = recv[0] & 0x1f;
            if property == PacketProperty::Merged as u8
                || property == PacketProperty::CompactMerged as u8
            {
                break len;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(recv[0] & 0x1f, PacketProperty::Merged as u8);
    // Legacy framing: u16 length + full 2-byte Unreliable header per entry.
    assert_eq!(len, 1 + 2 * (2 + 2 + 10));
    server.shutdown();
}

#[tokio::test]
async fn compact_merged_unreliable_entry_decodes_to_message_event() {
    // Loopback rather than a wildcard address: dual-stack wildcard binds with an ephemeral port
    // fail on Windows with AddrNotAvailable (10049).
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let remote_addr = remote.local_addr().unwrap();
    let request = ConnectionRequest {
        remote_addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 123,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let peer_state = handle.peers.get(&peer).unwrap().clone();
    let (tx, mut rx) = mpsc::channel(4);

    let packet = [
        PacketProperty::CompactMerged as u8,
        channels::CHAT,
        3,
        1,
        2,
        3,
    ];
    process_compact_merged_packet(&handle, &tx, remote_addr, 0, &packet, &peer_state)
        .await
        .unwrap();

    match rx.recv().await.unwrap() {
        ServerEvent::Message {
            peer: event_peer,
            channel,
            delivery,
            payload,
            ..
        } => {
            assert_eq!(event_peer, peer);
            assert_eq!(channel, channels::CHAT);
            assert_eq!(delivery, DeliveryMethod::Unreliable);
            assert_eq!(payload.as_ref(), &[1, 2, 3]);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    handle.shutdown();
}

#[tokio::test]
async fn merged_parsers_reject_nested_wrappers_and_keep_flat_entries() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let remote_addr = remote.local_addr().unwrap();
    let request = ConnectionRequest {
        remote_addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 123,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let peer_state = handle.peers.get(&peer).unwrap().clone();
    let (tx, mut rx) = mpsc::channel(16);

    let unreliable = [PacketProperty::Unreliable as u8, channels::CHAT, 0x51];
    let classic = |child: &[u8]| {
        let mut packet = vec![PacketProperty::Merged as u8, child.len() as u8, 0];
        packet.extend_from_slice(child);
        packet
    };
    let compact = |child: &[u8]| {
        let mut packet = vec![PacketProperty::CompactMerged as u8, 0x40, child.len() as u8];
        packet.extend_from_slice(child);
        packet
    };

    // Each nested wrapper contains a valid message that the old recursive
    // dispatch path would emit. Four bytes also make compact raw entries
    // structurally admissible where needed.
    for child_property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
        let nested_message = [PacketProperty::Unreliable as u8, channels::CHAT, 0x61];
        let child = match child_property {
            PacketProperty::Merged => classic(&nested_message),
            PacketProperty::CompactMerged => {
                vec![PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x61]
            }
            _ => unreachable!(),
        };
        let classic_nested = classic(&child);
        process_merged_packet(&handle, &tx, remote_addr, &classic_nested, &peer_state)
            .await
            .unwrap();
        let compact_nested = compact(&child);
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, &compact_nested, &peer_state)
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
    }

    // A deeply nested sequence cannot restart recursive dispatch.
    let mut deeply_nested = classic(&unreliable);
    for _ in 0..32 {
        deeply_nested = classic(&deeply_nested);
    }
    process_merged_packet(&handle, &tx, remote_addr, &deeply_nested, &peer_state)
        .await
        .unwrap();
    assert!(rx.try_recv().is_err());

    // Truncated and malformed nested frames are ignored without dispatch.
    for malformed in [
        vec![
            PacketProperty::Merged as u8,
            4,
            0,
            PacketProperty::Merged as u8,
        ],
        vec![PacketProperty::Merged as u8, 1],
        vec![PacketProperty::CompactMerged as u8, 0x40],
        vec![
            PacketProperty::CompactMerged as u8,
            0x40,
            4,
            PacketProperty::CompactMerged as u8,
        ],
    ] {
        if malformed[0] & 0x1f == PacketProperty::Merged as u8 {
            process_merged_packet(&handle, &tx, remote_addr, &malformed, &peer_state)
                .await
                .unwrap();
        } else {
            process_compact_merged_packet(&handle, &tx, remote_addr, 0, &malformed, &peer_state)
                .await
                .unwrap();
        }
    }
    assert!(rx.try_recv().is_err());

    // Flat classic/compact Unreliable, classic reliable data and control,
    // and compact raw ACK entries use their ordinary decoder paths.
    let flat_classic = classic(&unreliable);
    process_merged_packet(&handle, &tx, remote_addr, &flat_classic, &peer_state)
        .await
        .unwrap();
    let reliable_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let reliable = [
        PacketProperty::Channeled as u8,
        0,
        0,
        reliable_channel,
        0x53,
    ];
    let flat_classic_reliable = classic(&reliable);
    process_merged_packet(
        &handle,
        &tx,
        remote_addr,
        &flat_classic_reliable,
        &peer_state,
    )
    .await
    .unwrap();
    let ping = [PacketProperty::Ping as u8, 0x34, 0x12];
    let flat_classic_ping = classic(&ping);
    process_merged_packet(&handle, &tx, remote_addr, &flat_classic_ping, &peer_state)
        .await
        .unwrap();
    let mut pong = [0u8; 32];
    let pong_len = time::timeout(Duration::from_secs(1), async {
        loop {
            let len = remote.recv_from(&mut pong).await.unwrap().0;
            if pong[0] & 0x1f == PacketProperty::Pong as u8 {
                break len;
            }
        }
    })
    .await
    .unwrap();
    assert!(pong_len >= 3);
    assert_eq!(&pong[1..3], &[0x34, 0x12]);

    let flat_compact = [PacketProperty::CompactMerged as u8, channels::CHAT, 1, 0x52];
    process_compact_merged_packet(&handle, &tx, remote_addr, 0, &flat_compact, &peer_state)
        .await
        .unwrap();

    let pending = build_outbound_packet(
        &peer_state,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"compact-ack-regression",
    );
    let (pending_channel, pending_sequence) = pending.reliable_key.unwrap();
    record_pending_reliable(
        &peer_state,
        pending_channel,
        pending_sequence,
        pending.bytes,
        None,
    );
    assert_eq!(peer_state.total_pending(), 1);
    let mut ack_bits = vec![0; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
    let bit = pending_sequence as usize % DEFAULT_WINDOW_SIZE;
    ack_bits[bit / 8] |= 1 << (bit % 8);
    let ack = build_ack_packet(0, pending_channel, pending_sequence, &ack_bits);
    let mut compact_raw_ack = vec![PacketProperty::CompactMerged as u8, 0x40, ack.len() as u8];
    compact_raw_ack.extend_from_slice(&ack);
    process_compact_merged_packet(&handle, &tx, remote_addr, 0, &compact_raw_ack, &peer_state)
        .await
        .unwrap();
    assert_eq!(peer_state.total_pending(), 0);

    for expected in [0x51, 0x53, 0x52] {
        match rx.recv().await.unwrap() {
            ServerEvent::Message {
                payload, delivery, ..
            } => {
                assert_eq!(payload.as_ref(), &[expected]);
                if expected == 0x53 {
                    assert_eq!(delivery, DeliveryMethod::ReliableOrdered);
                } else {
                    assert_eq!(delivery, DeliveryMethod::Unreliable);
                }
            }
            other => panic!("unexpected flat merged event: {other:?}"),
        }
    }
    assert!(rx.try_recv().is_err());
    handle.shutdown();
}

#[tokio::test]
async fn compact_merged_send_encoder_round_trips_through_decoder() {
    // The new send encoder must agree with the receive decoder byte for
    // byte, including the >255 long-length form and multi-entry batches.
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let remote_addr = remote.local_addr().unwrap();
    let request = ConnectionRequest {
        remote_addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 123,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let peer_state = handle.peers.get(&peer).unwrap().clone();
    let (tx, mut rx) = mpsc::channel(8);

    let unreliable = |channel: u8, payload: Vec<u8>| {
        let mut packet = vec![PacketProperty::Unreliable as u8, channel];
        packet.extend_from_slice(&payload);
        packet
    };
    let packets = vec![
        unreliable(channels::CHAT, vec![1, 2, 3]),
        unreliable(channels::AVATAR, vec![9u8; 300]),
        unreliable(channels::SCENE, vec![7]),
    ];
    let expected: Vec<(u8, Vec<u8>)> = packets
        .iter()
        .map(|packet| (packet[1], packet[2..].to_vec()))
        .collect();
    let datagrams = build_send_datagrams(0, MAX_MERGED_PACKET_SIZE, true, packets);
    assert!(!datagrams.is_empty());
    for datagram in &datagrams {
        assert_eq!(datagram[0] & 0x1f, PacketProperty::CompactMerged as u8);
        process_compact_merged_packet(&handle, &tx, remote_addr, 0, datagram, &peer_state)
            .await
            .unwrap();
    }

    for (channel, payload) in expected {
        match rx.recv().await.unwrap() {
            ServerEvent::Message {
                peer: event_peer,
                channel: event_channel,
                delivery,
                payload: event_payload,
                ..
            } => {
                assert_eq!(event_peer, peer);
                assert_eq!(event_channel, channel);
                assert_eq!(delivery, DeliveryMethod::Unreliable);
                assert_eq!(event_payload.as_ref(), payload.as_slice());
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    handle.shutdown();
}

#[tokio::test]
async fn compact_mixed_raw_entry_round_trips_through_decoder() {
    // A Sequenced-style Channeled packet rides as a raw entry alongside
    // compact Unreliable entries and decodes back to both event kinds.
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let remote = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let remote_addr = remote.local_addr().unwrap();
    let request = ConnectionRequest {
        remote_addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 123,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let peer_state = handle.peers.get(&peer).unwrap().clone();
    let (tx, mut rx) = mpsc::channel(8);

    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let mut channeled = vec![PacketProperty::Channeled as u8, 0, 0, channel_id];
    channeled.extend_from_slice(&[10, 11]);
    let mut unreliable = vec![PacketProperty::Unreliable as u8, channels::AVATAR];
    unreliable.extend_from_slice(&[1, 2, 3]);
    let datagrams = build_send_datagrams(
        0,
        MAX_MERGED_PACKET_SIZE,
        true,
        vec![unreliable.clone(), channeled.clone()],
    );
    assert_eq!(datagrams.len(), 1);
    assert_eq!(datagrams[0][0] & 0x1f, PacketProperty::CompactMerged as u8);
    process_compact_merged_packet(&handle, &tx, remote_addr, 0, &datagrams[0], &peer_state)
        .await
        .unwrap();

    match rx.recv().await.unwrap() {
        ServerEvent::Message {
            peer: event_peer,
            channel,
            delivery,
            payload,
            ..
        } => {
            assert_eq!(event_peer, peer);
            assert_eq!(channel, channels::AVATAR);
            assert_eq!(delivery, DeliveryMethod::Unreliable);
            assert_eq!(payload.as_ref(), &[1, 2, 3]);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    match rx.recv().await.unwrap() {
        ServerEvent::Message {
            peer: event_peer,
            channel,
            delivery,
            payload,
            ..
        } => {
            assert_eq!(event_peer, peer);
            assert_eq!(channel, channels::CHAT);
            assert_eq!(delivery, DeliveryMethod::ReliableOrdered);
            assert_eq!(payload.as_ref(), &[10, 11]);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    handle.shutdown();
}
