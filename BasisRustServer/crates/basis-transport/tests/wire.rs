//! Exercise the same public, borrowed packet API available to the client.
use basis_transport::{
    framing::{
        iter_compact_merged, iter_merged, next_compact_entry, next_merged_entry, CompactEntry,
        COMPACT_LONG_LENGTH_FLAG, COMPACT_RAW_PACKET_FLAG,
    },
    wire::{
        build_ack_packet, build_ping_packet, build_pong_packet, build_reliable_sequenced_ack,
        mtu_probe_reply, parse_ack_header, parse_packet, reliable_window_capacity,
        validate_mtu_probe, AckBitmapFilter, DeliveryMethod, PacketProperty, ACK_BITMAP_SIZE,
        DEFAULT_WINDOW_SIZE, LITENETLIB_INITIAL_MTU, LITENETLIB_MAX_MTU, MAX_SEQUENCE,
    },
};

#[test]
fn ack_headers_distinguish_sequenced_from_bitmap_and_reject_invalid_inputs() {
    let mut packet = [0; 4 + ACK_BITMAP_SIZE];
    packet[0] = PacketProperty::Ack as u8 | (2 << 5);
    packet[1..3].copy_from_slice(&42u16.to_le_bytes());
    packet[3] = DeliveryMethod::channel_id(4, DeliveryMethod::ReliableOrdered);
    packet[4] = 7;
    let ack = parse_ack_header(&packet).unwrap();
    assert_eq!(ack.connection_number, 2);
    assert_eq!(ack.channel_id, packet[3]);
    assert_eq!(ack.window_start, 42);
    assert_eq!(ack.bits, &packet[4..]);
    let mut bitmap = [0; ACK_BITMAP_SIZE];
    bitmap[0] = 7;
    assert_eq!(build_ack_packet(2, packet[3], 42, &bitmap), packet);
    for len in 0..packet.len() {
        assert!(parse_ack_header(&packet[..len]).is_none());
    }
    packet[3] = DeliveryMethod::channel_id(4, DeliveryMethod::ReliableSequenced);
    assert!(parse_ack_header(&packet).is_none());
    assert!(parse_ack_header(&packet[..4]).unwrap().bits.is_empty());
    assert_eq!(build_reliable_sequenced_ack(2, packet[3], 42), packet[..4]);
    packet[1..3].copy_from_slice(&MAX_SEQUENCE.to_le_bytes());
    assert!(parse_ack_header(&packet[..4]).is_none());
    packet[1..3].fill(0);
    packet[0] = PacketProperty::Channeled as u8;
    assert!(parse_ack_header(&packet[..4]).is_none());
}

#[test]
fn bitmap_filter_checks_both_edges_and_absolute_bits_across_wrap() {
    let start = MAX_SEQUENCE - 2;
    let mut bits = [0; ACK_BITMAP_SIZE];
    bits[0] = 1;
    bits[15] = 0b11000000;
    let filter = AckBitmapFilter::new(MAX_SEQUENCE - 1, start, &bits).unwrap();
    for sequence in [MAX_SEQUENCE - 2, MAX_SEQUENCE - 1, 0] {
        assert!(filter.acknowledges(sequence));
    }
    for sequence in [1, 126, 127, 128, MAX_SEQUENCE] {
        assert!(!filter.acknowledges(sequence));
    }
    assert!(AckBitmapFilter::new(0, 1, &bits).is_none());
    assert!(AckBitmapFilter::new(126, start, &bits).is_none());
    assert!(AckBitmapFilter::new(0, start, &bits[..16]).is_none());
    assert!(!AckBitmapFilter::new(1, 1, &bits).unwrap().acknowledges(0));
    assert_eq!(
        reliable_window_capacity(0, Some(start)),
        DEFAULT_WINDOW_SIZE - 2
    );
    assert_eq!(reliable_window_capacity(126, Some(start)), 0);
    assert_eq!(reliable_window_capacity(126, None), DEFAULT_WINDOW_SIZE);
}

#[test]
fn ping_pong_and_probe_round_trip_preserve_connection_sequence_and_token() {
    for number in 0..4 {
        let ping = build_ping_packet(number, 0x3254);
        assert_eq!(ping, [PacketProperty::Ping as u8 | number << 5, 0x54, 0x32]);
        let pong = build_pong_packet(number, 0x3254);
        let parsed = parse_packet(&pong).unwrap();
        assert_eq!(parsed.property, PacketProperty::Pong);
        assert_eq!(parsed.sequence, Some(0x3254));
        assert_eq!(parsed.connection_number, number);
        assert!(parsed.payload.is_empty());
        assert!(parse_packet(&pong[..10]).is_none());
        for size in [LITENETLIB_INITIAL_MTU, 1200, LITENETLIB_MAX_MTU] {
            let mut probe = vec![0; size];
            probe[0] = PacketProperty::MtuCheck as u8 | number << 5;
            probe[1..5].copy_from_slice(&(size as i32).to_le_bytes());
            probe[5..13].copy_from_slice(&12345u64.to_le_bytes());
            probe[size - 4..].copy_from_slice(&(size as i32).to_le_bytes());
            assert!(validate_mtu_probe(&probe, number));
            assert!(!validate_mtu_probe(&probe, number ^ 1));
            for index in [0, 1, 13, size - 5, size - 1] {
                let mut malformed = probe.clone();
                malformed[index] ^= 1;
                let original = malformed.clone();
                assert!(mtu_probe_reply(&mut malformed, number).is_none());
                assert_eq!(malformed, original);
            }
            let original = probe.clone();
            let reply = mtu_probe_reply(&mut probe, number).unwrap();
            assert_eq!(reply[0], PacketProperty::MtuOk as u8 | number << 5);
            assert_eq!(&reply[1..], &original[1..]);
            assert!(!validate_mtu_probe(reply, number));
        }
    }
    assert!(!validate_mtu_probe(&[], 0));
}

#[test]
fn merged_wrappers_are_fully_validated_before_any_entry_is_visible() {
    let mut packet = vec![
        PacketProperty::Merged as u8 | 0x40,
        3,
        0,
        PacketProperty::Unreliable as u8,
        9,
        11,
    ];
    let first = &packet[3..];
    let mut entries = iter_merged(&packet).unwrap();
    assert!(!entries.has_nested());
    assert!(std::ptr::eq(entries.next().unwrap(), first));
    assert!(entries.next().is_none());
    packet.extend_from_slice(&[1, 0, PacketProperty::CompactMerged as u8]);
    let entries = iter_merged(&packet).unwrap();
    assert!(entries.has_nested());
    assert_eq!(entries.count(), 1);
    for suffix in [
        &[1][..],
        &[0, 0],
        &[3, 0, 1],
        &[1, 0, PacketProperty::Ack as u8],
    ] {
        let mut malformed = packet.clone();
        malformed.extend_from_slice(suffix);
        assert!(iter_merged(&malformed).is_none());
    }
    assert!(iter_compact_merged(&packet).is_none());
    assert!(iter_merged(&[]).is_none());
}

#[test]
fn compact_entries_borrow_short_long_empty_and_raw_payloads() {
    let mut packet = vec![
        PacketProperty::CompactMerged as u8,
        2,
        0,
        5,
        1,
        99,
        COMPACT_RAW_PACKET_FLAG,
        4,
        PacketProperty::Ack as u8,
        1,
        0,
        3,
        COMPACT_LONG_LENGTH_FLAG | 63,
        0,
        1,
    ];
    packet.extend(0..=255);
    let mut entries = iter_compact_merged(&packet).unwrap();
    assert_eq!(entries.next(), Some(CompactEntry::Unreliable(2, &[])));
    assert_eq!(entries.next(), Some(CompactEntry::Unreliable(5, &[99])));
    assert_eq!(entries.next(), Some(CompactEntry::Raw(&packet[8..12])));
    assert_eq!(
        entries.next(),
        Some(CompactEntry::Unreliable(63, &packet[15..]))
    );
    assert!(entries.next().is_none());
    assert!(iter_merged(&packet).is_none());
    assert!(iter_compact_merged(&packet[..packet.len() - 1]).is_none());
    for suffix in [
        &[0][..],
        &[0x80, 1, 0, 1],
        &[0x41, 4, 2, 0, 0, 3],
        &[0x40, 4, 0, 1, 2, 3],
    ] {
        let mut malformed = packet.clone();
        malformed.extend_from_slice(suffix);
        assert!(iter_compact_merged(&malformed).is_none());
    }
}

#[test]
fn streaming_readers_deliver_the_valid_prefix_and_leave_a_truncated_tail_untouched() {
    let packet = [
        PacketProperty::Merged as u8,
        3,
        0,
        PacketProperty::Ping as u8,
        5,
        0,
        4,
        0,
        9,
    ];
    assert!(iter_merged(&packet).is_none());
    let mut entries = &packet[1..];
    assert_eq!(next_merged_entry(&mut entries), Some(&packet[3..6]));
    assert_eq!(next_merged_entry(&mut entries), None);
    assert_eq!(entries, &packet[6..]);

    let packet = [PacketProperty::CompactMerged as u8, 5, 2, 8, 9, 6, 3, 1];
    assert!(iter_compact_merged(&packet).is_none());
    let mut entries = &packet[1..];
    assert_eq!(
        next_compact_entry(&mut entries),
        Some(CompactEntry::Unreliable(5, &[8, 9]))
    );
    assert_eq!(next_compact_entry(&mut entries), None);
    assert_eq!(entries, &packet[5..]);
}
