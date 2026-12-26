use super::{test_client, test_client_with_voice_diagnostics};
use crate::transport::{parse_packet, ReliableReceiveState};
use basis_protocol::channels;
use basis_transport::{
    DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_INITIAL_MTU, MAX_SEQUENCE,
};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time;

#[tokio::test]
async fn reliable_sequenced_acks_latest_once_per_flush_across_direct_and_merged_paths() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client_with_voice_diagnostics(0, server.local_addr().unwrap(), true).await;
    let channel = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
    let frame = |sequence: u8| {
        [
            PacketProperty::Channeled as u8,
            sequence,
            0,
            channel,
            7,
            sequence,
            0,
            0xf8,
            0,
        ]
    };
    client.handle_packet(&frame(1)).await.unwrap();
    let mut classic = vec![PacketProperty::Merged as u8, 9, 0];
    classic.extend_from_slice(&frame(3));
    client.handle_packet(&classic).await.unwrap();
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, 9];
    compact.extend_from_slice(&frame(2));

    for ingress in [None, Some(classic.as_slice()), Some(compact.as_slice())] {
        if let Some(ingress) = ingress {
            client.handle_packet(ingress).await.unwrap();
        }
        assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
        client.flush_acks().await.unwrap();
        let mut buffer = [0; 32];
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buffer[..len], &[PacketProperty::Ack as u8, 3, 0, channel]);
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (2, 0)
        );
    }
}

#[test]
fn reliable_sequenced_wrap_and_independent_channels_match_litenetlib() {
    let mut state = ReliableReceiveState::default();
    let channel = DeliveryMethod::channel_id(4, DeliveryMethod::ReliableSequenced);
    for sequence in [1, MAX_SEQUENCE / 2, MAX_SEQUENCE - 1, 0] {
        assert!(state.mark_reliable(channel, sequence));
    }
    assert!(!state.mark_reliable(channel, MAX_SEQUENCE - 1));
    let expected = [PacketProperty::Ack as u8 | (2 << 5), 0, 0, channel];
    assert_eq!(
        state.ack_for_channel(2, channel).unwrap().as_bytes(),
        expected
    );
    assert!(state.mark_reliable(channel + 4, 5));
    assert_eq!(
        state.ack_for_channel(2, channel).unwrap().as_bytes(),
        expected
    );
    assert_eq!(
        state.ack_for_channel(2, channel + 4).unwrap().as_bytes(),
        [PacketProperty::Ack as u8 | (2 << 5), 5, 0, channel + 4]
    );
}

#[test]
fn reliable_receive_suppresses_duplicate_sequences() {
    let mut state = ReliableReceiveState::default();
    assert!(!state.mark_new(7, MAX_SEQUENCE));
    assert!(state.take_dirty_channels().is_empty());
    assert!(state.ack_window(7).is_none());
    assert!(state.mark_new(7, 10));
    assert!(!state.mark_new(7, 10));
    assert!(state.mark_new(7, 11));
    assert!(!state.mark_new(7, 11));
}

#[test]
fn reliable_receive_first_packet_after_lost_zero_matches_csharp_window() {
    const CHANNEL: u8 = 74;
    let hex_bytes = |text: &str| {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect::<Vec<_>>()
    };
    let mut state = ReliableReceiveState::default();

    // The Basis C# channel begins with `_remoteWindowStart = 0`. If sequence 0 is lost,
    // the first packet at sequence 1 is still accepted and ACKed with header window 0 and
    // absolute bit 1 set. A sender whose oldest unacknowledged sequence is 0 accepts it.
    assert!(state.mark_new(CHANNEL, 1));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 0);
    assert_eq!(bits[0] & 0b10, 0b10);
    assert_eq!(
        state.ack_for_channel(0, CHANNEL).unwrap().as_bytes(),
        hex_bytes("0200004a0200000000000000000000000000000000")
    );

    // Receiving the retransmission of the missing packet must preserve the same window and
    // report both sequences, so both ACK loss and data loss can recover normally.
    assert!(state.mark_new(CHANNEL, 0));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 0);
    assert_eq!(bits[0] & 0b11, 0b11);
    assert_eq!(
        state.ack_for_channel(0, CHANNEL).unwrap().as_bytes(),
        hex_bytes("0200004a0300000000000000000000000000000000")
    );

    // A far packet advances the window by one. Sequence 128 aliases bit zero, which is
    // cleared as sequence zero leaves the window and then set again for the newcomer.
    assert!(state.mark_new(CHANNEL, 128));
    let (window_start, bits) = state.ack_window(CHANNEL).unwrap();
    assert_eq!(window_start, 1);
    assert_eq!(bits[0] & 0b11, 0b11);
}

#[test]
fn reliable_receive_accepts_32767_to_0_wrap() {
    let mut state = ReliableReceiveState::default();
    // Walk the real initial window through to the sequence-space boundary. LiteNetLib
    // starts at zero; it does not accept 32767 as an isolated first arrival.
    for sequence in 0..MAX_SEQUENCE {
        assert!(state.mark_new(7, sequence));
    }
    assert!(state.mark_new(7, 0));
    assert!(!state.mark_new(7, 0));
    assert_eq!(state.ack_window(7).unwrap().0, MAX_SEQUENCE - 127);
}

#[test]
fn ack_dirty_flag_batches_a_burst_into_one_datagram() {
    const CHANNEL: u8 = 9;
    let mut state = ReliableReceiveState::default();

    // Nothing is owed before anything arrives.
    assert!(state.take_dirty_channels().is_empty());

    for sequence in 0..40u16 {
        assert!(state.mark_new(CHANNEL, sequence));
    }
    // Forty received packets owe exactly one ACK, not forty.
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);
    // And the flag is cleared, so a clean pass sends nothing.
    assert!(state.take_dirty_channels().is_empty());
}

#[test]
fn ack_dirty_flag_rearms_on_retransmit_but_not_on_too_old() {
    const CHANNEL: u8 = 9;
    let mut state = ReliableReceiveState::default();
    for sequence in 0..8u16 {
        state.mark_new(CHANNEL, sequence);
    }
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);

    // A duplicate must re-arm: the sender only stops resending once it hears about that
    // packet, so swallowing the ACK here would strand it.
    assert!(!state.mark_new(CHANNEL, 3));
    assert_eq!(
        state.take_dirty_channels(),
        vec![CHANNEL],
        "a retransmit owes an ACK even though nothing new was recorded"
    );

    // A packet from beyond the window slides it, as the C# does, and is acknowledged.
    assert!(state.mark_new(CHANNEL, 200));
    assert_eq!(state.take_dirty_channels(), vec![CHANNEL]);
    assert_eq!(
        state
            .ack_window(CHANNEL)
            .expect("channel has seen packets")
            .0,
        73,
        "200 slides the window to 200 - 128 + 1"
    );

    // Now a packet below that window is too old. LiteNetLib drops it *without*
    // acknowledging, and it must not re-arm either -- acking here would alias an in-window
    // sequence and falsely release it at the sender.
    assert!(!state.mark_new(CHANNEL, 10));
    assert!(
        state.take_dirty_channels().is_empty(),
        "a too-old packet owes no ACK"
    );
    let (window_start, bits) = state.ack_window(CHANNEL).expect("channel has seen packets");
    assert_eq!(window_start, 73);
    let acked: Vec<u16> = (0..DEFAULT_WINDOW_SIZE as u16)
        .filter(|s| {
            let index = *s as usize % DEFAULT_WINDOW_SIZE;
            bits[index / 8] & (1 << (index % 8)) != 0
        })
        .collect();
    let newcomer = 200u16 % DEFAULT_WINDOW_SIZE as u16;
    assert!(
        acked.contains(&72) && acked.contains(&newcomer),
        "bits stay absolute: the newcomer is acknowledged at its own index (acked={acked:?})"
    );
    assert!(
        !acked.contains(&10),
        "the rejected too-old packet must have set no bit"
    );
}

#[test]
fn batching_does_not_change_the_bytes_on_the_wire() {
    const CHANNEL: u8 = 4;
    // What the pre-batching client sent: one full window per received packet, built from the
    // state as it stood at that moment.
    let mut eager = ReliableReceiveState::default();
    let mut eager_acks = Vec::new();
    for sequence in 0..12u16 {
        eager.mark_new(CHANNEL, sequence);
        if let Some(window) = eager.ack_window(CHANNEL) {
            eager_acks.push(window);
        }
    }

    // What the batched client sends: one window for the whole burst.
    let mut batched = ReliableReceiveState::default();
    for sequence in 0..12u16 {
        batched.mark_new(CHANNEL, sequence);
    }
    let batched_acks: Vec<_> = batched
        .take_dirty_channels()
        .into_iter()
        .filter_map(|channel| batched.ack_window(channel))
        .collect();

    assert_eq!(batched_acks.len(), 1, "a burst owes a single ACK");
    assert_eq!(
        &batched_acks[0],
        eager_acks.last().expect("at least one eager ack"),
        "batching must not change the final window; only how many datagrams carry it \
             ({} eager vs {} batched)",
        eager_acks.len(),
        batched_acks.len()
    );
}

#[tokio::test]
async fn reliable_sequences_are_independent_per_channel() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let first_channel = 1;
    let second_channel = 2;
    client
        .send_reliable_ordered(first_channel, b"first")
        .await
        .unwrap();
    client
        .send_reliable_ordered(second_channel, b"second")
        .await
        .unwrap();

    let mut datagrams = Vec::new();
    for _ in 0..2 {
        let mut buffer = [0u8; LITENETLIB_INITIAL_MTU];
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        datagrams.push(buffer[..len].to_vec());
    }
    let mut sequences = HashMap::new();
    for datagram in datagrams {
        let packet = parse_packet(&datagram).unwrap();
        sequences.insert(packet.channel_id.unwrap(), packet.sequence.unwrap());
    }
    assert_eq!(
        sequences.get(&DeliveryMethod::channel_id(
            first_channel,
            DeliveryMethod::ReliableOrdered,
        )),
        Some(&0)
    );
    assert_eq!(
        sequences.get(&DeliveryMethod::channel_id(
            second_channel,
            DeliveryMethod::ReliableOrdered,
        )),
        Some(&0)
    );
}
