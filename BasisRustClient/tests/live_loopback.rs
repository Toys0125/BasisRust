//! Executable-to-server regressions. Legacy payload expectations are pinned to
//! BasisVR 81f190b217c11c2b39231e0bc9db330fd4a2803c; v56 login/sealing is covered
//! against the Rust implementations. See README.md for source paths/limits.
mod support;

use std::collections::{HashMap, HashSet};

use basis_protocol::{
    application::NetworkApplication,
    channels,
    io::NetReader,
    login::{connection_payload_hash, did_login_transcript},
    version::SERVER_VERSION,
};
use basis_transport::{DeliveryMethod, PacketProperty};
use support::{Fault, Live, LIMIT, SILENCE};
use tokio::io::AsyncWriteExt;
use tokio::time::{timeout, Instant};

/// Read the two-column summary section of a completed scene or avatar report.
#[track_caller]
fn csv_metric(csv: &str, name: &str) -> u64 {
    let (_, value) = csv
        .lines()
        .filter_map(|line| line.split_once(','))
        .find(|(key, _)| *key == name)
        .unwrap_or_else(|| panic!("missing metric {name} in {csv}"));
    value
        .parse()
        .unwrap_or_else(|err| panic!("invalid metric {name}={value}: {err}"))
}

#[test]
fn csv_metric_matches_whole_names_and_accepts_crlf() {
    let csv = "metric,value\r\nnear_peers_seen,10\r\nall_near_peers,2\r\nnear_peers,0\r\n";
    assert_eq!(csv_metric(csv, "near_peers"), 0);
    assert_eq!(csv_metric(csv, "near_peers_seen"), 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_client_completes_post_login_mtu_discovery() {
    Live::start("default_password", 1, false, Fault::None)
        .await
        .run(|live| {
            Box::pin(async move {
                live.until(|p| p.from_server && p.channeled(channels::META_DATA))
                    .await;
                let probe = live
                    .until(|p| {
                        p.from_server
                            && p.property() == PacketProperty::MtuCheck
                            && p.bytes.len() >= 1392
                    })
                    .await;
                let response = live
                    .until(|p| {
                        !p.from_server
                            && p.property() == PacketProperty::MtuOk
                            && p.bytes.len() == probe.bytes.len()
                    })
                    .await;
                assert_eq!(&response.bytes[1..], &probe.bytes[1..]);
                let peer = live.server.transport.peer_snapshots()[0].id;
                timeout(LIMIT, async {
                    let mut tick = tokio::time::interval(std::time::Duration::from_millis(5));
                    while live.server.transport.peer_mtu(peer) < 1392 {
                        tick.tick().await;
                    }
                })
                .await
                .expect("server rejected the post-login MTU reply");
                live.finish().await;
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_password_rejects_actual_client_before_identity_or_player_admission() {
    Live::start("loopback-wrong-password", 1, false, Fault::None)
        .await
        .run(|live| {
            Box::pin(async move {
                let rejected = live
                    .until(|p| p.from_server && p.property() == PacketProperty::Disconnect)
                    .await;
                // LiteNetLib Disconnect: property + timestamp + structured rejection.
                let mut rejection = NetReader::new(&rejected.bytes[9..]);
                assert_eq!(rejection.get_u32().unwrap(), channels::REJECT_MAGIC);
                assert_eq!(
                    rejection.get_u8().unwrap(),
                    channels::REJECT_KIND_PASSWORD_REJECTED
                );
                assert_eq!(rejection.get_u16().unwrap(), 0);
                assert_eq!(rejection.get_u16().unwrap(), 0);
                assert_eq!(
                    rejection.get_string().unwrap(),
                    "Authentication failed, Auth rejected"
                );
                assert_eq!(rejection.remaining(), 0);
                assert_eq!(live.server.player_count(), 0);
                assert_eq!(live.server.transport.connected_peers_count(), 0);
                live.await_client_rejection().await;
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupted_identity_signature_rejects_transport_accepted_client() {
    Live::start("default_password", 1, false, Fault::InvalidSignature)
        .await
        .run(|live| {
            Box::pin(async move {
                let deadline = Instant::now() + LIMIT;
                let mut transport_accepted = false;
                let mut response_sent = false;
                loop {
                    let packet = live.next(deadline).await;
                    transport_accepted |=
                        packet.from_server && packet.property() == PacketProperty::ConnectAccept;
                    response_sent |=
                        !packet.from_server && packet.channeled(channels::AUTH_IDENTITY);
                    if packet.from_server && packet.property() == PacketProperty::Disconnect {
                        let len =
                            u16::from_le_bytes(packet.bytes[9..11].try_into().unwrap()) as usize;
                        let reason = std::str::from_utf8(&packet.bytes[11..11 + len - 1]).unwrap();
                        assert!(
                            reason.starts_with("Identity verification failed:"),
                            "{reason}"
                        );
                        break;
                    }
                    assert!(
                        !(packet.from_server && packet.channeled(channels::META_DATA)),
                        "invalid identity received post-auth metadata"
                    );
                }
                assert!(transport_accepted && response_sent);
                assert_eq!(live.server.player_count(), 0);
                live.await_client_rejection().await;
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identity_auth_and_reliable_ack_recover_loss_across_a_full_window() {
    Live::start("default_password", 1, false, Fault::ReliableLoss)
        .await
        .run(|live| {
            Box::pin(async move {
                let deadline = Instant::now() + LIMIT;
                let mut connection = None;
                let mut challenge = None;
                let mut response = None;
                let mut dropped_response = None;
                let mut metadata = false;
                let mut challenge_ack = false;
                while !(metadata && response.is_some() && challenge_ack) {
                    let packet = live.next(deadline).await;
                    if !packet.from_server && packet.property() == PacketProperty::ConnectRequest {
                        let mut reader =
                            NetReader::new(&packet.bytes[18 + packet.bytes[17] as usize..]);
                        assert_eq!(reader.get_u16().unwrap(), SERVER_VERSION);
                        NetworkApplication::try_read(&mut reader).unwrap();
                        reader.get_bytes_with_length().unwrap(); // password
                        let hash = connection_payload_hash(reader.remaining_slice());
                        let public: [u8; 32] =
                            reader.get_bytes_with_length().unwrap().try_into().unwrap();
                        connection = Some((public, hash));
                    } else if packet.channeled(channels::AUTH_IDENTITY) {
                        if packet.from_server {
                            let mut reader = NetReader::new(&packet.bytes[4..]);
                            let nonce = reader.get_bytes_with_length().unwrap().to_vec();
                            assert_eq!(nonce.len(), 32);
                            let public: [u8; 32] =
                                reader.get_bytes_with_length().unwrap().try_into().unwrap();
                            let server_id =
                                std::str::from_utf8(reader.get_bytes_with_length().unwrap())
                                    .unwrap()
                                    .to_owned();
                            assert_eq!(reader.remaining(), 0);
                            challenge = Some((nonce, public, server_id));
                        } else if packet.dropped {
                            dropped_response = Some(packet.bytes);
                        } else {
                            assert_eq!(
                                Some(&packet.bytes),
                                dropped_response.as_ref(),
                                "auth resend changed bytes"
                            );
                            response = Some(packet.bytes);
                        }
                    } else if !packet.from_server
                        && packet.property() == PacketProperty::Ack
                        && packet.bytes[3] == 2
                    {
                        // C# ReliableChannel S1/S7: absolute bit zero, window anchored at zero.
                        assert_eq!(packet.bytes.len(), 21);
                        assert_eq!(&packet.bytes[1..4], &[0, 0, 2]);
                        assert_eq!(
                            &packet.bytes[4..],
                            &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
                        );
                        challenge_ack = true;
                    } else if packet.from_server && packet.channeled(channels::META_DATA) {
                        metadata = true;
                    }
                }
                assert_eq!(live.server.player_count(), 1);
                let peer = live.server.authenticated_peers.iter().next().unwrap();
                let peer_id = *peer.key();
                let did = &peer.value().metadata.player_uuid;
                let key = bs58::decode(did.strip_prefix("did:key:z").unwrap())
                    .into_vec()
                    .unwrap();
                assert_eq!(&key[..2], &[0xed, 1]);
                let key =
                    ed25519_dalek::VerifyingKey::from_bytes(key[2..].try_into().unwrap()).unwrap();
                let response = response.unwrap();
                assert_eq!(&response[4..6], &[64, 0]);
                assert_eq!(&response[70..], &[3, 0, b'N', b'/', b'A']);
                let (client_public, payload_hash) = connection.unwrap();
                let (nonce, server_public, server_id) = challenge.unwrap();
                let transcript = did_login_transcript(
                    did,
                    &server_id,
                    &nonce,
                    &client_public,
                    &server_public,
                    &payload_hash,
                )
                .unwrap();
                key.verify_strict(
                    &transcript,
                    &ed25519_dalek::Signature::from_slice(&response[6..70]).unwrap(),
                )
                .unwrap();
                drop(peer);

                // CHAT has no application side effects in the load client, but uses its real reliable
                // receive/ACK loop. 160 messages force window refill beyond the 128-slot ACK bitmap.
                for sequence in 0u16..160 {
                    live.server
                        .transport
                        .send(
                            peer_id,
                            channels::CHAT,
                            DeliveryMethod::ReliableOrdered,
                            &sequence.to_le_bytes(),
                        )
                        .await
                        .unwrap();
                }
                let deadline = Instant::now() + LIMIT;
                let mut delivered = HashSet::new();
                let mut dropped_zero = false;
                let mut anchored_after_loss = false;
                let mut acknowledged = HashSet::new();
                while delivered.len() < 160 || acknowledged.len() < 160 || !anchored_after_loss {
                    let packet = live.next(deadline).await;
                    if packet.from_server && packet.channeled(channels::CHAT) {
                        let sequence = packet.sequence();
                        assert_eq!(&packet.bytes[4..], &sequence.to_le_bytes());
                        if packet.dropped {
                            dropped_zero |= sequence == 0;
                        } else {
                            delivered.insert(sequence);
                        }
                    } else if !packet.from_server
                        && packet.property() == PacketProperty::Ack
                        && packet.bytes[3] == channels::CHAT * 4 + 2
                    {
                        assert_eq!(packet.bytes.len(), 21);
                        assert_eq!(packet.bytes[20], 0, "C# ACK padding byte");
                        let start = packet.sequence();
                        // Absolute bitmap positions, independently checked against captured delivery;
                        // a relative bitmap would falsely acknowledge unseen sequences after sliding.
                        for sequence in start..start + 128 {
                            let bit = sequence as usize % 128;
                            if packet.bytes[4 + bit / 8] & (1 << (bit % 8)) != 0 {
                                assert!(
                                    delivered.contains(&sequence),
                                    "ACK for undelivered {sequence}"
                                );
                                acknowledged.insert(sequence);
                            }
                        }
                        if dropped_zero && !delivered.contains(&0) {
                            assert_eq!(start, 0);
                            assert_eq!(packet.bytes[4] & 1, 0);
                            anchored_after_loss = true;
                        }
                    }
                }
                assert!(dropped_zero);
                // An ACK capture precedes its forwarding. Poll the exposed queue condition under a
                // deadline, rather than sleeping and assuming the transport has processed it.
                timeout(LIMIT, async {
                    let mut tick = tokio::time::interval(std::time::Duration::from_millis(5));
                    while live.server.transport.pending_reliable_count() != 0
                        || live.server.transport.queued_reliable_count() != 0
                    {
                        tick.tick().await;
                    }
                })
                .await
                .expect("server reliable queues did not drain");
                live.finish().await;
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_clients_forward_avatar_state_and_exact_opus_payload_to_other_peer() {
    Live::start("default_password", 2, true, Fault::None)
        .await
        .run(|live| {
            Box::pin(async move {
                let deadline = Instant::now() + LIMIT;
                let mut peers = HashMap::new();
                let mut uplink_voice = HashSet::new();
                let mut forwarded_voice = HashSet::new();
                let mut forwarded_avatar = HashSet::new();
                let mut uplink_avatar = HashSet::new();
                while peers.len() < 2 || forwarded_voice.len() < 2 || forwarded_avatar.len() < 2 {
                    let packet = live.next(deadline).await;
                    match packet.property() {
                        PacketProperty::ConnectAccept if packet.from_server => {
                            assert_eq!(packet.bytes.len(), 15);
                            let id =
                                i32::from_le_bytes(packet.bytes[11..15].try_into().unwrap()) as u16;
                            peers.insert(packet.client, id);
                        }
                        PacketProperty::Unreliable
                            if !packet.from_server
                                && packet.bytes[1] == channels::PLAYER_AVATAR_HIGH =>
                        {
                            assert_eq!(packet.bytes.len(), 2 + 1 + 159);
                            uplink_avatar.insert((
                                peers[&packet.client],
                                packet.bytes[2],
                                packet.bytes[3..].to_vec(),
                            ));
                        }
                        PacketProperty::Unreliable if packet.bytes[1] == channels::VOICE => {
                            if packet.from_server {
                                // Pinned C# small-ID audio layout: id, sequence, silence count, Opus.
                                assert_eq!(packet.bytes.len(), 8);
                                let sender = packet.bytes[2] as u16;
                                assert_ne!(sender, peers[&packet.client], "voice echoed to sender");
                                assert!(uplink_voice.contains(&(sender, packet.bytes[3])));
                                assert_eq!(packet.bytes[4], 0);
                                assert_eq!(&packet.bytes[5..], SILENCE);
                                forwarded_voice.insert(sender);
                            } else {
                                assert_eq!(packet.bytes.len(), 7);
                                assert_eq!(packet.bytes[3], 0);
                                assert_eq!(&packet.bytes[4..], SILENCE);
                                uplink_voice.insert((peers[&packet.client], packet.bytes[2]));
                            }
                        }
                        PacketProperty::Unreliable
                            if packet.from_server
                                && packet.bytes[1] == channels::PLAYER_AVATAR_HIGH =>
                        {
                            // Small ID, interval byte, sequence byte, 159-byte high-quality pose.
                            assert_eq!(packet.bytes.len(), 2 + 3 + 159);
                            let sender = packet.bytes[2] as u16;
                            assert_ne!(sender, peers[&packet.client], "avatar echoed to sender");
                            // Ready state can arrive before a movement uplink. Require an actual
                            // movement's sequence and all 159 pose bytes to survive fanout.
                            if uplink_avatar.contains(&(
                                sender,
                                packet.bytes[4],
                                packet.bytes[5..].to_vec(),
                            )) {
                                forwarded_avatar.insert(sender);
                            }
                        }
                        _ => {}
                    }
                }
                assert_eq!(live.server.player_count(), 2);
                for peer in live.server.authenticated_peers.iter() {
                    assert_eq!(
                        live.server.voice_recipients.get(peer.key()).unwrap().len(),
                        1
                    );
                }
                // Let the real observer apply a later update before quitting; the wire capture itself
                // runs before proxy delivery, so it alone cannot establish client-side application.
                live.until(|p| {
                    p.from_server
                        && p.property() == PacketProperty::Unreliable
                        && p.bytes[1] == channels::PLAYER_AVATAR_HIGH
                })
                .await;
                live.finish().await;
                let csv = std::fs::read_to_string(live.dir.path().join("avatar.csv")).unwrap();
                assert!(
                    csv_metric(&csv, "applied_full_items") > 0,
                    "observer did not apply forwarded state: {csv}"
                );
                assert_eq!(csv_metric(&csv, "near_peers"), 1);
                assert_eq!(csv_metric(&csv, "decode_errors"), 0);
                assert_eq!(csv_metric(&csv, "malformed_items"), 0);
            })
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observer_csv_failures_disconnect_clients_before_error_exit() {
    for (csv_flag, csv_path) in [
        ("--observe-scene-csv", "scene.csv"),
        ("--observe-avatar-csv", "avatar.csv"),
    ] {
        Live::start_with_args(
            "default_password",
            2,
            false,
            Fault::None,
            &["--scene-data-bytes", "64", csv_flag, csv_path],
        )
        .await
        .run(move |live| {
            Box::pin(async move {
                let mut senders = HashSet::new();
                while senders.len() < 2 {
                    let packet = live
                        .until(|p| {
                            !p.from_server
                                && p.property() == PacketProperty::Unreliable
                                && p.bytes[1] == channels::SCENE
                        })
                        .await;
                    senders.insert(packet.client);
                }
                timeout(LIMIT, async {
                    while live.server.player_count() != 2 {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("scene clients were not admitted");
                // A directory at the output path forces a write failure on every platform.
                std::fs::create_dir(live.dir.path().join(csv_path)).unwrap();
                live.child
                    .stdin
                    .as_mut()
                    .unwrap()
                    .write_all(b"quit\n")
                    .await
                    .unwrap();
                let status = timeout(LIMIT, live.child.wait()).await.unwrap().unwrap();
                assert!(!status.success(), "CSV error was swallowed: {}", live.log());

                let deadline = Instant::now() + std::time::Duration::from_secs(2);
                let mut disconnected = HashSet::new();
                while disconnected.len() < 2 {
                    let packet = live.next(deadline).await;
                    if !packet.from_server && packet.property() == PacketProperty::Disconnect {
                        disconnected.insert(packet.client);
                    }
                }
                assert_eq!(disconnected, senders);
                tokio::time::timeout_at(deadline, async {
                    while live.server.player_count() != 0
                        || live.server.transport.connected_peers_count() != 0
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("clients stayed registered after CSV error");
            })
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scene_shutdown_does_not_wait_for_long_interval() {
    Live::start_with_args(
        "default_password",
        1,
        false,
        Fault::None,
        &[
            "--scene-data-bytes",
            "64",
            "--scene-data-interval-ms",
            "60000",
            "--observe-scene-csv",
            "scene.csv",
        ],
    )
    .await
    .run(|live| {
        Box::pin(async move {
            live.until(|p| {
                !p.from_server
                    && p.property() == PacketProperty::Unreliable
                    && p.bytes[1] == channels::SCENE
            })
            .await;
            let report_path = live.dir.path().join("scene.csv");
            timeout(LIMIT, async {
                loop {
                    live.child
                        .stdin
                        .as_mut()
                        .unwrap()
                        .write_all(b"report\n")
                        .await
                        .unwrap();
                    if let Ok(csv) = std::fs::read_to_string(&report_path) {
                        // This report may still be in the middle of a write.
                        if csv.lines().any(|line| line == "sent_messages,1") {
                            break;
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("live Scene report was not written");
            assert_eq!(live.server.player_count(), 1);
            timeout(std::time::Duration::from_secs(2), live.finish())
                .await
                .expect("scene shutdown waited for the next 60-second tick");
            let csv = std::fs::read_to_string(live.dir.path().join("scene.csv")).unwrap();
            assert_eq!(csv_metric(&csv, "sent_messages"), 1);
        })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scene_script_payloads_survive_unreliable_and_reliable_relay() {
    for reliable in [false, true] {
        let mut args = vec![
            "--scene-data-bytes",
            "64",
            "--scene-data-interval-ms",
            "20",
            "--observe-scene-csv",
            "scene.csv",
        ];
        if reliable {
            args.push("--scene-data-reliable");
        }
        Live::start_with_args("default_password", 2, false, Fault::None, &args)
            .await
            .run(move |live| {
                Box::pin(async move {
                    let deadline = Instant::now() + LIMIT;
                    let mut uplinks = HashSet::new();
                    let mut senders = HashSet::new();
                    while senders.len() < 2 {
                        let packet = live.next(deadline).await;
                        let offset = if reliable && packet.channeled(channels::SCENE) {
                            4
                        } else if !reliable
                            && packet.property() == PacketProperty::Unreliable
                            && packet.bytes[1] == channels::SCENE
                        {
                            2
                        } else {
                            continue;
                        };
                        let body = &packet.bytes[offset..];
                        assert_eq!(body.len(), 68);
                        if packet.from_server {
                            assert_eq!(&body[2..4], &60000u16.to_le_bytes());
                            assert!(uplinks.contains(&body[4..]), "relay changed script bytes");
                            senders.insert(u16::from_le_bytes(body[..2].try_into().unwrap()));
                        } else {
                            assert_eq!(&body[..2], &60000u16.to_le_bytes());
                            assert_eq!(&body[2..4], &[0, 0], "expected broadcast recipient list");
                            uplinks.insert(body[4..].to_vec());
                        }
                    }
                    // The capture precedes socket delivery. Wait for further sends before shutdown.
                    for _ in 0..4 {
                        live.next(deadline).await;
                    }
                    live.finish().await;
                    let csv = std::fs::read_to_string(live.dir.path().join("scene.csv")).unwrap();
                    assert!(
                        csv_metric(&csv, "received_messages") > 0,
                        "client did not observe scene relay: {csv}"
                    );
                    assert_eq!(csv_metric(&csv, "observed_senders"), 1);
                    assert_eq!(csv_metric(&csv, "malformed_messages"), 0);
                    assert_eq!(csv_metric(&csv, "send_errors"), 0);
                })
            })
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn additional_avatar_data_survives_real_client_fanout() {
    Live::start_with_args(
        "default_password",
        2,
        true,
        Fault::None,
        &["--additional-avatar-bytes", "32"],
    )
    .await
    .run(|live| {
        Box::pin(async move {
            let deadline = Instant::now() + LIMIT;
            let mut uplinks = HashSet::new();
            let mut senders = HashSet::new();
            while senders.len() < 2 {
                let packet = live.next(deadline).await;
                if packet.property() != PacketProperty::Unreliable
                    || packet.bytes[1] != channels::PLAYER_AVATAR_HIGH_ADDITIONAL
                {
                    continue;
                }
                let (pose_start, seq_offset) = if packet.from_server { (5, 4) } else { (3, 2) };
                assert_eq!(packet.bytes.len(), pose_start + 159 + 4 + 32);
                let tail = &packet.bytes[pose_start + 159..];
                assert_eq!(&tail[..4], &[1, 0, 32, 0]);
                let update = (
                    packet.bytes[seq_offset],
                    packet.bytes[pose_start..].to_vec(),
                );
                if packet.from_server {
                    if uplinks.contains(&update) {
                        senders.insert(packet.bytes[2]);
                    }
                } else {
                    uplinks.insert(update);
                }
            }
            // Captures precede delivery; require later fanout before shutdown.
            live.until(|p| {
                p.from_server
                    && p.property() == PacketProperty::Unreliable
                    && p.bytes[1] == channels::PLAYER_AVATAR_HIGH_ADDITIONAL
            })
            .await;
            live.finish().await;
            let csv = std::fs::read_to_string(live.dir.path().join("avatar.csv")).unwrap();
            let applied = csv_metric(&csv, "applied_full_items");
            assert!(
                applied > 0,
                "observer did not apply additional avatar state: {csv}"
            );
            assert_eq!(csv_metric(&csv, "decode_errors"), 0);
            assert_eq!(csv_metric(&csv, "malformed_items"), 0);
        })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistence_uploads_verify_16k_values_with_shared_receive_in_both_modes() {
    for synchronized in [false, true] {
        let output = tempfile::tempdir().unwrap();
        let csv = output.path().join("persistence.csv");
        let marker = output.path().join("observe.start");
        let mut args = vec![
            "--persistence-upload",
            "--persistence-interval-secs",
            "1",
            "--observe-persistence-window-secs",
            "2",
            "--observe-persistence-start-file",
            marker.to_str().unwrap(),
            "--observe-persistence-csv",
            csv.to_str().unwrap(),
        ];
        if synchronized {
            args.push("--sync-batching");
        }
        Live::start_with_args("default_password", 2, false, Fault::None, &args)
            .await
            .run(|live| {
                Box::pin(async move {
                    // Start the measurement only after both real DID-authenticated
                    // clients have completed a Set and requested its readback.
                    let deadline = Instant::now() + LIMIT;
                    let mut readers = HashSet::new();
                    while readers.len() < 2 {
                        let packet = live.next(deadline).await;
                        if !packet.from_server
                            && packet.channeled(channels::STORAGE)
                            && packet.bytes[0] & 0x80 == 0
                            && packet.bytes.get(4) == Some(&0)
                        {
                            readers.insert(packet.client);
                        }
                    }
                    std::fs::write(marker, []).unwrap();
                    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
                    live.finish().await;
                })
            })
            .await;
        let text = std::fs::read_to_string(csv).unwrap();
        let mut lines = text.lines();
        let headers: Vec<_> = lines.next().unwrap().split(',').collect();
        let values: Vec<_> = lines.next().unwrap().split(',').collect();
        assert_eq!(headers.len(), values.len());
        let row: HashMap<_, _> = headers.into_iter().zip(values).collect();
        assert_eq!(row["payload_bytes"], "16384");
        assert_eq!(row["writers"], "2");
        assert_eq!(row["verified_writers"], "2");
        assert_eq!(row["sets_sent"], row["verified"]);
        for field in [
            "denied",
            "full",
            "rate_limited",
            "unavailable",
            "corrupt",
            "malformed",
            "send_errors",
            "timeouts",
            "canceled",
            "pending",
            "warmup_failures",
        ] {
            assert_eq!(row[field], "0", "{field}, sync={synchronized}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observer_id_is_published_during_warmup_without_sender_diagnostics() {
    Live::start_with_env(
        "default_password",
        2,
        true,
        Fault::None,
        &["--observe-avatar-start-file", "start"],
        &[
            ("BASIS_AVATAR_DIAGNOSTICS", "false"),
            (
                "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE",
                "nested/observer.id",
            ),
        ],
    )
    .await
    .run(|live| {
        Box::pin(async move {
            let dir = live.dir.path().to_path_buf();
            let path = dir.join("nested/observer.id");
            let id = timeout(LIMIT, async {
                loop {
                    match std::fs::read_to_string(&path) {
                        Ok(text) => break text.parse::<u16>().expect("complete observer id"),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        Err(error) => panic!("reading observer id: {error}"),
                    }
                }
            })
            .await
            .expect("no observer id before marker");
            assert!(live
                .server
                .transport
                .peer_snapshots()
                .iter()
                .any(|peer| peer.id == id));
            std::fs::write(dir.join("start"), "").unwrap();
            live.finish().await;
            assert_eq!(std::fs::read_to_string(path).unwrap(), id.to_string());
            assert!(!dir.join("avatar.sender.csv").exists());
            assert!(!dir.join("avatar.sender.socket-ports.csv").exists());
        })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sender_csv_records_per_client_nominal_mixed_cadence() {
    Live::start_with_env(
        "default_password",
        3,
        true,
        Fault::None,
        &[
            "--observe-avatar-start-file",
            "start",
            "--mixed-avatar-cadence",
            "--movement-interval-ms",
            "73",
        ],
        &[("BASIS_AVATAR_DIAGNOSTICS", "true")],
    )
    .await
    .run(|live| {
        Box::pin(async move {
            let dir = live.dir.path().to_path_buf();
            std::fs::write(dir.join("start"), "").unwrap();
            timeout(LIMIT, async {
                while !dir.join("avatar.sender.socket-ports.csv").exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("sender window did not start");
            live.finish().await;
            let csv = std::fs::read_to_string(dir.join("avatar.sender.csv")).unwrap();
            let mut lines = csv.lines();
            let column = lines
                .next()
                .unwrap()
                .split(',')
                .position(|name| name == "nominal_interval_ms")
                .unwrap();
            let intervals: Vec<_> = lines
                .map(|row| row.split(',').nth(column).unwrap())
                .collect();
            assert_eq!(intervals, ["73", "20", "50"]);
        })
    })
    .await;
}
