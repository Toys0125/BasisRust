//! Regression coverage for the channels and recipient rules used by Basis Unity.
use crate::test_support::ingress::{
    receive_leave_for, wait_for_disconnect_cleanups, wait_for_peer_id_recycle,
};
use crate::test_support::{session_for_uuid, test_server, Client};
use crate::*;
use basis_protocol::messages::AdminRequestMode;
use basis_transport::PacketProperty;

fn scene(index: u16, recipients: &[PeerId], payload: &[u8]) -> Vec<u8> {
    let mut writer = NetWriter::new();
    SceneDataMessage {
        message_index: index,
        recipients: recipients.to_vec(),
        payload: payload.to_vec(),
    }
    .serialize(&mut writer)
    .unwrap();
    writer.into_vec()
}

fn avatar(recipients: &[PeerId], payload: &[u8]) -> Vec<u8> {
    let mut writer = NetWriter::new();
    AvatarDataMessage {
        player_id: 7,
        avatar_link_index: 1,
        message_index: 2,
        recipients: recipients.to_vec(),
        payload: payload.to_vec(),
    }
    .serialize(&mut writer)
    .unwrap();
    writer.into_vec()
}

#[tokio::test]
async fn explicit_scene_and_avatar_targets_are_unique_and_can_include_sender() {
    let (state, shutdown, _) = test_server(false).await;
    let mut owner = Client::connect(&state, "sender").await;
    let mut target = Client::connect(&state, "target").await;
    let a = peer_by_uuid(&state, "sender").unwrap();
    let b = peer_by_uuid(&state, "target").unwrap();
    for channel in [
        channels::SCENE,
        channels::DIRECT_SCENE_SERVER,
        channels::AVATAR,
        channels::DIRECT_AVATAR_SERVER,
    ] {
        // The next message on the same ordered channel makes duplicates observable
        // without depending on a period of network silence.
        for tag in [1, 2] {
            let recipients = [b, a, b, a];
            let payload = if matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
                scene(999, &recipients, &[tag])
            } else {
                avatar(&recipients, &[tag])
            };
            owner.send(channel, &payload, true).await;
        }
        for receiver in [&mut target, &mut owner] {
            for tag in [1, 2] {
                let bytes = receiver.receive(|c, _| c == channel).await;
                assert_eq!(&bytes[..2], &a.to_le_bytes());
                assert_eq!(bytes.last(), Some(&tag));
            }
        }
    }
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

async fn with_handlers(messages: ServerMessageRegistry) -> (ServerState, oneshot::Sender<()>) {
    let dir = std::env::temp_dir().join(format!("basis-registry-{}", uuid::Uuid::new_v4()));
    let config = ServerConfig {
        has_file_support: false,
        use_auth: false,
        use_auth_identity: false,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        set_port: 0,
        ..ServerConfig::default()
    };
    ServerState::start_with_registries(
        config,
        &dir,
        &dir.join("config.xml"),
        StorageBackendRegistry::default(),
        messages,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn server_bound_payloads_do_not_reach_another_peer() {
    for registered in [false, true] {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (state, shutdown) = if registered {
            let mut messages = ServerMessageRegistry::default();
            messages.on_server_bound(move |session, delivery, body| {
                tx.send((session.peer_id(), delivery, body.to_vec()))
                    .unwrap();
            });
            with_handlers(messages).await
        } else {
            let (state, shutdown, _) = test_server(false).await;
            (state, shutdown)
        };
        let mut sender = Client::connect(&state, "server-bound-sender").await;
        let mut other = Client::connect(&state, "other").await;
        let (id, session) = session_for_uuid(&state, "server-bound-sender");
        let body = b"for the server";
        if registered {
            sender.send(channels::SERVER_BOUND, body, true).await;
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .unwrap(),
                Some((id, DeliveryMethod::ReliableOrdered, body.to_vec()))
            );
        } else {
            // With no callback, await dispatch itself so a delayed input cannot
            // make the negative network assertion pass before the server saw it.
            crate::handle_message(
                &state,
                id,
                Some(&session),
                channels::SERVER_BOUND,
                DeliveryMethod::ReliableOrdered,
                Bytes::from_static(body),
            )
            .await
            .unwrap();
        }
        sender
            .send(channels::SCENE, &scene(999, &[], b"live"), true)
            .await;
        other.receive(|c, _| c == channels::SCENE).await;
        assert!(tokio::time::timeout(
            Duration::from_millis(150),
            other.receive_inner(|c, _| c == channels::SERVER_BOUND)
        )
        .await
        .is_err());
        state.shutdown().await.unwrap();
        let _ = shutdown.send(());
    }
}

#[tokio::test]
async fn plugin_supply_dispatch_and_subscription_match_basis() {
    use basis_protocol::messages::BasisMessageSupply;
    let mut messages = ServerMessageRegistry::default();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let plugins = [
        (
            "example.reliable",
            DeliveryMethod::ReliableOrdered,
            channels::PLUGIN_RELIABLE,
        ),
        (
            "example.sequence",
            DeliveryMethod::Sequenced,
            channels::PLUGIN_SEQUENCED,
        ),
        (
            "example.unreliable",
            DeliveryMethod::Unreliable,
            channels::PLUGIN_UNRELIABLE,
        ),
    ];
    for (i, (name, delivery, _)) in plugins.iter().copied().enumerate() {
        let tx = tx.clone();
        let id = messages
            .register_plugin(name, 3, delivery, move |session, method, body| {
                tx.send((name, session.peer_id(), method, body.to_vec()))
                    .unwrap();
            })
            .unwrap();
        assert_eq!(id, 64 + i as u16);
    }
    let (state, shutdown) = with_handlers(messages).await;
    let mut client = Client::connect(&state, "registered").await;
    let (peer, session) = session_for_uuid(&state, "registered");
    let bytes = client.receive(|c, _| c == channels::REGISTRY_CONTROL).await;
    let mut reader = NetReader::new(&bytes);
    assert_eq!(reader.get_u8().unwrap(), channels::REGISTRY_SUB_SUPPLY);
    let manifest = BasisMessageSupply::deserialize(&mut reader)
        .unwrap()
        .descriptors;
    let core = basis_protocol::messages::core_message_supply().descriptors;
    assert_eq!(&manifest[..core.len()], &core);
    assert_eq!(manifest.len(), core.len() + plugins.len());
    assert_eq!(reader.remaining(), 0);
    for (i, (name, delivery, channel)) in plugins.iter().copied().enumerate() {
        let descriptor = &manifest[core.len() + i];
        assert_eq!(
            (
                descriptor.id,
                descriptor.name.as_str(),
                descriptor.version,
                descriptor.flags,
                descriptor.channel
            ),
            (64 + i as u16, name, 3, 1, channel)
        );
        let wire = [descriptor.id as u8, 0, 42, 0];
        if delivery == DeliveryMethod::Sequenced {
            let mut frame = vec![
                PacketProperty::Channeled as u8,
                1,
                0,
                DeliveryMethod::channel_id(channel, delivery),
            ];
            frame.extend(wire);
            client.send_datagram(&frame).await;
        } else {
            client
                .send(channel, &wire, delivery == DeliveryMethod::ReliableOrdered)
                .await;
        }
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap(),
            Some((name, peer, delivery, vec![42, 0]))
        );
        assert!(state.send_plugin(&session, name, &[42, 0]).await.unwrap());
        assert_eq!(client.receive(|c, _| c == channel).await, wire);
    }

    // Registry subscriptions restrict server sends, never dispatch to a different ID.
    for ids in [vec![64], Vec::new()] {
        let mut writer = NetWriter::new();
        writer.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe { ids: ids.clone() }
            .serialize(&mut writer)
            .unwrap();
        client
            .send(channels::REGISTRY_CONTROL, writer.as_slice(), true)
            .await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while state
                .subscriptions(peer)
                .is_none_or(|s| s.len() != ids.len())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            state
                .send_plugin(&session, plugins[0].0, &[])
                .await
                .unwrap(),
            !ids.is_empty()
        );
        assert!(!state
            .send_plugin(&session, plugins[1].0, &[])
            .await
            .unwrap());
        assert!(!state
            .send_plugin(&session, "not-registered", &[])
            .await
            .unwrap());
    }
    for payload in [&[64][..], &[1, 0], &[255, 255], &[65, 0]] {
        assert!(!state.messages.dispatch(
            &session,
            channels::PLUGIN_RELIABLE,
            DeliveryMethod::ReliableOrdered,
            payload
        ));
    }
    assert!(!state.messages.dispatch(
        &session,
        channels::PLUGIN_RELIABLE,
        DeliveryMethod::Unreliable,
        &[64, 0]
    ));
    assert!(rx.try_recv().is_err());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

fn image_parts(owner: PeerId, id: u8) -> (Vec<u8>, Vec<u8>) {
    let mut spawn = vec![1];
    spawn.extend([id; 16]);
    spawn.extend(owner.to_le_bytes());
    spawn.push(0);
    for value in [8i32, 8, 1, 1] {
        spawn.extend(value.to_le_bytes());
    }
    spawn.extend([0; 28]);
    let mut chunk = vec![2];
    chunk.extend([id; 16]);
    chunk.extend(0i32.to_le_bytes());
    chunk.extend(1i32.to_le_bytes());
    chunk.push(99);
    (spawn, chunk)
}

async fn receive_image(client: &mut Client, index: u16, sender: PeerId, opcode: u8) -> Vec<u8> {
    // A regular scene packet has the same envelope but reaches a different Unity handler.
    let data = client
        .receive(|channel, data| {
            if !matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
                return false;
            }
            assert_eq!(channel, channels::DIRECT_SCENE_SERVER);
            data.get(4) == Some(&opcode)
        })
        .await;
    let mut reader = NetReader::new(&data);
    assert_eq!(reader.get_u16().unwrap(), sender);
    let message = RemoteSceneDataMessage::deserialize(&mut reader).unwrap();
    assert_eq!(message.message_index, index);
    message.payload
}

#[tokio::test]
async fn late_joiner_recovers_image_over_direct_scene_without_publisher_resend() {
    let (state, shutdown, _) = test_server(false).await;
    let mut owner = Client::connect(&state, "image-owner").await;
    let owner_id = peer_by_uuid(&state, "image-owner").unwrap();
    let index = state
        .net_ids
        .find(image_share::IMAGE_MANAGER_IDENTIFIER)
        .unwrap();
    let (spawn, chunk) = image_parts(owner_id, 42);
    for payload in [&spawn, &chunk] {
        owner
            .send(
                channels::DIRECT_SCENE_SERVER,
                &scene(index, &[], payload),
                true,
            )
            .await;
    }
    let mut status = vec![8];
    status.extend_from_slice(&spawn[1..17]);
    status.push(1);
    assert_eq!(receive_image(&mut owner, index, owner_id, 8).await, status);
    let mut joiner = Client::connect(&state, "image-joiner").await;
    let joiner_id = peer_by_uuid(&state, "image-joiner").unwrap();
    let mut offer = spawn.clone();
    offer[0] = 9;
    assert_eq!(receive_image(&mut joiner, index, joiner_id, 9).await, offer);
    let mut request = vec![10];
    request.extend_from_slice(&spawn[1..17]);
    joiner
        .send(
            channels::DIRECT_SCENE_SERVER,
            &scene(index, &[joiner_id], &request),
            true,
        )
        .await;
    assert_eq!(receive_image(&mut joiner, index, owner_id, 1).await, spawn);
    assert_eq!(receive_image(&mut joiner, index, owner_id, 2).await, chunk);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

async fn publish_persistent_image(
    owner: &mut Client,
    index: u16,
    owner_id: PeerId,
    target: PeerId,
) -> (Vec<u8>, Vec<u8>) {
    let mut choice = vec![12];
    choice.extend([0; 16]);
    choice.push(1);
    owner
        .send(
            channels::DIRECT_SCENE_SERVER,
            &scene(index, &[owner_id], &choice),
            true,
        )
        .await;
    let (spawn, chunk) = image_parts(owner_id, 3);
    for payload in [&spawn, &chunk] {
        owner
            .send(
                channels::DIRECT_SCENE_SERVER,
                &scene(index, &[target], payload),
                true,
            )
            .await;
    }
    receive_image(owner, index, owner_id, 8).await;
    (spawn, chunk)
}

#[tokio::test]
async fn handover_reoffers_complete_images_and_restamps_replay_to_oldest_survivor() {
    let (state, shutdown, _) = test_server(false).await;
    let mut owner = Client::connect(&state, "publisher").await;
    let owner_id = peer_by_uuid(&state, "publisher").unwrap();
    let index = state
        .net_ids
        .find(image_share::IMAGE_MANAGER_IDENTIFIER)
        .unwrap();
    let mut first = Client::connect(&state, "first").await;
    let first_id = peer_by_uuid(&state, "first").unwrap();
    let mut second = Client::connect(&state, "second").await;
    let second_id = peer_by_uuid(&state, "second").unwrap();
    let (spawn, chunk) = publish_persistent_image(&mut owner, index, owner_id, second_id).await;
    // The oldest survivor missed the targeted upload and has only an offer.
    let mut offer = spawn.clone();
    offer[0] = 9;
    assert_eq!(receive_image(&mut first, index, first_id, 9).await, offer);
    assert_eq!(receive_image(&mut second, index, owner_id, 1).await, spawn);
    assert_eq!(receive_image(&mut second, index, owner_id, 2).await, chunk);
    owner.disconnect().await;
    let mut handover = vec![11];
    handover.extend(owner_id.to_le_bytes());
    handover.extend(first_id.to_le_bytes());
    assert_eq!(
        receive_image(&mut first, index, first_id, 11).await,
        handover
    );
    assert_eq!(
        receive_image(&mut second, index, second_id, 11).await,
        handover
    );
    let mut held = vec![8];
    held.extend([3; 16]);
    held.push(1);
    assert_eq!(receive_image(&mut first, index, first_id, 8).await, held);
    assert_eq!(receive_image(&mut first, index, first_id, 9).await, offer);
    assert_eq!(receive_image(&mut second, index, second_id, 9).await, offer);
    let mut request = vec![10];
    request.extend([3; 16]);
    first
        .send(
            channels::DIRECT_SCENE_SERVER,
            &scene(index, &[first_id], &request),
            true,
        )
        .await;
    assert_eq!(receive_image(&mut first, index, first_id, 1).await, spawn);
    assert_eq!(receive_image(&mut first, index, first_id, 2).await, chunk);
    // The loopback clients ACK only while reading. Drive both receivers through
    // the leave barrier before asking a new peer to wait for its initial history.
    tokio::join!(
        receive_leave_for(&mut first, owner_id),
        receive_leave_for(&mut second, owner_id),
    );
    wait_for_peer_id_recycle(&state, owner_id).await;
    // The late joiner gets the same opaque source bytes under the successor's ID.
    let mut late = Client::connect(&state, "late").await;
    let late_id = peer_by_uuid(&state, "late").unwrap();
    assert_eq!(receive_image(&mut late, index, late_id, 9).await, offer);
    late.send(
        channels::DIRECT_SCENE_SERVER,
        &scene(index, &[late_id], &request),
        true,
    )
    .await;
    assert_eq!(receive_image(&mut late, index, first_id, 1).await, spawn);
    assert_eq!(receive_image(&mut late, index, first_id, 2).await, chunk);
    first.disconnect().await;
    let mut remove = vec![11];
    remove.extend(first_id.to_le_bytes());
    remove.extend(u16::MAX.to_le_bytes());
    assert_eq!(receive_image(&mut late, index, late_id, 11).await, remove);
    assert_eq!(state.image_cache_stats(), (0, 0, 0));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn moderation_removes_images_even_when_server_persistence_is_enabled() {
    for mode in [
        AdminRequestMode::Kick,
        AdminRequestMode::Ban,
        AdminRequestMode::IpAndBan,
    ] {
        let (state, shutdown, _) = test_server(false).await;
        state.config.write().keep_shared_media_on_leave = true;
        state.permissions.add_user_to_group("staff", "moderator");
        let mut staff = Client::connect(&state, "staff").await;
        let mut owner = Client::connect(&state, "leaver").await;
        let staff_id = peer_by_uuid(&state, "staff").unwrap();
        let leaver = peer_by_uuid(&state, "leaver").unwrap();
        let index = state
            .net_ids
            .find(image_share::IMAGE_MANAGER_IDENTIFIER)
            .unwrap();
        let (spawn, chunk) = image_parts(leaver, 4);
        for payload in [&spawn, &chunk] {
            owner
                .send(
                    channels::DIRECT_SCENE_SERVER,
                    &scene(index, &[], payload),
                    true,
                )
                .await;
        }
        receive_image(&mut owner, index, leaver, 8).await;
        staff
            .admin(mode, |writer| {
                writer.put_string("leaver").unwrap();
                writer.put_string("test removal").unwrap();
            })
            .await;
        let mut remove = vec![11];
        remove.extend(leaver.to_le_bytes());
        remove.extend(u16::MAX.to_le_bytes());
        assert_eq!(receive_image(&mut staff, index, staff_id, 11).await, remove);
        assert_eq!(state.image_cache_stats(), (0, 0, 0));
        state.shutdown().await.unwrap();
        let _ = shutdown.send(());
    }
}

async fn fill_handover_queue(state: &ServerState, blocked: &PeerSession) {
    let channel = channels::DIRECT_SCENE_SERVER;
    let enqueue = || {
        state
            .transport
            .queue_reliable_ordered_session(blocked, channel, &[0; 9])
    };
    // Wait for the dispatcher to fill the silent client's send window first.
    // Otherwise its next pass could free slots in an apparently full backlog.
    for _ in 0..basis_transport::DEFAULT_WINDOW_SIZE {
        assert!(enqueue());
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while !state
            .transport
            .unacknowledged_through(blocked, u64::MAX)
            .contains(&(
                channel,
                DeliveryMethod::ReliableOrdered,
                basis_transport::DEFAULT_WINDOW_SIZE,
            ))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut admitted = 0;
    while enqueue() {
        admitted += 1;
        assert!(admitted < 16384, "the reliable queue must be bounded");
    }
    assert!(admitted > 0);
}

#[tokio::test]
async fn full_handover_queue_retires_only_the_blocked_session_before_leave() {
    for blocked_first in [true, false] {
        let (state, shutdown, _) = test_server(false).await;
        assert!(!state.config.read().keep_shared_media_on_leave);
        let mut owner = Client::connect(&state, "publisher").await;
        let owner_id = peer_by_uuid(&state, "publisher").unwrap();
        let (mut live, _blocked_client) = if blocked_first {
            let blocked = Client::connect(&state, "blocked").await;
            (Client::connect(&state, "live").await, blocked)
        } else {
            let live = Client::connect(&state, "live").await;
            (live, Client::connect(&state, "blocked").await)
        };
        let mut observer = Client::connect(&state, "observer").await;
        let (_, blocked) = session_for_uuid(&state, "blocked");
        let (live_id, active) = session_for_uuid(&state, "live");
        let observer_id = peer_by_uuid(&state, "observer").unwrap();
        let index = state
            .net_ids
            .find(image_share::IMAGE_MANAGER_IDENTIFIER)
            .unwrap();
        let (spawn, chunk) = publish_persistent_image(&mut owner, index, owner_id, owner_id).await;
        let offer = receive_image(&mut live, index, live_id, 9).await;
        receive_image(&mut observer, index, observer_id, 9).await;
        fill_handover_queue(&state, &blocked).await;

        // Begin the departure first, then join while the queue is still full.
        let deadline = Instant::now() + Duration::from_millis(200);
        let ((), mut late) = tokio::join!(biased;
            image_share::on_departure(&state, owner_id, deadline),
            Client::connect(&state, "late"),
        );
        wait_for_disconnect_cleanups(&state).await;
        assert!(!state.transport.is_current_session(&blocked));
        assert!(state.transport.is_current_session(&active));
        let mut notice = vec![11];
        notice.extend(owner_id.to_le_bytes());
        notice.extend(live_id.to_le_bytes());
        assert_eq!(receive_image(&mut live, index, live_id, 11).await, notice);
        assert_eq!(
            receive_image(&mut observer, index, observer_id, 11).await,
            notice
        );
        assert_eq!(receive_image(&mut live, index, live_id, 9).await, offer);
        let late_id = peer_by_uuid(&state, "late").unwrap();
        assert_eq!(receive_image(&mut late, index, late_id, 9).await, offer);
        let mut request = vec![10];
        request.extend_from_slice(&spawn[1..17]);
        live.send(
            channels::DIRECT_SCENE_SERVER,
            &scene(index, &[live_id], &request),
            true,
        )
        .await;
        assert_eq!(receive_image(&mut live, index, live_id, 1).await, spawn);
        assert_eq!(receive_image(&mut live, index, live_id, 2).await, chunk);
        state.shutdown().await.unwrap();
        let _ = shutdown.send(());
    }
}
