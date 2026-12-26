//! Regression coverage for the channels and recipient rules used by Basis Unity.
use super::super::tests::test_server;
use super::*;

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
    let mut messages = ServerMessageRegistry::default();
    let (tx, mut rx) = mpsc::unbounded_channel();
    messages.on_server_bound(move |session, delivery, body| {
        tx.send((session.peer_id(), delivery, body.to_vec()))
            .unwrap();
    });
    let (state, shutdown) = with_handlers(messages).await;
    let mut sender = Client::connect(&state, "server-bound-sender").await;
    let mut other = Client::connect(&state, "other").await;
    let id = peer_by_uuid(&state, "server-bound-sender").unwrap();
    sender
        .send(channels::SERVER_BOUND, b"for the server", true)
        .await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap(),
        Some((
            id,
            DeliveryMethod::ReliableOrdered,
            b"for the server".to_vec()
        ))
    );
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
                .message_subscriptions
                .get(&peer)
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
        .find(image_cache::IMAGE_MANAGER_IDENTIFIER)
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
