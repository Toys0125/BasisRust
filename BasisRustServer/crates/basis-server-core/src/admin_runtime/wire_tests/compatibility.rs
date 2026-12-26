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

#[tokio::test]
async fn server_bound_payloads_do_not_reach_another_peer() {
    let (state, shutdown, _) = test_server(false).await;
    let mut sender = Client::connect(&state, "server-bound-sender").await;
    let mut other = Client::connect(&state, "other").await;
    let id = peer_by_uuid(&state, "server-bound-sender").unwrap();
    let current = state
        .authenticated_peers
        .get(&id)
        .unwrap()
        .session
        .clone()
        .unwrap();
    // Run the authenticated handler to completion before checking its output.
    handle_message(
        &state,
        id,
        Some(&current),
        channels::SERVER_BOUND,
        DeliveryMethod::ReliableOrdered,
        Bytes::from_static(b"for the server"),
        true,
        false,
        false,
    )
    .await
    .unwrap();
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
