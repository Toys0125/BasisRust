use super::*;
use basis_protocol::{
    content_keys as keys,
    messages::BasisMessageSupply,
    version::{OLDEST_CLIENT_VERSION, SERVER_VERSION},
};

async fn connect_version(state: &ServerState, uuid: &str, version: u16) -> Client {
    let mut client = Client::connect_pending_with_contract(state, uuid, &[], version, None).await;
    client
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    client
}

async fn subscribe(client: &mut Client, ids: Vec<u16>) {
    let mut writer = NetWriter::new();
    writer.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids }
        .serialize(&mut writer)
        .unwrap();
    client
        .send(channels::REGISTRY_CONTROL, writer.as_slice(), true)
        .await;
}

async fn send_key(client: &mut Client, message: keys::ClientMessage) {
    let mut packet = keys::MESSAGE_ID.to_le_bytes().to_vec();
    packet.extend(message.encode().unwrap());
    client.send(channels::PLUGIN_RELIABLE, &packet, true).await;
}

async fn receive_key(client: &mut Client, op: u8) -> keys::ServerMessage {
    let packet = client
        .receive(|channel, packet| {
            channel == channels::PLUGIN_RELIABLE
                && packet.starts_with(&keys::MESSAGE_ID.to_le_bytes())
                && packet.get(2) == Some(&op)
        })
        .await;
    keys::ServerMessage::decode(&packet[2..]).unwrap()
}

#[tokio::test]
async fn v58_and_v59_join_and_receive_version_correct_manifest_and_locks() {
    let (state, shutdown, _) = super::super::tests::test_server(false).await;
    for (version, uuid) in [
        (OLDEST_CLIENT_VERSION, "compat58"),
        (SERVER_VERSION, "compat59"),
    ] {
        let mut client = connect_version(&state, uuid, version).await;
        let peer = peer_by_uuid(&state, uuid).unwrap();
        assert_eq!(
            state
                .authenticated_peers
                .get(&peer)
                .unwrap()
                .protocol_version,
            version
        );
        let manifest = client
            .receive(|c, p| {
                c == channels::REGISTRY_CONTROL && p.first() == Some(&channels::REGISTRY_SUB_SUPPLY)
            })
            .await;
        let supply = BasisMessageSupply::deserialize(&mut NetReader::new(&manifest[1..])).unwrap();
        let names: HashSet<_> = supply.descriptors.iter().map(|d| d.name.as_str()).collect();
        assert!(names.contains(keys::MESSAGE_NAME));
        assert!(names.contains(crate::predownload::NAME));
        assert_eq!(
            names.contains(basis_protocol::avatar_host::MESSAGE_NAME),
            cfg!(feature = "avatar-hosting")
        );
        let lock = client
            .receive(|c, p| {
                c == channels::ADMIN
                    && p.first() == Some(&(AdminRequestMode::GlobalGetLockState as u8))
            })
            .await;
        assert_eq!(lock.len(), if version == 58 { 30 } else { 31 });
    }
    let mut old = Client::connect_pending_with_contract(&state, "old57", &[], 57, None).await;
    old.receive_disconnect().await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn v59_server_held_keys_are_encrypted_and_bound_to_request() {
    use chacha20poly1305::aead::{Aead, Payload};
    let (state, shutdown, _) = super::super::tests::test_server(false).await;
    let mut requester = connect_version(&state, "key-requester", SERVER_VERSION).await;
    let peer = peer_by_uuid(&state, "key-requester").unwrap();
    subscribe(&mut requester, vec![keys::MESSAGE_ID]).await;
    // Wait until the registry subscription has actually been processed.
    for _ in 0..100 {
        if state
            .message_subscriptions
            .get(&peer)
            .is_some_and(|ids| ids.contains(&keys::MESSAGE_ID))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(state
        .message_subscriptions
        .get(&peer)
        .unwrap()
        .contains(&keys::MESSAGE_ID));
    let content_id = keys::content_id("https://example.invalid/avatar.bee", "");
    let mut grant = vec![1, 0];
    grant.extend([42; keys::GRANT_ENTRY_BYTES]);
    let commit = keys::commit(&grant);
    assert!(state.content_keys.lock().hold(content_id, grant.clone()));
    let secret = StaticSecret::from([0x23; 32]);
    let public = PublicKey::from(&secret).to_bytes();
    send_key(
        &mut requester,
        keys::ClientMessage::Request {
            request_id: 1234,
            origin: keys::SERVER_ORIGIN,
            content_id,
            requester_public: public,
        },
    )
    .await;
    let keys::ServerMessage::Grant {
        holder,
        request_id,
        commit: echoed,
        holder_public,
        nonce,
        sealed,
    } = receive_key(&mut requester, 4).await
    else {
        panic!("expected key grant")
    };
    assert_eq!(holder, keys::SERVER_ORIGIN);
    assert_eq!(request_id, 1234);
    assert_eq!(echoed, commit);
    let shared = secret.diffie_hellman(&PublicKey::from(holder_public));
    let salt = [public.as_slice(), holder_public.as_slice()].concat();
    let mut session_key = [0; 32];
    hkdf::Hkdf::<sha2::Sha256>::new(Some(&salt), shared.as_bytes())
        .expand(b"basis-content-keys-v1", &mut session_key)
        .unwrap();
    let cipher = ChaCha20Poly1305::new((&session_key).into());
    let aad = [
        request_id.to_le_bytes().as_slice(),
        commit.as_slice(),
        public.as_slice(),
        holder_public.as_slice(),
    ]
    .concat();
    assert_eq!(
        cipher
            .decrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: &sealed,
                    aad: &aad
                }
            )
            .unwrap(),
        grant
    );
    let mut wrong_aad = aad;
    wrong_aad[0] ^= 1;
    assert!(cipher
        .decrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: &sealed,
                aad: &wrong_aad
            }
        )
        .is_err());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[cfg(feature = "avatar-hosting")]
#[tokio::test]
async fn v59_share_requests_to_v58_are_declined() {
    let (state, shutdown, _) = super::super::tests::test_server(false).await;
    let _owner = connect_version(&state, "legacy-avatar-owner", 58).await;
    let owner = peer_by_uuid(&state, "legacy-avatar-owner").unwrap();
    let mut requester = connect_version(&state, "modern-avatar-requester", 59).await;
    let peer = peer_by_uuid(&state, "modern-avatar-requester").unwrap();
    subscribe(
        &mut requester,
        vec![basis_protocol::avatar_host::MESSAGE_ID],
    )
    .await;
    for _ in 0..100 {
        if state
            .message_subscriptions
            .get(&peer)
            .is_some_and(|ids| ids.contains(&basis_protocol::avatar_host::MESSAGE_ID))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut packet = NetWriter::new();
    packet.put_u16(basis_protocol::avatar_host::MESSAGE_ID);
    packet.put_u8(5);
    packet.put_u16(owner);
    packet
        .put_string("https://example.invalid/avatar.bee")
        .unwrap();
    requester
        .send(channels::PLUGIN_RELIABLE, packet.as_slice(), true)
        .await;
    let answer = requester
        .receive(|c, p| c == channels::PLUGIN_RELIABLE && p.get(2) == Some(&15))
        .await;
    let mut r = NetReader::new(&answer[3..]);
    assert_eq!(r.get_u16().unwrap(), owner);
    assert_eq!(
        r.get_string().unwrap(),
        "https://example.invalid/avatar.bee"
    );
    assert!(!r.get_bool().unwrap());
    assert_eq!(r.remaining(), 0);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
