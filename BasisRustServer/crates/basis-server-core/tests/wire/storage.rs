use crate::test_support::{client_did, loopback_config, test_server, Client};
use basis_protocol::{
    channels,
    io::{NetReader, NetWriter},
    storage::{self, StorageReply, StorageStatus},
};
use basis_server_core::{ServerConfig, ServerState, StorageAdminAction, StorageAdminReply};
use basis_server_storage::backend::{PlayerStorageBackend, StorageBackendRegistry};
use ed25519_dalek::SigningKey;
use parking_lot::Mutex;
use std::sync::Arc;

async fn storage_set(client: &mut Client, id: u16) -> StorageStatus {
    let mut request = NetWriter::new();
    request.put_u8(storage::StorageOp::Set as u8);
    request.put_u16(id);
    request.put_bytes_with_length(b"wire-test").unwrap();
    request.put_bytes_with_length(b"proof").unwrap();
    request.put_bytes_with_length(b"value").unwrap();
    client
        .send(channels::STORAGE, request.as_slice(), true)
        .await;
    let payload = client
        .receive(|channel, _| channel == channels::STORAGE)
        .await;
    let mut reply = NetReader::new(&payload);
    assert_eq!(reply.get_u8().unwrap(), storage::StorageOp::Set as u8);
    assert_eq!(reply.get_u16().unwrap(), id);
    match reply.get_u8().unwrap() {
        0 => StorageStatus::Ok,
        1 => StorageStatus::NotFound,
        2 => StorageStatus::Denied,
        status => panic!("unexpected storage status {status}"),
    }
}

#[tokio::test]
async fn custom_storage_startup_dispatches_only_authorized_requests() {
    use basis_server_storage::backend::StorageFuture;

    struct RecordedRequest {
        owner: String,
        request: storage::StorageRequest,
        per_player: usize,
        total: usize,
    }

    #[derive(Default)]
    struct RecordingBackend {
        calls: Mutex<Vec<RecordedRequest>>,
    }

    impl PlayerStorageBackend for RecordingBackend {
        fn execute<'a>(
            &'a self,
            owner: &'a str,
            request: storage::StorageRequest,
            per_player: usize,
            total: usize,
        ) -> StorageFuture<'a> {
            Box::pin(async move {
                let reply = StorageReply {
                    op: request.op,
                    id: request.id,
                    status: StorageStatus::Ok,
                    used: 0,
                    limit: per_player as i32,
                    value: Vec::new(),
                    keys: Vec::new(),
                };
                self.calls.lock().push(RecordedRequest {
                    owner: owner.into(),
                    request,
                    per_player,
                    total,
                });
                reply
            })
        }
    }

    let backend = Arc::new(RecordingBackend::default());
    let mut registry = StorageBackendRegistry::new();
    let factory_backend = backend.clone();
    registry
        .register("recording", move |_| {
            let backend = factory_backend.clone();
            async move { Ok(backend as Arc<dyn PlayerStorageBackend>) }
        })
        .unwrap();
    let config = ServerConfig {
        use_auth_identity: false,
        storage_enabled: true,
        storage_backend: "recording".into(),
        storage_max_bytes_per_player: 2048,
        storage_max_total_megabytes: 3,
        ..loopback_config()
    };
    let dir = std::env::temp_dir().join(format!("basis-custom-storage-{}", uuid::Uuid::new_v4()));
    let (state, shutdown) = ServerState::start_with_storage_registry(config, &dir, registry)
        .await
        .unwrap();
    assert!(state.player_storage.is_some());

    let claimed_key = SigningKey::from_bytes(&[121; 32]);
    let mut claimed = Client::connect(&state, &client_did(&claimed_key)).await;
    assert_eq!(storage_set(&mut claimed, 1).await, StorageStatus::Denied);
    assert!(backend.calls.lock().is_empty());

    state.config.write().use_auth_identity = true;
    state.refresh_runtime_config_live().await;
    assert_eq!(storage_set(&mut claimed, 2).await, StorageStatus::Denied);
    assert!(backend.calls.lock().is_empty());

    let verified_key = SigningKey::from_bytes(&[122; 32]);
    let verified_did = client_did(&verified_key);
    let mut verified = Client::connect_pending(&state, &verified_did).await;
    verified.answer_identity(&verified_key).await;
    verified
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert_eq!(storage_set(&mut verified, 3).await, StorageStatus::Ok);
    {
        let calls = backend.calls.lock();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(call.owner, verified_did);
        assert_eq!(call.request.op, storage::StorageOp::Set);
        assert_eq!(call.request.id, 3);
        assert_eq!(call.request.scope, "wire-test");
        assert_eq!(call.request.key, "proof");
        assert_eq!(call.request.value, b"value");
        assert_eq!(call.per_player, 2048);
        assert_eq!(call.total, 3 * 1024 * 1024);
    }

    state
        .permissions
        .add_user_node(&verified_did, "-basis.storage.use");
    assert_eq!(storage_set(&mut verified, 4).await, StorageStatus::Denied);
    assert_eq!(backend.calls.lock().len(), 1);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn storage_authorization_is_bound_to_identity_proof_at_admission() {
    let (state, shutdown, _) = test_server(false).await;
    let claimed_key = SigningKey::from_bytes(&[119; 32]);
    let claimed_did = client_did(&claimed_key);
    let mut claimed = Client::connect(&state, &claimed_did).await;

    assert_eq!(storage_set(&mut claimed, 1).await, StorageStatus::Denied);
    state
        .config
        .write()
        .set_field("UseAuthIdentity", "true")
        .unwrap();
    state.refresh_runtime_config_live().await;
    assert_eq!(storage_set(&mut claimed, 2).await, StorageStatus::Denied);

    let verified_key = SigningKey::from_bytes(&[120; 32]);
    let verified_did = client_did(&verified_key);
    let mut verified = Client::connect_pending(&state, &verified_did).await;
    verified.answer_identity(&verified_key).await;
    verified
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert_eq!(storage_set(&mut verified, 3).await, StorageStatus::Ok);

    // Recoverable headers get a correlated error rather than timing out. The
    // same malformed body must not bypass proof checks on the unverified peer.
    for (client, expected) in [
        (&mut claimed, StorageStatus::Denied),
        (&mut verified, StorageStatus::Invalid),
    ] {
        let mut valid_body = NetWriter::new();
        valid_body.put_bytes_with_length(b"wire-test").unwrap();
        valid_body.put_bytes_with_length(b"proof").unwrap();
        valid_body.put_bytes_with_length(b"value").unwrap();
        let mut trailing = valid_body.into_vec();
        trailing.push(0);
        for (index, body) in [vec![], vec![0, 0], trailing].into_iter().enumerate() {
            let id = 20 + index as u16;
            let mut request = vec![storage::StorageOp::Set as u8];
            request.extend(id.to_le_bytes());
            request.extend(body);
            client.send(channels::STORAGE, &request, true).await;
            let payload = client
                .receive(|channel, _| channel == channels::STORAGE)
                .await;
            let mut reader = NetReader::new(&payload);
            assert_eq!(reader.get_u8().unwrap(), storage::StorageOp::Set as u8);
            assert_eq!(reader.get_u16().unwrap(), id);
            assert_eq!(reader.get_u8().unwrap(), expected as u8);
        }
    }
    let StorageAdminReply::Inspection { record, .. } = state
        .storage_admin(StorageAdminAction::Inspect(verified_did))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(record.scopes.len(), 1);
    assert_eq!(record.scopes["wire-test"]["proof"], 5);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
