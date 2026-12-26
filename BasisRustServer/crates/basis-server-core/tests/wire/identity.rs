use crate::test_support::{client_did, test_server, Client};
use basis_protocol::channels;
use basis_server_core::BasisUserRestrictionMode;
use ed25519_dalek::{Signer, SigningKey};
use std::time::Duration;

#[tokio::test]
async fn identity_admission_rejects_spoofed_rejoin_and_editor_claims_and_replay() {
    let (state, shutdown, _) = test_server(false).await;
    let captured_key = SigningKey::from_bytes(&[31; 32]);
    let captured_did = client_did(&captured_key);
    let editor_key = SigningKey::from_bytes(&[47; 32]);
    let editor_did = client_did(&editor_key);
    let attacker_key = SigningKey::from_bytes(&[63; 32]);
    let online = |did: &str| {
        state
            .authenticated_peers
            .iter()
            .any(|peer| peer.metadata.player_uuid == did)
    };

    // Enter rejoin-only mode with a genuinely authenticated player. The live
    // configuration change captures that population before the client leaves.
    state.config.write().use_auth_identity = true;
    let mut original = Client::connect_pending(&state, &captured_did).await;
    original.answer_identity(&captured_key).await;
    original
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    state.config.write().basis_user_restriction_mode = BasisUserRestrictionMode::RejoinOnly;
    state.refresh_runtime_config();
    original.disconnect().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.player_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the captured player must leave before rejoining");

    // A valid proof alone must not admit a player outside that population.
    let mut outsider = Client::connect_pending(&state, &client_did(&attacker_key)).await;
    outsider.answer_identity(&attacker_key).await;
    outsider.receive_disconnect().await;
    assert_eq!(state.player_count(), 0);

    state.permissions.add_user_node(
        &editor_did,
        basis_protocol::permissions::nodes::CONFIGURATION_EDITOR,
    );

    let mut spoof = Client::connect_pending(&state, &captured_did).await;
    let first_challenge = spoof.receive_identity_challenge().await;
    let replayable_signature = captured_key.sign(&first_challenge).to_bytes().to_vec();
    spoof
        .send_identity_response(attacker_key.sign(&first_challenge).to_bytes().to_vec())
        .await;
    spoof.receive_disconnect().await;

    let mut replay = Client::connect_pending(&state, &captured_did).await;
    let second_challenge = replay.receive_identity_challenge().await;
    assert_ne!(first_challenge, second_challenge);
    replay.send_identity_response(replayable_signature).await;
    replay.receive_disconnect().await;

    let mut legitimate = Client::connect_pending(&state, &captured_did).await;
    legitimate.answer_identity(&captured_key).await;
    legitimate
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(online(&captured_did));

    let mut editor_spoof = Client::connect_pending(&state, &editor_did).await;
    let editor_challenge = editor_spoof.receive_identity_challenge().await;
    editor_spoof
        .send_identity_response(attacker_key.sign(&editor_challenge).to_bytes().to_vec())
        .await;
    editor_spoof.receive_disconnect().await;
    assert!(!online(&editor_did));

    let mut malformed = Client::connect_pending(&state, &editor_did).await;
    malformed.receive_identity_challenge().await;
    malformed.send(channels::AUTH_IDENTITY, &[0xff], true).await;
    malformed.receive_disconnect().await;
    assert!(!online(&editor_did));

    state.config.write().use_auth_identity = false;
    let mut unauthenticated_editor = Client::connect_pending(&state, &editor_did).await;
    unauthenticated_editor.receive_disconnect().await;
    assert!(!online(&editor_did));

    {
        let mut config = state.config.write();
        config.use_auth_identity = true;
        config.auth_validation_time_out_miliseconds = 50;
    }
    let mut silent = Client::connect_pending(&state, &captured_did).await;
    silent.receive_disconnect().await;
    assert_eq!(
        state
            .authenticated_peers
            .iter()
            .filter(|peer| peer.metadata.player_uuid == captured_did)
            .count(),
        1
    );

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
