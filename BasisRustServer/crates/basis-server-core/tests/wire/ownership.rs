use crate::test_support::{session_for_uuid, test_server, Client};
use basis_protocol::{
    channels::{
        CHANGE_CURRENT_OWNER_REQUEST, GET_CURRENT_OWNER_REQUEST, REMOVE_CURRENT_OWNER_REQUEST,
    },
    io::{NetReader, NetWriter},
    messages::{BasisDeserialize, BasisSerialize, OwnershipTransferMessage},
};

async fn send(client: &mut Client, channel: u8, message: &OwnershipTransferMessage) {
    let mut writer = NetWriter::new();
    message.serialize(&mut writer).unwrap();
    client.send(channel, writer.as_slice(), true).await;
}

async fn receive(client: &mut Client, channel: u8) -> OwnershipTransferMessage {
    let payload = client.receive(|received, _| received == channel).await;
    OwnershipTransferMessage::deserialize(&mut NetReader::new(&payload)).unwrap()
}

#[tokio::test]
async fn ownership_get_and_remove_use_authenticated_peer_identity() {
    let (state, shutdown, _) = test_server(false).await;
    let mut owner = Client::connect(&state, "ownership-owner").await;
    let mut attacker = Client::connect(&state, "ownership-attacker").await;
    let (owner_peer, _) = session_for_uuid(&state, "ownership-owner");
    let (attacker_peer, _) = session_for_uuid(&state, "ownership-attacker");

    let owned = OwnershipTransferMessage {
        player_id: owner_peer,
        ownership_id: "peer-owned-object".into(),
    };
    send(&mut owner, CHANGE_CURRENT_OWNER_REQUEST, &owned).await;
    assert_eq!(
        receive(&mut owner, CHANGE_CURRENT_OWNER_REQUEST).await,
        owned
    );

    send(&mut attacker, GET_CURRENT_OWNER_REQUEST, &owned).await;
    assert_eq!(
        receive(&mut attacker, GET_CURRENT_OWNER_REQUEST).await,
        owned,
        "spoofed GET must not replace the current owner"
    );

    let mut new_object = OwnershipTransferMessage {
        player_id: owner_peer,
        ownership_id: "new-peer-owned-object".into(),
    };
    send(&mut attacker, GET_CURRENT_OWNER_REQUEST, &new_object).await;
    new_object.player_id = attacker_peer;
    assert_eq!(
        receive(&mut attacker, GET_CURRENT_OWNER_REQUEST).await,
        new_object,
        "GET must assign an unowned object to the authenticated requester"
    );

    // The valid removal follows the spoof on the same reliable ordered lane.
    // Its broadcast proves the earlier request has been handled.
    send(&mut attacker, REMOVE_CURRENT_OWNER_REQUEST, &owned).await;
    send(&mut attacker, REMOVE_CURRENT_OWNER_REQUEST, &new_object).await;
    assert_eq!(
        receive(&mut owner, REMOVE_CURRENT_OWNER_REQUEST).await,
        new_object
    );
    assert!(state.ownership.all().contains(&owned));

    send(&mut owner, REMOVE_CURRENT_OWNER_REQUEST, &owned).await;
    assert_eq!(
        receive(&mut owner, REMOVE_CURRENT_OWNER_REQUEST).await,
        owned
    );
    assert!(state.ownership.all().is_empty());

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
