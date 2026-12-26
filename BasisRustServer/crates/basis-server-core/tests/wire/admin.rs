use crate::test_support::{admin_mode, session_for_uuid, test_server, Client};
use basis_protocol::{
    channels,
    io::{NetReader, NetWriter},
    messages::{
        AdminRequest, AdminRequestMode, BasisDeserialize, BasisSerialize, ClientMetaDataMessage,
    },
};
use std::time::Duration;

impl Client {
    async fn admin(&mut self, mode: AdminRequestMode, payload: impl FnOnce(&mut NetWriter)) {
        let mut writer = NetWriter::new();
        AdminRequest { mode }.serialize(&mut writer).unwrap();
        payload(&mut writer);
        self.send(channels::ADMIN, writer.as_slice(), true).await;
    }
}

#[tokio::test]
async fn uuid_aliases_cannot_bypass_online_or_offline_moderation_protection() {
    let (state, shutdown, _) = test_server(false).await;
    let mut staff = Client::connect(&state, "alias-test-moderator").await;
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let _target = Client::connect(&state, uuid).await;
    let (target, session) = session_for_uuid(&state, uuid);
    state
        .permissions
        .add_user_to_group("alias-test-moderator", "moderator");
    state
        .permissions
        .add_user_node(uuid, basis_server_permissions::nodes::PROTECTION);
    for alias in [
        "550E8400-E29B-41D4-A716-446655440000",
        "550E8400E29B41D4A716446655440000",
    ] {
        for mode in [
            AdminRequestMode::Kick,
            AdminRequestMode::Ban,
            AdminRequestMode::IpAndBan,
            AdminRequestMode::SetVoiceMute,
            AdminRequestMode::SetTextMute,
        ] {
            staff
                .admin(mode, |writer| {
                    writer.put_string(alias).unwrap();
                    if matches!(
                        mode,
                        AdminRequestMode::SetVoiceMute | AdminRequestMode::SetTextMute
                    ) {
                        writer.put_bool(true);
                    } else {
                        writer.put_string("alias protection regression").unwrap();
                    }
                })
                .await;
            let reply = staff
                .receive(|channel, payload| {
                    channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::Message)
                })
                .await;
            let mut reader = NetReader::new(&reply[1..]);
            assert_eq!(
                reader.get_string().unwrap(),
                "Target is protected",
                "{mode:?}: {alias}"
            );
            assert!(state.authenticated_peers.contains_key(&target));
            assert!(state.transport.is_current_session(&session));
            assert!(!state.moderation.is_uuid_banned(uuid));
            assert_eq!(state.moderation.mute_state(uuid), (false, false));
        }
    }
    // Offline permissions may themselves use a legacy compact spelling.
    let offline = "a50e8400-e29b-41d4-a716-446655440000";
    state.permissions.add_user_node(
        "A50E8400E29B41D4A716446655440000",
        basis_server_permissions::nodes::PROTECTION,
    );
    for mode in [
        AdminRequestMode::SetVoiceMute,
        AdminRequestMode::SetTextMute,
    ] {
        staff
            .admin(mode, |writer| {
                writer.put_string(offline).unwrap();
                writer.put_bool(true);
            })
            .await;
        let reply = staff
            .receive(|channel, payload| {
                channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::Message)
            })
            .await;
        assert_eq!(
            NetReader::new(&reply[1..]).get_string().unwrap(),
            "Target is protected"
        );
        assert_eq!(state.moderation.mute_state(offline), (false, false));
    }
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn client_packets_verify_snapshot_gate_queries_mutes_and_live_permission_updates() {
    let (state, shutdown, _) = test_server(false).await;
    state.permissions.add_user_to_group("staff", "moderator");
    let mut ordinary = Client::connect(&state, "ordinary").await;
    let mut staff = Client::connect(&state, "staff").await;
    let ordinary_id = session_for_uuid(&state, "ordinary").0;
    ordinary
        .admin(AdminRequestMode::GetPermissions, |_| {})
        .await;
    let denial = ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::Message))
        .await;
    assert_eq!(
        NetReader::new(&denial[1..]).get_string().unwrap(),
        "No permission: basis.permissions.view"
    );
    staff.admin(AdminRequestMode::GetPermissions, |_| {}).await;
    let snapshot = staff
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::GetPermissions))
        .await;
    assert_eq!(NetReader::new(&snapshot[1..]).get_i32().unwrap(), 3);
    staff
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(session_for_uuid(&state, "staff").0);
            w.put_u8(1);
            w.put_string("MODERATOR").unwrap();
        })
        .await;
    let query = staff
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&query[1..]);
    reader.get_u16().unwrap();
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "MODERATOR");
    assert!(reader.get_bool().unwrap() && reader.get_bool().unwrap());
    staff
        .admin(AdminRequestMode::SetVoiceMute, |w| {
            w.put_string("ordinary").unwrap();
            w.put_bool(true);
        })
        .await;
    let mute = ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::MuteStateApply))
        .await;
    assert_eq!(mute, vec![85, 1, 0]);
    staff
        .admin(AdminRequestMode::EnableAnnounceMode, |w| {
            w.put_u16(ordinary_id)
        })
        .await;
    ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::EnableAnnounceMode))
        .await;
    ordinary
        .send(channels::SHOUT_VOICE, &[0xaa, 0xbb], false)
        .await;
    assert!(tokio::time::timeout(
        Duration::from_millis(150),
        staff.receive_inner(|c, _| c == channels::SHOUT_VOICE)
    )
    .await
    .is_err());
    staff
        .admin(AdminRequestMode::SetVoiceMute, |w| {
            w.put_string("ordinary").unwrap();
            w.put_bool(false);
        })
        .await;
    ordinary
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::MuteStateApply))
        .await;
    ordinary
        .send(channels::SHOUT_VOICE, &[0xaa, 0xbb], false)
        .await;
    let audio = staff.receive(|c, _| c == channels::SHOUT_VOICE).await;
    assert_eq!(
        audio,
        [ordinary_id.to_le_bytes().as_slice(), &[0xaa, 0xbb]].concat()
    );
    state.permissions.add_user_to_group("ordinary", "moderator");
    let metadata = ordinary.receive(|c, _| c == channels::META_DATA).await;
    let mut reader = NetReader::new(&metadata);
    ClientMetaDataMessage::deserialize(&mut reader).unwrap();
    for _ in 0..5 {
        reader.get_i32().unwrap();
    }
    let bits = reader.get_bytes_with_length().unwrap();
    assert_ne!(
        bits[3] & (1 << 1),
        0,
        "live refresh should grant the permissions.view bit"
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn permission_queries_allow_self_and_require_view_for_other_users() {
    let (state, shutdown, _) = test_server(false).await;
    state.permissions.add_user_to_group("staff", "moderator");
    state
        .permissions
        .add_user_to_group("staff-query", "moderator");
    let mut ordinary = Client::connect(&state, "ordinary-query").await;
    let mut staff = Client::connect(&state, "staff-query").await;
    let ordinary_id = session_for_uuid(&state, "ordinary-query").0;
    let staff_id = session_for_uuid(&state, "staff-query").0;

    ordinary
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(staff_id);
            w.put_u8(1);
            w.put_string("moderator").unwrap();
        })
        .await;
    let denied = ordinary
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&denied[1..]);
    assert_eq!(reader.get_u16().unwrap(), staff_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "moderator");
    assert!(!reader.get_bool().unwrap());
    assert!(!reader.get_bool().unwrap());

    state
        .permissions
        .add_user_to_group("ordinary-query", "self-check");
    ordinary
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(ordinary_id);
            w.put_u8(1);
            w.put_string("self-check").unwrap();
        })
        .await;
    let self_result = ordinary
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&self_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), ordinary_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "self-check");
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    // Duplicate online UUID spellings still resolve to one authenticated identity.
    let canonical_uuid = "550E8400-E29B-41D4-A716-446655440000";
    let compact_alias = "550E8400E29B41D4A716446655440000";
    let mut canonical = Client::connect(&state, canonical_uuid).await;
    let _alias = Client::connect(&state, compact_alias).await;
    let alias_id = session_for_uuid(&state, compact_alias).0;
    state
        .permissions
        .add_user_to_group(compact_alias, "alias-self");
    canonical
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(alias_id);
            w.put_u8(1);
            w.put_string("alias-self").unwrap();
        })
        .await;
    let alias_result = canonical
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&alias_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), alias_id);
    assert_eq!(reader.get_u8().unwrap(), 1);
    assert_eq!(reader.get_string().unwrap(), "alias-self");
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    state.permissions.add_user_node(
        "ordinary-query",
        basis_server_permissions::nodes::PROTECTION,
    );
    staff
        .admin(AdminRequestMode::QueryPermission, |w| {
            w.put_u16(ordinary_id);
            w.put_u8(0);
            w.put_string(basis_server_permissions::nodes::PROTECTION)
                .unwrap();
        })
        .await;
    let admin_result = staff
        .receive(|c, p| {
            c == channels::ADMIN && admin_mode(p, AdminRequestMode::QueryPermissionResult)
        })
        .await;
    let mut reader = NetReader::new(&admin_result[1..]);
    assert_eq!(reader.get_u16().unwrap(), ordinary_id);
    assert_eq!(reader.get_u8().unwrap(), 0);
    assert_eq!(
        reader.get_string().unwrap(),
        basis_server_permissions::nodes::PROTECTION
    );
    assert!(reader.get_bool().unwrap());
    assert!(reader.get_bool().unwrap());

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
