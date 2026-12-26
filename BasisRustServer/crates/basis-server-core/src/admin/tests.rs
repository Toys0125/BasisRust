use super::identity::{peer_session_by_uuid, same_permission_identity};
use super::moderation::sanitize_display_name;
use super::permissions::QUERY_LIMIT;
use super::*;
use crate::test_support::{connected_peer, loopback_config, ready_message, test_server};
use basis_server_admin::ModerationLists;
use basis_server_permissions::PermissionManager;
use basis_server_resources::DefaultLibrary;
use std::{
    fs,
    time::{Duration, Instant},
};

#[test]
fn permission_queries_have_a_bounded_burst_and_refill() {
    let now = Instant::now();
    let mut bucket = QUERY_LIMIT.full_bucket(now);
    for _ in 0..60 {
        assert!(bucket.consume_one(QUERY_LIMIT, now));
    }
    assert!(!bucket.consume_one(QUERY_LIMIT, now));
    let later = now + Duration::from_millis(100);
    assert!(bucket.consume_one(QUERY_LIMIT, later));
    assert!(!bucket.consume_one(QUERY_LIMIT, now));
    assert!(!bucket.consume_one(QUERY_LIMIT, later));
}

#[test]
fn rename_strips_invisible_names_and_folds_whitespace() {
    assert_eq!(sanitize_display_name("\u{200b}\u{3164}\0\u{202e}"), "");
    assert_eq!(
        sanitize_display_name("  Marcus\u{00a0}VR\u{200b}  "),
        "Marcus VR"
    );
    assert_eq!(sanitize_display_name("\tA\nB"), "AB");
    assert_eq!(sanitize_display_name("A\u{e0001}"), "A\u{e0001}");
}

#[test]
fn announce_and_shout_use_distinct_ids_and_include_initiator() {
    assert_eq!(
        mode_payload(AdminRequestMode::EnableAnnounceMode, 7, 9),
        vec![16, 7, 0, 9, 0]
    );
    assert_eq!(
        mode_payload(AdminRequestMode::EnableShoutMode, 7, 9),
        vec![88, 7, 0, 9, 0]
    );
}

fn test_config(files: bool) -> ServerConfig {
    ServerConfig {
        has_file_support: files,
        use_auth_identity: false,
        ..loopback_config()
    }
}

fn add_peer(state: &ServerState, id: PeerId, uuid: &str) {
    state
        .authenticated_peers
        .insert(id, connected_peer(id, ready_message(uuid, "Original")));
}

async fn request(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    payload: impl FnOnce(&mut NetWriter),
) {
    try_request(state, peer, mode, payload).await.unwrap();
}

async fn try_request(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    payload: impl FnOnce(&mut NetWriter),
) -> Result<()> {
    let mut writer = NetWriter::new();
    AdminRequest { mode }.serialize(&mut writer)?;
    payload(&mut writer);
    handle_admin_message(state, peer, writer.into_vec().into()).await
}

#[test]
fn critical_gates_match_basisvr_contract() {
    use basis_server_permissions::nodes;
    for (mode, node) in [
        (AdminRequestMode::GetPermissions, nodes::PERMISSIONS_VIEW),
        (AdminRequestMode::SetVoiceMute, nodes::MODERATION_MUTE),
        (AdminRequestMode::SetTextMute, nodes::MODERATION_MUTE),
        (AdminRequestMode::GetMuteState, nodes::MODERATION_MUTE),
        (AdminRequestMode::RenamePlayer, nodes::MODERATION_RENAME),
        (
            AdminRequestMode::EnableAnnounceMode,
            nodes::MODERATION_ANNOUNCE,
        ),
        (
            AdminRequestMode::DisableAnnounceMode,
            nodes::MODERATION_ANNOUNCE,
        ),
        (
            AdminRequestMode::EnableShoutMode,
            nodes::MODERATION_ANNOUNCE,
        ),
        (
            AdminRequestMode::DisableShoutMode,
            nodes::MODERATION_ANNOUNCE,
        ),
        (
            AdminRequestMode::GlobalToggleGifs,
            nodes::MODERATION_GLOBAL_LOCK,
        ),
        (
            AdminRequestMode::SetGlobalLocomotionPolicy,
            nodes::MODERATION_GLOBAL_LOCK,
        ),
    ] {
        assert_eq!(policy::rule(mode).permission, Some(node), "{mode:?}");
    }
    assert_eq!(
        policy::rule(AdminRequestMode::QueryPermission).permission,
        None
    );
}

#[test]
fn complete_pinned_basisvr_catalog_defaults_and_gates_match() {
    // This fixture was extracted from BasisVR source, independently of the Rust tables.
    let contract: serde_json::Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/basisvr-admin-contract.json"
    ))
    .unwrap();
    let strings = |name: &str| {
        contract[name]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect::<HashSet<_>>()
    };
    assert_eq!(
        strings("permission_nodes"),
        basis_protocol::permissions::nodes::ALL_NODES
            .iter()
            .map(|n| n.to_string())
            .collect()
    );
    assert_eq!(
        strings("default_nodes"),
        basis_protocol::permissions::DEFAULT_GROUP_NODES
            .iter()
            .map(|n| n.to_string())
            .collect()
    );
    assert_eq!(
        strings("moderator_nodes"),
        basis_protocol::permissions::MODERATOR_GROUP_NODES
            .iter()
            .map(|n| n.to_string())
            .collect()
    );
    for (id, expected_name) in contract["admin_modes"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let mode = AdminRequestMode::from(id as u8);
        assert_eq!(
            format!("{mode:?}"),
            expected_name.as_str().unwrap(),
            "mode ID {id}"
        );
        let node = contract["required_permissions"][expected_name.as_str().unwrap()].as_str();
        assert_eq!(policy::rule(mode).permission, node, "{mode:?}");
    }
}

#[tokio::test]
async fn peer_lookup_prefers_exact_spelling_and_keeps_opaque_keys_distinct() {
    let (state, shutdown, _) = test_server(false).await;
    let canonical = "550e8400-e29b-41d4-a716-446655440000";
    let compact = "550E8400E29B41D4A716446655440000";
    add_peer(&state, 1, canonical);
    assert_eq!(peer_by_uuid(&state, compact), Some(1));
    add_peer(&state, 2, compact);
    assert_eq!(peer_by_uuid(&state, canonical), Some(1));
    assert_eq!(peer_by_uuid(&state, compact), Some(2));
    add_peer(&state, 3, "LegacyName");
    assert_eq!(peer_by_uuid(&state, "legacyname"), None);
    assert!(same_permission_identity("LegacyName", "legacyname"));
    assert!(!same_permission_identity("", ""));
    assert!(peer_session_by_uuid(&state, canonical).is_none());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn unauthorized_actions_and_protected_targets_do_not_mutate_state() {
    let (state, shutdown, dir) = test_server(false).await;
    add_peer(&state, 1, "ordinary");
    add_peer(&state, 2, "staff");
    add_peer(&state, 3, "protected");
    state.permissions.add_user_to_group("staff", "moderator");
    state
        .permissions
        .add_user_node("protected", basis_server_permissions::nodes::PROTECTION);
    request(&state, 1, AdminRequestMode::GlobalToggleGifs, |_| {}).await;
    assert!(!state.config.read().gifs_locked);
    request(&state, 1, AdminRequestMode::SetVoiceMute, |w| {
        w.put_string("staff").unwrap();
        w.put_bool(true);
    })
    .await;
    assert_eq!(state.moderation.mute_state("staff"), (false, false));
    request(&state, 1, AdminRequestMode::RenamePlayer, |w| {
        w.put_u16(2);
        w.put_string("Unauthorized").unwrap();
    })
    .await;
    assert_eq!(
        state
            .authenticated_peers
            .get(&2)
            .unwrap()
            .metadata
            .player_display_name,
        "Original"
    );
    for mode in [AdminRequestMode::Ban, AdminRequestMode::IpAndBan] {
        request(&state, 2, mode, |w| {
            w.put_string("protected").unwrap();
            w.put_string("reason").unwrap();
        })
        .await;
        assert!(!state.moderation.is_uuid_banned("protected"));
    }
    request(&state, 2, AdminRequestMode::Ban, |w| {
        w.put_string("absent").unwrap();
        w.put_string("reason").unwrap();
    })
    .await;
    assert!(!state.moderation.is_uuid_banned("absent"));
    request(&state, 2, AdminRequestMode::Ban, |w| {
        w.put_string("ordinary").unwrap();
        w.put_string("").unwrap();
    })
    .await;
    assert!(!state.moderation.is_uuid_banned("ordinary"));
    request(&state, 2, AdminRequestMode::SetTextMute, |w| {
        w.put_string("protected").unwrap();
        w.put_bool(true);
    })
    .await;
    assert_eq!(state.moderation.mute_state("protected"), (false, false));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    assert!(
        !dir.exists(),
        "disk-disabled startup/actions/shutdown must not create files"
    );
}

#[tokio::test]
async fn mutes_rename_and_self_release_follow_runtime_permissions() {
    let (state, shutdown, _) = test_server(false).await;
    add_peer(&state, 1, "staff");
    add_peer(&state, 2, "target");
    state.permissions.add_user_to_group("staff", "moderator");
    request(&state, 1, AdminRequestMode::SetVoiceMute, |w| {
        w.put_string("target").unwrap();
        w.put_bool(true);
    })
    .await;
    request(&state, 1, AdminRequestMode::SetTextMute, |w| {
        w.put_string("target").unwrap();
        w.put_bool(true);
    })
    .await;
    assert!(is_voice_muted(&state, 2) && is_text_muted(&state, 2));
    request(&state, 1, AdminRequestMode::SetVoiceMute, |w| {
        w.put_string("target").unwrap();
        w.put_bool(false);
    })
    .await;
    assert!(!is_voice_muted(&state, 2) && is_text_muted(&state, 2));
    request(&state, 1, AdminRequestMode::RenamePlayer, |w| {
        w.put_u16(2);
        w.put_string("  Updated\u{200b}  ").unwrap();
    })
    .await;
    let target = state.authenticated_peers.get(&2).unwrap().clone();
    assert_eq!(target.metadata.player_display_name, "Updated");
    assert_eq!(
        target.ready.player_meta_data_message.player_display_name,
        "Updated"
    );
    request(&state, 1, AdminRequestMode::EnableAnnounceMode, |w| {
        w.put_u16(2)
    })
    .await;
    request(&state, 1, AdminRequestMode::EnableShoutMode, |w| {
        w.put_u16(2)
    })
    .await;
    assert!(state.admin_runtime.is_announcing(2));
    assert!(state.admin_runtime.shouting.read().contains(&2));
    request(&state, 2, AdminRequestMode::DisableAnnounceMode, |w| {
        w.put_u16(2)
    })
    .await;
    request(&state, 2, AdminRequestMode::DisableShoutMode, |w| {
        w.put_u16(2)
    })
    .await;
    assert!(!state.admin_runtime.is_announcing(2));
    assert!(!state.admin_runtime.shouting.read().contains(&2));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn startup_lockdown_stays_empty_until_an_explicit_recapture() {
    let mut config = test_config(false);
    config.basis_user_restriction_mode = BasisUserRestrictionMode::RejoinOnly;
    let dir = std::env::temp_dir().join(format!("basis-lockdown-{}", uuid::Uuid::new_v4()));
    let (state, shutdown) = ServerState::start(config, &dir).await.unwrap();
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    add_peer(&state, 2, "550e8400-e29b-41d4-a716-446655440000");
    let alias = "550E8400E29B41D4A716446655440000";
    state.refresh_runtime_config();
    assert!(!state.admin_runtime.can_rejoin(alias));
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(3)
    })
    .await;
    assert!(state.admin_runtime.can_rejoin(alias));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn restriction_values_capture_and_clear_population_for_wire_and_console_updates() {
    let (state, shutdown, _) = test_server(false).await;
    add_peer(&state, 1, "admin");
    add_peer(&state, 2, "captured");
    state.permissions.add_user_to_group("admin", "admin");
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(3)
    })
    .await;
    assert!(state.admin_runtime.can_rejoin("captured"));
    state.authenticated_peers.remove(&2);
    state.admin_runtime.remove_peer(2);
    assert!(state.admin_runtime.can_rejoin("captured"));
    add_peer(&state, 3, "late");
    state.refresh_runtime_config();
    assert!(state.admin_runtime.can_rejoin("captured"));
    assert!(!state.admin_runtime.can_rejoin("late"));
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(3)
    })
    .await;
    assert!(!state.admin_runtime.can_rejoin("captured"));
    assert!(state.admin_runtime.can_rejoin("late"));
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(1)
    })
    .await;
    assert_eq!(
        state.config.read().basis_user_restriction_mode,
        BasisUserRestrictionMode::BanList
    );
    assert!(!state.admin_runtime.can_rejoin("late"));
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(2)
    })
    .await;
    assert_eq!(
        state.config.read().basis_user_restriction_mode,
        BasisUserRestrictionMode::AllowList
    );
    state.config.write().basis_user_restriction_mode = BasisUserRestrictionMode::RejoinOnly;
    state.refresh_runtime_config_live().await;
    assert!(state.admin_runtime.can_rejoin("late"));
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(255)
    })
    .await;
    assert_eq!(
        state.config.read().basis_user_restriction_mode,
        BasisUserRestrictionMode::RejoinOnly
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn immediate_shutdown_flushes_permission_changes_and_malformed_imports_survive() {
    let (state, shutdown, dir) = test_server(true).await;
    state.permissions.add_user_to_group("saved", "admin");
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    let loaded = PermissionManager::new(dir.join("config/permissions.xml"));
    loaded.load_from_xml().unwrap();
    assert!(loaded.has("saved", basis_server_permissions::nodes::PERMISSIONS_EDIT));
    let malformed = "<Permissions><Groups>";
    fs::write(dir.join("config/permissions.xml"), malformed).unwrap();
    let config = ServerConfig {
        password: "permissions-startup-test-password".into(),
        ..ServerConfig::default()
    };
    let error = ServerState::start(config, &dir)
        .await
        .err()
        .expect("malformed permissions must stop startup");
    assert!(format!("{error:#}").contains("parsing permissions"));
    assert_eq!(
        fs::read_to_string(dir.join("config/permissions.xml")).unwrap(),
        malformed
    );
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn truncated_server_settings_preserve_live_and_persisted_values() {
    let (state, shutdown, dir) = test_server(true).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    request(&state, 1, AdminRequestMode::SetServerName, |w| {
        w.put_string("Existing server").unwrap()
    })
    .await;
    request(&state, 1, AdminRequestMode::SetServerMotd, |w| {
        w.put_string("Existing MOTD").unwrap()
    })
    .await;
    let config_path = dir.join("config/config.xml");
    let before = fs::read(&config_path).unwrap();
    for mode in [
        AdminRequestMode::SetServerName,
        AdminRequestMode::SetServerMotd,
    ] {
        let mut malformed = NetWriter::new();
        AdminRequest { mode }.serialize(&mut malformed).unwrap();
        malformed.put_u16(50); // Advertised string bytes never arrive.
        assert!(handle_admin_message(&state, 1, malformed.into_vec().into())
            .await
            .is_err());
        assert_eq!(state.config.read().server_name, "Existing server");
        assert_eq!(state.config.read().server_motd, "Existing MOTD");
        assert_eq!(fs::read(&config_path).unwrap(), before);
    }
    // An explicitly supplied empty value remains a valid, deliberate edit.
    request(&state, 1, AdminRequestMode::SetServerMotd, |w| {
        w.put_string("").unwrap()
    })
    .await;
    assert!(ServerConfig::load_or_create(&config_path)
        .unwrap()
        .server_motd
        .is_empty());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn oversized_existing_library_starts_and_can_be_reduced_without_data_loss() {
    let dir = std::env::temp_dir().join(format!("basis-large-library-{}", uuid::Uuid::new_v4()));
    let path = dir.join(ServerConfig::DEFAULT_LIBRARY_FOLDER_NAME);
    let mut library = DefaultLibrary::default();
    for i in 0..3 {
        library
            .add_item(&path, 0, &format!("{i}{}", "x".repeat(35_000)), "")
            .unwrap();
    }
    assert!(library.encode_library().is_err());
    let (state, shutdown) = ServerState::start(test_config(true), &dir).await.unwrap();
    assert_eq!(state.admin_runtime.library.item_count(), 3);
    assert!(state.admin_runtime.library.wire().is_none());
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    for i in 0..2 {
        request(&state, 1, AdminRequestMode::RemoveDefaultLibraryItem, |w| {
            w.put_string(&library.entries[i].url).unwrap();
        })
        .await;
        assert_eq!(
            DefaultLibrary::load_xml_dir(&path).unwrap().entries.len(),
            2 - i
        );
        assert_eq!(state.admin_runtime.library.item_count(), 2 - i);
        assert_eq!(state.admin_runtime.library.wire().is_some(), i == 1);
    }
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn logs_and_crash_reports_use_the_server_base_with_an_external_config() {
    use crate::test_support::{admin_mode, session_for_uuid, Client};

    let base = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let config_path = other.path().join("config/config.xml");
    for root in [base.path(), other.path()] {
        fs::create_dir_all(root.join("logs")).unwrap();
        fs::write(root.join("logs/server.log"), "log").unwrap();
    }
    let config = ServerConfig {
        crash_reporting_enabled: true,
        ..test_config(true)
    };
    config.save(&config_path).unwrap();
    let (state, _shutdown) = ServerState::start_with_config_path(config, base.path(), &config_path)
        .await
        .unwrap();
    let mut client = Client::connect(&state, "reporter").await;
    let (peer, _) = session_for_uuid(&state, "reporter");
    let mut event = NetWriter::new();
    event.put_u8(channels::EVENT_TYPE_ERROR_REPORT);
    event.put_u8(2);
    event
        .put_bytes_with_length(b"\0system\0message\0stack")
        .unwrap();
    crate::relays::relay_event(&state, peer, event.as_slice())
        .await
        .unwrap();
    let report = base.path().join("CrashReports/reporter.jsonl");
    assert!(report.is_file());
    assert!(!other.path().join("CrashReports").exists());

    logs::send_log_bundle(&state, peer).await.unwrap();
    let end = client
        .receive(|channel, payload| {
            channel == channels::ADMIN && admin_mode(payload, AdminRequestMode::LogBundleEnd)
        })
        .await;
    let mut reader = NetReader::new(&end[1..]);
    assert!(reader.get_bool().unwrap());
    assert!(reader
        .get_string()
        .unwrap()
        .starts_with("Sent 2 log file(s)"));

    logs::delete_all_logs(&state, peer).await.unwrap();
    assert!(!report.exists());
    assert!(!base.path().join("logs/server.log").exists());
    assert_eq!(
        fs::read(other.path().join("logs/server.log")).unwrap(),
        b"log"
    );
    state.shutdown().await.unwrap();
}

#[tokio::test]
async fn console_save_waits_for_an_admin_edit_to_publish_its_snapshot() {
    let (state, _shutdown, dir) = test_server(true).await;
    std::thread::scope(|scope| {
        // Pause at the point where Edit::commit has persisted the new settings
        // but has not upgraded the lock to publish them to ordinary readers.
        let current = state.config.upgradable_read();
        let mut next = current.clone();
        next.server_name = "new admin name".into();
        next.save(&state.config_path).unwrap();
        let (started, starting) = std::sync::mpsc::sync_channel(0);
        let (finished, saving) = std::sync::mpsc::channel();
        let server = &state;
        scope.spawn(move || {
            started.send(()).unwrap();
            let saved = server.save_config().unwrap();
            assert_eq!(saved, server.config_path);
            finished.send(()).unwrap();
        });
        starting.recv().unwrap();
        assert_eq!(
            saving.recv_timeout(Duration::from_millis(150)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout),
            "a console save wrote stale settings before the admin commit finished"
        );
        *parking_lot::RwLockUpgradableReadGuard::upgrade(current) = next;
        saving.recv_timeout(Duration::from_secs(5)).unwrap();
    });
    let saved = ServerConfig::load_or_create(&state.config_path).unwrap();
    assert_eq!(saved.server_name, "new admin name");
    assert_eq!(state.config.read().server_name, saved.server_name);
    state.shutdown().await.unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn config_policy_and_library_actions_persist_and_reload() {
    let (state, shutdown, dir) = test_server(true).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    request(
        &state,
        1,
        AdminRequestMode::SetGlobalLocomotionPolicy,
        |w| {
            w.put_u8(255);
            w.put_f32(f32::NAN);
            w.put_f32(12.0);
            w.put_f32(20.0);
            w.put_f32(4.0);
            w.put_u8(9);
        },
    )
    .await;
    // Reload after each action so a later write cannot mask a missing save.
    let reload = || ServerConfig::load_or_create(&state.config_path).unwrap();
    let saved = reload();
    assert!(!saved.gifs_locked);
    assert_eq!(saved.locomotion_policy_fields, 31);
    assert_eq!(saved.locomotion_policy_jump_height, 1.0);
    assert_eq!(saved.locomotion_policy_gravity, 0.0);
    assert_eq!(saved.locomotion_policy_mode, 0);
    request(&state, 1, AdminRequestMode::GlobalToggleGifs, |_| {}).await;
    assert!(reload().gifs_locked);
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(2)
    })
    .await;
    assert_eq!(
        reload().basis_user_restriction_mode,
        BasisUserRestrictionMode::AllowList
    );
    request(&state, 1, AdminRequestMode::AddDefaultLibraryItem, |w| {
        w.put_u8(1);
        w.put_string("https://example/world#c2VjcmV0").unwrap();
        w.put_string("").unwrap();
    })
    .await;
    request(&state, 1, AdminRequestMode::SetVoiceMute, |w| {
        w.put_string("offline").unwrap();
        w.put_bool(true);
    })
    .await;
    let library = DefaultLibrary::load_xml_dir(&dir.join("defaultlibrary")).unwrap();
    assert_eq!(library.entries.len(), 1);
    assert_eq!(library.entries[0].password, "secret");
    // Reject an oversized broadcast before changing the files or live library.
    let previous_packet = state.admin_runtime.library.wire();
    request(&state, 1, AdminRequestMode::AddDefaultLibraryItem, |w| {
        w.put_u8(1);
        w.put_string(&"x".repeat(60_000)).unwrap();
        w.put_string(&"p".repeat(10_000)).unwrap();
    })
    .await;
    assert_eq!(state.admin_runtime.library.item_count(), 1);
    assert_eq!(state.admin_runtime.library.wire(), previous_packet);
    assert_eq!(
        DefaultLibrary::load_xml_dir(&dir.join("defaultlibrary"))
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        ModerationLists::file_backed(dir.join("config"))
            .unwrap()
            .mute_state("offline"),
        (true, false)
    );
    request(&state, 1, AdminRequestMode::RemoveDefaultLibraryItem, |w| {
        w.put_string("https://example/world").unwrap()
    })
    .await;
    assert!(DefaultLibrary::load_xml_dir(&dir.join("defaultlibrary"))
        .unwrap()
        .entries
        .is_empty());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn failed_config_writes_leave_settings_and_rejoin_roster_intact() {
    let (state, shutdown, dir) = test_server(true).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    // A nonempty directory in place of config.xml forces a failure even when
    // the process can write read-only files.
    fs::create_dir_all(&state.config_path).unwrap();
    let sentinel = state.config_path.join("sentinel");
    fs::write(&sentinel, b"intact").unwrap();
    let old_mode = state.config.read().basis_user_restriction_mode;
    assert!(
        try_request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| w
            .put_u8(3))
        .await
        .is_err()
    );
    assert_eq!(state.config.read().basis_user_restriction_mode, old_mode);
    assert!(!state.admin_runtime.can_rejoin("admin"));
    assert!(
        try_request(&state, 1, AdminRequestMode::GlobalToggleGifs, |_| {})
            .await
            .is_err()
    );
    assert!(!state.config.read().gifs_locked);
    assert_eq!(fs::read(sentinel).unwrap(), b"intact");
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn overlapping_edits_keep_both_changes_in_memory_and_on_disk() {
    let (state, shutdown, dir) = test_server(true).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    let old_props = state.config.read().props_locked;
    let old_voice = state.config.read().voice_chat_locked;
    tokio::join!(
        request(&state, 1, AdminRequestMode::GlobalToggleProps, |_| {}),
        request(&state, 1, AdminRequestMode::GlobalToggleVoiceChat, |_| {})
    );
    let saved = ServerConfig::load_or_create(&state.config_path).unwrap();
    assert_eq!(saved.props_locked, !old_props);
    assert_eq!(saved.voice_chat_locked, !old_voice);
    assert_eq!(state.config.read().props_locked, saved.props_locked);
    assert_eq!(
        state.config.read().voice_chat_locked,
        saved.voice_chat_locked
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn queries_invalid_modes_and_session_audio_never_persist_config() {
    let (state, shutdown, dir) = test_server(true).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    request(&state, 1, AdminRequestMode::SetServerName, |w| {
        w.put_string("Saved").unwrap();
    })
    .await;
    let before = fs::read(&state.config_path).unwrap();
    // If a request saves the current snapshot, it will include the unsaved name.
    state.config.write().server_name = "Unsaved".into();
    request(&state, 1, AdminRequestMode::GlobalGetLockState, |_| {}).await;
    request(&state, 1, AdminRequestMode::SetAllowlistMode, |w| {
        w.put_u8(255)
    })
    .await;
    request(&state, 1, AdminRequestMode::SetGlobalOpusPacketLoss, |w| {
        w.put_u8(127)
    })
    .await;
    request(
        &state,
        1,
        AdminRequestMode::SetGlobalOpusFrameDuration,
        |w| w.put_u8(40),
    )
    .await;
    request(&state, 1, AdminRequestMode::SetGlobalOpusBitrate, |w| {
        w.put_i32(1)
    })
    .await;
    request(&state, 1, AdminRequestMode::SetGlobalHeadlessAudio, |w| {
        w.put_bool(true)
    })
    .await;
    state.refresh_runtime_config_live().await;
    assert_eq!(
        *state.admin_runtime.audio.read(),
        GlobalState {
            headless_audio_off: true,
            opus_packet_loss_percent: 100,
            opus_frame_duration_ms: 40,
            global_opus_bitrate: 6_000,
        }
    );
    assert_eq!(fs::read(&state.config_path).unwrap(), before);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn lock_commands_update_only_their_basisvr_wire_position_without_files() {
    use AdminRequestMode as Mode;
    let (state, shutdown, dir) = test_server(false).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    let mut expected = Setting::Locks.current(&state);
    assert_eq!(expected.len(), 23);
    assert_eq!(expected[0], Mode::GlobalGetLockState as u8);
    for (position, mode) in [
        (1, Mode::GlobalToggleAvatars),
        (2, Mode::GlobalToggleProps),
        (3, Mode::GlobalToggleWorlds),
        (4, Mode::GlobalToggleServers),
        (5, Mode::GlobalToggleThirdPerson),
        (6, Mode::GlobalToggleAdditionalAvatarDataLock),
        (9, Mode::GlobalTogglePlayspaceMover),
        (10, Mode::GlobalToggleDirectConnect),
        (11, Mode::GlobalToggleCilbox),
        (12, Mode::GlobalToggleImages),
        (13, Mode::GlobalToggleEndEffectorIK),
        (14, Mode::GlobalToggleTextChat),
        (15, Mode::GlobalToggleVoiceChat),
        (16, Mode::GlobalToggleMediaPlayer),
        (17, Mode::GlobalToggleCameraCapture),
        (18, Mode::GlobalTogglePropGrabbing),
        (19, Mode::GlobalToggleSafeDisplayNames),
        (20, Mode::GlobalToggleGifs),
        (21, Mode::GlobalToggleContentRemoval),
        (22, Mode::GlobalToggleExternalLinks),
    ] {
        request(&state, 1, mode, |_| {}).await;
        expected[position] ^= 1;
        assert_eq!(Setting::Locks.current(&state), expected, "{mode:?}");
    }
    request(&state, 1, Mode::SetGlobalCameraPolicy, |w| w.put_u8(0xad)).await;
    request(&state, 1, Mode::SetAllowlistMode, |w| w.put_u8(2)).await;
    expected[7] = 0xad;
    expected[8] = 2;
    assert_eq!(Setting::Locks.current(&state), expected);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    assert!(!dir.exists());
}

#[tokio::test]
async fn concurrent_library_edits_publish_the_committed_contents_for_late_joins() {
    let (state, shutdown, dir) = test_server(true).await;
    for (id, name) in [(1, "first"), (2, "second")] {
        add_peer(&state, id, name);
        state.permissions.add_user_to_group(name, "admin");
    }
    let add = |id, url: &'static str| {
        request(
            &state,
            id,
            AdminRequestMode::AddDefaultLibraryItem,
            move |writer| {
                writer.put_u8(1);
                writer.put_string(url).unwrap();
                writer.put_string("").unwrap();
            },
        )
    };
    tokio::join!(add(1, "https://example/one"), add(2, "https://example/two"));
    let items =
        DefaultLibrary::load_xml_dir(&dir.join(ServerConfig::DEFAULT_LIBRARY_FOLDER_NAME)).unwrap();
    assert_eq!(items.entries.len(), 2);
    let expected = items.encode_library().unwrap();
    assert_eq!(
        state.admin_runtime.library.wire().as_deref(),
        Some(expected.as_slice())
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn memory_only_library_updates_and_removals_replace_the_join_packet_without_files() {
    let (state, shutdown, dir) = test_server(false).await;
    add_peer(&state, 1, "admin");
    state.permissions.add_user_to_group("admin", "admin");
    let library = &state.admin_runtime.library;
    let initial = library.wire();
    request(
        &state,
        1,
        AdminRequestMode::AddDefaultLibraryItem,
        |writer| {
            writer.put_u8(1);
            writer.put_string("https://example/world").unwrap();
            writer.put_string("").unwrap();
        },
    )
    .await;
    assert_eq!(library.item_count(), 1);
    assert_ne!(library.wire(), initial);
    request(
        &state,
        1,
        AdminRequestMode::RemoveDefaultLibraryItem,
        |writer| {
            writer.put_string("https://example/world").unwrap();
        },
    )
    .await;
    assert_eq!(library.item_count(), 0);
    assert_eq!(library.wire(), initial);
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    assert!(!dir.exists());
}
