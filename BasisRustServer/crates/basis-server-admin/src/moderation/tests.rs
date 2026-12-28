use super::*;
use crate::unique_temp_dir;

#[test]
fn stalled_mute_persistence_keeps_voice_readers_on_committed_state() {
    let lists = ModerationLists::default();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer_lists = lists.clone();
    let writer = std::thread::spawn(move || {
        writer_lists.set_mute_with_persist("player", true, true, |_, _| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    started_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .unwrap();

    // This is the state consumed by realtime voice admission. It remains
    // readable and reflects the last committed mute while disk I/O stalls.
    let (read_tx, read_rx) = std::sync::mpsc::channel();
    let reader_lists = lists.clone();
    std::thread::spawn(move || read_tx.send(reader_lists.mute_state("player")).unwrap());
    assert_eq!(
        read_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap(),
        (false, false)
    );

    release_tx.send(()).unwrap();
    writer.join().unwrap().unwrap();
    assert_eq!(lists.mute_state("player"), (true, false));
}

#[test]
fn moderation_lists_persist_whitelist_blacklist_and_bans() {
    let dir = unique_temp_dir();
    fs::create_dir_all(&dir).unwrap();

    let moderation = ModerationLists::file_backed(&dir).unwrap();
    moderation.add_whitelist("user-a").unwrap();
    moderation.add_blacklist("user-b").unwrap();
    moderation
        .add_ban_with_details("user-c", "reason", Some("127.0.0.1".to_string()))
        .unwrap();

    let reloaded = ModerationLists::file_backed(&dir).unwrap();
    assert!(reloaded.is_whitelisted("user-a"));
    assert!(reloaded.is_blacklisted("user-b"));
    assert!(reloaded.is_uuid_banned("user-c"));
    assert!(reloaded.is_ip_banned("127.0.0.1"));

    reloaded.remove_whitelist("user-a").unwrap();
    reloaded.remove_blacklist("user-b").unwrap();
    reloaded.remove_ban("user-c").unwrap();

    let reloaded_again = ModerationLists::file_backed(&dir).unwrap();
    assert!(!reloaded_again.is_whitelisted("user-a"));
    assert!(!reloaded_again.is_blacklisted("user-b"));
    assert!(!reloaded_again.is_uuid_banned("user-c"));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn moderation_normalizes_uuid_and_ip_spellings_across_lookups_and_storage() {
    let dir = unique_temp_dir();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    let uuid = "550E8400E29B41D4A716446655440000";
    lists
        .add_ban_with_details(
            uuid,
            "legacy UUID spelling",
            Some("::ffff:192.0.2.7".to_owned()),
        )
        .unwrap();
    lists.add_ip_ban("2001:0DB8:0:0:0:0:0:1").unwrap();

    assert!(lists.is_uuid_banned("550e8400-e29b-41d4-a716-446655440000"));
    assert!(lists.is_uuid_banned("550E8400-E29B-41D4-A716-446655440000"));
    assert!(lists.is_ip_banned("192.0.2.7"));
    assert!(lists.is_ip_banned("::ffff:c000:207"));
    assert!(lists.is_ip_banned("2001:db8::1"));
    assert!(!lists.is_uuid_banned("550e8400-e29b-41d4-a716-446655440001"));
    assert!(!lists.is_ip_banned("not an address"));

    let persisted = fs::read_to_string(dir.join("banned_players.xml")).unwrap();
    assert!(persisted.contains("550e8400-e29b-41d4-a716-446655440000"));
    assert!(persisted.contains("192.0.2.7"));
    assert!(persisted.contains("2001:db8::1"));
    assert!(!persisted.contains("::ffff"));

    let reloaded = ModerationLists::file_backed(&dir).unwrap();
    assert!(reloaded.is_uuid_banned(uuid));
    assert!(reloaded.is_ip_banned("::ffff:192.0.2.7"));
    assert!(reloaded.is_ip_banned("2001:0DB8:0:0:0:0:0:1"));
    reloaded
        .remove_ban("550E8400-E29B-41D4-A716-446655440000")
        .unwrap();
    assert!(!ModerationLists::file_backed(&dir)
        .unwrap()
        .is_uuid_banned(uuid));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn reload_normalizes_legacy_moderation_records_and_preserves_non_uuid_keys() {
    let dir = unique_temp_dir();
    fs::create_dir_all(&dir).unwrap();
    fs::write(
            dir.join("banned_players.xml"),
            r#"<ArrayOfBannedPlayer>
<BannedPlayer><UUID>550E8400E29B41D4A716446655440000</UUID><BannedIp>::ffff:192.0.2.9</BannedIp><Reason>legacy</Reason><HasBannedIp>true</HasBannedIp></BannedPlayer>
<BannedPlayer><UUID>custom-basis-identity</UUID><Reason>legacy custom</Reason></BannedPlayer>
</ArrayOfBannedPlayer>"#,
        )
        .unwrap();
    fs::write(
            dir.join("muted_players.xml"),
            r#"<ArrayOfMutedPlayer><MutedPlayer><UUID>550E8400E29B41D4A716446655440000</UUID><VoiceMuted>true</VoiceMuted></MutedPlayer></ArrayOfMutedPlayer>"#,
        )
        .unwrap();
    fs::write(
        dir.join("BasisAllowList.txt"),
        "550E8400E29B41D4A716446655440000\ncustom-basis-identity\n",
    )
    .unwrap();
    fs::write(dir.join("BasisBanList.txt"), "custom-basis-identity\n").unwrap();

    let lists = ModerationLists::file_backed(&dir).unwrap();
    assert!(lists.is_uuid_banned("550e8400-e29b-41d4-a716-446655440000"));
    assert!(lists.is_uuid_banned("custom-basis-identity"));
    assert!(lists.is_ip_banned("192.0.2.9"));
    assert_eq!(
        lists.mute_state("550e8400-e29b-41d4-a716-446655440000"),
        (true, false)
    );
    assert!(lists.is_whitelisted("550e8400-e29b-41d4-a716-446655440000"));
    assert!(lists.is_whitelisted("custom-basis-identity"));
    assert!(lists.is_blacklisted("custom-basis-identity"));

    lists.add_ban("another-user").unwrap();
    let persisted = fs::read_to_string(dir.join("banned_players.xml")).unwrap();
    assert!(persisted.contains("550e8400-e29b-41d4-a716-446655440000"));
    assert!(persisted.contains("custom-basis-identity"));
    assert!(persisted.contains("192.0.2.9"));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn ip_normalization_canonicalizes_native_ipv6_and_leaves_invalid_text_exact() {
    assert_eq!(normalize_ip("2001:0DB8:0:0:0:0:0:1"), "2001:db8::1");
    assert_eq!(normalize_ip("192.0.2.1"), "192.0.2.1");
    assert_eq!(normalize_ip("invalid IP"), "invalid IP");
    assert_eq!(normalize_identity("not-a-uuid"), "not-a-uuid");
    assert_eq!(
        normalize_identity(" 550e8400-e29b-41d4-a716-446655440000 "),
        " 550e8400-e29b-41d4-a716-446655440000 "
    );
}

#[test]
fn reload_preserves_all_restrictions_when_uuid_aliases_collide() {
    let dir = unique_temp_dir();
    fs::create_dir_all(&dir).unwrap();
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    fs::write(dir.join("banned_players.xml"), r#"<ArrayOfBannedPlayer>
<BannedPlayer><UUID>550E8400E29B41D4A716446655440000</UUID><BannedIp>::ffff:192.0.2.1</BannedIp><HasBannedIp>true</HasBannedIp></BannedPlayer>
<BannedPlayer><UUID>550e8400-e29b-41d4-a716-446655440000</UUID><BannedIp>192.0.2.2</BannedIp><HasBannedIp>true</HasBannedIp></BannedPlayer>
</ArrayOfBannedPlayer>"#).unwrap();
    fs::write(dir.join("muted_players.xml"), r#"<ArrayOfMutedPlayer>
<MutedPlayer><UUID>550E8400E29B41D4A716446655440000</UUID><VoiceMuted>true</VoiceMuted></MutedPlayer>
<MutedPlayer><UUID>550e8400-e29b-41d4-a716-446655440000</UUID><TextMuted>true</TextMuted></MutedPlayer>
</ArrayOfMutedPlayer>"#).unwrap();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    assert!(lists.is_uuid_banned(uuid));
    assert!(lists.is_ip_banned("192.0.2.1"));
    assert!(lists.is_ip_banned("::ffff:192.0.2.2"));
    assert_eq!(lists.mute_state(uuid), (true, true));
    lists
        .add_ban_with_details(
            "550E8400E29B41D4A716446655440000",
            "new IP",
            Some("192.0.2.3".into()),
        )
        .unwrap();
    assert!(lists.is_ip_banned("192.0.2.1"));
    assert!(lists.is_ip_banned("192.0.2.2"));
    assert!(lists.is_ip_banned("192.0.2.3"));
    // Force both lists to save, then verify another reload retains them.
    lists.add_ban("other").unwrap();
    lists.set_voice_mute("other", true).unwrap();
    let reloaded = ModerationLists::file_backed(&dir).unwrap();
    assert!(reloaded.is_ip_banned("192.0.2.1"));
    assert!(reloaded.is_ip_banned("192.0.2.2"));
    assert!(reloaded.is_ip_banned("192.0.2.3"));
    assert_eq!(reloaded.mute_state(uuid), (true, true));
    reloaded.remove_ip_ban("192.0.2.1").unwrap();
    assert!(reloaded.is_uuid_banned(uuid));
    assert!(reloaded.is_ip_banned("192.0.2.2"));
    reloaded
        .remove_ban("550E8400E29B41D4A716446655440000")
        .unwrap();
    assert!(!reloaded.is_uuid_banned(uuid));
    assert!(!reloaded.is_ip_banned("192.0.2.2"));
    assert!(!reloaded.is_ip_banned("192.0.2.3"));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reads_basisvr_fixtures_and_legacy_lists_then_writes_canonical_files() {
    let dir = unique_temp_dir();
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("BasisWhiteList.txt"), " player-a\nplayer-a\n").unwrap();
    fs::write(dir.join("BasisBlackList.txt"), "player-b\n").unwrap();
    fs::write(dir.join("banned_players.xml"), r#"<?xml version="1.0"?>
<ArrayOfBannedPlayer xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">
  <BannedPlayer><UUID>player-c</UUID><BannedIp>10.0.0.2</BannedIp><Reason>test</Reason><HasBannedIp>true</HasBannedIp><TimeOfBan>2026-09-30 14:15:16</TimeOfBan></BannedPlayer>
</ArrayOfBannedPlayer>"#).unwrap();
    fs::write(dir.join("muted_players.xml"), r#"<?xml version="1.0"?>
<ArrayOfMutedPlayer xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">
  <MutedPlayer><UUID>player-d</UUID><VoiceMuted>true</VoiceMuted><TextMuted>false</TextMuted><TimeOfMute>2026-09-30 14:15:16</TimeOfMute></MutedPlayer>
</ArrayOfMutedPlayer>"#).unwrap();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    assert!(lists.is_whitelisted("player-a"));
    assert!(lists.is_blacklisted("player-b"));
    assert!(lists.is_uuid_banned("player-c"));
    assert!(lists.is_ip_banned("10.0.0.2"));
    assert_eq!(lists.mute_state("player-d"), (true, false));
    assert_eq!(
        fs::read_to_string(dir.join("BasisAllowList.txt")).unwrap(),
        "player-a\n"
    );
    assert_eq!(
        fs::read_to_string(dir.join("BasisBanList.txt")).unwrap(),
        "player-b\n"
    );
    // Canonical files take precedence when both old and current filenames exist.
    fs::write(dir.join("BasisWhiteList.txt"), "legacy-only").unwrap();
    lists.reload().unwrap();
    assert!(!lists.is_whitelisted("legacy-only"));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn reads_bom_prefixed_canonical_lists_and_dotnet_xml() {
    let dir = unique_temp_dir();
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("BasisAllowList.txt"), "\u{feff}allowed-user\r\n").unwrap();
    fs::write(dir.join("BasisBanList.txt"), "\u{feff}blocked-user\r\n").unwrap();
    fs::write(dir.join("banned_players.xml"), concat!("\u{feff}", r#"<?xml version="1.0" encoding="utf-8"?>
<ArrayOfBannedPlayer xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">
  <BannedPlayer><UUID>banned-user</UUID><BannedIp>10.0.0.3</BannedIp><Reason>fixture</Reason><HasBannedIp>true</HasBannedIp><TimeOfBan>2026-09-30 14:15:16</TimeOfBan></BannedPlayer>
</ArrayOfBannedPlayer>"#)).unwrap();
    fs::write(dir.join("muted_players.xml"), concat!("\u{feff}", r#"<?xml version="1.0" encoding="utf-8"?>
<ArrayOfMutedPlayer xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">
  <MutedPlayer><UUID>muted-user</UUID><VoiceMuted>true</VoiceMuted><TextMuted>true</TextMuted><TimeOfMute>2026-09-30 14:15:16</TimeOfMute></MutedPlayer>
</ArrayOfMutedPlayer>"#)).unwrap();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    assert!(lists.is_whitelisted("allowed-user"));
    assert!(lists.is_blacklisted("blocked-user"));
    assert!(lists.is_uuid_banned("banned-user"));
    assert!(lists.is_ip_banned("10.0.0.3"));
    assert_eq!(lists.mute_state("muted-user"), (true, true));
    lists.reload().unwrap();
    assert!(lists.is_whitelisted("allowed-user"));
    assert_eq!(lists.mute_state("muted-user"), (true, true));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn persisted_mutes_are_independent_and_clear_when_both_flags_clear() {
    let dir = unique_temp_dir();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    lists.set_voice_mute("offline-user", true).unwrap();
    lists.set_text_mute("offline-user", true).unwrap();
    lists.set_voice_mute("offline-user", false).unwrap();
    let reloaded = ModerationLists::file_backed(&dir).unwrap();
    assert_eq!(reloaded.mute_state("offline-user"), (false, true));
    reloaded.set_text_mute("offline-user", false).unwrap();
    assert_eq!(
        ModerationLists::file_backed(&dir)
            .unwrap()
            .mute_state("offline-user"),
        (false, false)
    );
    assert!(!fs::read_to_string(dir.join("muted_players.xml"))
        .unwrap()
        .contains("offline-user"));
    assert!(lists.set_voice_mute("  ", true).is_err());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn reload_failure_preserves_every_live_list_and_file() {
    let dir = unique_temp_dir();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    lists.add_ban("banned").unwrap();
    lists.set_text_mute("muted", true).unwrap();
    lists.add_whitelist("allowed").unwrap();
    // Earlier successfully parsed files must not be applied before a later failure.
    fs::write(dir.join("banned_players.xml"), "<ArrayOfBannedPlayer/>").unwrap();
    let invalid = "<ArrayOfMutedPlayer><MutedPlayer><VoiceMuted>invalid</VoiceMuted></MutedPlayer></ArrayOfMutedPlayer>";
    fs::write(dir.join("muted_players.xml"), invalid).unwrap();
    assert!(lists.reload().is_err());
    assert!(lists.is_uuid_banned("banned"));
    assert!(lists.is_whitelisted("allowed"));
    assert_eq!(lists.mute_state("muted"), (false, true));
    assert_eq!(
        fs::read_to_string(dir.join("muted_players.xml")).unwrap(),
        invalid
    );
    fs::write(dir.join("muted_players.xml"), "<WrongRoot/>").unwrap();
    assert!(lists.reload().is_err());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn malformed_bans_fail_closed_and_duplicate_records_use_latest_value() {
    let dir = unique_temp_dir();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    lists.add_ban("user").unwrap();
    for malformed in ["", "<ArrayOfBannedPlayer>", "<ArrayOfBannedPlayer/><ArrayOfBannedPlayer/>", "<ArrayOfBannedPlayer><BannedPlayer><Reason>missing uuid</Reason></BannedPlayer></ArrayOfBannedPlayer>"] {
            fs::write(dir.join("banned_players.xml"), malformed).unwrap();
            assert!(lists.reload().is_err(), "accepted malformed XML {malformed}");
            assert!(lists.is_uuid_banned("user"));
        }
    fs::write(dir.join("banned_players.xml"), "<ArrayOfBannedPlayer/>").unwrap();
    fs::write(dir.join("muted_players.xml"), "<ArrayOfMutedPlayer><MutedPlayer><UUID>user</UUID><VoiceMuted>true</VoiceMuted></MutedPlayer><MutedPlayer><UUID>user</UUID><TextMuted>true</TextMuted></MutedPlayer></ArrayOfMutedPlayer>").unwrap();
    lists.reload().unwrap();
    assert_eq!(lists.mute_state("user"), (false, true));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn failed_mutation_does_not_change_live_state() {
    let dir = unique_temp_dir();
    let lists = ModerationLists::file_backed(&dir).unwrap();
    fs::remove_file(dir.join("muted_players.xml")).unwrap();
    fs::create_dir(dir.join("muted_players.xml")).unwrap();
    assert!(lists.set_voice_mute("user", true).is_err());
    assert_eq!(lists.mute_state("user"), (false, false));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn memory_only_moderation_and_basisvr_timestamp_format() {
    let lists = ModerationLists::default();
    lists.add_ban("user").unwrap();
    lists.set_voice_mute("user", true).unwrap();
    assert!(lists.is_uuid_banned("user"));
    assert_eq!(lists.mute_state("user"), (true, false));
    let timestamp = &lists.state.read().banned_players[0].time_of_ban;
    assert_eq!(timestamp.len(), 19);
    assert_eq!(&timestamp[10..11], " ");
}
