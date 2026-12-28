use super::*;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "basis-permissions-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> PathBuf {
        self.0.join("permissions.xml")
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn unknown_user_uses_implicit_default_without_materializing_entry() {
    let manager = PermissionManager::default();
    manager.ensure_defaults();
    assert!(manager.has(
        "unknown",
        basis_protocol::permissions::DEFAULT_GROUP_NODES[0]
    ));
    assert!(manager.is_in_group("unknown", "DEFAULT"));
    assert!(!manager.snapshot().users.contains_key("unknown"));
    assert!(!manager.is_in_group("", "default"));
}

#[test]
fn xml_roundtrip_preserves_identifiers_seed_history_and_migrates_legacy_denies() {
    let fixture = Fixture::new();
    fs::write(fixture.path(), "\u{feff}<?xml version='1.0'?><Permissions><Groups><Group name='MiXeD &amp; &#x26;'><Parent name='Base'/><Node value='Basis.Test.*'/><Node value='-BASIS.TEST.BLOCKED'/></Group><Group name='Base'><Node value='basis.moderation.shout'/></Group></Groups><Users><User uuid='UUID'><Group name='mixed &amp; &#38;'/><Node value='-BASIS.MODERATION.SHOUT'/></User></Users><SeededDefaults><Group name='moderator'><Node value='basis.moderation.shout'/></Group></SeededDefaults></Permissions>").unwrap();
    let manager = PermissionManager::new(fixture.path());
    manager.load_from_xml().unwrap();
    assert!(manager.has("uuid", "BASIS.TEST.ALLOWED"));
    assert!(!manager.has("uuid", "basis.test.blocked"));
    assert!(!manager.has("uuid", nodes::MODERATION_ANNOUNCE));
    assert!(manager.is_in_group("uuid", "BASE"));
    assert_eq!(manager.snapshot().groups["MiXeD & &"].name, "MiXeD & &");
    assert!(manager.snapshot().seeded_defaults["moderator"].contains(nodes::MODERATION_ANNOUNCE));
    manager.save_to_xml().unwrap();
    let other = PermissionManager::new(fixture.path());
    other.load_from_xml().unwrap();
    assert_eq!(manager.snapshot(), other.snapshot());
    assert!(!fs::read_to_string(fixture.path())
        .unwrap()
        .contains("moderation.shout"));
}

#[test]
fn malformed_reloads_retain_the_previous_store_and_path() {
    let fixture = Fixture::new();
    let manager = PermissionManager::new(fixture.path());
    manager.ensure_defaults();
    manager.add_user_to_group("UUID", "admin");
    let snapshot = manager.snapshot();
    for malformed in [
        "",
        "<Wrong/>",
        "<Permissions><Groups>",
        "<Permissions><Groups></Permissions>",
        "<Permissions/><Permissions/>",
        "<?xml version='1.0'?><?xml version='1.0'?><Permissions/>",
        "<Permissions bad='<'/>",
        "<!-- bad -- comment --><Permissions/>",
        "<Permissions>\0</Permissions>",
        "<!DOCTYPE Permissions><Permissions/>",
        "<Permissions><Users><User><Node value='*'/></User></Users></Permissions>",
        "<Permissions><Groups><Group name='a' name='b'/></Groups></Permissions>",
        "<Permissions><Groups><Group name='&unknown;'/></Groups></Permissions>",
    ] {
        let broken_path = fixture.0.join("broken.xml");
        fs::write(&broken_path, malformed).unwrap();
        assert!(
            manager.load_from_xml_path(&broken_path).is_err(),
            "accepted {malformed}"
        );
        assert_eq!(manager.snapshot(), snapshot);
        assert_eq!(manager.get_xml_path(), fixture.path());
        assert!(manager.has("uuid", nodes::MODERATION_BAN));
    }
}

#[test]
fn seeds_only_new_defaults_and_retains_deliberate_removals_and_denies() {
    let fixture = Fixture::new();
    fs::write(fixture.path(), "<Permissions><Groups><Group name='MODERATOR'><Node value='-BASIS.MODERATION.MUTE'/></Group></Groups><Users/><SeededDefaults><Group name='Moderator'><Node value='basis.moderation.ban'/></Group></SeededDefaults></Permissions>").unwrap();
    let manager = PermissionManager::new(fixture.path());
    manager.load_from_xml().unwrap();
    manager.ensure_defaults();
    manager.add_user_to_group("u", "moderator");
    assert!(!manager.has("u", nodes::MODERATION_BAN));
    assert!(!manager.has("u", nodes::MODERATION_MUTE));
    assert!(manager.has("u", nodes::MODERATION_RENAME));
    manager.remove_group_node("moderator", nodes::MODERATION_RENAME);
    manager.ensure_defaults();
    assert!(!manager.has("u", nodes::MODERATION_RENAME));
    manager.save_to_xml().unwrap();
    manager.load_from_xml().unwrap();
    manager.ensure_defaults();
    assert!(!manager.has("u", nodes::MODERATION_RENAME));
    assert_eq!(manager.snapshot().seeded_defaults["Moderator"].len(), 25);
    let fresh = PermissionManager::default();
    fresh.ensure_defaults();
    assert_eq!(fresh.snapshot().groups["default"].nodes.len(), 13);
    assert_eq!(fresh.snapshot().groups["moderator"].nodes.len(), 25);
    assert!(fresh.is_in_group("unknown", "default"));
}

#[test]
fn upgrades_legacy_xml_without_restoring_removed_grants() {
    let fixture = Fixture::new();
    fs::write(
        fixture.path(),
        format!(
            "<Permissions><Groups><Group name='default'><Node value='{}'/></Group><Group name='moderator'><Node value='{}'/></Group></Groups><Users/></Permissions>",
            nodes::RESOURCE_LOAD_PROP,
            nodes::MODERATION_KICK,
        ),
    )
    .unwrap();
    let manager = PermissionManager::new(fixture.path());
    manager.load_from_xml().unwrap();
    manager.ensure_defaults();
    manager.add_user_to_group("u", "moderator");

    assert!(!manager.has("unknown", nodes::HELP));
    assert!(!manager.has("u", nodes::MODERATION_BAN));
    assert!(manager.has("u", nodes::MODERATION_KICK));
    assert!(manager.has("u", nodes::MODERATION_MUTE));
    assert!(manager.snapshot().seeded_defaults["moderator"].contains(nodes::MODERATION_BAN));

    manager.remove_group_node("moderator", nodes::MODERATION_MUTE);
    manager.ensure_defaults();
    assert!(!manager.has("u", nodes::MODERATION_MUTE));
    manager.save_to_xml().unwrap();

    let reloaded = PermissionManager::new(fixture.path());
    reloaded.load_from_xml().unwrap();
    reloaded.ensure_defaults();
    reloaded.add_user_to_group("u", "moderator");
    assert!(!reloaded.has("unknown", nodes::HELP));
    assert!(!reloaded.has("u", nodes::MODERATION_BAN));
    assert!(!reloaded.has("u", nodes::MODERATION_MUTE));
}

#[test]
fn upgrading_existing_permissions_seeds_storage_without_overriding_removals() {
    let fixture = Fixture::new();
    fs::write(
        fixture.path(),
        "<Permissions><Groups><Group name='default'><Node value='-basis.contentshare.create'/><Node value='basis.contentshare.delete'/></Group></Groups><Users/><SeededDefaults><Group name='default'><Node value='basis.contentshare.create'/><Node value='basis.contentshare.delete'/></Group></SeededDefaults></Permissions>"
    ).unwrap();
    let manager = PermissionManager::new(fixture.path());
    manager.load_from_xml().unwrap();
    manager.ensure_defaults();
    assert!(manager.has("new-user", nodes::STORAGE_USE));
    assert!(manager.has("new-user", nodes::CONTENT_SHARE_DELETE));
    assert!(!manager.has("new-user", nodes::CONTENT_SHARE_CREATE));
    manager.save_to_xml().unwrap();
    let reloaded = PermissionManager::new(fixture.path());
    reloaded.load_from_xml().unwrap();
    reloaded.ensure_defaults();
    assert!(reloaded.has("new-user", nodes::STORAGE_USE));
    assert!(!reloaded.has("new-user", nodes::CONTENT_SHARE_CREATE));
}

#[test]
fn history_only_legacy_migration_is_dirty_and_persisted() {
    let fixture = Fixture::new();
    let node_elements = |nodes: &[&str]| {
        nodes
            .iter()
            .map(|node| format!("<Node value='{node}'/>"))
            .collect::<String>()
    };
    let xml = format!(
        "<Permissions><Groups><Group name='default'>{}</Group><Group name='moderator'>{}</Group><Group name='admin'><Node value='{}'/></Group></Groups><Users/><SeededDefaults><Group name='moderator'>{}</Group></SeededDefaults></Permissions>",
        node_elements(basis_protocol::permissions::DEFAULT_GROUP_NODES),
        node_elements(basis_protocol::permissions::MODERATOR_GROUP_NODES),
        nodes::ALL,
        node_elements(basis_protocol::permissions::MODERATOR_GROUP_NODES),
    );
    fs::write(fixture.path(), xml).unwrap();
    let manager = PermissionManager::new(fixture.path());
    manager.load_from_xml().unwrap();
    manager.ensure_defaults();

    assert_eq!(manager.take_changes(), vec![None]);
    assert!(manager.pending.lock().dirty_since.is_some());
    manager.flush_pending_save().unwrap();

    let reloaded = PermissionManager::new(fixture.path());
    reloaded.load_from_xml().unwrap();
    assert_eq!(reloaded.snapshot().seeded_defaults["default"].len(), 13);
    assert!(reloaded.snapshot().seeded_defaults["admin"].contains(nodes::ALL));
}

#[test]
fn case_insensitive_mutations_and_group_queries_observe_inheritance_and_cycles() {
    let manager = PermissionManager::default();
    manager.ensure_defaults();
    manager.add_user_to_group("UUID", "ADMIN");
    manager.add_group_parent("moderator", "Admin");
    assert!(manager.is_in_group("uuid", "DEFAULT"));
    manager.add_user_node("uuid", "-BASIS.TEST.BLOCKED");
    manager.add_user_node("UUID", "basis.test.blocked");
    assert!(!manager.has("uUiD", "Basis.Test.Blocked"));
    assert_eq!(manager.snapshot().users.len(), 1);
    assert_eq!(manager.snapshot().users["UUID"].uuid, "UUID");
    manager.remove_user_node("Uuid", "-basis.test.blocked");
    assert!(manager.has("uuid", "BASIS.TEST.BLOCKED"));
    manager.add_user_to_group("uuid", "Undefined");
    assert!(manager.is_in_group("uuid", "undefined"));
    assert!(!manager.snapshot().groups.contains_key("Undefined"));
    manager.remove_user_from_group("UUID", "undefined");
    assert!(!manager.is_in_group("uuid", "Undefined"));
    manager.delete_group("DEFAULT");
    assert!(!manager.has("unknown", nodes::HELP));
    assert!(!manager.is_in_group("uuid", "default"));
    assert!(!manager.snapshot().groups["moderator"]
        .parents
        .contains("default"));
}

#[test]
fn unicode_permission_names_use_ordinal_casing_for_memberships_and_denies() {
    let manager = PermissionManager::new("unused.xml");
    manager.set_file_support(false);
    manager.add_group_node("Σ", "CUSTOM.\u{1f80}");
    manager.add_user_to_group("user", "ς");
    assert!(manager.is_in_group("USER", "σ"));
    assert!(manager.has("USER", "custom.\u{1f88}"));
    manager.add_user_node("USER", "-custom.\u{1f88}");
    assert!(!manager.has("user", "custom.\u{1f80}"));
    manager.add_user_node("user", "custom.K");
    assert!(!manager.has("user", "custom.k"));
}

#[test]
fn genuine_changes_drive_refresh_debounce_and_memory_only_persistence() {
    let fixture = Fixture::new();
    let manager = PermissionManager::new(fixture.path());
    manager.ensure_defaults();
    assert_eq!(manager.take_changes(), vec![None]);
    manager.ensure_defaults();
    manager.remove_user_node("absent", "node");
    manager.add_user_node("", "node");
    assert!(manager.take_changes().is_empty());
    manager.add_user_node("UUID", "basis.test");
    manager.add_user_node("uuid", "BASIS.TEST");
    assert_eq!(manager.take_changes(), vec![Some("UUID".into())]);
    manager.save_if_due().unwrap();
    assert!(!fixture.path().exists());
    // Advance the logical deadline without making this test sleep.
    manager.pending.lock().dirty_since = Some(Instant::now() - Duration::from_millis(751));
    manager.save_if_due().unwrap();
    assert!(fixture.path().exists());
    let persisted = fs::read_to_string(fixture.path()).unwrap();
    manager.set_file_support(false);
    manager.add_user_node("uuid", "basis.extra");
    manager.flush_pending_save().unwrap();
    manager.save_to_xml().unwrap();
    manager.load_from_xml().unwrap();
    assert!(manager.has("uuid", "basis.extra"));
    assert_eq!(fs::read_to_string(fixture.path()).unwrap(), persisted);
    manager.set_file_support(true);
    manager.flush_pending_save().unwrap();
    assert_ne!(fs::read_to_string(fixture.path()).unwrap(), persisted);
}

#[test]
fn failed_save_remains_pending_for_retry() {
    let fixture = Fixture::new();
    let blocked = fixture.0.join("not-a-directory");
    fs::write(&blocked, "file").unwrap();
    let manager = PermissionManager::new(blocked.join("permissions.xml"));
    manager.add_user_node("u", "basis.test");
    assert!(manager.flush_pending_save().is_err());
    assert!(manager.pending.lock().dirty_since.is_some());
    manager.set_xml_path(fixture.path());
    manager.flush_pending_save().unwrap();
    assert!(manager.pending.lock().dirty_since.is_none());
}

#[test]
fn exporting_backup_does_not_cancel_primary_pending_save() {
    let fixture = Fixture::new();
    let primary = fixture.path();
    let backup = fixture.0.join("backup.xml");
    let manager = PermissionManager::new(&primary);
    manager.add_user_node("u", "basis.old");
    manager.flush_pending_save().unwrap();

    manager.add_user_node("u", "basis.new");
    manager.save_to_xml_path(&backup).unwrap();
    assert!(fs::read_to_string(&backup).unwrap().contains("basis.new"));
    assert!(!fs::read_to_string(&primary).unwrap().contains("basis.new"));

    manager.flush_pending_save().unwrap();
    assert!(fs::read_to_string(&primary).unwrap().contains("basis.new"));
    let reloaded = PermissionManager::new(&primary);
    reloaded.load_from_xml().unwrap();
    assert!(reloaded.has("u", "basis.new"));
}

#[test]
fn removal_results_match_mutations_refresh_scope_and_save_state() {
    let fixture = Fixture::new();
    let manager = PermissionManager::new(fixture.path());
    manager.add_user_node("UUID", "-Basis.Test");
    manager.add_user_to_group("UUID", "Team");
    manager.add_group_node("Team", "Basis.Test");
    manager.add_group_parent("Team", "Parent");
    manager.take_changes();
    manager.flush_pending_save().unwrap();

    assert!(!manager.remove_user_node("unknown", "node"));
    assert!(!manager.remove_user_from_group("unknown", "team"));
    assert!(!manager.remove_group_node("unknown", "node"));
    assert!(!manager.remove_group_parent("unknown", "parent"));
    assert!(manager.take_changes().is_empty());
    assert!(manager.pending.lock().dirty_since.is_none());

    assert!(manager.remove_user_node("uuid", " -BASIS.TEST "));
    assert!(manager.has("UUID", "basis.test"));
    assert!(manager.remove_user_from_group("UUID", "team"));
    assert_eq!(manager.take_changes(), vec![Some("uuid".into())]);
    assert!(manager.pending.lock().dirty_since.is_some());

    assert!(manager.remove_group_node("TEAM", "basis.test"));
    assert!(manager.remove_group_parent("team", " parent "));
    assert_eq!(manager.take_changes(), vec![None]);
    manager.flush_pending_save().unwrap();

    assert!(!manager.remove_user_node("uuid", "-basis.test"));
    assert!(!manager.remove_user_from_group("uuid", "team"));
    assert!(!manager.remove_group_node("team", "basis.test"));
    assert!(!manager.remove_group_parent("team", "parent"));
    assert!(manager.take_changes().is_empty());
    assert!(manager.pending.lock().dirty_since.is_none());
    let restored = PermissionManager::new(fixture.path());
    restored.load_from_xml().unwrap();
    assert_eq!(manager.snapshot(), restored.snapshot());
}

#[test]
fn focused_lookups_preserve_original_spelling_without_creating_entries() {
    let manager = PermissionManager::default();
    manager.add_group_node("Σ", "Rule");
    manager.add_user_to_group("Id", "ς");
    assert_eq!(manager.user_ids(), ["Id"]);
    assert_eq!(manager.group_names(), ["Σ"]);
    assert_eq!(manager.user("ID").unwrap().uuid, "Id");
    assert_eq!(manager.group("σ").unwrap().name, "Σ");
    assert!(manager.user("absent").is_none());
    assert!(manager.group("absent").is_none());
    assert_eq!(manager.user_ids(), ["Id"]);
    assert_eq!(manager.group_names(), ["Σ"]);
}
