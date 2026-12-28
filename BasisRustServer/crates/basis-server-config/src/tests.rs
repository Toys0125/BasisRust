use super::*;
use std::{
    io::Write,
    time::{SystemTime, UNIX_EPOCH},
};

#[test]
fn fixed_mtu_supports_maximum_storage_get_reply() {
    let mut config = super::ServerConfig {
        mtu_override: 512,
        ..super::ServerConfig::default()
    };
    assert!(config.validate_transport().is_err());
    config.mtu_override = 522;
    assert!(config.validate_transport().is_err());
    config.mtu_override = 523;
    assert!(config.validate_transport().is_ok());
    config.storage_enabled = false;
    config.mtu_override = 21;
    assert!(config.validate_transport().is_ok());
}

#[test]
fn benchmark_fixtures_load_without_rewriting_frozen_config() {
    let fixtures = [
        include_str!("../../../../docs/performance/fixtures/avatar-cpu-only-server.xml"),
        include_str!("../../../../docs/performance/fixtures/avatar-1500-server.xml"),
    ];
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("basis-benchmark-config-{unique}"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.xml");
    for fixture in fixtures {
        std::fs::write(&path, fixture).unwrap();
        super::ServerConfig::load_or_create(&path).unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            fixture,
            "startup must preserve the benchmark's byte-for-byte config provenance"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn startup_only_fields_reject_live_edits_without_mutating_config() {
    let mut config = super::ServerConfig {
        use_auth: false,
        ..super::ServerConfig::default()
    };
    let before = config.clone();
    for (field, value) in [
        ("StorageEnabled", "false"),
        ("storagebackend", "sql"),
        ("StorageConnectionString", "postgres://test"),
        ("StorageSqlTable", "other"),
        ("PingInterval", "50"),
        ("DisconnectTimeout", "3000"),
        ("mtuoverride", "900"),
        ("MtuDiscovery", "false"),
    ] {
        let error = config.set_live_field(field, value).unwrap_err();
        assert!(error.to_string().contains("restart"));
        assert_eq!(config, before);
    }
    config
        .set_live_field("StorageMaxBytesPerPlayer", "4096")
        .unwrap();
    assert_eq!(config.storage_max_bytes_per_player, 4096);
    config
        .set_live_field("StorageMaxTotalMegabytes", "32")
        .unwrap();
    assert_eq!(config.storage_max_total_megabytes, 32);
    config.set_field("StorageBackend", "sql").unwrap();
    assert_eq!(
        config.storage_backend, "sql",
        "offline/startup edits remain supported"
    );
}

#[test]
fn live_auth_edits_reject_invalid_transitions_without_mutating_saved_settings() {
    let mut config = ServerConfig {
        use_auth: false,
        ..ServerConfig::default()
    };
    for password in ["", " \t "] {
        config.set_live_field("Password", password).unwrap();
        let before = config.clone();
        assert!(config.set_live_field("useauth", "true").is_err());
        assert_eq!(config, before);
    }

    config
        .set_live_field("Password", "live-test-password")
        .unwrap();
    config.set_live_field("UseAuth", "true").unwrap();
    for password in ["", " \t "] {
        let before = config.clone();
        assert!(config.set_live_field("password", password).is_err());
        assert_eq!(config, before);
    }

    let dir = std::env::temp_dir().join(format!("basis-live-auth-{}", uuid::Uuid::new_v4()));
    let path = dir.join("config.xml");
    config.save(&path).unwrap();
    let restored = ServerConfig::load_or_create(&path).unwrap();
    restored.validate_auth().unwrap();
    assert!(restored.use_auth);
    assert_eq!(restored.password, "live-test-password");

    config.set_live_field("UseAuth", "false").unwrap();
    config.set_live_field("Password", "").unwrap();
    config.validate_auth().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn basisvr_restriction_modes_and_new_policy_fields_roundtrip() {
    for (name, mode, number) in [
        ("Normal", BasisUserRestrictionMode::Normal, 0),
        ("BanList", BasisUserRestrictionMode::BanList, 1),
        ("AllowList", BasisUserRestrictionMode::AllowList, 2),
        ("RejoinOnly", BasisUserRestrictionMode::RejoinOnly, 3),
    ] {
        let xml = format!("<Configuration><BasisUserRestrictionMode>{name}</BasisUserRestrictionMode><GifsLocked>true</GifsLocked><LocomotionPolicyFields>31</LocomotionPolicyFields><LocomotionPolicyWalkSpeed>12.5</LocomotionPolicyWalkSpeed></Configuration>");
        let config: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert_eq!(config.basis_user_restriction_mode, mode);
        assert_eq!(mode as u8, number);
        assert!(config.gifs_locked);
        assert_eq!(config.locomotion_policy_fields, 31);
        assert_eq!(config.locomotion_policy_walk_speed, 12.5);
        assert_eq!(config.locomotion_policy_run_speed, 4.0);
        let saved = quick_xml::se::to_string(&config).unwrap();
        assert!(saved.contains(&format!(
            "<BasisUserRestrictionMode>{name}</BasisUserRestrictionMode>"
        )));
        assert_eq!(
            quick_xml::de::from_str::<ServerConfig>(&saved).unwrap(),
            config
        );
    }
    for (legacy, canonical) in [
        ("None", "Normal"),
        ("WhiteList", "AllowList"),
        ("BlackList", "BanList"),
    ] {
        let xml = format!("<Configuration><BasisUserRestrictionMode>{legacy}</BasisUserRestrictionMode></Configuration>");
        let config: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert_eq!(
            config
                .get_field("BasisUserRestrictionMode")
                .unwrap()
                .to_string(),
            canonical
        );
    }
}

#[test]
fn image_persistence_is_opt_in_and_roundtrips() {
    let mut config: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
    assert!(!config.keep_shared_media_on_leave);
    config
        .process_environment_overrides_with(|name| {
            (name == "KeepSharedMediaOnLeave")
                .then(|| "true".to_owned())
                .ok_or(env::VarError::NotPresent)
        })
        .unwrap();
    let xml = quick_xml::se::to_string(&config).unwrap();
    assert!(xml.contains("<KeepSharedMediaOnLeave>true</KeepSharedMediaOnLeave>"));
    let restored: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
    assert!(restored.keep_shared_media_on_leave);
}

#[test]
fn upload_budget_defaults_and_xml_environment_roundtrip() {
    assert_eq!(
        ServerConfig::default().max_upload_bytes_per_second_per_player,
        131072
    );
    let mut config: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
    assert_eq!(config.max_upload_bytes_per_second_per_player, 131072);
    config
        .process_environment_overrides_with(|name| {
            (name == "MaxUploadBytesPerSecondPerPlayer")
                .then_some("0".to_owned())
                .ok_or(env::VarError::NotPresent)
        })
        .unwrap();
    assert_eq!(config.max_upload_bytes_per_second_per_player, 0);
    let xml = quick_xml::se::to_string(&config).unwrap();
    assert!(xml.contains("<MaxUploadBytesPerSecondPerPlayer>0</MaxUploadBytesPerSecondPerPlayer>"));
    let restored: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
    assert_eq!(restored.max_upload_bytes_per_second_per_player, 0);
    assert_eq!(restored.max_scene_relay_megabits_per_second_per_player, 0);
}

#[test]
fn compact_merged_toggle_defaults_true_with_xml_and_env_roundtrip() {
    // BasisVR parity default: CompactMerged send is on unless disabled.
    assert!(ServerConfig::default().compact_merged);
    // Missing element in older config files falls back to the default.
    let config: ServerConfig =
        quick_xml::de::from_str("<Configuration><GifsLocked>true</GifsLocked></Configuration>")
            .unwrap();
    assert!(config.compact_merged);
    // Explicit BasisVR-style element disables it.
    let config: ServerConfig = quick_xml::de::from_str(
        "<Configuration><CompactMerged>false</CompactMerged></Configuration>",
    )
    .unwrap();
    assert!(!config.compact_merged);
    let mut config = ServerConfig::default();
    config
        .process_environment_overrides_with(|name| {
            (name == "CompactMerged")
                .then_some("false".to_owned())
                .ok_or(env::VarError::NotPresent)
        })
        .unwrap();
    assert!(!config.compact_merged);
    assert_eq!(
        config.get_field("CompactMerged").unwrap().to_string(),
        "false"
    );
}

#[test]
fn password_environment_precedence_and_rejection() {
    let mut config = ServerConfig {
        password: "xml-password".to_string(),
        ..ServerConfig::default()
    };
    let apply = |config: &mut ServerConfig, legacy: Option<&str>, explicit: Option<&str>| {
        config.process_environment_overrides_with(|name| {
            let value = match name {
                "Password" => legacy,
                "BASIS_SERVER_PASSWORD" => explicit,
                _ => None,
            };
            value.map(str::to_owned).ok_or(env::VarError::NotPresent)
        })
    };
    apply(&mut config, None, None).unwrap();
    assert_eq!(config.password, "xml-password");
    apply(&mut config, Some("legacy-password"), None).unwrap();
    assert_eq!(config.password, "legacy-password");
    apply(
        &mut config,
        Some("legacy-password"),
        Some(" explicit-password "),
    )
    .unwrap();
    assert_eq!(config.password, " explicit-password ");
    for (legacy, explicit) in [(Some(""), None), (None, Some(""))] {
        let error = apply(&mut config, legacy, explicit).unwrap_err();
        assert_eq!(
            error.to_string(),
            "server password environment override must not be empty"
        );
        assert_eq!(config.password, " explicit-password ");
    }
    // A higher-precedence empty override fails rather than falling back.
    assert!(apply(&mut config, Some("legacy-password"), Some("")).is_err());
    apply(&mut config, Some(""), Some("explicit-password")).unwrap();
    assert_eq!(config.password, "explicit-password");
}

#[test]
fn auth_configuration_fails_closed_and_requires_an_explicit_choice() {
    let default = ServerConfig::default();
    assert!(default.use_auth);
    assert!(default.password.is_empty());
    assert!(default.validate_auth().is_err());

    for xml in [
        "<Configuration><Password/></Configuration>",
        "<Configuration><Password>   </Password></Configuration>",
        "<Configuration/>",
    ] {
        let config: ServerConfig = quick_xml::de::from_str(xml).unwrap();
        assert!(config.validate_auth().is_err(), "XML: {xml}");
    }

    let public: ServerConfig = quick_xml::de::from_str(
        "<Configuration><UseAuth>false</UseAuth><Password/></Configuration>",
    )
    .unwrap();
    public.validate_auth().unwrap();
    let saved = quick_xml::se::to_string(&public).unwrap();
    let restored: ServerConfig = quick_xml::de::from_str(&saved).unwrap();
    assert!(!restored.use_auth);
    assert!(restored.password.is_empty());
    restored.validate_auth().unwrap();

    let explicit_default: ServerConfig = quick_xml::de::from_str(
        "<Configuration><Password>default_password</Password></Configuration>",
    )
    .unwrap();
    explicit_default.validate_auth().unwrap();

    let mut config = ServerConfig::default();
    config
        .process_environment_overrides_with(|name| match name {
            "BASIS_SERVER_PASSWORD" => Ok("".to_owned()),
            _ => Err(env::VarError::NotPresent),
        })
        .unwrap_err();
    assert!(config.password.is_empty());
    assert!(config.use_auth);
}

#[test]
fn environment_password_overrides_xml_and_public_mode_is_explicit() {
    let mut config: ServerConfig =
        quick_xml::de::from_str("<Configuration><Password>xml-secret</Password></Configuration>")
            .unwrap();
    config
        .process_environment_overrides_with(|name| match name {
            "BASIS_SERVER_PASSWORD" => Ok("environment-secret".to_owned()),
            _ => Err(env::VarError::NotPresent),
        })
        .unwrap();
    assert_eq!(config.password, "environment-secret");
    config.validate_auth().unwrap();

    let mut public: ServerConfig = quick_xml::de::from_str(
        "<Configuration><UseAuth>false</UseAuth><Password/></Configuration>",
    )
    .unwrap();
    public
        .process_environment_overrides_with(|_| Err(env::VarError::NotPresent))
        .unwrap();
    public.validate_auth().unwrap();
}

#[cfg(unix)]
#[test]
fn non_unicode_password_environment_error_is_redacted() {
    use std::os::unix::ffi::OsStringExt;
    for field in ["Password", "BASIS_SERVER_PASSWORD"] {
        let mut config = ServerConfig::default();
        let error = config
            .process_environment_overrides_with(|name| {
                if name == field {
                    Err(env::VarError::NotUnicode(std::ffi::OsString::from_vec(
                        b"private-value\xff".to_vec(),
                    )))
                } else {
                    Err(env::VarError::NotPresent)
                }
            })
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "server password environment override must be valid Unicode"
        );
        assert!(config.password.is_empty());
    }
}

#[test]
fn rust_server_defaults_are_sane() {
    let config = ServerConfig::default();
    assert_eq!(config.peer_limit, u16::MAX as i32);
    assert_eq!(config.set_port, 4296);
    assert!(config.password.is_empty());
    assert_eq!(config.config_version, ServerConfig::CURRENT_CONFIG_VERSION);
    assert_eq!(
        config.company_name,
        basis_protocol::application::DEFAULT_COMPANY_NAME
    );
    assert_eq!(
        config.product_name,
        basis_protocol::application::DEFAULT_PRODUCT_NAME
    );
    assert!(config.use_auth);
    assert!(config.use_auth_identity);
    assert!(config.nat_punch_enabled);
    assert!(config.worlds_locked);
    assert!(!config.avatars_locked);
    assert!(!config.health_include_extended_metrics);
    assert!(config.enable_avatar_bundle_zstd);
    assert!(!config.avatar_bundle_zstd_delta_bundles);
    assert_eq!(config.avatar_bundle_zstd_level, -5);
}

#[test]
fn nat_punch_defaults_on_for_existing_configs_but_preserves_explicit_opt_out() {
    let omitted: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
    assert!(omitted.nat_punch_enabled);
    let disabled: ServerConfig = quick_xml::de::from_str(
        "<Configuration><NatPunchEnabled>false</NatPunchEnabled></Configuration>",
    )
    .unwrap();
    assert!(!disabled.nat_punch_enabled);
}

#[test]
fn config_round_trips_xml() {
    let config = ServerConfig::default();
    let xml = quick_xml::se::to_string(&config).unwrap();
    assert!(xml.contains("<SetPort>4296</SetPort>"));
    assert!(xml.contains("<ServerName>Basis Server</ServerName>"));
    assert!(xml.contains("<CompanyName>Basis Unity</CompanyName>"));
    assert!(xml.contains("<ProductName>Basis Unity</ProductName>"));
    assert!(xml.contains("<BSRSMillisecondDefaultInterval>50</BSRSMillisecondDefaultInterval>"));
    assert!(xml.contains("<IPv4Address>0.0.0.0</IPv4Address>"));
    assert!(xml.contains("<EndEffectorIKDisabled>false</EndEffectorIKDisabled>"));
    assert!(xml.contains("<HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>"));
    assert!(xml.contains("<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>"));
    assert!(xml.contains("<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>"));
    assert!(xml.contains("<EnableComputeOffload>false</EnableComputeOffload>"));
    let parsed: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
    assert_eq!(parsed, config);

    // Saved user choices continue to override the new defaults.
    let explicit = xml
        .replace(
            "<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>",
            "<EnableAvatarBundleZstd>false</EnableAvatarBundleZstd>",
        )
        .replace(
            "<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>",
            "<AvatarBundleZstdLevel>-2</AvatarBundleZstdLevel>",
        )
        .replace(
            "<EnableComputeOffload>false</EnableComputeOffload>",
            "<EnableComputeOffload>true</EnableComputeOffload>",
        );
    let explicit: ServerConfig = quick_xml::de::from_str(&explicit).unwrap();
    assert!(!explicit.enable_avatar_bundle_zstd);
    assert_eq!(explicit.avatar_bundle_zstd_level, -2);
    assert!(explicit.enable_compute_offload);

    // Older configs without the fields receive the current defaults.
    let omitted = xml
        .replace("<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>", "")
        .replace("<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>", "")
        .replace("<EnableComputeOffload>false</EnableComputeOffload>", "");
    let omitted: ServerConfig = quick_xml::de::from_str(&omitted).unwrap();
    assert!(omitted.enable_avatar_bundle_zstd);
    assert_eq!(omitted.avatar_bundle_zstd_level, -5);
    assert!(!omitted.enable_compute_offload);
}

#[test]
fn dynamic_config_access_covers_current_fields() {
    let mut config = ServerConfig::default();
    assert!(config
        .field_names()
        .iter()
        .any(|name| name == "AvatarBundleZstdLevel"));
    assert_eq!(
        config
            .get_field("BSRMaxDegreeOfParallelism")
            .map(ToString::to_string)
            .as_deref(),
        Some("0")
    );
    config.set_field("AvatarBundleZstdLevel", "-2").unwrap();
    config.set_field("EnableAvatarBundleZstd", "false").unwrap();
    config.set_field("ImagePickupRangeMeters", "42.5").unwrap();
    config.set_field("CompanyName", "Custom Company").unwrap();
    config.set_field("ProductName", "Custom Product").unwrap();
    config
        .set_field("HealthIncludeExtendedMetrics", "true")
        .unwrap();
    config
        .set_field("BasisUserRestrictionMode", "blacklist")
        .unwrap();
    assert_eq!(config.avatar_bundle_zstd_level, -2);
    assert!(!config.enable_avatar_bundle_zstd);
    assert_eq!(config.image_pickup_range_meters, 42.5);
    assert_eq!(config.company_name, "Custom Company");
    assert_eq!(config.product_name, "Custom Product");
    assert!(config.health_include_extended_metrics);
    assert_eq!(
        config.basis_user_restriction_mode,
        BasisUserRestrictionMode::BlackList
    );
    assert!(config.set_field("DefinitelyNotAField", "1").is_err());
    assert!(ServerConfig::is_secret_field_name("ApiKey"));
    assert!(ServerConfig::is_secret_field_name(
        "StorageConnectionString"
    ));
    assert!(ServerConfig::is_secret_field_name("Password"));
}

#[test]
fn current_config_heals_missing_extended_metrics_field() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("basis-config-heal-test-{unique}"));
    let path = dir.join("config.xml");
    std::fs::create_dir_all(&dir).unwrap();

    let config = ServerConfig::default();
    config.save(&path).unwrap();
    let xml = std::fs::read_to_string(&path).unwrap().replace(
        "  <HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>\n",
        "",
    );
    std::fs::write(&path, xml).unwrap();

    let loaded = ServerConfig::load_or_create(&path).unwrap();
    assert!(!loaded.health_include_extended_metrics);
    let healed = std::fs::read_to_string(&path).unwrap();
    assert!(healed.contains("<HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>"));

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn legacy_config_migration_preserves_public_choice_and_requires_auth_password() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("basis-auth-migration-{unique}"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.xml");

    std::fs::write(
        &path,
        "<Configuration><ConfigVersion>16</ConfigVersion><Password/><UseAuth>false</UseAuth></Configuration>",
    )
    .unwrap();
    let public = ServerConfig::load_or_create(&path).unwrap();
    assert_eq!(public.config_version, ServerConfig::CURRENT_CONFIG_VERSION);
    public.validate_auth().unwrap();

    std::fs::write(
        &path,
        "<Configuration><ConfigVersion>16</ConfigVersion></Configuration>",
    )
    .unwrap();
    let protected = ServerConfig::load_or_create(&path).unwrap();
    assert_eq!(
        protected.config_version,
        ServerConfig::CURRENT_CONFIG_VERSION
    );
    assert!(protected.validate_auth().is_err());

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn missing_config_is_created() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("basis-config-test-{unique}"));
    let path = dir.join("config.xml");
    let config = ServerConfig::load_or_create(&path).unwrap();
    assert_eq!(config.set_port, 4296);
    assert!(path.exists());

    let xml = std::fs::read_to_string(&path).unwrap();
    assert!(xml.starts_with("<Configuration>\n"));
    assert!(xml.contains("\n  <ConfigVersion>17</ConfigVersion>\n  <PeerLimit>65535</PeerLimit>\n"));
    assert!(xml.contains(
        "\n  <CompanyName>Basis Unity</CompanyName>\n  <ProductName>Basis Unity</ProductName>\n"
    ));
    assert!(xml.ends_with("\n</Configuration>\n"));

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_save_atomically_replaces_and_reloads_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.xml");
    let mut config = ServerConfig {
        use_auth: false,
        ..ServerConfig::default()
    };
    config.save(&path).unwrap();
    config.server_name = "updated server".into();
    config.save(&path).unwrap();

    let loaded = ServerConfig::load_or_create(&path).unwrap();
    assert_eq!(loaded.server_name, "updated server");
    assert!(!loaded.use_auth);
}

#[test]
fn failed_config_write_preserves_previous_valid_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.xml");
    let previous = b"<Configuration><UseAuth>false</UseAuth></Configuration>\n";
    std::fs::write(&path, previous).unwrap();

    let error = basis_atomic_file::write_with(
        &path,
        Symlinks::Follow,
        |_file| Err(std::io::Error::other("injected config write failure")),
        basis_atomic_file::sync_directory,
    )
    .unwrap_err();

    assert!(error.to_string().contains("writing temporary file"));
    assert_eq!(std::fs::read(&path).unwrap(), previous);
    assert!(ServerConfig::load_or_create(&path)
        .unwrap()
        .validate_auth()
        .is_ok());
}

#[test]
fn directory_sync_failure_reports_uncertain_durability_after_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.xml");
    std::fs::write(&path, b"previous").unwrap();

    let error = basis_atomic_file::write_with(
        &path,
        Symlinks::Follow,
        |file| file.write_all(b"replacement"),
        |_| Err(std::io::Error::other("injected directory sync failure")),
    )
    .unwrap_err();

    assert!(error.to_string().contains("was replaced"));
    assert!(error.to_string().contains("crash durability is uncertain"));
    assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
}

#[test]
fn startup_accepts_api_auth_and_public_modes_but_api_changes_require_restart() {
    let protected = ServerConfig {
        password: "configured password".into(),
        ..ServerConfig::default()
    };
    protected.validate_startup().unwrap();

    let public = ServerConfig {
        use_auth: false,
        ..ServerConfig::default()
    };
    public.validate_startup().unwrap();

    let enabled_api = ServerConfig {
        api_enabled: true,
        use_auth: false,
        ..ServerConfig::default()
    };
    enabled_api.validate_startup().unwrap();

    let mut live = public.clone();
    assert!(live.set_live_field("ApiEnabled", "true").is_err());
    assert!(!live.api_enabled);
    for (name, value) in [
        ("ApiHost", "0.0.0.0"),
        ("ApiPort", "10668"),
        ("ApiKey", "secret"),
    ] {
        assert!(live
            .set_live_field(name, value)
            .unwrap_err()
            .to_string()
            .contains("restart"));
    }
}

#[test]
fn field_types_are_stable_across_sign_changes_and_invalid_edits() {
    let mut config = ServerConfig::default();
    for value in ["0", "-2", "1", "-5", "-2147483648"] {
        config.set_field("avatarbundlezstdlevel", value).unwrap();
        assert_eq!(
            config.avatar_bundle_zstd_level,
            value.parse::<i32>().unwrap()
        );
    }
    for (name, value) in [
        ("SetPort", "-1"),
        ("SetPort", "65536"),
        ("AvatarBundleZstdLevel", "2147483648"),
        ("ImagePickupRangeMeters", "inf"),
        ("ImagePickupRangeMeters", "1e99"),
        ("ImagePickupRangeMeters", "NaN"),
        ("UseAuth", "maybe"),
        ("CameraMetadataDisallowMask", "256"),
        ("MaxUploadBytesPerSecondPerPlayer", "-1"),
    ] {
        let previous = config.clone();
        assert!(config.set_field(name, value).is_err(), "{name} = {value}");
        assert_eq!(config, previous);
    }
}

#[test]
fn all_dynamic_fields_round_trip_without_type_inference() {
    let config = ServerConfig::default();
    let mut copy = config.clone();
    let mut seen = std::collections::HashSet::new();
    for &name in ServerConfig::FIELD_NAMES {
        assert!(seen.insert(name.to_ascii_lowercase()), "duplicate {name}");
        assert!(ServerConfig::live_edit_policy(name).is_some());
        let value = config.get_field(name).unwrap().to_string();
        copy.set_field(name, &value).unwrap();
    }
    assert_eq!(copy, config);
}

#[test]
fn environment_preserves_secret_precedence_and_legacy_ipv6_spelling() {
    let mut config = ServerConfig::default();
    config
        .process_environment_overrides_with(|name| match name {
            "ServerUuid" => Ok("server-test".into()),
            "IPv6Enabled" => Ok("false".into()),
            "BasisUserRestrictionMode" => Ok("whitelist".into()),
            "StorageConnectionString" | "BASIS_STORAGE_URL" => {
                panic!("must stay outside saved config")
            }
            _ => Err(env::VarError::NotPresent),
        })
        .unwrap();
    assert_eq!(config.server_uuid, "server-test");
    assert!(!config.ipv6_enabled);
    assert_eq!(
        config.basis_user_restriction_mode,
        BasisUserRestrictionMode::AllowList
    );
    assert!(config.storage_connection_string.is_empty());
}

#[test]
fn startup_only_settings_cannot_silently_change_active_sessions() {
    let mut config = ServerConfig {
        use_auth: false,
        ..ServerConfig::default()
    };
    let before = config.clone();
    for (field, value) in [
        ("EnableComputeOffload", "true"),
        ("ComputeDevice", "gpu"),
        ("serveruuid", "new-id"),
        ("NatPunchEnabled", "false"),
    ] {
        assert!(config
            .set_live_field(field, value)
            .unwrap_err()
            .to_string()
            .contains("restart"));
        assert_eq!(config, before);
    }
    assert_eq!(
        ServerConfig::live_edit_policy("SetPort"),
        Some(LiveEditPolicy::RestartToApply)
    );
    config.set_live_field("SetPort", "1234").unwrap();
    assert_eq!(config.set_port, 1234);
}

#[test]
fn server_and_transport_defaults_remain_in_sync() {
    assert_eq!(
        TransportConfig::from(&ServerConfig::default()),
        TransportConfig::default()
    );
    let config = ServerConfig {
        ping_interval: 50,
        disconnect_timeout: 500,
        mtu_override: 900,
        mtu_discovery: false,
        enable_statistics: false,
        health_include_extended_metrics: true,
        ..ServerConfig::default()
    };
    assert_eq!(
        TransportConfig::from(&config),
        TransportConfig {
            ping_interval: 50,
            disconnect_timeout: 500,
            mtu_override: 900,
            mtu_discovery: false,
            enable_statistics: false,
            enable_extended_statistics: true,
        }
    );
}
