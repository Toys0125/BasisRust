use crate::config::{
    resolve_relative_to_config, Config, RawConfig, DEFAULT_VOICE_AUDIO_FOLDER,
    DEFAULT_VOICE_FRAME_DURATION_MS, DEFAULT_VOICE_HEARING_DISTANCE,
};
use std::path::Path;
use uuid::Uuid;

#[test]
fn voice_config_defaults_are_disabled_and_conservative() {
    let config = Config::default();
    assert!(!config.voice_enabled);
    assert_eq!(config.voice_audio_folder, "audio");
    assert_eq!(config.voice_speaker_percent, 10);
    assert_eq!(config.voice_hearing_distance, 25.0);
    assert_eq!(config.voice_frame_duration_ms, 20);
}

#[test]
fn config_debug_redacts_passwords_in_parsed_and_runtime_config() {
    let raw = RawConfig {
        password: Some("server-secret".to_string()),
        avatar_password: Some("avatar-secret".to_string()),
        ..RawConfig::default()
    };
    let raw_debug = format!("{raw:?}");
    assert!(raw_debug.contains("<redacted>"));
    assert!(!raw_debug.contains("server-secret"));
    assert!(!raw_debug.contains("avatar-secret"));

    let config = Config {
        password: "server-secret".to_string(),
        avatar_password: "avatar-secret".to_string(),
        ..Config::default()
    };
    let config_debug = format!("{config:?}");
    assert!(config_debug.contains("<redacted>"));
    assert!(!config_debug.contains("server-secret"));
    assert!(!config_debug.contains("avatar-secret"));
}

#[test]
fn voice_config_parses_xml_fields() {
    let raw = quick_xml::de::from_str::<RawConfig>(
        r#"<Configuration>
                <VoiceEnabled>true</VoiceEnabled>
                <VoiceAudioFolder>samples</VoiceAudioFolder>
                <VoiceSpeakerPercent>35</VoiceSpeakerPercent>
                <VoiceHearingDistance>12.5</VoiceHearingDistance>
                <VoiceFrameDurationMs>40</VoiceFrameDurationMs>
            </Configuration>"#,
    )
    .unwrap();
    let config = Config::from_raw(raw, None).unwrap();
    assert!(config.voice_enabled);
    assert_eq!(config.voice_audio_folder, "samples");
    assert_eq!(config.voice_speaker_percent, 35);
    assert_eq!(config.voice_hearing_distance, 12.5);
    assert_eq!(config.voice_frame_duration_ms, 40);
}

#[test]
fn invalid_voice_config_values_fall_back_or_clamp() {
    let config = Config::from_raw(
        RawConfig {
            voice_speaker_percent: Some("250".to_string()),
            voice_hearing_distance: Some("NaN".to_string()),
            voice_frame_duration_ms: Some("0".to_string()),
            ..RawConfig::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(config.voice_speaker_percent, 100);
    assert_eq!(
        config.voice_hearing_distance,
        DEFAULT_VOICE_HEARING_DISTANCE
    );
    assert_eq!(
        config.voice_frame_duration_ms,
        DEFAULT_VOICE_FRAME_DURATION_MS
    );
}

#[test]
fn relative_voice_audio_folder_resolves_from_config_directory() {
    let config_path = if cfg!(windows) {
        Path::new(r"C:\work\BasisRustClient\Config.xml")
    } else {
        Path::new("/work/BasisRustClient/Config.xml")
    };
    let resolved = resolve_relative_to_config(config_path, DEFAULT_VOICE_AUDIO_FOLDER);
    assert!(Path::new(&resolved).ends_with(Path::new("BasisRustClient").join("audio")));

    let voice_path = if cfg!(windows) {
        r"C:\samples\voice"
    } else {
        "/samples/voice"
    };
    let absolute = resolve_relative_to_config(config_path, voice_path);
    assert_eq!(absolute, voice_path);
}

#[test]
fn persistence_xml_options_round_trip_and_strict_validation() {
    let path = std::path::Path::new("Config.xml");
    let parsed=Config::from_xml("<Configuration><PersistenceUploadEnabled>true</PersistenceUploadEnabled><PersistenceUploadIntervalSeconds>17</PersistenceUploadIntervalSeconds></Configuration>",path,true).unwrap();
    assert!(parsed.persistence_upload_enabled);
    assert_eq!(parsed.persistence_upload_interval_seconds, 17);
    let round = Config::from_xml(&parsed.to_pretty_xml(), path, true).unwrap();
    assert!(round.persistence_upload_enabled);
    assert_eq!(round.persistence_upload_interval_seconds, 17);
    for value in ["0", "86401", "bad"] {
        assert!(Config::from_xml(&format!("<Configuration><PersistenceUploadIntervalSeconds>{value}</PersistenceUploadIntervalSeconds></Configuration>"),path,true).is_err());
    }
    assert!(!Config::default().persistence_upload_enabled);
}

#[test]
fn strict_and_legacy_config_share_scalar_types_and_preserve_compatibility_limits() {
    let path = Path::new("config.xml");
    let valid = "<Configuration><VoiceSpeakerPercent>0</VoiceSpeakerPercent><PersistenceUploadIntervalSeconds>86400</PersistenceUploadIntervalSeconds></Configuration>";
    for strict in [false, true] {
        let config = Config::from_xml(valid, path, strict).unwrap();
        assert_eq!(config.voice_speaker_percent, 0);
        assert_eq!(config.persistence_upload_interval_seconds, 86400);
    }
    let invalid = "<Configuration><Port>private-value</Port><VoiceSpeakerPercent>255</VoiceSpeakerPercent><PersistenceUploadIntervalSeconds>0</PersistenceUploadIntervalSeconds></Configuration>";
    let error = Config::from_xml(invalid, path, true)
        .unwrap_err()
        .to_string();
    assert!(error.contains("Port"));
    assert!(!error.contains("private-value"));
    let config = Config::from_xml(invalid, path, false).unwrap();
    assert_eq!(config.port, Config::default().port);
    assert_eq!(config.voice_speaker_percent, 100);
    assert_eq!(config.persistence_upload_interval_seconds, 1);
}

#[test]
fn public_config_serde_keeps_the_flat_schema_and_skips_runtime_state() {
    let config = Config {
        additional_avatar_bytes: 5,
        ..Config::default()
    };
    let xml = quick_xml::se::to_string(&config).unwrap();
    assert!(xml.starts_with("<Configuration><Password>"));
    assert!(!xml.contains("AdditionalAvatarBytes"));
    let parsed: Config = quick_xml::de::from_str(&xml).unwrap();
    assert_eq!(parsed.to_pretty_xml(), config.to_pretty_xml());
    assert_eq!(parsed.additional_avatar_bytes, 0);
}

#[test]
fn strict_config_reports_file_and_invalid_present_field() {
    let path = Path::new("test-config.xml");
    for (field, value) in [
        ("Port", "65536"),
        ("Port", ""),
        ("ClientCount", "-1"),
        ("AvatarLoadMode", "256"),
        ("VoiceEnabled", "yes"),
        ("VoiceSpeakerPercent", "101"),
        ("VoiceHearingDistance", "NaN"),
        ("VoiceHearingDistance", "inf"),
        ("VoiceHearingDistance", "-1"),
        ("VoiceFrameDurationMs", "0"),
    ] {
        let xml = format!("<Configuration><{field}>{value}</{field}></Configuration>");
        let error = Config::from_xml(&xml, path, true).unwrap_err().to_string();
        assert!(
            error.contains("test-config.xml") && error.contains(field),
            "{error}"
        );
        assert!(
            Config::from_xml(&xml, path, false).is_ok(),
            "legacy {field}"
        );
    }
}

#[test]
fn strict_config_rejects_malformed_documents_and_keeps_absent_defaults() {
    let path = Path::new("broken.xml");
    for xml in [
        "",
        "<Configuration>",
        "<Configuration><Port>5</Configuration>",
        "<Other/>",
        "<Configuration/><Configuration/>",
        "<Configuration/>trailing",
        "<Configuration invalid=unquoted/>",
        "<Configuration><Password>\0</Password></Configuration>",
        "<Configuration><Password>&#1;</Password></Configuration>",
        "<Configuration bad='&#1;'/>",
        "<Configuration><Unknown>&undefined;</Unknown></Configuration>",
    ] {
        assert!(Config::from_xml(xml, path, true)
            .unwrap_err()
            .to_string()
            .contains("broken.xml"));
        assert!(Config::from_xml(xml, path, false).is_ok());
    }
    let config = Config::from_xml("<Configuration/>", path, true).unwrap();
    assert_eq!(config.password, "default_password");
    assert_eq!(config.port, 4296);
    // Preserve the accepted byte domain and zero count/port; don't invent wire enum defaults.
    let config = Config::from_xml("<Configuration><Port>0</Port><ClientCount>0</ClientCount><AvatarLoadMode>255</AvatarLoadMode></Configuration>", path, true).unwrap();
    assert_eq!(
        (config.port, config.client_count, config.avatar_load_mode),
        (0, 0, 255)
    );
}

#[test]
fn strict_config_creates_same_flat_default_file() {
    let path = std::env::temp_dir().join(format!("basis-strict-{}.xml", Uuid::new_v4()));
    let config = Config::load_or_create(&path, true).unwrap();
    let xml = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(xml, config.to_pretty_xml());
    assert!(xml.contains("<Configuration>\n  <Password>default_password</Password>"));
}
