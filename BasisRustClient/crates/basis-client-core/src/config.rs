use crate::{observer_session::ObserverSession, strict_config};
use anyhow::anyhow;
use anyhow::{Context, Result};
use basis_protocol::application::{DEFAULT_COMPANY_NAME, DEFAULT_PRODUCT_NAME};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

pub(crate) const DEFAULT_VOICE_AUDIO_FOLDER: &str = "audio";
pub(crate) const DEFAULT_VOICE_SPEAKER_PERCENT: u8 = 10;
pub(crate) const DEFAULT_VOICE_HEARING_DISTANCE: f32 = 25.0;
pub(crate) const DEFAULT_VOICE_FRAME_DURATION_MS: u64 = 20;
pub(crate) const MAX_UNITY_VOICE_FRAME_DURATION_MS: u64 = 40;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename = "Configuration", rename_all = "PascalCase")]
pub struct Config {
    #[serde(skip)]
    pub(crate) client_settings: crate::environment::ClientSettings,
    pub password: String,
    pub ip: String,
    pub port: u16,
    pub client_count: usize,
    pub company_name: String,
    pub product_name: String,
    pub avatar_password: String,
    pub avatar_url: String,
    pub avatar_load_mode: u8,
    pub persistence_upload_enabled: bool,
    pub persistence_upload_interval_seconds: u64,
    #[serde(skip)]
    pub(crate) persistence_session: Option<Arc<crate::persistence::PersistenceSession>>,
    pub voice_enabled: bool,
    pub voice_audio_folder: String,
    pub voice_speaker_percent: u8,
    pub voice_hearing_distance: f32,
    pub voice_frame_duration_ms: u64,
    #[serde(skip)]
    pub observe_avatar_csv: Option<PathBuf>,
    #[serde(skip)]
    pub avatar_observe_radius: f32,
    #[serde(skip)]
    pub avatar_observe_expected_peers: usize,
    #[serde(skip)]
    pub observe_avatar_start_file: Option<PathBuf>,
    #[serde(skip)]
    pub observe_avatar_window: Duration,
    #[serde(skip)]
    pub(crate) observer_session: Option<Arc<ObserverSession>>,
    #[serde(skip)]
    pub additional_avatar_bytes: u8,
    #[serde(skip)]
    pub(crate) scene_session: Option<Arc<crate::scene::SceneSession>>,
    #[serde(skip)]
    pub(crate) image_benchmark: Option<Arc<crate::image_benchmark::ImageBenchmarkSession>>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("password", &"<redacted>")
            .field("ip", &self.ip)
            .field("port", &self.port)
            .field("client_count", &self.client_count)
            .field("company_name", &self.company_name)
            .field("product_name", &self.product_name)
            .field("avatar_password", &"<redacted>")
            .field("avatar_url", &self.avatar_url)
            .field("avatar_load_mode", &self.avatar_load_mode)
            .field(
                "persistence_upload_enabled",
                &self.persistence_upload_enabled,
            )
            .field(
                "persistence_upload_interval_seconds",
                &self.persistence_upload_interval_seconds,
            )
            .field("voice_enabled", &self.voice_enabled)
            .field("voice_audio_folder", &self.voice_audio_folder)
            .field("voice_speaker_percent", &self.voice_speaker_percent)
            .field("voice_hearing_distance", &self.voice_hearing_distance)
            .field("voice_frame_duration_ms", &self.voice_frame_duration_ms)
            .finish_non_exhaustive()
    }
}

#[derive(Default, Deserialize)]
#[serde(rename = "Configuration", rename_all = "PascalCase")]
pub(crate) struct RawConfig {
    pub(crate) password: Option<String>,
    pub(crate) ip: Option<String>,
    pub(crate) port: Option<String>,
    pub(crate) client_count: Option<String>,
    pub(crate) company_name: Option<String>,
    pub(crate) product_name: Option<String>,
    pub(crate) avatar_password: Option<String>,
    pub(crate) avatar_url: Option<String>,
    pub(crate) avatar_load_mode: Option<String>,
    pub(crate) persistence_upload_enabled: Option<String>,
    pub(crate) persistence_upload_interval_seconds: Option<String>,
    pub(crate) voice_enabled: Option<String>,
    pub(crate) voice_audio_folder: Option<String>,
    pub(crate) voice_speaker_percent: Option<String>,
    pub(crate) voice_hearing_distance: Option<String>,
    pub(crate) voice_frame_duration_ms: Option<String>,
}

impl std::fmt::Debug for RawConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawConfig")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("ip", &self.ip)
            .field("port", &self.port)
            .field("client_count", &self.client_count)
            .field("company_name", &self.company_name)
            .field("product_name", &self.product_name)
            .field(
                "avatar_password",
                &self.avatar_password.as_ref().map(|_| "<redacted>"),
            )
            .field("avatar_url", &self.avatar_url)
            .field("avatar_load_mode", &self.avatar_load_mode)
            .field(
                "persistence_upload_enabled",
                &self.persistence_upload_enabled,
            )
            .field(
                "persistence_upload_interval_seconds",
                &self.persistence_upload_interval_seconds,
            )
            .field("voice_enabled", &self.voice_enabled)
            .field("voice_audio_folder", &self.voice_audio_folder)
            .field("voice_speaker_percent", &self.voice_speaker_percent)
            .field("voice_hearing_distance", &self.voice_hearing_distance)
            .field("voice_frame_duration_ms", &self.voice_frame_duration_ms)
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            client_settings: Default::default(),
            password: "default_password".to_string(),
            ip: "localhost".to_string(),
            port: 4296,
            client_count: 250,
            company_name: DEFAULT_COMPANY_NAME.to_string(),
            product_name: DEFAULT_PRODUCT_NAME.to_string(),
            avatar_password: "N/A".to_string(),
            avatar_url: "LoadingAvatar".to_string(),
            avatar_load_mode: 1,
            persistence_upload_enabled: false,
            persistence_upload_interval_seconds: 30,
            persistence_session: None,
            voice_enabled: false,
            voice_audio_folder: DEFAULT_VOICE_AUDIO_FOLDER.to_string(),
            voice_speaker_percent: DEFAULT_VOICE_SPEAKER_PERCENT,
            voice_hearing_distance: DEFAULT_VOICE_HEARING_DISTANCE,
            voice_frame_duration_ms: DEFAULT_VOICE_FRAME_DURATION_MS,
            observe_avatar_csv: None,
            avatar_observe_radius: 40.0,
            avatar_observe_expected_peers: 9,
            observe_avatar_start_file: None,
            observe_avatar_window: Duration::from_secs(60),
            observer_session: None,
            additional_avatar_bytes: 0,
            scene_session: None,
            image_benchmark: None,
        }
    }
}

impl Config {
    pub fn load_or_create(path: &Path, strict: bool) -> Result<Self> {
        if !path.exists() {
            let config = Self::default();
            let xml = config.to_pretty_xml();
            std::fs::write(path, xml)?;
            info!("created default config at {}", path.display());
            return Ok(config);
        }

        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Self::from_xml(&text, path, strict)
    }

    pub(crate) fn from_xml(text: &str, path: &Path, strict: bool) -> Result<Self> {
        if strict {
            strict_config::validate_xml(text, path)?;
        }
        match quick_xml::de::from_str::<RawConfig>(text) {
            Ok(raw) => Self::from_raw(raw, strict.then_some(path)),
            Err(err) if strict => Err(anyhow!("config {}: malformed XML: {err}", path.display())),
            Err(err) => {
                warn!(
                    "failed to parse config {}, using defaults: {err}",
                    path.display()
                );
                Ok(Self::default())
            }
        }
    }

    pub(crate) fn from_raw(raw: RawConfig, strict_path: Option<&Path>) -> Result<Self> {
        let defaults = Self::default();
        let fields = ScalarParser { strict_path };
        Ok(Self {
            password: raw
                .password
                .filter(|s| !s.is_empty())
                .unwrap_or(defaults.password),
            ip: raw.ip.filter(|s| !s.is_empty()).unwrap_or(defaults.ip),
            port: fields.parse(
                raw.port,
                defaults.port,
                "Port",
                "an integer from 0 to 65535",
                |_| true,
            )?,
            client_count: fields.parse(
                raw.client_count,
                defaults.client_count,
                "ClientCount",
                "a nonnegative client count",
                |_| true,
            )?,
            company_name: raw.company_name.unwrap_or(defaults.company_name),
            product_name: raw.product_name.unwrap_or(defaults.product_name),
            avatar_password: raw
                .avatar_password
                .filter(|s| !s.is_empty())
                .unwrap_or(defaults.avatar_password),
            avatar_url: raw
                .avatar_url
                .filter(|s| !s.is_empty())
                .unwrap_or(defaults.avatar_url),
            avatar_load_mode: fields.parse(
                raw.avatar_load_mode,
                defaults.avatar_load_mode,
                "AvatarLoadMode",
                "an integer from 0 to 255",
                |_| true,
            )?,
            persistence_upload_enabled: fields.parse(
                raw.persistence_upload_enabled,
                defaults.persistence_upload_enabled,
                "PersistenceUploadEnabled",
                "true or false",
                |_| true,
            )?,
            persistence_upload_interval_seconds: fields
                .parse(
                    raw.persistence_upload_interval_seconds,
                    defaults.persistence_upload_interval_seconds,
                    "PersistenceUploadIntervalSeconds",
                    "an integer from 1 to 86400",
                    |v| (1..=86400).contains(&v),
                )?
                .clamp(1, 86400),
            voice_enabled: fields.parse(
                raw.voice_enabled,
                defaults.voice_enabled,
                "VoiceEnabled",
                "true or false",
                |_| true,
            )?,
            voice_audio_folder: raw
                .voice_audio_folder
                .filter(|s| !s.is_empty())
                .unwrap_or(defaults.voice_audio_folder),
            voice_speaker_percent: fields
                .parse(
                    raw.voice_speaker_percent,
                    defaults.voice_speaker_percent,
                    "VoiceSpeakerPercent",
                    "an integer from 0 to 100",
                    |v| v <= 100,
                )?
                .min(100),
            voice_hearing_distance: sanitize_voice_distance(fields.parse(
                raw.voice_hearing_distance,
                defaults.voice_hearing_distance,
                "VoiceHearingDistance",
                "a finite nonnegative distance",
                |v| v.is_finite() && v >= 0.0,
            )?),
            voice_frame_duration_ms: sanitize_voice_frame_duration(fields.parse(
                raw.voice_frame_duration_ms,
                defaults.voice_frame_duration_ms,
                "VoiceFrameDurationMs",
                "a positive integer duration in milliseconds",
                |v| v > 0,
            )?),
            ..defaults
        })
    }

    pub(crate) fn to_pretty_xml(&self) -> String {
        format!(
            "<Configuration>\n  <Password>{}</Password>\n  <Ip>{}</Ip>\n  <Port>{}</Port>\n  <ClientCount>{}</ClientCount>\n  <CompanyName>{}</CompanyName>\n  <ProductName>{}</ProductName>\n  <AvatarPassword>{}</AvatarPassword>\n  <AvatarUrl>{}</AvatarUrl>\n  <AvatarLoadMode>{}</AvatarLoadMode>\n  <PersistenceUploadEnabled>{}</PersistenceUploadEnabled>\n  <PersistenceUploadIntervalSeconds>{}</PersistenceUploadIntervalSeconds>\n  <VoiceEnabled>{}</VoiceEnabled>\n  <VoiceAudioFolder>{}</VoiceAudioFolder>\n  <VoiceSpeakerPercent>{}</VoiceSpeakerPercent>\n  <VoiceHearingDistance>{}</VoiceHearingDistance>\n  <VoiceFrameDurationMs>{}</VoiceFrameDurationMs>\n</Configuration>\n",
            escape_xml(&self.password),
            escape_xml(&self.ip),
            self.port,
            self.client_count,
            escape_xml(&self.company_name),
            escape_xml(&self.product_name),
            escape_xml(&self.avatar_password),
            escape_xml(&self.avatar_url),
            self.avatar_load_mode,
            self.persistence_upload_enabled,
            self.persistence_upload_interval_seconds,
            self.voice_enabled,
            escape_xml(&self.voice_audio_folder),
            self.voice_speaker_percent,
            self.voice_hearing_distance,
            self.voice_frame_duration_ms
        )
    }
}

pub(crate) fn sanitize_voice_distance(value: f32) -> f32 {
    if value.is_finite() && value >= 0.0 {
        value
    } else {
        warn!(
            "invalid voice hearing distance {value}; using default {}",
            DEFAULT_VOICE_HEARING_DISTANCE
        );
        DEFAULT_VOICE_HEARING_DISTANCE
    }
}

pub(crate) fn sanitize_voice_frame_duration(value: u64) -> u64 {
    if value > 0 {
        value
    } else {
        warn!(
            "invalid voice frame duration {value}; using default {}ms",
            DEFAULT_VOICE_FRAME_DURATION_MS
        );
        DEFAULT_VOICE_FRAME_DURATION_MS
    }
}

pub(crate) fn resolve_relative_to_config(config_path: &Path, configured_path: &str) -> String {
    let path = PathBuf::from(configured_path);
    if path.is_absolute() {
        return path.to_string_lossy().to_string();
    }
    let base = config_path.parent().unwrap_or_else(|| Path::new("."));
    base.join(path).to_string_lossy().to_string()
}

pub(crate) fn escape_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Missing fields always inherit defaults. Strict mode rejects empty or
/// out-of-range values before the compatibility clamps in `from_raw`.
struct ScalarParser<'a> {
    strict_path: Option<&'a Path>,
}

impl ScalarParser<'_> {
    fn parse<T: std::str::FromStr + Copy>(
        &self,
        value: Option<String>,
        default: T,
        field: &str,
        expected: &str,
        valid: impl FnOnce(T) -> bool,
    ) -> Result<T> {
        let Some(text) = value else {
            return Ok(default);
        };
        if let Ok(value) = text.parse::<T>() {
            if self.strict_path.is_none() || valid(value) {
                return Ok(value);
            }
        }
        // A supplied value can contain credentials. Name only the field.
        if let Some(path) = self.strict_path {
            return Err(anyhow!(
                "config {}: invalid {field}; expected {expected}",
                path.display()
            ));
        }
        if !text.is_empty() {
            warn!("invalid config field {field}; using default");
        }
        Ok(default)
    }
}
