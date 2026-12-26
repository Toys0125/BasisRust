use crate::{
    normalize_identity, normalize_ip,
    persistence::{read_line_list_with_fallback, read_xml, write_line_list, write_xml},
};
use anyhow::{Context, Result};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug, Clone, Default)]
pub struct ModerationLists {
    state: Arc<RwLock<ModerationState>>,
    // Serialize candidate -> disk -> publication so concurrent mutations cannot
    // overwrite one another, while readers remain on the last committed state.
    mutation: Arc<Mutex<()>>,
    paths: Option<Arc<ModerationPaths>>,
}

#[derive(Debug, Clone, Default)]
struct ModerationState {
    banned_players: Vec<BannedPlayer>,
    muted_players: Vec<MutedPlayer>,
    whitelist: Vec<String>,
    blacklist: Vec<String>,
}

#[derive(Debug, Clone)]
struct ModerationPaths {
    banned_players: PathBuf,
    muted_players: PathBuf,
    whitelist: PathBuf,
    blacklist: PathBuf,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct BannedPlayer {
    #[serde(rename = "UUID")]
    pub uuid: String,
    #[serde(default)]
    pub banned_ip: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub has_banned_ip: bool,
    #[serde(default)]
    pub time_of_ban: String,
}

impl BannedPlayer {
    fn same_restriction(&self, other: &Self) -> bool {
        self.uuid == other.uuid
            && (uuid::Uuid::parse_str(&self.uuid).is_err()
                || (self.has_banned_ip == other.has_banned_ip
                    && (!self.has_banned_ip || self.banned_ip == other.banned_ip)))
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct MutedPlayer {
    #[serde(default, rename = "UUID")]
    pub uuid: String,
    #[serde(default)]
    pub voice_muted: bool,
    #[serde(default)]
    pub text_muted: bool,
    #[serde(default)]
    pub time_of_mute: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename = "ArrayOfBannedPlayer")]
struct BannedPlayersXml {
    #[serde(rename = "BannedPlayer", default)]
    players: Vec<BannedPlayer>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename = "ArrayOfMutedPlayer")]
struct MutedPlayersXml {
    #[serde(rename = "MutedPlayer", default)]
    players: Vec<MutedPlayer>,
}

impl ModerationLists {
    pub fn file_backed(config_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = config_dir.as_ref();
        fs::create_dir_all(dir)
            .with_context(|| format!("creating moderation directory {}", dir.display()))?;
        let lists = Self {
            paths: Some(Arc::new(ModerationPaths {
                banned_players: dir.join("banned_players.xml"),
                muted_players: dir.join("muted_players.xml"),
                whitelist: dir.join("BasisAllowList.txt"),
                blacklist: dir.join("BasisBanList.txt"),
            })),
            ..Self::default()
        };
        lists.reload()?;
        Ok(lists)
    }

    /// Reads every file before replacing state. Invalid files never discard live restrictions.
    pub fn reload(&self) -> Result<()> {
        let _mutation = self.mutation.lock();
        let Some(paths) = &self.paths else {
            return Ok(());
        };
        let mut banned_players: Vec<BannedPlayer> = Vec::new();
        for mut player in
            read_xml::<BannedPlayersXml>(&paths.banned_players, "ArrayOfBannedPlayer")?.players
        {
            player.uuid = normalize_identity(&player.uuid);
            if player.has_banned_ip {
                player.banned_ip = normalize_ip(&player.banned_ip);
            }
            // UUID aliases may carry separate IP bans. Preserve those records
            // across normalization and subsequent save/reload cycles.
            if let Some(existing) = banned_players
                .iter_mut()
                .find(|p| p.same_restriction(&player))
            {
                *existing = player;
            } else {
                banned_players.push(player);
            }
        }
        let mut muted_players: Vec<MutedPlayer> = Vec::new();
        for mut player in
            read_xml::<MutedPlayersXml>(&paths.muted_players, "ArrayOfMutedPlayer")?.players
        {
            player.uuid = normalize_identity(&player.uuid);
            if player.uuid.is_empty() || !(player.voice_muted || player.text_muted) {
                continue;
            }
            if let Some(existing) = muted_players.iter_mut().find(|p| p.uuid == player.uuid) {
                if uuid::Uuid::parse_str(&player.uuid).is_ok() {
                    // Combining spellings must not clear either restriction.
                    existing.voice_muted |= player.voice_muted;
                    existing.text_muted |= player.text_muted;
                } else {
                    *existing = player;
                }
            } else {
                muted_players.push(player);
            }
        }
        let whitelist: Vec<String> =
            read_line_list_with_fallback(&paths.whitelist, "BasisWhiteList.txt")?
                .into_iter()
                .map(|identity| normalize_identity(&identity))
                .collect();
        let blacklist: Vec<String> =
            read_line_list_with_fallback(&paths.blacklist, "BasisBlackList.txt")?
                .into_iter()
                .map(|identity| normalize_identity(&identity))
                .collect();
        // Canonical files become the write target even when migrating legacy names.
        if !paths.banned_players.exists() {
            write_xml(&paths.banned_players, &BannedPlayersXml::default())?;
        }
        if !paths.muted_players.exists() {
            write_xml(&paths.muted_players, &MutedPlayersXml::default())?;
        }
        if !paths.whitelist.exists() {
            write_line_list(&paths.whitelist, &whitelist)?;
        }
        if !paths.blacklist.exists() {
            write_line_list(&paths.blacklist, &blacklist)?;
        }
        *self.state.write() = ModerationState {
            banned_players,
            muted_players,
            whitelist,
            blacklist,
        };
        Ok(())
    }

    pub fn is_uuid_banned(&self, uuid: &str) -> bool {
        let uuid = normalize_identity(uuid);
        self.state
            .read()
            .banned_players
            .iter()
            .any(|p| p.uuid == uuid)
    }
    pub fn is_ip_banned(&self, ip: &str) -> bool {
        let ip = normalize_ip(ip);
        self.state
            .read()
            .banned_players
            .iter()
            .any(|p| p.has_banned_ip && p.banned_ip == ip)
    }
    pub fn is_whitelisted(&self, uuid: &str) -> bool {
        let uuid = normalize_identity(uuid);
        self.state.read().whitelist.iter().any(|p| p == &uuid)
    }
    pub fn is_blacklisted(&self, uuid: &str) -> bool {
        let uuid = normalize_identity(uuid);
        self.state.read().blacklist.iter().any(|p| p == &uuid)
    }
    pub fn mute_state(&self, uuid: &str) -> (bool, bool) {
        let uuid = normalize_identity(uuid);
        self.state
            .read()
            .muted_players
            .iter()
            .find(|p| p.uuid == uuid)
            .map(|p| (p.voice_muted, p.text_muted))
            .unwrap_or_default()
    }
    pub fn set_voice_mute(&self, uuid: &str, muted: bool) -> Result<()> {
        self.set_mute(uuid, true, muted)
    }
    pub fn set_text_mute(&self, uuid: &str, muted: bool) -> Result<()> {
        self.set_mute(uuid, false, muted)
    }
    fn set_mute(&self, uuid: &str, voice: bool, muted: bool) -> Result<()> {
        self.set_mute_with_persist(uuid, voice, muted, |paths, players| {
            if let Some(paths) = paths {
                write_xml(
                    &paths.muted_players,
                    &MutedPlayersXml {
                        players: players.to_vec(),
                    },
                )?;
            }
            Ok(())
        })
    }

    fn set_mute_with_persist(
        &self,
        uuid: &str,
        voice: bool,
        muted: bool,
        persist: impl FnOnce(Option<&ModerationPaths>, &[MutedPlayer]) -> Result<()>,
    ) -> Result<()> {
        anyhow::ensure!(!uuid.trim().is_empty(), "UUID invalid");
        let _mutation = self.mutation.lock();
        let uuid = normalize_identity(uuid);
        let mut players = self.state.read().muted_players.clone();
        let index = players
            .iter()
            .position(|p| p.uuid == uuid)
            .unwrap_or_else(|| {
                players.push(MutedPlayer {
                    uuid: uuid.clone(),
                    time_of_mute: utc_timestamp_string(),
                    ..MutedPlayer::default()
                });
                players.len() - 1
            });
        if voice {
            players[index].voice_muted = muted;
        } else {
            players[index].text_muted = muted;
        }
        players.retain(|p| p.voice_muted || p.text_muted);
        persist(self.paths.as_deref(), &players)?;
        self.state.write().muted_players = players;
        Ok(())
    }

    pub fn add_whitelist(&self, uuid: impl Into<String>) -> Result<()> {
        self.change_list(uuid.into(), true, true).map(|_| ())
    }
    pub fn remove_whitelist(&self, uuid: &str) -> Result<bool> {
        self.change_list(uuid.to_owned(), true, false)
    }
    pub fn add_blacklist(&self, uuid: impl Into<String>) -> Result<()> {
        self.change_list(uuid.into(), false, true).map(|_| ())
    }
    pub fn remove_blacklist(&self, uuid: &str) -> Result<bool> {
        self.change_list(uuid.to_owned(), false, false)
    }
    fn change_list(&self, uuid: String, whitelist: bool, add: bool) -> Result<bool> {
        if uuid.trim().is_empty() {
            return Ok(false);
        }
        let uuid = normalize_identity(&uuid);
        let _mutation = self.mutation.lock();
        let state = self.state.read();
        let mut values = if whitelist {
            state.whitelist.clone()
        } else {
            state.blacklist.clone()
        };
        let before = values.clone();
        if add {
            if !values.contains(&uuid) {
                values.push(uuid);
            }
        } else {
            values.retain(|p| p != &uuid);
        }
        if values == before {
            return Ok(false);
        }
        drop(state);
        if let Some(paths) = &self.paths {
            write_line_list(
                if whitelist {
                    &paths.whitelist
                } else {
                    &paths.blacklist
                },
                &values,
            )?;
        }
        let mut state = self.state.write();
        if whitelist {
            state.whitelist = values;
        } else {
            state.blacklist = values;
        }
        Ok(true)
    }

    pub fn add_ban(&self, uuid: impl Into<String>) -> Result<()> {
        self.add_ban_with_details(uuid, "", None)
    }
    pub fn add_ban_with_details(
        &self,
        uuid: impl Into<String>,
        reason: impl Into<String>,
        banned_ip: Option<String>,
    ) -> Result<()> {
        let uuid = normalize_identity(&uuid.into());
        if uuid.trim().is_empty() {
            return Ok(());
        }
        let banned_ip = banned_ip.map(|ip| normalize_ip(&ip)).unwrap_or_default();
        let player = BannedPlayer {
            uuid,
            has_banned_ip: !banned_ip.trim().is_empty(),
            banned_ip,
            reason: reason.into(),
            time_of_ban: utc_timestamp_string(),
        };
        self.change_bans(|players| {
            if let Some(existing) = players.iter_mut().find(|p| p.same_restriction(&player)) {
                *existing = player;
            } else {
                players.push(player);
            }
            true
        })
        .map(|_| ())
    }
    pub fn remove_ban(&self, uuid: &str) -> Result<bool> {
        let uuid = normalize_identity(uuid);
        self.change_bans(|players| {
            let before = players.len();
            players.retain(|p| p.uuid != uuid);
            before != players.len()
        })
    }
    pub fn add_ip_ban(&self, ip: impl Into<String>) -> Result<()> {
        let ip = normalize_ip(&ip.into());
        if ip.trim().is_empty() {
            return Ok(());
        }
        self.add_ban_with_details(format!("ip-ban:{ip}"), "IP banned", Some(ip))
    }
    pub fn remove_ip_ban(&self, ip: &str) -> Result<bool> {
        let ip = normalize_ip(ip);
        self.change_bans(|players| {
            let before = players.len();
            players.retain(|p| !(p.has_banned_ip && p.banned_ip == ip));
            before != players.len()
        })
    }
    fn change_bans(&self, change: impl FnOnce(&mut Vec<BannedPlayer>) -> bool) -> Result<bool> {
        let _mutation = self.mutation.lock();
        let mut players = self.state.read().banned_players.clone();
        if !change(&mut players) {
            return Ok(false);
        }
        if let Some(paths) = &self.paths {
            write_xml(
                &paths.banned_players,
                &BannedPlayersXml {
                    players: players.clone(),
                },
            )?;
        }
        self.state.write().banned_players = players;
        Ok(true)
    }
}

fn utc_timestamp_string() -> String {
    time::OffsetDateTime::now_utc()
        .format(
            &time::format_description::parse_borrowed::<2>(
                "[year]-[month]-[day] [hour]:[minute]:[second]",
            )
            .expect("valid timestamp format"),
        )
        .expect("UTC timestamp formats")
}

#[cfg(test)]
mod tests;
