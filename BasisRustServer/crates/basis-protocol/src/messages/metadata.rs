use super::{
    compression::decompress_deflate_bounded, BasisDeserialize, BasisSerialize,
    ClientMetaDataMessage,
};
use crate::io::{NetReadError, NetReader, NetWriter, Result as ReadResult, WriteResult};
use crate::permissions;
use flate2::{write::DeflateEncoder, Compression};
use std::io::Write;

#[derive(Debug, Clone, PartialEq)]
pub struct ServerMetaDataMessage {
    pub client_meta_data_message: ClientMetaDataMessage,
    pub sync_interval: i32,
    pub base_multiplier: i32,
    pub increase_rate: f32,
    pub slowest_send_rate: f32,
    pub peer_limit: i32,
    pub allowed_permissions: Vec<String>,
    pub denied_permissions: Vec<String>,
    pub uplink_delta_enabled: bool,
    pub image_share_egress_megabits_per_second: i32,
    pub image_pickup_range_meters: f32,
}

impl BasisSerialize for ServerMetaDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        self.client_meta_data_message.serialize(writer)?;
        writer.put_i32(self.sync_interval);
        writer.put_i32(self.base_multiplier);
        writer.put_f32(self.increase_rate);
        writer.put_f32(self.slowest_send_rate);
        writer.put_i32(self.peer_limit);
        let (bitset, extras) =
            encode_permission_wire(&self.allowed_permissions, &self.denied_permissions);
        writer.put_bytes_with_length(&bitset)?;
        writer.put_u16_count(extras.len())?;
        if !extras.is_empty() {
            writer.put_bytes_with_length(&compress_permission_extras(&extras))?;
        }
        writer.put_u8(u8::from(self.uplink_delta_enabled));
        writer.put_i32(self.image_share_egress_megabits_per_second);
        writer.put_f32(self.image_pickup_range_meters);
        Ok(())
    }
}

impl BasisDeserialize for ServerMetaDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        let client_meta_data_message = ClientMetaDataMessage::deserialize(reader)?;
        let sync_interval = reader.get_i32()?;
        let base_multiplier = reader.get_i32()?;
        let increase_rate = reader.get_f32()?;
        let slowest_send_rate = reader.get_f32()?;
        let peer_limit = reader.get_i32()?;
        let (allowed_permissions, denied_permissions) = read_permissions(reader)?;
        let uplink_delta_enabled = reader.get_bool()?;
        // Legacy metadata can end after delta negotiation. An extension, when
        // present, must contain the entire scalar before the next one starts.
        let image_share_egress_megabits_per_second = if reader.remaining() == 0 {
            0
        } else {
            reader.get_i32()?
        };
        let image_pickup_range_meters = if reader.remaining() == 0 {
            0.0
        } else {
            reader.get_f32()?
        };
        Ok(Self {
            client_meta_data_message,
            sync_interval,
            base_multiplier,
            increase_rate,
            slowest_send_rate,
            peer_limit,
            allowed_permissions,
            denied_permissions,
            uplink_delta_enabled,
            image_share_egress_megabits_per_second,
            image_pickup_range_meters,
        })
    }
}

const PERMISSION_WIRE_NODES: &[&str] = &[
    permissions::nodes::ALL,
    permissions::nodes::SERVER_STATS,
    permissions::nodes::RESOURCE_LOAD_WORLD,
    permissions::nodes::RESOURCE_UNLOAD_WORLD,
    permissions::nodes::RESOURCE_LOAD_PROP,
    permissions::nodes::RESOURCE_UNLOAD_PROP,
    permissions::nodes::RESOURCE_LOAD_AVATAR,
    permissions::nodes::RESOURCE_UNLOAD_AVATAR,
    permissions::nodes::OWNERSHIP_TRANSFER,
    permissions::nodes::OWNERSHIP_REMOVE,
    permissions::nodes::OWNERSHIP_GET,
    permissions::nodes::CONTENT_SHARE_DELETE,
    permissions::nodes::CONTENT_SHARE_CREATE,
    permissions::nodes::PROTECTION,
    permissions::nodes::CONFIGURATION_EDITOR,
    permissions::nodes::PLAYER_MODERATION,
    permissions::nodes::MODERATION_BAN,
    permissions::nodes::MODERATION_KICK,
    permissions::nodes::MODERATION_IP_BAN,
    permissions::nodes::MODERATION_UNBAN,
    permissions::nodes::MODERATION_UNBAN_IP,
    permissions::nodes::MODERATION_MESSAGE,
    permissions::nodes::MODERATION_MESSAGE_ALL,
    permissions::nodes::MODERATION_TELEPORT,
    permissions::nodes::MODERATION_ANNOUNCE,
    permissions::nodes::PERMISSIONS_VIEW,
    permissions::nodes::PERMISSIONS_EDIT,
    permissions::nodes::MODERATION_HEADLESS_AUDIO,
];

fn encode_permission_wire(allowed: &[String], denied: &[String]) -> (Vec<u8>, Vec<String>) {
    let mut bitset = vec![0u8; (PERMISSION_WIRE_NODES.len() + 7) >> 3];
    let mut extras = Vec::new();
    let has_wildcard = allowed.iter().any(|node| node == permissions::nodes::ALL);

    for node in allowed {
        if let Some(index) = permission_wire_index(node) {
            bitset[index >> 3] |= 1 << (index & 7);
        } else {
            extras.push(node.clone());
        }
    }
    if has_wildcard {
        for index in 0..PERMISSION_WIRE_NODES.len() {
            bitset[index >> 3] |= 1 << (index & 7);
        }
    }
    for node in denied {
        if let Some(index) = permission_wire_index(node) {
            bitset[index >> 3] &= !(1 << (index & 7));
        }
    }
    (bitset, extras)
}

fn permission_wire_index(node: &str) -> Option<usize> {
    PERMISSION_WIRE_NODES
        .iter()
        .position(|known| known.eq_ignore_ascii_case(node))
}

fn read_permissions(reader: &mut NetReader<'_>) -> ReadResult<(Vec<String>, Vec<String>)> {
    let bits = reader.get_bytes_with_length()?;
    let enabled = |index: usize| {
        bits.get(index / 8)
            .is_some_and(|b| b & (1 << (index % 8)) != 0)
    };
    let mut allowed = Vec::new();
    let mut denied = Vec::new();
    // The wire carries effective grants only. Under a wildcard, missing
    // grants must remain explicit denies when the message is re-encoded.
    let wildcard = enabled(0);
    for (index, &node) in PERMISSION_WIRE_NODES.iter().enumerate() {
        if wildcard && !enabled(index) {
            denied.push(node.to_owned());
        } else if enabled(index) && (!wildcard || index == 0) {
            allowed.push(node.to_owned());
        }
    }
    let count = usize::from(reader.get_u16()?);
    if count != 0 {
        let extras = decompress_permission_extras(reader.get_bytes_with_length()?, count);
        if extras.len() != count {
            return Err(NetReadError::InvalidData("permission extras"));
        }
        allowed.extend(extras);
    }
    Ok((allowed, denied))
}

fn compress_permission_extras(extras: &[String]) -> Vec<u8> {
    let raw = extras.join("\0").into_bytes();
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    if encoder.write_all(&raw).is_ok() {
        if let Ok(deflated) = encoder.finish() {
            if deflated.len() < raw.len() {
                let mut out = Vec::with_capacity(1 + deflated.len());
                out.push(1);
                out.extend_from_slice(&deflated);
                return out;
            }
        }
    }
    let mut out = Vec::with_capacity(1 + raw.len());
    out.push(0);
    out.extend_from_slice(&raw);
    out
}

pub fn decompress_permission_extras(data: &[u8], expected_count: usize) -> Vec<String> {
    const MAX_DECOMPRESSED_BYTES: usize = 1024 * 1024;
    if data.is_empty() || expected_count == 0 {
        return Vec::new();
    }
    let raw = if data[0] == 1 {
        let Some(output) = decompress_deflate_bounded(&data[1..], MAX_DECOMPRESSED_BYTES) else {
            return Vec::new();
        };
        output
    } else {
        if data.len().saturating_sub(1) > MAX_DECOMPRESSED_BYTES {
            return Vec::new();
        }
        data[1..].to_vec()
    };
    let extras: Vec<String> = String::from_utf8_lossy(&raw)
        .split('\0')
        .take(expected_count.saturating_add(1))
        .map(str::to_string)
        .collect();
    if extras.len() != expected_count {
        return Vec::new();
    }
    extras
}

#[cfg(test)]
mod tests;
