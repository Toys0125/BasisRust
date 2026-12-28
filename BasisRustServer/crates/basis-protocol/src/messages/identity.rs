use super::{BasisDeserialize, BasisSerialize};
use crate::io::{NetReader, NetWriter, Result as ReadResult, WriteResult};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMetaDataMessage {
    pub player_uuid: String,
    pub player_display_name: String,
    pub player_platform: String,
}

impl BasisSerialize for ClientMetaDataMessage {
    fn serialize(&self, writer: &mut NetWriter) -> WriteResult<()> {
        write_compact_id(writer, non_empty_or_failure(&self.player_uuid))?;
        writer.put_string(non_empty_or_failure(&self.player_display_name))?;
        write_platform(writer, non_empty_or_failure(&self.player_platform))?;
        Ok(())
    }
}

impl BasisDeserialize for ClientMetaDataMessage {
    fn deserialize(reader: &mut NetReader<'_>) -> ReadResult<Self> {
        Ok(Self {
            player_uuid: read_compact_id(reader)?,
            player_display_name: reader.get_string()?,
            player_platform: read_platform(reader)?,
        })
    }
}

fn non_empty_or_failure(value: &str) -> &str {
    if value.is_empty() {
        "Failure"
    } else {
        value
    }
}

const COMPACT_ID_RAW: u8 = 0;
const COMPACT_ID_UUID: u8 = 1;
const COMPACT_ID_U64: u8 = 2;
const COMPACT_ID_HEX: u8 = 3;
const COMPACT_ID_DID_KEY: u8 = 4;
const DID_KEY_PREFIX: &str = "did:key:";

fn write_compact_id(writer: &mut NetWriter, value: &str) -> WriteResult<()> {
    if let Ok(uuid) = Uuid::parse_str(value) {
        if value.len() == 32 || value.len() == 36 {
            let format = if value.len() == 36 {
                if value.bytes().any(|b| matches!(b, b'A'..=b'F')) {
                    1
                } else {
                    0
                }
            } else if value.bytes().any(|b| matches!(b, b'A'..=b'F')) {
                3
            } else {
                2
            };
            let rendered = match format {
                1 => uuid.hyphenated().to_string().to_uppercase(),
                2 => uuid.simple().to_string(),
                3 => uuid.simple().to_string().to_uppercase(),
                _ => uuid.hyphenated().to_string(),
            };
            if rendered == value {
                writer.put_u8(COMPACT_ID_UUID);
                writer.put_u8(format);
                writer.put_bytes(&uuid.to_bytes_le());
                return Ok(());
            }
        }
    }

    if !value.is_empty() && value.len() <= 20 && value.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(parsed) = value.parse::<u64>() {
            if parsed.to_string() == value {
                writer.put_u8(COMPACT_ID_U64);
                writer.put_u64(parsed);
                return Ok(());
            }
        }
    }

    if let Some(body) = value.strip_prefix(DID_KEY_PREFIX) {
        let bytes = body.as_bytes();
        if !bytes.is_empty() && bytes.len() <= u8::MAX as usize {
            writer.put_u8(COMPACT_ID_DID_KEY);
            writer.put_u8(bytes.len() as u8);
            writer.put_bytes(bytes);
            return Ok(());
        }
    }

    let is_hex = !value.is_empty()
        && value.len() <= 510
        && value.len().is_multiple_of(2)
        && value.bytes().all(|b| b.is_ascii_hexdigit());
    if is_hex {
        let has_upper = value.bytes().any(|b| matches!(b, b'A'..=b'F'));
        let has_lower = value.bytes().any(|b| matches!(b, b'a'..=b'f'));
        if !(has_upper && has_lower) {
            let mut bytes = Vec::with_capacity(value.len() / 2);
            for chunk in value.as_bytes().as_chunks::<2>().0 {
                let pair = std::str::from_utf8(chunk).expect("hex is ASCII");
                bytes.push(u8::from_str_radix(pair, 16).expect("validated hex"));
            }
            writer.put_u8(COMPACT_ID_HEX);
            writer.put_u8(u8::from(has_upper));
            writer.put_u8(bytes.len() as u8);
            writer.put_bytes(&bytes);
            return Ok(());
        }
    }

    writer.put_u8(COMPACT_ID_RAW);
    writer.put_string(value)?;
    Ok(())
}

fn read_compact_id(reader: &mut NetReader<'_>) -> ReadResult<String> {
    match reader.get_u8()? {
        COMPACT_ID_UUID => {
            let format = reader.get_u8()?;
            let raw: [u8; 16] = reader.get_bytes(16)?.try_into().expect("length checked");
            let uuid = Uuid::from_bytes_le(raw);
            Ok(match format {
                1 => uuid.hyphenated().to_string().to_uppercase(),
                2 => uuid.simple().to_string(),
                3 => uuid.simple().to_string().to_uppercase(),
                _ => uuid.hyphenated().to_string(),
            })
        }
        COMPACT_ID_U64 => Ok(reader.get_u64()?.to_string()),
        COMPACT_ID_HEX => {
            let upper = reader.get_u8()? & 1 != 0;
            let len = reader.get_u8()? as usize;
            let bytes = reader.get_bytes(len)?;
            let alphabet = if upper {
                b"0123456789ABCDEF"
            } else {
                b"0123456789abcdef"
            };
            let mut out = String::with_capacity(len * 2);
            for &byte in bytes {
                out.push(alphabet[(byte >> 4) as usize] as char);
                out.push(alphabet[(byte & 0x0f) as usize] as char);
            }
            Ok(out)
        }
        COMPACT_ID_DID_KEY => {
            let len = reader.get_u8()? as usize;
            let body = String::from_utf8_lossy(reader.get_bytes(len)?).into_owned();
            Ok(format!("{DID_KEY_PREFIX}{body}"))
        }
        _ => reader.get_string(),
    }
}

const KNOWN_PLATFORMS: &[&str] = &[
    "WindowsPlayer",
    "WindowsEditor",
    "WindowsServer",
    "OSXPlayer",
    "OSXEditor",
    "OSXServer",
    "LinuxPlayer",
    "LinuxEditor",
    "LinuxServer",
    "Android",
    "IPhonePlayer",
    "VisionOS",
    "WebGLPlayer",
    "PS4",
    "PS5",
    "XboxOne",
    "GameCoreXboxOne",
    "GameCoreXboxSeries",
    "Switch",
    "tvOS",
    "WSAPlayerX86",
    "WSAPlayerX64",
    "WSAPlayerARM",
    "EmbeddedLinuxArm64",
    "EmbeddedLinuxArm32",
    "EmbeddedLinuxX64",
    "EmbeddedLinuxX86",
    "QNXArm32",
    "QNXArm64",
    "QNXX64",
    "QNXX86",
    "Stadia",
    "CloudRendering",
    "LinuxHeadlessSimulation",
    "Lumin",
    "Headless",
];

fn write_platform(writer: &mut NetWriter, value: &str) -> WriteResult<()> {
    if let Some(index) = KNOWN_PLATFORMS.iter().position(|known| *known == value) {
        writer.put_u8((index + 1) as u8);
    } else {
        writer.put_u8(0);
        writer.put_string(value)?;
    }
    Ok(())
}

fn read_platform(reader: &mut NetReader<'_>) -> ReadResult<String> {
    let tag = reader.get_u8()?;
    if tag == 0 {
        return reader.get_string();
    }
    Ok(KNOWN_PLATFORMS
        .get(tag as usize - 1)
        .copied()
        .unwrap_or("")
        .to_owned())
}

#[cfg(test)]
mod tests;
