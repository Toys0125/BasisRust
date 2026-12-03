pub const SERVER_VERSION: u16 = 59;
pub const OLDEST_CLIENT_VERSION: u16 = 58;
pub const SHARE_ASK_VERSION: u16 = 59;
pub const PASSWORD_RECORDS_VERSION: u16 = 57;
pub const CAPABILITY_BATCHED_OWNERSHIP: u8 = 1;
pub const CAPABILITY_PROTECTION_SETTINGS: u8 = 2;
pub const CAPABILITY_DIRECT_CAMERA_PIP: u8 = 4;
pub fn accepts_client(version: u16) -> bool {
    (OLDEST_CLIENT_VERSION..=SERVER_VERSION).contains(&version)
}
/// Old server login format: nonce-only DID signature, no encrypted uplink.
pub const LEGACY_SERVER_VERSION: u16 = 55;
pub const LITENETLIB_PROTOCOL_ID: i32 = 14;
