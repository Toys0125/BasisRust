/// Session-only audio controls. Persistent lock flags and moderation policy
/// live directly in ServerConfig so console and remote edits have one source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GlobalState {
    pub headless_audio_off: bool,
    pub opus_packet_loss_percent: u8,
    pub opus_frame_duration_ms: u8,
    pub global_opus_bitrate: i32,
}

impl Default for GlobalState {
    fn default() -> Self {
        Self {
            headless_audio_off: false,
            opus_packet_loss_percent: 10,
            opus_frame_duration_ms: 20,
            global_opus_bitrate: 0,
        }
    }
}
