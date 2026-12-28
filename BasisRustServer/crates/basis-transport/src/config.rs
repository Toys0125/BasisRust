//! Transport-only bootstrap settings. The server checks application-specific
//! limits such as the minimum MTU for storage replies.
use std::io;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct TransportConfig {
    pub ping_interval: i32,
    pub disconnect_timeout: i32,
    pub mtu_override: i32,
    pub mtu_discovery: bool,
    pub enable_statistics: bool,
    pub enable_extended_statistics: bool,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            ping_interval: 1500,
            disconnect_timeout: 30000,
            mtu_override: 0,
            mtu_discovery: true,
            enable_statistics: true,
            enable_extended_statistics: false,
        }
    }
}

impl TransportConfig {
    pub fn validate(&self) -> io::Result<()> {
        let error = if self.ping_interval <= 0 {
            "PingInterval must be positive"
        } else if self.disconnect_timeout <= 0 {
            "DisconnectTimeout must be positive"
        } else if self.mtu_override != 0 && !(21..=1432).contains(&self.mtu_override) {
            // A window ACK occupies 21 bytes. The C# receive pool tops out at 1432.
            "MtuOverride must be zero (automatic) or between 21 and 1432 bytes"
        } else {
            return Ok(());
        };
        Err(io::Error::new(io::ErrorKind::InvalidInput, error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timing_and_packet_size_are_validated_at_the_transport_boundary() {
        let defaults = TransportConfig::default();
        for mtu in [-1, 0, 20, 21, 1432, 1433] {
            let config = TransportConfig {
                mtu_override: mtu,
                ..defaults
            };
            assert_eq!(config.validate().is_ok(), matches!(mtu, 0 | 21 | 1432));
        }
        for invalid in [
            TransportConfig {
                ping_interval: -1,
                ..defaults
            },
            TransportConfig {
                disconnect_timeout: 0,
                ..defaults
            },
        ] {
            assert_eq!(
                invalid.validate().unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }
}
