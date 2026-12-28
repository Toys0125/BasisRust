use anyhow::Result;
use basis_protocol::{NetReader, NetWriter};
use basis_server_config::ServerConfig;

/// Persisted instance locomotion policy, with BasisVR's field mask and wire order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LocomotionPolicy {
    pub fields: u8,
    pub jump_height: f32,
    pub walk_speed: f32,
    pub run_speed: f32,
    pub gravity: f32,
    pub mode: u8,
}
impl From<&ServerConfig> for LocomotionPolicy {
    fn from(config: &ServerConfig) -> Self {
        Self {
            fields: config.locomotion_policy_fields,
            jump_height: config.locomotion_policy_jump_height,
            walk_speed: config.locomotion_policy_walk_speed,
            run_speed: config.locomotion_policy_run_speed,
            gravity: config.locomotion_policy_gravity,
            mode: config.locomotion_policy_mode,
        }
        .sanitized()
    }
}
impl LocomotionPolicy {
    pub fn sanitized(mut self) -> Self {
        fn distance(value: f32, fallback: f32) -> f32 {
            if value.is_finite() {
                value.clamp(0.0, 1000.0)
            } else {
                fallback
            }
        }
        self.fields &= 31;
        self.jump_height = distance(self.jump_height, 1.0);
        self.walk_speed = distance(self.walk_speed, 2.5);
        self.run_speed = distance(self.run_speed, 4.0);
        self.gravity = if self.gravity.is_finite() {
            self.gravity.clamp(-1000.0, 0.0)
        } else {
            -9.81
        };
        if self.mode > 2 {
            self.mode = 0;
        }
        self
    }
    pub fn write_to_config(&self, config: &mut ServerConfig) {
        let policy = self.sanitized();
        config.locomotion_policy_fields = policy.fields;
        config.locomotion_policy_jump_height = policy.jump_height;
        config.locomotion_policy_walk_speed = policy.walk_speed;
        config.locomotion_policy_run_speed = policy.run_speed;
        config.locomotion_policy_gravity = policy.gravity;
        config.locomotion_policy_mode = policy.mode;
    }
    pub fn serialize(&self, writer: &mut NetWriter) {
        writer.put_u8(self.fields);
        writer.put_f32(self.jump_height);
        writer.put_f32(self.walk_speed);
        writer.put_f32(self.run_speed);
        writer.put_f32(self.gravity);
        writer.put_u8(self.mode);
    }
    pub fn deserialize(reader: &mut NetReader<'_>) -> Result<Self> {
        Ok(Self {
            fields: reader.get_u8()?,
            jump_height: reader.get_f32()?,
            walk_speed: reader.get_f32()?,
            run_speed: reader.get_f32()?,
            gravity: reader.get_f32()?,
            mode: reader.get_u8()?,
        }
        .sanitized())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locomotion_policy_matches_basisvr_sanitization_and_wire_order() {
        let policy = LocomotionPolicy {
            fields: 255,
            jump_height: f32::NAN,
            walk_speed: -4.0,
            run_speed: 1001.0,
            gravity: f32::INFINITY,
            mode: 3,
        }
        .sanitized();
        assert_eq!(
            policy,
            LocomotionPolicy {
                fields: 31,
                jump_height: 1.0,
                walk_speed: 0.0,
                run_speed: 1000.0,
                gravity: -9.81,
                mode: 0
            }
        );
        let mut config = ServerConfig::default();
        policy.write_to_config(&mut config);
        assert_eq!(LocomotionPolicy::from(&config), policy);
        let mut writer = NetWriter::new();
        policy.serialize(&mut writer);
        assert_eq!(writer.len(), 18);
        assert_eq!(
            LocomotionPolicy::deserialize(&mut NetReader::new(writer.as_slice())).unwrap(),
            policy
        );
        assert_eq!(
            LocomotionPolicy {
                gravity: 1.0,
                ..policy
            }
            .sanitized()
            .gravity,
            0.0
        );
        assert_eq!(
            LocomotionPolicy {
                gravity: -1001.0,
                ..policy
            }
            .sanitized()
            .gravity,
            -1000.0
        );
    }
}
