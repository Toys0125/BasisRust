//! CPU fallback and GPU boundary corrections use the same captured policy.
use basis_protocol::{avatar::BitQuality, channels};

#[inline(always)]
pub(crate) fn distance_sq_position<const N: usize>(receiver: [f32; N], sender: [f32; N]) -> f32 {
    // GPU positions are padded to four floats for storage buffer alignment.
    const { assert!(N >= 3) }
    let dx = receiver[0] - sender[0];
    let dy = receiver[1] - sender[1];
    let dz = receiver[2] - sender[2];
    dx * dx + dy * dy + dz * dz
}

#[cfg(feature = "gpu")]
pub(crate) const DECISION_VALUE_MASK: u16 = 0x03ff;
#[cfg(feature = "gpu")]
pub(crate) const DECISION_CORRECTION_FLAG: u16 = 0x0400;
#[cfg(feature = "gpu")]
pub(crate) const DECISION_INVALID_FLAG: u16 = 0x0800;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ReductionPolicy {
    pub base_interval_ms: i32,
    pub base_multiplier: f32,
    pub increase_rate: f32,
    pub high_distance_sq: f32,
    pub medium_distance_sq: f32,
    pub low_distance_sq: f32,
}

impl PartialEq for ReductionPolicy {
    fn eq(&self, other: &Self) -> bool {
        self.base_interval_ms == other.base_interval_ms
            && [
                self.base_multiplier,
                self.increase_rate,
                self.high_distance_sq,
                self.medium_distance_sq,
                self.low_distance_sq,
            ]
            .map(f32::to_bits)
                == [
                    other.base_multiplier,
                    other.increase_rate,
                    other.high_distance_sq,
                    other.medium_distance_sq,
                    other.low_distance_sq,
                ]
                .map(f32::to_bits)
    }
}
impl Eq for ReductionPolicy {}

#[cfg(test)]
impl Default for ReductionPolicy {
    fn default() -> Self {
        Self {
            base_interval_ms: 20,
            base_multiplier: 1.0,
            increase_rate: 0.005,
            high_distance_sq: 100.0,
            medium_distance_sq: 400.0,
            low_distance_sq: 1600.0,
        }
    }
}

impl ReductionPolicy {
    #[cfg(feature = "gpu")]
    pub fn validate(&self) -> bool {
        (1..=i32::MAX - 2048).contains(&self.base_interval_ms)
            && [
                self.base_multiplier,
                self.increase_rate,
                self.high_distance_sq,
                self.medium_distance_sq,
                self.low_distance_sq,
            ]
            .iter()
            .all(|v| v.is_finite())
            && self.base_multiplier >= 0.0
            && self.increase_rate >= 0.0
            && (self.increase_rate == 0.0 || self.increase_rate >= f32::MIN_POSITIVE)
    }

    #[inline(always)]
    pub fn decide(&self, distance_sq: f32) -> ReductionDecision {
        let quality = if distance_sq <= self.high_distance_sq {
            BitQuality::High
        } else if distance_sq <= self.medium_distance_sq {
            BitQuality::Medium
        } else if distance_sq <= self.low_distance_sq {
            BitQuality::Low
        } else {
            BitQuality::VeryLow
        };
        let raw = (self.base_interval_ms as f32
            * (self.base_multiplier + distance_sq * self.increase_rate)) as i32;
        let interval_byte = channels::encode_avatar_interval_byte(raw, self.base_interval_ms);
        ReductionDecision {
            quality: quality as u8,
            interval_byte,
            interval_ms: self.interval_ms(interval_byte),
        }
    }

    #[inline]
    fn interval_ms(&self, byte: u8) -> u64 {
        channels::decode_avatar_interval_ms(byte, self.base_interval_ms).max(1) as u64
    }

    #[cfg(any(feature = "gpu", test))]
    pub fn interval_table(&self) -> [u64; 256] {
        std::array::from_fn(|byte| self.interval_ms(byte as u8))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReductionDecision {
    pub quality: u8,
    pub interval_byte: u8,
    pub interval_ms: u64,
}

#[cfg(any(feature = "gpu", test))]
impl ReductionDecision {
    pub fn packed(self) -> u16 {
        (u16::from(self.quality) << 8) | u16::from(self.interval_byte)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decisions_match_quality_and_interval_boundaries() {
        for (base, multiplier, rate) in [
            (1, 1.0, 0.005),
            (20, 1.0, 0.005),
            (47, 0.25, 0.017),
            (i32::MAX - 2048, 1.0, 0.0000001),
        ] {
            let policy = ReductionPolicy {
                base_interval_ms: base,
                base_multiplier: multiplier,
                increase_rate: rate,
                ..ReductionPolicy::default()
            };
            let intervals = policy.interval_table();
            for distance in [
                0.0_f32,
                100.0,
                400.0,
                1600.0,
                1990.0,
                2000.0,
                2060.0,
                2180.0,
                8540.0,
                1.0e30,
                f32::INFINITY,
            ] {
                for actual in [
                    f32::from_bits(distance.to_bits().saturating_sub(1)),
                    distance,
                    f32::from_bits(distance.to_bits().saturating_add(1)),
                ] {
                    let decision = policy.decide(actual);
                    let expected_quality = [100.0, 400.0, 1600.0]
                        .into_iter()
                        .filter(|threshold| actual <= *threshold)
                        .count() as u8;
                    let raw = (base as f32 * (multiplier + actual * rate)) as i32;
                    let byte = channels::encode_avatar_interval_byte(raw, base);
                    let milliseconds =
                        channels::decode_avatar_interval_ms(byte, base).max(1) as u64;
                    assert_eq!(decision.quality, expected_quality);
                    assert_eq!(decision.interval_byte, byte);
                    assert_eq!(decision.interval_ms, milliseconds);
                    assert_eq!(
                        decision.packed(),
                        (u16::from(expected_quality) << 8) | u16::from(byte)
                    );
                    assert_eq!(intervals[byte as usize], milliseconds);
                }
            }
        }
    }
}
