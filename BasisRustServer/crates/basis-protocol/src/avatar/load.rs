use anyhow::Result;
use flate2::{write::DeflateEncoder, Compression};
use std::io::Write;

use crate::NetWriter;

const POSIT_SCALE_BITS: i32 = 16;
const POSIT_SCALE_EXPONENT_BITS: i32 = 1;
const POSIT_SCALE_USEED_SHIFT: i32 = 1 << POSIT_SCALE_EXPONENT_BITS;

pub fn encode_avatar_network_load(url: &str, unlock_password: &str) -> Result<Vec<u8>> {
    encode_avatar_network_load_inner(url, unlock_password, None)
}

/// Encode the current client format, including its optional content version tag.
pub fn encode_avatar_network_load_with_version(
    url: &str,
    unlock_password: &str,
    version: &str,
) -> Result<Vec<u8>> {
    encode_avatar_network_load_inner(url, unlock_password, Some(version))
}

fn encode_avatar_network_load_inner(
    url: &str,
    unlock_password: &str,
    version: Option<&str>,
) -> Result<Vec<u8>> {
    let mut raw = NetWriter::with_capacity(url.len() + unlock_password.len() + 6);
    raw.put_raw_len_string(url)?;
    raw.put_raw_len_string(unlock_password)?;
    if let Some(version) = version {
        raw.put_raw_len_string(version)?;
    }
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&raw.into_vec())?;
    Ok(encoder.finish()?)
}

pub fn compress_scale(scale: f32) -> u16 {
    if !scale.is_finite() || scale <= 0.0 {
        return 0;
    }

    let max_scale = decompress_scale(0x7fff);
    let scale = scale.min(max_scale);
    let remaining_bits = POSIT_SCALE_BITS - 1;
    let k = (scale.log2() / POSIT_SCALE_USEED_SHIFT as f32).floor() as i32;
    let useed_power = 2.0f32.powi(k * POSIT_SCALE_USEED_SHIFT);
    let mut normalized = scale / useed_power;

    let mut exponent = 0u32;
    if normalized >= 2.0 {
        exponent = 1;
        normalized *= 0.5;
    }

    let mut fraction = (normalized - 1.0).clamp(0.0, 1.0);
    let mut payload = 0u32;
    let mut bit = remaining_bits - 1;

    if k >= 0 {
        let ones = k + 1;
        for _ in 0..ones {
            if bit < 0 {
                break;
            }
            payload |= 1u32 << bit;
            bit -= 1;
        }
        if bit >= 0 {
            bit -= 1;
        }
    } else {
        bit -= -k;
        if bit >= 0 {
            payload |= 1u32 << bit;
            bit -= 1;
        }
    }

    if bit >= 0 {
        if exponent != 0 {
            payload |= 1u32 << bit;
        }
        bit -= 1;
    }

    while bit >= 0 {
        fraction *= 2.0;
        if fraction >= 1.0 {
            payload |= 1u32 << bit;
            fraction -= 1.0;
        }
        bit -= 1;
    }

    let truncated = payload as u16;
    let rounded_up = if truncated < 0x7fff {
        truncated + 1
    } else {
        truncated
    };
    let lower = decompress_scale(truncated);
    let upper = decompress_scale(rounded_up);
    if (upper - scale).abs() < (scale - lower).abs() {
        rounded_up
    } else {
        truncated
    }
}

pub fn decompress_scale(mut value: u16) -> f32 {
    if value == 0 {
        return 0.0;
    }

    if value & 0x8000 != 0 {
        value = (!value).wrapping_add(1);
    }

    let raw = value as u32;
    let mut bit = POSIT_SCALE_BITS - 2;
    let regime_sign = ((raw >> bit) & 1) != 0;
    let mut run_length = 0i32;
    while bit >= 0 && (((raw >> bit) & 1) != 0) == regime_sign {
        run_length += 1;
        bit -= 1;
    }
    if bit >= 0 {
        bit -= 1;
    }

    let k = if regime_sign {
        run_length - 1
    } else {
        -run_length
    };
    let mut exponent = 0i32;
    if bit >= 0 {
        exponent = ((raw >> bit) & 1) as i32;
        bit -= 1;
    }

    let mut fraction = 1.0f32;
    let mut fraction_bit = 0.5f32;
    while bit >= 0 {
        if ((raw >> bit) & 1) != 0 {
            fraction += fraction_bit;
        }
        fraction_bit *= 0.5;
        bit -= 1;
    }

    2.0f32.powi(k * POSIT_SCALE_USEED_SHIFT + exponent) * fraction
}

#[cfg(test)]
mod tests;
