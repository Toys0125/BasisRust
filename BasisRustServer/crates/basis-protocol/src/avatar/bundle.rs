use anyhow::{Context, Result};
use lz4_flex::{block, decompress};
use std::cell::RefCell;

use crate::{
    avatar_bundle_dictionary, channels::DELTA_AVATAR as DELTA_CHANNEL, NetReader, NetWriter,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvatarBundleItem {
    pub original_channel: u8,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
pub struct AvatarBundleSlice<'a> {
    pub original_channel: u8,
    pub payload: &'a [u8],
    pub interval_patch: Option<(usize, u8)>,
}

pub fn encode_avatar_bundle(items: &[AvatarBundleItem]) -> Result<Vec<u8>> {
    let slices = items
        .iter()
        .map(|item| AvatarBundleSlice {
            original_channel: item.original_channel,
            payload: &item.payload,
            interval_patch: None,
        })
        .collect::<Vec<_>>();
    encode_avatar_bundle_slices(&slices)
}

pub fn encode_avatar_bundle_slices(items: &[AvatarBundleSlice<'_>]) -> Result<Vec<u8>> {
    Ok(try_encode_avatar_bundle_slices(items)?.bytes)
}

#[derive(Debug, Clone)]
pub struct EncodedAvatarBundle {
    pub bytes: Vec<u8>,
    pub raw_len: usize,
    pub compressed_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AvatarBundleCompression {
    Lz4,
    ZstdDictionary { level: i32 },
}

pub const AVATAR_BUNDLE_DICTIONARY_GENERATION: u8 = avatar_bundle_dictionary::GENERATION;

const BUNDLE_CODEC_LZ4: u8 = 0;
const BUNDLE_CODEC_ZSTD_DICTIONARY: u8 = 1;
const BUNDLE_CODEC_MASK: u8 = 0x07;
const BUNDLE_DICTIONARY_SHIFT: u8 = 3;
const BUNDLE_ZSTD_WINDOW_LOG: u32 = 17;
const MAX_GROUP_ROWS: usize = u8::MAX as usize;
const SMALL_DELTA_ROWS: usize = 16;

pub fn try_encode_avatar_bundle_slices(
    items: &[AvatarBundleSlice<'_>],
) -> Result<EncodedAvatarBundle> {
    try_encode_avatar_bundle_slices_with_compression(items, AvatarBundleCompression::Lz4)
}

pub fn try_encode_avatar_bundle_slices_with_compression(
    items: &[AvatarBundleSlice<'_>],
    compression: AvatarBundleCompression,
) -> Result<EncodedAvatarBundle> {
    BUNDLE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        let BundleScratch {
            raw,
            compressed,
            indices,
        } = &mut *scratch;
        raw.clear();
        build_bundle_raw(raw, indices, items)?;
        let (flags, compressed_len) = match compression {
            AvatarBundleCompression::Lz4 => {
                let dst = compression_buffer(compressed, block::get_maximum_output_size(raw.len()));
                let written =
                    block::compress_into(raw, dst).context("compressing LZ4 avatar bundle")?;
                (BUNDLE_CODEC_LZ4, written)
            }
            AvatarBundleCompression::ZstdDictionary { level } => {
                let dst = compression_buffer(compressed, zstd_safe::compress_bound(raw.len()));
                let written = compress_avatar_bundle_zstd(raw, level, dst)?;
                let flags = BUNDLE_CODEC_ZSTD_DICTIONARY
                    | (avatar_bundle_dictionary::GENERATION << BUNDLE_DICTIONARY_SHIFT);
                (flags, written)
            }
        };
        let mut frame = NetWriter::with_capacity(compressed_len + 3);
        frame.put_u8(flags);
        frame.put_u16(raw.len() as u16);
        frame.put_bytes(&compressed[..compressed_len]);
        Ok(EncodedAvatarBundle {
            bytes: frame.into_vec(),
            raw_len: raw.len(),
            compressed_len,
        })
    })
}

#[derive(Default)]
struct BundleScratch {
    raw: Vec<u8>,
    // A worker only uses one codec per frame. Reuse the larger high-water
    // mark across codec and level changes until the thread cache is cleared.
    compressed: Vec<u8>,
    indices: Vec<u16>,
}

fn compression_buffer(buffer: &mut Vec<u8>, bound: usize) -> &mut [u8] {
    if buffer.len() < bound {
        buffer.resize(bound, 0);
    }
    &mut buffer[..bound]
}

thread_local! {
    static BUNDLE_SCRATCH: RefCell<BundleScratch> = RefCell::default();
}

fn build_bundle_raw(
    raw: &mut Vec<u8>,
    indices: &mut Vec<u16>,
    items: &[AvatarBundleSlice<'_>],
) -> Result<()> {
    let Some(first) = items.first() else {
        return Ok(());
    };
    let mut homogeneous = true;
    let mut content_len = 0usize;
    for item in items {
        anyhow::ensure!(
            item.payload.len() <= u16::MAX as usize,
            "bundle item payload too large"
        );
        content_len += 2 + item.payload.len();
        anyhow::ensure!(
            content_len <= u16::MAX as usize,
            "bundle raw payload too large"
        );
        homogeneous &= item.original_channel == first.original_channel;
    }
    if homogeneous {
        let raw_len = content_len + 2 * items.len().div_ceil(MAX_GROUP_ROWS);
        anyhow::ensure!(raw_len <= u16::MAX as usize, "bundle raw payload too large");
        raw.reserve(raw_len);
        for chunk in items.chunks(MAX_GROUP_ROWS) {
            write_bundle_group(raw, first.original_channel, chunk.len(), |i| chunk[i]);
        }
        return Ok(());
    }

    // Stable counting sort. Indices fit in u16 since every entry needs two raw length bytes.
    let mut counts = [0u16; 256];
    for item in items {
        counts[usize::from(item.original_channel)] += 1;
    }
    let groups: usize = counts
        .iter()
        .map(|&count| usize::from(count).div_ceil(MAX_GROUP_ROWS))
        .sum();
    let raw_len = content_len + 2 * groups;
    anyhow::ensure!(raw_len <= u16::MAX as usize, "bundle raw payload too large");
    raw.reserve(raw_len);
    let mut cursors = [0u16; 256];
    let mut offset = 0;
    for (&count, cursor) in counts.iter().zip(&mut cursors) {
        *cursor = offset;
        offset += count;
    }
    let mut stack = [0u16; 64];
    let ordered = if items.len() <= stack.len() {
        &mut stack[..items.len()]
    } else {
        indices.resize(items.len(), 0);
        indices.as_mut_slice()
    };
    for (index, item) in items.iter().enumerate() {
        let cursor = &mut cursors[usize::from(item.original_channel)];
        ordered[usize::from(*cursor)] = index as u16;
        *cursor += 1;
    }
    let mut groups = &ordered[..];
    for (channel, &count) in counts.iter().enumerate() {
        if count == 0 {
            continue;
        }
        let (members, remaining) = groups.split_at(usize::from(count));
        groups = remaining;
        for chunk in members.chunks(MAX_GROUP_ROWS) {
            write_bundle_group(raw, channel as u8, chunk.len(), |i| {
                items[usize::from(chunk[i])]
            });
        }
    }
    Ok(())
}

fn write_bundle_group<'a>(
    raw: &mut Vec<u8>,
    channel: u8,
    count: usize,
    item: impl Fn(usize) -> AvatarBundleSlice<'a>,
) {
    debug_assert!(count <= MAX_GROUP_ROWS);
    raw.extend_from_slice(&[channel, count as u8]);
    if channel != DELTA_CHANNEL {
        for i in 0..count {
            let len = item(i).payload.len();
            raw.extend_from_slice(&(len as u16).to_le_bytes());
        }
        for i in 0..count {
            let entry = item(i);
            let begin = raw.len();
            raw.extend_from_slice(entry.payload);
            if let Some((offset, value)) = entry
                .interval_patch
                .filter(|&(offset, _)| offset < entry.payload.len())
            {
                raw[begin + offset] = value;
            }
        }
        return;
    }

    if count <= SMALL_DELTA_ROWS {
        write_delta_group::<SMALL_DELTA_ROWS>(raw, count, item);
    } else {
        write_delta_group::<MAX_GROUP_ROWS>(raw, count, item);
    }
}

// Keep the full 255-row stack frame out of the small-group and non-delta
// paths. Both sizes use the same rectangular prefix and ragged tail.
#[inline(never)]
fn write_delta_group<'a, const N: usize>(
    raw: &mut Vec<u8>,
    count: usize,
    item: impl Fn(usize) -> AvatarBundleSlice<'a>,
) {
    let mut min_len = usize::MAX;
    let mut max_len = 0;
    let mut total_payload = 0usize;
    let mut payloads: [&'a [u8]; N] = [&[]; N];
    let mut patches = [None; N];
    for i in 0..count {
        let entry = item(i);
        let len = entry.payload.len();
        payloads[i] = entry.payload;
        // build_bundle_raw validated each length as u16. A valid offset
        // therefore fits in u16 too, keeping patch storage small for large runs.
        patches[i] = entry
            .interval_patch
            .filter(|&(offset, _)| offset < len)
            .map(|(offset, value)| (offset as u16, value));
        raw.extend_from_slice(&(len as u16).to_le_bytes());
        min_len = min_len.min(len);
        max_len = max_len.max(len);
        total_payload += len;
    }
    if total_payload == 0 {
        return;
    }

    let begin = raw.len();
    raw.resize(begin + total_payload, 0);
    let out = &mut raw[begin..begin + total_payload];
    let payloads = &payloads[..count];
    let mut pos = min_len * count;

    // Write the rectangular prefix column-by-column sequentially into `out`.
    for (column, dest) in out[..pos].chunks_exact_mut(count).enumerate() {
        for (byte, payload) in dest.iter_mut().zip(payloads) {
            *byte = payload[column];
        }
    }
    let mut has_tail_patch = false;
    for row in 0..count {
        if let Some((column, value)) = patches[row] {
            let column = usize::from(column);
            if column < min_len {
                out[column * count + row] = value;
            } else {
                has_tail_patch = true;
            }
        }
    }

    if min_len < max_len {
        // Track only rows with bytes remaining beyond `min_len`, compacting as short rows end.
        let mut active = [0u8; N];
        let mut active_len = 0usize;
        for (row, payload) in payloads.iter().enumerate() {
            if payload.len() > min_len {
                active[active_len] = row as u8;
                active_len += 1;
            }
        }
        for column in min_len..max_len {
            let mut next_active = 0usize;
            for idx in 0..active_len {
                let row = usize::from(active[idx]);
                let payload = payloads[row];
                let byte = if has_tail_patch {
                    match patches[row] {
                        Some((patch_col, value)) if usize::from(patch_col) == column => value,
                        _ => payload[column],
                    }
                } else {
                    payload[column]
                };
                out[pos] = byte;
                pos += 1;
                if column + 1 < payload.len() {
                    active[next_active] = row as u8;
                    next_active += 1;
                }
            }
            active_len = next_active;
        }
    }
    debug_assert_eq!(pos, total_payload);
}

struct AvatarBundleZstdContext {
    level: i32,
    context: zstd_safe::CCtx<'static>,
}

impl AvatarBundleZstdContext {
    fn new(level: i32) -> Result<Self> {
        use zstd_safe::{CParameter, FrameFormat};

        let mut context = zstd_safe::CCtx::try_create()
            .ok_or_else(|| anyhow::anyhow!("creating avatar bundle zstd context failed"))?;
        context
            .set_parameter(CParameter::CompressionLevel(level))
            .map_err(|code| zstd_error("setting zstd compression level", code))?;
        context
            .set_parameter(CParameter::ContentSizeFlag(false))
            .map_err(|code| zstd_error("disabling zstd content-size flag", code))?;
        context
            .set_parameter(CParameter::ChecksumFlag(false))
            .map_err(|code| zstd_error("disabling zstd checksum", code))?;
        context
            .set_parameter(CParameter::DictIdFlag(false))
            .map_err(|code| zstd_error("disabling zstd dictionary id", code))?;
        context
            .set_parameter(CParameter::WindowLog(BUNDLE_ZSTD_WINDOW_LOG))
            .map_err(|code| zstd_error("setting zstd window log", code))?;
        context
            .set_parameter(CParameter::Format(FrameFormat::Magicless))
            .map_err(|code| zstd_error("setting magicless zstd format", code))?;
        context
            .load_dictionary(avatar_bundle_dictionary::bytes())
            .map_err(|code| zstd_error("loading avatar bundle zstd dictionary", code))?;

        Ok(Self { level, context })
    }

    fn compress(&mut self, raw: &[u8], dst: &mut [u8]) -> Result<usize> {
        use zstd_safe::ResetDirective;

        // Reset only the frame session. zstd-safe guarantees that this preserves both the
        // parameters and the loaded dictionary for the next independent frame.
        self.context
            .reset(ResetDirective::SessionOnly)
            .map_err(|code| zstd_error("resetting avatar bundle zstd session", code))?;
        self.context
            .compress2(dst, raw)
            .map_err(|code| zstd_error("compressing avatar bundle with zstd", code))
    }
}

thread_local! {
    // Rayon may call this compressor on multiple workers. Each worker owns one context, so
    // compression stays lock-free and retained native workspace is bounded by worker count.
    static AVATAR_BUNDLE_ZSTD_CONTEXT: RefCell<Option<AvatarBundleZstdContext>> = const { RefCell::new(None) };
    static AVATAR_BUNDLE_ZSTD_DECODER: RefCell<Option<zstd_safe::DCtx<'static>>> = const { RefCell::new(None) };
}

/// Drop this thread's avatar bundle scratch and Zstandard encoder and decoder workspaces.
///
/// Called during settled idle-memory reclamation after burst caches have been
/// pruned. The next encode or decode creates a fresh context as needed.
pub fn clear_current_thread_avatar_bundle_zstd_context() {
    BUNDLE_SCRATCH.with_borrow_mut(|scratch| *scratch = BundleScratch::default());
    AVATAR_BUNDLE_ZSTD_CONTEXT.with_borrow_mut(|cached| *cached = None);
    AVATAR_BUNDLE_ZSTD_DECODER.with_borrow_mut(|cached| *cached = None);
}

fn compress_avatar_bundle_zstd(raw: &[u8], level: i32, dst: &mut [u8]) -> Result<usize> {
    AVATAR_BUNDLE_ZSTD_CONTEXT.with(|cached| {
        let mut cached = cached.borrow_mut();
        if cached.as_ref().is_none_or(|context| context.level != level) {
            *cached = Some(AvatarBundleZstdContext::new(level)?);
        }
        cached
            .as_mut()
            .expect("avatar bundle zstd context initialized")
            .compress(raw, dst)
    })
}

fn zstd_error(operation: &str, code: usize) -> anyhow::Error {
    anyhow::anyhow!("{operation}: {}", zstd_safe::get_error_name(code))
}

pub fn decode_avatar_bundle(bytes: &[u8]) -> Result<Vec<AvatarBundleItem>> {
    anyhow::ensure!(bytes.len() >= 3, "bundle header too short");
    let flags = bytes[0];
    let codec = flags & BUNDLE_CODEC_MASK;
    let dictionary_generation = flags >> BUNDLE_DICTIONARY_SHIFT;
    let raw_len = u16::from_le_bytes([bytes[1], bytes[2]]) as usize;
    let raw = match codec {
        BUNDLE_CODEC_LZ4 => {
            anyhow::ensure!(
                dictionary_generation == 0,
                "LZ4 bundle has dictionary generation"
            );
            decompress(&bytes[3..], raw_len).context("decompressing LZ4 bundle")?
        }
        BUNDLE_CODEC_ZSTD_DICTIONARY => {
            anyhow::ensure!(
                dictionary_generation == avatar_bundle_dictionary::GENERATION,
                "unsupported avatar bundle dictionary generation {dictionary_generation}"
            );
            decompress_avatar_bundle_zstd(&bytes[3..], raw_len)?
        }
        _ => anyhow::bail!("unsupported bundle codec {codec}"),
    };
    anyhow::ensure!(raw.len() == raw_len, "bundle raw length mismatch");

    let mut reader = NetReader::new(&raw);
    let mut items = Vec::new();
    // A group count is a byte. Reuse the length table across groups.
    let mut lengths = [0u16; MAX_GROUP_ROWS];
    while reader.remaining() > 0 {
        let channel = reader.get_u8()?;
        let count = reader.get_u8()? as usize;
        anyhow::ensure!(count > 0, "bundle group has zero entries");
        let lengths = &mut lengths[..count];
        let mut body_total = 0usize;
        for slot in lengths.iter_mut() {
            let len = reader.get_u16()?;
            anyhow::ensure!(len > 0, "bundle entry has zero length");
            body_total = body_total.saturating_add(usize::from(len));
            *slot = len;
        }
        anyhow::ensure!(
            body_total <= reader.remaining(),
            "bundle bodies exceed group data"
        );

        items.reserve(count);
        if channel != DELTA_CHANNEL || count == 1 {
            for &len in lengths.iter() {
                items.push(AvatarBundleItem {
                    original_channel: channel,
                    payload: reader.get_bytes(usize::from(len))?.to_vec(),
                });
            }
        } else {
            let data = reader.get_bytes(body_total)?;
            read_delta_group(&mut items, lengths, data);
        }
    }
    Ok(items)
}

fn read_delta_group(items: &mut Vec<AvatarBundleItem>, lengths: &[u16], data: &[u8]) {
    // Lengths are positive and sum to data.len(). Up to the shortest row
    // every column has the same stride, so read each row directly in order.
    let count = lengths.len();
    let min_len = usize::from(*lengths.iter().min().expect("non-empty delta group"));
    let (prefix, tail) = data.split_at(count * min_len);
    let start = items.len();
    for (row, &len) in lengths.iter().enumerate() {
        let mut payload = Vec::with_capacity(usize::from(len));
        payload.extend(prefix[row..].iter().step_by(count).copied());
        items.push(AvatarBundleItem {
            original_channel: DELTA_CHANNEL,
            payload,
        });
    }
    if tail.is_empty() {
        return;
    }

    // Each subsequent column contains one byte for each unfinished row.
    let mut active = Vec::with_capacity(count);
    for (item, &len) in items[start..].iter_mut().zip(lengths) {
        if usize::from(len) > min_len {
            active.push((&mut item.payload, usize::from(len)));
        }
    }
    let mut bytes = tail.iter();
    while active.len() > 1 {
        active.retain_mut(|(payload, len)| {
            payload.push(*bytes.next().expect("validated delta group length"));
            payload.len() < *len
        });
    }
    if let [(payload, _)] = active.as_mut_slice() {
        payload.extend_from_slice(bytes.as_slice());
    }
}

fn new_avatar_bundle_zstd_decoder() -> Result<zstd_safe::DCtx<'static>> {
    use zstd_safe::{DCtx, DParameter, FrameFormat};

    let mut context = DCtx::try_create()
        .ok_or_else(|| anyhow::anyhow!("creating avatar bundle zstd decoder failed"))?;
    context
        .set_parameter(DParameter::Format(FrameFormat::Magicless))
        .map_err(|code| zstd_error("setting magicless zstd decode format", code))?;
    context
        .load_dictionary(avatar_bundle_dictionary::bytes())
        .map_err(|code| zstd_error("loading avatar bundle zstd dictionary for decode", code))?;
    Ok(context)
}

fn decompress_avatar_bundle_zstd(compressed: &[u8], raw_len: usize) -> Result<Vec<u8>> {
    // Each one-shot decode starts a new frame but keeps the magicless format
    // and dictionary, including after an invalid frame.
    AVATAR_BUNDLE_ZSTD_DECODER.with_borrow_mut(|cached| {
        let context = match cached {
            Some(context) => context,
            None => cached.insert(new_avatar_bundle_zstd_decoder()?),
        };
        let mut raw = vec![0u8; raw_len];
        let written = context
            .decompress(&mut raw[..], compressed)
            .map_err(|code| zstd_error("decompressing avatar bundle with zstd", code))?;
        anyhow::ensure!(written == raw_len, "zstd bundle raw length mismatch");
        Ok(raw)
    })
}

#[cfg(test)]
mod tests;
