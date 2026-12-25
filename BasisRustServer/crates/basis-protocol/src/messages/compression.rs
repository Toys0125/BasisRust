use flate2::{Decompress, FlushDecompress, Status};

pub(super) fn decompress_deflate_bounded(data: &[u8], max_bytes: usize) -> Option<Vec<u8>> {
    let mut decoder = Decompress::new(false);
    let mut output = Vec::with_capacity(max_bytes.saturating_add(1));
    let mut chunk = [0u8; 8192];

    loop {
        let input_offset = usize::try_from(decoder.total_in()).ok()?;
        let output_len =
            (max_bytes.saturating_add(1).saturating_sub(output.len())).min(chunk.len());
        if output_len == 0 {
            return None;
        }
        let before_in = decoder.total_in();
        let before_out = decoder.total_out();
        let status = decoder
            .decompress(
                &data[input_offset..],
                &mut chunk[..output_len],
                FlushDecompress::None,
            )
            .ok()?;
        let consumed = usize::try_from(decoder.total_in() - before_in).ok()?;
        let produced = usize::try_from(decoder.total_out() - before_out).ok()?;
        output.extend_from_slice(&chunk[..produced]);

        if output.len() > max_bytes {
            return None;
        }
        if status == Status::StreamEnd {
            return (usize::try_from(decoder.total_in()).ok()? == data.len()).then_some(output);
        }
        if consumed == 0 && produced == 0 {
            return None;
        }
    }
}
