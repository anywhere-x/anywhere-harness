//! M-06 estimates from the image header, without decoding pixels.

/// Estimate one token per 32 × 32 tile, rounding each axis up separately.
pub fn image_tokens(data: &[u8], mime: &str) -> Option<u64> {
    let (width, height) = image_size(data, mime)?;
    Some(u64::from(width.div_ceil(32)) * u64::from(height.div_ceil(32)))
}

/// Return the positive dimensions declared by the format's header.
/// A complete pixel stream is not required to estimate the image footprint.
pub fn image_size(data: &[u8], mime: &str) -> Option<(u32, u32)> {
    let (width, height) = match mime {
        "image/png" => {
            let header = data.first_chunk::<24>()?;
            if !header.starts_with(b"\x89PNG\r\n\x1a\n") {
                return None;
            }
            // PNG puts the IHDR width and height at fixed offsets.
            let width = u32::from_be_bytes(header[16..20].try_into().ok()?);
            let height = u32::from_be_bytes(header[20..24].try_into().ok()?);
            (width, height)
        }
        "image/gif" => {
            let header = data.first_chunk::<10>()?;
            if !header.starts_with(b"GIF8") {
                return None;
            }
            let width = u16::from_le_bytes([header[6], header[7]]);
            let height = u16::from_le_bytes([header[8], header[9]]);
            (u32::from(width), u32::from(height))
        }
        "image/jpeg" => jpeg_size(data)?,
        "image/webp" => webp_size(data)?,
        _ => return None,
    };
    (width != 0 && height != 0).then_some((width, height))
}

fn jpeg_size(data: &[u8]) -> Option<(u32, u32)> {
    let mut rest = data.strip_prefix(b"\xff\xd8")?;
    while let Some(header) = rest.first_chunk::<10>() {
        if header[0] != 0xff {
            rest = &rest[1..];
            continue;
        }
        if header[1] == 0xff {
            // T.81 B.1.1.9: any marker may be preceded by any number of fill
            // bytes 0xFF. Only the first non-0xFF byte after them is the marker.
            rest = &rest[1..];
            continue;
        }
        let marker = header[1];
        if matches!(marker, 0x01 | 0xd0..=0xd8) {
            rest = &rest[2..];
            continue;
        }
        let length = u16::from_be_bytes([header[2], header[3]]);
        if matches!(marker, 0xc0..=0xcf) && !matches!(marker, 0xc4 | 0xc8 | 0xcc) {
            // SOF includes the dimensions after the length and precision.
            let height = u16::from_be_bytes([header[5], header[6]]);
            let width = u16::from_be_bytes([header[7], header[8]]);
            return Some((u32::from(width), u32::from(height)));
        }
        rest = rest.get(2 + usize::from(length)..)?;
    }
    None
}

fn webp_size(data: &[u8]) -> Option<(u32, u32)> {
    let header = data.first_chunk::<30>()?;
    if !header.starts_with(b"RIFF") || &header[8..12] != b"WEBP" {
        return None;
    }
    match &header[12..16] {
        b"VP8 " if &header[23..26] == b"\x9d\x01\x2a" => {
            let width = u16::from_le_bytes([header[26], header[27]]) & 0x3fff;
            let height = u16::from_le_bytes([header[28], header[29]]) & 0x3fff;
            Some((u32::from(width), u32::from(height)))
        }
        b"VP8L" => {
            let bits = u32::from_le_bytes(header[21..25].try_into().ok()?);
            Some(((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1))
        }
        b"VP8X" => {
            let width = u32::from_le_bytes([header[24], header[25], header[26], 0]);
            let height = u32::from_le_bytes([header[27], header[28], header[29], 0]);
            Some((width + 1, height + 1))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{image_size, image_tokens};

    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut header = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
        header.extend(width.to_be_bytes());
        header.extend(height.to_be_bytes());
        header
    }

    fn gif(width: u16, height: u16) -> Vec<u8> {
        let mut header = b"GIF89a".to_vec();
        header.extend(width.to_le_bytes());
        header.extend(height.to_le_bytes());
        header
    }

    fn jpeg(width: u16, height: u16) -> Vec<u8> {
        // The DHT segment's payload resembles an SOF marker. Dimensions come
        // from the following actual frame, not from marker-like payload bytes.
        let mut header = b"\xff\xd8\xff\xc4\0\x06\xff\xc0\0\0\xff\xc2\0\x11\x08".to_vec();
        header.extend(height.to_be_bytes());
        header.extend(width.to_be_bytes());
        header.extend([3, 0, 0, 0, 0, 0, 0]);
        header
    }

    fn webp(tag: &[u8; 4], frame_header: &[u8; 10]) -> Vec<u8> {
        let mut data = b"RIFF\x16\0\0\0WEBP".to_vec();
        data.extend(tag);
        data.extend([10, 0, 0, 0]);
        data.extend(frame_header);
        data
    }

    #[test]
    fn png_gif_and_jpeg_use_header_dimensions_and_round_each_axis_up() {
        for (mime, data, size, tokens) in [
            ("image/png", png(1, 1), (1, 1), 1),
            ("image/png", png(32, 33), (32, 33), 2),
            ("image/gif", gif(320, 200), (320, 200), 70),
            ("image/jpeg", jpeg(800, 600), (800, 600), 475),
        ] {
            assert_eq!(image_size(&data, mime), Some(size));
            assert_eq!(image_tokens(&data, mime), Some(tokens));
        }
        assert_eq!(
            image_tokens(&png(u32::MAX, u32::MAX), "image/png"),
            Some(1 << 54)
        );
    }

    #[test]
    fn webp_canvas_dimensions_cover_all_three_frame_headers() {
        let lossy = webp(b"VP8 ", b"\0\0\0\x9d\x01\x2a\x21\xc0\x41\x80");
        let mut packed = [0; 10];
        packed[0] = 0x2f;
        packed[1..5].copy_from_slice(&(32_u32 | (64 << 14)).to_le_bytes());
        let lossless = webp(b"VP8L", &packed);
        let extended = webp(b"VP8X", b"\0\0\0\0\x20\0\0\x40\0\0");
        for data in [lossy, lossless, extended] {
            assert_eq!(image_size(&data, "image/webp"), Some((33, 65)));
            assert_eq!(image_tokens(&data, "image/webp"), Some(6));
            assert_eq!(image_tokens(&data[..29], "image/webp"), None);
        }
    }

    #[test]
    fn truncated_or_zero_dimensions_leave_the_estimate_unknown() {
        let jpeg_header = jpeg(1, 1);
        for (mime, data) in [
            ("image/png", &png(1, 1)[..23]),
            ("image/gif", &gif(1, 1)[..9]),
            ("image/jpeg", &jpeg_header[..19]),
            ("image/png", &png(0, 1)),
            ("image/gif", &gif(1, 0)),
            ("image/jpeg", &jpeg(0, 1)),
            (
                "image/webp",
                &webp(b"VP8 ", b"\0\0\0\x9d\x01\x2a\0\0\x01\0"),
            ),
            ("image/png", b"fixture bytes"),
            ("image/svg+xml", &png(1, 1)),
        ] {
            assert_eq!(image_size(data, mime), None);
            assert_eq!(image_tokens(data, mime), None);
        }
    }

    // @proves M-06
    // T.81 B.1.1.9 fill bytes before a marker must not be mistaken for the
    // marker itself: 0xFF 0xFF C0 <len> would otherwise read 0xFFC0 as the
    // segment length and skip past the frame.
    #[test]
    fn jpeg_fill_bytes_before_a_marker_do_not_hide_the_frame_dimensions() {
        for (width, height) in [(800_u16, 600_u16), (1, 1), (32, 33)] {
            let plain = jpeg(width, height);
            // One and two fill bytes before the SOF, and before the DHT.
            let mut one_fill = plain.clone();
            one_fill.splice(2..2, [0xff]);
            one_fill.splice(9..9, [0xff]);
            let mut two_fills = plain.clone();
            two_fills.splice(2..2, [0xff, 0xff]);
            two_fills.splice(9..9, [0xff, 0xff]);
            for data in [&one_fill, &two_fills] {
                assert_eq!(image_size(data, "image/jpeg"), image_size(&plain, "image/jpeg"));
                assert_eq!(image_tokens(data, "image/jpeg"), image_tokens(&plain, "image/jpeg"));
            }
            assert_eq!(image_size(&plain, "image/jpeg"), Some((u32::from(width), u32::from(height))));
            assert!(image_tokens(&one_fill, "image/jpeg").is_some());
        }
    }
}
