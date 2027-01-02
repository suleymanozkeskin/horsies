//! Strict canonical base64url of RFC 4648 with no padding.

pub(super) const B64URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

pub(super) const fn b64url_encoded_len(raw_len: usize) -> usize {
    let full_groups = raw_len / 3;
    let rem = raw_len % 3;
    full_groups * 4
        + match rem {
            0 => 0,
            1 => 2,
            2 => 3,
            _ => 0,
        }
}

/// Appends the canonical unpadded base64url encoding of `parts` in order to
/// `out`, without allocating an intermediate raw buffer or string.
pub(super) fn append_base64url_nopad_parts(out: &mut Vec<u8>, parts: &[&[u8]]) {
    let mut carry = [0_u8; 3];
    let mut carry_len = 0_usize;

    for &part in parts {
        let mut slice = part;
        if carry_len > 0 {
            let take = (3 - carry_len).min(slice.len());
            carry[carry_len..carry_len + take].copy_from_slice(&slice[..take]);
            carry_len += take;
            slice = &slice[take..];
            if carry_len == 3 {
                let n =
                    (u32::from(carry[0]) << 16) | (u32::from(carry[1]) << 8) | u32::from(carry[2]);
                out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
                out.push(B64URL_ALPHABET[(n & 0x3f) as usize]);
                carry_len = 0;
            }
        }
        let mut chunks = slice.chunks_exact(3);
        for chunk in &mut chunks {
            let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[(n & 0x3f) as usize]);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            carry[..rem.len()].copy_from_slice(rem);
            carry_len = rem.len();
        }
    }

    match carry_len {
        0 => {}
        1 => {
            let n = u32::from(carry[0]) << 16;
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
        }
        2 => {
            let n = (u32::from(carry[0]) << 16) | (u32::from(carry[1]) << 8);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3f) as usize]);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3f) as usize]);
        }
        _ => {}
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn encode_base64url_nopad(input: &[u8]) -> String {
    let mut out = Vec::with_capacity(b64url_encoded_len(input.len()));
    append_base64url_nopad_parts(&mut out, &[input]);
    // Every pushed byte is guaranteed ASCII from B64URL_ALPHABET.
    String::from_utf8(out).unwrap_or_default()
}

pub(super) fn decode_b64url_char(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

pub fn decode_base64url_nopad(encoded: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = encoded.as_bytes();
    let rem = bytes.len() % 4;
    if rem == 1 {
        return Err("invalid base64url length");
    }
    let out_len = (bytes.len() / 4) * 3
        + match rem {
            0 => 0,
            2 => 1,
            3 => 2,
            _ => 0,
        };
    let mut out = Vec::with_capacity(out_len);

    let full_end = bytes.len() - rem;
    for chunk in bytes[..full_end].chunks_exact(4) {
        let a = decode_b64url_char(chunk[0]).ok_or("invalid base64url character")?;
        let b = decode_b64url_char(chunk[1]).ok_or("invalid base64url character")?;
        let c = decode_b64url_char(chunk[2]).ok_or("invalid base64url character")?;
        let d = decode_b64url_char(chunk[3]).ok_or("invalid base64url character")?;
        let n = (u32::from(a) << 18) | (u32::from(b) << 12) | (u32::from(c) << 6) | u32::from(d);
        out.push(((n >> 16) & 0xff) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
    }

    match &bytes[full_end..] {
        [] => {}
        [c0, c1] => {
            let a = decode_b64url_char(*c0).ok_or("invalid base64url character")?;
            let b = decode_b64url_char(*c1).ok_or("invalid base64url character")?;
            if (b & 0x0f) != 0 {
                return Err("non-canonical trailing base64url bits");
            }
            out.push((a << 2) | (b >> 4));
        }
        [c0, c1, c2] => {
            let a = decode_b64url_char(*c0).ok_or("invalid base64url character")?;
            let b = decode_b64url_char(*c1).ok_or("invalid base64url character")?;
            let c = decode_b64url_char(*c2).ok_or("invalid base64url character")?;
            if (c & 0x03) != 0 {
                return Err("non-canonical trailing base64url bits");
            }
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        }
        _ => return Err("invalid base64url length"),
    }

    Ok(out)
}
