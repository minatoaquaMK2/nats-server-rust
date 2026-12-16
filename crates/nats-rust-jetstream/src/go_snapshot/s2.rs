// SPDX-License-Identifier: Apache-2.0
//! Bounded S2 framing and block decode for the v1.21.0 public format.
//! Format reference: klauspost/compress/s2 at tag v1.21.0 and
//! the Snappy framing specification. This is not a general compressor.
use std::io::{self, Read, Write};

pub(super) const MAGIC: &[u8; 10] = b"\xff\x06\x00\x00S2sTwO";
const SNAPPY: &[u8; 10] = b"\xff\x06\x00\x00sNaPpY";
const MAX_BLOCK: usize = 4 * 1024 * 1024;
const MAX_FRAMED_BLOCK: usize = MAX_BLOCK + MAX_BLOCK / 6 + 64;

pub(super) fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid or unsupported Go snapshot archive",
    )
}

pub(super) fn decode(mut r: impl Read, mut bytes: usize, limit: usize) -> io::Result<Vec<u8>> {
    let mut magic = [0; 10];
    if bytes < magic.len() {
        return Err(invalid());
    }
    r.read_exact(&mut magic)?;
    let s2 = if &magic == MAGIC {
        true
    } else if &magic == SNAPPY {
        false
    } else {
        return Err(invalid());
    };
    bytes -= magic.len();
    let mut output = Vec::new();
    while bytes > 0 {
        let mut head = [0; 4];
        if bytes < head.len() {
            return Err(invalid());
        }
        r.read_exact(&mut head)?;
        bytes -= head.len();
        let n = u32::from_le_bytes([head[1], head[2], head[3], 0]) as usize;
        if n > bytes || n > MAX_FRAMED_BLOCK {
            return Err(invalid());
        }
        bytes -= n;
        if (0x80..0xff).contains(&head[0]) {
            if io::copy(&mut r.by_ref().take(n as u64), &mut io::sink())? != n as u64 {
                return Err(invalid());
            }
            continue;
        }
        if n < 4 || !matches!(head[0], 0 | 1) {
            return Err(invalid());
        }
        let mut b = vec![0; n];
        r.read_exact(&mut b)?;
        let wanted = u32::from_le_bytes(b[..4].try_into().expect("CRC prefix"));
        let cap = if s2 { MAX_BLOCK } else { 64 * 1024 };
        let max = cap.min(limit.saturating_sub(output.len()));
        if head[0] == 1 {
            if b.len() - 4 > max || checksum(&b[4..]) != wanted {
                return Err(invalid());
            }
            output.extend_from_slice(&b[4..]);
        } else {
            let block = decompress(&b[4..], max, s2)?;
            if checksum(&block) != wanted {
                return Err(invalid());
            }
            output.extend_from_slice(&block);
        }
    }
    Ok(output)
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    let (v, rest) = bytes.split_at_checked(n).ok_or_else(invalid)?;
    *bytes = rest;
    Ok(v)
}
fn little(bytes: &mut &[u8], n: usize) -> io::Result<usize> {
    let mut v = [0; 4];
    v[..n].copy_from_slice(take(bytes, n)?);
    Ok(u32::from_le_bytes(v) as usize)
}

fn decompress(mut bytes: &[u8], max: usize, allow_repeat: bool) -> io::Result<Vec<u8>> {
    let mut declared = 0u64;
    let mut ended = false;
    for i in 0..5 {
        let b = take(&mut bytes, 1)?[0];
        declared |= u64::from(b & 127) << (i * 7);
        if b < 128 {
            ended = true;
            break;
        }
    }
    if !ended || declared > max as u64 {
        return Err(invalid());
    }
    let cap = declared as usize;
    let mut out = Vec::with_capacity(cap);
    let mut last_offset = 0;
    while !bytes.is_empty() {
        let tag = take(&mut bytes, 1)?[0];
        let mut n = usize::from(tag >> 2);
        match tag & 3 {
            0 => {
                if n >= 60 {
                    n = little(&mut bytes, n - 59)?;
                }
                n = n.checked_add(1).ok_or_else(invalid)?;
                if n > cap - out.len() {
                    return Err(invalid());
                }
                out.extend_from_slice(take(&mut bytes, n)?);
                continue;
            }
            1 => {
                let offset = (usize::from(tag & 0xe0) << 3) | little(&mut bytes, 1)?;
                n &= 7;
                if offset == 0 {
                    if !allow_repeat {
                        return Err(invalid());
                    }
                    n = match n {
                        5 => little(&mut bytes, 1)? + 4,
                        6 => little(&mut bytes, 2)? + 256,
                        7 => little(&mut bytes, 3)? + 65_536,
                        n => n,
                    };
                } else {
                    last_offset = offset;
                }
                n += 4;
            }
            2 => {
                last_offset = little(&mut bytes, 2)?;
                n += 1;
            }
            3 => {
                last_offset = little(&mut bytes, 4)?;
                n += 1;
            }
            _ => unreachable!(),
        }
        if last_offset == 0 || last_offset > out.len() || n > cap - out.len() {
            return Err(invalid());
        }
        let start = out.len() - last_offset;
        if n <= last_offset {
            out.extend_from_within(start..start + n);
        } else {
            // Forward LZ copy intentionally supports overlapping matches.
            for i in 0..n {
                let b = out[start + i];
                out.push(b);
            }
        }
    }
    if out.len() != cap {
        return Err(invalid());
    }
    Ok(out)
}

const fn crc_table() -> [u32; 256] {
    let mut t = [0; 256];
    let mut n = 0;
    while n < 256 {
        let mut x = n as u32;
        let mut bit = 0;
        while bit < 8 {
            x = (x >> 1) ^ if x & 1 == 1 { 0x82f63b78 } else { 0 };
            bit += 1;
        }
        t[n] = x;
        n += 1;
    }
    t
}
const CRC_TABLE: [u32; 256] = crc_table();
fn checksum(data: &[u8]) -> u32 {
    let mut c = u32::MAX;
    for &b in data {
        c = (c >> 8) ^ CRC_TABLE[((c as u8) ^ b) as usize];
    }
    (!c).rotate_right(15).wrapping_add(0xa282ead8)
}
/// Go supports uncompressed framed chunks. We deliberately avoid claiming
/// compression-ratio or byte-identity equivalence as an encoder.
pub(super) fn write_plain(data: &[u8], mut w: impl Write) -> io::Result<u64> {
    w.write_all(MAGIC)?;
    let mut written = MAGIC.len() as u64;
    for b in data.chunks(64 * 1024) {
        let n = ((b.len() + 4) as u32).to_le_bytes();
        w.write_all(&[1, n[0], n[1], n[2]])?;
        w.write_all(&checksum(b).to_le_bytes())?;
        w.write_all(b)?;
        written += 8 + b.len() as u64;
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_crc_framing_and_bounded_decode() {
        assert_eq!(
            checksum(b"123456789"),
            0xe306_9283u32.rotate_right(15).wrapping_add(0xa282_ead8)
        );
        let source = vec![23; 140_000];
        let mut encoded = vec![];
        let len = write_plain(&source, &mut encoded).unwrap() as usize;
        assert_eq!(len, encoded.len());
        assert_eq!(
            decode(encoded.as_slice(), len, source.len()).unwrap(),
            source
        );
        assert!(decode(encoded.as_slice(), len, source.len() - 1).is_err());
        assert!(decode(encoded.as_slice(), len - 1, source.len()).is_err());
        encoded[14] ^= 1;
        assert!(decode(encoded.as_slice(), len, source.len()).is_err());
    }

    #[test]
    fn reference_copy_and_repeat_must_fit_declared_block() {
        // Literal `a`, offset-one length four, S2 last-offset length four.
        let block = [9, 0, b'a', 1, 1, 1, 0];
        assert_eq!(decompress(&block, 9, true).unwrap(), b"aaaaaaaaa");
        assert!(decompress(&block, 9, false).is_err());
        assert!(decompress(&block, 8, true).is_err());
        assert!(decompress(&block[..5], 9, true).is_err());
        assert!(decompress(&[5, 1, 0], 9, true).is_err());
    }
}
