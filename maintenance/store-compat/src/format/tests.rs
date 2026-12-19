// SPDX-License-Identifier: Apache-2.0
use super::*;
include!("../../tests/fixtures/stream_only.rs");

// The clean v4 index of the pristine CASE stream in tools/read_stream.py.
const EMPTY: &[u8] = &[
    11, 4, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0x23,
    0x56, 0xdb, 0x56, 0xa0, 0x3b, 0x58, 0xd5,
];

fn parse(bytes: &[u8]) -> Result<Index> {
    index(bytes, key("CASE"), 100, 10)
}

// Hold the checksum valid to exercise the format rules independently.
fn parse_sealed(prefix: &[u8]) -> Result<Index> {
    let mut bytes = prefix.to_vec();
    bytes.extend(hash(key("CASE"), &[prefix]));
    parse(&bytes)
}

#[test]
fn pristine_index_cannot_have_a_first_sequence_past_one() {
    assert_eq!(parse(EMPTY).unwrap().first, 0);
    let mut bytes = EMPTY[..EMPTY.len() - 8].to_vec();
    bytes[4] = 1;
    assert_eq!(parse_sealed(&bytes).unwrap().first, 1);
    bytes[4] = 2;
    if let Ok(index) = parse_sealed(&bytes) {
        panic!(
            "accepted first={} with last={} in a pristine stream",
            index.first, index.last
        );
    }
}

#[test]
fn deleted_tail_still_has_an_indexed_block_time() {
    let data = file(HOLES, "msgs/index.db");
    let mut bytes = data[..data.len() - 8].to_vec();
    assert_eq!(bytes[15], 6);
    bytes[16] ^= 2;
    if let Ok(index) = parse_sealed(&bytes) {
        panic!(
            "accepted deleted tail time {} with block time {}",
            index.last_ts, index.blocks[0].last_ts
        );
    }
}

#[test]
fn an_index_needs_every_field_even_if_the_prefix_has_a_valid_hash() {
    for case in [MINIMAL, HOLES] {
        let data = file(case, "msgs/index.db");
        assert!(parse(data).is_ok());
        let prefix = &data[..data.len() - 8];
        for n in 0..prefix.len() {
            assert!(
                parse_sealed(&prefix[..n]).is_err(),
                "accepted {n} of {} indexed bytes",
                prefix.len()
            );
        }
    }
}

fn file<'a>(files: &[(&str, &'a [u8])], path: &str) -> &'a [u8] {
    files.iter().find(|(name, _)| *name == path).unwrap().1
}

#[test]
fn checksums_cover_metadata_index_and_each_physical_record() {
    let mut metadata = file(HOLES, "meta.inf").to_owned();
    let sum = file(HOLES, "meta.sum");
    metadata_checksum(key("CASE"), &metadata, sum).unwrap();
    metadata[7] ^= 1;
    assert!(matches!(
        metadata_checksum(key("CASE"), &metadata, sum),
        Err(Error::Invalid("metadata checksum mismatch"))
    ));
    let mut index = file(HOLES, "msgs/index.db").to_owned();
    index[2] ^= 1;
    assert!(matches!(
        parse(&index),
        Err(Error::Invalid("stream index checksum mismatch"))
    ));

    let bytes = file(HOLES, "msgs/1.blk");
    let mut offset = 0;
    // Ordinary, logically deleted, erased and tombstone records all carry
    // checksums, including records which must never reach get().
    for expected in [1, 2, 3, 4, 5, 6, 2, 4, 6] {
        let mut block = Block::new(&bytes[offset..], key("CASE-1")).unwrap();
        let rec = block.next().unwrap().unwrap();
        assert_eq!(rec.sequence, expected);
        let mut raw = bytes[offset..offset + rec.bytes].to_vec();
        for n in 1..raw.len() {
            let mut truncated = Block::new(&raw[..n], key("CASE-1")).unwrap();
            assert!(
                truncated.next().is_err(),
                "accepted record at {offset} cut to {n} bytes"
            );
        }
        // Corrupt the last covered byte of the record, even for a tombstone.
        let at = if rec.bytes == RECORD_OVERHEAD {
            12
        } else {
            rec.bytes - 9
        };
        raw[at] ^= 1;
        let mut invalid = Block::new(&raw, key("CASE-1")).unwrap();
        assert!(matches!(
            invalid.next(),
            Err(Error::Invalid("message record checksum mismatch"))
        ));
        offset += rec.bytes;
    }
    assert_eq!(offset, bytes.len());
}

#[test]
fn lengths_are_validated_independently_of_the_record_hash() {
    let bytes = file(HOLES, "msgs/1.blk");
    let start = file(MINIMAL, "msgs/1.blk").len();
    let original = &bytes[start..];
    let mut valid = Block::new(original, key("CASE-1")).unwrap();
    let rec = valid.next().unwrap().unwrap();
    assert_eq!(rec.sequence, 3);
    let Kind::Message {
        subject, headers, ..
    } = rec.kind
    else {
        panic!("missing header fixture")
    };
    let offset = 22 + subject.len();
    for length in [
        0,
        headers.len() as u32 - 1,
        headers.len() as u32 + 1,
        u32::MAX,
    ] {
        let mut bytes = original[..rec.bytes].to_vec();
        bytes[offset..offset + 4].copy_from_slice(&length.to_le_bytes());
        let mut block = Block::new(&bytes, key("CASE-1")).unwrap();
        assert!(matches!(
            block.next(),
            Err(
                Error::Unsupported("nonstandard NATS message header framing")
                    | Error::Invalid("header length exceeds record")
            )
        ));
    }
    for length in [0, 29, 32 * 1024 * 1024 + 1, u32::MAX] {
        let mut bytes = original[..rec.bytes].to_vec();
        bytes[..4].copy_from_slice(&length.to_le_bytes());
        let mut block = Block::new(&bytes, key("CASE-1")).unwrap();
        assert!(matches!(
            block.next(),
            Err(Error::Invalid("record length outside bounds"))
        ));
    }
}

#[test]
fn unsupported_versions_sequence_flags_and_broken_deletion_maps_fail() {
    let data = file(HOLES, "msgs/index.db");
    let prefix = &data[..data.len() - 8];
    let start = prefix.windows(2).position(|p| p == [22, 2]).unwrap();
    // Version, cardinality, base, membership, node height and block ID.
    for (at, value) in [
        (1, 3),
        (start + 1, 1),
        (start + 6, 2),
        (start + 10, 1),
        (start + 18, 0x94),
        (start + 18, 0x04),
        (start + 274, 0),
        (prefix.len() - 9, 2),
    ] {
        let mut modified = prefix.to_vec();
        assert_ne!(modified[at], value);
        modified[at] = value;
        assert!(
            parse_sealed(&modified).is_err(),
            "accepted invalid index byte {at}"
        );
    }
    let mut noncanonical = prefix.to_vec();
    noncanonical.splice(2..3, [0x83, 0]);
    assert!(matches!(
        parse_sealed(&noncanonical),
        Err(Error::Invalid("noncanonical varint"))
    ));
    let mut trailing = prefix.to_vec();
    trailing.push(0);
    assert!(matches!(
        parse_sealed(&trailing),
        Err(Error::Invalid("unrecognized trailing bytes"))
    ));

    let mut bytes = file(HOLES, "msgs/1.blk").to_vec();
    bytes[11] |= 0xc0;
    assert!(matches!(
        Block::new(&bytes, key("CASE-1")).unwrap().next(),
        Err(Error::Invalid("invalid message sequence flags"))
    ));
    assert!(matches!(
        Block::new(b"cmp\x01", key("CASE-1")),
        Err(Error::Unsupported(_))
    ));
}

#[test]
fn binary_payload_larger_than_u16_is_not_part_of_the_headers() {
    // Extend only the body of an actual header record in memory. The record
    // length is 31 bits and must not be narrowed to the subject length type.
    let at = file(MINIMAL, "msgs/1.blk").len();
    let original = &file(HOLES, "msgs/1.blk")[at..];
    let header = b"NATS/1.0\r\nX-Tag: fresh\r\nX-Tag: 2\r\n\r\n";
    let end = 22 + b"events.z".len() + 4 + header.len();
    let mut bytes = original[..end].to_vec();
    let body: Vec<u8> = (0..=255u8).cycle().take(262_146).collect();
    bytes.extend(&body);
    let length = (bytes.len() + 8) as u32 | (1 << 31);
    bytes[..4].copy_from_slice(&length.to_le_bytes());
    let sum = hash(key("CASE-1"), &[&bytes[4..20], b"events.z", header, &body]);
    bytes.extend(sum);
    let mut block = Block::new(&bytes, key("CASE-1")).unwrap();
    let record = block.next().unwrap().unwrap();
    let Kind::Message {
        headers, payload, ..
    } = record.kind
    else {
        panic!("expected a live message")
    };
    assert_eq!(headers, header);
    assert_eq!(payload, body);
    assert!(block.next().unwrap().is_none());
}
