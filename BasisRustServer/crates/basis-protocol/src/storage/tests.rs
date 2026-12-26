use super::*;

#[test]
fn request_vectors_select_only_fields_for_the_operation() {
    for (op, expected) in [
        (StorageOp::Get, &b"\x00\x34\x12\x01\0s\x02\0\xc3\xa9"[..]),
        (
            StorageOp::Set,
            &b"\x01\x34\x12\x01\0s\x02\0\xc3\xa9\x02\0\0\xff"[..],
        ),
        (StorageOp::Delete, &b"\x02\x34\x12\x01\0s\x02\0\xc3\xa9"[..]),
        (StorageOp::Keys, &b"\x03\x34\x12\x01\0s"[..]),
        (StorageOp::Usage, &b"\x04\x34\x12\x01\0s"[..]),
        (StorageOp::Clear, &b"\x05\x34\x12\x01\0s"[..]),
    ] {
        let bytes = write_request_borrowed(op, 0x1234, "s", "é", &[0, 255]).unwrap();
        assert_eq!(bytes, expected);
        let request = read_request(expected).unwrap();
        assert_eq!(request.op, op);
        assert_eq!(write_request(&request).unwrap(), expected);
        for len in 0..expected.len() {
            assert!(read_request(&expected[..len]).is_none());
        }
    }
}

#[test]
fn every_operation_and_status_round_trips_with_exact_reply_framing() {
    for code in 0..=u8::MAX {
        assert_eq!(StorageOp::try_from(code).is_ok(), code <= 5);
        assert_eq!(StorageStatus::try_from(code).is_ok(), code <= 10);
    }
    for op in (0..=5).map(|n| StorageOp::try_from(n).unwrap()) {
        for status in (0..=10).map(|n| StorageStatus::try_from(n).unwrap()) {
            let mut expected = vec![op as u8, 0x34, 0x12, status as u8, 8, 0, 0, 0, 0, 64, 0, 0];
            if status == StorageStatus::Ok {
                match op {
                    StorageOp::Get => expected.extend_from_slice(&[2, 0, 0, 255]),
                    StorageOp::Keys => expected.extend_from_slice(b"\x02\0\x01\0a\x02\0\xc3\xa9"),
                    _ => {}
                }
            }
            let reply = read_reply(&expected).unwrap();
            let borrowed = read_reply_borrowed(&expected).unwrap();
            assert_eq!(
                (borrowed.op, borrowed.id, borrowed.status),
                (op, 0x1234, status)
            );
            assert_eq!(borrowed.value, reply.value);
            assert_eq!(borrowed.keys, reply.keys);
            assert_eq!((reply.op, reply.id, reply.status), (op, 0x1234, status));
            assert_eq!((reply.used, reply.limit), (8, 16384));
            if status == StorageStatus::Ok && op == StorageOp::Keys {
                assert_eq!(reply.keys, ["a", "é"]);
            }
            assert_eq!(write_reply(&reply).unwrap(), expected);
            for len in 0..expected.len() {
                assert!(read_reply(&expected[..len]).is_none());
            }
            expected.push(0);
            assert!(read_reply(&expected).is_none());
        }
    }
}

#[test]
fn borrowed_get_reply_points_into_the_validated_packet() {
    let mut packet = vec![0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff];
    let start = packet.len();
    packet.resize(start + MAX_VALUE_BYTES, 0xa5);
    let reply = read_reply_borrowed(&packet).unwrap();
    assert!(std::ptr::eq(reply.value, &packet[start..]));
    assert!(read_reply_borrowed(&packet[..packet.len() - 1]).is_none());
    packet.push(0);
    assert!(read_reply_borrowed(&packet).is_none());
}

#[test]
fn malformed_reply_headers_and_key_lists_are_rejected() {
    let header = [3, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    assert!(read_reply(&header).is_some());
    for (offset, invalid) in [(0, 6), (1, 0), (3, 11), (7, 128), (11, 128), (13, 255)] {
        let mut bytes = header;
        bytes[offset] = invalid;
        assert!(read_reply(&bytes).is_none());
    }
    for key in [b"".as_slice(), b" ", b"\xff", b"\0", &[b'a'; 65]] {
        let mut bytes = header.to_vec();
        bytes[12] = 1;
        bytes.extend_from_slice(&[key.len() as u8, 0]);
        bytes.extend_from_slice(key);
        assert!(read_reply(&bytes).is_none());
    }
}

#[test]
fn storage_writers_check_ids_names_and_lengths_without_panicking() {
    for (id, scope, key) in [
        (0, "s", "k"),
        (1, "", "k"),
        (1, "s", " "),
        (1, "s", &"é".repeat(33)),
    ] {
        assert!(write_request_borrowed(StorageOp::Get, id, scope, key, &[]).is_err());
    }
    let mut reply = StorageReply {
        op: StorageOp::Get,
        id: 1,
        status: StorageStatus::Ok,
        used: 0,
        limit: 0,
        value: vec![42; MAX_VALUE_BYTES],
        keys: Vec::new(),
    };
    let bytes = write_request_borrowed(StorageOp::Set, 1, "s", "k", &reply.value).unwrap();
    assert_eq!(read_request(&bytes).unwrap().value, reply.value);
    let encoded = write_reply(&reply).unwrap();
    assert_eq!(encoded.len(), MAX_GET_REPLY_BYTES);
    assert_eq!(read_reply(&encoded).unwrap(), reply);
    reply.value.push(0);
    let overflow = Err(NetWriteError::LengthOverflow {
        length: MAX_VALUE_BYTES + 1,
        max: MAX_VALUE_BYTES,
    });
    assert_eq!(
        write_request_borrowed(StorageOp::Set, 1, "s", "k", &reply.value),
        overflow
    );
    assert_eq!(write_reply(&reply), overflow);
    reply.op = StorageOp::Keys;
    reply.keys.push("x".repeat(MAX_VALUE_BYTES + 1));
    assert_eq!(write_reply(&reply), overflow);
}

#[test]
fn rejects_invisible_or_separator_storage_names() {
    for name in [
        "a\u{202e}b",
        "a\u{2060}b",
        "a\u{2028}b",
        "a\u{2029}b",
        " score",
    ] {
        assert!(!valid_name(name), "{name:?}");
    }
    assert!(valid_name("hello world"));
}
#[test]
fn reads_exact_little_endian_storage_request() {
    let mut writer = NetWriter::new();
    writer.put_u8(1);
    writer.put_u16(0x1234);
    writer.put_bytes_with_length(b"store:demo").unwrap();
    writer.put_bytes_with_length(b"score").unwrap();
    writer.put_bytes_with_length(&[0, 1, 255]).unwrap();
    let req = read_request(writer.as_slice()).unwrap();
    assert_eq!(req.op, StorageOp::Set);
    assert_eq!(req.id, 0x1234);
    assert_eq!(req.value, [0, 1, 255]);
    let mut corrupt = writer.into_vec();
    corrupt.push(0);
    assert!(read_request(&corrupt).is_none());
}
#[test]
fn malformed_bodies_preserve_only_answerable_headers() {
    for payload in [
        &[1, 7, 0][..],
        &[1, 7, 0, 0, 0][..],
        &[4, 7, 0, 1, 0, 255][..],
    ] {
        assert!(read_request(payload).is_none());
        assert_eq!(read_request_header(payload).unwrap().1, 7);
    }
    for payload in [
        &[][..],
        &[1][..],
        &[1, 7][..],
        &[99, 7, 0][..],
        &[1, 0, 0][..],
    ] {
        assert!(read_request_header(payload).is_none());
    }
}

#[test]
fn replies_have_basisvr_header_and_get_value() {
    let bytes = write_reply(&StorageReply {
        op: StorageOp::Get,
        id: 7,
        status: StorageStatus::Ok,
        used: 9,
        limit: 16384,
        value: vec![4, 5],
        keys: Vec::new(),
    })
    .unwrap();
    assert_eq!(bytes, [0, 7, 0, 0, 9, 0, 0, 0, 0, 64, 0, 0, 2, 0, 4, 5]);
}

#[test]
fn key_reply_rejects_entry_counts_that_do_not_fit_the_wire() {
    let reply = StorageReply {
        op: StorageOp::Keys,
        id: 1,
        status: StorageStatus::Ok,
        used: 0,
        limit: 0,
        value: Vec::new(),
        keys: vec![String::new(); usize::from(u16::MAX) + 1],
    };
    assert_eq!(
        write_reply(&reply),
        Err(NetWriteError::LengthOverflow {
            length: usize::from(u16::MAX) + 1,
            max: usize::from(u16::MAX),
        })
    );
}
