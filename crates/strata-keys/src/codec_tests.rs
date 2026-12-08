use std::collections::BTreeSet;

use super::*;

#[test]
fn roundtrip_order_detail_tuple() {
    let order_id = Uuid::from_u128(0x0192_4f80_7c21_7000_8000_0000_0000_1042);
    let tuple = KeyTuple::new([
        KeyElement::str("us-west"),
        KeyElement::str("cust-alfki"),
        KeyElement::Uuid(order_id),
        KeyElement::str("line-001"),
    ]);
    let encoded = tuple.encode().expect("encode tuple");
    let decoded = decode_tuple(&encoded).expect("decode tuple");
    assert_eq!(decoded, tuple);
}

#[test]
fn canonical_fdb_tags_and_varint_boundaries() {
    assert_eq!(encode_tuple(&[KeyElement::Null]).unwrap().as_ref(), &[0x00]);
    assert_eq!(
        encode_tuple(&[KeyElement::Bool(false)]).unwrap().as_ref(),
        &[0x26]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Bool(true)]).unwrap().as_ref(),
        &[0x27]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(0)]).unwrap().as_ref(),
        &[0x14]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(1)]).unwrap().as_ref(),
        &[0x15, 0x01]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(255)]).unwrap().as_ref(),
        &[0x15, 0xFF]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(256)]).unwrap().as_ref(),
        &[0x16, 0x01, 0x00]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(-1)]).unwrap().as_ref(),
        &[0x13, 0xFE]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(-255)]).unwrap().as_ref(),
        &[0x13, 0x00]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Int64(-256)]).unwrap().as_ref(),
        &[0x12, 0xFE, 0xFF]
    );
    // String / Bytes use single 0x00 terminator with 0x00 -> 0x00 0xFF escaping.
    assert_eq!(
        encode_tuple(&[KeyElement::str("a\0b")]).unwrap().as_ref(),
        &[0x02, b'a', 0x00, 0xFF, b'b', 0x00]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::str("a"), KeyElement::Null])
            .unwrap()
            .as_ref(),
        &[0x02, b'a', 0x00, 0x00]
    );
    // Timestamp encodes identically to Int64 for cross-language parity.
    assert_eq!(
        encode_tuple(&[KeyElement::Timestamp(1_700_000_000_000_000)]).unwrap(),
        encode_tuple(&[KeyElement::Int64(1_700_000_000_000_000)]).unwrap()
    );
    // Uint64 0..=i64::MAX encodes identically to non-negative Int64 (specs/formats.md §2.2);
    // values > i64::MAX use tag 0x1D + 8-byte big-endian.
    assert_eq!(
        encode_tuple(&[KeyElement::Uint64(0)]).unwrap().as_ref(),
        &[0x14]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Uint64(42)]).unwrap().as_ref(),
        &[0x15, 0x2A]
    );
    assert_eq!(
        encode_tuple(&[KeyElement::Uint64(u64::try_from(i64::MAX).unwrap())]).unwrap(),
        encode_tuple(&[KeyElement::Int64(i64::MAX)]).unwrap()
    );
    let first_high_u64 = u64::try_from(i64::MAX).unwrap() + 1;
    assert_eq!(
        encode_tuple(&[KeyElement::Uint64(first_high_u64)])
            .unwrap()
            .as_ref(),
        &[0x1D, 0x80, 0, 0, 0, 0, 0, 0, 0]
    );
    assert_eq!(KeyElement::Uint64(0), KeyElement::Int64(0));
    assert_eq!(KeyElement::Uint64(42), KeyElement::Int64(42));
    assert!(KeyElement::Int64(i64::MAX) < KeyElement::Uint64(first_high_u64));
    // UUID uses 0x30 + 16 raw RFC 9562 bytes.
    let u = Uuid::from_u128(0x0192_4f80_7c21_7000_8000_0000_0000_1042);
    let enc_u = encode_tuple(&[KeyElement::Uuid(u)]).unwrap();
    assert_eq!(enc_u[0], 0x30);
    assert_eq!(&enc_u[1..], u.as_bytes());
}

#[test]
fn byte_order_matches_tuple_order_across_types() {
    let samples = [
        KeyTuple::new([KeyElement::Null]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[]))]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00]))]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0x00]))]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0xFF]))]),
        KeyTuple::new([KeyElement::str("")]),
        KeyTuple::new([KeyElement::str("eu-central")]),
        KeyTuple::new([KeyElement::str("us-west")]),
        KeyTuple::new([KeyElement::str("us-west\0cust-alfki")]),
        KeyTuple::new([KeyElement::str("us-west-2")]),
        KeyTuple::new([KeyElement::Int64(i64::MIN)]),
        KeyTuple::new([KeyElement::Int64(i64::MIN + 1)]),
        KeyTuple::new([KeyElement::Timestamp(-1_000_000)]),
        KeyTuple::new([KeyElement::Int64(-256)]),
        KeyTuple::new([KeyElement::Int64(-255)]),
        KeyTuple::new([KeyElement::Int64(-100)]),
        KeyTuple::new([KeyElement::Int64(-1)]),
        KeyTuple::new([KeyElement::Int64(0)]),
        KeyTuple::new([KeyElement::Int64(1)]),
        KeyTuple::new([KeyElement::Int64(255)]),
        KeyTuple::new([KeyElement::Int64(256)]),
        KeyTuple::new([KeyElement::Timestamp(1_700_000_000_000_000)]),
        KeyTuple::new([KeyElement::Int64(i64::MAX)]),
        KeyTuple::new([KeyElement::Uint64(u64::try_from(i64::MAX).unwrap() + 1)]),
        KeyTuple::new([KeyElement::Uint64(u64::MAX)]),
        KeyTuple::new([KeyElement::Float64(f64::NEG_INFINITY)]),
        KeyTuple::new([KeyElement::Float64(-12.5)]),
        KeyTuple::new([KeyElement::Float64(-f64::MIN_POSITIVE)]),
        KeyTuple::new([KeyElement::Float64(-f64::from_bits(1))]),
        KeyTuple::new([KeyElement::Float64(-0.0)]),
        KeyTuple::new([KeyElement::Float64(f64::from_bits(1))]),
        KeyTuple::new([KeyElement::Float64(f64::MIN_POSITIVE)]),
        KeyTuple::new([KeyElement::Float64(0.001)]),
        KeyTuple::new([KeyElement::Float64(f64::INFINITY)]),
        KeyTuple::new([KeyElement::Bool(false)]),
        KeyTuple::new([KeyElement::Bool(true)]),
        KeyTuple::new([KeyElement::Uuid(Uuid::nil())]),
        KeyTuple::new([KeyElement::Uuid(Uuid::max())]),
    ];

    for pair in samples.windows(2) {
        let a_bytes = pair[0].encode().expect("encode a");
        let b_bytes = pair[1].encode().expect("encode b");
        assert!(
            a_bytes < b_bytes,
            "expected {:?} < {:?} in encoded form ({a_bytes:?} vs {b_bytes:?})",
            pair[0],
            pair[1]
        );
        assert!(pair[0] < pair[1]);
        assert_eq!(decode_tuple(&a_bytes).expect("decode a"), pair[0]);
    }
    let last = samples.last().unwrap();
    assert_eq!(decode_tuple(&last.encode().unwrap()).unwrap(), *last);
}

#[test]
fn prefix_end_bounds_descendants_without_capturing_siblings() {
    let prefix = [KeyElement::str("us-west"), KeyElement::str("cust-alfki")];
    let start = encode_tuple(&prefix).expect("encode prefix");
    let end = exclusive_prefix_end(&prefix).expect("prefix end");

    let child = KeyTuple::new([
        KeyElement::str("us-west"),
        KeyElement::str("cust-alfki"),
        KeyElement::str("order-1099"),
    ])
    .encode()
    .expect("encode child");

    let nul_sibling = KeyTuple::new([
        KeyElement::str("us-west"),
        KeyElement::str("cust-alfki\0"),
        KeyElement::str("order-1001"),
    ])
    .encode()
    .expect("encode nul sibling");

    let next_sibling = KeyTuple::new([
        KeyElement::str("us-west"),
        KeyElement::str("cust-anatr"),
        KeyElement::str("order-1001"),
    ])
    .encode()
    .expect("encode next sibling");

    assert!(child >= start && child < end);
    assert!(nul_sibling >= end);
    assert!(next_sibling >= end);
}

#[test]
fn rejects_nan_non_canonical_float_and_non_canonical_varints() {
    let neg_nan = [TAG_FLOAT64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(decode_tuple(&neg_nan), Err(KeyError::NanFloat));

    let pos_nan = [TAG_FLOAT64, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(decode_tuple(&pos_nan), Err(KeyError::NanFloat));

    let neg_zero = [TAG_FLOAT64, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(
        decode_tuple(&neg_zero),
        Err(KeyError::NonCanonicalFloat { offset: 1 })
    );

    // Non-canonical leading 0x00 in positive FDB int64
    assert_eq!(
        decode_tuple(&[TAG_INT_POS_MIN, 0x00]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    // Non-canonical leading 0xFF in negative FDB int64
    assert_eq!(
        decode_tuple(&[TAG_INT_NEG_MAX, 0xFF]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    // Positive 8-byte int exceeding i64::MAX (0x8000...)
    assert_eq!(
        decode_tuple(&[TAG_INT_POS_MAX, 0x80, 0, 0, 0, 0, 0, 0, 0]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    // Negative 8-byte int below i64::MIN (mag > 2^63 -> !mag < 0x7FFF...)
    assert_eq!(
        decode_tuple(&[
            TAG_INT_NEG_MIN,
            0x7F,
            0xFF,
            0xFF,
            0xFF,
            0xFF,
            0xFF,
            0xFF,
            0xFE
        ]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    // Non-canonical 0x1D tag for uint64 <= i64::MAX (0 and i64::MAX).
    assert_eq!(
        decode_tuple(&[TAG_UINT64, 0, 0, 0, 0, 0, 0, 0, 0]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    assert_eq!(
        decode_tuple(&[TAG_UINT64, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
        Err(KeyError::NonCanonicalInt { offset: 0 })
    );
    // Reserved internal tags 0xFE / 0xFF are rejected by user decode_tuple.
    assert_eq!(
        decode_tuple(&[0xFE, 0x01]),
        Err(KeyError::UnknownTag {
            tag: 0xFE,
            offset: 0
        })
    );
}

#[test]
fn key_element_eq_and_ord_are_consistent_for_nan_and_signed_zero() {
    let pos_nan = KeyElement::Float64(f64::from_bits(0x7FF8_0000_0000_0001));
    let neg_nan = KeyElement::Float64(f64::from_bits(0xFFF8_0000_0000_0002));
    assert_eq!(pos_nan, pos_nan);
    assert_eq!(pos_nan, neg_nan);
    assert_eq!(pos_nan.cmp(&neg_nan), Ordering::Equal);

    let mut set = BTreeSet::new();
    set.insert(pos_nan.clone());
    assert!(set.contains(&pos_nan));
    assert!(set.contains(&neg_nan));
    assert_eq!(set.len(), 1);

    let neg_zero = KeyElement::Float64(-0.0);
    let pos_zero = KeyElement::Float64(0.0);
    assert_eq!(neg_zero, pos_zero);
    assert_eq!(neg_zero.cmp(&pos_zero), Ordering::Equal);
}

#[test]
fn enforces_max_encoded_key_bytes_on_encode_and_decode() {
    assert_eq!(
        encode_tuple(&[KeyElement::Float64(f64::NAN)]),
        Err(KeyError::NanFloat)
    );

    let exact_nulls = vec![KeyElement::Null; MAX_ENCODED_KEY_BYTES];
    let encoded_exact = encode_tuple(&exact_nulls).expect("1024-byte key fits");
    assert_eq!(encoded_exact.len(), MAX_ENCODED_KEY_BYTES);
    assert_eq!(
        decode_tuple(&encoded_exact).expect("decode 1024B").len(),
        MAX_ENCODED_KEY_BYTES
    );

    let too_many_nulls = vec![KeyElement::Null; MAX_ENCODED_KEY_BYTES + 1];
    assert_eq!(
        encode_tuple(&too_many_nulls),
        Err(KeyError::TooLarge {
            len: MAX_ENCODED_KEY_BYTES + 1,
        })
    );

    // Escaped 0x00 expansion: 511 NULs = 1 (tag) + 511*2 + 1 (term) = 1024 bytes (ok);
    // 512 NULs = 1 + 512*2 + 1 = 1026 bytes (TooLarge).
    let ok_zeros = KeyElement::Bytes(Bytes::from(vec![0x00; 511]));
    let enc_ok = encode_tuple(&[ok_zeros]).expect("511 escaped NULs fit");
    assert_eq!(enc_ok.len(), 1024);

    let bad_zeros = KeyElement::Bytes(Bytes::from(vec![0x00; 512]));
    assert_eq!(
        encode_tuple(&[bad_zeros]),
        Err(KeyError::TooLarge { len: 1026 })
    );
}
