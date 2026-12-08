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
fn byte_order_matches_tuple_order_across_types() {
    let samples = [
        KeyTuple::new([KeyElement::Null]),
        KeyTuple::new([KeyElement::Bool(false)]),
        KeyTuple::new([KeyElement::Bool(true)]),
        KeyTuple::new([KeyElement::Int64(i64::MIN)]),
        KeyTuple::new([KeyElement::Int64(-100)]),
        KeyTuple::new([KeyElement::Int64(-1)]),
        KeyTuple::new([KeyElement::Int64(0)]),
        KeyTuple::new([KeyElement::Int64(1)]),
        KeyTuple::new([KeyElement::Int64(i64::MAX)]),
        KeyTuple::new([KeyElement::Uint64(0)]),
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
        KeyTuple::new([KeyElement::Timestamp(-1_000_000)]),
        KeyTuple::new([KeyElement::Timestamp(1_700_000_000_000_000)]),
        KeyTuple::new([KeyElement::Uuid(Uuid::nil())]),
        KeyTuple::new([KeyElement::Uuid(Uuid::max())]),
        KeyTuple::new([KeyElement::str("")]),
        KeyTuple::new([KeyElement::str("eu-central")]),
        KeyTuple::new([KeyElement::str("us-west")]),
        KeyTuple::new([KeyElement::str("us-west\0cust-alfki")]),
        KeyTuple::new([KeyElement::str("us-west-2")]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00]))]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0x00]))]),
        KeyTuple::new([KeyElement::Bytes(Bytes::from_static(&[0x00, 0xFF]))]),
    ];

    for pair in samples.windows(2) {
        let a_bytes = pair[0].encode().expect("encode a");
        let b_bytes = pair[1].encode().expect("encode b");
        assert!(
            a_bytes < b_bytes,
            "expected {:?} < {:?} in encoded form",
            pair[0],
            pair[1]
        );
        assert!(pair[0] < pair[1]);
        assert_eq!(decode_tuple(&a_bytes).expect("decode a"), pair[0]);
    }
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
fn rejects_nan_and_non_canonical_neg_zero_on_decode() {
    // Torn all-zero block -> negative NaN.
    let neg_nan = [TAG_FLOAT64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(decode_tuple(&neg_nan), Err(KeyError::NanFloat));

    // Erased all-0xFF block -> positive NaN.
    let pos_nan = [TAG_FLOAT64, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(decode_tuple(&pos_nan), Err(KeyError::NanFloat));

    // Positive quiet NaN boundary.
    let qnan = [TAG_FLOAT64, 0xFF, 0xF8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(decode_tuple(&qnan), Err(KeyError::NanFloat));

    // Non-canonical -0.0 encoding (0x7FFF_FFFF_FFFF_FFFF).
    let neg_zero = [TAG_FLOAT64, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(
        decode_tuple(&neg_zero),
        Err(KeyError::NonCanonicalFloat { offset: 1 })
    );

    // Canonical -0.0 encodes identically to +0.0 and decodes to +0.0.
    let enc_neg = encode_tuple(&[KeyElement::Float64(-0.0)]).expect("encode -0.0");
    let enc_pos = encode_tuple(&[KeyElement::Float64(0.0)]).expect("encode +0.0");
    assert_eq!(enc_neg, enc_pos);
    let decoded = decode_tuple(&enc_neg).expect("decode canonical zero");
    match &decoded.0[0] {
        KeyElement::Float64(v) => assert_eq!(v.to_bits(), 0.0_f64.to_bits()),
        other => panic!("expected Float64, got {other:?}"),
    }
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

    // Exact 1024-byte key succeeds on both encode and decode.
    let exact_nulls = vec![KeyElement::Null; MAX_ENCODED_KEY_BYTES];
    let encoded_exact = encode_tuple(&exact_nulls).expect("1024-byte key fits");
    assert_eq!(encoded_exact.len(), MAX_ENCODED_KEY_BYTES);
    assert_eq!(
        decode_tuple(&encoded_exact).expect("decode 1024B").len(),
        MAX_ENCODED_KEY_BYTES
    );

    // 1025 Nulls rejected immediately on encode and decode.
    let too_many_nulls = vec![KeyElement::Null; MAX_ENCODED_KEY_BYTES + 1];
    assert_eq!(
        encode_tuple(&too_many_nulls),
        Err(KeyError::TooLarge {
            len: MAX_ENCODED_KEY_BYTES + 1,
        })
    );
    let oversized_raw = vec![TAG_NULL; MAX_ENCODED_KEY_BYTES + 1];
    assert_eq!(
        decode_tuple(&oversized_raw),
        Err(KeyError::TooLarge {
            len: MAX_ENCODED_KEY_BYTES + 1,
        })
    );

    // Escaped 0x00 expansion: 510 NULs = 1 + 510*2 + 2 = 1023 bytes (ok);
    // 511 NULs = 1 + 511*2 + 2 = 1025 bytes (TooLarge).
    let ok_zeros = KeyElement::Bytes(Bytes::from(vec![0x00; 510]));
    let enc_ok = encode_tuple(&[ok_zeros]).expect("510 escaped NULs fit");
    assert_eq!(enc_ok.len(), 1023);

    let bad_zeros = KeyElement::Bytes(Bytes::from(vec![0x00; 511]));
    assert_eq!(
        encode_tuple(&[bad_zeros]),
        Err(KeyError::TooLarge { len: 1025 })
    );

    let huge = KeyElement::String("a".repeat(MAX_ENCODED_KEY_BYTES + 1));
    assert!(matches!(
        encode_tuple(&[huge]),
        Err(KeyError::TooLarge { .. })
    ));
}
