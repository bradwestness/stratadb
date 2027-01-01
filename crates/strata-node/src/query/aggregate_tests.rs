use super::*;

#[test]
fn grouped_count_sum_min_max_avg_produces_exact_buckets() {
    let mut acc = AggregateAccumulator::new(
        &["key[0]".to_owned(), "doc.brand".to_owned()],
        vec![
            AggregateMetricSpec {
                alias: "n".into(),
                op: AggregateOp::Count,
                field_path: String::new(),
            },
            AggregateMetricSpec {
                alias: "total_stock".into(),
                op: AggregateOp::Sum,
                field_path: "/stock".into(),
            },
            AggregateMetricSpec {
                alias: "min_price".into(),
                op: AggregateOp::Min,
                field_path: "price".into(),
            },
            AggregateMetricSpec {
                alias: "max_price".into(),
                op: AggregateOp::Max,
                field_path: "doc.price".into(),
            },
            AggregateMetricSpec {
                alias: "avg_price".into(),
                op: AggregateOp::Avg,
                field_path: "/price".into(),
            },
        ],
    )
    .expect("valid plan");

    let k1 = KeyTuple::new(vec![KeyElement::str("electronics"), KeyElement::str("s1")]);
    let k2 = KeyTuple::new(vec![KeyElement::str("electronics"), KeyElement::str("s2")]);
    let k3 = KeyTuple::new(vec![KeyElement::str("home"), KeyElement::str("s3")]);

    acc.observe(&k1, br#"{"brand":"acoustix","stock":4,"price":100}"#)
        .unwrap();
    acc.observe(&k2, br#"{"brand":"acoustix","stock":6,"price":200}"#)
        .unwrap();
    acc.observe(&k3, br#"{"brand":"brewco","stock":2,"price":50.5}"#)
        .unwrap();

    let (buckets, total) = acc.finish();
    assert_eq!(total, 3);
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].group_values, vec!["electronics", "acoustix"]);
    assert_eq!(buckets[0].values["n"], AggregateValue::Int(2));
    assert_eq!(buckets[0].values["total_stock"], AggregateValue::Int(10));
    assert_eq!(buckets[0].values["min_price"], AggregateValue::Int(100));
    assert_eq!(buckets[0].values["max_price"], AggregateValue::Int(200));
    assert_eq!(buckets[0].values["avg_price"], AggregateValue::Float(150.0));
    assert_eq!(buckets[0].sample_counts["avg_price"], 2);
    assert_eq!(buckets[1].group_values, vec!["home", "brewco"]);
    assert_eq!(buckets[1].values["min_price"], AggregateValue::Float(50.5));
    assert_eq!(buckets[1].sample_counts["avg_price"], 1);
}

#[test]
fn avg_sample_count_excludes_missing_null_and_non_numeric_values() {
    let mut acc = AggregateAccumulator::new(
        &[],
        vec![AggregateMetricSpec {
            alias: "avg_price".into(),
            op: AggregateOp::Avg,
            field_path: "/price".into(),
        }],
    )
    .expect("valid plan");

    let k = KeyTuple::new(vec![KeyElement::str("item")]);
    acc.observe(&k, br#"{"price":100}"#).unwrap();
    acc.observe(&k, br#"{"price":null}"#).unwrap();
    acc.observe(&k, br#"{"price":"n/a"}"#).unwrap();
    acc.observe(&k, br#"{"other":1}"#).unwrap();
    acc.observe(&k, br#"{"price":300}"#).unwrap();

    let (buckets, total) = acc.finish();
    assert_eq!(total, 5);
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].matched_docs, 5);
    assert_eq!(buckets[0].values["avg_price"], AggregateValue::Float(200.0));
    assert_eq!(buckets[0].sample_counts["avg_price"], 2);
}

#[test]
fn rejects_duplicate_non_scalar_and_oversized_group_by_keys() {
    let metric = || {
        vec![AggregateMetricSpec {
            alias: "n".into(),
            op: AggregateOp::Count,
            field_path: String::new(),
        }]
    };

    // Duplicate group_by pointers (even via different spellings) are rejected.
    assert!(matches!(
        AggregateAccumulator::new(&["doc.cat".to_owned(), "/cat".to_owned()], metric()),
        Err(AggregateError::InvalidGroupBy(_))
    ));

    let k = KeyTuple::new(vec![KeyElement::str("k1")]);

    // Non-scalar JSON object/array group_by values are rejected.
    let mut acc_obj = AggregateAccumulator::new(&["/nested".to_owned()], metric()).unwrap();
    assert!(matches!(
        acc_obj.observe(&k, br#"{"nested":{"a":1}}"#),
        Err(AggregateError::InvalidGroupBy(_))
    ));

    // Oversized (> 1 KiB) scalar group_by key string is rejected.
    let mut acc_big = AggregateAccumulator::new(&["/tag".to_owned()], metric()).unwrap();
    let big_tag = "x".repeat(MAX_GROUP_KEY_FIELD_BYTES + 1);
    let doc = serde_json::json!({ "tag": big_tag }).to_string();
    assert!(matches!(
        acc_big.observe(&k, doc.as_bytes()),
        Err(AggregateError::GroupKeyTooLarge)
    ));
}
