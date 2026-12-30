use std::collections::HashMap;

use super::*;

fn int_val(i: i64, sample_count: u64) -> v1::AggregateValue {
    v1::AggregateValue {
        value: Some(v1::aggregate_value::Value::IntValue(i)),
        sample_count,
    }
}

fn float_val(f: f64, sample_count: u64) -> v1::AggregateValue {
    v1::AggregateValue {
        value: Some(v1::aggregate_value::Value::FloatValue(f)),
        sample_count,
    }
}

#[test]
fn merges_count_sum_min_max_and_weighted_avg_across_partitions() {
    let mut merger = AggregateMerger::new(vec![
        ("n".to_owned(), AggregateOp::Count),
        ("sum_p".to_owned(), AggregateOp::Sum),
        ("min_p".to_owned(), AggregateOp::Min),
        ("max_p".to_owned(), AggregateOp::Max),
        ("avg_p".to_owned(), AggregateOp::Avg),
    ]);

    // Partition 0: 2 matched docs, only 1 had numeric price = 100.
    let mut b0 = HashMap::new();
    b0.insert("n".to_owned(), int_val(2, 2));
    b0.insert("sum_p".to_owned(), int_val(100, 1));
    b0.insert("min_p".to_owned(), int_val(100, 1));
    b0.insert("max_p".to_owned(), int_val(100, 1));
    b0.insert("avg_p".to_owned(), float_val(100.0, 1));

    // Partition 1: 3 matched docs, all 3 had numeric prices averaging 200.
    let mut b1 = HashMap::new();
    b1.insert("n".to_owned(), int_val(3, 3));
    b1.insert("sum_p".to_owned(), int_val(600, 3));
    b1.insert("min_p".to_owned(), float_val(50.5, 1));
    b1.insert("max_p".to_owned(), int_val(350, 1));
    b1.insert("avg_p".to_owned(), float_val(200.0, 3));

    merger
        .merge_response(v1::AggregateResponse {
            buckets: vec![v1::AggregateBucket {
                group_values: vec!["electronics".to_owned()],
                values: b0,
                matched_docs: 2,
            }],
            total_matched_docs: 2,
            filter_errors: 1,
            metrics: None,
        })
        .expect("merge p0");
    merger
        .merge_response(v1::AggregateResponse {
            buckets: vec![v1::AggregateBucket {
                group_values: vec!["electronics".to_owned()],
                values: b1,
                matched_docs: 3,
            }],
            total_matched_docs: 3,
            filter_errors: 2,
            metrics: None,
        })
        .expect("merge p1");

    let res = merger.finish(false);
    assert_eq!(res.total_matched_docs, 5);
    assert_eq!(res.filter_errors, 3);
    assert_eq!(res.buckets.len(), 1);
    let b = &res.buckets[0];
    assert_eq!(b.matched_docs, 5);
    assert_eq!(b.values["n"], AggregateScalar::Int(5));
    assert_eq!(b.values["sum_p"], AggregateScalar::Int(700));
    assert_eq!(b.values["min_p"], AggregateScalar::Float(50.5));
    assert_eq!(b.values["max_p"], AggregateScalar::Int(350));
    // Exact weighted mean: (100 * 1 + 200 * 3) / 4 = 175.0 (not skewed by missing price doc).
    assert_eq!(b.values["avg_p"], AggregateScalar::Float(175.0));
}

#[test]
fn merge_avg_large_values_avoid_overflow_and_sum_promotes_i64_overflow() {
    let mut merger = AggregateMerger::new(vec![
        ("sum_big".to_owned(), AggregateOp::Sum),
        ("avg_big".to_owned(), AggregateOp::Avg),
    ]);
    for _ in 0..2 {
        let mut vals = HashMap::new();
        vals.insert("sum_big".to_owned(), int_val(i64::MAX, 1));
        vals.insert("avg_big".to_owned(), float_val(1e308, 2));
        merger
            .merge_response(v1::AggregateResponse {
                buckets: vec![v1::AggregateBucket {
                    group_values: vec![],
                    values: vals,
                    matched_docs: 2,
                }],
                total_matched_docs: 2,
                filter_errors: 0,
                metrics: None,
            })
            .expect("merge");
    }
    let res = merger.finish(false);
    match res.buckets[0].values["sum_big"] {
        AggregateScalar::Float(f) => assert!(f.is_finite() && f > 1e18),
        other => panic!("expected Float promotion on i64 overflow, got {other:?}"),
    }
    match res.buckets[0].values["avg_big"] {
        AggregateScalar::Float(f) => assert!(f.is_finite() && (f - 1e308).abs() < 1e295),
        other => panic!("expected finite Float avg, got {other:?}"),
    }
}

#[test]
fn merge_enforces_max_aggregate_groups_limit() {
    let mut merger = AggregateMerger::new(vec![("n".to_owned(), AggregateOp::Count)]);
    let mut buckets = Vec::with_capacity(MAX_AGGREGATE_GROUPS + 1);
    for i in 0..=MAX_AGGREGATE_GROUPS {
        let mut vals = HashMap::new();
        vals.insert("n".to_owned(), int_val(1, 1));
        buckets.push(v1::AggregateBucket {
            group_values: vec![format!("g-{i}")],
            values: vals,
            matched_docs: 1,
        });
    }
    let err = merger
        .merge_response(v1::AggregateResponse {
            buckets,
            total_matched_docs: (MAX_AGGREGATE_GROUPS + 1) as u64,
            filter_errors: 0,
            metrics: None,
        })
        .expect_err("must reject > MAX_AGGREGATE_GROUPS");
    assert!(matches!(err, ClientError::LimitExceeded { .. }));
}
