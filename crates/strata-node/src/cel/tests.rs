//! Unit tests for deterministic CEL filter compilation and evaluation (`S2`).

use strata_keys::{KeyElement, KeyTuple};

use super::{CelError, CelMatch, CelProgram, MAX_CEL_EXPR_BYTES};

fn sample_key() -> KeyTuple {
    KeyTuple(vec![
        KeyElement::String("electronics".into()),
        KeyElement::Int64(42),
    ])
}

#[test]
fn cel_evaluates_doc_key_cross_numeric_methods_has_and_in() {
    let doc = br#"{"price": 29999.5, "qty": 3, "status": "shipped", "tags": ["sale", "hot"], "meta": {"region": "us-west"}}"#;
    let key = sample_key();

    let cases = [
        (
            "doc.price < 30000 && key[0] == 'electronics'",
            CelMatch::Matched,
        ),
        ("doc.price > 30000 || key[1] == 42", CelMatch::Matched),
        ("doc.qty * 10 == 30 && doc.qty < 3.5", CelMatch::Matched),
        (
            "has(doc.meta.region) && !has(doc.meta.missing)",
            CelMatch::Matched,
        ),
        (
            "'sale' in doc.tags && 'region' in doc.meta",
            CelMatch::Matched,
        ),
        (
            "doc.status.startsWith('ship') && doc.status.endsWith('ped')",
            CelMatch::Matched,
        ),
        (
            "doc.status.contains('hip') && size(doc.tags) == 2",
            CelMatch::Matched,
        ),
        ("doc.status == 'cancelled'", CelMatch::NotMatched),
        (
            "doc.qty == 3 ? doc.price < 50000 : false",
            CelMatch::Matched,
        ),
    ];
    for (expr, expected) in cases {
        let prog = CelProgram::compile(expr).unwrap();
        assert_eq!(prog.eval_bool(doc, &key), expected, "expr: {expr}");
    }
}

#[test]
fn cel_runtime_errors_return_runtime_error_and_short_circuit_safely() {
    let doc = br#"{"price": "not-a-number", "qty": 0}"#;
    let key = sample_key();

    for expr in [
        "doc.missing == 1",
        "doc.price < 100",
        "10 / doc.qty == 5",
        "doc.qty",
    ] {
        let prog = CelProgram::compile(expr).unwrap();
        assert_eq!(
            prog.eval_bool(doc, &key),
            CelMatch::RuntimeError,
            "expr: {expr}"
        );
    }

    // False short-circuits && even if RHS would error.
    let sc_and = CelProgram::compile("false && doc.missing == 1").unwrap();
    assert_eq!(sc_and.eval_bool(doc, &key), CelMatch::NotMatched);
    // True short-circuits || even if RHS would error.
    let sc_or = CelProgram::compile("true || doc.missing == 1").unwrap();
    assert_eq!(sc_or.eval_bool(doc, &key), CelMatch::Matched);
}

#[test]
fn cel_rejects_oversized_empty_and_deeply_nested_expressions() {
    assert!(matches!(CelProgram::compile(""), Err(CelError::Syntax(_))));
    let huge = "a".repeat(MAX_CEL_EXPR_BYTES + 1);
    assert!(matches!(
        CelProgram::compile(&huge),
        Err(CelError::TooLarge(_))
    ));
    let deep = format!("{}true{}", "(".repeat(80), ")".repeat(80));
    assert!(matches!(CelProgram::compile(&deep), Err(CelError::TooDeep)));
    let deep_postfix = format!("doc{}", ".a".repeat(80));
    assert!(matches!(
        CelProgram::compile(&deep_postfix),
        Err(CelError::TooDeep)
    ));
}

#[test]
fn cel_compares_large_signed_and_unsigned_integers_without_precision_loss() {
    let doc = format!(r#"{{"u": {}}}"#, u64::MAX);
    let key = KeyTuple(vec![KeyElement::Int64(i64::MAX)]);
    let gt = CelProgram::compile("doc.u > key[0]").unwrap();
    assert_eq!(gt.eval_bool(doc.as_bytes(), &key), CelMatch::Matched);
    let ne = CelProgram::compile("doc.u == key[0]").unwrap();
    assert_eq!(ne.eval_bool(doc.as_bytes(), &key), CelMatch::NotMatched);
}

#[test]
fn cel_borrows_doc_without_cloning_and_enforces_list_and_step_budgets() {
    let big_doc = format!(r#"{{"pad":"{}","flag":true}}"#, "a".repeat(256 * 1024));
    let key = KeyTuple(vec![KeyElement::str("k")]);
    // Referencing `doc` 200 times in a list must not clone the 256 KiB document 200 times.
    let refs = std::iter::repeat_n("doc", 200)
        .collect::<Vec<_>>()
        .join(",");
    let expr = format!("size([{refs}]) == 200 && doc.flag == true");
    let prog = CelProgram::compile(&expr).expect("compile");
    assert_eq!(prog.eval_bool(big_doc.as_bytes(), &key), CelMatch::Matched);

    // List exceeding MAX_LIST_LEN (256) fails closed with RuntimeError.
    let too_many = std::iter::repeat_n("1", 300).collect::<Vec<_>>().join(",");
    let over_prog = CelProgram::compile(&format!("size([{too_many}]) == 300")).expect("compile");
    assert_eq!(over_prog.eval_bool(b"{}", &key), CelMatch::RuntimeError);
}

#[test]
fn left_associative_binary_chain_respects_max_cel_depth() {
    let chain = (0..100)
        .map(|i| format!("{i}"))
        .collect::<Vec<_>>()
        .join(" + ");
    let err = CelProgram::compile(&chain).unwrap_err();
    assert!(matches!(err, CelError::TooDeep));
}
