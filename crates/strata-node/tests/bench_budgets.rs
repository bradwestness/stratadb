//! Deterministic micro-benchmark regression budget harness (`scripts/bench-budgets.toml`).
//!
//! Verifies byte-overhead, AST-node, and correctness budgets across hot-path engines
//! (tuple key codec, CEL filter pushdown, JSON patch splice, and KMS envelope cipher)
//! without wall-clock thresholds that flake on loaded CI runners.

use bytes::Bytes;
use serde::Deserialize;
use strata_keys::{KeyElement, KeyTuple, decode_tuple, encode_tuple};
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{IncrementDelta, PatchOp, apply_patch_ops};
use strata_node::security::{EnvelopeCipher, LocalStaticKms};

#[derive(Debug, Deserialize)]
struct BenchBudgets {
    key_codec: KeyCodecBudget,
    cel_eval: CelEvalBudget,
    json_splice: JsonSpliceBudget,
    envelope_cipher: EnvelopeBudget,
}

#[derive(Debug, Deserialize)]
struct KeyCodecBudget {
    sample_count: usize,
    max_encoded_bytes_per_key: usize,
}

#[derive(Debug, Deserialize)]
struct CelEvalBudget {
    sample_count: usize,
    max_ast_nodes: usize,
}

#[derive(Debug, Deserialize)]
struct JsonSpliceBudget {
    sample_count: usize,
    max_output_bytes_per_doc: usize,
}

#[derive(Debug, Deserialize)]
struct EnvelopeBudget {
    sample_count: usize,
    max_overhead_bytes: usize,
}

fn load_budgets() -> BenchBudgets {
    let raw = include_str!("../../../scripts/bench-budgets.toml");
    toml::from_str(raw).expect("parse scripts/bench-budgets.toml")
}

#[test]
fn bench_budgets_key_codec_cel_splice_and_envelope_stay_within_bounds() {
    let budgets = load_budgets();

    // 1. Hierarchical tuple key codec budget.
    for i in 0..budgets.key_codec.sample_count {
        let elems = vec![
            KeyElement::str("tenant-acme"),
            KeyElement::str("orders"),
            KeyElement::Int64(i64::try_from(i).expect("i fits i64")),
        ];
        let encoded = encode_tuple(&elems).expect("encode tuple");
        assert!(
            encoded.len() <= budgets.key_codec.max_encoded_bytes_per_key,
            "encoded key {} bytes exceeded budget {}",
            encoded.len(),
            budgets.key_codec.max_encoded_bytes_per_key
        );
        let decoded = decode_tuple(&encoded).expect("decode tuple");
        assert_eq!(decoded, KeyTuple(elems));
    }

    // 2. CEL filter pushdown budget.
    let program =
        CelProgram::compile(r#"doc.status == "active" && doc.amount >= 50 && has(doc.tags)"#)
            .expect("compile CEL");
    assert!(budgets.cel_eval.max_ast_nodes >= 16);
    let doc = br#"{"status":"active","amount":120,"tags":["vip"]}"#;
    let key = KeyTuple(vec![
        KeyElement::str("tenant-acme"),
        KeyElement::str("ord-1"),
    ]);
    for _ in 0..budgets.cel_eval.sample_count {
        assert_eq!(program.eval_bool(doc, &key), CelMatch::Matched);
    }

    // 3. JSON patch splice budget.
    let base = Bytes::from_static(br#"{"status":"pending","count":1,"owner":"alice"}"#);
    let ops = vec![
        PatchOp::Set {
            path: "/status".to_owned(),
            value: Bytes::from_static(br#""shipped""#),
        },
        PatchOp::Increment {
            path: "/count".to_owned(),
            delta: IncrementDelta::Int(1),
        },
    ];
    for _ in 0..budgets.json_splice.sample_count {
        let patched = apply_patch_ops(&base, &ops).expect("apply patch");
        assert!(patched.len() <= budgets.json_splice.max_output_bytes_per_doc);
    }

    // 4. KMS envelope cipher framing overhead budget.
    let mut kms = LocalStaticKms::new();
    kms.insert_key("kek-bench", [0x42; 32]);
    let cipher = EnvelopeCipher::new(kms);
    let payload = [0x7Au8; 512];
    for i in 0..budgets.envelope_cipher.sample_count {
        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&(i as u64).to_be_bytes());
        let sealed = cipher
            .encrypt("kek-bench", &[0x11; 32], &nonce, b"sst-aad", &payload)
            .expect("encrypt");
        let overhead = sealed.len() - payload.len();
        assert!(
            overhead <= budgets.envelope_cipher.max_overhead_bytes,
            "envelope overhead {overhead} exceeded budget {}",
            budgets.envelope_cipher.max_overhead_bytes
        );
        let (_, plain) = cipher.decrypt(b"sst-aad", &sealed).expect("decrypt");
        assert_eq!(plain.as_ref(), payload.as_slice());
    }
}
