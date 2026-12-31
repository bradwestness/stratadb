//! Permanent CI live-wiring anti-regression gate (`specs/conformance.md` / Phase 5.2).
//!
//! Scans non-test production source files in `crates/strata-server/src/`,
//! `crates/strata-client/src/`, and `crates/strata-conformance/src/bin/rust_runner/`
//! (stripping `#[cfg(...test...)]` items, comments, and string literals, and requiring
//! call-site references outside defining files for crate-local symbols) so library-only
//! unwired engines or conformance HTTP bypasses can never pass CI silently again.

use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("canonical repo root")
}

/// Strips `//` line comments, nested `/* ... */` block comments, string literals, and any
/// item/module annotated with `#[cfg(test)]`, `#[cfg(any(test, ...))]`, or `#[cfg(all(test, ...))]`.
fn sanitize_production_rust(src: &str) -> String {
    let code_only = strip_comments_and_strings(src);
    strip_cfg_test_items(&code_only)
}

fn strip_comments_and_strings(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < bytes.len() {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i + 2);
            out.push(' ');
            continue;
        }
        if bytes[i] == b'"' {
            i = skip_string_literal(bytes, i + 1);
            out.push_str("\"\"");
            continue;
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

fn skip_block_comment(bytes: &[u8], mut i: usize) -> usize {
    let mut depth = 1_usize;
    while i < bytes.len() && depth > 0 {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn skip_string_literal(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i = (i + 2).min(bytes.len());
        } else if bytes[i] == b'"' {
            return i + 1;
        } else {
            i += 1;
        }
    }
    i
}

fn is_cfg_test_attr(line: &str) -> bool {
    let compact: String = line.chars().filter(|c| !c.is_whitespace()).collect();
    compact.starts_with("#[cfg(test)]")
        || compact.starts_with("#[cfg(any(test,")
        || compact.starts_with("#[cfg(all(test,")
        || compact.contains(",test))]")
}

fn strip_cfg_test_items(code: &str) -> String {
    let mut out = String::with_capacity(code.len());
    let mut skipping = false;
    let mut brace_depth = 0_usize;
    let mut saw_open_brace = false;
    for line in code.lines() {
        if !skipping && is_cfg_test_attr(line) {
            skipping = true;
            brace_depth = 0;
            saw_open_brace = false;
            continue;
        }
        if skipping {
            for ch in line.chars() {
                if ch == '{' {
                    brace_depth += 1;
                    saw_open_brace = true;
                } else if ch == '}' {
                    brace_depth = brace_depth.saturating_sub(1);
                }
            }
            if (saw_open_brace && brace_depth == 0)
                || (!saw_open_brace && line.trim_end().ends_with(';'))
            {
                skipping = false;
            }
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

fn collect_non_test_rs(dir: &Path, out: &mut Vec<(PathBuf, String)>) {
    let entries = fs::read_dir(dir).unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()));
    for entry in entries {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            if path.file_name().and_then(|n| n.to_str()) == Some("tests") {
                continue;
            }
            collect_non_test_rs(&path, out);
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name == "tests.rs" || name.ends_with("_tests.rs") || name.ends_with("_test.rs") {
            continue;
        }
        let raw =
            fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        out.push((path, sanitize_production_rust(&raw)));
    }
}

fn contains_ident(code: &str, ident: &str) -> bool {
    code.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|tok| tok == ident)
}

fn assert_wired(
    corpus: &[(PathBuf, String)],
    scope: &str,
    required: &[(&str, Option<&str>, &str)],
) {
    let mut missing = Vec::new();
    for &(symbol, exclude_suffix, description) in required {
        let found = corpus.iter().any(|(path, text)| {
            let excluded =
                exclude_suffix.is_some_and(|suffix| path.to_string_lossy().ends_with(suffix));
            !excluded && contains_ident(text, symbol)
        });
        if !found {
            missing.push(format!("  - `{symbol}` ({description})"));
        }
    }
    assert!(
        missing.is_empty(),
        "CI live-wiring gate failed for {scope}! The following critical symbols are not \
         referenced in non-test production code:\n{}",
        missing.join("\n")
    );
}

#[test]
fn server_production_code_wires_all_critical_node_engines() {
    let root = repo_root();
    let mut server_src = Vec::new();
    collect_non_test_rs(&root.join("crates/strata-server/src"), &mut server_src);
    assert!(
        server_src.len() >= 20,
        "expected >= 20 server production source files, found {}",
        server_src.len()
    );

    assert_wired(
        &server_src,
        "crates/strata-server/src",
        &[
            (
                "plan_initial_placement",
                None,
                "multi-zone placement planner for dynamic keyspaces & auto-splits",
            ),
            (
                "plan_rebalance_with_replica_constraint",
                None,
                "decentralized profile-segregated ownership rebalancer",
            ),
            (
                "should_auto_split",
                None,
                "decentralized auto-split trigger evaluator (size & write QPS)",
            ),
            (
                "CompetingDispatcher",
                None,
                "brokerless competing-consumer dispatcher with durable ack-bitmap",
            ),
            (
                "delete_range_with_schema",
                None,
                "atomic key-range deletion with local secondary-index cleanup",
            ),
            (
                "sweep_idle_consumers",
                None,
                "background idle consumer-group auto-expiry sweep",
            ),
            (
                "set_upgrade_gate",
                None,
                "rolling-upgrade automation gate persistence handler",
            ),
            (
                "is_automation_paused",
                None,
                "rolling-upgrade automation pause enforcement in background loops",
            ),
            (
                "WarmFollowerRegistry",
                Some("runtime/warm_follower_runtime.rs"),
                "remote memory-object warm follower attachment & EVENTUAL read serving",
            ),
            (
                "check_no_self_lockout",
                Some("grpc/auth.rs"),
                "ApplySchema namespace access anti-self-lockout guard",
            ),
            (
                "set_primary_clock_skew_clamps",
                Some("observability/metrics.rs"),
                "BoundedHlc clock-skew clamp telemetry export",
            ),
        ],
    );
}

#[test]
fn client_production_code_wires_leases_competing_and_range_delete() {
    let root = repo_root();
    let mut client_src = Vec::new();
    collect_non_test_rs(&root.join("crates/strata-client/src"), &mut client_src);
    assert!(
        client_src.len() >= 10,
        "expected >= 10 client production source files, found {}",
        client_src.len()
    );

    assert_wired(
        &client_src,
        "crates/strata-client/src",
        &[
            (
                "LeaseDoc",
                None,
                "live consumer-group lease coordination over {ks}.leases.{consumer}",
            ),
            (
                "CompetingFeedConsumer",
                Some("competing/mod.rs"),
                "brokerless competing-consumer SDK worker loop exported & wired on StrataClient",
            ),
            (
                "SnapshotHandoffBuilder",
                None,
                "gap-free multi-partition snapshot-to-subscribe handoff",
            ),
            (
                "execute_non_idempotent_write",
                Some("client/retry.rs"),
                "fail-closed non-idempotent range-delete RPC execution",
            ),
            (
                "set_upgrade_gate",
                Some("lib.rs"),
                "rolling-upgrade gate admin SDK method",
            ),
            (
                "index_scan",
                Some("lib.rs"),
                "local & global secondary-index query routing & staleness verification",
            ),
        ],
    );
}

#[test]
fn rust_conformance_runner_uses_real_strata_client_without_http_bypass() {
    let root = repo_root();
    let runner_dir = root.join("crates/strata-conformance/src/bin/rust_runner");
    assert!(
        !runner_dir.join("http.rs").exists(),
        "bespoke HTTP bypass `crates/strata-conformance/src/bin/rust_runner/http.rs` must not exist"
    );

    let mut runner_src = Vec::new();
    collect_non_test_rs(&runner_dir, &mut runner_src);
    assert_wired(
        &runner_src,
        "crates/strata-conformance/src/bin/rust_runner",
        &[("StrataClient", None, "native Rust SDK gRPC client")],
    );
    for (path, text) in &runner_src {
        for forbidden in ["TcpStream", "TcpSocket", "Channel"] {
            assert!(
                !contains_ident(text, forbidden),
                "rust_runner file {} must not open raw transport bypass `{forbidden}`",
                path.display()
            );
        }
    }
}
