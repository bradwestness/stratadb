//! Client-side query recommendation engine and literal-stripping CEL shape normalizer
//! (`specs/client-behavior.md` §4, conformance `QM-01`..`QM-05`).

use std::collections::BTreeSet;

use crate::catalog::{IndexKeyLevelDef, IndexScope, KeyLevelKind, KeyspaceSchema};
use crate::cel::{BinOp, CelProgram, Expr, Literal, UnaryOp};

/// Minimum `keys_examined / max(docs_returned, 1)` waste ratio before suggesting a new index.
pub const WASTE_RATIO_THRESHOLD: f64 = 20.0;

/// Minimum estimated read reduction factor required to suggest a new secondary index.
pub const MIN_ESTIMATED_REDUCTION: f64 = 10.0;

/// Query execution telemetry evaluated by [`analyze_query`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryMetricsSummary {
    pub keys_examined: u64,
    pub docs_returned: u64,
    pub used_index: bool,
    pub index_name: Option<String>,
    pub linearizable: bool,
}

impl QueryMetricsSummary {
    /// Returns `keys_examined / max(docs_returned, 1)`.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn waste_ratio(&self) -> f64 {
        self.keys_examined as f64 / self.docs_returned.max(1) as f64
    }
}

/// Kind of predicate extracted from a top-level CEL `&&` conjunction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ClauseKind {
    Equality,
    Range,
    KeyIndex(usize),
}

/// One field predicate extracted from a CEL filter without retaining its literal value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtractedPredicate {
    /// Dot-separated JSON field path (`status`, `meta.region`) or `key[i]`.
    pub field_path: String,
    pub kind: ClauseKind,
    pub inferred_type: KeyLevelKind,
}

/// Structured recommendation category emitted by [`analyze_query`].
#[derive(Clone, Debug, PartialEq)]
pub enum RecommendationKind {
    PotentialIndex {
        suggested_name: String,
        scope: IndexScope,
        key_levels: Vec<IndexKeyLevelDef>,
        estimated_reduction: f64,
        schema_snippet: String,
    },
    KeyPatternRewrite {
        key_index: usize,
    },
    UtilizedIndex {
        index_name: String,
    },
    Consistency,
}

/// Actionable client-side query optimization recommendation.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryRecommendation {
    pub kind: RecommendationKind,
    pub rationale: String,
}

/// Flattens top-level `&&` conjunctions in deterministic left-to-right order.
#[must_use]
pub fn split_top_level_and(ast: &Expr) -> Vec<&Expr> {
    let mut out = Vec::new();
    collect_and_clauses(ast, &mut out);
    out
}

fn collect_and_clauses<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::Binary {
        op: BinOp::And,
        left,
        right,
    } = expr
    {
        collect_and_clauses(left, out);
        collect_and_clauses(right, out);
    } else {
        out.push(expr);
    }
}

/// Deterministically renders a CEL AST with every scalar literal replaced by `?` so zero user
/// data or PII is ever stored in advice summaries (`specs/formats.md` §5, conformance `QM-05`).
#[must_use]
pub fn normalize_filter_shape(ast: &Expr) -> String {
    let mut buf = String::new();
    write_normalized(ast, &mut buf);
    buf
}

fn write_normalized(expr: &Expr, out: &mut String) {
    match expr {
        Expr::Literal(_) => out.push('?'),
        Expr::Ident(name) => out.push_str(name),
        Expr::List(_) => out.push_str("[?]"),
        Expr::Field { target, field } => {
            write_normalized(target, out);
            out.push('.');
            out.push_str(field);
        }
        Expr::Index { target, index } => {
            write_normalized(target, out);
            out.push('[');
            if matches!(target.as_ref(), Expr::Ident(name) if name == "key")
                && let Expr::Literal(Literal::Int(idx)) = index.as_ref()
            {
                out.push_str(&idx.to_string());
            } else {
                write_normalized(index, out);
            }
            out.push(']');
        }
        Expr::Has { target, field } => {
            out.push_str("has(");
            write_normalized(target, out);
            out.push('.');
            out.push_str(field);
            out.push(')');
        }
        Expr::Call { name, args } => write_call_normalized(name, args, out),
        Expr::MethodCall {
            target,
            method,
            args,
        } => {
            write_normalized(target, out);
            out.push('.');
            write_call_normalized(method, args, out);
        }
        Expr::Unary { op, expr } => {
            out.push(if *op == UnaryOp::Not { '!' } else { '-' });
            write_normalized(expr, out);
        }
        Expr::Binary { op, left, right } => {
            out.push('(');
            write_normalized(left, out);
            out.push(' ');
            out.push_str(bin_op_str(*op));
            out.push(' ');
            write_normalized(right, out);
            out.push(')');
        }
        Expr::Conditional {
            cond,
            then_expr,
            else_expr,
        } => {
            out.push('(');
            write_normalized(cond, out);
            out.push_str(" ? ");
            write_normalized(then_expr, out);
            out.push_str(" : ");
            write_normalized(else_expr, out);
            out.push(')');
        }
    }
}

fn write_call_normalized(name: &str, args: &[Expr], out: &mut String) {
    out.push_str(name);
    out.push('(');
    for (i, arg) in args.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        write_normalized(arg, out);
    }
    out.push(')');
}

const fn bin_op_str(op: BinOp) -> &'static str {
    match op {
        BinOp::Or => "||",
        BinOp::And => "&&",
        BinOp::Eq => "==",
        BinOp::Ne => "!=",
        BinOp::Lt => "<",
        BinOp::Le => "<=",
        BinOp::Gt => ">",
        BinOp::Ge => ">=",
        BinOp::In => "in",
        BinOp::Add => "+",
        BinOp::Sub => "-",
        BinOp::Mul => "*",
        BinOp::Div => "/",
        BinOp::Rem => "%",
    }
}

/// Extracts indexable `doc.*` and `key[i]` predicates from top-level `&&` clauses of `ast`.
#[must_use]
pub fn extract_filter_predicates(ast: &Expr) -> Vec<ExtractedPredicate> {
    let mut out = Vec::new();
    for clause in split_top_level_and(ast) {
        if let Some(pred) = extract_clause_predicate(clause) {
            out.push(pred);
        }
    }
    out
}

fn extract_clause_predicate(clause: &Expr) -> Option<ExtractedPredicate> {
    let Expr::Binary { op, left, right } = clause else {
        return None;
    };
    let is_eq = *op == BinOp::Eq;
    let is_range = matches!(op, BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge);
    if !is_eq && !is_range {
        return None;
    }
    extract_side_predicate(left, right, is_eq)
        .or_else(|| extract_side_predicate(right, left, is_eq))
}

fn extract_side_predicate(
    field_expr: &Expr,
    lit_expr: &Expr,
    is_eq: bool,
) -> Option<ExtractedPredicate> {
    let inferred_type = infer_literal_kind(lit_expr)?;
    if let Some(idx) = extract_key_index(field_expr) {
        return Some(ExtractedPredicate {
            field_path: format!("key[{idx}]"),
            kind: ClauseKind::KeyIndex(idx),
            inferred_type,
        });
    }
    let doc_path = extract_doc_field_path(field_expr)?;
    Some(ExtractedPredicate {
        field_path: doc_path,
        kind: if is_eq {
            ClauseKind::Equality
        } else {
            ClauseKind::Range
        },
        inferred_type,
    })
}

fn extract_key_index(expr: &Expr) -> Option<usize> {
    let Expr::Index { target, index } = expr else {
        return None;
    };
    if !matches!(target.as_ref(), Expr::Ident(name) if name == "key") {
        return None;
    }
    let Expr::Literal(Literal::Int(idx)) = index.as_ref() else {
        return None;
    };
    usize::try_from(*idx).ok()
}

fn extract_doc_field_path(expr: &Expr) -> Option<String> {
    let mut segs = Vec::new();
    let mut cur = expr;
    while let Expr::Field { target, field } = cur {
        segs.push(field.as_str());
        cur = target;
    }
    if !matches!(cur, Expr::Ident(name) if name == "doc") || segs.is_empty() {
        return None;
    }
    segs.reverse();
    Some(segs.join("."))
}

const fn infer_literal_kind(expr: &Expr) -> Option<KeyLevelKind> {
    match expr {
        Expr::Literal(Literal::Str(_)) => Some(KeyLevelKind::String),
        Expr::Literal(Literal::Int(_)) => Some(KeyLevelKind::Int64),
        Expr::Literal(Literal::Float(_)) => Some(KeyLevelKind::Float64),
        Expr::Literal(Literal::Bool(_)) => Some(KeyLevelKind::Bool),
        _ => None,
    }
}

/// Evaluates observed query metrics and optional compiled CEL filter against `schema`, returning
/// zero-mutation client-side recommendations (`specs/client-behavior.md` §4).
#[must_use]
pub fn analyze_query(
    schema: &KeyspaceSchema,
    pattern_exact_prefix_len: usize,
    filter: Option<&CelProgram>,
    metrics: &QueryMetricsSummary,
) -> Vec<QueryRecommendation> {
    let mut recs = Vec::new();
    if metrics.used_index
        && let Some(name) = &metrics.index_name
    {
        recs.push(QueryRecommendation {
            kind: RecommendationKind::UtilizedIndex {
                index_name: name.clone(),
            },
            rationale: format!("scan utilized secondary index {name:?}"),
        });
    }

    let predicates = filter.map_or_else(Vec::new, |p| extract_filter_predicates(p.ast()));
    let mut seen_key_idx = BTreeSet::new();
    for pred in &predicates {
        if let ClauseKind::KeyIndex(idx) = pred.kind
            && seen_key_idx.insert(idx)
        {
            recs.push(QueryRecommendation {
                kind: RecommendationKind::KeyPatternRewrite { key_index: idx },
                rationale: format!(
                    "move predicate on key[{idx}] from filter_cel into ScanRequest.pattern for direct key-range pruning"
                ),
            });
        }
    }

    if !metrics.used_index
        && let Some(rec) =
            maybe_suggest_index(schema, pattern_exact_prefix_len, &predicates, metrics)
    {
        recs.push(rec);
    }

    if metrics.linearizable && metrics.keys_examined >= 100 {
        recs.push(QueryRecommendation {
            kind: RecommendationKind::Consistency,
            rationale: "consider EVENTUAL read consistency if bounded staleness is acceptable to avoid read-index round-trips".to_owned(),
        });
    }
    recs
}

fn maybe_suggest_index(
    schema: &KeyspaceSchema,
    pattern_exact_prefix_len: usize,
    predicates: &[ExtractedPredicate],
    metrics: &QueryMetricsSummary,
) -> Option<QueryRecommendation> {
    let waste = metrics.waste_ratio();
    if waste <= WASTE_RATIO_THRESHOLD || waste < MIN_ESTIMATED_REDUCTION {
        return None;
    }
    let mut doc_preds: Vec<&ExtractedPredicate> = predicates
        .iter()
        .filter(|p| !matches!(p.kind, ClauseKind::KeyIndex(_)))
        .collect();
    if doc_preds.is_empty() {
        return None;
    }
    // Order equality columns ahead of range columns, then deterministically by field path.
    doc_preds.sort_by(|a, b| a.kind.cmp(&b.kind).then(a.field_path.cmp(&b.field_path)));
    doc_preds.dedup_by(|a, b| a.field_path == b.field_path);

    let (scope, key_levels, suggested_name) =
        build_suggested_index(schema, pattern_exact_prefix_len, &doc_preds);
    let snippet = format_schema_snippet(&suggested_name, scope, &key_levels);
    Some(QueryRecommendation {
        kind: RecommendationKind::PotentialIndex {
            suggested_name,
            scope,
            key_levels,
            estimated_reduction: waste,
            schema_snippet: snippet,
        },
        rationale: format!(
            "scan examined {} keys to return {} docs (waste_ratio={waste:.1}x); adding this index can reduce reads by ~{waste:.1}x",
            metrics.keys_examined, metrics.docs_returned
        ),
    })
}

pub(super) fn build_suggested_index(
    schema: &KeyspaceSchema,
    pattern_exact_prefix_len: usize,
    doc_preds: &[&ExtractedPredicate],
) -> (IndexScope, Vec<IndexKeyLevelDef>, String) {
    let use_local =
        schema.group_depth >= 1 && pattern_exact_prefix_len >= schema.group_depth as usize;
    let scope = if use_local {
        IndexScope::Local
    } else {
        IndexScope::Global
    };
    let mut levels = Vec::new();
    if use_local {
        for lvl in schema.key_levels.iter().take(schema.group_depth as usize) {
            levels.push(IndexKeyLevelDef {
                name: lvl.name.clone(),
                level_type: lvl.level_type,
                source_expr: format!("$key.{}", lvl.name),
            });
        }
    }
    let mut name_parts = Vec::new();
    for pred in doc_preds.iter().take(4) {
        let col_name = sanitize_ident(&pred.field_path);
        name_parts.push(col_name.clone());
        levels.push(IndexKeyLevelDef {
            name: col_name,
            level_type: pred.inferred_type,
            source_expr: format!("$.{}", pred.field_path),
        });
    }
    let suggested_name = format!("by_{}", name_parts.join("_"));
    (scope, levels, suggested_name)
}

fn sanitize_ident(field_path: &str) -> String {
    let mut out = String::with_capacity(field_path.len());
    for ch in field_path.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    if out.is_empty() || !out.as_bytes()[0].is_ascii_lowercase() {
        format!("f_{out}")
    } else {
        out
    }
}

fn format_schema_snippet(name: &str, scope: IndexScope, levels: &[IndexKeyLevelDef]) -> String {
    let scope_str = if scope == IndexScope::Local {
        "local"
    } else {
        "global"
    };
    let cols: Vec<String> = levels
        .iter()
        .map(|l| format!("{} ({:?}) <- {}", l.name, l.level_type, l.source_expr))
        .collect();
    format!("index {name} [{scope_str}]: {}", cols.join(", "))
}
