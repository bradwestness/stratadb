//! Deterministic pure-Rust CEL filter compiler and evaluator for `Scan`, `GetMany`, and
//! `Patch` conditions (`specs/proto.md` §3.1, `S2`).
//!
//! Bindings:
//! - `doc`: the JSON document object
//! - `key`: list of typed hierarchical key elements (`key[0]`, `key[1]`, ...)
//!
//! Runtime evaluation errors (missing field, type mismatch, division by zero) evaluate to
//! [`CelMatch::RuntimeError`] (no match) so scans increment `filter_errors` without aborting.

mod eval;
mod lexer;
mod parser;
#[cfg(test)]
mod tests;

use strata_keys::KeyTuple;
use thiserror::Error;

pub use parser::{BinOp, Expr, Literal, UnaryOp};

/// Maximum permitted CEL expression length in bytes (`4 KiB`, `specs/proto.md` §3.1).
pub const MAX_CEL_EXPR_BYTES: usize = 4_096;

/// Maximum AST nesting depth permitted to prevent stack exhaustion on adversarial inputs.
pub const MAX_CEL_DEPTH: usize = 64;

/// Compile-time CEL expression error (mapped to `INVALID_ARGUMENT`).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum CelError {
    #[error("CEL expression exceeds {MAX_CEL_EXPR_BYTES} byte limit (got {0} bytes)")]
    TooLarge(usize),
    #[error("CEL expression nesting exceeds depth limit {MAX_CEL_DEPTH}")]
    TooDeep,
    #[error("CEL syntax error: {0}")]
    Syntax(String),
}

/// Outcome of evaluating a compiled boolean CEL filter against one `(doc, key)` pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CelMatch {
    /// Expression evaluated to `true`.
    Matched,
    /// Expression evaluated cleanly to `false`.
    NotMatched,
    /// Expression hit a runtime error (missing field, type mismatch, div-by-zero, non-bool root).
    /// Counts as no match and increments `filter_errors` on `Scan` / `GetMany` (`specs/proto.md` §3.1).
    RuntimeError,
}

/// Compiled immutable CEL filter expression ready for repeated evaluation across documents.
#[derive(Clone, Debug, PartialEq)]
pub struct CelProgram {
    source: String,
    ast: Expr,
}

impl CelProgram {
    /// Parses and validates a CEL expression within strict size and nesting bounds.
    pub fn compile(source: &str) -> Result<Self, CelError> {
        if source.len() > MAX_CEL_EXPR_BYTES {
            return Err(CelError::TooLarge(source.len()));
        }
        if source.trim().is_empty() {
            return Err(CelError::Syntax("empty CEL expression".to_owned()));
        }
        let tokens = lexer::tokenize(source)?;
        let ast = parser::parse(&tokens)?;
        Ok(Self {
            source: source.to_owned(),
            ast,
        })
    }

    /// Returns the original CEL expression source string.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Returns the compiled AST root (used by the Phase 5 query advisor/planner).
    #[must_use]
    pub const fn ast(&self) -> &Expr {
        &self.ast
    }

    /// Evaluates this compiled CEL expression against UTF-8 JSON `doc_json` and decoded `key`.
    #[must_use]
    pub fn eval_bool(&self, doc_json: &[u8], key: &KeyTuple) -> CelMatch {
        let Ok(doc) = serde_json::from_slice::<serde_json::Value>(doc_json) else {
            return CelMatch::RuntimeError;
        };
        eval::eval_root_bool(&self.ast, &doc, key)
    }
}
