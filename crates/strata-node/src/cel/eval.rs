//! Deterministic CEL evaluator supporting `doc`, `key`, cross-numeric comparisons,
//! string/collection helpers, and non-aborting runtime error tracking (`specs/proto.md` §3.1).

use std::cmp::Ordering;

use serde_json::Value as JsonValue;
use strata_keys::{KeyElement, KeyTuple};

use super::CelMatch;
use super::parser::{BinOp, Expr, Literal, UnaryOp};

#[derive(Clone, Debug)]
enum CelVal {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<Self>),
    Json(JsonValue),
}

pub(super) fn eval_root_bool(expr: &Expr, doc: &JsonValue, key: &KeyTuple) -> CelMatch {
    match eval_expr(expr, doc, key) {
        Ok(CelVal::Bool(true)) => CelMatch::Matched,
        Ok(CelVal::Bool(false)) => CelMatch::NotMatched,
        Ok(_) | Err(()) => CelMatch::RuntimeError,
    }
}

fn eval_expr(expr: &Expr, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    match expr {
        Expr::Literal(lit) => Ok(eval_literal(lit)),
        Expr::Ident(name) => eval_ident(name, doc, key),
        Expr::List(items) => eval_list(items, doc, key),
        Expr::Field { target, field } => eval_field(target, field, doc, key),
        Expr::Index { target, index } => eval_index(target, index, doc, key),
        Expr::Has { target, field } => Ok(eval_has(target, field, doc, key)),
        Expr::Call { name, args } => eval_call(name, args, doc, key),
        Expr::MethodCall {
            target,
            method,
            args,
        } => eval_method(target, method, args, doc, key),
        Expr::Unary { op, expr } => eval_unary(*op, expr, doc, key),
        Expr::Binary { op, left, right } => eval_binary(*op, left, right, doc, key),
        Expr::Conditional {
            cond,
            then_expr,
            else_expr,
        } => eval_conditional(cond, then_expr, else_expr, doc, key),
    }
}

fn eval_literal(lit: &Literal) -> CelVal {
    match lit {
        Literal::Null => CelVal::Null,
        Literal::Bool(b) => CelVal::Bool(*b),
        Literal::Int(n) => CelVal::Int(*n),
        Literal::Float(f) => CelVal::Float(*f),
        Literal::Str(s) => CelVal::Str(s.clone()),
    }
}

fn eval_ident(name: &str, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    match name {
        "doc" => Ok(CelVal::Json(doc.clone())),
        "key" => Ok(CelVal::List(key.0.iter().map(key_elem_to_val).collect())),
        _ => Err(()),
    }
}

fn eval_list(items: &[Expr], doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    let mut vals = Vec::with_capacity(items.len());
    for item in items {
        vals.push(eval_expr(item, doc, key)?);
    }
    Ok(CelVal::List(vals))
}

fn eval_field(target: &Expr, field: &str, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    let base = eval_expr(target, doc, key)?;
    match base {
        CelVal::Json(JsonValue::Object(map)) => map.get(field).map(json_to_val).ok_or(()),
        _ => Err(()),
    }
}

fn eval_has(target: &Expr, field: &str, doc: &JsonValue, key: &KeyTuple) -> CelVal {
    let Ok(base) = eval_expr(target, doc, key) else {
        return CelVal::Bool(false);
    };
    let present = matches!(base, CelVal::Json(JsonValue::Object(map)) if map.contains_key(field));
    CelVal::Bool(present)
}

fn eval_index(target: &Expr, index: &Expr, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    let base = eval_expr(target, doc, key)?;
    let idx = eval_expr(index, doc, key)?;
    match (base, idx) {
        (CelVal::List(items), CelVal::Int(i)) => usize::try_from(i)
            .ok()
            .and_then(|u| items.get(u).cloned())
            .ok_or(()),
        (CelVal::Json(JsonValue::Array(items)), CelVal::Int(i)) => usize::try_from(i)
            .ok()
            .and_then(|u| items.get(u).map(json_to_val))
            .ok_or(()),
        (CelVal::Json(JsonValue::Object(map)), CelVal::Str(k)) => {
            map.get(&k).map(json_to_val).ok_or(())
        }
        _ => Err(()),
    }
}

fn eval_call(name: &str, args: &[Expr], doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    if name == "size" && args.len() == 1 {
        let val = eval_expr(&args[0], doc, key)?;
        return val_size(&val);
    }
    Err(())
}

fn eval_method(
    target: &Expr,
    method: &str,
    args: &[Expr],
    doc: &JsonValue,
    key: &KeyTuple,
) -> Result<CelVal, ()> {
    let base = eval_expr(target, doc, key)?;
    if method == "size" && args.is_empty() {
        return val_size(&base);
    }
    if args.len() != 1 {
        return Err(());
    }
    let arg = eval_expr(&args[0], doc, key)?;
    let (CelVal::Str(s), CelVal::Str(pat)) = (base, arg) else {
        return Err(());
    };
    match method {
        "startsWith" => Ok(CelVal::Bool(s.starts_with(&pat))),
        "endsWith" => Ok(CelVal::Bool(s.ends_with(&pat))),
        "contains" => Ok(CelVal::Bool(s.contains(&pat))),
        _ => Err(()),
    }
}

fn val_size(val: &CelVal) -> Result<CelVal, ()> {
    let len = match val {
        CelVal::Str(s) => s.chars().count(),
        CelVal::Bytes(b) => b.len(),
        CelVal::List(l) => l.len(),
        CelVal::Json(JsonValue::Array(a)) => a.len(),
        CelVal::Json(JsonValue::Object(m)) => m.len(),
        _ => return Err(()),
    };
    Ok(CelVal::Int(i64::try_from(len).map_err(|_| ())?))
}

fn eval_unary(op: UnaryOp, expr: &Expr, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    let val = eval_expr(expr, doc, key)?;
    match (op, val) {
        (UnaryOp::Not, CelVal::Bool(b)) => Ok(CelVal::Bool(!b)),
        (UnaryOp::Neg, CelVal::Int(n)) => n.checked_neg().map(CelVal::Int).ok_or(()),
        (UnaryOp::Neg, CelVal::Float(f)) => Ok(CelVal::Float(-f)),
        _ => Err(()),
    }
}

fn eval_conditional(
    cond: &Expr,
    then_expr: &Expr,
    else_expr: &Expr,
    doc: &JsonValue,
    key: &KeyTuple,
) -> Result<CelVal, ()> {
    match eval_expr(cond, doc, key)? {
        CelVal::Bool(true) => eval_expr(then_expr, doc, key),
        CelVal::Bool(false) => eval_expr(else_expr, doc, key),
        _ => Err(()),
    }
}

fn eval_binary(
    op: BinOp,
    left: &Expr,
    right: &Expr,
    doc: &JsonValue,
    key: &KeyTuple,
) -> Result<CelVal, ()> {
    if op == BinOp::And {
        return eval_short_and(left, right, doc, key);
    }
    if op == BinOp::Or {
        return eval_short_or(left, right, doc, key);
    }
    let lhs = eval_expr(left, doc, key)?;
    let rhs = eval_expr(right, doc, key)?;
    match op {
        BinOp::Eq => Ok(CelVal::Bool(vals_equal(&lhs, &rhs)?)),
        BinOp::Ne => Ok(CelVal::Bool(!vals_equal(&lhs, &rhs)?)),
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => eval_ord(op, &lhs, &rhs),
        BinOp::In => eval_in(&lhs, &rhs),
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => {
            eval_arith(op, &lhs, &rhs)
        }
        BinOp::And | BinOp::Or => unreachable!(),
    }
}

fn eval_ord(op: BinOp, lhs: &CelVal, rhs: &CelVal) -> Result<CelVal, ()> {
    let ord = vals_cmp(lhs, rhs)?;
    let matched = match op {
        BinOp::Lt => ord == Ordering::Less,
        BinOp::Le => ord != Ordering::Greater,
        BinOp::Gt => ord == Ordering::Greater,
        BinOp::Ge => ord != Ordering::Less,
        _ => unreachable!(),
    };
    Ok(CelVal::Bool(matched))
}

fn eval_short_and(
    left: &Expr,
    right: &Expr,
    doc: &JsonValue,
    key: &KeyTuple,
) -> Result<CelVal, ()> {
    let l = eval_expr(left, doc, key);
    if matches!(l, Ok(CelVal::Bool(false))) {
        return Ok(CelVal::Bool(false));
    }
    let r = eval_expr(right, doc, key);
    if matches!(r, Ok(CelVal::Bool(false))) {
        return Ok(CelVal::Bool(false));
    }
    match (l, r) {
        (Ok(CelVal::Bool(true)), Ok(CelVal::Bool(true))) => Ok(CelVal::Bool(true)),
        _ => Err(()),
    }
}

fn eval_short_or(left: &Expr, right: &Expr, doc: &JsonValue, key: &KeyTuple) -> Result<CelVal, ()> {
    let l = eval_expr(left, doc, key);
    if matches!(l, Ok(CelVal::Bool(true))) {
        return Ok(CelVal::Bool(true));
    }
    let r = eval_expr(right, doc, key);
    if matches!(r, Ok(CelVal::Bool(true))) {
        return Ok(CelVal::Bool(true));
    }
    match (l, r) {
        (Ok(CelVal::Bool(false)), Ok(CelVal::Bool(false))) => Ok(CelVal::Bool(false)),
        _ => Err(()),
    }
}

fn eval_in(needle: &CelVal, haystack: &CelVal) -> Result<CelVal, ()> {
    match haystack {
        CelVal::List(items) => {
            for item in items {
                if vals_equal(needle, item).unwrap_or(false) {
                    return Ok(CelVal::Bool(true));
                }
            }
            Ok(CelVal::Bool(false))
        }
        CelVal::Json(JsonValue::Array(items)) => {
            for item in items {
                if vals_equal(needle, &json_to_val(item)).unwrap_or(false) {
                    return Ok(CelVal::Bool(true));
                }
            }
            Ok(CelVal::Bool(false))
        }
        CelVal::Json(JsonValue::Object(map)) => match needle {
            CelVal::Str(k) => Ok(CelVal::Bool(map.contains_key(k))),
            _ => Err(()),
        },
        _ => Err(()),
    }
}

const MAX_CONCAT_BYTES: usize = 64 * 1024;

fn eval_arith(op: BinOp, lhs: &CelVal, rhs: &CelVal) -> Result<CelVal, ()> {
    if op == BinOp::Add
        && let (CelVal::Str(a), CelVal::Str(b)) = (lhs, rhs)
    {
        if a.len().saturating_add(b.len()) > MAX_CONCAT_BYTES {
            return Err(());
        }
        return Ok(CelVal::Str(format!("{a}{b}")));
    }
    if let (CelVal::Int(a), CelVal::Int(b)) = (lhs, rhs) {
        return eval_int_arith(op, *a, *b);
    }
    let (Some(a), Some(b)) = (as_f64(lhs), as_f64(rhs)) else {
        return Err(());
    };
    let out = match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div if b != 0.0 => a / b,
        _ => return Err(()),
    };
    out.is_finite().then_some(CelVal::Float(out)).ok_or(())
}

fn eval_int_arith(op: BinOp, a: i64, b: i64) -> Result<CelVal, ()> {
    let out = match op {
        BinOp::Add => a.checked_add(b),
        BinOp::Sub => a.checked_sub(b),
        BinOp::Mul => a.checked_mul(b),
        BinOp::Div => (b != 0).then(|| a.checked_div(b)).flatten(),
        BinOp::Rem => (b != 0).then(|| a.checked_rem(b)).flatten(),
        _ => None,
    };
    out.map(CelVal::Int).ok_or(())
}

fn vals_equal(lhs: &CelVal, rhs: &CelVal) -> Result<bool, ()> {
    match (lhs, rhs) {
        (CelVal::Null, CelVal::Null) => Ok(true),
        (CelVal::Null, _) | (_, CelVal::Null) => Ok(false),
        (CelVal::Bool(a), CelVal::Bool(b)) => Ok(a == b),
        (CelVal::Str(a), CelVal::Str(b)) => Ok(a == b),
        (CelVal::Bytes(a), CelVal::Bytes(b)) => Ok(a == b),
        _ => Ok(vals_cmp(lhs, rhs)? == Ordering::Equal),
    }
}

fn vals_cmp(lhs: &CelVal, rhs: &CelVal) -> Result<Ordering, ()> {
    match (lhs, rhs) {
        (CelVal::Str(a), CelVal::Str(b)) => return Ok(a.cmp(b)),
        (CelVal::Int(a), CelVal::Int(b)) => return Ok(a.cmp(b)),
        (CelVal::Uint(a), CelVal::Uint(b)) => return Ok(a.cmp(b)),
        (CelVal::Int(a), CelVal::Uint(b)) => return Ok(i128::from(*a).cmp(&i128::from(*b))),
        (CelVal::Uint(a), CelVal::Int(b)) => return Ok(i128::from(*a).cmp(&i128::from(*b))),
        _ => {}
    }
    if let (Some(a), Some(b)) = (as_f64(lhs), as_f64(rhs)) {
        return a.partial_cmp(&b).ok_or(());
    }
    Err(())
}

#[allow(clippy::cast_precision_loss)]
const fn as_f64(val: &CelVal) -> Option<f64> {
    match val {
        CelVal::Int(n) => Some(*n as f64),
        CelVal::Uint(n) => Some(*n as f64),
        CelVal::Float(f) => Some(*f),
        _ => None,
    }
}

fn json_to_val(v: &JsonValue) -> CelVal {
    match v {
        JsonValue::Null => CelVal::Null,
        JsonValue::Bool(b) => CelVal::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                CelVal::Int(i)
            } else if let Some(u) = n.as_u64() {
                CelVal::Uint(u)
            } else if let Some(f) = n.as_f64() {
                CelVal::Float(f)
            } else {
                CelVal::Null
            }
        }
        JsonValue::String(s) => CelVal::Str(s.clone()),
        other => CelVal::Json(other.clone()),
    }
}

fn key_elem_to_val(elem: &KeyElement) -> CelVal {
    match elem {
        KeyElement::String(s) => CelVal::Str(s.clone()),
        KeyElement::Int64(n) => CelVal::Int(*n),
        KeyElement::Uint64(n) => CelVal::Uint(*n),
        KeyElement::Float64(f) => CelVal::Float(*f),
        KeyElement::Bool(b) => CelVal::Bool(*b),
        KeyElement::Bytes(b) => CelVal::Bytes(b.to_vec()),
        KeyElement::Uuid(u) => CelVal::Str(u.to_string()),
        KeyElement::Null => CelVal::Null,
        KeyElement::Timestamp(t) => CelVal::Int(*t),
    }
}
