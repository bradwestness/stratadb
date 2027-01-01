//! Deterministic CEL evaluator supporting `doc`, `key`, cross-numeric comparisons,
//! string/collection helpers, and non-aborting runtime error tracking (`specs/proto.md` §3.1).
//!
//! Borrows document JSON subtrees by reference (`CelVal<'a>`) so referencing `doc` never
//! deep-clones the document payload, and enforces a strict per-evaluation step budget.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::Value as JsonValue;
use strata_keys::{KeyElement, KeyTuple};

use super::CelMatch;
use super::parser::{BinOp, Expr, Literal, UnaryOp};

const MAX_EVAL_STEPS: usize = 4_096;
const MAX_LIST_LEN: usize = 256;
const MAX_CONCAT_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
enum CelVal<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(Cow<'a, str>),
    Bytes(&'a [u8]),
    List(Vec<Self>),
    Json(&'a JsonValue),
}

struct EvalCtx<'a> {
    doc: &'a JsonValue,
    key: &'a KeyTuple,
    steps_remaining: usize,
}

impl EvalCtx<'_> {
    fn tick(&mut self) -> Result<(), ()> {
        if self.steps_remaining == 0 {
            return Err(());
        }
        self.steps_remaining -= 1;
        Ok(())
    }
}

pub(super) fn eval_root_bool(expr: &Expr, doc: &JsonValue, key: &KeyTuple) -> CelMatch {
    let mut ctx = EvalCtx {
        doc,
        key,
        steps_remaining: MAX_EVAL_STEPS,
    };
    match eval_expr(expr, &mut ctx) {
        Ok(CelVal::Bool(true)) => CelMatch::Matched,
        Ok(CelVal::Bool(false)) => CelMatch::NotMatched,
        Ok(_) | Err(()) => CelMatch::RuntimeError,
    }
}

fn eval_expr<'a>(expr: &'a Expr, ctx: &mut EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    ctx.tick()?;
    match expr {
        Expr::Literal(lit) => Ok(eval_literal(lit)),
        Expr::Ident(name) => eval_ident(name, ctx),
        Expr::List(items) => eval_list(items, ctx),
        Expr::Field { target, field } => eval_field(target, field, ctx),
        Expr::Index { target, index } => eval_index(target, index, ctx),
        Expr::Has { target, field } => Ok(eval_has(target, field, ctx)),
        Expr::Call { name, args } => eval_call(name, args, ctx),
        Expr::MethodCall {
            target,
            method,
            args,
        } => eval_method(target, method, args, ctx),
        Expr::Unary { op, expr } => eval_unary(*op, expr, ctx),
        Expr::Binary { op, left, right } => eval_binary(*op, left, right, ctx),
        Expr::Conditional {
            cond,
            then_expr,
            else_expr,
        } => eval_conditional(cond, then_expr, else_expr, ctx),
    }
}

fn eval_literal(lit: &Literal) -> CelVal<'_> {
    match lit {
        Literal::Null => CelVal::Null,
        Literal::Bool(b) => CelVal::Bool(*b),
        Literal::Int(n) => CelVal::Int(*n),
        Literal::Float(f) => CelVal::Float(*f),
        Literal::Str(s) => CelVal::Str(Cow::Borrowed(s.as_str())),
    }
}

fn eval_ident<'a>(name: &str, ctx: &EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    match name {
        "doc" => Ok(CelVal::Json(ctx.doc)),
        "key" => Ok(CelVal::List(
            ctx.key.0.iter().map(key_elem_to_val).collect(),
        )),
        _ => Err(()),
    }
}

fn eval_list<'a>(items: &'a [Expr], ctx: &mut EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    if items.len() > MAX_LIST_LEN {
        return Err(());
    }
    let mut vals = Vec::with_capacity(items.len());
    for item in items {
        vals.push(eval_expr(item, ctx)?);
    }
    Ok(CelVal::List(vals))
}

fn eval_field<'a>(target: &'a Expr, field: &str, ctx: &mut EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    let base = eval_expr(target, ctx)?;
    match base {
        CelVal::Json(JsonValue::Object(map)) => map.get(field).map(json_to_val).ok_or(()),
        _ => Err(()),
    }
}

fn eval_has<'a>(target: &'a Expr, field: &str, ctx: &mut EvalCtx<'a>) -> CelVal<'a> {
    let Ok(base) = eval_expr(target, ctx) else {
        return CelVal::Bool(false);
    };
    let present = matches!(base, CelVal::Json(JsonValue::Object(map)) if map.contains_key(field));
    CelVal::Bool(present)
}

fn eval_index<'a>(
    target: &'a Expr,
    index: &'a Expr,
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    let base = eval_expr(target, ctx)?;
    let idx = eval_expr(index, ctx)?;
    match (base, idx) {
        (CelVal::List(mut items), CelVal::Int(i)) => usize::try_from(i)
            .ok()
            .filter(|&u| u < items.len())
            .map(|u| items.swap_remove(u))
            .ok_or(()),
        (CelVal::Json(JsonValue::Array(items)), CelVal::Int(i)) => usize::try_from(i)
            .ok()
            .and_then(|u| items.get(u).map(json_to_val))
            .ok_or(()),
        (CelVal::Json(JsonValue::Object(map)), CelVal::Str(k)) => {
            map.get(k.as_ref()).map(json_to_val).ok_or(())
        }
        _ => Err(()),
    }
}

fn eval_call<'a>(name: &str, args: &'a [Expr], ctx: &mut EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    if name == "size" && args.len() == 1 {
        let val = eval_expr(&args[0], ctx)?;
        return val_size(&val);
    }
    Err(())
}

fn eval_method<'a>(
    target: &'a Expr,
    method: &str,
    args: &'a [Expr],
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    let base = eval_expr(target, ctx)?;
    if method == "size" && args.is_empty() {
        return val_size(&base);
    }
    if args.len() != 1 {
        return Err(());
    }
    let arg = eval_expr(&args[0], ctx)?;
    let (CelVal::Str(s), CelVal::Str(pat)) = (base, arg) else {
        return Err(());
    };
    match method {
        "startsWith" => Ok(CelVal::Bool(s.starts_with(pat.as_ref()))),
        "endsWith" => Ok(CelVal::Bool(s.ends_with(pat.as_ref()))),
        "contains" => Ok(CelVal::Bool(s.contains(pat.as_ref()))),
        _ => Err(()),
    }
}

fn val_size(val: &CelVal<'_>) -> Result<CelVal<'static>, ()> {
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

fn eval_unary<'a>(op: UnaryOp, expr: &'a Expr, ctx: &mut EvalCtx<'a>) -> Result<CelVal<'a>, ()> {
    let val = eval_expr(expr, ctx)?;
    match (op, val) {
        (UnaryOp::Not, CelVal::Bool(b)) => Ok(CelVal::Bool(!b)),
        (UnaryOp::Neg, CelVal::Int(n)) => n.checked_neg().map(CelVal::Int).ok_or(()),
        (UnaryOp::Neg, CelVal::Float(f)) => Ok(CelVal::Float(-f)),
        _ => Err(()),
    }
}

fn eval_conditional<'a>(
    cond: &'a Expr,
    then_expr: &'a Expr,
    else_expr: &'a Expr,
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    match eval_expr(cond, ctx)? {
        CelVal::Bool(true) => eval_expr(then_expr, ctx),
        CelVal::Bool(false) => eval_expr(else_expr, ctx),
        _ => Err(()),
    }
}

fn eval_binary<'a>(
    op: BinOp,
    left: &'a Expr,
    right: &'a Expr,
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    if op == BinOp::And {
        return eval_short_and(left, right, ctx);
    }
    if op == BinOp::Or {
        return eval_short_or(left, right, ctx);
    }
    let lhs = eval_expr(left, ctx)?;
    let rhs = eval_expr(right, ctx)?;
    match op {
        BinOp::Eq => Ok(CelVal::Bool(vals_equal(&lhs, &rhs)?)),
        BinOp::Ne => Ok(CelVal::Bool(!vals_equal(&lhs, &rhs)?)),
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => eval_ord(op, &lhs, &rhs),
        BinOp::In => eval_in(&lhs, &rhs, ctx),
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => {
            eval_arith(op, &lhs, &rhs)
        }
        BinOp::And | BinOp::Or => unreachable!(),
    }
}

fn eval_ord(op: BinOp, lhs: &CelVal<'_>, rhs: &CelVal<'_>) -> Result<CelVal<'static>, ()> {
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

fn eval_short_and<'a>(
    left: &'a Expr,
    right: &'a Expr,
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    let l = eval_expr(left, ctx);
    if matches!(l, Ok(CelVal::Bool(false))) {
        return Ok(CelVal::Bool(false));
    }
    let r = eval_expr(right, ctx);
    if matches!(r, Ok(CelVal::Bool(false))) {
        return Ok(CelVal::Bool(false));
    }
    match (l, r) {
        (Ok(CelVal::Bool(true)), Ok(CelVal::Bool(true))) => Ok(CelVal::Bool(true)),
        _ => Err(()),
    }
}

fn eval_short_or<'a>(
    left: &'a Expr,
    right: &'a Expr,
    ctx: &mut EvalCtx<'a>,
) -> Result<CelVal<'a>, ()> {
    let l = eval_expr(left, ctx);
    if matches!(l, Ok(CelVal::Bool(true))) {
        return Ok(CelVal::Bool(true));
    }
    let r = eval_expr(right, ctx);
    if matches!(r, Ok(CelVal::Bool(true))) {
        return Ok(CelVal::Bool(true));
    }
    match (l, r) {
        (Ok(CelVal::Bool(false)), Ok(CelVal::Bool(false))) => Ok(CelVal::Bool(false)),
        _ => Err(()),
    }
}

fn eval_in(
    needle: &CelVal<'_>,
    haystack: &CelVal<'_>,
    ctx: &mut EvalCtx<'_>,
) -> Result<CelVal<'static>, ()> {
    match haystack {
        CelVal::List(items) => {
            for item in items {
                ctx.tick()?;
                if vals_equal(needle, item).unwrap_or(false) {
                    return Ok(CelVal::Bool(true));
                }
            }
            Ok(CelVal::Bool(false))
        }
        CelVal::Json(JsonValue::Array(items)) => {
            for item in items {
                ctx.tick()?;
                if vals_equal(needle, &json_to_val(item)).unwrap_or(false) {
                    return Ok(CelVal::Bool(true));
                }
            }
            Ok(CelVal::Bool(false))
        }
        CelVal::Json(JsonValue::Object(map)) => match needle {
            CelVal::Str(k) => Ok(CelVal::Bool(map.contains_key(k.as_ref()))),
            _ => Err(()),
        },
        _ => Err(()),
    }
}

fn eval_arith(op: BinOp, lhs: &CelVal<'_>, rhs: &CelVal<'_>) -> Result<CelVal<'static>, ()> {
    if op == BinOp::Add
        && let (CelVal::Str(a), CelVal::Str(b)) = (lhs, rhs)
    {
        if a.len().saturating_add(b.len()) > MAX_CONCAT_BYTES {
            return Err(());
        }
        return Ok(CelVal::Str(Cow::Owned(format!("{a}{b}"))));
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

fn eval_int_arith(op: BinOp, a: i64, b: i64) -> Result<CelVal<'static>, ()> {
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

fn vals_equal(lhs: &CelVal<'_>, rhs: &CelVal<'_>) -> Result<bool, ()> {
    match (lhs, rhs) {
        (CelVal::Null, CelVal::Null) => Ok(true),
        (CelVal::Null, _) | (_, CelVal::Null) => Ok(false),
        (CelVal::Bool(a), CelVal::Bool(b)) => Ok(a == b),
        (CelVal::Str(a), CelVal::Str(b)) => Ok(a == b),
        (CelVal::Bytes(a), CelVal::Bytes(b)) => Ok(a == b),
        _ => Ok(vals_cmp(lhs, rhs)? == Ordering::Equal),
    }
}

fn vals_cmp(lhs: &CelVal<'_>, rhs: &CelVal<'_>) -> Result<Ordering, ()> {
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
const fn as_f64(val: &CelVal<'_>) -> Option<f64> {
    match val {
        CelVal::Int(n) => Some(*n as f64),
        CelVal::Uint(n) => Some(*n as f64),
        CelVal::Float(f) => Some(*f),
        _ => None,
    }
}

fn json_to_val(v: &JsonValue) -> CelVal<'_> {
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
        JsonValue::String(s) => CelVal::Str(Cow::Borrowed(s.as_str())),
        other => CelVal::Json(other),
    }
}

fn key_elem_to_val(elem: &KeyElement) -> CelVal<'_> {
    match elem {
        KeyElement::String(s) => CelVal::Str(Cow::Borrowed(s.as_str())),
        KeyElement::Int64(n) => CelVal::Int(*n),
        KeyElement::Uint64(n) => CelVal::Uint(*n),
        KeyElement::Float64(f) => CelVal::Float(*f),
        KeyElement::Bool(b) => CelVal::Bool(*b),
        KeyElement::Bytes(b) => CelVal::Bytes(b.as_ref()),
        KeyElement::Uuid(u) => CelVal::Str(Cow::Owned(u.to_string())),
        KeyElement::Null => CelVal::Null,
        KeyElement::Timestamp(t) => CelVal::Int(*t),
    }
}
