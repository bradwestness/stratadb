//! Recursive-descent CEL parser with strict depth limits.

use super::lexer::Token;
use super::{CelError, MAX_CEL_DEPTH};

/// Literal scalar value inside a compiled CEL AST.
#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

/// Unary prefix operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Neg,
}

/// Binary operator in precedence order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// Compiled CEL expression AST node.
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    Literal(Literal),
    Ident(String),
    List(Vec<Self>),
    Field {
        target: Box<Self>,
        field: String,
    },
    Index {
        target: Box<Self>,
        index: Box<Self>,
    },
    Has {
        target: Box<Self>,
        field: String,
    },
    Call {
        name: String,
        args: Vec<Self>,
    },
    MethodCall {
        target: Box<Self>,
        method: String,
        args: Vec<Self>,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Self>,
    },
    Binary {
        op: BinOp,
        left: Box<Self>,
        right: Box<Self>,
    },
    Conditional {
        cond: Box<Self>,
        then_expr: Box<Self>,
        else_expr: Box<Self>,
    },
}

pub(super) fn parse(tokens: &[Token]) -> Result<Expr, CelError> {
    let mut parser = Parser {
        tokens,
        pos: 0,
        depth: 0,
        nodes: 0,
    };
    let expr = parser.parse_conditional()?;
    if parser.pos < tokens.len() {
        return Err(CelError::Syntax(format!(
            "unexpected trailing token {:?}",
            tokens[parser.pos]
        )));
    }
    Ok(expr)
}

const MAX_CEL_AST_NODES: usize = 512;

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    depth: usize,
    nodes: usize,
}

impl Parser<'_> {
    fn count_node(&mut self) -> Result<(), CelError> {
        self.nodes += 1;
        if self.nodes > MAX_CEL_AST_NODES {
            return Err(CelError::TooDeep);
        }
        Ok(())
    }
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn bump(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn expect(&mut self, expected: &Token) -> Result<(), CelError> {
        match self.bump() {
            Some(tok) if tok == expected => Ok(()),
            other => Err(CelError::Syntax(format!(
                "expected {expected:?}, got {other:?}"
            ))),
        }
    }

    fn enter(&mut self) -> Result<(), CelError> {
        self.depth += 1;
        if self.depth > MAX_CEL_DEPTH {
            return Err(CelError::TooDeep);
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn parse_conditional(&mut self) -> Result<Expr, CelError> {
        self.enter()?;
        let cond = self.parse_or()?;
        let res = if matches!(self.peek(), Some(Token::Question)) {
            self.bump();
            let then_expr = self.parse_conditional()?;
            self.expect(&Token::Colon)?;
            let else_expr = self.parse_conditional()?;
            Expr::Conditional {
                cond: Box::new(cond),
                then_expr: Box::new(then_expr),
                else_expr: Box::new(else_expr),
            }
        } else {
            cond
        };
        self.leave();
        Ok(res)
    }

    fn parse_or(&mut self) -> Result<Expr, CelError> {
        let mut left = self.parse_and()?;
        let mut chain = 0usize;
        while matches!(self.peek(), Some(Token::OrOr)) {
            self.count_node()?;
            chain += 1;
            if self.depth + chain > MAX_CEL_DEPTH {
                return Err(CelError::TooDeep);
            }
            self.bump();
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, CelError> {
        let mut left = self.parse_relation()?;
        let mut chain = 0usize;
        while matches!(self.peek(), Some(Token::AndAnd)) {
            self.count_node()?;
            chain += 1;
            if self.depth + chain > MAX_CEL_DEPTH {
                return Err(CelError::TooDeep);
            }
            self.bump();
            let right = self.parse_relation()?;
            left = Expr::Binary {
                op: BinOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_relation(&mut self) -> Result<Expr, CelError> {
        let mut left = self.parse_additive()?;
        let mut chain = 0usize;
        loop {
            let op = match self.peek() {
                Some(Token::EqEq) => BinOp::Eq,
                Some(Token::NotEq) => BinOp::Ne,
                Some(Token::Lt) => BinOp::Lt,
                Some(Token::LtEq) => BinOp::Le,
                Some(Token::Gt) => BinOp::Gt,
                Some(Token::GtEq) => BinOp::Ge,
                Some(Token::In) => BinOp::In,
                _ => break,
            };
            self.count_node()?;
            chain += 1;
            if self.depth + chain > MAX_CEL_DEPTH {
                return Err(CelError::TooDeep);
            }
            self.bump();
            let right = self.parse_additive()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_additive(&mut self) -> Result<Expr, CelError> {
        let mut left = self.parse_multiplicative()?;
        let mut chain = 0usize;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinOp::Add,
                Some(Token::Minus) => BinOp::Sub,
                _ => break,
            };
            self.count_node()?;
            chain += 1;
            if self.depth + chain > MAX_CEL_DEPTH {
                return Err(CelError::TooDeep);
            }
            self.bump();
            let right = self.parse_multiplicative()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, CelError> {
        let mut left = self.parse_unary()?;
        let mut chain = 0usize;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => BinOp::Mul,
                Some(Token::Slash) => BinOp::Div,
                Some(Token::Percent) => BinOp::Rem,
                _ => break,
            };
            self.count_node()?;
            chain += 1;
            if self.depth + chain > MAX_CEL_DEPTH {
                return Err(CelError::TooDeep);
            }
            self.bump();
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, CelError> {
        self.enter()?;
        let res = match self.peek() {
            Some(Token::Bang) => {
                self.bump();
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(self.parse_unary()?),
                }
            }
            Some(Token::Minus) => {
                self.bump();
                Expr::Unary {
                    op: UnaryOp::Neg,
                    expr: Box::new(self.parse_unary()?),
                }
            }
            _ => self.parse_postfix()?,
        };
        self.leave();
        Ok(res)
    }

    fn parse_postfix(&mut self) -> Result<Expr, CelError> {
        let mut expr = self.parse_primary()?;
        let mut chain_depth = 0usize;
        loop {
            match self.peek() {
                Some(Token::Dot) => {
                    chain_depth += 1;
                    if chain_depth > MAX_CEL_DEPTH {
                        return Err(CelError::TooDeep);
                    }
                    self.count_node()?;
                    self.bump();
                    let field = match self.bump() {
                        Some(Token::Ident(name)) => name.clone(),
                        other => {
                            return Err(CelError::Syntax(format!(
                                "expected field name after '.', got {other:?}"
                            )));
                        }
                    };
                    if matches!(self.peek(), Some(Token::LParen)) {
                        let args = self.parse_arg_list()?;
                        expr = Expr::MethodCall {
                            target: Box::new(expr),
                            method: field,
                            args,
                        };
                    } else {
                        expr = Expr::Field {
                            target: Box::new(expr),
                            field,
                        };
                    }
                }
                Some(Token::LBracket) => {
                    chain_depth += 1;
                    if chain_depth > MAX_CEL_DEPTH {
                        return Err(CelError::TooDeep);
                    }
                    self.count_node()?;
                    self.bump();
                    let index = self.parse_conditional()?;
                    self.expect(&Token::RBracket)?;
                    expr = Expr::Index {
                        target: Box::new(expr),
                        index: Box::new(index),
                    };
                }
                _ => break,
            }
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Expr, CelError> {
        self.count_node()?;
        match self.bump().cloned() {
            Some(Token::Null) => Ok(Expr::Literal(Literal::Null)),
            Some(Token::Bool(b)) => Ok(Expr::Literal(Literal::Bool(b))),
            Some(Token::Int(n)) => Ok(Expr::Literal(Literal::Int(n))),
            Some(Token::Float(f)) => Ok(Expr::Literal(Literal::Float(f))),
            Some(Token::Str(s)) => Ok(Expr::Literal(Literal::Str(s))),
            Some(Token::Ident(name)) => self.parse_ident_or_call(name),
            Some(Token::LParen) => {
                let inner = self.parse_conditional()?;
                self.expect(&Token::RParen)?;
                Ok(inner)
            }
            Some(Token::LBracket) => self.parse_list_literal(),
            other => Err(CelError::Syntax(format!("unexpected token {other:?}"))),
        }
    }

    fn parse_ident_or_call(&mut self, name: String) -> Result<Expr, CelError> {
        if !matches!(self.peek(), Some(Token::LParen)) {
            return Ok(Expr::Ident(name));
        }
        let args = self.parse_arg_list()?;
        if name == "has" {
            if args.len() != 1 {
                return Err(CelError::Syntax("has() requires exactly 1 argument".into()));
            }
            let Some(Expr::Field { target, field }) = args.into_iter().next() else {
                return Err(CelError::Syntax(
                    "has() argument must be a field selection (e.g. has(doc.a))".into(),
                ));
            };
            return Ok(Expr::Has { target, field });
        }
        Ok(Expr::Call { name, args })
    }

    fn parse_arg_list(&mut self) -> Result<Vec<Expr>, CelError> {
        self.expect(&Token::LParen)?;
        let mut args = Vec::new();
        if !matches!(self.peek(), Some(Token::RParen)) {
            loop {
                args.push(self.parse_conditional()?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.bump();
                } else {
                    break;
                }
            }
        }
        self.expect(&Token::RParen)?;
        Ok(args)
    }

    fn parse_list_literal(&mut self) -> Result<Expr, CelError> {
        let mut items = Vec::new();
        if !matches!(self.peek(), Some(Token::RBracket)) {
            loop {
                items.push(self.parse_conditional()?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.bump();
                } else {
                    break;
                }
            }
        }
        self.expect(&Token::RBracket)?;
        Ok(Expr::List(items))
    }
}
