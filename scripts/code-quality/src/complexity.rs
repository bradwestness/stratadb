use quote::ToTokens;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{BinOp, Block, Expr, Ident, Macro, Pat, Token};

pub(crate) struct Function {
    pub(crate) name: String,
    pub(crate) line: usize,
    pub(crate) score: usize,
}

pub(crate) fn functions(source: &str) -> syn::Result<Vec<Function>> {
    let syntax = syn::parse_file(source)?;
    let mut scanner = Scanner::default();
    scanner.visit_file(&syntax);
    if let Some(error) = scanner.error {
        return Err(error);
    }
    Ok(scanner.functions)
}

#[derive(Default)]
struct Scanner {
    scopes: Vec<String>,
    functions: Vec<Function>,
    error: Option<syn::Error>,
}

impl Scanner {
    fn function(&mut self, name: &Ident, body: &Block) {
        self.scopes.push(name.to_string());
        let mut decisions = Decisions::default();
        decisions.visit_block(body);
        self.functions.push(Function {
            name: self.scopes.join("::"),
            line: name.span().start().line,
            score: 1 + decisions.count,
        });
        self.visit_block(body);
        self.scopes.pop();
    }
}

impl<'ast> Visit<'ast> for Scanner {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        self.scopes.push(node.ident.to_string());
        visit::visit_item_mod(self, node);
        self.scopes.pop();
    }

    fn visit_item_trait(&mut self, node: &'ast syn::ItemTrait) {
        self.scopes.push(node.ident.to_string());
        visit::visit_item_trait(self, node);
        self.scopes.pop();
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        let ty = node.self_ty.to_token_stream();
        let scope = match &node.trait_ {
            Some((_, trait_path, _)) => {
                format!("<{ty} as {}>", trait_path.to_token_stream())
            }
            None => ty.to_string(),
        };
        self.scopes.push(scope);
        visit::visit_item_impl(self, node);
        self.scopes.pop();
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.function(&node.sig.ident, &node.block);
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        self.function(&node.sig.ident, &node.block);
    }

    fn visit_trait_item_fn(&mut self, node: &'ast syn::TraitItemFn) {
        if let Some(body) = &node.default {
            self.function(&node.sig.ident, body);
        }
    }

    fn visit_macro(&mut self, node: &'ast Macro) {
        match MacroInput::parse_call(node) {
            Ok(Some(call)) => call.visit_expressions(self),
            Ok(None) => {}
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }
}

#[derive(Default)]
struct Decisions {
    count: usize,
}

impl<'ast> Visit<'ast> for Decisions {
    // Nested item definitions have independent complexity budgets. Closures and async
    // blocks remain part of their enclosing function's budget.
    fn visit_item(&mut self, _: &'ast syn::Item) {}

    fn visit_expr(&mut self, node: &'ast Expr) {
        match node {
            Expr::If(_) | Expr::ForLoop(_) | Expr::While(_) | Expr::Try(_) => self.count += 1,
            Expr::Binary(binary) if matches!(binary.op, BinOp::And(_) | BinOp::Or(_)) => {
                self.count += 1;
            }
            Expr::Match(matched) => {
                self.count += matched.arms.len().saturating_sub(1);
                self.count += matched
                    .arms
                    .iter()
                    .filter(|arm| arm.guard.is_some())
                    .count();
            }
            _ => {}
        }
        visit::visit_expr(self, node);
    }

    fn visit_local(&mut self, node: &'ast syn::Local) {
        if node
            .init
            .as_ref()
            .is_some_and(|init| init.diverge.is_some())
        {
            self.count += 1;
        }
        visit::visit_local(self, node);
    }

    fn visit_macro(&mut self, node: &'ast Macro) {
        // The scanner reports syntax errors while discovering nested functions.
        if let Ok(Some(call)) = MacroInput::parse_call(node) {
            if let MacroInput::Select(select) = &call {
                self.count += select.arms.len().saturating_sub(1);
                self.count += select.arms.iter().filter(|arm| arm.guard.is_some()).count();
            }
            call.visit_expressions(self);
        }
    }
}

enum MacroInput {
    Select(Select),
    Expressions(Punctuated<Expr, Token![,]>),
}

impl MacroInput {
    fn parse_call(node: &Macro) -> syn::Result<Option<Self>> {
        let mut segments = node.path.segments.iter();
        let first = segments.next().map(|segment| segment.ident.to_string());
        let second = segments.next().map(|segment| segment.ident.to_string());
        match (first.as_deref(), second.as_deref(), segments.next()) {
            (Some("tokio"), Some("select"), None) => node.parse_body().map(Self::Select).map(Some),
            (Some("tokio"), Some("join" | "try_join"), None) => node
                .parse_body_with(|input: ParseStream<'_>| {
                    parse_poll_mode(input)?;
                    Punctuated::parse_terminated(input)
                })
                .map(Self::Expressions)
                .map(Some),
            (
                Some(
                    "assert" | "assert_eq" | "assert_ne" | "debug_assert" | "debug_assert_eq"
                    | "debug_assert_ne" | "format" | "format_args" | "print" | "println" | "eprint"
                    | "eprintln" | "write" | "writeln" | "panic" | "unreachable" | "unimplemented"
                    | "todo",
                ),
                None,
                None,
            ) => node
                .parse_body_with(Punctuated::parse_terminated)
                .map(Self::Expressions)
                .map(Some),
            _ => Ok(None),
        }
    }

    fn visit_expressions(&self, visitor: &mut impl for<'ast> Visit<'ast>) {
        match self {
            Self::Select(select) => {
                for arm in &select.arms {
                    for expr in arm.future.iter().chain(&arm.guard) {
                        visitor.visit_expr(expr);
                    }
                    visitor.visit_expr(&arm.handler);
                }
            }
            Self::Expressions(expressions) => {
                for expr in expressions {
                    visitor.visit_expr(expr);
                }
            }
        }
    }
}

fn parse_poll_mode(input: ParseStream<'_>) -> syn::Result<()> {
    if input.peek(Ident) && input.peek2(Token![;]) {
        let mode: Ident = input.parse()?;
        if mode != "biased" {
            return Err(syn::Error::new(mode.span(), "expected `biased;`"));
        }
        input.parse::<Token![;]>()?;
    }
    Ok(())
}

struct Select {
    arms: Vec<SelectArm>,
}

struct SelectArm {
    future: Option<Expr>,
    guard: Option<Expr>,
    handler: Expr,
}

impl Parse for Select {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut arms = Vec::new();
        parse_poll_mode(input)?;
        while !input.is_empty() {
            arms.push(input.parse()?);
            if input.peek(Token![,]) {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(Self { arms })
    }
}

impl Parse for SelectArm {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let (future, guard) = if input.peek(Token![else]) {
            input.parse::<Token![else]>()?;
            (None, None)
        } else {
            input.call(Pat::parse_multi_with_leading_vert)?;
            input.parse::<Token![=]>()?;
            let future = Some(input.parse()?);
            let guard = if input.peek(Token![,]) {
                input.parse::<Token![,]>()?;
                input.parse::<Token![if]>()?;
                Some(input.parse()?)
            } else {
                None
            };
            (future, guard)
        };
        input.parse::<Token![=>]>()?;
        let handler = input.call(Expr::parse_with_earlier_boundary_rule)?;
        Ok(Self {
            future,
            guard,
            handler,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_branches_and_weights_each_function_separately() {
        let source = r"
            mod outer {
                trait Reader {
                    fn read(&self) {
                        fn nested() { if first() {} }
                        let Some(x) = x else { return };
                        chain()?;
                        match x {
                            1 if first() || second() => x,
                            2 => value(),
                            _ => while first() && second() {},
                        }
                    }
                }
                impl Reader for Thing {
                    fn read(&self) { let task = || if first() {} else if second() {}; }
                }
            }
        ";
        let functions = functions(source).unwrap();
        let scores = functions
            .iter()
            .map(|function| (function.name.as_str(), function.score))
            .collect::<Vec<_>>();
        assert_eq!(
            scores,
            [
                ("outer::Reader::read", 9),
                ("outer::Reader::read::nested", 2),
                ("outer::<Thing as Reader>::read", 3),
            ]
        );
    }

    #[test]
    fn counts_tokio_select_arms_guards_and_handler_control_flow() {
        let source = r"
            async fn run() {
                tokio::select! {
                    biased;
                    item = receive(), if ready && connected => { item?; }
                    _ = disconnected() => recover(),
                    else => if quitting { stop(); },
                }
            }
        ";
        assert_eq!(functions(source).unwrap()[0].score, 7);
    }

    #[test]
    fn traverses_nested_tokio_macros_and_keeps_nested_function_budgets() {
        let source = r"
            async fn outer() {
                tokio::join!(async {
                    fn inner() { if ready() {} }
                    tokio::select! {
                        biased;
                        _ = receive(), if ready() => recover()?,
                        else => stop(),
                    }
                });
            }
        ";
        let functions = functions(source).unwrap();
        assert_eq!(functions[0].score, 4);
        assert_eq!(functions[1].name, "outer::inner");
        assert_eq!(functions[1].score, 2);
    }

    #[test]
    fn counts_source_decisions_in_assertion_and_format_arguments() {
        let source = r#"
            fn check() {
                assert!(if first() { second() } else { third() });
                format!("{value}", value = if ready() { fetch()? } else { 0 });
            }
        "#;
        assert_eq!(functions(source).unwrap()[0].score, 4);
    }

    #[test]
    fn fails_on_malformed_supported_macro_arguments() {
        for call in [
            "tokio::join!(async {},,)",
            "::tokio::try_join!(invalid; first())",
            "tokio::select! { _ = receive() => }",
        ] {
            let source = format!("async fn outer() {{\n {call};\n}}");
            let error = functions(&source).err().unwrap();
            assert_eq!(error.span().start().line, 2);
        }
    }
}
