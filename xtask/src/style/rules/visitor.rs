//! One pass over a file's syntax tree that tracks [`Scope`] and hands
//! each relevant node to the rule that checks it.

use syn::spanned::Spanned;
use syn::visit;
use syn::visit::Visit;
use syn::ExprMethodCall;
use syn::ExprPath;
use syn::ImplItemFn;
use syn::ItemFn;
use syn::ItemMod;
use syn::ItemStruct;
use syn::ItemUse;
use syn::Signature;
use syn::Visibility;

use crate::style::rule::Rule;
use crate::style::rules;
use crate::style::rules::bool_parameter;
use crate::style::rules::catch_unwind;
use crate::style::rules::glob_import;
use crate::style::rules::tuple_struct;
use crate::style::rules::use_granularity;
use crate::style::rules::ModuleShape;
use crate::style::scope;
use crate::style::scope::Scope;
use crate::style::source_file::FileKind;
use crate::style::source_file::SourceFile;

/// Collects `(rule, line, message)` findings for one file.
#[derive(Debug)]
pub(crate) struct StyleVisitor {
    scope: Scope,
    shape: ModuleShape,
    pub(crate) findings: Vec<(Rule, usize, String)>,
}

impl StyleVisitor {
    /// Creates a visitor for `file`.
    #[must_use]
    pub(crate) fn new(file: &SourceFile) -> Self {
        let scope = Scope {
            in_test: file.kind == FileKind::Test,
            ..Scope::default()
        };
        Self {
            scope,
            shape: rules::module_shape(file),
            findings: Vec::new(),
        }
    }

    fn report(&mut self, rule: Rule, line: usize, message: String) {
        self.findings.push((rule, line, message));
    }

    fn with_scope(&mut self, scope: Scope, visit_inner: impl FnOnce(&mut Self)) {
        let saved = self.scope;
        self.scope = scope;
        visit_inner(self);
        self.scope = saved;
    }

    fn check_signature(&mut self, vis: &Visibility, sig: &Signature, is_test: bool) {
        if self.scope.in_test || is_test {
            return;
        }
        if let Some(message) = bool_parameter::check(vis, sig) {
            self.report(Rule::BoolParameter, sig.span().start().line, message);
        }
    }
}

impl<'ast> Visit<'ast> for StyleVisitor {
    fn visit_item_mod(&mut self, node: &'ast ItemMod) {
        let mut scope = self.scope;
        scope.in_test |= scope::is_test_only(&node.attrs);
        if node.content.is_some() {
            scope.in_inline_module = true;
        }
        self.with_scope(scope, |visitor| visit::visit_item_mod(visitor, node));
    }

    fn visit_item_fn(&mut self, node: &'ast ItemFn) {
        let is_test = scope::is_test_only(&node.attrs);
        self.check_signature(&node.vis, &node.sig, is_test);
        let mut scope = self.scope;
        scope.in_test |= is_test;
        scope.in_function_body = true;
        self.with_scope(scope, |visitor| visit::visit_item_fn(visitor, node));
    }

    fn visit_impl_item_fn(&mut self, node: &'ast ImplItemFn) {
        let is_test = scope::is_test_only(&node.attrs);
        self.check_signature(&node.vis, &node.sig, is_test);
        let mut scope = self.scope;
        scope.in_test |= is_test;
        scope.in_function_body = true;
        self.with_scope(scope, |visitor| visit::visit_impl_item_fn(visitor, node));
    }

    fn visit_item_use(&mut self, node: &'ast ItemUse) {
        let line = node.span().start().line;
        if let Some(message) = use_granularity::check(node) {
            self.report(Rule::UseGranularity, line, message);
        }
        if let Some(message) = glob_import::check(node, self.scope, self.shape) {
            self.report(Rule::GlobImport, line, message);
        }
    }

    fn visit_item_struct(&mut self, node: &'ast ItemStruct) {
        if !self.scope.in_test {
            if let Some(message) = tuple_struct::check(node) {
                self.report(Rule::TupleStruct, node.ident.span().start().line, message);
            }
        }
        visit::visit_item_struct(self, node);
    }

    fn visit_expr_path(&mut self, node: &'ast ExprPath) {
        if !self.scope.in_test && catch_unwind::is_catch_unwind_path(&node.path) {
            self.report(
                Rule::CatchUnwind,
                node.span().start().line,
                catch_unwind::MESSAGE.to_owned(),
            );
        }
        visit::visit_expr_path(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast ExprMethodCall) {
        if !self.scope.in_test && node.method == "catch_unwind" {
            self.report(
                Rule::CatchUnwind,
                node.method.span().start().line,
                catch_unwind::MESSAGE.to_owned(),
            );
        }
        visit::visit_expr_method_call(self, node);
    }
}
