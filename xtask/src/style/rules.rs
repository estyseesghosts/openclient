//! The individual style rules and the visitor that applies them.

mod bool_parameter;
mod catch_unwind;
mod glob_import;
mod non_leaf_module;
mod rustfmt_skip_reason;
mod tuple_struct;
mod unstable_feature;
mod use_granularity;
mod visitor;

pub(crate) use non_leaf_module::module_shape;
pub(crate) use non_leaf_module::ModuleShape;

pub(crate) use non_leaf_module::check_non_leaf_module;
pub(crate) use rustfmt_skip_reason::check_rustfmt_skip_reason;
pub(crate) use unstable_feature::check_unstable_feature;
pub(crate) use visitor::StyleVisitor;
