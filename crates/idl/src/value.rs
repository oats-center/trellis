//! Constrain provider values to the model in a particular package revision.
use crate::{
    compile::validate_scalar, json_schema, PackageGraph, TypeDefinition, TypeExpression, TypeRef,
};
use miette::miette;
use serde_json::Value;
use std::sync::Arc;

/// A prepared projection for a named type in a locked package graph.
///
/// Native models are open. A consumer publishing a fixed set of fields can
/// reuse this validator across calls while newer providers add fields.
#[derive(Debug)]
pub struct ValueProjection {
    graph: Arc<PackageGraph>,
    root: TypeExpression,
    validator: jsonschema::Validator,
}

impl ValueProjection {
    /// Resolve the model and compile its validator once, before serving requests.
    pub fn new(graph: Arc<PackageGraph>, root: TypeRef) -> miette::Result<Self> {
        let validator = jsonschema::validator_for(&json_schema(&graph, &root)?)
            .map_err(|error| miette!("invalid projection schema: {error}"))?;
        Ok(Self {
            graph,
            root: TypeExpression::Named(root),
            validator,
        })
    }

    /// Validate a provider value and discard undeclared model fields recursively.
    /// Map keys and explicitly untyped JSON remain caller data. Invalid values
    /// fail as a whole without embedding the provider's payload in diagnostics.
    pub fn project(&self, mut value: Value) -> miette::Result<Value> {
        if !self.validator.is_valid(&value) || !self.retain(&self.root, &mut value, false) {
            return Err(miette!("provider value does not match the published model"));
        }
        Ok(value)
    }

    /// Validate an external input without accepting undeclared model fields.
    pub fn input(&self, mut value: Value) -> miette::Result<Value> {
        if !self.validator.is_valid(&value) || !self.retain(&self.root, &mut value, true) {
            return Err(miette!("input does not match the published model"));
        }
        Ok(value)
    }

    // The native validator checked structural types, required fields and
    // bounds. Only visit published data, even when a discarded subtree is large.
    fn retain(&self, ty: &TypeExpression, value: &mut Value, strict: bool) -> bool {
        match ty {
            TypeExpression::Named(reference) => {
                match &self.graph.packages()[&reference.package].types()[&reference.id] {
                    TypeDefinition::Alias(inner) => self.retain(inner, value, strict),
                    TypeDefinition::Enum(symbols) => {
                        value.as_str().is_some_and(|s| symbols.contains(s))
                    }
                    TypeDefinition::Model(fields) => {
                        let Some(map) = value.as_object_mut() else {
                            return false;
                        };
                        let mut valid = true;
                        map.retain(|name, item| {
                            let Some(field) = fields.get(name) else {
                                valid &= !strict;
                                return false;
                            };
                            valid = valid && self.retain(&field.ty, item, strict);
                            valid
                        });
                        valid
                    }
                }
            }
            TypeExpression::Primitive(kind, bounds) => {
                validate_scalar(*kind, bounds, value).is_ok()
            }
            TypeExpression::Nullable(inner) => value.is_null() || self.retain(inner, value, strict),
            TypeExpression::Map(inner) => value
                .as_object_mut()
                .is_some_and(|map| map.values_mut().all(|v| self.retain(inner, v, strict))),
            TypeExpression::CursorQuery => {
                let Some(page) = value.as_object_mut() else {
                    return false;
                };
                if strict {
                    return page
                        .keys()
                        .all(|k| matches!(k.as_str(), "cursor" | "limit"));
                }
                page.retain(|k, _| matches!(k.as_str(), "cursor" | "limit"));
                true
            }
            TypeExpression::List(inner, _) => value.as_array_mut().is_some_and(|items| {
                items
                    .iter_mut()
                    .all(|item| self.retain(inner, item, strict))
            }),
            TypeExpression::CursorPage(inner) => {
                let Some(map) = value.as_object_mut() else {
                    return false;
                };
                map.retain(|k, _| matches!(k.as_str(), "items" | "page"));
                let Some(page) = map.get_mut("page").and_then(Value::as_object_mut) else {
                    return false;
                };
                page.retain(|k, _| k == "nextCursor");
                map.get_mut("items")
                    .and_then(Value::as_array_mut)
                    .is_some_and(|items| {
                        items
                            .iter_mut()
                            .all(|item| self.retain(inner, item, strict))
                    })
            }
        }
    }
}
