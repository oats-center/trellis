//! HTTP publications resolved against the same locked graph as native calls.
use crate::{
    ast, ActionDefinition, ActionId, ActionKind, ApiId, HttpApiId, ModelField, PackageGraph,
    PackageId, Primitive, TypeDefinition, TypeExpression, TypeRef,
};
use miette::{ensure, miette, Result};
use std::collections::{BTreeMap, BTreeSet};

/// An independently publishable HTTP surface. Its major is independent of its mount.
#[derive(Debug, Clone)]
pub struct HttpApi {
    /// Full package-qualified HTTP identity.
    pub identity: HttpApiId,
    /// Package-local name.
    pub name: String,
    /// Public compatibility major.
    pub major: u32,
    /// Display title.
    pub title: String,
    /// Public summary.
    pub description: String,
    /// Routes keyed by lowercase verb and mount-relative path.
    pub routes: BTreeMap<(String, String), HttpRoute>,
    /// Outgoing mappings keyed by publication name.
    pub hooks: BTreeMap<String, HttpHook>,
}

/// An HTTP mapping to a locked native request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRoute {
    /// Resolved native API.
    pub api: ApiId,
    /// Exact RPC or Operation.
    pub action: ActionId,
    /// Successful HTTP response status.
    pub status: u16,
    /// Whether an unauthenticated request may use this public RPC.
    pub anonymous: bool,
    /// Declared error names and HTTP statuses.
    pub errors: BTreeMap<String, u16>,
}

/// A customer hook or an operator-approved Event export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpHook {
    /// Source native API.
    pub api: ApiId,
    /// Native hook or Event name.
    pub name: String,
    /// Only customer hooks expose subscription controls.
    pub customer: bool,
}

impl HttpApi {
    pub(crate) fn resolve(
        raw: &ast::Http,
        package: &PackageId,
        mut resolve: impl FnMut(&str) -> Result<ApiId>,
    ) -> Result<Self> {
        let mut target = |path: &str| {
            let (alias, name) = path
                .split_once('.')
                .ok_or_else(|| miette!("expected API.action, found '{path}'"))?;
            Ok::<_, miette::Report>((resolve(alias)?, name.to_owned()))
        };
        let mut routes = BTreeMap::new();
        for (key, route) in &raw.routes {
            let (api, name) = target(&route.target)?;
            routes.insert(
                key.clone(),
                HttpRoute {
                    api,
                    action: ActionId {
                        kind: route.kind,
                        name,
                    },
                    status: route.status,
                    anonymous: route.anonymous,
                    errors: route.errors.clone(),
                },
            );
        }
        let mut hooks = BTreeMap::new();
        for (key, (customer, path)) in &raw.hooks {
            let (api, name) = target(path)?;
            hooks.insert(
                key.clone(),
                HttpHook {
                    api,
                    name,
                    customer: *customer,
                },
            );
        }
        Ok(Self {
            identity: HttpApiId::new(format!("{package}.{}@v{}", raw.name, raw.major)),
            name: raw.name.clone(),
            major: raw.major,
            title: raw.title.clone(),
            description: raw.description.clone(),
            routes,
            hooks,
        })
    }

    pub(crate) fn validate(&self, graph: &PackageGraph) -> Result<()> {
        trellis_protocol::validate_http_api_id(self.identity.as_str())
            .map_err(|e| miette!("{e}"))?;
        let mut controls = BTreeSet::new();
        let mut templates: BTreeMap<(&str, &str, usize), Vec<Vec<&str>>> = BTreeMap::new();
        for ((verb, path), route) in &self.routes {
            let parts = path
                .strip_prefix('/')
                .ok_or_else(|| miette!("HTTP paths must begin with '/'"))?
                .split('/')
                .collect::<Vec<_>>();
            let mut names = BTreeSet::new();
            for (index, part) in parts.iter().enumerate() {
                if let Some(name) = parameter(part) {
                    ensure!(
                        index > 0 && !name.is_empty() && names.insert(name),
                        "reserved or duplicate capture in '{path}'"
                    );
                } else {
                    ensure!(
                        !part.is_empty()
                            && !matches!(*part, "." | "..")
                            && (index > 0 || *part != "_trellis")
                            && part
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b)),
                        "invalid or reserved HTTP path '{path}'"
                    );
                }
            }
            let peers = templates.entry((verb, parts[0], parts.len())).or_default();
            for other in peers.iter() {
                ensure!(
                    !parts
                        .iter()
                        .zip(other)
                        .all(|(a, b)| a == b || parameter(a).is_some() || parameter(b).is_some()),
                    "ambiguous {verb} route '{path}'"
                );
            }
            peers.push(parts);
            let api = graph
                .api(&route.api)
                .ok_or_else(|| miette!("missing API {}", route.api))?;
            let definition = api.definition();
            let action = definition
                .actions()
                .get(&route.action)
                .ok_or_else(|| miette!("unknown action {}.{}", route.api, route.action.name))?;
            let (input, output, errors) = match action {
                ActionDefinition::Rpc {
                    input,
                    output,
                    errors,
                    download: false,
                    ..
                } => {
                    ensure!(
                        (200..300).contains(&route.status) && !matches!(route.status, 205 | 206),
                        "invalid RPC status"
                    );
                    if route.anonymous {
                        ensure!(
                            definition.capabilities().values().any(|cap| cap.public
                                && cap.allows.iter().any(|s| s.action == route.action)),
                            "anonymous route requires a public RPC"
                        );
                    }
                    (input, output, errors)
                }
                ActionDefinition::Operation {
                    input,
                    output,
                    errors,
                    upload: false,
                    stream: false,
                    ..
                } => {
                    ensure!(
                        verb == "post" && route.status == 202 && !route.anonymous,
                        "Operation starts require authenticated POST and status 202"
                    );
                    ensure!(
                        controls.insert((&route.api, &route.action)),
                        "duplicate Operation controls"
                    );
                    (input, output, errors)
                }
                _ => return Err(miette!("unsupported action or file transfer on '{path}'")),
            };
            if route.status == 204 {
                ensure!(
                    model(graph, output)?.is_empty(),
                    "204 requires an empty result model"
                );
            }
            for (error, status) in &route.errors {
                ensure!(
                    errors.contains(error) && (400..600).contains(status),
                    "invalid error mapping for '{error}'"
                );
            }
            let fields = model(graph, input)?;
            for name in names.iter() {
                let field = fields
                    .get(*name)
                    .ok_or_else(|| miette!("missing path field '{name}'"))?;
                ensure!(
                    !field.optional && scalar(graph, &field.ty),
                    "path field '{name}' must be a required scalar"
                );
            }
            if matches!(verb.as_str(), "get" | "delete") {
                for (key, field) in fields {
                    if names.contains(key.as_str()) {
                        continue;
                    }
                    match underlying(graph, &field.ty) {
                        TypeExpression::CursorQuery => ensure!(
                            key == "page"
                                && field.optional
                                && !fields.contains_key("cursor")
                                && !fields.contains_key("limit"),
                            "ambiguous cursor query"
                        ),
                        TypeExpression::List(inner, _) => {
                            ensure!(scalar(graph, inner), "unsupported query list '{key}'")
                        }
                        ty => ensure!(scalar(graph, ty), "unsupported query field '{key}'"),
                    }
                }
            }
        }
        for hook in self.hooks.values() {
            let api = graph
                .api(&hook.api)
                .ok_or_else(|| miette!("missing hook API"))?;
            ensure!(
                api.definition()
                    .subjects()
                    .events
                    .get(&hook.name)
                    .is_none_or(|subject| subject.base.starts_with("events.")),
                "HTTP delivery requires an application Event, got platform notification '{}'",
                hook.name
            );
            ensure!(
                if hook.customer {
                    api.definition().hooks().contains_key(&hook.name)
                } else {
                    api.definition().actions().contains_key(&ActionId {
                        kind: ActionKind::Event,
                        name: hook.name.clone(),
                    })
                },
                "unknown hook target '{}'",
                hook.name
            );
        }
        Ok(())
    }
}

fn parameter(part: &str) -> Option<&str> {
    part.strip_prefix('{')?.strip_suffix('}')
}

fn model<'a>(
    graph: &'a PackageGraph,
    reference: &TypeRef,
) -> Result<&'a BTreeMap<String, ModelField>> {
    let mut current = reference;
    loop {
        match &graph.packages()[&current.package].types()[&current.id] {
            TypeDefinition::Alias(TypeExpression::Named(next)) => current = next,
            TypeDefinition::Model(fields) => return Ok(fields),
            _ => return Err(miette!("expected an object model for '{}'", reference.id)),
        }
    }
}

fn underlying<'a>(graph: &'a PackageGraph, mut ty: &'a TypeExpression) -> &'a TypeExpression {
    while let TypeExpression::Named(reference) = ty {
        let TypeDefinition::Alias(inner) =
            &graph.packages()[&reference.package].types()[&reference.id]
        else {
            break;
        };
        ty = inner;
    }
    ty
}

fn scalar(graph: &PackageGraph, ty: &TypeExpression) -> bool {
    match underlying(graph, ty) {
        TypeExpression::Primitive(kind, _) => *kind != Primitive::Json,
        TypeExpression::Named(reference) => matches!(
            graph.packages()[&reference.package].types()[&reference.id],
            TypeDefinition::Enum(_)
        ),
        _ => false,
    }
}

mod codec;
mod openapi;
pub use codec::{parse_http_object, BindError, MatchedRoute, PreparedHttpApi};

impl HttpRoute {
    /// Full response projection for an Operation control URL. This includes
    /// nested types, so compatible provider additions cannot change a pinned URL.
    pub fn control_projection(&self, graph: &PackageGraph) -> Result<serde_json::Value> {
        ensure!(
            self.action.kind == ActionKind::Operation,
            "expected an Operation"
        );
        let (_, output, progress) = self.types(graph)?;
        Ok(serde_json::json!({
            "output":crate::json_schema(graph,output)?,
            "progress":progress.map(|p|crate::json_schema(graph,p)).transpose()?,
            "errors":self.errors
        }))
    }

    fn types<'a>(
        &self,
        graph: &'a PackageGraph,
    ) -> Result<(&'a TypeRef, &'a TypeRef, Option<&'a TypeRef>)> {
        match graph
            .api(&self.api)
            .and_then(|api| api.definition.actions().get(&self.action))
        {
            Some(ActionDefinition::Rpc { input, output, .. }) => Ok((input, output, None)),
            Some(ActionDefinition::Operation {
                input,
                output,
                progress,
                ..
            }) => Ok((input, output, progress.as_ref())),
            _ => Err(miette!("unresolved HTTP target {}", self.action.name)),
        }
    }
}
