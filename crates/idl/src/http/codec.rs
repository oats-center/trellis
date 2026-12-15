//! A mount prepares the routes once for each locked revision.
use super::{model, underlying, HttpRoute};
use crate::{HttpApiId, PackageGraph, Primitive, TypeExpression, ValueProjection};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use miette::{miette, Result};
use serde_json::{Map, Value};
use std::{collections::BTreeMap, sync::Arc};
use struson::reader::{DuplicateNameDetection, JsonReader, JsonStreamReader, ReaderSettings};

/// A request rejected before native dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindError {
    /// A malformed path, query or body.
    Invalid,
    /// No published route at the supplied path.
    NotFound,
    /// A different method is published at this path.
    MethodNotAllowed,
}

/// Method-specific path trees sharing one locked native package graph.
#[derive(Debug)]
pub struct PreparedHttpApi {
    graph: Arc<PackageGraph>,
    methods: BTreeMap<String, matchit::Router<Arc<PreparedRoute>>>,
    controls: BTreeMap<String, Arc<PreparedRoute>>,
}

#[derive(Debug)]
struct PreparedRoute {
    route: HttpRoute,
    path: String,
    input_type: crate::TypeRef,
    input: ValueProjection,
    output: ValueProjection,
    progress: Option<ValueProjection>,
    query: bool,
}

/// A selected route with decoded path arguments. Authentication is still required.
#[derive(Debug)]
pub struct MatchedRoute<'a> {
    graph: &'a PackageGraph,
    prepared: &'a PreparedRoute,
    args: Map<String, Value>,
}

impl PreparedHttpApi {
    /// Compile dispatch and validation for one declaration in the root package.
    pub fn new(graph: Arc<PackageGraph>, id: &HttpApiId) -> Result<Self> {
        let api = graph
            .root_package()
            .http_apis()
            .get(id)
            .ok_or_else(|| miette!("unknown HTTP API {id}"))?;
        let mut controls = BTreeMap::new();
        let mut methods = BTreeMap::<String, matchit::Router<Arc<PreparedRoute>>>::new();
        for ((verb, path), route) in &api.routes {
            let (input, output, progress) = route.types(&graph)?;
            let prepared = Arc::new(PreparedRoute {
                route: route.clone(),
                input_type: input.clone(),
                path: path.clone(),
                input: ValueProjection::new(graph.clone(), input.clone())?,
                output: ValueProjection::new(graph.clone(), output.clone())?,
                progress: progress
                    .map(|ty| ValueProjection::new(graph.clone(), ty.clone()))
                    .transpose()?,
                query: matches!(verb.as_str(), "get" | "delete"),
            });
            if route.action.kind == crate::ActionKind::Operation {
                controls.insert(
                    format!("{}:operation:{}", route.api, route.action.name),
                    prepared.clone(),
                );
            }
            methods
                .entry(verb.to_ascii_uppercase())
                .or_default()
                .insert(path.clone(), prepared)
                .map_err(|e| miette!("invalid route '{path}': {e}"))?;
        }
        Ok(Self {
            graph,
            methods,
            controls,
        })
    }
    /// Find a published Operation by the full native descriptor key.
    pub fn control(&self, key: &str) -> Option<MatchedRoute<'_>> {
        Some(MatchedRoute {
            graph: &self.graph,
            prepared: self.controls.get(key)?,
            args: Map::new(),
        })
    }

    /// Match an uppercase HTTP method and the raw path after the mount,
    /// including its leading slash.
    pub fn select(&self, method: &str, raw: &str) -> Result<MatchedRoute<'_>, BindError> {
        let mut path = String::with_capacity(raw.len());
        for part in raw.strip_prefix('/').ok_or(BindError::Invalid)?.split('/') {
            let part = decode(part)?;
            if part.is_empty()
                || matches!(part.as_str(), "." | "..")
                || part.contains(['/', '\\', '%'])
            {
                return Err(BindError::Invalid);
            }
            path.push('/');
            path.push_str(&part);
        }
        let Some(matched) = self
            .methods
            .get(method)
            .and_then(|tree| tree.at(&path).ok())
        else {
            return Err(
                if self.methods.values().any(|tree| tree.at(&path).is_ok()) {
                    BindError::MethodNotAllowed
                } else {
                    BindError::NotFound
                },
            );
        };
        let prepared = matched.value;
        let fields = model(&self.graph, &prepared.input_type).map_err(|_| BindError::Invalid)?;
        let mut args = Map::new();
        for (name, text) in matched.params.iter() {
            args.insert(
                name.into(),
                parse_scalar(&self.graph, &fields[name].ty, text)?,
            );
        }
        Ok(MatchedRoute {
            graph: &self.graph,
            prepared,
            args,
        })
    }
}

impl MatchedRoute<'_> {
    /// The resolved route, including the native target and public error statuses.
    pub fn route(&self) -> &HttpRoute {
        &self.prepared.route
    }
    /// Path template safe for request logs.
    pub fn template(&self) -> &str {
        &self.prepared.path
    }
    /// Project a provider reply to the published output schema.
    pub fn output(&self, value: Value) -> Result<Value> {
        self.prepared.output.project(value)
    }
    /// Project progress only for Operations that publish a progress model.
    pub fn progress(&self, value: Value) -> Result<Value> {
        self.prepared
            .progress
            .as_ref()
            .ok_or_else(|| miette!("no published progress model"))?
            .project(value)
    }

    /// Decode remaining arguments once, rejecting duplicate sources and unknown fields.
    pub fn input(&mut self, query: Option<&str>, body: &[u8]) -> Result<Value, BindError> {
        let fields =
            model(self.graph, &self.prepared.input_type).map_err(|_| BindError::Invalid)?;
        let mut args = std::mem::take(&mut self.args);
        let query = query.unwrap_or_default();
        if self.prepared.query {
            if !body.is_empty() {
                return Err(BindError::Invalid);
            }
            let cursor = fields
                .get("page")
                .is_some_and(|f| matches!(f.ty, TypeExpression::CursorQuery));
            let mut page = Map::new();
            if !query.is_empty() {
                for param in query.split('&') {
                    let (key, text) = param.split_once('=').ok_or(BindError::Invalid)?;
                    let key = decode(&key.replace('+', " "))?;
                    let text = decode(&text.replace('+', " "))?;
                    if cursor && matches!(key.as_str(), "cursor" | "limit") {
                        let value = if key == "limit" {
                            decimal(&text)?
                        } else {
                            Value::String(text)
                        };
                        if page.insert(key, value).is_some() {
                            return Err(BindError::Invalid);
                        }
                        continue;
                    }
                    let field = fields.get(&key).ok_or(BindError::Invalid)?;
                    if let TypeExpression::List(inner, _) = underlying(self.graph, &field.ty) {
                        let value = parse_scalar(self.graph, inner, &text)?;
                        args.entry(key)
                            .or_insert_with(|| Value::Array(vec![]))
                            .as_array_mut()
                            .ok_or(BindError::Invalid)?
                            .push(value);
                    } else {
                        let value = parse_scalar(self.graph, &field.ty, &text)?;
                        if args.insert(key, value).is_some() {
                            return Err(BindError::Invalid);
                        }
                    }
                }
            }
            if !page.is_empty() {
                args.insert("page".into(), Value::Object(page));
            }
        } else {
            if !query.is_empty() {
                return Err(BindError::Invalid);
            }
            if !body.is_empty() {
                let object = parse_http_object(body)?;
                for (name, value) in object {
                    if args.insert(name, value).is_some() {
                        return Err(BindError::Invalid);
                    }
                }
            }
        }
        self.prepared
            .input
            .input(Value::Object(args))
            .map_err(|_| BindError::Invalid)
    }
}

/// Read a single JSON object, rejecting duplicate names even inside nested arguments.
pub fn parse_http_object(body: &[u8]) -> Result<Map<String, Value>, BindError> {
    let mut reader = JsonStreamReader::new_custom(
        body,
        ReaderSettings {
            duplicate_name_detection: DuplicateNameDetection::AllNames,
            track_path: false,
            ..Default::default()
        },
    );
    let object: Map<String, Value> = reader.deserialize_next().map_err(|_| BindError::Invalid)?;
    reader
        .consume_trailing_whitespace()
        .map_err(|_| BindError::Invalid)?;
    Ok(object)
}

fn decode(raw: &str) -> Result<String, BindError> {
    let bytes = raw.as_bytes();
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'%'
            && !bytes
                .get(i + 1..i + 3)
                .is_some_and(|two| two.iter().all(u8::is_ascii_hexdigit))
        {
            return Err(BindError::Invalid);
        }
    }
    let text = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| BindError::Invalid)?;
    if text.chars().any(char::is_control) {
        return Err(BindError::Invalid);
    }
    Ok(text.into_owned())
}

fn decimal(text: &str) -> Result<Value, BindError> {
    if text == "-0" || text.is_empty() || text.bytes().any(|b| !b.is_ascii_digit() && b != b'-') {
        return Err(BindError::Invalid);
    }
    serde_json::from_str(text).map_err(|_| BindError::Invalid)
}

fn parse_scalar(graph: &PackageGraph, ty: &TypeExpression, text: &str) -> Result<Value, BindError> {
    let TypeExpression::Primitive(kind, _) = underlying(graph, ty) else {
        return Ok(Value::String(text.into()));
    };
    Ok(match kind {
        Primitive::Bool => Value::Bool(text.parse().map_err(|_| BindError::Invalid)?),
        Primitive::Int32 | Primitive::Uint32 => decimal(text)?,
        Primitive::Number => {
            if text.trim() != text {
                return Err(BindError::Invalid);
            }
            Value::Number(serde_json::from_str(text).map_err(|_| BindError::Invalid)?)
        }
        Primitive::Bytes => Value::String(
            STANDARD.encode(
                URL_SAFE_NO_PAD
                    .decode(text)
                    .map_err(|_| BindError::Invalid)?,
            ),
        ),
        _ => Value::String(text.into()),
    })
}
