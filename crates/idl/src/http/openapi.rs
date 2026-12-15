//! OpenAPI is derived from resolved actions, including the locked imported models.
use super::{model, parameter, underlying, HttpApi};
use crate::{
    expression_json_schema, ActionDefinition, ActionId, ActionKind, PackageGraph, TypeExpression,
    TypeRef,
};
use miette::{miette, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

// Escape the escape character too. A registry port and each package path
// segment remain distinguishable from dots and underscores in authored names.
fn component_name(name: &str) -> String {
    let mut result = String::from("Model_");
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || b".-".contains(&byte) {
            result.push(byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut result, "_{byte:02x}").unwrap();
        }
    }
    result
}

struct Schemas<'a> {
    graph: &'a PackageGraph,
    definitions: Map<String, Value>,
}

// Traverse only schema positions. A user model can have a field named "type"
// or "properties" and its field names are never keywords.
fn convert(schema: &mut Value) {
    if let Some(reference) = schema.get_mut("$ref") {
        if let Some(name) = reference.as_str().and_then(|r| r.strip_prefix("#/$defs/")) {
            *reference = json!(format!(
                "#/components/schemas/{}",
                component_name(&name.replace("~1", "/").replace("~0", "~"))
            ));
        }
    }
    if let Some(symbols) = schema.get("x-trellis-symbols").cloned() {
        schema["enum"] = symbols;
    }
    if let Some(props) = schema.get_mut("properties").and_then(Value::as_object_mut) {
        for field in props.values_mut() {
            convert(field);
        }
        schema["additionalProperties"] = json!(false);
    }
    for name in ["items", "additionalProperties"] {
        if let Some(child) = schema.get_mut(name).filter(|s| s.is_object()) {
            convert(child);
        }
    }
    if let Some(choices) = schema.get_mut("anyOf").and_then(Value::as_array_mut) {
        for choice in choices {
            convert(choice);
        }
    }
}

impl Schemas<'_> {
    fn named(&mut self, ty: &TypeRef) -> Result<Value> {
        self.expr(&TypeExpression::Named(ty.clone()))
    }
    fn expr(&mut self, ty: &TypeExpression) -> Result<Value> {
        let mut schema = expression_json_schema(self.graph, ty)?;
        if let Some(object) = schema.as_object_mut() {
            object.remove("$schema");
            if let Some(Value::Object(defs)) = object.remove("$defs") {
                for (name, mut def) in defs {
                    convert(&mut def);
                    self.definitions.insert(component_name(&name), def);
                }
            }
        }
        convert(&mut schema);
        Ok(schema)
    }
    fn url(&mut self, ty: &TypeExpression) -> Result<Value> {
        let ty = underlying(self.graph, ty);
        let mut schema = self.expr(ty)?;
        match ty {
            TypeExpression::List(inner, _) => schema["items"] = self.url(inner)?,
            TypeExpression::Primitive(crate::Primitive::Bytes, _) => {
                schema = json!({"type":"string","pattern":"^[a-zA-Z0-9_-]*$","description":"Unpadded base64url"})
            }
            _ => {}
        }
        Ok(schema)
    }
}

impl HttpApi {
    /// Render this declaration as an OpenAPI 3.1 document relative to the operator's mount.
    pub fn openapi(&self, graph: &PackageGraph) -> Result<Value> {
        let mut schemas = Schemas {
            graph,
            definitions: Map::new(),
        };
        let mut paths = json!({});
        let mut snapshots = Vec::new();
        let mut hooks = json!({});
        let error = json!({"description":"Request failed","content":{"application/json":{"schema":{"$ref":"#/components/schemas/TrellisError"}}}});
        let authenticated = json!([{"bearer":[]}]);
        for ((verb, path), route) in &self.routes {
            let (input, output, progress) = route.types(graph)?;
            let mut operation = json!({
                "security": authenticated, "responses": {"default": error},
                "x-trellis-api": route.api.as_str(), "x-trellis-action": route.action.name
            });
            if route.anonymous {
                operation["security"] = json!([{},{"bearer":[]}]);
            }
            let captures = path
                .split('/')
                .filter_map(parameter)
                .collect::<BTreeSet<_>>();
            let mut parameters = Vec::new();
            let mut properties = Map::new();
            let mut required = Vec::new();
            for (name, field) in model(graph, input)? {
                let capture = captures.contains(name.as_str());
                if capture || matches!(verb.as_str(), "get" | "delete") {
                    if matches!(field.ty, TypeExpression::CursorQuery) {
                        parameters.push(json!({"in":"query","name":"cursor","schema":{"type":"string","minLength":1}}));
                        parameters.push(json!({
                            "in": "query", "name": "limit",
                            "schema": {
                                "type": "integer", "minimum": 1, "maximum": 9007199254740991_i64
                            }
                        }));
                    } else {
                        parameters.push(json!({
                            "in": if capture { "path" } else { "query" },
                            "name": name, "required": !field.optional, "schema": schemas.url(&field.ty)?
                        }));
                    }
                } else {
                    properties.insert(name.clone(), schemas.expr(&field.ty)?);
                    if !field.optional {
                        required.push(name);
                    }
                }
            }
            if !parameters.is_empty() {
                operation["parameters"] = json!(parameters);
            }
            if !properties.is_empty() {
                operation["requestBody"] = json!({"required":!required.is_empty(),"content":{"application/json":{"schema":{
                    "type":"object","required":required,"properties":properties,"additionalProperties":false
                }}}});
            }
            for (name, status) in &route.errors {
                let response = &mut operation["responses"][status.to_string()];
                if response.is_null() {
                    *response = error.clone();
                    response["x-trellis-codes"] = json!([]);
                }
                response["x-trellis-codes"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(name));
            }
            let mut success = json!({"description":"Success"});
            if route.action.kind == ActionKind::Operation {
                let mut snapshot = json!({"type":"object","required":["id","state","revision"],"properties":{
                    "id":{"type":"string"},"revision":{"type":"integer"},"state":{"type":"string"},
                    "output":schemas.named(output)?,"error":{"$ref":"#/components/schemas/TrellisError"}
                }});
                if let Some(progress) = progress {
                    snapshot["properties"]["progress"] = schemas.named(progress)?;
                }
                snapshots.push(snapshot.clone());
                success["content"] = json!({"application/json":{"schema":snapshot}});
                success["headers"] = json!({"Location":{"description":"GET status or DELETE to request cancellation","required":true,"schema":{"type":"string","format":"uri-reference"}}});
                operation["responses"]["504"] = error.clone();
                operation["responses"]["504"]["description"] =
                    json!("operation_start_unknown. Do not resubmit an uncertain start.");
            } else if route.status != 204 {
                success["content"] = json!({"application/json":{"schema":schemas.named(output)?}});
            }
            operation["responses"][route.status.to_string()] = success;
            paths[path][verb] = operation;
        }
        if !snapshots.is_empty() {
            let params = ["service", "operation", "deploymentId", "id"].map(
                |name| json!({"name":name,"in":"path","required":true,"schema":{"type":"string"}}),
            );
            let controls =
                &mut paths["/_trellis/operations/{service}/{operation}/{deploymentId}/{id}"];
            controls["parameters"] = json!(params);
            for method in ["get", "delete"] {
                controls[method] = json!({
                    "security": authenticated,
                    "responses": {
                        "200": {
                            "description": "Operation snapshot",
                            "content": {"application/json": {"schema": {"anyOf": snapshots}}}
                        },
                        "default": error
                    }
                });
            }
        }
        let subscription_id = json!({"type":"string","pattern":"^HS[0-7][0-9A-HJKMNP-TV-Z]{25}$"});
        if self.hooks.values().any(|hook| hook.customer) {
            let count = json!({"type":"integer","minimum":0});
            let revision = json!({"type":"integer","minimum":1});
            let secret = json!({"type":"string"});
            schemas.definitions.insert("TrellisSubscription".into(), json!({
                "type":"object",
                "required":["subscriptionId","revision","url","active","status","pending","failed","cancelled"],
                "properties":{
                    "subscriptionId":subscription_id, "revision":revision,
                    "url":{"type":"string","format":"uri"}, "active":{"type":"boolean"},
                    "status":{"type":"string","enum":["pending","failed","verified","suspended","disabled"]},
                    "pending":count,"failed":count,
                    "cancelled":{"type":"object","additionalProperties":count}
                }
            }));
            schemas.definitions.insert("TrellisSubscriptionPage".into(), json!({
                "type":"object","required":["items","next"],
                "properties":{
                    "items":{"type":"array","items":{"$ref":"#/components/schemas/TrellisSubscription"}},
                    "next":{"oneOf":[subscription_id,{"type":"null"}]}
                }
            }));
            let mut accepted = json!({
                "type":"object","required":["subscriptionId","revision","statusUrl"],
                "properties":{"subscriptionId":subscription_id,"revision":revision,
                    "statusUrl":{"type":"string","format":"uri-reference"}}
            });
            schemas
                .definitions
                .insert("TrellisSubscriptionVerification".into(), accepted.clone());
            // Only a change of destination issues a new signing secret.
            accepted["properties"]["signingSecret"] = secret.clone();
            schemas
                .definitions
                .insert("TrellisSubscriptionUpdated".into(), accepted.clone());
            accepted["required"] =
                json!(["subscriptionId", "revision", "statusUrl", "signingSecret"]);
            schemas
                .definitions
                .insert("TrellisSubscriptionCreated".into(), accepted);
            schemas.definitions.insert(
                "TrellisSubscriptionRotation".into(),
                json!({
                    "type":"object","required":["revision","signingSecret"],
                    "properties":{"revision":revision,"signingSecret":secret}
                }),
            );
        }
        for (name, hook) in &self.hooks {
            let api = graph
                .api(&hook.api)
                .ok_or_else(|| miette!("unresolved hook API"))?;
            let customer = hook
                .customer
                .then(|| {
                    api.definition
                        .hooks()
                        .get(&hook.name)
                        .ok_or_else(|| miette!("unknown customer hook"))
                })
                .transpose()?;
            let Some(ActionDefinition::Event {
                payload,
                parameters,
            }) = api.definition.actions().get(&ActionId {
                kind: ActionKind::Event,
                name: customer.map_or(&hook.name, |h| &h.event).clone(),
            })
            else {
                return Err(miette!("missing source Event"));
            };
            let mut filters = Map::new();
            for path in parameters {
                let mut ty = TypeExpression::Named(payload.clone());
                for part in path {
                    let TypeExpression::Named(reference) = underlying(graph, &ty) else {
                        return Err(miette!("invalid parameter path"));
                    };
                    ty = model(graph, reference)?
                        .get(part)
                        .ok_or_else(|| miette!("invalid filter"))?
                        .ty
                        .clone();
                }
                filters.insert(path.join("."), schemas.expr(&ty)?);
            }
            let filter_schema =
                json!({"type":"object","properties":filters,"additionalProperties":false});
            hooks[name] = json!({"post": {
                "x-trellis-filters": filter_schema,
                "requestBody": {
                    "required": true,
                    "content": {"application/json": {"schema": schemas.named(payload)?}}
                },
                "responses": {"2XX": {"description": "Durably accepted"}}
            }});
            if let Some(customer) = customer {
                let collection = format!("/_trellis/hooks/{name}/subscriptions");
                for (verb, suffix, status, response) in [
                    ("get", "", "200", Some("TrellisSubscriptionPage")),
                    ("post", "", "202", Some("TrellisSubscriptionCreated")),
                    ("get", "/{id}", "200", Some("TrellisSubscription")),
                    ("put", "/{id}", "202", Some("TrellisSubscriptionUpdated")),
                    ("delete", "/{id}", "204", None),
                    (
                        "post",
                        "/{id}/verify",
                        "202",
                        Some("TrellisSubscriptionVerification"),
                    ),
                    (
                        "post",
                        "/{id}/rotate",
                        "200",
                        Some("TrellisSubscriptionRotation"),
                    ),
                ] {
                    let mut op = json!({"security":authenticated,"responses":{status:{"description":"Subscription control succeeded"},"default":error}});
                    if let Some(component) = response {
                        op["responses"][status]["content"] = json!({
                            "application/json":{"schema":{"$ref":format!("#/components/schemas/{component}")}}
                        });
                    }
                    if !suffix.is_empty() {
                        op["parameters"] = json!([{"name":"id","in":"path","required":true,"schema":subscription_id}]);
                    } else if verb == "get" {
                        op["parameters"] =
                            json!([{"name":"after","in":"query","schema":subscription_id}]);
                    }
                    if verb == "put" || (verb == "post" && suffix.is_empty()) {
                        let mut schema = json!({
                            "type": "object", "additionalProperties": false,
                            "properties": {
                                "url": {"type": "string", "format": "uri"},
                                "input": schemas.named(&customer.input)?,
                                "filters": filter_schema
                            },
                            "required": ["url", "input"]
                        });
                        if verb == "put" {
                            schema["properties"]["revision"] =
                                json!({"type":"integer","minimum":1});
                            schema["required"] = json!(["url", "input", "revision"]);
                        }
                        op["requestBody"] = json!({"required":true,"content":{"application/json":{"schema":schema}}});
                    }
                    paths[format!("{collection}{suffix}")][verb] = op;
                }
            }
        }
        schemas.definitions.insert(
            "TrellisError".into(),
            json!({
                "type": "object", "required": ["code", "message", "requestId"],
                "properties": {
                    "code": {"type": "string"},
                    "message": {"type": "string"},
                    "requestId": {"type": "string"}
                }
            }),
        );
        Ok(json!({
            "openapi": "3.1.0",
            "info": {
                "title": self.title, "description": self.description,
                "version": self.major.to_string()
            },
            "paths": paths, "webhooks": hooks,
            "components": {
                "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
                "schemas": schemas.definitions
            }
        }))
    }
}
