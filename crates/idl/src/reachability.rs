//! Language-independent API and type dependencies for SDK generation.

use crate::{
    ActionDefinition, ApiId, AppRequestDefinition, PackageGraph, ParticipantDefinition,
    ParticipantId, ResourceDefinition, TypeDefinition, TypeExpression, TypeRef,
};
use std::collections::{BTreeMap, BTreeSet};

/// Resolved SDK exports and their transitive type dependencies.
pub struct Reachability<'a> {
    /// APIs used or implemented by the package, including implicit dependencies.
    pub reachable_apis: BTreeSet<ApiId>,
    /// Types available through the package's public API.
    pub public_types: BTreeSet<TypeRef>,
    /// Resource and configuration types owned by each participant.
    pub participant_types: BTreeMap<&'a ParticipantId, BTreeSet<TypeRef>>,
    /// All definitions required to emit a self-contained SDK.
    pub all_reachable_types: BTreeSet<TypeRef>,
}

/// Resolve the root package's API and model dependencies for code generation.
#[must_use]
pub fn analyze(graph: &PackageGraph) -> Reachability<'_> {
    let root = graph.root_package();
    let reachable_apis = reachable_apis(graph);
    let public_types = api_reachable_types(graph, &reachable_apis);
    let participant_types = root
        .participants()
        .iter()
        .map(|(id, participant)| (id, participant_reachable_types(graph, participant)))
        .collect::<BTreeMap<_, _>>();
    let mut all_reachable_types = public_types.clone();
    for types in participant_types.values() {
        all_reachable_types.extend(types.iter().cloned());
    }
    for request in root.app_requests().values() {
        all_reachable_types.extend(app_request_reachable_types(graph, request));
    }
    for id in root.types().keys() {
        collect_type(
            graph,
            &TypeRef {
                package: root.identity().clone(),
                id: id.clone(),
            },
            &mut all_reachable_types,
        );
    }

    Reachability {
        reachable_apis,
        public_types,
        participant_types,
        all_reachable_types,
    }
}

/// Return just the APIs needed for the root package's bindings.
#[must_use]
pub fn reachable_apis(graph: &PackageGraph) -> BTreeSet<ApiId> {
    let root = graph.root_package();
    let mut apis: BTreeSet<ApiId> = root.apis().keys().cloned().collect();
    let mut needs_state_api = false;
    for participant in root.participants().values() {
        apis.extend(participant.implements().iter().cloned());
        apis.extend(participant.uses().keys().cloned());
        for resource in participant.resources().values() {
            match resource {
                ResourceDefinition::Consumer { events, .. } => {
                    apis.extend(events.iter().map(|(api, _)| api.clone()));
                }
                ResourceDefinition::State { .. } => needs_state_api = true,
                _ => {}
            }
        }
    }
    for request in root.app_requests().values() {
        apis.extend(request.uses().keys().cloned());
        if !request.states().is_empty() {
            needs_state_api = true;
        }
    }
    if needs_state_api {
        for package in graph.packages().values() {
            for id in package.apis().keys() {
                if id.as_str() == "trellis.state@v1" {
                    apis.insert(id.clone());
                }
            }
        }
    }
    apis
}

fn api_reachable_types(
    graph: &PackageGraph,
    reachable_apis: &BTreeSet<ApiId>,
) -> BTreeSet<TypeRef> {
    let mut result = BTreeSet::new();
    for package in graph.packages().values() {
        for api in package.apis().values() {
            if !reachable_apis.contains(api.identity()) {
                continue;
            }
            for hook in api.hooks().values() {
                collect_type(graph, &hook.input, &mut result);
            }
            for reference in api.errors().values().flatten() {
                collect_type(graph, reference, &mut result);
            }
            for action in api.actions().values() {
                for reference in action_references(action) {
                    collect_type(graph, reference, &mut result);
                }
            }
        }
    }
    let root = graph.root_package();
    if root.apis().is_empty() && root.participants().is_empty() && root.app_requests().is_empty() {
        for id in root.types().keys() {
            collect_type(
                graph,
                &TypeRef {
                    package: root.identity().clone(),
                    id: id.clone(),
                },
                &mut result,
            );
        }
    }
    result
}

/// Collect the current and accepted State models and configuration of an app request.
#[must_use]
pub fn app_request_reachable_types(
    graph: &PackageGraph,
    request: &AppRequestDefinition,
) -> BTreeSet<TypeRef> {
    let mut result = BTreeSet::new();
    for state in request.states().values() {
        if let ResourceDefinition::State {
            schema, accepts, ..
        } = state
        {
            collect_type(graph, schema, &mut result);
            for historic in accepts {
                collect_type(graph, &historic.ty, &mut result);
            }
        }
    }
    for field in request.config().values() {
        collect_expr(graph, &field.ty, &mut result);
    }
    result
}

fn participant_reachable_types(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
) -> BTreeSet<TypeRef> {
    let mut result = BTreeSet::new();
    for field in participant.config().values() {
        collect_expr(graph, &field.ty, &mut result);
    }
    for resource in participant.resources().values() {
        match resource {
            ResourceDefinition::State {
                schema, accepts, ..
            }
            | ResourceDefinition::Kv {
                schema, accepts, ..
            } => {
                collect_type(graph, schema, &mut result);
                for historic in accepts {
                    collect_type(graph, &historic.ty, &mut result);
                }
            }
            ResourceDefinition::Job {
                payload,
                result: output,
                update,
                ..
            } => {
                for reference in payload.iter().chain(output).chain(update) {
                    collect_type(graph, reference, &mut result);
                }
            }
            ResourceDefinition::Store { .. }
            | ResourceDefinition::Consumer { .. }
            | ResourceDefinition::Webhook { .. } => {}
        }
    }
    result
}

fn collect_type(graph: &PackageGraph, reference: &TypeRef, result: &mut BTreeSet<TypeRef>) {
    if !result.insert(reference.clone()) {
        return;
    }
    let definition = &graph
        .package(&reference.package)
        .expect("resolved type package")
        .types()[&reference.id];
    match definition {
        TypeDefinition::Model(fields) => {
            for field in fields.values() {
                collect_expr(graph, &field.ty, result);
            }
        }
        TypeDefinition::Alias(expression) => collect_expr(graph, expression, result),
        TypeDefinition::Enum(_) => {}
    }
}

fn collect_expr(graph: &PackageGraph, expression: &TypeExpression, result: &mut BTreeSet<TypeRef>) {
    match expression {
        TypeExpression::Named(reference) => collect_type(graph, reference, result),
        TypeExpression::List(value, _)
        | TypeExpression::Map(value)
        | TypeExpression::Nullable(value)
        | TypeExpression::CursorPage(value) => collect_expr(graph, value, result),
        TypeExpression::Primitive(..) | TypeExpression::CursorQuery => {}
    }
}

fn action_references(action: &ActionDefinition) -> Vec<&TypeRef> {
    match action {
        ActionDefinition::Rpc { input, output, .. }
        | ActionDefinition::Live {
            input,
            event: output,
            ..
        } => vec![input, output],
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            signals,
            ..
        } => std::iter::once(input)
            .chain(std::iter::once(output))
            .chain(progress)
            .chain(update)
            .chain(signals.values())
            .collect(),
        ActionDefinition::Event { payload, .. } | ActionDefinition::Broadcast { payload } => {
            vec![payload]
        }
    }
}
