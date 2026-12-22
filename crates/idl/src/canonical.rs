use crate::semantic::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use miette::miette;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

/// Canonical IDL projection mode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CanonicalMode {
    /// Includes presentation metadata and excludes comments and source layout.
    Presentation,
    /// Excludes presentation-only metadata and is the sole semantic digest input.
    Semantic,
}

/// Render one package as deterministic, parseable canonical Trellis IDL.
pub fn canonical_package(
    graph: &PackageGraph,
    package: &PackageId,
    mode: CanonicalMode,
) -> miette::Result<String> {
    let package = graph
        .package(package)
        .ok_or_else(|| miette!("package '{package}' is absent from graph"))?;
    render(package, graph.packages(), mode)
}

/// Compute one package's semantic digest.
pub fn package_digest(graph: &PackageGraph, package: &PackageId) -> miette::Result<String> {
    let package = graph
        .package(package)
        .ok_or_else(|| miette!("package '{package}' is absent from graph"))?;
    digest_package(package, graph.packages())
}

/// Compute one API semantic digest.
pub fn api_digest(graph: &PackageGraph, api: &ApiId) -> miette::Result<String> {
    let (package, value) = find_api(graph, api)?;
    let mut projection = package.clone();
    projection.apis.retain(|id, _| id == api);
    projection.http.clear();
    projection.participants.clear();
    projection.app_requests.clear();
    let mut local = BTreeSet::new();
    let mut external = BTreeSet::new();
    for hook in value.hooks.values() {
        gather_reachable(&hook.input, package, &mut local, &mut external);
    }
    for reference in value.errors.values().flatten() {
        gather_reachable(reference, package, &mut local, &mut external);
    }
    for action in value.actions.values() {
        let mut references = Vec::new();
        action_refs(action, &mut references);
        for reference in references {
            gather_reachable(reference, package, &mut local, &mut external);
        }
    }
    projection.types.retain(|id, _| local.contains(id));
    projection
        .dependencies
        .retain(|id, _| external.contains(id));
    digest_package(&projection, graph.packages())
}

/// Compute one participant semantic digest.
pub fn participant_digest(
    graph: &PackageGraph,
    participant: &ParticipantId,
) -> miette::Result<String> {
    let needs = graph
        .participant_needs(participant)
        .ok_or_else(|| miette!("participant '{participant}' is absent from graph"))?;
    let mut projection = String::new();
    append_digest_field(&mut projection, participant.as_str());
    append_digest_field(&mut projection, needs.digest());
    Ok(sha256_base64url(&projection))
}

/// Compute the semantic digest of exactly one consumer-selected API surface.
pub fn selected_surface_digest(
    graph: &PackageGraph,
    selection: &InteractionSelection,
) -> miette::Result<String> {
    selected_surface_digest_cached(graph, selection, &mut BTreeMap::new())
}

/// Reuse serialized schemas only within the same immutable compiled graph.
pub(crate) fn selected_surface_digest_cached(
    graph: &PackageGraph,
    selection: &InteractionSelection,
    schemas: &mut BTreeMap<TypeRef, String>,
) -> miette::Result<String> {
    let (_, api) = find_api(graph, &selection.api)?;
    let mut output = String::new();
    append_digest_field(&mut output, selection.api.as_str());
    let mut actions = selection.actions.iter().collect::<Vec<_>>();
    actions.sort_by_key(|action| selection_key(action));
    for selection in actions {
        append_digest_field(&mut output, &selection_key(selection));
        let action = api.actions.get(&selection.action).ok_or_else(|| {
            miette!(
                "selected action '{} {}' is absent from API '{}'",
                raw_kind(selection.action.kind),
                selection.action.name,
                api.identity
            )
        })?;
        match action {
            ActionDefinition::Rpc {
                input,
                output: result,
                errors,
                download,
                pagination,
            } => {
                append_schema(&mut output, graph, input, schemas)?;
                append_schema(&mut output, graph, result, schemas)?;
                append_digest_field(&mut output, if *download { "download" } else { "" });
                append_digest_field(
                    &mut output,
                    if pagination.is_some() { "cursor" } else { "" },
                );
                append_errors(&mut output, graph, api, errors, schemas)?;
            }
            ActionDefinition::Operation {
                input,
                output: result,
                progress,
                update,
                errors,
                signals,
                upload,
                stream,
            } => {
                append_schema(&mut output, graph, input, schemas)?;
                append_schema(&mut output, graph, result, schemas)?;
                if let Some(progress) = progress {
                    append_schema(&mut output, graph, progress, schemas)?;
                } else {
                    append_digest_field(&mut output, "");
                }
                // A dedicated update schema extends the digest; progress-only
                // declarations keep their previous digest byte stream.
                if let Some(update) = update {
                    append_schema(&mut output, graph, update, schemas)?;
                }
                for (name, signal) in signals {
                    append_digest_field(&mut output, name);
                    append_schema(&mut output, graph, signal, schemas)?;
                }
                // One field keeps existing staged and non-upload digests stable.
                append_digest_field(
                    &mut output,
                    match (*upload, *stream) {
                        (_, true) => "stream",
                        (true, false) => "upload",
                        (false, false) => "",
                    },
                );
                append_errors(&mut output, graph, api, errors, schemas)?;
            }
            ActionDefinition::Broadcast { payload } => {
                append_schema(&mut output, graph, payload, schemas)?
            }
            ActionDefinition::Event {
                payload,
                parameters,
            } => {
                append_schema(&mut output, graph, payload, schemas)?;
                append_digest_field(
                    &mut output,
                    &serde_json::to_string(parameters).expect("event paths serialize"),
                );
            }
            ActionDefinition::Live {
                input,
                event,
                delivery,
            } => {
                append_schema(&mut output, graph, input, schemas)?;
                append_schema(&mut output, graph, event, schemas)?;
                if *delivery != LiveDelivery::Ordered {
                    append_digest_field(&mut output, delivery.as_str());
                }
            }
        }
    }
    for (required, capabilities) in [
        (true, &selection.required_capabilities),
        (false, &selection.optional_capabilities),
    ] {
        for id in capabilities {
            if !api.capabilities.contains_key(id) && !api.groups.contains_key(id) {
                return Err(miette!(
                    "selected capability '{id}' is absent from API '{}'",
                    api.identity
                ));
            }
            append_digest_field(&mut output, if required { "required" } else { "optional" });
            append_digest_field(&mut output, id.as_str());
            for action in api.selection_allows(id).unwrap_or_default() {
                append_digest_field(&mut output, &selection_key(action));
            }
        }
    }
    Ok(sha256_base64url(&output))
}

fn append_errors(
    output: &mut String,
    graph: &PackageGraph,
    api: &ApiDefinition,
    errors: &BTreeSet<String>,
    schemas: &mut BTreeMap<TypeRef, String>,
) -> miette::Result<()> {
    for name in errors {
        append_digest_field(output, name);
        if let Some(payload) = &api.errors[name] {
            append_schema(output, graph, payload, schemas)?;
        } else {
            append_digest_field(output, "");
        }
    }
    Ok(())
}

fn append_schema(
    output: &mut String,
    graph: &PackageGraph,
    reference: &TypeRef,
    schemas: &mut BTreeMap<TypeRef, String>,
) -> miette::Result<()> {
    let schema = match schemas.entry(reference.clone()) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
            serde_json::to_string(&crate::json_schema(graph, reference)?)
                .expect("schema serializes"),
        ),
    };
    append_digest_field(output, schema);
    Ok(())
}

fn append_digest_field(output: &mut String, value: &str) {
    write!(output, "{}:", value.len()).unwrap();
    output.push_str(value);
}

pub(crate) fn digest_package(
    package: &SemanticPackage,
    packages: &BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<String> {
    Ok(sha256_base64url(&render(
        package,
        packages,
        CanonicalMode::Semantic,
    )?))
}

fn sha256_base64url(value: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(value.as_bytes()))
}

fn render(
    package: &SemanticPackage,
    packages: &BTreeMap<PackageId, SemanticPackage>,
    mode: CanonicalMode,
) -> miette::Result<String> {
    let imports = Imports::new(package, packages);
    let mut output = format!("package {};\n", quote(package.identity.as_str()));
    for (index, (id, dependency)) in package.dependencies.iter().enumerate() {
        writeln!(
            output,
            "dependency d{index} {} version {} digest {};",
            quote(id.as_str()),
            quote(&dependency.version.to_string()),
            quote(&dependency.digest)
        )
        .unwrap();
    }
    if !package.dependencies.is_empty() {
        output.push('\n');
    }
    for ((owner, name), alias) in &imports.names {
        let dependency = package
            .dependencies
            .keys()
            .position(|id| id == owner)
            .ok_or_else(|| miette!("reference to non-direct package '{owner}'"))?;
        writeln!(output, "import {{ {name} as {alias} }} from d{dependency};").unwrap();
    }
    if !imports.names.is_empty() {
        output.push('\n');
    }
    // Descriptions are presentation: the semantic form and its digest omit them.
    let docs = (mode == CanonicalMode::Presentation).then_some(&package.docs);
    for (id, definition) in &package.types {
        render_type_definition(&mut output, id, definition, &imports, docs);
        output.push('\n');
    }
    for api in package.apis.values() {
        output.push_str(&render_api(api, mode, &imports, docs));
        output.push('\n');
    }
    for http in package.http.values() {
        writeln!(output, "http {}@v{} {{", http.name, http.major).unwrap();
        writeln!(output, "  title {};", quote(&http.title)).unwrap();
        writeln!(output, "  description {};", quote(&http.description)).unwrap();
        for ((verb, path), route) in &http.routes {
            writeln!(output, "  {verb} {} {{", quote(path)).unwrap();
            writeln!(
                output,
                "    {} {}.{};",
                raw_kind(route.action.kind),
                imports.api(&route.api),
                route.action.name
            )
            .unwrap();
            writeln!(output, "    status {};", route.status).unwrap();
            if route.anonymous {
                output.push_str("    anonymous;\n");
            }
            if !route.errors.is_empty() {
                output.push_str("    errors {\n");
                for (name, code) in &route.errors {
                    writeln!(output, "      {name} {code};").unwrap();
                }
                output.push_str("    }\n");
            }
            output.push_str("  }\n");
        }
        for (name, hook) in &http.hooks {
            writeln!(
                output,
                "  hook {name} {{ {} {}.{}; }}",
                if hook.customer { "hook" } else { "event" },
                imports.api(&hook.api),
                hook.name
            )
            .unwrap();
        }
        output.push_str("}\n\n");
    }
    let companions = package
        .participants
        .values()
        .filter_map(|participant| {
            participant
                .companion
                .as_ref()
                .map(|value| value.request.clone())
        })
        .collect::<BTreeSet<_>>();
    for participant in package.participants.values() {
        render_participant(&mut output, participant, mode, &imports, package, false);
        output.push('\n');
    }
    for request in package
        .app_requests
        .values()
        .filter(|request| !companions.contains(&request.identity))
    {
        render_app_request(&mut output, request, mode, &imports, false);
        output.push('\n');
    }
    Ok(output)
}

#[derive(Default)]
struct Imports {
    names: BTreeMap<(PackageId, String), String>,
    role_apis: BTreeSet<ApiId>,
}

impl Imports {
    fn new(package: &SemanticPackage, packages: &BTreeMap<PackageId, SemanticPackage>) -> Self {
        let mut refs = BTreeSet::new();
        package
            .types
            .values()
            .for_each(|value| collect_type_definition(value, &package.identity, &mut refs));
        for api in package.apis.values() {
            for hook in api.hooks.values() {
                collect_ref(&hook.input, &package.identity, &mut refs);
            }
            api.errors
                .values()
                .flatten()
                .for_each(|value| collect_ref(value, &package.identity, &mut refs));
            api.actions
                .values()
                .for_each(|value| collect_action(value, &package.identity, &mut refs));
        }
        for http in package.http.values() {
            for api in http
                .routes
                .values()
                .map(|route| &route.api)
                .chain(http.hooks.values().map(|hook| &hook.api))
            {
                if let Some((owner, name)) = split_api(api.as_str()) {
                    if owner != package.identity.as_str() {
                        refs.insert((PackageId::new(owner), name.to_owned()));
                    }
                }
            }
        }
        for participant in package.participants.values() {
            for api in participant.implements.iter().chain(participant.uses.keys()) {
                if let Some((owner, name)) = split_api(api.as_str()) {
                    if owner != package.identity.as_str() {
                        refs.insert((PackageId::new(owner), name.to_owned()));
                    }
                }
            }
            participant
                .resources
                .values()
                .for_each(|value| collect_resource(value, &package.identity, &mut refs));
            participant
                .config
                .values()
                .for_each(|field| collect_expr(&field.ty, &package.identity, &mut refs));
        }
        for request in package.app_requests.values() {
            for api in request.uses.keys() {
                if let Some((owner, name)) = split_api(api.as_str()) {
                    if owner != package.identity.as_str() {
                        refs.insert((PackageId::new(owner), name.to_owned()));
                    }
                }
            }
            request
                .states
                .values()
                .for_each(|value| collect_resource(value, &package.identity, &mut refs));
            request
                .config
                .values()
                .for_each(|field| collect_expr(&field.ty, &package.identity, &mut refs));
        }
        let names = refs
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                let alias = format!("i{index}_{}", value.1);
                (value, alias)
            })
            .collect();
        let role_apis = std::iter::once(package)
            .chain(
                package
                    .dependencies
                    .keys()
                    .filter_map(|id| packages.get(id)),
            )
            .flat_map(|owner| owner.apis.values())
            .filter(|api| {
                api.capabilities
                    .keys()
                    .any(|id| crate::role_member_name(id.as_str()).is_some())
            })
            .map(|api| api.identity.clone())
            .collect();
        Self { names, role_apis }
    }
    fn ty(&self, reference: &TypeRef) -> String {
        self.names
            .get(&(reference.package.clone(), reference.id.as_str().to_owned()))
            .cloned()
            .unwrap_or_else(|| reference.id.as_str().to_owned())
    }
    fn api(&self, id: &ApiId) -> String {
        split_api(id.as_str())
            .and_then(|(owner, name)| self.names.get(&(PackageId::new(owner), name.to_owned())))
            .cloned()
            .unwrap_or_else(|| {
                split_api(id.as_str())
                    .map_or_else(|| id.as_str().to_owned(), |(_, name)| name.to_owned())
            })
    }
}

/// Write a description as `///` lines at the given indent.
fn render_doc(
    output: &mut String,
    indent: &str,
    docs: Option<&BTreeMap<String, String>>,
    key: &str,
) {
    for line in docs
        .and_then(|docs| docs.get(key))
        .into_iter()
        .flat_map(|doc| doc.lines())
    {
        let line = if line.is_empty() {
            String::new()
        } else {
            format!(" {line}")
        };
        writeln!(output, "{indent}///{line}").unwrap();
    }
}

fn render_type_definition(
    output: &mut String,
    id: &TypeId,
    value: &TypeDefinition,
    imports: &Imports,
    docs: Option<&BTreeMap<String, String>>,
) {
    render_doc(output, "", docs, &format!("type.{id}"));
    match value {
        TypeDefinition::Model(fields) => {
            writeln!(output, "model {id} {{").unwrap();
            for (name, field) in fields {
                render_doc(output, "  ", docs, &format!("type.{id}.{name}"));
                writeln!(
                    output,
                    "  {name}{}: {};",
                    if field.optional { "?" } else { "" },
                    render_expr(&field.ty, imports)
                )
                .unwrap();
            }
            output.push_str("}\n");
        }
        TypeDefinition::Enum(symbols) => {
            writeln!(output, "enum {id} {{").unwrap();
            for symbol in symbols {
                writeln!(output, "  {};", quote(symbol)).unwrap();
            }
            output.push_str("}\n");
        }
        TypeDefinition::Alias(value) => {
            writeln!(output, "type {id} = {};", render_expr(value, imports)).unwrap()
        }
    }
}

fn render_expr(value: &TypeExpression, imports: &Imports) -> String {
    match value {
        TypeExpression::Primitive(primitive, bounds) => format!(
            "{}{}",
            primitive_name(*primitive),
            render_bounds(bounds, *primitive == Primitive::String)
        ),
        TypeExpression::Named(reference) => imports.ty(reference),
        TypeExpression::List(value, bounds) => format!(
            "list<{}>{}",
            render_expr(value, imports),
            render_bounds(bounds, false)
        ),
        TypeExpression::Map(value) => format!("map<{}>", render_expr(value, imports)),
        TypeExpression::Nullable(value) => format!("{} | null", render_expr(value, imports)),
        TypeExpression::CursorQuery => "CursorQuery".into(),
        TypeExpression::CursorPage(value) => format!("CursorPage<{}>", render_expr(value, imports)),
    }
}

fn render_bounds(value: &Bounds, string: bool) -> String {
    let mut parts = Vec::new();
    if let Some(value) = value.min {
        parts.push(format!("min={}", numeric_bound(value)));
    }
    if let Some(value) = value.max {
        parts.push(format!("max={}", numeric_bound(value)));
    }
    if let Some(value) = value.min_count {
        parts.push(format!(
            "{}={value}",
            if string { "min_length" } else { "min_items" }
        ));
    }
    if let Some(value) = value.max_count {
        parts.push(format!(
            "{}={value}",
            if string { "max_length" } else { "max_items" }
        ));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("({})", parts.join(", "))
    }
}

fn numeric_bound(value: NumericBound) -> String {
    match value {
        NumericBound::Integer(value) => value.to_string(),
        NumericBound::Number(0.0) => "0".to_owned(),
        NumericBound::Number(value) => value.to_string(),
    }
}

fn render_api(
    api: &ApiDefinition,
    mode: CanonicalMode,
    imports: &Imports,
    docs: Option<&BTreeMap<String, String>>,
) -> String {
    let mut output = format!("api {}@v{} {{\n", api.name, api.major);
    if mode == CanonicalMode::Presentation {
        writeln!(output, "  title {};", quote(&api.docs.title)).unwrap();
        writeln!(output, "  description {};", quote(&api.docs.description)).unwrap();
        if let Some(version) = &api.version {
            writeln!(output, "  version {};", quote(&version.to_string())).unwrap();
        }
    }
    for (name, payload) in &api.errors {
        if let Some(payload) = payload {
            writeln!(output, "  error {name}({});", imports.ty(payload)).unwrap();
        } else {
            writeln!(output, "  error {name};").unwrap();
        }
    }
    let mut actions = api.actions.iter().collect::<Vec<_>>();
    actions.sort_by_key(|(id, _)| format!("{} {}", raw_kind(id.kind), id.name));
    for (id, action) in actions {
        render_doc(
            &mut output,
            "  ",
            docs,
            &format!("api.{}.{}.{}", api.name, raw_kind(id.kind), id.name),
        );
        render_action(&mut output, id, action, imports);
    }
    for (name, hook) in &api.hooks {
        writeln!(
            output,
            "  hook {name} {{ input {}; event {}; }}",
            imports.ty(&hook.input),
            hook.event
        )
        .unwrap();
    }
    // Round-trip API roles without exposing compiler-owned action members in
    // packages, documentation or the source returned by Apis.Get.
    let roles = api.uses_roles();
    output.push_str(if roles {
        "  roles {\n"
    } else {
        "  capabilities {\n"
    });
    for (id, capability) in &api.capabilities {
        if !roles || capability.public {
            render_capability(&mut output, id, capability, mode);
        }
    }
    for (id, group) in &api.groups {
        render_group(&mut output, id, group, mode, roles.then_some(api));
    }
    output.push_str("  }\n}\n");
    output
}

fn render_group(
    block: &mut String,
    id: &CapabilityId,
    group: &CapabilityGroupDefinition,
    mode: CanonicalMode,
    roles: Option<&ApiDefinition>,
) {
    let name = crate::semantic::capability_name(id.as_str());
    let kind = if roles.is_some() { "role" } else { "group" };
    writeln!(block, "    {kind} {name} {{").unwrap();
    let title = if mode == CanonicalMode::Presentation {
        group.title.as_str()
    } else {
        "_"
    };
    writeln!(block, "      title {};", quote(title)).unwrap();
    writeln!(block, "      description {};", quote(&group.description)).unwrap();
    writeln!(block, "      grants {};", quote(&group.grants)).unwrap();
    for member in &group.members {
        if let Some(api) = roles {
            let parent =
                crate::role_member_name(member.as_str()).expect("roles contain action members");
            if parent == name {
                let mut own = api.capabilities[member].clone();
                if own.administrative {
                    block.push_str("      administrative;\n");
                }
                for included in group.members.iter().filter(|other| *other != member) {
                    let inherited = &api.capabilities[included];
                    own.allows
                        .retain(|action| !inherited.allows.contains(action));
                    own.hooks.retain(|hook| !inherited.hooks.contains(hook));
                }
                if !own.allows.is_empty() || !own.hooks.is_empty() {
                    render_allows(block, &own);
                }
            } else {
                writeln!(block, "      includes {parent};").unwrap();
            }
            continue;
        }
        writeln!(
            block,
            "      capability {};",
            crate::semantic::capability_name(member.as_str())
        )
        .unwrap();
    }
    block.push_str("    }\n");
}

fn render_capability(
    block: &mut String,
    id: &CapabilityId,
    capability: &CapabilityDefinition,
    mode: CanonicalMode,
) {
    if capability.public {
        block.push_str("    public {\n");
    } else {
        writeln!(
            block,
            "    capability {} {{",
            crate::semantic::capability_name(id.as_str())
        )
        .unwrap();
    }
    if capability.administrative {
        block.push_str("      administrative;\n");
    }
    if mode == CanonicalMode::Presentation {
        if !capability.title.is_empty() {
            writeln!(block, "      title {};", quote(&capability.title)).unwrap();
        }
        if !capability.description.is_empty() {
            writeln!(
                block,
                "      description {};",
                quote(&capability.description)
            )
            .unwrap();
        }
        if !capability.grants.is_empty() {
            writeln!(block, "      grants {};", quote(&capability.grants)).unwrap();
        }
    } else if capability.public {
        block.push_str("      title \"_\";\n");
    } else {
        block.push_str("      title \"_\";\n");
        writeln!(
            block,
            "      description {};",
            quote(&capability.description)
        )
        .unwrap();
        writeln!(block, "      grants {};", quote(&capability.grants)).unwrap();
    }
    render_allows(block, capability);
    block.push_str("    }\n");
}

fn render_allows(block: &mut String, capability: &CapabilityDefinition) {
    block.push_str("      allows {\n");
    let mut allows = capability.allows.iter().collect::<Vec<_>>();
    allows.sort_by_key(|selection| selection_key(selection));
    for selection in allows {
        render_selection(block, selection, "        ");
    }
    for hook in &capability.hooks {
        writeln!(block, "        hook {hook};").unwrap();
    }
    block.push_str("      }\n");
}

fn render_action(output: &mut String, id: &ActionId, value: &ActionDefinition, imports: &Imports) {
    writeln!(output, "  {} {} {{", raw_kind(id.kind), id.name).unwrap();
    match value {
        ActionDefinition::Rpc {
            input,
            output: result,
            errors,
            download,
            pagination,
        } => {
            writeln!(output, "    input {};", imports.ty(input)).unwrap();
            writeln!(output, "    output {};", imports.ty(result)).unwrap();
            render_errors(output, errors);
            if *download {
                output.push_str("    download;\n");
            }
            if pagination.is_some() {
                output.push_str("    pagination cursor;\n");
            }
        }
        ActionDefinition::Operation {
            input,
            output: result,
            progress,
            update,
            errors,
            signals,
            upload,
            stream,
        } => {
            writeln!(output, "    input {};", imports.ty(input)).unwrap();
            writeln!(output, "    output {};", imports.ty(result)).unwrap();
            if let Some(progress) = progress {
                writeln!(output, "    progress {};", imports.ty(progress)).unwrap();
            }
            if let Some(update) = update {
                writeln!(output, "    update {};", imports.ty(update)).unwrap();
            }
            render_errors(output, errors);
            if !signals.is_empty() {
                output.push_str("    signals {\n");
                for (name, ty) in signals {
                    writeln!(output, "      {name} {};", imports.ty(ty)).unwrap();
                }
                output.push_str("    }\n");
            }
            if *stream {
                output.push_str("    stream;\n");
            } else if *upload {
                output.push_str("    upload;\n");
            }
        }
        ActionDefinition::Broadcast { payload } => {
            writeln!(output, "    payload {};", imports.ty(payload)).unwrap()
        }
        ActionDefinition::Event {
            payload,
            parameters,
        } => {
            writeln!(output, "    payload {};", imports.ty(payload)).unwrap();
            if !parameters.is_empty() {
                writeln!(
                    output,
                    "    params [{}];",
                    parameters
                        .iter()
                        .map(|path| path.join("."))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
                .unwrap();
            }
        }
        ActionDefinition::Live {
            input,
            event,
            delivery,
        } => {
            writeln!(output, "    input {};", imports.ty(input)).unwrap();
            writeln!(output, "    event {};", imports.ty(event)).unwrap();
            if *delivery != LiveDelivery::Ordered {
                writeln!(output, "    delivery {};", delivery.as_str()).unwrap();
            }
        }
    }
    output.push_str("  }\n");
}

fn render_errors(output: &mut String, errors: &BTreeSet<String>) {
    if !errors.is_empty() {
        writeln!(
            output,
            "    errors [{}];",
            errors.iter().cloned().collect::<Vec<_>>().join(", ")
        )
        .unwrap();
    }
}
fn render_selection(output: &mut String, value: &ActionSelection, indent: &str) {
    let prefix = match value.direction {
        InteractionDirection::Call => "rpc",
        InteractionDirection::Invoke => "operation",
        InteractionDirection::Publish if value.action.kind == ActionKind::Broadcast => {
            "publish broadcast"
        }
        InteractionDirection::Subscribe if value.action.kind == ActionKind::Broadcast => {
            "subscribe broadcast"
        }
        InteractionDirection::Publish => "publish event",
        InteractionDirection::Subscribe if value.action.kind == ActionKind::Event => {
            "subscribe event"
        }
        InteractionDirection::Subscribe => "live",
    };
    writeln!(output, "{indent}{prefix} {};", value.action.name).unwrap();
}

fn render_participant(
    output: &mut String,
    value: &ParticipantDefinition,
    mode: CanonicalMode,
    imports: &Imports,
    package: &SemanticPackage,
    optional: bool,
) {
    let _ = mode;
    writeln!(
        output,
        "{}{} {} {{",
        participant_kind(value.kind),
        if optional { " optional" } else { "" },
        value.name
    )
    .unwrap();
    for api in &value.implements {
        writeln!(output, "  implements {};", imports.api(api)).unwrap();
    }
    render_uses(output, &value.uses, imports);
    for (name, resource) in &value.resources {
        render_resource(output, name, resource, imports, mode);
    }
    render_config(output, &value.config, imports, mode);
    if let Some(companion) = &value.companion {
        if let Some(child) = package.app_requests.get(&companion.request) {
            render_app_request(output, child, mode, imports, companion.optional);
        }
    }
    output.push_str("}\n");
}

fn render_app_request(
    output: &mut String,
    value: &AppRequestDefinition,
    mode: CanonicalMode,
    imports: &Imports,
    optional: bool,
) {
    writeln!(
        output,
        "{}{} {} {{",
        match value.kind {
            AppKind::Browser => "app",
            AppKind::Native => "agent",
        },
        if optional { " optional" } else { "" },
        value.name
    )
    .unwrap();
    render_uses(output, &value.uses, imports);
    for (name, state) in &value.states {
        render_resource(output, name, state, imports, mode);
    }
    render_config(output, &value.config, imports, mode);
    output.push_str("}\n");
}

fn render_config(
    output: &mut String,
    config: &BTreeMap<String, ConfigFieldDefinition>,
    imports: &Imports,
    mode: CanonicalMode,
) {
    for (name, field) in config {
        let text = |value: &str| {
            quote(if mode == CanonicalMode::Semantic {
                "_"
            } else {
                value
            })
        };
        writeln!(
            output,
            "  config {name} {{\n    title {};\n    description {};\n    type {};",
            text(&field.docs.title),
            text(&field.docs.description),
            render_expr(&field.ty, imports)
        )
        .unwrap();
        if let Some(value) = &field.default {
            let rendered = trellis_protocol::canonicalize_json(value)
                .expect("validated config default canonicalizes");
            writeln!(output, "    default {rendered};").unwrap();
        }
        if field.secret {
            output.push_str("    secret;\n");
        }
        if field.restart {
            output.push_str("    restart;\n");
        }
        output.push_str("  }\n");
    }
}

fn render_uses(
    output: &mut String,
    uses: &BTreeMap<ApiId, InteractionSelection>,
    imports: &Imports,
) {
    for (api, selections) in uses {
        writeln!(output, "  use {} {{", imports.api(api)).unwrap();
        for (prefix, selected) in [
            ("required ", &selections.required_capabilities),
            ("", &selections.optional_capabilities),
        ] {
            for capability in selected {
                let name = crate::semantic::capability_name(capability.as_str());
                let kind = if name.contains('.') || name == "public" {
                    "capability"
                } else if imports.role_apis.contains(api) {
                    "role"
                } else {
                    "group"
                };
                writeln!(output, "    {prefix}{kind} {name};").unwrap();
            }
        }
        output.push_str("  }\n");
    }
}

fn render_resource(
    output: &mut String,
    name: &ResourceName,
    value: &ResourceDefinition,
    imports: &Imports,
    mode: CanonicalMode,
) {
    let optional = match value {
        ResourceDefinition::State { optional, .. }
        | ResourceDefinition::Kv { optional, .. }
        | ResourceDefinition::Store { optional, .. }
        | ResourceDefinition::Job { optional, .. }
        | ResourceDefinition::Consumer { optional, .. } => *optional,
        ResourceDefinition::Webhook { .. } => false,
    };
    let kind = match value {
        ResourceDefinition::State { .. } => "state",
        ResourceDefinition::Kv { .. } => "kv",
        ResourceDefinition::Store { .. } => "store",
        ResourceDefinition::Job { .. } => "job",
        ResourceDefinition::Consumer { .. } => "consumer",
        ResourceDefinition::Webhook { .. } => "webhook",
    };
    writeln!(
        output,
        "  {kind}{} {name} {{",
        if optional { " optional" } else { "" }
    )
    .unwrap();
    let docs = match value {
        ResourceDefinition::State { docs, .. }
        | ResourceDefinition::Kv { docs, .. }
        | ResourceDefinition::Store { docs, .. }
        | ResourceDefinition::Job { docs, .. }
        | ResourceDefinition::Consumer { docs, .. }
        | ResourceDefinition::Webhook { docs, .. } => docs,
    };
    writeln!(
        output,
        "    title {};\n    description {};",
        quote(if mode == CanonicalMode::Semantic {
            "_"
        } else {
            &docs.title
        }),
        quote(if mode == CanonicalMode::Semantic {
            "_"
        } else {
            &docs.description
        })
    )
    .unwrap();
    match value {
        ResourceDefinition::State {
            schema,
            version,
            accepts,
            ..
        } => {
            writeln!(
                output,
                "    schema {};\n    version {version};",
                imports.ty(schema)
            )
            .unwrap();
            render_accepts(output, accepts, imports);
        }
        ResourceDefinition::Kv {
            schema,
            version,
            accepts,
            history,
            ttl_ms,
            desired_max_value,
            ..
        } => {
            writeln!(
                output,
                "    schema {};\n    version {version};",
                imports.ty(schema)
            )
            .unwrap();
            render_accepts(output, accepts, imports);
            writeln!(output, "    history {history};\n    ttl {ttl_ms}ms;").unwrap();
            if let Some(value) = desired_max_value {
                writeln!(output, "    desired_max_value {value}B;").unwrap();
            }
        }
        ResourceDefinition::Store {
            ttl_ms,
            desired_max_object,
            desired_max_total,
            ..
        } => {
            writeln!(output, "    ttl {ttl_ms}ms;").unwrap();
            if let Some(value) = desired_max_object {
                writeln!(output, "    desired_max_object {value}B;").unwrap();
            }
            if let Some(value) = desired_max_total {
                writeln!(output, "    desired_max_total {value}B;").unwrap();
            }
        }
        ResourceDefinition::Job {
            payload,
            result,
            update,
            deadline_ms,
            retry,
            key_concurrency,
            schedule,
            ..
        } => {
            if let Some(value) = payload {
                writeln!(output, "    payload {};", imports.ty(value)).unwrap();
            }
            if let Some(value) = result {
                writeln!(output, "    result {};", imports.ty(value)).unwrap();
            }
            if let Some(value) = update {
                writeln!(output, "    update {};", imports.ty(value)).unwrap();
            }
            if let Some(value) = deadline_ms {
                writeln!(output, "    deadline {value}ms;").unwrap();
            }
            render_retry(output, retry);
            if let Some(value) = key_concurrency {
                writeln!(
                    output,
                    "    key_concurrency {{\n      path {};\n      policy {};\n    }}",
                    value.path.join("."),
                    match value.policy {
                        KeyConcurrencyPolicy::Queue => "queue",
                        KeyConcurrencyPolicy::Reject => "reject",
                        KeyConcurrencyPolicy::Supersede => "supersede",
                    }
                )
                .unwrap();
            }
            if let Some(value) = schedule {
                writeln!(output, "    schedule {{").unwrap();
                match &value.cadence {
                    JobScheduleCadence::Cron {
                        expression,
                        timezone,
                    } => {
                        writeln!(output, "      cron {};", quote(expression)).unwrap();
                        if timezone != "UTC" {
                            writeln!(output, "      timezone {};", quote(timezone)).unwrap();
                        }
                    }
                    JobScheduleCadence::Every { interval_ms } => {
                        writeln!(output, "      every {interval_ms}ms;").unwrap();
                    }
                }
                if value.overlap != JobScheduleOverlap::Skip {
                    writeln!(output, "      overlap queue;").unwrap();
                }
                if value.misfire != JobScheduleMisfire::Skip {
                    writeln!(output, "      misfire coalesce;").unwrap();
                }
                if let Some(payload_literal) = &value.payload {
                    let canonical = trellis_protocol::canonicalize_json(payload_literal)
                        .expect("validated schedule payload is canonical JSON");
                    writeln!(output, "      payload {canonical};").unwrap();
                }
                writeln!(output, "    }}").unwrap();
            }
        }
        ResourceDefinition::Consumer {
            events,
            concurrency,
            replay,
            retry,
            ..
        } => {
            writeln!(
                output,
                "    events [{}];",
                events
                    .iter()
                    .map(|(api, event)| format!("{}.{}", imports.api(api), event))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
            .unwrap();
            writeln!(
                output,
                "    concurrency {concurrency};\n    replay {};",
                if *replay == Replay::New { "new" } else { "all" }
            )
            .unwrap();
            render_retry(output, retry);
        }
        ResourceDefinition::Webhook { endpoint, .. } => render_webhook(output, endpoint),
    }
    output.push_str("  }\n");
}

/// Render a webhook's members in a fixed order, every default spelled out.
fn render_webhook(output: &mut String, endpoint: &WebhookDefinition) {
    let item = |output: &mut String, name: &str, value: &WebhookHeaderItem, extra: &str| {
        write!(output, "      {name} {{ header {};", quote(&value.header)).unwrap();
        if let Some(separator) = &value.separator {
            write!(output, " separator {};", quote(separator)).unwrap();
        }
        if let Some(prefix) = &value.prefix {
            write!(output, " prefix {};", quote(prefix)).unwrap();
        }
        writeln!(output, "{extra} }}").unwrap();
    };
    writeln!(
        output,
        "    mode {};\n    methods [{}];\n    status {};",
        match endpoint.mode {
            WebhookMode::Async => "async",
            WebhookMode::Sync => "sync",
        },
        endpoint.methods.join(", "),
        endpoint.status
    )
    .unwrap();
    for verifier in &endpoint.verifiers {
        match verifier {
            WebhookVerifier::None => output.push_str("    verify none;\n"),
            WebhookVerifier::Hmac(hmac) => {
                let WebhookHmac {
                    key,
                    key_prefix,
                    key_encoding,
                    algorithm,
                    signed,
                    signature,
                    signature_encoding,
                    timestamp,
                } = &**hmac;
                writeln!(output, "    verify hmac {{\n      key config {key};").unwrap();
                if let Some(prefix) = key_prefix {
                    writeln!(output, "      key_prefix {};", quote(prefix)).unwrap();
                }
                writeln!(
                    output,
                    "      key_encoding {key_encoding};\n      algorithm {algorithm};\n      signed {};",
                    quote(signed)
                )
                .unwrap();
                item(
                    output,
                    "signature",
                    signature,
                    &format!(" encoding {signature_encoding};"),
                );
                if let Some(timestamp) = timestamp {
                    item(
                        output,
                        "timestamp",
                        &timestamp.location,
                        &format!(
                            " format {}; tolerance {}ms;",
                            timestamp.format, timestamp.tolerance_ms
                        ),
                    );
                }
                output.push_str("    }\n");
            }
            WebhookVerifier::Token {
                secret,
                header,
                query,
                prefix,
            } => {
                write!(output, "    verify token {{ secret config {secret};").unwrap();
                if let Some(header) = header {
                    write!(output, " header {};", quote(header)).unwrap();
                }
                if let Some(query) = query {
                    write!(output, " query {};", quote(query)).unwrap();
                }
                if let Some(prefix) = prefix {
                    write!(output, " prefix {};", quote(prefix)).unwrap();
                }
                output.push_str(" }\n");
            }
            WebhookVerifier::Basic { username, password } => writeln!(
                output,
                "    verify basic {{ username config {username}; password config {password}; }}"
            )
            .unwrap(),
            WebhookVerifier::Address { ranges } => {
                writeln!(output, "    verify address {{ ranges config {ranges}; }}").unwrap()
            }
        }
    }
    if let Some(decide) = &endpoint.decide {
        match decide.deadline_ms {
            Some(value) => writeln!(output, "    decide {{ deadline {value}ms; }}").unwrap(),
            None => output.push_str("    decide;\n"),
        }
    }
    if !endpoint.content_encodings.is_empty() {
        writeln!(
            output,
            "    content_encoding [{}];",
            endpoint.content_encodings.join(", ")
        )
        .unwrap();
    }
    if let Some(dedupe) = &endpoint.dedupe {
        writeln!(output, "    dedupe {};", quote(dedupe)).unwrap();
    }
    writeln!(output, "    concurrency {};", endpoint.concurrency).unwrap();
    render_retry(output, &endpoint.retry);
    if let Some(value) = endpoint.max_body {
        writeln!(output, "    max_body {value}B;").unwrap();
    }
    if let Some(value) = endpoint.dedupe_window_ms {
        writeln!(output, "    dedupe_window {value}ms;").unwrap();
    }
    if let Some(value) = endpoint.rotation_overlap_ms {
        writeln!(output, "    rotation_overlap {value}ms;").unwrap();
    }
}

fn render_accepts(output: &mut String, accepts: &[HistoricRepresentation], imports: &Imports) {
    if !accepts.is_empty() {
        output.push_str("    accepts {\n");
        let mut accepts = accepts.iter().collect::<Vec<_>>();
        accepts.sort_by_key(|value| value.version);
        for value in accepts {
            writeln!(
                output,
                "      {}: {};",
                value.version,
                imports.ty(&value.ty)
            )
            .unwrap();
        }
        output.push_str("    }\n");
    }
}
fn selection_key(value: &ActionSelection) -> String {
    let prefix = match value.direction {
        InteractionDirection::Call => "rpc",
        InteractionDirection::Invoke => "operation",
        InteractionDirection::Publish if value.action.kind == ActionKind::Broadcast => {
            "publish broadcast"
        }
        InteractionDirection::Subscribe if value.action.kind == ActionKind::Broadcast => {
            "subscribe broadcast"
        }
        InteractionDirection::Publish => "publish event",
        InteractionDirection::Subscribe if value.action.kind == ActionKind::Event => {
            "subscribe event"
        }
        InteractionDirection::Subscribe => "live",
    };
    format!("{prefix} {}", value.action.name)
}
fn render_retry(output: &mut String, retry: &Option<RetryPolicy>) {
    if let Some(retry) = retry {
        writeln!(
            output,
            "    retry {{\n      attempts {};\n      backoff [{}];\n    }}",
            retry.attempts,
            retry
                .backoff_ms
                .iter()
                .map(|value| format!("{value}ms"))
                .collect::<Vec<_>>()
                .join(", ")
        )
        .unwrap();
    }
}
fn collect_type_definition(
    value: &TypeDefinition,
    root: &PackageId,
    refs: &mut BTreeSet<(PackageId, String)>,
) {
    match value {
        TypeDefinition::Model(fields) => fields
            .values()
            .for_each(|field| collect_expr(&field.ty, root, refs)),
        TypeDefinition::Alias(value) => collect_expr(value, root, refs),
        TypeDefinition::Enum(_) => {}
    }
}
fn collect_expr(
    value: &TypeExpression,
    root: &PackageId,
    refs: &mut BTreeSet<(PackageId, String)>,
) {
    match value {
        TypeExpression::Named(value) => collect_ref(value, root, refs),
        TypeExpression::List(value, _)
        | TypeExpression::Map(value)
        | TypeExpression::Nullable(value)
        | TypeExpression::CursorPage(value) => collect_expr(value, root, refs),
        _ => {}
    }
}
fn collect_ref(value: &TypeRef, root: &PackageId, refs: &mut BTreeSet<(PackageId, String)>) {
    if &value.package != root {
        refs.insert((value.package.clone(), value.id.as_str().to_owned()));
    }
}
fn collect_action(
    value: &ActionDefinition,
    root: &PackageId,
    refs: &mut BTreeSet<(PackageId, String)>,
) {
    match value {
        ActionDefinition::Rpc { input, output, .. } => {
            collect_ref(input, root, refs);
            collect_ref(output, root, refs);
        }
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            signals,
            ..
        } => {
            collect_ref(input, root, refs);
            collect_ref(output, root, refs);
            if let Some(value) = progress {
                collect_ref(value, root, refs);
            }
            if let Some(value) = update {
                collect_ref(value, root, refs);
            }
            signals
                .values()
                .for_each(|value| collect_ref(value, root, refs));
        }
        ActionDefinition::Event { payload, .. } | ActionDefinition::Broadcast { payload } => {
            collect_ref(payload, root, refs)
        }
        ActionDefinition::Live { input, event, .. } => {
            collect_ref(input, root, refs);
            collect_ref(event, root, refs);
        }
    }
}

fn action_refs<'a>(value: &'a ActionDefinition, refs: &mut Vec<&'a TypeRef>) {
    match value {
        ActionDefinition::Rpc { input, output, .. } => refs.extend([input, output]),
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            signals,
            ..
        } => {
            refs.extend([input, output]);
            refs.extend(progress);
            refs.extend(update);
            refs.extend(signals.values());
        }
        ActionDefinition::Event { payload, .. } | ActionDefinition::Broadcast { payload } => {
            refs.push(payload)
        }
        ActionDefinition::Live { input, event, .. } => refs.extend([input, event]),
    }
}

fn gather_reachable(
    reference: &TypeRef,
    package: &SemanticPackage,
    local: &mut BTreeSet<TypeId>,
    external: &mut BTreeSet<PackageId>,
) {
    if reference.package != package.identity {
        external.insert(reference.package.clone());
        return;
    }
    if !local.insert(reference.id.clone()) {
        return;
    }
    match &package.types[&reference.id] {
        TypeDefinition::Model(fields) => {
            for field in fields.values() {
                gather_expr(&field.ty, package, local, external);
            }
        }
        TypeDefinition::Alias(value) => gather_expr(value, package, local, external),
        TypeDefinition::Enum(_) => {}
    }
}

fn gather_expr(
    value: &TypeExpression,
    package: &SemanticPackage,
    local: &mut BTreeSet<TypeId>,
    external: &mut BTreeSet<PackageId>,
) {
    match value {
        TypeExpression::Named(reference) => gather_reachable(reference, package, local, external),
        TypeExpression::List(value, _)
        | TypeExpression::Map(value)
        | TypeExpression::Nullable(value)
        | TypeExpression::CursorPage(value) => gather_expr(value, package, local, external),
        _ => {}
    }
}
fn collect_resource(
    value: &ResourceDefinition,
    root: &PackageId,
    refs: &mut BTreeSet<(PackageId, String)>,
) {
    match value {
        ResourceDefinition::State {
            schema, accepts, ..
        }
        | ResourceDefinition::Kv {
            schema, accepts, ..
        } => {
            collect_ref(schema, root, refs);
            accepts
                .iter()
                .for_each(|value| collect_ref(&value.ty, root, refs));
        }
        ResourceDefinition::Job {
            payload,
            result,
            update,
            ..
        } => {
            if let Some(value) = payload {
                collect_ref(value, root, refs);
            }
            if let Some(value) = result {
                collect_ref(value, root, refs);
            }
            if let Some(value) = update {
                collect_ref(value, root, refs);
            }
        }
        _ => {}
    }
}
fn find_api<'a>(
    graph: &'a PackageGraph,
    id: &ApiId,
) -> miette::Result<(&'a SemanticPackage, &'a ApiDefinition)> {
    graph
        .packages()
        .values()
        .find_map(|package| package.apis.get(id).map(|api| (package, api)))
        .ok_or_else(|| miette!("API '{id}' is absent from graph"))
}
fn split_api(value: &str) -> Option<(&str, &str)> {
    let (owner, rest) = split_package_qualified(value)?;
    Some((owner, rest.split_once("@v")?.0))
}
fn raw_kind(value: ActionKind) -> &'static str {
    match value {
        ActionKind::Rpc => "rpc",
        ActionKind::Operation => "operation",
        ActionKind::Broadcast => "broadcast",
        ActionKind::Event => "event",
        ActionKind::Live => "live",
    }
}
fn participant_kind(value: ParticipantKind) -> &'static str {
    match value {
        ParticipantKind::Service => "service",
        ParticipantKind::Device => "device",
    }
}
fn primitive_name(value: Primitive) -> &'static str {
    match value {
        Primitive::String => "string",
        Primitive::Bool => "bool",
        Primitive::Int32 => "int32",
        Primitive::Uint32 => "uint32",
        Primitive::Int64 => "int64",
        Primitive::Uint64 => "uint64",
        Primitive::Number => "number",
        Primitive::Bytes => "bytes",
        Primitive::Timestamp => "timestamp",
        Primitive::Ulid => "ulid",
        Primitive::BareUlid => "bare_ulid",
        Primitive::Json => "json",
    }
}
fn quote(value: &str) -> String {
    serde_json::to_string(value).expect("strings serialize")
}
