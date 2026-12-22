use crate::{
    ast::{self, Declaration, MemberValue, ParsedSource, ResourceValue, Spanned, TypeExpr},
    parser,
    project::PackageManifest,
    semantic::{
        ActionDefinition, ActionId, ActionKind, ActionSelection, ApiDefinition, ApiId, AppKind,
        AppRequestDefinition, AppRequestId, Bounds, CapabilityDefinition,
        CapabilityGroupDefinition, CapabilityId, CompanionDefinition, ConfigFieldDefinition,
        Documentation, HistoricRepresentation, InteractionDirection, InteractionSelection,
        JobSchedule, JobScheduleCadence, JobScheduleMisfire, JobScheduleOverlap, KeyConcurrency,
        KeyConcurrencyPolicy, NumericBound, PackageGraph, PackageId, Pagination,
        ParticipantDefinition, ParticipantId, ParticipantKind, ParticipantNeeds, Primitive, Replay,
        ResolvedDependency, ResourceDefinition, ResourceName, RetryPolicy, SemanticPackage,
        SourceSpan, SourceUnit, TypeDefinition, TypeExpression, TypeId, TypeRef, WebhookDecide,
        WebhookDefinition, WebhookHeaderItem, WebhookHmac, WebhookMode, WebhookTimestamp,
        WebhookVerifier,
    },
    webhook::TemplatePart,
};
use miette::{miette, IntoDiagnostic};
use semver::VersionReq;
use std::collections::{BTreeMap, BTreeSet};

/// Dependency graphs supplied by acquisition tooling, keyed by manifest alias.
pub type SuppliedDependencies = BTreeMap<String, PackageGraph>;

type ResolvedDependencies = (
    BTreeMap<PackageId, SemanticPackage>,
    BTreeMap<PackageId, ResolvedDependency>,
    DependencyLookup,
);

pub(crate) fn compile(
    manifest: &PackageManifest,
    sources: Vec<SourceUnit>,
    supplied: SuppliedDependencies,
) -> miette::Result<PackageGraph> {
    manifest.validate()?;
    validate_source_set(manifest, &sources)?;
    let parsed = parser::parse(&sources)?;
    let (mut packages, dependencies, dependency_aliases) = dependencies(manifest, supplied)?;
    validate_preludes(manifest, &parsed, &dependencies)?;
    validate_imports(&parsed, &packages, &dependency_aliases)?;

    let declarations = collect(&parsed)?;
    let package_id = PackageId::new(manifest.identity());
    let mut package = SemanticPackage {
        identity: package_id.clone(),
        version: manifest.package.version.clone(),
        dependencies,
        types: BTreeMap::new(),
        apis: BTreeMap::new(),
        http: BTreeMap::new(),
        participants: BTreeMap::new(),
        app_requests: BTreeMap::new(),
        sources: BTreeMap::new(),
        docs: BTreeMap::new(),
    };
    let scope = Scope {
        package: &package_id,
        parsed: &parsed,
        declarations: &declarations,
        dependencies: &packages,
        dependency_aliases: &dependency_aliases,
    };

    for (name, declaration) in &declarations.types {
        let (source, declaration) = declaration;
        let resolved = (|| -> miette::Result<TypeDefinition> {
            Ok(match &declaration.value {
                Declaration::Model(model) => TypeDefinition::Model(
                    model
                        .fields
                        .iter()
                        .map(|(field, value)| {
                            Ok((
                                field.clone(),
                                crate::semantic::ModelField {
                                    optional: value.optional,
                                    ty: resolve_type(&value.ty, *source, &scope)?,
                                    recursive: false,
                                },
                            ))
                        })
                        .collect::<miette::Result<_>>()?,
                ),
                Declaration::Enum(value) => {
                    TypeDefinition::Enum(value.symbols.iter().cloned().collect())
                }
                Declaration::Alias(value) => {
                    TypeDefinition::Alias(resolve_type(&value.ty, *source, &scope)?)
                }
                _ => unreachable!(),
            })
        })();
        let value =
            resolved.map_err(|error| at(&parsed[*source], declaration, error.to_string()))?;
        package.types.insert(TypeId::new(name), value);
        record_span(&mut package, &parsed, format!("type.{name}"), declaration);
        let (docs, fields) = match &declaration.value {
            Declaration::Model(model) => (&model.docs, Some(&model.fields)),
            Declaration::Enum(value) => (&value.docs, None),
            Declaration::Alias(value) => (&value.docs, None),
            _ => unreachable!(),
        };
        let fields = fields.into_iter().flatten();
        for (key, docs) in std::iter::once((format!("type.{name}"), docs))
            .chain(fields.map(|(field, value)| (format!("type.{name}.{field}"), &value.docs)))
        {
            if !docs.is_empty() {
                package.docs.insert(key, docs.clone());
            }
        }
    }
    validate_type_graph(&package)?;
    mark_recursive_model_fields(&mut package);

    let scope = Scope {
        package: &package_id,
        parsed: &parsed,
        declarations: &declarations,
        dependencies: &packages,
        dependency_aliases: &dependency_aliases,
    };
    for (name, (source, declaration)) in &declarations.apis {
        let Declaration::Api(raw) = &declaration.value else {
            unreachable!()
        };
        let api = resolve_api(raw, *source, &scope, &package)
            .map_err(|error| at(&parsed[*source], declaration, error.to_string()))?;
        record_span(&mut package, &parsed, format!("api.{name}"), declaration);
        for action in api.actions.keys() {
            let raw_action = raw
                .actions
                .iter()
                .find(|candidate| {
                    candidate.kind == raw_action_kind(action.kind) && candidate.name == action.name
                })
                .expect("resolved action has syntax");
            let key = format!(
                "api.{name}.{}.{}",
                raw_action_kind(action.kind),
                action.name
            );
            if !raw_action.docs.is_empty() {
                package.docs.insert(key.clone(), raw_action.docs.clone());
            }
            record_inner_span(&mut package, &parsed, *source, key, raw_action.span.clone());
        }
        for capability in api.capabilities.keys() {
            let raw_name = crate::semantic::capability_name(capability.as_str());
            let raw_capability = raw
                .capabilities
                .iter()
                .find(|candidate| candidate.name == raw_name)
                .expect("resolved capability has syntax");
            record_inner_span(
                &mut package,
                &parsed,
                *source,
                format!("api.{name}.capability.{capability}"),
                raw_capability.span.clone(),
            );
        }
        package.apis.insert(api.identity.clone(), api);
    }
    for (source, declaration) in declarations.http.values() {
        let Declaration::Http(raw) = &declaration.value else {
            unreachable!()
        };
        let http = crate::http::HttpApi::resolve(raw, &package_id, |alias| {
            let (owner, name) = resolve_name(alias, *source, &scope)?;
            let target = if owner == package_id {
                &package
            } else {
                &packages[&owner]
            };
            target
                .apis
                .values()
                .find(|api| api.name == name)
                .map(|api| api.identity.clone())
                .ok_or_else(|| miette!("unknown native API '{alias}'"))
        })
        .map_err(|e| at(&parsed[*source], declaration, e.to_string()))?;
        record_span(
            &mut package,
            &parsed,
            format!("http.{}", raw.name),
            declaration,
        );
        package.http.insert(http.identity.clone(), http);
    }
    validate_cursor_usage(&package, &packages)?;
    validate_error_payloads(&package, &packages)?;

    let scope = Scope {
        package: &package_id,
        parsed: &parsed,
        declarations: &declarations,
        dependencies: &packages,
        dependency_aliases: &dependency_aliases,
    };
    for (source, declaration) in declarations.participants.values() {
        let Declaration::Participant(raw) = &declaration.value else {
            unreachable!()
        };
        let (definition, companion) = resolve_authoring(raw, None, *source, &scope, &package)
            .map_err(|error| at(&parsed[*source], declaration, error.to_string()))?;
        record_participant_spans(&mut package, &parsed, *source, raw, None, &package_id);
        match definition {
            AuthoringDefinition::Participant(participant) => {
                package
                    .participants
                    .insert(participant.identity.clone(), participant);
            }
            AuthoringDefinition::App(request) => {
                package
                    .app_requests
                    .insert(request.identity.clone(), request);
            }
        }
        if let Some(request) = companion {
            package
                .app_requests
                .insert(request.identity.clone(), request);
        }
    }

    packages.insert(package_id.clone(), package);
    let mut graph = PackageGraph {
        root: package_id,
        packages,
        digests: BTreeMap::new(),
        participant_needs: BTreeMap::new(),
    };
    // Auth serves a default when nothing is stored, so it must pass the same
    // schema Auth checks a written value against. Named types can come from
    // any package, so this waits for the whole graph.
    let root = &graph.packages[&graph.root];
    for api in root.http.values() {
        api.validate(&graph)?;
    }
    let configs = root
        .participants
        .values()
        .map(|participant| (participant.identity.as_str(), &participant.config))
        .chain(
            root.app_requests
                .values()
                .map(|request| (request.identity.as_str(), &request.config)),
        );
    for (owner, config) in configs {
        for (name, field) in config {
            let Some(default) = &field.default else {
                continue;
            };
            let schema = crate::expression_json_schema(&graph, &field.ty)?;
            let validator = jsonschema::validator_for(&schema).map_err(|error| {
                miette!("config field '{name}' of '{owner}' has an unusable schema: {error}")
            })?;
            if let Err(error) = validator.validate(default) {
                return Err(miette!(
                    "the default of config field '{name}' of '{owner}' does not match its \
                    type: {error}"
                ));
            }
            trellis_protocol::canonicalize_json(default).map_err(|error| {
                miette!(
                    "the default of config field '{name}' of '{owner}' is not canonical JSON: \
                    {error}"
                )
            })?;
            validate_config_default_value(&graph, &field.ty, default).map_err(|error| {
                miette!(
                    "the default of config field '{name}' of '{owner}' does not match its \
                    type: {error}"
                )
            })?;
        }
    }
    for participant in root.participants.values() {
        for (job_name, resource) in &participant.resources {
            let ResourceDefinition::Job {
                payload: Some(payload_ref),
                schedule: Some(schedule),
                ..
            } = resource
            else {
                continue;
            };
            let schema = crate::json_schema(&graph, payload_ref)?;
            let validator = jsonschema::validator_for(&schema).map_err(|error| {
                miette!(
                    "scheduled job '{job_name}' of '{}' has an unusable payload schema: {error}",
                    participant.identity
                )
            })?;
            let empty_object = serde_json::json!({});
            let candidate = schedule.payload.as_ref().unwrap_or(&empty_object);
            if let Err(error) = validator.validate(candidate) {
                if schedule.payload.is_some() {
                    return Err(miette!(
                        "the schedule payload of job '{job_name}' of '{}' does not match its \
                        payload type: {error}",
                        participant.identity
                    ));
                }
                return Err(miette!(
                    "scheduled job '{job_name}' of '{}' declares a payload type with required \
                    fields; provide a 'payload {{ ... }};' literal inside 'schedule' or make all \
                    payload fields optional: {error}",
                    participant.identity
                ));
            }
            trellis_protocol::canonicalize_json(candidate).map_err(|error| {
                miette!(
                    "the schedule payload of job '{job_name}' of '{}' is not canonical JSON: {error}",
                    participant.identity
                )
            })?;
            validate_config_default_value(
                &graph,
                &TypeExpression::Named(payload_ref.clone()),
                candidate,
            )
            .map_err(|error| {
                miette!(
                    "the schedule payload of job '{job_name}' of '{}' does not match its \
                    payload type: {error}",
                    participant.identity
                )
            })?;
        }
    }
    for (id, package) in &graph.packages {
        let digest = if let Some(graph) = dependency_aliases
            .values()
            .find_map(|(_, graph)| (graph.root() == id).then_some(graph))
        {
            graph.root_digest().to_owned()
        } else {
            crate::canonical::digest_package(package, &graph.packages)?
        };
        graph.digests.insert(id.clone(), digest);
    }
    let participants = graph
        .packages
        .values()
        .flat_map(|package| package.participants.keys().cloned())
        .collect::<Vec<_>>();
    let mut schemas = BTreeMap::new();
    for participant in participants {
        let needs = derive_participant_needs(&graph, &participant, &mut schemas)?;
        graph.participant_needs.insert(participant, needs);
    }
    Ok(graph)
}

fn record_participant_spans(
    package: &mut SemanticPackage,
    parsed: &[ParsedSource],
    source: usize,
    participant: &ast::Participant,
    parent: Option<&str>,
    package_id: &PackageId,
) {
    let lexical = parent.map_or_else(
        || participant.name.clone(),
        |parent| format!("{parent}.{}", participant.name),
    );
    let identity = format!("{package_id}.{lexical}");
    record_inner_span(
        package,
        parsed,
        source,
        format!("participant.{identity}"),
        participant.span.clone(),
    );
    for resource in &participant.resources {
        record_inner_span(
            package,
            parsed,
            source,
            format!("participant.{identity}.resource.{}", resource.name),
            resource.span.clone(),
        );
    }
    if let Some(companion) = &participant.companion {
        record_participant_spans(
            package,
            parsed,
            source,
            companion,
            Some(&lexical),
            package_id,
        );
    }
}

fn validate_source_set(manifest: &PackageManifest, sources: &[SourceUnit]) -> miette::Result<()> {
    let expected = manifest.sources.keys().collect::<BTreeSet<_>>();
    let actual = sources
        .iter()
        .map(|source| &source.alias)
        .collect::<BTreeSet<_>>();
    if expected != actual || actual.len() != sources.len() {
        return Err(miette!(
            "supplied sources must exactly match manifest source aliases"
        ));
    }
    for source in sources {
        if manifest.sources[&source.alias] != source.path.to_string_lossy() {
            return Err(miette!(
                "source '{}' path does not match the manifest",
                source.alias
            ));
        }
    }
    Ok(())
}

type DependencyLookup = BTreeMap<String, (PackageId, PackageGraph)>;

fn dependencies(
    manifest: &PackageManifest,
    supplied: SuppliedDependencies,
) -> miette::Result<ResolvedDependencies> {
    if supplied.keys().collect::<BTreeSet<_>>() != manifest.dependencies.keys().collect() {
        return Err(miette!(
            "supplied dependencies must exactly match manifest dependency aliases"
        ));
    }
    let mut packages = BTreeMap::<PackageId, SemanticPackage>::new();
    let mut digests = BTreeMap::<PackageId, String>::new();
    let mut direct = BTreeMap::new();
    let mut lookup = BTreeMap::new();
    let own = PackageId::new(manifest.identity());
    for (alias, dependency) in &manifest.dependencies {
        let graph = supplied[alias].clone();
        // A registry dependency names its full identity; a path dependency
        // only its name, and its own manifest gives the workspace.
        let matches = match dependency.identity() {
            Some(identity) => graph.root().as_str() == identity,
            None => graph.root().name() == dependency.package,
        };
        if !matches {
            return Err(miette!(
                "dependency '{alias}' supplied package '{}' instead of '{}'",
                graph.root(),
                dependency
                    .identity()
                    .unwrap_or_else(|| dependency.package.clone())
            ));
        }
        if graph.root() == &own {
            return Err(miette!("package cannot depend on itself"));
        }
        if graph.packages().contains_key(&own) {
            return Err(miette!(
                "package dependency cycle through '{}'",
                graph.root()
            ));
        }
        if direct.contains_key(graph.root()) {
            return Err(miette!(
                "package '{}' is present under more than one dependency alias",
                graph.root()
            ));
        }
        if let Some(requirement) = &dependency.version {
            let requirement = VersionReq::parse(requirement).into_diagnostic()?;
            if !requirement.matches(graph.root_package().version()) {
                return Err(miette!(
                    "dependency '{alias}' version {} does not satisfy {requirement}",
                    graph.root_package().version()
                ));
            }
        }
        for (id, package) in graph.packages() {
            if let Some(existing) = packages.get(id) {
                let existing_digest = digests.get(id).map(String::as_str).unwrap_or_default();
                if existing.version() != package.version()
                    || existing_digest != graph.digest(id).unwrap_or_default()
                {
                    return Err(miette!(
                        "conflicting package '{}' in dependency closure",
                        id
                    ));
                }
            } else {
                packages.insert(id.clone(), package.clone());
                digests.insert(id.clone(), graph.digest(id).unwrap_or_default().to_owned());
            }
        }
        direct.insert(
            graph.root().clone(),
            ResolvedDependency {
                version: graph.root_package().version().clone(),
                digest: graph.root_digest().to_owned(),
            },
        );
        lookup.insert(alias.clone(), (graph.root().clone(), graph));
    }
    Ok((packages, direct, lookup))
}

fn validate_preludes(
    manifest: &PackageManifest,
    parsed: &[ParsedSource],
    dependencies: &BTreeMap<PackageId, ResolvedDependency>,
) -> miette::Result<()> {
    let present = parsed
        .iter()
        .filter(|source| {
            source.prelude.package.is_some() || !source.prelude.dependencies.is_empty()
        })
        .collect::<Vec<_>>();
    if present.is_empty() {
        return Ok(());
    }
    if present.len() != 1 {
        return Err(miette!("canonical package prelude may appear only once"));
    }
    let prelude = &present[0].prelude;
    if prelude.package.as_deref() != Some(manifest.identity().as_str()) {
        return Err(miette!(
            "canonical package prelude disagrees with manifest identity"
        ));
    }
    let actual = prelude
        .dependencies
        .iter()
        .enumerate()
        .map(|(index, value)| {
            if value.alias != format!("d{index}") {
                return Err(miette!("canonical dependency aliases must be d0, d1, ..."));
            }
            Ok((
                value.package.as_str(),
                value.version.as_str(),
                value.digest.as_str(),
            ))
        })
        .collect::<miette::Result<BTreeSet<_>>>()?;
    if actual.len() != prelude.dependencies.len()
        || prelude.dependencies.len() != dependencies.len()
    {
        return Err(miette!(
            "canonical dependency prelude must contain each direct dependency exactly once"
        ));
    }
    let expected = dependencies
        .iter()
        .map(|(id, value)| {
            (
                id.as_str(),
                value.version.to_string(),
                value.digest.as_str(),
            )
        })
        .collect::<BTreeSet<_>>();
    let expected_refs = expected
        .iter()
        .map(|(id, version, digest)| (*id, version.as_str(), *digest))
        .collect::<BTreeSet<_>>();
    if actual != expected_refs {
        return Err(miette!(
            "canonical dependency prelude disagrees with supplied closure"
        ));
    }
    Ok(())
}

fn validate_imports(
    parsed: &[ParsedSource],
    packages: &BTreeMap<PackageId, SemanticPackage>,
    dependencies: &DependencyLookup,
) -> miette::Result<()> {
    let local_exports = parsed
        .iter()
        .map(|source| {
            let names = source
                .declarations
                .iter()
                .filter_map(|declaration| match &declaration.value {
                    Declaration::Model(value) => Some(value.name.as_str()),
                    Declaration::Enum(value) => Some(value.name.as_str()),
                    Declaration::Alias(value) => Some(value.name.as_str()),
                    Declaration::Api(value) => Some(value.name.as_str()),
                    Declaration::Participant(_) | Declaration::Http(_) => None,
                })
                .collect::<BTreeSet<_>>();
            (source.alias.as_str(), names)
        })
        .collect::<BTreeMap<_, _>>();
    for source in parsed {
        for (local, import) in &source.imports {
            if let Some(names) = local_exports.get(import.from.as_str()) {
                if !names.contains(import.name.as_str()) {
                    return Err(parser::diagnostic(
                        &SourceUnit {
                            alias: source.alias.clone(),
                            path: source.path.clone(),
                            source: source.text.clone(),
                        },
                        import.span.clone(),
                        format!(
                            "import '{local}' refers to missing type or API '{}' in source '{}'",
                            import.name, import.from
                        ),
                    ));
                }
                continue;
            }
            let Some((package, _)) = dependencies.get(&import.from) else {
                return Err(parser::diagnostic(
                    &SourceUnit {
                        alias: source.alias.clone(),
                        path: source.path.clone(),
                        source: source.text.clone(),
                    },
                    import.span.clone(),
                    format!("unknown import source '{}'", import.from),
                ));
            };
            let package_value = &packages[package];
            let ty = TypeId::new(&import.name);
            let exported_type = package_value.types.contains_key(&ty)
                && exported_types(package_value).contains(&ty);
            let api = package_value
                .apis
                .values()
                .any(|api| api.name == import.name);
            if !exported_type && !api {
                return Err(parser::diagnostic(
                    &SourceUnit {
                        alias: source.alias.clone(),
                        path: source.path.clone(),
                        source: source.text.clone(),
                    },
                    import.span.clone(),
                    format!(
                        "import '{local}' refers to unexported type or missing API '{}' in \
                        package '{}'",
                        import.name, package
                    ),
                ));
            }
        }
    }
    Ok(())
}

struct Declarations<'a> {
    types: BTreeMap<String, (usize, &'a Spanned<Declaration>)>,
    apis: BTreeMap<String, (usize, &'a Spanned<Declaration>)>,
    http: BTreeMap<String, (usize, &'a Spanned<Declaration>)>,
    participants: BTreeMap<String, (usize, &'a Spanned<Declaration>)>,
}

fn collect(parsed: &[ParsedSource]) -> miette::Result<Declarations<'_>> {
    let mut result = Declarations {
        types: BTreeMap::new(),
        apis: BTreeMap::new(),
        http: BTreeMap::new(),
        participants: BTreeMap::new(),
    };
    let mut all = BTreeSet::new();
    for (source, unit) in parsed.iter().enumerate() {
        for declaration in &unit.declarations {
            let (name, target) = match &declaration.value {
                Declaration::Model(value) => {
                    if let Some(field) = value.fields.keys().find(|field| !lower_camel(field)) {
                        return Err(at(
                            unit,
                            declaration,
                            format!("model field '{field}' must be lowerCamel ASCII"),
                        ));
                    }
                    (&value.name, &mut result.types)
                }
                Declaration::Enum(value) => (&value.name, &mut result.types),
                Declaration::Alias(value) => (&value.name, &mut result.types),
                Declaration::Api(value) => (&value.name, &mut result.apis),
                Declaration::Http(value) => (&value.name, &mut result.http),
                Declaration::Participant(value) => (&value.name, &mut result.participants),
            };
            if !all.insert(name.clone()) {
                return Err(at(
                    unit,
                    declaration,
                    format!("duplicate package declaration '{name}'"),
                ));
            }
            if unit.imports.contains_key(name) {
                return Err(at(
                    unit,
                    declaration,
                    format!("declaration '{name}' collides with an imported name"),
                ));
            }
            target.insert(name.clone(), (source, declaration));
        }
    }
    Ok(result)
}

fn lower_camel(value: &str) -> bool {
    value
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_lowercase())
        && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

struct Scope<'a> {
    package: &'a PackageId,
    parsed: &'a [ParsedSource],
    declarations: &'a Declarations<'a>,
    dependencies: &'a BTreeMap<PackageId, SemanticPackage>,
    dependency_aliases: &'a DependencyLookup,
}

fn resolve_type(
    value: &TypeExpr,
    source: usize,
    scope: &Scope<'_>,
) -> miette::Result<TypeExpression> {
    Ok(match value {
        TypeExpr::Named(name) if name == "CursorQuery" => TypeExpression::CursorQuery,
        TypeExpr::Named(name) => TypeExpression::Named(resolve_type_ref(name, source, scope)?),
        TypeExpr::Primitive(name, constraints) => {
            TypeExpression::Primitive(primitive(name)?, bounds(name, constraints)?)
        }
        TypeExpr::List(member, constraints) => TypeExpression::List(
            Box::new(resolve_type(member, source, scope)?),
            bounds("list", constraints)?,
        ),
        TypeExpr::Map(member) => {
            TypeExpression::Map(Box::new(resolve_type(member, source, scope)?))
        }
        TypeExpr::Nullable(member) => {
            TypeExpression::Nullable(Box::new(resolve_type(member, source, scope)?))
        }
        TypeExpr::CursorPage(member) => {
            TypeExpression::CursorPage(Box::new(resolve_type(member, source, scope)?))
        }
    })
}

fn validate_config_default_value(
    graph: &PackageGraph,
    expr: &TypeExpression,
    value: &serde_json::Value,
) -> miette::Result<()> {
    match expr {
        TypeExpression::Nullable(inner) => {
            if value.is_null() {
                Ok(())
            } else {
                validate_config_default_value(graph, inner, value)
            }
        }
        TypeExpression::Named(reference) => {
            let Some(definition) = graph
                .package(&reference.package)
                .and_then(|package| package.types().get(&reference.id))
            else {
                return Err(miette!("unknown type '{}'", reference.id));
            };
            match definition {
                TypeDefinition::Alias(inner) => validate_config_default_value(graph, inner, value),
                TypeDefinition::Enum(_) => Ok(()),
                TypeDefinition::Model(fields) => {
                    let Some(object) = value.as_object() else {
                        return Err(miette!("expected an object"));
                    };
                    for (key, item) in object {
                        let Some(field) = fields.get(key) else {
                            return Err(miette!("unknown model field '{key}'"));
                        };
                        validate_config_default_value(graph, &field.ty, item)?;
                    }
                    Ok(())
                }
            }
        }
        TypeExpression::List(inner, _) => {
            let Some(items) = value.as_array() else {
                return Err(miette!("expected an array"));
            };
            for item in items {
                validate_config_default_value(graph, inner, item)?;
            }
            Ok(())
        }
        TypeExpression::Map(inner) => {
            let Some(object) = value.as_object() else {
                return Err(miette!("expected an object"));
            };
            for item in object.values() {
                validate_config_default_value(graph, inner, item)?;
            }
            Ok(())
        }
        TypeExpression::Primitive(primitive, bounds) => validate_scalar(*primitive, bounds, value),
        TypeExpression::CursorQuery | TypeExpression::CursorPage(_) => Err(miette!(
            "default values are not supported for cursor pagination types"
        )),
    }
}

// Native wire rules that JSON Schema alone does not enforce.
pub(crate) fn validate_scalar(
    primitive: Primitive,
    bounds: &Bounds,
    value: &serde_json::Value,
) -> miette::Result<()> {
    match primitive {
        Primitive::Int64 | Primitive::Uint64 => {
            let text = value
                .as_str()
                .ok_or_else(|| miette!("expected a decimal integer string"))?;
            let parsed = if primitive == Primitive::Int64 {
                text.parse::<i64>().map(i128::from)
            } else {
                text.parse::<u64>().map(i128::from)
            }
            .map_err(|_| miette!("integer is out of range for {primitive:?}"))?;
            if matches!(bounds.min, Some(NumericBound::Integer(min)) if parsed < min)
                || matches!(bounds.max, Some(NumericBound::Integer(max)) if parsed > max)
            {
                return Err(miette!("integer is outside the declared bounds"));
            }
            Ok(())
        }
        Primitive::Bytes => {
            use base64::Engine as _;
            let text = value
                .as_str()
                .ok_or_else(|| miette!("expected a base64 string"))?;
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|_| miette!("invalid base64 value"))?;
            if base64::engine::general_purpose::STANDARD.encode(&decoded) != text {
                return Err(miette!("bytes must be canonical padded base64"));
            }
            Ok(())
        }
        Primitive::Timestamp => {
            let text = value
                .as_str()
                .ok_or_else(|| miette!("expected an RFC3339 timestamp string"))?;
            trellis_protocol::model::Timestamp::parse(text)
                .map_err(|error| miette!("invalid timestamp '{text}': {error}"))?;
            Ok(())
        }
        Primitive::Ulid => {
            let text = value
                .as_str()
                .ok_or_else(|| miette!("expected a prefixed ULID string"))?;
            trellis_protocol::model::Ulid::parse(text)
                .map_err(|error| miette!("invalid prefixed ULID '{text}': {error}"))?;
            Ok(())
        }
        Primitive::BareUlid => {
            let text = value
                .as_str()
                .ok_or_else(|| miette!("expected a bare ULID string"))?;
            trellis_protocol::model::BareUlid::parse(text)
                .map_err(|error| miette!("invalid bare ULID '{text}': {error}"))?;
            Ok(())
        }
        _ => Ok(()),
    }
}

fn primitive(name: &str) -> miette::Result<Primitive> {
    Ok(match name {
        "string" => Primitive::String,
        "bool" => Primitive::Bool,
        "int32" => Primitive::Int32,
        "uint32" => Primitive::Uint32,
        "int64" => Primitive::Int64,
        "uint64" => Primitive::Uint64,
        "number" => Primitive::Number,
        "bytes" => Primitive::Bytes,
        "timestamp" => Primitive::Timestamp,
        "ulid" => Primitive::Ulid,
        "bare_ulid" => Primitive::BareUlid,
        "json" => Primitive::Json,
        _ => return Err(miette!("unknown primitive '{name}'")),
    })
}

fn bounds(kind: &str, constraints: &[(String, String)]) -> miette::Result<Bounds> {
    let mut bounds = Bounds::default();
    for (name, value) in constraints {
        match name.as_str() {
            "min" | "max" if matches!(kind, "int32" | "uint32" | "int64" | "uint64" | "number") => {
                let number = if kind == "number" {
                    let value = value.parse::<f64>().into_diagnostic()?;
                    if !value.is_finite() {
                        return Err(miette!("numeric bounds must be finite"));
                    }
                    NumericBound::Number(value)
                } else {
                    NumericBound::Integer(value.parse::<i128>().into_diagnostic()?)
                };
                if name == "min" {
                    bounds.min = Some(number);
                } else {
                    bounds.max = Some(number);
                }
            }
            "min_length" | "max_length" if kind == "string" => set_count(&mut bounds, name, value)?,
            "min_items" | "max_items" if kind == "list" => set_count(&mut bounds, name, value)?,
            _ => return Err(miette!("constraint '{name}' is not valid for {kind}")),
        }
    }
    if bounds
        .min
        .zip(bounds.max)
        .is_some_and(|(min, max)| min.compare(max) == Some(std::cmp::Ordering::Greater))
        || bounds
            .min_count
            .zip(bounds.max_count)
            .is_some_and(|(min, max)| min > max)
    {
        return Err(miette!("minimum constraint exceeds maximum"));
    }
    match kind {
        "uint32" | "uint64"
            if bounds
                .min
                .into_iter()
                .chain(bounds.max)
                .any(|value| matches!(value, NumericBound::Integer(value) if value < 0)) =>
        {
            return Err(miette!("unsigned bounds cannot be negative"))
        }
        _ => {}
    }
    let domain = match kind {
        "int32" => Some((i32::MIN as i128, i32::MAX as i128)),
        "uint32" => Some((0, u32::MAX as i128)),
        "int64" => Some((i64::MIN as i128, i64::MAX as i128)),
        "uint64" => Some((0, u64::MAX as i128)),
        _ => None,
    };
    if domain.is_some_and(|(minimum, maximum)| {
        bounds.min.into_iter().chain(bounds.max).any(|value| {
            matches!(
                value,
                NumericBound::Integer(value) if value < minimum || value > maximum
            )
        })
    }) {
        return Err(miette!("integer bound is outside the {kind} domain"));
    }
    Ok(bounds)
}

fn set_count(bounds: &mut Bounds, name: &str, value: &str) -> miette::Result<()> {
    let value = value
        .parse::<u64>()
        .into_diagnostic()
        .map_err(|_| miette!("{name} must be a nonnegative integer"))?;
    if name.starts_with("min_") {
        bounds.min_count = Some(value);
    } else {
        bounds.max_count = Some(value);
    }
    Ok(())
}

fn resolve_type_ref(name: &str, source: usize, scope: &Scope<'_>) -> miette::Result<TypeRef> {
    let (package, name) = resolve_name(name, source, scope)?;
    if package == *scope.package {
        if !scope.declarations.types.contains_key(&name) {
            return Err(miette!("unknown type '{name}'"));
        }
    } else {
        let package_value = &scope.dependencies[&package];
        let id = TypeId::new(&name);
        if !package_value.types.contains_key(&id) || !exported_types(package_value).contains(&id) {
            return Err(miette!(
                "type '{name}' is not exported by package '{package}'"
            ));
        }
    }
    Ok(TypeRef {
        package,
        id: TypeId::new(name),
    })
}

fn resolve_name(
    name: &str,
    source: usize,
    scope: &Scope<'_>,
) -> miette::Result<(PackageId, String)> {
    if let Some(import) = scope.parsed[source].imports.get(name) {
        // validate_imports already checked the name in this exact local source.
        if scope.parsed.iter().any(|unit| unit.alias == import.from) {
            return Ok((scope.package.clone(), import.name.clone()));
        }
        let Some((package, _)) = scope.dependency_aliases.get(&import.from) else {
            return Err(miette!("unknown import source '{}'", import.from));
        };
        return Ok((package.clone(), import.name.clone()));
    }
    if scope
        .declarations
        .types
        .get(name)
        .or_else(|| scope.declarations.apis.get(name))
        .or_else(|| scope.declarations.participants.get(name))
        .is_some_and(|(declared_source, _)| *declared_source == source)
    {
        return Ok((scope.package.clone(), name.to_owned()));
    }
    Err(miette!(
        "name '{name}' is not declared in this file or explicitly imported"
    ))
}

/// The package whose APIs and administrative capabilities form the reserved
/// `trellis.*` namespace.
pub(crate) const BUILTIN_PACKAGE: &str = "trellis";

/// Ordinary capabilities are scoped to their API; administrative capabilities
/// name an installation-wide power in the reserved `trellis.*` namespace.
fn capability_id(api: &ApiId, name: &str) -> CapabilityId {
    CapabilityId::new(format!(
        "{}:{name}",
        crate::semantic::capability_prefix(api.as_str())
    ))
}

/// Resolve a capability a participant names on a used API.
fn named_capability(
    api: &ApiDefinition,
    kind: ast::SelectionKind,
    name: &str,
) -> miette::Result<CapabilityId> {
    use ast::SelectionKind;
    let id = capability_id(&api.identity, name);
    if matches!(kind, SelectionKind::Capability) {
        if !api.capabilities.contains_key(&id) {
            return Err(miette!("unknown capability '{id}'"));
        }
        return Ok(id);
    }
    let role = matches!(kind, SelectionKind::Role);
    let expected = if role { "role" } else { "group" };
    if !api.groups.contains_key(&id) {
        return Err(miette!("unknown {expected} '{id}'"));
    }
    // Built-in Trellis roles are published as groups of platform capabilities.
    let builtin = api
        .identity
        .as_str()
        .rsplit_once('.')
        .is_some_and(|(package, _)| package == BUILTIN_PACKAGE);
    if role != api.uses_roles() && !(role && builtin) {
        let actual = if role { "group" } else { "role" };
        return Err(miette!("expected {expected} '{id}', found {actual}"));
    }
    Ok(id)
}

fn resolve_api(
    raw: &ast::Api,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<ApiDefinition> {
    let canonical_unit = scope.parsed[source].prelude.package.is_some();
    if !canonical_unit && (raw.title.is_empty() || raw.description.is_empty()) {
        return Err(miette!(
            "API '{}' requires nonempty title and description",
            raw.name
        ));
    }
    if !raw.capabilities_present {
        return Err(miette!(
            "API '{}' requires exactly one roles or capabilities block",
            raw.name
        ));
    }
    let identity = ApiId::new(format!("{}.{}@v{}", scope.package, raw.name, raw.major));
    trellis_protocol::validate_api_id(identity.as_str()).into_diagnostic()?;
    let version = raw
        .version
        .as_ref()
        .map(|value| value.parse())
        .transpose()
        .into_diagnostic()?;
    let errors = raw
        .errors
        .iter()
        .map(|(name, payload)| {
            Ok((
                name.clone(),
                payload
                    .as_ref()
                    .map(|value| resolve_type_ref(value, source, scope))
                    .transpose()?,
            ))
        })
        .collect::<miette::Result<_>>()?;
    let mut actions = BTreeMap::new();
    for raw_action in &raw.actions {
        let kind = action_kind(&raw_action.kind)?;
        let id = ActionId {
            kind,
            name: raw_action.name.clone(),
        };
        let action = resolve_action(raw_action, source, scope, root, &errors)?;
        validate_pagination(&action, root, scope.dependencies)?;
        if actions.insert(id.clone(), action).is_some() {
            return Err(miette!(
                "duplicate API action '{}.{}'",
                raw_action.kind,
                raw_action.name
            ));
        }
    }
    for id in actions.keys().filter(|id| id.kind == ActionKind::Broadcast) {
        if actions.contains_key(&ActionId {
            kind: ActionKind::Event,
            name: id.name.clone(),
        }) {
            return Err(miette!(
                "Broadcast and Event share the same publication name '{}'",
                id.name
            ));
        }
    }
    let mut hooks = BTreeMap::new();
    for (name, (input, event)) in &raw.hooks {
        if !actions.contains_key(&ActionId {
            kind: ActionKind::Event,
            name: event.clone(),
        }) {
            return Err(miette!("hook '{name}' targets unknown Event '{event}'"));
        }
        let input = resolve_type_ref(input, source, scope)?;
        if !matches!(
            terminal_definition(&input, root, scope.dependencies)?,
            TypeDefinition::Model(_)
        ) {
            return Err(miette!("hook input must resolve to a model"));
        }
        hooks.insert(
            name.clone(),
            crate::CustomerHook {
                input,
                event: event.clone(),
            },
        );
    }
    let mut capabilities = BTreeMap::new();
    for capability in &raw.capabilities {
        if !capability.public
            && (capability.title.is_empty()
                || capability.description.is_empty()
                || capability.grants.is_empty()
                || capability.allows.is_empty())
        {
            return Err(miette!(
                "capability '{}' requires title, description, grants, and nonempty allows",
                capability.name
            ));
        }
        if capability.administrative
            && (scope.package.as_str() != BUILTIN_PACKAGE || capability.public)
        {
            return Err(miette!(
                "capability '{}' cannot be administrative; only the builtin Trellis package \
                declares administrative capabilities",
                capability.name
            ));
        }
        let id = capability_id(&identity, &capability.name);
        let managed = capability
            .allows
            .iter()
            .filter(|s| s.kind == "hook")
            .map(|s| s.name.clone())
            .collect::<BTreeSet<_>>();
        if managed
            .iter()
            .any(|hook| capability.public || !hooks.contains_key(hook))
        {
            return Err(miette!(
                "hook grants require an explicit capability and a declared hook"
            ));
        }
        let allows: BTreeSet<ActionSelection> = capability
            .allows
            .iter()
            .filter(|s| s.kind != "hook")
            .map(|selection| resolve_selection(selection, &actions))
            .collect::<miette::Result<_>>()?;
        if allows.iter().any(|a| {
            a.action.kind == ActionKind::Rpc
                && hooks.keys().any(|name| {
                    a.action.name == format!("AuthorizeSubscription{name}")
                        || a.action.name == format!("AuthorizeDelivery{name}")
                })
        }) {
            return Err(miette!(
                "hook decision handlers are reserved for the platform"
            ));
        }
        if allows.len() + managed.len() != capability.allows.len() {
            return Err(miette!(
                "capability '{}' contains a duplicate allows target",
                capability.name
            ));
        }
        if capabilities
            .insert(
                id,
                CapabilityDefinition {
                    title: capability.title.clone(),
                    description: capability.description.clone(),
                    grants: capability.grants.clone(),
                    administrative: capability.administrative,
                    allows,
                    hooks: managed,
                    public: capability.public,
                },
            )
            .is_some()
        {
            return Err(miette!("duplicate capability '{}'", capability.name));
        }
    }
    let mut groups = BTreeMap::new();
    for group in &raw.capability_groups {
        // A group and a capability would share one canonical identity.
        if group.name == "public" {
            return Err(miette!(
                "group name 'public' is reserved for the public capability"
            ));
        }
        if !canonical_unit
            && (group.title.is_empty() || group.description.is_empty() || group.grants.is_empty())
        {
            return Err(miette!(
                "group '{}' requires title, description, and grants",
                group.name
            ));
        }
        let mut members = BTreeSet::new();
        for member in &group.members {
            let id = capability_id(&identity, member);
            if member == "public" || !capabilities.contains_key(&id) {
                return Err(miette!(
                    "group '{}' names '{member}', which is not a capability of this API",
                    group.name
                ));
            }
            if !members.insert(id) {
                return Err(miette!("group '{}' names '{member}' twice", group.name));
            }
        }
        if members.is_empty() {
            return Err(miette!("group '{}' has no capabilities", group.name));
        }
        let definition = CapabilityGroupDefinition {
            title: group.title.clone(),
            description: group.description.clone(),
            grants: group.grants.clone(),
            members,
        };
        if groups
            .insert(capability_id(&identity, &group.name), definition)
            .is_some()
        {
            return Err(miette!("duplicate group '{}'", group.name));
        }
    }
    let subjects = derive_api_subjects(&identity, &actions)?;
    Ok(ApiDefinition {
        identity,
        name: raw.name.clone(),
        major: raw.major,
        version,
        docs: Documentation {
            title: raw.title.clone(),
            description: raw.description.clone(),
        },
        errors,
        actions,
        hooks,
        capabilities,
        groups,
        subjects,
    })
}

fn derive_api_subjects(
    api_id: &ApiId,
    actions: &BTreeMap<ActionId, ActionDefinition>,
) -> miette::Result<trellis_protocol::DerivedApiSubjects> {
    let api_id = api_id.as_str();
    let mut result = trellis_protocol::DerivedApiSubjects {
        rpc: BTreeMap::new(),
        operations: BTreeMap::new(),
        events: BTreeMap::new(),
        lives: BTreeMap::new(),
    };
    for (id, action) in actions {
        let protocol = |value: Result<String, trellis_protocol::ProtocolError>| {
            value.map_err(|error| miette!(error.to_string()))
        };
        match action {
            ActionDefinition::Rpc { .. } => {
                result.rpc.insert(
                    id.name.clone(),
                    protocol(trellis_protocol::derive_rpc_subject(api_id, &id.name))?,
                );
            }
            ActionDefinition::Operation { .. } => {
                result.operations.insert(
                    id.name.clone(),
                    protocol(trellis_protocol::derive_operation_subject(api_id, &id.name))?,
                );
            }
            ActionDefinition::Broadcast { .. } => {
                // Broadcast reuses the Event publish/subscribe grant namespace.
                let base = protocol(trellis_protocol::derive_broadcast_subject(api_id, &id.name))?;
                result.events.insert(
                    id.name.clone(),
                    trellis_protocol::DerivedEventSubjects {
                        template: base.clone(),
                        wildcard: format!("{base}.*"),
                        base,
                    },
                );
            }
            ActionDefinition::Event { parameters, .. } => {
                let base = protocol(trellis_protocol::derive_event_subject(api_id, &id.name))?;
                let mut template = base.clone();
                for path in parameters {
                    template.push_str(".{/");
                    template.push_str(&path.join("/"));
                    template.push('}');
                }
                result.events.insert(
                    id.name.clone(),
                    trellis_protocol::DerivedEventSubjects {
                        base,
                        template,
                        wildcard: protocol(trellis_protocol::derive_event_wildcard_subject(
                            api_id,
                            &id.name,
                            parameters.len(),
                        ))?,
                    },
                );
            }
            ActionDefinition::Live { .. } => {
                result.lives.insert(
                    id.name.clone(),
                    protocol(trellis_protocol::derive_live_subject(api_id, &id.name))?,
                );
            }
        }
    }
    Ok(result)
}

fn resolve_action(
    raw: &ast::Action,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
    errors: &BTreeMap<String, Option<TypeRef>>,
) -> miette::Result<ActionDefinition> {
    let allowed: &[&str] = match raw.kind.as_str() {
        "rpc" => &["input", "output", "errors", "download", "pagination"],
        "operation" => &[
            "input", "output", "progress", "update", "errors", "signals", "upload", "stream",
        ],
        "broadcast" => &["payload"],
        "event" => &["payload", "params"],
        "live" => &["input", "event", "delivery"],
        _ => &[],
    };
    if let Some(member) = raw
        .members
        .keys()
        .find(|member| !allowed.contains(&member.as_str()))
    {
        return Err(miette!("{} action does not support '{member}'", raw.kind));
    }
    let type_member = |name: &str| -> miette::Result<TypeRef> {
        match raw.members.get(name) {
            Some(MemberValue::Name(value)) => resolve_type_ref(value, source, scope),
            _ => Err(miette!("{} '{}' requires '{name}'", raw.kind, raw.name)),
        }
    };
    let optional_type = |name: &str| -> miette::Result<Option<TypeRef>> {
        match raw.members.get(name) {
            Some(MemberValue::Name(value)) => Ok(Some(resolve_type_ref(value, source, scope)?)),
            None => Ok(None),
            _ => Err(miette!("invalid '{name}' member")),
        }
    };
    let domain_errors = match raw.members.get("errors") {
        Some(MemberValue::Names(values)) => {
            let resolved = values
                .iter()
                .map(|value| {
                    if errors.contains_key(value) {
                        Ok(value.clone())
                    } else {
                        Err(miette!("unknown error '{value}'"))
                    }
                })
                .collect::<miette::Result<BTreeSet<_>>>()?;
            if resolved.len() != values.len() {
                return Err(miette!("action error lists must not contain duplicates"));
            }
            resolved
        }
        None => BTreeSet::new(),
        _ => return Err(miette!("invalid errors member")),
    };
    Ok(match raw.kind.as_str() {
        "rpc" => ActionDefinition::Rpc {
            input: type_member("input")?,
            output: type_member("output")?,
            errors: domain_errors,
            download: raw.members.contains_key("download"),
            pagination: match raw.members.get("pagination") {
                None => None,
                Some(MemberValue::Name(value)) if value == "cursor" => Some(Pagination::Cursor),
                _ => return Err(miette!("pagination must be 'cursor'")),
            },
        },
        "operation" => {
            let stream = raw.members.contains_key("stream");
            if stream && raw.members.contains_key("upload") {
                return Err(miette!(
                    "operation declares both 'upload' and 'stream'; 'stream' already \
                    accepts caller bytes"
                ));
            }
            let signals = match raw.members.get("signals") {
                Some(MemberValue::Signals(values)) => values
                    .iter()
                    .map(|(name, ty)| Ok((name.clone(), resolve_type_ref(ty, source, scope)?)))
                    .collect::<miette::Result<_>>()?,
                None => BTreeMap::new(),
                _ => return Err(miette!("invalid signals member")),
            };
            ActionDefinition::Operation {
                input: type_member("input")?,
                output: type_member("output")?,
                progress: optional_type("progress")?,
                update: optional_type("update")?,
                errors: domain_errors,
                signals,
                upload: stream || raw.members.contains_key("upload"),
                stream,
            }
        }
        "broadcast" => ActionDefinition::Broadcast {
            payload: type_member("payload")?,
        },
        "event" => {
            let payload = type_member("payload")?;
            let parameters = match raw.members.get("params") {
                Some(MemberValue::Paths(value)) => value.clone(),
                None => Vec::new(),
                _ => return Err(miette!("invalid event params")),
            };
            if parameters.iter().collect::<BTreeSet<_>>().len() != parameters.len() {
                return Err(miette!("event parameter paths must be distinct"));
            }
            for path in &parameters {
                validate_scalar_path(&payload, path, scope.dependencies, root)?;
            }
            ActionDefinition::Event {
                payload,
                parameters,
            }
        }
        "live" => ActionDefinition::Live {
            input: type_member("input")?,
            event: type_member("event")?,
            delivery: match raw.members.get("delivery") {
                None => crate::LiveDelivery::Ordered,
                Some(MemberValue::Name(mode)) => match mode.as_str() {
                    "ordered" => crate::LiveDelivery::Ordered,
                    "latest" => crate::LiveDelivery::Latest,
                    "best_effort" => crate::LiveDelivery::BestEffort,
                    _ => return Err(miette!("unknown Live delivery mode '{mode}'")),
                },
                _ => return Err(miette!("invalid Live delivery mode")),
            },
        },
        _ => unreachable!(),
    })
}

fn action_kind(value: &str) -> miette::Result<ActionKind> {
    Ok(match value {
        "rpc" => ActionKind::Rpc,
        "operation" => ActionKind::Operation,
        "broadcast" => ActionKind::Broadcast,
        "event" => ActionKind::Event,
        "live" => ActionKind::Live,
        _ => return Err(miette!("unknown action kind '{value}'")),
    })
}

fn validate_pagination(
    action: &ActionDefinition,
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<()> {
    let ActionDefinition::Rpc {
        input,
        output,
        pagination: Some(Pagination::Cursor),
        ..
    } = action
    else {
        return Ok(());
    };
    let TypeDefinition::Model(fields) = terminal_definition(input, root, dependencies)? else {
        return Err(miette!("cursor-paginated RPC input must be a model"));
    };
    let page = fields.get("page").ok_or_else(|| {
        miette!("cursor-paginated RPC input requires optional 'page: CursorQuery'")
    })?;
    if !page.optional || !matches!(page.ty, TypeExpression::CursorQuery) {
        return Err(miette!(
            "cursor-paginated RPC input requires optional 'page: CursorQuery'"
        ));
    }
    let TypeDefinition::Alias(TypeExpression::CursorPage(_)) =
        terminal_definition(output, root, dependencies)?
    else {
        return Err(miette!(
            "cursor-paginated RPC output must resolve to CursorPage<T>"
        ));
    };
    Ok(())
}

fn referenced_definition<'a>(
    reference: &TypeRef,
    root: &'a SemanticPackage,
    dependencies: &'a BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<&'a TypeDefinition> {
    package_for(root, dependencies, &reference.package)?
        .types
        .get(&reference.id)
        .ok_or_else(|| miette!("unknown type reference '{reference:?}'"))
}

fn terminal_definition<'a>(
    reference: &TypeRef,
    root: &'a SemanticPackage,
    dependencies: &'a BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<&'a TypeDefinition> {
    let mut reference = reference;
    let mut visited = BTreeSet::new();
    loop {
        if !visited.insert(reference.clone()) {
            return Err(miette!("type alias cycle while resolving '{reference:?}'"));
        }
        let definition = referenced_definition(reference, root, dependencies)?;
        match definition {
            TypeDefinition::Alias(TypeExpression::Named(next)) => reference = next,
            _ => return Ok(definition),
        }
    }
}

fn terminal_reference(
    reference: &TypeRef,
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<TypeRef> {
    let mut reference = reference.clone();
    let mut visited = BTreeSet::new();
    loop {
        if !visited.insert(reference.clone()) {
            return Err(miette!("type alias cycle while resolving '{reference:?}'"));
        }
        match referenced_definition(&reference, root, dependencies)? {
            TypeDefinition::Alias(TypeExpression::Named(next)) => reference = next.clone(),
            _ => return Ok(reference),
        }
    }
}
fn raw_action_kind(value: ActionKind) -> &'static str {
    match value {
        ActionKind::Rpc => "rpc",
        ActionKind::Operation => "operation",
        ActionKind::Broadcast => "broadcast",
        ActionKind::Event => "event",
        ActionKind::Live => "live",
    }
}

fn resolve_selection(
    raw: &ast::Selection,
    actions: &BTreeMap<ActionId, ActionDefinition>,
) -> miette::Result<ActionSelection> {
    let action = ActionId {
        kind: action_kind(&raw.kind)?,
        name: raw.name.clone(),
    };
    if !actions.contains_key(&action) {
        return Err(miette!(
            "selected action '{} {}' does not exist",
            raw.kind,
            raw.name
        ));
    }
    let direction = match (raw.direction.as_str(), action.kind) {
        ("call", ActionKind::Rpc) => InteractionDirection::Call,
        ("invoke", ActionKind::Operation) => InteractionDirection::Invoke,
        ("publish", ActionKind::Event | ActionKind::Broadcast) => InteractionDirection::Publish,
        ("subscribe", ActionKind::Event | ActionKind::Broadcast | ActionKind::Live) => {
            InteractionDirection::Subscribe
        }
        _ => {
            return Err(miette!(
                "invalid direction '{}' for {}",
                raw.direction,
                raw.kind
            ))
        }
    };
    Ok(ActionSelection { action, direction })
}

fn resolve_api_ref(
    name: &str,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<(ApiId, ApiDefinition)> {
    let (package, name) = resolve_name(name, source, scope)?;
    let apis = if package == *scope.package {
        &root.apis
    } else {
        &scope.dependencies[&package].apis
    };
    apis.iter()
        .find(|(_, api)| api.name == name)
        .map(|(id, api)| (id.clone(), api.clone()))
        .ok_or_else(|| miette!("unknown API '{name}'"))
}

enum AuthoringDefinition {
    Participant(ParticipantDefinition),
    App(AppRequestDefinition),
}

fn resolve_authoring(
    raw: &ast::Participant,
    parent: Option<&str>,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<(AuthoringDefinition, Option<AppRequestDefinition>)> {
    let kind = match raw.kind.as_str() {
        "service" => Some(ParticipantKind::Service),
        "device" => Some(ParticipantKind::Device),
        "app" | "agent" => None,
        _ => return Err(miette!("unknown participant kind '{}'", raw.kind)),
    };
    let lexical = parent.map_or_else(
        || raw.name.clone(),
        |parent| format!("{parent}.{}", raw.name),
    );
    if kind.is_none() && !raw.implements.is_empty() {
        return Err(miette!(
            "only service and device participants may implement APIs"
        ));
    }
    let mut implements = BTreeSet::new();
    for name in &raw.implements {
        let (api, _) = resolve_api_ref(name, source, scope, root)?;
        if !implements.insert(api) {
            return Err(miette!("participant implements an API more than once"));
        }
    }
    let mut uses = BTreeMap::<ApiId, InteractionSelection>::new();
    let mut used_apis = BTreeMap::new();
    for use_ in &raw.uses {
        let (api_id, api) = resolve_api_ref(&use_.api, source, scope, root)?;
        used_apis.insert(api_id.clone(), api.clone());
        let selected = uses
            .entry(api_id.clone())
            .or_insert_with(|| InteractionSelection {
                api: api_id,
                actions: BTreeSet::new(),
                required_capabilities: BTreeSet::new(),
                optional_capabilities: BTreeSet::new(),
            });
        for (kind, name) in &use_.required_capabilities {
            selected
                .required_capabilities
                .insert(named_capability(&api, *kind, name)?);
        }
        for (kind, name) in &use_.optional_capabilities {
            selected
                .optional_capabilities
                .insert(named_capability(&api, *kind, name)?);
        }
    }
    let mut config = BTreeMap::new();
    for field in &raw.config {
        let definition = resolve_config_field(field, kind, source, scope, root)?;
        if config.insert(field.name.clone(), definition).is_some() {
            return Err(miette!("duplicate config field '{}'", field.name));
        }
    }
    if kind.is_none() && !raw.config.is_empty() {
        // An app reads its settings through Auth, so it asks for that itself.
        let trellis = PackageId::new("trellis");
        let auth_id = ApiId::new("trellis.auth@v1");
        let apis = if scope.package == &trellis {
            &root.apis
        } else {
            &scope
                .dependencies
                .get(&trellis)
                .ok_or_else(|| {
                    miette!(
                        "application '{}' declares config, which requires a direct dependency \
                        on the trellis package; add trellis to trellis.toml and update trellis.lock",
                        raw.name
                    )
                })?
                .apis
        };
        let auth = apis
            .get(&auth_id)
            .ok_or_else(|| miette!("the selected trellis package has no trellis.auth@v1"))?;
        used_apis.insert(auth_id.clone(), auth.clone());
        uses.entry(auth_id.clone())
            .or_insert_with(|| InteractionSelection {
                api: auth_id,
                actions: BTreeSet::new(),
                required_capabilities: BTreeSet::new(),
                optional_capabilities: BTreeSet::new(),
            })
            .required_capabilities
            .insert(named_capability(
                auth,
                ast::SelectionKind::Capability,
                "config.readApp",
            )?);
    }
    for (api_id, selected) in &mut uses {
        let api = &used_apis[api_id];
        selected
            .optional_capabilities
            .retain(|id| !selected.required_capabilities.contains(id));
        for capability_id in selected
            .required_capabilities
            .iter()
            .chain(&selected.optional_capabilities)
        {
            let Some(allows) = api.selection_allows(capability_id) else {
                return Err(miette!("unknown capability '{capability_id}'"));
            };
            selected.actions.extend(allows.into_iter().cloned());
        }
    }
    let mut resources = BTreeMap::new();
    for resource in &raw.resources {
        if kind.is_none() && resource.kind != "state" {
            return Err(miette!(
                "application '{}' cannot own '{}' resources; app State declarations \
                describe local codecs only",
                raw.name,
                resource.kind
            ));
        }
        let definition = if resource.kind == "webhook" {
            resolve_webhook(resource, kind, &config, scope, root)?
        } else {
            resolve_resource(resource, kind, source, scope, root)?
        };
        let needed = match definition {
            ResourceDefinition::Consumer { .. } => Some(("consumer", "trellis.events@v1")),
            ResourceDefinition::Webhook { .. } => Some(("webhook", "trellis.webhooks@v1")),
            _ => None,
        };
        if let Some((what, api)) = needed {
            let trellis = PackageId::new("trellis");
            if scope.package != &trellis && !root.dependencies.contains_key(&trellis) {
                return Err(miette!(
                    "{what} '{}' requires a direct dependency on the trellis package \
                    containing {api}; add trellis to trellis.toml and update \
                    trellis.lock",
                    resource.name
                ));
            }
            let apis = if scope.package == &trellis {
                &root.apis
            } else {
                &scope.dependencies[&trellis].apis
            };
            if !apis.contains_key(&ApiId::new(api)) {
                return Err(miette!(
                    "{what} '{}' requires {api} in the selected trellis package",
                    resource.name
                ));
            }
        }
        if resources
            .insert(ResourceName::new(&resource.name), definition)
            .is_some()
        {
            return Err(miette!("duplicate resource '{}'", resource.name));
        }
    }
    let mut companion_request = None;
    let companion = if let Some(child) = &raw.companion {
        if kind != Some(ParticipantKind::Device) {
            return Err(miette!("only a device may contain a companion"));
        }
        let (child_definition, _) = resolve_authoring(child, Some(&lexical), source, scope, root)?;
        let AuthoringDefinition::App(request) = child_definition else {
            return Err(miette!("device companions must be application requests"));
        };
        let reference = CompanionDefinition {
            request: request.identity.clone(),
            optional: child.optional,
        };
        companion_request = Some(request);
        Some(reference)
    } else {
        None
    };
    let definition = if let Some(kind) = kind {
        AuthoringDefinition::Participant(ParticipantDefinition {
            identity: ParticipantId::new(format!("{}.{}", scope.package, lexical)),
            name: raw.name.clone(),
            kind,
            implements,
            uses,
            resources,
            config,
            companion,
        })
    } else {
        AuthoringDefinition::App(AppRequestDefinition {
            identity: AppRequestId::new(format!("{}.{}", scope.package, lexical)),
            name: raw.name.clone(),
            kind: if raw.kind == "app" {
                AppKind::Browser
            } else {
                AppKind::Native
            },
            uses,
            states: resources,
            config,
        })
    };
    Ok((definition, companion_request))
}

fn resolve_config_field(
    raw: &ast::ConfigField,
    participant: Option<ParticipantKind>,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<ConfigFieldDefinition> {
    let name = &raw.name;
    let mut characters = name.chars();
    if !characters.next().is_some_and(|c| c.is_ascii_lowercase())
        || !characters.all(|c| c.is_ascii_alphanumeric())
    {
        return Err(miette!(
            "config field '{name}' must be lowerCamelCase, such as databaseUrl"
        ));
    }
    let docs = Documentation {
        title: raw.title.clone().unwrap_or_default(),
        description: raw.description.clone().unwrap_or_default(),
    };
    if docs.title.is_empty() || docs.description.is_empty() {
        return Err(miette!(
            "config field '{name}' requires nonempty title and description"
        ));
    }
    let ty = raw
        .ty
        .as_ref()
        .ok_or_else(|| miette!("config field '{name}' requires a type"))
        .and_then(|ty| resolve_type(ty, source, scope))?;
    if raw.secret && participant != Some(ParticipantKind::Service) {
        // An app or device runs where its user can read anything it holds.
        return Err(miette!(
            "config field '{name}' is secret, but only services can keep a secret"
        ));
    }
    // A field that may be null is optional: with no default, it reads null
    // until an administrator sets it, so nothing waits for it. Its type may
    // say so directly or through aliases, here or in a dependency.
    let mut resolved = &ty;
    let nullable = loop {
        match resolved {
            TypeExpression::Nullable(_) => break true,
            TypeExpression::Named(reference) => {
                let package = package_for(root, scope.dependencies, &reference.package)?;
                match package.types.get(&reference.id) {
                    Some(TypeDefinition::Alias(value)) => resolved = value,
                    _ => break false,
                }
            }
            _ => break false,
        }
    };
    let default = match &raw.default {
        None if nullable => Some(serde_json::Value::Null),
        default => default.clone(),
    };
    if participant.is_none() && default.is_none() {
        // An app cannot wait for an administrator the way a service does.
        return Err(miette!(
            "app config field '{name}' needs a default; an app cannot wait for an administrator"
        ));
    }
    if raw.secret && default.as_ref().is_some_and(|value| !value.is_null()) {
        return Err(miette!(
            help = "Make the type nullable, such as `string | null`, for an optional secret.",
            "secret config field '{name}' cannot have a default; it would be in the source"
        ));
    }
    Ok(ConfigFieldDefinition {
        docs,
        ty,
        default,
        secret: raw.secret,
        restart: raw.restart,
    })
}

fn resolve_resource(
    raw: &ast::Resource,
    participant: Option<ParticipantKind>,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<ResourceDefinition> {
    let docs = Documentation {
        title: text(raw, "title")?.to_owned(),
        description: text(raw, "description")?.to_owned(),
    };
    if docs.title.is_empty() || docs.description.is_empty() {
        return Err(miette!(
            "resource '{}' requires nonempty title and description",
            raw.name
        ));
    }
    let type_ref = |member: &str| -> miette::Result<TypeRef> {
        resolve_type_ref(name(raw, member)?, source, scope)
    };
    let optional_type = |member: &str| -> miette::Result<Option<TypeRef>> {
        raw.members
            .get(member)
            .map(|_| type_ref(member))
            .transpose()
    };
    let version = integer_or(raw, "version", 1)?;
    let version =
        u32::try_from(version).map_err(|_| miette!("representation version exceeds u32"))?;
    if version == 0 {
        return Err(miette!("representation version must be positive"));
    }
    let accepts = accepts(raw, source, scope, version)?;
    Ok(match raw.kind.as_str() {
        "state" if !matches!(participant, Some(ParticipantKind::Service)) => {
            ResourceDefinition::State {
                optional: {
                    reject_except(
                        raw,
                        &["title", "description", "schema", "version", "accepts"],
                    )?;
                    raw.optional
                },
                docs,
                schema: type_ref("schema")?,
                version,
                accepts,
            }
        }
        "state" => return Err(miette!("State resources are illegal for services")),
        "kv" => ResourceDefinition::Kv {
            optional: {
                reject_except(
                    raw,
                    &[
                        "title",
                        "description",
                        "schema",
                        "version",
                        "accepts",
                        "history",
                        "ttl",
                        "desired_max_value",
                    ],
                )?;
                raw.optional
            },
            docs,
            schema: type_ref("schema")?,
            version,
            accepts,
            history: {
                let history = integer_or(raw, "history", 1)?;
                if history == 0 {
                    return Err(miette!("KV history must be positive"));
                }
                history
            },
            ttl_ms: duration_or(raw, "ttl", 0)?,
            desired_max_value: capacity(raw, "desired_max_value")?,
        },
        "store" => {
            reject_except(
                raw,
                &[
                    "title",
                    "description",
                    "ttl",
                    "desired_max_object",
                    "desired_max_total",
                ],
            )?;
            ResourceDefinition::Store {
                optional: raw.optional,
                docs,
                ttl_ms: duration_or(raw, "ttl", 0)?,
                desired_max_object: capacity(raw, "desired_max_object")?,
                desired_max_total: capacity(raw, "desired_max_total")?,
            }
        }
        "job" => {
            reject_except(
                raw,
                &[
                    "title",
                    "description",
                    "payload",
                    "result",
                    "update",
                    "deadline",
                    "retry",
                    "key_concurrency",
                    "schedule",
                ],
            )?;
            let schedule = match raw.members.get("schedule") {
                Some(ResourceValue::Schedule(sched)) => {
                    let cadence = match (&sched.cron, sched.every_ms) {
                        (Some(expression), None) => {
                            trellis_runtime_support::schedule::CronSchedule::parse(expression)
                                .map_err(|error| miette!("invalid job schedule cron: {error}"))?;
                            let timezone =
                                sched.timezone.clone().unwrap_or_else(|| "UTC".to_owned());
                            trellis_runtime_support::schedule::parse_timezone(&timezone).map_err(
                                |error| miette!("invalid job schedule timezone: {error}"),
                            )?;
                            JobScheduleCadence::Cron {
                                expression: expression.clone(),
                                timezone,
                            }
                        }
                        (None, Some(interval_ms)) => {
                            if sched.timezone.is_some() {
                                return Err(miette!(
                                    "job schedule with 'every' cannot declare 'timezone' (fixed intervals are UTC-independent)"
                                ));
                            }
                            trellis_runtime_support::schedule::validate_interval_ms(interval_ms)
                                .map_err(|error| {
                                    miette!("invalid job schedule interval: {error}")
                                })?;
                            JobScheduleCadence::Every { interval_ms }
                        }
                        (Some(_), Some(_)) => {
                            return Err(miette!(
                                "job schedule cannot declare both 'cron' and 'every'"
                            ));
                        }
                        (None, None) => {
                            return Err(miette!(
                                "job schedule must declare either 'cron' or 'every'"
                            ));
                        }
                    };
                    let overlap = match sched.overlap.as_deref() {
                        None | Some("skip") => JobScheduleOverlap::Skip,
                        Some("queue") => JobScheduleOverlap::Queue,
                        Some(other) => {
                            return Err(miette!("unknown job schedule overlap policy '{other}'"));
                        }
                    };
                    let misfire = match sched.misfire.as_deref() {
                        None | Some("skip") => JobScheduleMisfire::Skip,
                        Some("coalesce") => JobScheduleMisfire::Coalesce,
                        Some(other) => {
                            return Err(miette!("unknown job schedule misfire policy '{other}'"));
                        }
                    };
                    Some(Box::new(JobSchedule {
                        cadence,
                        overlap,
                        misfire,
                        payload: sched.payload.clone(),
                    }))
                }
                None => None,
                _ => return Err(miette!("invalid schedule")),
            };
            let payload = optional_type("payload")?;
            if payload.is_none() && schedule.is_none() {
                return Err(miette!(
                    "job '{}' requires a 'payload' type unless it declares a 'schedule'",
                    raw.name
                ));
            }
            if payload.is_none() && schedule.as_ref().and_then(|s| s.payload.as_ref()).is_some() {
                return Err(miette!(
                    "job '{}' schedule declares a 'payload' literal without declaring a job 'payload' type",
                    raw.name
                ));
            }
            let key_concurrency = match raw.members.get("key_concurrency") {
                Some(ResourceValue::KeyConcurrency { path, policy }) => {
                    let payload_ref = payload.as_ref().ok_or_else(|| {
                        miette!(
                            "job '{}' cannot declare 'key_concurrency' without a 'payload' type",
                            raw.name
                        )
                    })?;
                    validate_scalar_path(payload_ref, path, scope.dependencies, root)?;
                    Some(KeyConcurrency {
                        path: path.clone(),
                        policy: match policy.as_str() {
                            "queue" => KeyConcurrencyPolicy::Queue,
                            "reject" => KeyConcurrencyPolicy::Reject,
                            "supersede" => KeyConcurrencyPolicy::Supersede,
                            _ => return Err(miette!("unknown key concurrency policy '{policy}'")),
                        },
                    })
                }
                None => None,
                _ => return Err(miette!("invalid key_concurrency")),
            };
            if schedule.is_some() && key_concurrency.is_some() {
                return Err(miette!(
                    "job '{}' cannot declare both 'schedule' and 'key_concurrency'; scheduled jobs use 'schedule.overlap' to control overlap",
                    raw.name
                ));
            }
            ResourceDefinition::Job {
                optional: raw.optional,
                docs,
                payload,
                result: optional_type("result")?,
                update: optional_type("update")?,
                deadline_ms: match raw.members.get("deadline") {
                    Some(ResourceValue::Duration(value)) if *value > 0 => Some(*value),
                    Some(ResourceValue::Duration(_)) => {
                        return Err(miette!("job deadline must be positive"));
                    }
                    None => None,
                    _ => return Err(miette!("invalid deadline")),
                },
                retry: retry(raw)?,
                key_concurrency,
                schedule,
            }
        }
        "consumer" => {
            reject_except(
                raw,
                &[
                    "title",
                    "description",
                    "events",
                    "concurrency",
                    "replay",
                    "retry",
                ],
            )?;
            let events: BTreeSet<(ApiId, String)> = names(raw, "events")?
                .iter()
                .map(|event| resolve_event(event, source, scope, root))
                .collect::<miette::Result<_>>()?;
            if events.is_empty() {
                return Err(miette!("Consumer requires one or more exact events"));
            }
            if events.len() != names(raw, "events")?.len() {
                return Err(miette!("Consumer event selections must be distinct"));
            }
            let concurrency = u32::try_from(integer_or(raw, "concurrency", 1)?)
                .map_err(|_| miette!("consumer concurrency exceeds u32"))?;
            if concurrency == 0 {
                return Err(miette!("consumer concurrency must be positive"));
            }
            let replay = match raw.members.get("replay") {
                None => Replay::New,
                Some(ResourceValue::Name(value)) if value == "new" => Replay::New,
                Some(ResourceValue::Name(value)) if value == "all" => Replay::All,
                _ => return Err(miette!("consumer replay must be new or all")),
            };
            ResourceDefinition::Consumer {
                optional: raw.optional,
                docs,
                events,
                concurrency,
                replay,
                retry: retry(raw)?,
            }
        }
        _ => return Err(miette!("unknown resource kind '{}'", raw.kind)),
    })
}

/// Compile one `webhook` declaration, checking the rules the IDL states for
/// endpoints against the service's own settings.
fn resolve_webhook(
    raw: &ast::Resource,
    participant: Option<ParticipantKind>,
    config: &BTreeMap<String, ConfigFieldDefinition>,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<ResourceDefinition> {
    use ast::VerifierValue;
    type Members = BTreeMap<String, VerifierValue>;
    let endpoint = &raw.name;
    let fail = |message: String| miette!("webhook '{endpoint}': {message}");
    if participant != Some(ParticipantKind::Service) {
        return Err(fail("only services can declare webhooks".into()));
    }
    if raw.optional {
        return Err(fail("a webhook cannot be optional".into()));
    }
    reject_except(
        raw,
        &[
            "title",
            "description",
            "mode",
            "methods",
            "decide",
            "status",
            "content_encoding",
            "dedupe",
            "concurrency",
            "retry",
            "max_body",
            "dedupe_window",
            "rotation_overlap",
        ],
    )?;
    let docs = Documentation {
        title: text(raw, "title")?.to_owned(),
        description: text(raw, "description")?.to_owned(),
    };
    if docs.title.is_empty() || docs.description.is_empty() {
        return Err(fail("requires nonempty title and description".into()));
    }
    let mode = match raw.members.get("mode") {
        None => WebhookMode::Async,
        Some(ResourceValue::Name(value)) if value == "async" => WebhookMode::Async,
        Some(ResourceValue::Name(value)) if value == "sync" => WebhookMode::Sync,
        _ => return Err(fail("mode must be async or sync".into())),
    };
    let methods = match raw.members.get("methods") {
        None => vec!["POST".to_owned()],
        Some(ResourceValue::Names(values)) => {
            let unique = values.iter().cloned().collect::<BTreeSet<_>>();
            if values.is_empty() || unique.len() != values.len() {
                return Err(fail("methods must be distinct and nonempty".into()));
            }
            if let Some(bad) = unique
                .iter()
                .find(|value| !["GET", "POST", "PUT", "PATCH", "DELETE"].contains(&value.as_str()))
            {
                return Err(fail(format!(
                    "method '{bad}' must be one of GET, POST, PUT, PATCH, or DELETE"
                )));
            }
            unique.into_iter().collect()
        }
        _ => return Err(fail("invalid methods".into())),
    };
    let decide = match raw.members.get("decide") {
        None => None,
        Some(ResourceValue::Decide { deadline_ms }) => {
            let ceiling = match mode {
                WebhookMode::Sync => 10_000,
                WebhookMode::Async => 60_000,
            };
            if deadline_ms.is_some_and(|value| value == 0 || value > ceiling) {
                return Err(fail(format!(
                    "a decide deadline must be positive and at most {} s in this mode",
                    ceiling / 1000
                )));
            }
            Some(WebhookDecide {
                deadline_ms: *deadline_ms,
            })
        }
        _ => return Err(fail("invalid decide".into())),
    };
    let status = match raw.members.get("status") {
        None => 200,
        Some(ResourceValue::Integer(value)) if (200..300).contains(value) => *value as u16,
        _ => return Err(fail("status must be a 2xx status".into())),
    };
    let content_encodings = match raw.members.get("content_encoding") {
        None => Vec::new(),
        Some(ResourceValue::Names(values)) => {
            let unique = values.iter().cloned().collect::<BTreeSet<_>>();
            if unique.len() != values.len()
                || unique
                    .iter()
                    .any(|value| !["gzip", "deflate"].contains(&value.as_str()))
            {
                return Err(fail(
                    "content_encoding lists distinct encodings from gzip and deflate".into(),
                ));
            }
            unique.into_iter().collect()
        }
        _ => return Err(fail("invalid content_encoding".into())),
    };
    let dedupe = match raw.members.get("dedupe") {
        None => None,
        Some(ResourceValue::Text(value)) => {
            let parts = crate::webhook::parse_template(value)
                .map_err(|error| fail(format!("dedupe template: {error}")))?;
            if parts.iter().any(|part| {
                matches!(
                    part,
                    TemplatePart::Body | TemplatePart::FormSorted | TemplatePart::Timestamp
                )
            }) {
                return Err(fail(
                    "a dedupe template may use {header:Name}, {json:/pointer}, {form:name}, \
                    {method}, {url}, {path}, and {query}"
                        .into(),
                ));
            }
            if parts
                .iter()
                .all(|part| matches!(part, TemplatePart::Literal(_)))
            {
                return Err(fail(
                    "a dedupe template must name where the delivery ID is".into(),
                ));
            }
            Some(value.clone())
        }
        _ => return Err(fail("invalid dedupe".into())),
    };
    let concurrency = u32::try_from(integer_or(raw, "concurrency", 1)?)
        .map_err(|_| fail("concurrency exceeds u32".into()))?;
    if concurrency == 0 {
        return Err(fail("concurrency must be positive".into()));
    }
    let positive = |name: &str| -> miette::Result<Option<u64>> {
        match raw.members.get(name) {
            None => Ok(None),
            Some(ResourceValue::Capacity(value) | ResourceValue::Duration(value)) if *value > 0 => {
                Ok(Some(*value))
            }
            _ => Err(fail(format!("{name} must be positive"))),
        }
    };
    let max_body = positive("max_body")?;
    let dedupe_window_ms = positive("dedupe_window")?;
    let rotation_overlap_ms = positive("rotation_overlap")?;
    if dedupe_window_ms.is_some() && dedupe.is_none() {
        return Err(fail("dedupe_window needs a dedupe template".into()));
    }

    // Settings named by verifiers resolve through aliases, here or in a dependency.
    let resolve = |ty: &TypeExpression| -> miette::Result<(bool, TypeExpression)> {
        let mut nullable = false;
        let mut ty = ty.clone();
        loop {
            match ty {
                TypeExpression::Nullable(inner) => {
                    nullable = true;
                    ty = *inner;
                }
                TypeExpression::Named(ref reference) => {
                    let package = package_for(root, scope.dependencies, &reference.package)?;
                    match package.types.get(&reference.id) {
                        Some(TypeDefinition::Alias(value)) => ty = value.clone(),
                        _ => return Ok((nullable, ty.clone())),
                    }
                }
                _ => return Ok((nullable, ty.clone())),
            }
        }
    };
    let is_string =
        |ty: &TypeExpression| matches!(ty, TypeExpression::Primitive(Primitive::String, _));
    let setting =
        |member: &str, value: Option<&VerifierValue>, secret: bool| -> miette::Result<String> {
            let Some(VerifierValue::Config(name)) = value else {
                return Err(fail(format!(
                    "{member} must name a setting, as `{member} config <name>;`"
                )));
            };
            let Some(field) = config.get(name) else {
                return Err(fail(format!(
                    "{member} names '{name}', which is not a setting of this service"
                )));
            };
            if secret && !field.secret {
                return Err(fail(format!(
                    "{member} names '{name}', which must be a secret setting"
                )));
            }
            if !is_string(&resolve(&field.ty)?.1) {
                return Err(fail(format!(
                    "{member} names '{name}', which must hold a string"
                )));
            }
            Ok(name.clone())
        };
    let text_member = |members: &Members, name: &str| -> miette::Result<Option<String>> {
        match members.get(name) {
            None => Ok(None),
            Some(VerifierValue::Text(value)) if !value.is_empty() => Ok(Some(value.clone())),
            _ => Err(fail(format!("{name} must be a nonempty quoted string"))),
        }
    };
    let word = |members: &Members,
                name: &str,
                default: Option<&str>,
                allowed: &[&str]|
     -> miette::Result<String> {
        match members.get(name) {
            None => default
                .map(str::to_owned)
                .ok_or_else(|| fail(format!("{name} is required"))),
            Some(VerifierValue::Name(value)) if allowed.contains(&value.as_str()) => {
                Ok(value.clone())
            }
            _ => Err(fail(format!(
                "{name} must be one of {}",
                allowed.join(", ")
            ))),
        }
    };
    let only = |members: &Members, kind: &str, allowed: &[&str]| -> miette::Result<()> {
        match members
            .keys()
            .find(|name| !allowed.contains(&name.as_str()))
        {
            Some(name) => Err(fail(format!("{kind} does not support '{name}'"))),
            None => Ok(()),
        }
    };
    let header_item =
        |members: &Members, what: &str, extra: &[&str]| -> miette::Result<WebhookHeaderItem> {
            let mut allowed = vec!["header", "separator", "prefix"];
            allowed.extend_from_slice(extra);
            only(members, what, &allowed)?;
            let header = text_member(members, "header")?
                .ok_or_else(|| fail(format!("{what} needs a header")))?;
            Ok(WebhookHeaderItem {
                header: header.to_ascii_lowercase(),
                separator: text_member(members, "separator")?,
                prefix: text_member(members, "prefix")?,
            })
        };
    let mut verifiers = Vec::new();
    for verifier in &raw.verifiers {
        let members = &verifier.members;
        verifiers.push(match verifier.kind.as_str() {
            "none" => {
                only(members, "verify none", &[])?;
                WebhookVerifier::None
            }
            "hmac" => {
                only(
                    members,
                    "verify hmac",
                    &[
                        "key",
                        "key_prefix",
                        "key_encoding",
                        "algorithm",
                        "signed",
                        "signature",
                        "timestamp",
                    ],
                )?;
                let key = setting("key", members.get("key"), true)?;
                let signed = text_member(members, "signed")?
                    .ok_or_else(|| fail("verify hmac needs signed \"<template>\"".into()))?;
                let parts = crate::webhook::parse_template(&signed)
                    .map_err(|error| fail(format!("signed template: {error}")))?;
                // A signature covers bytes as sent, never a value parsed out of them.
                if parts
                    .iter()
                    .any(|part| matches!(part, TemplatePart::Json(_) | TemplatePart::Form(_)))
                {
                    return Err(fail(
                        "{json:...} and {form:...} are for dedupe templates; sign {body} or \
                        {form_sorted}"
                            .into(),
                    ));
                }
                let Some(VerifierValue::Block(signature)) = members.get("signature") else {
                    return Err(fail("verify hmac needs a signature { ... } block".into()));
                };
                let timestamp = match members.get("timestamp") {
                    None => None,
                    Some(VerifierValue::Block(timestamp)) => {
                        let location =
                            header_item(timestamp, "timestamp", &["format", "tolerance"])?;
                        let tolerance_ms = match timestamp.get("tolerance") {
                            Some(VerifierValue::Duration(value)) if *value > 0 => *value,
                            _ => return Err(fail("timestamp needs a positive tolerance".into())),
                        };
                        Some(WebhookTimestamp {
                            location,
                            format: word(
                                timestamp,
                                "format",
                                Some("unix_seconds"),
                                &["unix_seconds", "unix_millis", "rfc3339"],
                            )?,
                            tolerance_ms,
                        })
                    }
                    _ => return Err(fail("timestamp must be a block".into())),
                };
                if timestamp.is_none() && parts.contains(&TemplatePart::Timestamp) {
                    return Err(fail("{timestamp} in signed needs a timestamp block".into()));
                }
                WebhookVerifier::Hmac(Box::new(WebhookHmac {
                    key,
                    key_prefix: text_member(members, "key_prefix")?,
                    key_encoding: word(
                        members,
                        "key_encoding",
                        Some("text"),
                        &["text", "hex", "base64", "base64url"],
                    )?,
                    algorithm: word(members, "algorithm", None, &["sha1", "sha256", "sha512"])?,
                    signed,
                    signature: header_item(signature, "signature", &["encoding"])?,
                    signature_encoding: word(
                        signature,
                        "encoding",
                        Some("hex"),
                        &["hex", "base64", "base64url"],
                    )?,
                    timestamp,
                }))
            }
            "token" => {
                only(
                    members,
                    "verify token",
                    &["secret", "header", "query", "prefix"],
                )?;
                let header = text_member(members, "header")?;
                let query = text_member(members, "query")?;
                let prefix = text_member(members, "prefix")?;
                if header.is_some() == query.is_some() {
                    return Err(fail(
                        "verify token needs exactly one of header or query".into(),
                    ));
                }
                if prefix.is_some() && header.is_none() {
                    return Err(fail("a token prefix applies only to a header".into()));
                }
                WebhookVerifier::Token {
                    secret: setting("secret", members.get("secret"), true)?,
                    header: header.map(|value| value.to_ascii_lowercase()),
                    query,
                    prefix,
                }
            }
            "basic" => {
                only(members, "verify basic", &["username", "password"])?;
                WebhookVerifier::Basic {
                    username: setting("username", members.get("username"), false)?,
                    password: setting("password", members.get("password"), true)?,
                }
            }
            "address" => {
                only(members, "verify address", &["ranges"])?;
                let Some(VerifierValue::Config(name)) = members.get("ranges") else {
                    return Err(fail(
                        "ranges must name a setting, as `ranges config <name>;`".into(),
                    ));
                };
                let field = config.get(name).ok_or_else(|| {
                    fail(format!(
                        "ranges names '{name}', which is not a setting of this service"
                    ))
                })?;
                let plain = !field.secret
                    && match resolve(&field.ty)?.1 {
                        TypeExpression::List(item, _) => resolve(&item)
                            .is_ok_and(|(nullable, item)| !nullable && is_string(&item)),
                        _ => false,
                    };
                if !plain {
                    return Err(fail(format!(
                        "ranges names '{name}', which must be a plain list<string> setting"
                    )));
                }
                WebhookVerifier::Address {
                    ranges: name.clone(),
                }
            }
            other => {
                return Err(fail(format!(
                    "unknown verifier '{other}'; use hmac, token, basic, address, or none"
                )))
            }
        });
    }
    if verifiers.is_empty() && decide.is_none() {
        return Err(fail(
            "an endpoint needs a verify or a decide; one that checks nothing says \
            `verify none;`"
                .into(),
        ));
    }
    if verifiers.contains(&WebhookVerifier::None) && verifiers.len() > 1 {
        return Err(fail(
            "verify none cannot be combined with other verifiers".into(),
        ));
    }
    Ok(ResourceDefinition::Webhook {
        docs,
        endpoint: Box::new(WebhookDefinition {
            mode,
            methods,
            verifiers,
            decide,
            status,
            content_encodings,
            dedupe,
            concurrency,
            retry: retry(raw)?,
            max_body,
            dedupe_window_ms,
            rotation_overlap_ms,
        }),
    })
}

fn text<'a>(raw: &'a ast::Resource, name: &str) -> miette::Result<&'a str> {
    match raw.members.get(name) {
        Some(ResourceValue::Text(value)) => Ok(value),
        _ => Err(miette!("resource '{}' requires '{name}'", raw.name)),
    }
}
fn name<'a>(raw: &'a ast::Resource, name: &str) -> miette::Result<&'a str> {
    match raw.members.get(name) {
        Some(ResourceValue::Name(value)) => Ok(value),
        _ => Err(miette!("resource '{}' requires '{name}'", raw.name)),
    }
}
fn names<'a>(raw: &'a ast::Resource, name: &str) -> miette::Result<&'a [String]> {
    match raw.members.get(name) {
        Some(ResourceValue::Names(value)) => Ok(value),
        _ => Err(miette!("resource '{}' requires '{name}'", raw.name)),
    }
}
fn integer_or(raw: &ast::Resource, name: &str, default: u64) -> miette::Result<u64> {
    match raw.members.get(name) {
        Some(ResourceValue::Integer(value)) => Ok(*value),
        None => Ok(default),
        _ => Err(miette!("invalid integer member '{name}'")),
    }
}
fn duration_or(raw: &ast::Resource, name: &str, default: u64) -> miette::Result<u64> {
    match raw.members.get(name) {
        Some(ResourceValue::Duration(value)) => Ok(*value),
        None => Ok(default),
        _ => Err(miette!("invalid duration member '{name}'")),
    }
}
fn capacity(raw: &ast::Resource, name: &str) -> miette::Result<Option<u64>> {
    match raw.members.get(name) {
        Some(ResourceValue::Capacity(value)) => Ok(Some(*value)),
        None => Ok(None),
        _ => Err(miette!("invalid capacity member '{name}'")),
    }
}
fn retry(raw: &ast::Resource) -> miette::Result<Option<RetryPolicy>> {
    match raw.members.get("retry") {
        Some(ResourceValue::Retry {
            attempts,
            backoff_ms,
        }) if *attempts > 0
            && backoff_ms.len() == *attempts as usize - 1
            && backoff_ms.iter().all(|value| *value > 0) =>
        {
            if !backoff_ms.is_sorted() {
                return Err(miette!(
                    "retry backoff durations must be in non-decreasing order"
                ));
            }
            Ok(Some(RetryPolicy {
                attempts: *attempts,
                backoff_ms: backoff_ms.clone(),
            }))
        }
        Some(ResourceValue::Retry { .. }) => Err(miette!(
            "retry requires positive attempts and exactly attempts-1 positive backoffs"
        )),
        None => Ok(None),
        _ => Err(miette!("invalid retry")),
    }
}
fn reject_except(raw: &ast::Resource, allowed: &[&str]) -> miette::Result<()> {
    if let Some(name) = raw
        .members
        .keys()
        .find(|name| !allowed.contains(&name.as_str()))
    {
        return Err(miette!("{} resource does not support '{name}'", raw.kind));
    }
    Ok(())
}

fn accepts(
    raw: &ast::Resource,
    source: usize,
    scope: &Scope<'_>,
    current: u32,
) -> miette::Result<Vec<HistoricRepresentation>> {
    let values = match raw.members.get("accepts") {
        Some(ResourceValue::Accepts(values)) => values,
        None => return Ok(Vec::new()),
        _ => return Err(miette!("invalid accepts member")),
    };
    let mut seen = BTreeSet::new();
    let mut accepted = values
        .iter()
        .map(|(version, ty)| {
            if *version == 0 || *version == current || !seen.insert(*version) {
                return Err(miette!(
                    "accepted representation versions must be distinct, positive, \
                    and differ from current"
                ));
            }
            Ok(HistoricRepresentation {
                version: *version,
                ty: resolve_type_ref(ty, source, scope)?,
            })
        })
        .collect::<miette::Result<Vec<_>>>()?;
    accepted.sort_by_key(|value| value.version);
    Ok(accepted)
}

fn resolve_event(
    value: &str,
    source: usize,
    scope: &Scope<'_>,
    root: &SemanticPackage,
) -> miette::Result<(ApiId, String)> {
    let Some((api_name, action)) = value.split_once('.') else {
        return Err(miette!(
            "consumer event '{value}' must identify an imported API and exact event"
        ));
    };
    let (package, imported) = resolve_name(api_name, source, scope)?;
    let package = if package == *scope.package {
        root
    } else {
        &scope.dependencies[&package]
    };
    let api = package
        .apis
        .values()
        .find(|api| api.name == imported)
        .ok_or_else(|| miette!("unknown API '{imported}'"))?;
    let id = ActionId {
        kind: ActionKind::Event,
        name: action.to_owned(),
    };
    if !api.actions.contains_key(&id) {
        return Err(miette!("unknown event '{value}'"));
    }
    if !api.subjects().events[action].base.starts_with("events.") {
        return Err(miette!(
            "'{value}' is a platform notification. Durable consumers require application Events"
        ));
    }
    Ok((api.identity.clone(), action.to_owned()))
}

fn validate_scalar_path(
    reference: &TypeRef,
    path: &[String],
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
    root: &SemanticPackage,
) -> miette::Result<()> {
    if path.is_empty() {
        return Err(miette!("typed field path must not be empty"));
    }
    scalar_path_in_semantic(
        root,
        dependencies,
        &TypeExpression::Named(reference.clone()),
        path,
    )
}

fn validate_cursor_usage(
    package: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<()> {
    let mut paginated_inputs = BTreeSet::new();
    let mut paginated_outputs = BTreeSet::new();
    for action in package.apis.values().flat_map(|api| api.actions.values()) {
        if let ActionDefinition::Rpc {
            input,
            output,
            pagination: Some(_),
            ..
        } = action
        {
            paginated_inputs.insert(terminal_reference(input, package, dependencies)?);
            paginated_outputs.insert(terminal_reference(output, package, dependencies)?);
        }
    }
    for (id, definition) in &package.types {
        match definition {
            TypeDefinition::Model(fields) => {
                for (name, field) in fields {
                    let valid_page = name == "page"
                        && field.optional
                        && matches!(field.ty, TypeExpression::CursorQuery)
                        && paginated_inputs.contains(&TypeRef {
                            package: package.identity.clone(),
                            id: id.clone(),
                        });
                    if cursor_flags_expr(&field.ty, package, dependencies, &mut BTreeSet::new())
                        != (false, false)
                        && !valid_page
                    {
                        return Err(miette!(
                            "pagination built-ins are invalid at model field '{id}.{name}'"
                        ));
                    }
                }
            }
            TypeDefinition::Alias(TypeExpression::CursorPage(member))
                if paginated_outputs.contains(&TypeRef {
                    package: package.identity.clone(),
                    id: id.clone(),
                }) =>
            {
                if cursor_flags_expr(member, package, dependencies, &mut BTreeSet::new())
                    != (false, false)
                {
                    return Err(miette!(
                        "CursorPage element type cannot contain pagination built-ins"
                    ));
                }
            }
            TypeDefinition::Alias(value)
                if cursor_flags_expr(value, package, dependencies, &mut BTreeSet::new())
                    != (false, false) =>
            {
                return Err(miette!(
                    "CursorQuery and CursorPage require their exact named pagination shapes"
                ));
            }
            TypeDefinition::Alias(_) | TypeDefinition::Enum(_) => {}
        }
    }
    for api in package.apis.values() {
        for action in api.actions.values() {
            let check = |reference: &TypeRef, allowed: (bool, bool)| -> miette::Result<()> {
                let definition = referenced_definition(reference, package, dependencies)?;
                let actual = cursor_flags_definition(
                    definition,
                    package,
                    dependencies,
                    &mut BTreeSet::new(),
                );
                if actual != allowed && actual != (false, false) {
                    return Err(miette!(
                        "pagination built-in used outside its paginated RPC position"
                    ));
                }
                Ok(())
            };
            match action {
                ActionDefinition::Rpc {
                    input,
                    output,
                    pagination: Some(_),
                    ..
                } => {
                    check(input, (true, false))?;
                    check(output, (false, true))?;
                }
                ActionDefinition::Rpc { input, output, .. } => {
                    check(input, (false, false))?;
                    check(output, (false, false))?;
                }
                ActionDefinition::Operation {
                    input,
                    output,
                    progress,
                    update,
                    signals,
                    ..
                } => {
                    check(input, (false, false))?;
                    check(output, (false, false))?;
                    if let Some(progress) = progress {
                        check(progress, (false, false))?;
                    }
                    if let Some(update) = update {
                        check(update, (false, false))?;
                    }
                    for signal in signals.values() {
                        check(signal, (false, false))?;
                    }
                }
                ActionDefinition::Event { payload, .. }
                | ActionDefinition::Broadcast { payload } => check(payload, (false, false))?,
                ActionDefinition::Live { input, event, .. } => {
                    check(input, (false, false))?;
                    check(event, (false, false))?;
                }
            }
        }
        for error in api.errors.values().flatten() {
            let definition = referenced_definition(error, package, dependencies)?;
            if cursor_flags_definition(definition, package, dependencies, &mut BTreeSet::new())
                != (false, false)
            {
                return Err(miette!("pagination built-in used in an error payload"));
            }
        }
    }
    Ok(())
}

fn validate_error_payloads(
    package: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
) -> miette::Result<()> {
    for api in package.apis.values() {
        for (error_name, payload) in &api.errors {
            let Some(error) = payload else {
                continue;
            };
            let TypeDefinition::Model(fields) = terminal_definition(error, package, dependencies)?
            else {
                return Err(miette!(
                    "error '{}.{error_name}' payload must be a model",
                    api.identity
                ));
            };
            for reserved in ["id", "type", "message", "context", "traceId"] {
                if fields.contains_key(reserved) {
                    return Err(miette!(
                        "error '{}.{error_name}' payload field '{reserved}' is reserved by the \
                        Trellis error envelope",
                        api.identity
                    ));
                }
            }
        }
    }
    Ok(())
}

fn cursor_flags_definition(
    definition: &TypeDefinition,
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
    visited: &mut BTreeSet<TypeRef>,
) -> (bool, bool) {
    match definition {
        TypeDefinition::Model(fields) => fields.values().fold((false, false), |flags, field| {
            combine_flags(
                flags,
                cursor_flags_expr(&field.ty, root, dependencies, visited),
            )
        }),
        TypeDefinition::Alias(value) => cursor_flags_expr(value, root, dependencies, visited),
        TypeDefinition::Enum(_) => (false, false),
    }
}

fn cursor_flags_expr(
    value: &TypeExpression,
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
    visited: &mut BTreeSet<TypeRef>,
) -> (bool, bool) {
    match value {
        TypeExpression::CursorQuery => (true, false),
        TypeExpression::CursorPage(member) => combine_flags(
            (false, true),
            cursor_flags_expr(member, root, dependencies, visited),
        ),
        TypeExpression::Named(reference) if visited.insert(reference.clone()) => {
            package_for(root, dependencies, &reference.package)
                .ok()
                .and_then(|package| package.types.get(&reference.id))
                .map_or((false, false), |definition| {
                    cursor_flags_definition(definition, root, dependencies, visited)
                })
        }
        TypeExpression::List(member, _)
        | TypeExpression::Map(member)
        | TypeExpression::Nullable(member) => {
            cursor_flags_expr(member, root, dependencies, visited)
        }
        TypeExpression::Named(_) | TypeExpression::Primitive(_, _) => (false, false),
    }
}

fn combine_flags(left: (bool, bool), right: (bool, bool)) -> (bool, bool) {
    (left.0 || right.0, left.1 || right.1)
}

fn scalar_path_in_semantic(
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
    ty: &TypeExpression,
    path: &[String],
) -> miette::Result<()> {
    let mut ty = ty;
    let mut aliases = BTreeSet::new();
    for component in path {
        loop {
            let TypeExpression::Named(reference) = ty else {
                return Err(miette!(
                    "typed path component '{component}' does not select a model"
                ));
            };
            if !aliases.insert(reference.clone()) {
                return Err(miette!("type alias cycle in typed field path"));
            }
            let package = package_for(root, dependencies, &reference.package)?;
            match &package.types[&reference.id] {
                TypeDefinition::Alias(value) => ty = value,
                TypeDefinition::Model(fields) => {
                    let field = fields
                        .get(component)
                        .ok_or_else(|| miette!("unknown typed path component '{component}'"))?;
                    if field.optional {
                        return Err(miette!("typed path component '{component}' is optional"));
                    }
                    ty = &field.ty;
                    break;
                }
                TypeDefinition::Enum(_) => {
                    return Err(miette!("enum cannot contain typed path components"));
                }
            }
        }
    }
    scalar_leaf(root, dependencies, ty)
}

fn scalar_leaf(
    root: &SemanticPackage,
    dependencies: &BTreeMap<PackageId, SemanticPackage>,
    ty: &TypeExpression,
) -> miette::Result<()> {
    match ty {
        TypeExpression::Primitive(primitive, _)
            if !matches!(
                primitive,
                Primitive::Bytes | Primitive::Number | Primitive::Json
            ) =>
        {
            Ok(())
        }
        TypeExpression::Named(reference) => {
            match &package_for(root, dependencies, &reference.package)?.types[&reference.id] {
                TypeDefinition::Alias(value) => scalar_leaf(root, dependencies, value),
                TypeDefinition::Enum(_) => Ok(()),
                _ => Err(miette!("typed path leaf must be a scalar")),
            }
        }
        _ => Err(miette!("typed path leaf must be a scalar")),
    }
}

fn package_for<'a>(
    root: &'a SemanticPackage,
    dependencies: &'a BTreeMap<PackageId, SemanticPackage>,
    id: &PackageId,
) -> miette::Result<&'a SemanticPackage> {
    if id == &root.identity {
        Ok(root)
    } else {
        dependencies
            .get(id)
            .ok_or_else(|| miette!("package '{id}' is absent from the resolved closure"))
    }
}

fn validate_type_graph(package: &SemanticPackage) -> miette::Result<()> {
    fn visit(
        id: &TypeId,
        package: &SemanticPackage,
        aliases: &mut BTreeSet<TypeId>,
        complete: &mut BTreeSet<TypeId>,
    ) -> miette::Result<()> {
        if complete.contains(id) {
            return Ok(());
        }
        if !aliases.insert(id.clone()) {
            return Err(miette!("unproductive named alias cycle involving '{id}'"));
        }
        if let TypeDefinition::Alias(TypeExpression::Named(reference)) = &package.types[id] {
            if reference.package == package.identity {
                visit(&reference.id, package, aliases, complete)?;
            }
        }
        aliases.remove(id);
        complete.insert(id.clone());
        Ok(())
    }
    let mut complete = BTreeSet::new();
    for id in package.types.keys() {
        visit(id, package, &mut BTreeSet::new(), &mut complete)?;
    }
    Ok(())
}

fn mark_recursive_model_fields(package: &mut SemanticPackage) {
    fn direct_model(
        expression: &TypeExpression,
        package: &SemanticPackage,
        visited: &mut BTreeSet<TypeId>,
    ) -> Option<TypeId> {
        match expression {
            TypeExpression::Named(reference)
                if reference.package == package.identity
                    && visited.insert(reference.id.clone()) =>
            {
                match &package.types[&reference.id] {
                    TypeDefinition::Model(_) => Some(reference.id.clone()),
                    TypeDefinition::Alias(value) => direct_model(value, package, visited),
                    TypeDefinition::Enum(_) => None,
                }
            }
            TypeExpression::Nullable(value) => direct_model(value, package, visited),
            _ => None,
        }
    }

    fn reaches(
        current: &TypeId,
        target: &TypeId,
        edges: &BTreeMap<TypeId, BTreeSet<TypeId>>,
        visited: &mut BTreeSet<TypeId>,
    ) -> bool {
        current == target
            || visited.insert(current.clone())
                && edges[current]
                    .iter()
                    .any(|next| reaches(next, target, edges, visited))
    }

    let mut fields = Vec::new();
    let mut edges = package
        .types
        .iter()
        .filter(|(_, definition)| matches!(definition, TypeDefinition::Model(_)))
        .map(|(id, _)| (id.clone(), BTreeSet::new()))
        .collect::<BTreeMap<_, _>>();
    for (model, definition) in &package.types {
        let TypeDefinition::Model(model_fields) = definition else {
            continue;
        };
        for (name, field) in model_fields {
            if let Some(target) = direct_model(&field.ty, package, &mut BTreeSet::new()) {
                edges
                    .get_mut(model)
                    .expect("model edge owner exists")
                    .insert(target.clone());
                fields.push((model.clone(), name.clone(), target));
            }
        }
    }
    for (model, name, target) in fields {
        if reaches(&target, &model, &edges, &mut BTreeSet::new()) {
            let TypeDefinition::Model(fields) = package
                .types
                .get_mut(&model)
                .expect("model edge owner exists")
            else {
                unreachable!()
            };
            fields.get_mut(&name).expect("model field exists").recursive = true;
        }
    }
}

fn derive_participant_needs(
    graph: &PackageGraph,
    participant_id: &ParticipantId,
    schemas: &mut BTreeMap<TypeRef, String>,
) -> miette::Result<ParticipantNeeds> {
    let participant = graph
        .packages
        .values()
        .find_map(|package| package.participants.get(participant_id))
        .ok_or_else(|| miette!("participant '{participant_id}' is absent from graph"))?;
    let mut required_capabilities = BTreeSet::new();
    let mut optional_capabilities = BTreeSet::new();
    let mut optional_action_capabilities =
        BTreeMap::<(ApiId, ActionSelection), BTreeSet<CapabilityId>>::new();
    for (api_id, selection) in &participant.uses {
        let api = graph
            .api(api_id)
            .ok_or_else(|| miette!("selected API '{api_id}' is absent from graph"))?
            .definition;
        required_capabilities.extend(selection.required_capabilities.iter().cloned());
        optional_capabilities.extend(selection.optional_capabilities.iter().cloned());
        for selected in &selection.actions {
            let required_action = selection.required_capabilities.iter().any(|id| {
                api.selection_allows(id)
                    .is_some_and(|allows| allows.contains(selected))
            });
            // Public availability refers to the requested role, never to
            // compiler-owned dispatch members. Legacy groups can be partial.
            let mut optional_alternatives = BTreeSet::new();
            for id in &selection.optional_capabilities {
                for member in api.members(id).unwrap_or_default() {
                    if api.capabilities[member].allows.contains(selected) {
                        optional_alternatives.insert(
                            if crate::role_member_name(member.as_str()).is_some() {
                                id.clone()
                            } else {
                                member.clone()
                            },
                        );
                    }
                }
            }
            if !required_action && !optional_alternatives.is_empty() {
                optional_action_capabilities
                    .insert((api_id.clone(), selected.clone()), optional_alternatives);
            }
        }
    }
    let mut digest_input = String::new();
    let mut append = |value: &str| {
        use std::fmt::Write as _;
        write!(digest_input, "{}:{value}", value.len()).expect("string writes cannot fail");
    };
    append(participant_id.as_str());
    append(match participant.kind {
        ParticipantKind::Service => "service",
        ParticipantKind::Device => "device",
    });
    if let Some(companion) = &participant.companion {
        append(companion.request.as_str());
        append(if companion.optional {
            "optional"
        } else {
            "required"
        });
    }
    for api in &participant.implements {
        append(&crate::api_digest(graph, api)?);
    }
    for selection in participant.uses.values() {
        append(&crate::canonical::selected_surface_digest_cached(
            graph, selection, schemas,
        )?);
    }
    for (name, resource) in &participant.resources {
        append(name.as_str());
        append(&resource_needs_json(graph, resource)?);
    }
    // Config shape is part of what a build needs from its deployment, so a
    // changed field is a new build; titles and descriptions are not.
    for (name, field) in &participant.config {
        append("config");
        append(name);
        let entry = serde_json::json!({
            "type": crate::expression_json_schema(graph, &field.ty)?,
            "default": field.default,
            "secret": field.secret,
            "restart": field.restart,
        });
        append(
            &trellis_protocol::canonicalize_json(&entry)
                .map_err(|error| miette!("config field '{name}' is not canonical JSON: {error}"))?,
        );
    }
    for capability in &required_capabilities {
        append(capability.as_str());
    }
    for capability in &optional_capabilities {
        append("optional");
        append(capability.as_str());
    }
    Ok(ParticipantNeeds {
        digest: trellis_protocol::sha256_base64url(&digest_input),
        required_capabilities,
        optional_capabilities,
        optional_action_capabilities,
    })
}

fn resource_needs_json(
    graph: &PackageGraph,
    resource: &ResourceDefinition,
) -> miette::Result<String> {
    let schema = |value: &TypeRef| crate::json_schema(graph, value);
    let representations = |current: &TypeRef, version: u32, accepts: &[HistoricRepresentation]| {
        Ok::<_, miette::Report>(serde_json::json!({
            "schema": schema(current)?,
            "version": version,
            "accepts": accepts
                .iter()
                .map(|value| Ok(serde_json::json!({
                    "version": value.version,
                    "schema": schema(&value.ty)?,
                })))
                .collect::<miette::Result<Vec<_>>>()?,
        }))
    };
    let retry = |value: &Option<RetryPolicy>| {
        value.as_ref().map(
            |value| serde_json::json!({"attempts": value.attempts, "backoffMs": value.backoff_ms}),
        )
    };
    let value = match resource {
        ResourceDefinition::State {
            optional,
            schema: current,
            version,
            accepts,
            ..
        } => serde_json::json!({
            "kind": "state",
            "optional": optional,
            "representation": representations(current, *version, accepts)?,
        }),
        ResourceDefinition::Kv {
            optional,
            schema: current,
            version,
            accepts,
            history,
            ttl_ms,
            desired_max_value,
            ..
        } => serde_json::json!({
            "kind": "kv",
            "optional": optional,
            "representation": representations(current, *version, accepts)?,
            "history": history,
            "ttlMs": ttl_ms,
            "desiredMaxValue": desired_max_value,
        }),
        ResourceDefinition::Store {
            optional,
            ttl_ms,
            desired_max_object,
            desired_max_total,
            ..
        } => serde_json::json!({
            "kind": "store",
            "optional": optional,
            "ttlMs": ttl_ms,
            "desiredMaxObject": desired_max_object,
            "desiredMaxTotal": desired_max_total,
        }),
        ResourceDefinition::Job {
            optional,
            payload,
            result,
            update,
            deadline_ms,
            retry: retry_value,
            key_concurrency,
            schedule,
            ..
        } => {
            let mut value = serde_json::json!({
                "kind": "job",
                "optional": optional,
                "payload": payload.as_ref().map(schema).transpose()?,
                "result": result.as_ref().map(schema).transpose()?,
                "update": update.as_ref().map(schema).transpose()?,
                "deadlineMs": deadline_ms,
                "retry": retry(retry_value),
                "keyConcurrency": key_concurrency.as_ref().map(|value| serde_json::json!({
                    "path": value.path,
                    "policy": match value.policy {
                        KeyConcurrencyPolicy::Queue => "queue",
                        KeyConcurrencyPolicy::Reject => "reject",
                        KeyConcurrencyPolicy::Supersede => "supersede",
                    },
                })),
            });
            if let Some(sched) = schedule {
                value["schedule"] = serde_json::to_value(sched)
                    .map_err(|error| miette!("failed to serialize job schedule: {error}"))?;
            }
            value
        }
        ResourceDefinition::Consumer {
            optional,
            events,
            concurrency,
            replay,
            retry: retry_value,
            ..
        } => serde_json::json!({
            "kind": "consumer",
            "optional": optional,
            "events": events.iter().map(|(api, event)| format!("{api}.{event}")).collect::<Vec<_>>(),
            "concurrency": concurrency,
            "replay": match replay { Replay::New => "new", Replay::All => "all" },
            "retry": retry(retry_value),
        }),
        ResourceDefinition::Webhook { endpoint, .. } => {
            let mut value =
                serde_json::to_value(endpoint).map_err(|error| miette!(error.to_string()))?;
            value["kind"] = serde_json::json!("webhook");
            value
        }
    };
    trellis_protocol::canonicalize_json(&value).map_err(|error| miette!(error.to_string()))
}

fn exported_types(package: &SemanticPackage) -> BTreeSet<TypeId> {
    fn add(reference: &TypeRef, package: &SemanticPackage, result: &mut BTreeSet<TypeId>) {
        if reference.package != package.identity || !result.insert(reference.id.clone()) {
            return;
        }
        match &package.types[&reference.id] {
            TypeDefinition::Model(fields) => fields
                .values()
                .for_each(|field| add_expr(&field.ty, package, result)),
            TypeDefinition::Alias(value) => add_expr(value, package, result),
            TypeDefinition::Enum(_) => {}
        }
    }
    fn add_expr(value: &TypeExpression, package: &SemanticPackage, result: &mut BTreeSet<TypeId>) {
        match value {
            TypeExpression::Named(reference) => add(reference, package, result),
            TypeExpression::List(value, _)
            | TypeExpression::Map(value)
            | TypeExpression::Nullable(value)
            | TypeExpression::CursorPage(value) => add_expr(value, package, result),
            _ => {}
        }
    }
    let mut result = BTreeSet::new();
    for api in package.apis.values() {
        for hook in api.hooks.values() {
            add(&hook.input, package, &mut result);
        }
        for payload in api.errors.values().flatten() {
            add(payload, package, &mut result);
        }
        for action in api.actions.values() {
            match action {
                ActionDefinition::Rpc { input, output, .. } => {
                    add(input, package, &mut result);
                    add(output, package, &mut result);
                }
                ActionDefinition::Operation {
                    input,
                    output,
                    progress,
                    update,
                    signals,
                    ..
                } => {
                    add(input, package, &mut result);
                    add(output, package, &mut result);
                    if let Some(value) = progress {
                        add(value, package, &mut result);
                    }
                    if let Some(value) = update {
                        add(value, package, &mut result);
                    }
                    signals
                        .values()
                        .for_each(|value| add(value, package, &mut result));
                }
                ActionDefinition::Event { payload, .. }
                | ActionDefinition::Broadcast { payload } => add(payload, package, &mut result),
                ActionDefinition::Live { input, event, .. } => {
                    add(input, package, &mut result);
                    add(event, package, &mut result);
                }
            }
        }
    }
    result
}

fn record_span(
    package: &mut SemanticPackage,
    parsed: &[ParsedSource],
    key: String,
    declaration: &Spanned<Declaration>,
) {
    package.sources.insert(
        key,
        SourceSpan {
            path: parsed[declaration.source].path.clone(),
            range: declaration.span.clone(),
        },
    );
}
fn record_inner_span(
    package: &mut SemanticPackage,
    parsed: &[ParsedSource],
    source: usize,
    key: String,
    range: std::ops::Range<usize>,
) {
    package.sources.insert(
        key,
        SourceSpan {
            path: parsed[source].path.clone(),
            range,
        },
    );
}
fn at(
    source: &ParsedSource,
    declaration: &Spanned<Declaration>,
    message: impl Into<String>,
) -> miette::Report {
    crate::parser::diagnostic(
        &SourceUnit {
            alias: source.alias.clone(),
            path: source.path.clone(),
            source: source.text.clone(),
        },
        declaration.span.clone(),
        message,
    )
}
