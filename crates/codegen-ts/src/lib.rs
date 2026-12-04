//! Browser-safe TypeScript generation from the native Trellis package graph.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use oxc_allocator::Allocator;
use oxc_codegen::Codegen;
use oxc_isolated_declarations::{IsolatedDeclarations, IsolatedDeclarationsOptions};
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{TransformOptions, Transformer};
use trellis_idl::{
    action_documentation, api_documentation, field_documentation, type_documentation,
    ActionDefinition, ActionId, ActionKind, AppKind, AppRequestDefinition, CanonicalMode,
    InteractionDirection, PackageGraph, ParticipantDefinition, ParticipantKind, Primitive,
    ResourceDefinition, SemanticPackage, TypeDefinition, TypeExpression, TypeRef,
};

/// Errors returned while generating a TypeScript package.
#[derive(thiserror::Error, Debug)]
pub enum CodegenTsError {
    /// A native graph projection failed.
    #[error("IDL projection error: {0}")]
    Idl(String),
    /// A generated file could not be read or written.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// Package metadata could not be serialized.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// Oxc rejected generated TypeScript.
    #[error("invalid generated TypeScript in {path}: {message}")]
    InvalidTypeScript {
        /// Relative path of the generated TypeScript file.
        path: PathBuf,
        /// Parser or transformer diagnostic returned by Oxc.
        message: String,
    },
    /// Two authored names produce the same public TypeScript export.
    #[error("generated TypeScript export name collision: {0}")]
    ExportNameCollision(String),
    /// A caller supplied a source path outside the generated package.
    #[error("generated TypeScript output path must stay within the package: {0}")]
    InvalidOutputPath(PathBuf),
    /// A graph reference could not be resolved.
    #[error("missing generated reference: {0}")]
    MissingReference(String),
}

/// One generated TypeScript source file before Oxc emission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedTsSource {
    /// Package-relative output path.
    pub path: PathBuf,
    /// TypeScript source text.
    pub contents: String,
}

/// Render one npm ESM package into an empty caller-owned staging directory.
///
/// All sources are validated and emitted before the first file is written.
pub fn generate_ts_package(
    graph: &PackageGraph,
    out_dir: &Path,
    name: &str,
) -> Result<(), CodegenTsError> {
    let sources = collect_ts_package_sources(graph, name)?;
    let mut emitted = Vec::new();
    for source in sources {
        if source
            .path
            .extension()
            .is_some_and(|extension| extension == "ts")
        {
            emitted.extend(emit_typescript(&source)?);
        } else {
            emitted.push(source);
        }
    }
    write_ts_sdk_sources(out_dir, &emitted)
}

/// Render all package sources without writing files.
pub fn collect_ts_package_sources(
    graph: &PackageGraph,
    name: &str,
) -> Result<Vec<GeneratedTsSource>, CodegenTsError> {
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
    validate_names(graph, &public_types, &participant_types)?;
    let package_modules = graph
        .packages()
        .iter()
        .filter(|(package_id, package)| {
            package.types().keys().any(|id| {
                all_reachable_types.contains(&TypeRef {
                    package: (*package_id).clone(),
                    id: id.clone(),
                })
            })
        })
        .enumerate()
        .map(|(index, (id, _))| (id.as_str().to_owned(), format!("p{index}")))
        .collect::<BTreeMap<_, _>>();
    let api_modules = api_modules(graph, &reachable_apis);
    // Each subpath mirrors its root namespace member, so `apis.Orders` is also
    // `<package>/apis/Orders`.
    let mut exports = vec![
        (".".to_owned(), "index".to_owned()),
        ("./types".to_owned(), "types/index".to_owned()),
    ];
    let mut sources = Vec::new();
    // Participants and app requests that declare settings submit the build's
    // evidence. They share this one private module, so an API alone never
    // carries `.trellis` source.
    if !root.participants().is_empty()
        || root
            .app_requests()
            .values()
            .any(|request| !request.config().is_empty())
    {
        sources.push(GeneratedTsSource {
            path: "_internal/evidence.ts".into(),
            contents: format!(
                "/** This build's package evidence, submitted to Auth to install it. */\n\
                export const packageEvidence: {{ readonly rootPackage: string; readonly \
                rootDigest: string; readonly packages: readonly {{ readonly name: string; \
                readonly version: string; readonly digest: string; readonly source: string; \
                }}[]; }} = {};\n",
                package_evidence(graph)?
            ),
        });
    }

    for (package_id, package) in graph.packages() {
        if !package_modules.contains_key(package_id.as_str()) {
            continue;
        }
        sources.push(GeneratedTsSource {
            path: PathBuf::from("types/_internal")
                .join(&package_modules[package_id.as_str()])
                .with_extension("ts"),
            contents: render_types(graph, package, &package_modules, &all_reachable_types),
        });
    }
    sources.push(GeneratedTsSource {
        path: "types/index.ts".into(),
        contents: render_type_exports(graph, &public_types, "./_internal/", &package_modules),
    });

    let mut api_index = String::new();
    for package in graph.packages().values() {
        for api in package.apis().values() {
            if !reachable_apis.contains(api.identity()) {
                continue;
            }
            let module = &api_modules[api.identity().as_str()];
            exports.push((format!("./apis/{module}"), format!("apis/{module}/mod")));
            writeln!(
                api_index,
                "export * as {module} from \"./{module}/mod.js\";"
            )
            .unwrap();
            sources.push(GeneratedTsSource {
                path: PathBuf::from("apis").join(module).join("mod.ts"),
                contents: render_api(graph, api, &package_modules)?,
            });
        }
    }
    if api_index.is_empty() {
        api_index.push_str("export {};\n");
    }
    sources.push(GeneratedTsSource {
        path: "apis/index.ts".into(),
        contents: api_index,
    });

    let mut participant_index = String::new();
    for participant in root.participants().values() {
        exports.push((
            format!("./participants/{}", participant.name()),
            format!("participants/{}/mod", participant.name()),
        ));
        writeln!(
            participant_index,
            "export * as {} from \"./{}/mod.js\";",
            participant.name(),
            participant.name()
        )
        .unwrap();
        render_participant_tree(
            graph,
            root,
            participant,
            PathBuf::from("participants").join(participant.name()),
            &package_modules,
            &participant_types,
            &mut sources,
        )?;
    }
    if participant_index.is_empty() {
        participant_index.push_str("export {};\n");
    }
    sources.push(GeneratedTsSource {
        path: "participants/index.ts".into(),
        contents: participant_index,
    });
    let mut app_index = String::new();
    let mut app_names = BTreeSet::new();
    for request in root.app_requests().values() {
        let name = app_module_name(root, request);
        validate_export_name("application request", &name)?;
        if !app_names.insert(name.to_lowercase()) {
            return Err(CodegenTsError::ExportNameCollision(format!(
                "application request {name}"
            )));
        }
        exports.push((format!("./apps/{name}"), format!("apps/{name}/mod")));
        writeln!(app_index, "export * as {name} from \"./{name}/mod.js\";").unwrap();
        sources.push(GeneratedTsSource {
            path: PathBuf::from("apps").join(&name).join("mod.ts"),
            contents: render_app_request(graph, request, &package_modules)?,
        });
    }
    if app_index.is_empty() {
        app_index.push_str("export {};\n");
    }
    sources.push(GeneratedTsSource {
        path: "apps/index.ts".into(),
        contents: app_index,
    });
    sources.push(GeneratedTsSource {
        path: "index.ts".into(),
        contents: "export * as apis from \"./apis/index.js\";\nexport * as participants \
            from \"./participants/index.js\";\nexport * as apps from \
            \"./apps/index.js\";\nexport * as types from \"./types/index.js\";\n"
            .into(),
    });
    // Written by hand so each export lists `types` before `import`, the order
    // TypeScript expects conditions in.
    let exports = exports
        .iter()
        .map(|(subpath, stem)| {
            format!(
                "    {}: {{\n      \"types\": {},\n      \"import\": {}\n    }}",
                js_string(subpath),
                js_string(&format!("./{stem}.d.ts")),
                js_string(&format!("./{stem}.js"))
            )
        })
        .collect::<Vec<_>>()
        .join(",\n");
    sources.insert(
        0,
        GeneratedTsSource {
            path: "package.json".into(),
            contents: format!(
                "{{\n  \"name\": {},\n  \"version\": {},\n  \"private\": true,\n  \
                \"trellisGenerated\": true,\n  \"description\": \"Generated Trellis APIs and \
                participants.\",\n  \"type\": \"module\",\n  \"sideEffects\": false,\n  \
                \"exports\": {{\n{exports}\n  }},\n  \"dependencies\": {{\n    \
                \"@oatscenter/trellis\": {}\n  }}\n}}\n",
                js_string(name),
                js_string(&root.version().to_string()),
                js_string(&format!("^{}", env!("CARGO_PKG_VERSION")))
            ),
        },
    );
    Ok(sources)
}

fn validate_names(
    graph: &PackageGraph,
    public_types: &BTreeSet<TypeRef>,
    participant_types: &BTreeMap<&trellis_idl::ParticipantId, BTreeSet<TypeRef>>,
) -> Result<(), CodegenTsError> {
    for package in graph.packages().values() {
        for api in package.apis().values() {
            validate_export_name("API", api.name())?;
            let mut aliases = BTreeMap::from([
                ("API".to_owned(), "generated API descriptor".to_owned()),
                ("API_DIGEST".to_owned(), "generated API digest".to_owned()),
            ]);
            for (action, definition) in api.actions() {
                let alias = action_type_base(action);
                let mut generated = match definition {
                    ActionDefinition::Rpc { .. } => {
                        vec![format!("{alias}Input"), format!("{alias}Output")]
                    }
                    ActionDefinition::Operation {
                        progress,
                        update,
                        signals,
                        ..
                    } => {
                        let mut names = vec![format!("{alias}Input"), format!("{alias}Output")];
                        if progress.is_some() {
                            names.push(format!("{alias}Progress"));
                        }
                        if update.is_some() || progress.is_some() {
                            names.push(format!("{alias}Update"));
                        }
                        names.extend(
                            signals
                                .keys()
                                .map(|name| format!("{alias}{}Signal", pascal(name))),
                        );
                        names
                    }
                    ActionDefinition::Event { .. } => vec![format!("{alias}Event")],
                    ActionDefinition::Live { .. } => {
                        vec![format!("{alias}Input"), format!("{alias}Event")]
                    }
                };
                for name in generated.drain(..) {
                    insert_generated_name(
                        &mut aliases,
                        &name,
                        &format!("action '{}'", descriptor_name(action)),
                        api.identity().as_str(),
                    )?;
                }
            }
            for error in api.errors().keys() {
                validate_export_name("error", error)?;
                insert_generated_name(
                    &mut aliases,
                    error,
                    &format!("error '{error}'"),
                    api.identity().as_str(),
                )?;
                insert_generated_name(
                    &mut aliases,
                    &format!("{error}Data"),
                    &format!("error '{error}' data"),
                    api.identity().as_str(),
                )?;
            }
        }
    }
    validate_type_export_names("types", public_types)?;
    for (participant, types) in participant_types {
        validate_type_export_names(
            &format!("participant '{}' types", participant.as_str()),
            types,
        )?;
    }
    let root = graph.root_package();
    for participant in root.participants().values() {
        validate_export_name("participant", participant.name())?;
        let mut names = BTreeMap::from([
            ("participant".to_owned(), "generated descriptor".to_owned()),
            ("types".to_owned(), "generated type namespace".to_owned()),
            (
                "Participant".to_owned(),
                "generated participant type".to_owned(),
            ),
            (
                "ResourceDescriptors".to_owned(),
                "generated resource descriptors".to_owned(),
            ),
            (
                "ResourceHandles".to_owned(),
                "generated resource handles".to_owned(),
            ),
            (
                "Availability".to_owned(),
                "generated availability".to_owned(),
            ),
            (
                "ParticipantFacade".to_owned(),
                "generated facade".to_owned(),
            ),
            (
                "PARTICIPANT_DIGEST".to_owned(),
                "generated participant digest".to_owned(),
            ),
            (
                "MigrationOptions".to_owned(),
                "generated migration options".to_owned(),
            ),
            (
                "ConnectionOptions".to_owned(),
                "generated connection options".to_owned(),
            ),
        ]);
        for resource in participant.resources().keys() {
            let exported = pascal(resource.as_str());
            insert_generated_name(
                &mut names,
                &format!("{exported}Resource"),
                &format!("resource '{resource}'"),
                participant.identity().as_str(),
            )?;
            insert_generated_name(
                &mut names,
                &format!("{exported}Handle"),
                &format!("resource '{resource}'"),
                participant.identity().as_str(),
            )?;
        }
    }
    for participant in root.participants().values() {
        if let Some(companion) = participant.companion() {
            let child = root
                .app_requests()
                .get(&companion.request)
                .ok_or_else(|| CodegenTsError::MissingReference(companion.request.to_string()))?;
            if child.name() == participant.name() {
                return Err(CodegenTsError::ExportNameCollision(format!(
                    "participant companion '{}.{}'",
                    participant.name(),
                    child.name()
                )));
            }
            if [
                "types",
                "participant",
                "Participant",
                "ResourceDescriptors",
                "ResourceHandles",
                "Availability",
                "ParticipantFacade",
                "MigrationOptions",
                "ConnectionOptions",
                "PARTICIPANT_DIGEST",
            ]
            .contains(&child.name())
            {
                return Err(CodegenTsError::ExportNameCollision(format!(
                    "participant '{}' companion name '{}' conflicts with a generated export",
                    participant.identity(),
                    child.name()
                )));
            }
        }
    }
    Ok(())
}

fn insert_generated_name(
    names: &mut BTreeMap<String, String>,
    name: &str,
    source: &str,
    scope: &str,
) -> Result<(), CodegenTsError> {
    if let Some(previous) = names.insert(name.to_owned(), source.to_owned()) {
        return Err(CodegenTsError::ExportNameCollision(format!(
            "{scope}: '{name}' is generated by {previous} and {source}"
        )));
    }
    Ok(())
}

fn validate_type_export_names(
    _scope: &str,
    types: &BTreeSet<TypeRef>,
) -> Result<(), CodegenTsError> {
    for reference in types {
        validate_export_name("type", reference.id.as_str())?;
    }
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum TypeVariant {
    Input,
    Output,
}

fn has_distinct_input_type(
    graph: &PackageGraph,
    expr: &TypeExpression,
    visiting: &mut BTreeSet<TypeRef>,
) -> bool {
    match expr {
        TypeExpression::Primitive(_, _) => false,
        TypeExpression::CursorQuery | TypeExpression::CursorPage(_) => true,
        TypeExpression::List(inner, _)
        | TypeExpression::Map(inner)
        | TypeExpression::Nullable(inner) => has_distinct_input_type(graph, inner, visiting),
        TypeExpression::Named(reference) => {
            if !visiting.insert(reference.clone()) {
                return false;
            }
            let distinct = match &graph
                .package(&reference.package)
                .expect("resolved type package")
                .types()[&reference.id]
            {
                TypeDefinition::Model(_) => true,
                TypeDefinition::Enum(_) => false,
                TypeDefinition::Alias(inner) => has_distinct_input_type(graph, inner, visiting),
            };
            visiting.remove(reference);
            distinct
        }
    }
}

fn local_input_type_name(package: &SemanticPackage, name: &str) -> String {
    let is_taken = |candidate: &str| {
        package.types().keys().any(|id| {
            let other = id.as_str();
            other == candidate || (other != name && format!("{other}Input") == candidate)
        })
    };
    let base = format!("{name}Input");
    if !is_taken(&base) {
        return base;
    }
    let strict = format!("{name}StrictInput");
    if !is_taken(&strict) {
        return strict;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{name}StrictInput{n}");
        if !is_taken(&candidate) {
            return candidate;
        }
        n += 1;
    }
}

fn package_input_type_name(graph: &PackageGraph, reference: &TypeRef) -> String {
    let Some(pkg) = graph.packages().get(&reference.package) else {
        return format!("{}Input", reference.id.as_str());
    };
    local_input_type_name(pkg, reference.id.as_str())
}

fn type_ref_has_distinct_input(graph: &PackageGraph, reference: &TypeRef) -> bool {
    has_distinct_input_type(
        graph,
        &TypeExpression::Named(reference.clone()),
        &mut BTreeSet::new(),
    )
}

fn collect_generated_type_imports(
    expr: &TypeExpression,
    variant: TypeVariant,
    imports: &mut BTreeSet<&'static str>,
) {
    match expr {
        TypeExpression::Primitive(Primitive::Timestamp, _) => {
            imports.insert("Timestamp");
        }
        TypeExpression::Primitive(Primitive::Ulid, _) => {
            imports.insert("Ulid");
        }
        TypeExpression::Primitive(Primitive::BareUlid, _) => {
            imports.insert("BareUlid");
        }
        TypeExpression::Primitive(Primitive::Json, _) => {
            imports.insert("JsonValue");
        }
        TypeExpression::Primitive(_, _) | TypeExpression::Named(_) => {}
        TypeExpression::List(inner, _)
        | TypeExpression::Map(inner)
        | TypeExpression::Nullable(inner) => {
            collect_generated_type_imports(inner, variant, imports);
        }
        TypeExpression::CursorQuery => {
            imports.insert(match variant {
                TypeVariant::Input => "CursorQueryInput",
                TypeVariant::Output => "CursorQuery",
            });
        }
        TypeExpression::CursorPage(inner) => {
            imports.insert(match variant {
                TypeVariant::Input => "CursorPageInput",
                TypeVariant::Output => "CursorPage",
            });
            collect_generated_type_imports(inner, variant, imports);
        }
    }
}

/// Tarjan's SCC over intra-package `TypeExpression::Named` edges, returning
/// `(ordered_ids, cyclic_ids)` in topological order (dependencies first).
fn topo_and_cyclic_types(
    package: &SemanticPackage,
    selected: &BTreeSet<trellis_idl::TypeId>,
) -> (Vec<trellis_idl::TypeId>, BTreeSet<trellis_idl::TypeId>) {
    let mut edges: BTreeMap<trellis_idl::TypeId, BTreeSet<trellis_idl::TypeId>> = BTreeMap::new();
    for id in selected {
        let definition = &package.types()[id];
        let deps = type_definition_refs(definition)
            .into_iter()
            .filter(|reference| {
                reference.package == *package.identity() && selected.contains(&reference.id)
            })
            .map(|reference| reference.id.clone())
            .collect();
        edges.insert(id.clone(), deps);
    }

    struct Tarjan<'a> {
        edges: &'a BTreeMap<trellis_idl::TypeId, BTreeSet<trellis_idl::TypeId>>,
        next_index: usize,
        indices: BTreeMap<trellis_idl::TypeId, usize>,
        lowlink: BTreeMap<trellis_idl::TypeId, usize>,
        stack: Vec<trellis_idl::TypeId>,
        on_stack: BTreeSet<trellis_idl::TypeId>,
        sccs: Vec<Vec<trellis_idl::TypeId>>,
    }

    impl Tarjan<'_> {
        fn visit(&mut self, node: &trellis_idl::TypeId) {
            let index = self.next_index;
            self.next_index += 1;
            self.indices.insert(node.clone(), index);
            self.lowlink.insert(node.clone(), index);
            self.stack.push(node.clone());
            self.on_stack.insert(node.clone());

            if let Some(neighbors) = self.edges.get(node) {
                for neighbor in neighbors {
                    if !self.indices.contains_key(neighbor) {
                        self.visit(neighbor);
                        let low = self.lowlink[node].min(self.lowlink[neighbor]);
                        self.lowlink.insert(node.clone(), low);
                    } else if self.on_stack.contains(neighbor) {
                        let low = self.lowlink[node].min(self.indices[neighbor]);
                        self.lowlink.insert(node.clone(), low);
                    }
                }
            }

            if self.lowlink[node] == self.indices[node] {
                let mut component = Vec::new();
                while let Some(member) = self.stack.pop() {
                    self.on_stack.remove(&member);
                    let done = member == *node;
                    component.push(member);
                    if done {
                        break;
                    }
                }
                component.sort();
                self.sccs.push(component);
            }
        }
    }

    let mut state = Tarjan {
        edges: &edges,
        next_index: 0,
        indices: BTreeMap::new(),
        lowlink: BTreeMap::new(),
        stack: Vec::new(),
        on_stack: BTreeSet::new(),
        sccs: Vec::new(),
    };
    for id in selected {
        if !state.indices.contains_key(id) {
            state.visit(id);
        }
    }

    let mut ordered = Vec::with_capacity(selected.len());
    let mut cyclic = BTreeSet::new();
    for scc in state.sccs {
        let is_cyclic = scc.len() > 1
            || (scc.len() == 1
                && edges
                    .get(&scc[0])
                    .is_some_and(|deps| deps.contains(&scc[0])));
        if is_cyclic {
            cyclic.extend(scc.iter().cloned());
        }
        ordered.extend(scc);
    }
    (ordered, cyclic)
}

fn barrel_export_names(types: &BTreeSet<TypeRef>) -> BTreeMap<TypeRef, String> {
    let mut by_name: BTreeMap<&str, Vec<&TypeRef>> = BTreeMap::new();
    for reference in types {
        by_name
            .entry(reference.id.as_str())
            .or_default()
            .push(reference);
    }
    let mut result = BTreeMap::new();
    for (name, group) in by_name {
        if group.len() == 1 {
            result.insert(group[0].clone(), name.to_owned());
            continue;
        }
        let keys = group
            .iter()
            .map(|reference| {
                (
                    format!("{}.{}", reference.package, reference.id),
                    name.to_owned(),
                )
            })
            .collect::<Vec<_>>();
        let disambiguated = trellis_idl::generated_names(
            keys.iter()
                .map(|(key, preferred)| (key.as_str(), preferred.clone())),
            pascal,
        );
        for (reference, (key, _)) in group.into_iter().zip(keys.iter()) {
            result.insert(reference.clone(), disambiguated[key.as_str()].clone());
        }
    }
    result
}

fn validate_export_name(kind: &str, name: &str) -> Result<(), CodegenTsError> {
    if !is_safe_js_ident(name) {
        return Err(CodegenTsError::ExportNameCollision(format!(
            "{kind} name '{name}' is not a JavaScript identifier"
        )));
    }
    Ok(())
}

fn render_types(
    graph: &PackageGraph,
    package: &SemanticPackage,
    modules: &BTreeMap<String, String>,
    reachable: &BTreeSet<TypeRef>,
) -> String {
    let own_module = &modules[package.identity().as_str()];
    let selected_ids: BTreeSet<trellis_idl::TypeId> = package
        .types()
        .keys()
        .filter(|id| {
            reachable.contains(&TypeRef {
                package: package.identity().clone(),
                id: (*id).clone(),
            })
        })
        .cloned()
        .collect();
    let (ordered_ids, cyclic_ids) = topo_and_cyclic_types(package, &selected_ids);
    let mut type_imports = BTreeSet::new();
    if !ordered_ids.is_empty() {
        type_imports.insert("Codec");
    }
    for id in &ordered_ids {
        let definition = &package.types()[id];
        match definition {
            TypeDefinition::Model(fields) => {
                for field in fields.values() {
                    collect_generated_type_imports(
                        &field.ty,
                        TypeVariant::Output,
                        &mut type_imports,
                    );
                    collect_generated_type_imports(
                        &field.ty,
                        TypeVariant::Input,
                        &mut type_imports,
                    );
                }
            }
            TypeDefinition::Alias(expr) => {
                collect_generated_type_imports(expr, TypeVariant::Output, &mut type_imports);
                if has_distinct_input_type(graph, expr, &mut BTreeSet::new()) {
                    collect_generated_type_imports(expr, TypeVariant::Input, &mut type_imports);
                }
            }
            TypeDefinition::Enum(_) => {}
        }
    }
    let mut lines = Vec::new();
    if !ordered_ids.is_empty() {
        lines.push("import { codecs } from \"@oatscenter/trellis/generated\";".to_owned());
    }
    if !type_imports.is_empty() {
        let names = type_imports.into_iter().collect::<Vec<_>>().join(", ");
        lines.push(format!(
            "import type {{ {names} }} from \"@oatscenter/trellis/generated\";"
        ));
    }
    for dependency in ordered_ids
        .iter()
        .flat_map(|id| type_definition_refs(&package.types()[id]))
        .filter(|reference| reference.package.as_str() != package.identity().as_str())
        .map(|reference| reference.package.as_str())
        .collect::<BTreeSet<_>>()
    {
        lines.push(format!(
            "import * as {} from \"./{}.js\";",
            module_alias(&modules[dependency]),
            modules[dependency]
        ));
    }
    lines.push(String::new());
    for id in &ordered_ids {
        let definition = &package.types()[id];
        let name = id.as_str();
        let doc = js_doc(
            &type_documentation(graph, package.identity(), name, definition),
            "",
        );
        let input_name = local_input_type_name(package, name);
        let distinct_input = match definition {
            TypeDefinition::Model(_) => true,
            TypeDefinition::Enum(_) => false,
            TypeDefinition::Alias(expr) => {
                has_distinct_input_type(graph, expr, &mut BTreeSet::new())
            }
        };
        match definition {
            TypeDefinition::Model(fields) => {
                if distinct_input {
                    lines.push(format!(
                        "{doc}export type {input_name} = {};",
                        render_model_body(
                            graph,
                            package,
                            name,
                            fields,
                            modules,
                            TypeVariant::Input,
                        )
                    ));
                }
                lines.push(format!(
                    "{doc}export interface {name} {}",
                    render_model_body(graph, package, name, fields, modules, TypeVariant::Output,)
                ));
            }
            TypeDefinition::Enum(values) => {
                lines.push(format!(
                    "{doc}export type {name} = {} | (string & {{ readonly __openEnum?: never }});",
                    values
                        .iter()
                        .map(|value| js_string(value))
                        .collect::<Vec<_>>()
                        .join(" | ")
                ));
            }
            TypeDefinition::Alias(expr) => {
                if distinct_input {
                    lines.push(format!(
                        "{doc}export type {input_name} = {};",
                        render_type_expression(
                            graph,
                            expr,
                            package.identity().as_str(),
                            modules,
                            TypeVariant::Input,
                        )
                    ));
                }
                lines.push(format!(
                    "{doc}export type {name} = {};",
                    render_type_expression(
                        graph,
                        expr,
                        package.identity().as_str(),
                        modules,
                        TypeVariant::Output,
                    )
                ));
            }
        }
        let codec_type = if distinct_input {
            format!("Codec<{name}, {input_name}>")
        } else {
            format!("Codec<{name}>")
        };
        let codec_body =
            render_codec_definition(definition, package.identity().as_str(), own_module, modules);
        if cyclic_ids.contains(id) {
            lines.push(format!(
                "export const {name}Codec: {codec_type} = /* @__PURE__ */ codecs.recursive(() => {codec_body});"
            ));
        } else {
            lines.push(format!(
                "export const {name}Codec: {codec_type} = /* @__PURE__ */ {codec_body};"
            ));
        }
        lines.push(String::new());
    }
    if ordered_ids.is_empty() {
        lines.push("export {};".to_owned());
    }
    format!("{}\n", lines.join("\n"))
}

fn render_type_exports(
    graph: &PackageGraph,
    types: &BTreeSet<TypeRef>,
    internal_prefix: &str,
    modules: &BTreeMap<String, String>,
) -> String {
    let export_names = barrel_export_names(types);
    let mut taken_exports: BTreeSet<String> = export_names.values().cloned().collect();
    // Reserve every non-colliding default `{exported}Input` alias first so a
    // fallback `{exported}StrictInput` for another type can never steal an
    // existing type's default input export name.
    let mut default_input_exports: BTreeMap<&TypeRef, String> = BTreeMap::new();
    for reference in types {
        if type_ref_has_distinct_input(graph, reference) {
            let base = format!("{}Input", export_names[reference]);
            if !taken_exports.contains(&base) {
                taken_exports.insert(base.clone());
                default_input_exports.insert(reference, base);
            }
        }
    }
    let mut output = String::new();
    for reference in types {
        let path = format!(
            "{internal_prefix}{}.js",
            modules[reference.package.as_str()]
        );
        let exported = &export_names[reference];
        let distinct_input = type_ref_has_distinct_input(graph, reference);
        let input_export = if distinct_input {
            let chosen = if let Some(base) = default_input_exports.get(reference) {
                base.clone()
            } else {
                let strict = format!("{exported}StrictInput");
                let allocated = if !taken_exports.contains(&strict) {
                    strict
                } else {
                    let mut n = 2usize;
                    loop {
                        let candidate = format!("{exported}StrictInput{n}");
                        if !taken_exports.contains(&candidate) {
                            break candidate;
                        }
                        n += 1;
                    }
                };
                taken_exports.insert(allocated.clone());
                allocated
            };
            Some((package_input_type_name(graph, reference), chosen))
        } else {
            None
        };
        if exported == reference.id.as_str() {
            if let Some((local_input, export_input)) = input_export {
                if local_input == export_input {
                    writeln!(
                        output,
                        "export type {{ {}, {} }} from {};",
                        reference.id,
                        local_input,
                        js_string(&path)
                    )
                    .unwrap();
                } else {
                    writeln!(
                        output,
                        "export type {{ {}, {} as {} }} from {};",
                        reference.id,
                        local_input,
                        export_input,
                        js_string(&path)
                    )
                    .unwrap();
                }
            } else {
                writeln!(
                    output,
                    "export type {{ {} }} from {};",
                    reference.id,
                    js_string(&path)
                )
                .unwrap();
            }
            writeln!(
                output,
                "export {{ {}Codec }} from {};",
                reference.id,
                js_string(&path)
            )
            .unwrap();
        } else {
            if let Some((local_input, export_input)) = input_export {
                writeln!(
                    output,
                    "export type {{ {} as {}, {} as {} }} from {};",
                    reference.id,
                    exported,
                    local_input,
                    export_input,
                    js_string(&path)
                )
                .unwrap();
            } else {
                writeln!(
                    output,
                    "export type {{ {} as {} }} from {};",
                    reference.id,
                    exported,
                    js_string(&path)
                )
                .unwrap();
            }
            writeln!(
                output,
                "export {{ {}Codec as {}Codec }} from {};",
                reference.id,
                exported,
                js_string(&path)
            )
            .unwrap();
        }
    }
    if output.is_empty() {
        output.push_str("export {};\n");
    }
    output
}

fn type_definition_refs(definition: &TypeDefinition) -> Vec<&TypeRef> {
    let mut refs = Vec::new();
    match definition {
        TypeDefinition::Model(fields) => {
            for field in fields.values() {
                expression_refs(&field.ty, &mut refs);
            }
        }
        TypeDefinition::Alias(value) => expression_refs(value, &mut refs),
        TypeDefinition::Enum(_) => {}
    }
    refs
}

fn expression_refs<'a>(value: &'a TypeExpression, refs: &mut Vec<&'a TypeRef>) {
    match value {
        TypeExpression::Named(reference) => refs.push(reference),
        TypeExpression::List(value, _)
        | TypeExpression::Map(value)
        | TypeExpression::Nullable(value)
        | TypeExpression::CursorPage(value) => expression_refs(value, refs),
        TypeExpression::Primitive(_, _) | TypeExpression::CursorQuery => {}
    }
}

fn render_model_body(
    graph: &PackageGraph,
    semantic: &SemanticPackage,
    model: &str,
    fields: &BTreeMap<String, trellis_idl::ModelField>,
    modules: &BTreeMap<String, String>,
    variant: TypeVariant,
) -> String {
    let package = semantic.identity().as_str();
    let mut output = String::from("{\n");
    for (name, field) in fields {
        writeln!(
            output,
            "{}  readonly {}{}: {};",
            js_doc(
                &field_documentation(graph, semantic.identity(), model, name, field),
                "  "
            ),
            property_name(name),
            if field.optional { "?" } else { "" },
            render_type_expression(graph, &field.ty, package, modules, variant)
        )
        .unwrap();
    }
    if variant == TypeVariant::Output {
        output.push_str("  readonly [key: string]: unknown;\n");
    }
    output.push('}');
    output
}

fn render_type_expression(
    graph: &PackageGraph,
    value: &TypeExpression,
    package: &str,
    modules: &BTreeMap<String, String>,
    variant: TypeVariant,
) -> String {
    match value {
        TypeExpression::Primitive(value, _) => match value {
            Primitive::String => "string".into(),
            Primitive::Bool => "boolean".into(),
            Primitive::Int32 | Primitive::Uint32 | Primitive::Number => "number".into(),
            Primitive::Int64 | Primitive::Uint64 => "bigint".into(),
            Primitive::Bytes => "Uint8Array".into(),
            Primitive::Timestamp => "Timestamp".into(),
            Primitive::Ulid => "Ulid".into(),
            Primitive::BareUlid => "BareUlid".into(),
            Primitive::Json => "JsonValue".into(),
        },
        TypeExpression::Named(reference) => {
            let local_name =
                if variant == TypeVariant::Input && type_ref_has_distinct_input(graph, reference) {
                    package_input_type_name(graph, reference)
                } else {
                    reference.id.as_str().to_owned()
                };
            if reference.package.as_str() == package {
                local_name
            } else {
                format!(
                    "{}.{}",
                    module_alias(&modules[reference.package.as_str()]),
                    local_name
                )
            }
        }
        TypeExpression::List(value, _) => {
            let inner = render_type_expression(graph, value, package, modules, variant);
            match variant {
                TypeVariant::Input => format!("readonly ({inner})[]"),
                TypeVariant::Output => format!("Array<{inner}>"),
            }
        }
        TypeExpression::Map(value) => {
            let inner = render_type_expression(graph, value, package, modules, variant);
            match variant {
                TypeVariant::Input => format!("Readonly<Record<string, {inner}>>"),
                TypeVariant::Output => format!("Record<string, {inner}>"),
            }
        }
        TypeExpression::Nullable(value) => {
            format!(
                "{} | null",
                render_type_expression(graph, value, package, modules, variant)
            )
        }
        TypeExpression::CursorQuery => match variant {
            TypeVariant::Input => "CursorQueryInput".into(),
            TypeVariant::Output => "CursorQuery".into(),
        },
        TypeExpression::CursorPage(value) => {
            let inner = render_type_expression(graph, value, package, modules, variant);
            match variant {
                TypeVariant::Input => format!("CursorPageInput<{inner}>"),
                TypeVariant::Output => format!("CursorPage<{inner}>"),
            }
        }
    }
}

fn render_codec_definition(
    definition: &TypeDefinition,
    package: &str,
    own_module: &str,
    modules: &BTreeMap<String, String>,
) -> String {
    match definition {
        TypeDefinition::Model(fields) => format!(
            "codecs.model({{ {} }})",
            fields
                .iter()
                .map(|(name, field)| format!(
                    "{}: {}",
                    property_name(name),
                    if field.optional {
                        format!(
                            "codecs.optional({})",
                            render_codec_expression(&field.ty, package, own_module, modules)
                        )
                    } else {
                        render_codec_expression(&field.ty, package, own_module, modules)
                    }
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        TypeDefinition::Enum(values) => format!(
            "codecs.openEnum([{}] as const)",
            values
                .iter()
                .map(|value| js_string(value))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        TypeDefinition::Alias(value) => {
            render_codec_expression(value, package, own_module, modules)
        }
    }
}

fn render_codec_expression(
    value: &TypeExpression,
    package: &str,
    own_module: &str,
    modules: &BTreeMap<String, String>,
) -> String {
    match value {
        TypeExpression::Primitive(value, bounds) => bounded(
            format!(
                "codecs.{}",
                match value {
                    Primitive::String => "string",
                    Primitive::Bool => "bool",
                    Primitive::Int32 => "i32",
                    Primitive::Uint32 => "u32",
                    Primitive::Int64 => "i64",
                    Primitive::Uint64 => "u64",
                    Primitive::Number => "f64",
                    Primitive::Bytes => "bytes",
                    Primitive::Timestamp => "timestamp",
                    Primitive::Ulid => "ulid",
                    Primitive::BareUlid => "bareUlid",
                    Primitive::Json => "json",
                }
            ),
            bounds,
            matches!(value, Primitive::Int64 | Primitive::Uint64),
        ),
        TypeExpression::Named(reference) => {
            let target = &modules[reference.package.as_str()];
            if reference.package.as_str() == package && target == own_module {
                format!("{}Codec", reference.id)
            } else {
                format!("{}.{}Codec", module_alias(target), reference.id)
            }
        }
        TypeExpression::List(value, bounds) => bounded(
            format!(
                "codecs.list({})",
                render_codec_expression(value, package, own_module, modules)
            ),
            bounds,
            false,
        ),
        TypeExpression::Map(value) => format!(
            "codecs.map({})",
            render_codec_expression(value, package, own_module, modules)
        ),
        TypeExpression::Nullable(value) => format!(
            "codecs.nullable({})",
            render_codec_expression(value, package, own_module, modules)
        ),
        TypeExpression::CursorQuery => {
            "codecs.model({ cursor: codecs.optional(codecs.string), limit: \
            codecs.optional(codecs.u32) })"
                .into()
        }
        TypeExpression::CursorPage(value) => format!(
            "codecs.model({{ items: codecs.list({}), page: codecs.model({{ \
            nextCursor: codecs.optional(codecs.string) }}) }})",
            render_codec_expression(value, package, own_module, modules)
        ),
    }
}

/// Wrap a codec with its declared constraints; 64-bit bounds are bigints.
fn bounded(codec: String, bounds: &trellis_idl::Bounds, bigint: bool) -> String {
    let number = |bound: trellis_idl::NumericBound| match bound {
        trellis_idl::NumericBound::Integer(value) if bigint => format!("{value}n"),
        trellis_idl::NumericBound::Integer(value) => value.to_string(),
        trellis_idl::NumericBound::Number(value) => format!("{value:?}"),
    };
    let limits = [
        bounds.min.map(|value| format!("min: {}", number(value))),
        bounds.max.map(|value| format!("max: {}", number(value))),
        bounds.min_count.map(|value| format!("minCount: {value}")),
        bounds.max_count.map(|value| format!("maxCount: {value}")),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    if limits.is_empty() {
        codec
    } else {
        format!("codecs.bounded({codec}, {{ {} }})", limits.join(", "))
    }
}

fn render_api(
    graph: &PackageGraph,
    api: &trellis_idl::ApiDefinition,
    modules: &BTreeMap<String, String>,
) -> Result<String, CodegenTsError> {
    let package = api
        .identity()
        .as_str()
        .rsplit_once('.')
        .map(|(package, _)| package)
        .ok_or_else(|| CodegenTsError::MissingReference(api.identity().to_string()))?;
    let mut lines = vec![if api.errors().is_empty() {
        "import { apiDescriptor } from \"@oatscenter/trellis/generated\";".to_owned()
    } else {
        "import { apiDescriptor, TrellisError } from \"@oatscenter/trellis/generated\";".to_owned()
    }];
    if !api.errors().is_empty() {
        lines.push(
            "import type { DeclaredErrorOptions, SerializableErrorData } from \"@oatscenter/trellis/generated\";"
                .to_owned(),
        );
    }
    for module in modules.values() {
        lines.push(format!(
            "import * as {} from \"../../types/_internal/{module}.js\";",
            module_alias(module)
        ));
    }
    lines.push(String::new());
    for (name, payload_type) in api.errors() {
        let data = format!("{name}Data");
        let qualified = format!("{}::{name}", api.identity());
        let payload = payload_type
            .as_ref()
            .map(|value| format!(" & {}", type_ref(value, package, modules)))
            .unwrap_or_default();
        lines.push(format!(
            "export type {data} = SerializableErrorData & {{ readonly type: {} }}{payload};",
            js_string(&qualified)
        ));
        lines.push(format!(
            "export class {name} extends TrellisError<{data}> {{"
        ));
        lines.push(format!(
            "  static readonly type = {} as const;",
            js_string(&qualified)
        ));
        if let Some(payload) = payload_type {
            let codec = type_codec(payload, package, modules);
            lines.push(format!(
                "  static readonly payloadCodec: typeof {codec} = {codec};"
            ));
        }
        lines.push(format!(
            "  override readonly name = {} as const;",
            js_string(name)
        ));
        // Callers pass only the declared payload; `id`, `type` and trace
        // capture come from the error itself, and the message defaults to the
        // error name.
        let payload_ty = payload_type
            .as_ref()
            .map(|value| type_ref(value, package, modules));
        let payload_value = if payload_ty.is_some() {
            "...this.payload, "
        } else {
            ""
        };
        if let Some(payload_ty) = &payload_ty {
            lines.push(format!("  readonly payload: {payload_ty};"));
            lines.push(format!(
                "  constructor(payload: {payload_ty}, options: DeclaredErrorOptions = {{}}) {{"
            ));
        } else {
            lines.push("  constructor(options: DeclaredErrorOptions = {}) {".into());
        }
        lines.push(format!(
            "    const {{ message, ...rest }} = options; super(message ?? {}, rest);",
            js_string(name)
        ));
        if payload_ty.is_some() {
            lines.push("    this.payload = payload;".into());
        }
        lines.push("  }".into());
        lines.push(format!(
            "  get data(): {data} {{ return {{ {payload_value}...this.baseSerializable(), type: {name}.type }} as {data}; }}"
        ));
        let options = "{ id: error.id, message: error.message, \
            ...(error.context !== undefined ? { context: error.context } : {}), \
            ...(error.traceId !== undefined ? { traceId: error.traceId } : {}) }";
        lines.push(if payload_ty.is_some() {
            format!(
                "  static fromSerializable(data: unknown): {name} {{ const error = data \
                as SerializableErrorData; return new {name}({name}.payloadCodec.decode(data), {options}); }}"
            )
        } else {
            format!(
                "  static fromSerializable(data: unknown): {name} {{ const error = data \
                as SerializableErrorData; return new {name}({options}); }}"
            )
        });
        lines.push(format!(
            "  override toSerializable(): {data} {{ return this.data; }}"
        ));
        lines.push("}".into());
        lines.push(String::new());
    }
    for (id, action) in api.actions() {
        let base = action_type_base(id);
        match action {
            ActionDefinition::Rpc { input, output, .. } => {
                lines.push(format!(
                    "export type {base}Input = {};",
                    type_ref_variant(graph, input, package, modules, TypeVariant::Input)
                ));
                lines.push(format!(
                    "export type {base}Output = {};",
                    type_ref(output, package, modules)
                ));
            }
            ActionDefinition::Operation {
                input,
                output,
                progress,
                update,
                signals,
                ..
            } => {
                lines.push(format!(
                    "export type {base}Input = {};",
                    type_ref_variant(graph, input, package, modules, TypeVariant::Input)
                ));
                lines.push(format!(
                    "export type {base}Output = {};",
                    type_ref(output, package, modules)
                ));
                if let Some(progress) = progress {
                    lines.push(format!(
                        "export type {base}Progress = {};",
                        type_ref(progress, package, modules)
                    ));
                }
                // The live update channel reuses the progress schema when no
                // dedicated update schema is declared, preserving existing contracts.
                if let Some(update) = update {
                    lines.push(format!(
                        "export type {base}Update = {};",
                        type_ref(update, package, modules)
                    ));
                } else if let Some(progress) = progress {
                    lines.push(format!(
                        "export type {base}Update = {};",
                        type_ref(progress, package, modules)
                    ));
                }
                for (name, ty) in signals {
                    lines.push(format!(
                        "export type {base}{}Signal = {};",
                        pascal(name),
                        type_ref_variant(graph, ty, package, modules, TypeVariant::Input)
                    ));
                }
            }
            ActionDefinition::Event { payload, .. } => {
                lines.push(format!(
                    "export type {base}Event = {};",
                    type_ref(payload, package, modules)
                ));
            }
            ActionDefinition::Live { input, event } => {
                lines.push(format!(
                    "export type {base}Input = {};",
                    type_ref_variant(graph, input, package, modules, TypeVariant::Input)
                ));
                lines.push(format!(
                    "export type {base}Event = {};",
                    type_ref(event, package, modules)
                ));
            }
        }
    }
    lines.push(String::new());
    lines.push("const __api: {".into());
    lines.push(format!(
        "  readonly identity: {};",
        js_string(api.identity().as_str())
    ));
    lines.push("  readonly actions: {".into());
    for (id, action) in api.actions() {
        lines.push(format!(
            "{}    readonly {}: {};",
            js_doc(&action_documentation(graph, api, id, action), "    "),
            js_string(&descriptor_name(id)),
            render_action_type(api, action, id, package, modules)
        ));
    }
    lines.push("  };".into());
    lines.push("} = /* @__PURE__ */ apiDescriptor({".into());
    lines.push(format!(
        "  identity: {},",
        js_string(api.identity().as_str())
    ));
    lines.push("  actions: {".into());
    for (id, action) in api.actions() {
        lines.push(format!(
            "    {}: {},",
            js_string(&descriptor_name(id)),
            render_action(api, action, id, package, modules)
        ));
    }
    lines.push("  },".into());
    lines.push("});".into());
    lines.push(format!(
        "{}export const API: typeof __api = __api;",
        js_doc(&api_documentation(api), "")
    ));
    lines.push(format!(
        "export const API_DIGEST = {} as const;",
        js_string(&trellis_idl::api_digest(graph, api.identity()).map_err(idl_error)?)
    ));
    lines.push(String::new());
    Ok(lines.join("\n"))
}

fn render_action(
    api: &trellis_idl::ApiDefinition,
    action: &ActionDefinition,
    id: &ActionId,
    package: &str,
    modules: &BTreeMap<String, String>,
) -> String {
    let descriptor = js_string(&descriptor_name(id));
    let subject = js_string(match id.kind {
        ActionKind::Rpc => &api.subjects().rpc[&id.name],
        ActionKind::Operation => &api.subjects().operations[&id.name],
        ActionKind::Event => &api.subjects().events[&id.name].template,
        ActionKind::Live => &api.subjects().lives[&id.name],
    });
    match action {
        ActionDefinition::Rpc {
            input,
            output,
            errors,
            download,
            pagination,
        } => format!(
            "{{ kind: \"rpc\", descriptorName: {descriptor}, subject: {subject}, \
            input: {}, output: {}, errors: [{}], download: {download}, pagination: \
            {} }}",
            type_codec(input, package, modules),
            type_codec(output, package, modules),
            errors
                .iter()
                .map(|error| error.to_owned())
                .collect::<Vec<_>>()
                .join(", "),
            if pagination.is_some() {
                "\"cursor\""
            } else {
                "undefined"
            }
        ),
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            errors,
            signals,
            upload,
            stream,
        } => format!(
            "{{ kind: \"operation\", descriptorName: {descriptor}, subject: {subject}, \
            input: {}, output: {}, progress: {}, update: {}, errors: [{}], \
            signals: {{ {} }}, upload: {upload}, stream: {stream} }}",
            type_codec(input, package, modules),
            type_codec(output, package, modules),
            progress
                .as_ref()
                .map(|value| type_codec(value, package, modules))
                .unwrap_or_else(|| "undefined".into()),
            update
                .as_ref()
                .or(progress.as_ref())
                .map(|value| type_codec(value, package, modules))
                .unwrap_or_else(|| "undefined".into()),
            errors
                .iter()
                .map(|error| error.to_owned())
                .collect::<Vec<_>>()
                .join(", "),
            signals
                .iter()
                .map(|(name, ty)| format!(
                    "{}: {}",
                    property_name(name),
                    type_codec(ty, package, modules)
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ActionDefinition::Event {
            payload,
            parameters,
        } => format!(
            "{{ kind: \"event\", descriptorName: {descriptor}, subject: {subject}, \
            payload: {}, parameters: {} }}",
            type_codec(payload, package, modules),
            serde_json::to_string(parameters).expect("event parameters")
        ),
        ActionDefinition::Live { input, event } => format!(
            "{{ kind: \"live\", descriptorName: {descriptor}, subject: {subject}, \
            input: {}, event: {} }}",
            type_codec(input, package, modules),
            type_codec(event, package, modules)
        ),
    }
}

fn render_action_type(
    api: &trellis_idl::ApiDefinition,
    action: &ActionDefinition,
    id: &ActionId,
    package: &str,
    modules: &BTreeMap<String, String>,
) -> String {
    let common = format!(
        "readonly kind: {}; readonly descriptorName: {}; readonly subject: {}",
        js_string(match id.kind {
            ActionKind::Rpc => "rpc",
            ActionKind::Operation => "operation",
            ActionKind::Event => "event",
            ActionKind::Live => "live",
        }),
        js_string(&descriptor_name(id)),
        js_string(match id.kind {
            ActionKind::Rpc => &api.subjects().rpc[&id.name],
            ActionKind::Operation => &api.subjects().operations[&id.name],
            ActionKind::Event => &api.subjects().events[&id.name].template,
            ActionKind::Live => &api.subjects().lives[&id.name],
        })
    );
    match action {
        ActionDefinition::Rpc {
            input,
            output,
            errors,
            download,
            pagination,
        } => format!(
            "{{ {common}; readonly input: typeof {}; readonly output: typeof {}; \
            readonly errors: readonly [{}]; readonly download: {download}; \
            readonly pagination: {} }}",
            type_codec(input, package, modules),
            type_codec(output, package, modules),
            errors
                .iter()
                .map(|error| format!("typeof {error}"))
                .collect::<Vec<_>>()
                .join(", "),
            if pagination.is_some() {
                "\"cursor\""
            } else {
                "undefined"
            }
        ),
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            errors,
            signals,
            upload,
            stream,
        } => format!(
            "{{ {common}; readonly input: typeof {}; readonly output: typeof {}; \
            readonly progress: {}; readonly update: {}; readonly errors: readonly \
            [{}]; readonly signals: {{ {} }}; readonly upload: {upload}; readonly \
            stream: {stream} }}",
            type_codec(input, package, modules),
            type_codec(output, package, modules),
            progress
                .as_ref()
                .map(|value| format!("typeof {}", type_codec(value, package, modules)))
                .unwrap_or_else(|| "undefined".into()),
            update
                .as_ref()
                .or(progress.as_ref())
                .map(|value| format!("typeof {}", type_codec(value, package, modules)))
                .unwrap_or_else(|| "undefined".into()),
            errors
                .iter()
                .map(|error| format!("typeof {error}"))
                .collect::<Vec<_>>()
                .join(", "),
            signals
                .iter()
                .map(|(name, ty)| format!(
                    "readonly {}: typeof {}",
                    property_name(name),
                    type_codec(ty, package, modules)
                ))
                .collect::<Vec<_>>()
                .join("; ")
        ),
        ActionDefinition::Event {
            payload,
            parameters,
        } => format!(
            "{{ {common}; readonly payload: typeof {}; readonly parameters: readonly {} }}",
            type_codec(payload, package, modules),
            render_string_matrix_type(parameters)
        ),
        ActionDefinition::Live { input, event } => format!(
            "{{ {common}; readonly input: typeof {}; readonly event: typeof {} }}",
            type_codec(input, package, modules),
            type_codec(event, package, modules)
        ),
    }
}

fn render_string_matrix_type(values: &[Vec<String>]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(|path| format!(
                "readonly [{}]",
                path.iter()
                    .map(|part| js_string(part))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn app_module_name(package: &SemanticPackage, request: &AppRequestDefinition) -> String {
    request
        .identity()
        .as_str()
        .strip_prefix(&format!("{}.", package.identity()))
        .expect("request belongs to package")
        .replace('.', "_")
}

fn render_app_request(
    graph: &PackageGraph,
    request: &AppRequestDefinition,
    modules: &BTreeMap<String, String>,
) -> Result<String, CodegenTsError> {
    let mut uses = request.uses().clone();
    if !request.states().is_empty() {
        let (id, api) = graph
            .packages()
            .values()
            .flat_map(|package| package.apis())
            .find(|(id, _)| id.as_str() == "trellis.state@v1")
            .ok_or_else(|| {
                CodegenTsError::Idl("app State requires the trellis.state@v1 dependency".into())
            })?;
        let selection =
            uses.entry(id.clone())
                .or_insert_with(|| trellis_idl::InteractionSelection {
                    api: id.clone(),
                    actions: BTreeSet::new(),
                    required_capabilities: BTreeSet::new(),
                    optional_capabilities: BTreeSet::new(),
                });
        for (id, capability) in api.capabilities() {
            if ["values.read", "values.write", "values.delete"]
                .contains(&trellis_idl::capability_name(id.as_str()))
            {
                selection.required_capabilities.insert(id.clone());
                selection.optional_capabilities.remove(id);
                selection.actions.extend(capability.allows.iter().cloned());
            }
        }
    }
    let mut lines = vec![
        "import type { AppRequestDescriptor } from \"@oatscenter/trellis/generated\";".to_owned(),
    ];
    if !request.config().is_empty() {
        let mut config_type_imports = BTreeSet::new();
        for field in request.config().values() {
            collect_generated_type_imports(
                &field.ty,
                TypeVariant::Output,
                &mut config_type_imports,
            );
        }
        if !config_type_imports.is_empty() {
            let names = config_type_imports
                .into_iter()
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!(
                "import type {{ {names} }} from \"@oatscenter/trellis/generated\";"
            ));
        }
        lines.push("import { codecs } from \"@oatscenter/trellis/generated\";".to_owned());
        lines.push("import { packageEvidence } from \"../../_internal/evidence.js\";".to_owned());
    }
    let api_modules = api_modules(graph, &reachable_apis(graph));
    let mut aliases = BTreeMap::new();
    for (index, id) in uses.keys().enumerate() {
        let alias = format!("Api{index}");
        lines.push(format!(
            "import * as {alias} from \"../../apis/{}/mod.js\";",
            api_modules[id.as_str()]
        ));
        aliases.insert(id, alias);
    }
    for module in modules.values() {
        lines.push(format!(
            "import * as {} from \"../../types/_internal/{module}.js\";",
            module_alias(module)
        ));
    }
    let kind = match request.kind() {
        AppKind::Browser => "browser",
        AppKind::Native => "native",
    };
    let required = uses
        .values()
        .flat_map(|selection| &selection.required_capabilities)
        .collect::<BTreeSet<_>>();
    let optional = uses
        .values()
        .flat_map(|selection| &selection.optional_capabilities)
        .collect::<BTreeSet<_>>();
    let required = required
        .iter()
        .map(|id| js_string(id.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let optional = optional
        .iter()
        .map(|id| js_string(id.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let mut use_types = Vec::new();
    let mut use_values = Vec::new();
    let action_names =
        facade_action_names(graph, uses.keys(), &api_modules, CALLER_RESERVED_NAMES)?;
    let mut name_types = Vec::new();
    let mut name_values = Vec::new();
    let mut names = BTreeMap::new();
    for (id, selection) in &uses {
        let api = find_api(graph, id)?;
        let mut action_types = Vec::new();
        let mut action_values = Vec::new();
        for selected in &selection.actions {
            let required = selection.required_capabilities.iter().any(|capability| {
                api.selection_allows(capability)
                    .is_some_and(|allows| allows.contains(selected))
            });
            // An authority carries a group's members, so a selected group
            // contributes itself and the members that allow this action.
            let alternatives = if required {
                String::new()
            } else {
                selection
                    .optional_capabilities
                    .iter()
                    .filter(|capability| {
                        api.selection_allows(capability)
                            .is_some_and(|allows| allows.contains(selected))
                    })
                    .flat_map(|capability| {
                        let mut ids = api.members(capability).unwrap_or_default();
                        ids.retain(|member| api.capabilities()[*member].allows.contains(selected));
                        ids.push(capability);
                        ids
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(|id| js_string(id.as_str()))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let descriptor = js_string(&descriptor_name(&selected.action));
            let key = js_string(&format!(
                "{}:{}",
                id.as_str(),
                descriptor_name(&selected.action)
            ));
            let full_key = format!("{}:{}", id.as_str(), descriptor_name(&selected.action));
            let name = action_names[&full_key].clone();
            if names.insert(full_key, name.clone()).is_none() {
                name_types.push(format!("readonly [{key}]: {};", js_string(&name)));
                name_values.push(format!("[{key}]: {}", js_string(&name)));
            }
            let direction = js_string(direction(selected.direction));
            action_types.push(format!(
                "{{ readonly descriptorName: {descriptor}; readonly direction: \
                {direction}; readonly optionalCapabilities: readonly [{alternatives}] \
                }}"
            ));
            action_values.push(format!(
                "{{ descriptorName: {descriptor}, direction: {direction}, \
                optionalCapabilities: [{alternatives}] }}"
            ));
        }
        let optional = selection
            .optional_capabilities
            .iter()
            .map(|id| js_string(id.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        use_types.push(format!(
            "{{ readonly api: typeof {}.API; readonly actions: readonly [{}]; \
            readonly optionalCapabilities: readonly [{optional}] }}",
            aliases[id],
            action_types.join(", ")
        ));
        use_values.push(format!(
            "{{ api: {}.API, actions: [{}], optionalCapabilities: [{optional}] }}",
            aliases[id],
            action_values.join(", ")
        ));
    }
    lines.push(render_method_docs(graph, &BTreeSet::new(), &uses, &names)?);
    lines.push(
        "/** Developer selections and local State codecs; never principal \
        installation evidence. */"
            .into(),
    );
    lines.push(format!(
        "export const request: AppRequestDescriptor & {{ readonly id: {}; \
        readonly kind: {}; readonly requiredCapabilities: readonly \
        [{required}]; readonly optionalCapabilities: readonly [{optional}]; \
        readonly uses: readonly [{}]; readonly actionNames: {{ {} }}; readonly \
        __runtimeTypes?: {{ readonly methods: __Methods }}; readonly \
        states: {{",
        js_string(request.identity().as_str()),
        js_string(kind),
        use_types.join(", "),
        name_types.join(" ")
    ));
    for (name, state) in request.states() {
        lines.push(format!(
            "readonly {}: {} & {{ readonly registration: {{ readonly \
            representation: {{ readonly version: number; readonly schema: \
            Uint8Array }}; readonly accepts: readonly {{ readonly version: number; \
            readonly schema: Uint8Array }}[] }} }};",
            property_name(name.as_str()),
            render_resource_type(state, modules)
        ));
    }
    lines.push("}; readonly config: {".into());
    for (name, field) in request.config() {
        lines.push(format!(
            "readonly {}: {{ readonly codec: {{ decode(value: unknown): {}; }}; \
            readonly required: false; readonly secret: false; readonly restart: {}; }};",
            property_name(name),
            render_type_expression(graph, &field.ty, "", modules, TypeVariant::Output),
            field.restart
        ));
    }
    lines.push(format!(
        "}} }} = {{ id: {}, kind: {}, requiredCapabilities: [{required}], \
        optionalCapabilities: [{optional}], uses: [{}], actionNames: {{ {} }}, \
        states: {{",
        js_string(request.identity().as_str()),
        js_string(kind),
        use_values.join(", "),
        name_values.join(", ")
    ));
    for (name, state) in request.states() {
        let ResourceDefinition::State {
            schema,
            version,
            accepts,
            ..
        } = state
        else {
            continue;
        };
        let representations = std::iter::once((*version, schema))
            .chain(accepts.iter().map(|old| (old.version, &old.ty)))
            .map(|(version, ty)| {
                let schema = trellis_idl::json_schema(graph, ty)
                    .map_err(|error| CodegenTsError::Idl(error.to_string()))?;
                Ok(format!(
                    "{{ version: {version}, schema: new TextEncoder().encode({}) }}",
                    js_string(&schema.to_string())
                ))
            })
            .collect::<Result<Vec<_>, CodegenTsError>>()?;
        lines.push(format!(
            "{}: {{ ...{}, registration: {{ representation: {}, accepts: [{}] }} }},",
            property_name(name.as_str()),
            render_resource(state, modules),
            representations[0],
            representations[1..].join(", ")
        ));
    }
    lines.push("}, config: {".into());
    for (name, field) in request.config() {
        lines.push(format!(
            "{}: {{ codec: {}, required: false, secret: false, restart: {} }},",
            property_name(name),
            render_codec_expression(&field.ty, "", "", modules),
            field.restart
        ));
    }
    if request.config().is_empty() {
        lines.push("} };".into());
    } else {
        // An administrator attaches this evidence to the app's client so Auth
        // can check its settings.
        lines.push("}, packageEvidence };".into());
    }
    lines.push("export type Request = typeof request;\nexport default request;\n".into());
    Ok(lines.join("\n"))
}

/// A type whose members carry each action's documentation under the flat
/// method names the SDK facades expose (`ordersGet`, `handleOrdersGet`,
/// `publishChanged`, `onChanged`). The facades build those names with key
/// remapping, which drops JSDoc, so they intersect this type back in. Members
/// are `unknown`, which leaves the facade's own signatures unchanged; actions
/// without documentation get no member.
fn render_method_docs(
    graph: &PackageGraph,
    implements: &BTreeSet<trellis_idl::ApiId>,
    uses: &BTreeMap<trellis_idl::ApiId, trellis_idl::InteractionSelection>,
    names: &BTreeMap<String, String>,
) -> Result<String, CodegenTsError> {
    // Each documented action's PascalCase surface name and its paragraphs.
    let documented = |api: &trellis_idl::ApiDefinition,
                      id: &ActionId|
     -> Result<Option<(String, Vec<String>)>, CodegenTsError> {
        let action = api
            .actions()
            .get(id)
            .ok_or_else(|| CodegenTsError::MissingReference(descriptor_name(id)))?;
        let docs = action_documentation(graph, api, id, action);
        let name = &names[&format!("{}:{}", api.identity().as_str(), descriptor_name(id))];
        Ok((!docs.is_empty()).then(|| (surface_pascal(name), docs)))
    };
    let mut methods = BTreeMap::new();
    for id in implements {
        let api = find_api(graph, id)?;
        for action in api.actions().keys() {
            if let Some((name, docs)) = documented(api, action)? {
                if action.kind == ActionKind::Event {
                    methods.insert(format!("publish{name}"), docs.clone());
                    methods.insert(format!("on{name}"), docs);
                } else {
                    methods.insert(format!("handle{name}"), docs);
                }
            }
        }
    }
    for (id, selection) in uses {
        let api = find_api(graph, id)?;
        for selected in &selection.actions {
            if let Some((name, docs)) = documented(api, &selected.action)? {
                let method = match (&selected.action.kind, &selected.direction) {
                    (ActionKind::Event, InteractionDirection::Publish) => format!("publish{name}"),
                    (ActionKind::Event, _) => format!("on{name}"),
                    // Surface names are ASCII, so the first byte is a character.
                    _ => {
                        name.get(..1).unwrap_or_default().to_ascii_lowercase()
                            + name.get(1..).unwrap_or_default()
                    }
                };
                methods.entry(method).or_insert(docs);
            }
        }
    }
    let mut lines = vec!["type __Methods = {".to_owned()];
    for (method, docs) in methods {
        lines.push(format!(
            "{}  readonly {}: unknown;",
            js_doc(&docs, "  "),
            property_name(&method)
        ));
    }
    lines.push("};".into());
    Ok(lines.join("\n"))
}

/// The acronym-aware PascalCase identifier the SDK derives from a generated
/// action name (`participant_runtime/surface_names.ts`): `orders.Get` becomes
/// `OrdersGet`, `getHTTPStatus` becomes `GetHttpStatus`.
fn surface_pascal(value: &str) -> String {
    let chars = value.chars().collect::<Vec<_>>();
    let mut snake = String::new();
    let mut previous_was_separator = false;
    for (index, &character) in chars.iter().enumerate() {
        if character.is_ascii_alphanumeric() {
            let previous = index.checked_sub(1).map(|index| chars[index]);
            let next = chars.get(index + 1);
            if character.is_ascii_uppercase()
                && !snake.is_empty()
                && !previous_was_separator
                && (previous
                    .is_some_and(|value| value.is_ascii_lowercase() || value.is_ascii_digit())
                    || next.is_some_and(|value| value.is_ascii_lowercase()))
            {
                snake.push('_');
            }
            snake.push(character.to_ascii_lowercase());
            previous_was_separator = false;
        } else if !snake.is_empty() && !previous_was_separator {
            snake.push('_');
            previous_was_separator = true;
        }
    }
    snake
        .split('_')
        .filter(|word| !word.is_empty())
        .map(|word| word[..1].to_ascii_uppercase() + &word[1..])
        .collect()
}

fn render_participant_tree(
    graph: &PackageGraph,
    package: &SemanticPackage,
    participant: &ParticipantDefinition,
    directory: PathBuf,
    modules: &BTreeMap<String, String>,
    participant_types: &BTreeMap<&trellis_idl::ParticipantId, BTreeSet<TypeRef>>,
    sources: &mut Vec<GeneratedTsSource>,
) -> Result<(), CodegenTsError> {
    let private_types = participant_types
        .get(participant.identity())
        .expect("participant type closure");
    sources.push(GeneratedTsSource {
        path: directory.join("types.ts"),
        contents: render_type_exports(graph, private_types, "../../types/_internal/", modules),
    });
    sources.push(GeneratedTsSource {
        path: directory.join("mod.ts"),
        contents: render_participant(graph, package, participant, modules)?,
    });
    Ok(())
}

fn render_participant(
    graph: &PackageGraph,
    package: &SemanticPackage,
    participant: &ParticipantDefinition,
    modules: &BTreeMap<String, String>,
) -> Result<String, CodegenTsError> {
    let mut uses = participant.uses().clone();
    if participant.kind() == ParticipantKind::Device
        && participant
            .resources()
            .values()
            .any(|resource| matches!(resource, ResourceDefinition::State { .. }))
    {
        let (id, api) = graph
            .packages()
            .values()
            .flat_map(|package| package.apis())
            .find(|(id, _)| id.as_str() == "trellis.state@v1")
            .ok_or_else(|| {
                CodegenTsError::Idl("device State requires the trellis.state@v1 dependency".into())
            })?;
        let selection =
            uses.entry(id.clone())
                .or_insert_with(|| trellis_idl::InteractionSelection {
                    api: id.clone(),
                    actions: BTreeSet::new(),
                    required_capabilities: BTreeSet::new(),
                    optional_capabilities: BTreeSet::new(),
                });
        for (id, capability) in api.capabilities() {
            if ["values.read", "values.write", "values.delete"]
                .contains(&trellis_idl::capability_name(id.as_str()))
            {
                selection.required_capabilities.insert(id.clone());
                selection.optional_capabilities.remove(id);
                selection.actions.extend(
                    capability
                        .allows
                        .iter()
                        .filter(|action| action.action.name != "Register")
                        .cloned(),
                );
            }
        }
    }
    let path = participant
        .identity()
        .as_str()
        .strip_prefix(&format!("{}.", graph.root().as_str()))
        .ok_or_else(|| CodegenTsError::MissingReference(participant.identity().to_string()))?;
    let api_prefix = "../../";
    let types_prefix = "../../";
    let mut lines = vec![if participant.config().is_empty() {
        "import { participantDescriptor } from \"@oatscenter/trellis/generated\";".to_owned()
    } else {
        "import { codecs, participantDescriptor } from \"@oatscenter/trellis/generated\";"
            .to_owned()
    }];
    lines.push(
        "import type { ParticipantJobsFromResources, ParticipantKvFromResources, \
        RuntimeApiFromGenerated } from \"@oatscenter/trellis/generated\";"
            .to_owned(),
    );
    lines.push("import { packageEvidence } from \"../../_internal/evidence.js\";".to_owned());
    lines.push("import * as types from \"./types.js\";".to_owned());
    lines.push("export { types };".to_owned());
    let referenced = participant
        .implements()
        .iter()
        .chain(uses.keys())
        .collect::<BTreeSet<_>>();
    let mut aliases = BTreeMap::new();
    let api_modules = api_modules(graph, &reachable_apis(graph));
    let mut config_type_imports = BTreeSet::new();
    for field in participant.config().values() {
        collect_generated_type_imports(&field.ty, TypeVariant::Output, &mut config_type_imports);
    }
    if !config_type_imports.is_empty() {
        let names = config_type_imports
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!(
            "import type {{ {names} }} from \"@oatscenter/trellis/generated\";"
        ));
    }
    for (index, id) in referenced.iter().enumerate() {
        let api = find_api(graph, id)?;
        let alias = format!("Api{index}");
        lines.push(format!(
            "import * as {alias} from \"{api_prefix}apis/{}/mod.js\";",
            api_modules[api.identity().as_str()]
        ));
        aliases.insert(id.as_str(), alias);
    }
    let reserved = match participant.kind() {
        ParticipantKind::Service => CALLER_RESERVED_NAMES,
        ParticipantKind::Device => DEVICE_CALLER_RESERVED_NAMES,
    };
    let action_names =
        facade_action_names(graph, referenced.iter().copied(), &api_modules, reserved)?;
    for package_id in participant_resource_packages(participant) {
        let module = &modules[package_id];
        lines.push(format!(
            "import * as {} from \"{types_prefix}types/_internal/{module}.js\";",
            module_alias(module)
        ));
    }
    if let Some(companion) = participant.companion() {
        let child = package
            .app_requests()
            .get(&companion.request)
            .ok_or_else(|| CodegenTsError::MissingReference(companion.request.to_string()))?;
        let child_module = app_module_name(package, child);
        lines.push(format!(
            "import * as Companion from \"{api_prefix}apps/{child_module}/mod.js\";"
        ));
        lines.push(format!(
            "export * as {} from \"{api_prefix}apps/{child_module}/mod.js\";",
            child.name()
        ));
    }
    lines.push(String::new());
    lines.push(render_method_docs(
        graph,
        participant.implements(),
        &uses,
        &action_names,
    )?);
    lines.push("type __ActionNames = {".into());
    for (key, name) in &action_names {
        lines.push(format!(
            "  readonly {}: {};",
            js_string(key),
            js_string(name)
        ));
    }
    lines.push("};".into());
    lines.push("type __Resources = {".into());
    for (name, resource) in participant.resources() {
        lines.push(format!(
            "  readonly {}: {};",
            property_name(name.as_str()),
            render_resource_type(resource, modules)
        ));
    }
    lines.push("};".into());
    lines.push("type __ConfigValues = {".into());
    for (name, field) in participant.config() {
        lines.push(format!(
            "{}  readonly {}: {};",
            js_doc(
                &[field.docs.title.clone(), field.docs.description.clone()],
                "  "
            ),
            property_name(name),
            render_type_expression(graph, &field.ty, "", modules, TypeVariant::Output)
        ));
    }
    lines.push("};".into());
    lines.push("const __participant: {".into());
    lines.push("  readonly digest: string;".into());
    lines.push("  readonly requiredCapabilities: readonly string[];".into());
    lines.push("  readonly optionalCapabilities: readonly string[];".into());
    lines.push(format!(
        "  readonly kind: {}; readonly id: {}; readonly identity: {}; readonly path: {};",
        js_string(participant_kind(participant.kind())),
        js_string(participant.identity().as_str()),
        js_string(participant.identity().as_str()),
        js_string(path)
    ));
    lines.push(format!(
        "  readonly implements: readonly [{}];",
        participant
            .implements()
            .iter()
            .map(|id| format!("typeof {}.API", aliases[id.as_str()]))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    let needs = graph.participant_needs(participant.identity());
    lines.push("  readonly uses: readonly [".into());
    for (api, selection) in &uses {
        lines.push(format!(
            "    {{ readonly api: typeof {}.API; readonly actions: readonly [",
            aliases[api.as_str()]
        ));
        for action in &selection.actions {
            let alternatives = needs
                .and_then(|needs| {
                    needs
                        .optional_action_capabilities()
                        .get(&(api.clone(), action.clone()))
                })
                .map(|capabilities| {
                    capabilities
                        .iter()
                        .map(|value| js_string(value.as_str()))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            lines.push(format!(
                "      {{ readonly descriptorName: {}; readonly direction: {}; readonly \
                optionalCapabilities: readonly [{}]; }},",
                js_string(&descriptor_name(&action.action)),
                js_string(direction(action.direction)),
                alternatives
            ));
        }
        lines.push(format!(
            "    ]; readonly optionalCapabilities: readonly [{}]; }},",
            selection
                .optional_capabilities
                .iter()
                .map(|value| js_string(value.as_str()))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    lines.push("  ];".into());
    lines.push("  readonly actionNames: __ActionNames;".into());
    lines.push("  readonly resources: __Resources;".into());
    lines.push("  readonly config: {".into());
    for (name, field) in participant.config() {
        lines.push(format!(
            "{}    readonly {}: {{ readonly codec: {{ decode(value: unknown): {}; }}; \
            readonly required: {}; readonly secret: {}; readonly restart: {}; }};",
            js_doc(
                &[field.docs.title.clone(), field.docs.description.clone()],
                "    "
            ),
            property_name(name),
            render_type_expression(graph, &field.ty, "", modules, TypeVariant::Output),
            field.default.is_none(),
            field.secret,
            field.restart
        ));
    }
    lines.push("  };".into());
    lines.push("  readonly __runtimeTypes?: {".into());
    lines.push(format!(
        "    readonly ownedApi: RuntimeApiFromGenerated<{}, __ActionNames>;",
        type_union(
            participant
                .implements()
                .iter()
                .map(|id| format!("typeof {}.API", aliases[id.as_str()]))
                .collect::<Vec<_>>()
        )
    ));
    lines.push(format!(
        "    readonly api: RuntimeApiFromGenerated<{}, __ActionNames>;",
        type_union(
            referenced
                .iter()
                .map(|id| format!("typeof {}.API", aliases[id.as_str()]))
                .collect::<Vec<_>>()
        )
    ));
    lines.push("    readonly jobs: ParticipantJobsFromResources<__Resources>;".into());
    lines.push("    readonly kv: ParticipantKvFromResources<__Resources>;".into());
    lines.push("    readonly config: __ConfigValues;".into());
    lines.push("    readonly methods: __Methods;".into());
    lines.push("  };".into());
    if let Some(companion) = participant.companion() {
        lines.push(format!(
            "  readonly companion: {{ readonly request: typeof Companion.request; \
            readonly availability: {}; }};",
            availability(companion.optional)
        ));
    }
    lines.push("  readonly packageEvidence: unknown;".into());
    lines.push("} = /* @__PURE__ */ participantDescriptor({".into());
    lines.push(format!(
        "  kind: {},",
        js_string(participant_kind(participant.kind()))
    ));
    lines.push(format!(
        "  identity: {},",
        js_string(participant.identity().as_str())
    ));
    lines.push(format!(
        "  id: {},",
        js_string(participant.identity().as_str())
    ));
    lines.push(format!("  path: {},", js_string(path)));
    lines.push(format!(
        "  digest: {},",
        js_string(
            &trellis_idl::participant_digest(graph, participant.identity()).map_err(idl_error)?
        )
    ));
    lines.push(format!(
        "  implements: [{}],",
        participant
            .implements()
            .iter()
            .map(|id| format!("{}.API", aliases[id.as_str()]))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    let needs = graph.participant_needs(participant.identity());
    lines.push("  uses: [".into());
    for (api, selection) in &uses {
        lines.push(format!(
            "    {{ api: {}.API, actions: [",
            aliases[api.as_str()]
        ));
        for action in &selection.actions {
            // Optional capability alternatives are per action, derived from the
            // same needs semantics the server compiles: an action covered by any
            // non-optional path is never gated, and otherwise only the optional
            // capabilities that actually cover it are alternatives.
            let alternatives = needs
                .and_then(|needs| {
                    needs
                        .optional_action_capabilities()
                        .get(&(api.clone(), action.clone()))
                })
                .map(|capabilities| {
                    capabilities
                        .iter()
                        .map(|value| js_string(value.as_str()))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            lines.push(format!(
                "      {{ descriptorName: {}, direction: {}, optionalCapabilities: [{}] }},",
                js_string(&descriptor_name(&action.action)),
                js_string(direction(action.direction)),
                alternatives
            ));
        }
        lines.push(format!(
            "    ], optionalCapabilities: [{}] }},",
            selection
                .optional_capabilities
                .iter()
                .map(|value| js_string(value.as_str()))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    lines.push("  ],".into());
    let mut required_capabilities = Vec::new();
    let mut optional_capabilities = Vec::new();
    if let Some(needs) = needs {
        for capability in needs.required_capabilities() {
            required_capabilities.push(js_string(capability.as_str()));
        }
        optional_capabilities.extend(
            needs
                .optional_capabilities()
                .iter()
                .map(|capability| js_string(capability.as_str())),
        );
    }
    let required_capabilities = required_capabilities.join(", ");
    lines.push(format!(
        "  requiredCapabilities: [{required_capabilities}],"
    ));
    lines.push(format!(
        "  optionalCapabilities: [{}],",
        optional_capabilities.join(", ")
    ));
    lines.push("  actionNames: {".into());
    for (key, name) in &action_names {
        lines.push(format!("    {}: {},", js_string(key), js_string(name)));
    }
    lines.push("  },".into());
    lines.push("  resources: {".into());
    for (name, resource) in participant.resources() {
        lines.push(format!(
            "    {}: {},",
            property_name(name.as_str()),
            render_resource(resource, modules)
        ));
    }
    lines.push("  },".into());
    lines.push("  config: {".into());
    for (name, field) in participant.config() {
        lines.push(format!(
            "    {}: {{ codec: {}, required: {}, secret: {}, restart: {} }},",
            property_name(name),
            render_codec_expression(&field.ty, "", "", modules),
            field.default.is_none(),
            field.secret,
            field.restart
        ));
    }
    lines.push("  },".into());
    if let Some(companion) = participant.companion() {
        lines.push(format!(
            "  companion: {{ request: Companion.request, availability: {} }},",
            availability(companion.optional)
        ));
    }
    lines.push("  packageEvidence,".into());
    lines.push("});".into());
    lines.push("export const participant: {".into());
    lines.push("  readonly kind: typeof __participant.kind;".into());
    lines.push("  readonly id: typeof __participant.id;".into());
    lines.push("  readonly identity: typeof __participant.identity;".into());
    lines.push("  readonly path: typeof __participant.path;".into());
    lines.push("  readonly digest: typeof __participant.digest;".into());
    lines
        .push("  readonly requiredCapabilities: typeof __participant.requiredCapabilities;".into());
    lines.push("  readonly implements: typeof __participant.implements;".into());
    lines.push("  readonly uses: typeof __participant.uses;".into());
    lines
        .push("  readonly optionalCapabilities: typeof __participant.optionalCapabilities;".into());
    lines.push("  readonly actionNames: typeof __participant.actionNames;".into());
    lines.push("  readonly resources: typeof __participant.resources;".into());
    lines.push("  readonly config: typeof __participant.config;".into());
    lines.push("  readonly __runtimeTypes?: typeof __participant.__runtimeTypes;".into());
    if participant.companion().is_some() {
        lines.push("  readonly companion: typeof __participant.companion;".into());
    }
    lines.push("  readonly packageEvidence: unknown;".into());
    lines.push("} = __participant;".into());
    lines.push(format!(
        "export const PARTICIPANT_DIGEST = {} as const;",
        js_string(
            &trellis_idl::participant_digest(graph, participant.identity()).map_err(idl_error)?
        )
    ));
    render_participant_types(graph, participant, modules, &mut lines);
    lines.push("export default participant;".into());
    lines.push(String::new());
    Ok(lines.join("\n"))
}

fn render_participant_types(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
    modules: &BTreeMap<String, String>,
    lines: &mut Vec<String>,
) {
    lines.push("export type Participant = typeof participant;".into());
    lines.push("export type ResourceDescriptors = typeof participant.resources;".into());
    for (name, resource) in participant.resources() {
        let exported = pascal(name.as_str());
        let optional = match resource {
            ResourceDefinition::State { optional, .. }
            | ResourceDefinition::Kv { optional, .. }
            | ResourceDefinition::Store { optional, .. }
            | ResourceDefinition::Job { optional, .. }
            | ResourceDefinition::Consumer { optional, .. } => *optional,
            ResourceDefinition::Webhook { .. } => false,
        };
        lines.push(format!(
            "export type {exported}Resource = ResourceDescriptors[{}];",
            js_string(name.as_str())
        ));
        lines.push(format!(
            "export type {exported}Handle<Handle> = Handle{};",
            if optional { " | undefined" } else { "" }
        ));
    }
    lines.push(
        "export type ResourceHandles<Handles extends { readonly [Name in keyof \
        ResourceDescriptors]: unknown }> ="
            .into(),
    );
    lines.push(
        "  & { readonly [Name in keyof ResourceDescriptors as \
        ResourceDescriptors[Name][\"availability\"] extends \"required\" ? \
        Name : never]: Handles[Name] }"
            .into(),
    );
    lines.push(
        "  & { readonly [Name in keyof ResourceDescriptors as \
        ResourceDescriptors[Name][\"availability\"] extends \"optional\" ? \
        Name : never]: Handles[Name] | undefined };"
            .into(),
    );

    lines.push("export type Availability = Readonly<{".into());
    lines.push("  resources: Readonly<{".into());
    for (name, resource) in participant.resources() {
        if matches!(
            resource,
            ResourceDefinition::State { optional: true, .. }
                | ResourceDefinition::Kv { optional: true, .. }
                | ResourceDefinition::Store { optional: true, .. }
                | ResourceDefinition::Job { optional: true, .. }
                | ResourceDefinition::Consumer { optional: true, .. }
        ) {
            lines.push(format!(
                "    readonly {}: boolean;",
                property_name(name.as_str())
            ));
        }
    }
    lines.push("  }>;".into());
    lines.push("  capabilities: Readonly<{".into());
    for (api, selection) in participant.uses() {
        let definition = find_api(graph, api).ok();
        for capability in &selection.optional_capabilities {
            let docs = definition
                .and_then(|definition| {
                    definition
                        .capabilities()
                        .get(capability)
                        .map(|value| (&value.title, &value.description))
                        .or_else(|| {
                            definition
                                .groups()
                                .get(capability)
                                .map(|value| (&value.title, &value.description))
                        })
                })
                .map(|(title, description)| {
                    vec![format!(
                        "Whether optional capability {capability} ({title}) is available: \
                        {description}"
                    )]
                })
                .unwrap_or_default();
            lines.push(format!(
                "{}    readonly {}: boolean;",
                js_doc(&docs, "    "),
                js_string(capability.as_str())
            ));
        }
    }
    lines.push("  }>;".into());
    lines.push("}>;".into());
    lines.push(
        "export type ParticipantFacade<Handles extends { readonly [Name in \
        keyof ResourceDescriptors]: unknown }> = Readonly<{"
            .into(),
    );
    lines.push("  participant: Participant;".into());
    lines.push("  resources: ResourceHandles<Handles>;".into());
    lines.push("  availability(): Availability;".into());
    lines.push("  watchAvailability(): AsyncIterable<Availability>;".into());
    lines.push("}>;".into());

    let migrated = participant
        .resources()
        .iter()
        .filter_map(|(name, resource)| match resource {
            ResourceDefinition::State {
                schema, accepts, ..
            }
            | ResourceDefinition::Kv {
                schema, accepts, ..
            } if !accepts.is_empty() => Some((name, schema, accepts)),
            _ => None,
        })
        .collect::<Vec<_>>();
    if !migrated.is_empty() {
        lines.push("export type MigrationOptions = Readonly<{".into());
        for (name, current, accepts) in migrated {
            lines.push(format!(
                "  readonly {}: Readonly<{{",
                property_name(name.as_str())
            ));
            for historic in accepts {
                lines.push(format!(
                    "    readonly {}: (value: {}) => {};",
                    historic.version,
                    type_ref(&historic.ty, "", modules),
                    type_ref(current, "", modules)
                ));
            }
            lines.push("  }>;".into());
        }
        lines.push("}>;".into());
        lines.push(
            "export type ConnectionOptions = Readonly<{ migrations: MigrationOptions }>;".into(),
        );
    }
}

fn participant_resource_packages(participant: &ParticipantDefinition) -> BTreeSet<&str> {
    let mut packages = BTreeSet::new();
    for resource in participant.resources().values() {
        match resource {
            ResourceDefinition::State {
                schema, accepts, ..
            }
            | ResourceDefinition::Kv {
                schema, accepts, ..
            } => {
                packages.insert(schema.package.as_str());
                packages.extend(accepts.iter().map(|value| value.ty.package.as_str()));
            }
            ResourceDefinition::Job {
                payload,
                result,
                update,
                ..
            } => {
                packages.extend(payload.iter().map(|value| value.package.as_str()));
                packages.extend(result.iter().map(|value| value.package.as_str()));
                packages.extend(update.iter().map(|value| value.package.as_str()));
            }
            ResourceDefinition::Store { .. }
            | ResourceDefinition::Consumer { .. }
            | ResourceDefinition::Webhook { .. } => {}
        }
    }
    fn named<'a>(value: &'a TypeExpression, packages: &mut BTreeSet<&'a str>) {
        match value {
            TypeExpression::Named(reference) => {
                packages.insert(reference.package.as_str());
            }
            TypeExpression::List(value, _)
            | TypeExpression::Map(value)
            | TypeExpression::Nullable(value)
            | TypeExpression::CursorPage(value) => named(value, packages),
            TypeExpression::Primitive(..) | TypeExpression::CursorQuery => {}
        }
    }
    for field in participant.config().values() {
        named(&field.ty, &mut packages);
    }
    packages
}

fn render_resource(resource: &ResourceDefinition, modules: &BTreeMap<String, String>) -> String {
    match resource {
        ResourceDefinition::State {
            optional,
            schema,
            version,
            accepts,
            ..
        } => format!(
            "{{ kind: \"state\", availability: {}, codec: {}, version: {version}, \
            migrations: {{ {} }} }}",
            availability(*optional),
            type_codec(schema, "", modules),
            migrations(accepts, modules)
        ),
        ResourceDefinition::Kv {
            optional,
            schema,
            version,
            accepts,
            history,
            ttl_ms,
            desired_max_value,
            ..
        } => format!(
            "{{ kind: \"kv\", availability: {}, codec: {}, version: {version}, \
            migrations: {{ {} }}, history: {history}, ttlMs: {ttl_ms}, \
            desiredMaxValue: {} }}",
            availability(*optional),
            type_codec(schema, "", modules),
            migrations(accepts, modules),
            option_number(*desired_max_value)
        ),
        ResourceDefinition::Store {
            optional,
            ttl_ms,
            desired_max_object,
            desired_max_total,
            ..
        } => format!(
            "{{ kind: \"store\", availability: {}, ttlMs: {ttl_ms}, \
            desiredMaxObject: {}, desiredMaxTotal: {} }}",
            availability(*optional),
            option_number(*desired_max_object),
            option_number(*desired_max_total)
        ),
        ResourceDefinition::Job {
            optional,
            payload,
            result,
            update,
            deadline_ms,
            retry,
            schedule,
            ..
        } => format!(
            "{{ kind: \"job\", availability: {}, payload: {}, result: {}, \
            update: {}, deadlineMs: {}, retry: {}, schedule: {} }}",
            availability(*optional),
            payload
                .as_ref()
                .map(|value| type_codec(value, "", modules))
                .unwrap_or_else(|| "undefined".into()),
            result
                .as_ref()
                .map(|value| type_codec(value, "", modules))
                .unwrap_or_else(|| "undefined".into()),
            update
                .as_ref()
                .map(|value| type_codec(value, "", modules))
                .unwrap_or_else(|| "undefined".into()),
            option_number(*deadline_ms),
            retry
                .as_ref()
                .map(|value| {
                    serde_json::json!({"attempts":value.attempts,"backoffMs":value.backoff_ms})
                        .to_string()
                })
                .unwrap_or_else(|| "undefined".into()),
            schedule
                .as_ref()
                .map(|value| serde_json::to_string(value).expect("schedule serializes to JSON"))
                .unwrap_or_else(|| "undefined".into())
        ),
        ResourceDefinition::Consumer {
            optional,
            events,
            concurrency,
            replay,
            retry,
            ..
        } => format!(
            "{{ kind: \"consumer\", availability: {}, events: {}, concurrency: \
            {concurrency}, replay: {}, retry: {} }}",
            availability(*optional),
            serde_json::to_string(
                &events
                    .iter()
                    .map(|(api, event)| [api.as_str(), event])
                    .collect::<Vec<_>>()
            )
            .expect("consumer events"),
            js_string(&format!("{:?}", replay).to_lowercase()),
            retry
                .as_ref()
                .map(|value| {
                    serde_json::json!({"attempts":value.attempts,"backoffMs":value.backoff_ms})
                        .to_string()
                })
                .unwrap_or_else(|| "undefined".into())
        ),
        ResourceDefinition::Webhook { endpoint, .. } => format!(
            "{{ kind: \"webhook\", availability: \"required\", mode: {}, decides: {}, \
            concurrency: {}, retry: {} }}",
            js_string(match endpoint.mode {
                trellis_idl::WebhookMode::Async => "async",
                trellis_idl::WebhookMode::Sync => "sync",
            }),
            endpoint.decide.is_some(),
            endpoint.concurrency,
            endpoint
                .retry
                .as_ref()
                .map(|value| {
                    serde_json::json!({"attempts":value.attempts,"backoffMs":value.backoff_ms})
                        .to_string()
                })
                .unwrap_or_else(|| "undefined".into())
        ),
    }
}

fn render_resource_type(
    resource: &ResourceDefinition,
    modules: &BTreeMap<String, String>,
) -> String {
    let (kind, optional) = match resource {
        ResourceDefinition::State { optional, .. } => ("state", optional),
        ResourceDefinition::Kv { optional, .. } => ("kv", optional),
        ResourceDefinition::Store { optional, .. } => ("store", optional),
        ResourceDefinition::Job { optional, .. } => ("job", optional),
        ResourceDefinition::Consumer { optional, .. } => ("consumer", optional),
        ResourceDefinition::Webhook { .. } => ("webhook", &false),
    };
    let mut fields = vec![
        format!("readonly kind: {}", js_string(kind)),
        format!("readonly availability: {}", availability(*optional)),
    ];
    match resource {
        ResourceDefinition::State {
            schema,
            version,
            accepts,
            ..
        }
        | ResourceDefinition::Kv {
            schema,
            version,
            accepts,
            ..
        } => {
            fields.push(format!(
                "readonly codec: typeof {}",
                type_codec(schema, "", modules)
            ));
            fields.push(format!("readonly version: {version}"));
            fields.push(format!(
                "readonly migrations: {{ {} }}",
                accepts
                    .iter()
                    .map(|value| format!(
                        "readonly {}: typeof {}",
                        value.version,
                        type_codec(&value.ty, "", modules)
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            ));
        }
        ResourceDefinition::Job {
            payload,
            result,
            update,
            ..
        } => {
            fields.push(format!(
                "readonly payload: {}",
                payload
                    .as_ref()
                    .map(|value| format!("typeof {}", type_codec(value, "", modules)))
                    .unwrap_or_else(|| "undefined".into())
            ));
            fields.push(format!(
                "readonly result: {}",
                result
                    .as_ref()
                    .map(|value| format!("typeof {}", type_codec(value, "", modules)))
                    .unwrap_or_else(|| "undefined".into())
            ));
            fields.push(format!(
                "readonly update: {}",
                update
                    .as_ref()
                    .map(|value| format!("typeof {}", type_codec(value, "", modules)))
                    .unwrap_or_else(|| "undefined".into())
            ));
        }
        ResourceDefinition::Store { .. }
        | ResourceDefinition::Consumer { .. }
        | ResourceDefinition::Webhook { .. } => {}
    }
    format!("{{ {} }}", fields.join("; "))
}

fn migrations(
    accepts: &[trellis_idl::HistoricRepresentation],
    modules: &BTreeMap<String, String>,
) -> String {
    accepts
        .iter()
        .map(|value| format!("{}: {}", value.version, type_codec(&value.ty, "", modules)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn package_evidence(graph: &PackageGraph) -> Result<String, CodegenTsError> {
    let packages = graph
        .packages()
        .iter()
        .map(|(id, package)| {
            Ok(serde_json::json!({
                "name": id.as_str(),
                "version": package.version().to_string(),
                "digest": graph.digest(id).expect("graph package digest"),
                "source": trellis_idl::canonical_package(graph, id, CanonicalMode::Presentation)
                    .map_err(idl_error)?,
            }))
        })
        .collect::<Result<Vec<_>, CodegenTsError>>()?;
    Ok(serde_json::json!({
        "rootPackage": graph.root().as_str(),
        "rootDigest": graph.root_digest(),
        "packages": packages,
    })
    .to_string())
}

fn reachable_apis(graph: &PackageGraph) -> BTreeSet<trellis_idl::ApiId> {
    let root = graph.root_package();
    let mut apis: BTreeSet<trellis_idl::ApiId> = root.apis().keys().cloned().collect();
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
    reachable_apis: &BTreeSet<trellis_idl::ApiId>,
) -> BTreeSet<TypeRef> {
    let mut result = BTreeSet::new();
    for package in graph.packages().values() {
        for api in package.apis().values() {
            if !reachable_apis.contains(api.identity()) {
                continue;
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

fn app_request_reachable_types(
    graph: &PackageGraph,
    request: &trellis_idl::AppRequestDefinition,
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
        collect_expression(graph, &field.ty, &mut result);
    }
    result
}

fn participant_reachable_types(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
) -> BTreeSet<TypeRef> {
    let mut result = BTreeSet::new();
    for field in participant.config().values() {
        collect_expression(graph, &field.ty, &mut result);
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
                collect_expression(graph, &field.ty, result);
            }
        }
        TypeDefinition::Alias(expression) => collect_expression(graph, expression, result),
        TypeDefinition::Enum(_) => {}
    }
}

fn collect_expression(
    graph: &PackageGraph,
    expression: &TypeExpression,
    result: &mut BTreeSet<TypeRef>,
) {
    match expression {
        TypeExpression::Named(reference) => collect_type(graph, reference, result),
        TypeExpression::List(item, _)
        | TypeExpression::Map(item)
        | TypeExpression::Nullable(item)
        | TypeExpression::CursorPage(item) => collect_expression(graph, item, result),
        TypeExpression::Primitive(_, _) | TypeExpression::CursorQuery => {}
    }
}

fn action_references(action: &ActionDefinition) -> Vec<&TypeRef> {
    match action {
        ActionDefinition::Rpc { input, output, .. }
        | ActionDefinition::Live {
            input,
            event: output,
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
        ActionDefinition::Event { payload, .. } => vec![payload],
    }
}

fn find_api<'a>(
    graph: &'a PackageGraph,
    id: &trellis_idl::ApiId,
) -> Result<&'a trellis_idl::ApiDefinition, CodegenTsError> {
    graph
        .packages()
        .values()
        .find_map(|package| package.apis().get(id))
        .ok_or_else(|| CodegenTsError::MissingReference(id.to_string()))
}

fn type_ref(reference: &TypeRef, _package: &str, modules: &BTreeMap<String, String>) -> String {
    let module = module_alias(&modules[reference.package.as_str()]);
    format!("{module}.{}", reference.id)
}

fn type_ref_variant(
    graph: &PackageGraph,
    reference: &TypeRef,
    _package: &str,
    modules: &BTreeMap<String, String>,
    variant: TypeVariant,
) -> String {
    let module = module_alias(&modules[reference.package.as_str()]);
    let local_name =
        if variant == TypeVariant::Input && type_ref_has_distinct_input(graph, reference) {
            package_input_type_name(graph, reference)
        } else {
            reference.id.as_str().to_owned()
        };
    format!("{module}.{local_name}")
}

fn type_codec(reference: &TypeRef, _package: &str, modules: &BTreeMap<String, String>) -> String {
    format!(
        "{}.{}Codec",
        module_alias(&modules[reference.package.as_str()]),
        reference.id
    )
}

fn descriptor_name(id: &ActionId) -> String {
    format!(
        "{}:{}",
        match id.kind {
            ActionKind::Rpc => "rpc",
            ActionKind::Operation => "operation",
            ActionKind::Event => "event",
            ActionKind::Live => "live",
        },
        id.name
    )
}

fn action_type_base(id: &ActionId) -> String {
    pascal(&id.name)
}

fn type_union(types: Vec<String>) -> String {
    if types.is_empty() {
        "never".to_owned()
    } else {
        types.join(" | ")
    }
}

/// The API part of a participant's or app's facade method names: each API's
/// own name, or its generated module name when another API the same
/// participant uses or serves has that name too.
const CALLER_RESERVED_NAMES: &[&str] = &[
    "connection",
    "availability",
    "watchAvailability",
    "state",
    "kv",
    "store",
    "config",
    "publishPrepared",
    "transfer",
    "wait",
];

const DEVICE_CALLER_RESERVED_NAMES: &[&str] = &[
    "connection",
    "availability",
    "watchAvailability",
    "state",
    "kv",
    "store",
    "config",
    "publishPrepared",
    "transfer",
    "wait",
    "health",
    "companion",
];

/// The generated name of every action of `apis`, keyed
/// `<API ID>:<descriptor>`. An action keeps its own name unless another
/// action's name gives the same SDK method (`orders.Get` and `OrdersGet` both
/// become `ordersGet`) or collides with a reserved caller property; then each
/// such action not yet qualified takes its API's facade name, `orders.Get`,
/// until every method is distinct.
fn facade_action_names<'a>(
    graph: &PackageGraph,
    apis: impl IntoIterator<Item = &'a trellis_idl::ApiId>,
    api_modules: &BTreeMap<String, String>,
    reserved: &[&str],
) -> Result<BTreeMap<String, String>, CodegenTsError> {
    let apis = apis.into_iter().collect::<Vec<_>>();
    let api_names = facade_api_names(graph, apis.iter().copied(), api_modules)?;
    let reserved_methods: BTreeSet<String> = reserved
        .iter()
        .map(|name| surface_pascal(name).to_ascii_lowercase())
        .collect();
    let mut names = BTreeMap::new();
    for id in apis {
        for action in find_api(graph, id)?.actions().keys() {
            names.insert(
                format!("{}:{}", id.as_str(), descriptor_name(action)),
                (
                    action.name.clone(),
                    format!("{}.{}", api_names[id.as_str()], action.name),
                ),
            );
        }
    }
    loop {
        let mut methods = BTreeMap::<String, Vec<&String>>::new();
        for (key, (name, _)) in &names {
            methods
                .entry(surface_pascal(name).to_ascii_lowercase())
                .or_default()
                .push(key);
        }
        let shared = methods
            .into_iter()
            .filter(|(method, keys)| keys.len() > 1 || reserved_methods.contains(method))
            .flat_map(|(_, keys)| keys)
            .cloned()
            .collect::<Vec<_>>();
        let mut changed = false;
        for key in &shared {
            let (name, qualified) = names.get_mut(key).expect("named action");
            if name != qualified {
                name.clone_from(qualified);
                changed = true;
            }
        }
        if !changed {
            if !shared.is_empty() {
                return Err(CodegenTsError::ExportNameCollision(format!(
                    "actions {} generate the same SDK methods or collide with reserved caller properties",
                    shared.join(", ")
                )));
            }
            return Ok(names
                .into_iter()
                .map(|(key, (name, _))| (key, name))
                .collect());
        }
    }
}

fn facade_api_names<'a>(
    graph: &PackageGraph,
    apis: impl IntoIterator<Item = &'a trellis_idl::ApiId>,
    api_modules: &BTreeMap<String, String>,
) -> Result<BTreeMap<&'a str, String>, CodegenTsError> {
    let apis = apis
        .into_iter()
        .map(|id| Ok((id.as_str(), find_api(graph, id)?.name())))
        .collect::<Result<Vec<_>, CodegenTsError>>()?;
    let mut counts = BTreeMap::<String, usize>::new();
    for (_, name) in &apis {
        *counts.entry(name.to_lowercase()).or_default() += 1;
    }
    Ok(apis
        .into_iter()
        .map(|(id, name)| {
            let name = if counts[&name.to_lowercase()] > 1 {
                api_modules[id].clone()
            } else {
                name.to_owned()
            };
            (id, name)
        })
        .collect())
}

fn api_modules(
    graph: &PackageGraph,
    reachable: &BTreeSet<trellis_idl::ApiId>,
) -> BTreeMap<String, String> {
    let apis = graph
        .packages()
        .values()
        .flat_map(|package| package.apis().values())
        .filter(|api| reachable.contains(api.identity()))
        .collect::<Vec<_>>();
    // An API is named by its own name, and only when that is shared by its
    // short ID, then its full ID, then a hash suffix.
    trellis_idl::generated_names(
        apis.iter()
            .map(|api| (api.identity().as_str(), api.name().to_owned())),
        pascal,
    )
    .into_iter()
    .map(|(id, name)| (id.to_owned(), name))
    .collect()
}

fn pascal(value: &str) -> String {
    value
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(|token| {
            let mut chars = token.chars();
            chars
                .next()
                .map(|first| first.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

fn property_name(value: &str) -> String {
    if is_safe_js_ident(value) {
        value.into()
    } else {
        js_string(value)
    }
}

fn module_alias(value: &str) -> String {
    format!("Types{}", value.trim_start_matches('p'))
}

fn participant_kind(value: ParticipantKind) -> &'static str {
    match value {
        ParticipantKind::Service => "service",
        ParticipantKind::Device => "device",
    }
}

fn direction(value: InteractionDirection) -> &'static str {
    match value {
        InteractionDirection::Call => "call",
        InteractionDirection::Invoke => "invoke",
        InteractionDirection::Publish => "publish",
        InteractionDirection::Subscribe => "subscribe",
    }
}

fn availability(optional: bool) -> &'static str {
    if optional {
        "\"optional\""
    } else {
        "\"required\""
    }
}

fn option_number(value: Option<u64>) -> String {
    value.map_or_else(|| "undefined".into(), |value| value.to_string())
}

fn idl_error(error: impl std::fmt::Debug) -> CodegenTsError {
    CodegenTsError::Idl(format!("{error:?}"))
}

fn is_safe_js_ident(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|character| character == '_' || character == '$' || character.is_alphabetic())
        && chars
            .all(|character| character == '_' || character == '$' || character.is_alphanumeric())
        && !matches!(
            value,
            "break"
                | "case"
                | "class"
                | "const"
                | "continue"
                | "debugger"
                | "default"
                | "delete"
                | "do"
                | "else"
                | "export"
                | "extends"
                | "finally"
                | "for"
                | "function"
                | "if"
                | "import"
                | "in"
                | "instanceof"
                | "new"
                | "return"
                | "super"
                | "switch"
                | "this"
                | "throw"
                | "try"
                | "typeof"
                | "var"
                | "void"
                | "while"
                | "with"
                | "yield"
        )
}

/// A JSDoc block for plain-text paragraphs at `indent`, ending in a newline
/// and the indent of the documented member. `*/` cannot close the comment and
/// `@` cannot start a tag.
fn js_doc(paragraphs: &[String], indent: &str) -> String {
    let paragraphs = paragraphs
        .iter()
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>();
    if paragraphs.is_empty() {
        return String::new();
    }
    let mut out = String::from("/**\n");
    for (index, paragraph) in paragraphs.into_iter().enumerate() {
        if index > 0 {
            writeln!(out, "{indent} *").unwrap();
        }
        for line in paragraph.lines() {
            let line = line.trim_end().replace('@', "\\@").replace("*/", "*\\/");
            if line.is_empty() {
                writeln!(out, "{indent} *").unwrap();
            } else {
                writeln!(out, "{indent} * {line}").unwrap();
            }
        }
    }
    writeln!(out, "{indent} */").unwrap();
    out
}

fn js_string(value: &str) -> String {
    serde_json::to_string(value).expect("JavaScript string")
}

/// Validate source paths and write a package into a caller-owned staging directory.
pub fn write_ts_sdk_sources(
    out_dir: &Path,
    sources: &[GeneratedTsSource],
) -> Result<(), CodegenTsError> {
    for source in sources {
        if source.path.is_absolute()
            || source
                .path
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(CodegenTsError::InvalidOutputPath(source.path.clone()));
        }
    }
    for source in sources {
        write_generated_file(&out_dir.join(&source.path), &source.contents)?;
    }
    Ok(())
}

fn write_generated_file(path: &Path, contents: &str) -> Result<(), CodegenTsError> {
    let contents = format!("{}\n", contents.trim_end());
    if path.extension().is_some_and(|extension| extension == "ts") {
        validate_typescript(path, &contents)?;
    }
    write_if_changed(path, &contents)
}

fn validate_typescript(path: &Path, contents: &str) -> Result<(), CodegenTsError> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, contents, SourceType::ts()).parse();
    if parsed.diagnostics.is_empty() {
        return Ok(());
    }
    Err(CodegenTsError::InvalidTypeScript {
        path: path.to_path_buf(),
        message: parsed
            .diagnostics
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; "),
    })
}

fn emit_typescript(source: &GeneratedTsSource) -> Result<[GeneratedTsSource; 2], CodegenTsError> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, &source.contents, SourceType::ts()).parse();
    // Generated sources already name their relative imports by the emitted
    // `.js` files, so one parse serves both declaration and JS emission.
    let mut program = parsed.program;
    let mut errors = parsed.diagnostics;
    if errors.is_empty() {
        let declarations =
            IsolatedDeclarations::new(&allocator, IsolatedDeclarationsOptions::default())
                .build(&program);
        errors.extend(declarations.diagnostics);
        let declaration_source = Codegen::new().build(&declarations.program).code;
        let semantic = SemanticBuilder::new().build(&program);
        errors.extend(semantic.diagnostics);
        if errors.is_empty() {
            let transformed =
                Transformer::new(&allocator, &source.path, &TransformOptions::default())
                    .build_with_scoping(semantic.semantic.into_scoping(), &mut program);
            errors.extend(transformed.diagnostics);
            if errors.is_empty() {
                return Ok([
                    GeneratedTsSource {
                        path: source.path.with_extension("js"),
                        contents: format!(
                            "// Generated by Trellis. Do not edit.\n// @ts-self-types=\"./{}\"\n{}",
                            source
                                .path
                                .with_extension("d.ts")
                                .file_name()
                                .expect("generated module filename")
                                .to_string_lossy(),
                            Codegen::new().build(&program).code
                        ),
                    },
                    GeneratedTsSource {
                        path: source.path.with_extension("d.ts"),
                        contents: format!(
                            "// Generated by Trellis. Do not edit.\n{declaration_source}"
                        ),
                    },
                ]);
            }
        }
    }
    Err(CodegenTsError::InvalidTypeScript {
        path: source.path.clone(),
        message: errors
            .into_iter()
            .map(|error| format!("{:?}", error.with_source_code(source.contents.clone())))
            .collect::<Vec<_>>()
            .join("\n"),
    })
}

fn write_if_changed(path: &Path, contents: &str) -> Result<(), CodegenTsError> {
    if fs::read_to_string(path).ok().as_deref() == Some(contents) {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, contents)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use trellis_idl::project::{GenerateConfig, PackageManifest, PackageMetadata};
    use trellis_idl::SourceUnit;

    fn graph(source: &str) -> PackageGraph {
        let runtime = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../builtin-contracts");
        let manifest = trellis_idl::project::read_manifest(&runtime.join("trellis.toml")).unwrap();
        let dependency = trellis_idl::compile_project(
            &manifest,
            trellis_idl::project::load_sources(&runtime, &manifest).unwrap(),
            BTreeMap::new(),
        )
        .unwrap();
        trellis_idl::compile_project(
            &PackageManifest {
                package: PackageMetadata {
                    name: "example".into(),
                    workspace: None,
                    version: "2.3.4".parse().unwrap(),
                },
                sources: BTreeMap::from([("main".into(), "contract.trellis".into())]),
                dependencies: BTreeMap::from([(
                    "trellis".into(),
                    trellis_idl::project::Dependency {
                        package: "trellis".into(),
                        version: None,
                        path: Some("../runtime".into()),
                        workspace: None,
                    },
                )]),
                generate: GenerateConfig::default(),
            },
            vec![SourceUnit {
                alias: "main".into(),
                path: "contract.trellis".into(),
                source: source.into(),
            }],
            BTreeMap::from([("trellis".into(), dependency)]),
        )
        .unwrap()
    }

    fn unique_temp_dir(label: &str) -> PathBuf {
        let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.local/codegen-ts");
        fs::create_dir_all(&parent).unwrap();
        tempfile::Builder::new()
            .prefix(label)
            .tempdir_in(parent)
            .unwrap()
            .keep()
    }

    #[test]
    fn generated_typescript_package_typechecks() {
        let graph = graph(
            r#"
            type Count = uint64;
            type Blob = bytes;
            type When = timestamp;
            enum Status { ready; "roles.manage"; }
            model Node { id: bare_ulid; next?: Node; data: Blob; count: Count; when: When; status: Status; }
            model Failure { node: Node; }
            model Empty {}
            model PrivateV1 { value: string; }
            model PrivateState { entries: list<Node>; lookup: map<Node>; maybe: Node | null; }
            api orders@v1 {
              title "Orders";
              description "Order operations.";
              error Failed(Failure);
              rpc Get { input Node; output Node; errors [Failed]; }
              operation Work { input Empty; output Node; progress Node; signals { Wake Empty; } upload; }
              event Changed { payload Node; }
              capabilities {
                capability items.read { title "Read"; description "Read orders."; grants "Reveals order data."; allows { rpc Get; } }
                capability items.work { title "Work"; description "Run order work."; grants "Changes orders."; allows { operation Work; } }
                capability items.observe { title "Observe"; description "Observe order changes."; grants "Reveals order updates."; allows { subscribe event Changed; } }
              }
            }
            api catalog@v2 {
              title "Catalog";
              description "Catalog operations.";
              rpc List { input Empty; output Node; }
              capabilities { public { allows { rpc List; } } }
            }
            service Worker { implements orders; implements catalog; kv optional cache { title "Cache"; description "Cache"; schema PrivateState; version 2; accepts { 1: PrivateV1; } } job work { title "Work"; description "Work queue."; payload Empty; deadline 45s; retry { attempts 3; backoff [5s, 30s]; } } }
            app Viewer { use orders { required capability items.read; capability items.work; capability items.observe; } }
            agent Tool { use orders { required capability items.read; } }
            device Sensor { app optional Console { use orders { required capability items.read; capability items.work; } state values { title "Values"; description "Values"; schema Node; } } }
            "#,
        );
        let root = unique_temp_dir("native");
        generate_ts_package(&graph, &root, "@example/generated").unwrap();
        fs::write(root.join("consumer.ts"), r#"
import { apps } from "./index.js";
import { API as Orders, Failed } from "@example/generated/apis/orders";
import { participant as worker } from "@example/generated/participants/Worker";
import { request as viewer } from "@example/generated/apps/Viewer";
import type { Node } from "@example/generated/types";
import { codecs } from "@oatscenter/trellis/generated";
import type { AppRequestDescriptor } from "@oatscenter/trellis/generated";
import type { ConnectedTrellisClient } from "@oatscenter/trellis";

// Package subpaths resolve, with declarations, to the modules the root exports.
const ordersIdentity: "localhost/example.orders@v1" = Orders.identity;
if (!worker.implements.some((api) => api === Orders) || viewer !== apps.Viewer.request) {
  throw new Error("A package subpath loaded a second copy of a generated module");
}
const requested: AppRequestDescriptor = apps.Viewer.request;
// The declaration's kind reaches the descriptor's type and value, which the
// sign-in entry points check.
const nativeKind: "native" = apps.Tool.request.kind;
const browserKind: "browser" = apps.Viewer.request.kind;
if (nativeKind !== "native" || browserKind !== "browser" ||
  apps.Tool.request.requiredCapabilities.join() !== "localhost/example.orders.v1:items.read") {
  throw new Error("Generated app requests lost their declared kind or capability");
}
const codec = apps.Sensor_Console.request.states.values.codec;
const decoded = codec.decode(JSON.parse(JSON.stringify(codec.encode({
  id: codecs.bareUlid.decode("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
  data: new Uint8Array([0, 127, 255]),
  count: 18446744073709551615n,
  when: codecs.timestamp.decode("2030-01-01T00:00:00Z"),
  status: "roles.manage",
}))));
if (decoded.count !== 18446744073709551615n || decoded.data[2] !== 255 || decoded.when !== "2030-01-01T00:00:00Z" || decoded.status !== "roles.manage") {
  throw new Error("Generated app-local State codec corrupted the value");
}
const node: Node = decoded;
const failure = new Failed({ node });
const spoofed = new Failed(Object.assign({ node }, { id: "spoofed-error-id" }));
if (spoofed.data.id !== spoofed.id) {
  throw new Error("Declared error payload extra property overwrote envelope error id");
}
export { requested, decoded, ordersIdentity, failure };
export async function useState(client: ConnectedTrellisClient<typeof apps.Sensor_Console.request>) {
  const state = client.state.values;
  const registration = (await state.register("0")).orThrow();
  const observation = (await state.watch()).orThrow();
  for await (const snapshot of observation) {
    if (snapshot) (await state.replace(snapshot.revision, snapshot.value)).orThrow();
    break;
  }
  (await observation.close()).orThrow();
  await observation.closed;
  const current = (await state.get()).orThrow();
  if (current) (await state.replace(current.revision, current.value)).orThrow();
  return registration.revision;
}
"#).unwrap();

        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(std::process::Command::new("node")
            .args([
                "-e",
                "require('node:fs').symlinkSync(process.argv[1], process.argv[2], 'junction')"
            ])
            .arg(repo.join("node_modules"))
            .arg(root.join("node_modules"))
            .status()
            .unwrap()
            .success());
        let output = std::process::Command::new("node")
            .arg(repo.join("node_modules/typescript/bin/tsc"))
            .args([
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--lib",
                "ESNext,DOM,DOM.Iterable",
                "--module",
                "NodeNext",
                "--allowImportingTsExtensions",
                "--resolveJsonModule",
            ])
            .arg(root.join("consumer.ts"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let output = std::process::Command::new("node")
            .arg(root.join("consumer.ts"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn generated_types_split_progress_and_update_channels() {
        let graph = graph(
            r#"
            model Status { stage: string; }
            model Preview { text: string; }
            model Empty {}
            api work@v1 {
              title "Work";
              description "Work operations.";
              operation Run { input Empty; output Empty; progress Status; update Preview; }
              operation Step { input Empty; output Empty; progress Status; }
               capabilities { public { allows { operation Run; operation Step; } } }
            }
            service Worker { implements work; }
            "#,
        );
        let root = unique_temp_dir("channels");
        generate_ts_package(&graph, &root, "@example/generated").unwrap();
        fs::write(
            root.join("consumer.ts"),
            r#"
import type { RunProgress, RunUpdate, StepProgress, StepUpdate } from "./apis/work/mod.js";

const progress: RunProgress = { stage: "running" };
const update: RunUpdate = { text: "partial" };
const fallbackProgress: StepProgress = { stage: "running" };
const fallbackUpdate: StepUpdate = { stage: "running" };
// @ts-expect-error the update channel has its own schema, not the progress schema
const wrongProgress: RunProgress = { text: "partial" };
// @ts-expect-error the progress channel is not the update schema
const wrongUpdate: RunUpdate = { stage: "running" };

export { progress, update, fallbackProgress, fallbackUpdate, wrongProgress, wrongUpdate };
"#,
        )
        .unwrap();
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(std::process::Command::new("node")
            .args([
                "-e",
                "require('node:fs').symlinkSync(process.argv[1], process.argv[2], 'junction')"
            ])
            .arg(repo.join("node_modules"))
            .arg(root.join("node_modules"))
            .status()
            .unwrap()
            .success());
        let output = std::process::Command::new("node")
            .arg(repo.join("node_modules/typescript/bin/tsc"))
            .args([
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--lib",
                "ESNext,DOM,DOM.Iterable",
                "--module",
                "NodeNext",
                "--allowImportingTsExtensions",
                "--resolveJsonModule",
            ])
            .arg(root.join("consumer.ts"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_dir_all(root).unwrap();
    }

    /// Editors read generated docs through the TypeScript language service, so
    /// the docs must survive declaration emission and attach to the members a
    /// consumer's code reaches.
    #[test]
    fn editors_show_authored_docs_and_constraints() {
        let graph = graph(
            r#"
            type OrderName = string(min_length=1, max_length=64);
            type Tags = list<OrderName>(max_items=5);
            /// An order a customer placed.
            model Order {
              /// What the customer calls it; a */ cannot end this, nor can @param.
              name: OrderName;
              tags?: Tags;
              id: string;
            }
            model Empty {}
            api orders@v1 {
              title "Orders";
              description "Order lookup.";
              error Missing;
              /// Look up one order.
              rpc Get { input Empty; output Order; errors [Missing]; }
              /// Rebuild the order index.
              operation Reindex { input Empty; output Empty; }
              /// An order changed.
              event Changed { payload Order; }
              rpc Hidden { input Empty; output Empty; }
              capabilities {
                capability orders.read {
                  title "Read orders";
                  description "See every order.";
                  grants "Orders are visible.";
                  allows { rpc Get; subscribe event Changed; }
                }
                capability orders.admin {
                  title "Administer orders";
                  description "Rebuild order indexes.";
                  grants "Order indexes can be rebuilt.";
                  allows { operation Reindex; }
                }
              }
            }
            service Shop { implements orders; }
            app Viewer { use orders { required capability orders.read; capability orders.admin; } }
            "#,
        );
        let root = unique_temp_dir("docs");
        generate_ts_package(&graph, &root, "@example/generated").unwrap();
        // The flat facade methods are what callers and providers write; their
        // hover must carry the same docs as the action descriptor, and calling
        // them proves the docs left the signatures callable as before.
        let consumer = "import { API } from \"./apis/orders/mod.js\";\n\
            import type { Order } from \"./types/index.js\";\n\
            import { apps, participants } from \"./index.js\";\n\
            import { ok } from \"@oatscenter/result\";\n\
            import type { ConnectedTrellisClient } from \"@oatscenter/trellis\";\n\
            import type { ConnectedTrellisService } from \"@oatscenter/trellis/service\";\n\
            declare const order: Order;\n\
            declare const client: ConnectedTrellisClient<typeof apps.Viewer.request>;\n\
            declare const service: ConnectedTrellisService<typeof participants.Shop.participant>;\n\
            export const values = [order.name, order.tags, order.id, \
            API.actions[\"rpc:Get\"]];\n\
            export async function use() {\n\
            const name: string = (await client.get({})).orThrow().name;\n\
            client.reindex({});\n\
            client.onChanged(() => {});\n\
            await service.handleGet(async () => ok(order));\n\
            service.publishChanged(order);\n\
            await service.handleHidden(async () => ok({}));\n\
            return name;\n\
            }\n";
        fs::write(root.join("consumer.ts"), consumer).unwrap();
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(std::process::Command::new("node")
            .args([
                "-e",
                "require('node:fs').symlinkSync(process.argv[1], process.argv[2], 'junction')"
            ])
            .arg(repo.join("node_modules"))
            .arg(root.join("node_modules"))
            .status()
            .unwrap()
            .success());
        // Ask the language service for hover text at each member, as an editor does.
        let script = r#"
const [typescript, root, ...positions] = process.argv.slice(1);
const ts = require(typescript);
const file = require("node:path").join(root, "consumer.ts");
const options = { strict: true, target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext,
  moduleResolution: ts.ModuleResolutionKind.NodeNext };
const service = ts.createLanguageService({
  getScriptFileNames: () => [file],
  getScriptVersion: () => "1",
  getScriptSnapshot: (name) => ts.sys.fileExists(name)
    ? ts.ScriptSnapshot.fromString(ts.sys.readFile(name)) : undefined,
  getCurrentDirectory: () => root,
  getCompilationSettings: () => options,
  getDefaultLibFileName: ts.getDefaultLibFilePath,
  fileExists: ts.sys.fileExists,
  readFile: ts.sys.readFile,
  readDirectory: ts.sys.readDirectory,
  directoryExists: ts.sys.directoryExists,
  getDirectories: ts.sys.getDirectories,
}, ts.createDocumentRegistry());
const errors = service.getSemanticDiagnostics(file).map((d) => ts.flattenDiagnosticMessageText(d.messageText, "\n"));
const docs = positions.map((position) => {
  const info = service.getQuickInfoAtPosition(file, Number(position));
  return { text: ts.displayPartsToString(info?.documentation ?? []), tags: (info?.tags ?? []).map((tag) => tag.name) };
});
console.log(JSON.stringify({ errors, docs }));
"#;
        let position =
            |needle: &str| (consumer.find(needle).unwrap() + needle.len() - 1).to_string();
        let output = std::process::Command::new("node")
            .args(["-e", script])
            .arg(repo.join("node_modules/typescript"))
            .arg(&root)
            .args([
                position("order.name"),
                position("order.tags"),
                position("order.id"),
                position("\"rpc:Get"),
                position(": Order"),
                position("client.get"),
                position("service.handleGet"),
                position("client.reindex"),
                position("client.onChanged"),
                position("service.publishChanged"),
                position("service.handleHidden"),
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["errors"], serde_json::json!([]), "{result}");
        let text = |index: usize| result["docs"][index]["text"].as_str().unwrap().to_owned();
        let name = text(0);
        assert!(
            name.contains("What the customer calls it; a *\\/ cannot end this, nor can \\@param.")
                && name.contains("Length: 1 to 64 characters (Unicode code points)."),
            "{result}"
        );
        assert_eq!(result["docs"][0]["tags"], serde_json::json!([]), "{result}");
        let tags = text(1);
        assert!(
            tags.contains("Optional: may be absent.")
                && tags.contains("Items: at most 5 items.")
                && tags.contains("Each item: length: 1 to 64 characters"),
            "{result}"
        );
        // A field with no authored description or constraint has no docs.
        assert_eq!(text(2), "", "{result}");
        let get = text(3);
        assert!(
            get.contains("Look up one order.")
                && get.contains("Errors: Missing.")
                && get.contains(
                    "Call is allowed by capability localhost/example.orders.v1:orders.read"
                )
                && get.contains("(Read orders): See every order."),
            "{result}"
        );
        assert_eq!(text(4), "An order a customer placed.", "{result}");
        // The caller's `client.get` and the provider's `service.handleGet`
        // show the descriptor's text, as do operation and event methods.
        assert_eq!(text(5), get, "{result}");
        assert_eq!(text(6), get, "{result}");
        assert!(
            text(7).contains("Rebuild the order index.")
                && text(7).contains(
                    "Invoke is allowed by capability localhost/example.orders.v1:orders.admin \
                    (Administer orders): Rebuild order indexes."
                ),
            "{result}"
        );
        let changed = text(8);
        assert!(
            changed.contains("An order changed.")
                && changed.contains(
                    "Subscribe is allowed by capability localhost/example.orders.v1:orders.read"
                ),
            "{result}"
        );
        assert_eq!(text(9), changed, "{result}");
        // An action with no description, errors or capability has no docs.
        assert_eq!(text(10), "", "{result}");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn source_writer_rejects_paths_outside_package() {
        let root = unique_temp_dir("invalid-output-path");
        let error = write_ts_sdk_sources(
            &root.join("sdk"),
            &[GeneratedTsSource {
                path: PathBuf::from("../escape.ts"),
                contents: "export {};\n".to_string(),
            }],
        )
        .unwrap_err();
        assert!(matches!(error, CodegenTsError::InvalidOutputPath(_)));
        assert!(!root.join("escape.ts").exists());
    }

    #[test]
    fn invalid_generated_ts_is_rejected_before_write() {
        let root = unique_temp_dir("invalid-ts-before-write");
        let target = root.join("out/broken.ts");
        let error = write_generated_file(&target, "export const broken = ;\n").unwrap_err();
        assert!(matches!(error, CodegenTsError::InvalidTypeScript { .. }));
        assert!(!target.exists());
    }

    /// Two `orders` APIs from different workspaces are qualified by their
    /// full IDs, and an RPC spelled as one of those qualified names gets its
    /// own method instead of sharing it, so a client can call all three.
    #[test]
    fn qualified_and_plain_actions_get_distinct_methods() {
        let runtime = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../builtin-contracts");
        let manifest = trellis_idl::project::read_manifest(&runtime.join("trellis.toml")).unwrap();
        let builtin = trellis_idl::compile_project(
            &manifest,
            trellis_idl::project::load_sources(&runtime, &manifest).unwrap(),
            BTreeMap::new(),
        )
        .unwrap();
        let dependency =
            |package: &str, workspace: Option<&str>, path: &str| trellis_idl::project::Dependency {
                package: package.into(),
                workspace: workspace.map(str::to_owned),
                version: None,
                path: Some(path.into()),
            };
        let compile = |workspace: Option<&str>,
                       name: &str,
                       dependencies: BTreeMap<String, trellis_idl::project::Dependency>,
                       graphs: BTreeMap<String, PackageGraph>,
                       source: &str| {
            trellis_idl::compile_project(
                &PackageManifest {
                    package: PackageMetadata {
                        name: name.into(),
                        workspace: workspace.map(str::to_owned),
                        version: "1.0.0".parse().unwrap(),
                    },
                    sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
                    dependencies,
                    generate: GenerateConfig::default(),
                },
                vec![SourceUnit {
                    alias: "main".into(),
                    path: "main.trellis".into(),
                    source: source.into(),
                }],
                graphs,
            )
            .unwrap()
        };
        // Each package names its model apart, since generated types share one
        // namespace.
        let orders = |workspace: &str, model: &str| {
            compile(
                Some(workspace),
                "krishi",
                BTreeMap::from([("trellis".into(), dependency("trellis", None, "../runtime"))]),
                BTreeMap::from([("trellis".into(), builtin.clone())]),
                &format!(
                    "model {model} {{ id: string; }}\napi orders@v1 {{ title \"Orders\"; \
                    description \"Orders.\"; rpc Get {{ input {model}; output {model}; }} \
                    capabilities {{ public {{ allows {{ rpc Get; }} }} }} }}\n"
                ),
            )
        };
        let graph = compile(
            None,
            "shop",
            BTreeMap::from([
                ("trellis".into(), dependency("trellis", None, "../runtime")),
                ("alpha".into(), dependency("krishi", None, "../alpha")),
                ("beta".into(), dependency("krishi", None, "../beta")),
            ]),
            BTreeMap::from([
                ("trellis".into(), builtin.clone()),
                ("alpha".into(), orders("ghcr.io/alpha", "AlphaOrder")),
                ("beta".into(), orders("ghcr.io/beta", "BetaOrder")),
            ]),
            r#"
            import { orders } from alpha;
            import { orders as betaOrders } from beta;
            model Cart { cart: string; }
            api shop@v1 {
              title "Shop";
              description "Shop.";
              rpc GhcrIoAlphaKrishiOrdersV1Get { input Cart; output Cart; }
              capabilities { public { allows { rpc GhcrIoAlphaKrishiOrdersV1Get; } } }
            }
            app Viewer {
              use orders { required capability public; }
              use betaOrders { required capability public; }
              use shop { required capability public; }
            }
            "#,
        );
        let root = unique_temp_dir("qualified");
        generate_ts_package(&graph, &root, "@example/generated").unwrap();
        fs::write(
            root.join("consumer.ts"),
            r#"
import { apps } from "./index.js";
import type { ConnectedTrellisClient } from "@oatscenter/trellis";

export async function call(client: ConnectedTrellisClient<typeof apps.Viewer.request>) {
  const alpha: string = (await client.ghcrIoAlphaKrishiOrdersV1Get({ id: "a" })).orThrow().id;
  const beta: string = (await client.ghcrIoBetaKrishiOrdersV1Get({ id: "b" })).orThrow().id;
  const cart: string = (await client.shopGhcrIoAlphaKrishiOrdersV1Get({ cart: "c" })).orThrow().cart;
  return [alpha, beta, cart];
}
"#,
        )
        .unwrap();
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(std::process::Command::new("node")
            .args([
                "-e",
                "require('node:fs').symlinkSync(process.argv[1], process.argv[2], 'junction')"
            ])
            .arg(repo.join("node_modules"))
            .arg(root.join("node_modules"))
            .status()
            .unwrap()
            .success());
        let output = std::process::Command::new("node")
            .arg(repo.join("node_modules/typescript/bin/tsc"))
            .args([
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--lib",
                "ESNext,DOM,DOM.Iterable",
                "--module",
                "NodeNext",
                "--allowImportingTsExtensions",
                "--resolveJsonModule",
            ])
            .arg(root.join("consumer.ts"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn chunk5_tree_shaking_disambiguation_reserved_names_and_strict_inputs() {
        let dependency = |package: &str, path: &str| trellis_idl::project::Dependency {
            package: package.into(),
            workspace: None,
            version: None,
            path: Some(path.into()),
        };
        let compile = |workspace: Option<&str>,
                       name: &str,
                       dependencies: BTreeMap<String, trellis_idl::project::Dependency>,
                       graphs: BTreeMap<String, PackageGraph>,
                       source: &str| {
            trellis_idl::compile_project(
                &PackageManifest {
                    package: PackageMetadata {
                        name: name.into(),
                        workspace: workspace.map(str::to_owned),
                        version: "1.0.0".parse().unwrap(),
                    },
                    sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
                    dependencies,
                    generate: GenerateConfig::default(),
                },
                vec![SourceUnit {
                    alias: "main".into(),
                    path: "main.trellis".into(),
                    source: source.into(),
                }],
                graphs,
            )
            .unwrap()
        };
        let dep_pkg = |workspace: &str, extra_apis: bool| {
            let mut src = String::from(
                "model Order { id: string; }\n\
                 model Colliding { id: string; note?: string; }\n\
                 model CollidingInput { tag: string; }\n\
                 model CollidingStrict { strictOnly: string; }\n\
                 api orders@v1 {\n\
                   title \"Orders\";\n\
                   description \"Orders.\";\n\
                   rpc WatchAvailability { input Order; output Order; }\n\
                   rpc Config { input Order; output Order; }\n\
                   rpc CheckCollision { input Colliding; output Colliding; }\n\
                   rpc UseCollidingInput { input CollidingInput; output CollidingInput; }\n\
                   rpc UseCollidingStrict { input CollidingStrict; output CollidingStrict; }\n\
                   capabilities { public { allows { rpc WatchAvailability; rpc Config; rpc CheckCollision; rpc UseCollidingInput; rpc UseCollidingStrict; } } }\n\
                 }\n",
            );
            if extra_apis {
                for i in 0..8 {
                    src.push_str(&format!(
                        "model Unused{i} {{ field{i}: string; }}\n\
                         api unused{i}@v1 {{\n\
                           title \"Unused {i}\";\n\
                           description \"Unused {i}.\";\n\
                           rpc Do{i} {{ input Unused{i}; output Unused{i}; }}\n\
                           capabilities {{ public {{ allows {{ rpc Do{i}; }} }} }}\n\
                         }}\n"
                    ));
                }
            }
            compile(
                Some(workspace),
                "orders",
                BTreeMap::new(),
                BTreeMap::new(),
                &src,
            )
        };
        let graph = compile(
            None,
            "shop",
            BTreeMap::from([
                ("alpha".into(), dependency("orders", "../alpha")),
                ("beta".into(), dependency("orders", "../beta")),
            ]),
            BTreeMap::from([
                ("alpha".into(), dep_pkg("ghcr.io/alpha", true)),
                ("beta".into(), dep_pkg("ghcr.io/beta", false)),
            ]),
            r#"
            import { orders } from alpha;
            import { orders as betaOrders } from beta;
            app Viewer {
              use orders { required capability public; }
              use betaOrders { required capability public; }
            }
            "#,
        );
        let root = unique_temp_dir("chunk5");
        generate_ts_package(&graph, &root, "@example/chunk5").unwrap();
        // Unused dependency APIs are tree-shaken away.
        assert!(!root.join("apis/unused0").exists());
        assert!(!root.join("apis/unused7").exists());
        fs::write(
            root.join("consumer.ts"),
            r#"
import { apps } from "./index.js";
import type { ConnectedTrellisClient } from "@oatscenter/trellis";
import type {
  GhcrIoAlphaOrdersOrderInput,
  GhcrIoAlphaOrdersOrder,
  GhcrIoAlphaOrdersCollidingStrictInput,
} from "./types/index.js";

export async function call(client: ConnectedTrellisClient<typeof apps.Viewer.request>) {
  // Reserved caller properties are qualified to `<api><Action>`.
  const a: GhcrIoAlphaOrdersOrder = (await client.ghcrIoAlphaOrdersOrdersV1WatchAvailability({ id: "1" })).orThrow();
  const b: GhcrIoAlphaOrdersOrder = (await client.ghcrIoAlphaOrdersOrdersV1Config({ id: "2" })).orThrow();
  // Open output preserves unknown wire fields.
  const _unknownField: unknown = a.futureWireField;
  // Strict *Input rejects unknown properties at compile time.
  // @ts-expect-error unknown property is rejected on strict OrderInput
  const _bad: GhcrIoAlphaOrdersOrderInput = { id: "3", bogus: 123 };
  // Same-package `Colliding` + `CollidingInput` + `CollidingStrict`:
  // `Colliding` still rejects misspelled fields, and `CollidingStrictInput`
  // remains bound to `CollidingStrict` (not stolen by `Colliding`'s fallback).
  const c = (await client.ghcrIoAlphaOrdersOrdersV1CheckCollision({ id: "4", note: "ok" })).orThrow();
  // @ts-expect-error misspelled optional field is rejected despite CollidingInput collision
  const _badCollision = client.ghcrIoAlphaOrdersOrdersV1CheckCollision({ id: "5", nt: "typo" });
  const _strictOk: GhcrIoAlphaOrdersCollidingStrictInput = { strictOnly: "yes" };
  // @ts-expect-error CollidingStrictInput must stay CollidingStrict's shape, not Colliding's
  const _strictWrong: GhcrIoAlphaOrdersCollidingStrictInput = { id: "6" };
  return [a, b, c, _unknownField, _bad, _badCollision, _strictOk, _strictWrong];
}
"#,
        )
        .unwrap();
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(std::process::Command::new("node")
            .args([
                "-e",
                "require('node:fs').symlinkSync(process.argv[1], process.argv[2], 'junction')"
            ])
            .arg(repo.join("node_modules"))
            .arg(root.join("node_modules"))
            .status()
            .unwrap()
            .success());
        let output = std::process::Command::new("node")
            .arg(repo.join("node_modules/typescript/bin/tsc"))
            .args([
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--lib",
                "ESNext,DOM,DOM.Iterable",
                "--module",
                "NodeNext",
                "--allowImportingTsExtensions",
                "--resolveJsonModule",
            ])
            .arg(root.join("consumer.ts"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_dir_all(root).unwrap();
    }
}
