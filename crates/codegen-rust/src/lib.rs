//! Rust source generation from native Trellis package semantics.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

use trellis_idl::{
    action_documentation, api_digest, api_documentation, canonical_package, field_documentation,
    participant_digest, type_documentation, ActionDefinition, ActionKind, ApiDefinition, ApiId,
    AppKind, AppRequestDefinition, CanonicalMode, InteractionDirection, InteractionSelection,
    ModelField, PackageGraph, PackageId, ParticipantDefinition, ParticipantKind, Primitive,
    ResourceDefinition, TypeDefinition, TypeExpression, TypeRef,
};

/// A failure while generating a Rust package.
#[derive(Debug, thiserror::Error)]
pub enum CodegenRustError {
    /// Generated names collide after Rust normalization.
    #[error("generated Rust identifier collision in {scope}: {identifier} from {originals:?}")]
    IdentifierCollision {
        /// Namespace containing the collision.
        scope: String,
        /// Colliding Rust identifier.
        identifier: String,
        /// Source names that normalize to the identifier.
        originals: Vec<String>,
    },
    /// Native semantic projection failed.
    #[error("could not project native Trellis semantics: {0}")]
    Semantic(String),
    /// Generated Rust did not parse.
    #[error("generated Rust source {path} is invalid: {source}")]
    InvalidRust {
        /// Relative generated source path.
        path: PathBuf,
        /// Parser diagnostic.
        source: syn::Error,
    },
    /// Filesystem access failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[derive(Debug)]
struct Source {
    path: PathBuf,
    contents: String,
}

/// A precompiled package whose nominal models can be reused by generated code.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RustModelBinding {
    package: String,
    version: semver::Version,
    digest: String,
    module: String,
    dependency: String,
    dependency_version: semver::Version,
}

impl RustModelBinding {
    /// Bind the exact root package to a Rust module exposing its generated models.
    ///
    /// The target module must export generated `__TRELLIS_MODEL_PACKAGE` metadata.
    /// Generation reuses models only for matching identity and semantic digest;
    /// generated constant checks also verify the module actually built by Cargo.
    pub fn from_package_manifest(
        graph: &PackageGraph,
        manifest: &str,
    ) -> Result<Self, CodegenRustError> {
        let _names = ModuleNames::install(graph);
        let manifest: toml::Value = toml::from_str(manifest).map_err(|error| {
            CodegenRustError::Semantic(format!("invalid model Cargo manifest: {error}"))
        })?;
        let package = manifest.get("package").ok_or_else(|| {
            CodegenRustError::Semantic("model manifest requires [package]".into())
        })?;
        let name = package
            .get("name")
            .and_then(toml::Value::as_str)
            .ok_or_else(|| CodegenRustError::Semantic("model package requires a name".into()))?;
        let version = package
            .get("version")
            .and_then(toml::Value::as_str)
            .ok_or_else(|| {
                CodegenRustError::Semantic("model package requires its own explicit version".into())
            })?;
        let dependency_version = semver::Version::parse(version).map_err(|error| {
            CodegenRustError::Semantic(format!("invalid model package version: {error}"))
        })?;
        Ok(Self {
            package: graph.root().as_str().into(),
            version: graph.root_package().version().clone(),
            digest: graph.root_digest().into(),
            module: format!(
                "{}::{}",
                name.replace('-', "_"),
                module_name(graph.root().as_str())
            ),
            dependency: name.into(),
            dependency_version,
        })
    }

    /// Read the bindings a built model crate provides from its Cargo manifest
    /// and its generated `generated/__types.rs`, one per package module that
    /// exports `__TRELLIS_MODEL_PACKAGE` metadata.
    ///
    /// Published `trellis-models` archives ship that generated source, so a
    /// crate Cargo resolved for a project can be bound without the compiler
    /// that produced it.
    ///
    /// # Errors
    /// Returns an error when the manifest lacks a name or version, or the
    /// generated source does not parse or declares no package metadata.
    pub fn from_model_crate(manifest: &str, types: &str) -> Result<Vec<Self>, CodegenRustError> {
        let manifest: toml::Value = toml::from_str(manifest).map_err(|error| {
            CodegenRustError::Semantic(format!("invalid model Cargo manifest: {error}"))
        })?;
        let package = manifest.get("package");
        let field = |key| package.and_then(|package| package.get(key)?.as_str());
        let (Some(name), Some(version)) = (field("name"), field("version")) else {
            return Err(CodegenRustError::Semantic(
                "model manifest requires a package name and version".into(),
            ));
        };
        let dependency_version = semver::Version::parse(version).map_err(|error| {
            CodegenRustError::Semantic(format!("invalid model package version: {error}"))
        })?;
        let file = syn::parse_file(types).map_err(|source| CodegenRustError::InvalidRust {
            path: "generated/__types.rs".into(),
            source,
        })?;
        let mut bindings = Vec::new();
        for item in file.items {
            let syn::Item::Mod(syn::ItemMod {
                ident: module,
                content: Some((_, items)),
                ..
            }) = item
            else {
                continue;
            };
            for item in items {
                let syn::Item::Const(constant) = item else {
                    continue;
                };
                if constant.ident != "__TRELLIS_MODEL_PACKAGE" {
                    continue;
                }
                let syn::Expr::Struct(metadata) = *constant.expr else {
                    continue;
                };
                let mut fields = BTreeMap::new();
                for field in metadata.fields {
                    if let (
                        syn::Member::Named(field_name),
                        syn::Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Str(value),
                            ..
                        }),
                    ) = (field.member, field.expr)
                    {
                        fields.insert(field_name.to_string(), value.value());
                    }
                }
                let (Some(package), Some(package_version), Some(digest)) = (
                    fields.remove("name"),
                    fields.remove("version"),
                    fields.remove("digest"),
                ) else {
                    return Err(CodegenRustError::Semantic(format!(
                        "model metadata in module {module} requires name, version, and digest"
                    )));
                };
                bindings.push(Self {
                    package,
                    version: semver::Version::parse(&package_version).map_err(|error| {
                        CodegenRustError::Semantic(format!(
                            "invalid model metadata version in module {module}: {error}"
                        ))
                    })?,
                    digest,
                    module: format!("{}::{module}", name.replace('-', "_")),
                    dependency: name.into(),
                    dependency_version: dependency_version.clone(),
                });
            }
        }
        if bindings.is_empty() {
            return Err(CodegenRustError::Semantic(format!(
                "model crate {name} {version} declares no generated model package metadata"
            )));
        }
        Ok(bindings)
    }

    /// Cargo package name of the crate providing these models.
    pub fn dependency(&self) -> &str {
        &self.dependency
    }

    /// Version of the crate providing these models.
    pub fn dependency_version(&self) -> &semver::Version {
        &self.dependency_version
    }

    // The semantic digest excludes the package's own version, so a model crate
    // that carries the same snapshot under another version provides the same models.
    fn matches(&self, graph: &PackageGraph, package: &trellis_idl::SemanticPackage) -> bool {
        self.package == package.identity().as_str()
            && graph.digest(package.identity()) == Some(self.digest.as_str())
    }
}

/// Explain, one line per package in `graph`, whether generation reuses a
/// published model crate for that package or emits its models inline.
///
/// A binding is reused only when package identity and semantic digest match
/// exactly; otherwise the line names the candidate whose digest differs.
pub fn describe_model_bindings(graph: &PackageGraph, bindings: &[RustModelBinding]) -> Vec<String> {
    graph
        .packages()
        .values()
        .map(|package| {
            let identity = package.identity().as_str();
            let digest = graph.digest(package.identity()).unwrap_or("unknown");
            let subject = format!("{identity}@{} (digest {digest})", package.version());
            if let Some(binding) = bindings
                .iter()
                .find(|binding| binding.matches(graph, package))
            {
                return format!(
                    "{subject}: reusing models from {} {} ({}), which provides {}@{} with \
                    the same digest",
                    binding.dependency,
                    binding.dependency_version,
                    binding.module,
                    binding.package,
                    binding.version
                );
            }
            let candidates = bindings
                .iter()
                .filter(|binding| binding.package == identity)
                .map(|binding| {
                    format!(
                        "{} {} provides {}@{} with digest {}, which differs",
                        binding.dependency,
                        binding.dependency_version,
                        binding.package,
                        binding.version,
                        binding.digest,
                    )
                })
                .collect::<Vec<_>>();
            if candidates.is_empty() {
                format!("{subject}: emitting models inline; no published model crate provides {identity}")
            } else {
                format!(
                    "{subject}: emitting models inline; {}",
                    candidates.join("; ")
                )
            }
        })
        .collect()
}

/// Render transport-independent models without any SDK dependency.
///
/// # Errors
/// Returns an error if generated Rust is invalid.
pub fn render_rust_models(
    graph: &PackageGraph,
    bindings: &[RustModelBinding],
) -> Result<String, CodegenRustError> {
    let _names = ModuleNames::install(graph);
    let source = render_internal_types(graph, None, bindings, "trellis_protocol");
    let syntax = syn::parse_file(&source).map_err(|source| CodegenRustError::InvalidRust {
        path: "__types.rs".into(),
        source,
    })?;
    Ok(prettyplease::unparse(&syntax))
}

/// Render one runtime-owned descriptor using the ordinary native action
/// renderer and the SDK's producer-built nominal wire types.
///
/// # Errors
/// Returns an error when the native API/action is absent or rendering fails.
pub fn render_runtime_action(
    graph: &PackageGraph,
    api_id: &str,
    kind: ActionKind,
    name: &str,
) -> Result<String, CodegenRustError> {
    let _names = ModuleNames::install(graph);
    let api = graph
        .packages()
        .values()
        .flat_map(|package| package.apis().iter())
        .find(|(id, _)| id.as_str() == api_id)
        .map(|(_, api)| api)
        .ok_or_else(|| CodegenRustError::Semantic(format!("missing runtime API {api_id}")))?;
    let (_, action) = api
        .actions()
        .iter()
        .find(|(id, _)| id.kind == kind && id.name == name)
        .ok_or_else(|| {
            CodegenRustError::Semantic(format!("missing runtime action {api_id}::{name}"))
        })?;
    let descriptor = render_action(graph, api, name, action)?;
    let namespace = action_module(kind);
    Ok(format!(
        "// Generated by Trellis. Do not edit.\nconst API_ID: &str = \
        {api_id:?};\npub mod {namespace} {{\n{descriptor}\n}}\n"
    ))
}

/// Render one ordinary generated crate from a resolved native package graph.
///
/// The caller owns staging and atomic publication of `out_dir`.
///
/// # Errors
///
/// Returns an error before writing when generated identifiers collide or source
/// rendering fails, and returns I/O errors while writing the caller's staging tree.
pub fn generate_rust_package(
    graph: &PackageGraph,
    out_dir: &Path,
    name: &str,
    model_bindings: &[RustModelBinding],
) -> Result<(), CodegenRustError> {
    let _names = ModuleNames::install(graph);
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
    // The SDK names models through the trellis-rs it depends on, so they come
    // from the exact trellis-models crate that trellis-rs links, wherever Cargo
    // resolved it from, and are the types trellis-rs exposes.
    let model_bindings = model_bindings
        .iter()
        .map(|binding| {
            let module = binding
                .module
                .strip_prefix("trellis_models::")
                .filter(|_| binding.dependency == "trellis-models")
                .ok_or_else(|| {
                    CodegenRustError::Semantic(format!(
                        "generated SDKs reuse models only from the trellis-models that \
                        trellis-rs links, not {}",
                        binding.dependency
                    ))
                })?;
            Ok(RustModelBinding {
                module: format!("trellis_rs::models::{module}"),
                ..binding.clone()
            })
        })
        .collect::<Result<Vec<_>, CodegenRustError>>()?;
    let model_bindings = model_bindings.as_slice();
    let mut bindings = BTreeSet::new();
    for binding in model_bindings {
        syn::parse_str::<syn::Path>(&binding.module).map_err(|error| {
            CodegenRustError::Semantic(format!("invalid model binding module: {error}"))
        })?;
        if !bindings.insert((&binding.package, &binding.digest)) {
            return Err(CodegenRustError::Semantic(format!(
                "multiple model providers for {} with digest {}",
                binding.package, binding.digest
            )));
        }
    }

    let needs_evidence = !root.participants().is_empty()
        || root
            .app_requests()
            .values()
            .any(|request| !request.config().is_empty());
    let evidence_mod = if needs_evidence {
        "#[doc(hidden)]\npub mod __evidence;\n"
    } else {
        ""
    };
    let mut sources = vec![
        Source {
            path: "src/lib.rs".into(),
            contents: format!(
                "// Generated by Trellis. Do not edit.\n//! Generated Trellis APIs, \
                participants, and wire types.\n\nconst _: () = \
                trellis_rs::generated::assert_abi(1);\npub use \
                trellis_rs::generated::PaginationError;\n{evidence_mod}#[doc(hidden)]\n\
                pub mod __types;\npub mod apis;\npub mod participants;\npub mod types;\n\
                pub use __types::CursorQuery;\npub use types::*;\n"
            ),
        },
        Source {
            path: "src/__types.rs".into(),
            contents: render_internal_types(
                graph,
                Some(&all_reachable_types),
                model_bindings,
                "trellis_rs::protocol",
            ),
        },
        Source {
            path: "src/types.rs".into(),
            contents: render_type_exports(graph, &public_types, true),
        },
        Source {
            path: "src/apis/mod.rs".into(),
            contents: render_namespace(
                graph
                    .packages()
                    .values()
                    .flat_map(|package| package.apis().keys())
                    .filter(|id| reachable_apis.contains(*id))
                    .map(ApiId::as_str),
            ),
        },
        Source {
            path: "src/participants/mod.rs".into(),
            contents: render_namespace(root.participants().keys().map(|id| id.as_str())),
        },
        Source {
            path: "src/apps/mod.rs".into(),
            contents: render_namespace(root.app_requests().keys().map(|id| id.as_str())),
        },
    ];

    sources[0].contents.push_str("pub mod apps;\n");
    for package in graph.packages().values() {
        for api in package.apis().values() {
            if !reachable_apis.contains(api.identity()) {
                continue;
            }
            sources.push(Source {
                path: PathBuf::from("src/apis")
                    .join(module_name(api.identity().as_str()))
                    .join("mod.rs"),
                contents: render_api(graph, api)?,
            });
        }
    }

    if needs_evidence {
        sources.push(Source {
            path: "src/__evidence.rs".into(),
            contents: render_evidence(graph)?,
        });
    }
    for (id, request) in root.app_requests() {
        sources.push(Source {
            path: PathBuf::from("src/apps")
                .join(module_name(id.as_str()))
                .join("mod.rs"),
            contents: render_app_request(graph, request)?,
        });
    }
    for (id, participant) in root.participants() {
        sources.push(Source {
            path: PathBuf::from("src/participants")
                .join(module_name(id.as_str()))
                .join("mod.rs"),
            contents: render_participant(
                graph,
                participant,
                participant_types.get(id).expect("participant type closure"),
            )?,
        });
    }

    for source in &mut sources {
        let syntax =
            syn::parse_file(&source.contents).map_err(|error| CodegenRustError::InvalidRust {
                path: source.path.clone(),
                source: error,
            })?;
        source.contents = prettyplease::unparse(&syntax);
    }

    sources.push(Source {
        path: "Cargo.toml".into(),
        contents: format!(
            "# Generated by Trellis. Do not edit.\n[package]\nname = {name:?}\n\
            version = {:?}\nedition = \"2021\"\npublish = false\n\n\
            [package.metadata.trellis]\ngenerated = true\n\n[dependencies]\n\
            trellis-rs = \"{}\"\n\
            serde = {{ version = \"1.0\", features = \
            [\"derive\"] }}\nserde_json = \"1.0\"\nfutures-util = \"0.3\"\n",
            root.version().to_string(),
            env!("CARGO_PKG_VERSION"),
        ),
    });

    for source in sources {
        let path = out_dir.join(source.path);
        fs::create_dir_all(path.parent().expect("generated file parent"))?;
        fs::write(path, source.contents)?;
    }
    Ok(())
}

fn reject_type_export_collisions(
    context: &str,
    types: &BTreeSet<TypeRef>,
) -> Result<(), CodegenRustError> {
    let mut by_package: BTreeMap<&trellis_idl::PackageId, Vec<(&str, String)>> = BTreeMap::new();
    for reference in types {
        by_package
            .entry(&reference.package)
            .or_default()
            .push((reference.id.as_str(), type_name(reference.id.as_str())));
    }
    for (package, entries) in by_package {
        reject_collisions(&format!("{context} in package {package}"), entries)?;
    }
    let exported = barrel_type_export_names(types);
    reject_collisions(
        context,
        types.iter().map(|reference| {
            let alias = exported
                .get(reference)
                .map_or_else(|| type_name(reference.id.as_str()), Clone::clone);
            (reference.id.as_str(), alias)
        }),
    )
}

fn barrel_type_export_names(types: &BTreeSet<TypeRef>) -> BTreeMap<TypeRef, String> {
    let items: Vec<(String, String)> = types
        .iter()
        .map(|reference| {
            let full = format!("{}.{}", reference.package.as_str(), reference.id.as_str());
            let preferred = type_name(reference.id.as_str());
            (full, preferred)
        })
        .collect();
    let names = trellis_idl::generated_names(
        items
            .iter()
            .map(|(full, preferred)| (full.as_str(), preferred.clone())),
        type_name,
    );
    types
        .iter()
        .map(|reference| {
            let full = format!("{}.{}", reference.package.as_str(), reference.id.as_str());
            let alias = names
                .get(full.as_str())
                .cloned()
                .unwrap_or_else(|| type_name(reference.id.as_str()));
            (reference.clone(), alias)
        })
        .collect()
}

fn validate_names(
    graph: &PackageGraph,
    public_types: &BTreeSet<TypeRef>,
    participant_types: &BTreeMap<&trellis_idl::ParticipantId, BTreeSet<TypeRef>>,
) -> Result<(), CodegenRustError> {
    let root = graph.root_package();
    reject_type_export_collisions("types", public_types)?;
    for (participant, types) in participant_types {
        reject_type_export_collisions(
            &format!("participant {} types", participant.as_str()),
            types,
        )?;
    }
    for participant in root.participants().values() {
        let mut methods = vec![
            ("from_generated", "from_generated".to_owned()),
            ("availability", "availability".to_owned()),
            ("watch_availability", "watch_availability".to_owned()),
        ];
        if participant.kind() == ParticipantKind::Device {
            methods.push(("connect", "connect".to_owned()));
            methods.push(("health", "health".to_owned()));
        }
        if participant.companion().is_some() {
            methods.push(("companion", "companion".to_owned()));
        }
        if participant
            .uses()
            .keys()
            .chain(participant.implements())
            .filter_map(|id| graph.api(id))
            .any(|api| {
                api.definition()
                    .actions()
                    .values()
                    .any(|action| matches!(action, ActionDefinition::Rpc { download: true, .. }))
            })
        {
            methods.push(("download_transfer", "download_transfer".to_owned()));
        }
        methods.extend(
            participant
                .uses()
                .keys()
                .map(|id| (id.as_str(), module_name(id.as_str()))),
        );
        methods.extend(
            participant
                .resources()
                .iter()
                .filter(|(_, resource)| !matches!(resource, ResourceDefinition::Job { .. }))
                .map(|(name, _)| (name.as_str(), rust_ident(&key_to_snake(name.as_str())))),
        );
        let has_config = !participant.config().is_empty();
        if participant.kind() == ParticipantKind::Device && has_config {
            methods.push(("<config settings>", "config".to_owned()));
        }
        reject_collisions(
            &format!("participant {} Client methods", participant.identity()),
            methods,
        )?;
        reject_collisions(
            &format!("participant {} Config fields", participant.identity()),
            participant
                .config()
                .keys()
                .map(|name| (name.as_str(), rust_ident(&key_to_snake(name)))),
        )?;
        if participant.kind() == ParticipantKind::Service {
            let mut methods = vec![("new", "new".to_owned()), ("client", "client".to_owned())];
            if has_config {
                methods.push(("<config settings>", "config".to_owned()));
            }
            methods.extend(
                participant
                    .implements()
                    .iter()
                    .filter(|id| has_provider_accessor(graph, id))
                    .map(|id| (id.as_str(), module_name(id.as_str()))),
            );
            for (name, resource) in participant.resources() {
                let method = rust_ident(&key_to_snake(name.as_str()));
                match resource {
                    ResourceDefinition::Job { .. } => methods.extend([
                        (name.as_str(), format!("create_{method}")),
                        (name.as_str(), format!("submit_{method}")),
                        (name.as_str(), format!("{method}_updates")),
                        (name.as_str(), format!("prepare_{method}")),
                        (name.as_str(), format!("register_{method}")),
                        (name.as_str(), format!("register_{method}_with_concurrency")),
                        ("<jobs client>", "jobs_client".to_owned()),
                    ]),
                    ResourceDefinition::State { .. } => {}
                    _ => methods.push((name.as_str(), method)),
                }
            }
            methods.sort();
            methods.dedup();
            reject_collisions(
                &format!("participant {} Provider methods", participant.identity()),
                methods,
            )?;
        }
    }
    for request in root.app_requests().values() {
        let mut methods = vec![
            ("from_generated", "from_generated".to_owned()),
            ("availability", "availability".to_owned()),
            ("watch_availability", "watch_availability".to_owned()),
        ];
        if request.kind() == AppKind::Native {
            methods.push(("connect", "connect".to_owned()));
        }
        if !request.config().is_empty() {
            methods.push(("<config settings>", "config".to_owned()));
        }
        if request.uses().iter().any(|(id, selection)| {
            graph.api(id).is_some_and(|api| {
                selection.actions.iter().any(|selected| {
                    matches!(
                        api.definition().actions().get(&selected.action),
                        Some(ActionDefinition::Rpc { download: true, .. })
                    )
                })
            })
        }) {
            methods.push(("download_transfer", "download_transfer".to_owned()));
        }
        methods.extend(
            request
                .uses()
                .keys()
                .map(|id| (id.as_str(), module_name(id.as_str()))),
        );
        if !request.states().is_empty()
            && !request
                .uses()
                .keys()
                .any(|id| id.as_str() == "trellis.state@v1")
        {
            methods.push(("trellis.state@v1", module_name("trellis.state@v1")));
        }
        methods.extend(
            request
                .states()
                .keys()
                .map(|name| (name.as_str(), rust_ident(&key_to_snake(name.as_str())))),
        );
        reject_collisions(
            &format!("app {} Client methods", request.identity()),
            methods,
        )?;
        reject_collisions(
            &format!("app {} Config fields", request.identity()),
            request
                .config()
                .keys()
                .map(|name| (name.as_str(), rust_ident(&key_to_snake(name)))),
        )?;
    }
    for package in graph.packages().values() {
        for (id, definition) in package.types() {
            match definition {
                // Models carry a generated `extra` field for unknown wire
                // fields and enums an `Unknown` variant for unknown values.
                TypeDefinition::Model(fields) => reject_collisions(
                    &format!("model {id}"),
                    fields
                        .keys()
                        .map(|field| (field.as_str(), rust_ident(&key_to_snake(field))))
                        .chain([("<unknown fields>", "extra".to_owned())]),
                )?,
                TypeDefinition::Enum(values) => reject_collisions(
                    &format!("enum {id}"),
                    values
                        .iter()
                        .map(|value| (value.as_str(), variant_name(value)))
                        .chain([("<unknown values>", "Unknown".to_owned())]),
                )?,
                TypeDefinition::Alias(_) => {}
            }
        }
        for api in package.apis().values() {
            reject_collisions(
                &format!("API {} actions", api.identity()),
                api.actions()
                    .keys()
                    .map(|action| (action.name.as_str(), type_name(&action.name))),
            )?;
            reject_collisions(
                &format!("API {} errors", api.identity()),
                api.errors()
                    .keys()
                    .map(|error| (error.as_str(), type_name(error))),
            )?;
        }
    }
    Ok(())
}

fn reject_collisions<'a>(
    scope: &str,
    values: impl IntoIterator<Item = (&'a str, String)>,
) -> Result<(), CodegenRustError> {
    let mut normalized: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (source, identifier) in values {
        normalized
            .entry(identifier)
            .or_default()
            .push(source.into());
    }
    if let Some((identifier, originals)) = normalized.into_iter().find(|(_, names)| names.len() > 1)
    {
        return Err(CodegenRustError::IdentifierCollision {
            scope: scope.into(),
            identifier,
            originals,
        });
    }
    Ok(())
}

fn render_namespace<'a>(ids: impl IntoIterator<Item = &'a str>) -> String {
    ids.into_iter()
        .map(|id| format!("pub mod {};", module_name(id)))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

/// `protocol` is the path the generated crate names `trellis-protocol` by.
fn render_internal_types(
    graph: &PackageGraph,
    reachable: Option<&BTreeSet<TypeRef>>,
    model_bindings: &[RustModelBinding],
    protocol: &str,
) -> String {
    let mut out = format!(
        "// Shared nominal wire definitions.\n\npub use \
        {protocol}::model::{{present_optional, Bytes, CursorPage, CursorPageInfo, \
        BareUlid, CursorQuery, Int64, Nullable, Number, Timestamp, Uint64, Ulid}};\n\n",
    );
    let recursive = recursive_model_edges(graph);
    for package in graph.packages().values() {
        if let Some(reachable) = reachable {
            let has_reachable = package.types().keys().any(|id| {
                reachable.contains(&TypeRef {
                    package: package.identity().clone(),
                    id: id.clone(),
                })
            });
            if !has_reachable {
                continue;
            }
        }
        out.push_str(&format!(
            "pub mod {} {{\n",
            module_name(package.identity().as_str())
        ));
        let digest = graph
            .digest(package.identity())
            .expect("compiled package digest");
        let identity = format!(
            "{protocol}::model::ModelPackage {{ name: {:?}, version: {:?}, \
            digest: {digest:?} }}",
            package.identity().as_str(),
            package.version().to_string()
        );
        if let Some(binding) = model_bindings
            .iter()
            .find(|binding| binding.matches(graph, package))
        {
            out.push_str(&format!(
                "const _: () = {protocol}::model::assert_model_binding({identity}, \
                {module}::__TRELLIS_MODEL_PACKAGE);\npub use {module}::*;\n}}\n",
                module = binding.module,
            ));
            continue;
        }
        out.push_str(&format!(
            "#[doc(hidden)]\npub const __TRELLIS_MODEL_PACKAGE: \
            {protocol}::model::ModelPackage = {identity};\n"
        ));
        for (id, definition) in package.types() {
            if let Some(reachable) = reachable {
                if !reachable.contains(&TypeRef {
                    package: package.identity().clone(),
                    id: id.clone(),
                }) {
                    continue;
                }
            }
            out.push_str(&render_type_definition(
                graph,
                package.identity(),
                id.as_str(),
                definition,
                &recursive,
            ));
        }
        out.push_str("}\n");
    }
    out
}

fn render_type_definition(
    graph: &PackageGraph,
    package: &PackageId,
    id: &str,
    definition: &TypeDefinition,
    recursive: &BTreeSet<(TypeRef, TypeRef)>,
) -> String {
    let name = type_name(id);
    let docs = rust_docs(&type_documentation(graph, package, id, definition));
    match definition {
        TypeDefinition::Model(fields) => {
            let source = TypeRef {
                package: package.clone(),
                id: graph
                    .package(package)
                    .expect("package")
                    .types()
                    .keys()
                    .find(|value| value.as_str() == id)
                    .expect("type")
                    .clone(),
            };
            let mut out = format!(
                "{docs}#[derive(Clone, Debug, PartialEq, serde::Serialize, \
                serde::Deserialize)]\npub struct {name} {{\n"
            );
            for (field, value) in fields {
                out.push_str(&rust_docs(&field_documentation(
                    graph, package, id, field, value,
                )));
                let rust_field = rust_ident(&key_to_snake(field));
                if rust_field.trim_start_matches("r#") != field {
                    out.push_str(&format!("#[serde(rename = {field:?})]\n"));
                }
                // Serde reads a null optional field as `None`; a nullable
                // one must keep its explicit null.
                let mut nullable = &value.ty;
                let mut seen = BTreeSet::new();
                while let TypeExpression::Named(reference) = nullable {
                    match graph
                        .package(&reference.package)
                        .and_then(|package| package.types().get(&reference.id))
                    {
                        Some(TypeDefinition::Alias(expression)) if seen.insert(reference) => {
                            nullable = expression;
                        }
                        _ => break,
                    }
                }
                // A present null in an optional `json` field is a value too.
                if value.optional
                    && matches!(
                        nullable,
                        TypeExpression::Nullable(_) | TypeExpression::Primitive(Primitive::Json, _)
                    )
                {
                    out.push_str(
                        "#[serde(default, deserialize_with = \
                        \"crate::__types::present_optional\", \
                        skip_serializing_if = \"Option::is_none\")]\n",
                    );
                } else if value.optional {
                    out.push_str("#[serde(default, skip_serializing_if = \"Option::is_none\")]\n");
                }
                let ty = render_expr(&value.ty, Some(&source), recursive);
                let ty = if value.optional {
                    format!("Option<{ty}>")
                } else {
                    ty
                };
                out.push_str(&format!("pub {rust_field}: {ty},\n"));
            }
            // Open wire models round-trip unknown own fields so additively
            // extended payloads survive a decode/encode (parity with the
            // generated TypeScript codecs).
            out.push_str(
                "#[serde(flatten)]\npub extra: serde_json::Map<String, serde_json::Value>,\n",
            );
            out.push_str("}\n");
            out
        }
        TypeDefinition::Enum(values) => {
            let mut out =
                format!("{docs}#[derive(Clone, Debug, PartialEq, Eq)]\npub enum {name} {{\n");
            for value in values {
                out.push_str(&format!("{},\n", variant_name(value)));
            }
            out.push_str("Unknown(String),\n}\n");
            out.push_str(&format!(
                "impl {name} {{ pub fn as_str(&self) -> &str {{ match self {{\n"
            ));
            for value in values {
                out.push_str(&format!("Self::{} => {value:?},\n", variant_name(value)));
            }
            out.push_str("Self::Unknown(value) => value,\n} } }\n");
            out.push_str(&format!(
                "impl AsRef<str> for {name} {{ fn as_ref(&self) -> &str {{ \
                self.as_str() }} }}\nimpl std::fmt::Display for {name} {{ fn \
                fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> \
                std::fmt::Result {{ formatter.write_str(self.as_str()) }} }}\nimpl \
                serde::Serialize for {name} {{ fn serialize<S: \
                serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {{ \
                serializer.serialize_str(self.as_str()) }} }}\n"
            ));
            // Open enums map every string; unknown values are preserved.
            out.push_str(&format!(
                "impl From<String> for {name} {{ fn from(value: String) -> Self {{ \
                match value.as_str() {{\n"
            ));
            for value in values {
                out.push_str(&format!("{value:?} => Self::{},\n", variant_name(value)));
            }
            out.push_str("_ => Self::Unknown(value),\n} } }\n");
            out.push_str(&format!(
                "impl From<&str> for {name} {{ fn from(value: &str) -> Self {{ \
                Self::from(value.to_owned()) }} }}\nimpl<'de> \
                serde::Deserialize<'de> for {name} {{ fn deserialize<D: \
                serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> \
                {{ Ok(Self::from(<String as \
                serde::Deserialize>::deserialize(deserializer)?)) }} }}\n"
            ));
            out
        }
        TypeDefinition::Alias(expression) if is_named_scalar(graph, expression) => {
            let inner = render_expr(expression, None, recursive);
            let primitive = scalar_primitive(graph, expression).expect("named scalar primitive");
            let derives = match primitive {
                Primitive::Number => "Clone, Copy, Debug, PartialEq, PartialOrd",
                Primitive::Json => "Clone, Debug, PartialEq",
                Primitive::Bytes => "Clone, Debug, PartialEq, Eq",
                Primitive::Bool
                | Primitive::Int32
                | Primitive::Uint32
                | Primitive::Int64
                | Primitive::Uint64 => "Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord",
                Primitive::String
                | Primitive::Timestamp
                | Primitive::Ulid
                | Primitive::BareUlid => "Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash",
            };
            let mut out = format!(
                "{docs}#[derive({derives}, serde::Serialize, serde::Deserialize)]\n\
                #[serde(transparent)]\npub struct {name}(pub {inner});\nimpl \
                std::ops::Deref for {name} {{ type Target = {inner}; fn deref(&self) \
                -> &Self::Target {{ &self.0 }} }}\nimpl From<{inner}> for {name} {{ fn \
                from(value: {inner}) -> Self {{ Self(value) }} }}\n"
            );
            if matches!(primitive, Primitive::Ulid | Primitive::BareUlid) {
                out.push_str(&format!(
                    "impl std::fmt::Display for {name} {{ fn fmt(&self, formatter: &mut \
                    std::fmt::Formatter<'_>) -> std::fmt::Result {{ self.0.fmt(formatter) }} }}\n"
                ));
            } else if matches!(primitive, Primitive::String | Primitive::Timestamp) {
                out.push_str(&format!(
                    "impl AsRef<str> for {name} {{ fn as_ref(&self) -> &str {{ \
                    self.0.as_ref() }} }}\nimpl std::fmt::Display for {name} {{ fn \
                    fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> \
                    std::fmt::Result {{ formatter.write_str(self.as_ref()) }} }}\n"
                ));
            }
            out
        }
        TypeDefinition::Alias(expression) => {
            format!(
                "{docs}pub type {name} = {};\n",
                render_expr(expression, None, recursive)
            )
        }
    }
}

fn is_named_scalar(graph: &PackageGraph, expression: &TypeExpression) -> bool {
    match expression {
        TypeExpression::Primitive(..) => true,
        TypeExpression::Named(reference) => graph
            .package(&reference.package)
            .and_then(|package| package.types().get(&reference.id))
            .is_some_and(|definition| {
                matches!(definition, TypeDefinition::Alias(value) if is_named_scalar(graph, value))
            }),
        _ => false,
    }
}

fn scalar_primitive(graph: &PackageGraph, expression: &TypeExpression) -> Option<Primitive> {
    match expression {
        TypeExpression::Primitive(primitive, _) => Some(*primitive),
        TypeExpression::Named(reference) => graph
            .package(&reference.package)
            .and_then(|package| package.types().get(&reference.id))
            .and_then(|definition| match definition {
                TypeDefinition::Alias(value) => scalar_primitive(graph, value),
                _ => None,
            }),
        _ => None,
    }
}

fn render_expr(
    expression: &TypeExpression,
    model: Option<&TypeRef>,
    recursive: &BTreeSet<(TypeRef, TypeRef)>,
) -> String {
    match expression {
        TypeExpression::Primitive(primitive, _) => match primitive {
            Primitive::String => "String".into(),
            Primitive::Bool => "bool".into(),
            Primitive::Int32 => "i32".into(),
            Primitive::Uint32 => "u32".into(),
            Primitive::Int64 => "crate::__types::Int64".into(),
            Primitive::Uint64 => "crate::__types::Uint64".into(),
            Primitive::Number => "crate::__types::Number".into(),
            Primitive::Bytes => "crate::__types::Bytes".into(),
            Primitive::Timestamp => "crate::__types::Timestamp".into(),
            Primitive::Ulid => "crate::__types::Ulid".into(),
            Primitive::BareUlid => "crate::__types::BareUlid".into(),
            Primitive::Json => "serde_json::Value".into(),
        },
        TypeExpression::Named(reference) => {
            let path = type_path(reference);
            if model.is_some_and(|source| recursive.contains(&(source.clone(), reference.clone())))
            {
                format!("Box<{path}>")
            } else {
                path
            }
        }
        TypeExpression::List(item, _) => {
            format!("Vec<{}>", render_expr(item, None, recursive))
        }
        TypeExpression::Map(value) => format!(
            "std::collections::BTreeMap<String, {}>",
            render_expr(value, None, recursive)
        ),
        TypeExpression::Nullable(value) => format!(
            "crate::__types::Nullable<{}>",
            render_expr(value, model, recursive)
        ),
        TypeExpression::CursorQuery => "crate::__types::CursorQuery".into(),
        TypeExpression::CursorPage(value) => format!(
            "crate::__types::CursorPage<{}>",
            render_expr(value, None, recursive)
        ),
    }
}

/// The participant's or application's typed settings and the field list the SDK applies them by.
fn render_config_fields(
    config: &BTreeMap<String, trellis_idl::ConfigFieldDefinition>,
    owner_kind: &str,
) -> String {
    let mut out = format!(
        "/// Settings this {owner_kind} declares, as Trellis delivers them.\n\
        #[derive(Clone, Debug, PartialEq, serde::Deserialize)]\npub struct Config {{\n"
    );
    let mut fields = Vec::new();
    for (name, field) in config {
        out.push_str(&format!(
            "{}#[serde(rename = {name:?})]\npub {}: {},\n",
            rust_docs(&[field.docs.title.clone(), field.docs.description.clone()]),
            rust_ident(&key_to_snake(name)),
            render_expr(&field.ty, None, &BTreeSet::new())
        ));
        fields.push(format!(
            "trellis_rs::generated::ConfigField {{ name: {name:?}, required: {}, \
            secret: {}, restart: {} }}",
            field.default.is_none(),
            field.secret,
            field.restart
        ));
    }
    out.push_str("}\n");
    out.push_str(&format!(
        "pub const CONFIG_FIELDS: &[trellis_rs::generated::ConfigField] = &[{}];\n",
        fields.join(", ")
    ));
    out
}

fn render_config(participant: &ParticipantDefinition) -> String {
    render_config_fields(participant.config(), "participant")
}

fn type_path(reference: &TypeRef) -> String {
    format!(
        "crate::__types::{}::{}",
        module_name(reference.package.as_str()),
        type_name(reference.id.as_str())
    )
}

fn render_type_exports(graph: &PackageGraph, types: &BTreeSet<TypeRef>, public: bool) -> String {
    let visibility = if public { "pub " } else { "" };
    let exported = barrel_type_export_names(types);
    let mut out = String::from("//! Generated wire type exports.\n");
    for reference in types {
        let local = type_name(reference.id.as_str());
        let alias = exported
            .get(reference)
            .map(String::as_str)
            .unwrap_or(local.as_str());
        if alias == local {
            out.push_str(&format!(
                "{visibility}use crate::__types::{}::{local};\n",
                module_name(reference.package.as_str()),
            ));
        } else {
            out.push_str(&format!(
                "{visibility}use crate::__types::{}::{local} as {alias};\n",
                module_name(reference.package.as_str()),
            ));
        }
    }
    if types.iter().any(|reference| {
        type_contains_special(graph, reference, Primitive::Int64)
            || type_contains_special(graph, reference, Primitive::Uint64)
            || type_contains_special(graph, reference, Primitive::Number)
            || type_contains_special(graph, reference, Primitive::Bytes)
    }) {
        out.push_str(&format!(
            "{visibility}use crate::__types::{{Bytes, Int64, Number, Uint64}};\n"
        ));
    }
    out
}

fn render_api(graph: &PackageGraph, api: &ApiDefinition) -> Result<String, CodegenRustError> {
    let digest = api_digest(graph, api.identity()).map_err(semantic)?;
    let mut out = format!(
        "//! Generated API `{}`.\n{}\npub const API_ID: &str = {:?};\npub const \
        API_DIGEST: &str = {digest:?};\n\npub struct Api;\nimpl \
        trellis_rs::generated::ApiDescriptor for Api {{ const ID: \
        &'static str = API_ID; }}\n",
        api.identity(),
        rust_inner_docs(&api_documentation(api)),
        api.identity().as_str()
    );
    out.push_str("\npub mod errors {\n");
    for (name, payload) in api.errors() {
        let rust_name = type_name(name);
        out.push_str(&format!(
            "#[derive(Clone, Debug, PartialEq, serde::Serialize, \
            serde::Deserialize)]\npub struct {rust_name} {{ #[serde(flatten)] pub \
            error: trellis_rs::generated::SerializableErrorData,"
        ));
        out.push_str(" }\n");
        if let Some(payload) = payload {
            out.push_str(&format!(
                "impl {rust_name} {{ pub fn payload(&self) -> Result<{}, \
                serde_json::Error> {{ serde_json::from_value(serde_json::Value::Object(\
                self.error.extra.clone())) }} }}\n",
                type_path(payload)
            ));
        }
        let qualified = format!("{}::{name}", api.identity());
        // An unexpected failure's message says nothing; its ID finds the
        // server's log line, so the error shows it.
        let display = if name == "UnexpectedError" {
            "write!(formatter, \"{} (Reference: {})\", self.error.message, self.error.id)"
        } else {
            "formatter.write_str(&self.error.message)"
        };
        out.push_str(&format!(
            "impl std::fmt::Display for {rust_name} {{ fn fmt(&self, formatter: \
            &mut std::fmt::Formatter<'_>) -> std::fmt::Result {{ \
            {display} }} }}\nimpl std::error::Error \
            for {rust_name} {{}}\nimpl trellis_rs::generated::TrellisError for \
            {rust_name} {{ const TYPE: &'static str = {qualified:?}; }}\n"
        ));
    }
    out.push_str("}\n");

    for kind in [
        ActionKind::Rpc,
        ActionKind::Operation,
        ActionKind::Event,
        ActionKind::Live,
    ] {
        out.push_str(&format!("\npub mod {} {{\n", action_module(kind)));
        for (id, action) in api.actions().iter().filter(|(id, _)| id.kind == kind) {
            out.push_str(&render_action(graph, api, &id.name, action)?);
        }
        out.push_str("}\n");
    }
    out.push_str(
        "\n/// Registers metadata for every RPC in this API.\npub fn \
        register_rpc_metadata(router: &mut trellis_rs::service::Router) {\nlet \
        _ = router;\n",
    );
    for (id, _) in api
        .actions()
        .iter()
        .filter(|(id, _)| id.kind == ActionKind::Rpc)
    {
        out.push_str(&format!(
            "router.register_rpc_metadata::<rpc::{}>();\n",
            type_name(&id.name)
        ));
    }
    out.push_str("}\n");
    out.push_str(&render_api_facades(graph, api));
    Ok(out)
}

fn render_api_facades(graph: &PackageGraph, api: &ApiDefinition) -> String {
    let mut out = render_api_client(graph, api, None);
    render_api_provider(graph, api, &mut out);
    out
}

fn render_api_client(
    graph: &PackageGraph,
    api: &ApiDefinition,
    selection: Option<&InteractionSelection>,
) -> String {
    if api.actions().is_empty() || selection.is_some_and(|selected| selected.actions.is_empty()) {
        return "#[derive(Clone)]\npub struct Client;\nimpl Client { pub fn \
            from_generated(_inner: trellis_rs::generated::Client) -> Self { Self } \
            }\n"
        .into();
    }
    let mut out = String::from(
        "#[derive(Clone)]\npub struct Client { inner: \
        trellis_rs::generated::Client }\nimpl Client {\npub fn \
        from_generated(inner: trellis_rs::generated::Client) -> Self { Self { \
        inner } }\n",
    );
    for (id, action) in api.actions() {
        if selection.is_some_and(|selection| {
            !selection
                .actions
                .iter()
                .any(|selected| &selected.action == id)
        }) {
            continue;
        }
        let name = type_name(&id.name);
        let method = rust_ident(&key_to_snake(&id.name));
        let docs = rust_docs(&action_documentation(graph, api, id, action));
        match action {
            ActionDefinition::Rpc {
                errors,
                output,
                pagination,
                ..
            } => {
                let error = if errors.is_empty() {
                    "std::convert::Infallible".to_owned()
                } else {
                    format!("rpc::{name}Error")
                };
                out.push_str(&format!(
                    "{docs}pub async fn {method}(&self, input: &rpc::{name}Input) -> \
                    Result<rpc::{name}Output, trellis_rs::client::CallError<{error}>> {{ \
                    self.inner.call::<rpc::{name}>(input).await }}\n"
                ));
                if pagination.is_some() {
                    let item = cursor_page_item(graph, output)
                        .expect("cursor pagination output validated by the IDL compiler");
                    out.push_str(&format!(
                        "/// Every page of `{method}`, read lazily from the input's \
                        cursor.\n///\n{docs}pub fn {method}_pages(&self, input: rpc::{name}Input) -> \
                        futures_util::stream::BoxStream<'static, Result<rpc::{name}Output, \
                        crate::PaginationError<{error}>>> {{\nlet client = self.clone();\nlet \
                        initial = input.page.as_ref().and_then(|page| page.cursor.clone());\n\
                        trellis_rs::generated::cursor_pages(input, initial, move |mut input| \
                        {{\nlet client = client.clone();\nasync move {{\nlet page = \
                        client.{method}(&input).await?;\nlet next = \
                        page.page.next_cursor.clone();\nif let Some(cursor) = next.as_ref() \
                        {{\nlet limit = input.page.as_ref().and_then(|page| page.limit);\n\
                        input.page = Some(crate::__types::CursorQuery {{ cursor: \
                        Some(cursor.clone()), limit }});\n}}\nOk((page, input, next))\n}}\n\
                        }})\n}}\n/// Every item of every page of `{method}`, read \
                        lazily.\n///\n{docs}pub fn {method}_items(&self, input: rpc::{name}Input) -> \
                        futures_util::stream::BoxStream<'static, Result<{item}, \
                        crate::PaginationError<{error}>>> {{\n\
                        trellis_rs::generated::cursor_items(self.{method}_pages(input), |page| \
                        page.items)\n}}\n"
                    ));
                }
            }
            ActionDefinition::Event { .. } => {
                if selection.is_none_or(|selection| {
                    selection.actions.iter().any(|selected| {
                        &selected.action == id
                            && selected.direction == InteractionDirection::Publish
                    })
                }) {
                    out.push_str(&format!(
                        "{docs}pub async fn publish_{method}(&self, event: &events::{name}Event) -> \
                        Result<(), trellis_rs::client::TrellisClientError> {{ \
                        self.inner.publish::<events::{name}>(event).await }}\n"
                    ));
                }
                if selection.is_none_or(|selection| {
                    selection.actions.iter().any(|selected| {
                        &selected.action == id
                            && selected.direction == InteractionDirection::Subscribe
                    })
                }) {
                    out.push_str(&format!(
                        "{docs}pub async fn subscribe_{method}(&self, options: \
                        trellis_rs::client::EventSubscribeOptions) -> \
                        Result<futures_util::stream::BoxStream<'static, \
                        Result<events::{name}Event, trellis_rs::client::TrellisClientError>>, \
                        trellis_rs::client::TrellisClientError> {{ \
                        self.inner.subscribe::<events::{name}>(options).await }}\n"
                    ));
                }
            }
            ActionDefinition::Live { .. } => {
                out.push_str(&format!(
                    "{docs}pub async fn {method}(&self, input: &lives::{name}Input) -> \
                    Result<trellis_rs::LiveSubscription<lives::{name}Event>, \
                    trellis_rs::client::TrellisClientError> {{ \
                    self.inner.live::<lives::{name}>(input).await }}\n"
                ));
            }
            ActionDefinition::Operation { .. } => out.push_str(&format!(
                "{docs}pub fn {method}(&self) -> trellis_rs::generated::Operation<'_, \
                operations::{name}> {{ self.inner.operation::<operations::{name}>() \
                }}\n"
            )),
        }
    }
    out.push_str("}\n");
    out
}

fn render_api_provider(graph: &PackageGraph, api: &ApiDefinition, out: &mut String) {
    if api.actions().values().any(|action| {
        matches!(
            action,
            ActionDefinition::Rpc { .. }
                | ActionDefinition::Live { .. }
                | ActionDefinition::Operation { .. }
        )
    }) {
        out.push_str(
            "pub struct Provider<'a, P> { runtime: &'a mut \
            trellis_rs::service::ConnectedServiceRuntime<P> }\nimpl<'a, P: \
            trellis_rs::generated::ParticipantDescriptor> Provider<'a, P> {\npub \
            fn new(runtime: &'a mut \
            trellis_rs::service::ConnectedServiceRuntime<P>) -> Self { Self { \
            runtime } }\n",
        );
        for (id, action) in api.actions() {
            let name = type_name(&id.name);
            let method = rust_ident(&key_to_snake(&id.name));
            let docs = rust_docs(&action_documentation(graph, api, id, action));
            match action {
        ActionDefinition::Rpc { .. } => out.push_str(&format!(
            "{docs}pub fn register_{method}<F, Fut>(&mut self, handler: F) where F: \
            Fn(trellis_rs::service::ServiceHandlerContext, rpc::{name}Input) -> \
            Fut + Send + Sync + 'static, Fut: std::future::Future<Output = \
            trellis_rs::service::HandlerResult<rpc::{name}Output>> + Send + \
            'static {{ self.runtime.register_rpc::<rpc::{name}, _, _>(handler); \
            }}\n"
        )),
        ActionDefinition::Live { .. } => out.push_str(&format!(
            "{docs}pub fn register_{method}<F, S>(&mut self, handler: F) where F: \
            Fn(trellis_rs::service::ServiceLiveHandlerContext, lives::{name}Input) \
            -> S + Send + Sync + 'static, S: futures_util::Stream<Item = \
            Result<lives::{name}Event, trellis_rs::service::ServerError>> + Send + \
            'static {{ self.runtime.register_live::<lives::{name}, _, _>(handler); \
            }}\n"
        )),
        ActionDefinition::Operation { .. } => out.push_str(&format!(
            "{docs}pub fn register_{method}<F, Fut>(&mut self, handler: F) -> \
            trellis_rs::service::OperationRegistration<trellis_rs::generated::OperationAdapter<operations::{name}>> \
            where F: \
            Fn(trellis_rs::service::RequestContext, operations::{name}Input, \
            trellis_rs::service::OperationControl<trellis_rs::generated::OperationAdapter<operations::{name}>>) -> Fut + Send + Sync + 'static, Fut: std::future::Future<Output = Result<(), trellis_rs::service::ServerError>> + Send + 'static {{ self.runtime.register_operation_handler::<trellis_rs::generated::OperationAdapter<operations::{name}>, F, Fut>(handler) }}\n"
        )),
        _ => {}
            }
        }
        out.push_str("}\n");
    }
}

fn cursor_page_item(graph: &PackageGraph, output: &TypeRef) -> Option<String> {
    let TypeDefinition::Alias(TypeExpression::CursorPage(item)) =
        graph.package(&output.package)?.types().get(&output.id)?
    else {
        return None;
    };
    Some(render_expr(item, None, &BTreeSet::new()))
}

fn render_action(
    graph: &PackageGraph,
    api: &ApiDefinition,
    name: &str,
    action: &ActionDefinition,
) -> Result<String, CodegenRustError> {
    let rust_name = type_name(name);
    let key = if matches!(action, ActionDefinition::Operation { .. }) {
        format!("{}:operation:{name}", api.identity())
    } else {
        format!("{}.{}", api.name(), name)
    };
    let capabilities = |direction| action_capabilities(api, action_kind(action), name, direction);
    let docs = rust_docs(&action_documentation(
        graph,
        api,
        &trellis_idl::ActionId {
            kind: action_kind(action),
            name: name.to_owned(),
        },
        action,
    ));
    match action {
        ActionDefinition::Rpc {
            input,
            output,
            errors,
            download,
            pagination,
        } => {
            let error_type = if errors.is_empty() {
                "std::convert::Infallible".to_owned()
            } else {
                format!("{rust_name}Error")
            };
            let output_decl = if *download {
                format!(
                    "#[derive(Clone, Debug, PartialEq, serde::Serialize, \
                    serde::Deserialize)]\npub struct {rust_name}Output {{ \
                    #[serde(flatten)] pub response: {}, #[serde(default, \
                    skip_serializing_if = \"Option::is_none\")] pub transfer: \
                    Option<trellis_rs::client::DownloadTransferGrant> }}\n",
                    type_path(output)
                )
            } else {
                format!("pub type {rust_name}Output = {};\n", type_path(output))
            };
            let mut out = format!(
                "pub type {rust_name}Input = {};\n{output_decl}{docs}pub struct \
                {rust_name};\nimpl {rust_name} {{ pub const API_ID: &'static str = \
                super::API_ID; pub const DESCRIPTOR_NAME: &'static str = {:?}; pub \
                const KEY: &'static str = {key:?}; pub const SUBJECT: &'static str = \
                {:?}; pub const CALLER_CAPABILITIES: &'static [&'static str] = &{}; \
                pub const ERRORS: &'static [&'static str] = &{}; pub const DOWNLOAD: \
                bool = {download}; pub const CURSOR_PAGINATION: bool = {}; }}\n",
                type_path(input),
                format!("rpc.{name}"),
                api.subjects().rpc[name],
                string_slice(capabilities(InteractionDirection::Call)),
                qualified_errors(api, errors),
                pagination.is_some(),
            );
            out.push_str(&render_action_errors(api, &rust_name, errors));
            let decode_error = if errors.is_empty() {
                "let _ = value; Ok(None)".to_owned()
            } else {
                format!("{rust_name}Error::decode(value)")
            };
            let input_schema = serde_json::to_string(
                &trellis_idl::json_schema(graph, input)
                    .map_err(|error| CodegenRustError::Semantic(error.to_string()))?,
            )
            .map_err(|error| CodegenRustError::Semantic(error.to_string()))?;
            out.push_str(&format!(
                "impl trellis_rs::generated::RpcDescriptor for {rust_name} {{ type \
                Input = {rust_name}Input; type Output = {rust_name}Output; type Error \
                = {error_type}; const API_ID: &'static str = super::API_ID; const \
                DESCRIPTOR_NAME: &'static str = Self::DESCRIPTOR_NAME; const SUBJECT: \
                &'static str = Self::SUBJECT; const KEY: &'static str = Self::KEY; \
                const CALLER_CAPABILITIES: &'static [&'static str] = \
                Self::CALLER_CAPABILITIES; const DOWNLOAD: bool = Self::DOWNLOAD; \
                const INPUT_SCHEMA_JSON: &'static str = {input_schema:?}; fn \
                decode_error(value: serde_json::Value) -> Result<Option<Self::Error>, \
                serde_json::Error> {{ {decode_error} }} }}\n"
            ));
            Ok(out)
        }
        ActionDefinition::Event {
            payload,
            parameters: _,
        } => {
            let subjects = &api.subjects().events[name];
            let template = &subjects.template;
            let wildcard = &subjects.wildcard;
            Ok(format!(
                "pub type {rust_name}Event = {};\n{docs}pub struct {rust_name};\nimpl \
                {rust_name} {{ pub const API_ID: &'static str = super::API_ID; pub \
                const DESCRIPTOR_NAME: &'static str = {:?}; pub const KEY: &'static \
                str = {key:?}; pub const SUBJECT: &'static str = {template:?}; pub \
                const SUBSCRIBE_SUBJECT: &'static str = {wildcard:?}; pub const \
                PUBLISH_CAPABILITIES: &'static [&'static str] = &{}; pub const \
                DELEGATED_PUBLISH: bool = {}; pub const SUBSCRIBE_CAPABILITIES: \
                &'static [&'static str] = &{}; }}\nimpl \
                trellis_rs::generated::EventDescriptor for {rust_name} {{ type Event = \
                {rust_name}Event; const API_ID: &'static str = Self::API_ID; const \
                DESCRIPTOR_NAME: &'static str = Self::DESCRIPTOR_NAME; const SUBJECT: \
                &'static str = Self::SUBJECT; const KEY: &'static str = Self::KEY; \
                const SUBSCRIBE_SUBJECT: &'static str = Self::SUBSCRIBE_SUBJECT; const \
                PUBLISH_CAPABILITIES: &'static [&'static str] = \
                Self::PUBLISH_CAPABILITIES; const DELEGATED_PUBLISH: bool = \
                Self::DELEGATED_PUBLISH; const SUBSCRIBE_CAPABILITIES: &'static \
                [&'static str] = Self::SUBSCRIBE_CAPABILITIES; }}\n",
                type_path(payload),
                format!("event.{name}"),
                string_slice(capabilities(InteractionDirection::Publish)),
                !capabilities(InteractionDirection::Publish).is_empty(),
                string_slice(capabilities(InteractionDirection::Subscribe)),
            ))
        }
        ActionDefinition::Live { input, event } => Ok(format!(
            "pub type {rust_name}Input = {};\npub type {rust_name}Event = {};\n{docs}pub \
            struct {rust_name};\nimpl {rust_name} {{ pub const API_ID: &'static \
            str = super::API_ID; pub const DESCRIPTOR_NAME: &'static str = {:?}; \
            pub const KEY: &'static str = {key:?}; pub const SUBJECT: &'static str \
            = {:?}; pub const SUBSCRIBE_CAPABILITIES: &'static [&'static str] = \
            &{}; }}\nimpl trellis_rs::generated::LiveDescriptor for {rust_name} {{ \
            type Input = {rust_name}Input; type Event = {rust_name}Event; const \
            API_ID: &'static str = super::API_ID; const DESCRIPTOR_NAME: &'static \
            str = Self::DESCRIPTOR_NAME; const SUBJECT: &'static str = \
            Self::SUBJECT; const KEY: &'static str = Self::KEY; const \
            SUBSCRIBE_CAPABILITIES: &'static [&'static str] = \
            Self::SUBSCRIBE_CAPABILITIES; }}\n",
            type_path(input),
            type_path(event),
            format!("live.{name}"),
            api.subjects().lives[name],
            string_slice(capabilities(InteractionDirection::Subscribe)),
        )),
        ActionDefinition::Operation {
            input,
            output,
            progress,
            update,
            errors,
            signals,
            upload,
            stream,
        } => {
            let signal_schemas = signals
                .iter()
                .map(|(name, ty)| {
                    trellis_idl::json_schema(graph, ty)
                        .map(|schema| (name, schema))
                        .map_err(|error| CodegenRustError::Semantic(error.to_string()))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()?;
            let signal_schemas = serde_json::to_string(&signal_schemas)
                .map_err(|error| CodegenRustError::Semantic(error.to_string()))?;
            let error_type = if errors.is_empty() {
                "std::convert::Infallible".to_owned()
            } else {
                format!("{rust_name}Error")
            };
            let mut out = format!(
                "pub type {rust_name}Input = {};\npub type {rust_name}Output = {};\n",
                type_path(input),
                type_path(output)
            );
            if let Some(progress) = progress {
                out.push_str(&format!(
                    "pub type {rust_name}Progress = {};\n",
                    type_path(progress)
                ));
            }
            if let Some(update) = update {
                out.push_str(&format!(
                    "pub type {rust_name}Update = {};\n",
                    type_path(update)
                ));
            }
            for (signal, ty) in signals {
                out.push_str(&format!(
                    "pub type {rust_name}{}SignalInput = {};\n",
                    type_name(signal),
                    type_path(ty)
                ));
            }
            out.push_str(&format!(
                "{docs}pub struct {rust_name};\nimpl {rust_name} {{ pub const API_ID: \
                &'static str = super::API_ID; pub const DESCRIPTOR_NAME: &'static str \
                = {:?}; pub const KEY: &'static str = {key:?}; pub const SUBJECT: \
                &'static str = {:?}; pub const CALLER_CAPABILITIES: &'static [&'static \
                str] = &{}; pub const ERRORS: &'static [&'static str] = &{}; pub const \
                UPLOAD: bool = {upload}; pub const STREAM: bool = {stream}; }}\n",
                format!("operation.{name}"),
                api.subjects().operations[name],
                string_slice(capabilities(InteractionDirection::Invoke)),
                qualified_errors(api, errors),
            ));
            out.push_str(&render_action_errors(api, &rust_name, errors));
            if !errors.is_empty() {
                out.push_str(&format!(
                    "impl trellis_rs::generated::OperationDeclaredError for \
                    {rust_name}Error {{ fn data(&self) -> \
                    &trellis_rs::generated::SerializableErrorData {{ match self {{\n"
                ));
                for error in errors {
                    out.push_str(&format!(
                        "Self::{}(value) => &value.error,\n",
                        variant_name(error)
                    ));
                }
                out.push_str("} } }\n");
                out.push_str(&format!(
                    "impl {rust_name}Error {{ pub fn into_provider_failure(self) -> \
                    trellis_rs::generated::DeclaredOperationFailure<Self> {{ \
                    trellis_rs::generated::DeclaredOperationFailure::new(self) }} }}\n"
                ));
            }
            let progress_type = progress.as_ref().map_or_else(
                || "serde_json::Value".to_owned(),
                |_| format!("{rust_name}Progress"),
            );
            // The live update channel reuses the progress schema when no dedicated
            // update schema is declared, preserving existing contracts.
            let live_schema = update.as_ref().or(progress.as_ref());
            let update_type = match update {
                Some(_) => format!("{rust_name}Update"),
                None if progress.is_some() => format!("{rust_name}Progress"),
                None => "serde_json::Value".to_owned(),
            };
            let update_evidence = if live_schema.is_some() {
                "trellis_rs::client::DeclaredOperationUpdates"
            } else {
                "trellis_rs::client::NoOperationUpdates"
            };
            let update_schema = match live_schema {
                Some(ty) => format!(
                    "Some({:?})",
                    serde_json::to_string(
                        &trellis_idl::json_schema(graph, ty)
                            .map_err(|error| CodegenRustError::Semantic(error.to_string()),)?
                    )
                    .map_err(|error| CodegenRustError::Semantic(error.to_string()))?
                ),
                None => "None".to_owned(),
            };
            let decode_error = if errors.is_empty() {
                "let _ = value; Ok(None)".to_owned()
            } else {
                format!("{rust_name}Error::decode(value)")
            };
            out.push_str(&format!(
                "impl trellis_rs::generated::OperationDescriptor for {rust_name} {{ \
                type Input = {rust_name}Input; type Output = {rust_name}Output; type \
                Progress = {progress_type}; type Update = {update_type}; type \
                UpdateEvidence = {update_evidence}; type Error = {error_type}; const \
                API_ID: &'static str = super::API_ID; const DESCRIPTOR_NAME: &'static \
                str = Self::DESCRIPTOR_NAME; const SUBJECT: &'static str = \
                Self::SUBJECT; const KEY: &'static str = Self::KEY; const \
                CALLER_CAPABILITIES: &'static [&'static str] = \
                Self::CALLER_CAPABILITIES; const ERRORS: &'static [&'static str] = \
                &{}; const SIGNALS: &'static [&'static str] = &{}; const \
                SIGNAL_INPUT_SCHEMAS_JSON: &'static str = {signal_schemas:?}; const \
                UPLOAD: bool = Self::UPLOAD; const STREAM: bool = Self::STREAM; const \
                HAS_PROGRESS: bool = {}; const UPDATE_SCHEMA_JSON: Option<&'static \
                str> = {update_schema}; fn decode_error(value: serde_json::Value) -> \
                Result<Option<Self::Error>, serde_json::Error> {{ {decode_error} }} \
                }}\n",
                qualified_errors(api, errors),
                string_slice(signals.keys().map(String::as_str)),
                progress.is_some(),
            ));
            for signal in signals.keys() {
                let signal_name = type_name(signal);
                out.push_str(&format!(
                    "pub struct {rust_name}{signal_name}Signal;\nimpl \
                    trellis_rs::generated::OperationSignal for \
                    {rust_name}{signal_name}Signal {{ type Operation = {rust_name}; type \
                    Input = {rust_name}{signal_name}SignalInput; const NAME: &'static str \
                    = {signal:?}; }}\n"
                ));
            }
            Ok(out)
        }
    }
}

fn qualified_errors(api: &ApiDefinition, errors: &BTreeSet<String>) -> String {
    format!(
        "[{}]",
        errors
            .iter()
            .map(|error| format!("{:?}", format!("{}::{error}", api.identity())))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn render_action_errors(api: &ApiDefinition, action: &str, errors: &BTreeSet<String>) -> String {
    if errors.is_empty() {
        return String::new();
    }
    let mut out = format!("#[derive(Clone, Debug, PartialEq)]\npub enum {action}Error {{\n");
    for error in errors {
        out.push_str(&format!(
            "{}(super::errors::{}),\n",
            variant_name(error),
            type_name(error)
        ));
    }
    out.push_str("}\n");
    out.push_str(&format!(
        "impl {action}Error {{ pub fn decode(value: serde_json::Value) -> \
        Result<Option<Self>, serde_json::Error> {{ let error_type = \
        value.get(\"type\").and_then(serde_json::Value::as_str); match \
        error_type {{\n"
    ));
    for error in errors {
        let qualified = format!("{}::{error}", api.identity());
        out.push_str(&format!("Some({qualified:?}) => \
    trellis_rs::generated::decode_typed_error::<super::errors::{}>(value).map(|value| value.map(Self::{})),\n", type_name(error), variant_name(error)));
    }
    out.push_str("_ => Ok(None),\n} } }\n");
    out.push_str(&format!(
        "impl std::fmt::Display for {action}Error {{ fn fmt(&self, formatter: \
        &mut std::fmt::Formatter<'_>) -> std::fmt::Result {{ match self {{\n"
    ));
    for error in errors {
        out.push_str(&format!(
            "Self::{}(error) => std::fmt::Display::fmt(error, formatter),\n",
            variant_name(error)
        ));
    }
    out.push_str("} } }\n");
    out
}

fn render_participant(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
    private_types: &BTreeSet<TypeRef>,
) -> Result<String, CodegenRustError> {
    let digest = participant_digest(graph, participant.identity()).map_err(semantic)?;
    let path = participant
        .identity()
        .as_str()
        .strip_prefix(&format!("{}.", graph.root().as_str()))
        .ok_or_else(|| {
            CodegenRustError::Semantic("participant is outside the root package".into())
        })?;
    let kind = match participant.kind() {
        ParticipantKind::Service => "Service",
        ParticipantKind::Device => "Device",
    };
    let companion = participant
        .companion()
        .map(|companion| {
            let child = graph
                .packages()
                .values()
                .find_map(|package| package.app_requests().get(&companion.request))
                .expect("validated companion request");
            let child_kind = match child.kind() {
                AppKind::Browser => "Browser",
                AppKind::Native => "Native",
            };
            format!(
                "Some(trellis_rs::generated::CompanionDescriptor {{ request_id: {:?}, \
                kind: trellis_rs::generated::AppKind::{child_kind}, required: {} }})",
                companion.request.as_str(),
                !companion.optional
            )
        })
        .unwrap_or_else(|| "None".to_owned());
    let mut subscribe_needs: BTreeSet<String> = BTreeSet::new();
    for selection in participant.uses().values() {
        for selected in &selection.actions {
            if selected.action.kind == ActionKind::Event
                && selected.direction == InteractionDirection::Subscribe
            {
                subscribe_needs.insert(format!("event:{}", selected.action.name));
            }
        }
    }
    let needs = string_slice(subscribe_needs.iter().map(String::as_str));
    let consumed = string_slice(participant.uses().keys().map(ApiId::as_str));
    let mut out = format!(
        "//! Generated participant `{}`.\n\npub const PARTICIPANT_ID: &str = \
        {:?};\npub const PARTICIPANT_PATH: &str = {path:?};\npub const \
        PARTICIPANT_DIGEST: &str = {digest:?};\npub const IMPLEMENTED_API_IDS: \
        &[&str] = &{};\npub const CONSUMED_API_IDS: &[&str] = &{consumed};\n\
        pub const EVENT_SUBSCRIBE_NEEDS: &[&str] = &{needs};\n\npub struct \
        Participant;\nimpl trellis_rs::generated::ParticipantDescriptor for \
        Participant {{ const ID: &'static str = PARTICIPANT_ID; const PATH: \
        &'static str = PARTICIPANT_PATH; const DIGEST: &'static str = \
        PARTICIPANT_DIGEST; const KIND: \
        trellis_rs::generated::ParticipantKind = \
        trellis_rs::generated::ParticipantKind::{kind}; const COMPANION: \
        Option<trellis_rs::generated::CompanionDescriptor> = {companion}; \
        const IMPLEMENTED_API_IDS: &'static [&'static str] = \
        IMPLEMENTED_API_IDS; const CONSUMED_API_IDS: &'static [&'static str] = \
        CONSUMED_API_IDS; const EVENT_SUBSCRIBE_NEEDS: &'static [&'static str] \
        = EVENT_SUBSCRIBE_NEEDS; const CONFIG_FIELDS: &'static \
        [trellis_rs::generated::ConfigField] = CONFIG_FIELDS; fn package_evidence() -> \
        trellis_rs::generated::PackageEvidence {{ \
        crate::__evidence::PACKAGE_EVIDENCE }} }}\n",
        participant.identity(),
        participant.identity().as_str(),
        string_slice(participant.implements().iter().map(ApiId::as_str)),
    );
    out.push_str("pub mod types {\n");
    out.push_str(&render_type_exports(graph, private_types, true));
    out.push_str("}\n");
    out.push_str(&render_config(participant));
    let required = participant
        .uses()
        .values()
        .flat_map(|selection| &selection.required_capabilities)
        .collect::<BTreeSet<_>>();
    let optional = participant
        .uses()
        .values()
        .flat_map(|selection| &selection.optional_capabilities)
        .collect::<BTreeSet<_>>();
    // These are authoring selections, not local catalog revisions or action grants.
    out.push_str(&format!(
        "pub const REQUIRED_CAPABILITIES: &[&str] = &{};\npub const \
        OPTIONAL_CAPABILITIES: &[&str] = &{};\n",
        string_slice(required.iter().map(|id| id.as_str())),
        string_slice(optional.iter().map(|id| id.as_str()))
    ));
    out.push_str(&render_resources(graph, participant)?);
    out.push_str(&render_migrations(participant.resources()));
    out.push_str(&render_availability(graph, participant));
    out.push_str(&render_participant_facades(graph, participant));
    Ok(out)
}

fn render_app_request(
    graph: &PackageGraph,
    request: &AppRequestDefinition,
) -> Result<String, CodegenRustError> {
    let mut uses = request.uses().clone();
    if !request.states().is_empty() {
        let (id, api) = graph
            .packages()
            .values()
            .flat_map(|package| package.apis())
            .find(|(id, _)| id.as_str() == "trellis.state@v1")
            .ok_or_else(|| {
                CodegenRustError::Semantic(
                    "app State requires the trellis.state@v1 dependency".into(),
                )
            })?;
        let selection = uses
            .entry(id.clone())
            .or_insert_with(|| InteractionSelection {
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
    let kind = match request.kind() {
        AppKind::Browser => "Browser",
        AppKind::Native => "Native",
    };
    let required = uses
        .values()
        .flat_map(|selection| &selection.required_capabilities)
        .collect::<BTreeSet<_>>();
    let optional = uses
        .values()
        .flat_map(|selection| &selection.optional_capabilities)
        .collect::<BTreeSet<_>>();
    let mut optional_actions = Vec::new();
    let mut optional_action_tuples = Vec::new();
    let mut has_download = false;
    for (id, selection) in &uses {
        let api = graph
            .api(id)
            .ok_or_else(|| CodegenRustError::Semantic(format!("missing API {id}")))?;
        for selected in &selection.actions {
            has_download |= matches!(
                api.definition().actions().get(&selected.action),
                Some(ActionDefinition::Rpc { download: true, .. })
            );
            if !selection.required_capabilities.iter().any(|capability| {
                api.definition()
                    .selection_allows(capability)
                    .is_some_and(|allows| allows.contains(selected))
            }) {
                optional_actions.push(optional_action(
                    id.as_str(),
                    selected.action.kind,
                    &selected.action.name,
                    selected.direction,
                ));
                optional_action_tuples.push((
                    id.as_str().to_owned(),
                    selected.action.kind,
                    selected.action.name.clone(),
                    selected.direction,
                ));
            }
        }
    }
    let package_evidence_impl = if request.config().is_empty() {
        ""
    } else {
        " fn package_evidence() -> Option<trellis_rs::generated::PackageEvidence> { \
        Some(crate::__evidence::PACKAGE_EVIDENCE) }"
    };
    let mut out = format!(
        "//! Generated application request, not a deployed participant.\n\n/// \
        Source-owned application request metadata.\npub struct Request;\nimpl \
        trellis_rs::generated::AppRequestDescriptor for Request {{ const ID: \
        &'static str = {:?}; const KIND: trellis_rs::generated::AppKind = \
        trellis_rs::generated::AppKind::{kind}; const REQUIRED_CAPABILITIES: \
        &'static [&'static str] = &{}; const OPTIONAL_CAPABILITIES: &'static \
        [&'static str] = &{}; const CONFIG_FIELDS: &'static \
        [trellis_rs::generated::ConfigField] = CONFIG_FIELDS;{package_evidence_impl} }}\n\
        const OPTIONAL_ACTIONS: &[trellis_rs::generated::OptionalAction] = &[{}];\n",
        request.identity().as_str(),
        string_slice(required.iter().map(|id| id.as_str())),
        string_slice(optional.iter().map(|id| id.as_str())),
        optional_actions.join(",")
    );
    out.push_str(&render_config_fields(request.config(), "application"));
    out.push_str(&render_availability_for(
        graph,
        BTreeMap::new(),
        &uses,
        &optional_action_tuples,
    ));
    out.push_str(
        "#[derive(Clone)]\npub struct Client { inner: trellis_rs::generated::Client }\n\
        impl Client {\npub fn from_generated(inner: trellis_rs::generated::Client) -> Self { \
        Self { inner: inner.with_optional_actions(OPTIONAL_ACTIONS) } }\n\
        pub fn availability(&self) -> Availability { \
        Availability::from_runtime(&self.inner.availability()) }\n\
        pub fn watch_availability(&self) -> futures_util::stream::BoxStream<'static, \
        Availability> { futures_util::StreamExt::boxed(futures_util::stream::unfold(\
        self.inner.watch_availability(), |mut receiver| async move { \
        receiver.changed().await.ok()?; let availability = \
        Availability::from_runtime(&receiver.borrow()); Some((availability, receiver)) })) }\n",
    );
    if request.kind() == AppKind::Native {
        out.push_str(
            "pub async fn connect(options: trellis_rs::client::UserConnectOptions<'_>) -> \
            Result<Self, trellis_rs::client::TrellisClientError> { \
            trellis_rs::generated::Client::connect_app::<Request>(options).await\
            .map(Self::from_generated) }\n",
        );
    }
    if !request.config().is_empty() {
        out.push_str(
            "/// Settings Trellis keeps for this application, live.\n\
            pub fn config(&self) -> trellis_rs::service::ConfigHandle<Config> { \
            self.inner.generated_config() }\n",
        );
    }
    if has_download {
        out.push_str(
            "pub async fn download_transfer(&self, grant: \
            &trellis_rs::client::DownloadTransferGrant) -> Result<Vec<u8>, \
            trellis_rs::client::TrellisClientError> { \
            self.inner.download_transfer(grant).await }\n",
        );
    }
    for api in uses.keys() {
        let module = module_name(api.as_str());
        out.push_str(&format!(
            "pub fn {module}(&self) -> {module}::Client {{ \
            {module}::Client::from_generated(self.inner.clone()) }}\n"
        ));
    }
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
        let method = rust_ident(&key_to_snake(name.as_str()));
        let value = type_path(schema);
        let codec = if accepts.is_empty() {
            format!(
                "trellis_rs::client::ResourceCodec::new({version}).expect(\"generated version\")"
            )
        } else {
            format!("migrations.{method}_codec()")
        };
        let migrations = if accepts.is_empty() {
            ""
        } else {
            ", migrations: &Migrations"
        };
        let representations = std::iter::once((*version, schema))
            .chain(accepts.iter().map(|old| (old.version, &old.ty)))
            .map(|(version, ty)| {
                let schema = trellis_idl::json_schema(graph, ty)
                    .map_err(|error| CodegenRustError::Semantic(error.to_string()))?;
                Ok(format!(
                    "crate::__types::trellis::StateRepresentation {{ version: \
            {version}.into(), schema: {:?}.as_bytes().to_vec().into(), extra: \
            Default::default() }}",
                    schema.to_string()
                ))
            })
            .collect::<Result<Vec<_>, CodegenRustError>>()?;
        out.push_str(&format!("/// Register the authored State representation with explicit CAS, then \
    open its typed handle. Pass revision `0` for initial registration; \
    conflicts are never retried.\npub async fn {method}(&self, \
    expected_revision: &str, idempotency_key: \
    trellis_rs::generated::Ulid{migrations}) -> \
    Result<(trellis_rs::client::ConnectedStateHandle<{value}, \
    crate::apis::trellis_state_v1::lives::Watch>, \
    crate::apis::trellis_state_v1::rpc::RegisterOutput), \
    trellis_rs::client::CallError<crate::apis::trellis_state_v1::rpc::RegisterError>> {{ let registration = self.inner.call::<crate::apis::trellis_state_v1::rpc::Register>(&crate::apis::trellis_state_v1::rpc::RegisterInput {{ resource_name: {:?}.to_owned().into(), expected_revision: expected_revision.to_owned().into(), idempotency_key, representation: {}, accepts: vec![{}], extra: Default::default() }}).await?; Ok((self.inner.registered_state_handle({:?}, {codec}), registration)) }}\n", name.as_str(), representations[0], representations[1..].join(","), name.as_str()));
    }
    out.push_str("}\n");
    out.push_str(&render_migrations(request.states()));
    for (id, selection) in &uses {
        let api = graph
            .api(id)
            .ok_or_else(|| CodegenRustError::Semantic(format!("missing API {id}")))?;
        let module = module_name(id.as_str());
        out.push_str(&format!("pub mod {module} {{\n"));
        for kind in selection
            .actions
            .iter()
            .map(|selected| selected.action.kind)
            .collect::<BTreeSet<_>>()
        {
            let namespace = action_module(kind);
            out.push_str(&format!("use crate::apis::{module}::{namespace};\n"));
        }
        out.push_str(&render_api_client(graph, api.definition(), Some(selection)));
        out.push_str("}\n");
    }
    let mut types = BTreeSet::new();
    for state in request.states().values() {
        if let ResourceDefinition::State {
            schema, accepts, ..
        } = state
        {
            collect_type(graph, schema, &mut types);
            for historic in accepts {
                collect_type(graph, &historic.ty, &mut types);
            }
        }
    }
    for field in request.config().values() {
        collect_expr(graph, &field.ty, &mut types);
    }
    out.push_str("pub mod types {\n");
    out.push_str(&render_type_exports(graph, &types, true));
    out.push_str("}\n");
    for (name, state) in request.states() {
        if let ResourceDefinition::State {
            schema, version, ..
        } = state
        {
            out.push_str(&format!(
                "/// Local State value encoding; does not allocate an owned resource.\n\
                pub type {}State = {};\npub const {}_VERSION: u32 = {version};\n",
                type_name(name.as_str()),
                type_path(schema),
                key_to_snake(name.as_str()).to_uppercase()
            ));
        }
    }
    Ok(out)
}

fn render_participant_facades(graph: &PackageGraph, participant: &ParticipantDefinition) -> String {
    let optional_actions = optional_actions(graph, participant)
        .into_iter()
        .map(|(api, kind, name, direction)| optional_action(&api, kind, &name, direction))
        .collect::<Vec<_>>()
        .join(",");
    let mut out = format!("const OPTIONAL_ACTIONS: &[trellis_rs::generated::OptionalAction] = \
&[{optional_actions}];\n#[derive(Clone)]\npub struct Client {{ inner: \
trellis_rs::generated::Client }}\nimpl Client {{\npub fn \
from_generated(inner: trellis_rs::generated::Client) -> Self {{ Self \
{{ inner: inner.with_optional_actions(OPTIONAL_ACTIONS) }} }}\npub fn \
availability(&self) -> Availability {{ \
Availability::from_runtime(&self.inner.availability()) }}\npub fn \
watch_availability(&self) -> futures_util::stream::BoxStream<'static, \
Availability> {{ futures_util::StreamExt::boxed(futures_util::stream::unfold(self.inner.watch_availability(), |mut receiver| async move {{ receiver.changed().await.ok()?; let availability = Availability::from_runtime(&receiver.borrow()); Some((availability, receiver)) }})) }}\n");
    let has_download = participant
        .uses()
        .keys()
        .chain(participant.implements())
        .filter_map(|api| {
            graph
                .packages()
                .values()
                .find_map(|package| package.apis().get(api))
        })
        .flat_map(|api| api.actions().values())
        .any(|action| matches!(action, ActionDefinition::Rpc { download: true, .. }));
    if has_download {
        out.push_str(
            "pub async fn download_transfer(&self, grant: \
    &trellis_rs::client::DownloadTransferGrant) -> Result<Vec<u8>, \
    trellis_rs::client::TrellisClientError> { \
    self.inner.download_transfer(grant).await }\n",
        );
    }
    match participant.kind() {
        ParticipantKind::Device => out.push_str(
            "pub async fn connect(options: \
    trellis_rs::client::DeviceConnectOptions<'_, Participant>) -> \
    Result<Self, trellis_rs::client::TrellisClientError> { \
    trellis_rs::generated::Client::connect_device(options).await.map(Self::from_generated) }\n\
    pub fn health(&self) -> &trellis_rs::client::ServiceHealth { self.inner.health() }\n",
        ),
        ParticipantKind::Service => {}
    }
    if participant.kind() == ParticipantKind::Device && !participant.config().is_empty() {
        out.push_str(
            "/// Settings Trellis keeps for this device, live.\n\
            pub fn config(&self) -> trellis_rs::service::ConfigHandle<Config> { \
            self.inner.generated_config() }\n",
        );
    }
    if let Some(companion) = participant.companion() {
        let module = module_name(companion.request.as_str());
        if companion.optional {
            out.push_str(&format!(
                "pub fn companion(&self) -> Option<crate::apps::{module}::Client> {{ \
        self.inner.companion().map(crate::apps::{module}::Client::from_generated) }}\n"
            ));
        } else {
            out.push_str(&format!(
        "pub fn companion(&self) -> crate::apps::{module}::Client {{ \
        crate::apps::{module}::Client::from_generated(self.inner.companion().expect(\"required device companion is connected\")) }}\n"
    ));
        }
    }
    for api in participant.uses().keys() {
        let module = module_name(api.as_str());
        out.push_str(&format!(
            "pub fn {module}(&self) -> {module}::Client {{ \
    {module}::Client::from_generated(self.inner.clone()) }}\n"
        ));
    }
    for (name, resource) in participant.resources() {
        let method = rust_ident(&key_to_snake(name.as_str()));
        match resource {
            ResourceDefinition::State {
                schema,
                version,
                accepts,
                optional,
                ..
            } => {
                let value = type_path(schema);
                let codec = if accepts.is_empty() {
                    format!(
                        "trellis_rs::client::ResourceCodec::new({version}).expect(\"generated \
                resource versions are positive\")"
                    )
                } else {
                    format!("migrations.{method}_codec()")
                };
                let migrations = if accepts.is_empty() {
                    ""
                } else {
                    "migrations: &Migrations, "
                };
                if *optional {
                    out.push_str(&format!(
                        "pub fn {method}(&self, {migrations}) -> \
                Option<trellis_rs::client::ConnectedStateHandle<{value}, \
                trellis_rs::runtime_state::lives::Watch>> {{ \
                self.inner.state_handle({:?}, {codec}) }}\n",
                        name.as_str()
                    ));
                } else {
                    out.push_str(&format!("pub fn {method}(&self, {migrations}) -> \
                Result<trellis_rs::client::ConnectedStateHandle<{value}, \
                trellis_rs::runtime_state::lives::Watch>, \
                trellis_rs::client::TrellisClientError> {{ \
                self.inner.state_handle({:?}, {codec}).ok_or_else(|| \
                trellis_rs::client::TrellisClientError::AuthorizationUnavailable({:?}.into())) }}\n", name.as_str(), name.as_str()));
                }
            }
            ResourceDefinition::Kv {
                schema,
                version,
                accepts,
                optional,
                ..
            } => {
                let value = type_path(schema);
                let codec = if accepts.is_empty() {
                    format!(
                        "trellis_rs::client::ResourceCodec::new({version}).expect(\"generated \
                resource versions are positive\")"
                    )
                } else {
                    format!("migrations.{method}_codec()")
                };
                let migrations = if accepts.is_empty() {
                    ""
                } else {
                    "migrations: &Migrations, "
                };
                if *optional {
                    out.push_str(&format!(
                        "pub async fn {method}(&self, {migrations}) -> \
                Result<Option<trellis_rs::service::KvHandle<{value}>>, \
                trellis_rs::service::ServerError> {{ self.inner.kv_handle({:?}, \
                {codec}).await }}\n",
                        name.as_str()
                    ));
                } else {
                    out.push_str(&format!(
                        "pub async fn {method}(&self, {migrations}) -> \
                Result<trellis_rs::service::KvHandle<{value}>, \
                trellis_rs::service::ServerError> {{ self.inner.kv_handle({:?}, \
                {codec}).await?.ok_or_else(|| \
                trellis_rs::service::ServerError::ResourceUnavailable {{ \
                resource_kind: \"kv\".into(), resource_name: {:?}.into() }}) }}\n",
                        name.as_str(),
                        name.as_str()
                    ));
                }
            }
            ResourceDefinition::Store { optional, .. } => {
                if *optional {
                    out.push_str(&format!(
                        "pub async fn {method}(&self) -> \
                Result<Option<trellis_rs::service::StoreHandle>, \
                trellis_rs::service::ServerError> {{ \
                self.inner.store_handle({:?}).await }}\n",
                        name.as_str()
                    ));
                } else {
                    out.push_str(&format!(
                        "pub async fn {method}(&self) -> \
                Result<trellis_rs::service::StoreHandle, \
                trellis_rs::service::ServerError> {{ \
                self.inner.store_handle({:?}).await?.ok_or_else(|| \
                trellis_rs::service::ServerError::ResourceUnavailable {{ \
                resource_kind: \"store\".into(), resource_name: {:?}.into() }}) }}\n",
                        name.as_str(),
                        name.as_str()
                    ));
                }
            }
            ResourceDefinition::Webhook { .. } => {
                let descriptor = format!("resources::{}", type_name(name.as_str()));
                out.push_str(&format!(
                    "/// The `{name}` webhook endpoint: its events and decide handler.\n\
                    pub fn {method}(&self) -> \
                    Result<trellis_rs::client::WebhookHandle<{descriptor}>, \
                    trellis_rs::service::ServerError> {{ \
                    self.inner.webhook_handle::<{descriptor}>().ok_or_else(|| \
                    trellis_rs::service::ServerError::ResourceUnavailable {{ \
                    resource_kind: \"webhook\".into(), resource_name: {name:?}.into() }}) }}\n",
                    name = name.as_str()
                ));
            }
            ResourceDefinition::Consumer { optional, .. } => {
                let descriptor = format!("resources::{}", type_name(name.as_str()));
                if *optional {
                    out.push_str(&format!(
                        "pub fn {method}(&self) -> \
                Option<trellis_rs::client::ConsumerHandle<{descriptor}>> {{ \
                self.inner.consumer_handle::<{descriptor}>() }}\n"
                    ));
                } else {
                    out.push_str(&format!(
                        "pub fn {method}(&self) -> \
                Result<trellis_rs::client::ConsumerHandle<{descriptor}>, \
                trellis_rs::service::ServerError> {{ \
                self.inner.consumer_handle::<{descriptor}>().ok_or_else(|| \
                trellis_rs::service::ServerError::ResourceUnavailable {{ \
                resource_kind: \"consumer\".into(), resource_name: {:?}.into() }}) \
                }}\n",
                        name.as_str()
                    ));
                }
            }
            // Jobs are service-private execution declarations, projected as generated
            // submit/register methods below rather than installed client resource handles.
            ResourceDefinition::Job { .. } => {}
        }
    }
    out.push_str("}\n");
    for (id, selection) in participant.uses() {
        let module = module_name(id.as_str());
        out.push_str(&format!("pub mod {module} {{\n"));
        for kind in selection
            .actions
            .iter()
            .map(|selected| selected.action.kind)
            .collect::<BTreeSet<_>>()
        {
            out.push_str(&format!(
                "use crate::apis::{module}::{};\n",
                action_module(kind)
            ));
        }
        out.push_str(&render_api_client(
            graph,
            graph.api(id).expect("validated API selection").definition(),
            Some(selection),
        ));
        out.push_str("}\n");
    }
    if participant.kind() == ParticipantKind::Service {
        out.push_str(
            "impl Participant { pub async fn connect(options: \
    trellis_rs::service::ServiceConnectOptions<'_>) -> \
    Result<trellis_rs::service::ConnectedServiceRuntime<Self>, \
    trellis_rs::service::ServiceRuntimeError> { \
    trellis_rs::service::ConnectedServiceRuntime::<Self>::connect(options).await } }\n",
        );
        out.push_str(
            "pub struct Provider<'a> { runtime: &'a mut \
    trellis_rs::service::ConnectedServiceRuntime<Participant> }\nimpl<'a> \
    Provider<'a> {\npub fn new(runtime: &'a mut \
    trellis_rs::service::ConnectedServiceRuntime<Participant>) -> Self { \
    Self { runtime } }\npub fn client(&self) -> Client { \
    Client::from_generated(self.runtime.generated_client()) }\n",
        );
        for api in participant.implements() {
            let module = module_name(api.as_str());
            if has_provider_accessor(graph, api) {
                out.push_str(&format!(
                    "pub fn {module}(&mut self) -> crate::apis::{module}::Provider<'_, \
            Participant> {{ crate::apis::{module}::Provider::new(self.runtime) \
            }}\n"
                ));
            }
        }
        if !participant.config().is_empty() {
            out.push_str(
                "/// Settings Trellis keeps for this service, live.\n\
                pub fn config(&self) -> trellis_rs::service::ConfigHandle<Config> { \
                self.runtime.generated_config() }\n",
            );
        }
        let mut jobs = String::new();
        for (name, resource) in participant.resources() {
            let method = rust_ident(&key_to_snake(name.as_str()));
            match resource {
                ResourceDefinition::Kv {
                    schema,
                    version,
                    accepts,
                    ..
                } => {
                    let value = type_path(schema);
                    let codec = if accepts.is_empty() {
                        format!(
                            "trellis_rs::client::ResourceCodec::new({version}).expect(\"generated \
                    resource versions are positive\")"
                        )
                    } else {
                        format!("migrations.{method}_codec()")
                    };
                    let migrations = if accepts.is_empty() {
                        ""
                    } else {
                        "migrations: &Migrations, "
                    };
                    out.push_str(&format!(
                        "pub async fn {method}(&self, {migrations}) -> \
                Result<trellis_rs::service::KvHandle<{value}>, \
                trellis_rs::service::ServerError> {{ \
                self.runtime.generated_kv_handle({:?}, {codec}).await }}\n",
                        name.as_str()
                    ));
                }
                ResourceDefinition::Store { .. } => out.push_str(&format!(
                    "pub fn {method}(&self) -> Option<&trellis_rs::service::StoreHandle> {{ \
            self.runtime.generated_store_handle({:?}) }}\n",
                    name.as_str()
                )),
                ResourceDefinition::Job {
                    payload,
                    result,
                    update,
                    ..
                } => {
                    let payload = payload
                        .as_ref()
                        .map(type_path)
                        .unwrap_or_else(|| "()".to_owned());
                    let result = result
                        .as_ref()
                        .map(type_path)
                        .unwrap_or_else(|| "()".to_owned());
                    let update = update
                        .as_ref()
                        .map(type_path)
                        .unwrap_or_else(|| "trellis_rs::jobs::NoJobUpdates".to_owned());
                    let descriptor = format!("resources::{}", type_name(name.as_str()));
                    // The cloneable jobs handle submits the same way as the provider.
                    let submission = format!(
                        "pub async fn create_{method}(&self, payload: {payload}) -> \
                Result<trellis_rs::jobs::JobRef<{payload}, {result}, {update}>, \
                trellis_rs::jobs::JobsError> {{ \
                RECEIVER.generated_create_job::<{descriptor}>(payload).await }}\n\
                pub async fn submit_{method}(&self, payload: {payload}) -> \
                Result<trellis_rs::jobs::JobSubmitOutcome<{payload}, {result}, {update}>, \
                trellis_rs::jobs::JobsError> {{ \
                RECEIVER.generated_submit_job::<{descriptor}>(payload).await }}\n\
                pub async fn {method}_updates(&self, job_id: &str) -> \
                Result<futures_util::stream::BoxStream<'static, \
                Result<trellis_rs::jobs::JobUpdate<{update}>, trellis_rs::jobs::JobsError>>, \
                trellis_rs::jobs::JobsError> {{ \
                RECEIVER.generated_job_updates::<{descriptor}>(job_id).await }}\n\
                /// Fix this job without submitting it, to store in a durable outbox \
                inside the caller's transaction.\n\
                pub fn prepare_{method}(&self, payload: {payload}) -> \
                Result<trellis_rs::jobs::PreparedJobSubmission, trellis_rs::jobs::JobsError> {{ \
                RECEIVER.generated_prepare_job::<{descriptor}>(payload) }}\n"
                    );
                    out.push_str(&submission.replace("RECEIVER", "self.runtime"));
                    jobs.push_str(&submission.replace("RECEIVER", "self.handle"));
                    out.push_str(&format!(
                "pub async fn register_{method}<F, Fut, E>(&mut self, handler: F) -> \
                Result<(), trellis_rs::service::ServiceRuntimeError> where F: \
                Fn(trellis_rs::jobs::ActiveJob<{payload}, {result}, {update}>) -> Fut + Clone + \
                Send + Sync + 'static, Fut: std::future::Future<Output = \
                Result<{result}, trellis_rs::jobs::JobProcessError<E>>> + Send + \
                'static, E: ToString + Send + 'static {{ \
                self.runtime.register_generated_job_worker::<{descriptor}, F, Fut, \
                E>(handler).await }}\npub async fn \
                register_{method}_with_concurrency<F, Fut, E>(&mut self, concurrency: \
                u32, handler: F) -> Result<(), \
                trellis_rs::service::ServiceRuntimeError> where F: \
                Fn(trellis_rs::jobs::ActiveJob<{payload}, {result}, {update}>) -> Fut + Clone + \
                Send + Sync + 'static, Fut: std::future::Future<Output = \
                Result<{result}, trellis_rs::jobs::JobProcessError<E>>> + Send + \
                'static, E: ToString + Send + 'static {{ \
                self.runtime.register_generated_job_worker_with_concurrency::<{descriptor}, F, Fut, E>(handler, concurrency).await }}\n"
            ));
                }
                ResourceDefinition::Webhook { .. } => {
                    let descriptor = format!("resources::{}", type_name(name.as_str()));
                    out.push_str(&format!(
                        "/// The `{name}` webhook endpoint: its events and decide handler.\n\
                    pub fn {method}(&self) -> \
                    Result<trellis_rs::client::WebhookHandle<{descriptor}>, \
                    trellis_rs::service::ServerError> {{ \
                    self.runtime.generated_client().webhook_handle::<{descriptor}>().ok_or_else(|| \
                    trellis_rs::service::ServerError::ResourceUnavailable {{ \
                    resource_kind: \"webhook\".into(), resource_name: {name:?}.into() }}) }}\n",
                        name = name.as_str()
                    ));
                }
                ResourceDefinition::Consumer { optional, .. } => {
                    let descriptor = format!("resources::{}", type_name(name.as_str()));
                    if *optional {
                        out.push_str(&format!(
                            "pub fn {method}(&self) -> \
                    Option<trellis_rs::client::ConsumerHandle<{descriptor}>> {{ \
                    self.runtime.generated_client().consumer_handle::<{descriptor}>() }}\n"
                        ));
                    } else {
                        out.push_str(&format!("pub fn {method}(&self) -> \
                    Result<trellis_rs::client::ConsumerHandle<{descriptor}>, \
                    trellis_rs::service::ServerError> {{ \
                    self.runtime.generated_client().consumer_handle::<{descriptor}>().ok_or_else(|| trellis_rs::service::ServerError::ResourceUnavailable {{ resource_kind: \"consumer\".into(), resource_name: {:?}.into() }}) }}\n", name.as_str()));
                    }
                }
                ResourceDefinition::State { .. } => {}
            }
        }
        out.push_str("}\n");
        if !jobs.is_empty() {
            out.push_str(&format!(
                "/// Cloneable handle that creates and observes this service's jobs from \
                any handler or task.\n#[derive(Clone, Debug)]\npub struct Jobs {{ handle: \
                trellis_rs::service::ServiceHandle }}\nimpl Jobs {{\n{jobs}\
                /// Dispatcher for this service's outboxed events and jobs.\n\
                pub fn outbox_dispatcher(&self) -> trellis_rs::service::ServiceOutboxDispatcher {{ \
                self.handle.outbox_dispatcher() }}\n}}\nimpl<'a> \
                Provider<'a> {{ pub fn jobs_client(&self) -> Jobs {{ Jobs {{ handle: \
                self.runtime.generated_handle() }} }} }}\n"
            ));
        }
    }
    out
}

fn render_resources(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
) -> Result<String, CodegenRustError> {
    if participant.resources().is_empty() {
        return Ok(String::new());
    }
    let mut out = String::from("pub mod resources {\n");
    for (name, resource) in participant.resources() {
        let rust_name = type_name(name.as_str());
        let optional = match resource {
            ResourceDefinition::State { optional, .. }
            | ResourceDefinition::Kv { optional, .. }
            | ResourceDefinition::Store { optional, .. }
            | ResourceDefinition::Job { optional, .. }
            | ResourceDefinition::Consumer { optional, .. } => optional,
            ResourceDefinition::Webhook { .. } => &false,
        };
        match resource {
            ResourceDefinition::State {
                schema, version, ..
            } => {
                out.push_str(&format!(
                    "pub type {rust_name}Value = {};\npub struct {rust_name};\nimpl \
                    {rust_name} {{ pub const NAME: &'static str = {:?}; pub const \
                    OPTIONAL: bool = {optional}; pub const VERSION: u32 = {version}; }}\n",
                    type_path(schema),
                    name.as_str()
                ));
            }
            ResourceDefinition::Kv {
                schema,
                version,
                history,
                ttl_ms,
                desired_max_value,
                ..
            } => out.push_str(&format!(
                "pub type {rust_name}Value = {};\npub struct {rust_name};\nimpl \
                {rust_name} {{ pub const NAME: &'static str = {:?}; pub const \
                OPTIONAL: bool = {optional}; pub const VERSION: u32 = {version}; pub \
                const HISTORY: u64 = {history}; pub const TTL_MS: u64 = {ttl_ms}; pub \
                const DESIRED_MAX_VALUE: Option<u64> = {desired_max_value:?}; }}\n",
                type_path(schema),
                name.as_str()
            )),
            ResourceDefinition::Store {
                ttl_ms,
                desired_max_object,
                desired_max_total,
                ..
            } => out.push_str(&format!(
                "pub struct {rust_name};\nimpl {rust_name} {{ pub const NAME: &'static \
                str = {:?}; pub const OPTIONAL: bool = {optional}; pub const TTL_MS: \
                u64 = {ttl_ms}; pub const DESIRED_MAX_OBJECT: Option<u64> = \
                {desired_max_object:?}; pub const DESIRED_MAX_TOTAL: Option<u64> = \
                {desired_max_total:?}; }}\n",
                name.as_str()
            )),
            ResourceDefinition::Job {
                payload,
                result,
                update,
                deadline_ms,
                retry,
                schedule,
                ..
            } => {
                let payload_type = payload
                    .as_ref()
                    .map(type_path)
                    .unwrap_or_else(|| "()".to_owned());
                out.push_str(&format!("pub type {rust_name}Payload = {payload_type};\n"));
                if let Some(result) = result {
                    out.push_str(&format!(
                        "pub type {rust_name}Result = {};\n",
                        type_path(result)
                    ));
                }
                if let Some(update) = update {
                    out.push_str(&format!(
                        "pub type {rust_name}Update = {};\n",
                        type_path(update)
                    ));
                }
                let result_type = result
                    .as_ref()
                    .map(type_path)
                    .unwrap_or_else(|| "()".to_owned());
                let update_type = update.as_ref().map_or_else(
                    || "trellis_rs::jobs::NoJobUpdates".to_owned(),
                    |_| format!("{rust_name}Update"),
                );
                let update_schema = match update {
                    Some(ty) => format!(
                        "Some(trellis_rs::jobs::JobUpdateSchema {{ name: {:?}, json: {:?} }})",
                        ty.id.as_str(),
                        serde_json::to_string(
                            &trellis_idl::json_schema(graph, ty)
                                .map_err(|error| CodegenRustError::Semantic(error.to_string()))?
                        )
                        .map_err(|error| CodegenRustError::Semantic(error.to_string()))?
                    ),
                    None => "None".to_owned(),
                };
                let (attempts, backoff) = retry.as_ref().map_or_else(
                    || ("None".to_owned(), String::new()),
                    |retry| {
                        (
                            format!("Some({})", retry.attempts),
                            retry
                                .backoff_ms
                                .iter()
                                .map(u64::to_string)
                                .collect::<Vec<_>>()
                                .join(", "),
                        )
                    },
                );
                let (sched_cron, sched_tz, sched_every_ms) =
                    match schedule.as_ref().map(|s| &s.cadence) {
                        Some(trellis_idl::JobScheduleCadence::Cron {
                            expression,
                            timezone,
                        }) => (
                            format!("Some({expression:?})"),
                            format!("Some({timezone:?})"),
                            "None".to_owned(),
                        ),
                        Some(trellis_idl::JobScheduleCadence::Every { interval_ms }) => (
                            "None".to_owned(),
                            "None".to_owned(),
                            format!("Some({interval_ms})"),
                        ),
                        None => ("None".to_owned(), "None".to_owned(), "None".to_owned()),
                    };
                out.push_str(&format!(
                    "pub struct {rust_name};\nimpl {rust_name} {{ pub const NAME: &'static \
                    str = {:?}; pub const OPTIONAL: bool = {optional}; pub const \
                    DEADLINE_MS: Option<u64> = {deadline_ms:?}; pub const RETRY_ATTEMPTS: \
                    Option<u32> = {attempts}; pub const RETRY_BACKOFF_MS: &'static [u64] = \
                    &[{backoff}]; pub const SCHEDULE_CRON: Option<&'static str> = {sched_cron}; \
                    pub const SCHEDULE_TIMEZONE: Option<&'static str> = {sched_tz}; pub const \
                    SCHEDULE_EVERY_MS: Option<u64> = {sched_every_ms}; }}\nimpl \
                    trellis_rs::jobs::JobDescriptor for {rust_name} \
                    {{ type Payload = {payload_type}; type Result = {result_type}; type Update = \
                    {update_type}; const QUEUE_TYPE: &'static str = {:?}; const \
                    UPDATE_SCHEMA: Option<trellis_rs::jobs::JobUpdateSchema> = \
                    {update_schema}; }}\n",
                    name.as_str(),
                    name.as_str()
                ));
            }
            ResourceDefinition::Consumer {
                events,
                concurrency,
                replay,
                retry,
                ..
            } => {
                let events = events
                    .iter()
                    .map(|(api, event)| format!("({:?}, {event:?})", api.as_str()))
                    .collect::<Vec<_>>()
                    .join(", ");
                let replay = match replay {
                    trellis_idl::Replay::New => "new",
                    trellis_idl::Replay::All => "all",
                };
                let (attempts, backoff) = retry.as_ref().map_or_else(
                    || ("None".to_owned(), String::new()),
                    |retry| {
                        (
                            format!("Some({})", retry.attempts),
                            retry
                                .backoff_ms
                                .iter()
                                .map(u64::to_string)
                                .collect::<Vec<_>>()
                                .join(", "),
                        )
                    },
                );
                out.push_str(&format!(
                    "pub struct {rust_name};\nimpl {rust_name} {{ pub const NAME: &'static \
                    str = {:?}; pub const OPTIONAL: bool = {optional}; pub const EVENTS: \
                    &'static [(&'static str, &'static str)] = &[{events}]; pub const \
                    CONCURRENCY: u32 = {concurrency}; pub const REPLAY: &'static str = \
                    {replay:?}; pub const RETRY_ATTEMPTS: Option<u32> = {attempts}; pub \
                    const RETRY_BACKOFF_MS: &'static [u64] = &[{backoff}]; }}\n",
                    name.as_str()
                ));
                out.push_str(&format!(
                    "impl trellis_rs::client::ConsumerDescriptor for {rust_name} {{ const \
                    NAME: &'static str = {:?}; const EVENTS: &'static \
                    [(&'static str, &'static str)] = Self::EVENTS; }}\n",
                    name.as_str(),
                ));
            }
            ResourceDefinition::Webhook { endpoint, .. } => {
                out.push_str(&format!(
                    "pub struct {rust_name};\nimpl {rust_name} {{ pub const NAME: &'static \
                    str = {name:?}; pub const DECIDES: bool = {decides}; }}\n\
                    impl trellis_rs::client::ConsumerDescriptor for {rust_name} {{ const \
                    NAME: &'static str = {name:?}; const EVENTS: &'static \
                    [(&'static str, &'static str)] = &[(\"trellis.webhooks@v1\", \"Received\")]; }}\n\
                    impl trellis_rs::client::WebhookDescriptor for {rust_name} {{ const \
                    DECIDES: bool = {decides}; }}\n",
                    name = name.as_str(),
                    decides = endpoint.decide.is_some(),
                ));
            }
        }
    }
    out.push_str("}\n");
    Ok(out)
}

fn render_evidence(graph: &PackageGraph) -> Result<String, CodegenRustError> {
    let mut entries = String::new();
    for (id, package) in graph.packages() {
        let digest = graph.digest(id).expect("graph digest");
        let source = canonical_package(graph, id, CanonicalMode::Presentation).map_err(semantic)?;
        entries.push_str(&format!(
            "trellis_rs::generated::PackageSourceEvidence::from_generated({:?}, \
            {:?}, {digest:?}, {source:?}),",
            id.as_str(),
            package.version().to_string()
        ));
    }
    Ok(format!(
        "const PACKAGE_SOURCES: &[trellis_rs::generated::PackageSourceEvidence] \
        = &[{entries}];\npub const PACKAGE_EVIDENCE: \
        trellis_rs::generated::PackageEvidence = \
        trellis_rs::generated::PackageEvidence::from_generated({:?}, {:?}, \
        PACKAGE_SOURCES);",
        graph.root().as_str(),
        graph.root_digest()
    ))
}

fn render_migrations(
    resources: &BTreeMap<trellis_idl::ResourceName, ResourceDefinition>,
) -> String {
    let historic = resources
        .iter()
        .flat_map(|(name, resource)| match resource {
            ResourceDefinition::State {
                schema, accepts, ..
            }
            | ResourceDefinition::Kv {
                schema, accepts, ..
            } => accepts
                .iter()
                .map(move |old| (name.as_str(), old.version, &old.ty, schema))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    if historic.is_empty() {
        return "".into();
    }
    let mut out = String::from(
        "/// Required direct migrations from accepted historic \
        representations.\npub struct Migrations {\n",
    );
    for (resource, version, old, current) in &historic {
        out.push_str(&format!(
            "{}_v{version}: std::sync::Arc<dyn Fn({}) -> std::pin::Pin<Box<dyn \
            std::future::Future<Output = Result<{}, String>> + Send>> + Send + \
            Sync>,\n",
            rust_ident(&key_to_snake(resource)),
            type_path(old),
            type_path(current)
        ));
    }
    let generics = (0..historic.len())
        .flat_map(|index| [format!("F{index}"), format!("E{index}")])
        .collect::<Vec<_>>()
        .join(", ");
    out.push_str(&format!(
        "}}\nimpl Migrations {{\npub fn new<{generics}>(\n"
    ));
    for (index, (resource, version, old, _)) in historic.iter().enumerate() {
        out.push_str(&format!(
            "{}_v{version}: impl Fn({}) -> F{index} + Send + Sync + 'static,\n",
            rust_ident(&key_to_snake(resource)),
            type_path(old),
        ));
    }
    out.push_str(") -> Self\nwhere\n");
    for (index, (_, _, _, current)) in historic.iter().enumerate() {
        out.push_str(&format!(
            "F{index}: std::future::Future<Output = Result<{}, E{index}>> + Send + \
            'static, E{index}: std::fmt::Display,\n",
            type_path(current)
        ));
    }
    out.push_str("{ Self {\n");
    for (resource, version, ..) in &historic {
        let name = rust_ident(&key_to_snake(resource));
        out.push_str(&format!(
            "{name}_v{version}: std::sync::Arc::new(move |value| {{ let future = \
            {name}_v{version}(value); Box::pin(async move {{ \
            future.await.map_err(|error| error.to_string()) }}) }}),\n"
        ));
    }
    out.push_str("} }\n");
    for (resource, resource_definition) in resources {
        let (ResourceDefinition::State {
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
        }) = resource_definition
        else {
            continue;
        };
        if accepts.is_empty() {
            continue;
        }
        let name = rust_ident(&key_to_snake(resource.as_str()));
        let current = type_path(schema);
        out.push_str(&format!(
            "fn {name}_codec(&self) -> trellis_rs::client::ResourceCodec<{current}> \
            {{ let codec = trellis_rs::client::ResourceCodec::new({version}).expect(\"generated resource versions are positive\");"
        ));
        for accepted in accepts {
            let historic_type = type_path(&accepted.ty);
            let accepted_version = accepted.version;
            out.push_str(&format!(
                " let migration = self.{name}_v{accepted_version}.clone(); let codec = \
                codec.with_migration({accepted_version}, move |value| {{ let migration \
                = migration.clone(); async move {{ let value: {historic_type} = \
                serde_json::from_value(value).map_err(|error| error.to_string())?; \
                migration(value).await }} }});"
            ));
        }
        out.push_str(" codec }\n");
    }
    out.push_str("}\n");
    out
}

fn render_availability(graph: &PackageGraph, participant: &ParticipantDefinition) -> String {
    let mut fields = BTreeMap::<String, (String, String)>::new();
    for (name, resource) in participant.resources() {
        let (optional, kind) = match resource {
            ResourceDefinition::State { optional, .. } => (*optional, "State"),
            ResourceDefinition::Kv { optional, .. } => (*optional, "Kv"),
            ResourceDefinition::Store { optional, .. } => (*optional, "Store"),
            ResourceDefinition::Job { optional, .. } => (*optional, "Job"),
            ResourceDefinition::Consumer { optional, .. } => (*optional, "Consumer"),
            ResourceDefinition::Webhook { .. } => (false, "Consumer"),
        };
        if optional {
            fields.insert(
                format!("resource_{}", name.as_str()),
                (
                    format!("resource {}", name.as_str()),
                    format!(
                        "snapshot.has_resource(trellis_rs::generated::ResourceKind::{kind}, {:?})",
                        name.as_str()
                    ),
                ),
            );
        }
    }
    let actions = optional_actions(graph, participant);
    render_availability_for(graph, fields, participant.uses(), &actions)
}

fn render_availability_for(
    graph: &PackageGraph,
    mut fields: BTreeMap<String, (String, String)>,
    uses: &BTreeMap<ApiId, InteractionSelection>,
    optional_action_list: &[(String, ActionKind, String, InteractionDirection)],
) -> String {
    for (api, selection) in uses {
        if let Some(definition) = graph
            .packages()
            .values()
            .find_map(|package| package.apis().get(api))
        {
            // A requested group also reports each member that allows a selected
            // action, so an app can gate on one member held without the group.
            let mut capabilities = BTreeSet::new();
            for capability in &selection.optional_capabilities {
                capabilities.insert(capability);
                if definition.groups().contains_key(capability) {
                    for member in definition.members(capability).unwrap_or_default() {
                        if selection.actions.iter().any(|selected| {
                            definition.capabilities()[member].allows.contains(selected)
                        }) {
                            capabilities.insert(member);
                        }
                    }
                }
            }
            for capability in capabilities {
                let expression = definition
                    .selection_allows(capability)
                    .map(|allows| {
                        selection
                            .actions
                            .iter()
                            .filter(|selected| allows.contains(selected))
                            .map(|selected| {
                                format!(
                                    "snapshot.allows_action({})",
                                    optional_action(
                                        api.as_str(),
                                        selected.action.kind,
                                        &selected.action.name,
                                        selected.direction,
                                    )
                                )
                            })
                            .collect::<Vec<_>>()
                            .join(" && ")
                    })
                    .map(|expression| {
                        if expression.is_empty() {
                            "true".into()
                        } else {
                            expression
                        }
                    })
                    .unwrap_or_else(|| "false".into());
                // An authority carries a group's member capabilities, not the
                // group, so a group is available when its actions are.
                let expression = if definition.groups().contains_key(capability) {
                    expression
                } else {
                    format!(
                        "snapshot.allows_capability({:?}) && ({expression})",
                        capability.as_str()
                    )
                };
                let (title, description) = definition
                    .capabilities()
                    .get(capability)
                    .map(|value| (&value.title, &value.description))
                    .or_else(|| {
                        definition
                            .groups()
                            .get(capability)
                            .map(|value| (&value.title, &value.description))
                    })
                    .expect("selected capability is declared");
                // Named from the API's module name, so the field stays readable
                // whatever workspace the API is published from.
                fields.insert(
                    format!(
                        "{}_{}",
                        module_name(api.as_str()),
                        trellis_idl::capability_name(capability.as_str())
                    ),
                    (
                        format!(
                            "capability {} ({title}): {description}",
                            capability.as_str()
                        ),
                        expression,
                    ),
                );
            }
        }
    }
    for (api, kind, name, direction) in optional_action_list {
        let dir_suffix = match direction {
            InteractionDirection::Publish => "_publish",
            InteractionDirection::Subscribe => "_subscribe",
            _ => "",
        };
        let field_name = format!(
            "action_{}_{}_{}{}",
            module_name(api),
            action_module(*kind),
            name,
            dir_suffix
        );
        let doc_label = match direction {
            InteractionDirection::Publish => format!("optional action {api} {name} (publish)"),
            InteractionDirection::Subscribe => format!("optional action {api} {name} (subscribe)"),
            _ => format!("optional action {api} {name}"),
        };
        fields.insert(
            field_name,
            (
                doc_label,
                format!(
                    "snapshot.allows_action({})",
                    optional_action(api, *kind, name, *direction)
                ),
            ),
        );
    }
    let mut out = String::from(
        "/// Immutable snapshot of optional installed surfaces.\n#[derive(Clone, \
        Debug, Default, PartialEq, Eq)]\npub struct Availability {\n",
    );
    for (field, (docs, _)) in &fields {
        out.push_str(&format!(
            "{}pub {}: bool,\n",
            rust_docs(&[format!("Availability of {docs}")]),
            rust_ident(&key_to_snake(field))
        ));
    }
    out.push_str(
        "}\nimpl Availability {\n#[doc(hidden)]\npub fn from_runtime(snapshot: \
        &trellis_rs::generated::AvailabilitySnapshot) -> Self { let _ = \
        snapshot; Self {\n",
    );
    for (field, (_, expression)) in fields {
        out.push_str(&format!(
            "{}: {expression},\n",
            rust_ident(&key_to_snake(&field))
        ));
    }
    out.push_str("} } }\n");
    out
}

fn optional_actions(
    graph: &PackageGraph,
    participant: &ParticipantDefinition,
) -> Vec<(String, ActionKind, String, InteractionDirection)> {
    graph
        .participant_needs(participant.identity())
        .into_iter()
        .flat_map(|needs| needs.optional_action_capabilities().keys())
        .map(|(api, selected)| {
            (
                api.as_str().to_owned(),
                selected.action.kind,
                selected.action.name.clone(),
                selected.direction,
            )
        })
        .collect()
}

fn optional_action(
    api: &str,
    kind: ActionKind,
    name: &str,
    direction: InteractionDirection,
) -> String {
    let constructor = match (kind, direction) {
        (ActionKind::Rpc, InteractionDirection::Call) => "rpc",
        (ActionKind::Operation, InteractionDirection::Invoke) => "operation",
        (ActionKind::Event, InteractionDirection::Publish) => "publish_event",
        (ActionKind::Event, InteractionDirection::Subscribe) => "subscribe_event",
        (ActionKind::Live, InteractionDirection::Subscribe) => "live",
        _ => unreachable!("validated participant action direction"),
    };
    format!("trellis_rs::generated::OptionalAction::{constructor}({api:?}, {name:?})")
}

fn reachable_apis(graph: &PackageGraph) -> BTreeSet<ApiId> {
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

fn recursive_model_edges(graph: &PackageGraph) -> BTreeSet<(TypeRef, TypeRef)> {
    let mut edges: BTreeMap<TypeRef, BTreeSet<(TypeRef, TypeRef)>> = BTreeMap::new();
    for package in graph.packages().values() {
        for (id, definition) in package.types() {
            let TypeDefinition::Model(fields) = definition else {
                continue;
            };
            let source = TypeRef {
                package: package.identity().clone(),
                id: id.clone(),
            };
            for ModelField { ty, .. } in fields.values() {
                if let Some((named, model)) = direct_model(graph, ty) {
                    edges
                        .entry(source.clone())
                        .or_default()
                        .insert((named.clone(), model));
                }
            }
        }
    }
    let models: BTreeMap<TypeRef, BTreeSet<TypeRef>> = edges
        .iter()
        .map(|(source, targets)| {
            (
                source.clone(),
                targets.iter().map(|(_, model)| model.clone()).collect(),
            )
        })
        .collect();
    // The boxed edge is the field's named reference, which may be an alias
    // whose definition reaches the model without indirection.
    let mut recursive = BTreeSet::new();
    for (source, targets) in &edges {
        for (named, model) in targets {
            if source == model || reachable(&models, model, source, &mut BTreeSet::new()) {
                recursive.insert((source.clone(), named.clone()));
            }
        }
    }
    recursive
}

/// The field's named reference and the model it holds without indirection,
/// following aliases.
fn direct_model<'a>(
    graph: &PackageGraph,
    expression: &'a TypeExpression,
) -> Option<(&'a TypeRef, TypeRef)> {
    let named = direct_named(expression)?;
    let mut current = named.clone();
    let mut seen = BTreeSet::new();
    while seen.insert(current.clone()) {
        match graph
            .package(&current.package)
            .and_then(|package| package.types().get(&current.id))?
        {
            TypeDefinition::Model(_) => return Some((named, current)),
            TypeDefinition::Alias(expression) => current = direct_named(expression)?.clone(),
            TypeDefinition::Enum(_) => return None,
        }
    }
    None
}

fn direct_named(expression: &TypeExpression) -> Option<&TypeRef> {
    match expression {
        TypeExpression::Named(reference) => Some(reference),
        TypeExpression::Nullable(value) => direct_named(value),
        _ => None,
    }
}

fn reachable(
    edges: &BTreeMap<TypeRef, BTreeSet<TypeRef>>,
    current: &TypeRef,
    wanted: &TypeRef,
    visited: &mut BTreeSet<TypeRef>,
) -> bool {
    if current == wanted {
        return true;
    }
    visited.insert(current.clone())
        && edges.get(current).is_some_and(|next| {
            next.iter()
                .any(|value| reachable(edges, value, wanted, visited))
        })
}

fn type_contains_special(graph: &PackageGraph, reference: &TypeRef, wanted: Primitive) -> bool {
    fn expression_contains(
        graph: &PackageGraph,
        expression: &TypeExpression,
        wanted: Primitive,
        seen: &mut BTreeSet<TypeRef>,
    ) -> bool {
        match expression {
            TypeExpression::Primitive(value, _) => *value == wanted,
            TypeExpression::Named(reference) => contains(graph, reference, wanted, seen),
            TypeExpression::List(value, _)
            | TypeExpression::Map(value)
            | TypeExpression::Nullable(value)
            | TypeExpression::CursorPage(value) => expression_contains(graph, value, wanted, seen),
            TypeExpression::CursorQuery => false,
        }
    }
    fn contains(
        graph: &PackageGraph,
        reference: &TypeRef,
        wanted: Primitive,
        seen: &mut BTreeSet<TypeRef>,
    ) -> bool {
        if !seen.insert(reference.clone()) {
            return false;
        }
        match &graph.package(&reference.package).expect("package").types()[&reference.id] {
            TypeDefinition::Model(fields) => fields
                .values()
                .any(|field| expression_contains(graph, &field.ty, wanted, seen)),
            TypeDefinition::Alias(expression) => {
                expression_contains(graph, expression, wanted, seen)
            }
            TypeDefinition::Enum(_) => false,
        }
    }
    contains(graph, reference, wanted, &mut BTreeSet::new())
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

fn action_kind(action: &ActionDefinition) -> ActionKind {
    match action {
        ActionDefinition::Rpc { .. } => ActionKind::Rpc,
        ActionDefinition::Operation { .. } => ActionKind::Operation,
        ActionDefinition::Event { .. } => ActionKind::Event,
        ActionDefinition::Live { .. } => ActionKind::Live,
    }
}

fn action_capabilities<'a>(
    api: &'a ApiDefinition,
    kind: ActionKind,
    name: &str,
    direction: InteractionDirection,
) -> Vec<&'a str> {
    api.capabilities()
        .iter()
        .filter_map(|(id, capability)| {
            capability
                .allows
                .iter()
                .any(|selection| {
                    selection.action.kind == kind
                        && selection.action.name == name
                        && selection.direction == direction
                })
                .then_some(id.as_str())
        })
        .collect()
}

/// Rustdoc attributes for plain-text paragraphs. The text is escaped so rustdoc
/// shows it literally: authored text never becomes Markdown markup, a link, an
/// HTML tag, or a doctest.
fn rust_docs(paragraphs: &[String]) -> String {
    let mut out = String::new();
    for (index, paragraph) in paragraphs
        .iter()
        .filter(|text| !text.is_empty())
        .enumerate()
    {
        if index > 0 {
            out.push_str("#[doc = \"\"]\n");
        }
        for line in paragraph.lines() {
            let line = line.trim();
            let digits = line.bytes().take_while(u8::is_ascii_digit).count();
            let mut escaped = String::from(" ");
            let mut url_end = 0;
            for (position, character) in line.char_indices() {
                if position < url_end {
                    continue;
                }
                // A bare URL becomes an autolink, which rustdoc accepts.
                let rest = &line[position..];
                let word_start = line[..position]
                    .chars()
                    .next_back()
                    .is_none_or(char::is_whitespace);
                let url = &rest[..rest.find(char::is_whitespace).unwrap_or(rest.len())];
                if word_start
                    && (url.starts_with("https://") || url.starts_with("http://"))
                    && !url.contains(['<', '>'])
                    && !url.contains(char::is_control)
                {
                    escaped.push_str(&format!("<{url}>"));
                    url_end = position + url.len();
                    continue;
                }
                if character.is_control() {
                    escaped.push(' ');
                    continue;
                }
                let block_marker = position == 0 && matches!(character, '-' | '+' | '=' | '#')
                    || digits > 0 && position == digits && matches!(character, '.' | ')');
                if block_marker
                    || matches!(
                        character,
                        '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '&' | '|' | '~'
                    )
                {
                    escaped.push('\\');
                }
                escaped.push(character);
            }
            out.push_str(&format!("#[doc = {escaped:?}]\n"));
        }
    }
    out
}

/// Inner (module-level) Rustdoc attributes, continuing a module's first line.
fn rust_inner_docs(paragraphs: &[String]) -> String {
    if paragraphs.iter().all(String::is_empty) {
        return String::new();
    }
    format!("#![doc = \"\"]\n{}", rust_docs(paragraphs)).replace("#[doc", "#![doc")
}

fn semantic(error: impl std::fmt::Display) -> CodegenRustError {
    CodegenRustError::Semantic(error.to_string())
}

fn action_module(kind: ActionKind) -> &'static str {
    match kind {
        ActionKind::Rpc => "rpc",
        ActionKind::Operation => "operations",
        ActionKind::Event => "events",
        ActionKind::Live => "lives",
    }
}

fn string_slice<'a>(values: impl IntoIterator<Item = &'a str>) -> String {
    format!(
        "[{}]",
        values
            .into_iter()
            .map(|value| format!("{value:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Whether a service Provider gets an accessor for an implemented API. Only APIs
/// with handlers to register (RPC, live, or operation actions) have one.
fn has_provider_accessor(graph: &PackageGraph, api: &ApiId) -> bool {
    graph
        .packages()
        .values()
        .find_map(|package| package.apis().get(api))
        .is_some_and(|definition| {
            definition.actions().values().any(|action| {
                matches!(
                    action,
                    ActionDefinition::Rpc { .. }
                        | ActionDefinition::Live { .. }
                        | ActionDefinition::Operation { .. }
                )
            })
        })
}

thread_local! {
    /// Collision-free module names, by full ID, for the graph being rendered.
    static MODULE_NAMES: std::cell::RefCell<BTreeMap<String, String>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}

/// The module names of one graph, in force while one rendering call runs.
///
/// Module names come from short IDs, so generated paths stay readable
/// whatever workspace a package is published from. Two packages, or two
/// APIs, whose short IDs agree are named by full ID instead, and names that
/// still agree take a hash suffix (`trellis_idl::generated_names`).
struct ModuleNames {
    previous: BTreeMap<String, String>,
}

impl ModuleNames {
    fn install(graph: &PackageGraph) -> Self {
        let root = graph.root_package();
        let scopes: [Vec<&str>; 4] = [
            graph.packages().keys().map(|id| id.as_str()).collect(),
            graph
                .packages()
                .values()
                .flat_map(|package| package.apis().keys())
                .map(|id| id.as_str())
                .collect(),
            root.participants().keys().map(|id| id.as_str()).collect(),
            root.app_requests().keys().map(|id| id.as_str()).collect(),
        ];
        let mut names = BTreeMap::new();
        for ids in scopes {
            names.extend(
                trellis_idl::generated_names(
                    ids.into_iter()
                        .map(|id| (id, key_to_snake(trellis_protocol::short_id(id)))),
                    key_to_snake,
                )
                .into_iter()
                .map(|(id, name)| (id.to_owned(), rust_ident(&name))),
            );
        }
        Self {
            previous: MODULE_NAMES.with(|cell| cell.replace(names)),
        }
    }
}

impl Drop for ModuleNames {
    fn drop(&mut self) {
        MODULE_NAMES.with(|cell| cell.replace(std::mem::take(&mut self.previous)));
    }
}

/// The module name of one ID in the graph being rendered.
fn module_name(value: &str) -> String {
    MODULE_NAMES
        .with(|names| names.borrow().get(value).cloned())
        .unwrap_or_else(|| rust_ident(&key_to_snake(trellis_protocol::short_id(value))))
}

fn type_name(value: &str) -> String {
    let value = value
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + chars.as_str()
            })
        })
        .collect::<String>();
    if value.starts_with(|character: char| character.is_ascii_digit()) {
        format!("V{value}")
    } else {
        value
    }
}

fn variant_name(value: &str) -> String {
    let value = type_name(value);
    if value.is_empty() {
        "Value".into()
    } else {
        value
    }
}

fn key_to_snake(value: &str) -> String {
    let chars = value.chars().collect::<Vec<_>>();
    let mut out = String::new();
    let mut separator = false;
    for (index, character) in chars.iter().copied().enumerate() {
        if character.is_ascii_alphanumeric() {
            let previous = index
                .checked_sub(1)
                .and_then(|position| chars.get(position))
                .copied();
            let next = chars.get(index + 1).copied();
            if character.is_ascii_uppercase()
                && !out.is_empty()
                && !separator
                && (previous
                    .is_some_and(|value| value.is_ascii_lowercase() || value.is_ascii_digit())
                    || next.is_some_and(|value| value.is_ascii_lowercase()))
            {
                out.push('_');
            }
            out.push(character.to_ascii_lowercase());
            separator = false;
        } else if !out.is_empty() && !separator {
            out.push('_');
            separator = true;
        }
    }
    out.trim_end_matches('_').into()
}

fn rust_ident(value: &str) -> String {
    match value {
        "as" | "break" | "const" | "continue" | "crate" | "else" | "enum" | "extern" | "false"
        | "fn" | "for" | "if" | "impl" | "in" | "let" | "loop" | "match" | "mod" | "move"
        | "mut" | "pub" | "ref" | "return" | "self" | "Self" | "static" | "struct" | "super"
        | "trait" | "true" | "type" | "unsafe" | "use" | "where" | "while" | "async" | "await"
        | "dyn" | "abstract" | "become" | "box" | "do" | "final" | "macro" | "override"
        | "priv" | "typeof" | "unsized" | "virtual" | "yield" | "try" => format!("r#{value}"),
        _ => value.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::PathBuf, process::Command};

    use semver::Version;
    use trellis_idl::{
        compile_project,
        project::{GenerateConfig, PackageManifest, PackageMetadata},
        SourceUnit,
    };

    use super::*;

    fn graph(source: &str) -> PackageGraph {
        compile_project(
            &PackageManifest {
                package: PackageMetadata {
                    name: "fixture".into(),
                    workspace: None,
                    version: Version::new(2, 3, 4),
                },
                sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
                dependencies: BTreeMap::new(),
                generate: GenerateConfig::default(),
            },
            vec![SourceUnit {
                alias: "main".into(),
                path: PathBuf::from("main.trellis"),
                source: source.into(),
            }],
            BTreeMap::new(),
        )
        .unwrap()
    }

    #[test]
    fn collisions_are_rejected_before_writes() {
        let graph = graph(
            "model FooBar {} model Foo_Bar {} api main@v1 { title \"Main\"; \
            description \"Main API.\"; rpc Get { input FooBar; output Foo_Bar; } \
            capabilities { public { allows { rpc Get; } } } }",
        );
        let output = tempfile::tempdir().unwrap().path().join("generated");
        assert!(matches!(
            generate_rust_package(&graph, &output, "fixture", &[]),
            Err(CodegenRustError::IdentifierCollision { .. })
        ));
        assert!(!output.exists());
    }

    #[test]
    fn authored_names_cannot_take_generated_member_names() {
        for (source, wanted) in [
            ("model Values { extra: string; }", "extra"),
            ("enum Status { ready; unknown; }", "Unknown"),
        ] {
            let graph = graph(source);
            let output = tempfile::tempdir().unwrap().path().join("generated");
            let result = generate_rust_package(&graph, &output, "fixture", &[]);
            assert!(
                matches!(
                    &result,
                    Err(CodegenRustError::IdentifierCollision { identifier, .. })
                        if identifier == wanted
                ),
                "{source}: {result:?}"
            );
            assert!(!output.exists());
        }
    }

    #[test]
    fn colliding_app_names_generate_distinct_declared_modules() {
        for source in [
            "app FooBar {} app Foo_Bar {}",
            "app FooBar {} agent Foo_Bar {}",
            "app Sensor_Operator {} device Sensor { app optional Operator {} }",
        ] {
            let graph = graph(source);
            let directory = tempfile::tempdir().unwrap();
            let output = directory.path().join("generated");
            generate_rust_package(&graph, &output, "fixture", &[]).unwrap();
            let modules = fs::read_dir(output.join("src/apps"))
                .unwrap()
                .map(|entry| entry.unwrap())
                .filter(|entry| entry.path().join("mod.rs").is_file())
                .map(|entry| entry.file_name().into_string().unwrap())
                .collect::<BTreeSet<_>>();
            assert_eq!(modules.len(), 2, "{source}: {modules:?}");
            let declared = fs::read_to_string(output.join("src/apps/mod.rs")).unwrap();
            for module in &modules {
                assert!(
                    declared.contains(&format!("pub mod {module};")),
                    "{source}: {module} is generated but not declared:\n{declared}"
                );
            }
        }
    }

    #[test]
    fn client_method_collisions_preserve_last_good_output() {
        for source in [
            "type Value = string; app Caller { state from_generated { title \
            \"Value\"; description \"Saved value\"; schema Value; version 1; } }",
            "type Value = string; app Caller { state fooBar { title \"First\"; \
            description \"First value\"; schema Value; version 1; } state foo_bar \
            { title \"Second\"; description \"Second value\"; schema Value; \
            version 1; } }",
            "type Value = string; api main@v1 { title \"Main\"; description \"Main \
            API\"; rpc Get { input Value; output Value; } capabilities { public { \
            allows { rpc Get; } } } } app Caller { use main; \
            state fixture_main_v1 { title \"Value\"; description \"Saved value\"; \
            schema Value; version 1; } }",
            "type Value = string; device Sensor { state connect { title \"Value\"; \
            description \"Saved value\"; schema Value; version 1; } }",
        ] {
            let graph = graph(source);
            let directory = tempfile::tempdir().unwrap();
            let output = directory.path().join("generated");
            fs::create_dir_all(&output).unwrap();
            let existing = output.join("Cargo.toml");
            fs::write(&existing, "last good package").unwrap();
            assert!(
                matches!(
                    generate_rust_package(&graph, &output, "fixture", &[]),
                    Err(CodegenRustError::IdentifierCollision { .. })
                ),
                "{source}"
            );
            assert_eq!(fs::read_to_string(existing).unwrap(), "last good package");
        }
    }

    #[test]
    fn provider_collisions_follow_emitted_api_accessors() {
        // An events-only API has no Provider accessor, so a KV that normalizes to
        // its module name is the only Provider method with that name.
        for (action, allows, collides) in [
            ("event Posted { payload Value; }", "subscribe event", false),
            ("rpc Posted { input Value; output Value; }", "rpc", true),
        ] {
            let source = format!(
                "type Value = string; api feed@v1 {{ title \"Feed\"; \
                description \"Feed API.\"; {action} capabilities {{ public {{ \
                allows {{ {allows} Posted; }} }} }} }} service Feeder {{ \
                implements feed; kv fixtureFeedV1 {{ title \"Feed\"; \
                description \"Saved feed\"; schema Value; version 1; }} }}"
            );
            let graph = graph(&source);
            let directory = tempfile::tempdir().unwrap();
            let result =
                generate_rust_package(&graph, &directory.path().join("generated"), "fixture", &[]);
            if collides {
                assert!(
                    matches!(
                        &result,
                        Err(CodegenRustError::IdentifierCollision { identifier, .. })
                            if identifier == "fixture_feed_v1"
                    ),
                    "{source}: {result:?}"
                );
            } else {
                result.unwrap_or_else(|error| panic!("{source}: {error}"));
            }
        }
    }

    #[test]
    fn settings_names_cannot_collide_in_generated_rust() {
        let setting = |name: &str| {
            format!(
                "config {name} {{ title \"Setting\"; description \"A setting.\"; \
                type string; }}"
            )
        };
        let value = "title \"Value\"; description \"Saved value\"; schema Value; version 1;";
        for (source, identifier, originals) in [
            (
                format!(
                    "type Value = string; service Api {{ kv config {{ {value} }} {} }}",
                    setting("token")
                ),
                "config",
                ["<config settings>", "config"],
            ),
            (
                format!(
                    "type Value = string; device Sensor {{ state config {{ {value} }} {} }}",
                    setting("token")
                ),
                "config",
                ["<config settings>", "config"],
            ),
            (
                format!(
                    "service Api {{ {} {} }}",
                    setting("apiURL"),
                    setting("apiUrl")
                ),
                "api_url",
                ["apiURL", "apiUrl"],
            ),
        ] {
            let graph = graph(&source);
            let output = tempfile::tempdir().unwrap().path().join("generated");
            let result = generate_rust_package(&graph, &output, "fixture", &[]);
            let Err(CodegenRustError::IdentifierCollision {
                identifier: found,
                originals: mut found_originals,
                ..
            }) = result
            else {
                panic!("{source}: {result:?}");
            };
            found_originals.sort();
            assert_eq!(
                (found.as_str(), found_originals),
                (identifier, originals.map(String::from).to_vec())
            );
            assert!(!output.exists());
        }
    }

    #[test]
    fn generated_clients_share_linked_models_across_sdk_upgrade_without_regeneration() {
        let graph = graph(
            "model Value { counter: int64; observedAt: timestamp; } api main@v1 { \
            title \"Main\"; description \"Read values.\"; rpc Get { input Value; \
            output Value; } capabilities { capability items.read { title \"Read\"; \
            description \"Read values.\"; grants \"Reveals values.\"; \
            allows { rpc Get; } } } }",
        );
        let output = tempfile::tempdir().unwrap();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap();
        // The trellis-models trellis-rs links, carrying this fixture's models
        // beside the built-in ones trellis-rs binds for itself.
        let models = output.path().join("models");
        fs::create_dir_all(models.join("src")).unwrap();
        let models_version = toml::from_str::<toml::Table>(
            &fs::read_to_string(root.join("crates/models/Cargo.toml")).unwrap(),
        )
        .unwrap()["package"]["version"]
            .clone();
        let model_manifest = format!(
            "[package]\nname = \"trellis-models\"\nversion = {models_version}\nedition = \
            \"2021\"\n[dependencies]\ntrellis-protocol = {{ path = {:?} }}\nserde = {{ \
            version = \"1\", features = [\"derive\"] }}\nserde_json = \"1\"\n",
            root.join("crates/protocol")
        );
        fs::write(models.join("Cargo.toml"), &model_manifest).unwrap();
        // Generated models name each other through `crate::__types`, so both
        // snapshots share that module; the shared wire imports appear once.
        let fixture = render_rust_models(&graph, &[]).unwrap();
        fs::write(
            models.join("src/fixture.rs"),
            &fixture[fixture.find("pub mod fixture").unwrap()..],
        )
        .unwrap();
        fs::write(
            models.join("src/lib.rs"),
            format!(
                "pub mod __types {{ include!({:?}); include!(\"fixture.rs\"); }}\n\
                pub use __types::{{fixture, trellis}};\n",
                root.join("crates/models/generated/__types.rs")
            ),
        )
        .unwrap();
        let binding = RustModelBinding::from_package_manifest(&graph, &model_manifest).unwrap();
        // The CLI embeds this build-time binding instead of reading its
        // producer's source tree. Consume the same representation before
        // compiling the two real generated clients against the shared bundle.
        let binding: RustModelBinding =
            serde_json::from_slice(&serde_json::to_vec(&binding).unwrap()).unwrap();
        for name in ["client-a", "client-b"] {
            generate_rust_package(
                &graph,
                &output.path().join(name),
                name,
                std::slice::from_ref(&binding),
            )
            .unwrap();
        }
        fs::create_dir(output.path().join("src")).unwrap();
        fs::write(
            output.path().join("src/main.rs"),
            r#"
use trellis_rs::generated::{Codec, RpcDescriptor};
fn accepts_rpc<D: RpcDescriptor>() {}
fn main() {
    accepts_rpc::<client_a::apis::fixture_main_v1::rpc::Get>();
    let value: client_a::types::Value = serde_json::from_value(serde_json::json!({
        "counter": "9223372036854775807", "observedAt": "2026-10-20T04:00:00Z", "future": true
    })).unwrap();
    let shared: client_b::types::Value = value;
    let wire = shared.encode().unwrap();
    assert_eq!(wire["counter"], "9223372036854775807");
    assert_eq!(wire["future"], true);
}
"#,
        )
        .unwrap();
        let manifest = |sdk: &Path| {
            format!(
                "[package]\nname = \"independent-model-consumer\"\nversion = \
                \"1.0.0\"\nedition = \"2021\"\n[workspace]\n[dependencies]\nclient-a = \
                {{ path = \"client-a\" }}\nclient-b = {{ path = \"client-b\" }}\n\
                trellis-rs = {:?}\nserde_json = \"1\"\n[patch.crates-io]\ntrellis-rs = \
                {{ path = {sdk:?} }}\ntrellis-protocol = {{ path = {:?} }}\n\
                trellis-models = {{ path = {models:?} }}\n",
                env!("CARGO_PKG_VERSION"),
                root.join("crates/protocol"),
            )
        };
        let target = root.join("target/codegen-consumers/sdk-upgrade");
        let run = || {
            let result = Command::new("cargo")
                .args(["run", "--quiet", "--offline"])
                .current_dir(output.path())
                .env("CARGO_TARGET_DIR", &target)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
        };
        // The real normalized SDK archive names trellis-models by version, so it
        // links the patched model crate, as a published trellis-rs would.
        let result = Command::new("cargo")
            .args([
                "package",
                "-p",
                "trellis-rs",
                "--no-verify",
                "--allow-dirty",
                "--config",
                ".cargo/publication.toml",
            ])
            .current_dir(&root)
            .env("CARGO_TARGET_DIR", &target)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let archive = target
            .join("package")
            .join(format!("trellis-rs-{}.crate", env!("CARGO_PKG_VERSION")));
        // `cargo package` stamps entries with a fixed 2006 mtime, and the
        // extracted path sits at the same workspace-relative location every
        // run. Kept mtimes would make cargo reuse a stale SDK build from the
        // shared target directory, so extract with current mtimes.
        assert!(Command::new("tar")
            .arg("-xzmf")
            .arg(archive)
            .arg("-C")
            .arg(output.path())
            .status()
            .unwrap()
            .success());
        let runtime = output
            .path()
            .join(format!("trellis-rs-{}", env!("CARGO_PKG_VERSION")));
        fs::write(output.path().join("Cargo.toml"), manifest(&runtime)).unwrap();
        run();
        let cargo_path = runtime.join("Cargo.toml");
        let mut cargo: toml::Value =
            toml::from_str(&fs::read_to_string(&cargo_path).unwrap()).unwrap();
        let mut version = semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap();
        if version.pre.is_empty() {
            version.patch += 1;
        } else {
            version.pre = semver::Prerelease::new(&format!("{}.1", version.pre)).unwrap();
        }
        cargo["package"]["version"] = toml::Value::String(version.to_string());
        fs::write(cargo_path, toml::to_string(&cargo).unwrap()).unwrap();
        fs::write(output.path().join("Cargo.toml"), manifest(&runtime)).unwrap();
        // Neither generated client is regenerated for the SDK upgrade.
        run();
    }

    #[test]
    fn generated_crate_compiles_against_current_abi() {
        let graph = graph(
            "type Name = string; type Branch = Tree | null; model Tree { label: \
    string; note?: string | null; next?: Branch; } enum Status { ready; } model OldValues {} model \
    Values { name: Name; status: Status; signed: int64; unsigned: uint64; \
    finite: number; bytes: bytes; } api main@v1 { title \"Main\"; \
    description \"Main API.\"; error Bad(Values); rpc Get { input Values; \
    output Values; errors [Bad]; download; } rpc Write { input Values; \
    output Values; } capabilities { capability items.read { \
    title \"Read\"; description \"Read values.\"; grants \"Reveals \
    values.\"; allows { rpc Get; } } capability items.work { \
    title \"Work\"; description \"Run work.\"; grants \"Changes \
    values.\"; allows { operation Work; } } capability items.write { \
    title \"Write\"; description \"Write values.\"; \
    grants \"Changes values.\"; allows { rpc Write; } } } operation \
    Work { input Values; output Values; progress Values; errors [Bad]; \
    signals { resume Values; } upload; } } api other@v2 { title \"Other\"; \
    description \"Other API.\"; capabilities { capability other.observe { \
    title \"Observe\"; description \"Observe \
    values.\"; grants \"Reveals value changes.\"; allows { subscribe \
    event Changed; live Watch; } } } event Changed { payload Values; } \
    live Watch { input Values; event Values; } } service Backend { \
    implements main; implements other; kv cache { title \"Cache\"; \
    description \"Value cache.\"; schema Values; version 2; accepts { 1: \
    OldValues; } } } service ResourceOnly { kv records { title \
    \"Records\"; description \"KV-only service.\"; schema Values; version \
    1; history 4; ttl 0ms; } } app Caller { use main { required capability \
    items.read; required capability items.work; } use other { required capability \
    other.observe; } }",
        );
        let output = tempfile::tempdir().unwrap();
        let runtime_source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../builtin-contracts");
        let builtin_manifest =
            trellis_idl::project::read_manifest(&runtime_source.join("trellis.toml")).unwrap();
        let dependency = compile_project(
            &builtin_manifest,
            trellis_idl::project::load_sources(&runtime_source, &builtin_manifest).unwrap(),
            BTreeMap::new(),
        )
        .unwrap();
        let shared = RustModelBinding::from_package_manifest(
            &dependency,
            include_str!("../../models/Cargo.toml"),
        )
        .unwrap();
        let different = self::graph("model Different { value: bool; }");
        let different = RustModelBinding::from_package_manifest(
            &different,
            include_str!("../../models/Cargo.toml"),
        )
        .unwrap();
        let source = canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap();
        let source = source.replacen(
            '\n',
            &format!(
                "\ndependency d0 \"trellis\" version \"{}\" digest \"{}\";\n",
                dependency.root_package().version(),
                dependency.root_digest()
            ),
            1,
        );
        let manifest = PackageManifest {
            package: PackageMetadata {
                name: "fixture".into(),
                workspace: None,
                version: Version::new(2, 3, 4),
            },
            sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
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
        };
        let graph = compile_project(
            &manifest,
            vec![SourceUnit {
                alias: "main".into(),
                path: "main.trellis".into(),
                source: format!(
                    "{source}\napp StateReader {{ state values {{ title \"Values\"; \
            description \"Saved values\"; schema Values; version 2; accepts {{ 1: \
            OldValues; }} }} }}"
                ),
            }],
            BTreeMap::from([("trellis".into(), dependency)]),
        )
        .unwrap();
        generate_rust_package(&graph, output.path(), "fixture-sdk", &[shared, different]).unwrap();
        let runtime = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../trellis")
            .canonicalize()
            .unwrap();
        let cargo = fs::read_to_string(output.path().join("Cargo.toml"))
            .unwrap()
            .replace(
                &format!("trellis-rs = \"{}\"", env!("CARGO_PKG_VERSION")),
                &format!("trellis-rs = {{ path = {runtime:?} }}"),
            );
        // Each fixture has its own target directory. Cargo locks a shared one
        // only while compiling, and rebuilding a crate in place first deletes
        // its rlib, so another fixture's build could break this one's tests
        // and doctests.
        let target = runtime.join("../../target/codegen-consumers/current-abi");
        // This fixture is independent even when TMPDIR is inside the repository.
        fs::write(
            output.path().join("Cargo.toml"),
            format!(
                "{cargo}\n[workspace]\n[patch.crates-io]\ntrellis-protocol = {{ path = \
        {:?} }}\ntrellis-models = {{ path = {:?} }}\n",
                runtime.join("../protocol"),
                runtime.join("../models")
            ),
        )
        .unwrap();
        fs::create_dir(output.path().join("tests")).unwrap();
        fs::write(
    output.path().join("tests/abi.rs"),
    r#"use fixture_sdk::{
    apis::fixture_main_v1::{
        operations::{Work, WorkResumeSignal},
        rpc::{Get, GetOutput},
        Client as MainClient,
    },
    apis::fixture_other_v2::{events::Changed, lives::Watch},
    participants::fixture_backend,
    participants::fixture_resource_only,
    apps::fixture_caller,
    types::{Status, Values},
};

fn accepts_rpc<D: trellis_rs::generated::RpcDescriptor>() {}
fn accepts_event<D: trellis_rs::generated::EventDescriptor>() {}
fn accepts_live<D: trellis_rs::generated::LiveDescriptor>() {}
fn accepts_operation<D: trellis_rs::generated::OperationDescriptor>() {}
fn accepts_signal<S: trellis_rs::generated::OperationSignal<Operation = Work>>() {}

fn accepts_multi_api_provider(provider: &mut fixture_backend::Provider<'_>) {
    let _ = provider.fixture_main_v1();
    let _ = provider.fixture_other_v2();
}

fn accepts_operation_handler(provider: &mut fixture_backend::Provider<'_>) {
    provider.fixture_main_v1().register_work(|_context, input, operation| async move {
        operation.complete(input).await?;
        Ok(())
    });
}

#[allow(dead_code)]
async fn accepts_download_transfer(
    client: &fixture_caller::Client,
    grant: &trellis_rs::client::DownloadTransferGrant,
) -> Result<Vec<u8>, trellis_rs::client::TrellisClientError> {
    client.download_transfer(grant).await
}

#[allow(dead_code)]
async fn registers_app_state(
    client: &fixture_sdk::apps::fixture_state_reader::Client,
    migrations: &fixture_sdk::apps::fixture_state_reader::Migrations,
    key: trellis_rs::generated::Ulid,
) -> Result<(), Box<dyn std::error::Error>> {
    let (state, registration) = client.values("0", key, migrations).await?;
    let _revision: String = registration.revision.0;
    let mut observation = state.watch().await?;
    if let Some(snapshot) = observation.next().await {
        let _value: Option<trellis_rs::client::StateValue<Values>> = snapshot?;
    }
    observation.close().await?;
    let _terminal = observation.closed().await;
    if let Some(current) = state.get().await? {
        state.replace(&current.revision, &current.value).await?;
    }
    Ok(())
}

fn accepts_typed_kv<'a>(
    provider: &'a fixture_backend::Provider<'_>,
    migrations: &'a fixture_backend::Migrations,
) -> impl std::future::Future<Output = Result<trellis_rs::service::KvHandle<Values>, trellis_rs::service::ServerError>> + 'a {
    provider.cache(migrations)
}

#[allow(dead_code)]
async fn connects_resource_only_service(options: trellis_rs::service::ServiceConnectOptions<'_>)
    -> Result<trellis_rs::service::KvHandle<Values>, Box<dyn std::error::Error>> {
    let mut service = fixture_resource_only::Participant::connect(options).await?;
    fixture_resource_only::Provider::new(&mut service).client().records().await.map_err(Into::into)
}

#[test]
fn descriptors_and_facades_use_generated_support() {
    let migrations = fixture_backend::Migrations::new(|_| {
        std::future::pending::<Result<Values, String>>()
    });
    let _ = migrations;
    let _ = accepts_typed_kv;
    accepts_rpc::<Get>();
    accepts_event::<Changed>();
    accepts_live::<Watch>();
    accepts_operation::<Work>();
    accepts_signal::<WorkResumeSignal>();
    let _ = accepts_multi_api_provider;
    let _ = accepts_operation_handler;
    let _ = accepts_download_transfer;
    let _: fn(trellis_rs::generated::Client) -> MainClient = MainClient::from_generated;
    fn accepts_operation_client(client: &MainClient) {
        let _: trellis_rs::generated::Operation<'_, Work> = client.work();
    }
    let _ = accepts_operation_client;
    let _: fn(trellis_rs::generated::Client) -> fixture_caller::Client =
        fixture_caller::Client::from_generated;
}

#[test]
fn bound_models_keep_type_identity_and_additive_wire_fields() {
    let wire = serde_json::json!({
        "principalId": "U01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "displayName": "Peer",
        "emailVerified": false,
        "futureLabel": 7
    });
    let sdk: trellis_rs::__types::trellis::AuthUser = serde_json::from_value(wire.clone()).unwrap();
    let bound: fixture_sdk::__types::trellis::AuthUser = sdk;
    assert_eq!(serde_json::to_value(bound).unwrap(), wire);
}

#[test]
fn shared_wire_values_round_trip_between_generated_packages() {
    use fixture_sdk::__types::{CursorPage, CursorPageInfo, Nullable};

    // The SDK's built-in bindings and this independently generated package use
    // the same scalar definitions, not lookalike per-package wrapper types.
    let value = Values {
        name: "shared".to_owned().into(),
        status: Status::Ready,
        signed: trellis_rs::__types::Int64(i64::MIN),
        unsigned: trellis_rs::__types::Uint64(u64::MAX),
        finite: trellis_rs::__types::Number(-0.0),
        bytes: trellis_rs::__types::Bytes(vec![0, 255]),
        extra: Default::default(),
    };
    let page = CursorPage {
        items: vec![Nullable::Null, Nullable::Value(value)],
        page: CursorPageInfo { next_cursor: Some("next".into()) },
    };
    let encoded = serde_json::to_value(&page).unwrap();
    assert_eq!(encoded, serde_json::json!({
        "items": [null, {
            "name": "shared", "status": "ready",
            "signed": "-9223372036854775808", "unsigned": "18446744073709551615",
            "finite": 0.0, "bytes": "AP8="
        }],
        "page": { "nextCursor": "next" }
    }));
    let decoded: CursorPage<Nullable<Values>> = serde_json::from_value(encoded).unwrap();
    let shared: trellis_rs::__types::CursorPage<trellis_rs::__types::Nullable<Values>> = decoded;
    assert_eq!(shared, page);
}

#[test]
fn recursion_through_an_alias_round_trips() {
    use fixture_sdk::__types::{fixture::Tree, Nullable};

    let wire = serde_json::json!({
        "label": "root",
        "next": { "label": "middle", "next": { "label": "leaf" } }
    });
    let tree: Tree = serde_json::from_value(wire.clone()).unwrap();
    let Some(next) = &tree.next else { panic!("missing branch") };
    let Nullable::Value(middle) = next.as_ref() else { panic!("null branch") };
    assert_eq!(middle.label, "middle");
    assert_eq!(serde_json::to_value(&tree).unwrap(), wire);
}

#[test]
fn optional_nullable_fields_keep_an_explicit_null() {
    use fixture_sdk::__types::{fixture::Tree, Nullable};

    let wire = serde_json::json!({ "label": "leaf", "note": null, "next": null });
    let tree: Tree = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(tree.note, Some(Nullable::Null));
    assert_eq!(serde_json::to_value(&tree).unwrap(), wire);
    let absent = serde_json::json!({ "label": "leaf" });
    let tree: Tree = serde_json::from_value(absent.clone()).unwrap();
    assert_eq!(tree.note, None);
    assert_eq!(serde_json::to_value(&tree).unwrap(), absent);
}

#[test]
fn download_output_round_trips_transfer_grant() {
    use trellis_rs::client::{
        ApiSurfaceKind, CatalogActionIdentity, DownloadTransferGrant, FileInfo,
        NatsStreamTransferTransport, PermissionAction, TransferOrigin, TransferTransport,
    };
    use trellis_rs::service::TransferIdentity;
    use trellis_rs::generated::Codec;

    let grant = DownloadTransferGrant {
        format: "trellis.transfer.v1".into(),
        type_name: "TransferGrant".into(),
        direction: "receive".into(),
        service: "backend".into(),
        origin: TransferOrigin {
            api_id: Get::API_ID.into(),
            action: CatalogActionIdentity { kind: ApiSurfaceKind::Rpc, name: Get::DESCRIPTOR_NAME.into(), direction: PermissionAction::Call },
        },
        provider: TransferIdentity { connection_id: "provider".into(), session_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into() },
        consumer: TransferIdentity { connection_id: "consumer".into(), session_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into() },
        transfer_id: "TR00000000000000000000000000".into(),
        transport: TransferTransport::NatsStream(NatsStreamTransferTransport {
            data_subject: "transfer.v1.download.data.cHJvdmlkZXI.Y29uc3VtZXI.TR00000000000000000000000000".into(),
            control_subject: "transfer.v1.control.cHJvdmlkZXI.Y29uc3VtZXI.TR00000000000000000000000000".into(),
            signal_subject: "transfer.v1.signal.cHJvdmlkZXI.Y29uc3VtZXI.TR00000000000000000000000000".into(),
            max_frame_bytes: 1_048_576,
            window_frames: 16,
            window_bytes: 4_194_304,
        }),
        expires_at: "2030-01-01T00:00:00Z".into(),
        info: FileInfo {
            key: "evidence/a".into(),
            size: 3,
            updated_at: "2030-01-01T00:00:00Z".into(),
            digest: "SHA-256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            content_type: None,
            metadata: Default::default(),
        },
    };
    let output = GetOutput {
        response: Values {
            name: "value".to_owned().into(),
            status: Status::Ready,
            signed: 1i64.into(),
            unsigned: 1u64.into(),
            finite: 1.0.into(),
            bytes: vec![1, 2, 3].into(),
            extra: Default::default(),
        },
        transfer: Some(grant.clone()),
    };

    let encoded = Codec::encode(&output).unwrap();
    assert!(encoded.get("transfer").is_some());
    assert_eq!(encoded.get("name").and_then(|value| value.as_str()), Some("value"));
    let decoded: GetOutput = Codec::decode(encoded).unwrap();
    assert_eq!(decoded.transfer, Some(grant));
}
"#,
        )
        .unwrap();
        assert!(Command::new("cargo")
            .arg("test")
            .arg("--quiet")
            .env("CARGO_TARGET_DIR", &target)
            .current_dir(output.path())
            .status()
            .unwrap()
            .success());
        fs::create_dir(output.path().join("examples")).unwrap();
        fs::write(
            output.path().join("examples/mismatched_model.rs"),
            "use trellis_rs::generated::{assert_model_binding, ModelPackage};\n\
    const ACTUAL: ModelPackage = \
    trellis_rs::__types::trellis::__TRELLIS_MODEL_PACKAGE;\nconst _: () = \
    assert_model_binding(ModelPackage { digest: \"different\", ..ACTUAL }, \
    ACTUAL);\nfn main() {}\n",
        )
        .unwrap();
        let mismatch = Command::new("cargo")
            .args(["check", "--quiet", "--example", "mismatched_model"])
            .env("CARGO_TARGET_DIR", &target)
            .current_dir(output.path())
            .output()
            .unwrap();
        assert!(
            !mismatch.status.success()
                && String::from_utf8_lossy(&mismatch.stderr)
                    .contains("generated Trellis model binding mismatch"),
            "a different SDK model package must fail compilation: {}",
            String::from_utf8_lossy(&mismatch.stderr)
        );
        fs::write(
    output.path().join("examples/mismatched_abi.rs"),
    "const _: () = trellis_rs::generated::assert_abi(trellis_rs::generated::ABI_VERSION + 1);\nfn main() {}\n",
        )
        .unwrap();
        let mismatched_abi = Command::new("cargo")
            .args(["check", "--quiet", "--example", "mismatched_abi"])
            .env("CARGO_TARGET_DIR", &target)
            .current_dir(output.path())
            .output()
            .unwrap();
        assert!(
            !mismatched_abi.status.success(),
            "incompatible generated-code ABI must fail at compile time"
        );
        fs::write(
            output.path().join("examples/unselected_write.rs"),
            "use fixture_sdk::apps::fixture_caller::Client;\nasync fn write(client: \
    &Client, input: &fixture_sdk::apis::fixture_main_v1::rpc::WriteInput) \
    { let _ = client.fixture_main_v1().write(input).await; }\nfn main() \
    {}\n",
        )
        .unwrap();
        let failure = Command::new("cargo")
            .args(["check", "--quiet", "--example", "unselected_write"])
            .env("CARGO_TARGET_DIR", &target)
            .current_dir(output.path())
            .output()
            .unwrap();
        assert!(
            !failure.status.success(),
            "An unselected write capability must not expose a caller method"
        );
        assert!(
            String::from_utf8_lossy(&failure.stderr).contains("no method named `write`"),
            "{}",
            String::from_utf8_lossy(&failure.stderr)
        );
    }
    #[test]
    fn generated_crate_keeps_distinct_progress_and_update_channels() {
        let graph = graph(
            "type Name = string; model Status { stage: Name; } model Preview { \
    text: Name; } model Values { name: Name; } api main@v1 { title \
    \"Main\"; description \"Main API.\"; operation Work { input Values; \
    output Values; progress Status; update Preview; } operation Step { \
    input Values; output Values; progress Status; } capabilities { public \
    { allows { operation Work; operation Step; } } } } \
    service Backend { implements main; } app Caller { use main { required \
    capability public; } } device Sensor { state value { title \"Value\"; \
    description \"Device value without an API dependency\"; schema Values; \
    version 1; } }",
        );
        let output = tempfile::tempdir().unwrap();
        generate_rust_package(&graph, output.path(), "fixture-sdk", &[]).unwrap();
        let runtime = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../trellis")
            .canonicalize()
            .unwrap();
        let cargo = fs::read_to_string(output.path().join("Cargo.toml"))
            .unwrap()
            .replace(
                &format!("trellis-rs = \"{}\"", env!("CARGO_PKG_VERSION")),
                &format!("trellis-rs = {{ path = {runtime:?} }}"),
            );
        let target = runtime.join("../../target/codegen-consumers/distinct-channels");
        // This fixture is independent even when TMPDIR is inside the repository.
        fs::write(
            output.path().join("Cargo.toml"),
            format!(
                "{cargo}\n[workspace]\n[patch.crates-io]\ntrellis-protocol = {{ path = \
        {:?} }}\ntrellis-models = {{ path = {:?} }}\n",
                runtime.join("../protocol"),
                runtime.join("../models")
            ),
        )
        .unwrap();
        fs::create_dir(output.path().join("tests")).unwrap();
        fs::write(
    output.path().join("tests/abi.rs"),
    r#"
use fixture_sdk::apis::fixture_main_v1::operations::{
    Step, StepProgress, Work, WorkProgress, WorkUpdate,
};
use serde_json::json;
use trellis_rs::client::DeclaredOperationUpdates;
use trellis_rs::generated::OperationDescriptor;
use trellis_rs::service::validate_input_schema;

async fn observes_device_state(client: &fixture_sdk::participants::fixture_sensor::Client) -> Result<(), Box<dyn std::error::Error>> {
    let state = client.value()?;
    let _value = state.get().await?;
    let mut watch = state.watch().await?;
    let _snapshot = watch.next().await;
    watch.close().await?;
    Ok(())
}

fn distinct_channels<T>()
where
    T: OperationDescriptor<
        Progress = WorkProgress,
        Update = WorkUpdate,
        UpdateEvidence = DeclaredOperationUpdates,
    >,
{
}

fn fallback_channel<T>()
where
    T: OperationDescriptor<
        Progress = StepProgress,
        Update = StepProgress,
        UpdateEvidence = DeclaredOperationUpdates,
    >,
{
}

#[test]
fn generated_descriptors_validate_each_channel() {
    distinct_channels::<Work>();
    fallback_channel::<Step>();
    let work = Work::UPDATE_SCHEMA_JSON.expect("declared update schema");
    validate_input_schema(work, &json!({"text": "partial"}))
        .expect("a preview validates against the update schema");
    assert!(
        validate_input_schema(work, &json!({"stage": "transcribing"})).is_err(),
        "a progress payload is rejected by the update schema"
    );
    let step = Step::UPDATE_SCHEMA_JSON.expect("fallback update schema");
    validate_input_schema(step, &json!({"stage": "transcribing"}))
        .expect("the fallback reuses the progress schema");
    assert!(
        validate_input_schema(step, &json!({"text": "partial"})).is_err(),
        "the fallback rejects the other schema"
    );
}
"#,
        )
        .unwrap();
        assert!(Command::new("cargo")
            .arg("test")
            .arg("--quiet")
            .env("CARGO_TARGET_DIR", &target)
            .current_dir(output.path())
            .status()
            .unwrap()
            .success());
    }

    /// Rustdoc is what editors and docs.rs show, so the authored docs must
    /// reach the HTML it renders for the generated items, literally and
    /// without rustdoc warnings.
    #[test]
    fn rustdoc_renders_authored_text_literally() {
        let graph = graph(
            "model Value {} api main@v1 { title \"Main\"; description \"Read a value.\";\n\
             /// Return <value> & its name.\nrpc Get { input Value; output Value; }\n\
             capabilities { public { allows { rpc Get; } } } }",
        );
        let output = tempfile::tempdir().unwrap();
        generate_rust_package(&graph, output.path(), "docs-fixture-sdk", &[]).unwrap();
        let runtime = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../trellis")
            .canonicalize()
            .unwrap();
        let cargo = fs::read_to_string(output.path().join("Cargo.toml"))
            .unwrap()
            .replace(
                &format!("trellis-rs = \"{}\"", env!("CARGO_PKG_VERSION")),
                &format!("trellis-rs = {{ path = {runtime:?} }}"),
            );
        fs::write(
            output.path().join("Cargo.toml"),
            format!(
                "{cargo}\n[workspace]\n[patch.crates-io]\ntrellis-protocol = {{ path = \
                {:?} }}\n",
                runtime.join("../protocol"),
            ),
        )
        .unwrap();
        let target = runtime.join("../../target/codegen-consumers/rustdoc");
        let result = Command::new("cargo")
            .args(["doc", "--quiet", "--no-deps"])
            .env("CARGO_TARGET_DIR", &target)
            .env("RUSTDOCFLAGS", "-D warnings")
            .current_dir(output.path())
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let page = target.join("doc/docs_fixture_sdk/apis/fixture_main_v1/struct.Client.html");
        let html = fs::read_to_string(page).unwrap();
        assert!(html.contains("Return &lt;value&gt; &amp; its name."));
    }

    #[test]
    fn chunk5_tree_shaking_disambiguation_device_health_and_app_config() {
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
                &trellis_idl::project::PackageManifest {
                    package: trellis_idl::project::PackageMetadata {
                        name: name.into(),
                        workspace: workspace.map(str::to_owned),
                        version: "1.0.0".parse().unwrap(),
                    },
                    sources: BTreeMap::from([("main".into(), "main.trellis".into())]),
                    dependencies,
                    generate: trellis_idl::project::GenerateConfig::default(),
                },
                vec![trellis_idl::SourceUnit {
                    alias: "main".into(),
                    path: "main.trellis".into(),
                    source: source.into(),
                }],
                graphs,
            )
            .unwrap()
        };
        let builtin = compile(
            None,
            "trellis",
            BTreeMap::new(),
            BTreeMap::new(),
            r#"
            model Empty {}
            api auth@v1 {
              title "Auth";
              description "Minimal auth fixture.";
              rpc Config.App.Get { input Empty; output Empty; }
              capabilities {
                capability config.readApp {
                  title "Read app config";
                  description "Read app config.";
                  grants "Read app config.";
                  allows { rpc Config.App.Get; }
                }
              }
            }
            "#,
        );

        // 1. Device resource named `health` is rejected.
        let health_graph = compile(
            None,
            "fixture",
            BTreeMap::new(),
            BTreeMap::new(),
            r#"
            model StateValue { value: string; }
            device Sensor {
              state health {
                title "Health";
                description "Collides with Device::health().";
                schema StateValue;
                version 1;
              }
            }
            "#,
        );
        let out = tempfile::tempdir().unwrap();
        let err = generate_rust_package(&health_graph, out.path(), "health_sdk", &[])
            .expect_err("Device resource named health must be rejected");
        assert!(matches!(
            err,
            CodegenRustError::IdentifierCollision { identifier, .. } if identifier == "health"
        ));

        // 2. Tree-shaking + cross-workspace type disambiguation + app config/availability.
        let dep_pkg = |workspace: &str, extra_apis: bool| {
            let mut src = String::from(
                "model Order { id: string; }\n\
                 api orders@v1 {\n\
                   title \"Orders\";\n\
                   description \"Orders.\";\n\
                   rpc Get { input Order; output Order; }\n\
                   capabilities { public { allows { rpc Get; } } }\n\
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
                BTreeMap::from([("trellis".into(), dependency("trellis", "../runtime"))]),
                BTreeMap::from([("trellis".into(), builtin.clone())]),
                &src,
            )
        };
        let graph = compile(
            Some("ghcr.io/fixture"),
            "main",
            BTreeMap::from([
                ("trellis".into(), dependency("trellis", "../runtime")),
                ("alpha".into(), dependency("orders", "../alpha")),
                ("beta".into(), dependency("orders", "../beta")),
            ]),
            BTreeMap::from([
                ("trellis".into(), builtin.clone()),
                ("alpha".into(), dep_pkg("ghcr.io/alpha", true)),
                ("beta".into(), dep_pkg("ghcr.io/beta", false)),
            ]),
            r#"
            import { orders } from alpha;
            import { orders as betaOrders } from beta;
            agent Cli {
              use orders {
                required capability public;
              }
              use betaOrders {
                capability public;
              }
              config tags {
                title "Tags";
                description "Default tags.";
                type list<string>;
                default ["a", "b"];
              }
            }
            "#,
        );
        let out = tempfile::tempdir().unwrap();
        generate_rust_package(&graph, out.path(), "chunk5_sdk", &[]).unwrap();
        assert!(!out
            .path()
            .join("src/apis/ghcr_io_alpha_orders_unused0_v1")
            .exists());
        let types_rs = fs::read_to_string(out.path().join("src/types.rs")).unwrap();
        assert!(
            types_rs.contains(" as "),
            "expected disambiguated type re-exports: {types_rs}"
        );
        let app_dir = fs::read_dir(out.path().join("src/apps"))
            .unwrap()
            .filter_map(Result::ok)
            .find(|entry| entry.path().is_dir())
            .expect("generated app module directory")
            .path();
        let cli_rs = fs::read_to_string(app_dir.join("mod.rs")).unwrap();
        assert!(cli_rs.contains("pub struct Availability"));
        assert!(cli_rs.contains("pub fn watch_availability"));
        assert!(cli_rs.contains("pub async fn connect"));
        assert!(cli_rs.contains("pub fn config("));
    }
}
