//! Native package graph acceptance tests.

use semver::Version;
use std::{collections::BTreeMap, path::PathBuf};
use trellis_idl::project::{
    load_sources, read_manifest, Dependency, GenerateConfig, LockedDependency, LockedPackage,
    LockedSource, PackageLock, PackageManifest, PackageMetadata,
};
use trellis_idl::{
    canonical_package, compare_implementation, compare_resource, compare_resource_evolution,
    compare_selected, compile_evidence, compile_project, described_json_schema, json_schema,
    CanonicalMode, PackageEvidence, PackageSourceEvidence, RetainedResourceActual,
    SelectedCompatibilityCache, SourceUnit, TypeDefinition,
};

fn manifest(sources: &[(&str, &str)]) -> PackageManifest {
    PackageManifest {
        package: PackageMetadata {
            name: "orders".into(),
            workspace: Some("ghcr.io/acme".into()),
            version: Version::new(1, 2, 3),
        },
        sources: sources
            .iter()
            .map(|(alias, path)| ((*alias).into(), (*path).into()))
            .collect(),
        dependencies: BTreeMap::new(),
        generate: GenerateConfig::default(),
    }
}

fn source(alias: &str, path: &str, source: &str) -> SourceUnit {
    SourceUnit {
        alias: alias.into(),
        path: PathBuf::from(path),
        source: source.into(),
    }
}

#[test]
fn participant_selections_distinguish_imported_roles_from_groups() {
    let mut provider = manifest(&[("api", "api.trellis")]);
    provider.package.name = "common".into();
    provider.package.workspace = None;
    let mut consumer = manifest(&[("app", "app.trellis")]);
    consumer.dependencies.insert(
        "common".into(),
        Dependency {
            package: "common".into(),
            version: None,
            path: Some("common".into()),
            workspace: None,
        },
    );
    for (declaration, valid, invalid) in [
        (
            r#"capabilities {
          capability data.read { title "Read"; description "Read data."; grants "Read."; allows { rpc Get; } }
          group viewer { title "Viewer"; description "View data."; grants "View."; capability data.read; }
        }"#,
            "required group",
            "required role",
        ),
        (
            r#"roles { role viewer { title "Viewer"; description "View data."; allows { rpc Get; } } }"#,
            "role",
            "group",
        ),
    ] {
        let api = format!(
            r#"model Value {{ text: string; }}
          api data@v1 {{ title "Data"; description "Data.";
            rpc Get {{ input Value; output Value; }} {declaration} }}"#
        );
        let dependency = compile_project(
            &provider,
            vec![source("api", "api.trellis", &api)],
            BTreeMap::new(),
        )
        .unwrap();
        let compile = |selection: &str| {
            let app = format!(
                "import {{ data }} from common; service Reader {{ use data {{ {selection} viewer; }} }}"
            );
            compile_project(
                &consumer,
                vec![source("app", "app.trellis", &app)],
                BTreeMap::from([("common".into(), dependency.clone())]),
            )
        };
        compile(valid).unwrap();
        let error = compile(invalid).unwrap_err();
        assert!(error.to_string().contains("viewer"), "{error}");
    }
}

#[test]
fn rejects_api_names_that_produce_invalid_api_ids() {
    let error = compile_project(
        &manifest(&[("api", "api.trellis")]),
        vec![source(
            "api",
            "api.trellis",
            r#"api Orders@v1 { title "Orders"; description "Orders."; capabilities { public {} } }"#,
        )],
        BTreeMap::new(),
    )
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("invalid api id: must use lowercase alphanumeric lineage tokens"));
}

const TYPES: &str = r#"
model OrderId { value: ulid; }
model Empty {}
type OrderNote = string(min_length=1, max_length=200);
model Order { id: OrderId; note?: OrderNote; parent?: Order; }
model EventEnvelope { order: OrderId; }
type OrderList = list<Order>(min_items=0, max_items=100);
model OrderPage { items: OrderList; }
model GetInput { id: OrderId; page?: CursorQuery; }
type PagedOrders = CursorPage<Order>;
"#;

const API: &str = r#"
import { OrderId, Empty, EventEnvelope, GetInput, PagedOrders } from types;
api orders@v1 {
  title "Orders";
  description "Order access.";
  version "1.2.3";
  error Missing(OrderId);
  rpc Get {
    input GetInput;
    output PagedOrders;
    errors [Missing];
    pagination cursor;
  }
  event Changed {
    payload EventEnvelope;
    params [order.value];
  }
  capabilities {
    public {
      allows { publish event Changed; subscribe event Changed; }
    }
    capability items.read {
      title "Read orders";
      description "Reads orders.";
      grants "Order data is shared.";
      allows { rpc Get; }
    }
  }
}
service backend {
  implements orders;
}
"#;

const RESOURCES: &str = r#"
import { OrderId, Empty } from types;
import { orders } from api;
service Worker {
  implements orders;
  job reconcile {
    title "Reconcile";
    description "Reconciles one order.";
    payload OrderId;
    result Empty;
  }
  consumer changes {
    title "Changes";
    description "Processes order changes.";
    events [orders.Changed];
    concurrency 2;
    replay all;
  }
}
device Sensor {
  kv optional cache {
    title "Cache";
    description "Local cache.";
    schema OrderId;
    history 2;
    ttl 5m;
    desired_max_value 1MiB;
  }
  app optional Operator {
    state preferences {
      title "Preferences";
      description "User preferences.";
      schema Empty;
    }
  }
}
"#;

#[test]
fn resolves_explicit_imports_into_typed_package_graph() {
    let graph = compile_project(
        &manifest(&[("types", "types.trellis"), ("api", "api.trellis")]),
        vec![
            source("api", "api.trellis", API),
            source("types", "types.trellis", TYPES),
        ],
        BTreeMap::new(),
    )
    .unwrap();

    let package = graph.root_package();
    assert_eq!(package.apis().len(), 1);
    assert_eq!(package.participants().len(), 1);
    let api = package.apis().values().next().unwrap();
    assert_eq!(api.identity().as_str(), "ghcr.io/acme/orders.orders@v1");
    let action = api.actions().values().next().unwrap();
    let trellis_idl::ActionDefinition::Rpc { input, .. } = action else {
        panic!("expected RPC")
    };
    assert_eq!(input.package.as_str(), "ghcr.io/acme/orders");
    assert_eq!(input.id.as_str(), "GetInput");
}

#[test]
fn canonical_source_is_stable_and_evidence_recompiles() {
    let package_manifest = manifest(&[("types", "types.trellis"), ("api", "api.trellis")]);
    let graph = compile_project(
        &package_manifest,
        vec![
            source("types", "types.trellis", TYPES),
            source("api", "api.trellis", API),
        ],
        BTreeMap::new(),
    )
    .unwrap();
    let canonical = canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap();
    let evidence = PackageEvidence {
        root_package: "ghcr.io/acme/orders".into(),
        root_digest: graph.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: "ghcr.io/acme/orders".into(),
            version: Version::new(1, 2, 3),
            digest: graph.root_digest().into(),
            source: canonical.clone(),
        }],
    };
    let verified = compile_evidence(evidence.clone()).unwrap();
    let reused = compile_evidence(evidence.clone()).unwrap();
    assert_eq!(
        canonical_package(&reused, reused.root(), CanonicalMode::Presentation).unwrap(),
        canonical
    );
    // A warm semantic digest must not bypass canonical-source or integrity checks.
    let mut noncanonical = evidence.clone();
    noncanonical.packages[0].source.insert(0, '\n');
    assert!(compile_evidence(noncanonical).is_err());
    let mut tampered = evidence.clone();
    tampered.packages[0].source = canonical.replace("200", "201");
    assert_ne!(tampered.packages[0].source, canonical);
    assert!(compile_evidence(tampered).is_err());

    // Presentation-only changes share a semantic digest, not a compiled graph.
    let updated = compile_project(
        &package_manifest,
        vec![
            source("types", "types.trellis", TYPES),
            source(
                "api",
                "api.trellis",
                &API.replace("Order access.", "Updated order access."),
            ),
        ],
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(updated.root_digest(), graph.root_digest());
    let updated_canonical =
        canonical_package(&updated, updated.root(), CanonicalMode::Presentation).unwrap();
    let mut updated_evidence = evidence;
    updated_evidence.packages[0].source = updated_canonical.clone();
    let updated_verified = compile_evidence(updated_evidence).unwrap();
    assert_eq!(
        canonical_package(
            &updated_verified,
            updated_verified.root(),
            CanonicalMode::Presentation
        )
        .unwrap(),
        updated_canonical
    );

    assert_eq!(verified.root_digest(), graph.root_digest());
    assert_eq!(
        canonical_package(&verified, verified.root(), CanonicalMode::Presentation).unwrap(),
        canonical
    );
    let semantic = canonical_package(&graph, graph.root(), CanonicalMode::Semantic).unwrap();
    let semantic_round_trip = compile_project(
        &manifest(&[("canonical", "canonical.trellis")]),
        vec![source("canonical", "canonical.trellis", &semantic)],
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(semantic_round_trip.root_digest(), graph.root_digest());

    let moved = compile_project(
        &manifest(&[
            ("schema", "schema.trellis"),
            ("contract", "contract.trellis"),
        ]),
        vec![
            source("schema", "schema.trellis", TYPES),
            source(
                "contract",
                "contract.trellis",
                &API.replace("from types", "from schema"),
            ),
        ],
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(moved.root_digest(), graph.root_digest());
}

#[test]
fn participant_digest_ignores_unrelated_package_declarations() {
    let original = compile_project(
        &manifest(&[("participants", "participants.trellis")]),
        vec![source(
            "participants",
            "participants.trellis",
            "service Caller {}\n",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let changed = compile_project(
        &manifest(&[("participants", "participants.trellis")]),
        vec![source(
            "participants",
            "participants.trellis",
            "service Caller {}\napp Unrelated {}\n",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let participant = original
        .root_package()
        .participants()
        .keys()
        .find(|id| id.as_str() == "ghcr.io/acme/orders.Caller")
        .unwrap();
    assert_eq!(
        trellis_idl::participant_digest(&original, participant).unwrap(),
        trellis_idl::participant_digest(&changed, participant).unwrap()
    );
    let participant_changed = compile_project(
        &manifest(&[("participants", "participants.trellis")]),
        vec![source(
            "participants",
            "participants.trellis",
            "device Caller {}\n",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    assert_ne!(
        trellis_idl::participant_digest(&original, participant).unwrap(),
        trellis_idl::participant_digest(&participant_changed, participant).unwrap()
    );
}

#[test]
fn projects_open_models_and_exact_wire_scalars() {
    let graph = compile_project(
        &manifest(&[("types", "types.trellis")]),
        vec![source(
            "types",
            "types.trellis",
            r#"
model OrderId { value: bare_ulid; placedBy: ulid; }
type OrderNote = string(min_length=1, max_length=200);
model Order { id: OrderId; note?: OrderNote; }
"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let order = graph
        .root_package()
        .types()
        .keys()
        .find(|id| id.as_str() == "Order")
        .unwrap();
    let schema = json_schema(
        &graph,
        &trellis_idl::TypeRef {
            package: graph.root().clone(),
            id: order.clone(),
        },
    )
    .unwrap();

    assert_eq!(
        schema["$defs"]["ghcr.io/acme/orders.Order"]["additionalProperties"],
        true
    );
    // A service's own record ID is a bare ULID; an ID Trellis makes, such as
    // the user who placed the order, carries its kind's prefix.
    let order_id = &schema["$defs"]["ghcr.io/acme/orders.OrderId"]["properties"];
    assert_eq!(
        order_id["value"]["pattern"],
        "^[0-7][0-9A-HJKMNP-TV-Z]{25}$"
    );
    assert_eq!(
        order_id["placedBy"]["pattern"],
        "^[A-Z]{1,2}[0-7][0-9A-HJKMNP-TV-Z]{25}$"
    );
}

#[test]
fn reports_source_span_for_unimported_names() {
    let error = compile_project(
        &manifest(&[("api", "api.trellis"), ("types", "types.trellis")]),
        vec![
            source("types", "types.trellis", "model Hidden {}"),
            source("api", "api.trellis", "type Alias = Hidden;"),
        ],
        BTreeMap::new(),
    )
    .unwrap_err();
    assert!(format!("{error:?}").contains("not declared in this file"));
    assert!(error
        .labels()
        .is_some_and(|mut labels| labels.next().is_some()));
}

#[test]
fn local_imports_require_a_type_or_api_in_the_named_source() {
    let package_manifest = manifest(&[
        ("types", "types.trellis"),
        ("other", "other.trellis"),
        ("consumer", "consumer.trellis"),
    ]);
    for import in [
        "import { Hidden } from other;",
        "import { Caller } from types;",
    ] {
        let error = compile_project(
            &package_manifest,
            vec![
                source("types", "types.trellis", "model Hidden {} app Caller {}"),
                source("other", "other.trellis", "model Other {}"),
                source("consumer", "consumer.trellis", import),
            ],
            BTreeMap::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("refers to missing type or API"));
        assert!(error
            .labels()
            .is_some_and(|mut labels| labels.next().is_some()));
    }
}

#[test]
fn shared_schema_changes_update_only_affected_participant_needs() {
    let package_manifest = manifest(&[
        ("types", "types.trellis"),
        ("api", "api.trellis"),
        ("app", "app.trellis"),
    ]);
    let api = API
        .replace(
            "  event Changed {",
            "  rpc Again { input GetInput; output PagedOrders; errors [Missing]; \
            pagination cursor; }\n  event Changed {",
        )
        .replace(
            "    capability items.read {",
            "    capability items.again { title \"Read again\"; description \"Read \
            another page.\"; grants \"Order data is shared.\"; \
            allows { rpc Again; } }\n    capability items.read {",
        );
    let compile = |types: &str| {
        compile_project(
            &package_manifest,
            vec![
                source("types", "types.trellis", types),
                source("api", "api.trellis", &api),
                source(
                    "app",
                    "app.trellis",
                    r#"
import { orders } from api;
service First { use orders { required capability items.read; required capability items.again; } }
service Second { use orders { required capability items.read; } }
service Observer { use orders { required capability public; } }
"#,
                ),
            ],
            BTreeMap::new(),
        )
        .unwrap()
    };
    let original = compile(TYPES);
    let changed = compile(&TYPES.replace("max_length=200", "max_length=201"));
    let verified = compile_evidence(PackageEvidence {
        root_package: package_manifest.identity(),
        root_digest: changed.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: package_manifest.identity(),
            version: package_manifest.package.version.clone(),
            digest: changed.root_digest().into(),
            source: canonical_package(&changed, changed.root(), CanonicalMode::Presentation)
                .unwrap(),
        }],
    })
    .unwrap();
    for participant in original.root_package().participants().values() {
        let id = participant.identity();
        let before = original.participant_needs(id).unwrap().digest();
        let after = changed.participant_needs(id).unwrap().digest();
        if participant.name() == "Observer" {
            assert_eq!(before, after);
        } else {
            assert_ne!(before, after, "{}", participant.name());
        }
        assert_eq!(after, verified.participant_needs(id).unwrap().digest());
    }
}

#[test]
fn semantic_digest_excludes_titles_but_includes_capability_consent_text() {
    let compile = |api: &str| {
        compile_project(
            &manifest(&[("types", "types.trellis"), ("api", "api.trellis")]),
            vec![
                source("types", "types.trellis", TYPES),
                source("api", "api.trellis", api),
            ],
            BTreeMap::new(),
        )
        .unwrap()
    };
    let original = compile(API);
    let titles = compile(
        &API.replace("title \"Orders\"", "title \"Order catalog\"")
            .replace("title \"Read orders\"", "title \"Browse\""),
    );
    let consent = compile(&API.replace("Reads orders.", "Reads current orders."));

    assert_eq!(original.root_digest(), titles.root_digest());
    assert_ne!(original.root_digest(), consent.root_digest());
}

#[test]
fn marks_only_direct_recursive_model_edges() {
    let graph = compile_project(
        &manifest(&[("types", "types.trellis")]),
        vec![source(
            "types",
            "types.trellis",
            "model Node { next?: Node; children: list<Node>; } model Left { right: \
            Right; } model Right { left: Left; }",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let TypeDefinition::Model(fields) = graph
        .root_package()
        .types()
        .iter()
        .find(|(id, _)| id.as_str() == "Node")
        .unwrap()
        .1
    else {
        panic!("expected model")
    };

    assert!(fields["next"].recursive);
    assert!(!fields["children"].recursive);
    for name in ["Left", "Right"] {
        let TypeDefinition::Model(fields) = graph
            .root_package()
            .types()
            .iter()
            .find(|(id, _)| id.as_str() == name)
            .unwrap()
            .1
        else {
            panic!("expected model")
        };
        assert!(fields.values().all(|field| field.recursive));
    }
}

#[test]
fn resource_and_companion_evidence_recompiles_without_changing_meaning() {
    let trellis_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../builtin-contracts");
    let trellis_manifest = read_manifest(&trellis_root.join("trellis.toml")).unwrap();
    let trellis = compile_project(
        &trellis_manifest,
        load_sources(&trellis_root, &trellis_manifest).unwrap(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut manifest = manifest(&[
        ("types", "types.trellis"),
        ("api", "api.trellis"),
        ("resources", "resources.trellis"),
    ]);
    manifest.dependencies.insert(
        "platform".into(),
        Dependency {
            package: "trellis".into(),
            version: None,
            path: Some("../runtime".into()),
            workspace: None,
        },
    );
    let graph = compile_project(
        &manifest,
        vec![
            source("types", "types.trellis", TYPES),
            source("api", "api.trellis", API),
            source("resources", "resources.trellis", RESOURCES),
        ],
        BTreeMap::from([("platform".into(), trellis.clone())]),
    )
    .unwrap();

    // Keep the same payload and grants but change retention. A replayable
    // consumer must reject this source even with trellis.events installed.
    let ephemeral = API
        .replace("event Changed", "broadcast Changed")
        .replace("params [order.value];", "");
    compile_project(
        &manifest,
        vec![
            source("types", "types.trellis", TYPES),
            source("api", "api.trellis", &ephemeral),
            source("resources", "resources.trellis", RESOURCES),
        ],
        BTreeMap::from([("platform".into(), trellis.clone())]),
    )
    .unwrap_err();

    let presentation =
        canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap();
    let round_trip = compile_project(
        &PackageManifest {
            sources: BTreeMap::from([("canonical".into(), "canonical.trellis".into())]),
            dependencies: BTreeMap::from([(
                "d0".into(),
                manifest.dependencies["platform"].clone(),
            )]),
            ..manifest
        },
        vec![source("canonical", "canonical.trellis", &presentation)],
        BTreeMap::from([("d0".into(), trellis)]),
    )
    .unwrap();
    assert_eq!(round_trip.root_digest(), graph.root_digest());
}

#[test]
fn a_platform_notice_cannot_back_an_application_consumer() {
    let mut package = manifest(&[("api", "api.trellis")]);
    package.package.name = "trellis".into();
    package.package.workspace = None;
    let error = compile_project(
        &package,
        vec![source(
            "api",
            "api.trellis",
            r#"
model Value {}
api health@v1 {
  title "Health"; description "Health";
  event StatusChanged { payload Value; }
  capabilities { public { allows { subscribe event StatusChanged; } } }
}
service Worker {
  consumer changes {
    title "Changes"; description "Processes changes";
    events [health.StatusChanged]; concurrency 1; replay new;
  }
}"#,
        )],
        BTreeMap::new(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("platform notification"),
        "{error}"
    );
}

#[test]
fn consumer_requires_explicit_trellis_events_dependency() {
    let error = compile_project(
        &manifest(&[("api", "api.trellis")]),
        vec![source(
            "api",
            "api.trellis",
            r#"model Value {}
api orders@v1 {
  title "Orders"; description "Orders";
  event Changed { payload Value; }
  capabilities { public { allows { publish event Changed; subscribe event Changed; } } }
}
service Worker {
  consumer changes {
    title "Changes"; description "Processes changes";
    events [orders.Changed]; concurrency 1; replay new;
  }
}"#,
        )],
        BTreeMap::new(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("trellis.events@v1"), "{error}");
}

#[test]
fn preserves_integer_bounds_without_floating_point_rounding() {
    let graph = compile_project(
        &manifest(&[("types", "types.trellis")]),
        vec![source(
            "types",
            "types.trellis",
            "type Big = uint64(min=9007199254740993, max=18446744073709551615);",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let canonical = canonical_package(&graph, graph.root(), CanonicalMode::Semantic).unwrap();
    assert!(canonical.contains("min=9007199254740993, max=18446744073709551615"));

    assert!(compile_project(
        &manifest(&[("types", "types.trellis")]),
        vec![source(
            "types",
            "types.trellis",
            "type TooBig = uint64(max=18446744073709551616);",
        )],
        BTreeMap::new(),
    )
    .is_err());
}

#[test]
fn lock_format_one_rejects_cycles_inexact_edges_and_mirrors() {
    let digest = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let distribution = format!("sha256:{}", "0".repeat(64));
    let mut lock = PackageLock {
        format: trellis_idl::project::LOCK_FORMAT,
        root: "localhost/a".into(),
        packages: vec![
            LockedPackage {
                id: "ghcr.io/acme/b".into(),
                version: Version::new(1, 0, 0),
                digest: digest.into(),
                distribution_digest: distribution.clone(),
                dependencies: vec![],
                source: LockedSource::Registry {
                    workspace: "ghcr.io/acme".into(),
                    oci_digest: distribution.clone(),
                },
            },
            LockedPackage {
                id: "localhost/a".into(),
                version: Version::new(1, 0, 0),
                digest: digest.into(),
                distribution_digest: distribution.clone(),
                dependencies: vec![LockedDependency {
                    id: "ghcr.io/acme/b".into(),
                    version: Version::new(1, 0, 0),
                    digest: digest.into(),
                }],
                source: LockedSource::Path { path: ".".into() },
            },
        ],
    };
    assert!(lock.validate().is_ok());

    // A registry package is pulled from its own workspace, never a copy.
    let mut mirrored = lock.clone();
    mirrored.packages[0].source = LockedSource::Registry {
        workspace: "registry.internal/mirror".into(),
        oci_digest: distribution.clone(),
    };
    assert!(mirrored
        .validate()
        .unwrap_err()
        .to_string()
        .contains("invalid acquisition source"));

    lock.packages[0].dependencies.push(LockedDependency {
        id: "localhost/a".into(),
        version: Version::new(1, 0, 0),
        digest: digest.into(),
    });
    assert!(lock.validate().is_err());

    lock.packages[0].dependencies.clear();
    lock.packages.push(LockedPackage {
        id: "localhost/c".into(),
        version: Version::new(1, 0, 0),
        digest: digest.into(),
        distribution_digest: distribution,
        dependencies: vec![],
        source: LockedSource::Path { path: "c".into() },
    });
    assert!(lock.validate().is_err());
}

#[test]
fn selected_compatibility_is_directional_and_recursive() {
    const APP: &str = r#"
    import { orders } from api;
    app Shopper { use orders { required capability items.read; } }
"#;
    let package_manifest = manifest(&[
        ("types", "types.trellis"),
        ("api", "api.trellis"),
        ("app", "app.trellis"),
    ]);
    let compile = |types: &str| {
        compile_project(
            &package_manifest,
            vec![
                source("types", "types.trellis", types),
                source("api", "api.trellis", API),
                source("app", "app.trellis", APP),
            ],
            BTreeMap::new(),
        )
        .unwrap()
    };
    let consumer = compile(TYPES);
    let provider = compile(&TYPES.replace(
        "model GetInput { id: OrderId; page?: CursorQuery; }",
        "model GetInput { id: OrderId; page?: CursorQuery; tenant: string; }",
    ));
    let selection = consumer
        .root_package()
        .app_requests()
        .values()
        .find(|participant| participant.name() == "Shopper")
        .unwrap()
        .uses()
        .values()
        .next()
        .unwrap();

    let report = compare_selected(&consumer, selection, &provider);
    assert!(!report.compatible);
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.path.contains(".input.field.tenant")));
    let missing_action_provider = compile_project(
        &manifest(&[("types", "types.trellis"), ("api", "api.trellis")]),
        vec![
            source("types", "types.trellis", TYPES),
            source("api", "api.trellis", &API.replace("rpc Get", "rpc Other")),
        ],
        BTreeMap::new(),
    )
    .unwrap();
    let report = compare_selected(&consumer, selection, &missing_action_provider);
    assert!(!report.compatible);
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.message == "selected provider action is unavailable"));
    let mut cache = SelectedCompatibilityCache::default();
    assert!(
        !cache
            .compare(&consumer, selection, &provider)
            .unwrap()
            .compatible
    );
    assert!(
        !cache
            .compare(&consumer, selection, &provider)
            .unwrap()
            .compatible
    );
    assert_eq!(cache.len(), 1);
    let event_selection = trellis_idl::InteractionSelection {
        api: selection.api.clone(),
        actions: std::collections::BTreeSet::from([trellis_idl::ActionSelection {
            action: trellis_idl::ActionId {
                kind: trellis_idl::ActionKind::Event,
                name: "Changed".into(),
            },
            direction: trellis_idl::InteractionDirection::Subscribe,
        }]),
        optional_capabilities: std::collections::BTreeSet::new(),
        required_capabilities: std::collections::BTreeSet::new(),
    };
    assert!(
        cache
            .compare(&consumer, &event_selection, &provider)
            .unwrap()
            .compatible
    );
    assert_eq!(cache.len(), 2);
    assert!(
        cache
            .compare(&consumer, selection, &consumer)
            .unwrap()
            .compatible
    );
    assert_eq!(cache.len(), 3);

    let api = consumer.root_package().apis().keys().next().unwrap();
    let report = compare_implementation(consumer.api(api).unwrap(), provider.api(api).unwrap());
    assert!(!report.compatible);
}

#[test]
fn inline_constraints_project_round_trip_and_match_aliases() {
    let manifest = manifest(&[("main", "main.trellis")]);
    let inline = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model Item {
                name: string(min_length=1, max_length=120);
                tags: list<string(min_length=1)>(max_items=10);
                port?: int32(min=1, max=65535) | null;
                scores: map<string, int32(min=0, max=100)>;
            }
            api catalog@v1 {
                title "Catalog";
                description "Catalog.";
                rpc Get { input Item; output Item; }
                capabilities {
                    capability items.read {
                        title "Read items";
                        description "Read items.";
                        grants "Read items.";
                        allows { rpc Get; }
                    }
                }
            }
            "#,
        )],
        BTreeMap::new(),
    )
    .expect("inline constraints compile");
    let item_id = inline
        .root_package()
        .types()
        .keys()
        .find(|id| id.as_str() == "Item")
        .unwrap()
        .clone();
    let schema = json_schema(
        &inline,
        &trellis_idl::TypeRef {
            package: inline.root().clone(),
            id: item_id,
        },
    )
    .expect("project schema");
    let props = &schema["$defs"][format!("{}.Item", inline.root())]["properties"];
    assert_eq!(props["name"]["minLength"], 1);
    assert_eq!(props["name"]["maxLength"], 120);
    assert_eq!(props["tags"]["maxItems"], 10);
    assert_eq!(props["tags"]["items"]["minLength"], 1);
    assert_eq!(props["scores"]["additionalProperties"]["minimum"], 0);
    assert_eq!(props["scores"]["additionalProperties"]["maximum"], 100);

    let evidence = trellis_idl::package_evidence(&inline).expect("evidence");
    let recompiled = compile_evidence(evidence).expect("evidence round-trip");
    assert_eq!(inline.root_digest(), recompiled.root_digest());

    let aliased = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            type Name = string(min_length=1, max_length=120);
            type Tag = string(min_length=1);
            type Tags = list<Tag>(max_items=10);
            type Port = int32(min=1, max=65535) | null;
            type Score = int32(min=0, max=100);
            model Item {
                name: Name;
                tags: Tags;
                port?: Port;
                scores: map<Score>;
            }
            api catalog@v1 {
                title "Catalog";
                description "Catalog.";
                rpc Get { input Item; output Item; }
                capabilities {
                    capability items.read {
                        title "Read items";
                        description "Read items.";
                        grants "Read items.";
                        allows { rpc Get; }
                    }
                }
            }
            "#,
        )],
        BTreeMap::new(),
    )
    .expect("aliased constraints compile");
    let api = inline.root_package().apis().keys().next().unwrap();
    assert!(compare_implementation(inline.api(api).unwrap(), aliased.api(api).unwrap()).compatible);
    assert!(compare_implementation(aliased.api(api).unwrap(), inline.api(api).unwrap()).compatible);
}

#[test]
fn retry_backoff_must_be_non_decreasing() {
    let manifest = manifest(&[("main", "main.trellis")]);
    let ok_equal = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model Work { id: string; }
            service Worker {
                job run {
                    title "Run";
                    description "Run work.";
                    payload Work;
                    retry {
                        attempts 3;
                        backoff [250ms, 250ms];
                    }
                }
            }
            "#,
        )],
        BTreeMap::new(),
    );
    assert!(ok_equal.is_ok());

    let decreasing = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model Work { id: string; }
            service Worker {
                job run {
                    title "Run";
                    description "Run work.";
                    payload Work;
                    retry {
                        attempts 3;
                        backoff [30s, 5s];
                    }
                }
            }
            "#,
        )],
        BTreeMap::new(),
    );
    assert!(decreasing.is_err());
}

#[test]
fn accepts_versions_sort_numerically_and_match_canonical_digest() {
    let manifest = manifest(&[("main", "main.trellis")]);
    let unordered = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model V1 { a: string; }
            model V2 { a: string; b: string; }
            model V10 { a: string; b: string; c: string; }
            model V11 { a: string; b: string; c: string; d: string; }
            service Store {
                kv cache {
                    title "Cache";
                    description "Cache.";
                    schema V11;
                    version 11;
                    accepts {
                        10: V10;
                        2: V2;
                        1: V1;
                    }
                }
            }
            "#,
        )],
        BTreeMap::new(),
    )
    .expect("compile unordered accepts");
    let canonical = canonical_package(&unordered, unordered.root(), CanonicalMode::Presentation)
        .expect("canonical");
    let pos1 = canonical.find("1: V1;").expect("v1");
    let pos2 = canonical.find("2: V2;").expect("v2");
    let pos10 = canonical.find("10: V10;").expect("v10");
    assert!(pos1 < pos2 && pos2 < pos10, "canonical:\n{canonical}");

    let evidence = trellis_idl::package_evidence(&unordered).expect("evidence");
    let round_trip = compile_evidence(evidence).expect("round-trip");
    let participant = unordered
        .root_package()
        .participants()
        .keys()
        .next()
        .unwrap();
    assert_eq!(
        unordered.participant_needs(participant).unwrap().digest(),
        round_trip.participant_needs(participant).unwrap().digest(),
    );
}

#[test]
fn map_string_syntax_matches_map_shorthand_and_rejects_non_string_keys() {
    let manifest = manifest(&[("main", "main.trellis")]);
    let explicit = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            "model M { labels: map<string, string>; }",
        )],
        BTreeMap::new(),
    )
    .expect("map<string, string>");
    let shorthand = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            "model M { labels: map<string>; }",
        )],
        BTreeMap::new(),
    )
    .expect("map<string>");
    assert_eq!(explicit.root_digest(), shorthand.root_digest());
    assert_eq!(
        canonical_package(&explicit, explicit.root(), CanonicalMode::Presentation).unwrap(),
        canonical_package(&shorthand, shorthand.root(), CanonicalMode::Presentation).unwrap(),
    );

    let invalid = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            "model M { labels: map<int32, string>; }",
        )],
        BTreeMap::new(),
    );
    assert!(invalid.is_err());
}

#[test]
fn config_supports_composite_json_literal_defaults_and_validates_wire_types() {
    let manifest = manifest(&[("main", "main.trellis")]);
    let compiled = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model Endpoint {
                url: string;
                timeoutSeconds: int32(min=1);
            }
            service Svc {
                config tags {
                    title "Tags";
                    description "Tags.";
                    type list<string>;
                    default ["prod", "eu"];
                }
                config labels {
                    title "Labels";
                    description "Labels.";
                    type map<string, string>;
                    default { b: "2", a: "1" };
                }
                config upstream {
                    title "Upstream";
                    description "Upstream.";
                    type Endpoint;
                    default { "timeoutSeconds": 30, "url": "https://example.test" };
                }
            }
            "#,
        )],
        BTreeMap::new(),
    )
    .expect("composite defaults compile");
    let evidence = trellis_idl::package_evidence(&compiled).expect("evidence");
    let round_trip = compile_evidence(evidence).expect("round-trip");
    assert_eq!(compiled.root_digest(), round_trip.root_digest());

    let unknown_field = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            model Endpoint { url: string; }
            service Svc {
                config upstream {
                    title "Upstream";
                    description "Upstream.";
                    type Endpoint;
                    default { url: "https://example.test", typo: true };
                }
            }
            "#,
        )],
        BTreeMap::new(),
    );
    assert!(unknown_field.is_err());

    let bad_int64 = compile_project(
        &manifest,
        vec![source(
            "main",
            "main.trellis",
            r#"
            service Svc {
                config limit {
                    title "Limit";
                    description "Limit.";
                    type uint64(min=10, max=20);
                    default "5";
                }
            }
            "#,
        )],
        BTreeMap::new(),
    );
    assert!(bad_int64.is_err());
}

#[test]
fn rejects_invalid_capability_participant_and_pagination_placement() {
    let compile = |text: &str| {
        compile_project(
            &manifest(&[("source", "source.trellis")]),
            vec![source("source", "source.trellis", text)],
            BTreeMap::new(),
        )
    };
    assert!(compile(
        r#"
model Empty {}
api public@v1 { title "Public"; description "Public."; capabilities {} }
app Invalid { implements public; }
"#
    )
    .is_err());
    assert!(compile(
        r#"
model Empty {}
api public@v1 { title "Public"; description "Public."; capabilities {} }
service Valid { use public; }
"#
    )
    .is_ok());
    assert!(compile("model NotARequest { page?: CursorQuery; }").is_err());
    assert!(compile("type NotAResponse = CursorPage<string>;").is_err());
}

#[test]
fn dependency_and_source_aliases_do_not_affect_digest() {
    let dependency_manifest = PackageManifest {
        package: PackageMetadata {
            name: "common".into(),
            workspace: None,
            version: Version::new(1, 0, 0),
        },
        sources: BTreeMap::from([("source".into(), "common.trellis".into())]),
        dependencies: BTreeMap::new(),
        generate: GenerateConfig::default(),
    };
    let dependency = compile_project(
        &dependency_manifest,
        vec![source(
            "source",
            "common.trellis",
            r#"
model Empty {}
model Shared { value: string; }
model Hidden { value: string; }
api common@v1 {
  title "Common";
  description "Common values.";
  rpc Get { input Empty; output Shared; }
    capabilities { public { allows { rpc Get; } } }
}
"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let root = |source_alias: &str, path: &str, dependency_alias: &str| PackageManifest {
        package: PackageMetadata {
            name: "orders".into(),
            workspace: Some("ghcr.io/acme".into()),
            version: Version::new(1, 2, 3),
        },
        sources: BTreeMap::from([(source_alias.into(), path.into())]),
        dependencies: BTreeMap::from([(
            dependency_alias.into(),
            Dependency {
                package: "common".into(),
                version: None,
                path: Some("common".into()),
                workspace: None,
            },
        )]),
        generate: GenerateConfig::default(),
    };
    let compile = |source_alias: &str, path: &str, dependency_alias: &str| {
        compile_project(
            &root(source_alias, path, dependency_alias),
            vec![source(
                source_alias,
                path,
                &format!(
                    "import {{ Shared }} from {dependency_alias};\ntype SharedValue = Shared;\n"
                ),
            )],
            BTreeMap::from([(dependency_alias.into(), dependency.clone())]),
        )
        .unwrap()
    };
    let graph = compile("root", "root.trellis", "common");
    assert_eq!(
        graph.root_digest(),
        compile("moved", "src/moved.trellis", "shared").root_digest()
    );
    let evidence = PackageEvidence {
        root_package: "ghcr.io/acme/orders".into(),
        root_digest: graph.root_digest().into(),
        packages: vec![
            PackageSourceEvidence {
                name: "ghcr.io/acme/orders".into(),
                version: Version::new(1, 2, 3),
                digest: graph.root_digest().into(),
                source: canonical_package(&graph, graph.root(), CanonicalMode::Presentation)
                    .unwrap(),
            },
            PackageSourceEvidence {
                name: "localhost/common".into(),
                version: Version::new(1, 0, 0),
                digest: dependency.root_digest().into(),
                source: canonical_package(
                    &dependency,
                    dependency.root(),
                    CanonicalMode::Presentation,
                )
                .unwrap(),
            },
        ],
    };
    assert_eq!(
        compile_evidence(evidence.clone()).unwrap().root_digest(),
        graph.root_digest()
    );
    let mut incomplete = evidence.clone();
    incomplete.packages.remove(0);
    assert!(compile_evidence(incomplete).is_err());
    let mut overcomplete = evidence;
    overcomplete.packages.push(PackageSourceEvidence {
        name: "unused".into(),
        version: Version::new(1, 0, 0),
        digest: "unused".into(),
        source: "unused".into(),
    });
    assert!(compile_evidence(overcomplete).is_err());

    let error = compile_project(
        &root("root", "root.trellis", "common"),
        vec![source(
            "root",
            "root.trellis",
            "import { Hidden } from common;\nmodel Local {}\n",
        )],
        BTreeMap::from([("common".into(), dependency)]),
    )
    .unwrap_err();
    let diagnostic = format!("{error:?}");
    assert!(diagnostic.contains("root.trellis"));
    assert!(diagnostic.contains("Hidden"));
}

#[test]
fn resource_compatibility_uses_schema_revisions_and_retains_history() {
    let manifest = manifest(&[("types", "types.trellis"), ("app", "app.trellis")]);
    let compile = |types: &str, body: &str| {
        compile_project(
            &manifest,
            vec![
                source("types", "types.trellis", types),
                source(
                    "app",
                    "app.trellis",
                    &format!(
                        "import {{ V1, V2 }} from types; device Client {{ state value {{ title \
                        \"Value\"; description \"Stored value.\"; {body} }} }}"
                    ),
                ),
            ],
            BTreeMap::new(),
        )
        .unwrap()
    };
    let previous = compile(
        "type V1 = string; type V2 = string;",
        "schema V1; version 1;",
    );
    let same_version = compile(
        "type V1 = string(min_length=1); type V2 = string;",
        "schema V1; version 1;",
    );
    let replacement = compile(
        "type V1 = string; type V2 = string(min_length=1);",
        "schema V2; version 2; accepts { 1: V1; }",
    );
    let participant = previous
        .root_package()
        .participants()
        .keys()
        .next()
        .unwrap();
    let resource = previous
        .root_package()
        .participants()
        .get(participant)
        .unwrap()
        .resources()
        .keys()
        .next()
        .unwrap();
    assert!(
        !compare_resource_evolution(
            previous.resource(participant, resource).unwrap(),
            same_version.resource(participant, resource).unwrap(),
        )
        .compatible
    );
    let report = compare_resource_evolution(
        previous.resource(participant, resource).unwrap(),
        replacement.resource(participant, resource).unwrap(),
    );
    assert!(report.compatible);
    assert!(report.migration_required);
}

#[test]
fn derives_operation_subjects_and_signal_codecs() {
    let graph = compile_project(
        &manifest(&[("source", "source.trellis")]),
        vec![source(
            "source",
            "source.trellis",
            r#"
model Empty {}
api work@v2 {
  title "Work";
  description "Work API.";
  operation Run { input Empty; output Empty; signals { stop Empty; } }
  capabilities {
    capability items.execute {
      title "Execute work";
      description "Runs work.";
      grants "Work is executed.";
      allows { operation Run; }
    }
  }
}
service Client { use work { required capability items.execute; } }
service Worker { implements work; }
"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let api = graph.root_package().apis().values().next().unwrap();
    // The start subject names the full API identity, workspace and major
    // included: `operations.v1.<token of ghcr.io/acme/orders.work@v2>.Run`.
    assert_eq!(
        api.subjects().operations["Run"],
        "operations.v1.Z2hjci5pby9hY21lL29yZGVycy53b3JrQHYy.Run"
    );
    let action = api.actions().keys().next().unwrap();
    let codecs = graph.action_codecs(api.identity(), action).unwrap();
    assert!(codecs.input.is_some());
    assert!(codecs.output.is_some());
    assert!(codecs.signals.contains_key("stop"));
}

#[test]
fn compares_resource_declarations_to_retained_commitments() {
    let graph = compile_project(
        &manifest(&[("source", "source.trellis")]),
        vec![source(
            "source",
            "source.trellis",
            r#"
model Value {}
device Sensor {
  kv optional cache {
    title "Cache";
    description "Cache.";
    schema Value;
    history 2;
    ttl 5m;
    desired_max_value 1MiB;
  }
}

"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let resource = graph
        .root_package()
        .participants()
        .values()
        .next()
        .unwrap()
        .resources()
        .values()
        .next()
        .unwrap();
    assert!(compare_resource(resource, &RetainedResourceActual::Unavailable).compatible);
    assert!(
        compare_resource(
            resource,
            &RetainedResourceActual::Kv {
                history: 2,
                ttl_ms: 300_000,
                max_value_bytes: Some(1_048_576),
            }
        )
        .compatible
    );
    assert!(
        !compare_resource(
            resource,
            &RetainedResourceActual::Kv {
                history: 1,
                ttl_ms: 60_000,
                max_value_bytes: Some(1024),
            }
        )
        .compatible
    );
}

#[test]
fn app_state_encoding_preserves_explicit_read_only_selection() {
    let state_manifest = PackageManifest {
        package: PackageMetadata {
            name: "trellis".into(),
            workspace: None,
            version: Version::new(1, 0, 0),
        },
        sources: BTreeMap::from([("state".into(), "state.trellis".into())]),
        dependencies: BTreeMap::new(),
        generate: GenerateConfig::default(),
    };
    let state_graph = compile_project(
        &state_manifest,
        vec![source(
            "state",
            "state.trellis",
            r#"
model Empty {}
api state@v1 {
  title "State"; description "State runtime.";
  rpc Get { input Empty; output Empty; }
  rpc Put { input Empty; output Empty; }
  rpc Delete { input Empty; output Empty; }
  capabilities {
    capability values.read {
      title "Read"; description "Read a State value.";
      grants "The caller sees saved values.";
      allows { rpc Get; }
    }
    capability values.write {
      title "Write"; description "Overwrite a State value.";
      grants "The caller replaces saved values.";
      allows { rpc Put; }
    }
    capability values.delete {
      title "Delete"; description "Delete a State value.";
      grants "The caller removes saved values.";
      allows { rpc Delete; }
    }
  }
}
"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let mut app_manifest = manifest(&[("source", "source.trellis")]);
    app_manifest.dependencies.insert(
        "trellis".into(),
        Dependency {
            package: "trellis".into(),
            version: None,
            path: Some("../trellis".into()),
            workspace: None,
        },
    );
    let graph = compile_project(
        &app_manifest,
        vec![source(
            "source",
            "source.trellis",
            "import { state } from trellis;\nmodel Saved { value: string; }\napp \
            Client { use state { required capability values.read; } state saved { title \
            \"Saved\"; description \"Saved value.\"; schema Saved; } }",
        )],
        BTreeMap::from([("trellis".into(), state_graph)]),
    )
    .unwrap();

    let client = graph
        .root_package()
        .app_requests()
        .keys()
        .find(|id| id.as_str().ends_with(".Client"))
        .unwrap();
    let request = &graph.root_package().app_requests()[client];
    let state_use = request
        .uses()
        .values()
        .find(|selection| selection.api.as_str() == "trellis.state@v1")
        .unwrap();
    assert_eq!(
        state_use
            .actions
            .iter()
            .map(|selection| selection.action.name.as_str())
            .collect::<Vec<_>>(),
        ["Get"]
    );
}

const OPERATION_SOURCE: &str = r#"
model Status { stage: string; }
model Preview { text: string; }
model Empty {}
api work@v1 {
  title "Work";
  description "Work operations.";
  operation Run { input Empty; output Empty; progress Status; update Preview; }
  capabilities { public { allows { operation Run; } } }
}
service Worker { implements work; }
"#;

fn compile_operation(text: &str) -> trellis_idl::PackageGraph {
    compile_project(
        &manifest(&[("work", "work.trellis")]),
        vec![source("work", "work.trellis", text)],
        BTreeMap::new(),
    )
    .unwrap()
}

/// The parser accepts both members and each channel keeps its own schema.
#[test]
fn operation_declares_distinct_progress_and_update_schemas() {
    let graph = compile_operation(OPERATION_SOURCE);
    let api = graph.root_package().apis().values().next().unwrap();
    let action = api.actions().keys().next().unwrap();
    let codecs = graph.action_codecs(api.identity(), action).unwrap();
    let progress = codecs.progress.expect("progress schema");
    let update = codecs.update.expect("update schema");
    assert_ne!(progress, update, "channels keep distinct schemas");
    assert_eq!(
        progress.get("$ref").and_then(serde_json::Value::as_str),
        Some("#/$defs/ghcr.io~1acme~1orders.Status")
    );
    assert_eq!(
        update.get("$ref").and_then(serde_json::Value::as_str),
        Some("#/$defs/ghcr.io~1acme~1orders.Preview")
    );

    let canonical = canonical_package(&graph, graph.root(), CanonicalMode::Semantic).unwrap();
    let recompiled = compile_operation(&canonical);
    let restored = recompiled.action_codecs(api.identity(), action).unwrap();
    assert_eq!(restored.progress, Some(progress));
    assert_eq!(restored.update, Some(update));
    assert_eq!(
        canonical_package(&recompiled, recompiled.root(), CanonicalMode::Semantic).unwrap(),
        canonical
    );
}

/// A progress-only operation keeps its previous shape, reuses the progress
/// schema for live updates, and adding an explicit update schema is a change.
#[test]
fn operation_update_is_optional_and_extends_the_contract() {
    let progress_only = OPERATION_SOURCE.replace(" update Preview;", "");
    let graph = compile_operation(&progress_only);
    let api = graph.root_package().apis().values().next().unwrap();
    let action = api.actions().keys().next().unwrap();
    let codecs = graph.action_codecs(api.identity(), action).unwrap();
    let progress = codecs.progress.clone().expect("progress schema");
    assert_eq!(
        codecs.update.expect("live fallback schema"),
        progress,
        "no dedicated update schema reuses progress"
    );
    let canonical = canonical_package(&graph, graph.root(), CanonicalMode::Semantic).unwrap();
    let recompiled = compile_operation(&canonical);
    let restored = recompiled.action_codecs(api.identity(), action).unwrap();
    assert_eq!(restored.progress.as_ref(), Some(&progress));
    assert_eq!(restored.update, Some(progress));

    let with_update = compile_operation(OPERATION_SOURCE);
    let previous = graph.api(api.identity()).unwrap();
    let replacement = with_update.api(api.identity()).unwrap();
    let report = compare_implementation(previous, replacement);
    assert!(
        !report.compatible,
        "an explicit update schema changes the live channel"
    );
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.path.contains(".update")));
    let repeated = compile_operation(OPERATION_SOURCE);
    let identical = repeated.api(api.identity()).unwrap();
    let replacement = with_update.api(api.identity()).unwrap();
    assert!(compare_implementation(identical, replacement).compatible);
}

/// The live update channel compares its effective schema (explicit update or
/// progress fallback), not the raw presence of the `update` member.
#[test]
fn operation_live_channel_compares_effective_schema() {
    let progress_only = compile_operation(&OPERATION_SOURCE.replace(" update Preview;", ""));
    let explicit_same =
        compile_operation(&OPERATION_SOURCE.replace("update Preview;", "update Status;"));
    let explicit_preview = compile_operation(OPERATION_SOURCE);
    let api = progress_only
        .root_package()
        .apis()
        .values()
        .next()
        .unwrap()
        .identity()
        .clone();

    // Declaring an explicit update identical to the progress fallback adds no
    // effective live-schema change.
    let report = compare_implementation(
        progress_only.api(&api).unwrap(),
        explicit_same.api(&api).unwrap(),
    );
    assert!(report.compatible, "{:?}", report.issues);

    // Removing an explicit update that differed from progress changes the live schema.
    let report = compare_implementation(
        explicit_preview.api(&api).unwrap(),
        progress_only.api(&api).unwrap(),
    );
    assert!(!report.compatible);
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.path.contains(".update")));

    // Replacing the explicit update schema changes the live schema.
    let report = compare_implementation(
        explicit_same.api(&api).unwrap(),
        explicit_preview.api(&api).unwrap(),
    );
    assert!(!report.compatible);
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.path.contains(".update")));

    // An unchanged declaration stays compatible.
    let repeated = compile_operation(OPERATION_SOURCE);
    assert!(
        compare_implementation(
            explicit_preview.api(&api).unwrap(),
            repeated.api(&api).unwrap(),
        )
        .compatible
    );
}

#[test]
fn descriptions_round_trip_through_evidence_without_changing_meaning() {
    let compile = |types: &str, api: &str| {
        compile_project(
            &manifest(&[("types", "types.trellis"), ("api", "api.trellis")]),
            vec![
                source("types", "types.trellis", types),
                source("api", "api.trellis", api),
            ],
            BTreeMap::new(),
        )
        .unwrap()
    };
    let types = TYPES.replace(
        "model GetInput { id: OrderId; page?: CursorQuery; }",
        "/// What to look up.\nmodel GetInput {\n  /// The order.\n  ///\n  /// Exactly one.\n  id: OrderId;\n  page?: CursorQuery;\n}",
    );
    let api = API.replace(
        "  rpc Get {",
        "  // Not a description.\n  /// Find orders by ID.\n  rpc Get {",
    );
    let plain = compile(TYPES, API);
    let described = compile(&types, &api);
    assert_eq!(plain.root_digest(), described.root_digest());

    let canonical =
        canonical_package(&described, described.root(), CanonicalMode::Presentation).unwrap();
    let evidence = PackageEvidence {
        root_package: "ghcr.io/acme/orders".into(),
        root_digest: described.root_digest().into(),
        packages: vec![PackageSourceEvidence {
            name: "ghcr.io/acme/orders".into(),
            version: Version::new(1, 2, 3),
            digest: described.root_digest().into(),
            source: canonical.clone(),
        }],
    };
    let stored = compile_evidence(evidence).unwrap();
    assert_eq!(
        canonical_package(&stored, stored.root(), CanonicalMode::Presentation).unwrap(),
        canonical
    );
    let package = stored.root_package();
    assert_eq!(
        package.doc("api.orders.rpc.Get"),
        Some("Find orders by ID.")
    );

    let input = package
        .apis()
        .values()
        .flat_map(|api| api.actions().values())
        .find_map(|action| match action {
            trellis_idl::ActionDefinition::Rpc { input, .. } => Some(input.clone()),
            _ => None,
        })
        .unwrap();
    let schema = described_json_schema(&stored, &input).unwrap();
    let definition = &schema["$defs"]["ghcr.io/acme/orders.GetInput"];
    assert_eq!(definition["description"], "What to look up.");
    assert_eq!(
        definition["properties"]["id"]["description"],
        "The order.\n\nExactly one."
    );
    assert!(definition["properties"]["page"]
        .get("description")
        .is_none());
    assert_eq!(
        json_schema(&stored, &input).unwrap(),
        json_schema(&plain, &input).unwrap()
    );
}

#[test]
fn settings_typed_by_imported_types_resolve_defaults_and_optionality() {
    let common = compile_project(
        &PackageManifest {
            package: PackageMetadata {
                name: "common".into(),
                workspace: None,
                version: Version::new(1, 0, 0),
            },
            ..manifest(&[("source", "common.trellis")])
        },
        vec![source(
            "source",
            "common.trellis",
            r#"enum Mode { "fast"; "safe"; } type OptionalKey = string | null;
            model Settings { mode: Mode; key: OptionalKey; }
            api common@v1 { title "Common"; description "Common settings.";
              rpc Get { input Settings; output Settings; }
              capabilities { public { allows { rpc Get; } } } }"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let compile = |config: &str| {
        let mut root = manifest(&[("main", "main.trellis")]);
        root.dependencies.insert(
            "common".into(),
            Dependency {
                package: "common".into(),
                version: None,
                path: Some("common".into()),
                workspace: None,
            },
        );
        compile_project(
            &root,
            vec![source(
                "main",
                "main.trellis",
                &format!(
                    "import {{ Mode, OptionalKey }} from common;\nservice Worker {{ {config} }}"
                ),
            )],
            BTreeMap::from([("common".into(), common.clone())]),
        )
    };
    // An imported nullable alias makes a setting, and so a secret, optional.
    let graph = compile(
        r#"config key { title "Key"; description "API key."; type OptionalKey; secret; }
        config mode { title "Mode"; description "Run mode."; type Mode; default "safe"; }"#,
    )
    .unwrap();
    let worker = graph.root_package().participants().values().next().unwrap();
    assert_eq!(
        worker.config()["key"].default,
        Some(serde_json::Value::Null)
    );
    assert_eq!(
        worker.config()["mode"].default,
        Some(serde_json::json!("safe"))
    );
    // An imported enum refuses a default that is not one of its strings.
    let error =
        compile(r#"config mode { title "Mode"; description "Run mode."; type Mode; default 42; }"#)
            .unwrap_err()
            .to_string();
    assert!(error.contains("does not match its type"), "{error}");
}

fn compile_webhook_service(body: &str) -> miette::Result<trellis_idl::PackageGraph> {
    let trellis_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../builtin-contracts");
    let trellis_manifest = read_manifest(&trellis_root.join("trellis.toml")).unwrap();
    let trellis = compile_project(
        &trellis_manifest,
        load_sources(&trellis_root, &trellis_manifest).unwrap(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut root = manifest(&[("main", "main.trellis")]);
    root.dependencies.insert(
        "trellis".into(),
        Dependency {
            package: "trellis".into(),
            version: None,
            path: Some("../runtime".into()),
            workspace: None,
        },
    );
    compile_project(
        &root,
        vec![source(
            "main",
            "main.trellis",
            &format!(
                r#"service Billing {{
  config signing {{ title "Signing"; description "Signing secret."; type string; secret; }}
  config plain {{ title "Plain"; description "Not a secret."; type string; }}
  config ranges {{ title "Ranges"; description "Sender ranges."; type list<string>; }}
  {body}
}}"#
            ),
        )],
        BTreeMap::from([("trellis".into(), trellis)]),
    )
}

const STRIPE: &str = r#"webhook stripe {
    title "Stripe"; description "Payment events.";
    verify hmac {
      key config signing;
      algorithm sha256;
      signed "{timestamp}.{body}";
      signature { header "Stripe-Signature"; separator ","; prefix "v1="; encoding hex; }
      timestamp { header "Stripe-Signature"; separator ","; prefix "t="; format unix_seconds; tolerance 5m; }
    }
    verify address { ranges config ranges; }
    dedupe "{json:/id}";
  }"#;

fn billing_digest(graph: &trellis_idl::PackageGraph) -> String {
    let billing = graph.root_package().participants().keys().next().unwrap();
    trellis_idl::participant_digest(graph, billing).unwrap()
}

#[test]
fn webhook_endpoints_compile_round_trip_and_change_the_build() {
    let graph = compile_webhook_service(STRIPE).unwrap();
    let billing = graph.root_package().participants().values().next().unwrap();
    let trellis_idl::ResourceDefinition::Webhook { endpoint, .. } = billing
        .resources()
        .iter()
        .find(|(name, _)| name.as_str() == "stripe")
        .unwrap()
        .1
    else {
        panic!("stripe is a webhook");
    };
    assert_eq!(endpoint.mode, trellis_idl::WebhookMode::Async);
    assert_eq!(endpoint.methods, ["POST"]);
    assert_eq!(endpoint.verifiers.len(), 2);
    let trellis_idl::WebhookVerifier::Hmac(hmac) = &endpoint.verifiers[0] else {
        panic!("hmac first, in declared order");
    };
    assert_eq!(hmac.timestamp.as_ref().unwrap().tolerance_ms, 300_000);

    // The canonical source of the endpoint recompiles to the same build.
    let presentation =
        canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap();
    let start = presentation.find("  webhook stripe").unwrap();
    let end = start + presentation[start..].find("\n  }\n").unwrap() + 4;
    let reparsed = compile_webhook_service(&presentation[start..end]).unwrap();
    assert_eq!(billing_digest(&reparsed), billing_digest(&graph));

    // A title is presentation; a tolerance changes what reaches the service.
    let retitled =
        compile_webhook_service(&STRIPE.replace("\"Stripe\"", "\"Stripe payments\"")).unwrap();
    assert_eq!(billing_digest(&retitled), billing_digest(&graph));
    let tolerant =
        compile_webhook_service(&STRIPE.replace("tolerance 5m", "tolerance 10m")).unwrap();
    assert_ne!(billing_digest(&tolerant), billing_digest(&graph));
}

#[test]
fn webhook_compile_rules_refuse_unsafe_declarations() {
    let refused = |body: &str, expected: &str| {
        let error = compile_webhook_service(body).unwrap_err().to_string();
        assert!(error.contains(expected), "{expected}: {error}");
    };
    let endpoint = |members: &str| {
        format!(r#"webhook hook {{ title "Hook"; description "A hook."; {members} }}"#)
    };
    // A key, token, or password names a secret setting of the same service.
    refused(
        &endpoint(r#"verify token { secret config plain; header "X-Token"; }"#),
        "must be a secret setting",
    );
    refused(
        &endpoint(r#"verify token { secret config missing; header "X-Token"; }"#),
        "not a setting of this service",
    );
    refused(
        &endpoint(r#"verify basic { username config plain; password config plain; }"#),
        "must be a secret setting",
    );
    // An address check reads a plain list<string> setting.
    refused(
        &endpoint("verify address { ranges config signing; }"),
        "plain list<string>",
    );
    // An endpoint checks something or says it does not.
    refused(&endpoint(""), "verify none");
    refused(
        &endpoint(r#"verify none; verify token { secret config signing; query "t"; }"#),
        "cannot be combined",
    );
    // Templates name only known placeholders, and a timestamp needs its block.
    refused(
        &endpoint(
            r#"verify hmac { key config signing; algorithm sha256; signed "{bogus}"; signature { header "S"; } }"#,
        ),
        "unknown placeholder",
    );
    refused(
        &endpoint(
            r#"verify hmac { key config signing; algorithm sha256; signed "{timestamp}.{body}"; signature { header "S"; } }"#,
        ),
        "needs a timestamp block",
    );
    // A dedupe template may read the body's JSON or form fields; a signed
    // template covers bytes as sent and may not.
    compile_webhook_service(&endpoint(
        r#"verify none; dedupe "{json:/data/object/id}-{form:MessageSid}";"#,
    ))
    .unwrap();
    refused(
        &endpoint(r#"verify none; dedupe "{json:id}";"#),
        "needs a JSON Pointer",
    );
    refused(
        &endpoint(r#"verify none; dedupe "{body}";"#),
        "{json:/pointer}",
    );
    refused(
        &endpoint(
            r#"verify hmac { key config signing; algorithm sha256; signed "{json:/id}"; signature { header "S"; } }"#,
        ),
        "are for dedupe templates",
    );
    // Decide deadlines are bounded by mode.
    refused(
        &endpoint("mode sync; decide { deadline 11s; }"),
        "at most 10 s",
    );
    compile_webhook_service(&endpoint("decide { deadline 60s; }")).unwrap();
    refused(&endpoint("decide { deadline 61s; }"), "at most 60 s");
    // `verify none` alone is a valid, explicit choice.
    compile_webhook_service(&endpoint("verify none;")).unwrap();
}

#[test]
fn projected_timestamp_schema_accepts_rfc3339_offsets_and_rejects_invalid_offsets() {
    let graph = compile_project(
        &manifest(&[("types", "types.trellis")]),
        vec![source(
            "types",
            "types.trellis",
            "model Stamp { at: timestamp; }",
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let stamp = graph
        .root_package()
        .types()
        .keys()
        .find(|id| id.as_str() == "Stamp")
        .unwrap()
        .clone();
    let schema = json_schema(
        &graph,
        &trellis_idl::TypeRef {
            package: graph.root().clone(),
            id: stamp,
        },
    )
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for valid in [
        "2026-04-01T12:30:45+05:30",
        "2026-04-01t12:30:45.123456789-04:00",
        "2026-04-01T12:30:45z",
        "2026-04-01T12:30:45Z",
    ] {
        assert!(
            validator.is_valid(&serde_json::json!({ "at": valid })),
            "expected timestamp schema to accept {valid}"
        );
    }
    for invalid in [
        "2026-04-01T12:30:45+24:00",
        "2026-04-01T12:30:45+01:60",
        "2026-04-01T12:30:45",
        "2026-04-01T12:30:45.1234567890Z",
    ] {
        assert!(
            !validator.is_valid(&serde_json::json!({ "at": invalid })),
            "expected timestamp schema to reject {invalid}"
        );
    }
}

#[test]
fn error_payloads_require_models_and_reserve_envelope_fields() {
    for reserved in ["id", "type", "message", "context", "traceId"] {
        let source_text = format!(
            r#"
            model BadPayload {{ {reserved}: string; }}
            api orders@v1 {{
              title "Orders";
              description "Orders.";
              error Bad(BadPayload);
              capabilities {{ public {{}} }}
            }}
            "#
        );
        let error = compile_project(
            &manifest(&[("api", "api.trellis")]),
            vec![source("api", "api.trellis", &source_text)],
            BTreeMap::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains(reserved) && error.contains("reserved"),
            "expected reserved-field error for '{reserved}', got: {error}"
        );
    }

    for non_model in ["type Alias = string;", "enum Alias { bad; }"] {
        let source_text = format!(
            r#"
            {non_model}
            api orders@v1 {{
              title "Orders";
              description "Orders.";
              error Bad(Alias);
              capabilities {{ public {{}} }}
            }}
            "#
        );
        let error = compile_project(
            &manifest(&[("api", "api.trellis")]),
            vec![source("api", "api.trellis", &source_text)],
            BTreeMap::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("must be a model"),
            "expected model-only error, got: {error}"
        );
    }
}

#[test]
fn job_schedule_compiles_round_trips_and_validates_rules() {
    let valid_source = r#"
model CleanupPayload {
  batchSize: uint32;
  dryRun?: bool;
}
model OptionalPayload {
  note?: string;
}
service Maintenance {
  job nightlyCleanup {
    title "Nightly cleanup";
    description "Purge expired temp records.";
    payload CleanupPayload;
    schedule {
      cron "0 2 * * *";
      timezone "America/New_York";
      overlap skip;
      misfire coalesce;
      payload { batchSize: 500, dryRun: false };
    }
  }
  job heartbeat {
    title "Heartbeat";
    description "Unit-payload scheduled job.";
    schedule {
      every 5s;
      overlap queue;
    }
  }
  job optionalPayloadJob {
    title "Optional payload";
    description "All-optional payload without schedule literal.";
    payload OptionalPayload;
    schedule {
      every 1m;
    }
  }
}
"#;
    let graph = compile_project(
        &manifest(&[("main", "main.trellis")]),
        vec![source("main", "main.trellis", valid_source)],
        BTreeMap::new(),
    )
    .expect("valid scheduled jobs compile");

    let canonical = canonical_package(&graph, graph.root(), CanonicalMode::Presentation).unwrap();
    let round_tripped = compile_project(
        &manifest(&[("main", "main.trellis")]),
        vec![source("main", "main.trellis", &canonical)],
        BTreeMap::new(),
    )
    .expect("canonical scheduled jobs recompile");
    assert_eq!(graph.root_digest(), round_tripped.root_digest());

    let invalid_cases = [
        (
            "service S { job j { title \"J\"; description \"J.\"; } }",
            "requires a 'payload'",
        ),
        (
            "service S { job j { title \"J\"; description \"J.\"; schedule { every 500ms; } } }",
            "at least 1s",
        ),
        (
            "service S { job j { title \"J\"; description \"J.\"; schedule { every 5s; timezone \"UTC\"; } } }",
            "cannot declare 'timezone'",
        ),
        (
            "service S { job j { title \"J\"; description \"J.\"; schedule { cron \"0 2 * * *\"; every 5s; } } }",
            "both 'cron' and 'every'",
        ),
        (
            "service S { job j { title \"J\"; description \"J.\"; schedule { cron \"99 * * * *\"; } } }",
            "invalid job schedule cron",
        ),
        (
            "service S { job j { title \"J\"; description \"J.\"; schedule { cron \"0 2 * * *\"; timezone \"Mars/Phobos\"; } } }",
            "unknown IANA timezone",
        ),
        (
            "model Req { id: string; } service S { job j { title \"J\"; description \"J.\"; payload Req; schedule { every 5s; } } }",
            "declares a payload type with required fields",
        ),
        (
            "model Req { id: string; } service S { job j { title \"J\"; description \"J.\"; payload Req; schedule { every 5s; payload { id: 123 }; } } }",
            "does not match its payload type",
        ),
        (
            "model Req { id: string; } service S { job j { title \"J\"; description \"J.\"; payload Req; key_concurrency { path id; policy reject; } schedule { every 5s; payload { id: \"a\" }; } } }",
            "cannot declare both 'schedule' and 'key_concurrency'",
        ),
    ];
    for (src, expected_msg) in invalid_cases {
        let error = compile_project(
            &manifest(&[("main", "main.trellis")]),
            vec![source("main", "main.trellis", src)],
            BTreeMap::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains(expected_msg),
            "expected error containing '{expected_msg}' for `{src}`, got: {error}"
        );
    }
}

#[test]
fn a_standalone_http_package_binds_only_published_actions_from_its_locked_evidence() {
    use serde_json::json;
    use trellis_idl::{
        compare_http,
        http::{BindError, PreparedHttpApi},
        package_evidence,
    };
    let native = compile_project(
        &manifest(&[("api", "api.trellis")]),
        vec![source(
            "api",
            "api.trellis",
            r#"
        model Query { id: uint32; tags?: list<string>; page?: CursorQuery; }
        model Row { id: uint32; }
        type Results = CursorPage<Row>;
        model Edit { id: uint32; title: string | null; }
        api orders@v1 {
            title "Orders"; description "Customer orders.";
            rpc List { input Query; output Results; pagination cursor; }
            rpc Put { input Edit; output Row; }
            operation Import { input Edit; output Row; }
            event Saved { payload Row; params [id]; }
            hook Changes { input Row; event Saved; }
            capabilities {
                public { allows { rpc List; } }
                capability orders.follow {
                    title "Follow"; description "Follow orders."; grants "Approve delivery.";
                    allows { hook Changes; }
                }
            }
        }"#,
        )],
        BTreeMap::new(),
    )
    .unwrap();
    let mut publication = manifest(&[("bridge", "routes.trellis")]);
    publication.package.name = "partner".into();
    publication.dependencies.insert(
        "sales".into(),
        Dependency {
            package: "orders".into(),
            version: None,
            path: Some("../orders".into()),
            workspace: None,
        },
    );
    let compile = |routes: &str| {
        compile_project(
            &publication,
            vec![source(
                "bridge",
                "routes.trellis",
                &format!(
                    r#"
        import {{ orders as catalog }} from sales;
        http Partner@v1 {{
            title "Partners"; description "Partner access.";
            {routes}
        }}"#
                ),
            )],
            BTreeMap::from([("sales".into(), native.clone())]),
        )
    };
    let routes = r#"
        get "/orders/{id}" { rpc catalog.List; anonymous; }
        put "/orders/{id}" { rpc catalog.Put; }
        post "/import" { operation catalog.Import; }
        hook All { event catalog.Saved; }
        hook Mine { hook catalog.Changes; }
    "#;
    let graph = compile_evidence(package_evidence(&compile(routes).unwrap()).unwrap()).unwrap();
    let api = graph.root_package().http_apis().values().next().unwrap();
    let published = PreparedHttpApi::new(graph.clone(), &api.identity).unwrap();
    let mut get = published.select("GET", "/orders/42").unwrap();
    let input = get
        .input(Some("tags=one&tags=two%2B&cursor=a%2Fb&limit=5"), b"")
        .unwrap();
    assert_eq!(
        input,
        json!({"id":42,"tags":["one","two+"],"page":{"cursor":"a/b","limit":5}})
    );
    assert_eq!(
        get.output(json!({"items":[{"id":42,"cost":123}],"page":{}}))
            .unwrap(),
        json!({"items":[{"id":42}],"page":{}})
    );
    let edit = |body: &[u8]| {
        published
            .select("PUT", "/orders/42")
            .unwrap()
            .input(None, body)
    };
    assert_eq!(
        edit(br#"{"title":null}"#).unwrap(),
        json!({"id":42,"title":null})
    );
    for bad in [
        r#"{"title":"a","title":"b"}"#,
        r#"{"id":42,"title":"a"}"#,
        r#"{"title":"a","admin":true}"#,
        r#"{}"#,
    ] {
        assert_eq!(edit(bad.as_bytes()), Err(BindError::Invalid));
    }
    for path in ["/orders/%2e%2e", "/orders/%2f", "/orders/01", "/orders/%zz"] {
        assert_eq!(
            published.select("GET", path).unwrap_err(),
            BindError::Invalid
        );
    }
    assert_eq!(
        published.select("POST", "/orders/42").unwrap_err(),
        BindError::MethodNotAllowed
    );
    for query in ["id=43", "limit=0", "limit=2&limit=3", "page=a", "other=x"] {
        assert_eq!(
            published
                .select("GET", "/orders/42")
                .unwrap()
                .input(Some(query), b""),
            Err(BindError::Invalid)
        );
    }
    let new = compile(&routes.replace("rpc catalog.Put;", "rpc catalog.Put; status 201;")).unwrap();
    assert!(!compare_http(&graph, &new, &api.identity).compatible);
    assert!(
        compare_http(
            &graph,
            &compile(&format!(r#"{routes} post "/extra" {{ rpc catalog.Put; }}"#)).unwrap(),
            &api.identity
        )
        .compatible
    );
    for invalid in [
        r#"get "/orders/42" { rpc catalog.List; }"#,
        r#"post "/_trellis/custom" { rpc catalog.Put; }"#,
        r#"post "/{id}" { rpc catalog.Put; }"#,
        r#"post "/other" { operation catalog.Import; }"#,
        r#"post "/public" { rpc catalog.Put; anonymous; }"#,
        r#"post "/empty" { rpc catalog.Put; status 204; }"#,
    ] {
        assert!(compile(&format!("{routes} {invalid}")).is_err());
    }
}
