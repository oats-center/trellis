//! Native semantic Trellis package model.
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    path::PathBuf,
};
pub use trellis_protocol::live::LiveDelivery;

macro_rules! identifier {
    ($name:ident) => {
        #[doc = concat!("Typed semantic identifier `", stringify!($name), "`.")]
        #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);

        impl $name {
            /// Return the canonical identifier text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
            pub(crate) fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(formatter)
            }
        }
    };
}

identifier!(PackageId);

impl PackageId {
    /// The workspace part of the identity; `None` for the built-in package.
    pub fn workspace(&self) -> Option<&str> {
        trellis_protocol::split_workspace(&self.0).0
    }

    /// The package name, without its workspace.
    pub fn name(&self) -> &str {
        trellis_protocol::split_workspace(&self.0).1
    }
}

/// Split a package-qualified ID, such as `ghcr.io/acme/orders.billing@v1`,
/// into the owning package's full identity and the rest of the ID.
///
/// The package name runs from after the workspace's last `/` to the first `.`.
pub fn split_package_qualified(id: &str) -> Option<(&str, &str)> {
    let start = id.rfind('/').map_or(0, |index| index + 1);
    let dot = start + id[start..].find('.')?;
    Some((&id[..dot], &id[dot + 1..]))
}
identifier!(TypeId);

impl std::borrow::Borrow<str> for TypeId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

identifier!(ApiId);
identifier!(HttpApiId);
identifier!(ParticipantId);
identifier!(AppRequestId);
identifier!(CapabilityId);
identifier!(ResourceName);

/// A source unit supplied to the pure compiler.
#[derive(Clone, Debug)]
pub struct SourceUnit {
    /// Manifest source alias.
    pub alias: String,
    /// Normalized package-relative path used in diagnostics only.
    pub path: PathBuf,
    /// UTF-8 Trellis source.
    pub source: String,
}

/// A source location retained separately from semantic values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceSpan {
    /// Normalized source path.
    pub path: PathBuf,
    /// Byte range within the UTF-8 source.
    pub range: Range<usize>,
}

/// Source locations keyed by stable semantic paths.
pub type SourceMap = BTreeMap<String, SourceSpan>;

/// A resolved immutable package closure.
#[derive(Clone, Debug)]
pub struct PackageGraph {
    pub(crate) root: PackageId,
    pub(crate) packages: BTreeMap<PackageId, SemanticPackage>,
    pub(crate) digests: BTreeMap<PackageId, String>,
    pub(crate) participant_needs: BTreeMap<ParticipantId, ParticipantNeeds>,
}

impl PackageGraph {
    /// Return the root package identity.
    pub fn root(&self) -> &PackageId {
        &self.root
    }
    /// Return every package in deterministic identity order.
    pub fn packages(&self) -> &BTreeMap<PackageId, SemanticPackage> {
        &self.packages
    }
    /// Return one package by identity.
    pub fn package(&self, id: &PackageId) -> Option<&SemanticPackage> {
        self.packages.get(id)
    }
    /// Return the semantic digest for one package.
    pub fn digest(&self, id: &PackageId) -> Option<&str> {
        self.digests.get(id).map(String::as_str)
    }
    /// Return the root semantic package.
    pub fn root_package(&self) -> &SemanticPackage {
        &self.packages[&self.root]
    }
    /// Return the root package digest.
    pub fn root_digest(&self) -> &str {
        &self.digests[&self.root]
    }

    /// Return the exact derived needs for one participant.
    pub fn participant_needs(&self, id: &ParticipantId) -> Option<&ParticipantNeeds> {
        self.participant_needs.get(id)
    }

    /// Project validator schemas for every wire channel of one action.
    ///
    /// # Errors
    ///
    /// Returns an error when the API/action is absent or a referenced type cannot be projected.
    pub fn action_codecs(
        &self,
        api: &ApiId,
        action: &ActionId,
    ) -> miette::Result<ActionCodecProjection> {
        let api = self
            .api(api)
            .ok_or_else(|| miette::miette!("API is absent from package graph"))?
            .definition;
        let action = api
            .actions
            .get(action)
            .ok_or_else(|| miette::miette!("action is absent from API"))?;
        let schema = |reference: &TypeRef| crate::json_schema(self, reference);
        let errors = |names: &BTreeSet<String>| {
            names
                .iter()
                .filter_map(|name| api.errors[name].as_ref().map(|ty| (name, ty)))
                .map(|(name, ty)| Ok((name.clone(), schema(ty)?)))
                .collect::<miette::Result<_>>()
        };
        Ok(match action {
            ActionDefinition::Rpc {
                input,
                output,
                errors: names,
                ..
            } => ActionCodecProjection {
                input: Some(schema(input)?),
                output: Some(schema(output)?),
                errors: errors(names)?,
                ..Default::default()
            },
            ActionDefinition::Operation {
                input,
                output,
                progress,
                update,
                errors: names,
                signals,
                ..
            } => ActionCodecProjection {
                input: Some(schema(input)?),
                output: Some(schema(output)?),
                progress: progress.as_ref().map(schema).transpose()?,
                // The live update channel falls back to the progress schema when
                // no dedicated update schema is declared.
                update: update
                    .as_ref()
                    .or(progress.as_ref())
                    .map(schema)
                    .transpose()?,
                signals: signals
                    .iter()
                    .map(|(name, ty)| Ok((name.clone(), schema(ty)?)))
                    .collect::<miette::Result<_>>()?,
                errors: errors(names)?,
                ..Default::default()
            },
            ActionDefinition::Event { payload, .. } | ActionDefinition::Broadcast { payload } => {
                ActionCodecProjection {
                    payload: Some(schema(payload)?),
                    ..Default::default()
                }
            }
            ActionDefinition::Live { input, event, .. } => ActionCodecProjection {
                input: Some(schema(input)?),
                payload: Some(schema(event)?),
                ..Default::default()
            },
        })
    }

    /// Resolve one API together with the graph arena that owns its type references.
    pub fn api(&self, id: &ApiId) -> Option<ResolvedApi<'_>> {
        self.packages.values().find_map(|package| {
            package.apis.get(id).map(|definition| ResolvedApi {
                graph: self,
                definition,
            })
        })
    }

    /// Resolve one participant resource with the graph arena owning its schemas.
    pub fn resource(
        &self,
        participant: &ParticipantId,
        name: &ResourceName,
    ) -> Option<ResolvedResource<'_>> {
        self.packages.values().find_map(|package| {
            package
                .participants
                .get(participant)
                .and_then(|participant| participant.resources.get(name))
                .map(|definition| ResolvedResource {
                    graph: self,
                    definition,
                })
        })
    }
}

/// An API definition paired with the immutable graph arena needed to resolve its schemas.
#[derive(Clone, Copy)]
pub struct ResolvedApi<'a> {
    pub(crate) graph: &'a PackageGraph,
    pub(crate) definition: &'a ApiDefinition,
}

impl ResolvedApi<'_> {
    /// Return the API definition.
    pub fn definition(&self) -> &ApiDefinition {
        self.definition
    }
}

/// A resource declaration paired with the immutable graph arena owning its schemas.
#[derive(Clone, Copy)]
pub struct ResolvedResource<'a> {
    pub(crate) graph: &'a PackageGraph,
    pub(crate) definition: &'a ResourceDefinition,
}

impl ResolvedResource<'_> {
    /// Return the resource definition.
    pub fn definition(&self) -> &ResourceDefinition {
        self.definition
    }
}

/// One package in a resolved graph.
#[derive(Clone, Debug)]
pub struct SemanticPackage {
    pub(crate) identity: PackageId,
    pub(crate) version: Version,
    pub(crate) dependencies: BTreeMap<PackageId, ResolvedDependency>,
    pub(crate) types: BTreeMap<TypeId, TypeDefinition>,
    pub(crate) apis: BTreeMap<ApiId, ApiDefinition>,
    pub(crate) http: BTreeMap<HttpApiId, crate::http::HttpApi>,
    pub(crate) participants: BTreeMap<ParticipantId, ParticipantDefinition>,
    pub(crate) app_requests: BTreeMap<AppRequestId, AppRequestDefinition>,
    pub(crate) sources: SourceMap,
    /// Authored `///` descriptions keyed like `sources`; presentation only.
    pub(crate) docs: BTreeMap<String, String>,
}

impl SemanticPackage {
    /// Return the package identity.
    pub fn identity(&self) -> &PackageId {
        &self.identity
    }
    /// Return the authored package version.
    pub fn version(&self) -> &Version {
        &self.version
    }
    /// Return exact direct dependencies keyed by package identity.
    pub fn dependencies(&self) -> &BTreeMap<PackageId, ResolvedDependency> {
        &self.dependencies
    }
    /// Return package types.
    pub fn types(&self) -> &BTreeMap<TypeId, TypeDefinition> {
        &self.types
    }
    /// Return package APIs.
    pub fn apis(&self) -> &BTreeMap<ApiId, ApiDefinition> {
        &self.apis
    }
    /// Separately publishable HTTP declarations in this package.
    pub fn http_apis(&self) -> &BTreeMap<HttpApiId, crate::http::HttpApi> {
        &self.http
    }
    /// Return package participants.
    pub fn participants(&self) -> &BTreeMap<ParticipantId, ParticipantDefinition> {
        &self.participants
    }
    /// Return the authored description of a type (`type.Name`), a model field
    /// (`type.Name.field`) or an API action (`api.Name.rpc.Action`).
    pub fn doc(&self, key: &str) -> Option<&str> {
        self.docs.get(key).map(String::as_str)
    }
    /// Return application authoring metadata, which does not define installable principals.
    pub fn app_requests(&self) -> &BTreeMap<AppRequestId, AppRequestDefinition> {
        &self.app_requests
    }
}

/// Exact direct package dependency.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedDependency {
    /// Exact package version.
    pub version: Version,
    /// Exact semantic package digest.
    pub digest: String,
}

/// Reference to a type in the package graph arena.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct TypeRef {
    /// Owning package.
    pub package: PackageId,
    /// Package-local type name.
    pub id: TypeId,
}

/// Primitive Trellis value kinds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Primitive {
    /// UTF-8 string.
    String,
    /// Boolean.
    Bool,
    /// Signed 32-bit integer encoded as a JSON number.
    Int32,
    /// Unsigned 32-bit integer encoded as a JSON number.
    Uint32,
    /// Signed 64-bit integer encoded as a canonical decimal string.
    Int64,
    /// Unsigned 64-bit integer encoded as a canonical decimal string.
    Uint64,
    /// Finite floating-point number.
    Number,
    /// Bytes encoded as padded standard base64.
    Bytes,
    /// Canonical UTC RFC3339 timestamp.
    Timestamp,
    /// An ID Trellis makes: the one- or two-letter prefix naming its kind,
    /// then a canonical uppercase ULID.
    Ulid,
    /// A canonical uppercase ULID with no prefix, for a service's own records.
    BareUlid,
    /// Any JSON value, carried unchecked: object, array, string, number, bool,
    /// or null.
    Json,
}

/// Scalar or collection bounds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Bounds {
    /// Inclusive numeric minimum.
    pub min: Option<NumericBound>,
    /// Inclusive numeric maximum.
    pub max: Option<NumericBound>,
    /// Minimum string length or list item count.
    pub min_count: Option<u64>,
    /// Maximum string length or list item count.
    pub max_count: Option<u64>,
}

/// An exact integer bound or a finite floating-point bound.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NumericBound {
    /// Exact integer bound.
    Integer(i128),
    /// Finite floating-point bound.
    Number(f64),
}

impl NumericBound {
    pub(crate) fn compare(self, other: Self) -> Option<std::cmp::Ordering> {
        match self {
            Self::Integer(value) => match other {
                Self::Integer(other) => Some(value.cmp(&other)),
                Self::Number(other) => (value as f64).partial_cmp(&other),
            },
            Self::Number(value) => match other {
                Self::Integer(other) => value.partial_cmp(&(other as f64)),
                Self::Number(other) => value.partial_cmp(&other),
            },
        }
    }
}

/// A resolved Trellis type expression.
#[derive(Clone, Debug, PartialEq)]
pub enum TypeExpression {
    /// Primitive with its scalar constraints.
    Primitive(Primitive, Bounds),
    /// Nominal package type reference.
    Named(TypeRef),
    /// Ordered list and list-count constraints.
    List(Box<TypeExpression>, Bounds),
    /// String-keyed map.
    Map(Box<TypeExpression>),
    /// Explicitly nullable value.
    Nullable(Box<TypeExpression>),
    /// Reserved cursor request object.
    CursorQuery,
    /// Reserved cursor response object.
    CursorPage(Box<TypeExpression>),
}

/// Package-level type declaration.
#[derive(Clone, Debug, PartialEq)]
pub enum TypeDefinition {
    /// Open model keyed by lower-camel field name.
    Model(BTreeMap<String, ModelField>),
    /// Open symbolic enum with known generated symbols.
    Enum(BTreeSet<String>),
    /// Nominal alias or named scalar.
    Alias(TypeExpression),
}

/// One open-model field.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelField {
    /// Resolved field type.
    pub ty: TypeExpression,
    /// Whether the field may be absent.
    pub optional: bool,
    /// Whether this direct model edge belongs to a recursive strongly connected component.
    pub recursive: bool,
}

/// Human-facing text excluded where canonical semantic rules require.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Documentation {
    /// Human-facing title.
    pub title: String,
    /// Human-facing description.
    pub description: String,
}

/// A service decision over a subscriber input and a verified native Event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CustomerHook {
    /// Typed subscription input.
    pub input: TypeRef,
    /// Name of the Event in this same API.
    pub event: String,
}

/// One API and its typed actions.
#[derive(Clone, Debug)]
pub struct ApiDefinition {
    pub(crate) identity: ApiId,
    pub(crate) name: String,
    pub(crate) major: u32,
    pub(crate) version: Option<Version>,
    pub(crate) docs: Documentation,
    pub(crate) errors: BTreeMap<String, Option<TypeRef>>,
    pub(crate) actions: BTreeMap<ActionId, ActionDefinition>,
    pub(crate) hooks: BTreeMap<String, CustomerHook>,
    pub(crate) capabilities: BTreeMap<CapabilityId, CapabilityDefinition>,
    pub(crate) groups: BTreeMap<CapabilityId, CapabilityGroupDefinition>,
    pub(crate) subjects: trellis_protocol::DerivedApiSubjects,
}

impl ApiDefinition {
    /// Customer decisions are separate from native callable or subscribable actions.
    pub fn hooks(&self) -> &BTreeMap<String, CustomerHook> {
        &self.hooks
    }

    /// Return the qualified API identity.
    pub fn identity(&self) -> &ApiId {
        &self.identity
    }
    /// Return the package-local API name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Return the transport major.
    pub fn major(&self) -> u32 {
        self.major
    }
    /// Return optional presentation release metadata.
    pub fn version(&self) -> Option<&Version> {
        self.version.as_ref()
    }
    /// Return presentation documentation.
    pub fn documentation(&self) -> &Documentation {
        &self.docs
    }
    /// Return API-scoped named errors.
    pub fn errors(&self) -> &BTreeMap<String, Option<TypeRef>> {
        &self.errors
    }
    /// Return typed API actions.
    pub fn actions(&self) -> &BTreeMap<ActionId, ActionDefinition> {
        &self.actions
    }
    /// Return API capabilities.
    pub fn capabilities(&self) -> &BTreeMap<CapabilityId, CapabilityDefinition> {
        &self.capabilities
    }

    /// Whether this API uses role declarations with private dispatch members.
    pub fn uses_roles(&self) -> bool {
        self.capabilities
            .keys()
            .any(|id| role_member_name(id.as_str()).is_some())
    }

    /// Return the developer-defined capability groups.
    pub fn groups(&self) -> &BTreeMap<CapabilityId, CapabilityGroupDefinition> {
        &self.groups
    }

    /// The capabilities a selected capability or group stands for.
    pub fn members<'a>(&'a self, id: &'a CapabilityId) -> Option<Vec<&'a CapabilityId>> {
        if self.capabilities.contains_key(id) {
            Some(vec![id])
        } else {
            self.groups
                .get(id)
                .map(|group| group.members.iter().collect())
        }
    }

    /// Every action a selected capability or group allows.
    pub fn selection_allows(&self, id: &CapabilityId) -> Option<BTreeSet<&ActionSelection>> {
        Some(
            self.members(id)?
                .into_iter()
                .flat_map(|member| &self.capabilities[member].allows)
                .collect(),
        )
    }

    /// Return protocol-derived subjects for every API action.
    pub fn subjects(&self) -> &trellis_protocol::DerivedApiSubjects {
        &self.subjects
    }
}

/// Native validator projections for an action's wire channels.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActionCodecProjection {
    /// Request or invocation input schema.
    pub input: Option<Value>,
    /// RPC or operation result schema.
    pub output: Option<Value>,
    /// Event/live item schema.
    pub payload: Option<Value>,
    /// Operation durable progress schema.
    pub progress: Option<Value>,
    /// Operation live-only update schema.
    pub update: Option<Value>,
    /// Operation signal schemas.
    pub signals: BTreeMap<String, Value>,
    /// Known domain-error payload schemas.
    pub errors: BTreeMap<String, Value>,
}

/// Exact API action identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ActionId {
    /// Action category.
    pub kind: ActionKind,
    /// Exact authored action path.
    pub name: String,
}

/// API action kind.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ActionKind {
    /// Request/response RPC.
    Rpc,
    /// Durable operation.
    Operation,
    /// Published event.
    Event,
    /// A transient, shared publication.
    Broadcast,
    /// Streaming live observation.
    Live,
}

/// Typed API action.
#[derive(Clone, Debug)]
pub enum ActionDefinition {
    /// Request/response RPC definition.
    Rpc {
        /// Request schema.
        input: TypeRef,
        /// Response schema.
        output: TypeRef,
        /// Declared API-scoped domain errors.
        errors: BTreeSet<String>,
        /// Whether responses may carry a download grant.
        download: bool,
        /// Optional native pagination marker.
        pagination: Option<Pagination>,
    },
    /// Durable operation definition.
    Operation {
        /// Invocation schema.
        input: TypeRef,
        /// Completion schema.
        output: TypeRef,
        /// Optional durable progress schema.
        progress: Option<TypeRef>,
        /// Optional live-only update schema.
        update: Option<TypeRef>,
        /// Declared API-scoped domain errors.
        errors: BTreeSet<String>,
        /// Named signal input schemas.
        signals: BTreeMap<String, TypeRef>,
        /// Whether invocation accepts an upload grant.
        upload: bool,
        /// Whether uploaded bytes stream directly to the handler instead of
        /// being durably staged first. Implies `upload`; not replayable.
        stream: bool,
    },
    /// Signed transient data with no durable consumer or acknowledgement.
    Broadcast {
        /// Reading schema.
        payload: TypeRef,
    },
    /// Event definition.
    Event {
        /// Event payload schema.
        payload: TypeRef,
        /// Ordered typed payload paths used as routing parameters.
        parameters: Vec<Vec<String>>,
    },
    /// Live definition.
    Live {
        /// Live request schema.
        input: TypeRef,
        /// Stream item schema.
        event: TypeRef,
        /// How this source handles a reader without available credit.
        delivery: LiveDelivery,
    },
}

/// Native pagination marker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pagination {
    /// Cursor request/page protocol.
    Cursor,
}

/// A developer-defined bundle of an API's capabilities. Holders get the
/// group's current members, so a membership change reaches them directly.
#[derive(Clone, Debug)]
pub struct CapabilityGroupDefinition {
    /// Presentation title.
    pub title: String,
    /// Consent description.
    pub description: String,
    /// What holding it lets the holder do, shown for consent.
    pub grants: String,
    /// Member capabilities of the same API.
    pub members: BTreeSet<CapabilityId>,
}

/// Capability policy and consent text.
#[derive(Clone, Debug)]
pub struct CapabilityDefinition {
    /// Presentation title.
    pub title: String,
    /// Consent description.
    pub description: String,
    /// What holding it lets the holder do, shown for consent.
    pub grants: String,
    /// Manages the Trellis installation itself. Only the builtin `trellis`
    /// package declares these.
    pub administrative: bool,
    /// Exact covered actions.
    pub allows: BTreeSet<ActionSelection>,
    /// Customer hook management rights. These grant no native Event subscription.
    pub hooks: BTreeSet<String>,
    /// Whether the capability is public.
    pub public: bool,
}

/// The capability ID prefix of an API: `trellis.auth@v1` becomes
/// `trellis.auth.v1`.
pub fn capability_prefix(api: &str) -> String {
    match api.rsplit_once('@') {
        Some((name, major)) => format!("{name}.{major}"),
        None => api.to_owned(),
    }
}

/// Split a capability or group ID, `<package>.<api>.v<major>:<name>`, into its
/// API ID and its contract-local name.
pub fn split_capability_id(id: &str) -> Option<(String, &str)> {
    let (prefix, name) = id.rsplit_once(':')?;
    let (api, major) = prefix.rsplit_once(".v")?;
    if major.is_empty() || !major.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((format!("{api}@v{major}"), name))
}

/// The contract-local name of a capability ID.
pub fn capability_name(id: &str) -> &str {
    split_capability_id(id).map_or(id, |(_, name)| name)
}

/// Return the declaring API role of a compiler-owned action member.
/// Members participate in dispatch and signed authority, never in selections.
pub fn role_member_name(id: &str) -> Option<&str> {
    let (_, name) = id.rsplit_once(':')?;
    // The leading dot cannot occur in an authored v1 capability name.
    name.strip_prefix(".role.")
}

/// Project a dispatch member back to the public selection ID of its API role.
/// Legacy capability IDs and public role names are already selection IDs.
pub fn role_selection_id(id: &str) -> String {
    id.replacen(":.role.", ":", 1)
}

/// A selected action and direction.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ActionSelection {
    /// Selected action identity.
    pub action: ActionId,
    /// Selected interaction direction.
    pub direction: InteractionDirection,
}

/// Interaction direction, explicit for events.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum InteractionDirection {
    /// Invoke an RPC.
    Call,
    /// Invoke an Operation and its lifecycle routes.
    Invoke,
    /// Publish an Event.
    Publish,
    /// Subscribe to an Event or Live.
    Subscribe,
}

/// A participant in a package.
#[derive(Clone, Debug)]
pub struct ParticipantDefinition {
    pub(crate) identity: ParticipantId,
    pub(crate) name: String,
    pub(crate) kind: ParticipantKind,
    pub(crate) implements: BTreeSet<ApiId>,
    pub(crate) uses: BTreeMap<ApiId, InteractionSelection>,
    pub(crate) resources: BTreeMap<ResourceName, ResourceDefinition>,
    pub(crate) config: BTreeMap<String, ConfigFieldDefinition>,
    pub(crate) companion: Option<CompanionDefinition>,
}

/// One configuration value a participant reads from Trellis.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigFieldDefinition {
    /// Human-facing title and description.
    pub docs: Documentation,
    /// Type every stored value must satisfy.
    pub ty: TypeExpression,
    /// Value used when none is stored; a field without one is required.
    pub default: Option<serde_json::Value>,
    /// Write-only: administrators set it, only the participant reads it.
    pub secret: bool,
    /// Read only when the participant connects, never applied live.
    pub restart: bool,
}

impl ParticipantDefinition {
    /// Return the qualified participant identity.
    pub fn identity(&self) -> &ParticipantId {
        &self.identity
    }
    /// Return its lexical name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Return its participant kind.
    pub fn kind(&self) -> ParticipantKind {
        self.kind
    }
    /// Return wholly implemented APIs.
    pub fn implements(&self) -> &BTreeSet<ApiId> {
        &self.implements
    }
    /// Return exact selected interactions.
    pub fn uses(&self) -> &BTreeMap<ApiId, InteractionSelection> {
        &self.uses
    }
    /// Return participant resources.
    pub fn resources(&self) -> &BTreeMap<ResourceName, ResourceDefinition> {
        &self.resources
    }
    /// Return the declared configuration fields, keyed by name.
    pub fn config(&self) -> &BTreeMap<String, ConfigFieldDefinition> {
        &self.config
    }
    /// Return the optional device companion.
    pub fn companion(&self) -> Option<&CompanionDefinition> {
        self.companion.as_ref()
    }
}

/// Participant kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParticipantKind {
    /// Service process.
    Service,
    /// Native device process.
    Device,
}

/// Application credential flow described by source-owned request metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppKind {
    /// Browser application.
    Browser,
    /// Native application or headless companion.
    Native,
}

/// Developer request and local encoding metadata, never a deployed participant.
#[derive(Clone, Debug)]
pub struct AppRequestDefinition {
    pub(crate) identity: AppRequestId,
    pub(crate) name: String,
    pub(crate) kind: AppKind,
    pub(crate) uses: BTreeMap<ApiId, InteractionSelection>,
    pub(crate) states: BTreeMap<ResourceName, ResourceDefinition>,
    pub(crate) config: BTreeMap<String, ConfigFieldDefinition>,
}

impl AppRequestDefinition {
    /// Return the source-local request identity, not an OAuth client identifier.
    pub fn identity(&self) -> &AppRequestId {
        &self.identity
    }
    /// Return the lexical request name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Return the application flow kind.
    pub fn kind(&self) -> AppKind {
        self.kind
    }
    /// Return the selected whole capabilities and their generated callable surfaces.
    pub fn uses(&self) -> &BTreeMap<ApiId, InteractionSelection> {
        &self.uses
    }
    /// Return local State codecs; these are not provisioned resources.
    pub fn states(&self) -> &BTreeMap<ResourceName, ResourceDefinition> {
        &self.states
    }
    /// Return the declared public configuration fields, keyed by name.
    pub fn config(&self) -> &BTreeMap<String, ConfigFieldDefinition> {
        &self.config
    }
}

/// Exact interaction selections for one API.
#[derive(Clone, Debug)]
pub struct InteractionSelection {
    /// API containing the selected actions.
    pub api: ApiId,
    /// Selected API actions.
    pub actions: BTreeSet<ActionSelection>,
    /// Whole capabilities required for readiness.
    pub required_capabilities: BTreeSet<CapabilityId>,
    /// Whole capabilities requested only when available and approved.
    pub optional_capabilities: BTreeSet<CapabilityId>,
}

/// Whole capability requests and the digest of source-owned deployment requirements.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParticipantNeeds {
    pub(crate) digest: String,
    pub(crate) required_capabilities: BTreeSet<CapabilityId>,
    pub(crate) optional_capabilities: BTreeSet<CapabilityId>,
    /// Optional capability alternatives per selected action.
    ///
    /// An action that any non-optional path covers has no entry, because it is
    /// required. Otherwise the action is reachable only through the listed
    /// optional capabilities, which are alternatives: any one of them being
    /// granted makes the action callable.
    pub(crate) optional_action_capabilities:
        BTreeMap<(ApiId, ActionSelection), BTreeSet<CapabilityId>>,
}

impl ParticipantNeeds {
    /// Return the semantic needs digest.
    pub fn digest(&self) -> &str {
        &self.digest
    }
    /// Return whole capabilities required for readiness.
    pub fn required_capabilities(&self) -> &BTreeSet<CapabilityId> {
        &self.required_capabilities
    }
    /// Return whole capabilities requested only when available and approved.
    pub fn optional_capabilities(&self) -> &BTreeSet<CapabilityId> {
        &self.optional_capabilities
    }

    /// Return optional capability alternatives keyed by selected action.
    ///
    /// Actions absent from this map are not gated on optional capabilities.
    pub fn optional_action_capabilities(
        &self,
    ) -> &BTreeMap<(ApiId, ActionSelection), BTreeSet<CapabilityId>> {
        &self.optional_action_capabilities
    }
}

/// A device's single nested application request.
#[derive(Clone, Debug)]
pub struct CompanionDefinition {
    /// Nested request metadata identity, never a provisioned principal.
    pub request: AppRequestId,
    /// Whether the companion may be unavailable.
    pub optional: bool,
}

/// Retry behavior.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    /// Total delivery attempts.
    pub attempts: u32,
    /// Delay after each failed nonfinal attempt, in milliseconds.
    pub backoff_ms: Vec<u64>,
}

/// Queue key policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyConcurrencyPolicy {
    /// Queue work sharing the key.
    Queue,
    /// Reject concurrent work sharing the key.
    Reject,
    /// Supersede older work sharing the key.
    Supersede,
}

/// Compiled queue key path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyConcurrency {
    /// Ordered required scalar payload path.
    pub path: Vec<String>,
    /// Concurrency policy for equal extracted keys.
    pub policy: KeyConcurrencyPolicy,
}

/// Historic wire representation.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoricRepresentation {
    /// Positive historical representation version.
    pub version: u32,
    /// Historical schema decoded before application migration.
    pub ty: TypeRef,
}

/// Consumer replay starting position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Replay {
    /// Consume only events published after consumer creation.
    New,
    /// Consume all retained events.
    All,
}

/// Cadence of a scheduled Job resource.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum JobScheduleCadence {
    /// Standard 5-field cron expression evaluated in an IANA timezone.
    Cron {
        /// 5-field cron expression (`minute hour dom month dow`).
        expression: String,
        /// IANA timezone identifier (defaults to `"UTC"`).
        timezone: String,
    },
    /// Fixed interval in milliseconds (minimum `1_000` ms).
    Every {
        /// Interval between runs in milliseconds.
        interval_ms: u64,
    },
}

/// Overlap behavior when a scheduled tick arrives while the previous scheduled
/// run is still pending or running.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JobScheduleOverlap {
    /// Skip the tick if a previous scheduled run is still active.
    #[default]
    Skip,
    /// Enqueue the new scheduled run anyway.
    Queue,
}

/// Misfire behavior when ticks were missed while the server or deployment was down.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JobScheduleMisfire {
    /// Skip all missed ticks and advance to the next future tick.
    #[default]
    Skip,
    /// Enqueue at most one catch-up run for the latest missed tick.
    Coalesce,
}

/// Authored recurring schedule on a `job` resource.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSchedule {
    /// Cron or fixed-interval cadence.
    pub cadence: JobScheduleCadence,
    /// Overlap policy (`skip` default or `queue`).
    pub overlap: JobScheduleOverlap,
    /// Misfire policy (`skip` default or `coalesce`).
    pub misfire: JobScheduleMisfire,
    /// Optional compile-time-validated static payload literal for scheduled ticks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

/// Kind-specific participant resource.
#[derive(Clone, Debug)]
pub enum ResourceDefinition {
    /// Single typed State value.
    State {
        /// Whether resource availability is optional.
        optional: bool,
        /// Presentation metadata.
        docs: Documentation,
        /// Current value schema.
        schema: TypeRef,
        /// Current representation version.
        version: u32,
        /// Explicit historical representations accepted by application migration handlers.
        accepts: Vec<HistoricRepresentation>,
    },
    /// Typed versioned key-value resource.
    Kv {
        /// Whether resource availability is optional.
        optional: bool,
        /// Presentation metadata.
        docs: Documentation,
        /// Current value schema.
        schema: TypeRef,
        /// Current representation version.
        version: u32,
        /// Explicit historical representations accepted by application migration handlers.
        accepts: Vec<HistoricRepresentation>,
        /// Desired retained value revisions per key.
        history: u64,
        /// Desired retention in milliseconds, where zero means forever.
        ttl_ms: u64,
        /// Optional desired maximum value size in bytes.
        desired_max_value: Option<u64>,
    },
    /// Raw object Store resource.
    Store {
        /// Whether resource availability is optional.
        optional: bool,
        /// Presentation metadata.
        docs: Documentation,
        /// Desired retention in milliseconds, where zero means forever.
        ttl_ms: u64,
        /// Optional desired maximum object size in bytes.
        desired_max_object: Option<u64>,
        /// Optional desired maximum total size in bytes.
        desired_max_total: Option<u64>,
    },
    /// Private typed Job queue.
    Job {
        /// Whether resource availability is optional.
        optional: bool,
        /// Presentation metadata.
        docs: Documentation,
        /// Job payload schema (`None` only for scheduled jobs with an empty unit payload).
        payload: Option<TypeRef>,
        /// Optional completion schema.
        result: Option<TypeRef>,
        /// Optional progress/update schema.
        update: Option<TypeRef>,
        /// Optional creation-relative deadline in milliseconds.
        deadline_ms: Option<u64>,
        /// Optional authored retry override.
        retry: Option<RetryPolicy>,
        /// Optional typed key concurrency policy.
        key_concurrency: Option<KeyConcurrency>,
        /// Optional server-owned recurring schedule.
        schedule: Option<Box<JobSchedule>>,
    },
    /// Explicit durable Event consumer.
    Consumer {
        /// Whether resource availability is optional.
        optional: bool,
        /// Presentation metadata.
        docs: Documentation,
        /// Exact selected Event identities.
        events: BTreeSet<(ApiId, String)>,
        /// Local handler concurrency.
        concurrency: u32,
        /// Initial replay position.
        replay: Replay,
        /// Optional authored retry override.
        retry: Option<RetryPolicy>,
    },
    /// HTTP webhook endpoint Trellis serves and verifies for the service.
    Webhook {
        /// Presentation metadata.
        docs: Documentation,
        /// Everything about the endpoint except its presentation.
        endpoint: Box<WebhookDefinition>,
    },
}

/// When Trellis answers a webhook sender.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WebhookMode {
    /// Store the request, answer at once, and verify afterwards.
    Async,
    /// Verify first and answer only after the request is recorded.
    Sync,
}

/// Compiled webhook endpoint declaration.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookDefinition {
    /// When Trellis answers the sender.
    pub mode: WebhookMode,
    /// Accepted HTTP methods, uppercase and sorted.
    pub methods: Vec<String>,
    /// Standard verifiers in declared order. Empty only with `decide`.
    pub verifiers: Vec<WebhookVerifier>,
    /// Whether the service's decide handler runs, and its authored deadline.
    pub decide: Option<WebhookDecide>,
    /// Status answered for an accepted request.
    pub status: u16,
    /// Content encodings Trellis decodes before verifying.
    pub content_encodings: Vec<String>,
    /// Template locating the sender's delivery ID.
    pub dedupe: Option<String>,
    /// Local handler concurrency of the endpoint's consumer.
    pub concurrency: u32,
    /// Optional retry override of the endpoint's consumer.
    pub retry: Option<RetryPolicy>,
    /// The service's default body size limit in bytes.
    pub max_body: Option<u64>,
    /// The service's default dedupe window in milliseconds.
    pub dedupe_window_ms: Option<u64>,
    /// The service's default secret change overlap in milliseconds.
    pub rotation_overlap_ms: Option<u64>,
}

/// The service's decide handler declaration.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookDecide {
    /// Authored deadline in milliseconds, or the mode's runtime default.
    pub deadline_ms: Option<u64>,
}

/// Where a signature or timestamp is read from.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookHeaderItem {
    /// Header name.
    pub header: String,
    /// Optional item separator within each header value.
    pub separator: Option<String>,
    /// Optional prefix selecting and stripped from each item.
    pub prefix: Option<String>,
}

/// A standard webhook verifier.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum WebhookVerifier {
    /// HMAC signature over a template of the request.
    Hmac(Box<WebhookHmac>),
    /// A header value or query parameter equal to a secret.
    Token {
        /// Secret setting holding the token.
        secret: String,
        /// Header carrying the token, when not a query parameter.
        header: Option<String>,
        /// Query parameter carrying the token, when not a header.
        query: Option<String>,
        /// Prefix removed from the header value before comparing.
        prefix: Option<String>,
    },
    /// HTTP Basic credentials.
    Basic {
        /// String setting holding the username.
        username: String,
        /// Secret setting holding the password.
        password: String,
    },
    /// Client address within the CIDR ranges of a `list<string>` setting.
    Address {
        /// Setting holding the ranges.
        ranges: String,
    },
    /// The endpoint checks nothing.
    None,
}

/// An `hmac` verifier's configuration.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookHmac {
    /// Secret setting holding the key.
    pub key: String,
    /// Prefix removed from the secret before decoding.
    pub key_prefix: Option<String>,
    /// `text`, `hex`, `base64`, or `base64url`.
    pub key_encoding: String,
    /// `sha1`, `sha256`, or `sha512`.
    pub algorithm: String,
    /// Template of the signed bytes.
    pub signed: String,
    /// Where signatures are read.
    pub signature: WebhookHeaderItem,
    /// `hex`, `base64`, or `base64url`.
    pub signature_encoding: String,
    /// Optional signed timestamp.
    pub timestamp: Option<WebhookTimestamp>,
}

/// A signed timestamp's location, format, and tolerance.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookTimestamp {
    /// Where the timestamp is read.
    pub location: WebhookHeaderItem,
    /// `unix_seconds`, `unix_millis`, or `rfc3339`.
    pub format: String,
    /// Allowed distance from the receive time in milliseconds.
    pub tolerance_ms: u64,
}

impl ResourceDefinition {
    /// Return whether the resource may be absent at runtime.
    pub fn optional(&self) -> bool {
        match self {
            Self::State { optional, .. }
            | Self::Kv { optional, .. }
            | Self::Store { optional, .. }
            | Self::Job { optional, .. }
            | Self::Consumer { optional, .. } => *optional,
            Self::Webhook { .. } => false,
        }
    }
}
