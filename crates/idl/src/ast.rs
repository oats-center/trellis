use std::{collections::BTreeMap, ops::Range, path::PathBuf};

#[derive(Clone, Debug)]
pub(crate) struct Spanned<T> {
    pub value: T,
    pub source: usize,
    pub span: Range<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct ParsedSource {
    pub alias: String,
    pub path: PathBuf,
    pub text: String,
    pub imports: BTreeMap<String, Import>,
    pub declarations: Vec<Spanned<Declaration>>,
    pub prelude: Prelude,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Prelude {
    pub package: Option<String>,
    pub dependencies: Vec<PreludeDependency>,
}

#[derive(Clone, Debug)]
pub(crate) struct PreludeDependency {
    pub alias: String,
    pub package: String,
    pub version: String,
    pub digest: String,
}

#[derive(Clone, Debug)]
pub(crate) struct Import {
    pub from: String,
    pub name: String,
    pub span: std::ops::Range<usize>,
}

#[derive(Clone, Debug)]
pub(crate) enum Declaration {
    Model(Model),
    Enum(Enum),
    Alias(Alias),
    Api(Api),
    Http(Http),
    Participant(Participant),
}

#[derive(Clone, Debug)]
pub(crate) struct Model {
    pub name: String,
    pub docs: String,
    pub fields: BTreeMap<String, Field>,
}
#[derive(Clone, Debug)]
pub(crate) struct Field {
    pub optional: bool,
    pub ty: TypeExpr,
    pub docs: String,
}
#[derive(Clone, Debug)]
pub(crate) struct Enum {
    pub name: String,
    pub docs: String,
    pub symbols: Vec<String>,
}
#[derive(Clone, Debug)]
pub(crate) struct Alias {
    pub name: String,
    pub docs: String,
    pub ty: TypeExpr,
}

#[derive(Clone, Debug)]
pub(crate) enum TypeExpr {
    Named(String),
    Primitive(String, Vec<(String, String)>),
    List(Box<TypeExpr>, Vec<(String, String)>),
    Map(Box<TypeExpr>),
    Nullable(Box<TypeExpr>),
    CursorPage(Box<TypeExpr>),
}

#[derive(Clone, Debug)]
pub(crate) struct Api {
    pub name: String,
    pub major: u32,
    pub title: String,
    pub description: String,
    pub version: Option<String>,
    pub errors: BTreeMap<String, Option<String>>,
    pub actions: Vec<Action>,
    pub hooks: BTreeMap<String, (String, String)>,
    pub capabilities: Vec<Capability>,
    pub capability_groups: Vec<CapabilityGroup>,
    pub capabilities_present: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct CapabilityGroup {
    pub name: String,
    pub title: String,
    pub description: String,
    pub grants: String,
    pub members: Vec<String>,
    pub span: Range<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct Action {
    pub kind: String,
    pub name: String,
    pub docs: String,
    pub members: BTreeMap<String, MemberValue>,
    pub span: Range<usize>,
}
#[derive(Clone, Debug)]
pub(crate) enum MemberValue {
    Name(String),
    Names(Vec<String>),
    Flag,
    Paths(Vec<Vec<String>>),
    Signals(BTreeMap<String, String>),
}

#[derive(Clone, Debug)]
pub(crate) struct Capability {
    pub name: String,
    pub public: bool,
    pub title: String,
    pub description: String,
    pub grants: String,
    pub administrative: bool,
    pub allows: Vec<Selection>,
    pub span: Range<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Selection {
    pub direction: String,
    pub kind: String,
    pub name: String,
}

#[derive(Clone, Debug)]
pub(crate) struct Participant {
    pub kind: String,
    pub name: String,
    pub implements: Vec<String>,
    pub uses: Vec<ApiUse>,
    pub resources: Vec<Resource>,
    pub config: Vec<ConfigField>,
    pub companion: Option<Box<Participant>>,
    pub optional: bool,
    pub span: Range<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct ConfigField {
    pub name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub ty: Option<TypeExpr>,
    pub default: Option<serde_json::Value>,
    pub secret: bool,
    pub restart: bool,
    pub span: Range<usize>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SelectionKind {
    Capability,
    Group,
    Role,
}

#[derive(Clone, Debug)]
pub(crate) struct ApiUse {
    pub api: String,
    pub required_capabilities: Vec<(SelectionKind, String)>,
    pub optional_capabilities: Vec<(SelectionKind, String)>,
}

#[derive(Clone, Debug)]
pub(crate) struct Resource {
    pub kind: String,
    pub name: String,
    pub optional: bool,
    pub members: BTreeMap<String, ResourceValue>,
    /// A webhook's `verify` blocks, in declared order.
    pub verifiers: Vec<Verifier>,
    pub span: Range<usize>,
}

/// One authored `verify <kind> { ... }` or `verify none;` of a webhook.
#[derive(Clone, Debug)]
pub(crate) struct Verifier {
    pub kind: String,
    pub members: BTreeMap<String, VerifierValue>,
}

/// A verifier member value: a quoted string, a bare word, a `config` setting
/// reference, a duration, or a nested block.
#[derive(Clone, Debug)]
pub(crate) enum VerifierValue {
    Text(String),
    Name(String),
    Config(String),
    Duration(u64),
    Block(BTreeMap<String, VerifierValue>),
}

#[derive(Clone, Debug)]
pub(crate) struct JobScheduleAst {
    pub cron: Option<String>,
    pub every_ms: Option<u64>,
    pub timezone: Option<String>,
    pub overlap: Option<String>,
    pub misfire: Option<String>,
    pub payload: Option<serde_json::Value>,
}

#[derive(Clone, Debug)]
pub(crate) enum ResourceValue {
    Text(String),
    Name(String),
    Integer(u64),
    Duration(u64),
    Capacity(u64),
    Names(Vec<String>),
    Accepts(Vec<(u32, String)>),
    Retry { attempts: u32, backoff_ms: Vec<u64> },
    KeyConcurrency { path: Vec<String>, policy: String },
    Schedule(Box<JobScheduleAst>),
    Decide { deadline_ms: Option<u64> },
}

#[derive(Clone, Debug)]
pub(crate) struct Http {
    pub name: String,
    pub major: u32,
    pub title: String,
    pub description: String,
    pub routes: BTreeMap<(String, String), HttpRoute>,
    pub hooks: BTreeMap<String, (bool, String)>,
}

#[derive(Clone, Debug)]
pub(crate) struct HttpRoute {
    pub kind: crate::ActionKind,
    pub target: String,
    pub status: u16,
    pub anonymous: bool,
    pub errors: BTreeMap<String, u16>,
}
