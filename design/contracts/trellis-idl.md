# Trellis IDL

## Purpose

Trellis IDL is the declarative source language for APIs and deployable
participants. `trellis-idl` parses explicitly listed source files, resolves the
locked package graph, builds the native semantic model, prints canonical source,
checks selected-surface compatibility, and projects generated SDK descriptors.
Rust and TypeScript are generated targets, not authoring languages.

## Package manifest and imports

```toml
[package]
name = "acme-orders"
workspace = "ghcr.io/acme"
version = "2.3.1"

[sources]
types = "types.trellis"
orders = "orders.trellis"

[dependencies]
trellis = { package = "trellis", version = "0.100.0" }
common = { package = "acme-common", workspace = "ghcr.io/acme", version = "^1.4" }

[generate.rust]
output = "trellis"

[generate.typescript]
output = "packages/trellis"
```

Generation targets are selected explicitly: a configured `[generate.rust]` or
`[generate.typescript]` emits that package even when the project root has no
matching toolchain file, so an app authored in one language can emit a
projection in the other (for example a TypeScript app participant that needs a
Rust crate for a Rust test harness). Explicit configuration selects only the named
outputs, even if another toolchain file exists. With no target configured, a single
detected language defaults to `trellis`; multiple targets require explicit
`output` paths.

Package names are lower-case ASCII identifiers with hyphens. A package's full
identity is its workspace, the registry location it is published from,
followed by its name: `ghcr.io/acme/acme-orders`. A package that declares no
`workspace` gets `localhost`, which can be installed from source but never
published; the built-in `trellis` package has no workspace, and its name is
reserved in every workspace. [workspaces.md](./workspaces.md) covers
identity, ownership, and the ID forms. The package's identity is the first
part of every ID it defines and is covered by its semantic digest.

Sources are explicit regular files beneath the package root after canonical
path resolution. Source and direct-dependency aliases share one namespace.
Local dependencies use `{ package, path }`, and take their identity from their
own `trellis.toml`; registry dependencies use `{ package, workspace, version }`,
with no workspace only for `trellis`. Two dependencies are the same package
only when workspace and name both match, so a package may depend on another
of the same name in a different workspace under its own alias. Published
packages freeze identities and never contain filesystem paths.

Imports are explicit per file:

```trellis
import { Order, OrderId } from types;
import { Telemetry as telemetry } from common;
```

Only same-file declarations and explicit imports are visible. Local source
cycles are allowed; package dependency cycles, wildcard/transitive lookup,
suffix matching, escaping paths, duplicate canonical files, and multiple
versions of one package identity in a resolved graph are errors.

`trellis.lock` format 1 keys each package by its full identity and records
exact versions, semantic and distribution digests, direct edges by full
identity, and acquisition locations; a registry package records the workspace
it was pulled from, which is always its own (the built-in package's is
`ghcr.io/oats-center`). `install` preserves valid locked choices; `update`
deliberately resolves; `generate` uses the exact lock/cache without upgrading.
A `trellis` dependency that the CLI's own build of the built-in package
satisfies is taken from that build: it is byte for byte the release published
at `ghcr.io/oats-center/trellis`, so the CLI locks and caches it without
downloading it.

## APIs and participants

```trellis
model CreateOrderRequest { customerId: string; }
model CreateOrderResponse { orderId: string; customerId: string; }

api orders@v1 {
  title "Orders";
  description "Order creation.";
  rpc Create { input CreateOrderRequest; output CreateOrderResponse; }
  roles {
    role creator {
      title "Create orders";
      description "Create an order for a customer.";
      grants "New orders enter the customer's workflow.";
      allows { rpc Create; }
    }
  }
}

service OrdersService { implements orders; }
app OrdersCaller { use orders { required role creator; } }
```

The authored API lineage token (`orders`) is lowercase alphanumeric and is used
unchanged in IDL references and generated API paths. Generated language symbols
may use PascalCase names such as `Orders`.

API bodies contain title, description, optional human version, named RPC,
Operation, Event, Broadcast, and Live declarations, API-scoped named errors, and one
roles block. Action names are exact unquoted identifiers or dot paths.
Inputs, outputs, progress, events, and error payloads reference top-level types.
Error payloads must resolve to a model and cannot declare the reserved Trellis
error envelope fields (`id`, `type`, `message`, `context`, `traceId`).
There is no `rpc internal`, `EventClass`, per-action version, general transfer
block, participant-local schema, or API State.

A Live action may declare `delivery ordered;`, `delivery latest;` or
`delivery best_effort;`. Omission means ordered. Canonical IDL omits the
default and preserves the delivery policy in the API and selected surface
digests. Key selection and replacement across multiple entities belong to the
application. Changing the mode on an existing action is incompatible. Declare a
separate action to offer a different guarantee. See
[Live delivery under pressure](../core/live-observation-sessions.md#delivery-under-pressure).

A `///` comment directly above a model, field, enum, type alias, or action is
its description. Descriptions are presentation: they appear in the presentation
canonical IDL, in Auth's `Apis.Get` action schemas, in the Console's API
pages, and in generated code, and never in the semantic digest, validators, or
compatibility. Plain `//` comments are dropped. APIs, capabilities, and groups
keep their `title` and `description` statements.

Generated Rust and TypeScript carry this text as Rustdoc and JSDoc, so editors
show it. Model types and fields, enums, aliases, API modules or the `API`
descriptor, action descriptors, Rust client methods and provider registrations,
TypeScript action descriptor properties, settings fields, and optional
capability availability flags each get the authored text, followed by what the
IDL states about the item: whether a field is optional or nullable, its
declared length, range, or item-count limits, an RPC's pagination, an action's
declared errors, and the capabilities that allow each direction with their
title and description. Generators treat the text as plain text: Rust escapes
Markdown so rustdoc shows it literally (bare URLs become autolinks), and
TypeScript escapes `*/` and `@`. TypeScript's flat client and provider methods
(`client.ordersCreate`, `service.handleOrdersCreate`, `publish…`, `on…`) get
the same text as the action descriptor. The SDK builds those names with key
remapping, which drops JSDoc, so each generated participant and app request
also carries a type-only member map keyed by the final method names
(`__runtimeTypes.methods`), and the facade types intersect it back in. Its
members are `unknown`, so the intersection leaves every method's signature
unchanged. Actions with no documentation get no member.

```trellis
/// An order a customer placed.
model Order {
  /// When the customer placed it.
  placedAt: timestamp;
}

api orders@v1 {
  /// Look up one order.
  rpc Get { input OrderRequest; output Order; }
}
```

Transfers are member flags, not a block. An RPC's `download;` lets its response
carry a receive grant. An Operation's `upload;` accepts caller bytes that the
runtime durably stages before the handler reads them, so a recovered execution
can read them again. An Operation's `stream;` accepts caller bytes that go
directly to its running handler: nothing is staged, and the bytes cannot be
replayed, so an interrupted `stream` Operation fails and its caller starts a
new one. `upload` and `stream` are mutually exclusive; both use the same caller
helpers and wire protocol. See
[Files Transfer Patterns](../core/files-transfer-patterns.md).

Deployable participants are `service` and `device`. The `app` and `agent`
declarations describe application requests, not installable principals. `app`
declares a browser app: it signs in with a redirect back to its web origin.
`agent` declares a native app, such as a desktop, mobile, or command-line tool:
it signs in with OAuth Device Code through `NativeOAuthClient` and connects with
`connectNativeClient`. The two differ only in that kind; `use` blocks,
capabilities, consent, State and `config` behave the same.

```trellis
app OrdersWeb { use orders { required role viewer; } }
agent OrdersTool { use orders { required role creator; } }
```

The kind is part of the request's canonical source (`app` or `agent`), so it
reaches the package digest and package evidence: changing a request between
`app` and `agent` changes its package's digest, as any other semantic edit
does. Generated descriptors carry it as `kind: "browser"` or `kind: "native"`
(Rust `AppKind::Browser` or `AppKind::Native`). Auth checks it where a request
meets a registration: Device Code sign-in needs a native OAuth client, and
attaching an app's settings to a client needs the client's kind to match the
declaration. `native app X` is not a declaration; the parser points at `agent`.
A device may contain one named `app` or `agent` companion request. Only
service/device participants implement APIs.

### API roles

An API declares one `roles` block. Each `role` has a unique identifier, title,
description and a nonempty set of actions or included roles. An optional
`grants` statement supplies the consent wording. It defaults to the description.
The reserved `public` declaration is distinct from assignable roles.

```trellis
roles {
  role viewer { title "Viewer"; description "See orders."; allows { rpc Get; } }
  role editor {
    title "Editor";
    description "See and change orders.";
    includes viewer;
    allows { rpc Update; }
  }
}
```

In a `use` block, `required role viewer;` gates readiness and `role editor;`
is optional. Services, devices, apps and agents select roles by name. A
role can include others from the same API. Includes are resolved in dependency
order, deduplicating shared descendants and rejecting cycles. An editor can
fulfil a viewer request. A viewer request selects only viewer actions.

The compiler checks the selection keyword against the API declaration, including
for imported APIs. Use `role` for roles and `group` for legacy capability groups.
The built-in `trellis` package publishes platform roles as groups and accepts
both spellings for those groups.

The compiler lowers the role to a v1 group with the role's public name.
A private member named `.role.<name>` carries the complete set of actions so an
HTTP key can approve the role as a unit. The group also holds each inherited
member so that a caller can delegate a narrower role. Participant selections, administrative grants,
custom roles and OAuth approval target the public role. Signed authority
uses the existing action and capability machinery. Canonical API source preserves the role declarations.
Installation-defined custom roles bundle selections across APIs.

### Previously published contracts

The existing `capabilities` block and its selections remain supported for
published packages. An API cannot mix the two declaration blocks.
Switching a protected API to roles requires force replacement even if its
actions stay identical. Old group names receive fresh identities and app
preapprovals for retired names are cleared.
`use Api;` selects nothing. A legacy use body selects whole capabilities:
`required capability read;` is required; `capability export;` is optional.
Duplicate requests normalize deterministically, and required wins over optional.
Unknown authored capability references are compile errors. Generated callable
surfaces are the union of the selected capabilities' actions; unrelated
capabilities do not become requirements merely because they overlap those
actions. Operation selections include the operation lifecycle and signals.

Capabilities are named `area.action`, such as `sessions.read` or
`users.manage`. The action may itself be dotted (`activation.confirmations.read`);
the first part is always the area that Console groups capabilities under. The ID is the API's prefix and that name,
`trellis.auth.v1:sessions.read`. Administrative Auth RPCs are allowed by
administrative capabilities, declared with the `administrative;` marker. Only
the built-in `trellis` package may use it, and Auth refuses any other API in
the `trellis.` namespace. Own-authority and own-session maintenance are fixed
session rights, not ordinary capability requests.

Every authored capability has a `title`, a `description`, and `grants`: what
holding it lets the holder do, shown when a user consents. A user approves that
`grants` statement, and authors keep it honest. Auth owns each capability's
consent revision and advances it when an accepted API changes the `grants`
text; a user's approval then no longer covers the capability until they approve
again. Other compatible changes, including adding actions to `allows`, reach
approved apps within the same API version; a change that breaks what users
agreed to belongs in a new API major version. Authors declare no revision
counter. API generation, accepted revision, consent revisions, and
action/membership introduction revisions are Auth-owned acceptance metadata.

A group is a developer-defined bundle of an API's capabilities. It is granted,
assigned to roles, mapped from identity providers, requested by participants,
and consented to exactly like a capability, and it stands for its members:

```trellis
capabilities {
  capability orders.read { ... }
  capability orders.cancel { ... }
  group support {
    title "Support";
    description "Look up and cancel customer orders.";
    grants "Can see and cancel any order.";
    capability orders.read;
    capability orders.cancel;
  }
}
service Desk { use orders { required group support; } }
```

A group's ID is the API prefix and its one-word name,
`acme.orders.v1:support`; `public` is reserved for the public capability. It
needs a title, description, grants, and at least one member, and lists only
capabilities of the same API. Groups are part of the API's meaning, so they are in both canonical
forms and change its digest. Whoever holds a group through a grant, role, or
mapping holds its current members, so a membership change reaches them at once.
Approval of a group covers its `grants` text, exactly as for a capability: an
approved app gets the group's current members, including new ones, until the
group's `grants` text changes and the user must approve again. A member's own
`grants` change does not reopen an approved group. A group containing an administrative capability is
administrative.

Resource headers are `state`, `kv`, `store`, `job`, or `consumer`, optionally
followed by `optional`, then a local name. Bodies require nonempty `title` and
`description`. State is one value and has no TTL. Store is raw bytes. Consumer
authoring has events, concurrency, replay, and retry—never ordering, ack-wait,
max-delivery, or DLQ switches. Job progress, logs, and dead lifecycle are always
available rather than feature flags.

A `config NAME { ... }` member declares one setting Trellis keeps for the
participant or app request. Each has a lowerCamelCase name, nonempty `title` and `description`, a `type`
expression, and optionally a `default` (any JSON literal—scalar, list, or object—validated against the field's schema), `secret`, and `restart`.
A field without a default is required, except that a field whose type allows
null, directly or through aliases, defaults to null; an app's fields need
defaults. A default must satisfy the field's JSON Schema, the same one Auth
checks writes against, with named types resolved across packages. Only services may declare `secret`, and
a secret's only possible default is null, so an optional secret has a nullable
type. An app
request with settings gains a required `trellis.auth.v1:config.readApp`
selection and needs a direct dependency on the `trellis` package. Type, default, `secret`, and `restart` are part
of the participant digest; title and description are not. See
[service configuration](../core/config-patterns.md).

Application requests may declare local typed State codecs, but cannot own KV,
Store, Job, or Consumer resources. A State declaration grants no implicit
Get/Put/Delete authority: the application must request the appropriate State
capabilities explicitly. Deployable resources remain principal-owned.

Built-in capability selections follow the same rule. State `read`, `write`, and
`delete` select Get, Put, and Delete independently. A Jobs `query` selection
exposes Query, not job inspection, cancellation, or dead-letter replay. Health
`observeStatusChanges` selects event consumption, not publication; provider publication
and Consumer delivery reporting are runtime responsibilities rather than caller
capabilities.

A participant declaring a Consumer requires a direct dependency on the `trellis`
source package containing `trellis.events@v1`. The author chooses and locks that
package version; the compiler rejects a missing dependency or a selected package
without the Events API before runtime binding resolution.

Job resources may declare a positive creation-relative `deadline` and a `retry`
block with positive total `attempts` and exactly `attempts - 1` positive,
ordered `backoff` durations. `attempts 1` requires `backoff []`. Omitting retry
uses five deliveries with `[5s, 30s, 2m, 10m]`; omitting deadline declares no
deadline.

### Broadcasts

Declare a Broadcast when everyone allowed to subscribe may receive every future
reading, and a missed reading can be replaced by a later one. For example, a
depot wallboard can display positions from multiple vehicles.

```trellis
broadcast Position { payload Sample; }
```

Grant each direction in the appropriate role with
`allows { publish broadcast Position; }` or
`allows { subscribe broadcast Position; }`. Each Broadcast has a payload only.
The compiler preserves its kind in canonical source and compatibility checks.
It shares the Event publication permission namespace, so the same API cannot
also declare an Event named `Position`. A Broadcast cannot source a durable
consumer or customer hook. Use an Event if missing a publication would lose a
business fact.

## HTTP declarations and customer hooks

A package may declare a separate [HTTP API](../core/http-bridge.md).
Its locked imports select native RPCs, Operations and Event exports.
`trellis openapi <name>` renders the HTTP declaration. Installation,
publication and credential approval are separate changes.

A native `hook Changes { input Filter; event Changed; }` generates
`AuthorizeSubscriptionChanges` and `AuthorizeDeliveryChanges` as provider
RPCs. The compiler lowers the two decisions before normal codec and service
generation. The subscription decision returns `allow` and mandatory
`constraints`. The delivery decision returns `deliver`. Use
`allows { hook Changes; }` for management. It grants neither RPC invocation
nor native subscription. A verified platform dispatcher invokes the handlers.
See [outgoing webhooks](../core/outgoing-webhooks.md).

## Types and wire codecs

Top-level declarations are models, enums, named scalar aliases, and API-scoped
errors. Model fields use lower camel case and may be optional with `?`.
Supported composition is named references, `list<T>`, `map<T>` (or `map<string, T>`), and `T | null`.
There are no general unions/generics, defaults, duration payload type, patterns,
or arbitrary string formats; a UUID or email is a `string`. `CursorQuery` and `CursorPage<T>`
are the only reserved finite generic forms.

Scalars are `string`, `bool`, `int32`, `uint32`, `int64`, `uint64`, `number`,
`bytes`, `timestamp`, `ulid`, `bare_ulid`, and `json`. `json` is any JSON value (object,
array, string, number, bool, or null) carried unchecked: its schema accepts
anything, it takes no constraints, and it cannot be an event parameter or job
key. An optional `json` field distinguishes absent from a present `null`. Constraints are `min_length`, `max_length`,
`min`, `max`, `min_items`, and `max_items`. Constraints may be written either on
a package-level named type alias or inline on a field or type expression (and
alias compatibility compares structurally through aliases). Both SDKs enforce them, so handlers never see an
out-of-bounds input and a violation is `ValidationError`: generated TypeScript
codecs check declared limits when decoding and encoding (a provider rejects the
request before its handler runs, and a caller refuses to send it), and Rust
providers check RPC and operation inputs against the contract's JSON Schema.
String lengths count Unicode code points. Durations in resource/retry config
use integer `ms`, `s`, `m`, `h`, or `d`; capacities use `B`, `KiB`, `MiB`, or
`GiB`.

On JSON wires, 64-bit integers are canonical decimal strings, bytes are padded
standard base64, timestamps decode RFC3339 (except leap seconds) and emit
canonical UTC RFC3339, and models are open to unknown fields. A `ulid` is an
ID Trellis or its SDKs make: the one- or two-letter prefix naming its kind,
then an uppercase canonical ULID (`U01J...` for a user, `IK01J...` for an
idempotency key), matching `^[A-Z]{1,2}[0-7][0-9A-HJKMNP-TV-Z]{25}$`. The type
requires a prefix but not a particular kind; a provider that takes an ID of one
kind checks it with the shared ID parser, which accepts only that kind's prefix
followed by a ULID. A `bare_ulid` is an uppercase canonical ULID with no
prefix, for an ID a service makes for its own records; Trellis never makes one,
and neither type takes the other's values. Optional absence and nullable `null` are different. Enums retain an
unknown-symbol arm.

## Canonicalization and evidence

Canonical source has presentation-preserving and semantic modes using the same
parser. A canonical compilation unit may include frozen `package` and
`dependency` prelude declarations. Semantic mode removes nonsemantic metadata
and source-layout choices while retaining package/dependency identity,
capability consent text, capability allows, and machine declarations.

The package digest is base64url SHA-256 of semantic canonical UTF-8 source.
Package evidence contains the complete dependency closure exactly once with
presentation canonical source. The server independently resolves it and rejects
missing/extra packages, cycles, edge/version mismatches, or digest mismatches.
Successful compilations may be reused from a bounded process-local cache only
for identical complete evidence, including presentation source and dependencies;
a claimed semantic digest alone is not a cache key. This reuses immutable
compiler output, never policy, resource eligibility, or authorization decisions.
Generated Rust constructors and runtime descriptors are compiler output, not
contract-as-code builders.

### Server-side resolution

Auth can also build the evidence itself from a root package's own files
(`Auth.Packages.Resolve`), so a client holding only a service's IDL never builds
the closure. The client sends the root's `trellis.toml` and `.trellis` files.
A listed source is matched to a file by its path relative to the manifest, or
by file name when exactly one file has it. Without a manifest the client gives
the package name (or full identity) and version, every `.trellis` file is a
source named after its file, and each import from outside the package names the
package of that name;
an import naming no package Auth holds or was given is reported, since only
the package's own manifest can say what it is.

Each dependency is satisfied by full identity and version requirement from
three places: packages the client supplies with the request (each its own
manifest and files), the built-in `trellis` package the server ships, and the
packages in every installed participant's stored evidence. A registry
dependency names its identity. A path dependency or a manifest-less import
names only a package: it means the one supplied package of that name, and
otherwise the `localhost` package of that name or the built-in `trellis`. A path dependency has no
requirement, so any version matches. A supplied package wins; otherwise the
highest matching version does, the built-in copy on a tie, and the result
names the other versions that also matched. A held package's own dependencies
are exact, so choosing it pins them, and resolution repeats until the choices
settle. Nothing is fetched from a registry: a dependency nothing satisfies is
returned by name, requirements, dependents, and the versions that do not
match, for the client to supply. Resolution writes nothing, and the evidence it
returns is checked again by `Deployments.Create` like any other.

A published release is the other way to hand Auth a build.
`Auth.Packages.Pull` takes the package's full identity, fetches the release
from its own workspace, and accepts it only when it declares that identity. It
offers the resolver only the release, the built-in `trellis` package the
server ships, and the exact packages its frozen resolution names, each pulled
from its own recorded workspace by its recorded manifest digest, so the frozen
resolution is the resolution; the compiled digests must equal the recorded
ones. The format checks (normalized tar, exact file set, canonical config and
resolution) live in `trellis_idl::distribution`, shared by the CLI's
`add`/`publish` and Auth.

Published OCI source bundles contain the manifest, listed source, and frozen
resolution metadata—not canonical API JSON. Their config names the package by
full identity.

Generated evidence names every package and every dependency edge by full
identity: the evidence root, each package entry, and each canonical
`dependency` line. The offline evidence compiler resolves by those identities,
so two packages of the same name in one graph stay apart; the import aliases
in canonical source are positional (`d0`, `d1`). Generated implementations are
disposable build/release artifacts, not committed source; run generation before
building local consumers and package generated code when distributing them.

Both generators use the same graph of reachable APIs and types. Generated
code supplies contract-specific types, descriptors and adapters. The SDK
owns reusable execution logic. TypeScript exports each model codec as an
independent, side-effect-free initializer so bundlers can discard unused
models when consumers import a named codec from the types subpath.

## Pagination

A paginated RPC has optional `page: CursorQuery` input and returns
`CursorPage<Row>` directly. `page` is always present; only absent `nextCursor`
means completion. Empty pages may continue. Cursors are opaque, filter/scope
bound continuation positions, not authority or snapshot tokens. Services own
their default and maximum limits and reauthorize each page.
