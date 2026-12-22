---
title: HTTP Bridge
description: Contract-owned REST APIs, route publication, HTTP mapping and durable Operation controls.
order: 48
---

# HTTP Bridge

**In development.** See [HTTP keys and caller authority](../auth/http-keys.md)
for authentication and [outgoing webhooks](./outgoing-webhooks.md) for
Event subscriptions and delivery.

## Purpose

An external system can read and submit data using HTTPS, JSON and a Trellis API
key. It needs no Trellis SDK or NATS connection. The same interface can be a
permanent public API or replace individual endpoints behind an existing router.
Systems can also receive matching durable Events as outgoing webhooks.
The goal is REST interoperability. Arbitrary legacy credentials, payload
transformations and exact emulation of existing applications are outside scope.

Here a [workspace](../auth/trellis-auth.md#multi-environment-workspace-tenants)
is the runtime tenant with its own NATS account. The default workspace uses
the root account. A [package workspace](../contracts/workspaces.md) identifies
a package in a registry and grants no access to a tenant.

Trellis hosts the listener. A route invokes one existing RPC or Operation over
NATS under the original caller's authority. Services keep their ordinary
handlers. A developer who needs aggregation or a different public model defines
a domain RPC in the owning project. Trellis delivers outgoing webhooks.
Services own other outbound HTTP calls. [Incoming webhooks](./webhooks.md)
retain their separate verification, retention and event delivery semantics.

| External interaction | Native contract                           | Responsibility of the runtime                                                                |
| -------------------- | ----------------------------------------- | -------------------------------------------------------------------------------------------- |
| Synchronous request  | RPC                                       | Authenticate, map the input and return a typed result.                                       |
| Long-running request | Operation                                 | Start work and route status and cancellation to its owner.                                   |
| System webhook       | Durable Event                             | Forward matching Events to an approved destination.                                          |
| Customer webhook     | Service-defined hook over a durable Event | Obtain the service's authorization at subscription and delivery time, then deliver reliably. |

## Independent workflows

| Actor                      | Action                                                    | Result                                                                                                                 |
| -------------------------- | --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Service author             | Install a provider of a native API                        | Authorized native callers can invoke it. No HTTP route or caller key is created.                                       |
| API publisher and operator | Declare, approve and mount selected actions               | HTTP routes become reachable. Publishing grants no caller access.                                                      |
| Authorized key issuer      | Issue a restricted key to a caller                        | The caller can exercise its existing rights through the selected HTTP API. No provider, deployment or package changes. |
| Webhook subscriber         | Configure a destination and filters for a published Event | Only matching, authorized deliveries go to that destination.                                                           |

For example, the [Orders walkthrough](../../docs/examples/orders/contract.trellis)
already defines `orders.Create`, the `orders.create` capability and an
`OrdersService` provider. An independently
installed HTTP declaration could import that API and add one mapping.

```trellis
http OrdersRest@v1 {
  title "Orders";
  description "Create customer orders.";
  post "/orders" {
    rpc orders.Create;
    status 201;
  }
}
```

An operator mounts it at `/api/v1` on the Trellis origin. Alice and an ERP
service account each hold `orders.create` and receive different keys. Both send
`POST /api/v1/orders` with `Authorization: Bearer <key>` and a JSON body such as
`{"customerId":"C42"}`. The provider can distinguish Alice from the importer
and must decide whether that caller may create orders for C42. A successful
reply contains the native output fields `orderId` and `customerId` with HTTP 201.

Revoking Alice's key leaves the importer's access intact. Removing the mount
stops both HTTP callers and leaves native calls intact. Replacing a provider
instance requires no key rotation. Neither caller ever receives an
`OrdersService` credential.

## Contract and installation

An HTTP API is a separately installable [native IDL](../contracts/trellis-idl.md)
declaration. It may import APIs from several packages. Resolve targets against
the locked package graph and accepted API identities. Only named routes are
exposed, even if a capability allows additional actions. A client cannot
supply the target action, NATS subject, deployment or workspace in a header.

The compiler produces the route definitions and OpenAPI document from the same
resolved models, including parameter locations, scalar encodings, JSON bodies,
security requirements, success responses, declared errors and Operation links.
An incompatible target or ambiguous mapping fails before publication. Catalog
review shows route additions, changed targets, data exposed and anonymous
access. A new route requires publication even when its target is already
authorized for native use.

### Publication lifecycle

Use the [full package identity](../contracts/trellis-api-participants.md#identity-and-evidence)
in `<package>.<HttpName>@v<major>`. For example,
`ghcr.io/acme/sales.OrdersRest@v1` identifies an HTTP declaration.
Require a title and description. Resolve the declaration kind explicitly
and reject a native API and HTTP API with the same identity in one package.
The major is independent of the URL and package release.

Trellis IDL defines the Auth catalog RPCs.
Console and CLI use them under the administrator's workspace authority.

Console treats the service package as the usual source of HTTP declarations.
Operators inspect and publish them under **HTTP APIs**. The advanced package
review accepts locked IDL evidence. **Service accounts** owns machine access
and keys. **Personal API keys** acts only as the current user.

`Auth.HttpApis.List` pages through installation summaries. Its optional
`describe` selector takes an exact API ID, generation and revision instead of a
cursor. This returns the declaration for that active installation, including
routes, anonymous access, hook kinds and permission IDs from its locked graph.
This is a guide to the declared surface. Current owner grants and consent
still determine what can be approved and used.

1. `Auth.HttpApis.Review` resolves the submitted package or registry digest
   and its locked dependencies using normal package evidence. Show the
   resolved actions, public routes, hooks, generated controls and changes
   to client-visible behavior. The package can contain only HTTP declarations.
   Its imports confer no right to replace a provider's accepted API.
2. `Auth.HttpApis.Install` accepts the reviewed definition and pins its
   graph and OpenAPI document in the tenant catalog. `Auth.HttpApis.Update`
   installs a reviewed compatible revision. Recompute the review and check
   the expected revision inside the accepting transaction. Neither RPC
   creates a deployment, publishes a route or issues a key.
3. `Auth.HttpMounts.Apply` publishes a selected revision under a unique
   mount ID (`HM`). Validate all collisions and target permissions
   before committing the switch. A failed change leaves the active revision
   intact. Existing mounts stay pinned until explicitly updated.
4. `Auth.HttpMounts.Disable` stops access through that mount. Retire an API
   with `Auth.HttpApis.Retire` after disabling its mounts and hooks. Retain
   evidence needed by outstanding work. Reinstallation assigns a new
   generation and requires fresh approvals.

Keep paths, verbs, input compatibility, promised outputs, status codes and
authorization semantics compatible within a major. Publish breaking changes
under a new major alongside the old one. A key must explicitly select the
new identity. Compile-time checks reject authored routes whose first
relative segment is `_trellis` or whose template could capture it. Check
the normalized paths again at publication.

### Origin and mounts

Initially serve every mount on the existing Trellis `http.public_origin` only.
Keep the listener's certificate, trusted proxy and authority checks. The
separate Console origin cannot serve mounts. Custom public hosts terminate
at an upstream router, which forwards to the configured Trellis authority
and rewrites the path and response links as needed. Database mount changes
cannot install certificates, introduce hostnames or change proxy trust.

For per-client limits, the router must supply a trustworthy client address
in `X-Forwarded-For`. Include the router in `http.trusted_proxies` in front
of a TLS listener or all its clients share the router's limit. In proxy
transport use the transport's `trusted_proxies` or restrict network access
to the proxy alone when the listener relies on the last forwarded address.

Reserve `/api` and its descendants permanently for the bridge. Operators
select a workspace and one literal mount segment under `/api`. Atomically
claim the normalized base path across all tenants on that origin. A future
platform route cannot claim any part of this subtree, even when the bridge
is disabled. This preserves mount URLs across
[stable upgrades](../auth/service-updates.md#built-in-services).
Check the mount's routes together with generated controls. Reject ambiguous
templates such as
`GET /orders/{id}` and `GET /orders/{number}`. Keep the previous mount active
on failure. Resolve and authenticate each HTTP/1.1 request and HTTP/2 stream
independently. Never infer a tenant from the key or a forwarded header.

Everything outside `/api` stays available to the platform. Current reservations
include the root `/` and the following first segments and their descendants.

| Owner               | Reserved paths                                                                                                             |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Runtime and Console | `/healthz`, `/readyz`, `/assets`, `/console`                                                                               |
| Discovery and Auth  | `/.well-known`, `/auth`, `/authorize`, `/token`, `/revoke`, `/device_authorization`, `/device`, `/device-enrollment`       |
| Portal and accounts | `/account`, `/consent`, `/login`, `/logout`, `/portal`, `/portal-assets`, `/portal-theme`, `/profile`, `/select-workspace` |
| Incoming webhooks   | `/webhooks`                                                                                                                |

Reject ambiguous encodings, encoded separators and dot segments before
matching. Reserve `_trellis` immediately below each mount for generated
Operation and hook controls. Use the same matcher for approval and dispatch.

An upstream router can switch a single path such as `/v1/orders` to
`/api/v1/orders` or back. Never fall through to a legacy application after
dispatch, even on timeout. Removing or disabling a route blocks new
admissions, with no implied rollback of accepted work.

### Browser access

Default to no cross-origin access, including on anonymous routes. An operator
can allow exact origins per mount. Return CORS headers only for allowed
origins, vary responses by Origin and never use Portal cookies or credentialed
CORS. Answer valid preflights locally for the matched route's methods and
approved request headers, including Authorization and Content-Type. Expose
`Location`, `Retry-After` and `Trellis-Reference` to allowed origins. Refuse disallowed cross-origin
requests before dispatch. Requests without Origin still require the route's
normal authentication. CORS never grants anonymous access.

### Authentication

Each route requires a Trellis bearer key unless explicitly published for
[anonymous access](../auth/http-keys.md#anonymous-access). Apply the
[admission rules](../auth/http-keys.md#admission-signing-and-revocation)
independently to each request, including generated controls. The provider
sees the verified caller. Never forward bearer secrets or trust caller
identity in path, query or body fields.

## Request and response mapping

Use conventions checked against the target input model. The initial
rules are deliberately small.

| HTTP source         | Mapping                                                                               |
| ------------------- | ------------------------------------------------------------------------------------- |
| Path                | Each placeholder supplies one required scalar field with the same name. Decode once.  |
| GET and DELETE      | Remaining fields come from the query. Repeated names are allowed for lists only.      |
| POST, PUT and PATCH | Remaining fields come from one JSON object. Reject attempts to resupply a path field. |
| RPC result          | Validate the typed result and return JSON with 200 or the declared success status.    |
| Declared error      | Map by declared error identity to the route's HTTP status and a stable public code.   |

### Input conventions

- Use [native JSON conventions](./type-system-patterns.md) for bodies.
  With no bytes, treat the body as `{}` only when no required body field
  remains. Reject duplicate fields, malformed JSON and a required missing
  value. Preserve explicit null separately from absence.
- Path placeholders must be required, non-null scalars. Query parameters
  may be optional or repeated lists of scalars. Reject nullable URL fields
  and unsupported nested query models at compilation. An absent parameter
  is omitted. An empty value is the empty string only for a type accepting
  it. There is no URL null sentinel.
- Percent-decode UTF-8 once. Use literal `true` and `false`, decimal integers
  without redundant leading zeroes, finite JSON number syntax, native
  timestamp and ID text and unpadded base64url for URL bytes. Check the
  declared ranges, enum values and scalar constraints. Reject malformed,
  unknown or duplicate singleton parameters with 400.
- For cursor pagination flatten the native optional `page: CursorQuery`
  to `cursor` and `limit`. Omit `page` when neither is present. Reject
  competing top-level fields named `cursor` or `limit` at compile time.

### Output and errors

Use the output schema frozen in the published HTTP package's locked graph.
Project recursively through nested models, nullable values, list elements,
map values and `CursorPage<T>` items. Preserve user map keys. Drop provider
fields absent from the published model at every depth. Fail safely on
invalid required data. A provider upgrade alone cannot change what the
route discloses. A 204 mapping requires a result with no declared response
fields and sends no body or Content-Type.

For a hypothetical `orders.Get` declaring `OrderNotFound`, a route can map
that error explicitly.

```trellis
get "/orders/{orderId}" {
  rpc orders.Get;
  errors { OrderNotFound 404; }
}
```

Resolve each error in the target API and reject duplicate mappings, errors
undeclared by the action and non-error status codes. Unmapped declared
errors return 500 with a stable public `unmapped_error` code and a generic
message. Retain the declared identity in protected diagnostics.

Use a consistent JSON error body with `code`, a safe `message` and `requestId`.
Defaults include 400 for malformed input, 401 for missing or invalid
credentials, 403 for insufficient authority (including a valid key that
excludes the mounted API), 404 for an unknown route, 405 for
an unsupported method, 413 for an oversized request, 415 for unsupported media,
429 for rate limits, 503 for unavailable providers and 504 for expired deadlines.
Unexpected failures return a generic 500. Never expose exception text.

Generate an `RQ` request ID for correlation and pass it through to the native
call. For server failures, including `unmapped_error`, mark the failure in
the shared [HTTP failure scope](../../crates/runtime/src/http_failure.rs).
Return its separate `ER` ID in `Trellis-Reference` and log one structured
failure with both IDs. The middleware uses the listener's matched route
template. Supply the more specific published template to that scope after
bridge matching. Keep a fixed bridge label for unmatched paths. Do not log
dynamic path values.

Bound request and reply sizes, in-flight work and elapsed time. In addition
to the [early source limits](../auth/http-keys.md#admission-signing-and-revocation), apply
per-replica rate and concurrency limits by workspace and mount and, after
authentication, by key. Reject excess work before dispatch
with 429 and Retry-After. Document that replica limits add across replicas.
Pass the remaining deadline to the native call. Follow the [native retry
rules](../auth/auth-protocol.md#requests-replies-and-events). A timeout after
dispatch is an unknown outcome. Do not replay a possibly executed write.
Correlate HTTP and native requests. Record the route template, caller and key
IDs where applicable, outcome and duration without retaining request bodies.

## Operations

Initially expose start, status and cancellation. For example, a report start
can return 202 and a `Location` after durable acceptance. GET on that URL
returns the snapshot. DELETE requests cancellation. A successful cancellation
request does not guarantee that execution has stopped.

Use a path relative to the mount such as
`_trellis/operations/{service}/{operation}/{deploymentId}/{id}`, with the
service and operation identities encoded as unpadded base64url UTF-8
segments and typed deployment and Operation IDs. This exposes `deploymentId`
and carries the [complete Operation reference](../operations/trellis-operations.md)
without a global lookup. Validate it against the mount's workspace and
allowed target. Instance replacement within the owning deployment preserves
the URL. Permanent deployment removal invalidates it. Return 410 for a
confirmed removed owner and 503 for temporary unavailability. Never look for
the same ID in a different deployment. Authenticate each control request
before disclosing owner status. The URL conveys no rights. A disconnected client stops
waiting and can poll again if it has the reference.

Disabling a start route stops new work. Keep its generated controls and
pinned response projection available on the active mount for previously
accepted work. Do not reuse a control URL for incompatible projections.
Enforce one control mapping per target per mount. Check current authority
and [native creator ownership](../auth/http-keys.md#principal-binding-and-credential)
on every poll and cancellation. Disabling the whole mount cuts off both
controls immediately. Neither change cancels accepted work.

A successful status read returns 200 even for a failed Operation. Project
progress and output through the published schemas and apply the declared
public error mapping inside the snapshot. Hide unmapped details behind
`unmapped_error`. Omit transfer state, leases, caller evidence and other
provider internals. A failure to retrieve the snapshot uses the ordinary
HTTP error response.

If a start might have reached a provider and the client loses the 202 reply,
the result is unknown. A timeout does not prove that no work started. Return
a distinct `operation_start_unknown` code when the bridge can still respond,
with the request ID for correlation. Document this outcome in OpenAPI. Neither
the bridge nor a generated client automatically resubmits the start. Native
deduplication covers one deployment, and the shared queue could send a retry
to another. Safe cross-deployment retries and lookup of a lost acceptance
are outside the initial scope.

Defer long polling, server-sent events, signals and file transfers. Reject
routes requiring unsupported transfer semantics during compilation.

## Implementation and verification

- Extend `crates/idl` parsing, semantic checks, canonicalization and compatibility
  analysis. Generate OpenAPI through the CLI from the compiled declaration.
- Define mount management in native IDL separately from key issuance.
  Register the dispatcher in `crates/runtime/src/platform/mod.rs` on the
  shared listener in `crates/runtime/src/listener.rs`. Route to the selected
  workspace's NATS account. Keep the webhook intake and event pipeline separate.

### Initial rollout

Existing installations have no bridge endpoints to migrate. Operators can
upgrade the runtime and providers while native traffic continues, then
publish HTTP routes one at a time. Before publishing a route, upgrade every
provider that can receive its requests, including other deployments on the
same NATS queue. Before a downgrade, disable the affected mounts and check retained data.
Disabling HTTP alone cannot make an older SDK read new creator bindings.
The [recovery scan](../../crates/trellis/src/service/operation_repository.rs)
decodes records before filtering terminal ones. Keep a compatible SDK while
any such record remains. [Terminal retention](./data-retention.md#bounded-platform-retention)
defaults to seven days and nonterminal records can persist indefinitely.
Never discard accepted work to make a downgrade possible.

Provider compatibility is an operator responsibility for the initial release.
The bridge leaves native connection admission unchanged. An older provider
on a shared queue may discard an unfamiliar proof without replying, causing
intermittent HTTP timeouts. The bridge must never downgrade the caller or
retry a request that may have executed. Revisit automatic compatibility
checks if operators need to serve HTTP during mixed-version rollouts.

### Acceptance scenarios

- Use a generated OpenAPI client and plain HTTP clients against the normal
  runtime with TLS, PostgreSQL, NATS and real providers. Install an HTTP-only
  package, verify it stays private until mounted, then exercise a failed
  conflicting update, isolation across workspaces, independent HTTP/2 streams
  and route rollback while native traffic continues.
- Publish the same RPC in two HTTP APIs. Verify key isolation, then add a
  permitted action to the approved API and invoke it with the original key.
  Check anonymous and key-required routes targeting the same public RPC.
- Exercise pagination, scalar conversion, empty bodies and ambiguous inputs
  at the compiler and codec boundaries. Upgrade a provider with extra nested
  fields and show that only republishing the HTTP schema exposes them.
- Start an Operation. Rotate the owner's key, restart the provider, disable
  the start route and poll and cancel through the replacement key. Refuse
  controls through a second API, after account disablement or through a
  disabled mount. Verify failure redaction and permanent deployment removal.
- Verify allowed and disallowed origins, including a browser-visible error
  reference matching a single sanitized log entry. Exhaust a source limit
  before PostgreSQL goes offline. Over-limit requests still receive 429
  while another client behind the same trusted proxy receives 503.

## Implementation review

1. Review the declaration identity, catalog lifecycle and OpenAPI mapping.
2. Review [key authority and retention](../auth/http-keys.md) in Auth and
   both SDKs, including durable Operation recovery and the initial rollout.
3. Review [storage and retention](./data-retention.md#http-bridge-storage)
   and [installation export](../auth/installation-export.md#http-bridge-records)
   with automatic forward migrations for new persistent state.
4. Review both [outgoing webhook models](./outgoing-webhooks.md) and
   validate the receiver protocol against an independent implementation.

**Human protocol review required.** These proposals do not approve changes
to signed authority, persisted Operation formats, public SDK compatibility
or existing version numbers. Preserve shipped formats and migration
baselines. Obtain explicit approval before implementing protocol changes
or changing any public version number.
