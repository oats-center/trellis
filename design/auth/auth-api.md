# Design: Auth API

The public Auth surface: the Trellis listener's HTTP routes, native
admission, and the Auth contract's RPC families. See
[trellis-auth.md](trellis-auth.md) for the authoritative core model and
[auth-protocol.md](auth-protocol.md) for proofs, custody, and admission rules.

## Source Of Truth

`crates/builtin-contracts/src/builtin_source/auth.trellis` is the native Auth
source. Generated Rust and TypeScript clients and schemas are the public RPC
reference. The Trellis listener's routes are defined by the router in
`crates/runtime/src/platform/auth/oauth/http.rs`; their HTTP-only DTOs remain
Rust-owned at that transport boundary.

There are no handwritten desired/materialized-authority,
reconciliation, identity-grant, trust-root, certificate, manifest, or legacy
device-connect APIs, and no HTTP bootstrap or context-refresh endpoints.

## HTTP Surface

All routes are served only by the Trellis listener (`[http]`), beside
`/healthz`, `/readyz`, and the bundled Console at `/console` (or on its own
`[console] origin`, a second hostname the same listener answers; none with
`[console] enabled = false`). No other application router is mounted there.

| Method | Route                                     | Purpose                                                                                                        |
| ------ | ----------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `GET`  | `/.well-known/oauth-authorization-server` | Public OAuth metadata plus the Trellis installation, issuer, and NATS endpoint extension                       |
| `GET`  | `/.well-known/trellis/issuer-chain`       | Public authenticated issuer rotation chain                                                                     |
| `GET`  | `/authorize`                              | Authorization Code with PKCE for browser and native clients with callbacks                                     |
| `POST` | `/token`                                  | DPoP-bound `authorization_code`, `refresh_token`, and Device Code grants with Trellis admission                |
| `POST` | `/device_authorization`                   | Start an RFC 8628 Device Code authorization bound to the client's DPoP key                                     |
| `POST` | `/revoke`                                 | RFC 7009 token revocation                                                                                      |
| `POST` | `/auth/device/enroll`                     | Create or resume a proof-bound device review                                                                   |
| `GET`  | `/login`, `/consent`                      | Portal pages for sign-in and capability consent; they embed their methods, request, and theme                  |
| `GET`  | `/device`                                 | Start a Device Code sign-in (account step); with `transaction`, its code or device-confirmation step           |
| `GET`  | `/device/complete`                        | Portal page shown after a Device Code decision                                                                 |
| `GET`  | `/logout`                                 | `end_session_endpoint`: ends the portal login, marks the browser for a post-sign-out OIDC prompt, then returns |
| `GET`  | `/portal-assets/{path}`                   | Embedded portal assets                                                                                         |
| `POST` | `/portal/session`                         | Create a portal session cookie and CSRF token                                                                  |
| `POST` | `/portal/login`                           | Local username/password sign-in                                                                                |
| `POST` | `/portal/logout`                          | End the portal login                                                                                           |
| `POST` | `/portal/switch-account`                  | "Use a different account": take the browser's portal session off its login and sign in again for the same flow |
| `GET`  | `/portal/providers`                       | List enabled upstream OIDC providers, and this browser's last provider refusal for a sign-in                   |
| `GET`  | `/portal/oidc/{provider}/begin`           | Start upstream OIDC with server-owned state, nonce, and PKCE                                                   |
| `GET`  | `/portal/oidc/callback`                   | Verify the upstream OIDC callback                                                                              |
| `GET`  | `/portal/authorization/{transaction}`     | Read a pending authorization's consent view                                                                    |
| `POST` | `/portal/approve`                         | Apply a fresh, transaction-bound consent decision                                                              |
| `POST` | `/portal/device`                          | Submit a signed-in Device Code transaction's user code                                                         |
| `POST` | `/portal/device/confirm`                  | Confirm (`decision=confirm`) or cancel (`decision=cancel`) the device whose details were shown                 |
| `GET`  | `/account/{kind}`                         | One-use account action page (`reset` for password reset, `link` for identity linking)                          |
| `POST` | `/portal/account/{kind}`                  | Complete an Origin-checked, CSRF-protected account action                                                      |
| `GET`  | `/profile/avatars/{token}`                | Expiring, sanitized profile image reference                                                                    |

Discovery and the issuer chain allow credential-free cross-origin GETs. Token,
Device Code, enrollment, and revocation endpoints allow CORS only from validated
client callback origins. Cookie-authenticated portal routes never enable CORS.
Request admission budgets are described in `trellis-auth.md`. All HTTP
timestamps and expiries are epoch milliseconds.

Every route answers a refusal with an OAuth JSON error, except to a browser: a
request that accepts `text/html`, or a `GET` of a page route (`/authorize`,
`/login`, `/consent`, `/logout`, `/account/*`, `/portal/oidc/*`), gets a Portal
page with the same status that says what happened in that flow (see
`trellis-auth.md`, Portal pages for flows that can't continue).

## Native Admission

There is no HTTP bootstrap. Services and devices present a signed
`trellis.provisioned-admission.v1` credential in NATS CONNECT, proving their
provisioned identity key and fresh runtime session key; Auth Callout resolves
deployment, instance, participant, accepted implementation, and resources from
its own records. Users and applications obtain a DPoP-bound OAuth token whose
`trellis.oauth-admission.v1` extension authorizes CONNECT for the same runtime
key. Connected participants retrieve and renew their own signed authority over
NATS through `Auth.Authority.*` and `Auth.Admission.Renew`, never over HTTP.

## RPC Surface

The Auth contract groups its RPCs into these families. Generated clients carry
the exact request, response, and error types.

| Family                | RPCs                                                                                                                                                                                                                                   |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Own authority         | `Authority.Renew`, `Admission.Renew`                                                                                                                                                                                                   |
| APIs and capabilities | `Apis.List/Get/Review/Accept/ForceReplace`, `Capabilities.List`                                                                                                                                                                        |
| Capability grants     | `CapabilityGrants.Grant/List/Revoke`, `Delegations.List/Review/Revoke`                                                                                                                                                                 |
| Roles                 | `Roles.*`, `RoleAssignments.*`                                                                                                                                                                                                         |
| Principals            | `Principals.EffectiveAccess`                                                                                                                                                                                                           |
| OAuth clients         | `OAuthClients.List/Get/Put/Disable/Enable/Delete`, `OAuthClients.SignUp.Update`; Put keeps an existing app's enabled state                                                                                                             |
| Sign-in methods       | `SignInSettings.Get/Update`                                                                                                                                                                                                            |
| Portal themes         | `PortalThemes.List/Get/Put/Delete`                                                                                                                                                                                                     |
| Upstream identity     | `OIDCProviders.*`, `OIDCRoleMappings.*`                                                                                                                                                                                                |
| Issuers               | `Issuers.Rotate`, `Issuers.Revoke`                                                                                                                                                                                                     |
| Deployments           | `Deployments.Create/Apply/Get/List/Disable/Enable/Remove`, `Packages.Resolve`, `Packages.Pull`, `PackageRegistries.List/Put/Remove`                                                                                                    |
| Service instances     | `ServiceInstances.Provision/List/Disable/Enable/Remove`, `ServiceInstances.RetireOwn`, `EnrollmentSecrets.Issue/List/Update/Revoke`, `InstancePolicy.Get/Set`; see [instance-enrollment.md](./instance-enrollment.md)                  |
| Devices               | `Devices.Provision/List/Disable/Enable/Remove`, `Devices.Reviews.*`, `DeviceCompanions.Attach/Revoke`                                                                                                                                  |
| Resources             | `Resources.List/Get/Remove`, `ResourceBindings.Query`                                                                                                                                                                                  |
| Settings              | `Config.Get/Set/Rollback`, `Config.Revisions.List/Delete`, `Config.Own.Get`, `Config.Apps.Declare`, `Config.App.Get`                                                                                                                   |
| Sessions              | `Sessions.Me/List/Revoke/Logout`, `AuthorizationSessions.List/Revoke`                                                                                                                                                                  |
| Connections           | `Connections.List`, `Connections.Kick`                                                                                                                                                                                                 |
| Users                 | `Users.Create/Delete/Find/Get/List/Resolve/Update`, `Users.Identities.Link/Unlink`, `Users.Profile.Update`, `Users.Password.Change`, `Users.PasswordReset.Create`, `Users.IdentityLink.Providers/Create`, `UserIdentities.List/Unlink` |
| Runtime               | `Runtime.Version`, `Runtime.Diagnostics`                                                                                                                                                                                               |

### Errors

A mutation that can't be done says why, in a message the CLI and Console show
as it is:

- An unknown target is `AuthError` `not_found`, naming its kind and ID: "no
  user `<id>`", "no issuer key `<id>`", "deployment `<id>` has no webhook endpoint
  `<url>`".
- A target in the wrong state is a validation error saying what state it is in
  and, where it helps, what to do instead: "issuer key `<id>` is already
  revoked", "session `<id>` has already ended", "service update `<id>` is already
  rejected", "role `<id>` already exists; edit it instead". A role assignment
  or direct grant created at revision 0 when one is saved is refused this way
  too. An active one says "`<user>` already has role `<role>`"; an expired one
  gives no access, so it says when it ended and which revision to update:
  "`<user>`'s role `<role>` expired at `<time>`; renew it by updating revision `<n>`".
  `RoleAssignments.Assign` and `CapabilityGrants.Grant` at that revision renew
  it with the new `expiresAt`, or none.
- A real conflict is `AuthError` `revision_conflict`, saying what changed:
  "user `<id>` changed since revision 3; reload and try again". Someone else
  changed the target after the caller read it, or a retry reused an
  idempotency key for a different request ("idempotency key `<key>` was already
  used for a different request"). A taken username is a conflict too.

Repeating a request with the same idempotency key returns its first result,
never one of these errors.

### Issuers

Fresh initialization provisions the initial private issuer seed. Authorized
rotation generates and durably stores successor custody locally before committing
the signed trust transition and idempotent result. Startup reads the committed
current key; it never rotates or recreates missing keys. No private key crosses
an RPC, and no offline root or manifest RPC exists. Historical contexts remain
stored after ordinary rotation; explicit issuer revocation remains separate.

`Issuers.Rotate` refuses a stale `expectedCurrentKeyId` with a validation error
naming the current key. `Issuers.Revoke` revokes only a key that isn't current:
an unknown key ID is `AuthError` `not_found` ("no issuer key `<id>`"), the current
signing key is a validation error that says to rotate first, and a key already
revoked is a validation error saying so. A retried request with the same
idempotency key still returns the original result.

The reply to a revoke must verify after the revocation it reports, so the
transaction that commits it also checks that the reply does not depend on the
key. It refuses with a validation error, writing nothing, when the authority the
request was made with came from the key (connect again or wait for the session
to renew onto the current key), or while Auth's own authority, which signs the
reply, still came from it. Before that transaction Auth renews its own
authority off a key that isn't current. Activation and renewal commit through
the same writer, so a revoke that races the rotation or activation retiring
the key is either refused or committed with its success reply.

### Upstream Identity Providers

`SignInSettings` holds `localUsers`, `localSignUp`, `passwordMinLength` and
`skipAccountConfirmation`. The last is a boolean in the generated models'
open fields on the 0.105 line. `Get` returns it in `settings`. `Update`
accepts it alongside the other settings and preserves it when omitted.
It defaults to false and applies to every registered web app when there is
no outstanding consent or workspace decision. Explicit account selection
and fresh login still take precedence.

There is no OIDC switch: OIDC sign-in is on exactly while a provider is enabled,
and `OIDCProviders.Enable` and `OIDCProviders.Disable` turn one provider on and
off. Auth refuses a settings update, provider disable or provider delete that
would leave local users off and no provider enabled, and the error says which
to turn on first.

A provider's issuer never changes; pointing at a different issuer means a new
provider. Two providers that aren't deleted cannot share an issuer, and
`OIDCProviders.Put` refuses the second with a validation error. Delete keeps the
provider's row for the sign-ins that name it but frees its issuer, so a new
provider can take it.

Auth reaches a provider through the system trust store. A provider whose
certificate nothing on the server vouches for, such as an OIDC provider on a
private CA, is pinned by its issuer's SHA-256 fingerprint, the way services and
devices accept an unvouched Trellis: `OIDCProviders.Put` takes
`certificateFingerprint`, reads the chain the issuer's host presents without
trusting it, and refuses the change with a validation error naming the
presented fingerprint when the issuer that ends the chain doesn't match.
Comparison ignores colons and case. Auth stores that issuer certificate with
the provider and adds it as a trust root for every HTTPS call it makes for that
provider (discovery, keys, token exchange and UserInfo) and no other, so
ordinary chain and hostname verification still apply. Left out, a Put keeps the
current pin; `null` removes it. Removal is saved without contacting the issuer,
even while the issuer still needs that CA: from then on Auth reaches the
provider through the system trust store alone, so its sign-ins fail with an
upstream TLS error until the provider is pinned again or presents a certificate
the system trusts. When a new provider's issuer is reachable, presents its
issuer, and nothing vouches for it, the Put is refused with that fingerprint
for the administrator to confirm and pin. An issuer Auth can't reach is saved
as before. An exact retry of a Put that already completed (same idempotency
key and payload) returns the recorded result before Auth contacts the issuer,
so a provider that has since gone offline or changed certificates cannot fail
it. `AuthOIDCProvider.certificateFingerprint` shows
the pin. HTTP clients are kept per pinned provider and rebuilt when its
revision changes.

### Deployments And Provisioning

`Deployments.Create` and `Deployments.Apply` take package evidence: the
complete closure of the build's packages with canonical source. A client that
has only the service's own IDL, such as the Console, first calls
`Packages.Resolve` with the root package's `trellis.toml` (or its name and
version) and `.trellis` files. Auth builds the evidence itself, taking every
dependency from the packages it holds and from packages the client supplies,
and returns it for `Create`, or lists the dependencies nothing satisfies by
name and version requirement, so the client can supply them and ask again. A
supplied package that doesn't compile comes back in `rejected` with the reason and its position in the request's
`packages`,
so the client knows which package to fix and can ask again without it. It
fetches nothing. `Packages.Resolve` requires `trellis.auth.v1:users.manage`,
like `Create`, and changes nothing; `Create` still recompiles and checks the
evidence it returns. See
[server-side resolution](../contracts/trellis-idl.md#server-side-resolution).

`Packages.Pull` is the path that does fetch: it takes a package's full
identity, such as `ghcr.io/acme/orders` (see
[workspaces.md](../contracts/workspaces.md)), and a version or OCI manifest
digest. The identity is also the repository, so Auth pulls the release from the
package's own workspace. It checks the manifest digest (and the requested one
when pinned), the config and source-layer digests, that the layer is the
normalized source tar of exactly the manifest's sources and frozen resolution,
and that the config and `trellis.toml` declare the requested identity. A
release that declares another workspace was pushed somewhere it does not own
and is refused. It then pulls every package of the release's frozen
resolution from that package's own recorded workspace, by the exact manifest
digest recorded there, checks each one's identity and its semantic and
distribution digests against the resolution, and compiles the release from
only those packages and the built-in `trellis` package the server ships, so
nothing an installed participant holds stands in for one and no version is
chosen again. The compiled digests must equal the frozen ones, the built-in
package's included. The response carries the pinned release (its full
identity, version, and manifest digest), its evidence, its participants with
their settings, and its dependencies, for `Create` or `Apply`, which still
recompile. Each workspace is pulled with the credentials of the one registry
added for it, anonymously when there is none, and is refused when several name
it. A `localhost` package names no shared location and is never pulled. Only
loopback registries are reached over plain HTTP.

`PackageRegistries.List/Put/Remove` keep the named registries in the Auth
store, each a name, the workspace it signs in for (`prefix`, a canonical
workspace such as `ghcr.io/acme`), and optional credentials (a user name and a
secret sealed with the storage key to the registry's name). The secret is
never returned and never written to the audit record or the idempotency
result. `Packages.Pull` and the registry RPCs require
`trellis.auth.v1:users.manage`, like `Create`.

Deployment Apply is the administrator's direct mutation path. A running
service can also submit its own build: `ServiceUpdates.Submit` and
`ServiceUpdates.Status` are callable by every service instance through
`trellis.auth.v1:serviceUpdates.submit`. `Status` answers only for the
caller's own deployment (or its claim): another deployment's update gets the
same `not_found` reply as an update that doesn't exist, and only the log says
which it was. `ServiceUpdates.List`, `Get`, and
`Decide` require `trellis.auth.v1:users.manage`. An update that asks for no new
capability or resource installs at once; one that does waits for `Decide`.
Create, Apply, and Decide all refuse to make a deployment serve an API another
deployment serves unless the request sets `acknowledgeSharedApis`. See
[service updates](service-updates.md). There is no materialized-authority or
reconcile RPC family.

### Settings

`Config.*` keeps the settings services, devices, and apps declare with
`config` in IDL, per deployment, per instance, per app client, and per waiting
service claim, for any field name whether or not a build declares it.
`Config.Get` and `Config.Revisions.List`
need `trellis.auth.v1:config.read`, `config.manage`, or `config.manageSecrets`;
`Config.Set`, `Config.Rollback`, and `Config.Revisions.Delete` need
`config.manage` for settings and `config.manageSecrets` for secrets. Every
instance holds `config.readOwn` for `Config.Own.Get` and the `Config.Changed`
event. `Config.Apps.Declare` needs `config.manage`; apps read their own
settings with `Config.App.Get` under `config.readApp`, part of the `account`
group. Secret values are sealed at rest. `Config.Secrets.Reveal` returns one
to a holder of `config.manageSecrets` on request, writes a security audit
record without the value, and is rate-limited per administrator; the other
settings capabilities reach it only to be refused. No other RPC returns a
secret to an administrator. See
[service configuration](../core/config-patterns.md#revealing-a-secret).

### Resource administration

`Resources.List/Get` expose all catalog allocations, including detached resources,
with digest resource IDs, explicit `user`/`deployment` owner kind and owner ID,
participant, local name, kind, revision, and lifecycle state. List supports direct
owner filters without joining only active deployments. They require
`trellis.auth.v1:users.manage`.

Declaration omission and deployment Remove detach resources and remove binding
authority while retaining physical data. Disable preserves allocations and binding
commitments but retires sessions and denies admission while disabled; Enable reuses
those retained bindings without reapplying the contract. No lifecycle path automatically destroys
an allocation. `Resources.Remove` is an explicit permanent deletion choice for a
detached owned KV at its expected revision. Its typed idempotent result fences a
durable manual intent before the ownership-checked broker deletion. The same
manual request can retry after failure; no startup cleaner or automatic omission
job consumes that intent. Reattachment uses a compatible retained allocation;
retention reductions fail rather than purge or recreate data.

### Sessions And Connections

`Sessions.Me` returns the logical connection and nullable user login. Durable
session RPCs are login-only; native service/device connections have no session
row. `Connections.List` supports `principalId` to inspect only the selected
principal's physical connections. User-session revocation and connection kicks
remain separate actions.

### Runtime Version

`Runtime.Version` returns the running server's version to any caller holding
`trellis.auth.v1:account.read`, which is how the Console shows it in its
header. When the verified session also holds an administrative capability, the
response carries `update` if a newer release exists on the server's channel:
release candidates for a release-candidate build, stable releases otherwise.
The server asks GitHub only while answering such a request, waits at most five
seconds, and reuses the answer, or the failure, for an hour. A server nobody
asks never calls out, and an unreachable GitHub only omits `update`.

### Runtime Diagnostics

`Runtime.Diagnostics` is one read-only report of the installation for an
operator, gated by `trellis.auth.v1:diagnostics.read`. That capability is
ordinary rather than administrative, because it reads and changes nothing,
and in no group, so the Administrator role holds it on its own and it is never
granted as part of `monitor` or `administration`. It is separate from
`trellis.health.v1:metrics.read` because the report carries server failure
text, certificate details and disk paths that health readers should not get.

The platform answers it because it holds most of what the report reads: the
Auth database, the listener's certificate files, and the failures of the
requests it serves. The report has seven sections, each with a `status` (`ok`,
`warning` or `problem`, the worst of its findings) and its `findings`; the
response's `status` is the worst section's:

- `server`: version, installation ID, the answering process's mode, start time
  and uptime.
- `health`: each active service deployment with its active instances. An
  instance's state joins Auth's view (not connected, waiting for settings or
  for an update's approval) with the health it reports on its current
  connection, as `trellis svc <id> instances` does; missing settings are a
  problem, an awaited approval a warning, degraded a warning and unhealthy or
  stopped heartbeats a problem, with one finding per failing check. A
  connected instance with no report on its current connection yet is a
  warning. Devices appear only as findings, when degraded or unhealthy: the
  report reads every page of the device query, lists the 20 worst, and adds
  one finding counting the rest at the worst status among them, so a device
  never lowers the section's status by sorting late.
  Health comes from this host's Health database opened read-only; when it is
  elsewhere the section says so and shows Auth's view only, with each
  connected instance's state `unknown`. A read that fails (the database won't
  open, or a deployment's or the devices' records can't be read) is a problem
  finding, and the instances it was for are `unknown` with status `problem`:
  a failed read never passes for an empty one.
- `jetstream` (optional): the capacity read `Health.Storage` makes, present when
  the installation uses JetStream; a limit 85% committed is a warning and a
  refusal for lack of room a problem.
- `disk` (optional): the file system holding the Auth database, present when
  local file-system storage is used; below 10% free is a warning, below 5% a
  problem.
- `certificates`: the served leaf and, for generated TLS, the issuing CA, with
  subject, issuer, expiry and fingerprint; expiry within 30 days is a warning,
  an expired or unreadable certificate a problem.
- `failures`: the last 20 of the 50 most recent `error`-level log lines with
  an `error_id` the process wrote (ID, time, route, code, error; never the
  cause or caller), kept in memory by a tracing layer `trellis-server`
  installs. One in the last hour is a warning.
- `work`: Auth enforcement work whose pages keep failing (a problem: sessions
  it should end stay usable), and Auth effects and health status events set
  aside (a warning). A read of any of them that fails is a problem.

### User Management

Account management needs `trellis.auth.v1:accounts.manage` and reaches every
account except the default administrator's, whatever the account holds.
`Auth.Users.Find` also accepts `trellis.auth.v1:accounts.read` for lookup
alone. The same capability must be delegated and currently held.
It takes exactly one of `userId` or `identity { providerId,
subject }`, an exact match on a linked OIDC sign-in (never email or
username), finds disabled accounts too, and returns `found` with the user and
its linked identities, or no `found` on a miss. `Auth.Users.Delete` checks `expectedRevision`, revokes the
principal, and removes its sign-ins, profile, avatar, roles, direct grants,
remembered consent, and pending account actions. Deleted accounts are gone from
List/Get and their username is free.

`Auth.Users.Identities.Link { userId, identity { providerId, subject },
expectedRevision, idempotencyKey }` links an OIDC sign-in to an account and
returns the account and its identities in the `Users.Find` shape. The
provider must be enabled and the account enabled, and the subject is stored and
matched exactly. `expectedRevision` is the account's principal revision, which
the link moves on. A sign-in the account already has is a success that changes
nothing, checked before the revision; one another account has fails with
`AuthError` code `identity_linked_to_another_user`. The identity is stored like
a self-linked one, in `auth_provider_identities`, with no upstream profile, so
it contributes no profile field or verification until its first sign-in, which
the ordinary OIDC path resolves to the account and uses to refresh claims and
mapped roles. `Auth.Users.Create` takes optional `identities` with the same
checks, linked in the creating transaction, and records them in its audit.
`Auth.Users.Identities.Unlink` takes the same input, revokes the logins made
with that sign-in, and is refused when the account would have no password and
no other sign-in through an enabled provider. Both reject the default
administrator's account, the caller's own included, and record the acting
administrator, user, provider and subject in the security audit.

`Auth.Users.Update` checks account lifecycle `expectedRevision`. Profile fields
are optional: a lifecycle-only update leaves the profile untouched. An intentional
profile edit must also supply `expectedProfileRevision`; its independent CAS is
checked in the same transaction, so a stale combined update changes neither the
account lifecycle nor its profile. Owner edits continue through
`Auth.Users.Profile.Update` with the self account's profile revision. Creation
does not provide a zero-revision bypass for updating existing profiles.

`Auth.Users.PasswordReset.Create` takes a target `userId`. The token lasts
24 hours and works once. Direct delivery returns the token to the caller.
Workspace administrators requesting a reset for a user with access outside
their workspaces must request `delivery: "notify"`. The notification
contains the flow ID. A trusted service with `accountFlows.deliver` calls
`Auth.AccountFlows.Claim` with that ID to retrieve the token. The claim
clears the delivery copy, so a duplicate notification cannot retrieve it again.

The recipient opens `/account/reset?token=...` on the Trellis origin.
The form checks Origin and CSRF. Completion verifies the credential revision,
the target's protected status and the requester's current authority over the
target. The requester can sign out before completion. One transaction changes
the password, consumes the action, and revokes existing logins, OAuth grants
and refresh families. Bootstrap administrators use local recovery.
Replaying creation cannot make a consumed action usable again.

`Auth.UserIdentities.List`, `Auth.UserIdentities.Unlink`, and
`Auth.Users.IdentityLink.Create` target the current user in the current generated
contract. `Auth.Users.IdentityLink.Providers` lists the active providers, by ID
and name, that link creation accepts; it is in `identities.manage` and
`accounts.manage`, so any app that may link sign-ins, its user's own or an
account's, can offer the choice without provider administration. Linked sign-ins have persisted `L` IDs. Unlinking enforces owner isolation,
last-sign-in-method and protected-administrator checks. Link creation returns a
five-minute isolated portal URL. The portal requires the exact initiating user to
be signed in, then starts fresh upstream authentication with server-owned state,
nonce, and PKCE through the ordinary verified OIDC callback. Completion rechecks
the portal session and provider revision/state, rejects identities owned by
another user, and atomically inserts the identity and consumes the account action.

## Authorization

Administrative RPCs are allowed by the administrative capability that names
them (for example `trellis.auth.v1:users.manage`, `trellis.auth.v1:clients.manage`, or
`trellis.auth.v1:platform.manage`) and recheck it against the caller's current
entitlements. Changing who holds an administrative capability, directly or
through a role or identity-provider mapping, requires `trellis.auth.v1:platform.manage`.
Mutation authorization and idempotency replay are checked in the same SQL
transaction using the current principal, login/credential, exact authority
revision, and expiry. Every Auth mutation's `idempotencyKey` is an idempotency key ID, `IK` and a
ULID (`AuthIdempotencyKey = ulid`). Callers make it; Auth parses it as that kind
and refuses any other key, a bare ULID included, naming the field.

## Events And Post-Commit Work

Authorization, issuer, resource, device, and deployment changes emit ordered
typed events through the transactional post-commit queue. Superseded contexts
are durably revoked before connection kicks are attempted.

Attachment admission, closure, and confirmed kicks enqueue their declared
`Connections.Opened`, `Connections.Closed`, and `Connections.Kicked`
events in the transition's SQL transaction. A confirmed kick is
recorded separately from disconnect observation, so either callback order emits
one closure and one kick event. Outbox retries retain the event ID, occurrence
time, subject, descriptor, and generated payload.

Auth's event publisher uses its ordinary admitted provider and signs each
publication with current authority; it does not retain an expired proof.
Publication failure retains durable work. Publication starts after provider
admission, independently of the enforcement worker needed to establish that
admission. The Events journal retains the context digest rather than copying
authorization state.

## Non-Goals

- compatibility endpoints for the retired authorization model;
- client-authored wire schemas;
- user-facing APIs for raw SQL revisions/timestamps beyond declared DTOs; and
- server-side use of browser-persisted authorization state.
