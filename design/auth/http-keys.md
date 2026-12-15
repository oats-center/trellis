---
title: HTTP Keys and Caller Authority
description: Personal keys, service accounts, consent, request authorization and retention for the HTTP bridge.
order: 49
---

# HTTP Keys and Caller Authority

**In development.** The [HTTP bridge](../core/http-bridge.md)
uses Trellis Auth for inbound calls. This design also governs who can
manage [customer subscriptions](../core/outgoing-webhooks.md#managing-subscriptions).
All identities and authority are scoped to one
[workspace tenant](./trellis-auth.md#multi-environment-workspace-tenants).

## Caller identity and API keys

The API key authenticates the **consumer**. Only users and service accounts
can own HTTP keys. The provider sees the owner as the caller. The person who
created the key appears in the issuance audit record. Deployed services
continue to use their native identities and cannot own or issue HTTP keys.

Use the shared [typed ID](../core/engineering-patterns.md#a-well-formed-id-is-definitive)
machinery for service accounts (`SA`) and key records (`AK`). The bearer
secret uses an `HK` token with 128 OS-random bits and the shared
token encoding. Never accept a record ID as a credential. Review all new
prefixes together in Rust and TypeScript.

| Owner           | Whose rights apply                                              | What ends access                                                                   |
| --------------- | --------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| User            | The user's current eligible grants, limited by the personal key | Disabling the user stops all personal keys. Interactive logout leaves them active. |
| Service account | The integration's own approved grants, limited by its key       | Disabling the account stops its keys. Departure of its creator has no effect.      |

## Service accounts

A service account is a stable, request-only identity for a machine integration.
Administrators create and manage these accounts in Trellis Auth. No service
account declaration belongs in the application IDL. Initially it can call
only published HTTP routes. It cannot connect directly to NATS through a
Trellis SDK. An administrator can grant it the capabilities needed to invoke
RPCs, control its own Operations and manage its own customer hook subscriptions
through HTTP requests. Trellis owns the native Consumer and sends each POST.
The account cannot provide an API, publish or consume native Events, own
service resources, deploy code or issue keys.
It has no executable, heartbeat, enrollment secret or instance to keep alive.
Creating one requires no change to the provider or its IDL.

Auth checks the allowed interactions when compiling authority. Even if a
capability includes an event and an RPC, the account can exercise only the
permitted request through a published route. Providers can distinguish the
account from a deployed service and from the human who provisioned it.
Domain services can associate customer access with the stable account ID.
Rotating its key preserves that ID and ownership of existing Operations.

## Issuance and revocation

Trellis Auth owns issuance. Creating or rotating a key neither grants a
capability nor installs an IDL participant. Support several named keys per
owner, optional expiry, independent revocation and rotation with overlap.
Return the secret once and retain only verification material. Identify the
key by its `AK` in audit records. Last use is approximate. Coalesce the latest
successful use per key on each replica and flush once per minute using a
monotonic maximum. A lost sample affects reporting only. Never write the key
row on every request or use this timestamp for access decisions.

Users manage their own personal keys. Authorized administrators manage service
account keys. A downstream app can request explicit consent to call a dedicated
Auth RPC under the signed-in user's authority. Auth checks that person's
management rights and the owner's approved scope in the issuing transaction.
General profile access, a deployed service identity and a bearer key cannot
authorize key creation. Unattended issuance and rotation are outside scope.

Interactive logout ends the session that managed a key. The key has its own
durable authorization and lifetime. Personal keys can use direct grants and
persistent Trellis role assignments. Exclude rights available only through
claims tied to an interactive login, both at issuance and on subsequent use.
Never copy a login's effective permissions into a long-lived credential.
If every role comes from OIDC login claims, a personal key has no usable
permissions. Show the empty scope at issuance and explain how an administrator
can grant the capability directly or assign a persistent Trellis role. The
user must still select and approve that capability for the key.

## Approval records

Auth stores a durable approval for each key, separate from the OAuth grant
of any app used to manage it. Record the owner, workspace, selected HTTP
API identities, capability IDs, identity generations, approved consent
revisions, approving user, approval time and expiration. The personal
key owner reviews the current `grants` text at issuance. An authorized
administrator does so for a service account. Recheck the presented revision
and eligible holdings in the transaction that records the approval.

Before accepting changed `grants` text, show the old and new text and list
affected keys and subscriptions by owner and ID in Console and CLI review.
Respect the reviewer's visibility and show counts for records they cannot
inspect. An authorized administrator can explicitly reapprove selected
service-account grants, keys and subscriptions in that same review. Personal
approvals always require their owner. Recompute the impact, check the
reviewer's authority and bind each selection to the exact proposed text,
capability generation and record revision in the API acceptance transaction.
Refresh a stale review before applying it. Commit the new consent revision
and selected approvals together so approved integrations continue uninterrupted.

This extends [service update review](./service-updates.md#changes).
A normally automatic provider update waits for review if changed `grants`
text would invalidate a current service-account approval.

Built-in stable upgrades always proceed. Run `trellis http preview <api-id> --root <locked-package>`
with the target [built-in package](../contracts/trellis-idl.md#package-manifest-and-imports).
Repeat with `--approve <selection>` for each chosen service account record.
Use the same review for service packages. Package and server versions can differ. The running
Auth service computes the impact from that package without installing it or
starting the new server. Stage explicit selections against the package digest
and the reviewed records. At upgrade, compare with the new server's embedded
package, recheck the administrator's rights and apply only matching selections
in the built-in update transaction. Missing, stale or mismatched approvals
leave the affected integration suspended and visible to administrators.
Never infer consent from upgrading the server.

At activation, suspend each affected key capability and subscription lacking
current approval. Other approvals remain usable. Return 403 when no current
approval allows the requested action. Show the changed text under API keys in the
Console and expose the same review and approval through Auth RPCs for the
CLI. The owner or authorized administrator must approve the current revision
there. Updating that approval needs no secret rotation. A replacement
capability generation requires explicit selection and approval. A bearer
key cannot approve itself.

## How a key follows capability changes

Use [capability mode](../core/capability-patterns.md) for both personal keys and
service accounts in the initial design. Exact-mode grants elsewhere retain
their fixed action sets. At issuance, select specific HTTP API identities
and eligible native capabilities. These are independent restrictions. Evaluate the current
actions allowed by those capabilities on every request. Preserve the owner's
current grant limits and the existing [consent revision rules](../core/capability-patterns.md).
When the meaning of a grant changes and requires new approval, the key cannot
supply that approval.

For example, a key selects the Customer HTTP API and `orders.read`.

| Change                                                                             | Result for the same key                                                             |
| ---------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Partner also publishes `orders.List`                                               | The key cannot use Partner.                                                         |
| Customer adds a route to `orders.Get` and the approved `orders.read` now allows it | The key can call the new route without reissue.                                     |
| Customer publishes a route that needs `orders.write`                               | The key cannot use it, even if its owner also holds `orders.write`.                 |
| The owner loses `orders.read`                                                      | The next call that relies on that grant fails, including on an existing connection. |

Match the mounted declaration's identity in its workspace. A host, path or
shared target RPC does not identify an HTTP API. Replacing a mount with a
different HTTP API at the same URL confers no access to the replacement.

## Principal, binding and credential

An Operation belongs to a principal using a particular client binding.
Keep the native equality check on both fields. In the HTTP binding,
use the full [versioned HTTP API identity](../core/http-bridge.md#publication-lifecycle)
and its installation generation within the tenant. Compatible revisions
retain that generation. Reinstalling a retired declaration creates a new one.

| Caller       | Signed principal       | Stable binding                                | Credential association |
| ------------ | ---------------------- | --------------------------------------------- | ---------------------- |
| Personal key | Existing user ID       | HTTP API and generation                       | Key record ID          |
| Machine key  | Service account ID     | HTTP API and generation                       | Key record ID          |
| Anonymous    | Anonymous principal ID | Public HTTP API, generation, mount and action | None                   |

Put the key record ID in a signed credential field on the authority, separate
from `SessionBinding`. Exclude the credential, replica key, session, mutable
route revision and URL from the authenticated owner's binding. The
[Operation invocation digest](../../crates/protocol/src/operation_record.rs)
and the stored creator therefore survive key rotation. A different key for
the same owner and HTTP API can poll or cancel only if it independently
authorizes the control action. Another HTTP API, a native login and a different
owner cannot claim the Operation. A native login's OAuth grant never stands
in for a key.

### Request authorization

Each authenticated request passes through four checks.

1. Auth verifies that the key and its owner are active and eligible to access
   the workspace serving the mount.
2. The bridge checks that the key selects the mounted HTTP API and that the
   active route maps to the requested action.
3. Auth derives exact permission for that action from the intersection of
   the owner's current eligible grants and the key's selected capabilities.
   An action missing from either side is denied.
4. The provider verifies the signed request and applies its own domain checks.
   A request field such as `customerId` never establishes identity or ownership.

An HTTP key grants no direct NATS admission, resource access, provider rights
or service lifecycle privileges. Keep bearer secrets out of NATS messages,
URLs, errors, logs and telemetry.

### Admission, signing and revocation

Before any database lookup, credential check or body buffering, apply bounded
per-replica rate and concurrency limits to all bridge requests by trusted
client address and across the listener. Use the listener's proxy policy.
Supplying an Authorization header cannot bypass these limits. Reject excess
traffic locally with 429 and Retry-After, including anonymous requests,
preflights and invalid key attempts. Count each HTTP/2 stream separately.

For each request that passes these limits and needs admission, the replica
checks the authoritative PostgreSQL primary. In one transaction resolve the
active mount revision, authenticate the credential, evaluate current
ownership, approvals and permissions, and authorize the dispatch against
that snapshot. Check anonymous routes there too. The admission decision
is the cutoff. A check beginning after revocation
commits must deny a revoked key, including on a reused connection or another
replica. A request already admitted can finish. On database unavailability
return 503 without dispatch. A cached positive decision cannot substitute
for the check.

Use short-lived signed authority per key and HTTP API on each replica.
Bind it to the workspace, owner, key ID, approved API, effective scope,
catalog revisions and replica signing key. Cache only while those inputs
match the admission result. Bound expiry by the earliest relevant credential
or grant deadline and the bridge authority lifetime. For anonymous calls
isolate authority by workspace, mount revision and allowed public action.
No HTTP authority carries provider or resource rights. Keep bearer secrets
out of signed material.

On a cache miss, Auth issues authority for the approved scope. Publish the
immutable authority and its dependencies before dispatch. If issuance spans
an admission snapshot change, repeat admission before use. Sign a fresh
[request proof](./auth-protocol.md#per-message-proof-digests) for each
call, binding the authority digest, target, request ID, reply route, time
and payload. Verify the corresponding signed response.

Both SDKs cache peer material by digest. The runtime
(`crates/runtime/src/platform/auth/broker.rs`) publishes authority under
`context.<digest>` in `TRELLIS_AUTH_MATERIAL` in the workspace's NATS account.
On a cache miss, Rust (`crates/trellis/src/client/authorization/registry.rs`)
and TypeScript (`ts/packages/trellis/auth/authority.ts`) construct the same
key from the prefix and digest. Issuing authority for every request would
require publishing new material and defeat this reuse. Providers still check
validity, proofs and their [eventually consistent revocation mirror](./auth-protocol.md#own-authority-revocation-mirror-and-renewal).
Immediate key revocation is a bridge admission guarantee. It cannot recall
an in-flight NATS message.

## Request-only authority retention

**Use per-entry expiry on the existing authority lookup.** Keep
`TRELLIS_AUTH_MATERIAL` without a bucket-wide maximum age. Enable JetStream
message TTL for that bucket, as already used for session revocations. Preserve
the existing key, digest verification, provider permissions and SDK read path.
The same rule applies to anonymous HTTP requests.

1. Auth classifies the signed authority at issuance. Only an HTTP binding
   limited to requests and their authorized controls is eligible. Include
   the restriction in the signed semantics and enforce it in both SDKs.
   The verifier must reject it for Event publication, historical Event proofs,
   provider replies and delegation. Select permanence for other authority,
   shared catalog snapshots, provider certificates and issuer history.
   Never infer eligibility from a short lifetime or the absence of an Event
   in the log.
2. Use the existing `maximum_acceptance_deadline` computed at issuance
   (signed expiry plus Auth's clock skew allowance). Publish immutable bytes
   with a TTL equal to the remaining time to that absolute deadline, rounded
   **up** to broker precision. The allowance protects late verification.
   It does not extend validity. Do not shorten retention on revocation.
   For example, with expiry at 12:05:00 and 30 seconds of skew, publishing
   at 12:01:00 gives a TTL of 270 seconds. A repair at 12:04:00 can use
   only the remaining 90 seconds.
3. Use this same classification and deadline for synchronous publication,
   outbox retries and repair. An identical existing entry suffices. A retry
   must never renew the retention window, overwrite shared evidence or write
   an expiring context permanently. Discard publication work past the
   acceptance deadline without recreating the entry. Require
   broker acknowledgement and a still-valid authority before dispatch.
   If TTL publication is unavailable, return 503 before sending the request.
4. Once verified, an accepted call retains the verified request context
   needed to complete it. A pending reply is checked against that request
   and the provider's proof. A durable Operation captures the verified
   caller and creator binding. Recovery uses the record and each later
   control carries fresh authority. Neither completion nor recovery may
   depend on fetching the original HTTP context after expiry. Native Events
   produced by the service use its own durable publication evidence.

Today only the revocation bucket enables message TTL in
`crates/runtime/src/platform/mod.rs`. Enable it on the existing material
stream in place before publishing HTTP authority. Keep the shared publication
path in `crates/runtime/src/platform/auth/broker.rs` responsible for selecting
the policy from Auth's issuance record. The publisher must not accept a
retention class from a caller.

Keep the existing PostgreSQL cleanup for expired issuance records, accounting
for pending publication work. Audit records retain the attribution needed
for their own lifetime. Keep raw secrets and signed contexts out of audit
logs. See [storage policy](../core/data-retention.md#http-bridge-storage).
At steady issuance the retained HTTP entries scale with issuances in one
acceptance window. A longer lease alone would only slow permanent growth.

## Optional data and protocol compatibility

The [IDL wire rules](../contracts/trellis-idl.md#types-and-wire-codecs)
allow unknown model fields. As the [type system guide](../core/type-system-patterns.md)
explains, callers accept extra output fields while platform protocol envelopes
are closed. For optional signed
metadata, use the existing `extensions` map. Preserve unknown non-critical
entries in the signed bytes and allow a reader to ignore their meaning.
An addition is optional only when ignoring it leaves interpretation and
authorization unchanged.

The current signed envelope rejects unknown top-level fields. The verifier in
`crates/protocol/src/authorization.rs` also checks a closed set of principal
kinds and bindings. An API key for a user has neither an OAuth login nor a
grant of the required native form. A service account and an anonymous caller
also need new verified identities. These are **protocol format changes**.
Hiding a restriction in ignorable metadata or impersonating an existing
principal would let a reader apply the wrong policy.

## Anonymous access

Authentication is the default. Anonymous access requires **both** a native
RPC allowed by the public capability and an explicitly anonymous, approved
HTTP route. Reject an anonymous declaration targeting a private action and
stop anonymous dispatch if the target loses public eligibility. A public native
RPC behind an ordinary route still requires a key. Invalid supplied credentials
must fail even on an anonymous route. Rate-limit anonymous requests and
represent them distinctly to providers. Anonymous callers cannot own durable
Operations. The current native public capability alone provides no anonymous
admission.

Give each public mount and action a typed, runtime-assigned anonymous
principal (`AN`) scoped to its workspace and mount revision. Use
the same ID across replicas for that scope. It identifies the public route,
never an individual visitor. Carry no user profile, login, key record or
private capability. Replacing a mount must not inherit an old public identity.

## Implementation and verification

- Define key management in native IDL.
  Integrate approval and revocation with `crates/runtime/src/platform/auth`.
  Extend the authority evaluation in `policy.rs` and the credential lifecycle
  in `authorization_sessions.rs`. Current service provisioning in
  `deployments.rs` ties a principal to a provisioned instance. Keep account
  identity independent of that lifecycle. Review the caller, credential and
  session bindings in `crates/protocol/src/authorization.rs` and verify both SDKs.

Adding variants to the public Rust principal, credential and binding enums
can break exhaustive matches. The same applies to TypeScript callers that
narrow the existing unions exhaustively. Review public SDK compatibility,
the shared protocol validator and [durable Operation records](../core/http-bridge.md#initial-rollout)
together. Preserve existing native encodings. New caller kinds and
credential associations require explicit human protocol approval.

- Exercise personal logout, login-only OIDC roles, persistent role assignment,
  disabled accounts, grant removal and scoped access across two HTTP APIs.
  Revoke on one replica and retry over an existing HTTP/2 connection to
  another. Test a public route with no key and with an invalid supplied key.
- Change consent text. Reapprove selected service-account keys and a hook
  in the same review and verify uninterrupted access. Show that unselected
  approvals stop working and personal access resumes only after owner consent.
  For built-in updates, verify that matching staged approvals preserve access
  and a stale selection suspends only the affected scope without blocking startup.
  Exercise a login-only OIDC role, then assign the role persistently and
  verify the approved personal key works after logout.
- With real JetStream, verify a cold provider can resolve a live HTTP request.
  After expiry and broker restart, confirm the digest is gone, including
  after a delayed publication retry. Finish a previously accepted request
  and recover a durable Operation after expiry. Verify a retained native
  Event from before the expiry still passes historical verification.
- Decode extra model fields and non-critical signed metadata with an older
  reader. Verify both SDKs reject a request-only caller as an Event publisher.
