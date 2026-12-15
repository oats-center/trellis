---
title: Outgoing Webhooks
description: Event subscriptions, authorization, durable delivery and HTTPS receiver protocol.
order: 50
---

# Outgoing Webhooks

**In development.** The [HTTP bridge](./http-bridge.md) publishes
hooks. [HTTP keys](../auth/http-keys.md) authenticate subscription management.
Trellis delivers outgoing HTTPS requests on behalf of a
[workspace](../auth/trellis-auth.md#multi-environment-workspace-tenants).
Use isolated development installations until integrated acceptance is complete.

The API author
selects a durable [Event](./trellis-patterns.md#events) for publication.
An authorized subscriber registers an HTTPS destination and parameter filters.
The runtime consumes the Event and sends the complete declared Event payload
as the JSON body of a POST to each eligible subscription. Keep delivery
metadata in headers. Never forward NATS headers, native credentials or fields
outside the published model. The publisher never waits for a remote HTTP
response.

## Existing authorization boundaries

Native Event subscription grants access to an Event type. A user client
with an approved capability that allows `subscribe event` can receive raw
Events through an ephemeral subscription. A durable Consumer is a separate
resource. Parameter matching selects traffic within the permitted type. It
cannot establish which records a caller owns.

With [Live](./trellis-patterns.md#live-observations), the caller selects a
different action. The service authorizes the opening input and decides what
to emit to that caller. The Live grant conveys no right to subscribe directly
to the underlying Events. A Live session is transient and loses its delivery
path on disconnect. An outgoing webhook needs durable intake, even when the
service uses the same domain authorization logic as a Live handler.

## System and customer hooks

| Hook     | Who can configure it                                         | Who decides what leaves the workspace                                                   |
| -------- | ------------------------------------------------------------ | --------------------------------------------------------------------------------------- |
| System   | An administrator with authority to export the selected Event | Trellis checks the approved Event type and optional parameter filters.                  |
| Customer | A subscriber authorized for the service's declared hook      | The service checks domain access for the subscriber and the complete candidate payload. |

A system hook is a trusted integration within one workspace. Approving it
means the receiver may see the entire selected Event type, just as a native
subscriber could. A filter reduces traffic. It never justifies granting a
system hook to a recipient entitled to only some records. The operator must
explicitly approve export to that destination. No implicit cross-workspace
access follows from being an administrator.

A customer hook follows the same division of responsibility as Live. Its grant
permits subscribing to the hook without granting raw Event access. Only the
API owner can declare how its service authorizes the hook. An HTTP mapping
cannot convert a customer hook into a system hook or omit the domain check.
Trellis owns durable state and HTTPS delivery in both cases.

## Contract and subscription

Reserve `webhook` in a service for [incoming requests](./webhooks.md).
Use `hook` for outgoing delivery. For example, the orders API declares
an Event and a customer hook that takes
typed subscription input. The API grants the right to subscribe to the
customer hook separately from the right to subscribe to `Created` directly.
An HTTP API can publish either or both under distinct names.

```trellis
// Inside the native orders API
event Created { payload OrderCreated; params [customerId, channel]; }
hook CustomerOrders {
  input CustomerOrdersSubscription;
  event Created;
}
capabilities {
  capability orders.follow {
    title "Follow customer orders";
    description "Manage delivery of orders the service authorizes.";
    grants "Send permitted order details to your verified HTTPS destinations.";
    allows { hook CustomerOrders; }
  }
}

// Inside the separately installed HTTP API
hook AllOrders { event orders.Created; }
hook MyOrders { hook orders.CustomerOrders; }
```

The HTTP declaration references an exact Event and its existing parameter
types. The compiler describes its eligible filters and delivery body in
OpenAPI. Destination URLs, credentials and individual customer choices belong
to the installation. Customers can register and verify their own public
HTTPS destinations for eligible customer subscriptions.

## Managing subscriptions

Use typed IDs for subscriptions (`HS`) and outgoing deliveries
(`HD`). A delivery ID identifies one Event for one subscription
across attempts. An incoming webhook delivery has its own identity.

Both users and service accounts can own customer subscriptions. Trellis
generates the following HTTP controls relative to the mount and includes
them in OpenAPI. All require a key selecting this API and a current grant
for the exact customer hook. The owner comes from Auth. Request bodies
cannot name another owner or convert the subscription to a system hook.

| Request                                                | Effect                                                                                                                                        |
| ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST _trellis/hooks/{name}/subscriptions`             | Register a destination, typed input and optional filters. Return 202 with the subscription ID and a status URL while verification is pending. |
| `GET _trellis/hooks/{name}/subscriptions`              | List the owner's subscriptions for this hook.                                                                                                 |
| `GET _trellis/hooks/{name}/subscriptions/{id}`         | Inspect the owner's revision, verification status and delivery health.                                                                        |
| `PUT _trellis/hooks/{name}/subscriptions/{id}`         | Propose a replacement against the current revision. Report activation status and the effect on pending deliveries.                            |
| `DELETE _trellis/hooks/{name}/subscriptions/{id}`      | Disable the subscription and cancel pending sends.                                                                                            |
| `POST _trellis/hooks/{name}/subscriptions/{id}/verify` | Reissue a challenge for a pending or failed revision. Return 202 and the status URL.                                                          |
| `POST _trellis/hooks/{name}/subscriptions/{id}/rotate` | Rotate the signing secret for the verified destination and return the replacement once.                                                       |

The bridge handles customer controls in the authenticated workspace.
The Console and CLI use the native Auth RPCs for system destinations,
delivery inspection, emergency disablement and targeted replay. Customer
routes cannot configure system hooks. Administrators can stop delivery even
when the owner has lost access.

Make the lifetime of an export explicit at key approval. Granting a hook
permits creating a continuing subscription. Store the owner's approval
for the specific HTTP API, hook and capability revision on the subscription.
Key expiry or rotation ends management through that credential. The
subscription survives while its own approval and the owner's current
rights remain valid. Show associated subscriptions during key revocation
and allow the operator to disable them. Suspending the owner, withdrawing
the hook grant or losing the approved consent revision stops dispatch.
If a delivery observes an expired grant, suspend the destination and cancel
its pending deliveries in the same transaction. Release their reserved count
and bytes even when no other destination remains active. Require fresh
approval before resuming a suspended export.

## Replacing a subscription

Keep the old revision active until the replacement passes authorization and
destination checks. A failed or stale replacement leaves it unchanged.
Activate against the expected current revision atomically with the following
delivery rules. A send already in flight can finish.

- **Filter-only edit.** If the verified destination, source, typed input and
  mandatory constraints are unchanged, carry forward pending and retrying
  deliveries that still match. Keep the original delivery ID, intake revision,
  attempt count, next retry time and expiry. Recheck the new revision before
  sending and obtain a fresh service decision. Cancel deliveries excluded by
  the new filter. Broadening a filter never backfills earlier Events.
- **Destination or scope change.** Cancel outstanding deliveries for the old
  revision. A replacement destination starts with new intake. Never forward
  old payloads or replay them to the new destination.

Retain the revision transitions for the delivery and replay window. Apply
every intervening change, including to delayed intake pages and dead letters.
A later edit cannot resurrect a canceled delivery. Record the cancellation
reason and expose counts by revision in subscription status. A filter edit
does not trigger a second fan-out.

## Customer authorization in two stages

The subscriber's `allows { hook ... }` grants management of the subscription.
It grants no right to call either decision handler or read the native Event.
Only the platform dispatcher can invoke those actions. Restrict the subjects
in transport policy and require a verified dispatcher identity with the
specific decision permission in both generated handlers. Bind the subscriber,
workspace, hook, revision and inputs to the signed request. Bind a delivery
decision to the verified source Event and attempt as well. The provider
receives the subscriber as verified context, separate from the dispatcher.
Never accept an owner or a candidate payload supplied by the HTTP client.

The service implementing the native hook provides two generated, typed
handlers. Trellis invokes them over NATS. The service never opens an HTTP
listener or receives a destination secret. No persistent Live session is
required. The compiler lowers these decisions into typed RPC handlers.

1. **Authorize subscription.** On creation or change, Trellis verifies the
   caller's hook grant and passes the verified subscriber, typed input and
   requested filters to the service. The service checks current domain access.
   It declines or returns mandatory constraints on the Event's declared
   parameters. Trellis validates the constraints, rejects conflicting filters
   and stores the approved constraints separately from subscriber preferences
   on the same subscription revision. Activate only after destination
   verification and approval of that revision.
2. **Authorize delivery.** For each verified Event, Trellis looks up active
   subscriptions by workspace, exact Event and matching parameters. It keeps
   only candidates satisfying both the mandatory constraints and subscriber
   filters. Before each HTTP attempt, including retries and replay, it checks
   current hook authority and asks the service to decide using the verified
   subscriber, approved input and complete candidate Event. The service
   evaluates current domain access and returns `deliver` or `skip`. Only
   `deliver` permits this attempt. Trellis verifies the reply and checks the
   active subscription revision again when claiming the send.

The subscription records a stable subscriber identity and the scope approved
at creation. At delivery, Auth verifies that the subscriber still holds the
required authority. Never store a login session or bearer secret as a durable
proof. A prior decision cannot authorize a different Event, recipient,
subscription revision or delivery attempt. An increase in domain access
does not expand the stored constraints. The subscriber can request a new
revision to cover it.

| Decision or failure                                    | Runtime behavior                                                              |
| ------------------------------------------------------ | ----------------------------------------------------------------------------- |
| Subscription denied or service unavailable             | Do not activate the proposed revision.                                        |
| Mandatory constraint or customer filter does not match | No delivery candidate and no service call.                                    |
| Service returns `skip`                                 | Finish this candidate without sending or retrying it.                         |
| Delivery decision times out or cannot be verified      | Send nothing. Retry transient failures within the delivery budget.            |
| Owner, hook authority or subscription is disabled      | Stop pending sends and refuse replay under the old approval.                  |
| Destination changes while a decision is pending        | Discard the old decision. The new destination must be verified independently. |

An HTTP request already in flight cannot be recalled. Revocation prevents
new attempts. A later retry always needs a fresh decision. Keep decisions
free of business side effects because the runtime may ask again.

## Parameter filters

Reuse declared `params` paths. The initial matcher supports typed
equality on each selected parameter and requires every supplied condition to
match. Reject unknown paths, duplicate conditions, invalid values and raw
subject patterns. Use the native scalar representation. Authenticate the
Event and verify the parameter values against its decoded payload.

In JSON, use the declared path as a literal filter key. For an Event with
a nested `customer.id` parameter, the request can include
`{"filters":{"customer.id":"C42","channel":"retail"}}`. Generate those
literal property names and their scalar schemas in OpenAPI. Reject a nested
object in place of a dotted key. Project the delivery body through the
[published schema](./http-bridge.md#output-and-errors) before signing.

For example, the subscriber requests customer C42. The service verifies
membership and returns the mandatory constraint `customerId = C42`. The
subscriber can further restrict deliveries to a channel.

| Subscriber filter                                             | Expected outcome                        |
| ------------------------------------------------------------- | --------------------------------------- |
| `channel = retail`                                            | Deliver only retail orders for C42.     |
| No optional filter                                            | Deliver all permitted channels for C42. |
| `customerId = C99`                                            | Reject the conflicting filter.          |
| `amount = 50` when amount is a payload field outside `params` | Refuse the filter.                      |

If the subscriber loses access to C42 while the receiver is offline, the
next matching attempt reaches the service's delivery check and gets `skip`.
Even a previously approved retry cannot send that order.

Deliver only if the recipient may read the entire declared payload. A filter
does not redact fields or split batches. When a payload mixes records with
different audiences, publish a separate Event whose complete contents can be
shared with its intended recipients.

## Destination trust

- **Customer hooks** require proof of control of a public HTTPS destination
  on port 443. Reject other ports, private networks and customer-supplied
  trust roots. Apply the runtime's public address checks to literal IPs
  and every DNS answer.
  Send a challenge without customer data. Verify the response before activation,
  repeat on a change of destination and apply the public URL and DNS checks
  on every connection, including verification.
- **System hooks** use the exact operator-approved HTTPS destination. Private
  addresses are permitted. Use system trust or an operator-accepted issuer
  certificate scoped to that destination, following the [issuer fingerprint
  pattern](../auth/auth-api.md) for private CAs. Retain chain and hostname
  verification. Changing the URL or trust root requires operator approval.
  No control challenge is required for an operator-configured endpoint.

Neither path follows redirects. Use a separate signing secret per destination.
Never send an inbound API key to the receiver.

## Receiver protocol

Use POST with
`Content-Type: application/json`. Apply a ten-second total deadline per
attempt including connection and response. Read at most 4 KiB of response
body. Reject oversized challenge responses. For delivery, use only the
status and close the response if discarding the body would exceed the cap.

### Verifying a customer destination

On registration or a change of destination, send a fresh challenge to the
exact URL. Use `Trellis-Webhook-Type: challenge` and a JSON object with one
`challenge` field containing a random single-use token (`HC`,
128 OS-random bits). Send no Event, bearer key or signing secret. Expect
HTTP 200 and the same one-field JSON object, with the token unchanged.
Compare the token against the pending subscription revision and destination
and consume it once. Expire it with the attempt. A stale reply cannot
activate a replacement.

Record timeout, rejection or a malformed reply as failed verification.
The owner can retry with `/verify`. A retry invalidates the earlier token.
Inspect status with GET. Until verification and the service's approval
both succeed, the new revision receives no Events. Keep the prior active
revision while replacing a subscription. A filter-only edit on a verified
destination retains verification.

### Signing and rotation

Generate a separate 32-byte random signing key for each subscription
destination. Return its unpadded base64url representation once to the
authorized manager on registration, destination replacement or rotation.
Seal the key at rest. Never include it in a GET, log, challenge or delivery.
Use the same lifecycle for system destinations through administrative RPCs.

For a delivery, send the exact projected UTF-8 JSON bytes with these headers.

| Header                 | Value                                                               |
| ---------------------- | ------------------------------------------------------------------- |
| `Trellis-Webhook-Type` | `delivery`                                                          |
| `Trellis-Delivery-Id`  | Stable `HD` delivery ID                                             |
| `Trellis-Event-Id`     | Original `EV` Event ID                                              |
| `Trellis-Timestamp`    | Attempt time in decimal Unix seconds                                |
| `Trellis-Signature`    | One or two comma-separated lowercase hexadecimal HMAC-SHA256 values |

Use the decoded signing key. The signed input is the ASCII bytes of
`timestamp.deliveryId.eventId.` followed immediately by the exact body
bytes, with literal dots and the three header values substituted in order.
Receivers verify the raw body before parsing, compare signatures in constant
time, reject timestamps more than five minutes from their clock and
deduplicate by delivery ID across the replay window. Return 2xx after
durable acceptance, including on a duplicate. A retry uses the same IDs
and body with a fresh timestamp and signature.

Rotation starts a 24-hour overlap by default. Emit the new signature first
and the previous signature second. Accept either during overlap. Retire
the previous key at the deadline. A further rotation retires the oldest
key immediately. Support zero overlap for compromise. Changing the URL
always starts with a fresh key and no overlap with the former destination.
Include the signature format and lifecycle in human protocol review.

## Durable intake, cost and ordering

The platform subsystem owns intake and delivery in both `all` and `platform`
runtime modes. The optional Events projection process is independent. Use
the platform's workspace-specific broker account and coordinate concurrent
workers through durable claims.

Allocate one runtime-owned durable Consumer per workspace and exact source
Event identity and generation, shared across the workspace's hooks for that
Event. The workspace administrator approves the Consumer, selected Event
and limits as part of enabling the first mapping. Subsequent mappings
require their own publication approval. Place the Consumer in that workspace's
NATS account, start at new Events and preserve its position across restarts.
Retire it after the last mapping is disabled and pending intake is settled.

Use explicit acknowledgement and unlimited broker redelivery
(`max_deliver = -1`). Renew the acknowledgement while actively recording
a bounded page and set `ack_wait` above the progress interval. Stop pulling
at capacity. Broker redelivery covers interruptions before verification
is durably recorded. After that point, the workspace worker also checks
the oldest 16 unfinished cursors every 15 seconds. It resumes from the
stored evidence and payload, even if the broker has expired the Event or
the last destination was disabled. Recovery and broker redelivery lock
the same cursor and commit each page with its deliveries. The independent
outgoing attempt budget starts only after the delivery is persisted.

The source [Event stream](./data-retention.md#jetstream-streams) retains
seven days of data. A missed acknowledgement cannot extend that window.
Record intake progress, oldest pending age and last successful intake.
Expose backlog and remaining retention headroom in `Health.Storage`.
If the stream advances past unresolved history, record the affected
interval and surface a possible gap in subscription health. Distinguish
confirmed losses from uncertainty on filtered subjects. Never infer a
missing Event from a sequence gap alone or fabricate per-subscriber dead
letters for Events never observed. Persist the projected body, original
verified Event evidence and matching revisions needed for delivery and
replay independently of source retention.

Index subscriptions by workspace, Event and parameter constraints. Limit
active subscriptions per source and per owner. A single Event matching N
customer subscriptions needs up to N decisions for the first send, plus
one for each retry or replay. System hooks require no domain decision RPC.
Bound matching work in pages and persist progress across worker restarts.
Enforce finite workspace limits for pending deliveries, decision RPCs in
flight, HTTP sends in flight, attempt counts and delivery age. Limit
concurrency per destination as well. Apply backpressure at capacity, leaving
unrecorded intake unacknowledged. Report backlog and retention pressure.
Reject new subscriptions at quota. Never bypass a decision to clear a queue.

After durable intake, delivery is at least once within the retry and retention budget. Duplicates
and reordering are possible, even for one subscription. A delayed retry
does not hold up later Events. Receivers needing ordering must use a domain
revision in the declared payload or read current state.

## Delivery and replay

The receiver and dispatcher follow these delivery rules.

1. Verify the Event proof and bind the intake record to the workspace,
   source Event and eligible subscription revisions. Retain that selection
   through redelivery, including an empty match set.
2. On verified durable intake, record eligible deliveries before acknowledging
   the Event. Deduplicate by source Event ID and original subscription
   revision in the workspace. Redelivery of the same source must not add
   newly created subscriptions to an old delivery set.
3. Before each send, retry and replay, apply the
   [replacement rules](#replacing-a-subscription) from intake through the
   active revision. Check current authority and filters. Discard a decision
   if the active revision changes before the send is claimed. Stop delivery
   on revocation.
4. [Sign each attempt](#signing-and-rotation), including both IDs and the body. A 2xx response
   completes delivery. A lost response may cause a duplicate. Keep the
   delivery ID stable so the receiver can deduplicate.
5. Retry transient transport failures, 408, 429 and 5xx responses within a
   bounded budget using the shared backoff. Isolate concurrency and failures
   by destination. Send permanent or exhausted failures to a dead letter
   for targeted replay. Replaying one delivery must not republish the Event
   or deliver it again to successful subscribers.

## Implementation and verification

- Resolve Event parameter paths in `crates/idl/src/compile.rs`. Generate
  customer hook handlers in `crates/codegen-ts` and `crates/codegen-rust`.
  Track them through normal provider readiness and shutdown. Use the
  existing Event proof and durable intake path. The replay dispatcher in
  `crates/events-runtime/src/dead_letters/replay.rs` targets a Consumer
  resource. An outgoing delivery also needs a specific subscription revision
  so retries do not repeat the entire fan-out. Reuse the public HTTPS
  restrictions in `crates/runtime/src/platform/auth/remote_http.rs` for
  customer destinations.

Follow the [storage policy](./data-retention.md#http-bridge-storage)
and [installation transfer rules](../auth/installation-export.md#http-bridge-records).
Before release, exercise the following cases with ordinary runtime builds.

- Run a real HTTPS receiver on port 443 in an isolated CI network with
  controlled DNS, a public-class address confined to that network and a
  certificate trusted by the production TLS client. Prove both successful
  delivery and rejection of private answers without weakening runtime checks.
  Exercise failed verification, retry, stale challenge responses, independent
  signature verification, body tampering and rotation across the overlap.
- Deny direct calls to both decision handlers under a subscriber's authority.
  Verify delivery in platform-only mode and recovery after intake restarts.
  Exercise delayed intake past source retention and observe the health warning.
- Publish durable Events for two customers and two channels. A system
  destination granted the full Event sees both customers. A customer
  destination with only a channel filter receives the full declared payload
  solely for its permitted customer. Verify these results at real HTTPS
  receivers. Lose one acknowledgement, restart the dispatcher and check
  that only that destination receives the same delivery ID again. Remove
  customer membership between attempts while retaining the hook grant.
  Verify that the revoked customer receives no retry or replay and a still
  authorized subscriber continues to receive orders. Stop the authorizing
  service and verify pending sends resume only after a fresh decision.
- Create a customer subscription over HTTP as a service account. Rotate the
  managing key and verify continuity, then disable the account. Verify a
  private receiver with an operator-approved issuer works for a system
  destination and is refused on the customer registration path.
- Queue retries for two channels. Narrow the filter to one, then widen it
  before the next attempt. Verify only the retained delivery retries with
  its original ID. Replace the destination and confirm neither a pending
  attempt nor replay can send earlier Events to the replacement.
