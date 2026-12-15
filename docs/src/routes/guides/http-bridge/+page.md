---
title: HTTP APIs and outgoing webhooks
description: Publish Orders on the Trellis listener, approve requests and verify deliveries.
---

# Publish Orders over HTTP

For the 0.106.0 release candidate, evaluate the HTTP bridge in an isolated installation with test receivers.

A partner can place an order with an ordinary HTTPS client. The Orders service still implements its native RPC over NATS. Trellis authenticates the caller and translates between the HTTP contract and the native contract. Orders decides which customers the caller may act for.

## Prepare the provider

Upgrade the server, CLI and provider SDKs together. Rebuild and deploy providers before enabling a mount. Check exhaustive matches for service accounts, anonymous callers and HTTP bindings. A service account has no interactive session. A public caller has no user profile. Never use the key ID to identify an Operation owner.

Check a native request first. Leave native traffic running when disabling an HTTP route. Keep upgraded readers installed for as long as retained Operations contain HTTP creators.

## Declare a partner API

Use a separate package beside the [Orders example](/guides/write-a-service). Save this manifest as `trellis.toml`.

```toml
[package]
name = "partner"
version = "1.0.0"

[sources]
routes = "routes.trellis"

[dependencies]
sales = { package = "acme-orders", path = "../orders" }
```

In `routes.trellis`, select the single RPC that the partner needs.

```trellis
import { orders } from sales;

http Partner@v1 {
  title "Partner";
  description "Place a customer order.";
  post "/orders" { rpc orders.Create; status 201; }
}
```

Resolve the package and generate OpenAPI 3.1. Use the mounted base URL when configuring the generated client.

```sh
trellis update
trellis openapi Partner > partner.json
trellis http review Partner
```

Review the resolved targets, anonymous routes and reported changes. Use the exact digest returned by the review. The CLI uses the active workspace.

```sh
trellis http install Partner --review-digest "$REVIEW_DIGEST"
trellis http list
trellis http mount "$API_ID" "$GENERATION" "$REVISION" demo
```

Use the ID, installation generation and revision from the result. A path belongs to one workspace across the installation. Add `--origin https://partner.example` only for browser access from that origin. CORS does not authenticate a request. Keep machine keys on the server.

## Approve the client

In Console, open **HTTP access**. For a machine, create a service account, grant the Orders permission and select that account under **Keys**. For a personal key select **My account**. Choose Partner and review the requested grants. Store the secret immediately in the client's secret manager. Lists and repeated requests cannot recover it.

For automation, use `trellis http scope --account "$ACCOUNT_ID"` to inspect current machine grants. Prepare a JSON file with a name, an `apis` array of `{ "apiId": "...", "generation": "1" }` entries and an `approvals` array containing the selected capability records from scope. Use `trellis http issue selection.json --account "$ACCOUNT_ID"`. Omit the account flag for a personal key.

```sh
curl --fail-with-body "$ORIGIN/api/demo/orders" \
  -H "Authorization: Bearer $PARTNER_KEY" \
  -H "Content-Type: application/json" \
  --data '{"customerId":"C42"}'
```

A successful call returns 201 and the order ID. The key selects a declaration generation. The owner's current workspace grants and the consent recorded for the key both apply on every call. Reapprove after reviewing changed consent. Rotate with at most 24 hours of overlap. Revocation invalidates both secrets. Review continuing subscriptions separately before offboarding the owner.

### Review a provider upgrade

Before accepting a native API update, run `trellis http preview "$NATIVE_API_ID" --root ../orders` against the new locked package. If the package declares an HTTP API that targets just one native API, you can use the same declaration name or full HTTP ID as in `trellis http review`. For example, `trellis http preview Partner --root ../orders` reviews the native permissions behind Partner. For multiple targets, preview each native API ID separately.

Review each service account, key or subscription ID and the changed permission. Repeat the command with `--approve "$SELECTION"` for each record you want to keep active. Console offers the same review under **Keys**. Approval applies at installation only if the package, record, capability and administrator rights still match. Each personal key owner must reapprove changed permissions separately.

## Change a publication

Use `trellis http review` and `trellis http update` to accept a compatible revision. Update the mount explicitly with `--mount-id` and `--version`. Keep the previous revision available for rollback. Use `--disable-starts` to stop new Operations while retaining status and cancellation.

Operation starts return 202. Keep the complete Location. Send GET to poll and DELETE to request cancellation, using an authorized key for the same owner and HTTP API generation. Keep application idempotency when a write may have completed without a reply. Do not submit it again automatically. Include the Trellis reference when reporting failures.

Disable a mount with `trellis http disable "$MOUNT_ID" "$VERSION"`. This stops HTTP calls and suspends customer subscriptions on the mount. Stop independent system exports before retiring the declaration.

## Size and rate limits

Send JSON bodies up to 1 MiB. The 15-second request deadline includes admission and dispatch. If a request times out after dispatch, check the outcome with the service before retrying a write.

Each replica applies the following limits independently. Distributing traffic across replicas can increase the total rate. A 429 response includes `Retry-After` in seconds.

| Scope                                  | Requests per second | In flight |
| -------------------------------------- | ------------------: | --------: |
| Listener                               |               1,000 |       256 |
| Source address                         |                 100 |        16 |
| Workspace                              |                 500 |       128 |
| Mount                                  |                 250 |        64 |
| Caller key or anonymous principal      |                 100 |        24 |
| Subscription management per credential |                  10 |         4 |

## Deliver an Event

Use a system hook for an operator-approved export of an Event. Use a customer hook when the domain service must decide which records one subscriber can receive. The [outgoing webhook design](/design/core/outgoing-webhooks) shows both declarations for Orders. Incoming requests use [receiving webhooks](/guides/receiving-webhooks).

For a system hook, use **Outgoing webhooks** or `trellis http create-hook receiver.json`. Supply `apiId`, `generation`, `revision`, `hook`, `url`, a `filters` object and an optional `issuerPem` for a private endpoint. Confirm who controls the URL and which Event fields it will receive. A system receiver may see all matching Events.

A customer uses POST on `_trellis/hooks/{name}/subscriptions` relative to the mount, with `url`, typed `input` and optional `filters`. Use public HTTPS on port 443. The receiver must reply to a challenge with HTTP 200 and exactly the one-field JSON object it received. Never follow a redirect. Check status before relying on delivery. The owner can retry verification, replace a revision, rotate its secret or disable the subscription. The provider must approve the scope and make a fresh decision for every delivery attempt.

The generated OpenAPI document describes the subscription responses. List subscriptions with GET and pass a non-null `next` value as `?after=` on the next request. GET on the returned `statusUrl` shows the current revision, verification status and delivery counts. Save the signing secret when creating a subscription, changing its URL or rotating the secret. DELETE returns 204 with an empty body.

For each delivery, decode the signing secret from unpadded base64url. Compute HMAC-SHA256 over the exact bytes of
`Trellis-Timestamp`, a period, `Trellis-Delivery-Id`, a period, `Trellis-Event-Id`, a period and the raw body. Compare the lowercase hexadecimal MAC in constant time against the comma-separated signatures in `Trellis-Signature`. Check timestamp freshness in both directions. Deduplicate by the delivery ID. Persist the accepted work before returning 2xx. Expect retries and reordering.

## Recover and transfer

Inspect failed deliveries with `trellis http deliveries "$SUBSCRIPTION_ID"`. Correct the receiver before using `trellis http replay "$DELIVERY_ID"`. Replay targets only that delivery. Automatic attempts stop after eight attempts or one day. Up to three manual replays are available within seven days of intake. Delivery waits up to ten seconds for the receiver. Investigate queue pressure before the seven-day Event retention window closes. Trellis resumes verified Events from PostgreSQL after a restart, even if the broker copy has expired. A possible gap means the stream advanced beyond the last recorded position. Reconcile against the source service for Events that may have expired before Trellis recorded them.

Before moving installations, drain pending work and stop the original receivers. Preview the import and resolve identity, consent and mount conflicts. Queues, attempts, temporary authority and challenges stay on the source. Reapprove imported keys, publish the intended mount and explicitly approve each system receiver with `trellis http resume-hook`. Customer subscriptions need a new owner-approved revision and verification. Only new Events enter delivery after cutover.
