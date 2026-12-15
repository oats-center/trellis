# HTTP bridge implementation plan

**Status** — Steps 1–10 are implemented on `integration/http-bridge`.
Step 11 uses the full Pipeline to verify the release candidate. See the
[contract review](#contract-review) and [engineering guidelines](design/core/engineering-patterns.md#how-to-choose-and-verify-a-change).

**One release.** Build and verify the whole feature before anyone uses it or
any part ships. The steps below are engineering checkpoints on an integration
branch. Keep unfinished work out of release branches, published packages and
operator deployments. Use ordinary production builds in isolated development
and CI installations. There is no preview release, partial rollout or temporary
compatibility layer between steps.

## Integration status

Use the [Orders guide](docs/src/routes/guides/http-bridge/+page.md) for
the supported commands. The [standalone declaration](integration/fixtures/http/contract.trellis)
imports the [native provider](integration/fixtures/http-provider/contract.trellis)
and Orders. Keep new IDL syntax out of the native fixture that the previous
release installs before its upgrade. Startup rehearses built-in changes
against the old schema before running the forward migrations.

The combined local workflow uses two workspaces, two replicas, Rust and
TypeScript providers and an independent HTTPS receiver. It rotates a machine
key while work is running, restarts the provider, polls on the other replica
and checks owner access to the result. The resumed Operation publishes an
Event. The customer loses permission before retry, while the system receiver
still receives the Event. A stale challenge cannot replace a verified URL.
Narrowing a filter
cancels pending retries, and widening it again does not restore them. A new
destination receives only fresh Events. Native calls continue after mount
rollback.

Run `bash scripts/check-http-receiver.sh` on Linux after staging the
integration binaries. For a local `bash scripts/check.sh quick` build, set
`TRELLIS_TEST_FIXTURE_BIN_DIR="$PWD/target/debug"`. The test creates its
own network namespace and never routes to the public internet.

The candidate must pass the normal Pipeline before publication. The
protocol and models crates require a minor package version increase
under the pre-1.0 Rust compatibility rules. New caller variants affect
exhaustive matches, and fields added to public records affect struct
literals. Use the release tooling for package versions and keep the existing
wire format versions.

### Local performance observations

Three runs of the optimized server used a local TypeScript provider, a
machine key and a plain HTTPS client. Each sent one cold Echo followed by
80 sequential requests. The median of the three cold times was 49 ms.
The median warm p50 was 9.1 ms and p95 was 15.2 ms. Each run created one
short-lived HTTP context for the 81 calls. Native Echo p50 was about
2.3 ms on both the published 0.105.2 server and the integration build.
Other local checks shared the machine. Repeat under controlled load
before drawing a capacity or regression conclusion.

A ten-minute run issued 13 bursts of 81 HTTPS calls with one machine
key, 25 seconds apart, then observed expiry. The first 972 calls shared
one signed context of 1,335 bytes. During renewal two contexts briefly
overlapped. The old material expired in NATS and the next PostgreSQL
cleanup removed its row. At 621 seconds the second context had expired
in NATS and one expired SQL row awaited its next cleanup. These numbers
measure signed bytes, excluding database and index overhead.

Three Events sent to 129 subscriptions crossed the 128-row intake boundary.
With a 50 ms receiver delay and one 500 ms destination, 387 deliveries
finished in 2.1 seconds. Restarting the server and broker during delivery
and dropping acknowledgements extended that to 63 seconds. The worker
reclaimed leases after 30 seconds and JetStream redelivered unfinished
intake after 60 seconds. Retried deliveries kept their IDs.

With 100 destinations withholding acknowledgements, the queue stopped
at 10,000 pending deliveries. Once released, all 10,200 deliveries drained.
Forcing a process crash and advancing the stream floor exposed an unfinished
Event stranded after its broker copy expired. With PostgreSQL cursor
recovery, all 10,200 recoverable deliveries completed and pending bytes
returned to zero. The subscription reported a possible gap for history
the worker never recorded. An online worker also reported a possible gap
when retention advanced during queue pressure.

The 21-sample IDL compilation benchmark increased from 20.9 to 23.6 ms for
the expanded built-ins and from 42.6 to 47.7 ms for the runtime package
that imports them. The standalone TypeScript and Rust service examples
stayed near 0.59 and 1.22 ms. Include the cost of importing built-ins
when evaluating future additions to the management API.

## What we are building

An HTTP client can call a published Trellis RPC, start and control an
Operation, or subscribe to authorized Events without installing a Trellis SDK.
Trellis owns the listener, key management and outgoing delivery. Providers
use native contracts and the existing NATS transport. Customers can switch
individual endpoints through their upstream router **after** the whole
feature ships.

| Design                                                     | Implementation responsibility                                                            |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| [HTTP bridge](design/core/http-bridge.md)                  | Versioned declarations, publication, OpenAPI, shared listener and Operation controls     |
| [HTTP keys and caller authority](design/auth/http-keys.md) | Personal keys, service accounts, public calls, consent, proof verification and retention |
| [Outgoing webhooks](design/core/outgoing-webhooks.md)      | System exports, customer subscriptions, service decisions, signed delivery and replay    |

Keep domain-specific HTTP handlers, legacy credential emulation, general
outbound HTTP, Live streaming and file transfers outside this change.
Existing incoming webhooks keep their current behavior.

## Work sequence

Each row can be reviewed independently. Use the dependencies to split work
without creating independently shippable subsets. Include the corresponding
functional checks with each change.

| Step                                    | Depends on                         | Observable result in development                                                  |
| --------------------------------------- | ---------------------------------- | --------------------------------------------------------------------------------- |
| 1. Contract and protocol review         | Current specs                      | Agreed wire examples, compatibility decisions and persistence design              |
| 2. IDL and OpenAPI                      | 1                                  | Compile a standalone HTTP package and an OpenAPI client                           |
| 3. Caller verification                  | 1                                  | Rust and TypeScript distinguish HTTP owners and enforce their signed restrictions |
| 4. Catalog and mounts                   | 2                                  | Admin can install, review, pin, switch and retire HTTP declarations independently |
| 5. Keys and authority                   | 3, 4                               | Auth issues scoped credentials and bounded request authority in a workspace       |
| 6. HTTP dispatch                        | 2–5                                | A plain HTTPS client reaches a real provider under the correct caller             |
| 7. Operations                           | 6                                  | Status and cancellation survive key rotation, restart and authority expiry        |
| 8. Durable delivery and system hooks    | 2–5                                | A verified Event reaches an approved receiver with recoverable delivery           |
| 9. Customer hooks                       | 6, 8                               | A permitted customer receives only service-authorized Events                      |
| 10. Operator and installation workflows | Start with 4, finish after 7 and 9 | CLI, Console, export, import, health and guides cover the full lifecycle          |
| 11. Integrated acceptance               | All preceding work                 | One release decision for the complete feature                                     |

## 1. Resolve public contracts before encoding them

Start with the [Orders walkthrough](docs/examples/orders/contract.trellis)
and the [HTTP provider fixture](integration/fixtures/http-provider/contract.trellis).
Sketch one standalone HTTP package, a personal call, a machine call, a
public call, an Operation start and one delivery of each hook type. Walk
each example from its original IDL to the observable HTTP exchange.

- Review the HTTP declaration identity, package evidence, route compatibility,
  generated control paths and hook capabilities. Settle how a pinned
  response projection is selected for outstanding Operations after a mount
  update, and how disabling a mount affects existing outgoing subscriptions.
- Review signed principal, credential and binding representations, typed
  IDs and tokens, anonymous scope and the dispatcher-only permission for
  hook decisions. Check the effect on exhaustive Rust matches, TypeScript
  unions, protocol WASM and persisted Operation records. Preserve native
  callers and existing records.
- Review the challenge, exact signed bytes, timing, overlap and retry
  behavior with an independent receiver. Choose finite intake, concurrency,
  attempt, delivery age and replay limits. Define the import conflict and
  cutover policy for credentials and destinations.
- Obtain the explicit human approvals required by the
  [protocol review](design/core/http-bridge.md#implementation-review) before
  implementing the affected changes. This plan approves no format or version
  changes. Use forward migrations in `crates/runtime/migrations/platform/`
  without editing shipped baselines. Develop against fresh databases and
  verify upgrades from the shipped schema.

### Contract review

Human approval on 2026-12-15 covers the additive caller, credential,
Operation creator, SDK and WASM changes and the proposed HTTP, IDL,
management, export and webhook contracts. Existing public version numbers
stay unchanged. Use forward migrations for storage.

The examples below use the integration build. The customer Orders extension
is an illustration of the same decision workflow as the fixture’s MyChanges hook.

#### From a locked package to the wire

Use a standalone package with the HTTP provider fixture as dependency `fixture`
and the Orders example as `sales`. Import aliases disappear when resolving
identity. Keep the package digest, its transitive locked source evidence and
each resolved action identity with the revision. Publishing a revision never
activates a native API on behalf of an imported package.

```trellis
import { runtime } from fixture;
import { orders } from sales;

http Partner@v1 {
  title "Partner";
  description "Submit orders and observe processing.";
  post "/orders" { rpc orders.Create; status 201; }
  get "/ping" { rpc runtime.Ping; anonymous; }
  post "/echo" { rpc runtime.Echo; }
  post "/work" { operation runtime.Work; }
  hook Mine { hook runtime.MyChanges; }
  hook Changes { event runtime.Changed; }
}
```

At mount `/api/demo`, send JSON with `Content-Type: application/json` and a
separate `Authorization: Bearer <HK>` for each authenticated caller. The
following IDs in angle brackets stand for actual typed values.

- Alice selects Partner and approves `orders.create`. A personal
  `POST /api/demo/orders` with `{"customerId":"C42"}` invokes `orders.Create`
  as Alice. A successful reply is 201 with
  `{"orderId":"O7","customerId":"C42"}`. The service makes the C42 decision.
- An importer with `echo.call` posts `{"value":"hello"}` to
  `/api/demo/echo`. The provider sees the service account and the signed
  credential reference. HTTP returns 200 with `{"value":"hello"}`.
- The fixture keeps Echo private. It declares a separate
  `rpc Ping { input Empty; output Value; }` with
  `public { allows { rpc Ping; } }` and publishes
  `get "/ping" { rpc runtime.Ping; anonymous; }`. A credential-free GET
  returns 200 with `{"value":"ready"}` under a scoped anonymous principal.
  An invalid supplied key yields 401 even here.
- With `operations.work`, the importer posts `{"value":"batch"}` to
  `/api/demo/work`. The 202 response carries
  `Location: /api/demo/_trellis/operations/<service64>/<operation64>/<S>/<id>`.
  GET after key rotation uses the same owner and API generation. DELETE asks
  that deployment to cancel. Neither path looks up another deployment.
- An operator approves Changes for a system destination. One verified
  `runtime.Changed` matching `value = hello` yields the signed POST below.
  No subscription manager may infer a native Event grant from `echo.call`.
- For the customer case extend Orders with the [Created Event, CustomerOrders
  hook and separate grant](design/core/outgoing-webhooks.md#contract-and-subscription).
  Add `hook MyOrders { hook orders.CustomerOrders; }` to Partner.
  POST `/api/demo/_trellis/hooks/MyOrders/subscriptions` with
  `{"url":"https://partner.example/orders","input":{"customerId":"C42"},"filters":{"channel":"retail"}}`.
  Return 202 and the status URL. The dispatcher signs both decisions, including
  the verified subscriber and revision. After challenge and authorization,
  only a fresh delivery approval for the matching Event permits a POST of
  `{"orderId":"O7","customerId":"C42","channel":"retail"}`. A skip on retry
  ends that delivery. The customer key cannot invoke either decision.

#### Review decisions

- Use the existing creator digest over principal and binding. Adding the key
  there would break rotation. Put the key ID in signed credential data, with
  no bearer material. Reject unsupported bindings in old readers. New readers
  must read native records unchanged. Exhaustive Rust and TypeScript matches
  must cover the new variants. Deploy capable providers before publication
  and keep them while any HTTP creator record remains.
- Keep one immutable control projection per mount, API generation and target.
  Pin it when the first start route goes live. Retain it when disabling starts
  and on compatible updates. Reject any update that would change its output,
  progress or public error projection at the same control URL. A new projection
  needs a separate mount. This avoids a second per-Operation directory and a
  race between provider acceptance and saving the selected projection.
- Disable a mount in the admission transaction. Block its customer controls,
  suspend subscriptions published there and cancel pending sends, including
  replays. An in-flight send can finish. Require explicit reactivation with
  current approvals and new intake. Independently approved system exports
  bound to a catalog revision have their own disable control. Retiring the
  declaration requires stopping both kinds.
- Claim the normalized mount across the origin with one unique index. Use
  tenant-scoped foreign keys for the generation, revision and owner. Key
  verifier lookup, current grants and approval checks belong in the primary
  admission snapshot. Reject import conflicts by ID or path and leave
  imported credentials and mounts disabled until explicit cutover. Drain
  source deliveries first. Reapprove receivers before starting new intake.
- Freeze intake eligibility with a revision boundary per source. Traverse
  immutable subscription revisions by indexed key in pages of 128, recording
  results and the next key together. Keep an empty selection on redelivery.
  Reserve capacity transactionally and stop pulling at 10,000 pending sends
  or 256 MiB per workspace. Limit a source to 1,000 subscriptions and an
  owner to 100 per workspace. Start with 16 concurrent decisions and 16
  sends per workspace, two sends per destination. Allow eight automatic
  attempts in 24 hours, then at most three operator replays within seven days
  of intake. Keep deduplication evidence until source redelivery also ends.
  Validate these initial limits under load.

#### Independent receiver example

For a challenge, echo the single `{"challenge":"<HC>"}` object with 200
within ten seconds. No delivery or secret accompanies the challenge.
For a delivery, use the [signature and rotation rules](design/core/outgoing-webhooks.md#signing-and-rotation).
With the example key `AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8`,
the following request has a 17-byte UTF-8 body with no final newline.

```http
POST /changes HTTP/1.1
Host: partner.example
Content-Type: application/json
Content-Length: 17
Trellis-Webhook-Type: delivery
Trellis-Delivery-Id: HD01ARZ3NDEKTSV4RRFFQ69G5FAV
Trellis-Event-Id: EV01ARZ3NDEKTSV4RRFFQ69G5FAW
Trellis-Timestamp: 1800000000
Trellis-Signature: bb50ee38c350646f1ce3135ee8239f683cc4f7755d95d0c06fec09f184e1ea75

{"value":"hello"}
```

OpenSSL and Node agree on the HMAC over the exact bytes. A trailing newline
fails verification. The timestamp is illustrative. A live receiver also
checks freshness within five minutes and durably deduplicates by delivery ID.

## 2. Compile one representation for HTTP and OpenAPI

Start in `crates/idl/src/` with the AST, parser, semantic compiler,
canonicalization, projection, compatibility and distribution logic. First
compile a standalone package importing `runtime.Echo` under a versioned
HTTP declaration. Carry the locked dependency graph through package
resolution. Extend it to Operation controls, system Event references,
customer hooks, filters and the generated decision actions.

Derive the runtime matcher, input binding, recursive output projection,
error mapping and OpenAPI paths from the same resolved declarations. Expose
document generation through `crates/cli`. Keep paths relative to the
mount. Reject ambiguous templates, reserved controls, incompatible actions,
unsupported transfers and invalid cursor, scalar or filter mappings.

**Verify** by compiling and resolving real packages, checking incompatible
edits and exercising the codecs. Generate and compile a consumer from the
OpenAPI document. Run it against the real listener in step 6. Recompile
existing native packages and verify their evidence remains usable.

## 3. Represent callers and verify authority in both SDKs

Work in `crates/protocol/src/{authorization,model,operation_record}.rs`,
`crates/protocol-wasm`, `crates/trellis` and `ts/packages/trellis/auth/`.
Keep the owner and HTTP API generation stable in the creator identity.
Bind the credential ID, effective rights, workspace and replica signing key
in signed authority. A new key must never change the stored owner or
silently inherit approval. Keep request-only authority ineligible for
Event publication, provider responses and delegation.

**Verify** signed request and response interoperability through native Rust
and the packaged WASM verifier. Exercise old native messages, optional
metadata, wrong API or principal bindings, expired authority and attempts
to publish an Event with a request credential. Compile real SDK consumers
that handle the new caller kinds.

## 4. Install declarations and publish mounts

Author the catalog and mount management RPCs in native IDL under
`crates/builtin-contracts/src/builtin_source/`. Regenerate bindings. In
`crates/runtime/src/platform/auth/`, extend package resolution, catalog
review and deployment-independent installation. Add tenant-owned storage,
generation IDs, pinned revisions and an origin-wide unique mount claim.

Recompute review and authorization in the accepting transaction. Validate
all generated and authored routes before switching revisions. Reserve
`/api/{mount}` on the Trellis origin. Keep provider deployment, publication
and key issuance separate. Connect the generated management RPCs to the CLI
as they become available.

**Verify** installation without a provider deployment owned by the HTTP
package. Race two administrators in different tenants for the same path
against one PostgreSQL primary. A failed update preserves the old mount.
Reinstalling a retired API gives it a new generation. In step 5, verify
an old key cannot use that new generation at the same URL.

## 5. Issue keys and bound request-only authority

Implement service-account administration, personal and machine key
issuance, one-time secret return, rotation, revocation, audit and coarse
last-use reporting in Auth. Store API selections and capability approvals
separately. Recheck current grants, consent revisions and account state on
each admission. Include affected keys in service update review and support
staged consent for built-in upgrades. Extend the same review to affected
subscriptions in step 9.

In `policy.rs`, `authorization_sessions.rs`, `own_context.rs` and `broker.rs`,
issue short-lived authority per replica, key and HTTP API. Sign a fresh
proof per request. Use the existing digest lookup and
[per-entry retention policy](design/auth/http-keys.md#request-only-authority-retention).
Enable message TTL in place for the material bucket. Apply the original
absolute deadline to direct publication, outbox delivery and repair.
Preserve permanent evidence for historical Events. Require acknowledged
publication before dispatch and return 503 when it cannot be established.

**Verify** with real PostgreSQL and JetStream. Exercise logout, login-only
OIDC roles, persistent grants, changed consent, overlap and cross-workspace
denials. Verify a cold reader resolves current authority. After the deadline
and a broker restart, the HTTP context is gone and a retained native Event
still verifies. A delayed retry cannot recreate the expired context.

## 6. Prove the full HTTP request path

Register a platform dispatcher in `crates/runtime/src/platform/mod.rs` on
the existing listener. Integrate trusted client address handling, early
limits and CORS with `listener.rs` and failure reporting with
`http_failure.rs`. Resolve the mount and workspace for every HTTP/1.1
request and HTTP/2 stream. Authenticate and authorize against the primary
database. Reuse the native request proof, reply verification, timeout and
retry rules on that workspace's NATS connection. Return only the published
projection and safe errors. Log the route template and correlate request
and failure IDs.

**First end-to-end check.** Use a real provider implementing `runtime.Echo`
and a separate HTTP package mapping `POST /echo` to that RPC.

1. Call the provider natively. Install the HTTP package and verify the URL
   is unavailable before publication.
2. Mount it at `/api/demo`. Create a service account, grant `echo.call`,
   then issue a key selecting this HTTP API. A plain HTTPS client sends
   `{"value":"hello"}` to `POST /api/demo/echo`. Check the returned value
   and the verified principal observed by the provider.
3. Call through the generated OpenAPI client and a personal key. Exercise
   real Rust and TypeScript providers. Publish the same RPC under a second
   HTTP API and confirm the first key cannot access it.
4. Revoke the key through one replica. Reuse an existing HTTP/2 connection
   to another and confirm the next request fails before reaching the
   provider. Disable the mount and repeat the native call successfully.

Then cover explicit anonymous publication, invalid credentials on public
routes, nested projection against a newer provider, mapped and unmapped
errors, source limits during a database outage and a browser-readable
failure reference. Verify an uncertain write is never resubmitted.

## 7. Support durable Operations

Reuse the native Operation implementation and the SDKs' creator checks.
Generate start, status and cancellation routes. Include the owning deployment
in the returned Location. Preserve the approved snapshot projection and
exclude transfer and recovery internals. Separate disabling new starts from
disabling the mount. Never silently redirect an existing reference to a
different deployment.

**Verify** start with one key, rotate it, expire the original authority,
restart the provider and poll and cancel through a second key for the same
owner and API. Reject another owner or API and revoked control rights.
Exercise lost acceptance, disabled starts, a disabled mount and removed
deployment. Test recovery of retained native and HTTP records across the
Rust and TypeScript implementations.

## 8. Build durable intake and deliver system hooks

Implement outgoing workers in the platform subsystem so they run with
or without the optional Events projector. Keep incoming webhook intake
separate. Start with one system hook for `runtime.Changed` and an
operator-approved receiver. Reuse tenant Event verification and resource approval.

Persist the intake selection, delivery identity, projected bytes and
source evidence before acknowledgement. Use bounded pages, durable claims
and shared retry backoff. Implement per-destination limits, pressure
handling, gap reporting, dead letters and delivery-specific replay.
Sign individual attempts, rotate destination secrets and support explicit
operator trust for private endpoints.

**Verify** with a real receiver in platform-only mode. Lose an acknowledgement,
restart a worker and verify the same delivery ID and body. Replay one failed
destination without redistributing the Event. Exercise two workers, exhausted
capacity, source-retention gaps and recovery after a crash during fan-out.

## 9. Add service-authorized customer subscriptions

Generate typed decision handlers in `crates/codegen-rust` and
`crates/codegen-ts`. Restrict both transport permissions and handler
verification to the platform dispatcher. Add subscription management,
challenge, re-verification and rotation controls under the selected mount.
Use the existing public HTTPS restrictions in
`crates/runtime/src/platform/auth/remote_http.rs`. Include subscriptions
in consent review and emergency revocation workflows.
Validate mandatory constraints and optional dotted filters. Authorize each
attempt afresh and check the active revision when claiming the send.

**Verify** user and service-account ownership, rejected direct handler
calls, unauthorized records, service outages and domain revocation between
attempts. Narrow and widen a filter during retries. Replace a destination
and confirm old payloads cannot follow it. Exercise an independent HTTPS
receiver on port 443 in isolated CI networking with trusted TLS. Verify
failed and stale challenges, tampered bodies, overlapping signatures,
replay and rejection of private customer destinations.

## 10. Complete operator workflows and persistence

Build these paths with the corresponding feature work. Finish them together.

- **CLI and Console.** Use the same generated Auth RPCs for review,
  publication, rotation, reapproval and emergency disablement. Separate
  personal and administrator permissions. Surface delivery health, replay,
  affected integrations and one-time secret handling. Exercise the workflows
  through the CLI and a real browser. Follow [Console design](web/DESIGN.md).
- **Installation lifecycle.** Implement the
  [portable records](design/auth/installation-export.md#http-bridge-records)
  in `crates/runtime/src/platform/auth/installation_export.rs`. Exercise
  export, preview, import, resealing, conflicts, consent changes and explicit
  cutover without duplicate sends. Verify earlier exports still import.
- **Storage and performance.** Extend `crates/runtime/src/health/storage.rs`
  for the [new data classes](design/core/data-retention.md#http-bridge-storage).
  Measure cold and warm requests, primary database cost, idle traffic,
  material growth across expiry windows, fan-out and slow destinations.
  Compare matched release builds using the [repository plan](PLAN.md).
- **Documentation.** Publish the Orders walkthrough, OpenAPI generation,
  provider upgrade requirements, key lifecycle, receiver protocol, operational
  limits and recovery procedures with the finished implementation. Update
  native IDL guidance, SDK reference docs, design docs and applicable
  `docs/static/llms-*.txt` guides. Regenerate `llms-full.txt`.

## 11. Accept and release the complete feature

Use [functional verification](design/core/testing-patterns.md) and the
[release guide](docs/src/routes/guides/releasing-trellis/+page.md). Run
focused checks throughout development. Regenerate contracts with
`cargo xtask install` when affected and run `bash scripts/check.sh quick`.
For final runtime acceptance, run the live suites against ordinary builds.

```sh
cargo test --manifest-path Cargo.toml -p trellis-rs --test integration -- --test-threads=1
npm run test:integration
npm --prefix docs run build
```

Before a release candidate, exercise the complete installation with multiple
workspaces, two server replicas, real NATS, PostgreSQL, TLS, Rust and
TypeScript providers, plain HTTP clients and independent webhook receivers.
Run one workflow across the features with a generated fixture service.

1. Publish an API with an RPC, an Operation that emits a durable Event,
   a system hook and a customer hook. Register two customers with different
   access and a system receiver approved for the whole Event.
2. Have a machine client submit work through HTTP. Rotate its key and
   restart the provider while work is running. Poll through the other
   replica and read the result using the RPC. Confirm access remains
   scoped to the owner and API.
3. Verify the system and authorized customer receivers get the Event and
   the other customer cannot retrieve the result or receive a delivery.
   Have the authorized customer receiver withhold its acknowledgement.
   Withdraw its access and verify the retry cannot disclose the payload.
4. Disable the HTTP mount and verify the native provider is still usable.

Run the normal Pipeline including browser, previous-release upgrade and
packaging checks. Reuse producer-built executables in CI.

Upgrade a prior native installation and show existing clients still work.
Verify the [operator rollout](design/core/http-bridge.md#initial-rollout)
with compatible providers before enabling HTTP. Include rollback of a mount
while native requests continue. An SDK downgrade remains unsafe while
retained Operations require newer caller bindings.

**Release together only when all steps pass.** Keep the server, built-in
contracts, SDKs, CLI, Console and guides on the same verified candidate.
If a required flow fails, hold the feature and fix it on the integration
branch. Use only isolated test installations and receivers until the
complete feature is ready.
