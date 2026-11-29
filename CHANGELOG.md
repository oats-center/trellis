# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- A Rust Live subscription whose session ends while it is about to wait now
  sees the end instead of waiting forever, and a reader waiting during
  activation is woken when the session becomes active.

## [0.100.0-rc.58] - 2026-11-29

### Changed

- Every Trellis ID now carries a type prefix, and no bare ID is accepted
  anywhere: Auth RPCs, signed requests, events, session proofs, session
  authority and imports refuse a bare ULID or another kind's ID like a
  malformed one. Besides rc.57's `U`, `S`/`SI`, `D`/`DI`, `R`, `SE`, `J` and
  `O`, the prefixes include `RQ` request, `EV` event, `IK` idempotency key, `ER`
  error reference, `AU` audit entry, `IN` installation, `P` instance principal,
  `C` service claim, `OG` OAuth grant (one ID for a grant and its delegation),
  `AF` password-reset or identity-link flow and `AT` attachment; the full list
  is `IdKind` in Rust and `ID_PREFIXES` in TypeScript. Webhook URL (`WH`),
  transfer (`TR`) and Live session, open and challenge (`LS`, `LO`, `LC`) IDs
  are a prefix and 128 random bits, not ULIDs. The IDL `ulid` type requires a
  prefix; the new `bare_ulid` type is for IDs a service makes for its own
  records. rc.57 and earlier IDs are not accepted.
- Exports from release candidates import only into the same release. An
  installation export or service bundle from an earlier release candidate is
  refused, naming the release that made it. From 0.100.0 on, an export imports
  into its own release and every later one. A later release's export is still
  refused.
- An import refuses an entry, record kind or field its release doesn't write,
  instead of skipping it. Service bundles from rc.55 and earlier (container
  format 1) are refused.
- The import result's `replaces` list is always present.

### Fixed

- A service still waiting for approval lists its updates by its claim ID, so
  `trellis svc introduced updates` and the Console's review page work again.
- TypeScript file transfers accept `TR` transfer IDs.
- A prepared Rust Live session keeps its full activation reservation instead
  of expiring at the caller's request timeout.

## [0.100.0-rc.57] - 2026-11-28

### Changed

- An installation export or service bundle imports into its own release or
  any later one. A later release's file is refused before anything changes,
  with a message naming both releases. Imports read every earlier format. A
  service bundle from rc.55 or earlier imports without its roles and grants
  and names them, including directly granted capabilities. A backup still
  restores only into its own release (#195).
- Generated IDs carry a type prefix of one or two letters before the ULID:
  `U` user, `S`/`SI` service deployment and instance, `D`/`DI` device
  deployment and instance, `R` role, `SE` session, `J` job, `O` operation,
  among others. Existing bare IDs are kept and still accepted, so IDs survive a
  move. rc.56 and earlier can't read prefixed IDs.
- `trellis svc import` keeps no import record. A retry reloads everything, and
  lists any existing stream or queued job it would replace; it replaces them
  only with approval, typed at a prompt or given as `--replace-existing` (also
  on `trellis-server import`).
- `/readyz` answers ready only once the platform's built-in service serves Auth
  and State.

### Fixed

- An interrupted installation import finishes a waiting deployment only from
  the bundle it was imported from. An interactive `trellis-server import`
  previews, asks only when something would be replaced, then imports once and
  reports every deployment. Importing an export again asks to replace nothing
  for a deployment already restored.
- TypeScript operation providers accept the same invocation IDs as Rust ones.
- A job redelivered to the host that is still running it is left to that
  attempt, in both the TypeScript and Rust runtimes, so a stalled host never
  runs a handler twice.
- A TypeScript request that picks up a connection closing underneath it waits
  for the next connection instead of failing, when nothing was sent.
- A malformed installation export or service bundle is refused before anything
  changes, naming the entry and field.

## [0.100.0-rc.56] - 2026-11-27

### Added

- `trellis-server export` and `import` move a whole installation's
  configuration: users with their IDs and sign-ins, admin, roles and grants,
  sign-in providers and their secrets, apps and consents, themes, devices, and
  every service with its settings and waiting jobs, and users' and devices'
  State. Records are versioned, so an export imports into a later release.
  Imported installation settings replace the target's; a conflicting user,
  app or role is reported and skipped, and the exported admin's privileges go
  to the target's admin. `--check` previews it.
- `trellis users create --id` creates a user with a given Trellis user ID.

### Changed

- Trellis no longer falls back to the system temp directory.
  `trellis-server check` copies databases beside them. A user installation's
  runtime folder falls back to `$XDG_STATE_HOME/trellis/run` or
  `~/.local/state/trellis/run`. Accepted certificate fingerprints and the CLI
  package cache fail clearly when no home or XDG folder is set.
  `CertificateAcceptance::for_program` now returns `std::io::Result`.
- `trellis svc import` recreates the roles, members, grants and app consents
  that use the service's APIs, matching users by ID and then by sign-in, and
  reports what it skipped. Service bundles are format 2; earlier bundles are
  refused.
- Before the first stable release, `restore` refuses a backup from another
  release and points to installation export; between stable releases it
  migrates an earlier release's backup forward.
- An unexpected failure in a settings check or derive builder shows fixed text
  ("the check failed" / "building the value failed") in status and health; the
  service's own log carries the error with secret values redacted. Explicit
  rejection reasons are kept, redacted.

### Fixed

- An empty or relative `XDG_*`, `HOME` or `USERPROFILE` counts as unset, so
  runtime files never land in the working directory, and a bundle needs only
  the cache folder from the user's environment to start.
- `trellis-server import --check` lists a disabled deployment's data as
  pending, and its database copy fails only when it stops making progress, not
  after a fixed time. Sign-ins and role mappings move through disabled
  providers as they were on the source.
- Installation export and import refuse a broker that isn't the installation's,
  keep each run's working files apart, preview without touching the target's
  database, split large record kinds so the importer accepts them, fail on
  missing State instead of exporting it empty, and list deployment data that
  still needs another run. Disabled deployments stay disabled, and only
  current grants, active sign-in providers and consent whose wording matches
  carry over.
- A Rust client no longer refuses its own request when a session renewal lands
  mid-check, and a rate-limited renewal leaves a native session running.
- A settings status reads pending as soon as a different build is installed,
  and TypeScript `stop()` waits for derived-value disposals already running.
- Rollback advice names the layer each refused value came from, and advises
  restoring an accepted instance override when its removal exposed a value the
  instance refuses.
- Lease diagnostics judge expiry only by the broker's own clock and report
  recovery only after seeing the lease records expire again.

## [0.100.0-rc.55] - 2026-11-24

### Added

- Live settings: `config.check` and `config.derive` in the TypeScript and Rust
  SDKs. Checks run before a revision takes effect; a rejection keeps the
  current values, names the fields and reason, and waits at startup with the
  Console link instead of exiting. Derived clients rebuild only when their own
  fields change.
- Each instance reports whether it applied, rejected or hasn't read the latest
  settings revision. `Config.Get`, `config show`, `instances` and the Console
  show it, and a rejected revision makes the instance's health degraded.
- `config set` mixes plain and secret fields (`--secret F=@file`,
  `--values-file`, `--env-file`, `--secret-keys`), and `set-secret` takes
  several fields, each as one revision.

### Changed

- `trellis svc import` no longer takes `--digest`, and export no longer prints
  one: the passphrase-sealed bundle is the proof of integrity.
- A starting settings revision reads pending until the service serves, so a
  startup check's rejection never shows as applied first.

### Fixed

- When NATS stops expiring the runtime lease records, as it does after a
  storage write error such as a full disk, Trellis says so in its log, in
  `/readyz`, in its 503 answers and in `trellis doctor`, and tells the operator
  to free disk space and restart NATS. Lease renewals name the error NATS gave
  instead of a bare timeout, and doctor warns when the data disk is nearly full.
- Live settings: status reports are retried until Auth has them, the status
  names pending restart-only fields and the right rollback scope, Rust derived
  values are in place before `changed()` wakes, TypeScript disposes derived
  values when a participant stops, and env and values files keep literal
  backslashes and refuse duplicate keys.
- Service import: a retry replaces any stream it tagged, even one it never
  recorded, so a crash mid-import no longer needs a manual cleanup.
- Service import: a retry after provisioning an instance finishes it, every
  restored resource must belong to the imported deployment, export streams
  unfinished jobs instead of loading job history, and never overwrites a file
  created meanwhile. `--profile` keeps logins to different installations apart,
  and removing or disabling a just-imported deployment names the installation
  and asks first.
- Doctor reports health it couldn't read as a problem, reads every page of
  device health, and the Console keys diagnostics by deployment ID and says
  TLS when the certificate can't be read.
- A refused startup checks every database before migrating any, new Portal or
  Console files trigger the stale-asset check, embedded apps build without
  Git, and the upgrade test reads every page of releases.

## [0.100.0-rc.54] - 2026-11-23

### Added

- Device Code sign-in offers account sign-up when the installation and at
  least one Device Code app allow it; an app that doesn't allow the method
  refuses at the code step and grants nothing.
- Devices can report a name (`trellis_device_name`; Rust
  `NativeOAuthClient::with_device_name`, TypeScript `startDevice(..., {
deviceName })`); `trellis login` sends the hostname, and the confirmation
  step shows it as "Device says it is".
- Writes refused because JetStream is full return a typed resource-exhausted
  error naming the kind and resource, in both SDKs; `State.Put` declares
  `ResourceExhausted`.
- `trellis storage` and the Console Health page show JetStream storage and
  memory used and reserved against their limits, degraded at 85%.

- `trellis roles assign ROLE --user USER --revision N` renews an existing assignment,
  and the Console shows expired roles and permissions with a Renew button.

### Changed

- Device Code sign-in runs as account, then code, then device, then
  permissions: `/device` shows who you're signed in as with "Continue" and
  "Use a different account", you type the device's code, confirm the device
  (app, kind, when and from where it asked) with "Yes, this is my device" or
  "Cancel", then approve its permissions. The server enforces the order.

- Device codes are always typed: Trellis no longer advertises
  `verification_uri_complete`, the Portal never fills a code from the URL, and
  `trellis login` prints the plain `/device` link and the code to enter. The
  SDKs' `verification_uri_complete()` / `verificationUriComplete` are gone. The
  device consent page shows when and from what address the code was requested.
- Portal flows that continue with an existing login show "Signed in as" with
  "Use a different account", which signs in afresh and keeps the original
  request. Operator-registered web apps such as the Console still sign in
  silently; third-party apps show "Continue to {app}" first, and
  `prompt=select_account` asks any app's user to choose.
- Optional administration on the consent page starts checked unless declined
  before, and still asks for its separate "Allow management" confirmation.
- Consent answers are always kept; the "Remember my choices" option is gone. A
  stored decline doesn't bring the consent page back at sign-in; the page asks
  again only when an app asks for that item at the moment it's used
  (`askAgain` on `BrowserOAuthClient.authorize`). Required items have no
  checkbox, and optional items start checked unless declined before.
- A role assigned to a user reaches apps registered with that access allowed
  without asking, like the Console, at the session's next renewal, with no new
  sign-in.
- Password setup and reset links an administrator creates last 24 hours and
  work once, even after the administrator signs out.
- `trellis roles assign|revoke <ROLE> --user <USER>`, `roles show|edit|delete
<ROLE>` and `users show|edit|delete|link|unlink <USER>` take a role by name
  or ID and a user by username, email or ID, and refuse an ambiguous name with
  the candidates.
- Creating a user gives a one-time password setup link (Console "Password
  setup link", CLI "Setup link") instead of a bare token, and says when
  password sign-in is off, with a way to turn it on.
- Async webhook endpoints check HMAC before answering, so a wrong secret gets
  401 and the sender sees the failure; an unset secret gets 503.
- The TypeScript testkit's `runtime.caCertificate` is the CA's PEM text, as
  documented, and `runtime.caCertificatePath` is its file.
- Revocation is eventually consistent. A client whose revocation mirror is
  down or catching up keeps sending and serving on its last known state;
  Auth and the broker still enforce revocation, and a revoked session's
  authority stops verifying within one authority lifetime. The mirror is used
  only to check other parties' requests, messages and replies.
- `Issuers.Rotate` announces the new key at once and Auth starts signing with
  it after `auth.authorization.issuer_activation_delay_seconds` (default 60),
  so every client has the key before it is used. `trellis issuers rotate`
  prints when it activates; another rotation or a revoke of the current or
  announced key is refused until then.

### Fixed

- trellis-server stops within about a second while its database is locked;
  background loops stop mid-pass and a warning names the storage calls still
  waiting. The TypeScript testkit keeps a runtime's ports reserved across
  restarts, so another runtime can't take them.
- A deployment removed while an instance is enrolling no longer leaves its
  Operation storage behind, and a removed deployment's webhook records are
  finished even when its intake stream was already deleted.
- `cookie` 0.18.3 clears RUSTSEC-2026-0594.
- Removing a deployment deletes its webhook intake stream and its Operation
  records and staging buckets, releasing their JetStream reservations; the
  cleanup survives a restart.
- Health reporting: a failed enforcement page marks its own work stuck, a
  removed webhook deployment's storage warning clears, a failed stream listing
  omits `largestStreams` (now optional) instead of looking complete, and in a
  cluster storage and memory each come from the most committed server.
- `trellis svc|dev <name> remove` resolves the deployment before asking, names
  it with its ID in the prompt, and reports the deployment it removed.
- Generated Rust `publish_*` calls published events on the subject template
  (for example `…Changed.{/value}`) instead of the filled-in subject, so
  consumers filtering on a parameter value never received them. They now
  publish on the filled-in subject.
- Stopping Trellis while JetStream is full exits 0; an owner lease that can't
  be released for lack of room is logged and lapses at the end of its term.
- A browser that lost its Portal CSRF cookie can still sign out; the page
  renews the token for the live login and retries.
- A CLI argument shaped like a deployment ID names only that deployment.
- Managed NATS keeps `max_file_store` and `max_memory_store` when it rewrites
  its config.
- The CLI treats a well-formed user or role ID as definitive: an ID nobody has
  is refused, and a lookup error is reported, instead of retrying the input as
  a username, email or role name.
- A Portal sign-out returns to the app only once Trellis confirms it; a live
  login with a mismatched CSRF token gets `invalid_request`, not
  `access_denied`.
- JetStream running out of room is handled: `TRELLIS_HEALTH` has no size bound
  by default (`[health] transport_max_bytes` is optional), webhook intake
  streams default to 64 MiB, a missing intake stream is re-created, refusals
  are logged once with the numbers and shown in health, and startup waits for
  room instead of exiting.
- The upgrade refusal names the running and installed Trellis versions.
- Jobs, Events and Health startup wait out a locked database instead of
  stopping the server. Set-aside Auth effects are removed after 30 days. Stuck
  Auth enforcement work shows as a degraded `enforcement` health check and is
  logged hourly instead of every minute.
- The Console no longer reloads in a loop after the Portal login changes
  underneath it (a sign-out and sign-in as someone else, or a fresh
  installation). A stored session that can no longer renew can be taken over by
  the new sign-in, a failed callback shows "Sign-in could not be completed"
  with the reason, any reference and "Sign in again" instead of authorizing
  again, and each tab allows at most 3 automatic sign-ins in 30 seconds. An old
  callback link resumes the stored session.

- Auth startup waits out a locked database instead of stopping, the
  configured `busy_timeout_ms` applies to every runtime database (5 s when
  unset), and background work sets aside an item that fails permanently, such
  as one breaking a constraint, logging it once, instead of retrying it
  forever.
- Expired, used or unknown Portal links open a real page instead of raw JSON,
  with "Start again" where the sign-in can be restarted. Every invalid device
  code gets the same page.
- A TypeScript client could fail to connect with "Auth failed: Unavailable"
  when its revocation mirror caught up during the connect's authority refresh;
  a superseded refresh now settles with the newer one.
- A database held locked for a few seconds no longer stops trellis-server:
  background work logs the storage failure and retries with backoff, and only
  a corrupt database stops the server. The Jobs and Events stores wait 5 s on a
  busy database.
- Retrying an app sign-out after its session revocation failed revokes the
  sign-in's sessions; the refresh token is kept until that succeeds.
- Portal sign-in, account and OIDC pages answer a storage failure with
  `server_error` and a reference instead of `access_denied`.
- A Portal or app sign-out the server couldn't finish reports the failure
  with a reference and keeps its retry screen, instead of looking signed out.
- `ServiceUpdates.Status` and service identity status answer another
  deployment's records the same way as missing ones.
- An issuer revoke that overlaps the activation retiring that key always gets
  a definitive answer: it commits only when its reply verifies for the caller,
  and is otherwise refused with nothing written. A revoke made under authority
  from the key being revoked is refused until the caller renews.
- The Portal consent page groups choices by API, showing each API's ID beneath
  its title when two APIs share one.
- TypeScript requests and events are never sent once signing runs past the
  caller's deadline; the caller gets `trellis.request.timeout` and nothing is
  published.
- A failing Rust ephemeral event handler is logged and the listener goes on,
  as in TypeScript, instead of ending the service run. A failing Live handler
  ends the session with only a reference in both SDKs, and the text goes to
  the log line under it. A TypeScript Live handler that returns an error
  `Result` now fails the session.
- A panic in a Rust application handler no longer ends the loop running it:
  Operations fail with a reference, jobs fail and the worker goes on, durable
  events are retried, Live sessions end with a reference, and webhook decide
  keeps answering.
- Logging a failure can no longer break the reply or a retry: causes that
  can't be printed (circular, throwing getters, BigInt, Proxy) are written in
  bounded form or as "[unprintable cause]". `@oatscenter/result` exports
  `describeUnknown`, and `UnexpectedError` no longer throws or loops on such a
  cause. A Rust webhook decide error whose `Display` panics no longer ends the
  endpoint's decide loop.
- Webhook health counts only requests that reached a verification verdict, so
  an intake refusal such as an oversized body doesn't mark the endpoint
  degraded.
- The Portal consent page no longer shows optional access the user can't be
  granted, says "Signed in as" with the user's name and username or email
  instead of an ID, and heads choices by API when a request spans several. A
  browser sign-in skips the page when everything requested is allowed without
  asking or was approved before and remembered with unchanged grants text.
- Events are judged at the time they were signed. Each event carries a signed
  `issuedAt` beside its event time, so an outbox backlog dispatched after its
  session renewed, or a publish that waited across a reconnect, is accepted
  instead of being refused for good as forged. Events signed after a session's
  revocation are still refused.
- Saving an app in the Console shows "App saved." beside Save and reloads the
  form from what was saved.
- Server failures on the OAuth, Portal, sign-in and enrollment HTTP endpoints
  are logged once under a reference the caller sees: OAuth `server_error`
  descriptions, the Portal's sign-in, sign-up and device approval pages, the
  enrollment error bodies and a `Trellis-Reference` header. A device enrollment
  storage failure answers `unavailable` (503), not `device_enrollment_denied`.
  Event failure lines carry the event ID, and Operation failure lines the
  caller, in both SDKs.
- A failed request is logged once, under the same reference the caller is
  shown, with `error_id`, `request_id`, `trace_id`, `route`, the caller and the
  cause, in Rust, TypeScript and trellis-server alike. The Console and CLI
  show "Reference: <id>", and the upkeep guide explains how to find the log
  line from it. Jobs and event handlers log their failures too.
- Console forms keep what you typed when the saved record changes underneath
  them: a "Changed while you were editing" panel shows yours next to the saved
  value, and Save waits until each conflict is settled. A refused deletion keeps
  unsaved edits, and a late reply for one service never lands on another.
- "Delete account" on the user page can be confirmed again.
- The `url` and `time` crates are updated past RUSTSEC-2026-0592 and
  RUSTSEC-2026-0009.
- Debug builds of the server start with half the thread stack they needed.
- The Console no longer loses what you are typing every few minutes. Each
  renewal of its session's authority, an issuer rotation or a reconnect made it
  briefly treat the user as having no permissions, which unmounted forms and
  emptied the navigation. The last verified authority now stays while it is
  checked again.
- Debug builds of Rust services and tests could overflow a 2 MiB thread stack:
  connecting, testkit startup and every generated RPC call held very large
  futures. They are boxed where they are created, so callers hold small ones.
- An expired role or grant is reported as expired, with the revision to renew,
  instead of "already has".
- After the server refuses a change because the state moved on, the Console
  rereads the list and keeps the error visible, instead of leaving stale rows
  and actions in place.

## [0.100.0-rc.53] - 2026-11-22

### Added

- Workspaces. A package's identity is its workspace plus its name: the registry
  location it is published from (such as `ghcr.io/acme/orders`), or
  `localhost/<name>` for a package with no `[package] workspace`. The built-in
  `trellis` package keeps its plain IDs. Publishing and pulling always use the
  workspace's own registry, `--registry` is gone, and `trellis.lock` is
  format 3. RPC and Operation subjects carry the full API identity. Generated
  names stay short and get a hash suffix only when they collide. The CLI and
  Console show short IDs while they are unique. `trellis add --alias` keeps two
  same-named dependencies from different workspaces, and `trellis rm` refuses an
  ambiguous name.
- Receiving webhooks. Services declare webhook endpoints in IDL, and Trellis
  serves them at `/webhooks/<service>/<random id>` on its own origin. Checks
  cover tokens, Basic, address ranges and HMAC, with a rotation overlap that
  accepts only the secret each change replaced. Deliveries are ordinary
  `Received` events, deduplicated by the sender's delivery ID, and sync
  endpoints can answer through a decide handler. `trellis svc <name> webhooks`
  and the Console's Webhooks section manage endpoints and inspect, reverify,
  enable, disable and rotate them. Unauthenticated endpoints need an explicit
  acknowledgement at install. See the receiving-webhooks guide.
- Instance enrollment. A deployment's enrollment secret lets a service process
  register its own instance key at startup, with an instance cap, rate limits,
  expiry and revocation, and a key file so a restarted process keeps its
  identity. Managed from `trellis svc <name> enrollment` and the Console.
- Settings: holders of `config.manageSecrets` can reveal a secret's value on
  request in the Console or with `trellis svc <id> config reveal FIELD`. Every
  reveal is audited, and reveals are rate-limited. The settings form uses inputs
  that fit each type (list editors, switches, selects, nested models, number
  bounds, date pickers) with inline errors, and fields the running build doesn't
  use have their own section with Remove.
- Health checks can report degraded. Any failed check makes a participant
  unhealthy; otherwise any degraded check makes it degraded.
  `trellis svc <ID> instances` shows each instance's health and names its
  failing checks.
- Each OIDC provider can carry custom authorization parameters added to every
  sign-in and linking request (such as Auth0's `organization=<id>`), and sets
  which prompt follows an app sign-out.
- A Live provider at its session bound refuses the next opening with
  `resource_exhausted`, so callers can retry another replica.
- `trellis issuers rotate <current-key-id>` rotates Auth's signing key.

### Changed

- Generated Rust SDKs depend only on `trellis-rs`. They name shared models
  through `trellis_rs::models` and wire types through `trellis_rs::protocol`, so
  they always use the exact crates `trellis-rs` links. Generation reads the
  models from the exact source `Cargo.lock` names (path, Git commit or registry
  checksum), never downloads, and emits the models inline when that source can't
  be verified. An SDK is regenerated when `trellis-rs` moves to models with a
  different digest. `trellis_protocol::CRATE_VERSION` is gone.
- `config.manageSecrets` is titled "Manage secrets" and says it can read
  secrets, so apps holding it ask for consent again.

### Fixed

- After an issuer rotation, Auth could sign replies and cutoffs with the new
  key before clients could trust it, so admin requests stalled for their
  timeout and clients reported "revocation mirror is not current". Nothing the
  new key signs leaves Auth before its chain link is published.
- The platform no longer opens a second platform session at startup that
  nothing used and that the next issuer revoke ended.
- An issuer revoke that overlapped a rotation could revoke the key Auth was
  still signing its replies with, so the operator got a timeout though the
  revoke took effect. Auth now decides and commits a revoke in one
  transaction, refuses the current key at once, and commits only after its
  own authority has moved off the key.
- Every refused Auth change says why: an unknown target names what is
  missing, a target in the wrong state says which state, and a real conflict
  says what changed, instead of a bare "Revision conflict" or "Not found".
- `trellis issuers revoke` says what's wrong: an unknown key is "no issuer
  key <id>", the current signing key is refused at once with a pointer to
  `trellis issuers rotate` (it used to time out), and an already revoked key
  says so.
- The Console shows a webhook endpoint whose checks read the same secret more
  than once; endpoint details list each secret once.
- A Rust service could stay unable to publish, pull or report health after a
  broker restart, because a delayed authority check undid the reconnected
  transport.
- Enrollment and device enrollment requests don't follow redirects.
- A lowered enrollment cap refuses enrollment until the instance count is back
  under it, editing an enrollment secret keeps its exact expiry, and the Console
  lists every page of enrollment secrets.
- `TERM=dumb` turns color off even when `CI` is set.
- Docker Hub workspaces (`docker.io/<org>`) can use registered credentials.
- CLI arguments that take a generated ID, digest, seed or OIDC subject accept a
  value starting with `-`, such as `trellis issuers revoke -q9Tk...`.

## [0.100.0-rc.52] - 2026-11-20

### Fixed

- After a Portal sign-out, the browser's next OIDC sign-in sends the provider
  `prompt=login`, so it asks for the account again instead of silently
  reusing the provider's session.

## [0.100.0-rc.51] - 2026-11-20

### Added

- Services report readiness and stop gracefully, in TypeScript and Rust. With
  `NOTIFY_SOCKET` set they send `READY=1` once serving, `STOPPING=1` when they
  begin to stop and `STATUS=` lines, so systemd `Type=notify` and Quadlet
  `Notify=true` work with no health check (TypeScript needs Node 26 for this).
  An optional readiness file or HTTP `/ready` and `/live` serve orchestrators.
  `service.ready`/`service.phase` (TS) and `lifecycle()` (Rust) expose the same.
  A service serves only once connected, its build installed, its settings
  present and every handler, job worker and durable consumer attached; it
  takes no job or delivery before then.
- On SIGTERM, Ctrl-C or `stop()` a service leaves its queue groups at once,
  ends Live streams with `local_shutdown`, finishes requests, deliveries and
  jobs within the stop timeout (25 s by default) and hands the rest back
  immediately. A TypeScript process exits at most 5 s after that.
- `trellis svc <ID> instances` and the Console's service page show each
  instance's build (current or older), state (starting, waiting for approval
  with its link, waiting for settings naming them, serving, stopping, offline),
  when it connected and its last heartbeat. The `cli` agent now selects
  `health.inspect`, so administrators approve it again.
- Install a service from its published package: `trellis svc create
--package NAME@VERSION` (or `@sha256:...`) and `svc <ID> apply --package`,
  the Console's "From a published package" and "Install a build", and
  `trellis registries` plus a Package registries page for the registries Auth
  pulls from. Auth pulls and verifies the frozen release, so the service
  connects with nothing to approve.
- A guide, "Upgrade a service without downtime".

### Changed

- Auth idempotency keys are ULIDs in the contract; a bad key is refused naming
  `idempotencyKey`.
- A request whose connection is closed ends as `trellis.request.closed`.
- A Live session whose data subscription fails or is refused ends at once as
  `disconnected`, in both SDKs, during activation or later.

### Fixed

- A request in flight when its connection closes no longer leaves a timer that
  rejects unhandled after the connection is gone.
- A stopping TypeScript service ends Live sessions a still-installing
  connection accepted, and takes no intake once it starts stopping.
- The Console keeps unsaved settings edits, a refused save's error and an
  update decision's outcome while the service page refreshes.
- A managed NATS that fails to start includes the end of its own log in the
  error.
- The docs site builds again.

## [0.100.0-rc.50] - 2026-11-19

### Added

- Administrators can link an existing OIDC provider's identity to a user:
  `Auth.Users.Identities.Link` and `Unlink` (needs `accounts.manage`), an
  atomic `identities` list on `Auth.Users.Create`, `trellis users link`,
  `users unlink` and `users create --provider --subject`, and an "OIDC
  sign-ins" panel on the Console's user page. The first sign-in with a linked
  identity lands on that user even when self sign-up and local users are off;
  claims and mapped roles refresh then. An identity owned by another user is
  refused with `identity_linked_to_another_user`, and an identical repeat
  changes nothing.
- `trellis clients enable` and `OAuthClients.Enable` turn a disabled app back
  on; saving or editing a disabled app keeps it disabled.
- `trellis clients add --source --app` takes the app's kind from its IDL, so a
  native app (`agent`) registers without `--kind` or redirect URIs.
- A "Settings and secrets" guide.

### Changed

- `set-secret` asks for the value twice without echo on a terminal.
- Deleting a settings revision that holds a secret needs
  `config.manageSecrets`, and deleting one that still gives a build in use its
  value is refused, naming the field and build.
- A plain value stored under a name the build declares secret is never shown or
  delivered; it is reported as stored as plain text, to be set as a secret.
- Releases promote their image channels one at a time, and move them only when
  no newer release has pushed its versioned images; a failed registry lookup
  stops promotion.
- `accounts.manage` can list the providers to link (`Users.IdentityLink.Providers`),
  so the CLI's provider picker works with it alone.

### Fixed

- The Console's OIDC sign-ins panel picks up the account's current revision on
  Reload, keeping unsaved edits, so link and unlink work after another
  administrator's change.
- Retrying a `Users.Create` recorded before linked sign-ins existed, with the
  same idempotency key, returns its original result.
- A browser request passed to the native entry points, or Device Code against
  a browser client, names both app kinds (`AppKindMismatch`,
  `unauthorized_client`) instead of a bare credential error, and a malformed
  native scope reports `InvalidScope` with the field instead of
  `StorageUnavailable`.
- Attaching an app's settings to a client of the other kind is refused.
- An interrupted restore restaging keeps its list of streams to clean up.

## [0.100.0-rc.49] - 2026-11-18

### Added

- Settings can be set at any time: before a service's IDL exists, on a service
  waiting for approval (claims), and for fields only the next build declares,
  so an upgrade starts with its values in place while the current build keeps
  running. Each build reads only the fields it declares; others show as "not
  used by this build", and a value that doesn't fit a build's type is reported
  while that build keeps its last fitting value. A required setting that is
  missing or doesn't fit holds the service, which prints why with the settings
  link. Approving a claim carries its settings to the new deployment. The
  Console's Add service form takes settings (typed from the IDL, or free-form),
  and the CLI's `config` commands work on claims.
- The CLI asks for missing input on a terminal: `trellis clients add` and
  `clients edit` walk through a registration, `apis force-replace --source`
  reviews and asks for acknowledgements, and `sign-in providers add`,
  `roles create`, `users create` and `users find` prompt for what they need.
  Every answer is also a flag; with `--no-input` or without a terminal, missing
  input fails at once naming the flags. `clients put FILE` is unchanged and
  also reads standard input (`-`).
- `Events.Consumers.Query` and `Inspect` report each service's failed
  deliveries (`deadLetters`), shown in the Console's Events sidebar and as a
  Failed column in the CLI.

### Changed

- An interrupted restore is finished by running `trellis-server restore`
  again, then starting; no `--force` is needed for the installation's own
  backup.
- A job no worker claims within the job history retention becomes Expired
  instead of staying Pending after its work ages out; the Jobs streams keep one
  day beyond the retention.
- Hovering a generated TypeScript client or handler method (`client.get`,
  `service.handleGet`, `publishX`, `onX`) shows its IDL docs, errors and
  allowing capabilities, the same text as its action descriptor. Signatures
  are unchanged.
- A service's heartbeats, and any wait without a deadline, keep the idle
  reconnect backoff (1, 2, 4, then 8 s). Only work with a deadline (requests,
  operations, Live openings, publishes) still retries within a second, so a
  running service no longer retries once a second for a whole outage.
- Retrying an older release never moves the `rc` or `latest` image tags back:
  they move only when no newer release is published.

### Fixed

- `backup` refuses a broker that belongs to another installation, and
  `restore` without `--force` checks the target's installation ID the way
  startup does, including an ID set in `config.toml`.
- The testkit's restore checks its backup before stopping or deleting
  anything.
- A dead-letter replay accepted while retention removes its original settles
  as unreplayable with that reason, and the projection rebuilds after such a
  purge.
- TypeScript flushes no longer accumulate close handlers on long-lived
  connections.
- The Console's Events sidebar no longer says "Nothing waiting" for a service
  whose failed deliveries weren't loaded.
- A request whose connection is lost while it signs waits for the next
  connection instead of failing, and a native trust check whose issuer
  rotation the connected session installed first no longer reports trust
  unavailable.
- The administering-jobs guide's examples use the real generated methods and
  shapes.

## [0.100.0-rc.48] - 2026-11-18

### Added

- `trellis-server backup <dir>` captures a consistent recovery point of a
  running installation (config, secrets and keys, an online copy of each
  database, a snapshot of every stream, and a checksummed manifest), and
  `trellis-server restore <dir>` puts it back; the streams load on the next
  platform start. The upkeep guide says what each failure costs and how to back
  up and restore.
- Retention for every data class: recorded events are kept 90 days
  (`[events] history_retention_days`), settled failed deliveries 90 days
  (`dead_letter_retention_days`), finished jobs 30 days
  (`[jobs] history_retention_days`); failed, dead and open records stay. A
  changed stream limit applies at the next start. The Console's Health page has
  a Storage panel (size, records, oldest, kept), also exported as
  `trellis.storage.*` metrics.
- Split deployments become ready: a separate jobs, health or events server asks
  the platform's Auth, with a request signed by its role's provider seed, to
  prepare its built-in service.
- Generated TypeScript SDKs export subpaths (`<pkg>/apis/<Api>`,
  `/participants/<Name>`, `/apps/<Name>`, `/types`), and package evidence is
  emitted once, only for participants and settings apps; an API-only import
  carries no contract source (one API: about 221 KB to 3 KB minified).
- Authored IDL docs, input limits, errors and capabilities appear in generated
  Rustdoc and TypeScript JSDoc.
- `trellis generate -v` explains which model crate each package reuses.

### Changed

- A runtime confirms the broker belongs to its installation before it creates
  or changes any stream, bucket or lease; split roles compare the broker's
  installation ID with their own and write nothing.
- Rust codegen reuses the `trellis-models` version the project itself resolves
  when its digest matches, so a project on an older release shares types with
  its own runtime; the generated check compares name and digest, not version.
- Releases stay an untagged draft until crates, images and npm packages are
  published from their verified bytes; a rerun skips identical components and
  fails on different ones. Main CI skips verification only after the same
  commit's release run passed, and docs site code gets a full build.
- The Console's Events list shows as soon as its query returns; its failed
  delivery and delivery panels load one page at a time (server-ordered by
  attention), and partial counts say so.
- TypeScript clients match Rust on reconnects and clock skew: a lost
  connection opens a fresh admitted generation instead of reconnecting in place,
  and providers accept proofs up to 30 s old. While a request waits, a lost
  broker is retried within a second (at most once per second).
- Faster shared TypeScript codecs (wide models about 2.7x, bounded strings about
  2.2x) and no deep JSON copy per Rust request.
- async-nats 0.53, with its TLS and cluster discovery security fixes. Trellis
  keeps choosing TLS per server: a CA file is a trust anchor, not a demand for
  TLS, so a plaintext loopback broker still works. A broker certificate that
  doesn't verify (wrong name or CA) fails at once instead of being retried, and
  a role's built-in provider with one stops the process rather than standing
  by. Rust clients ignore servers the broker discovers, since a transport
  generation never reconnects. `TrellisClientError::NatsConnectConfig` is new.
- Signing in to the Console takes one page load behind one loading screen: the
  sign-in callback hands its connected client to the app instead of reloading,
  the browser client uses the DPoP nonce Auth already sent (no rejected first
  `/token`), discovery is read once, and the shell appears with its navigation,
  version and page together. The Portal's sign-in and consent pages carry their
  data with the page, so the provider button no longer pops in.
- The Console's page draws its loading screen itself, in the device's theme,
  so there is no blank frame before the app starts. The header's version loads
  on its own and fades in when it arrives, instead of holding back the shell.
- nats.js 3.5.0, with its TLS upgrade and cluster discovery security fixes: a
  crafted INFO can't steer a client to plaintext, data sent before the TLS
  upgrade is discarded, and discovered servers are adopted only under TLS and
  verified against their reporter's TLS name. The TypeScript packages need
  Node 22 or newer (they already declare 24). The managed and container NATS
  server is 2.15.3. Trellis moves to ed25519-dalek 3 and jsonschema 0.61, and
  takes the compatible Rust and npm updates (svelte 5.57, typebox 1.4, zod
  4.6).

### Fixed

- The Events page no longer reports history missing while an event awaits
  redelivery; only events the broker discarded count as missing.
- A finite RPC or Live opening is never sent after its deadline, in either
  client.
- A TypeScript service retries a renewal Auth didn't answer instead of closing;
  providers wait for authorization data that is catching up instead of
  dropping requests; a repeated Live challenge gets the same answer, so a
  stalled consumer's flow control keeps going.
- `--public-key` accepts keys that start with "-".
- A runtime whose jobs, health or events work fails while its built-in
  provider waits for Auth stops that work and gives up its lease, instead of
  renewing the lease with nothing running so no other instance could take over.
- In the Console's Add service form, dependency files still being read when the
  IDL changes are dropped instead of reaching the new draft, and a later choice
  of IDL wins over an earlier one still being read.

## [0.100.0-rc.47] - 2026-11-17

### Changed

- The Console's capability request is declared once, as the built-in
  `app console`; the Console's separate `web/contract.trellis` copy, which had
  drifted from it, is gone, and its types come from the built-in package.
- Every active user holds the "Your account" capabilities (see and edit their
  profile, change their password, see and end their sign-ins, linked
  identities, connected apps and devices, and an app's settings) without a role.
  Each acts only on the user's own account. A new self-signed-up user can use
  the Console's Your account page instead of seeing "Not allowed yet".
  `Principals.EffectiveAccess` reports this source as `account`.

### Fixed

- The Console's header menu, with Sign out, shows for anyone signed in, even
  on a page they can't use.
- Signing in through Auth0 works: Auth reads an ID token whose `updated_at` is
  an RFC 3339 date (as Auth0 sends it) or whose `email_verified` is the string
  `"true"`, instead of failing the token exchange.

## [0.100.0-rc.46] - 2026-11-17

### Fixed

- A runtime whose jobs, health or events work can't reach Auth while
  restarting (for example because another server took the platform lease)
  stands by and retries, not ready, instead of exiting. A misconfigured
  built-in authority still fails as before.
- Saving the Console's local-user sign-in settings after a provider change no
  longer undoes another administrator's change; it conflicts and offers to
  reload.
- The minimum password length counts characters everywhere, so a password with
  accented letters or emoji is no longer wrongly refused (or allowed) by the
  Portal or Auth. A too-short password on the Portal's reset page shows an
  error instead of an access-denied page. The first administrator's password
  follows the same minimum (it was fixed at 12).
- An exact retry of a completed `Auth.Users.Create` returns its result even
  after the password minimum was raised.
- The Console's service page names the installed build from the service itself,
  so a build applied directly is not shown as older.
- In the Console's Add service form, a dependency selection missing its
  `trellis.toml` shows the problem on its own row without dropping the other
  selections.
- A secret shown while typing starts hidden again after saving, emptying the
  field, or switching instance.
- A service connect waiting for approval ends when its abort signal fires
  during a status check.
- In the Console's Add service form, dependency changes are made one at a time,
  so a package chosen while another is resolving, or removed meanwhile, is
  never lost. `Auth.Packages.Resolve` names a supplied package that doesn't
  compile in its new `rejected` list, with its position in the request, so the
  error lands on the row that supplied it and the others are kept. Files
  uploaded under another package's row are refused there and not kept.
- A password over Auth's 4096-byte limit is called too long, not too short, on
  the Portal's sign-up and reset forms.

## [0.100.0-rc.45] - 2026-11-16

### Added

- `Auth.OIDCProviders.Enable` and `trellis sign-in providers enable <ID>` turn
  a disabled provider back on.
- The minimum password length is a live sign-in setting
  (`passwordMinLength`, 8 to 128, default 8), set in the Console or with
  `trellis sign-in set --password-min-length N`. It applies to new passwords,
  password changes, resets and sign-up; the Portal's sign-up form shows it.

### Changed

- The Console's service and device settings mark required settings Required
  instead of listing them in a banner, use plain words ("Clear" for no value,
  "Reset" or "Use service-wide" to drop a value set here, "No value" for an
  empty one), and mark secrets with a lock; a secret being typed can be shown
  with an eye button.
- Saving a setting marked "Applies after restart" in the Console asks first and
  says to restart the service's instances yourself; Trellis never restarts
  them.

- OIDC sign-in has no separate switch: it is on exactly while at least one
  provider is on. `AuthSignInSettings.providers` and `sign-in set
--[no-]providers` are gone. Auth still refuses a change that would leave
  neither username and password sign-in nor any provider on.
- `[auth.local_identity]` is no longer configuration; a config that still has
  it fails to start with a pointer to the new setting.
- The Console's Sign-in methods and Sign-in page are one Sign-in page with
  Methods and Appearance tabs. Methods lists local-user settings as plain rows
  and the OIDC providers with an on/off switch each.
- The Console's service page shows each instance by its own name, ID and key
  fingerprint (instances provisioned by the CLI all looked like the service),
  with its state, connection, build and actions (turn on, turn off, settings,
  remove); a status line in the header; Enable and Remove service; and an
  always-visible update history saying what each update changed and who
  decided it. Service updates now report `decidedBy`, and instances report
  `state` and `upToDate`. The Devices list names devices the same way.

### Fixed

- `@oatscenter/trellis` loads with `@nats-io/nkeys` 2.1.0, which no longer
  exposes the internal file the SDK imported to encode a session's NATS seed.

## [0.100.0-rc.44] - 2026-11-16

### Changed

- The Console and the sign-in Portal follow the device's light or dark setting.
  The Console's theme button cycles System, Light and Dark, and the choice
  carries to the Portal when both are on the same origin. A choice saved under
  the old setting is not kept.
- New dark colours: cool ink neutrals with the bronze accent, and an orange
  warning that is distinct from the accent.
- On the Sign-in methods page, a method's On is always green; OIDC sign-in that
  is on with no provider turned on shows a separate warning.
- Console lists put the data first at phone width: the name takes the row with
  details such as username and email under it, ordinary states shrink to a
  coloured dot, and no page scrolls sideways.

### Fixed

- The sign-in Portal's static files no longer count against the per-address
  request limit, so users signing in from one address (an office, or the new
  theme script on every page load) don't get an empty page from a 429.

## [0.100.0-rc.43] - 2026-11-16

### Added

- `trellis svc <ID> provision --public-key <KEY>` and
  `trellis svc <NAME> create --public-key <KEY>` register a key the service's
  owner made with `trellis keys new`, so the administrator never handles the
  seed. Both check the key is a valid Ed25519 public key first. Running
  `provision --public-key` again with the same key selects that instance.
- The Console's Add service form takes the service's own IDL files
  (`trellis.toml` and `.trellis`, by file or folder) in place of the "package"
  toggle; without them the service introduces itself on first connect. Auth
  resolves the dependencies itself (`Auth.Packages.Resolve`) from its built-in
  packages and the packages of services already installed, choosing the highest
  matching version, and the form asks for the files of any package it doesn't
  have. Nothing is fetched from a registry. The form either creates a key in the
  browser and shows the seed once, or takes a public key the owner sends; only
  the public key reaches Trellis.

### Changed

- `trellis svc <ID> provision --instance-seed` is gone; use `--public-key`.
  `trellis keys new` prints "Public key" (JSON `publicKey`, was `sessionKey`).
- "Company sign-in" is called OIDC sign-in, and "people" is "users", everywhere: the Console, the sign-in
  Portal, CLI help, Auth's messages, and the Auth contract's capability
  descriptions, which changes the grants text people consent to.
- The Console's Sign-in methods page has a Local users section and an OIDC
  sign-in section, each with its own Save; the OIDC section holds its
  providers. Each sign-in method shows as a tile with its state in plain words
  and a "Not saved" badge for unsaved changes.
- On the consent screen, Select all also selects Trellis administration, and
  the administration step is a short caution listing what the app will be able
  to do.

### Fixed

- Removing a provider's certificate pin (`certificateFingerprint: null`,
  `edit --no-certificate-fingerprint`, or clearing it in the Console) is saved
  even while the provider still needs that private CA; Auth then reaches it
  through the system trust store alone.
- An exact retry of a completed `Auth.OIDCProviders.Put` returns its recorded
  result before Auth contacts the provider, so it succeeds while the provider
  is offline or has changed certificates.
- A provider whose issuer is not an https URL is refused with a message saying
  so, not "invalid upstream provider".
- Setting one Console setting to null, or clearing it, no longer discards other
  unsaved settings, typed secrets included.
- Rust codegen no longer rejects a service KV named like an events-only API the
  service implements; a name colliding with an API that has RPCs is still
  refused.

## [0.100.0-rc.42] - 2026-11-15

### Added

- A setting whose type allows null, such as `type string | null`, is optional:
  with no default it reads null until an administrator sets it, and the
  instance starts without waiting for it. This is how a service declares an
  optional secret, since a secret cannot carry any other default.
  `trellis svc <ID> config set-secret FIELD --null` stores an explicit null,
  for example for one instance that should go without a secret its deployment
  has, and `config set --null FIELD` does the same for a setting, where
  `FIELD=null` would store the text "null".
- A company sign-in provider on a private CA can be pinned by the SHA-256
  fingerprint of its certificate issuer: the Console's Certificate fingerprint
  field, `trellis sign-in providers add|edit --certificate-fingerprint`, or
  `certificateFingerprint` on `Auth.OIDCProviders.Put`, where `null` (or
  `edit --no-certificate-fingerprint`) removes the pin. Auth checks the
  fingerprint against the chain the provider presents, stores that issuer, and
  trusts it for that provider's discovery, keys, token exchange and UserInfo
  alone. Saving an unpinned provider nothing on the server vouches for is
  refused with the fingerprint it presents. `AuthOIDCProvider` shows the pin.
- The Console's Account page can connect another account through a provider
  that already has one linked.

### Fixed

- The Console's Settings section took a nullable text setting as JSON, so a
  plain value such as a password was refused. It is now taken as text.
- The compiler accepted any scalar default for a setting typed by an enum,
  alias, or constrained type, such as `42` for a string enum, and the service
  then failed to start on it. Defaults are now checked against the same schema
  Auth checks writes against, with named types resolved in their own packages.
- A setting typed through an alias that allows null, such as
  `type OptionalKey = string | null;`, was still required, so a service waited
  for a value that should have defaulted to null. Such a setting, or secret, is
  now optional.
- Rust generation emitted duplicate `config` methods when a service KV or
  device State was named `config`, and duplicate `Config` fields for settings
  such as `apiURL` and `apiUrl`. It now refuses both, naming the declarations.
- The Console's Settings section can store an explicit null. A setting or
  secret whose type allows null has a "Set to null" action beside Clear, so one
  instance can go without a value its deployment has instead of inheriting it.
- The Console's Settings section offers its "For" selector whenever a
  deployment has an instance, so a deployment with a single instance can give
  that instance its own overrides without changing the deployment.
- Switching the Console's Settings section to another instance could save
  unsaved changes, or a restore, to the previously shown target while the new
  one loaded or after it failed to load. Changes now stay with the target they
  were typed for, and editing waits until the selected target's settings have
  loaded.
- The Account page showed only the first identity linked through a company
  sign-in provider. Every linked identity is listed with its own Disconnect, so
  a second account from the same provider can be removed on its own.
- `trellis clients put FILE --source PATH` saved the registration before it
  read the source, so a missing path, a project that would not compile, or an
  app it could not pick failed after the registration had already changed. The
  source is now checked first. If attaching the settings fails after the
  registration is saved, the error says so, and running the same command again
  replays the saved registration and retries the settings.
- Attaching a new app declaration with `Config.Apps.Declare` left connected
  users of the app on the old values when the new build changed a default.
  Auth now sends `Config.Changed` for the client whenever a declaration changes
  what the app reads, so connected apps reread at once. The event's `revision`
  is absent when the client has no stored settings.
- A service, device, or app that follows its settings kept its old transport
  connection open after a new one took over, until that connection was forced
  closed or the participant stopped. The TypeScript and Rust SDKs now move the
  settings subscription to the new connection, read the settings again there,
  and let the old connection close.
- Aborting `TrellisService.connect` while the service was reading its settings
  could be missed, leaving the connect waiting for settings or carrying on
  after the abort. The abort now ends the connect at once.

## [0.100.0-rc.41] - 2026-11-15

### Added

- Services, devices, and apps can take their settings from Trellis instead of
  environment variables. A `config` member in IDL declares each field with a
  type, an optional default, and `secret` or `restart` where they apply. Auth
  keeps the values per deployment with per-instance overrides, as revisions
  that can be rolled back or deleted, and checks every write against the
  installed build's types. Secrets are sealed at rest, and administrators can
  set or replace them but never read them back. At connect the SDKs read the
  values before any handler starts; a participant missing a required value
  prints a Console link and QR code and waits until it is set. TypeScript
  participants get `service.config` / `device.config` with `current` and
  `onChange`, and Rust participants a generated `Config` struct through
  `config()`. Live fields change without a restart, while restart-only fields
  keep their connect-time value until the participant reconnects. App settings
  are public to the app's users, need defaults, and come from the IDL an
  administrator registers with the app's client; TypeScript apps read them as
  `client.config`.
- New Auth RPCs `Config.Get`, `Config.Set`, `Config.Rollback`,
  `Config.Revisions.List`, `Config.Revisions.Delete`, `Config.Own.Get`,
  `Config.Apps.Declare`, and `Config.App.Get`, the
  `Config.Changed` event, and the administrative capabilities `config.read`,
  `config.manage`, and `config.manageSecrets`, included in the administration
  group. Every service and device instance now also holds `config.readOwn`,
  and the `account` group includes `config.readApp`.
- `trellis svc <ID> config`, `trellis dev <ID> config`, and
  `trellis clients config <CLIENT>` show and change settings (`set`,
  `set-secret --from-file`, `unset`, `history`, `rollback`, `delete-revision`,
  `--instance`), and `trellis clients put --source` attaches an app's
  declaration. The Console has a Settings section on each service page, in
  each app's editor, and on a new page per device type.
- The testkits set settings through the same RPCs:
  `services.createInstance({ config })` in TypeScript and
  `TrellisTestRuntime::set_config` in Rust.

### Changed

- Trellis runs on Node 24 and Node 26, and CI and the container images use 26.
  Node 26 rejects `--experimental-transform-types`, so nothing passes it any
  more: the TypeScript packages use only syntax plain Node runs (constructor
  parameter properties became declared fields), and `erasableSyntaxOnly`
  keeps it that way. `engines` now allows `>=24 <27`.

### Fixed

- `Issuers.Revoke` of a key that still signed Auth's own authority, such as
  right after a rotation, revoked the key but could not send its reply, so the
  administrator saw "connection closed". Auth now renews its own authority
  under the current key before revoking, and refuses with "try again in a
  moment" if it cannot within ten seconds.
- A failed step in the service-update browser tests left the connecting service
  retrying after the test server stopped, so the test file never exited and CI
  ran into the job timeout instead of reporting the failure.

- Adding or editing a sign-in provider with an issuer that is not an `https`
  URL, such as a bare `example.us.auth0.com`, failed with "Not authorized". It
  now fails with a validation error that names the issuer, and the other
  provider checks (client ID, name, claim freshness, userinfo, query or
  fragment in the issuer) each say which value is wrong instead of "invalid
  upstream provider". Creating a service claim with a malformed identity public
  key likewise reports the key format instead of "Not authorized".
- A company sign-in that failed after the provider redirected back showed
  `{"error":"access_denied"}`, or "Company sign-in wasn't completed". The
  sign-in page now says why. It shows the provider's own reason, such as Auth0's
  "parameter organization is required for this client" or an `invalid_client`
  from the token exchange, or the step Trellis could not finish, such as no
  Trellis account linked to that provider account. Only the browser that made
  the attempt sees the reason, so a crafted link cannot put text on the page.
- The Console's account page asked for a sign-in provider by its internal ID,
  in a blank text box, so "Connect another login" looked unusable. It now lists
  your password and every company sign-in provider, each with "Connect", or with
  the connected account and "Disconnect". A new
  `Auth.Users.IdentityLink.Providers` RPC, in the `identities.manage`
  capability, returns the providers, so any app allowed to link sign-ins can
  offer the same choice.
- Connected apps listed one row per sign-in, including grants that had already
  expired, so a new installation showed a long column of "Console" rows.
  `Delegations.List` now leaves expired grants out, and the Console shows one
  row per person and app with its number of sign-ins; "Disconnect" there signs
  all of them out after a confirmation.
- Changing `public_origin` or `[console] origin` in `config.toml` broke
  Console sign-in with `invalid_request`, because the Console's callback stayed
  at the address stored when the installation was created. The callback now
  follows the configured origin.
- Profile pictures come from one place. A password account shows the Gravatar
  for its email, now whether or not the email is verified, since Trellis cannot
  verify a typed email and a verified one would not prove whose photo it is. An
  account created by a company sign-in shows that provider's picture and falls
  back to Gravatar. Each linked provider on the account page has "Use profile
  image". `Users.Profile.Update` takes `pictureProviderId` or `useGravatar`,
  replacing the picture URL override and the Gravatar switch, which are gone
  along with `account.gravatarEnabled`; the account now reports
  `pictureProviderId`.
- A profile picture URL for someone with no picture, such as an email with no
  Gravatar, now answers `204 No Content` instead of 404, so browsers log no
  error, and once Trellis knows no source has an image the profile stops
  carrying a URL until it changes.
- Disconnecting a company sign-in that is the account's last way to sign in,
  or that belongs to the default administrator, said "Not authorized". It now
  says which.
- The API view's Input, Output and Errors were plain indented text. Each is now
  a card with the section and type in a header, fields as aligned rows with
  their types in a separate column, and errors that share a details type listed
  together once.

## [0.100.0-rc.40] - 2026-11-14

### Fixed

- Rust SDK: revoking a rotated-out issuer key now ends its overlap even when
  the rotation link reaches the participant after Auth's notice, such as in a
  renewal answer in flight. The participant re-reads the key whenever it
  accepts the link, instead of only when the notice arrives.
- TypeScript SDK: an issuer rotation during a renewal no longer ends the
  connection. The renewal verifies Auth's answer against the key that signed
  it while that key is still in its overlap, then renews again under the new
  key (#47).
- The CLI's next-page hint repeats the command that was run with the new
  cursor, keeping filters such as `--resource-id` that the server binds the
  cursor to (#48).

## [0.100.0-rc.39] - 2026-11-14

### Changed

- The `trellis` CLI's human output has one layout across commands. Lists are
  aligned tables on a terminal and tab-separated rows when piped; records are
  titled, aligned fields with sections; changes report one `✓` line on stderr
  with a `Next:` command where one follows. Commands that printed only JSON
  (`clients`, `apis`, `theme`, `sign-in`, `events`, `resources`) and those that
  printed `key=value` lines or nothing (`generate`) now print the same layout.
  `--format json` output is unchanged, except that `generate` now reports its
  outputs. Generated secrets print once with a warning that Trellis does not
  keep them, and color follows `NO_COLOR` and `CLICOLOR_FORCE`.
- A contract-declared error from a generated Rust client displays its message
  instead of a debug dump, and each generated action error type implements
  `Display`.
- Each `trellis` command reuses the admission the previous one kept while at
  least a minute of it remains, instead of spending the refresh token on every
  run. Scripts no longer hit the sign-in limit of 120 requests a minute per
  address at about 60 commands a minute, and commands skip two HTTPS round trips.
  Rust native custody keeps the latest admission and its runtime key for this;
  `NativeOAuthClient::resume_retained` reuses it, and
  `NativeOAuthSession::is_retained` tells a caller to resume normally when the
  installation refuses it.

- A request, Operation start, or Live opening that finds no provider waits for
  one for up to five seconds within its deadline, resending the same signed
  request, instead of failing at once. A provider that is reconnecting or a
  service restarting during a deploy no longer fails the calls made meanwhile. The
  broker's no-responders reply means no provider received the request, so
  nothing runs twice. A service that stays down is reported after the wait.
  Rust and TypeScript SDKs.
- An issuer key rotation (`Issuers.Rotate`, `trellis issuers rotate`) no longer
  interrupts anyone. The signed rotation link keeps the old key live for one
  authority lifetime (`previousRetiredAt`), and Rust and TypeScript SDKs accept
  it for live use until then. Before, the server signed a deadline of the
  rotation time, so a client or service that learned of the rotation refused
  authority the old key had signed, its own included, until every party had
  renewed. The TypeScript SDK also ignored the deadline. Auth now announces each
  rotation on `trellis.auth.issuers`, and every session renews onto the new key
  at once. A participant that connects during the overlap learns the old key's
  deadline from Auth's signed `issuerKey` answer, now a `HistoricalIssuerKey`
  with `liveUntil`, and honors the same overlap.
- Revoking an issuer key (`Issuers.Revoke`) retires a service or device session
  only when its latest authority came from that key. Such a session signs in
  with its own identity key, which the issuer key cannot forge, so a service
  that renewed after the rotation keeps running. User sessions holding any
  authority from the key are retired as before. The revocation is announced on
  `trellis.auth.issuers` too: SDKs re-read the state of each old key still in
  its overlap, and a revoked one stops authorizing live use at once.

### Fixed

- A provider announced while a TypeScript caller was already renewing was not
  reached until the caller's next scheduled renewal. The notice joined the
  renewal in flight, which could hold Auth's answer from before the provider
  existed. A notice during a renewal now schedules one trailing renewal.
  (#45)
- Approving a device enrollment that used a provisioning secret did not
  announce the APIs the device provides, so callers connected before the
  approval reached that device only at their next scheduled renewal. (#46)
- A TypeScript native OAuth refresh could fail with "OAuthTrustUnavailable"
  after an issuer key rotation. A connected session sharing the credential's
  authority owner could install the rotation first, and the refresh then
  re-applied the same chain link from the credential's older pin and refused
  it. Links the owner already holds are now skipped; the refresh still requires
  the chain to reach the discovered key. The Rust SDK already skipped them.
- A TypeScript service or client whose authority renewal was in flight when
  its connection was closed, as when Auth retires it after a contract change,
  ended with "Authority renewal is unavailable" instead of being readmitted.
  Renewal now leaves a closed attachment to ordinary transport recovery.
- Opening a Live observation (in the Rust SDK, including `operation.wait()` and
  `operation.live()`) straight after dropping another could fail with "live open
  rejected with 'control-ack'". Live openings and Live controls numbered their
  reply inboxes with separate counters under one prefix, so the dropped
  observation's close acknowledgement could arrive as the new opening's reply.
- Revoking a replaced issuer key (`Issuers.Revoke`, `trellis issuers revoke`)
  left every later session unusable: each call failed with "authorization
  evidence unavailable: verification material unavailable". Accepted API
  catalogs were signed once, by the key current when the API was accepted, and
  stayed in use after a rotation, so revoking that key made them unverifiable.
  Rotation now re-signs each current catalog under the successor in the same
  transaction, and sessions admitted afterwards use those copies. The old copies
  stay for verifying retained history. `trellis issuers revoke` now signs in
  afresh, so the revocation cannot end the session it runs on. This edits the
  Auth database's baseline schema, so an existing installation needs a fresh
  database.
- `trellis events inspect --stream-sequence` was refused with "invalid type:
  integer, expected a string".
- `trellis whoami` and other signed-in commands without a login said "No such
  file or directory"; they now say the CLI is not logged in and name `trellis
login`.

## [0.100.0-rc.38] - 2026-11-13

### Changed

- Services can be added in any order. Approving a service, or creating or
  applying its deployment, also accepts each API it uses that no provider has
  brought yet, from the service's own verified IDL. The review lists them under
  `acceptedUsedApis` and the Console shows them, and a service update that
  would add one always waits for an administrator. A consumer never changes an
  API the catalog already holds, and a provider added later is checked against
  the definition its consumer brought.

### Fixed

- A caller that was already connected when a provider of an API it uses was
  added could not follow operations on that provider until its scheduled
  authority renewal, up to about five minutes later. Auth now announces a
  provider when its deployment becomes reachable, and the TypeScript and Rust
  SDKs renew at once. Existing development databases need recreating, since
  the platform schema baseline changed.
- The TypeScript testkit no longer accepts an API definition the catalog
  already holds when it registers a participant from another package. Doing so
  advanced the API's revision and retired every live session that used it.

## [0.100.0-rc.37] - 2026-11-13

### Fixed

- The server no longer exits over a runtime owner lease. A renewal that fails
  without losing the lease, such as one that times out on a heavily loaded
  host, is tried again until one renewal interval before the lease the broker
  last confirmed would expire. That lease is dated from when its renewal was
  sent, however late it ran, and a renewal whose answer was lost from the
  first attempt that could have written it. Auth, Jobs, Health and Events each
  run on their own lease: one that is lost, or held by another server at
  startup, stops only that part, which starts again once the lease is free,
  while the rest of the server keeps running. `/readyz` reports a server
  unready only while its Auth stands by. Before, the first timed-out
  renewal stopped the whole server even with most of the lease's 30 seconds
  left, and a server that found a lease held refused to start.
- A NATS connection that fails in transit at startup, such as a TLS handshake
  cut short on a loaded host, is tried again for up to 30 seconds instead of
  stopping the server. This covers the server's own connection and Auth's two
  connections. Refused credentials and TLS setup errors still fail at once.
- A stop requested while the runtime is still starting, before or during its
  NATS connection, now ends it. Before, the stop was lost and the runtime kept
  running.

## [0.100.0-rc.36] - 2026-11-11

### Added

- The Console header shows the version of the Trellis server it is connected
  to. Administrators also see when a newer release is out, linked to its
  release notes. The version comes from the new `Runtime.Version` auth RPC,
  which `account.read` allows. The server asks GitHub only when an
  administrator asks, at most once an hour.

### Fixed

- A deleted OIDC sign-in provider frees its issuer, so a new provider can use
  it. Before, saving one failed with a storage error naming the unique issuer.
  A second live provider with the same issuer is now refused with a message
  saying so. This edits the Auth database's baseline schema, so an existing
  installation needs a fresh database.
- A failed company (OIDC) sign-in now logs why on the server, with the
  provider's ID: a discovery failure such as an issuer that differs from the
  discovery document by a trailing slash, an unreadable client secret, a token
  endpoint refusal such as `invalid_client`, the provider's own error reply, or
  a returned issuer that doesn't match. Before, most of these showed only
  `{"error":"server_error"}` and logged nothing. Nothing the person types is
  logged.
- A CLI sign-in that wasn't allowed an optional permission refuses a command
  that needs it at once, naming the action and saying to run `trellis login`
  again and allow it. Before, `whoami`, `svc`, `events` and `resources`
  commands sent nothing and failed with `request timeout` after ten seconds.
- `trellis events inspect` works: the CLI now asks for `events.inspect`, the
  permission its request needs, as an optional permission.
- A Rust server or service exporting metrics over OTLP no longer hangs during
  startup. A metrics collection running while a gauge family first registered
  could deadlock the two, leaving the server never ready.
- A TypeScript ephemeral event subscription is live on the broker when its
  `on<Event>(…, { mode: "ephemeral" })` call resolves. Before, an event
  published right after from another connection could be missed.

## [0.100.0-rc.35] - 2026-11-11

### Fixed

- The TypeScript testkit now stops a Trellis host still running when its process
  exits. Before, a test that timed out left its server and broker behind.
- Stopping a TypeScript testkit host whose broker was orphaned now waits for
  every broker thread to exit before removing the sandbox. Before, removal could
  fail with `ENOTEMPTY` while those threads finished their writes.
- Cancelling a deferred Rust operation now enters its handler again to clean up
  and settles it as cancelled. Before, the operation stayed in `cancelling`.
- Dispatching a keyed Rust outbox job again after it finished no longer leaves
  a reservation behind that refuses later jobs with the same key.
- Rust job submission keeps its transport lease until publishing has finished,
  so a connection replaced mid-submission no longer drains under it.
- A Rust health check that panics before returning its future is reported as
  failed and no longer stops the service's heartbeats.
- Rust peer reconciliation no longer keeps every completed request in memory
  until its connection closes.
- The Dex test download starts a retried transfer over instead of appending to
  the partial response.

## [0.100.0-rc.34] - 2026-11-10

### Added

- The Rust testkit's `restart_with_broker()` restarts NATS as well as the
  server, for testing services left running across a broker outage.

### Fixed

- A Rust service no longer exits when its NATS server restarts, which includes
  every restart of a `trellis-server --dev` installation. Job workers retry a
  failed receive or settlement, waiting up to five seconds between tries, and
  continue on the new connection.

## [0.100.0-rc.33] - 2026-11-10

### Added

- Rust KV handles list live keys with `keys(filter)`, as TypeScript's do.

### Fixed

- A job out of attempts no longer retries forever when its cleanup returns an
  error. A `failed` cleanup error now ends the job and records why, and a
  `retryable` one waits longer each time, up to five minutes, instead of
  repeating every five seconds.
- A connection kick no longer stays pending forever once its NATS server has
  restarted. When a running server answers and none has the old server's ID,
  Auth treats the connection as closed and completes the kick.

## [0.100.0-rc.32] - 2026-11-10

### Fixed

- A Rust service waiting for its update no longer exits if approval closes its
  connection during a status check. It reconnects and finds the update.

### Changed

- The Console shows a service's unexpected failure with its error ID, to look
  up in that service's log.

## [0.100.0-rc.31] - 2026-11-10

### Added

- Rust job handlers publish live-only typed updates with
  `job.emit_update(update)` on queues that declare `update`, and service code
  subscribes with `job_ref.updates()` or `provider.<job>_updates(&id)`. The
  stream validates each update, keeps attempt and sequence order, and ends at
  the job's terminal state. Handlers also gain `job.wait_for(edge, future)`.
- `provider.jobs_client()` returns a cloneable `Jobs` handle, so RPC and
  operation handlers and spawned tasks can create and observe the service's
  jobs.
- `submit_<job>` returns the key policy's `JobSubmitOutcome` (accepted,
  rejected, coalesced or replaced), like TypeScript's `submit`.
- Rust services and devices add their own version, details and named checks to
  their heartbeats through `health()`: `set_info`, `set_info_with` and `add`.
  A failing check shows the instance as degraded or unhealthy in the Console.
- Rust services submit jobs through the SQL outbox, as TypeScript services do.
  `jobs.prepare_<job>(payload)` fixes a job inside the application's
  transaction, `store.enqueue(id, &job)` stores it beside prepared events, and
  `dispatch_outbox_once(&mut store, &jobs.outbox_dispatcher())` submits it and
  returns the queue's `OutboxJobOutcome`. A repeated dispatch after a crash
  does not create a second job.
- `ActiveJob::id()` returns the running job's ID.
- Rust operation handlers defer with `control.defer()`, keeping the
  operation's lease after returning, and `register_<op>` returns an
  `OperationRegistration`. Its `control(id)` reaches an execution this instance
  owns from outside the handler, and `reconcile(id)` asks the owner on any
  replica to enter the handler again, as TypeScript's `control` and
  `reconcile` do.
- The Rust testkit's `add_service_instance(&identity)` provisions a replica of
  a registered service.

### Fixed

- A keyed job could run twice when the broker redelivered it while its first
  delivery was finishing: the copy took the slot the first had just freed.
  TypeScript now publishes a finished job's event before freeing its slot, and
  Rust and TypeScript re-read the job's state after taking a slot.
- A service connects again after an administrator applies its next build
  when that build provides a new major of an API, such as v1 to v2. Its
  instance stayed pinned to the previous build, which the deployment no longer
  accepted, so admission refused it with `Authorization Violation` and the new
  build could never present itself. It now connects with only the right to
  submit its build, which installs at once and moves the instance onto it.
- A running service whose build an administrator replaced with one it no
  longer fits stops instead of staying connected with no authority. Rust's
  `runtime.run()` returns `ServiceRuntimeError::BuildRetired` and a
  TypeScript service ends with the same message; restart it with the
  deployment's current build.
- The testkit's `contracts.apply` failed with `Revision conflict` after an
  approved service update had moved the deployment. It now applies against the
  deployment's current revision.

### Changed

- `ServerError::Nats` is now `ServerError::Internal`, the supported error for
  an unexpected service failure, and it no longer adds `nats error: ` to its
  text.
- An unexpected failure no longer sends its cause to the caller. Rust and
  TypeScript services drop `context.causeMessage` and `context.causeStack` from
  RPC, control and Operation failures. Callers get the error's `id` and, when
  known, `traceId` and `context.requestId`, and the service logs the failure
  under those IDs. Job records keep their detail for administrators.
- The Rust outbox stores intents rather than only events: `OutboxStore::enqueue`
  takes anything convertible to `OutboxIntent`, `OutboxEventRecord` is
  `OutboxRecord` with an `intent` field, and `dispatch_outbox_once` takes an
  `OutboxDispatcher` instead of a publish closure. The SQL tables gain
  `kind TEXT NOT NULL DEFAULT 'event'`; add it to existing
  `trellis_outbox_events` tables.
- `JobEventHeaders` has a `message_id` field.
- The generated Rust `submit_<job>`, which returned the `JobRef`, is now
  `create_<job>`, matching TypeScript's `create`. A key policy's refusal is
  `JobsError::NotEnqueued` instead of a message.
- `JobDescriptor` carries the queue's `Update` type and `UPDATE_SCHEMA`, and
  `JobUpdateDescriptor` is gone. `ActiveJob`, `JobRef` and `JobSubmitOutcome`
  take the update type as a third parameter, `NoJobUpdates` by default.

## [0.100.0-rc.30] - 2026-11-09

### Fixed

- A service whose API an administrator force-replaced can connect again and
  install the build that implements the replacement. Admission refused every
  instance of its deployment with `Authorization Violation`, since the
  installed build no longer matched the accepted API, so the new build could
  never present itself and only `trellis svc apply` recovered it. Its
  instances now connect with only the right to submit their build, which
  installs without approval when it asks for nothing new.

### Security

- Trellis builds with SQLite 3.54.1 (`rusqlite` 0.41.1), which fixes
  CVE-2026-119375 (RUSTSEC-2026-0459): before 3.54.0, opening a database with
  a `-wal` file of a different page size could return uninitialized memory.

## [0.100.0-rc.29] - 2026-11-09

### Fixed

- `trellis login` and other native clients no longer refuse to sign in
  because a folder above their token folder, such as the home folder or
  `~/.config`, is writable by its group or owned by another user. They failed
  with `unsafe OAuth custody ancestor`. The token folder itself must still be
  private to its owner, and the token files owner-only and never opened
  through a symlink.

## [0.100.0-rc.28] - 2026-11-09

### Fixed

- An approval popup recognizes itself by asking the window that opened it,
  not through a `localStorage` marker. With `localStorage` full or blocked,
  the popup's callback page started a new sign-in instead, and an opener
  that missed the callback, such as a throttled background tab, left the
  action that asked for approval waiting (#33).
- The Podman guide's proxy section covered only a proxy on the same machine,
  which publishes Trellis on loopback, so a proxy or load balancer elsewhere
  couldn't reach it. It now has separate cases for a proxy on the same
  machine, a proxy on another machine, and a load balancer that sends
  WebSockets to NATS, the last with complete units publishing ports 3000 and 8080. The binaries guide covers a proxy on another machine too, and both
  show how to check the NATS addresses clients are told.

## [0.100.0-rc.27] - 2026-11-07

### Changed

- The guides for running Trellis are three walkthroughs: a development
  Trellis (which now also covers reaching it from other machines), Trellis
  from the binaries as systemd services, and Trellis with rootless Podman
  Quadlet units. The last two each have a section for running behind an HTTPS
  proxy, including a load balancer that routes WebSockets to NATS itself.
  Backups and the `nats` CLI moved to "Keep it running".

### Added

- `TrellisClient.signOut({ trellisUrl, auth, returnTo })` revokes a browser
  app's stored session and ends the Portal login without connecting first,
  for apps whose sign-in failed after OAuth.

### Fixed

- The Console served its protocol wasm as `application/octet-stream`, so
  browsers fell back to slower non-streaming compilation and logged a MIME
  warning. It's now `application/wasm`.
- "Sign in again" after a failed Console sign-in reloaded the same page, which
  signed straight back in with the same session and failed again, so it looked
  like nothing happened. It now ends the Console session and the Portal login
  and asks who is signing in.
- `trellis-server` refuses to start when `[http] nats_websocket_upstream` isn't
  a `host:port` address. A URL there used to be accepted, and every WebSocket
  upgrade relayed through Trellis then failed with a 502.
- A window a browser app opened itself, or any page whose URL had a `state`
  parameter, was taken for the SDK's approval popup when an app window of the
  same origin had opened it, so it never finished its own sign-in. Only a popup
  the SDK sent to approve something takes that path now.
- Right after first sign-in, an optional capability left unchecked on the
  approval screen didn't count as declined until the page reloaded.
- An app whose new version requires a capability the user had approved while it
  was optional lost its grant and went back through approval. The grant already
  holds it, so the app keeps it.
- A release candidate that couldn't install one of Trellis's built-in services
  still upgraded the built-ins started before it, so the server that made the
  installation could no longer start it. Startup now checks every built-in
  before installing any.
- `trellis sign-in providers remove --format json` printed a line of text
  instead of JSON. It now prints `{"removed": true, "providerId": ...}`.
- The Podman example used image tags without the `v` the published tags have
  (`v0.100.0-rc.26`), so its units pointed at images that don't exist. Its two
  containers also both relabeled the NATS folder with a private SELinux label;
  Trellis's NATS files now live in Trellis's own folder instead.

## [0.100.0-rc.26] - 2026-11-06

### Changed

- Release binaries carry no symbol tables and are built with whole-program
  optimization: `trellis-server` is 53 MB instead of 92 MB and `trellis`
  25 MB instead of 47 MB. A panic still reports its file and line, but its
  backtrace no longer names functions.
- `trellis-server` no longer builds the CLI's code generators. Self-update
  lives in its own crate, so the server's dependency graph shrinks from 513
  crates to 440.
- Trellis uses ring as its only TLS crypto provider and one `reqwest`; the
  server's upstream OIDC client runs on the same HTTP stack as everything
  else. `cargo deny check` in Lint keeps it that way and enforces one version
  of each crate (with listed exceptions), permissive licenses, and no open
  advisories.
- Rust dependencies are current, including async-nats 0.52, OpenTelemetry
  0.33, jsonschema 0.60 and oxc 0.157. `trellis-rs` exposes `ulid` 3 (its
  `Ulid::generate()` replaces `Ulid::new()`); crates passing a `Ulid` to it
  need `ulid = "3"`.

### Security

- The P-256 keys Trellis signs with (access tokens and DPoP proofs) move to
  the RustCrypto release that fixes RUSTSEC-2026-0387, timing variability in
  crypto-bigint's constant-time arithmetic.

### Fixed

- Upgrading `trellis-server` over an existing installation no longer stops at
  startup with "revision conflict" when the new version changes one of
  Trellis's own services. Startup installs the new build as that service's
  next revision under the same identity. A release candidate that changed a
  built-in API incompatibly stops startup with an error naming the service
  and leaves the installation unchanged; stable releases never refuse an
  upgrade.
- A TypeScript Live cancelled just as its caller's authority renewed could
  have its close refused for a skipped control sequence, so the provider kept
  the handler running until its 35-second inactivity bound. The credit
  re-sent under the renewed context now takes its sequence only when it is
  sent.

## [0.100.0-rc.25] - 2026-11-06

### Added

- `trellis-server nats new [--servers 3] [--hosts a,b,c] --out <dir>` makes a
  NATS operator and every server's config for a new cluster, plus the system
  user (`system.creds`) and a signing key for Trellis
  (`trellis-operator.nk`), and prints the `[nats]` section for Trellis.
- `[nats] system_credentials` and `[nats] operator_signing_key` hand Trellis
  the NATS operator's system user and a signing key. Trellis creates its
  `AUTH` and `TRELLIS` accounts with them on its first start and sends them to
  the servers on every start, so the servers need a `full` resolver.
- `trellis-server config example` prints a commented `config.toml`.
- `trellis-server --dev [--host <name>]` runs a development installation,
  creating it in `<user data>/trellis/dev` (or `--config <dir>`) the first
  time. It is the only kind where Trellis runs NATS.
- `[http.transport] mode = "proxy"` serves plain HTTP behind an HTTPS proxy.
  `trusted_proxies` is optional: without it every peer is served, for a
  network that already admits only the proxy.
- `[nats] servers` may name `wss://<host>`, so Trellis reaches NATS through a
  proxy's WebSocket, trusting the proxy's certificate as the system does.
- `trellis sign-in providers list|show|add|edit|disable|remove` manages company
  identity providers from the CLI. `list` and `add` print each provider's ID,
  which `trellis users find --provider` takes, and the callback URL to register
  with the provider. The client secret is read from `--client-secret-file`
  (`-` for standard input).
- Browser apps can ask for optional capabilities when the person uses them.
  With `TrellisClient.connect`'s `auth.approval` set to `"redirect"` or
  `"popup"`, a call made from a click or key press asks; calls the app makes
  by itself never do. A popup approval widens the app's current grant, so the
  live connection renews into it and the call goes through without leaving
  the page. `auth.askForNewOptional` also asks on page load, once, about
  optional capabilities the user hasn't been asked about. `/authorize` takes
  `trellis_grant` to widen a grant, and token responses report each grant's
  `requested_optional` capabilities.
- `availability().declined` marks each optional capability the user was asked
  about and didn't approve.

### Changed

- **Breaking:** `trellis-server init`, `init admin`, the first-start
  questions, `--init` and `init --quadlet` are gone. A person writes
  `config.toml`; the first start creates `secrets.toml` beside it.
  `trellis-server admin` replaces `init admin` and runs without NATS. The
  production guide has Podman Quadlet units for three NATS containers and
  Trellis.
- **Breaking:** `[nats] managed = true` only runs with `--dev`.
- **Breaking:** clients present the NATS sentinel user, which the OAuth
  metadata publishes as `trellis.natsSentinel`, and NATS servers carry no
  `default_sentinel`. `TrellisDevice.connect` takes `natsSentinel`, from
  `discoverNativeOAuth`.
- **Breaking:** `mode = "generated"` keeps its CA in the data folder's `tls/`
  and only covers the Trellis listener; NATS TLS is the operator's. The server
  renews the certificate itself within 30 days of expiry, so
  `trellis-server tls renew` is gone.
- Plaintext `nats://` in `[nats] servers` is accepted for loopback addresses
  in every mode, and for any address with `[nats] private_network = true`.
- A capability's action may be dotted: `capability activation.confirmations.read`
  compiles, where the IDL used to require exactly `area.action`. The first part
  is still the area Console groups by, and Console labels the whole action.

### Fixed

- A browser app whose request gained a required capability kept refreshing the
  grant approved for its older request, so every session lacked the new
  capability and signing in again didn't help: the Portal's sign-out leaves app
  grants alone. `TrellisClient.connect` now revokes a stored grant that doesn't
  cover the app's required capabilities and asks the user to approve again.
- `--local-nats-ports` moved the managed NATS server, but Trellis still
  connected to the ports in `[nats] servers` while creating its accounts.
- A development installation relaying NATS WebSockets served them over TLS
  when its `nats.conf` named certificates, which the plaintext relay can't
  reach.

## [0.100.0-rc.24] - 2026-11-05

### Added

- `Auth.Users.Find` looks up one account, enabled or disabled, by its user ID
  or by the exact provider ID and `sub` of a linked company sign-in. It returns
  the user, its lifecycle state and revision, and its linked sign-ins; a miss is
  an empty `found`, not an error. `trellis.auth.v1:accounts.manage` allows it,
  and `trellis users find --provider <id> --subject <sub>` calls it from the
  CLI.

### Changed

- `accounts.manage` now reaches every account except the default
  administrator's. Since rc.18, `Users.Update`, `Users.Delete`,
  `Users.PasswordReset.Create` (and its completion) and ending another user's
  sign-ins refused any account holding a capability the caller lacked. That
  stopped a service holding `accounts.manage` from deleting an ordinary app
  user, and protected nothing, since account administrators are
  administrators. The capability's consent text changed with it, so apps
  holding it ask for consent again.

### Documentation

- How a service selects an administrative capability in its IDL, and how an
  operator approves it with `trellis svc create` or `trellis svc approve`.

## [0.100.0-rc.23] - 2026-11-05

### Fixed

- `trellis-rs` 0.100.0-rc.20 through rc.22 failed to compile from crates.io
  with "generated Trellis model binding mismatch". The built-in contracts had
  changed, but `trellis-models` stayed at 0.100.0-rc.18, so the release skipped
  republishing it and crates.io kept serving models built from the old
  contracts. A component whose contents change now always takes the release's
  version, and a release whose crates differ from a version crates.io already
  has fails before publishing anything.
- The service tutorial declared its caller as a browser `app`, which the
  testkit can't sign in as (it fails with `InvalidCredential`); the caller is
  now an `agent`. The Rust library guide's service, app, device and RPC
  examples now match the code `trellis generate` produces.

## [0.100.0-rc.22] - 2026-11-04

### Fixed

- Security: in a TypeScript program connected to more than one Trellis, one
  installation could name another's address as its own sign-in or NATS server,
  and Trellis's connections to that address then trusted the first
  installation's certificate instead. The first's own connections failed, and
  whoever ran it could answer for the other. A device connecting without
  discovery also trusted every certificate its program had ever accepted.
  Each accepted certificate now applies only to its installation's own
  addresses and the ones it named, an address that another installation
  already trusts differently is refused with `CertificateConflict`, and a
  device remembers what its installation named beside the certificate it
  accepted.
- A device on an installation it accepted by fingerprint never saw its
  approval: waiting for the review checked with the ordinary `fetch`, which
  doesn't trust that certificate, and kept retrying.
- A TypeScript service that stopped while recovering an operation could still
  start that operation's lease renewal and run its handler, keeping the
  process alive until the next renewal.
- `trellis-server init --external-nats` with a broker on another host sent
  browsers to the Trellis host's WebSocket port instead of the broker's, so
  the installation started but browser clients couldn't connect. It now uses
  the broker's host on `--nats-ws-port`, and the setup questions ask for the
  broker's WebSocket address.
- A Rust client could refuse a granted optional call with
  `AuthorizationUnavailable` if it ran while a new connection was taking
  over, for example right after a capability was granted. The call now waits
  for the connection like any other.
- Stopping a TypeScript testkit runtime whose host had hung or crashed could
  fail with `ENOTEMPTY`, because its NATS broker was still writing while the
  sandbox was removed. `stop()` now waits for the host's processes to exit
  first.

## [0.100.0-rc.21] - 2026-11-03

### Added

- The testkit's `callAdminRpc` accepts `authApisList`.
- The testkit's `websocketOnly` runtime option creates an installation that
  offers clients only the NATS WebSocket.

### Changed

- Breaking (Rust): `RuntimeAuthorizationTrust` has a `nats_server_name` field,
  the name the broker's certificate must carry when the configured servers
  reach it by another address. Set it to `None` to check each server's own
  host, as before.

### Fixed

- Security: `trellis-server init --external-nats` with TLS relayed NATS
  WebSockets through the Trellis port by default even when the broker was on
  another host, so the hop from the runtime to the broker, and the broker's
  WebSocket port, carried NATS credentials and traffic unencrypted across the
  network. A broker on another host now serves its own TLS WebSocket by
  default, and asking to relay to one is refused. Initialize an installation
  set up that way again.
- Security: accepting a development installation's certificate in a
  TypeScript program added its issuer to the whole process's trust, so
  another address whose pin named a different issuer could be served by a
  certificate from the first, and an explicitly requested fingerprint was
  skipped when the system already trusted the server. Accepted issuers now
  apply only to Trellis's own connections to that installation, including its
  NATS servers and WebSockets, and an explicit fingerprint is always checked.
  `@oatscenter/trellis` now depends on `undici`.
- Security: anyone who could manage OAuth clients could let a browser app take
  administrative capabilities without asking and point its callback at
  themselves, so an administrator who signed in to it silently handed it their
  administration. Saving a client that allows administration without asking,
  or changing one that does, now requires `trellis.auth.v1:platform.manage`.
  Clients saved before this release ask for their administrative capabilities
  again, the Console included, until someone who manages the platform saves
  them.
- A Rust service stopped for good when it needed a new session while the
  Trellis runtime was restarting or briefly unavailable, because rc.20 treated
  a refused fresh connection as permanent. NATS reports an unavailable Auth the
  same way as a refused credential, so the service now keeps retrying. A
  service whose deployment is disabled waits and resumes once it's enabled
  again.
- A server running its own NATS failed to start with a supplied NATS
  certificate that named only the broker's hostname, because it reached the
  broker at `127.0.0.1` and checked the certificate against that address. It
  now checks the certificate against the host in `--nats-server-url`.
- A runtime given several external NATS servers in `[nats] servers` failed to
  start, because it read the whole list as one URL, and a Rust service gave up
  when the first server it tried was down. Both now try each server in turn,
  and check each one's certificate against that server's own host.
- An installation initialized with `--tls supplied`, including every
  production installation the first-start wizard creates, told browsers to
  open NATS WebSockets at `wss://localhost:8080`, so the Console could sign in
  from another machine but never connect. Supplied certificates now relay the
  WebSocket through the Trellis port by default, as generated ones do, and the
  wizard passes on the hostname it asks for.
- A syntax or type error in `secrets.toml` printed the offending line, and with
  it the key on that line, into the server's error and the journal. The error
  now gives only the line, the column, and whether the file isn't TOML or
  doesn't match the secrets format.
- A program that accepted a server's certificate for two connections at once,
  at its first start, could fail one of them with "No such file or directory",
  because both staged the certificate under the same file name. Each
  acceptance now stages its own, in Rust and TypeScript.
- The Console's Jobs overview kept the job type picked from it after going
  back from the job list. Its status cards and chart then covered only that
  type while the totals beside them covered every type, so a failing type
  could hide behind "All good". The overview now always covers every type.
- The Console's API search looked only at the 50 APIs on the current page, and
  with no match there it also hid the buttons to other pages. Trellis now does
  the search: `Apis.List` matches its `search` against each API's title and
  description as well as its id, across the whole catalog, and the Console
  sends it when you press Enter.
- Giving a user several permissions at once in the Console, when one of them
  failed, kept the ones already given selected, so Refresh and retry gave
  them again and failed on a conflict. Each permission now leaves the
  selection once it's given, and Refresh drops any the user already has.
- A TypeScript service stopped while it owned an operation kept that
  operation's lease-renewal timer running, which held its process open for up
  to ten seconds after `stop()`. Stopping now ends every renewal, and the
  leases expire for another instance to take over.

## [0.100.0-rc.20] - 2026-11-02

### Changed

- Breaking: the Console is part of the Trellis origin again, served at
  `/console` from the Trellis port, so an installation needs one hostname and
  one port. `--console-port` and the Console's own listener are gone, and the
  Console's sign-in callback moved to `/console/login`. `--console-origin` is
  now optional: it gives the Console a hostname of its own, pointed at the
  same port, so its pages run apart from sign-in; Console paths on the Trellis
  hostname then redirect there. Create installations afresh.
- Breaking: an installation is four things: `config.toml`, `secrets.toml`,
  `nats.conf` and `tls/`. `secrets.toml` holds every private key Trellis reads
  (owner-only, refused when anyone else can read it), replacing
  `session.seed`, `live-providers/`, `auth/`, `nats/creds/` and
  `nats/secrets/`; `config.toml` loses the keys that named those files
  (`event_session_seed_file`, `[live_provider_seed_files]`, `[nats.runtime]`,
  `[nats.auth_callout]`, `auth.oauth_storage_key_file` and
  `auth.authorization.issuer_signing_seed_file`). `nats.conf` now ends with the
  NATS accounts that `nats/jwt.conf` held, and the NATS certificate moved to
  `tls/nats.crt`. A role started apart from the platform needs only the
  Trellis NATS user and its own provider seed. Create installations afresh.
- Breaking: every `trellis-server` command takes the installation the same
  way: `--config <folder or config.toml>`, `--user` or `--system`, with
  `--user` the default and `--system` root's on Linux. `init admin`, `tls
renew`, `tls status` and the new `nats` command take it like the server.
  `init` takes `--user`, `--system` or a folder (`init <folder>`), which
  replaces `--out <folder>`. A bundle keeps everything the server writes in its `var/` folder,
  and every installation shares one NATS download in the user or system
  cache. `init --format json` reports how to `start` the installation instead
  of `trellisRuntimeCreds`.
- The `trellis-local-bootstrap` crate is gone; `trellis-bootstrap` generates
  the installation's keys itself.
- Breaking: a service update's `reviewUrl` is optional; it is absent on an
  installation without the Console. Rust's
  `ServiceRuntimeError::UpdateRejected` now carries `review`.

### Added

- `trellis-server init <folder> --quadlet` also writes Podman Quadlet units
  into the installation's `quadlet` folder: NATS and Trellis as two rootless
  containers that use the folder in place, with images pinned to this release.
  They replace the hand-edited units in `deploy/quadlet`, which are gone.
- `trellis-server nats <system|trellis|auth> <args>` runs the `nats` CLI as
  one of the installation's NATS users, with its address and CA set; the
  creds exist on disk only while it runs. `--print` prints the creds instead.
  The testkits get them the same way: `TrellisTestRuntime::nats_creds` in
  Rust and `natsCredentials()` in TypeScript.
- `[console] enabled = false` serves no Console. Sign-in then turns the
  Console away, and a service waiting for approval prints the
  `trellis svc <deployment-id> approve` command instead of a link.

### Fixed

- Stopping the server while it was still starting could take 30 seconds and
  exit with an error, or panic with "JoinHandle polled after completion". The
  signal also reached the server's own NATS, which then quit before Trellis
  could let go of it. The server's NATS now runs in its own process group,
  stops after Trellis, and still exits if the server is killed outright.
- The standalone Console image (`web/Containerfile`) works again. It takes
  `TRELLIS_ORIGIN` and `CONSOLE_ORIGIN`, which replace
  `VITE_TRELLIS_AUTH_URL` and `VITE_TRELLIS_NATS_SERVERS`, and serves the
  Console at `/console`.
- A server started with a relative path to its config (`dir/config.toml`) put
  its databases and event-context digest under `dir/dir/` instead of `dir/`.
- `init` no longer writes `nats/auth-callout.env` or copies of the NATS account
  JWTs to `nats/data/jwt/`. Nothing read them.
- A Rust service with a durable event consumer sometimes exited when one of its
  capabilities was revoked, and sometimes kept running, depending on which part
  of it noticed first. It now reconnects under a fresh session with the
  authority it has left, as TypeScript services do. A service whose fresh
  connection is refused, for example because its deployment was disabled, now
  stops with an error instead of retrying forever.
- A service waiting for approval sometimes failed to start when an
  administrator approved its update just as it was submitted. It now
  reconnects and starts as the approved build.

## [0.100.0-rc.19] - 2026-10-31

### Fixed

- `--nats-websocket-behind-proxy` now works with a proxy or load balancer on
  another machine. A server running its own NATS used to keep the plaintext
  WebSocket on loopback, so the proxy timed out; it now listens on every
  interface. A WebSocket that Trellis relays itself stays on loopback.

## [0.100.0-rc.18] - 2026-10-30

### Added

- Account management that can be handed out without making someone an
  administrator. The new `trellis.auth.v1:accounts.manage` capability allows
  `Users.List/Get/Create/Update/Delete` and `Users.PasswordReset.Create`, but
  only for accounts that hold no capability the caller lacks, so it can never
  disable, delete or take over a more powerful account.
- `Auth.Users.Delete`, `trellis users delete` and a Delete account button on
  the Console's user page. A deleted account is signed out everywhere, its
  sign-ins, profile and access are removed, and its username is free again.
- `trellis-server init --nats-websocket-only` keeps native NATS private. The
  CLI, Rust and TypeScript services, native apps and devices now connect over
  the WebSocket whenever a Trellis offers no native NATS address, so a Trellis
  behind a load balancer needs only HTTPS in public.
- Both HTTP ports answer `/healthz` and `/readyz` whatever `Host` header a
  load balancer's health check sends.

### Changed

- Breaking: `trellis.auth.v1:users.manage` no longer covers user accounts; it
  keeps sign-in providers, services, devices, storage, sessions and
  connections, and is now titled "Manage sign-in and services". Grant
  `accounts.manage` to whoever manages accounts. The Administrator role's
  group includes both.
- Breaking: Trellis and the Console are now separate origins. The Trellis
  origin (`--trellis-origin`, `--trellis-port`, default port 3000) serves
  sign-in and is the one address the CLI, services, devices and apps connect
  to. The Console is an app like any other on its own origin
  (`--console-origin`, `--console-port`, default port 3001), and `[auth.oauth]`
  is replaced by `[console]`. `--public-origin`, `--oauth-origin` and
  `--oauth-port` are gone. Create installations afresh.
- Breaking: the NATS WebSocket relay no longer uses a `/nats` path. When
  Trellis relays it, the Trellis port hands every WebSocket upgrade to NATS,
  the same rule a proxy in front can apply, and advertises
  `wss://<trellis host>`.
- Breaking: development mode no longer serves sign-in under `/auth` on the
  Console's port. It uses the same two ports as any installation, with one
  generated certificate naming both.
- Breaking: `--extra-origin` and `[http] origins` are gone. They never let an
  app talk to Trellis; browser origins are trusted from registered clients'
  redirect URIs.
- `trellis-server init` and `tls status` no longer tell you browsers will warn
  about a generated certificate when a proxy serves Trellis and the Console;
  they say it's only used for NATS.

### Fixed

- A SIGTERM that arrived while the server was still starting could kill it
  outright instead of stopping it cleanly.

## [0.100.0-rc.17] - 2026-10-29

### Added

- Linux arm64 releases: `trellis` and `trellis-server` archives
  (`aarch64-unknown-linux-gnu`), arm64 in the `trellis-server` and `console`
  images, and arm64 support in `install.sh`.

### Changed

- Breaking: the browser SDK's `loopbackDevelopment` option is gone. A browser
  app signs in over plain HTTP whenever its Trellis address is on this
  machine (`localhost`, `127.0.0.1` or `[::1]`), and only over HTTPS
  otherwise; remove the option from `TrellisClient.connect` calls.
- The Console's Resources page lists all storage by default. Unused storage
  is set apart above it, with a count and what deleting means, so it can be
  deleted from one place.

### Fixed

- Creating a deployment that uses an API nobody has accepted failed with only
  "Not found". It now names the APIs to review and accept first.
- Saving any change to a profile whose name was never chosen, such as adding
  an email on the Account page, replaced the shown name with the user ID. A
  default name is no longer stored, so it follows the username again, and
  profiles already affected show the username.

## [0.100.0-rc.16] - 2026-10-29

### Added

- IDL descriptions: a `///` comment directly above a model, field, enum, type
  alias or action describes it. Descriptions appear in the presentation IDL,
  never in a digest, validator or compatibility check. Every built-in action
  now has one.
- `Auth.Apis.Get` returns each action with its description, kind, flags and
  JSON Schemas (input, output, data, progress, updates, signals and errors)
  carrying those descriptions. Accepted APIs carry their title, description
  and release version.
- The Console's APIs page is an API explorer: search installed APIs, then
  open one to browse its requests, operations, events and live feeds, see who
  can use each, read its inputs, outputs and errors field by field, and copy
  its IDL.

### Changed

- The Console's Events page opens on an overview: activity over time by
  events, data or verification problems, figures for the period, every event
  type with its share, how events checked out, and delivery to services with
  failed deliveries. The event log is its own tab, full width, with search,
  an event-type picker and filters; choosing an event type or check on the
  overview opens the log filtered to it.
- The Console's Jobs page gets the same treatment: an overview of activity
  over time (finished, created, started, failed or retried), figures for the
  period, every job type with its counts, failures and typical wait and run
  times, how jobs ended, and the workers each service runs. The job list is
  its own tab with an All view and a job-type picker; choosing a job type or
  an outcome on the overview opens the list filtered to it.
- `trellis users list` shows usernames and sign-in status only when the login
  may manage users, and says so instead of printing empty columns.

### Fixed

- Filter chips on the Events and Jobs pages had no styling.
- Keyed job admission gave up after eight conflicting writes, so a busy key
  could reject jobs it had room for; it now retries for up to 30 seconds.
- A `trellis-server` that runs its own NATS told clients to connect to its
  loopback address, so the CLI and services on any other machine could log in
  but not connect. It now gives them the addresses in `[client]
nats_servers`, which `init` sets from `--host`.
- Downloading `nats-server` failed on links slower than about 1 Mbit/s; the
  whole download may now take up to 10 minutes, while reaching the release
  host is still bounded at a minute.

## [0.100.0-rc.15] - 2026-10-29

### Changed

- A new installation gives its administrator an ordinary Administrator role
  holding the built-in APIs' groups (and any capability no group includes)
  instead of a direct grant of every capability. Giving someone that role
  makes them an administrator. The Console's "Allowed without asking" list is
  made of the same groups, and a group on that list allows its members.
- Console permission pickers show what is already covered: a capability in a
  chosen or held group shows "Included in …", something the person already
  has shows "Already has this", and a partly covered group shows how much of it
  is included. Choosing a group drops its separately chosen members.

### Fixed

- Giving a person a role or permission from their page in the Console failed
  every time.
- Reading the effective access of someone who holds a group by direct grant
  failed.
- The users list showed "Administrator" twice for an administrator holding the
  Administrator role.
- `trellis login`, services and devices accept the Console's address, such as
  `https://eta.oats:3000`, not only the sign-in address. The Console names its
  sign-in in RFC 9728 protected resource metadata, and the Rust and
  TypeScript clients follow it. Before, the CLI reported "native OAuth trust
  or response mismatch".

## [0.100.0-rc.14] - 2026-10-29

### Added

- Development mode for other machines: `trellis-server init --dev --host
eta.oats` (or the first-start wizard's "From other machines, for
  development") serves the Console, sign-in under `/auth` and browsers' NATS
  on one port with one generated certificate, which a browser accepts once.
  The config records it as `[http] development = true`. The Rust and
  TypeScript clients accept an issuer with a path such as
  `https://eta.oats:3000/auth`, and the testkits take `development: true`.
- `trellis-server init --host` sets the hostname every default address uses.
- Rust programs accept a development installation's certificate the way a
  browser does: `trellis_rs::auth::discover_accepting_certificate` shows the
  issuer's fingerprint and asks on a terminal, or takes it from
  `TRELLIS_CERTIFICATE_FINGERPRINT`, or accepts it on first contact with
  `TRELLIS_ACCEPT_SELF_SIGNED=1`, and remembers it per program. The CLI's
  `trellis login` uses the same code. The Rust demos use it instead of
  `--ca-certificate`. TypeScript services (`TrellisService.connect`) and
  devices do the same before their first request, and other Node programs
  call `acceptServerCertificate` from `@oatscenter/trellis/native`.
- `trellis-server tls issue --out <folder> --host <name>` issues a certificate
  for those hosts from a single-use CA, ready for `init --tls supplied`, so a
  test or lab can run the production layout. The Rust and TypeScript testkits
  now start production-shaped runtimes this way.

### Changed

- Administrators administer: an app an administrator approves for
  administration gets it at once. The peer-approval step, its
  `[auth.administration] require_peer_approval` setting, the
  `Administration.Reviews.*` RPCs and the Console's Admin approvals page are
  gone. The portal's confirmation for administration is calmer and needs no
  extra checkbox.
- An app whose "Allowed without asking" covers everything it asks for signs
  people in without a consent page, administration included. A new
  installation registers the Console that way, with every built-in capability,
  so signing in to it asks nothing; administrators can change its list in Apps.
- Console:
  - The connection badge is gone; a full-screen notice covers the Console
    while it can't reach Trellis.
  - Health no longer flashes every time a heartbeat arrives.
  - Services no longer report a "nats" health check that always passed.
  - Connected apps can be grouped by person or by app, and everyone gets
    "Your apps" under Account for their own.
  - APIs are grouped by namespace.
  - Permission pickers show one section per API, with its groups first and
    single permissions under "More". Users get permissions through the same
    picker instead of a dropdown.
  - The app form is laid out in sections: web or native, a list of return
    addresses, and account-creation options that are switched off with a
    note when this Trellis doesn't allow them.
  - Resources open to show their owner, program, app and web address.
  - Events puts the event list first, and an event's details show its facts
    above its data, with nested values indented.
- `trellis-server init` without `--dev` no longer generates certificates by
  default: pass `--tls supplied` with certificates clients already trust,
  `--tls generated` for a lab or test installation, or `--tls
loopback-development`. Behind a `--trusted-proxy`, `--tls supplied` needs
  only the NATS certificate, and the setup wizard's proxy answer now asks for
  it.

- A first `trellis-server` with no installation runs a short setup wizard: who
  runs NATS, localhost development or other machines, then the hostnames,
  ports and certificates `init` would ask for. It prints the equivalent
  `trellis-server init` command. `--init` now creates a localhost development
  installation over plain HTTP, with no certificates to trust, and a loopback
  installation no longer logs the shared-hostname cookie warning.

- `trellis-server init --bind-address` takes a hostname as well as an IP and
  listens on the address of this machine it resolves to. An address that isn't
  this machine's is refused.

## [0.100.0-rc.13] - 2026-10-28

### Added

- `trellis-server` with no installation offers to create a localhost one in
  `~/.config/trellis`; `--init` creates it without asking. A managed start with
  no `nats-server` on `PATH` offers to download the pinned release;
  `--nats-download` downloads without asking. Without a terminal, both stop
  with a message naming the flag.
- Service claims: a service deployment for a service you don't know
  beforehand, such as a third party's. `trellis svc <name> create` without
  `--source`, the Console's "It will introduce itself" option, or
  `Auth.ServiceClaims.Create` with the service's public key creates one. The
  first service to connect with that identity submits its own IDL; approving it
  creates the deployment, accepts the APIs it provides, and provisions an
  instance for that identity. `ServiceUpdates.Submit` now names the submitting
  participant.
- `trellis-server upgrade` updates the server in place from
  GitHub releases, like `trellis upgrade`. Both now install a release only
  after its archive matches the release's SHA-256 checksum file. `upgrade`
  installs directly; `upgrade --check` only reports. Breaking:
  `trellis upgrade check|install` is now `trellis upgrade [--check]`.
- One-line installers:
  `curl -fsSL https://oats-center.github.io/trellis/install.sh | sh -s trellis`
  (or `trellis-server`) installs the newest release after checking its
  checksum.

### Changed

- Creating or applying a deployment accepts the APIs its service provides, new
  ones and compatible changes, under the approving administrator's authority.
  `trellis apis accept` is no longer a required step before `svc create`; an
  incompatible change still needs `apis force-replace`.
- `--dev` is gone. The installation's config says who runs NATS:
  `[nats] managed = true`, which `trellis-server init` writes, makes the server
  start and stop it; `init --external-nats` leaves NATS to you. Bundles made
  before this connect to external NATS until `managed = true` is added.
- `trellis-server init` without `--out` creates the installation where the
  server looks by default, with its data in the profile's folders.
  `--local-nats` now always takes a path (`--local-nats=<PATH>`).
- The Rust testkit runs NATS itself and creates its installations with
  `--external-nats`. Testkits older than this release, Rust or TypeScript,
  can't start a server from this release.
- A local installation keeps its generated CA in its own `tls-ca/` folder
  instead of a `<folder>-tls-ca` folder beside it. `--system` installations,
  which containers mount, still keep it beside the installation.
  `trellis-server tls renew` finds the CA in either place.
- `trellis-server` subcommands take only their own options, after the
  subcommand: `trellis-server init --system`, not
  `trellis-server --system init`. `--format` moved onto each command that
  prints a result, and `trellis-server upgrade --help` no longer lists server
  startup options.
- The Quadlet runtime unit runs `ghcr.io/oats-center/trellis-server:latest`,
  and the separate Console unit is removed; the Console is part of the server.
- The docs site no longer generates API references: Rust crates link to
  docs.rs and TypeScript packages to npm. Running Trellis now has its own
  section: install, start, other machines, production, upkeep, branding, and
  app and API administration.

### Fixed

- A start reports an invalid config before it fetches or starts NATS.
- The warning about sign-in sharing a hostname with an app prints once per
  start instead of about ten times.

## [0.100.0-rc.12] - 2026-10-27

### Added

- People can create their own account again. An administrator allows it per
  app, for a username and password chosen on the Portal or a first company
  sign-in, and the installation must allow local sign-up for the first. New
  accounts get the roles marked for new users.
- Sign-in methods are set live from the Console's new Sign-in methods page,
  `trellis sign-in set`, or `Auth.SignInSettings.Update`: username and password,
  local self sign-up, and company sign-in. The same page manages company sign-in
  providers.
- `trellis clients sign-up` and the Console app form choose an app's sign-up.
- The Console gives roles to people from their company sign-in groups: edit a
  provider on the Sign-in methods page to map each group to roles.
- `trellis roles list|show|create|edit|delete|assign|revoke` manages roles and
  who has them from the CLI, including `--new-users` to give a role to every
  user created afterwards.

### Changed

- App-owned `NativeOAuthCustody` leases must implement `abandonRotation()`.
  Rust `NativeOAuthError` gains `Busy`, and `NativeOAuthServer` gains
  `dpop_nonce`.
- `[auth.local_identity] enabled` is removed; turn username-and-password
  sign-in off in the Console or with `trellis sign-in set --no-local-users`. A
  config that still sets it fails to start rather than silently turning local
  sign-in back on.
- Host setup moved from `trellis` to `trellis-server`. `trellis-server init`
  generates the configuration bundle (was `trellis init config`).
  `trellis-server init admin` seeds the first administrator (was
  `trellis init admin` and `trellis-server bootstrap-admin`).
  `trellis-server tls renew` and `trellis-server tls status` manage generated
  certificates. They accept `--format json`. `trellis` no longer carries the
  server runtime.
- `trellis-server --dev` no longer changes logging. `--verbose` shows Trellis's
  own debug logs and copies managed NATS output to the terminal; other
  libraries stay at info unless `RUST_LOG` says otherwise. Previously `--dev`
  printed thousands of NATS client debug lines a minute.
- `trellis-server init` writes `[paths]` so a bundle holds its own data,
  state, cache, runtime files and logs; several servers on one host no longer
  share `~/.local/state/trellis` and the other per-user folders.
  `trellis-server --system init` leaves `[paths]` out for a read-only bundle
  served with `--system`.
- The testkits need only the server: set `TRELLIS_TEST_SERVER_BIN` or pass
  `{ kind: "path", server }` / `NativeSource::Path { server }`; they no longer
  download or check the CLI.

### Fixed

- A sign-in request refused by a rate limit no longer locks a CLI or native
  Node login until the next `trellis login`; it reports that Trellis is busy and
  the login keeps working. The CLI no longer calls this "OAuth issuer trust
  unavailable", and browsers treat it as temporary.
- Each CLI command and native refresh makes one fewer sign-in request, because
  discovery now offers the DPoP nonce, so scripts reach the per-address limit
  later.
- The Console's Sign-in methods page shows company sign-in providers to anyone
  who may manage users, not only to administrators who manage the whole
  installation.
- Local users can no longer be turned off while no active company sign-in
  provider exists, and the last active provider cannot be disabled or deleted
  while it is the only way in; either would have left nobody able to sign in.
- `trellis roles revoke` and `trellis roles show` act on a role's current
  assignments after it is deleted and recreated under the same ID, instead of
  an earlier assignment that no longer gives the role.
- `trellis roles list` and `trellis users list` show every role and user, not
  only the first 100.
- In the Console, switching to another provider while editing one no longer
  shows, or lets you remove, the first provider's group roles.
- A Node native refresh that succeeds while a rate limit refuses the follow-up
  issuer check reports that Trellis is busy, not that a new login is required.
- A TypeScript live subscription opened while the caller's authority changes
  now starts. It used to fail after 15 seconds with "live activation did not
  complete within the reservation", because the change used up a control
  sequence number before activation.

## [0.100.0-rc.11] - 2026-10-27

### Fixed

- The release pipeline publishes the Rust crates again. In 0.100.0-rc.10 their
  publication stopped at a retained crate version it wrongly read as
  unpublished, so 0.100.0-rc.10 has npm packages, images and APIs but no Rust
  crates; use 0.100.0-rc.11.

## [0.100.0-rc.10] - 2026-10-27

### Changed

- The TypeScript testkit's runtimes allow 2 seconds of clock skew by default
  instead of 30, so tests that wait for authority to expire finish sooner. Pass
  `authorization.allowedClockSkewSeconds` to choose another value.

- `trellis-rs` no longer has a `live-integration` feature; its integration
  tests run with the rest of its tests.

- Native OAuth device-code login polls once right away, so a code approved
  before polling starts completes without waiting a full polling interval.

### Added

- Operation handlers can read their own complete resume reference: `op.ref` in
  TypeScript and `operation_ref()` in Rust. A handler can put it in a URL it
  builds, such as a checkout return URL, so the caller resumes the operation
  from any browser without having stored the reference.

- A browser app can end the Portal login with
  `logout({ endPortalLogin: true })`: the browser goes through the Portal's new
  sign-out page (`end_session_endpoint`, `/logout`) and back, and the next
  sign-in asks for credentials, so people can switch accounts. The Portal
  returns only to an origin the app registered a redirect URI on. The Console's
  Sign out now uses it, and returns to the profile page instead of a missing
  one.

- TypeScript callers of a `download;` RPC get a typed
  `transfer?: ReceiveTransferGrant` on the response, matching the Rust client.
  The SDK decodes and checks the grant when the reply arrives, so the response's
  `transfer` goes straight to `client.transfer(...)` without
  `decodeTransferGrant`.

- Roles can be marked to give to new users. Every user created afterwards gets
  that role as an ordinary assignment, so new accounts start with a base set of
  permissions. Set it in the Console role form or with `assignToNewUsers` on
  `Auth.Roles.Put`, which now requires the field.

### Fixed

- Clients recover within seconds when they reconnect to a restarted Trellis
  before its runtime answers NATS auth callouts. The broker held such a CONNECT
  for its 30-second authorization timeout; the generated configuration now uses
  5 seconds, after which the client retries.

- `trellis-server` no longer exits with "runtime HTTP server did not drain
  within the shutdown bound" when a client keeps a connection open at shutdown:
  the listener closes lingering connections after 5 seconds, inside the
  supervisor's 10-second bound.

## [0.100.0-rc.9] - 2026-10-27

### Changed

- Portal themes live in the Auth database instead of server configuration:
  `[auth.portal]` is gone. Edit them in the Console's new **Sign-in page**, with
  `trellis theme show|set|remove [--client <id>]`, or through
  `Auth.PortalThemes.List/Get/Put/Delete`. A saved theme shows at once, with no
  restart. The installation theme needs `platform.manage`; an app's theme needs
  `clients.manage`. A logo must be an image of the format it declares.

- `trellis apis review` and `trellis apis accept` take `--source <project-root>`
  and an optional `--participant`, like `trellis svc create`, instead of request
  JSON files whose package evidence a service author could not produce. They
  review, and accept when compatible, every API the participant implements;
  accepting an unchanged definition does nothing. Deploying a service is
  `apis accept` followed by `svc create`.
- A service whose build differs from the one its instance runs submits its own
  IDL when it connects. A build that asks for no new capability, resource, or
  API installs at once; one that does waits for an administrator, and the service
  logs the Console review link and prints it as a QR code while it waits.
  Approve or reject it on the service's Console page or with
  `trellis svc <deployment-id> updates|approve|reject`. A dropped resource keeps
  its data, and an approved later build that declares it again gets it back. A
  build that implements an API another service serves needs an explicit
  acknowledgement that requests will be split between them; Auth requires the
  same acknowledgement for `Deployments.Create` and `Deployments.Apply`
  (`--acknowledge-shared-apis` in the CLI, a checkbox in the Console). The Rust
  testkit adds `register_service_sharing_apis` and the TypeScript testkit an
  `acknowledgeSharedApis` option for tests that need two such deployments. Restarting a
  service after `trellis svc apply` now also moves its instance to the applied
  revision.

- Auth validation errors carry what was wrong with the request, such as why
  package evidence does not compile, instead of a bare "Invalid request".

### Fixed

- A service update that installs without approval no longer restores a
  capability an administrator revoked from the instance, and an update that
  adds a service's first job queue grants the job history access its next
  connection needs.

- The Console's Sign-in page no longer lets Save or Remove act on an app whose
  theme failed to load with another app's settings.

- The IDL `json` type keeps a `__proto__` key as an ordinary key instead of
  dropping it.

- `cargo xtask install` replaces the `models.json` snapshot earlier versions
  generated instead of refusing to install.

- Creating or applying a deployment whose participant implements an API that is
  not yet accepted fails with "API <id> is not accepted" instead of "Not
  authorized".

- A Rust task that calls `upload` or `upload_from` on a generated Operation can
  be spawned again; the compiler no longer rejects it with "implementation of
  `Send` is not general enough".

- Logging out, or a device companion revoking its own grant, returns its reply
  instead of failing with a broken connection or "verification material
  unavailable". The caller's own revocation and disconnect follow five seconds
  later; Auth refuses the session immediately.

## [0.100.0-rc.8] - 2026-10-26

### Changed

- Profile photo URLs (`avatarUrl` in directory results) are stable per profile
  revision instead of expiring after ten minutes, like OIDC `picture` URLs: a
  new photo or profile change gets a new URL, disabling the account stops
  serving it, and responses allow one hour of private caching. A verified user
  caller's `user` now includes `avatarUrl` when the user has a photo.

### Added

- Availability for an optional capability group now also reports each of its
  members that allows a selected action, in TypeScript `availability()` keys and
  generated Rust `Availability` fields. A member is available when the caller
  holds it and its actions are allowed, so an app can gate a feature on one
  member granted directly; the group stays available only when all of its
  actions are.

### Fixed

- Managed local NATS port reservations no longer hold a listening socket, which
  a concurrently spawned process could inherit and keep accepting on, making
  `ephemeral_ports()` startup fail with `PortInUse`.

## [0.100.0-rc.7] - 2026-10-26

### Fixed

- Handlers once again see who a user caller is. A verified user caller carries
  `user` (`displayName`, optional `givenName`, `familyName` and `email`, and
  `emailVerified`) in TypeScript and Rust, signed by Auth into the session's
  authority. A provider no longer needs `trellis.auth.v1:users.read` to show
  its own caller's name or email. Service and device callers carry no `user`.
  The TypeScript testkit's `createUser` accepts an optional `email`.

### Changed

- **Breaking:** Generated TypeScript declared errors are constructed from their
  declared payload alone: `new OrderNotFound({ orderId })`, or `new Gone()` for
  an error without a payload. An optional second argument sets `message`
  (default: the error name), `context`, `cause`, `id` or `traceId`; `id`,
  `type` and trace capture are filled in. `error.payload` holds the declared
  fields, and `error.data` is still the serialized form. Regenerate TypeScript
  packages and drop hand-built `id`/`type`/`message` fields.
- **Breaking:** `service.createTransfer(...)` takes the RPC handler's
  `context` instead of six fields copied from it (`sessionKey`,
  `connectionId`, `contextDigest`, `permission`, `requiredCapabilities` and
  `inboxPrefix`). The grant is bound to that context's verified caller; an
  unverified caller gets a `TransferError`.

### Added

- `@oatscenter/trellis/service` exports `RpcName<typeof participant>`, the
  union of a service's owned RPC names, and `RpcHandlerContext`, so extracted
  handler maps and helpers that take a handler's `context` no longer derive
  these from generated `API.actions`.

## [0.100.0-rc.6] - 2026-10-26

### Changed

- `trellis generate` (and `--watch`) re-records the project's own package in
  `trellis.lock` after an edit to its IDL or manifest, so an IDL edit no longer
  needs `trellis update`; dependencies still change only through
  `trellis update`. `trellis generate --check` reports the stale lock instead
  of writing it.

### Fixed

- TypeScript providers passed inputs that violated declared constraints (for
  example `""` for a `min_length=1` field) to the handler, because generated
  TypeScript codecs dropped the limits. Generated codecs now enforce `min`,
  `max`, `min_length`, `max_length`, `min_items` and `max_items` when decoding
  and encoding: a provider rejects the request with `ValidationError` before
  the handler runs, and a caller gets `ValidationError` instead of sending it.
  A payload that does not match its codec is now `ValidationError` rather than
  `UnexpectedError`. Regenerate TypeScript packages.
- A closed Rust runtime kept vouching for the authorities it had cached, so it
  could still accept events signed by a session that was revoked after it
  shut down. Closing the runtime now retires its revocation coverage.

### Added

- `@oatscenter/trellis` exports the `Timestamp` and `Ulid` types that generated
  packages use for the IDL `timestamp` and `ulid` types, with constructors:
  `timestamp(date?)` (defaults to now), `newUlid()`, and `parseTimestamp(value)`
  and `parseUlid(value)`, which return `Result<_, ValidationError>`. Timestamps
  are normalized to canonical UTC RFC 3339. Application code can now build
  these values for handlers, events and calls without reaching into
  `@oatscenter/trellis/generated` codecs.
- A TypeScript service whose `stop()` waits more than 10 seconds on one
  shutdown phase (health publishing, job workers, operation transfers, runtime
  or connection close) logs a warning naming that phase.

## [0.100.0-rc.5] - 2026-10-26

### Added

- The IDL `json` type carries any JSON value unchecked, for opaque values such
  as configuration, details or attributes. It maps to `JsonValue` in TypeScript
  and `serde_json::Value` in Rust, takes no constraints, and cannot be an event
  parameter or job key. An optional `json` field keeps a present `null`
  distinct from an absent field in both languages.
- The login and consent Portal can be branded per installation and per OAuth
  client under `[auth.portal]`: name, logo, palette, sign-in heading, subtitle
  and footer, plus an installation-only stylesheet. Consent still renders
  exactly as Auth presents it, a client's theme is chosen from the server's
  record of the authorization, and theme files are served sandboxed.

### Fixed

- A registry dependency failed to install with "root package must use the
  exact project path in trellis.lock": the CLI checked each pulled package's own
  lock entry as if it were the project root. Projects can depend on published
  packages again, including the `trellis` package.
- The TypeScript testkit's `registerService` put every service in the
  runtime's default deployment, so registering a second, different service
  re-applied the first one's deployment and its key then failed to connect
  with `ServiceImplementationMismatch`. Without `deployment`, a different
  participant now gets a deployment of its own; registering the same
  participant again still adds a replica.
- Rust providers passed RPC inputs that violated declared constraints (for
  example `""` for a `min_length=1` field) straight to the handler: the
  generated types do not encode constraints, and only operation inputs were
  checked against the contract schema. Generated RPC descriptors now carry
  their input JSON Schema (`RpcDescriptor::INPUT_SCHEMA_JSON`), and providers
  reject a violating request with `ValidationError` before the handler runs, as
  TypeScript providers already did. Regenerate Rust packages.
- Durable consumers never received events declared with `params`: the
  runtime set each consumer's filter to the bare event subject, while a
  parameterized event publishes on that subject plus one token per parameter.
  Consumer filters now carry one wildcard per parameter.

### Changed

- **Breaking:** Releases publish `trellis-server` as its own archive,
  `trellis-server-<version>-<target>.tar.gz`, beside the CLI's
  `trellis-<version>-<target>.tar.gz`, each with its own
  `checksum-<version>-<target>-<binary>.sha256`. The CLI archive no longer
  contains the server, and checksum files name the bare archive so
  `sha256sum -c` works beside the download. The testkits download the two
  archives separately.
- Publication runs no further tests: a version that passed the acceptance gate
  publishes in full.
- Until the first stable release, the npm `latest` dist-tag and the `latest`
  image tag follow the newest prerelease.
- Compile-heavy pipeline jobs (generated artifacts, protocol WASM, Rust lint and
  the builds) run on self-hosted runners that keep `target/` between runs, so
  Cargo rebuilds only what changed; tests, images and publication run on
  GitHub-hosted runners, and pull requests from forks run entirely on
  GitHub-hosted runners.

## [0.100.0-rc.4] - 2026-10-25

### Added

- Generated Rust Operation references can cancel an upload with
  `upload_from_with_cancel(reader, &TransferCancellation)`, matching downloads
  and the TypeScript client.
- `trellis-rs` features `native-oauth` and `device`, both on by default. A
  service that connects with its provisioned identity can build with
  `default-features = false`, skipping the HTTPS client, `hyper`, `tower`, and
  P-256 (32 of the SDK's 215 crates).

- **Breaking:** Administrative capabilities replace platform privileges.
  Managing the installation uses six ordinary Auth capabilities:
  `trellis.auth.v1:users.manage`, `trellis.auth.v1:roles.manage`,
  `trellis.auth.v1:apis.accept`, `trellis.auth.v1:apis.forceReplace`,
  `trellis.auth.v1:clients.manage`, and `trellis.auth.v1:platform.manage`.
  Roles, direct grants, and identity-provider
  mappings carry them; changing who holds one requires
  `trellis.auth.v1:platform.manage`. The initialized administrator holds all six
  inherently and cannot lose them. The IDL `administrative;` marker declares
  them and is reserved to the built-in `trellis` package, and Auth refuses any
  other API in the `trellis.` namespace.
- Capability groups. An API declares `group name { title; description;
grants; capability …; }` bundles of its own
  capabilities, with IDs like `trellis.auth.v1:account`. Groups are granted,
  assigned to roles, mapped, requested (`use api { group name; }`), and
  consented to like capabilities. Holders get the group's current members live;
  an app keeps the members its user approved, as they were then, until asked
  again. Built-in groups: `account` and
  `administration` (Auth), `operator` (Events, Jobs), `monitor` (Health).
- `[auth.administration]` safeguards for delegating administration to an app,
  each on by default: `confirm_on_consent` (a separate Portal confirmation
  step), `require_peer_approval` (another `trellis.auth.v1:platform.manage` holder
  decides through `Administration.Reviews.List/Decide`), and
  `registered_clients_only`.

- Rust generated open enums implement `From<String>` and `From<&str>`, and
  `trellis_protocol::model::Timestamp::from_unix_seconds` builds a canonical
  timestamp without a format/parse round trip.
- `scripts/run-rust-tests.sh` runs the whole Rust test catalog locally with no
  preset environment: it downloads the pinned NATS server and Dex v2.46.1
  identity provider (`scripts/acquire-test-dex.sh`, from the release image with
  no container engine or Go), and builds the CLI, server, and Events fixture.
  The pipeline runs the same script, so the upstream OIDC test runs everywhere
  instead of failing for a missing executable.
- Check fails when rustfmt leaves a Rust statement unformatted because part of
  it cannot fit (`cargo xtask rust-width`).
- Check runs `cargo-semver-checks` for each public Rust crate against its latest
  stable crates.io release. Repository tooling no longer needs Python: release
  packaging checks are `cargo xtask release` commands and the scripts use `jq`.
- **Breaking:** Generated Rust model bindings no longer carry a Rust model ABI
  number; a model package is bound by name, version, and semantic digest.
- **Breaking:** The testkits no longer pin the Trellis release matching their own
  version. By default they download the latest release (the newest stable one,
  or the newest prerelease before the first stable release), checked against
  the checksum published with it; `TRELLIS_TEST_VERSION` selects another
  release. Each run reports the `trellis-server` version it tests against, and
  explicit binaries no longer have to match the testkit version. The TypeScript
  testkit also honors `TRELLIS_TEST_CLI_BIN` and `TRELLIS_TEST_SERVER_BIN`.
- One `Pipeline` workflow on GitHub-hosted runners replaces Check, Lint and
  Release: a `release/v*` push verifies and then publishes the same run's
  artifacts.
- Transfer receivers choose their outstanding window, up to 1,024 frames and
  64 MiB, and admit it from one process-wide receive budget, released when the
  transfer ends. A download consumer declares its window at activation; the
  provider sends within the smaller of it and the grant. A transfer that does
  not fit is refused with `transfer receive capacity exhausted`.

- `stream;` Operations deliver caller bytes directly to a running handler,
  with no staging. Callers use the existing transfer helpers. Handlers read the
  live bytes once through TypeScript `transfer.stream()` or Rust
  `OperationControl::take_upload_stream()`; the stream ends only after the
  caller's size and digest are verified and the delivery is recorded. An
  interrupted `stream` Operation fails with `OperationStreamInterrupted`
  instead of resuming.
- Receive grants can be served from any provider byte source whose size and
  SHA-256 digest are declared up front: TypeScript
  `createTransfer({ direction: "receive", stream, info })`, Rust
  `plan_stream_download_transfer` with `spawn_stream_download_endpoint`.
- `trellis.transfer.payload.bytes` counts DATA payload, and
  `trellis.transfer.control.bytes` counts every serialized non-DATA Transfer
  message, in both SDKs. Together with `trellis.transfer.wire.bytes` they give
  the protocol's byte overhead.
- `auth.oauth.trusted_proxies` lists reverse-proxy CIDR ranges whose
  `X-Forwarded-For` identifies the client for OAuth request admission.
  Forwarding headers from any other peer remain ignored.
- `trellis.transfer.wait.duration` separates blocked sender credit waits from
  streaming storage refill waits in both SDKs.
- Automatic installation TLS. `trellis init config` generates a
  name-constrained installation CA and short-lived certificates for Console,
  OAuth, native NATS, and NATS WebSockets unless certificates are supplied
  (`--tls supplied`) or plaintext loopback development is selected
  (`--tls loopback-development`). The CA private key is written beside the
  bundle, never inside it.
- `trellis tls renew` reissues generated leaf certificates without changing
  client trust, and `trellis tls status` reports the CA fingerprint and expiry.
  Running listeners reload replaced certificates without a restart.
- Installations serving their generated CA always warn: at initialization, at
  runtime startup, and in `trellis tls status`. The Console and the Login
  Portal show every user a short banner that the installation uses
  self-generated certificates and may not be suitable for production.
- The Rust and Node test kits run on generated TLS and trust each runtime's CA
  explicitly; `browserTrustEnvironment()` gives Playwright a private NSS trust
  store holding it.
- Trusted reverse-proxy transport (`proxy` mode, `--trusted-proxy`) serves
  Console and OAuth as plaintext only to listed proxy networks and keys
  per-client limits on the forwarded client address; NATS WebSockets can also
  sit behind a proxy (`--nats-websocket-behind-proxy`).
- Explicit private-CA trust for clients: Rust
  `RuntimeAuthorizationTrust.root_certificates`, a roots argument to
  `discover_native_oauth`, `trellis login --ca-certificate`, and
  `[nats] ca_certificate` for the runtime's own broker connections.

- `trellis login` trusts a deployment's self-generated CA on first use, like an
  SSH host key: it shows the CA's SHA-256 fingerprint, and once accepted at the
  prompt or with `--ca-fingerprint <sha256>`, pins it per origin as that
  deployment's only trust anchor. A later login that meets a different CA is a
  hard error. Generated leaf certificates now carry their installation CA in
  the served chain. `--ca-certificate` still trusts a CA file directly.
- The runtime can serve browser NATS WebSockets on the Console origin at
  `/nats` (`[http] nats_websocket_upstream`), so a browser trusts one host and
  certificate. `trellis init config --nats-websocket relay|direct` selects it.
- `trellis login` prints and QR-encodes the device login link with the code
  already filled in; the page still shows the code to compare. The issuer
  returns `verification_uri_complete`, exposed as `verification_uri_complete()`
  in Rust and `verificationUriComplete` in TypeScript after checking it points
  at the selected issuer and carries the same code.
- The device login page formats a typed code as uppercase `XXXX-XXXX`.
- The testkit's `sameOriginWebsocket` runtime option starts a runtime that
  relays browser WebSockets on its own origin.
- `npm test` runs every Check and Lint job locally from the same
  `scripts/check.sh`, built once and run concurrently; `npm test -- --all` adds
  the packaging and container-image jobs.

### Changed

- **Breaking:** The runtime image is `ghcr.io/oats-center/trellis-server`
  (previously `ghcr.io/oats-center/trellis`), and the built-in canonical APIs
  publish to `ghcr.io/oats-center/trellis` (previously
  `ghcr.io/oats-center/trellis-apis/trellis`).

- **Breaking:** Capabilities and groups no longer declare `consent_revision`,
  and `consequence` is renamed `grants`. Users approve the `grants` text: Auth
  asks them again exactly when an accepted API changes a capability's or
  group's `grants`. Changing a title, description, `allows`, or a group's
  members does not. `AuthCapabilityDefinition.consequence` is now `grants`.
- **Breaking:** Built-in model names are PascalCase at every nested segment
  (`HealthInspectResponseInstancesItemLatestSample`, not
  `HealthInspectResponseinstancesItemlatestSample`), and inline copies of the
  `Job` models are gone in favour of the named ones. Generated Rust and
  TypeScript type names and the built-in contract digests change; wire payloads
  do not.

- The LLM guides are structured: `llms.txt` is an index, the new
  `llms-core.txt` holds the language-neutral guide in sections, the language
  guides keep only language-specific material, and `llms-full.txt` is generated
  from them (`node docs/scripts/build_llms_full.ts`, checked by Lint).

- `cargo xtask install` generates the runtime's built-in API bindings, as it
  already does for the SDK and testkit, instead of a build script that compiled
  the IDL compiler and Rust generator into every runtime build. Rerun it after
  changing a built-in contract.

- The SDK uses one RustCrypto generation (`sha2` 0.10, `hmac` 0.12, `hkdf`
  0.12), matching what `async-nats` requires, removing duplicate `digest`,
  `block-buffer`, `crypto-common`, and `const-oid` versions from every build.

- **Breaking:** Presentation-only capability groups are gone; groups now grant
  their members.
- **Breaking:** Capability IDs are `<package>.<api>.v<major>:<area>.<action>`,
  for example `trellis.auth.v1:users.edit`, and contracts name capabilities
  `area.action` (`capability sessions.read { … }`). Auth's one-RPC
  administrative capabilities fold into the administrative capabilities.

- Signed issuer-metadata answers are `trellis-protocol` types:
  `AuthorityMaterial`, `AuthorizationSessionStatus`, and `IssuerChain`, each
  carrying the exact signed JSON of its artifacts. `verify_issuer_metadata`
  decodes the answer for the query and exposes it as
  `VerifiedIssuerMetadata::value`; TypeScript exports matching schemas. The
  HTTP issuer chain returns `IssuerChain`, and the status answer carries only
  the session ID, state, and signed revocation.

- Native admission is about 2.8 times faster (6.5 ms to 2.3 ms per connection
  in a release build), and its first ContextGet 2.6 times (6.4 ms to 2.4 ms).
  Auth caches its prepared SQL statements, evaluates each admission once, signs
  nothing just to measure a reply, and derives each accepted action's broker
  route when the API is accepted instead of compiling IDL on every connection.
- Auth's SQLite work no longer runs on async workers. OAuth storage, the portal,
  consent, device and upstream-sign-in handlers, the token endpoint, and the
  enforcement workers use the blocking pool. In WAL mode, read-only lookups use
  a separate read-only connection, and CORS origins for `/token`, `/revoke`, and
  `/device_authorization` are answered from memory.
- Revocations take effect without waiting for the next one-second tick:
  committing enforcement or effect work wakes the workers. Work naming one
  session, grant, login, identity, principal, or deployment runs before broad
  scans.
- `trellis_idl::compile_evidence` returns `Arc<PackageGraph>`, sharing cached
  compilations instead of cloning them.

- The TypeScript SDK ships two protocol WASM builds. Callers load a client
  build; services and devices load a provider build with the request-serving
  verifiers, selected automatically by the `/service` and `/device`
  entrypoints. Both are size-optimized with `wasm-opt`: the client build is
  495 KB gzipped, down from 780 KB. Bundles no longer embed a base64 copy; the
  module is fetched as a separate asset when connecting, and server runtimes
  read it from disk.
- The TypeScript SDK computes per-message proof digests natively: Transfer
  DATA frame and provider proof digests, Live server proof digests, and
  request, event and response signing digests. Signature verification and
  authorization policy stay in the shared Rust protocol. Pinned vectors in
  `integration/fixtures/protocol/message-digests` keep both implementations
  byte-identical.
- Request, event and response verification take the payload's SHA-256
  instead of the payload, so TypeScript hashes natively and only 32 bytes
  cross into WASM. In the Rust protocol crate, the session verification inputs
  replace `raw_payload` with `payload_sha256: [u8; 32]`, and the verified
  request, event and response types no longer return the payload; callers
  keep the bytes they verified.
- Signed catalogs and provider certificates are authenticated once when
  fetched, in both SDKs. Each use rechecks only the issuer key and its
  revocation state, the trust scope and the certificate's validity time,
  instead of re-canonicalizing and re-verifying the record on every request,
  Transfer frame and credit message. TypeScript also reuses transport
  permission coverage between unchanged policies. In the Rust protocol crate,
  `AuthenticatedCatalog` and `AuthenticatedProviderCertificate` carry that
  authentication, and `SessionResponseVerificationInput::certificate` takes an
  `AuthenticatedProviderCertificate`.
- Transfer windows default to 64 frames and 16 MiB instead of 16 frames and
  4 MiB, and TypeScript fills ready frames up to the negotiated 1 MiB limit
  instead of capping them at 256 KiB, as Rust already did. Measured on
  loopback, Rust streaming roughly doubles and TypeScript bulk transfers gain
  about 30%, with loaded Live and RPC p95 within 25% of before.
- Rust `TransferDownloadGrantArgs::store` is optional, and
  `run_download_transfer_endpoint` takes a `DownloadSource`, so downloads no
  longer require a store binding.
- The TypeScript SDK hashes Transfer and Object Store bytes with
  `node:crypto` where it is available (Node, Deno, Bun) and selects the NATS
  Object Store SDK's native SHA-256 backend, which is process-wide. Browsers
  keep the portable implementation. Digests are unchanged.
- `trellis.transfer.wire.bytes` now counts serialized DATA messages, NATS
  headers included, instead of payload alone. Use
  `trellis.transfer.payload.bytes` for the previous meaning.
- Operation upload grants follow one shared policy in both SDKs: a 15-minute
  lifetime that bounds the whole upload and a 512 MiB size limit. TypeScript
  providers previously expired uploads after 60 seconds with no size limit.
- Transfer metrics use one vocabulary in both SDKs: `trellis.direction` is
  `upload` or `download` and `trellis.side` is `client` or `provider`. Each
  endpoint counts the DATA frames, wire bytes, and credit messages it sends or
  verifies. TypeScript Live sessions report `trellis.kind` as `live` or
  `operation_watch`, matching Rust and the metric catalog.
- Transfer throughput: senders coalesce already-ready bytes into bounded frames
  without waiting to fill them, unchanged peer authority is reused while every
  frame is still verified, store readers fetch on demand, and the Rust Object
  Store writer fills 128 KiB chunks and pipelines up to eight chunk
  acknowledgements.
- **Breaking:** fresh bundles default to HTTPS, `tls://`, and `wss://`
  endpoints. `--oauth-origin` and `--oauth-port` configure the OAuth listener.
- **Breaking:** `[auth.oauth.transport]` and the new `[http.transport]` share
  one listener transport (`tls`, `proxy`, or `loopback_development`). An omitted
  application transport is loopback development and binds loopback by default.
- **Breaking:** `discover_native_oauth` takes the trusted root certificates.

- **Breaking:** `trellis init config` relays browser NATS WebSockets through
  the runtime by default with generated TLS, so trusting the generated CA once
  covers the Console and its WebSocket. An explicit `--nats-websocket-url`,
  `--nats-websocket-behind-proxy`, other TLS modes, or `--nats-websocket direct`
  keep the broker's own WebSocket listener. With the relay, the broker's
  WebSocket port serves plaintext and must stay private.
- Device codes last 15 minutes instead of five, long enough to review a long
  capability list.
- Device consent shows the code with a warning to compare it and to stop if
  someone else sent the code or link, instead of a required checkbox; the
  server no longer requires `confirm_device`.
- The initial administrator setup link, printed at initialization and reissued
  at startup until a password exists, stays valid until it is used once.
  `--reset-admin` recovery, Users password resets and identity links still
  expire after five minutes.
- Generated Rust models reject an authored field named `extra` or an enum value
  `unknown`, which collide with the generated unknown-field map and
  `Unknown(String)` variant.
- A TypeScript RPC mount on a service's admitted generations rejects when the
  broker never confirms its subscription, instead of resolving with no
  responder.
- Native discovery in Rust and TypeScript accepts `ws`/`wss` endpoints served at
  a path, such as the runtime's `/nats` relay.

### Removed

- **Breaking:** The `trellis-rs` `runtime-internals` feature. Trellis's own
  runtime reaches its support through the hidden, unversioned
  `trellis_rs::__internal` module instead, so no published feature exposes
  it. `LiveProviderOwner` and `service::internal` moved there.

- **Breaking:** Platform privileges: `PlatformPrivilege`, the authority's
  `platformPrivileges`, the `trellis_platform_privileges` authorization detail,
  client privilege eligibility, the `PlatformPrivileges.*` and
  `PlatformDelegations.*` RPCs, `platformPrivileges` in effective access, and
  the SDK `platformPrivileges` OAuth options. Apps request administrative
  capabilities through their ordinary capability selections.

- The `Authority.Resolve`, `Authority.Status`, and `Issuers.ResolveChain` Auth
  RPCs and their models. Clients already read this material through the signed
  `trellis.auth.metadata.get` exchange and the HTTP issuer chain, which remain.

- **Breaking:** `AuthEnforcementState.failed`. Enforcement never gives up: a
  page or kick that fails is retried, and `failedKicks` reports kicks that
  needed a retry.
- `GET /portal/tls` and the generated-CA fingerprint and expiry shown to users.
  The Console and Login Portal now show a short banner that the installation
  uses self-generated certificates and may not be suitable for production; the
  fingerprint remains in operator output (`trellis init config`,
  `trellis tls status`, and the startup warning).
- The `http.web_source`, `http.portal_source`, and `http.console_source`
  settings and the `trellis init config` `--web-*`, `--portal-*`, and
  `--console-*` directory/proxy flags. They were accepted but had no effect: the
  Console and the OAuth portal are served only from the assets built into
  `trellis-server`. The "Create a custom portal" guide is removed for the same
  reason.
- The `http.rate_limit_max` and `http.rate_limit_window_ms` settings and their
  `--rate-limit-*` flags, which were also accepted without effect. OAuth request
  admission has its own fixed per-client budgets.
- Unused public API: `createTransferHandle`'s inbox prefix argument, the
  testkit's always-empty `TrellisTestError::server_code()`, and the testkit
  `webSource`, `portalSource`, and `consoleSource` runtime options.
- **Breaking:** `[http] allow_insecure_origins`. A remote origin is served only
  over TLS or behind a trusted HTTPS proxy.
- The `[auth.authorization]` settings `refresh_lead_seconds`,
  `refresh_jitter_seconds`, `minimum_context_lifetime_seconds`,
  `maximum_bootstrap_jwt_lifetime_seconds`, `maximum_context_bytes`,
  `maximum_permissions`, `context_bucket`, and `registry_replicas`, the
  `trellis init config` `--auth-refresh-lead-seconds`,
  `--auth-refresh-jitter-seconds`, and `--auth-minimum-context-lifetime-seconds`
  flags, and the matching testkit `authorization` options. They were validated
  but had no effect. Existing configuration files still load.
- The `[oauth.providers]` runtime section, the `trellis init config`
  `--oauth-providers-file` flag, and the testkit `oauthProviders` option. They
  were accepted without effect; upstream OIDC providers are managed with
  `Auth.OIDCProviders.Put`.

### Fixed

- A Rust upload cancellation no longer waits until grant expiry for a provider
  that stops answering: it returns `Timeout` after the client timeout, as the
  TypeScript client does.
- A stopping TypeScript service with replicas no longer swallows requests: an
  orderly close unsubscribes every RPC, live, and Operation intake at the broker
  before closing its connections, so the broker routes those requests to a live
  replica instead of the stopping one. An RPC handler mounted on an
  already-connected service is also usable only once the broker confirms it.
- `auth.local_identity.enabled = false` now refuses username/password sign-in,
  and the Portal hides its password form. `/portal/providers` returns
  `{ localIdentity, providers }`.
- `auth.local_identity.password_min_length` applies to every local password,
  including user creation, password changes, and resets, not just the
  initialized administrator.
- An Auth effect queued with the same payload as an existing one but behind a
  different predecessor kept only the first predecessor; each now keeps its own
  ordering edge.

- The Rust service and device demos and the native benchmark compile again: they
  pass the installation CA to `discover_native_oauth` (`--ca-certificate` or
  `TRELLIS_CA_CERTIFICATE`).
- A kick that needs retries counts once in `failedKicks`, and Auth effect
  retries are jittered.
- Auth Callout accepts a broker request issued up to
  `allowed_clock_skew_seconds` in the future instead of a fixed five seconds.
- OAuth requests without an `Origin` header, including native token refreshes,
  no longer share one server-wide request budget; each client has its own.
- Idle Live routes adopt renewed provider authority before signing an offer, so
  the first observer after the original context expires is not refused.
- The Console Users list has Previous/Next pagination; users beyond the first
  page were unreachable. The admin overview reports each panel's load failure
  and shows `100+` when a bounded list has more entries, instead of zero or an
  exact-looking count. The Events rail shows its event rate and integrity
  exception counts, which were never rendered.
- Rust transfer providers report their frames and wire bytes, and Rust
  downloads record one transfer duration instead of two. Streamed TypeScript
  downloads record their duration.

- `trellis add` and `trellis rm` no longer reject their own new lockfile: the
  root package's distribution digest hashed the old manifest.
- A dependency that relies on `default-registry` no longer panics the CLI.
- Generated Rust models keep an explicit `null` in an optional nullable field
  (`Some(Nullable::Null)`) distinct from an omitted one, and box recursion that
  passes through a type alias instead of producing a type of infinite size.
- `trellis init config` rejects a generated CA directory that overlaps the
  bundle, after resolving symlinks and `..`, so the CA key is never mounted
  with the bundle.
- TLS hot reload checks a replacement certificate's expiry and hostname, as
  startup does, and keeps serving the last good certificate otherwise.
- A Rust Operation handle that could not read its authoritative state retires
  for good: no later progress, complete, cancel, signal read or signal
  acknowledgement writes, even if storage recovers within the lease.
- A Rust stream upload's receive capacity stays reserved until the handler's
  reader is dropped.
- The Jobs projector projects only events their publisher's queue owns, and
  counts rejected and unparsable events toward its processed horizon, so a
  rejected event at the stream's tail no longer makes key lookups time out.
- API acceptance applies the platform guard to bundled role edits.
- Packaged TypeScript declarations type-check under `nodenext` module
  resolution.
- A TypeScript download whose source never finishes cancelling no longer holds
  provider or service shutdown.
- The Console returns to the protected page after sign-in recovery that passes
  through the authorization server, ignores a late reply to an earlier Users
  search, and keeps the Users pager on a later page that shows no rows.

## [0.100.0-rc.3] - 2026-10-21

### Added

- Revision 7 OAuth authorization for browser and native applications, including
  Authorization Code with PKCE, Device Code, DPoP-bound credentials, explicit
  capability consent, and client metadata discovery. Public discovery supports
  first contact from previously unknown browser origins.
- Administrator-owned issuer rotation with durable successor-key custody,
  authenticated trust-chain recovery, and idempotent replay. Successor keys live
  on private writable persistent storage separately from read-only configuration
  and the OAuth credential-encryption key.
- Capability-gated user directory profiles, owner-managed profile edits with
  independent revision checks, linked-provider profile provenance, and cached,
  sanitized avatars. Browser avatar delivery uses expiring image references
  instead of exposing upstream image requests or credentials.
- Console manages user profiles, local sign-in names, sign-in security, and
  application-scoped access grants inline. Grant revision conflicts preserve the
  draft while loading the latest version for renewed review.
- Operation starts can select a deployment and caller-chosen invocation ID.
  Missing targets do not fall back to a different deployment; exact-owner replay
  preserves durable acceptance without automatically retransmitting starts.
- Operations can reserve a caller-selected invocation with cancellation already
  requested. Cancellation survives replay and owner replacement, and cleanup
  must succeed before the operation becomes terminal.
- TypeScript and Rust connections automatically adopt newly approved authority
  on an exactly verified physical connection. Safe work already in progress
  remains on its original connection; provider and framework intake moves to the
  new connection, and unused connections close automatically. Renewing unchanged
  transport authority does not replace a healthy connection. The explicit
  transport-refresh APIs, upgrade notification, and upgrade-required errors have
  been removed.

### Fixed

- Rust and TypeScript share Operation persistence for same-deployment takeover,
  checkpoints, signals, cancellation, and committed uploads. Unfinished upload
  locators and exact logical file metadata survive unrelated control writes.
- RPC and Live-opening queue groups agree across Rust and TypeScript providers,
  preventing one publication from executing once per SDK implementation.
- Profile updates use their own compare-and-swap revision; lifecycle-only account
  changes do not overwrite newer owner profile edits. Self-account access has an
  explicit consent capability independently of directory access.
- Finite RPC success and declared-error replies remain verifiable after their
  accepted opening expires. Rust typed and explicit-ack Event consumers verify
  publishers, including retained publications under historical authority.
- Native and browser recovery preserves credential custody through issuer
  rotation, attachment replacement, and missed retirement. Recovery survives
  early retry timers and cancelled renewal, without authorizing expired contexts
  or retrying potentially executed requests.
- Credential close joins custody disposal; Rust credential leases explicitly
  release file locks even when another process inherited a descriptor.
- Fresh application leases require current authorization and revocation coverage;
  private renewal can recover authority while application use remains fenced.
- Identical deployment reapplication and disable/re-enable preserve valid resource
  evidence and retained data. Missing previously committed infrastructure fails
  closed rather than silently recreating empty storage; resource destruction
  remains an explicit authorized administrative action.
- Passwordless protected administrators receive a fresh one-time setup URL on
  each startup until a password is installed; restarts preserve installed
  passwords and do not emit another setup URL.
- Packaged CLI generation no longer depends on its producer checkout. Clean demo
  builds, source-free Rust consumers, non-root read-only images, managed broker
  shutdown, and real TLS deployments are exercised by acceptance checks.
- Canonical API publication validates the built-in package lock during normal
  installation and accepts GHCR's empty final tag-pagination response.
- Concurrent process-testkit startup waits for the broker's actual NATS greeting,
  rather than treating an inherited reservation listener as a ready broker.
- Exact grant approvals retain pending resource permissions while issuance uses
  only available permissions and keeps required-resource readiness retryable.
- Correcting grant-draft expiry or permission errors allows review and saving
  again without bypassing conflict or unknown-result recovery.
- Account-flow creation rechecks caller authorization inside its transaction,
  and successful user updates replay lost-response retries without another edit.
- Native Operation handlers can finish fenced cleanup after lease loss without
  deadlocking on pending control mutations.
- Hard-security revocations retain caller-provided reasons in connection events
  when transport-policy reevaluation is already in flight.
- TypeScript job updates encode and decode through their generated codecs, so
  nested `int64` and bytes values round-trip through the typed update channel.
- Authorization revocation coverage follows transport changes without discarding
  healthy cached authority. Fresh application traffic cannot proceed while its
  own authorization is unusable; bounded acquisitions can resume after verified
  coverage recovery, while immediate acquisitions report unavailability. Watch
  loss and revocation remain fail-closed during replacement setup.
- Built-in authenticated provider routes recover after native transport outages
  instead of terminating the Platform subsystem when old subscriptions end.
  Their connections close at runtime shutdown even when child tasks retain
  client references.
- Jobs and durable event intake retain each delivered attempt's receiving
  connection through disposition, preserve bounded capacity across handoff, and
  continue after the baseline connection closes. Jobs keep broker reservations
  alive during pre-handler checks. Worker and service health heartbeats follow
  the logical connection.
- Service shutdown settles admitted Operation control requests before draining
  NATS and stops waiting when its transport is lost, preventing cancellation
  failures and shutdown hangs. Operation observations close with their caller
  connection.
- Concurrent service bootstraps verify immutable package evidence outside the
  authorization SQLite writer lock and reuse verified compilation, avoiding
  redundant IDL work while preserving transactional evidence acceptance.
- TypeScript service handlers now share the flat, contract-aware
  `ServiceHandlerClient`, including Job and Live callbacks. Selected event
  subscriptions and prepared publishers retain their generated types, and
  handler clients expose availability and transfer utilities while preserving
  live resource bindings and automatic transport adoption.
- Proactive service/device authorization refresh no longer fails silently on a
  fractional-second `serverNow`, and live credit/pulse/end-ack controls are no
  longer bounded by the 15-second opening reservation, so retained Live sessions
  keep flowing instead of stalling on their credit window.
- Applying a changed contract to an active deployment no longer requires a
  disable/apply/enable cycle. A deployment remaining active is not a conflict,
  and the installed participant revision changing is no longer by itself a
  revocation condition: every retained authorization context is compared against
  the participant revision it was issued under and is revoked only when the
  replacement no longer covers its exact effective authority, including
  provider-derived transport ability. Additive changes therefore leave live
  connections attached, only connections that actually lose authority are
  disconnected, and deployment-wide disable/remove terminates native connections
  from authoritative live presence rather than the removed session-runtime
  binding lookup.

### Changed

- This prerelease is a breaking authentication and persistence cutover. Retired
  pre-OAuth bootstrap, browser-bind, proof-building, and context-refresh APIs are
  removed without compatibility endpoints. Use fresh development/test databases
  for the new schema; no automatic database or Operation-record migration is
  provided, and existing installations are not deleted or rewritten.
- Provisioned services and devices authenticate using their identity seed;
  interactive applications use OAuth. NATS admission binds a fresh session NKey
  to signed installation/account authority, and application messages carry
  verified authorization-context references and proofs.
- Standalone Live and Transfer use Trellis wire v1 independently of authored
  application API majors. Live v1 supports concurrent application API majors
  without cross-major routing or compatibility aliases.
- Public Rust distribution consists of `trellis-rs`, `trellis-protocol`,
  `trellis-models`, and `trellis-testkit`. Server/compiler implementation crates
  remain private. Frozen built-in model bundles are independently versioned;
  generated consumers share exact model types and can upgrade the SDK without
  regenerating an unchanged model snapshot. Consumer builds do not require the
  Trellis compiler or a repository checkout.
- The Rust testkit owns production CLI/server and NATS processes rather than
  embedding the runtime. It retains the broker through server restarts, verifies
  cached release archives, and supports explicit offline executable inputs.
- TypeScript native OAuth defaults to process-local custody without SQLite or a
  credential directory. Retain `MemoryNativeOAuthCustody` for same-process
  reconnects, or supply an application-owned custody adapter for persistent
  login. Rust CLI file custody and browser IndexedDB custody are unchanged.
- TypeScript tooling, tests, demos, and benchmark consumers use Node 24 and npm;
  npm is the only JavaScript publication target.
- Split runtime roles use authenticated resource-binding queries rather than
  reading another role's database or signing secrets. Deployment configuration
  separates application and OAuth listeners, installation identity, persistent
  provider identity, and independent OAuth encryption custody.
- Refreshing renewable Trellis authorization no longer restarts a healthy NATS
  connection. An identity-preserving refresh retains the new context in place
  and keeps the physical attachment; additional transport authority is adopted
  automatically without interrupting safe work, and removed admitted authority
  is enforced by a server-directed disconnection of the exact physical
  attachment. Open contexts now bind their exact compiled transport policy, and
  the admitted NATS user claim is bounded only by genuine underlying
  authorization deadlines rather than a periodic user-JWT lifetime. Active
  connection presence is retained until the broker confirms the attachment is
  gone.
- Removed the obsolete periodic admitted-user NATS JWT lifetime and the active
  connection-presence maximum age derived from it. Browser flow, OAuth, and
  auth-pending TTLs are unchanged.
- Rust generated model types round-trip unknown own fields through a flattened
  `extra` map. This matches the open-model behavior of the generated TypeScript
  codecs, so additively extended payloads survive a decode/encode in both
  languages.
- The TypeScript live integration suite runs through one self-contained task
  (`npm run test:integration`). It stages the Rust executables it needs and
  relies on the pinned NATS auto-download, so local development and CI run the
  same command without presetting environment variables and the tests never
  compile Rust while they run.

## [0.100.0-rc.2] - 2026-09-24

### Added

- Added the publishable `trellis-testkit` Rust crate: an out-of-process harness
  that starts the released `trellis`/`trellis-server` executables in a private
  sandbox, selects its loopback ports automatically, and exposes real
  bootstrap/login/consent/provisioning helpers for external service and
  app/agent integration tests. It depends only on the published `trellis-rs`
  facade plus a projected copy of the generated administration API.
- Added an optional `[http] bind_address` runtime configuration so the HTTP
  listener can bind a specific address; omitting it preserves the existing
  unspecified IPv4 default.
- Added `AgentLoginChallenge::complete_session`, a storage-free login completion
  that binds a session without writing the default session store and does not
  require administrator privilege. Existing `complete` retains its persistence
  and administrator checks.
- Added `trellis_url()` accessors on `TestServiceIdentity` and
  `TestClientIdentity`.
- `trellis generate` now emits an explicitly configured `[generate.rust]` or
  `[generate.typescript]` target even when the project root has no matching
  toolchain file, so a TypeScript app participant can emit a Rust projection for
  a Rust test harness (and vice versa). With no target configured, a single
  detected language still defaults to `trellis`, and multiple targets still
  require explicit outputs.
- Added `trellis_testkit::remove_retained_workdirs` to reclaim stale
  harness-owned sandboxes left by aborted or killed runs. It removes only
  directories carrying this harness's ownership marker, and an age gate leaves
  currently running sandboxes alone.

### Fixed

- Quoted host-local NATS configuration paths so JetStream store and JWT resolver
  directories containing spaces, quotes, or backslashes render safely.

### Documentation

- Documented the external Rust live-testing workflow and the intentional set of
  publishable Trellis crates (`trellis-rs`, `trellis-protocol`,
  `trellis-testkit`).

## [0.100.0-rc.1] - 2026-09-23

### Added

- Prepared Trellis 2.0 for its first `0.100.x` release under OATS Center
  stewardship, with native Trellis IDL authoring guidance and joint OATS/Qlever
  contribution credit.
- Added deployment-owned authorization trust initialization and direct-key
  issuer rotation, strict startup validation, generation rollback floors, and
  immutable NATS KV manifest/context history.
- Added snapshot-bound, issuer-signed authorization-context issuance and refresh
  to browser, client, service, and device bootstrap. Rust, TypeScript, WASM, and
  Svelte clients verify/cache contexts and refresh before expiry.
- Added context-bound NATS admission. Auth Callout selects a published context
  by digest, requires NKey/session-key equality, compiles transport permissions
  directly from signed grants and current bindings, and bounds transport JWTs by
  context expiry.
- Added additive V1003 SQLite trust/context state, transactional revocation
  coupling for authorization-relevant mutations, durable revocation publication,
  startup repair, expiry/cleanup janitor, and `trellis-server check` validation
  of config, connectivity, migrations, trust, and registries.
- Added durable complete client trust floors with atomic browser and native
  persistence, Rust/WASM-authoritative TypeScript verification, deterministic
  client-computed refresh scheduling, and registry publication visibility
  checks.
- Added the dedicated `trellis-server` process with explicit user/system
  profiles and opt-in managed local NATS from `PATH`, an exact binary path, or
  the pinned checksum-verified download. Managed NATS ports can be selected for
  parallel local instances. Plain startup uses configured external NATS; the
  `trellis` CLI no longer owns server lifecycle.
- Added trusted login-portal authority policy keyed by portal and participant,
  including recursive capability-group macros, verified OIDC role mappings,
  trusted local registration, atomic provenance, automatic authority
  convergence, and live multi-connection session recovery after policy
  reduction, revocation, restoration, or expansion.
- Added native Trellis source packages for the platform-owned Auth, Core,
  Events, Health, Jobs, and State APIs, with generated TypeScript and Rust
  clients, provider descriptors, semantic permissions, and cursor paging.
- Added Core-owned State, KV, Store, Consumer, and Job Queue resource
  reconciliation, generated client handles, durable file transfer, and
  approval-bound device companion activation.
- Added repository-backed Operations with restart and replica recovery, plus
  Events-owned signed history, Consumer delivery reporting, dead-letter replay,
  and Jobs-owned retry and exhaustion handling.

### Changed

- Made the Rust workspace the repository root and moved current source,
  generated packages, container builds, and release publication to
  `OATS-Center/trellis` and `@oatscenter/*` identities.
- Replaced repository prepare/watch and producer-published generated SDK
  workflows with project-local `trellis.toml`, committed `trellis.lock`,
  lock-stable `trellis install`, consumer-local generated TypeScript and Rust
  packages, and canonical API-only OCI publication.
- Replaced the obsolete TypeScript Trellis runtime image with the Rust
  `trellis-server` image and removed the withdrawn TypeScript runtime source and
  release path.
- Replaced `eventlog-runtime` and handwritten platform contract surfaces with
  `events-runtime` and generated native built-in API packages.

- Local bootstrap now creates an offline authorization root and online issuer;
  runtime configuration never references the root seed.
- Ordinary request and event validation now resolves signed contexts locally by
  digest and uses generated receiver-owned permission metadata.
- Authorization-context restore, install, clear, trust reset, and floor advance
  now mutate durable and process-local state through one coherent update gate.
- Clarified that the deny-all bootstrap JWT is route-selection material bounded
  by session/authority/delegation/context state and a configurable lifetime cap;
  proof-bound context refresh renews and atomically installs it.
- Made public Trellis wire DTO and generated client decoding additively tolerant
  by default while retaining strict signed canonical objects, runtime config,
  authored source artifacts, and intentional internal persistence boundaries.
- Increased local-bootstrap NATS authorization timeout to 30 seconds and apply
  Trellis connection timeouts to initial client dials so the full fail-closed
  admission pipeline remains reliable under concurrent live validation.
- Aligned generated local and runtime-owner lease defaults to 30 seconds with
  5-second renewals so concurrent builds do not evict a healthy server.
- Derived runtime convergence and `trellis-server check` requirements from the
  selected runtime mode. Removed obsolete public infrastructure apply/check
  commands; `trellis infra` now contains only offline trust artifact tooling.
- Kept TypeScript cryptography Rust/WASM-authoritative while supporting
  own-context persistence/refresh/reconnect and the same minimal connected
  registry watch state for TypeScript service providers.
- Require Platform, Jobs, Health, and Event Log to use separate SQLite files;
  runtime config rejects shared subsystem paths and local bootstrap provisions
  one file per subsystem.
- Made the normal `Check` workflow the sole correctness gate, including
  generated freshness and the shared live matrix. Release now verifies only
  metadata, packages, archives, images, and publication inputs from a green
  `main` base.
- The final self-hosted `Check` baseline is approximately 26 minutes. The
  prebuilt live bundle takes 3m57s and Auth is the remaining critical live slice
  at 19m31s; every other semantic live slice completes in under 8 minutes.
- Replaced positional Rust user-session, proof, event, generator, listener, and
  test-fixture APIs with cohesive inputs; Jobs event constructors now live under
  `jobs::events`.
- Removed the obsolete generic `cargo xtask release lane` and `release verify`
  commands in favor of direct package-specific release checks.
- TypeScript provider caches now retain bounded opaque Rust/WASM
  verified-context handles, avoiding repeated trust-chain JSON parsing and
  verification on request and event hot paths.
- Live integration test harnesses no longer require Podman or Docker; they spawn
  the pinned nats-server binary directly. Trellis OCI images bake the pinned
  nats-server during image build instead of downloading it at container runtime.

### Fixed

- Included installed protocol-WASM output in the JSR package.
- Made trust startup monotonic across configured files, SQLite, immutable NATS
  KV history, and the CAS-protected current pointer, including atomic
  removed-issuer context revocation and `trellis-server check` reporting for
  every required store, stream, bucket, trust floor, and credential.
- Added proof-bound nullable context recovery, midpoint server-clock correction,
  renewed route-JWT expiry tracking, atomic client persistence, same-digest
  rescheduling, transactional two-context overlap, and strict revocation
  records.
- Made the Rust validator cache establish watches and consume their initial
  state before Auth Callout starts, recreate them after connection/watch
  failure, resolve exact immutable trust/context records lazily, expose cache
  health, and record admitted context digest in connection presence.
- Defined context size limits uniformly as canonical complete signed-context
  JSON UTF-8 bytes and restored semantic subsystem-parallel TypeScript and Rust
  integration gates.
- Made authorization-context revocation observation monotonic and reconnect
  recovery adopt refreshed dynamic NATS credentials without browser
  reauthentication.

## [0.11.0] - 2026-07-23

### Public Breaking Changes

- Replaced contract-manifest authority at runtime with canonical
  `trellis.api.v1` and `trellis.participant.v1` artifacts, exact participant
  bindings, protocol-derived subjects, and materialized `GrantSet` permissions.
- Moved browser auth, service and device bootstrap, session lifecycle,
  authorization reconciliation, NATS Auth Callout, Auth RPC, and connection
  revocation into the Rust platform runtime. Removed the TypeScript auth owner,
  sentinel credentials, mutable capability groups, grant overrides, and
  `Trellis.Bindings.Get` compatibility surfaces.
- Replaced legacy concatenated bootstrap signatures with purpose-separated,
  canonical session proofs and nonce-bound NATS connection authentication.
  Service, browser, device, CLI, TypeScript, Rust, and WASM clients now use one
  session-key proof protocol.

### Added

- Added protocol-owned API and participant artifact parsing, semantic digests,
  compatibility checks, participant resolution, permission atoms, authority
  needs, proposals, and cross-language contract-to-protocol compilation.
- Added Rust authorization storage and reconciliation with versioned desired and
  materialized authority, entity-owned runtime evidence, effective expiry,
  dependency and resource evidence, deterministic outbox actions, and matching
  in-memory and SQLite repository conformance.
- Added the Rust auth HTTP surface for first-administrator bootstrap, local and
  OIDC browser flows, service and device provisioning, activation review,
  password and identity workflows, portal policy, and unified session creation.
- Added NATS Auth Callout admission with XKey transport, deny-all bootstrap
  credentials, nonce and session-proof verification, replay protection,
  deterministic transport-permission compilation, bounded response authority,
  connection presence, and durable kick intents.
- Added source-owned Auth API, runtime participant, and administration
  participant artifacts; generated TypeScript and Rust SDKs; shared Rust/WASM/
  TypeScript session-proof vectors; and an embedded reproducible Svelte login
  portal.

### Changed

- Made deployment-authority planning one stable lineage per deployment and
  participant, with pending-only semantic deduplication, preserved terminal
  history, deterministic expiry, and initial-plan visibility before acceptance.
- Made server-owned browser consent immutable across flow transitions.
- Updated TypeScript and Rust clients, CLI commands, test harnesses, deployment
  examples, local bootstrap, generated package metadata, documentation, and LLM
  guidance for the Rust-owned, sentinel-free TOML runtime configuration.
- Updated integration infrastructure to provision isolated NATS resources,
  compile protocol artifacts in both languages, run supported suites in
  parallel, and retain explicit deferred coverage for State and Jobs
  administration owners.

### Fixed

- Preserved the accepted Milestone 7 migration byte-for-byte and moved M8 schema
  evolution into a populated, repeatable V1002 upgrade. Added exact
  grant-derived resource/request/event authorization and stable redacted public
  errors.
- Made browser consent server-owned, bound OIDC callbacks to browser possession
  and current portal registration policy, stabilized first-admin restart and
  federated completion, and added explicit first-admin token rotation.
- Unified service/device artifact presentation with compatibility-aware semantic
  authority proposals, preserved optional authority, and made bootstrap replay
  revalidate current issuance before signing fresh credentials.
- Fixed cross-language artifact digest normalization, generated action source
  portability, operation-transfer metadata, feed and reply-inbox subjects,
  JetStream discovery permissions, resource evidence projection, durable
  operation reconnect identity, and operation watch readiness.
- Fixed native and browser NATS nonce-signature encoding interoperability,
  bootstrap proof hashing and clock correction, transient session-validation
  retries, request-proof replay rejection, device activation gating, authority
  expiry staleness, and session-bound reconnect behavior.

## [0.11.0-rc.8] - 2026-07-13

### Fixed

- Made the published control-plane package consume built-in contract manifests
  through the Trellis SDK package exports so JSR can build its self-contained
  module graph.
- Deferred `trellis-svelte` JSR validation until its matching Trellis runtime
  version has been published, preserving ordered clean-break publication.

## [0.11.0-rc.7] - 2026-07-13

### Public Breaking Changes

- Replaced TypeScript owner SDK runtime packages with vocabulary-only generated
  packages and participant-contract-derived caller/provider facades. Removed the
  old generated `api`, `client`, and `contract` surfaces, implicit contract
  uses, low-level connection constructors, and direct binding/resource
  bootstrap.
- Changed TypeScript participant contracts to select explicit RPC, event,
  operation, feed, state, KV, store, and Jobs descriptors. Generated action
  names, handler registration types, and connected runtime access now derive
  only from those selections.
- Replaced runnable Rust owner SDKs and generic runtime clients with
  vocabulary-only owner SDK crates plus materialized, contract-filtered
  participant facades for services, apps, devices, and agents.
- Removed public raw-transport and compatibility surfaces from normal service
  code, including Rust `TrellisClient`, raw NATS/binding access, owner
  `connect_service(...)`, and the `trellis-auth`, `trellis-client`,
  `trellis-service`, and `trellis-service-runtime` compatibility crates.
- Split event consumption into typed live caller subscriptions and generated,
  Trellis-provisioned durable service groups. Service code no longer chooses
  durable consumer names or combines live and durable options in one API.
- Changed public contract object schemas to be open by default. Contracts must
  now set `additionalProperties: false` explicitly when unknown fields are a
  security-sensitive validation error.

### Added

- Added signed event proofs, `Auth.Events.Validate`, and retained publisher
  session history so consumers can verify historical provenance after ordinary
  session expiry or closure.
- Added the optional Rust Event Log service, generated TypeScript and Rust Event
  Log SDKs, and a Console Events workspace for persisted envelopes, publisher
  verification, integrity exceptions, metrics, and durable-consumer health.
- Added a Rust-owned Health heartbeat projection with latest instance state,
  status intervals, five-minute metrics, replay recovery, snapshot/watch APIs,
  and runtime failure supervision.
- Added typed live updates for Jobs, operations, feeds, and event listeners,
  including ordered operation signals and durable operation resume behavior.
- Added Jobs trigger, parent/root lineage, active wait evidence, worker-presence
  projection, job-type metrics, error fingerprints, and related-job inspection.
- Added generated Rust service resource, state, Jobs, event-consumer, operation
  provider, typed publisher, prepared-event, and transfer facades backed by
  bootstrap-resolved bindings and an opaque generated-code ABI.
- Added typed declared RPC and operation errors, provider/caller wire-schema
  validation, safe templated-event subject resolution, nullable tri-state
  support, tagged object unions, and deterministic generation diagnostics.
- Added portable prepare-time Rust owner/participant crates with relative Cargo
  dependencies, embedded contract metadata, compile fixtures for every
  participant kind and enforced Rustdoc coverage.

### Changed

- Updated the Console Jobs workspace around a job-type health matrix, scoped
  throughput and latency charts, execution-story timelines, attempt details,
  lineage, wait edges, related jobs, worker state, and structured Trellis
  errors.
- Updated deployment authority acceptance to commit desired state and return
  while physical reconciliation continues in the background. The Console plan
  workspace now surfaces structured schema/capability/resource breakage and
  keeps the decision action visible during long reviews.
- Updated Health, Jobs, and Event Log ownership so their server-side projection
  and RPC/feed implementations run in Rust behind purpose-scoped runtime ports.
- Updated first-party Rust services, tests, CLI code, and demos to consume
  generated participant facades and generated types directly. Generated service
  runtimes now supervise authenticated handlers, durable listeners, and Jobs
  workers as one lifecycle.
- Moved Jobs and Event Log raw transport needs behind purpose-scoped Trellis
  runtimes; production services no longer borrow NATS from authenticated
  sessions.

### Fixed

- Fixed keyed Jobs queues so processing failures request redelivery, release
  active slots best-effort, keep worker loops alive, and initialize distributed
  key coordination through generated service facades.
- Fixed event subject templates to resolve payload pointers consistently across
  TypeScript and Rust, including zero values, safe-integer enforcement, and
  canonical token escaping.
- Fixed generated event, feed, RPC, operation, and signal payload validation and
  preserved typed declared error data at caller/provider boundaries.
- Fixed deployment authority planning so contributed provided surfaces and safe
  resource changes reconcile materialized permissions, while new grants and
  strict migrations still require approval.
- Fixed Rust service bootstrap to wait for pending deployment authority by
  default, matching TypeScript while retaining an optional overall deadline.
- Fixed generated Rust worker heartbeat identity so Jobs worker presence
  projects correctly.
- Fixed untagged generated Rust object unions so more-specific branches decode
  before open broad branches and do not discard fields.
- Fixed physical resource reconciliation so deleting already-absent streams,
  stores, buckets, or consumers is idempotent.

## [0.11.0-rc.6] - 2026-07-08

### Public Breaking Changes

- Removed the service-hosted Health RPC surfaces from TypeScript and Rust
  service facades. Health remains a Trellis-owned heartbeat/event surface rather
  than a caller-invoked service RPC surface.

### Added

- Added `Jobs.Metrics` and Console job-type diagnostics with health matrix rows,
  scoped throughput/latency charts, queue wait/runtime aggregates, worker
  counts, and error fingerprints.
- Added schema-aware deployment authority plan diffs, structured breaking-change
  records, superseded plan state, and Console rendering for capability, schema,
  resource, surface, docs, and contract-use changes.
- Added browser smoke coverage for login portal session refresh, signed logout,
  consent denial, credential failures, account-link/password flows, and device
  activation outcomes.

### Changed

- Updated deployment authority approval policy so safe updates auto-apply during
  service bootstrap, new capability grants and resource aliases require pending
  approval, strict same-contract migrations require approval, and `mutable-dev`
  records and auto-accepts migrations.
- Updated Jobs worker identity and presence handling so runtime worker subjects
  use the logical service identifier consistently across TypeScript and Rust.
- Updated the Console job detail view with denser operational status, timeline,
  attempt, lineage, related-job, and JSON payload inspection surfaces.
- Updated service-author LLM guidance and design docs for the current Jobs,
  authority, resources, and service-runtime behavior.

### Fixed

- Fixed Console authority-plan state typing to recognize superseded plans.
- Fixed Jobs admin projections so each independent Rust `service-jobs`
  projection uses its own durable consumer instead of sharing stream delivery
  with other projections.
- Fixed Rust Jobs admin cancellation so cancelling an already-terminal job
  returns the current terminal job instead of surfacing an invalid error
  payload.
- Fixed TypeScript jobs so retryable handler failures publish `dead` once the
  job reaches `maxDeliver`.
- Fixed Rust jobs workers so per-message processing or terminal cleanup errors
  request redelivery, best-effort release keyed active slots, and keep the queue
  worker running.
- Fixed device activation UI state so pending operation progress is loaded from
  the current operation snapshot before watching for future events.

## [0.11.0-rc.5] - 2026-07-04

### Public Breaking Changes

- Replaced the Jobs admin list/detail RPCs with the workbench-oriented
  `Jobs.Query` and `Jobs.Inspect` RPCs. Generated TypeScript and Rust Jobs SDKs
  no longer expose `Jobs.List` or `Jobs.Get`.

### Added

- Added the Jobs admin workbench API with filtered/sorted/grouped job queries,
  single-job inspection, keyed-concurrency lookup, live invalidation feed,
  structured error details, trigger/lineage metadata, related jobs, and admin
  action reasons.
- Added Jobs admin Console pages backed by `Jobs.Query`, `Jobs.Inspect`, and
  `Jobs.Watch`, including queue stats, grouping, detail timeline, related jobs,
  and cancel/retry/DLQ actions.
- Added live TypeScript and Rust coverage for the new Jobs admin workbench API,
  terminal job inspection, keyed queue policies, retry-to-dead projection,
  worker presence, and control-plane Jobs admin registration.
- Added live release-gate coverage for account-flow OAuth callbacks, operation
  callback/resume behavior, state conflict and corrupt-entry handling, catalog
  resource binding projection, and login portal browser smoke behavior.

### Fixed

- Fixed state admin deletion so malformed backing state entries can be removed
  without first deserializing the corrupt value.
- Fixed local HTTP OAuth/OIDC account-flow callback handling for provider
  errors, provider mismatch, and successful account linking.

## [0.11.0-rc.4] - 2026-07-03

### Public Breaking Changes

- Removed raw transport escape hatches from TypeScript and Rust runtime,
  service, and client facades so service authors use generated clients,
  `TrellisService.connect(...)` handles, and resource APIs instead of hand-built
  NATS clients, subjects, or envelopes.

### Added

- Added the `Auth.Users.Resolve` RPC, generated TypeScript and Rust client
  surfaces, and control-plane handling so callers can resolve explicit user IDs
  to display labels without browsing the full user directory.
- Added Jobs retry, cancellation, queue-full, dead-letter, stale-worker, and
  max-deliveries advisory coverage across the shared test matrix, TypeScript
  integration suite, Rust integration suite, and Rust Jobs admin service tests.
- Added live TypeScript and Rust acceptance coverage for auth grant overrides,
  identity-grant revocation, portal route and built-in portal guardrails,
  capability groups and last-admin checks, user/identity admin pages, authority
  plan acceptance validation, device activation proof and review scoping, state
  migration-required responses, TTL expiry, and unsafe service-deployment
  removal.

### Changed

- Updated service-author guidance templates to use `<version-tag>` with the
  leading `v`, current `v0.11.0-rc.3` examples, and transport-neutral Rust
  guidance.
- Updated the integration runner to support explicit case selection and matrix
  coverage used by the new JS Jobs and auth/device/state/control-plane cases.

### Fixed

- Fixed local Console login recovery so stale or missing browser session data
  redirects through a fresh auth request instead of leaving users stranded on
  the login page.
- Fixed deployment-authority migration acceptance so plans can remove obsolete
  dependency or provided-surface authority state, and fixed the Console
  authority plans page to use the current `count` response and pending default
  filter.
- Fixed device-review authorization so deployment-scoped
  `trellis.auth::device.review.*` capabilities satisfy review RPCs, delegated
  sessions preserve those scoped capabilities, and connect-info failures return
  stable HTTP status/reason mappings.
- Fixed deployment-grant sessions so reconnect and principal refresh do not drop
  sessions that were intentionally bound without direct user capabilities.
- Fixed auth start-request signature payload canonicalization for JSON contract
  and context presentations.
- Fixed Jobs admin advisory projection parsing and exposed the small parser and
  mapping helpers needed by Rust/TypeScript parity tests.

## [0.11.0-rc.3] - 2026-06-30

### Fixed

- Fixed Trellis SQL outbox migrations so 0.10 SQLite/Postgres outbox tables with
  `event` columns upgrade to the 0.11 `kind`/`name`/`outcome` schema without
  downstream hand patches.

## [0.11.0-rc.2] - 2026-06-29

### Fixed

- Fixed the bootstrap invalid-signature integration test so it corrupts signed
  bytes deterministically instead of changing unused base64url padding bits.
- Fixed Cargo publishing for the public `trellis-contracts` and `trellis-rs`
  crates.

## [0.11.0-rc.1] - 2026-06-28

### Public Breaking Changes

- Split Trellis event runtime metadata from event bodies. Generated SDK event
  body types are now body-only, TypeScript handlers read event id/time from
  listener context or `TrellisEventMessage`, and Rust prepared events use
  `headers`, `event_id`, and `event_time` instead of the old message/header
  helpers.
- Changed caller-owned SQL outbox/inbox storage schemas for the event metadata
  split. Outbox tables now store `headers`, `event_id`, and `event_time`, and
  inbox storage tracks `trellis_inbox_events(event_id)` instead of
  `trellis_inbox_messages(message_id)`.
- Changed Jobs runtime and generated SDK APIs for keyed concurrency. `JobQueue`
  implementations now need `submit(...)`, job results can report not-enqueued
  outcomes, job states and event/process enums include keyed-concurrency
  terminal states, and job/job-binding records include concurrency and
  queue-policy metadata.
- Changed the Rust `trellis-jobs` crate from a thin `trellis-rs::jobs::*`
  re-export into an owning jobs crate, so downstream code that mixed nominal
  `trellis_jobs::*` and `trellis_rs::jobs::*` types may need to standardize on
  one import path.
- Changed the public deployment authority protocol so proposal and desired-state
  `needs` are grouped by `contracts`, `surfaces`, `capabilities`, and
  `resources`, and materialized authority `grants` are grouped by
  `capabilities`, `surfaces`, and `nats`. The TypeScript
  `DeploymentAuthorityNeed` union was replaced by `DeploymentAuthorityNeeds` and
  family-specific need types.
- Renamed the runnable Trellis control-plane service JSR package from
  `@oatscenter/trellis-service-trellis` to `@oatscenter/trellis-control-plane`
  and now publishes it directly from `js/services/trellis` instead of a
  generated staged package tree.
- Changed `TrellisTestRuntime.start(...)` so callers must provide an explicit
  `trellis.command`; removed the default Trellis runtime package resolution and
  the `trellis.binary` option.
- Changed TypeScript SQL outbox service APIs from manual repository/dispatcher
  wiring to `service.withSqlOutbox(...)` and handler-injected
  `outbox.transaction(...)`.
- Moved durable SQL event enqueue from direct
  `SqlOutboxRepository.enqueue(prepared)` service-author usage to
  transaction-scoped typed `event.*.*.enqueue(...)` inside
  `outbox.transaction(...)`.
- Changed Trellis SQL outbox/inbox helper-table schema ownership. Trellis now
  owns versioned migration artifacts; services own migration execution, database
  lifecycle, table names, and transaction boundaries.
- Changed Drizzle outbox guidance. `createDrizzleSqlExecutor(...)` remains an
  advanced helper, but the main service-author flow is generic
  `withSqlOutbox(...)`; direct `withSqlOutbox({ drizzle })` sugar is deferred
  and not exposed.
- TypeScript extracted service handlers now use concrete handler aliases from
  the generated SDK after running `trellis install`.
- Removed handler dependency injection from Trellis runtime internals and
  generated service surfaces in favor of concrete generated handler aliases and
  runtime-owned handler context.

### Added

- Added keyed Jobs concurrency and queue-depth policy support for contract job
  queues, including TypeScript and Rust runtime APIs, generated SDK metadata,
  and the `Jobs.GetKey` admin RPC for key-specific job projection lookup.
- Added public TypeScript event metadata types, including `TrellisEventHeader`
  and `TrellisEventMessage`, for metadata-aware event handling after event
  bodies stopped carrying runtime headers.
- Added the TypeScript `@oatscenter/trellis/service/drizzle` helper for Drizzle
  SQL-backed outbox/inbox tables.
- Added the Deno-first `@oatscenter/trellis-testkit` JSR package for service
  boundary integration tests that need an isolated NATS/JetStream environment
  and a spawned Trellis control-plane process.
- Added the internal `@oatscenter/trellis/host/control-plane` export used by the
  Trellis control-plane service package to access runtime host primitives
  without repo-relative package imports.
- Added `service.withSqlOutbox(...)` for SQL outbox-backed service wrappers.
- Added handler-injected `outbox` for RPC, feed, operation, event-listener, and
  job handlers.
- Added transaction-scoped typed `event.*.*.enqueue(...)` for durable SQL event
  enqueue.
- Added `getSqlOutboxMigrations(...)` for Trellis-owned SQL outbox/inbox
  migration artifacts.
- Added Drizzle SQL transaction helper types and functions:
  `DrizzleSqlTransactionRunner`, `DrizzleSqlOutboxOptions`, and
  `runDrizzleSqlTransaction(...)`.
- Added Rust and TypeScript typed operation error handling, including generated
  operation error payload surfaces and preserved source operation descriptor
  types.
- Added JSON Schema runtime validation parity in Rust and
  `SchemaValidationError` UX metadata for schema validation failures.
- Added OpenTelemetry duration metrics for Trellis RPC, jobs, operations,
  events, feeds, transfers, auth, service lifecycle, and runtime helper paths.
- Added the Rust `trellis-runtime` and `trellis-bootstrap` crates, including the
  `trellis-server` runtime entrypoint, bootstrap config generation, runtime
  storage migrations, and subsystem scaffolds.
- Added generated Jobs admin service registration plus live projection RPC
  handlers for listing, reading, and cancelling jobs.
- Added live decoded event capture to `@oatscenter/trellis-testkit` through
  `TrellisTestRuntime.captureEvents(...)` and `TrellisTestEventCapture`, so
  integration tests can subscribe to selected contract events with normal
  Trellis authority and generated event facades.
- Added `@oatscenter/trellis-testkit` assertion helpers for RPC results,
  eventual RPC success, captured event presence and context, no-event windows,
  and terminal job and operation completion.
- Added expanded JS and Rust integration coverage for granular matrix cases,
  operations cancellation/signalling, event consumers, control-plane jobs admin,
  prepared events, outbox flows, state admin, and authority planning.
- Added service-repo integration helper surfaces and documentation updates for
  Trellis test harness workflows.
- Added live TypeScript and Rust auth integration coverage for bootstrap client
  branches, generated Auth session RPCs, request validation, session and
  connection metadata, and revoke/logout cleanup paths, replacing fake runtime
  unit coverage.
- Added narrow `trellis-testkit` live-runtime helpers for one-shot logout kick
  failures and raw auth connection-presence seeding.

### Changed

- Changed generated TypeScript service handler aliases into concrete generated
  SDK function aliases with an optional `TDeps` generic. Generated `client.ts`
  service registration surfaces consume those aliases directly, inline handlers
  still infer from `service.handle...`, and handler-side source
  `defineError(...)` instances are accepted when their serialized data matches
  the declared generated error data.
- Changed release verification and publishing so the Trellis control-plane
  service, `@oatscenter/trellis-testkit`, and direct JSR packages run through
  the normal release package set.
- Changed release retry and publish workflows so manual existing-tag retries can
  publish after successful release gates, publish jobs still run when unrelated
  dependencies are skipped, and internal JSR dependencies are rewritten to the
  release candidate version during release preparation.
- Updated release CI and image builds to Deno 2.8.2 so the Trellis image release
  gate uses the current runtime for Vite/Tailwind portal builds.
- Scoped release artifact matrix jobs to tagged release runs and fixed Rust
  integration test execution in release verification.
- Reworked JS integration execution around a shared test matrix and granular
  fixture selection, replacing the old client test matrix file and shared
  runtime protocol helpers.
- Changed TypeScript internal Trellis runtime hooks to thread bootstrap-resolved
  durable event consumer bindings without module-level mutable state.
- Changed contract digest normalization so TypeScript preserves operation error
  declarations consistently with Rust and the shared conformance vector.
- Preserved deployment compatibility mode while authority and runtime validation
  paths moved to the new live integration coverage.

### Fixed

- Fixed stale prior service offers during bootstrap and repeated browser auth
  handoffs/flow-id redirects.
- Fixed authority query and path handling bugs discovered after `0.10.22`.
- Fixed Rust TLS provider setup for reqwest/rustls and the Jobs service.
- Fixed release-managed versions back to `0.11.0` before cutting this release
  candidate.
- Fixed release bootstrap from clean checkouts so Rust workspace metadata no
  longer requires generated Cargo SDK packages before prepare runs.
- Fixed release gates for Trellis CLI artifact packaging, demo prepare locks,
  package test fakes, npm SDK smoke tests, Rust admin bootstrap integration, and
  publishable control-plane service imports and JSR dry-runs.
- Fixed duplicate workspace dependency metadata.
- Fixed generated operation handler typing, source operation descriptor typing,
  and generated SDK capability types.
- Fixed durable Rust service event consumers so handler errors NAK the delivered
  message and keep the shared pull loop alive for later redelivery.
- Fixed Jobs admin projection lookup to use an id index instead of scanning all
  projected jobs for `Jobs.Get` and `Jobs.Cancel`.
- Fixed Jobs admin `since` filtering and sorting to compare parsed timestamps
  instead of lexicographic date strings.
- Fixed Rust workspace lint configuration to use the supported `missing_docs`
  lint and keep new Rust runtime/bootstrap surfaces documented.
- Fixed bootstrap CLI reporting and `trellis init config --format json` output,
  while preserving structured `BootstrapError` diagnostics.
- Fixed `Auth.Sessions.Logout` cleanup ordering so durable session and
  connection records are removed before runtime access is kicked.
- Fixed `@oatscenter/trellis-testkit` assertion helpers so generated event
  captures from `TrellisTestRuntime.captureEvents(...)` and generated service
  job refs can be passed directly to `assertEventCaptured`,
  `assertEventsCaptured`, and `assertJobCompleted` without downstream casts,
  wrappers, or local adapters.
- Fixed `@oatscenter/trellis-testkit` live integration helpers so service
  approval and generated-client connection flows can run against the release
  candidate.

### Removed

- Removed the generated `js/services/trellis/jsr` service-package staging path
  and its `prepare:jsr` workflow.

## [0.10.22] - 2026-06-25

### Changed

- Split service-author AI guidance into shared, TypeScript-specific, and
  Rust-specific AGENTS templates so service repos can copy the smallest relevant
  guidance set.

## [0.10.21] - 2026-06-25

### Fixed

- Rebuilt and republished `@oatscenter/trellis` so the npm
  `@oatscenter/trellis/auth/browser` subpath includes `completeSessionLogout`,
  and added npm smoke coverage for that export.
- Fixed the Trellis service image build by freezing the login portal static
  build to `js/deno.lock` and using Deno 2.8.3 for the portal build stage.

## [0.10.20] - 2026-06-24

### Added

- Added the exported `CursorPageResponseSchema<TItem>` TypeBox return type for
  `CursorPageSchema(...)` so service contracts can name cursor-page response
  schemas cleanly.
- Added public API regression coverage for root contract helpers and retained
  auth, browser auth, device, service, and generated SDK subpath exports.

### Changed

- Clarified TypeScript package guidance so ordinary `define*Contract(...)`
  imports use the browser-safe `@oatscenter/trellis` root, with advanced
  contract tooling and runtime-specific helpers kept on explicit subpaths.
- Updated Trellis service, console, and demo TypeScript imports to use the
  browser-safe root for normal contract helpers and shared JSON/schema helpers.
- Updated demo workspace import maps and Vite aliases for the Trellis browser,
  device, service, and error subpaths used by the local examples.

## [0.10.19] - 2026-06-24

### Added

- Added signed HTTP browser logout for Trellis user sessions, including
  session-key logout proofs, validated post-logout return targets, optional
  OIDC/Auth0 provider logout redirects, browser logout helpers, Console sign-out
  integration, and service-author guidance updates.

### Changed

- Changed `Auth.Sessions.Logout` into terminal Trellis session revocation only;
  browser apps should use the signed HTTP logout helpers for provider logout
  instead of calling the active app connection RPC.

## [0.10.18] - 2026-06-22

### Changed

- Changed the public deployment authority protocol so proposal and desired-state
  `needs` are grouped by `contracts`, `surfaces`, `capabilities`, and
  `resources`, and materialized authority `grants` are grouped by
  `capabilities`, `surfaces`, and `nats`. The TypeScript
  `DeploymentAuthorityNeed` union was replaced by `DeploymentAuthorityNeeds` and
  family-specific need types.
- Added browser auth recovery classification helpers and Svelte provider hooks
  so browser apps can handle stale sessions, expired auth flows, and
  auth-required reconnects by restarting sign-in instead of showing terminal
  connection errors.

### Fixed

- Repaired stale or obsolete persisted materialized-authority projections
  through storage upgrade and reconciliation while preserving the rule that
  runtime permissions require current materialization.
- Fixed stale Trellis browser sessions and expired browser login flows across
  the Console, login portal, and Svelte provider surfaces so recoverable auth
  failures clear local session state, return users to sign-in, and avoid brief
  intermediate loading-card flicker during callback handoff.
- Fixed OAuth browser callbacks so flows with already-satisfied approval and
  capabilities redirect directly back to the app instead of forcing another
  login-portal approval step.
- Fixed login portal route management so disabled selectors can be reclaimed by
  a different portal, and Console route edits can update selector fields by
  replacing the old selector after the new route is saved.
- Fixed capability and authority displays by de-duplicating capability catalog
  entries, counting grouped materialized grants correctly in Console, and hiding
  raw capability keys from the login portal's primary insufficient-access copy
  when no capability metadata is available.

## [0.10.18-rc.1] - 2026-06-13

### Changed

- **Breaking:** Changed the public deployment authority protocol so proposal and
  desired-state `needs` are grouped by `contracts`, `surfaces`, `capabilities`,
  and `resources`, and materialized authority `grants` are grouped by
  `capabilities`, `surfaces`, and `nats`. The TypeScript
  `DeploymentAuthorityNeed` union was replaced by `DeploymentAuthorityNeeds` and
  family-specific need types.

### Fixed

- Repaired stale or obsolete persisted materialized-authority projections
  through storage upgrade and reconciliation while preserving the rule that
  runtime permissions require current materialization.

## [0.10.17] - 2026-06-12

### Fixed

- Fixed the `@oatscenter/trellis` npm root export so browser bundlers select the
  browser-safe entrypoint without app-level Vite aliases, preventing DNT and
  Node/Deno builtin shims from leaking into browser client bundles.
- Fixed Trellis contract catalog startup and lookup behavior so invalid cached
  manifests are pruned from the SQLite `contracts` cache, stale derived
  projections no longer block manifest hydration, active implementation offers
  remain untouched when their cached manifest is missing, and presenting a full
  valid manifest repairs a corrupt same-digest cache row.

## [0.10.16] - 2026-06-12

### Fixed

- Fixed Trellis browser client and Svelte provider startup under strict Content
  Security Policy by removing `new Function` and eval-like dynamic import probes
  from browser-reachable runtime detection, transport loading, and telemetry
  helpers, keeping browser clients on the websocket transport path without
  requiring `unsafe-eval`.
- Fixed Rust generated SDK compile checks against current registry resolution by
  pinning the `time` dependency below the patch that conflicts with the
  `async-nats` JetStream error type blanket implementation.

## [0.10.15] - 2026-06-11

### Changed

- Changed generated TypeScript package import maps for out-of-tree SDK shells to
  depend on the JSR Trellis runtime package instead of the npm package.
- Exposed service event publishing on bound TypeScript service clients so
  generated service event surfaces can publish prepared Trellis events.

### Fixed

- Fixed release JSR publish availability checks to probe exact immutable version
  metadata instead of the lagging package index used by `deno info`.
- Fixed the trellis-svelte JSR dry-run artifact to use a compatible published
  Trellis runtime range instead of assuming the previous patch exists on JSR.

## [0.10.14] - 2026-06-11

### Added

- Added grouped event consumer declarations so service contracts can declare
  dependency event subscriptions by use alias with `uses` and consume their own
  events with `self`, with manifest validation, resource planning, contract
  proposal analysis, design docs, and service-author AI guidance updated for the
  grouped form.
- Added package artifact smoke coverage for the Trellis browser graph and the
  `@oatscenter/trellis-svelte` package output, including declaration files,
  public export declarations, and JSR publish targets.
- Added Auth0 organization support to OIDC provider configuration and login
  routing.

### Changed

- Changed the Trellis browser package entrypoint to export an explicit
  browser-safe public surface instead of re-exporting the full root package.
- Hid raw runtime transport handles from public TypeScript and Rust service,
  client, device, jobs, event, transfer, and package declaration surfaces,
  keeping low-level NATS access behind internal APIs and using curated
  connection/status APIs for public consumers.
- Changed release publishing to dry-run and publish the prepared
  `@oatscenter/trellis-svelte` JSR package artifact alongside the existing
  staged JSR packages.
- Updated the release guide to preserve release marker branches after
  publication.
- Refreshed built-in capability definitions and admin capability projections so
  deployment authority planning and Console capability-group editing use the
  current materialized capability metadata.

### Fixed

- Fixed browser npm artifacts so the browser graph excludes DNT polyfills and
  Node-only shims, including environment detection paths that need to remain
  safe in bundled browser builds.
- Fixed `@oatscenter/trellis-svelte` package builds to emit declaration files,
  compiled JavaScript component output for JSR, self-type directives, rewritten
  Svelte component imports, and the runtime dependency metadata needed by
  consumers.
- Ignored generated package declaration outputs from local Trellis package
  builds so release and package smoke checks do not leave untracked `.d.ts`
  files behind.
- Fixed expired browser auth callbacks so stale callback state is reported
  cleanly instead of reusing an invalid browser flow.

## [0.10.13] - 2026-06-10

### Added

- Added language-specific LLM guidance files for TypeScript services, Rust
  services, and Svelte browser apps that consume Trellis.

### Changed

- Updated service-development AI guidance and the service `AGENTS.md` template
  to point agents at focused Trellis service, browser-app, and verification
  rules.

### Fixed

- Fixed Trellis contract event subject parameter validation for union payload
  schemas so `anyOf` and `oneOf` event variants are accepted only when every
  branch exposes the routed JSON Pointer as a string, number, or integer token.

## [0.10.12] - 2026-06-07

### Added

- Added Trellis OpenTelemetry error metrics, including the `trellis.errors`
  counter, low-cardinality error attribute sanitization, public telemetry metric
  helpers, and runtime instrumentation for RPCs, jobs, operations, events,
  feeds, transfers, auth failures, and service lifecycle failures.
- Added optional metrics export from the TypeScript telemetry runtime through
  OTLP endpoints or `TRELLIS_METRICS_CONSOLE`, with metric export interval
  support from `OTEL_METRIC_EXPORT_INTERVAL`.

### Changed

- Changed release publishing to use `release/v*` branch markers so GitHub
  Actions creates the release tag only after the release gate passes and
  publishes from the same verified artifacts.

### Fixed

- Fixed release verification so broad Deno tests run after npm package artifacts
  are built, and made the Jobs integration fixture tolerate transient `Jobs.Get`
  projection misses while the Jobs projector catches up.

## [0.10.11] - 2026-06-07

### Added

- Added `release pretag-check` and `release local-verify` xtask commands so
  release operators can run repeatable local verification and fail-closed
  pre-tag GitHub Release workflow dry-runs from the CLI.
- Added prepared Deno test partitions for faster focused package, service,
  UI/tooling, and packaging verification loops after a single prepare step.

### Changed

- Updated the Release workflow with Deno dependency caching, broader Rust tool
  cache coverage, and timing diagnostics for release verification phases.
- Expanded the release guide with exact Git review commands, targeted
  integration fixture guidance, corrected Rust formatter checks, and staged JSR
  publish verification.

### Fixed

- Annotated TypeScript and Rust handler-boundary errors with service, contract,
  surface, request, and trace metadata while preserving declared business error
  types and omitting internal NATS subjects from serialized error contexts.
- Fixed release verification type checks for cross-runtime timer handles and
  Node stack-trace capture, and restored JS demo contract parity resolution with
  local Trellis import mappings.

## [0.10.10] - 2026-06-06

### Added

- Added deps-aware extracted TypeScript service handler aliases for RPC, event,
  feed, job, operation, and health handlers so standalone handlers can preserve
  `service.with(deps)` typing without local argument/result aliases.

### Fixed

- Made Trellis generator output formatting part of artifact generation so
  `prepare` no longer leaves generated TypeScript, npm package, or embedded Rust
  SDK files needing release-time formatter cleanup.

## [0.10.9] - 2026-06-06

### Added

- Added reusable TypeScript cursor pagination helpers for service contracts and
  handlers, including `CursorQuerySchema`, `CursorPageSchema`,
  `normalizeCursorQuery`, and `buildCursorPage` for stable ID/keyset pages.

### Changed

- Extended `TrellisService.with(deps)` so service health checks and health info
  callbacks can receive application-owned dependencies through `args.deps`.
- Documented offset and cursor pagination helper choices in the design docs,
  guide docs, and out-of-tree service `AGENTS.md` template.

### Fixed

- Restored public root and contract-support exports for offset pagination
  handler helpers `normalizePageQuery` and `buildPageResponse`.

## [0.10.8] - 2026-06-06

### Added

- Added authority-owned capability definition storage and API projections so
  accepted deployment authority, not the active catalog, owns runtime capability
  metadata for admin capability listing and capability-group validation.
- Added typed materialized NATS grants for runtime authority, including service
  transfer endpoints, Jobs runtime internals, platform service calls, and
  owned/used surface grants.
- Added Console Creates/Given authority views for service and device deployment
  capabilities.

### Changed

- Runtime authorization now issues service, device, and delegated user NATS
  permissions from accepted materialized authority instead of deriving allow
  lists from active or known contract manifests at reconnect time.
- Service authority planning now keeps requested needs separate from provided
  surfaces, records accepted offers before materialization refreshes, and uses
  latest accepted implementation offers for same-contract digest updates.
- Updated runtime-authority, capability, and auth API design docs to describe
  contracts as planning inputs and materialized authority as the runtime source
  of truth.

### Fixed

- Fixed service reconnects during accepted-offer stale grace windows and
  restored service operation-store KV grants for operation runtimes.
- Fixed user reauth races where stale same-session-key reconnects could
  overwrite a newer successful bind to another approved contract digest.
- Fixed materialized authority reconstruction so provider-owned surfaces remain
  provided surfaces instead of being copied into requested needs.

## [0.10.7] - 2026-06-06

### Added

- Added `TrellisService.with(deps)` for TypeScript services so service-owned
  RPC, feed, operation, job, and event listener handlers can receive
  application-owned dependencies as `args.deps` without mixing them into Trellis
  runtime context or resource bindings.
- Added service event listener context for TypeScript handlers, including event
  id, time, subject, mode, group, and sequence metadata while preserving
  existing payload-first listener usage.

### Changed

- Updated generated TypeScript SDK service typings, docs, and demos to use bound
  service dependency wrappers where handlers need application dependencies.

### Fixed

- Fixed npm release packaging by bumping hardcoded internal package dependency
  ranges in npm build scripts and teaching `release bump` and
  `release check-versions` to manage those specs for future releases.

## [0.10.6] - 2026-06-06

### Added

- Added `TrellisService.with(deps)` for TypeScript services so service-owned
  RPC, feed, operation, job, and event listener handlers can receive
  application-owned dependencies as `args.deps` without mixing them into Trellis
  runtime context or resource bindings.
- Added service event listener context for TypeScript handlers, including event
  id, time, subject, mode, group, and sequence metadata while preserving
  existing payload-first listener usage.

### Changed

- Updated generated TypeScript SDK service typings, docs, and demos to use bound
  service dependency wrappers where handlers need application dependencies.

## [0.10.5] - 2026-06-05

### Changed

- Trellis now treats omitted `nats.jetstream.replicas` as automatic: the runtime
  probes NATS JetStream topology through the system account and uses `3` only
  when enough current metadata peers are visible, otherwise falling back to `1`.
- Trellis authority resource provisioning and reconciliation now pass the
  resolved JetStream replica count into KV buckets, object stores, and built-in
  Jobs streams instead of relying on hardcoded resource defaults.

### Fixed

- Fixed Trellis-created contract resources and Jobs infrastructure so explicit
  `nats.jetstream.replicas` values in `config.jsonc` are honored consistently.

## [0.10.4] - 2026-06-01

### Fixed

- Fixed the JSR `@oatscenter/trellis/generate` wrapper so `deno task prepare`
  can read package metadata when the wrapper is loaded from a remote module URL,
  avoiding Deno's file-URL-only read path before the release binary starts.

## [0.10.3] - 2026-05-30

### Fixed

- Promoted the `0.10.3` release after fixing staged JSR publishing and npm
  artifact smoke failures for the public Trellis packages.

## [0.10.3-rc.4] - 2026-05-29

### Fixed

- Fixed npm package smoke failures by rewriting bundled generated SDK imports to
  public `@oatscenter/trellis` package subpaths and correcting npm `generate`
  manifest discovery for Deno `npm:` execution.

## [0.10.3-rc.3] - 2026-05-29

### Fixed

- Fixed JSR publishing for `@oatscenter/trellis` by replacing published
  same-package `@oatscenter/trellis/*` imports with relative imports, including
  the embedded generated SDKs that JSR analyzes without the workspace import
  map.

## [0.10.3-rc.2] - 2026-05-29

### Fixed

- Restored JSR `--allow-dirty` publishing for release-prepared workspaces, which
  intentionally rewrite manifests and generated artifacts before package
  dry-runs and publishing.

## [0.10.3-rc.1] - 2026-05-29

### Fixed

- Fixed JSR release publishing in GitHub Actions by removing the invalid
  `deno eval --allow-read` invocation while keeping slow-type publishing enabled
  for the current generated SDK surface.
- Removed unnecessary dirty-worktree allowances from JSR release dry-runs and
  publishing.

## [0.10.2] - 2026-05-29

### Fixed

- Enabled GitHub Actions JSR publishing for the staged `@oatscenter/result` and
  `@oatscenter/trellis` packages.
- Fixed the `@oatscenter/trellis` JSR package layout so first-party generated
  SDK exports publish from package-local generated files instead of private
  workspace aliases.

## [0.10.1] - 2026-05-29

### Changed

- Renamed the public Rust facade package to `trellis-rs` (crate name
  `trellis_rs`) for crates.io, replacing the previous `trellis` package name
  which conflicted with an unrelated crate.
- Removed generated Trellis-owned SDK crates (`trellis-sdk-auth`,
  `trellis-sdk-core`) from crates.io release publishing; they remain embedded in
  the public Rust facade.
- Updated all Rust code generation to emit the `trellis-rs` dependency key and
  `trellis_rs` import paths consistently across generated SDKs and participant
  facades.

### Fixed

- Fixed crates.io release publishing to publish only public Rust crates and skip
  private workspace crates marked `publish = false`.
- Fixed release preparation for Rust builds by rewriting internal dependencies
  on the root `trellis` crate to the correct version.
- Fixed release npm smoke checks by installing Node type definitions in the
  generated consumer project.
- Fixed release generator tests for current TypeScript client method output and
  Rust SDK dependency names.
- Fixed Rust-authored demo service contract parity with the TypeScript source
  contract.
- Fixed GitHub Pages release-site builds to tolerate unavailable or incomplete
  release worktrees and fall back to current docs or console sources.
- Updated docs examples and guide snippets to use `trellis_rs` import paths.

## [0.10.0] - 2026-05-29

### Added

- Added deployment authority planning, acceptance, rejection, reconciliation,
  storage, admin RPCs, CLI flows, and Console review pages for service and
  device contract authority changes.
- Added implementation-offer backed service authority, so non-builtin service
  runtime availability is derived from accepted offers instead of repair-state
  catalog evidence.
- Added prepared event outbox/inbox support, event consumer groups, and expanded
  runtime and integration coverage for event publish/subscribe behavior.
- Added first-class Rust `trellis` facade modules for auth, client, service,
  jobs, generated SDKs, events, transfer, resources, and service runtime APIs.
- Added richer generated TypeScript and Rust contract support for digest-stable
  manifests, schema pointers, resource declarations, and generated SDK metadata.
- Added integration-harness fixtures and scenarios for authority, events, feeds,
  jobs, operations, resources, RPC, state, transfer, and public API guards.

### Changed

- Replaced deployment envelopes and envelope-expansion admin surfaces with the
  deployment authority model. Existing envelope RPCs, Console pages, design
  docs, migrations, and helper names were removed or renamed to authority
  terminology.
- Changed service bootstrap, runtime auth, auth-callout, catalog runtime, and
  reconnect checks to use materialized deployment authority and accepted
  implementation offers.
- Changed service APIs to prefer `TrellisService.connect(...)` and returned
  resource handles instead of constructing lower-level runtime objects or
  passing raw binding payloads through service bootstrap code.
- Renamed operation observation/control surfaces and simplified capability key
  handling across contracts, SDKs, tests, and docs.
- Reworked the documentation site under `docs/`, split and expanded the guides,
  added deployment-authority concepts, Rust and TypeScript library pages, and
  refreshed `llms.txt` / `llms-full.txt`.
- Consolidated Rust runtime APIs under the top-level `trellis` crate facade and
  updated demos to use current authority, event, and resource flows.

### Fixed

- Fixed service bootstrap dependency polling, dependency repair handling, and
  default workspace build behavior for clean clone prepare flows.
- Fixed jobs service bootstrap by provisioning jobs consumers before runtime
  use.
- Fixed legacy service-session pruning during storage upgrades and refreshed the
  Trellis service SQLite baseline around deployment authority history.
- Fixed Console contract dependency displays and service contract authority
  summaries for the new authority model.

## [0.9.0-rc.10] - 2026-05-22

### Fixed

- Removed the brittle generated SDK path guard from CLI release builds while
  keeping forced SDK regeneration so each runner rewrites local paths before
  compiling.

## [0.9.0-rc.9] - 2026-05-22

### Fixed

- Fixed macOS CLI release builds to force-refresh generated Rust SDK manifests
  before building, preventing Linux runner absolute paths from leaking into
  Darwin builds.
- Opted release and Pages workflows into Node.js 24 for JavaScript actions to
  avoid the GitHub Actions Node 20 deprecation warning.

## [0.9.0-rc.8] - 2026-05-22

### Fixed

- Fixed GitHub Pages release-site generation fallback cleanup so missing or
  delayed `trellis-generate` release assets no longer leave a stale `RETURN`
  trap that fails under `set -u`.

## [0.9.0-rc.7] - 2026-05-22

### Fixed

- Fixed CLI release builds to install Deno on each build runner before
  refreshing generated Rust SDK paths.

## [0.9.0-rc.6] - 2026-05-22

### Fixed

- Fixed prerelease npm dry-run validation to pass the `rc` dist-tag for
  prerelease package versions.
- Fixed macOS CLI release builds to refresh generated Rust SDK local dependency
  paths on each runner instead of reusing Linux absolute paths from the prepared
  release artifact.

## [0.9.0-rc.5] - 2026-05-22

### Added

- Added Forced Contract Update handling for active contract digest conflicts,
  including operator review, keep/accept resolution paths, and service runtime
  waiting while updates are pending.
- Added Console review and confirmation surfaces for Forced Contract Updates,
  including current/proposed contract comparison details.
- Added cleanup for pending service-originated envelope expansion requests when
  the requesting service disconnects.

### Changed

- Consolidated the GitHub release pipelines for release preparation, CLI assets,
  npm, crates, images, and JSR dry-runs into the unified `Release` workflow.
- Changed active catalog semantics so one `contractId` has at most one current
  active digest; resolving a Forced Contract Update now deletes non-selected
  evidence instead of retaining ignored or quarantined evidence.
- Changed service bootstrap and runtime handling for same-contract digest
  conflicts to report `contract_catalog_issue` and retry while the catalog issue
  is unresolved.
- Renamed Console and admin wording from repair-oriented catalog language to
  Forced Contract Update language.
- Changed generated auth identifiers to use ULID-based user, browser-flow,
  device-flow, and device activation review IDs.

### Fixed

- Fixed local self-registration username conflicts to return `username_taken`
  and present a user-facing "That username is already in use" message.
- Fixed `AuthError` serialization and deserialization to preserve explicit
  human-readable messages.
- Fixed legacy ignored contract-evidence metadata handling during reconnects so
  it is cleared under the Forced Contract Update model.
- Fixed GitHub Pages builds to prefer cached or published `trellis-generate`
  release assets while falling back to building from source when assets are not
  available yet.

## [0.9.0-rc.4] - 2026-05-21

### Added

- Added durable deployment-envelope, contract-evidence, portal, user, session,
  and resource-binding storage so Trellis authority no longer depends on
  long-lived in-memory contract state.
- Added first-class deployment grant overrides, capability groups, envelope
  expansion review surfaces, and active catalog repair support for operator-led
  rollout recovery.
- Added login portal account flows for local password setup/reset, identity
  linking, and admin bootstrap.
- Added durable user administration, linked identities, local password
  credentials, login-attempt tracking, and account-flow session APIs.
- Added first-class feed declarations plus TypeScript and Rust runtime APIs for
  authenticated request/stream subscriptions with typed feed events.
- Added SQLite-backed jobs query storage and paged Jobs admin queries, replacing
  broader KV scans for job, resource, and state projections.
- Added `trellis local init` and `trellis infra apply/check` workflows for local
  NATS/Trellis bootstrap files and shared infrastructure verification.
- Added Rust client support for device connect info, service bootstrap with
  contract evidence and envelope approval waits, feed subscriptions, event
  replay/ack controls, and typed RPC error payloads.
- Added a Rust demo workspace and a shared demo app layout so TypeScript and
  Rust service/device examples exercise the same inspection workflow.
- Added the Rust integration harness plus `trellis-local-bootstrap` and
  `trellis-generate-runner` workspace crates for local bootstrap, release, and
  end-to-end verification workflows.

### Changed

- Reworked auth around deployment envelopes, identity envelopes, auth-owned
  login portals, deployment-owned device routes, user accounts, and
  resource-first admin RPC names.
- Reworked the Trellis CLI command tree around top-level login/logout/whoami,
  users, portals, grants, `svc`/`dev`, local, infra, init, keys, and upgrade
  commands; update scripts and operator runbooks that call old subcommands.
- Reworked the Console admin surface around envelopes, grants, capability
  groups, consolidated devices, service repair, jobs detail, portal routing, and
  destructive-action confirmations.
- Reworked the guides site with split concept pages, a multi-page TypeScript
  service tutorial, updated install/start/local-development flows, and improved
  API-doc navigation.
- Removed the TypeScript runtime `authBypassMethods` option; unauthenticated RPC
  handlers must now opt out per handler with `authRequired: false` instead of
  using process-wide method bypass lists.
- Changed Trellis service storage to a squashed `0.9` SQLite baseline with new
  user identity, local credential, envelope, portal, grant override, resource
  binding, and catalog evidence tables; existing `0.8.x` service databases
  should be treated as incompatible unless an explicit migration path is added.
- Changed RPC, feed, and transfer request proofs to include issued-at and
  request-id headers, renamed the validation RPC to `Auth.Requests.Validate`,
  and rejected transfer proofs that omit those fields.
- Changed store, auth, state, and jobs list-style APIs to require bounded
  standard Trellis pagination or explicit limits, replacing unbounded scans with
  targeted storage queries and `nextOffset` response cursors.
- Changed contract manifests and SDK generation to support grouped
  required/optional uses, feeds, state accepted versions, contract-declared
  capabilities, operation control capabilities/signals, and shared
  `PageRequest`/`PageResponse` pagination models.
- Changed contract digest and catalog handling to support forward-compatible
  schemas, normalized manifests, feeds, declared capabilities, deployment
  evidence quarantine/ignore state, active catalog repair, durable resource
  bindings, and rejection of unsupported v1 subject and jobs/stream fields.
- Changed operation runtime APIs to support service-side control handles, named
  operation signals, durable signal history, and control/cancel capability
  metadata.
- Changed Trellis service configuration to require system NATS credentials,
  resolve credential paths relative to the config file, enable SQLite
  WAL/busy-timeout handling, and reject non-loopback HTTP/WS public origins
  unless listed in `web.allowInsecureOrigins`.
- Renamed the Rust service runtime crate surface from server-oriented naming to
  `trellis-service`, added Rust client state/store support, and expanded service
  resource, transfer, operation, and jobs runtime coverage.
- Moved release tooling into Rust xtask commands and prepared release-managed
  Rust crate, generated SDK, npm package, image, and workflow metadata for the
  `0.9.0-rc.1` release.

### Fixed

- Fixed expired browser auth/account flows to redirect back to the app login
  callback with a `flow_expired` error instead of leaving users stranded in the
  portal flow.
- Fixed Console grant override loading and removal grouping so override lists
  and revoke actions target the correct deployment and identity groups.
- Fixed local password setup/reset/change flows to return clearer policy and
  flow-state errors.
- Fixed release and publishing bootstrap paths so clean checkouts generate the
  required SDK artifacts before release, package, and image verification.
- Fixed generated Rust SDK formatting so prepared generated crates pass the
  workspace formatter checks used by release verification.
- Fixed service runtime RPC subscriptions so multiple instances share requests
  through queue groups instead of each instance handling the same request.
- Fixed service runtime first-connect retry behavior when Trellis is temporarily
  unavailable during bootstrap.
- Fixed heartbeat liveness status and expanded integration coverage for auth,
  catalog repair, events, feeds, jobs, operations, resources, state, transfer,
  portal, and runtime flows.
- Fixed generator TypeScript compiler discovery from repository-root workflows
  that use the JavaScript workspace `node_modules` directory.
- Fixed npm package export normalization so the `@oatscenter/trellis/generate`
  subpath remains available in freshly built publish artifacts.
- Fixed the published npm `@oatscenter/trellis/generate` subpath so it reads
  package metadata from the packed package instead of requiring a source
  `deno.json` next to the generated JavaScript entrypoint.
- Fixed prerelease npm smoke validation to invoke the packed Trellis CLI by its
  exact prerelease version when Deno resolves manual `node_modules` packages.
- Fixed Rust crate prerelease publishing order so registry-verified crates are
  published only after their internal Trellis dependencies are visible in the
  crates.io index.
- Fixed the Rust auth agent-flow polling test timeout so slower CI runners do
  not fail before the mocked redirect status is observed.

## [0.8.4] - 2026-05-07

### Fixed

- Fixed the Trellis npm generator entrypoint and release packaging so generated
  packages can launch the version-pinned generator through npm bin wrappers.

## [0.8.3] - 2026-05-07

### Added

- Added version-pinned generator launchers for shell-first contract generation.

### Fixed

- Fixed shell-first contract generation and serialized auth session store tests
  that were racing in release verification.

## [0.8.2] - 2026-05-01

### Fixed

- Fixed the `@oatscenter/trellis-svelte` npm package to publish built runtime
  JavaScript under `dist/` so Vite can optimize Svelte 5 rune modules without
  parsing raw `.svelte.ts` source from `node_modules`.

## [0.8.0-rc.8] - 2026-05-01

### Fixed

- Fixed the Trellis npm package build by removing the stale activity SDK export
  after the built-in activity contract was removed from generated SDK outputs.

## [0.8.0-rc.7] - 2026-05-01

### Changed

- Changed generated TypeScript SDK packages to expose only their root export,
  export the contract module consistently as `sdk`, and require explicit
  `use(...)` selections instead of `useDefaults()` helpers.

### Fixed

- Fixed GitHub Pages guide builds to prepare generated Trellis SDK artifacts
  before generating TypeScript API docs.
- Fixed CLI release publishing to build and attach `trellis-generate` archives
  alongside `trellis`, added `trellis-generate self check/update`, and hardened
  self-upgrade asset selection for both binaries.

## [0.8.0-rc.6] - 2026-04-30

### Changed

- Normalized formatting in the `trellis-generate` Rust command and planning
  code.

### Added

- Added unauthenticated `GET /version` on the Trellis service to report public
  build version and revision metadata for deployed containers.
- Added `trellis-generate prepare --out <path>` to let callers choose the output
  root for generated manifests and SDKs while scanning contracts from a separate
  source path.

### Fixed

- Fixed the built-in Trellis portal to resolve the runtime origin from the
  browser by default so published service images work behind deployment-specific
  hostnames without rebuilding.
- Fixed npm package error construction and Deno service transport loading so
  locally linked npm artifacts can construct Trellis errors and connect service
  runtimes without relying on missing dnt or Deno transport package shims.
- Fixed hand-built `trellis` and `trellis-generate` binaries to include local
  git metadata in `--version` output while keeping official GitHub Actions
  release builds on the clean package version.
- Fixed local app aliases and Trellis client SDK loading so generated Trellis
  SDK imports resolve through linked packages instead of app-private
  `#trellis-generated-sdk/*` aliases, and added a regression test for
  out-of-tree SDK generation defaulting to the `@trellis-sdk/` scope.
- Fixed generated TypeScript SDK dependency metadata to use the Trellis runtime
  version bundled with `trellis-generate`, emit npm runtime imports, and publish
  npm SDKs with Trellis as a peer and development dependency instead of a nested
  runtime dependency.
- Fixed checked-in release version bumps to include the standalone
  `trellis-generate` Cargo package version.

## [0.8.0-rc.5] - 2026-04-30

### Changed

- Changed generated TypeScript SDK package names for non-Trellis-owned contracts
  to default to the `@trellis-sdk/` scope, added `--prefix` for custom generated
  SDK package prefixes, and updated demos/docs to consume generated SDKs as
  linked packages instead of import-map aliases.

### Fixed

- Fixed npm package smoke validation to pack and install the release artifacts
  locally, verify public ESM/CJS/TypeScript consumer imports, and reject private
  generated SDK build-path references in published packages.

## [0.8.0-rc.4] - 2026-04-30

### Fixed

- Fixed export in public packages

## [0.8.0-rc.3] - 2026-04-30

### Fixed

- Moved release metadata validation to the start of all publish workflows so a
  missing release changelog section fails before crates, npm packages, CLI
  binaries, or container images are built.
- Built the console ARM64 image from the amd64 GitHub runner with QEMU so the
  static console build uses the known-good amd64 Vite/Rolldown/Tailwind path
  while still producing an ARM64 nginx runtime image.

## [0.8.0] - 2026-04-30

### Changed

- Raised the minimum supported `nats-server` version to 2.10.0 and changed
  jobs-derived worker permissions to use only the newer filtered JetStream
  consumer-create API subject.
- Documented the Trellis service v1 follow-up cleanup across design docs,
  guides, and portal notes: active subject collision checks now use the
  effective wildcard subject for templated events, omitted store `maxTotalBytes`
  reconciles object-store streams back to the unlimited runtime default, and
  portal selection records are keyed directly by browser app contract id or
  device deployment id.
- Documented the final Trellis service v1 architecture cleanup across design
  docs, guides, the built-in portal, and demos: active catalog and approval
  planning now fail closed on inactive dependencies, embedded schemas reject all
  `$ref`, event template params are schema-checked, operation handlers use
  `op.defer()` for external completion, service resources are exact-digest
  install input, missing sessions return `session_not_found`, and malformed
  internal State or connection storage is treated as runtime noise/corruption
  rather than caller data.
- Redesigned the JavaScript browser demo as the Field Inspection Desk demo
  client, with a Trellis-powered product identity, mostly-light Executive
  Systems theme, full-height left navigation shell, integrated workflow pages,
  and clearer live-versus-fixture data handling.
- Documented and surfaced the final v1 activation/state cleanup across design
  docs, guides, the built-in portal, and console: device activation review
  decisions now complete the original `Auth.DeviceUserAuthorities.Resolve`
  operation durably, and State rejects unstamped pre-v1 entries instead of
  inferring current or accepted-version metadata.
- Documented and surfaced the final Trellis service hardening pass across design
  docs, guides, the built-in portal, and console: active-catalog dry-run
  validation now gates staged apply/bootstrap state, service apply/unapply roll
  back failed refreshes instead of exposing partial mutations, and service NATS
  reconnect requires the exact current digest still allowed by the deployment.
- Aligned Trellis service v1 docs and app surfaces with the latest cleanup:
  optional payload-field removal is documented as compatible when absence
  remains valid, State no longer infers accepted versions for unversioned
  entries, State list pagination documents the current NATS KV scan/sort
  trade-off, auth callout unexpected failures return a stable `internal_error`,
  auth HTTP rate limiting avoids client-controlled forwarding headers, device
  runtime cleanup removes durable device sessions by public identity key, and
  store bindings no longer advertise unenforced per-object limits.
- Aligned the Trellis service v1 deployment model so required resources are
  provisioned from deployment envelopes before runtime binding, service
  bootstrap consumes deployment-owned resource bindings, physical resource names
  remain deployment scoped, app/agent contracts are treated as approved-session
  contracts rather than active catalog entries, and baseline
  `Auth.Requests.Validate` may be granted by resolved envelopes.
- Changed same-lineage active digest projection to verify duplicate RPC,
  operation, event, and job schema refs by resolved schema compatibility instead
  of ref-name equality: canonically equal schemas and optional additive fields
  on open objects are accepted, while closed-object property-set divergence and
  unproven non-identical schema constructs fail closed.
- Changed Rust CLI agent login and reauth to use the same normalized contract
  identity digest as the TypeScript catalog, so display-only metadata changes no
  longer cause `contract_changed` reconnect denials, and generic NATS
  authorization denials no longer clear the saved local CLI session unless auth
  explicitly reports the session as missing, revoked, or rejected.
- Browser Trellis clients now treat revoked or missing sessions
  (`session_not_found`) as auth-required, allowing Svelte apps such as the
  console to redirect back through their login page with the current return
  path.
- Removed raw subject declarations and service-declared stream resource requests
  from the documented v1 contract surface, aligned guides/portal docs/console
  copy with app-based portal contracts, and clarified that unversioned Trellis
  State entries remain readable when the current schema accepts them.
- Documented and surfaced the Trellis service v1 cleanup across design docs,
  guides, login portal docs, and console admin views, including canonical device
  connect-info, deployment-derived device digests, optional KV/store resources,
  operation analysis metadata, fail-closed catalog refresh, and explicit
  transfer-derived permissions.
- Aligned outward-facing auth, catalog, app, and guide docs with the Trellis v1
  runtime/control-plane cleanup and active-compatible-digest `uses` validation.
- Documented fail-closed active catalog refresh, explicit auth-callout denial,
  read/cancel-only operation-control grants, and strict device allowed-digest
  validation across design docs, guides, the built-in portal README, and demos.
- Tightened Trellis service v1 behavior by validating contract `uses` before
  persistence, scoping operation control permissions to read/cancel grants,
  keeping jobs projection buckets runtime-owned, requiring NATS for jobs
  provisioning, accepting boolean State JSON schemas, and making startup and
  shutdown cleanup attempt every registered path.
- Changed contract identity to hash a normalized runtime/interface digest
  projection instead of human-facing manifest metadata, and removed
  service-declared stream resources from the v1 contract/resource model.
- Reworked service and device rollout management around explicit deployments:
  auth protocol, storage, runtime bootstrap, CLI, portals, docs, guides, and
  demos now use `ServiceDeployment` / `DeviceDeployment`, `deploymentId`, and
  `trellis deploy` instead of service/device profile APIs.
- Changed Trellis State to store author-owned state versions and internal writer
  digest provenance per entry, while keeping durable namespaces scoped by
  contract id lineage. Older declared `acceptedVersions` now surface
  migration-required read/list/conditional-put responses for app/device-side
  migration instead of digest-keyed author APIs.
- Tightened the Trellis control-plane service for v1 by removing display-name
  based Trellis-owned contract implementation, keeping user sessions out of the
  deployment-active catalog, validating State accepted-version schemas at
  contract validation time, removing hidden stream replica downgrades, and
  reducing bound resource runtime grants to use-oriented subjects.
- Changed Svelte app docs and examples to derive app-local client types from
  `createTrellisApp` contracts instead of importing generated `client.ts`
  facades from local `generated/js/sdks/...` paths.
- Changed local SvelteKit app aliasing so each app owns explicit `kit.alias`
  mappings, with Vite relying on SvelteKit-provided aliases and the old shared
  frontend workspace alias helper removed.
- Changed `@oatscenter/trellis-svelte` so `createTrellisApp(...)` owns both the
  contract and Trellis URL and `TrellisProvider` takes a single `trellisApp`
  prop instead of separate app and `trellisUrl` props.
- Changed TypeScript contract authoring so manifest `exports` are declared in
  the `define*Contract(...)` callback body rather than the first-argument local
  registry, with registry-side `exports` now rejected at type and runtime
  boundaries.
- Changed Trellis control-plane storage so durable auth, catalog, service,
  device, portal, and session records are SQLite-backed with ULID row IDs while
  KV remains for OAuth/pending/browser scratch, connection presence, and the
  public State API; updated CLI bootstrap and docs for the SQL/KV boundary.
- Changed TypeScript activated-device startup so root
  `TrellisDevice.connect(...)` is runtime-only, Deno devices use
  `checkDeviceActivation(...)` to learn whether activation is ready or still
  required, hidden Deno activation-state persistence is scoped by deployment
  origin, device identity, and contract digest, and the JS device demos, design
  docs, and device guide now follow the `checkDeviceActivation(...)` then
  `connect(...)` flow.
- Redesigned `@oatscenter/trellis-svelte` around app-owned separate contexts:
  `createTrellisProviderContexts<TContract>()` now bundles Trellis, auth, and
  connection-state contexts for `TrellisProvider`, the old runtime-bag design is
  gone, and the design docs, SvelteKit guide, and browser demo app now show the
  `contexts`-based integration path.
- Changed service-owned KV from an opened-at-startup helper pattern to a
  schema-backed contract surface: `resources.kv.<alias>` now requires `schema`,
  `service.kv.<alias>` and handler `trellis.kv.<alias>` are directly typed
  stores, and public service-author guidance now leads only with
  `TrellisService.connect(...)` rather than exposing Trellis-internal bootstrap
  helpers.
- Made the JavaScript service jobs lifecycle service-owned by removing public
  `jobs.startWorkers()`, making `jobs.<queue>.handle(...)` synchronous, and
  starting and stopping registered job workers through `service.wait()` /
  `service.stop()` instead.
- Changed TypeScript contract discovery and authoring guidance so
  single-contract projects may use a top-level `contract.ts` or `contract.js`,
  updated design and guide docs to describe that layout, and migrated the JS
  demos from one-file `contracts/` folders to root `contract.ts` modules.
- Renamed the TypeScript service runtime package from
  `@oatscenter/trellis/host*` to `@oatscenter/trellis/service*`, aligned the
  extracted service handler types to `RpcHandler`, `JobHandler`, and
  `OperationHandler`, and updated design docs and demo examples to show the
  canonical single-object handler callback shape with the narrow injected
  service `trellis` facade.
- Changed `trellis auth login` to require a positional Trellis URL, renamed the
  persisted admin-session URL field to `trellis_url`, and updated the related
  design and guide examples.
- Changed TypeScript `prepare` so service and app contracts generate concrete
  consumer `client.ts` facade types, SvelteKit-style `src/lib/contract.ts`
  contracts are discovered, and app contracts produce TypeScript SDKs without
  Rust SDK crates.
- Updated Svelte app integration so `createTrellisApp` derives app-local client
  helper types from the supplied contract without app-local casts or handwritten
  overloads.
- Simplified portal auth by removing the portal contract kind and portal
  `appContractId`, keeping custom portals as routing config, and moving
  authenticated device activation to a single
  `Auth.DeviceUserAuthorities.Resolve` operation.
- Made the TypeScript service runtime surface v1-clean by removing the legacy
  `TrellisServer` public name, making `@oatscenter/trellis/service*` explicit
  service-author entrypoints, hiding raw runtime and NATS transport internals
  from root and generated client facades, and using `TrellisConnection` for
  lifecycle control.
- Changed TypeScript contract authoring so baseline app, agent, device, and
  top-level state Trellis-owned dependencies are derived automatically, while
  non-baseline Auth surfaces use explicit `auth.use(...)` declarations.
- Simplified the Trellis control-plane service for pre-v1 by removing old auth
  reconnect compatibility paths, making `sessionKey` the durable session storage
  identity, validating operation subjects before contract persistence, scoping
  State entries by contract id lineage, and replacing raw SQLite bootstrap with
  a Drizzle baseline migration named `00000_baseline`. Existing pre-baseline
  development databases must be deleted or recreated.
- Removed undocumented pre-v1 Trellis auth compatibility paths, including the
  query-init `/auth/login` flow, public `/auth/bind` token bind endpoint,
  `TRELLIS_AUTH_CONFIG`, contract `sessionKey` records, and single-active digest
  assumptions, while keeping flow-owned bind and multi-active compatible
  contract rollout support.

### Added

- Added `trellis-generate prepare --watch`, repo-local
  `cargo xtask prepare-watch`, and JS/demo `prepare:watch` tasks so contract and
  SDK artifacts can stay fresh during active service and app development. Watch
  mode now prepares only affected contract entries when safe, ignores
  non-TypeScript, non-JavaScript, and non-Rust file changes except recognized
  project/discovery inputs, falls back to full prepare for project manifests and
  discovery-shape changes, asks for a watch restart after generator/tooling
  changes, and prints the event paths plus the watch decision and reason with
  `--changes`.
- Added a reusable Svelte `DeviceActivationController` for custom and built-in
  authenticated device portal flows.
- Made service and activated-device runtime NATS lifecycle logging explicit so
  disconnects, reconnect attempts, reconnect success, stale connections, and
  connection errors produce distinct operator-facing messages.
- Moved contract-manifest job queue declarations to canonical top-level `jobs`
  in both the JavaScript and Rust contract layers, and aligned bootstrap and
  contract-get views with that shape.

### Fixed

- Fixed browser portal approval submissions so the built-in login portal and
  shared portal helpers send the auth endpoint's canonical `approved: boolean`
  request body, preventing console login approval from failing with HTTP 400.
- Fixed console auth-required redirects to restart the configured console login
  flow with a session-ended message instead of reusing a stale provider URL.
- Fixed Trellis local watched restarts to exit cleanly after shutdown, bounded
  HTTP listener drain during Trellis control-plane shutdown, and aligned
  service-author docs and JS demo shutdown examples with that deterministic exit
  pattern.
- Fixed schema-backed KV validation so invalid stored values now surface read or
  watch errors instead of being auto-deleted, and delayed service heartbeat
  publishing until required KV bootstrap succeeds.
- Fixed `trellis-generate` top-level contract discovery to reject ambiguous
  duplicate layouts while ignoring helper modules named `contract.ts` or
  `contract.js` that do not default export a contract, while also skipping
  `.worktrees/` during contract discovery.
- Granted KV-backed services JetStream info access so operation handlers can
  open their durable operation store without `$JS.API.INFO` permission errors.
- Fixed jobs worker permission grants for cancellation subscriptions and made
  server shutdown idempotent while NATS draining is already in progress.
- Corrected demo workspace generated-SDK resolution during contract prepare,
  wrote local TypeScript SDKs into the owning nested JS workspace, and switched
  local generated Trellis imports to repo-relative runtime paths.
- Fixed `TrellisClient.connect(...)` and `TrellisDevice.connect(...)` so
  contract-driven RPC request typing is inferred from the passed contract rather
  than widening typed responses like `Auth.Sessions.Me` to `unknown`.
- Fixed activated-device state flows by preserving top-level contract `state`
  metadata, refreshing device reconnect permissions from the presented digest,
  and encoding state KV keys safely so the JavaScript state demo runs
  end-to-end.
- Fixed standalone login portal builds by defaulting the portal Trellis URL to
  `http://localhost:3000` when `PUBLIC_TRELLIS_URL` is not set.

## [0.8.0-rc.1] - 2026-04-19

### Added

- Made TypeScript jobs and named stores first-class client surfaces.
- Split the JavaScript demo into more focused inspection surfaces.

### Changed

- Switched public async APIs to `AsyncResult` and hardened operation startup and
  transfer flows.
- Simplified runtime auth wiring by removing binding tokens and advertising
  native client NATS endpoints.

### Fixed

- Aligned detached agent login and revocation behavior.
- Stabilized console profile loading across reconnects, supported optional
  portal app contracts, and trimmed login portal files from the runtime image.

[Unreleased]: https://github.com/OATS-Center/trellis/compare/v0.100.0-rc.1...HEAD
[0.100.0-rc.1]: https://github.com/OATS-Center/trellis/compare/eb659cabba5a8847e096159ebd641a70bbf252e6...v0.100.0-rc.1
[0.11.0]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.8...v0.11.0
[0.11.0-rc.8]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.7...v0.11.0-rc.8
[0.11.0-rc.7]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.6...v0.11.0-rc.7
[0.11.0-rc.6]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.5...v0.11.0-rc.6
[0.11.0-rc.5]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.4...v0.11.0-rc.5
[0.11.0-rc.4]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.3...v0.11.0-rc.4
[0.11.0-rc.3]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.2...v0.11.0-rc.3
[0.11.0-rc.2]: https://github.com/OATS-Center/trellis/compare/v0.11.0-rc.1...v0.11.0-rc.2
[0.11.0-rc.1]: https://github.com/OATS-Center/trellis/compare/v0.10.22...v0.11.0-rc.1
[0.10.22]: https://github.com/OATS-Center/trellis/compare/v0.10.21...v0.10.22
[0.10.21]: https://github.com/OATS-Center/trellis/compare/v0.10.20...v0.10.21
[0.10.20]: https://github.com/OATS-Center/trellis/compare/v0.10.19...v0.10.20
[0.10.19]: https://github.com/OATS-Center/trellis/compare/v0.10.18...v0.10.19
[0.10.18]: https://github.com/OATS-Center/trellis/compare/v0.10.18-rc.1...v0.10.18
[0.10.18-rc.1]: https://github.com/OATS-Center/trellis/compare/v0.10.17...v0.10.18-rc.1
[0.10.17]: https://github.com/OATS-Center/trellis/compare/v0.10.16...v0.10.17
[0.10.16]: https://github.com/OATS-Center/trellis/compare/v0.10.15...v0.10.16
[0.10.15]: https://github.com/OATS-Center/trellis/compare/v0.10.14...v0.10.15
[0.10.14]: https://github.com/OATS-Center/trellis/compare/v0.10.13...v0.10.14
[0.10.13]: https://github.com/OATS-Center/trellis/compare/v0.10.12...v0.10.13
[0.10.12]: https://github.com/OATS-Center/trellis/compare/v0.10.11...v0.10.12
[0.10.11]: https://github.com/OATS-Center/trellis/compare/v0.10.10...v0.10.11
[0.10.10]: https://github.com/OATS-Center/trellis/compare/v0.10.9...v0.10.10
[0.10.9]: https://github.com/OATS-Center/trellis/compare/v0.10.8...v0.10.9
[0.10.8]: https://github.com/OATS-Center/trellis/compare/v0.10.7...v0.10.8
[0.10.7]: https://github.com/OATS-Center/trellis/compare/v0.10.6...v0.10.7
[0.10.6]: https://github.com/OATS-Center/trellis/compare/v0.10.5...v0.10.6
[0.10.5]: https://github.com/OATS-Center/trellis/compare/v0.10.4...v0.10.5
[0.10.4]: https://github.com/OATS-Center/trellis/compare/v0.10.3...v0.10.4
[0.10.3]: https://github.com/OATS-Center/trellis/compare/v0.10.3-rc.4...v0.10.3
[0.10.3-rc.4]: https://github.com/OATS-Center/trellis/compare/v0.10.3-rc.3...v0.10.3-rc.4
[0.10.3-rc.3]: https://github.com/OATS-Center/trellis/compare/v0.10.3-rc.2...v0.10.3-rc.3
[0.10.3-rc.2]: https://github.com/OATS-Center/trellis/compare/v0.10.3-rc.1...v0.10.3-rc.2
[0.10.3-rc.1]: https://github.com/OATS-Center/trellis/compare/v0.10.2...v0.10.3-rc.1
[0.10.2]: https://github.com/OATS-Center/trellis/compare/v0.10.1...v0.10.2
[0.10.1]: https://github.com/OATS-Center/trellis/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/OATS-Center/trellis/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/OATS-Center/trellis/compare/v0.8.4...v0.9.0
[0.8.4]: https://github.com/OATS-Center/trellis/compare/v0.8.3...v0.8.4
[0.8.3]: https://github.com/OATS-Center/trellis/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/OATS-Center/trellis/compare/v0.8.1...v0.8.2
[0.8.0]: https://github.com/OATS-Center/trellis/compare/v0.7.0...v0.8.0
[0.8.0-rc.1]: https://github.com/OATS-Center/trellis/compare/v0.7.0...v0.8.0-rc.1
