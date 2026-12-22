---
title: "TypeScript libraries"
description: "Use Trellis from TypeScript apps, services, devices, portals, and CLIs with generated SDKs and surface-first APIs."
---

# TypeScript libraries

Application code imports runtime classes from `@oatscenter/trellis` and the
`apis`, `apps`, and `participants` namespaces from its ordinary generated
package: browser and native apps connect with their generated `apps.<App>.request`,
services with `participants.<Service>.participant`. With
`[package]` and `[generate.typescript].output` in `trellis.toml`:

```ts
import { TrellisClient } from "@oatscenter/trellis";
import { apps } from "orders-trellis";

const client = await TrellisClient.connect({
  trellisUrl: "https://trellis.example.com",
  request: apps.OrdersApp.request,
  auth: { clientId: "orders-app", redirectTo: `${location.origin}/callback` },
}).orThrow();
```

Do not construct API or participant metadata in TypeScript. Author it in native
IDL and run `trellis generate`. Configure output with
`[generate.typescript].output`. Each language gets one package, not one per API
or participant.

The generated ESM package contains executable `.js`, `.d.ts`, and
`package.json`, at the source package version, with the published runtime
dependency matching the CLI. It needs no consumer transpiler or Trellis CLI.
Install it with ordinary package tooling, for example `npm install ./trellis`.
Generation never edits the consumer's manifest. Commit output when clones
should build without regeneration or the
Trellis source-package cache.

Use `@oatscenter/trellis/service` for service bootstrap in Node 24 or 26. Pass
`participant` and the immutable provisioned identity `seed` to
`TrellisService.connect(...)`; `name` is optional. Automatic telemetry can be
disabled with `telemetry: false`, while `runtime` configures service logging,
default request timeout, event stream selection, no-responder retry, and health
heartbeat interval. Use the connected service's generated handlers and `kv`,
`store`, and `jobs` handles. The browser-safe root does not expose native
filesystem helpers.

For a monitored device, pass `health: { publishIntervalMs: 120_000 }` to
`TrellisDevice.connect(...)` to report every two minutes. The silence deadline
is twice the reporting interval, so operators may wait four minutes to detect an
outage. Services use `runtime.health.publishIntervalMs`. Both default to 30
seconds. Ordinary browser clients send no automatic Health reports.

`service.wait()` serves and supervises the service. While it runs, SIGTERM and
Ctrl-C stop it gracefully, as `service.stop()` does: it takes no new work, ends
its Live streams, waits up to `runtime.stopTimeoutMs` (25 s by default) for
the requests, event deliveries and jobs it holds, and hands the rest back to
other instances. `service.ready` resolves once the service serves, and
`service.phase` says where it is: `connecting`, `serving`, `stopping` or
`stopped`. With `NOTIFY_SOCKET` set, the service sends systemd `READY=1` and
`STOPPING=1` (this needs Node 26 or newer); `runtime.readiness` adds a file or
HTTP readiness probe. See
[Upgrade a service without downtime](/guides/upgrade-without-downtime).

The SDK's shared protocol verifier is a WebAssembly module, fetched as a
separate asset next to the SDK module when a client connects; bundlers that
resolve `new URL(path, import.meta.url)` assets, such as Vite and webpack 5,
need no configuration. In browsers, synchronous protocol helpers such as
`decodeTransferGrant` need a connected client. Services and devices load a
larger provider build automatically through `@oatscenter/trellis/service` and
`@oatscenter/trellis/device`; import that entrypoint before using any other
Trellis API in the process.

Connected clients expose only the actions selected by their generated
participant. RPCs return `Result`-style values; `.orThrow()` is convenient at an
application boundary, while handlers should model expected failures explicitly.
Do not import provider implementation source to call a service: depend on its
source package, select exact actions in native IDL, and generate your local SDK.

Find exact signatures through [/api](/api). Generate after every IDL change
before checking extracted handler types.

Generated paginated RPCs retain their one-page method and add lazy `.pages(...)`
and `.items(...)` iterators. Missing `nextCursor` is the only end signal;
pagination is keyset-based and does not generally promise a snapshot.

State is one typed value per declared resource. KV is typed key/value history,
and Store remains raw object bytes. Optional resources are `undefined`; an
available but unwritten State resource returns no value. State/KV representation
migrations happen in SDK memory and do not rewrite stored bytes.

App State declarations generate schema registration and explicit requests for
State read, write, and delete capabilities. Retain `const state =
client.state.savedResource`. The first operation registers its native-IDL
projected schemas at expected revision `"0"`. You can instead call
`(await state.register("0")).orThrow()` explicitly to retain the registration
revision. Identical registration returns the current revision. To change a
representation, explicitly pass the current registration revision to
`state.register(revision, idempotencyKey)` and handle `RegistrationConflict`.
Conflicts are not retried; existing representation versions cannot change schema.
Registration revisions and value revisions are separate CAS tokens.

`const observation = (await state.watch()).orThrow()` opens certified Live State
observation. Iterate `for await (const snapshot of observation)` for the initial
snapshot and later updates; `undefined` means unwritten or deleted. Values use
the same in-memory migrations as reads and CAS conflicts. Leaving iteration or
calling `observation.close()` releases the observation; `observation.closed`
resolves to its Live terminal outcome. Watch does not silently reopen after
transport or authorization loss.

Generated service participants expose declared jobs through `service.jobs`.
Keyed capacity waits happen before handler execution and do not consume retry
attempts; retryable handler errors do. See
[Jobs: TypeScript](/guides/using-jobs-ts).

## Optional native proof verification in Node

Node and browsers use WebAssembly by default. For a Node process that spends
significant CPU time verifying inbound session requests, Live provider
messages or Transfer DATA, install the
matching version of the optional verifier alongside the SDK. For a fresh
installation on the same release channel, run

```sh
npm install @oatscenter/trellis @oatscenter/trellis-verifier
TRELLIS_VERIFIER=native node service.js
```

The verifier's install script builds a Node-API module from locked Rust
sources. The build machine needs stable Rust with Cargo, a platform linker and
access to the Rust dependencies. If your package manager blocks install
scripts, permit this package to build and run
`npm rebuild @oatscenter/trellis-verifier`. Build for the operating system
and architecture where the service will run. Keep the native package external
when bundling a Node application.

Set the variable before starting the process. Installing the package alone
leaves WASM selected. With `native` selected, a missing or incompatible module
fails SDK initialization. Unset the variable or select `wasm` to use the
default. Browsers always use WASM.

Both builds run the same strict signature check, including in Live workers.
For an incoming request, WASM checks the
request context and supplies the signed digest and the session key from the
verified authority. A rejected signature ends that check. The SDK still uses WASM for authority
and permission checks. No peer configuration or wire change is needed.

## Optional native Live DATA signing in Node

Node crypto signs Live DATA by default. A provider serving sustained bursts
can use the Rust signer in the same optional package. For signing alone, run

```sh
TRELLIS_LIVE_SIGNER=native node service.js
```

For both signing and verification, run

```sh
TRELLIS_LIVE_SIGNER=native TRELLIS_VERIFIER=native node service.js
```

Enabling signing lets the add-on import the **ephemeral session seed** the
first time the provider signs Live DATA. Only enable this option where you
trust the installed native package with that key. Verification alone keeps
private keys out of the add-on. Leave the signing variable unset or set it to
`default` to keep Node crypto. Browsers and control messages are unaffected.

## Native OAuth credentials

Node applications acting as a logged-in user import `discoverNativeOAuth`,
`NativeOAuthClient`, and `connectNativeClient` from
`@oatscenter/trellis/native`. Discover the explicitly selected authorization
origin, open a client with its exact credential `scope` and initial `trust`, then
complete Device Code authorization using the generated native request. Ordinary
provisioned services use their identity seed instead; they need no local user
credential store.

The request comes from an `agent` declaration in IDL; a plain `app` is a
browser app. `startDevice` and `connectNativeClient` refuse a browser request
with an `AppKindMismatch` error that names both kinds. The OAuth client in the
scope must be registered as native (with no redirect URIs if it signs in only
with a code): Device Code sign-in against a browser registration fails with
`OAuthUnauthorizedClient`, and the error message names both kinds.

```ts
import {
  connectNativeClient,
  discoverNativeOAuth,
  NativeOAuthClient,
} from "@oatscenter/trellis/native";
import { hostname } from "node:os";
import { ulid } from "ulid";
import { apps } from "./trellis/index.js";

const request = apps.OrdersTool.request; // agent OrdersTool { ... }
const server = (
  await discoverNativeOAuth("https://trellis.example.com")
).orThrow();
const login = (
  await NativeOAuthClient.open({
    scope: {
      issuer: server.issuer,
      instanceId: server.trust.instanceId,
      account: server.trust.account,
      clientId: "acme.orders-tool",
      credentialHandle: ulid(),
    },
    trust: server.trust,
  })
).orThrow();
// The Portal shows the name when the person confirms the device.
const device = (
  await login.startDevice(request, { deviceName: hostname() })
).orThrow();
console.log(`Open ${device.verificationUri} and enter ${device.userCode}`);
const session = (await device.complete()).orThrow();
const client = await connectNativeClient({
  session,
  servers: server.natsServers,
  natsSentinel: server.natsSentinel,
  request,
}).orThrow();
```

`open` checks the scope first and reports a malformed one, such as a
`credentialHandle` that is not a ULID, as `InvalidScope` with a message naming
the field.

`NativeOAuthClient.open({ scope, trust })` uses a fresh process-local credential
family. It does not open files or require SQLite. To reconnect as the same user
within a process, retain a `MemoryNativeOAuthCustody` object and pass it as
`custody` on each opening for that exact scope. Close the previous connection
before acquiring it again, then call `resume()` rather than prompting for another
login. The connection owns the lease after admission; closing an old session
reference does not release the connection's ownership. Await
`client.connection.close()` before reacquiring: it settles active exchanges and
awaits the application's asynchronous lease release. Repeated closes join the
same disposal result, including a release failure.

Remembering login across process restarts uses either the built-in
`FileNativeOAuthCustody` from `@oatscenter/trellis/native` (owner-only
`0o700`/`0o600` Unix files with exclusive cross-process locking) or a custom
`NativeOAuthCustody` provider. Its acquired `NativeOAuthCustodyLease` must exclusively own the
family, keep private signing material private, durably mark a refresh token spent
before submission, atomically retain successors and verified identity, and retain
authenticated issuer trust before spending credentials. The SDK awaits those
commits. An ambiguous refresh is never replayed, and reopening cannot silently
switch accounts or lower retained issuer trust. Rust CLI file custody and browser
IndexedDB custody are unchanged. Existing Node SQLite credential files are left
untouched; applications must choose a provider or authorize a fresh session.

## Automatic transport lifecycle

The connected client is one logical connection, even when its physical NATS
connections change. Renewing unchanged transport authority promotes the new
session authority without replacing a healthy socket. Newly approved authority is adopted automatically: the SDK prepares a
successor, makes its intake ready, and selects it for fresh work. There is no
manual transport-refresh API or upgrade notification to handle.

Work already accepted on a safe connection continues without being restarted by
the handoff. The SDK closes an old connection after its retained work and
subscriptions release it. Revocation, reduced authority, physical failure, or a
hard authorization deadline can instead interrupt affected work; automatic
adoption does not bypass those checks.

Retain the connected client and its typed resource handles rather than
rebuilding them after transport changes. Still-bound KV and Store handles, job
references, and new calls select an eligible connection for each exchange;
removed bindings remain invalid. Jobs and durable event intake keep bounded
receiving capacity, and each delivery retains its receiving connection through
disposition.

A connected socket is not proof of usable application authorization: fresh work
needs current, unexpired own authority. The revocation mirror never holds up
work. Requests on the client's own session are sent whether or not the mirror is
current, and peers are checked against the revocations observed so far while the
mirror catches up in the background. Auth and the broker enforce revocation of
the client's own session; an observed revocation of a peer stays in force across
reconnects.
