# Design: Service Updates

Status: implemented on `oauth`.

A running service carries its own IDL. When a new build connects with a
participant that differs from the revision its instance runs, the service
submits its IDL to Auth. Auth applies an update that asks for nothing new at
once, and holds one that asks for new access until an administrator approves it.

The administrator-driven path (`trellis svc create|apply`) stays; like an
approved update, it accepts the APIs the build provides and the ones it uses
that the catalog does not hold yet. The Console's Add service form installs
the same way from just the service's `trellis.toml` and `.trellis` files: Auth
builds the evidence with `Auth.Packages.Resolve`, taking dependencies from the
packages it holds and asking the administrator for files of any it lacks (see
[server-side resolution](../contracts/trellis-idl.md#server-side-resolution)).
A service update is the same install, started by the service.

## Principles

- An instance runs exactly one installed participant revision. It moves to a
  newer revision only when that revision's participant digest equals the digest
  of the binary that connects.
- An API the deployment already provides may change compatibly without
  approval: Auth accepts the new revision while applying the update.
- Starting to provide an API waits for an administrator. Providing an API
  another deployment already serves also needs the administrator to acknowledge
  it explicitly: every deployment serving an API joins one queue group, so
  callers' requests are split at random between the two services, which keep
  separate data. Capacity, host moves, and rolling upgrades use more instances of
  one deployment instead.
- What a service consumes waits for approval too: a capability the deployment
  did not already select, or a resource it does not declare now or declares
  with more room or more events.
- Services are added in any order. A build's package evidence carries the
  verified source of every API it uses, so approving it also accepts each used
  API the catalog holds no definition of yet, under the approver's authority.
  A consumer only adds an API the catalog lacks; it never changes an accepted
  one. When the provider arrives later, its definition is checked against that
  accepted one like any other revision, so a provider older than the version
  its consumers were built against is refused as an incompatible change. Adding
  an API to the catalog for a consumer always waits for an administrator.
- Dropping something only takes access away. An omitted resource is detached,
  and its data stays until an administrator removes it with `Resources.Remove`.
  Declaring it again asks to reattach that same storage, which needs approval
  like any other resource; approving it brings the kept data back, so a bad
  update followed by a fix loses nothing.

## Flow

1. The service connects with its provisioned identity seed as usual. Admission
   authorizes the instance's installed revision, and the signed bootstrap
   authorization names that revision's participant digest.
2. The SDK compares that digest with its generated participant digest. Equal
   digests continue the ordinary connection.
3. On a mismatch the SDK calls `Auth.ServiceUpdates.Submit` with its package
   evidence. Every service instance holds `trellis.auth.v1:serviceUpdates.submit`
   automatically, the way it holds `trellis.health.v1:health.report`.
4. Auth compiles the evidence, checks it names the deployment's participant, and
   compares it with the deployment's current installed revision:
   - The same digest moves the instance to that revision (an administrator
     already applied it). The result is `applied`.
   - Otherwise Auth computes the changes. With no requested change it installs
     the new revision, moves the instance, and returns `applied`.
   - With requested changes it records a `pending` update, superseding any older
     pending update for the deployment, and returns its review URL.
5. On `applied` the SDK closes its connection and connects again, now under the
   new revision. On `pending` it logs the review URL and prints it as a terminal
   QR code, then polls `Auth.ServiceUpdates.Status` with bounded backoff until
   the update is applied, rejected, or superseded. It never serves the new
   build's handlers under the old revision's authority.
6. An implemented API whose definition changed incompatibly with the accepted
   one fails the submission. That change breaks callers and needs an
   administrator to force-replace the API first.
7. After a force-replace, the deployment's installed build no longer answers
   for the accepted API. Admission then treats its instances like a waiting
   claim: their sessions hold only `serviceUpdates.submit` and their bootstrap
   names no participant digest. A build that implements the replacement
   submits itself and installs like any other update; the old build's
   submission fails until it is replaced.
8. The same holds for an instance still pinned to an earlier build that the
   deployment's current revision no longer accepts, for example after an
   administrator applies a package whose build provides the next major of an
   API. The pinned build has no authority left, so its instances get the
   submit-only session; the new build submits itself and, matching the applied
   revision, moves the instance onto it at once.

Moving an instance re-grants its direct capabilities to match the new revision's
selection, removes capabilities the revision no longer selects, and enqueues
deployment enforcement, so sessions of the old revision are re-evaluated.
Resource materialization for the new revision runs after the commit through the
same owner as instance provisioning; approving an already applied update again
retries it, which the Console offers as "Try again" when setup fails.

## Changes

`AuthServiceUpdateChanges` is what the review screen shows:

- `addedCapabilities`, `addedResources`, `reattachedResources`,
  `changedResources`, `addedApis`: what the update asks for; any of them makes
  the update wait for approval.
- `sharedApis`: the added APIs another deployment already serves. Approving an
  update with any requires `acknowledgeSharedApis`; the Console asks for it with
  a warning, a checkbox, and a confirmation, and the CLI with
  `--acknowledge-shared-apis`.
- `removedCapabilities`, `removedResources`, `removedApis`: what the service
  gives up. Removed resources keep their data.
- `acceptedApis`: compatible API revisions applying the update accepts.
- `acceptedUsedApis`: APIs the build uses, without providing them, that the
  catalog holds no definition of; applying the update accepts them from the
  build's evidence. Any of them makes the update wait for approval.

Approval recomputes the changes, so an API another deployment started serving
after the submission still needs the acknowledgement.

Auth enforces the acknowledgement on every path that makes a deployment serve
an API: `Deployments.Create` and `Deployments.Apply` take the same
`acknowledgeSharedApis` and refuse without it (`trellis svc create|apply
--acknowledge-shared-apis`; the Console's add-service form shows the warning and
checkbox). No client can install a shared API without it.

**HTTP bridge.** A compatible provider update also
waits for review if changed `grants` text would invalidate a current
service-account approval. Show the affected keys and subscriptions and let
authorized administrators [renew selected approvals](./http-keys.md#approval-records)
in the same transaction. Personal approvals remain with their owners.
Built-in upgrades continue automatically. This waiting reason is not part
of the current `AuthServiceUpdateChanges` contract.

## Approval

The review URL is
`<origin>/console/admin/services/<deploymentId>?update=<updateId>`, absent when
the installation serves no Console; the SDK then prints the
`trellis svc <deployment-id> approve` command instead. The Console
opens the update over the service's page; the CLI shows the same changes with
`trellis svc <deployment-id> updates` and decides with
`trellis svc <deployment-id> approve|reject <update-id>`.

`Auth.ServiceUpdates.Decide` requires `trellis.auth.v1:users.manage`, and
`trellis.auth.v1:platform.manage` when the update adds an administrative
capability. Approval rechecks inside its transaction that the update is still
pending and that the deployment's binding has not changed since submission; a
changed binding supersedes the update and the service submits again.

A decided update carries `decidedBy`: `user`, with the user's ID and display
name, when a person approved or rejected it, and `automatic` when no person
did, as when a build that asked for nothing new installed itself. The Console's
update history shows it beside each update. `ServiceInstances.List` reports
each instance's `state` (`active`, `disabled`, or `removed`) and `upToDate`,
whether it holds the deployment's installed revision; an instance that does not
cannot be enabled until it connects with that build.

It also reports what an upgrade needs to watch: `participantDigest`, the build
the instance's installed revision names; `connectedAt`, when its current
logical connection began (the first session issued for a runtime ID that still
has an admitted attachment), absent while it is not connected; and, while it is
connected, `waiting`: the pending `update` its build submitted, with the review
URL, and the `missingSettings` its installed build requires and has no value
for, with the Console's `settingsUrl`. Auth cannot see what a connected
instance does after that; its heartbeat says, through `phase` (`connecting`,
`serving`, `stopping`). The Console's service page and `trellis svc <ID>
instances` join the two the same way: not connected is `offline`; the latest
heartbeat sent on this connection gives its phase; before one arrives the
instance is `waitingForApproval`, then `waitingForSettings`, else `starting`.
A connected instance whose heartbeat still reports `connecting` is `starting`
too: connected, not serving yet. When the heartbeats of a connected instance
stop, the Health Runtime marks it `offline`; the instance keeps the phase it
last reported, its health reads `offline` ("Heartbeats stopped" in the
Console), and the checks it last reported are not shown as failing now. A
heartbeat from an earlier connection never counts.
The build is the heartbeat's digest and version, or the installed digest, and is
current when it equals the deployment's installed build.

## Built-in services

Trellis's own services (`trellis.platform`, `trellis.healthRuntime`,
`trellis.jobsRuntime`, `trellis.eventsRuntime`) ship inside `trellis-server`.
When a server upgrade changes one, startup finds its identity installed at a
different participant digest and applies the new build as an update: it
accepts the compatible API revisions, installs the next revision, and moves the
existing instance onto it, under the same identity. The update is recorded as
applied by the bootstrap administrator. It needs no approval, even when the new
build asks for new capabilities or resources, because the operator chose the
build by upgrading the server.

Only the binary's own definitions of `trellis.*` APIs are ever accepted, so
this path cannot install anything else.

A stable release never refuses to upgrade an installation made by an earlier
stable release. Within an API version, built-in changes stay compatible; a
breaking change is a new API version served alongside the old one. From the
first stable release, the Pipeline proves it before publishing by upgrading an
installation the previous stable release made.

Release candidates may break each other. An incompatible change to a built-in
API stops a candidate's startup with an error naming the built-in. Before
installing any built-in, startup tries every one this process runs in a single
transaction it rolls back, so the refusal leaves all of them at the revision
they had, including any that this server could have upgraded. The previous
server still starts on the installation.

## Service claims

A claim is a service deployment for a service the administrator does not know
beforehand, such as a third party's. `Auth.ServiceClaims.Create` takes a name
and the service's identity public key; the service's owner keeps the private
seed. The claim holds no IDL, so it takes whatever service first connects with
that identity.

- Admission accepts a waiting claim's identity and binds its session to the
  claim with no participant (`SessionBinding::Service` with an empty
  `participantId`). Its only capability is `serviceUpdates.submit`, and its
  bootstrap carries no participant digest and no resources.
- The connecting SDK sees a digest no build has, so it submits itself, naming
  its participant in `Submit`. Nothing is installed, so the update always waits
  for an administrator and lists everything the service asks for.
- Approving it installs a deployment from the submitted build (accepting the
  APIs it provides and the unaccepted ones it uses, like `Deployments.Create`),
  provisions an instance holding
  the claim's identity, moves the update to that deployment, and retires the
  waiting session. The service connects again as that instance. The claim
  records the deployment it became.
- Rejecting the update leaves the claim waiting for another submission.
  `Auth.ServiceClaims.Remove` turns the identity away and rejects anything
  pending.

`trellis svc <name> create --public-key <key>` without `--source` creates a
claim for the public key the service's owner made with `trellis keys new`;
without `--public-key` it generates the identity and prints its seed once. The
Console's Add service form makes a claim when no IDL is given; it either
generates the key pair in the browser and shows the seed once, or takes a public
key the service's owner supplies. Only the public key reaches Auth either way.
While waiting, the review URL names the claim:
`<origin>/console/admin/services/<claimId>?update=<updateId>`.

## Non-goals

- Updating device participants this way: devices use activation review.
- Approving incompatible API replacements from the update screen.
- Deleting resources as part of an update.
