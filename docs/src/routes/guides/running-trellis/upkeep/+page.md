---
title: "Keep Trellis running"
description: "Diagnose a deployment with trellis doctor, upgrade the server, keep certificates current, know what a failure costs, find a failure from its reference, back up and restore, reset the administrator password, use the nats CLI, find out why a server answers 503, run jobs, health or events on their own server, run a second Trellis on one machine, and start over."
---

## Diagnose a deployment

Start with `trellis doctor`. It needs an administrator's sign-in, not a shell
on the server's host:

```sh
trellis login https://trellis.example.com
trellis doctor
```

It prints one section for each part of the installation, each marked `✓` (ok),
`!` (warning) or `✗` (problem), with one line for each thing that needs
attention:

- **Server**: the version, the installation ID, the mode of the process that
  answered, and when it started.
- **Health**: each service deployment and the state of its instances. An
  instance waiting for settings names them, one waiting for an administrator
  to approve its update says so, and every degraded or failed check is listed
  with its message, including Auth's `enforcement` check and each
  `webhook:<endpoint>` check. A connected instance that hasn't reported its
  health yet is a warning. Devices appear only when they report degraded or
  unhealthy: the 20 worst by name, then one line counting the rest, which
  still count toward the section's status. A health record the server couldn't read is a problem, named as
  such, and the instances it was for show as unknown, never as healthy.
- **JetStream**: storage and memory used and reserved against the account's
  and the server's limits, a warning at 85% of a limit, and a problem for each
  stream NATS refused for lack of room. These are the numbers from
  `trellis storage`. It's also a problem when NATS has stopped expiring the
  runtime lease records (see
  [Trellis answers 503 and says lease records aren't expiring](#trellis-answers-503-and-says-lease-records-arent-expiring)).
- **Disk**: free and total space of the file system holding the Trellis data
  folder, where the Auth database lives. Under 10% or 1 GiB free is a
  warning, and under 2% or 200 MiB a problem. The byte floors matter on small
  disks, the shares on large ones. A full disk stops more than Trellis's own
  databases: a NATS server storing on it stops storing messages, and stops
  expiring them, until it restarts.
- **Certificates**: the subject, issuer and expiry of the certificate the
  Trellis listener serves, and of the CA behind a generated one; a warning
  within 30 days of expiry and a problem once expired. A certificate file the
  server can't read is a problem too; the listener keeps serving TLS with the
  certificate it loaded, and the Console says so rather than plain HTTP.
- **Recent server failures**: the last 20 failures the server showed someone
  as a reference, with the route, code and error from their log line. A
  failure in the last hour is a warning. The server keeps the last 50 in
  memory, so a restart empties the list; the log keeps them all (see
  [Find a failure from its reference](#find-a-failure-from-its-reference)).
- **Background work**: Auth enforcement whose pages keep failing, which is a
  problem because the sessions it should end stay usable, and Auth effects or
  health status events set aside because trying again can't help.

`trellis doctor` exits non-zero when anything is a warning or a problem, so a
script or a monitoring check can run it. `trellis doctor --format json` prints
the same report as JSON. The Console's Diagnostics page, under Platform, shows
it too. Both read `Auth.Runtime.Diagnostics`, which needs the
`trellis.auth.v1:diagnostics.read` capability; the Administrator role has it.

The report comes from the process serving Auth. While Auth stands by, nothing
answers it, and sign-in fails too. `trellis doctor` then reads the server's
`/readyz` answer instead, prints why each part of the server stands by as a
problem, and exits non-zero. With `--format json` that report has only its
`server` section.

When health runs on another
host (see [Run jobs, health or events on their own server](#run-jobs-health-or-events-on-their-own-server)),
the Health section shows what Auth knows of each instance and says that the
health reports aren't on this host, and the failures listed are only that
process's.

## Upgrade

```sh
trellis-server upgrade --prerelease
```

Restart the server to run the new version. `trellis-server upgrade --check`
reports whether there is one.

If the new version changes one of Trellis's own services, the first start
installs the new build under the same identity, and the Console lists it as an
applied update. A stable release always upgrades an installation made by an
earlier stable release.

Release candidates can break each other. When one can't take an installation
made by an earlier candidate, it stops before serving anything and names the
service. The installation is left as it was, so the version you had before
still starts.

## Generated certificates

An installation with `mode = "generated"` serves a certificate Trellis made
from its own CA. Each replica checks PostgreSQL at startup and twice a day.
When the certificate has 30 days or less left, Trellis renews it under the
same CA if the hostnames are unchanged and the CA has more than 30 days left.
Each listener picks up the new files within seconds of its check.
`trellis-server tls status` shows when it expires and the CA's fingerprint.

Certificates you supply (`mode = "tls"`) are yours to renew. Replace the files
in place; Trellis reloads them by itself.

## Disk use

The Console's Health page lists how much disk each kind of Trellis data takes,
how many records it holds, how old the oldest one is, and how long it's kept.
`trellis storage` prints the same.

Both also show NATS JetStream's storage and memory: what Trellis uses, what
its streams reserve, and the limits of its account and of the NATS server.
A stream with a size bound reserves all of it as soon as it exists, so a
broker can run out of room while holding little. NATS sizes its own limit
from the free disk when `nats.conf` sets no `max_file_store`, about a gigabyte
on a small VM. The status turns degraded when anything reaches 85% of a limit,
and while NATS refuses a stream Trellis needs, with what was refused and the
numbers. Trellis keeps trying with backoff and logs the refusal once, then
every ten minutes; free disk, raise `max_file_store`, or remove streams you
don't need, and it recovers by itself. A stream the server needs at startup
works the same way: the server waits, logs what didn't fit, and starts once
there is room. A service or app write that doesn't fit fails with a
resource-exhausted error naming the KV, store, State, job queue or event it
was for, and nothing is written. Stopping the server while NATS is full still
exits cleanly: it logs the ownership leases it couldn't release, and those
lapse on their own. A broker Trellis runs itself keeps the
`max_file_store` and `max_memory_store` you set in the `jetstream` block of
`nats.conf`.
The `trellis.storage.bytes`, `trellis.storage.records` and
`trellis.storage.oldest.age` gauges refresh every 15 seconds for JetStream
and every five minutes for PostgreSQL. Database gauges use PostgreSQL's
estimated row counts and on-disk sizes. Run `trellis storage` for fresh
counts and the logical size of recorded events and dead letters. On-disk
sizes can include space freed by expired records.

Trellis removes old data on its own. These settings in `config.toml` change how
long it keeps it:

```toml
[events]
history_retention_days = 90      # Event replay and the history the Console searches
dead_letter_retention_days = 90  # failed deliveries after they're resolved or dismissed

[jobs]
history_retention_days = 30      # finished jobs, and how long a job waits for a worker

[health]
history_retention_days = 30
transport_retention_hours = 168
# transport_max_bytes = 268435456  # unset: no size bound
```

A delivery confirmation belongs in application Events. A truck's radio
going offline belongs in Health. Signing in to the fleet dashboard produces
an Auth notice. These records have different audiences and retention needs.

JetStream stores heartbeats and status changes directly in
`TRELLIS_HEALTH`. The stream keeps seven days by default. An explicit
`transport_retention_hours` setting still takes precedence. A byte limit
can shorten that window. The 30-day setting above controls projected
history, including status intervals and metric buckets.
`TRELLIS_AUTH_NOTICES` keeps connection, session, issuer, account flow and
configuration notifications for seven days. Auth retains its security audit
and verification evidence separately.

**Upgrade the server and SDKs together.** Drain publishers, back up the
installation, stop old processes and upgrade all server roles before
reconnecting rebuilt clients. The server updates the existing Health stream
in place and creates the Auth stream. Old signed records stay at their
original sequences until expiry. Earlier Auth and status entries remain
searchable in Events. New entries go to their respective streams. Use
`Health.Inspect` for participant history. Replace external subscriptions to
old platform subjects with the regenerated descriptors.

The Console searches a PostgreSQL index of application Events. When you
open a new Event, the server retrieves the original headers and body from
JetStream. It checks the subject and a digest of the entire message before
returning it. If the message has expired, its summary may still appear
in search, but inspection returns `NotFoundError`. The upgrade keeps
previously recorded copies readable in PostgreSQL until they expire.
Include both PostgreSQL and JetStream in backups.
The same history setting controls replay from JetStream and the Console's
searchable history. JetStream counts from receipt and the database counts
from recording. An index that fell behind can retain rows longer. A restore
from the stream alone can rebuild only the messages still there.

Plan for more broker storage on upgrade. Previously the Event stream kept
seven days. With the default 90-day window this can eventually use about
13 times the space for application traffic at a steady rate. New heartbeats
and Auth notices no longer count toward that space. Raising retention cannot
bring back expired messages.

A change takes effect at the next start, and a shorter time removes what it no
longer covers. Failed deliveries nobody has dealt with are kept however old
they are, because a retry needs the original event. The
`dead_letter_retention_days` setting must cover the Event window to prevent
a repeated failure from reopening an expired entry. If omitted, it defaults
to the longer of 90 days and the Event window. If you
replay a resolved or dismissed failed delivery just as retention removes it, the replay
fails again with an error saying retention removed the original while the
replay was being accepted. It can't be replayed after that; dismiss it.

Failed and dead jobs are kept however old they are, because a retry or replay
needs their payload. A job that no worker picks up within the jobs
`history_retention_days` is marked expired, with an error saying no worker
claimed it, instead of waiting forever. If its service is going to stay
offline longer than that, raise the setting before then.

## What a failure costs

[PostgreSQL](/guides/running-trellis/postgres) holds the platform, Jobs,
Health, Events and Webhooks schemas. JetStream holds the event and job streams,
KV buckets and stored files. Keep the installation configuration and secrets
with your recovery material.

- After a Trellis restart, workers can receive an unfinished job again. A
  scheduled job committed to the PostgreSQL outbox stays there until
  JetStream acknowledges publication.
- After a NATS restart, services reconnect and resume from retained data.
- A long-running transaction can hold up writes. If requests time out,
  check PostgreSQL for blocked transactions and the server logs for failed work.
- One item fails the same way every time it is tried: Trellis logs it once at
  error with its ID and goes on with the rest. An Auth step that can't finish,
  such as publishing a revocation or an event, is set aside in the platform
  database and kept for 30 days for you to inspect. Access enforcement
  that keeps failing is tried again every minute, logged once an hour, and
  shows as degraded Auth health on the Console's Health page, naming the work,
  until it succeeds.
- After a power failure, recovery depends on PostgreSQL durability settings,
  storage and the NATS JetStream `sync_interval`. With a single copy of a
  stream, a longer flush interval puts more recent writes at risk.
- If storage is lost, restore a complete backup. Changes since that recovery
  point may be lost.

Point replicas at the same PostgreSQL database and NATS cluster and use the
same `secrets.toml`. Leases coordinate ownership of some background work.
Schedulers can claim different due jobs concurrently. Trellis checks the
database's JetStream identity at startup. Recreating empty streams by hand
cannot recover the data.

## Find a failure from its reference

When a request fails because something went wrong on the server, the Console
says `Something went wrong on the server. Reference: 01KAQ7Z3M4R5S6T7V8W9X0Y1Z2`
and the CLI ends its error with `Reference: 01KAQ7Z3M4R5S6T7V8W9X0Y1Z2`. The
reference is the error's ID. The process that failed wrote one log line with
that ID, and that line has the cause the caller wasn't shown.

Look in the log of the process that answered the request: `trellis-server` for
Auth, the Console's APIs, jobs, health, events and state, and the service's
own log for a service's API. With systemd:

```sh
sudo journalctl -u trellis | grep 01KAQ7Z3M4R5S6T7V8W9X0Y1Z2
```

With Podman, `podman logs trellis 2>&1 | grep ...` does the same. When
`trellis-server` doesn't write to a terminal, each line is JSON and the fields
are under `fields`, so `jq 'select(.fields.error_id == "01KAQ...")'` finds it
too. Services written with the Trellis SDKs use the same field names in Rust
and TypeScript:

| Field                                | What it is                                                  |
| ------------------------------------ | ----------------------------------------------------------- |
| `error_id`                           | The reference the caller was shown                          |
| `request_id`                         | The request's ID, also in the caller's error as `requestId` |
| `trace_id`                           | The W3C trace, when the caller or the service traced it     |
| `route`                              | The RPC, Operation, Live, event or job type                 |
| `service`                            | The service that failed                                     |
| `caller_principal`, `caller_session` | Who asked: their principal and authorization session        |
| `error_type`, `code`                 | The error's type and code, as the caller got them           |
| `error`, `cause`                     | What went wrong and why. The caller never gets these        |

A failure the service caused logs at `error`. A refusal, such as a missing
permission, logs at `warn`, and a declared outcome such as "not found" or
invalid input at `info`. With `trace_id`, the same request can be followed
through your trace backend. A failed job's reference is its job ID, a failed
event delivery's is the event's ID, a failed Operation's is its Operation ID,
and a webhook request's is its attempt ID; each log line carries that ID.

Sign-in, the Portal and enrollment work the same way. When `trellis-server`
can't answer one of these requests, such as an OIDC provider it can't reach,
the Portal page says `Reference: <id>`, an OAuth client gets it at the end of
the `server_error` description, and a service or device that couldn't enroll
ends its error with it. That ID is the request's own, so the line has
`error_id` and `request_id` both set to it, and `route` is the method and path,
such as `GET /portal/oidc/01KAQ.../begin`. The response's `Trellis-Reference`
header carries the same ID.

## Back up

```sh
trellis-server backup /backups/trellis-$(date +%F)
```

The server can keep running. PostgreSQL and NATS must be reachable. Back up a `--dev`
installation while it runs: its NATS runs only while Trellis does. Name the
installation with `--config`, `--user` or `--system` as for every command. The
folder must be new or empty, and only its owner can read it, since it holds
every key the installation has. That includes the storage key that seals
service secrets, so anyone who can read a backup can read them too (see
[How Auth stores them](/guides/settings-and-secrets#how-auth-stores-them)).

A backup holds:

- `config.toml`, `secrets.toml`, `nats.conf` when there is one, and every file
  the config names: the NATS `system.creds` and operator signing key, the NATS
  CA, and the certificate and key of `tls` transport
- `databases/postgres.json`, one consistent logical snapshot of all five
  PostgreSQL schemas, including their sequence state
- generated TLS files in the data folder's `tls/` directory
- JetStream snapshots for the installation and workspace tenants, including
  consumers and excluding the lease bucket
- `manifest.json`, written last, with the versions, the installation's ID,
  the JetStream identity, the time, and a SHA-256 for every file

The PostgreSQL snapshot precedes the stream snapshots. A folder without
`manifest.json` is incomplete. Backup streams PostgreSQL rows to disk.
Restore scans the file for row boundaries, then reads batches in foreign-key
order. Allow disk space for all retained history. Large individual rows
still need to fit in memory, and binary data takes about twice its original
size in the JSON file.

Before it copies the streams, `backup` checks that the NATS it reached belongs
to this installation and this platform database, the same check a start
makes. If `[nats] servers` or the Trellis NATS user points at another
installation's broker, or at a broker no Trellis has started against yet, the
backup fails without writing `manifest.json`.

The NATS server's own config file, such as a `nats-1.conf` that
`trellis-server nats new` wrote, is not in the backup. It holds the operator
and no data. Keep it with the NATS host's other config.

Run a backup at least daily, and before every upgrade. What you can lose is
the time since the last one. Keep the backups off the machine they came from.

## Restore

A backup restores onto the release that took it. Once Trellis has stable
releases, one taken by an earlier stable release also restores onto a newer
one, and `restore` migrates its databases forward. Before then, `restore`
refuses a backup from another release; move the installation with
[`trellis-server export` and `import`](/guides/move-an-installation) instead.

Stop the installation before restoring it. For a recovery drill, use an
isolated broker and an empty PostgreSQL database. A fresh configuration folder
alone does not change the database named by the backup.

```sh
trellis-server restore /backups/trellis-2026-11-18 --config /srv/trellis \
  --database-url "$RECOVERY_DATABASE_URL"
```

`--database-url` or `TRELLIS_STORAGE_URL` selects the restore destination.
Otherwise Trellis uses the archived storage URL. A populated target requires
`--force` unless restoring the same installation to its existing database.
**Forcing a restore can overwrite the target's Trellis data.**

`restore` checks every file against the manifest before it writes anything.
It refuses a folder that holds an installation with another ID, and a file the
config names outside the folder (a certificate, say) that exists with other
contents. The folder's ID is the one its server would start with:
`[auth] instance_id` in `config.toml` if set, otherwise the one in
`secrets.toml`. A `config.toml` that won't load is refused as well, since
its ID can't be checked. `--force` replaces all of these. Files outside the
installation folder go back to the paths they had.

The streams wait in the data folder's `restore/` until the next start. Give
that start a NATS whose JetStream store is empty: a new NATS host, or the old
one with its data folder removed. The first start of the platform role (or
`all`) loads every stream before anything else runs, and refuses a NATS that
already has one of them. Start the platform role before any split role, which would otherwise create
its streams empty.

If the restore is interrupted, whether `restore` itself or the start that
loads the streams, run it again: the same `trellis-server restore` command,
then start the server. No `--force` is needed for the installation's own
backup. That start first deletes the streams the interrupted one loaded,
provided NATS holds nothing else, then loads them all again.

After loading, the Jobs, Health and Events projections replay their streams
from the start, so they catch up on whatever reached the streams after the
PostgreSQL snapshot. Leases start over.

Test a restore. Restore a recent backup on a spare machine or folder, start
it, and sign in. Trellis's test suite runs this drill on every change: it
backs up a running installation, deletes its folder and its broker's store,
restores, and checks that a user signs in with the same password, that a
session from before the backup refreshes, that a finished job is still listed,
and that a stored file reads back byte for byte.

## Use the `nats` CLI

`trellis-server nats <user>` runs the [`nats` CLI](https://github.com/nats-io/natscli)
as one of the installation's NATS users, with its address and CA already set:

```sh
trellis-server nats system server report jetstream
trellis-server nats trellis stream ls
trellis-server nats trellis --config ~/trellis-two kv ls
```

`system` sees servers, accounts and connections. `trellis` is the account
services run in, with its streams and buckets. The credentials exist on disk
only while `nats` runs. `--print` writes them to standard output instead, for
a saved `nats context`.

`[nats] replicas` sets how many copies JetStream keeps of every Trellis stream, KV
bucket, and object store (`1` by default; `3` for a three-node NATS cluster).
`[leases] replicas` overrides the replica count of the lease bucket alone.

The parts of Trellis that must run once (Auth, jobs, health and events) each
hold a lease in that bucket while they run. A server that loses a lease, for
example because NATS couldn't renew it in time on a loaded machine, stops only
that part and keeps the rest running. It starts the part again as soon as the
lease is free. A second server for the same NATS waits this way too, and takes
over whichever parts the first one stops running, given the state those parts
need (see [What a failure costs](#what-a-failure-costs)). `/readyz` reports a server
unready while Auth runs elsewhere, since Auth's pages and sign-in are what its
listener serves. While a part stands by, `/readyz` says why under
`standingBy`, one entry for each part, and Auth's pages answer 503 with
Auth's reason as plain text:

```json
{
  "version": "…",
  "mode": "all",
  "processId": 4242,
  "standingBy": {
    "platform": "another Trellis runtime holds the lease platform.owner in trellis_runtime_leases; this one takes the work over when that lease is released or expires"
  }
}
```

A renewal NATS refuses is logged with NATS's own answer, as in `NATS refused
to store the lease: insufficient resources (code 503, error code 10023)`. A
renewal NATS doesn't answer at all is logged as `The lease bucket stopped
answering`; look in the NATS log for a storage error.

## Trellis answers 503 and says lease records aren't expiring

When the disk under NATS fills, NATS can mark a stream with a critical write
error. Its log shows a line like this one:

```text
[ERR] Filestore [KV_trellis_runtime_leases] Critical write error: write …/msgs/1.blk: no space left on device
```

From then on that stream takes no writes and expires nothing until NATS
restarts, even after disk space is freed. Each lease record in it stays, so
no Trellis server can take the part that lease belongs to. A server that
starts then stands by, and finds that the bucket holds a record older than
the lease lifetime plus one renewal interval, which can't happen while NATS
expires it. It logs this at error, once a minute while it lasts:

```text
NATS has stopped expiring the runtime lease records (KV_trellis_runtime_leases holds a record from 2026-11-24T04:24:16Z, older than its 30s lifetime). NATS usually does this after a storage write error such as a full disk. Free disk space on the NATS host and restart NATS.
```

The same message is the platform's reason under `standingBy` in `/readyz`
and in every 503 from Auth's pages. `trellis doctor` reports it as a problem
too: in the JetStream section while Auth runs, and from `/readyz` while it
stands by.

The age comes from the NATS server's own clock, never the Trellis host's, so
clock skew between the two hosts can't make a healthy bucket look stuck. If
the server doesn't send its clock with the stream info, the age is unknown:
`trellis doctor` gives a warning saying so, and the server judges nothing
from it. Once the message has appeared, it stays the reason until the server
sees NATS expiring the records again. A check that fails or times out, as
while NATS is frozen, changes nothing and logs no recovery. Until a stuck
record is found, a lease another server holds reads as `another Trellis
runtime holds the lease …`.

To recover, free disk space on the NATS host, then restart NATS. The records
expire again, and the Trellis server takes its leases within one renewal
interval and serves, with no restart of its own. Restarting NATS is the fix
for any other stream the NATS log names with the same error, too.

## Run jobs, health or events on their own server

By default one server runs every part. To run a part on its own, name it after
the options:

```sh
trellis-server --config /srv/trellis platform
trellis-server --config /srv/trellis-jobs jobs
```

The parts are `platform` (Auth, sign-in and the Console), `jobs`, `health` and
`events`. Start the platform first. Its first start creates the installation's
keys and NATS accounts.

A server for one part needs the platform's `public_origin`, and its `[nats]
servers` and `ca_certificate` when it has one, in its `config.toml`. From the
platform's `secrets.toml` it needs the installation's `instance_id`, the
`trellis` NATS user and that part's key under `[live_providers]`. It keeps its
own database. Leave the platform's
`secrets.toml` whole: the platform checks each part's key against its own copy.

When a part starts, it asks Auth to set up the part's built-in service, then
connects it. Auth does this only for a request signed with that part's key, so
nothing else on the NATS account can set one up. Until Auth answers, the part
holds its lease and waits, and its `/readyz` reports it unready. A part whose
key doesn't match the platform's stops with an error that names the key.

Run every part at the platform's version. Auth sets a part up from its own
build, so upgrade the platform first and the other parts after it. A second
server for the same part waits for the lease, as described above, and takes
over when the first one stops.

## Reset the administrator password

Start the server once with `--reset-admin`. It prints a reset link that lasts
five minutes and cancels any earlier ones. Resetting keeps the account and
everything it's allowed to do, and signs it out everywhere.

This is the only way to reset the first administrator; other administrators
can't do it from the Console.

## Run a second Trellis on the same machine

Give it its own folder, then its own ports:

```sh
trellis-server --dev --config ~/trellis-two
```

The first start creates the folder with the usual ports, so if the first
installation is running it stops at the port that's taken. Edit `port` under
`[http]` and the ports in `nats.conf`, then start it again. For one run,
`--local-nats-ports=4223,8223,8081` (native, monitoring, WebSocket) moves NATS
without touching the installation.

Use a separate PostgreSQL database and NATS store for each installation.
Removing a configuration folder leaves data in any external database.

Never point one installation's database at another's NATS data. Trellis
notices and refuses to start, but it's better not to find out that way.

## Start over

To throw away the development installation and everything it stored, stop
the server and delete its folder:

```sh
rm -rf ~/.local/share/trellis/dev
```

The next `trellis-server --dev` creates a fresh one. Any other installation is
the folder holding its `config.toml`, `secrets.toml` and `var/`. A `--system`
installation keeps its data in `/var/lib/trellis` instead. Deleting a
production installation's `secrets.toml` loses its keys, and every session and
service registration with them; its NATS accounts stay on the NATS servers
until the operator removes them.
