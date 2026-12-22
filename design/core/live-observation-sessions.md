---
title: Live Observation Sessions
description: Signed, connection-owned transport for Live and Operation live observation.
---

# Live Observation Sessions

A **live observation session** is the ephemeral, caller-specific live transport
behind a Live `Watch` or an Operation observation. It replaces the older
indefinite request/reply reply-inbox stream. Ordinary RPCs and finite Operation
controls remain request/reply.

This document is the architecture contract for that transport. The exact wire
schemas, constants, and error codes live in the shared protocol crate
(`trellis-protocol`) and are consumed by generated TypeScript and Rust clients.

## Model

- A **Live** is an ephemeral caller-specific live view. Closing an observation
  ends only that view.
- An **Operation** is durable work. Its observer is ephemeral and does not own
  the executor; closing an observation never cancels, restarts, or changes the
  ownership of durable execution.
- One authenticated connection owns one live session manager. There is no
  central live-session database and no relay.
- Live transport is **bounded but not durable**: it flow-controls and
  acknowledges lifecycle transitions over Core NATS, does not retransmit
  application data, and does not promise exactly-once business processing.

## Delivery under pressure

A standalone Live action declares which source values the application may miss.
Ordered delivery is the default. Operation observers keep their existing
ordered handoff and separate snapshot rules.

- `ordered` waits for frame and byte credit before advancing the source.
- `latest` keeps one unsent snapshot per observation. A newer value replaces
  the pending one. Credit alone resumes delivery even if the source is quiet.
  The receiver also replaces the unread snapshot after each verified,
  contiguous admission. A read takes the newest verified snapshot available
  at that instant. Normal completion waits for the final snapshot. An error,
  closure or authority loss can interrupt that wait.
- `best_effort` discards the current sample if it cannot fit. No pending
  sample survives for a later credit update.

Latest allows 16 outstanding frames and best effort six. Both retain the
1 MiB encoded byte budget. A pending snapshot is outside that ledger and
must fit the negotiated single-frame bound.

Applications can use a bounded SDK stream adapter to keep the newest pending
value per application-selected key. Use ordered Live between the adapters.
The provider can replace a pending value before emission. The reader can
replace a value after verification and handoff. Neither endpoint needs to
know the other's selector or capacity. The contract and proof cover the
ordinary event. There is no per-key wire sequence, permission or credit.
Taking an item into the reader's adapter counts as application consumption.

The adapter queues distinct keys in order of first arrival. Replacement
keeps a key's turn. A new key at capacity stalls the source with one waiting
input, while the consumer drains pending keys. The key count bounds entries,
not their size. Budget for application objects separately from encoded Live
bytes. Normal completion drains all keys. Cancellation can discard the queue.
Use this for absolute snapshots, never for changes that must all be applied.

The provider validates values and applies its admission policy before assigning
DATA sequences or signing. A successful source emission may therefore be
superseded or discarded. Every admitted frame still passes the ordinary
authority checks, proof verification, contiguous sequence checks and decoding.
A replaced snapshot releases its local payload immediately. Its sequence
slot and byte charge remain outstanding until an application read releases
the contiguous prefix containing that slot. A browser that reads its socket while rendering is paused
cannot generate unlimited credit.
An invalid frame, missing published sequence or oversize value remains an
error. Include a source ordinal in the event if skipped samples matter.

## Wire flow

1. The consumer reserves a local slot, generates a fresh open ID and subscribes
   to delivery for that opening. On the same ordered connection it then sends
   one bounded opening request to the exact compiled Live base with a
   fresh request-proof reply inbox. An Operation watch opening is carried on the
   existing Operation control route. Only a broker no-responders reply
   permits resending the same signed opening. While a reconnecting provider
   restores its subscriptions, the first four pauses are 20 ms each and
   the next four are 60 ms each. Subsequent waits
   double from 80 ms up to one second. Retries must fit within the five-second availability
   window and the caller's original deadline. The caller checks the deadline
   before every send so a late opening never reserves a session.
2. The provider authenticates the exact Live `Subscribe` (or Operation
   `Observe`) authority, reserves a session, and returns a **signed offer** over
   one finite reply. It also publishes a signed challenge on the delivery
   subject. Either message can arrive first. No producer starts here. A provider that cannot reserve
   the session, such as one already holding its per-caller session bound,
   answers instead with a signed `open-error` carrying the typed code
   (`resource_exhausted` for a full provider). The caller may retry; on a
   canonical route the retry can reach another replica.
   During TypeScript reconnect, the broker can deliver an opening after
   processing the provider's subscription but before acknowledging it.
   With no published transport available, the bounded intake can authenticate
   callers while the provider checks its own certificate. Publication requires
   both successful verification and broker acknowledgement. The opening waits
   for that candidate's admission to commit or fail. A discarded candidate cannot
   authorize an offer. A planned handover can still use the current authority.
3. The consumer verifies the offer against the request, both identities,
   the authorized route and the exact derived subjects. Before first read it
   buffers at most eight small control candidates, each with at most 8 KiB
   of body. It discards early DATA. Broker refusal of the opening subscription
   ends the observation with `disconnected`. The SDK registers for refusal
   before subscribing so concurrent refusals cannot hide one another.
4. On first iteration the consumer verifies the challenge on the pinned
   delivery subject and answers with a signed `pulse` at control sequence 1.
   The provider rechecks ownership, authority, reservation, nonce and cursors.
   Only after handing off the signed acknowledgement can it start the source.
   The caller commits `ACTIVE` on a matching verified acknowledgement.
   If the first pulse or its reply is lost, the caller retries after five
   seconds with the same sequence and challenge, a fresh proof and a new reply
   inbox. No retry extends the original reservation or restarts the source.
   With the route installed and a ready reader, this takes two broker-mediated
   round trips, excluding connection admission, retries and application work.
5. Application data flows on the signed, connection-scoped data subject.
   Owner-directed controls carry liveness, cumulative credit, and closure.

A prepared handle that is never iterated expires with its reservation and never
starts a producer. The consumer's reservation starts with the opening and runs
its full length whatever the caller's timeout: the timeout ends only the
opening exchange, so a handle first iterated after it still activates.

## Subjects

Standalone Live uses protocol v1 independently of the application's API major.
The opaque API token encodes the complete qualified API ID, so
`documents@v1` and `documents@v2` have different routes without introducing a
second Live protocol. Deployment-owned Operation controls keep `operation.v1`;
canonical Operation starts use `operations.v1`.

```text
Standalone base:  live.v1.route.<b64(apiId)>.<action>
Bound Live base:  live.v1.route.<b64(apiId)>.<b64(providerDeploymentId)>.<action>
Operation base:   operation.v1.<b64(apiId)>.<b64(providerDeploymentId)>.<action>
Owner controls:   <base>.observe.<b64(P)>.<sessionId>
Live delivery:    live.v1.data.<b64(P)>.<b64(C)>.<openId>.<sessionId>
```

The consumer subscribes to `live.v1.data.*.<b64(C)>.<openId>.*` because
the replica and its fresh session ID are unknown until the offer arrives.
The broker restricts subscriptions to C's connection and publications to P's.
The random opening ID isolates concurrent openings. It grants no authority.
The SDK admits only the exact offered subject and verifies the signature
binding those four tokens. A second provider answering the same opening
cannot substitute its frames. Owner controls are handled only by the replica that
accepted the session; opening routes keep their queue groups, but owner-control
subscriptions do not.

A session ID is `LS`, an open ID `LO` and a challenge ID `LC`, each followed by
128 random bits written as 26 uppercase Crockford base32 characters. They are
random tokens, not ULIDs, and the shared protocol code checks their prefix and
length wherever one arrives.

Action names may contain dots. A component that happens to decode as base64url
does not establish a deployment binding: the exact compiled, authenticated
catalog route determines whether an opening is canonical or deployment-bound.
Neither parsing nor provider selection falls back to another route or protocol.

## Identity and authentication

Provider-origin messages (offer, control response, challenge, data, end) are
signed over the **actual NATS subject and exact signed bytes** with the
`trellis.live-server-proof.v1` domain. Owner-control replies are signed over the
reply inbox, never the request subject. The offer's identity fields use the
canonical subject-token projection of the full runtime key; proof headers and
retained identities use the full runtime key. A frame is accepted only when the
actual subject, current covered context, pinned provider tuple, session id, and
signature all verify.

A standalone Live opening can carry the caller's signed public authority
in a single `trellis-live-authority` NATS header. The SDKs send at most
32 KiB of unpadded base64url and reserve 4 KiB for the other headers.
When it does not fit, the provider resolves the digest through the registry.
A receiver uses the same verification cache on both paths. The signed
request fixes the expected digest. The provider verifies issuer, audience,
revocation, capability, request proof, payload and reply destination before
reserving a session. The header cannot grant permissions.

Rust also starts up to four provider certificate reads while the broker
confirms restored subscriptions. Intake readiness never depends on completing
those reads. A missing certificate still has to be fetched and verified
before serving the corresponding opening.

An offer may carry two public registry records in NATS headers.
`trellis-live-authority` carries the exact signed provider authority and
`trellis-live-certificate` carries the signed certificate for the requested API.
Each is a single unpadded base64url value of at most 32 KiB. Senders reserve
1 KiB for the other headers and omit records that would exceed either peer's
payload limit. A missing record uses the usual registry lookup.

The offer proof binds the authority digest. The verified authority selects
the certificate digest. On a cache miss the receiver checks supplied records
against those digests and verifies their issuer signatures and scope through
the usual resolver. A cache hit uses the previously verified record.
Both paths check current validity, observed revocation, session identity,
API generation and the specific action before activation. The session retains
that decision for its exact peer and action. A replacement must satisfy the
same requirement before the session can adopt it. Each use still checks
issuer trust, expiry and observed revocation.

DATA uses a single compact NATS payload without headers. Upgrade all Live
peers together, including Operation watchers. There is no negotiation or
fallback to JSON DATA envelopes. The signed offer pins the provider key and
the consumer checks the derived delivery subject, which binds both peers and
the session. A single reading uses this layout.

| Bytes    | Contents                                             |
| -------- | ---------------------------------------------------- |
| 1        | DATA tag `0x44`                                      |
| 8        | Unsigned big-endian sequence from 1 through 2^64 − 1 |
| variable | Generated value encoded as UTF-8 JSON                |
| 32       | Raw provider authority digest                        |
| 64       | Raw Ed25519 signature                                |

Only ordered standalone Live can use grouped DATA. Sequence 1 travels
alone. Starting at sequence 2 the provider may send two to sixteen immediately
available readings together. The tag is `0x47`. The eight-byte first sequence
is followed by a one-byte count and one UTF-8 JSON array of exactly that many
values. The same 96-byte trailer follows the array. Sequences are consecutive
and cannot wrap. Trailing data is invalid.

One proof binds the current authority digest, the exact session subject and
the hash of every byte preceding the trailer, including tag, sequence, count
and values. The provider selects authority after waiting for credit.
The reader verifies the entire publication and validates every member before
delivering any of them. Both readers check the length and require a valid signature before decoding UTF-8 and parsing JSON.
The application cursor advances one reading at a time. A replay releases no
credit. A gap ends the observation.

Each reading costs one slot. A publication costs its exact body length once,
whether it holds one reading or sixteen, and that charge is released when its
last reading is handed off. A group's body is at most 64 KiB, so a larger
reading travels alone. The sender uses a smaller group or one reading when
credit is tight. It never waits for another reading or for enough credit to
fill a group. Latest, best effort and Operation observations use singles. All controls
except credit, and all errors, receipts, offers, challenges and END, use JSON
bodies and NATS proof headers.

Credit is one 113-byte message on the session's control subject, without NATS
headers or a reply subject. Integers are big-endian u64s.

| Bytes | Contents                                  |
| ----- | ----------------------------------------- |
| 1     | Credit tag `0x43`                         |
| 16    | Received and consumed sequences, in order |
| 32    | Raw caller authority digest               |
| 64    | Raw Ed25519 signature                     |

The caller signs the SHA-256 of three components, each preceded by its u32
big-endian length: the domain `trellis.live-credit-proof.v1`, the exact control
subject and the first 49 bytes. The provider verifies it with the session key
pinned at admission, then checks that the caller's authority is current. A
changed digest must resolve to the same identity and still allow the action
before the provider adopts it.

Credit is never acknowledged. The cursors are cumulative, cannot pass the
highest sequence sent and only move forward, so a repeated or reordered credit
changes nothing and a later one replaces a lost one. The control subject
contains the random session ID, so a credit is worthless in any other session.
A disconnect ends the session. If the last credit update is lost while the
connection stays up, the acknowledged pulse repeats both cursors at the next
challenge. Upgrade all
peers together.

A control reply may refresh the provider context only after its proof verifies
under the pinned key and its session, sequence and request ID match the
outstanding attempt. An acknowledgment must also match the action. These checks precede committing any replacement,
including when a signed error carries a renewal.

For DATA of at most 4096 bytes, consumers may verify up to four frames ahead.
Rust makes this choice at activation when the connection has fewer consumers
than Tokio workers. Unbundled Node can share two workers with at most 32
pending checks each. A new check goes to the ready worker with fewer pending
checks, alternating on ties. Workers receive public proof inputs and shut down
after ten seconds of inactivity. Each worker can reuse the last decoded public
key and up to 32 subject templates. The digest builder checks the subject and
authority digest on reuse. Every frame still requires its own signature check.
When workers are unavailable or busy, verification runs inline.
The consumer checks authority and admits values in order on either path.
The TypeScript iterator rechecks authority at each handoff, including a single
reading taken partway through a group or a whole ready batch. Its pump wakes
on revocation, renewal and the earliest authority expiry, and discards what is
still queued when authority is lost.
Speculative work cannot advance a cursor, release credit or change authority.

Both endpoints retain a real covered authority lease, not a digest snapshot:
self and peer for a consumer, self and admitted caller for a provider.
Canonical Live openings use the shared request queue for eligible providers;
there is no persisted caller-to-provider selection. The accepted provider must
have independently verified authority for the exact API/action and generation.
An explicit deployment-bound opening or retained Operation reference also fixes
the expected deployment. The offer alone never establishes provider eligibility:
its complete provider tuple must match its verified context, and the offered
consumer tuple must match the opener's current local identity. The caller must
retain the exact authenticated Subscribe or Observe authority throughout the
observation. Each side checks the other against the revocations it has
observed; a revocation mirror that is down or catching up does not interrupt
the observation.

During TypeScript provider handover, the broker must acknowledge the new
subscriptions before the old intake drains. The Live installer's PONG covers
earlier RPC subscriptions on the same socket. If another intake installs
afterward, the generation waits for a further PONG. Caller verification can
overlap setup, but the provider waits for admission before offering a session.

Ordinary identity-preserving authorization refresh retains and replaces covered
authority evidence without replacing the physical transport, recreating the
observation, resetting sequence/credit state, or restarting the source. Quiet
sessions propagate fresh authority using existing signed controls and
challenges. A real physical disconnect is a real delivery interruption and
follows ordinary observation-loss rules. Live does not add application-data replay, coordinated
pause/resume, or transparent subscription migration to hide that interruption. A
changed runtime key, logical connection id, selected deployment, or removed
route ends the session. Invalid or foreign frames are discarded without
extending liveness and without closing an otherwise valid session.

The TypeScript SDK checks retained authority synchronously when no local
replacement is pending. It reconciles renewals before continuing. A consumer
that waited for data rechecks authority on wake and checks again before
handing a queued value to the application.

An idle route also adopts promoted own authority before signing a new offer.
It cannot rely on an active session's timer to refresh the retained guard;
otherwise the first observer after the old context expires receives stale
authorization evidence despite a healthy renewed connection.

## Credit and buffering

Live and Transfer share internal sequence/window accounting and
cumulative-credit scheduling. This is not a public API or a shared wire
protocol. Live retains its typed/filtered queues, encoded-body costs, existing
limits, challenge/heartbeat and closure semantics; Transfer owns raw-byte queues
and storage completion. Operation Watch remains Live, while Operation upload
uses Transfer v1.

- Both SDKs require a signed offer of 512 slots and 1 MiB of outstanding
  DATA bodies. Both ends know this fixed window, so the reader can return
  credit in large steps without starving the sender. Upgrade the Trellis server, providers, callers and Operation watchers together.
  An ordered reader that stops reading can therefore be up to 512 readings or
  1 MiB behind when the source pauses. Use latest when freshness matters more
  than completeness.
- The consumer releases credit for the contiguous prefix **handed to the
  application** or filtered in order. Ordered sessions prompt an update after
  half a window: 256 readings, or 512 KiB of completely read publications.
  Sampling sessions
  prompt credit at eight released slots for latest and three for best effort.
  Latest also prompts at 16 received slots with unreported consumption.
  A single latest handoff can release several slots. Best effort
  keeps accumulating progress even when full to avoid refilling a slow
  reader's queue after every read. The pending timer starts on the first
  unreported handoff and expires after 250 ms. A verified frame larger
  than 64 KiB prompts credit for any newly consumed prefix until the control
  covers that frame. This prevents large items waiting for the small-item timer.
- The consumer sends a credit without waiting for an answer. Updates never
  advance the application's handoff cursor.
- The Rust consumer updates its byte count and received cursor before a queued
  item can be handed off. Handoffs wake the credit pump when the first pending
  item starts the delay or the prefix reaches the frame threshold. The pump
  accounts for handoffs made during publication. Filtered slots can carry the prefix across the threshold.
  If a burst leaves a full threshold of data awaiting handoff, the Rust
  pump yields at a threshold boundary so the application can run on a
  shared executor thread. After queuing a credit, the pump yields to let the NATS
  writer run before another burst of DATA verification.
- The Rust provider starts the consumption clock on the first successful
  handoff into an empty window, under the same output lane as credit. Further
  sends in that window leave the stall deadline unchanged. The provider
  commits a successful publication, its readings and one charge, before
  releasing the output lane. After the first reading and when crossing each
  eight-reading boundary it yields so the NATS writer and control tasks can run. Neither endpoint grants credit by yielding.
- The Node provider yields to the event loop after the first data frame and
  when crossing each eight-reading boundary so socket writes, credit and cancellation can
  run during a burst of synchronous signatures. Sessions on the same provider
  that reach a yield before the callback runs share one scheduled callback.
  Each releases its own publication lane before yielding. No session waits
  for another to fill a group, and these yields grant no credit.
- A deliberately filtered frame still occupies its ordered slot, so the consumed
  prefix cannot advance past an earlier unread value; the prefix then advances
  across consecutive filtered markers.
- JSON control cursors are checked u64 values serialized as canonical decimal strings.
- During bursts, both consumers can yield at eight-frame boundaries so the transport and application can progress.
- A verified sequence gap, or a challenge/end that implies an unreceived
  trailing sequence, closes the session as `delivery_gap`. Duplicates neither
  deliver twice nor inflate credit.

## Liveness and closure

The TypeScript provider keeps one scheduled wake per session. It moves the
wake forward for an earlier deadline. If the deadline moves later, an existing
wake can recheck the latest monotonic deadline and reschedule without firing
an early protocol action.

- After activation the provider schedules one challenge every 10 s; an
  unanswered challenge is re-sent unchanged every 2 s. Only a fresh challenge
  answer extends the peer-inactivity deadline; ordinary data and duplicate
  controls do not.
- Control sequences are contiguous, and the provider consumes one only for a
  control it accepts. The consumer therefore answers each challenge with one
  logical pulse: a copy of a challenge it has already answered gets that same
  pulse again, identical body and sequence with a fresh proof, or nothing once
  the pulse was acknowledged. A second pulse for one challenge would be refused
  without consuming its sequence, every later control would then be a gap, and
  the session would stop receiving credit and end silent at the inactivity
  bound. A consumer stalled past a re-send, as under load, receives such
  copies.
- A quiet, owned, authorized session stays active indefinitely. There is no
  total session age limit and no lifetime message quota.
- A stalled application backlog (outstanding data with no consumption progress)
  closes as `consumer_slow`. A quiet empty stream has no consumption deadline.
- Normal source completion publishes `end` after every admitted frame; the
  consumer verifies its signature and final sequence, then acknowledges receipt
  while draining queued items in bounded `DRAINING`. The signed reply confirms
  remote cleanup. It does not gate delivery of the last reading or `complete`.
  The consumer retains admission until the bounded exchange settles. Dropping
  a completed reader leaves that exchange running. An explicit close after
  completion awaits the same receipt without sending another cancellation.
- Handing out the final queued value commits `complete` and resolves `closed`
  immediately; the application need not poll once more. Abort, disposal, own
  authority loss, or a decode/protocol failure before the remaining queue is
  handed out discards it and commits the corresponding non-complete outcome.
- A non-complete `end` resolves the caller's outcome as soon as it is verified;
  its end-ack only settles remote cleanup. An `end` that arrives while the
  caller still waits for its first pulse acknowledgement ends the session too, so a
  provider that ends a session it had not yet activated, as a stopping one
  does, reaches its caller at once rather than at the reservation deadline.
- Explicit close and end-ack share one bounded best-effort exchange with fresh
  proofs per retry and a single total budget. `session_not_found`, transport
  loss, or no response leaves remote cleanup **unconfirmed**. A repeated logical
  close receives the current closed receipt, signed for its fresh request id.
  A retained receipt can also answer an authenticated end-ack on the same
  route when the provider published END and both the reported final and
  received sequences match its last publication.
  In Rust, the provider registers the pending reply and records cleanup under
  one lock. Whichever arrives second takes responsibility for signing and
  sending the reply on the receiving attachment after releasing the lock.
- Closing resources that have not actually settled keep occupying admission.
  When owned cleanup exceeds the shared grace it counts once in
  `trellis.live.cleanup.pending`, the session stays `closing`, and both are
  released only at actual later settlement.

## Observation versus execution

- Closing an Operation observation never calls cancellation, writes
  `cancelRequestedAt`, or changes the executor lease.
- Reopening an Operation observation reconciles the current durable snapshot;
  transient updates missed while disconnected are not replayed.
- Live and Operation observers never receive an automatic producer restart or a
  silent data-loss fallback.

## Observability

Seven families are emitted by the endpoint record that owns the local state, in
both SDKs:

- `trellis.live.sessions` moves one unit between `prepared`, `activating`,
  `active`, `draining`, and `closing`, and is removed only at actual local
  cleanup completion. There is no `closed`/tombstone series.
- `trellis.live.ends` records exactly once at the local terminal commit,
  including admitted prepared sessions that expire or are cancelled.
- `trellis.live.handshake.duration` measures first activation through committed
  `ACTIVE` or activation failure, once. Provider timing begins with the
  reservation challenge and includes time waiting for the first read.
  Consumer timing starts at first read.
- `trellis.live.buffered.bytes` tracks raw admission bytes and the logical
  byte charges of staged and queued publications.
- `trellis.live.frames` counts admitted outgoing and verified incoming messages
  once per wire attempt with a `data`/`control` class and direction.
- `trellis.live.rejections` uses the fixed categories `invalid_signature`,
  `foreign_identity`, `invalid_protocol`, and `over_capacity`.
- `trellis.live.cleanup.pending` counts owned cleanup that exceeded the grace
  until it truly settles.

Each session reports its `trellis.kind` as `live` or `operation_watch`. Labels
are bounded; session and Operation ids, subjects, principals and arbitrary error
text never become dimensions. No span is held open for the lifetime of a
session, and no per-frame spans are emitted.

## Testing

- Live monotonic deadlines are tested through the production deadline owner
  under a controllable local clock. This is virtual elapsed time, not a real
  multi-hour soak.
- NATS response-permission expiry and independent static live delivery are
  tested against an isolated broker with a deliberately short response
  allowance.
- Cross-language paths are exercised with bounded real signed traffic and real
  lifecycle events on normal builds.
- An application-owned idle handle remains active by design; garbage collection
  is never the cleanup mechanism.
