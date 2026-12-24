# Trellis Authentication Protocol

Revision 7 is an unreleased clean cutover. The Rust protocol crate owns canonical
encoding and cryptographic verification; the Rust SDK consumes it directly and
TypeScript consumes its WASM build. TypeScript computes
[per-message proof digests](#per-message-proof-digests) in the host runtime
against pinned vectors. Node can opt into a native build of the same Rust
verifier for inbound session requests (including Live credit), Live provider
proofs and Transfer DATA. For requests the provider WASM checks the authority,
API stamp, route and clock, and derives the digest and session key from the
request and verified authority. Dispatch requires signature verification and
a current authority lease. Both bindings enforce
canonical encoding, a 32-byte digest and strict Ed25519 verification. The
choice applies to inline checks and Live workers. A rejected proof is final.
Authority validation, permissions and revocation retain the same WASM path.

Node signs Live DATA with Node crypto by default. An independent
`TRELLIS_LIVE_SIGNER=native` selection lets the Node-API module import the
ephemeral session seed on first DATA use. The signer belongs to that session
key and signs the same 32-byte Live digest for single and grouped DATA. It
does not sign control frames or receive the deployment seed. Verification
alone never passes private key material to the module.

Native IDL owns cross-service
contracts. This document describes boundaries and invariants, not a second
schema source.

TypeScript ships two WASM builds. Callers load the client build. Services and
devices load the provider build, a superset that adds request verification,
Operation record validation, provisioned admission and provider-side Transfer
and Live helpers. One process runs exactly one build.

When verifying a SessionEvent, the SDK retains its verified authority handle
across the WASM call. The verifier can return just the verdict on success.
Both result forms run the same native checks. Failures still carry the
verification error, and the SDK still checks current authority or historical
revocation cutoff before using the retained caller identity.

## Selected installation and public verification metadata

The caller selects an installation's HTTPS Trellis origin. Explicit loopback
development is the only plaintext exception. Credential-free browser GETs can
read discovery and the issuer chain before the application is registered or its
CIMD document has been fetched. Public metadata does not grant application or
broker access. Portal cookies and client-bound token endpoints do not inherit
discovery's cross-origin policy.

Initial issuer trust comes from that authenticated selected origin or provisioned
installation trust. Broker-delivered public key bytes cannot create a trust root.
Subsequent keys require authenticated rotation links and monotonic sequence
checks. Retain installation identity and pinned trust across reconnects. Auth
publishes a rotation link an activation delay (60 seconds by default) before
the new key signs anything, and a participant that meets a key it has no link
for looks the link up then, within the message's deadline. A rotated-out key
authorizes live use until the link's signed `previousRetiredAt`, one authority
lifetime after the activation, and only history after that. A
participant pinned at a later key learns that deadline from the signed
`issuerKey` answer's `liveUntil`. Auth
publishes an empty notice on `trellis.auth.issuers` after each rotation's
activation and each issuer revocation. On it a participant renews its own authority and
re-reads the signed `issuerKey` state of every rotated-out key still inside its
overlap; a revoked key ends its overlap at once. Accepting a rotation link
re-reads the key it retires too, since the link can arrive after the
revocation. A renewal verifies its answer against the live key that signed it,
not the newest pin. The notice carries no trust:
participants act only on signed material.

Admitted clients may query independent signed verification metadata through
`trellis.auth.metadata.get`. Bind responses to the exact installation, transport
audience (`transportAudience`), request subject, reply subject, nonce, and
freshness window. Unavailability never means authorization and cannot erase
known revocations. Administrative authority status remains a separate protected API.

## User OAuth and custody

Browser authorization uses authorization code with PKCE, exact redirect matching,
DPoP, and explicit capability consent. Previously unknown applications identify
themselves with HTTPS CIMD documents; Auth validates their retrieval and metadata
without requiring administrator registration. Registered Console eligibility is
distinct from arbitrary applications sharing a loopback origin.

The Trellis origin, where no application runs, owns login cookies, local/OIDC authentication, and
consent. An existing valid login can authenticate a new consent decision without
another password or provider login. Consent does not create missing account
entitlement or extend a login. It widens a retained grant only when the app names
that grant (`trellis_grant` on `/authorize`) and the user approves the request on
the consent screen. The grant must belong to the same user, client, binding,
DPoP key and login. Anything else is refused, never turned into a new grant.
Widening only adds: the grant keeps what it held, so its sessions renew into the
wider authority on the same refresh family and logical session. Revised
capability meaning and incompatible application APIs require current eligibility
and fresh consent.

Native authorization uses Device Code and durable Node/Rust credential custody;
browser custody uses IndexedDB. A browser runtime key lives only in its
document, so every page load spends a refresh token on a new one. A callback
page therefore opens the app in the same document on the connection it made,
as the Console does, rather than loading the app again and exchanging twice.
A callback whose code exchange fails reports the failure and never starts
another authorization: a registered app signs in without asking, so it would
come straight back and fail the same way. A browser credential handle belongs
to one user while its session renews; a sign-in as someone else takes it over
only once that session has lapsed, and a page never changes user.
Bind every token exchange to the correct client,
grant, proof key, and selected installation. Refresh credentials are one-use:
transport retry must not replay a spent credential. Reuse a verified, unexpired
admission when valid rather than rotating custody to open another carrier.

## Provisioned admission and device enrollment

Services and devices prove their provisioned identity credential, scheme-tagged
runtime transport public key (`transportPublicKey`: `nkey-ed25519` | `ed25519` |
`mtls`), target installation, transport audience (`transportAudience`), and
validity window. Auth resolves deployment, instance, participant, and accepted
implementation from its records, not client assertions. NATS authenticates the
matching `nkey-ed25519` runtime key (`trellis_session_nkey` on HTTP OAuth
token exchanges, or `CONNECT` nonce proof on NATS).

Device enrollment is a separate identity-signed HTTP exchange at
`/auth/device/enroll`. Its `trellis.session-proof.v1` envelope binds the selected
origin, fixed enrollment route and purpose, identity key, runtime key, connection
and request identifiers, issue time, and complete canonical unsigned request.
Unknown request members remain signature-bound. Enrollment does not itself grant
runtime authority; provisioning/review and independently consented companion
assignment determine eligibility.

## Own authority, revocation mirror, and renewal

Private signed admission binds the exact runtime key and broker attachment.
The broker issues a fresh challenge in INFO. Auth verifies its signature
under the ephemeral user NKey before deriving the attachment ID. Hash
the concatenation of `trellis.auth.attachment`, a zero byte, the public NKey
in NATS text form, a zero byte and the exact challenge bytes with SHA-256.
Encode the first 16 bytes as a canonical ULID and prefix it with `AT`.
The bits identify the socket and carry no timestamp or permission.

On CONNECT both SDKs can now send `$SYS.REQ.USER.INFO` and the signed
AdmissionGet together. They require the broker's `trellis.auth.v1:<id>`
marker and the issuer-signed registry to match the derived ID before
promotion. Auth still checks current policy in the request transaction.
A generation cannot authenticate a second socket. A disconnect requires a
fresh generation and a fresh marker. Upgrade all Trellis Auth responders
before deploying these SDKs. Older responders allocate independent random IDs.
Replies use key-bound inboxes and bind the request nonce and subjects. Verify
installation, `transportAudience`, issuer trust, identity, lifetime,
catalog/resource evidence, and transport policy before promotion. Signed session
authorities carry logical capabilities, API stamps, provider bindings, and
resource digest separately from NATS subject patterns
(`TransportAuthorizationV1` in `AdmissionContext.registry`).

Authority issuance and any extension of the issuer's maximum acceptance
deadline commit in the same serializable transaction. When session issuance
extends this shared retention bound, Auth reserves one extra minute so nearby
admissions can avoid updating the same issuer row. The reserve does not extend
signed expiries, per-authority acceptance deadlines or issuer trust. Reissuing an identical
session projection leaves the stored session revision unchanged. A shorter
hard deadline, a later context expiry or changed approved capabilities still
updates the session. Connection activity advances the instance's last-seen
time monotonically.

Each admission evaluates current policy in its transaction. Group expansion
keeps the selected group's tenant and excludes inactive members. A single
lookup can cover multiple capabilities, but the grant still checks each
generation, consent revision and deadline. Operation routes share a set of
active deployments for each API generation. Invocation also requires that
the deployment implements the named operation.

The attachment references the authority committed at CONNECT. When
AdmissionGet derives exactly the same signed authority digest, that transaction
already stored the provider certificates, authority, issuer retention bound
and durable publication work. Auth skips those duplicate writes. It still
evaluates policy, checks the session for reductions, derives current routes
and signs the response for the new request nonce. Equal timestamps alone
do not authorize reuse.

Auth may reuse a signed catalog and its definition's derived routes by
snapshot digest. The transaction still selects the active tenant mapping,
generation, accepted revision, definition digest and issuer. It checks the
installation and account and compiles permissions anew. An in-memory hit
cannot establish that the broker still has a copy.

After commit, Auth publishes the issuer chain first. It can publish up to
four independent catalog snapshots or provider certificates concurrently.
All those writes must succeed before it publishes the referencing authority
and replies to the requester. The durable outbox still owns recovery.

One logical owner retains verified authority and an ordered revocation mirror
across physical generations. The mirror only informs verification of other
parties' messages, and revocation is eventually consistent: a participant
whose mirror is down or catching up sends on its own session and checks peers
against the revocations it has observed, while the mirror recovers in the
background. Auth and the broker enforce revocation of a participant's own
session. A revoked session cannot renew, so its authority stops verifying
anywhere within one authority lifetime. Expired authority cannot authorize
application work. Cancelled renewal must settle before its replacement starts, and logical
shutdown cancels both maintenance and renewal. Signed revocations remain sticky.
Auth answers an admission request only with signed authority; when it is
overloaded or the request fails verification it sends nothing. A renewal that
gets no answer is therefore unavailability, not refusal: the participant renews
again after one second and keeps its connection. Only a verified answer that
retires or reduces the session ends it.

Renewal promotes the replacement at any moment, including while a request,
event publish, subscription delivery or provider check is being authorized
under the authority it replaces. That work starts its check again under the
replacement instead of failing, so a routine renewal, such as the one an issuer
notice prompts, never makes a participant's own request fail.

Each physical NATS connection is one admitted generation, and no SDK reconnects
one in place. When a connection is lost, its generation closes; a healthy
survivor takes over, or the participant opens a fresh generation admitted with
current authority, recreates its subscriptions there, and only then routes
requests to it. A reattached socket would resume subscriptions before authority
was checked again and flush publishes buffered during the outage, some of them
after their deadline. A request started during the gap, or one whose
connection is lost while it is being signed, waits for the new generation
within its deadline and is never sent after it. An event publish waits the same
way and is signed on the new generation under the authority current then, so a
renewal or replacement during the wait never fails it (see [event signing
time](#event-signing-time)).

## Requests, replies, and events

RPC, Operation starts, and Live openings use canonical API/action subjects and
shared API queue groups. There is no sticky caller-to-provider route selection.
Providers independently verify the caller's exact signed catalog, permissions,
generation, proof, and revocation state, and their own implementation eligibility.

Application proofs bind exact subjects, reply routing, payload, request identity,
and authority digest. A session-key header is checked against resolved signed
authority; it is not an independent trust assertion. Provider replies require
verified provider authority and request binding. A retained accepted request may
outlive ordinary authority replacement, but fresh signing requires current
authority and retained response validation still enforces its security checks.
Never automatically retransmit potentially executed application requests. A
broker no-responders reply proves no provider received the request, so callers
resend the same signed request, with its request ID and proof unchanged, for up
to five seconds within its deadline. Finite RPC pauses double from 100 ms
to one second. [Live openings](../core/live-observation-sessions.md) use
shorter initial pauses during subscription recovery. A caller never sends a
finite request, first send or resend, once its deadline has passed: a request
whose transport acquisition, proof creation, or resend wakeup ran late fails as
a timeout without reaching the broker.

Request, response, and Live event times, and the signing time of an event a
consumer receives live, are accepted within 30 seconds of the verifier's clock
in both SDKs. A request that waits in a provider's queue behind slower work is
checked against its original issue time, so the window covers that wait as well
as skew between hosts.

A provider gives an unverified request no reply. When it cannot verify one only
because its authorization evidence is briefly unavailable, as while material it
needs is not yet readable or its own authority is being renewed, the provider
waits up to five seconds for that evidence and verifies again instead of
dropping the request, which would leave the caller waiting out its whole
deadline. A revocation mirror that is down or catching up is not missing
evidence: the provider verifies against the revocations it has observed. A durable event whose evidence is still unavailable after that wait
is redelivered later, not discarded as forged.

Events retain signed authority by digest. Historical verification uses original
JetStream publication time/sequence and the signed revocation cutoff, not replay
time. Preserve immutable issued authority and authenticated trust history.

### Event signing time

An event carries two signed times. Its event time is when the publisher
recorded it: an outbox event keeps the time its transaction committed, however
long it waits to be dispatched. Its issue time (`issuedAt`, Unix seconds) is
when the publisher signed it. A publisher signs each event as it publishes it,
under the authority current then, and names that authority by digest in the
event. Revocation is eventually consistent and never blocks good traffic, so an
event signed while its session held valid, unrevoked authority is genuine,
whenever it was recorded and whenever it is delivered.

A consumer decides at the issue time:

1. The named authority verifies against a trusted issuer key, and the issue
   time falls within its validity window (`notBefore` <= issue time <
   `expiresAt`).
2. The issue time precedes the session's revocation cutoff, if it has one.
3. The event time is not later than the issue time plus the 30-second clock
   skew. It has no lower bound: a backlog recorded hours earlier is still an
   event its publisher vouches for now.
4. Live delivery also requires the authority to be current, the session not
   known revoked, and the issue time within 30 seconds of the consumer's clock.
5. Retained delivery also requires the broker's original publication time to
   fall within the authority's window, before the cutoff, and within 30 seconds
   of the issue time.

The bound on how old a signature may be is therefore the authority window plus
the skew, never the event time. The same signed bytes published again later
than the skew allows are refused, and within it the stream's duplicate window
drops a second copy by its event ID, so the publication-time bound is what
stops replay. A key whose session was revoked cannot authenticate a new
publication: one signed after the cutoff fails step 2, and one with a backdated
issue time fails step 5, because the broker records it after the cutoff.
Renewal, reconnection and outbox backlogs never make a genuine event fail, and
a publish never fails because the session renewed while it waited.

The Events projector records `auth-unavailable` without publisher attribution
when the issuer confirms a missing session or a retired session without a
signed cutoff. The checkpoint advances after that row is stored. Temporary
metadata failures leave the event pending for redelivery with bounded backoff.
During catch-up the projector limits concurrent verifications to leave room
for live requests in the shared metadata reader. Each retained event still
gets a fresh signed status check.

## Authenticated verification material

Catalog snapshots and provider certificates are signed and content-addressed.
Issuer rotation re-signs each current catalog snapshot under the successor, so
live authority never references a catalog signed only by a retired key.
A participant authenticates each one once, when it is fetched: issuer
signature, record structure, and installation/account scope. It retains the
issuer key that authenticated it. Every later use rechecks only what can change:
the presented issuer key is that same key and is not revoked, the scope is the
same, and a certificate is within its validity window at the use time (live
time, or authenticated publication time for retained events). Issuer
revocation, retirement and session revocation are never cached as authorized.

Before releasing an admission reply, Auth confirms the required signed
catalogs, provider certificates and session authority. For a catalog it has
published, a responder remembers the acknowledged KV revision for the exact
digest in its own account. It retains at most 64 such entries. A later request
uses one short-lived headers-only JetStream consumer filtered to those catalog
keys to compare their latest stream sequences with the acknowledged revisions.
A match avoids resending the catalog. These sequences identify records within
the same stream history. They confer no authority on a catalog.

A missing key, a different revision, a cache miss or an inconclusive probe
requires an acknowledged write. Overlapping admissions can share a write that
started after both arrived. A failed or canceled write establishes no progress.
The responder bounds the probe at 250 ms, deletes its consumer after use and
requests cleanup after five seconds of inactivity on cancellation. Provider
certificates, session authorities and the durable publication outbox keep
their existing acknowledgment rules. Each caller still goes through its own
permission and attachment checks.

When the verification registry confirms a missing catalog, either SDK can
ask the issuer for that single signed snapshot by digest on
`trellis.auth.metadata.get` using `catalogResolve`. Auth reads the exact
digest in the workspace. The default account may also use system snapshots.
The recipient verifies the signed exchange, the requested digest and the
snapshot's own signature and scope before caching it. A lookup grants no
permission. Unavailable metadata, corrupt registry records and digest
mismatches fail verification. The reader never writes to the registry.

Rust and WebAssembly remember up to 32 successful catalog decisions per
verified session authority. Each decision covers one authenticated catalog
digest and the exact action kind, name and direction. A renewal starts with
no decisions, even on the same connection. Only the match between these
immutable records is reusable. Provider certificate eligibility, current
trust, revocation and message proofs remain separate checks. Historical
Events still use their publication time and cutoff rules.

The Rust client keeps the verified live session authority alongside its signed
record in the bounded material cache. Each use checks current issuer trust,
installation and account, session lifetime, local replacement and revocation
state. Historical event verification uses the signed record and its own time
and cutoff rules. Each message still requires its own proof.

The TypeScript authority owner remembers the exact Unix second when an
immutable handle passed the live validity check. It repeats the shared
verifier's check when the clock moves in either direction. Even within that
second, each use checks owner shutdown, revocation capacity, current issuer
trust and observed session revocation. A replacement handle starts with no
previous result.

Each Rust transport generation can remember successful subject coverage under
its immutable broker admission, separately for publish and subscribe. A lease
still requires an unexpired admission whose entire policy is safe under current
authority, even when it needs no specific subjects.

## Per-message proof digests

Each request, response, event, Transfer frame and Live server message is signed
with Ed25519 over a 32-byte digest, and verified with strict verification. A
digest is SHA-256 over its components, each encoded as a 4-byte big-endian
length followed by its bytes. Text is UTF-8, counters are 8-byte big-endian
unsigned integers, times are 8-byte big-endian signed Unix seconds, and
digests are the raw 32 bytes of their canonical unpadded base64url form.
`H(x)` is SHA-256 of the exact received or sent bytes.

On Node the TypeScript SDK can sign these digests synchronously with a reused
native Ed25519 key. Other platforms retain the WebCrypto and portable paths.
For Live data, each TypeScript endpoint can reuse the encoded proof prefix
while the session, context digest and subject match. Each frame gets its own
body hash and signature, including when several proofs are in flight.

After the offer binds the provider to its signed authority, both SDKs reuse
the parsed Ed25519 session key for Live frames and control replies. On JSON messages the signer
header must still match the pinned identity. A proof naming a refreshed context
is verified with that same key before resolving the replacement. The receiver
checks the replacement's identity and current action coverage before admission.

| Message                 | Components, in order                                                                                                                                                                                                                                                           |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Request                 | `trellis.message.request.v1`, authority digest, API id, API generation, accepted revision, action, subject, reply subject (empty when none), request id, issued-at, `H(payload)`                                                                                               |
| Event                   | `trellis.message.event.v1`, authority digest, API id, API generation, accepted revision, action, subject, event id, event time, issued-at, `H(payload)`                                                                                                                        |
| Response                | `trellis.message.response.v1`, installation id, transport audience, provider authority digest, provider certificate digest, API id, API generation, action, request authority digest, request id, request proof digest, subject, `success` or `error`, `H(payload)`, issued-at |
| Transfer DATA           | `trellis.transfer-prefix.v1`, canonical JSON of the frame descriptor, packed prefix commitment                                                                                                                                                                                 |
| Other Transfer frames   | `trellis.transfer-frame.v1`, canonical JSON of the frame descriptor, `H(payload)`                                                                                                                                                                                              |
| Transfer provider proof | `trellis.transfer-server-proof.v1`, context digest, subject, Transfer frame digest                                                                                                                                                                                             |
| Live provider proof     | `trellis.live-server-proof.v1`, context digest, subject, `H(body)`                                                                                                                                                                                                             |

For [Live DATA](../core/live-observation-sessions.md), `body` covers all
bytes before the trailer. This includes the tag and big-endian first sequence,
then either the exact UTF-8 JSON value or the count and every length and
value in the ordered group. The trailing raw context digest is a separate proof input and
the signature follows it. The signed session subject and pinned offer supply
the session and key. Other Live messages sign the whole JSON body.

The verifier checks every ID it signs or verifies by kind, and a bare ULID or
another kind's ID is refused as `invalid_format`. A request ID is `RQ` (in
session proofs too), an event ID is `EV`, and a response names its request's
`RQ` ID. In signed session authority, `trellisInstanceId` is the `IN`
installation, `principalId` is a `U` user or a `P` instance principal, and
`authorizationSessionId` and a user's `loginSessionId` are `SE` sessions. A
user's `oauthGrantId` is `OG`. A bound service or device names its `S` or `D`
deployment and its `SI` or `DI` instance; a service waiting for approval names
its `C` claim in both. Provider bindings name `S` or `D` deployments, and an
admission names its `AT` attachment. Transfer IDs are `TR` tokens and Live
session, open and challenge IDs are `LS`, `LO` and `LC` tokens, checked by
prefix, length and alphabet.

A frame descriptor holds `transferId`, `direction`, `sequence` as a decimal
string, `kind`, and `terminal` for EOF only. A caller's Transfer request proof
signs the request digest whose payload is the 32-byte frame digest.

For [Transfer DATA](../core/files-transfer-patterns.md#one-pass-data-proofs),
the third component is a single 48-byte value. It concatenates the starting
byte offset, frame length and SHA-256 of all bytes through that frame.
The receiver verifies the signature and independently reconstructs the
commitment from its admitted bytes and the current payload before delivery.
The header carries the commitment in unpadded base64url.

The Rust protocol crate is the reference implementation. TypeScript computes
these digests natively because they run on every message; the vectors in
`integration/fixtures/protocol/message-digests` are checked by both. Field
validation and every authorization decision stay in the shared verifier: a
signer only signs its own messages, and the verifier recomputes the digest.
For Transfer, TypeScript computes the running SHA-256 and DATA frame digest
locally. No bulk bytes cross into WASM. The shared protocol processes
completion, EOF, control and signal frames.

## Live, Transfer, Operations, and Jobs

After verifying a candidate generation, the TypeScript service installs its
application and Operation subscriptions concurrently. Both groups must finish
and receive broker acknowledgments before promotion. A stop or failed install
retains ownership of both groups until their installation settles.

A Live caller subscribes for one fresh opening on its own connection before
sending the signed request. The provider signs the offer and a challenge on
the exact delivery subject. The caller verifies both before answering with
a signed pulse. Only a valid pulse from the pinned caller can start the source.
Live credit is a one-way signed update. Verify
[the compact credit fields](../core/live-observation-sessions.md#identity-and-authentication),
the actual control subject and the retained authority before advancing credit.

Established Live and Transfer interactions retain authenticated owner-directed
subjects and generation ownership. Fresh openings are fenced until usable
authority is promoted; accepted work is not replayed during handover.

Transfer grants bind their actual owner, direction, allowed object/bytes, and
expiry. Completion, end acknowledgement, and cancellation preserve those bindings
across physical retirement. Operation references retain durable deployment and
executor ownership; signals and progress become publicly visible only after
persistence. Jobs retain broker receipts, coordination ownership, and declared
resource identity independently of physical transport generations.

See [Trellis Auth](trellis-auth.md) for policy/custody ownership,
[Operations](../operations/trellis-operations.md), and
[Jobs](../jobs/trellis-jobs.md) for durable workflow semantics.
