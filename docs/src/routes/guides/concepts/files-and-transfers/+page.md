---
title: "Files and transfers"
description: "Public file APIs, service-owned stores, and operation-native byte transfer."
---

Service-owned `resources.store` gives a service durable blob storage. The public
`Files` pattern defines how apps and peer services interact with file-like data
without receiving raw store bindings.

## Files vs store resources

Stores are implementation resources owned by a service. Files are the public
contract surface the service exposes on top of those stores.

Rules:

- the owning service keeps direct access to `service.store.<alias>`
- clients and peer services do not resolve raw store bindings
- public file behavior is exposed through the owning service's contract surface
- another service that needs file access should use the owning service's
  `Files.*` API rather than the raw store binding

Files relate to stores the same way operations relate to jobs: the public
concept wraps service-owned execution or persistence machinery.

## Metadata and control RPCs

File metadata and small control actions remain ordinary contract-owned JSON
RPCs.

Examples:

- `Documents.Files.List`
- `Documents.Files.Head`
- `Documents.Files.Delete`

These methods use normal Trellis RPC authorization and capability checks. They
return JSON payloads and expected failures as `Result` values.

Listing is a bounded keyset query ordered by object key. Callers send
`{ prefix?: string; cursor?: string; limit?: number }` and services return only
`{ entries, nextCursor? }`. The default limit is `100`; the maximum is `500`.

Treat `nextCursor` as opaque and reuse it only with the same prefix. Malformed
cursors and cursors used with a different query are rejected. When `nextCursor`
is absent, the listing is exhausted.

File listing is live, not a snapshot. A later page can reflect concurrent
changes, but inserting or deleting keys at or before the previous continuation
key does not duplicate or skip entries that already followed it.

## Send transfers

When a caller sends bytes to a service, file bytes use an operation-native
model:

1. a contract-owned operation accepts JSON input and declares `upload` transfer
   support
2. the caller configures input and sends bytes through
   `operation.<group>.<leaf>.input(input).transfer(body).start()`
3. Trellis stages the bytes in a platform-owned store keyed by the operation
   invocation ID; the provider reads them with `transfer.stream()` or
   `transfer.bytes()` and persists them to whichever `service.store.<alias>` it
   chooses
4. the provider continues service-owned processing only after durable transfer
   completion

Callers do not start the operation first and attach bytes later. The transfer is
part of the operation start flow.

Upload staging is platform-owned, never a participant Store declaration. The
operation behaves identically whether the service declares zero, one, or several
stores, and the domain service chooses its permanent destination explicitly.

### Streaming straight to the handler

Declare `stream;` instead of `upload;` when the handler should process bytes as
they arrive, persist them somewhere other than staging, or not keep them at all:

```trellis
api documents@v1 {
  // ...
  operation Ingest { input IngestRequest; output IngestResult; stream; }
}
```

Callers use the same `.transfer(body).start()` helper. The handler starts
immediately and reads the caller's bytes once, through `transfer.stream()` in
TypeScript or `operation.take_upload_stream()` in Rust. Reads are backpressured,
so a slow handler slows the caller instead of buffering the object. The stream
ends only after Trellis verified the caller's final size and SHA-256 digest and
recorded the delivery; any transfer failure ends it with an error instead.

If the handler needs the SHA-256 of the original upload, read the stream to
successful completion and reuse the digest from `transfer.completed()` in
TypeScript or `operation.upload().await?` in Rust. This avoids hashing the
same input again. Compute a separate digest for transformed output or to
independently verify what reached a downstream sink.

Choose `upload` when the work must survive a provider crash. A `stream`
Operation stages nothing, so its bytes cannot be replayed: an interrupted
attempt fails, and the caller starts a new Operation to resend.

## Receive transfers

When a service sends bytes to a caller, the service returns a receive grant from
a contract-owned RPC or operation result. The caller consumes the grant through
the runtime transfer helper rather than by accessing service-owned storage
directly.

The grant is bounded, authorized, and tied to the owning service's file
behavior. The caller sees a public file transfer, not an internal object-store
location.

Use `stream()` for large downloads and `bytes()` when collecting the whole body
in memory is appropriate. Trellis verifies the received size and SHA-256 digest
against the grant.

A provider can serve a receive grant from a store key or from any byte source,
such as a report it generates while sending. A source grant declares the exact
size and digest up front; bytes that end differently fail the transfer.

## Streaming and durable completion

Transfer v1 keeps multiple raw-byte NATS frames in flight within bounded frame
and byte windows. Downstream consumption releases cumulative network credit;
there is no blocking request/reply for every chunk. The backend controls upload
drain rate, and the caller's stream consumption controls download drain rate.

Network credit is **not** durable persistence. An `upload` succeeds only after
Trellis verifies its complete size/digest, awaits the backend write, and commits
the Operation's durable transfer state. The handler starts after that commit. A
`stream` succeeds once the running handler has consumed every verified byte and
Trellis recorded the delivery; durability is whatever the handler does next.
Durable transfer progress is monotonic and may be coalesced; do not assume a
watch event for each frame. Final persisted progress is exact.

An in-flight transfer stays on the transport generation that admitted it even
when authority grows. Physical disconnect ends the transfer; an interrupted
upload restarts from byte zero, without partial replay or resumption. Cancelling
before commit aborts staging; cancelling after commit cannot undo it.

## Operations and transfers

Transfer-backed operations still follow operation semantics. The operation
reference is the handle for durable workflow state, progress, cancellation, and
terminal completion.

Bytes move through transfer helpers. Control state moves through the operation
reference. Keeping those concepts separate prevents callers from depending on
hidden chunk subjects or service-private storage details.

## Store backing

Most file APIs will use `resources.store` internally, but the store remains
service-private. Trellis provides the service binding; the service defines the
public file metadata, authorization, and lifecycle behavior in its own contract.

Transfer consumes the runtime's storage-neutral streaming boundary. Current and
future backend adapters own physical persistence; grants never expose bucket
names, backend object ids/subjects, cloud keys, presigned URLs, or credentials.
