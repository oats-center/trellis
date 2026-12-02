---
title: Type System and Error Patterns
description: Native IDL types, codecs, compatibility, and Result-style errors.
---

# Type System and Error Patterns

Native Trellis IDL is authoritative. Models are open objects with lower-camel
fields; enums preserve unknown symbols; named scalars carry validated
constraints. Supported composition is references, lists, string-keyed maps, and
nullable `T | null`. Optional absence differs from null. There is no raw JSON,
general union/generic, default, pattern, or arbitrary string format.

On JSON wires, int64/uint64 are canonical decimal strings, bytes are padded
base64, timestamps decode RFC3339 (except leap seconds) and emit canonical UTC
RFC3339, IDs are an uppercase kind prefix and ULID (a service's own
`bare_ulid` has no prefix), and numbers must be finite. Administrative JSON
documents use bytes with documented UTF-8 JSON media semantics rather than an
untyped JSON contract value.

Compatibility is semantic, selected-surface, and direction-aware: providers
accept all caller inputs, while callers decode all promised outputs/events/
updates/errors. Open output models permit extra fields. Versions are metadata,
not admission authority.

Trellis-owned platform protocol messages (Live, Transfer, admission, signed
authority, and catalog envelopes) are closed: decoders reject unknown members,
and each format names one exact version (`v1` for the first release, `0.100.0`)
with no negotiation or fallback. Changing any public protocol or format version
requires careful human review and explicit approval, and after the first release
(`0.100.0`) changes must preserve backwards compatibility and automatic forward
migration unless breakage is explicitly approved. Contract-authored models stay
open as described above.

Expected domain/RPC failures use generated Result-style variants. Transport,
authorization, codec, unknown remote, and domain errors remain distinguishable.
Do not erase them with unchecked casts or thrown exceptions inside public
library boundaries.

Rust operation routes and runtimes retain compiled validators for their owned
descriptor schemas; typed clients retain validators with their invoker and
operation references. Every input, signal, snapshot, and update is still
validated. Preparation failures propagate through existing fallible preparation
or operation boundaries, not panics or a process-global cache. Preserve each
adapter's existing schema-draft and annotated-error behavior.

Rust schema-validation issue paths are JSON Pointers: `""` addresses the root,
`"/"` addresses an empty-name property, and property tokens escape `~` as `~0`
and `/` as `~1`, including missing required properties.

Cursor pagination uses only the finite built-ins `CursorQuery` and
`CursorPage<T>`. Cursors are opaque; absence of next cursor is the sole end
signal. Lazy SDK iteration stops after one typed error.
