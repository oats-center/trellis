# AGENTS.md

## Start Here

- Use `design/README.md` to choose the smallest relevant design-doc set for the
  task.
- Do not load the entire `design/` tree by default.
- Treat `design/` as architecture/protocol/invariant documentation, not as the
  TypeScript or Rust API reference. Public TS APIs should be documented with
  JSDoc for generated docs, and public Rust APIs should be documented with
  Rustdoc.
- Treat source as authoritative for exact current APIs. For TypeScript, verify
  exact public signatures against public entrypoints and their JSDoc. For Rust,
  verify exact APIs against Rustdoc generated from the current crate source
  (`cargo doc`); docs.rs hosts the published releases.
- If design docs and source disagree, treat source as the current as-built
  behavior and design docs as intended behavior; call out the drift instead of
  silently relying on stale docs.
- When working in a Svelte project, identify the project root first by finding
  the nearest ancestor directory that contains `svelte.config.*`.
- If that Svelte project root contains a `DESIGN.md`, read it before making UI,
  layout, styling, or component-structure changes in that project, and treat it
  as the local design contract.

## Functional Verification Only (Mandatory)

**Test functionality, not the current implementation's shape.** Every new or
changed test must exercise a meaningful action and establish an observable
outcome. Be able to name the real failure it catches; calling something an
"invariant", "regression test", "conformance check", or "drift guard" is not a
justification. Existing tests are not precedent: delete or replace low-value
assertions encountered in the affected area rather than preserving them.

- Start with live integration through the ordinary production runtime and real
  public clients for runtime functionality. Use the smallest real boundary in
  `design/core/testing-patterns.md` when a focused component test proves a
  distinct behavior more directly. Do not make every cheap algorithm test start
  a server, and do not substitute mocks for distributed functionality.
- Do not add or retain tests that merely repeat defaults, constructor field
  assignments, constants, configuration literals, private object shapes,
  source/AST substrings, documentation wording, or implementation inventories. A
  value asserted after a real operation, transformation, round trip, or
  lifecycle transition can prove functionality; assigning a value and asserting
  that same value does not.
- Do not test that an unreleased command, field, alias, code path, or earlier
  implementation was removed or stays absent. Delete its obsolete tests. Test
  the supported replacement behavior instead. Validate malformed or forbidden
  inputs only where their handling is a real supported behavioral contract.
- Keep focused tests for meaningful algorithms, parsing, security, data
  integrity, concurrency, and independent wire/cryptographic interoperability.
  Compile actual consumers to test public typing or generated APIs; do not grep
  generated output. Keep only fixtures and vectors consumed by a justified
  behavioral test, not a separate conformance catalog or reconciliation matrix.
- Avoid duplicate coverage of the same failure through multiple wrappers or
  languages when they execute the same underlying implementation. Cross-language
  tests must prove an actual interoperability boundary.

### Runtime Checks Must Have a Behavioral Reason

This rule also applies to production validation, not just test code. Do not add
or retain a startup/configuration "drift guard" merely to verify that stored
settings equal the literals the implementation currently writes. Do not add
local-versus-external or test-versus-production branching just to preserve such
a check.

Validate external or persisted state when a mismatch would violate a concrete
supported requirement, such as authorization, data integrity, retention, or
promised restart durability. Explain that failure, validate only what the
requirement needs, and exercise the resulting behavior at a real boundary. Do
not delete genuine safety checks merely because they compare values.

For example, hardcoding `storage == File` is not evidence that State works.
Exercise put/get, revision conflicts, deletion, and the promised lifecycle. An
ephemeral fixture does not need cross-run durability; a deployment promising
persistent state does. Treat a requirement-changing storage choice explicitly,
not as an excuse for a test-only runtime or a configuration-equality test.

### Runtime Cost Is Part of Test Quality

Reuse producer-built executables in CI; execution jobs must not rebuild the same
server or CLI. Keep independent suites parallel with isolated state, use bounded
readiness/event waits instead of arbitrary sleeps, and avoid repeated expensive
setup that proves nothing new. Do not hide core coverage behind skips, retries,
longer timeouts, or a nightly-only lane to obtain a green or faster result.
Report which behavior was verified and which checks actually ran, including
limitations. Do not add policy-text tests, source-scraping enforcement, test
inventories, or evidence ledgers to enforce this section.

## Repo-Wide Engineering Rules

- Keep changes minimal and aligned with the existing architecture.
- Check new code, and review changes, against the patterns in
  `design/core/engineering-patterns.md` (decisions inside the acting
  transaction, definitive IDs, code-based test assertions, classified retries
  with the shared backoff, rate-limited failure logs, durable effects, tests
  owning their resources).
- Do not add small or narrowly scoped helper functions that are rarely called.
  Inline the logic until it is repeated enough to justify extraction.
- All public format, protocol, wire, container, lockfile, token, ABI, and
  database migration baselines start at version `1` (`1`, `v1`, `V1`) for
  the first release (`0.100.0`).
- **Any change to a public format, protocol, schema, migration, or ABI version
  number requires careful human review and explicit human approval.** Never
  bump, rename, or alter these numbers unilaterally.
- Before adding aliases, migration code, compatibility shims, or dual-read or
  dual-write behavior for an unreleased breaking change, ask whether a
  compatibility path is actually wanted. Prefer a clean break unless the user
  asks for compatibility or persisted data or shipped behavior requires it.
- Before the first release (`0.100.0`), each independently migrated schema keeps
  exactly one `V1` initialization migration: edit that baseline in place for
  schema changes and use fresh development and test databases instead of
  appending migrations to carry an earlier pre-release database forward. Keep
  the migration runners, history/checksum validation, checks, and baseline
  files.
- **After the first release (`0.100.0`), all schema, storage, export/backup,
  and format changes must be automatically migrated forward and remain backwards
  compatible unless breaking compatibility is explicitly approved by the
  human.** Freeze every shipped `V1` baseline and `v1` format at `0.100.0`;
  subsequent SQL changes add ordered forward migrations (`V2`, `V3`, ...)
  instead of editing shipped baselines, and format changes retain automatic
  conversion and compatibility for earlier shipped versions unless breakage is
  approved.
- The operator of an installation is trusted. Do not add defences or second
  proofs whose only adversary is the operator; see "The operator is trusted"
  in `design/core/engineering-patterns.md`.
- Preserve the platform boundary from `design/core/trellis-patterns.md`: the
  Trellis platform repo owns runtime, protocol, tooling, and Trellis-owned
  contracts; cloud repos own domain services, apps, and domain models unless a
  Trellis-owned contract or shared runtime library needs them.
- Services communicate over NATS. Public cross-service surfaces should stay
  contract-owned and follow the subject and boundary rules in
  `design/core/trellis-patterns.md`.
- Service authors should treat resolved service resource bindings as Trellis
  runtime internals. Services must connect with `TrellisService.connect(...)`
  and use the returned `service.kv`, `service.store`, and `service.jobs`
  handles; do not import the core SDK for service bootstrap, call
  `Trellis.Bindings.Get`, construct `TrellisService` or `StoreHandle`, or pass
  binding/resource payloads into `Trellis` constructors.
- Use operations for caller-visible async workflows and jobs for service-private
  execution. See `design/core/service-development.md` and
  `design/operations/trellis-operations.md`.
- Follow the type-system rules in `design/core/type-system-patterns.md`: no
  `@ts-nocheck`, no `as any`, no `as unknown as`; prefer stronger honest public
  types over misleading compatibility.
- Author RPC, event, operation, and other contract schemas in native Trellis
  IDL. TypeScript and Rust consume generated types and descriptors; do not
  introduce handwritten contract-authoring or wire-schema definitions. TypeBox
  remains a generator/runtime implementation dependency.
- Use Zod for environment and config parsing in Trellis-owned TypeScript code.
  Downstream applications choose their own configuration and validation tools.
- Expected public or RPC failures should use `Result`-style modeling rather than
  thrown exceptions.
- Exported public functions, classes, and methods need JSDoc. See
  `design/core/observability-patterns.md`.
- Format files as part of the normal edit loop, before type checks and tests.
  For JS, TS, Svelte, JSON, Markdown, CSS, and SVG files, run
  `npm exec -- prettier --write <changed files>`. For Rust files, run
  `cargo fmt --manifest-path Cargo.toml --package <crate>` when the crate is
  known, or `rustfmt --edition 2021 <changed .rs files>` for narrow file-scoped
  edits. Generated implementations are disposable build artifacts: do not commit
  or enforce formatting on them. Trellis-owned Rust libraries generate bindings
  into Cargo `OUT_DIR`; project SDKs are generated before consumption. Do not
  bulk-format unrelated drift unless the user asks for that cleanup; report it
  separately.
- Before reporting work done, run `bash scripts/check.sh quick`: it runs the
  Pipeline's fast checks exactly as CI does (formatting, cargo deny, Prettier,
  `llms-full.txt`, clippy for every feature set, the TypeScript, Console and
  Portal type checks, and the integration fixture builds). If it warns that the
  local Rust differs from CI's, rerun with the `RUSTUP_TOOLCHAIN` it names.
- When changes affect contracts, generated SDKs, or runtime surfaces that depend
  on generated artifacts, run `cargo xtask install` as part of verification.
- Follow `docs/src/routes/guides/releasing-trellis/+page.md` for testing and
  release practice and `design/core/testing-patterns.md` for test design. Test
  each invariant at the smallest real boundary that proves it. Use live
  TypeScript and Rust integration for transport, authorization, cross-language,
  process-lifecycle, restart, NATS, and distributed-coordination behavior. Use
  real component or adapter integration tests for deterministic transaction,
  repository, projection, reducer, and state-machine invariants. Do not use fake
  NATS, fake Hono, fake storage, fake runtime, fake auth, fake generated
  clients, or synthetic failure hooks when a real boundary can prove the
  invariant.
- Live integration uses real NATS and Trellis infrastructure. Executable Rust
  and Node tests are the catalog; separate matrices and inventory reconciliation
  are not maintained. Hidden skips are forbidden.
- Tests must exercise behavior realizable in an ordinary production build. Do
  not add or retain `test-support` features, test-only runtime constructors,
  verified-context injection, readiness bypasses, or instrumentation compiled
  only for tests. Do not replace these with differently named testing hooks.
  Ordinary test modules may test pure functions and real adapters, but must
  exercise unchanged production implementations. Live acceptance uses normal
  builds, real infrastructure, and public behavior; use existing production
  diagnostics when measurements are needed.
- The `Pipeline` workflow owns correctness verification, including the full
  live suite, and on a `release/v*` push publishes that run's verified artifacts
  after its acceptance gate; publication rebuilds and re-verifies nothing. Rust supports the current stable toolchain; no
  older compiler compatibility is promised.
- Release work must keep release-managed Trellis versions consistent through the
  Rust xtask release commands, verify `CHANGELOG.md` against changes since the
  previous release, and run the release verification checklist before the
  release commit.
- Keep design/** and docs/** current with implementation changes; documentation
  updates do not require separate approval. Surface architectural disagreements
  explicitly rather than silently changing the intended design.
- The docs site is Sveltepress, shared in look with the other OATS sites
  (`docs/src/lib/family/`, copied verbatim between repositories). A guide is
  `docs/src/routes/guides/<path>/+page.md` with `title` and `description`
  frontmatter, listed in `docs/sidebar.json`. Design pages are generated from
  `design/**` by `npm run docs:design`; edit `design/`, not the generated routes.
- Keep `docs/static/llms-core.txt`, `docs/static/llms-typescript.txt`,
  `docs/static/llms-rust.txt`, and `docs/static/llms-svelte.txt` current
  when Trellis features, service-author workflows, public TypeScript APIs,
  public Rust APIs, generated SDK behavior, contract authoring, runtime
  surfaces, operations, jobs, resources, state, files, events, or
  install/tooling workflows change. These files are user-facing guidance for
  service repos that consume Trellis; do not include Trellis-repo-only
  instructions unless the same command or rule is also the intended service-repo
  pattern. Put each fact once, in the section it belongs to: language-neutral
  rules in `llms-core.txt`, language-specific APIs in the language guide; do not
  append unsectioned paragraphs. `llms.txt` is the index. `llms-full.txt` is
  generated by `node docs/scripts/build_llms_full.ts`; rerun it after editing
  the guides (Lint fails on a stale copy).

## Frontend Rules

- For Svelte work, follow `design/core/frontend-svelte-patterns.md`.
- For nested Svelte apps in this repo, prefer project-local design guidance from
  the nearest Svelte-root `DESIGN.md` in addition to the shared frontend rules.
- Prefer Svelte 5 runes, private `#state`, public getters, and methods that own
  state mutation.

## Specialist Skills

- Use `rust-best-practices` before substantial Rust edits or Rust code review.
- Use `svelte-code-writer` and `svelte-core-bestpractices` for Svelte components
  or Svelte modules.
- Use `daisyui` when working in a project that uses daisyUI.

## Common Reading Paths

- Architecture and boundaries: `design/core/trellis-patterns.md`
- Type system and errors: `design/core/type-system-patterns.md`
- Service layout and jobs vs operations: `design/core/service-development.md`
- Auth architecture, protocol, and wire APIs: `design/auth/trellis-auth.md`,
  `design/auth/auth-protocol.md`, `design/auth/auth-api.md`
- Device activation: `design/auth/device-activation.md`
- Operations design: `design/operations/trellis-operations.md`
- Jobs design: `design/jobs/trellis-jobs.md`
- TypeScript contract authoring: `design/contracts/trellis-idl.md`
- Rust contract generation/facades:
  `design/contracts/trellis-rust-contract-libraries.md`
- Contract catalog, manifests, and permission derivation:
  `design/contracts/trellis-api-participants.md`
- State semantics and migrations: `design/core/state-patterns.md`
- Observability, correlation, and JSDoc expectations:
  `design/core/observability-patterns.md`
- Testing policy and live integration parity: `design/core/testing-patterns.md`
- Frontend conventions: `design/core/frontend-svelte-patterns.md`
