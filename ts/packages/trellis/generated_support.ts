/** A runtime codec emitted and composed by generated Trellis packages. */
export type Codec<TOutput, TInput = TOutput> = Readonly<{
  decode(value: unknown): TOutput;
  encode(value: TInput): unknown;
}>;

/** Optional fields when constructing a generated declared error. */
export type DeclaredErrorOptions = ErrorOptions & {
  /** Human-readable message; defaults to the declared error's name. */
  message?: string;
  context?: Record<string, unknown>;
  id?: string;
  traceId?: string;
};

/** Serializable fields shared by generated declared errors. */
export type SerializableErrorData = {
  id: string;
  type: string;
  message: string;
  context?: Record<string, unknown>;
  traceId?: string;
} & Record<string, unknown>;

type CodecValue<C> = C extends { decode(value: unknown): infer T } ? T : never;
type CodecInputValue<C> = C extends { encode(value: infer T): unknown }
  ? T
  : CodecValue<C>;
type OpenEnum<T extends string> =
  T | (string & { readonly __openEnum?: never });
/** An IDL `timestamp`: a canonical UTC RFC 3339 string. */
export type Timestamp = string & { readonly __timestamp: unique symbol };
/** An IDL `ulid`: an ID Trellis makes, the one- or two-letter prefix naming its kind, then a canonical ULID. */
export type Ulid = string & { readonly __ulid: unique symbol };
/** An IDL `bare_ulid`: a canonical ULID with no prefix, for a service's own records. */
export type BareUlid = string & { readonly __bareUlid: unique symbol };
/** Strict input shape for IDL `CursorQuery`. */
export interface CursorQueryInput {
  readonly cursor?: string;
  readonly limit?: number;
}
/** Open decoded shape for IDL `CursorQuery`. */
export interface CursorQuery {
  readonly cursor?: string;
  readonly limit?: number;
  readonly [key: string]: unknown;
}
/** Strict input shape for cursor pagination metadata. */
export interface CursorPageInfoInput {
  readonly nextCursor?: string;
}
/** Open decoded shape for cursor pagination metadata. */
export interface CursorPageInfo {
  readonly nextCursor?: string;
  readonly [key: string]: unknown;
}
/** Strict input shape for IDL `CursorPage<T>`. */
export interface CursorPageInput<T> {
  readonly items: readonly T[];
  readonly page: CursorPageInfoInput;
}
/** Open decoded shape for IDL `CursorPage<T>`. */
export interface CursorPage<T> {
  readonly items: T[];
  readonly page: CursorPageInfo;
  readonly [key: string]: unknown;
}
type OptionalCodec<TOutput, TInput = TOutput> = Codec<
  TOutput | undefined,
  TInput | undefined
> &
  Readonly<{ optional: true }>;
type ModelField = Codec<unknown, never> | OptionalCodec<unknown, never>;
type ModelValue<F extends Readonly<Record<string, ModelField>>> = {
  [
    K in keyof F as F[K] extends OptionalCodec<unknown, never> ? never : K
  ]: CodecValue<F[K]>;
} & {
  [
    K in keyof F as F[K] extends OptionalCodec<unknown, never> ? K : never
  ]?: Exclude<CodecValue<F[K]>, undefined>;
};
type ModelInputValue<F extends Readonly<Record<string, ModelField>>> = {
  [
    K in keyof F as F[K] extends OptionalCodec<unknown, never> ? never : K
  ]: CodecInputValue<F[K]>;
} & {
  [
    K in keyof F as F[K] extends OptionalCodec<unknown, never> ? K : never
  ]?: Exclude<CodecInputValue<F[K]>, undefined>;
};

function fail(expected: string): never {
  throw new TypeError(`Expected ${expected}`);
}

function codec<TOutput, TInput = TOutput>(
  decode: (value: unknown) => TOutput,
  encode: (value: TInput) => unknown = decode as (value: TInput) => unknown,
): Codec<TOutput, TInput> {
  return Object.freeze({ decode, encode });
}

function integer(
  name: string,
  minimum: number,
  maximum: number,
): Codec<number> {
  return codec((value) =>
    typeof value === "number" &&
    Number.isInteger(value) &&
    value >= minimum &&
    value <= maximum &&
    !Object.is(value, -0)
      ? value
      : fail(`${name} integer`),
  );
}

function bigintCodec(
  name: string,
  minimum: bigint,
  maximum: bigint,
): Codec<bigint> {
  const pattern = /^(?:0|-?[1-9][0-9]*)$/;
  return codec(
    (value) => {
      if (typeof value !== "string" || !pattern.test(value)) {
        return fail(`${name} decimal string`);
      }
      const decoded = BigInt(value);
      return decoded >= minimum && decoded <= maximum
        ? decoded
        : fail(`${name} decimal string`);
    },
    (value) =>
      typeof value === "bigint" && value >= minimum && value <= maximum
        ? value.toString()
        : fail(`${name} bigint`),
  );
}

const stringCodec = codec<string>((value) =>
  typeof value === "string" ? value : fail("string"),
);
const boolCodec = codec<boolean>((value) =>
  typeof value === "boolean" ? value : fail("boolean"),
);
const numberCodec = codec<number>((value) =>
  typeof value === "number" && Number.isFinite(value)
    ? value
    : fail("finite number"),
);

function decodeBase64(value: unknown): Uint8Array {
  if (
    typeof value !== "string" ||
    value.length % 4 !== 0 ||
    !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(
      value,
    )
  ) {
    return fail("padded standard base64 string");
  }
  const binary = atob(value);
  const decoded = Uint8Array.from(binary, (character) =>
    character.charCodeAt(0),
  );
  return encodeBase64(decoded) === value
    ? decoded
    : fail("padded standard base64 string");
}

function encodeBase64(value: Uint8Array): string {
  if (!(value instanceof Uint8Array)) return fail("Uint8Array");
  let binary = "";
  for (const byte of value) binary += String.fromCharCode(byte);
  return btoa(binary);
}

function timestamp(value: unknown): Timestamp {
  if (typeof value !== "string") return fail("RFC 3339 timestamp");
  const match =
    /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/i.exec(
      value,
    );
  if (!match) return fail("RFC 3339 timestamp");
  const [, seconds, fraction, offset] = match;
  if (seconds.slice(-2) === "60") {
    return fail("RFC 3339 timestamp without leap second");
  }
  const localSeconds = seconds.replace("t", "T");
  const local = new Date(`${localSeconds}Z`);
  if (
    Number.isNaN(local.getTime()) ||
    local.toISOString().slice(0, 19) !== localSeconds
  ) {
    return fail("RFC 3339 timestamp");
  }
  if (
    offset.toUpperCase() !== "Z" &&
    (+offset.slice(1, 3) > 23 || +offset.slice(4) > 59)
  ) {
    return fail("RFC 3339 timestamp");
  }
  const utc = new Date(`${localSeconds}${offset.toUpperCase()}`);
  if (Number.isNaN(utc.getTime())) return fail("RFC 3339 timestamp");
  const canonical = utc.toISOString().slice(0, 19);
  if (canonical[0] === "+" || canonical[0] === "-") {
    return fail("RFC 3339 timestamp");
  }
  const digits = fraction?.replace(/0+$/, "");
  return `${canonical}${digits ? `.${digits}` : ""}Z` as Timestamp;
}

const ulidPattern = /^[A-Z]{1,2}[0-7][0-9A-HJKMNP-TV-Z]{25}$/;
const bareUlidPattern = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;

/** Declared IDL constraints a generated codec enforces. */
type Limits = Readonly<{
  min?: number | bigint;
  max?: number | bigint;
  minCount?: number;
  maxCount?: number;
}>;

/**
 * Enforce declared bounds in both directions, so a provider never hands a
 * handler an out-of-bounds input and a caller never sends one. String length
 * counts Unicode code points, as JSON Schema does.
 */
function checkLimits(value: unknown, limits: Limits): void {
  const count =
    typeof value === "string"
      ? codePointCount(value, limits)
      : Array.isArray(value)
        ? value.length
        : undefined;
  if (count !== undefined) {
    if (limits.minCount !== undefined && count < limits.minCount)
      fail(
        `at least ${limits.minCount} ${typeof value === "string" ? "characters" : "items"}`,
      );
    if (limits.maxCount !== undefined && count > limits.maxCount)
      fail(
        `at most ${limits.maxCount} ${typeof value === "string" ? "characters" : "items"}`,
      );
  }
  if (typeof value === "number" || typeof value === "bigint") {
    if (limits.min !== undefined && value < limits.min)
      fail(`a value of at least ${limits.min}`);
    if (limits.max !== undefined && value > limits.max)
      fail(`a value of at most ${limits.max}`);
  }
}

/**
 * Count a string's code points as string iteration does: a surrogate pair is
 * one, a lone surrogate is one. A string has between half its UTF-16 length
 * and its UTF-16 length in code points, so when that whole range satisfies
 * the limits the exact count cannot change the outcome and is skipped.
 */
function codePointCount(value: string, limits: Limits): number {
  const units = value.length;
  if (
    (limits.maxCount === undefined || units <= limits.maxCount) &&
    (limits.minCount === undefined || Math.ceil(units / 2) >= limits.minCount)
  )
    return units;
  let count = 0;
  for (let index = 0; index < units; index++, count++) {
    const unit = value.charCodeAt(index);
    if (unit >= 0xd800 && unit <= 0xdbff && index + 1 < units) {
      const next = value.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) index++;
    }
  }
  return count;
}

/** A value the IDL `json` type carries unchecked. */
export type JsonValue =
  null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

/** Accept only values JSON can represent, so `json` round-trips exactly. */
function jsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === "boolean" || typeof value === "string")
    return value;
  if (typeof value === "number")
    return Number.isFinite(value) ? value : fail("finite JSON number");
  if (Array.isArray(value)) return value.map(jsonValue);
  const prototype =
    typeof value === "object" ? Object.getPrototypeOf(value) : undefined;
  if (prototype === Object.prototype || prototype === null) {
    const result: { [key: string]: JsonValue } = {};
    for (const [key, item] of Object.entries(value as object)) {
      // Define rather than assign: assigning `__proto__` would invoke the
      // inherited setter instead of keeping it as an ordinary JSON key.
      if (item !== undefined)
        Object.defineProperty(result, key, {
          value: jsonValue(item),
          enumerable: true,
          writable: true,
          configurable: true,
        });
    }
    return result;
  }
  return fail("JSON value");
}

/** Browser-safe codec vocabulary consumed by generated TypeScript packages. */
export const codecs = Object.freeze({
  string: stringCodec,
  bool: boolCodec,
  i32: integer("i32", -0x8000_0000, 0x7fff_ffff),
  u32: integer("u32", 0, 0xffff_ffff),
  i64: bigintCodec("i64", -(1n << 63n), (1n << 63n) - 1n),
  u64: bigintCodec("u64", 0n, (1n << 64n) - 1n),
  f64: numberCodec,
  bytes: codec<Uint8Array>(decodeBase64, encodeBase64),
  timestamp: codec<Timestamp>(timestamp),
  ulid: codec<Ulid>((value) =>
    typeof value === "string" && ulidPattern.test(value)
      ? (value as Ulid)
      : fail("ID: its kind's prefix, then a canonical ULID"),
  ),
  bareUlid: codec<BareUlid>((value) =>
    typeof value === "string" && bareUlidPattern.test(value)
      ? (value as BareUlid)
      : fail("canonical ULID"),
  ),
  json: codec<JsonValue>(jsonValue),
  bounded<T>(inner: Codec<T>, limits: Limits): Codec<T> {
    return codec(
      (value) => {
        const decoded = inner.decode(value);
        checkLimits(decoded, limits);
        return decoded;
      },
      (value) => {
        checkLimits(value, limits);
        return inner.encode(value);
      },
    );
  },
  openEnum<const T extends string>(values: readonly T[]): Codec<OpenEnum<T>> {
    if (values.some((value) => typeof value !== "string")) {
      fail("generated string enum values");
    }
    return codec((value) => {
      if (typeof value !== "string") return fail("string enum value");
      return value as OpenEnum<T>;
    });
  },
  model<const F extends Readonly<Record<string, ModelField>>>(
    fields: F,
  ): Codec<ModelValue<F>, ModelInputValue<F>> {
    // Resolve the field table once, not on every value.
    const names = Object.keys(fields);
    const known = new Set(names);
    const optional = names.map((name) => "optional" in fields[name]);
    const decoders = names.map((name) => fields[name].decode);
    const encoders = names.map((name) => fields[name].encode);
    const isEnumerable = Object.prototype.propertyIsEnumerable;
    const transform = (
      value: unknown,
      convert: readonly ((value: never) => unknown)[],
    ): Record<string, unknown> => {
      if (value === null || typeof value !== "object" || Array.isArray(value)) {
        return fail("object");
      }
      const source = value as Record<string, unknown>;
      const target: Record<string, unknown> = {};
      let ownKnown = 0;
      for (let index = 0; index < names.length; index++) {
        const name = names[index];
        if (isEnumerable.call(source, name)) ownKnown++;
        const fieldValue = source[name];
        if (fieldValue === undefined && optional[index]) continue;
        target[name] = convert[index](fieldValue as never);
      }
      // Carry fields this contract version does not know through unchanged.
      // When every own key is a known field there is nothing to copy.
      const keys = Object.keys(source);
      if (keys.length === ownKnown) return target;
      for (const name of keys) {
        if (known.has(name)) continue;
        // Define rather than assign: assigning `__proto__` would invoke the
        // inherited setter instead of keeping it as an ordinary key.
        Object.defineProperty(target, name, {
          value: source[name],
          enumerable: true,
          writable: true,
          configurable: true,
        });
      }
      return target;
    };
    return codec<ModelValue<F>, ModelInputValue<F>>(
      (value) => transform(value, decoders) as ModelValue<F>,
      (value) => transform(value, encoders),
    );
  },
  named<TOutput, NamedOutput extends TOutput, TInput = TOutput>(
    _name: string,
    value: Codec<TOutput, TInput>,
  ): Codec<NamedOutput, TInput> {
    return codec(
      (input) => value.decode(input) as NamedOutput,
      (input) => value.encode(input),
    );
  },
  list<TOutput, TInput = TOutput>(
    item: Codec<TOutput, TInput>,
  ): Codec<TOutput[], readonly TInput[]> {
    return codec(
      (value) =>
        Array.isArray(value) ? value.map(item.decode) : fail("array"),
      (value) =>
        Array.isArray(value) ? value.map(item.encode) : fail("array"),
    );
  },
  map<TOutput, TInput = TOutput>(
    item: Codec<TOutput, TInput>,
  ): Codec<Record<string, TOutput>, Readonly<Record<string, TInput>>> {
    return codec(
      (value) => {
        if (
          value === null ||
          typeof value !== "object" ||
          Array.isArray(value)
        ) {
          return fail("object map");
        }
        return Object.fromEntries(
          Object.entries(value).map(([key, entry]) => [
            key,
            item.decode(entry),
          ]),
        );
      },
      (value) =>
        Object.fromEntries(
          Object.entries(value).map(([key, entry]) => [
            key,
            item.encode(entry),
          ]),
        ),
    );
  },
  nullable<TOutput, TInput = TOutput>(
    value: Codec<TOutput, TInput>,
  ): Codec<TOutput | null, TInput | null> {
    return codec(
      (input) => (input === null ? null : value.decode(input)),
      (input) => (input === null ? null : value.encode(input)),
    );
  },
  optional<TOutput, TInput = TOutput>(
    value: Codec<TOutput, TInput>,
  ): OptionalCodec<TOutput, TInput> {
    return Object.freeze({
      optional: true as const,
      decode: (input: unknown) =>
        input === undefined ? undefined : value.decode(input),
      encode: (input: TInput | undefined) =>
        input === undefined ? undefined : value.encode(input),
    });
  },
  ref<TOutput, TInput = TOutput>(
    get: () => Codec<TOutput, TInput>,
  ): Codec<TOutput, TInput> {
    return codec(
      (value) => get().decode(value),
      (value) => get().encode(value),
    );
  },
  recursive<TOutput, TInput = TOutput>(
    build: (self: Codec<TOutput, TInput>) => Codec<TOutput, TInput>,
  ): Codec<TOutput, TInput> {
    let resolved: Codec<TOutput, TInput> | undefined;
    const get = () => {
      resolved ??= build(self);
      return resolved;
    };
    const self = codec<TOutput, TInput>(
      (value) => get().decode(value),
      (value) => get().encode(value),
    );
    return self;
  },
});

type ApiDescriptorInput =
  import("./participant_runtime/participant.ts").GeneratedApiDescriptor;

type PackageEvidenceInput = Readonly<{
  rootPackage: string;
  rootDigest: string;
  packages: readonly Readonly<{
    name: string;
    version: string;
    digest: string;
    source: string;
  }>[];
}>;

type ApiSelection = Readonly<{
  api: ApiDescriptorInput;
  actions: readonly Readonly<{
    descriptorName: string;
    direction: "call" | "invoke" | "publish" | "subscribe";
    optionalCapabilities: readonly string[];
  }>[];
  optionalCapabilities: readonly string[];
}>;

/** Source-owned public-client selections and local codecs, never principal installation evidence. */
export type AppRequestDescriptor = Readonly<{
  /** Source-local identity, not the registered OAuth client ID. */
  id: string;
  /** Browser origin binding or native durable-key binding. */
  kind: "browser" | "native";
  /** Whole capabilities necessary for this workflow. */
  requiredCapabilities: readonly string[];
  /** Whole capabilities requested only when authorized and approved. */
  optionalCapabilities: readonly string[];
  /** Compiler-derived callable surfaces; these do not confer authority. */
  uses: readonly ApiSelection[];
  /** Compiler-owned flat client names for selected API actions. */
  actionNames: Readonly<Record<string, string>>;
  /** Settings an administrator keeps for the app, keyed by field name. */
  config?: Readonly<Record<string, ConfigFieldDescriptor>>;
  /**
   * Package evidence of the build, present when the app declares settings so
   * an administrator can attach its declaration to the app's client.
   */
  packageEvidence?: unknown;
  /** Local State encoding metadata, not provisioned resource declarations. */
  states: Readonly<
    Record<
      string,
      Readonly<{
        codec: Codec<unknown>;
        version: number;
        migrations: Readonly<Record<number, Codec<unknown>>>;
        registration?: Readonly<{
          representation: Readonly<{ version: number; schema: Uint8Array }>;
          accepts: readonly Readonly<{ version: number; schema: Uint8Array }>[];
        }>;
      }>
    >
  >;
}>;

/** One generated configuration field: how to decode it and how it applies. */
export type ConfigFieldDescriptor = Readonly<{
  codec: Readonly<{ decode(value: unknown): unknown }>;
  /** No default: Trellis holds the participant until a value is set. */
  required: boolean;
  /** Write-only for administrators; only the participant reads it. */
  secret: boolean;
  /** Read only at connect; a change waits for the next connection. */
  restart: boolean;
}>;

type ParticipantDescriptorInput = Readonly<{
  kind: "service" | "device";
  id: string;
  identity: string;
  path: string;
  implements: readonly ApiDescriptorInput[];
  uses: readonly ApiSelection[];
  requiredCapabilities: readonly string[];
  optionalCapabilities: readonly string[];
  actionNames: Readonly<Record<string, string>>;
  resources: Readonly<Record<string, Readonly<Record<string, unknown>>>>;
  /** Settings the participant reads from Trellis, keyed by field name. */
  config?: Readonly<Record<string, ConfigFieldDescriptor>>;
  companion?: Readonly<{
    request: AppRequestDescriptor;
    availability: "required" | "optional";
  }>;
  packageEvidence: PackageEvidenceInput;
}>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isCodec(value: unknown): value is Codec<unknown> {
  return (
    isRecord(value) &&
    typeof value.decode === "function" &&
    typeof value.encode === "function"
  );
}

function validateAction(name: string, action: Record<string, unknown>): void {
  if (
    !["rpc", "operation", "event", "live"].includes(String(action.kind)) ||
    action.descriptorName !== name ||
    !name.startsWith(`${action.kind}:`) ||
    name.length === String(action.kind).length + 1
  ) {
    fail("generated action descriptor");
  }
  switch (action.kind) {
    case "rpc":
      if (
        !isCodec(action.input) ||
        !isCodec(action.output) ||
        !Array.isArray(action.errors) ||
        typeof action.download !== "boolean" ||
        (action.pagination !== undefined && action.pagination !== "cursor")
      )
        fail("generated RPC descriptor");
      break;
    case "operation":
      if (
        !isCodec(action.input) ||
        !isCodec(action.output) ||
        (action.progress !== undefined && !isCodec(action.progress)) ||
        !Array.isArray(action.errors) ||
        !isRecord(action.signals) ||
        Object.values(action.signals).some((value) => !isCodec(value)) ||
        typeof action.upload !== "boolean" ||
        typeof action.stream !== "boolean" ||
        (action.stream && !action.upload)
      )
        fail("generated operation descriptor");
      break;
    case "event":
      if (
        !isCodec(action.payload) ||
        !Array.isArray(action.parameters) ||
        action.parameters.some(
          (path) =>
            !Array.isArray(path) ||
            path.some((part) => typeof part !== "string"),
        )
      )
        fail("generated event descriptor");
      break;
    case "live":
      if (!isCodec(action.input) || !isCodec(action.event)) {
        fail("generated live descriptor");
      }
      break;
  }
}

function validateApiDescriptor(descriptor: ApiDescriptorInput): void {
  if (
    !descriptor ||
    typeof descriptor !== "object" ||
    typeof descriptor.identity !== "string" ||
    descriptor.identity.length === 0 ||
    !isRecord(descriptor.actions)
  ) {
    fail("API descriptor");
  }
  for (const [name, action] of Object.entries(descriptor.actions)) {
    validateAction(name, action);
  }
}

/** Validate and retain generated API evidence without deriving authority from it. */
export function apiDescriptor<const T extends ApiDescriptorInput>(
  descriptor: T,
): T {
  validateApiDescriptor(descriptor);
  for (const action of Object.values(descriptor.actions)) Object.freeze(action);
  Object.freeze(descriptor.actions);
  return Object.freeze(descriptor);
}

function validateResource(resource: Record<string, unknown>): void {
  if (
    !["state", "kv", "store", "job", "consumer", "webhook"].includes(
      String(resource.kind),
    ) ||
    !["required", "optional"].includes(String(resource.availability))
  )
    fail("generated resource descriptor");
  if (resource.kind === "state" || resource.kind === "kv") {
    if (
      !isCodec(resource.codec) ||
      typeof resource.version !== "number" ||
      !Number.isInteger(resource.version) ||
      resource.version <= 0 ||
      !isRecord(resource.migrations)
    )
      fail("generated representation descriptor");
    const currentVersion = resource.version;
    if (
      Object.entries(resource.migrations).some(
        ([version, value]) =>
          !/^[1-9][0-9]*$/.test(version) ||
          Number(version) >= currentVersion ||
          !isCodec(value),
      )
    )
      fail("generated representation descriptor");
  } else if (
    resource.kind === "job" &&
    (!isCodec(resource.payload) ||
      (resource.result !== undefined && !isCodec(resource.result)) ||
      (resource.update !== undefined && !isCodec(resource.update)))
  ) {
    fail("generated job descriptor");
  }
  if (resource.kind === "job") {
    if (
      resource.deadlineMs !== undefined &&
      (!Number.isInteger(resource.deadlineMs) ||
        Number(resource.deadlineMs) <= 0)
    )
      fail("generated job descriptor");
    if (resource.retry !== undefined) {
      if (
        !isRecord(resource.retry) ||
        !Number.isInteger(resource.retry.attempts) ||
        Number(resource.retry.attempts) <= 0 ||
        !Array.isArray(resource.retry.backoffMs) ||
        resource.retry.backoffMs.length !==
          Number(resource.retry.attempts) - 1 ||
        resource.retry.backoffMs.some(
          (value) => !Number.isInteger(value) || Number(value) <= 0,
        )
      )
        fail("generated job descriptor");
    }
  }
}

function validatePackageEvidence(evidence: PackageEvidenceInput): void {
  if (
    !isRecord(evidence) ||
    typeof evidence.rootPackage !== "string" ||
    evidence.rootPackage.length === 0 ||
    typeof evidence.rootDigest !== "string" ||
    evidence.rootDigest.length === 0 ||
    !Array.isArray(evidence.packages)
  )
    fail("package evidence");
  let previous = "";
  let rootFound = false;
  for (const entry of evidence.packages) {
    if (
      !isRecord(entry) ||
      typeof entry.name !== "string" ||
      entry.name.length === 0 ||
      entry.name <= previous ||
      typeof entry.version !== "string" ||
      entry.version.length === 0 ||
      typeof entry.digest !== "string" ||
      entry.digest.length === 0 ||
      typeof entry.source !== "string" ||
      entry.source.length === 0
    )
      fail("sorted package evidence");
    previous = entry.name;
    if (entry.name === evidence.rootPackage) {
      if (entry.digest !== evidence.rootDigest) {
        fail("matching root package evidence");
      }
      rootFound = true;
    }
  }
  if (!rootFound) fail("root package evidence");
}

/** Validate and retain generated participant evidence without resolving grants or authority. */
export function participantDescriptor<
  const T extends ParticipantDescriptorInput,
>(descriptor: T): T {
  if (
    !descriptor ||
    typeof descriptor !== "object" ||
    !["service", "device"].includes(descriptor.kind) ||
    descriptor.id !== descriptor.identity ||
    typeof descriptor.identity !== "string" ||
    descriptor.identity.length === 0 ||
    typeof descriptor.path !== "string" ||
    descriptor.path.length === 0 ||
    !isRecord(descriptor.packageEvidence) ||
    typeof descriptor.packageEvidence.rootPackage !== "string" ||
    descriptor.identity !==
      `${descriptor.packageEvidence.rootPackage}.${descriptor.path}` ||
    !Array.isArray(descriptor.implements) ||
    !Array.isArray(descriptor.uses) ||
    !Array.isArray(descriptor.requiredCapabilities) ||
    !Array.isArray(descriptor.optionalCapabilities) ||
    !isRecord(descriptor.actionNames) ||
    !isRecord(descriptor.resources)
  ) {
    fail("participant descriptor");
  }
  for (const api of descriptor.implements) validateApiDescriptor(api);
  const selections: readonly ApiSelection[] = descriptor.uses;
  for (const selection of selections) {
    if (
      !isRecord(selection) ||
      !isRecord(selection.api) ||
      !Array.isArray(selection.actions) ||
      !Array.isArray(selection.optionalCapabilities)
    )
      fail("generated action selection");
    const api = selection.api;
    validateApiDescriptor(api);
    for (const selected of selection.actions) {
      if (
        !isRecord(selected) ||
        typeof selected.descriptorName !== "string" ||
        !(selected.descriptorName in api.actions) ||
        !Array.isArray(selected.optionalCapabilities) ||
        selected.optionalCapabilities.some((value) => typeof value !== "string")
      )
        fail("generated action selection");
      const kind = api.actions[selected.descriptorName].kind;
      if (
        (kind === "rpc" && selected.direction !== "call") ||
        (kind === "operation" && selected.direction !== "invoke") ||
        (kind === "event" &&
          selected.direction !== "publish" &&
          selected.direction !== "subscribe") ||
        (kind === "live" && selected.direction !== "subscribe")
      )
        fail("generated action direction");
    }
    if (
      selection.optionalCapabilities.some((value) => typeof value !== "string")
    ) {
      fail("generated action selection");
    }
  }
  for (const resource of Object.values(descriptor.resources)) {
    validateResource(resource);
    Object.freeze(resource);
  }
  for (const field of Object.values(descriptor.config ?? {})) {
    if (
      !isRecord(field) ||
      !isCodec(field.codec) ||
      typeof field.required !== "boolean" ||
      typeof field.secret !== "boolean" ||
      typeof field.restart !== "boolean"
    )
      fail("generated config field");
    Object.freeze(field);
  }
  if (descriptor.companion) {
    if (
      descriptor.kind !== "device" ||
      !isRecord(descriptor.companion.request) ||
      !["required", "optional"].includes(descriptor.companion.availability) ||
      !["browser", "native"].includes(descriptor.companion.request.kind) ||
      descriptor.companion.request.id.split(".").slice(0, -1).join(".") !==
        descriptor.identity
    ) {
      fail("companion descriptor");
    }
    Object.freeze(descriptor.companion);
  }
  validatePackageEvidence(descriptor.packageEvidence);
  Object.freeze(descriptor.implements);
  Object.freeze(descriptor.uses);
  Object.freeze(descriptor.resources);
  Object.freeze(descriptor.packageEvidence.packages);
  Object.freeze(descriptor.packageEvidence);
  return Object.freeze(descriptor);
}
