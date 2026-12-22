import { err, isErr, ok, type Result } from "@oatscenter/result";
import { ulid } from "ulid";

import { ValidationError } from "./errors/index.ts";
import {
  type BareUlid,
  codecs,
  type Timestamp,
  type Ulid,
} from "./generated_support.ts";

export type { BareUlid, Timestamp, Ulid } from "./generated_support.ts";

function parse<T>(
  decode: (value: unknown) => T,
  value: string,
): Result<T, ValidationError> {
  try {
    return ok(decode(value));
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause);
    return err(new ValidationError({ errors: [{ path: "", message }], cause }));
  }
}

/**
 * The IDL `timestamp` for an instant, as the canonical UTC RFC 3339 string the
 * wire carries.
 *
 * @param value The instant; defaults to now.
 * @returns The timestamp, for example `2026-10-26T02:00:00.5Z`.
 * @throws {TypeError} If `value` is an invalid `Date`.
 */
export function timestamp(value: Date = new Date()): Timestamp {
  if (Number.isNaN(value.getTime())) throw new TypeError("Invalid Date");
  return codecs.timestamp.decode(value.toISOString());
}

/**
 * Parse an RFC 3339 string into the IDL `timestamp` type, normalized to UTC.
 *
 * @param value An RFC 3339 timestamp with a `Z` or numeric offset.
 * @returns The canonical UTC timestamp, or a `ValidationError`.
 */
export function parseTimestamp(
  value: string,
): Result<Timestamp, ValidationError> {
  return parse(codecs.timestamp.decode, value);
}

/**
 * A new IDL `bare_ulid`, for a record of the service's own. Every ID Trellis
 * makes is a `ulid` with its kind's prefix instead; see {@link newId}.
 *
 * @returns A freshly generated canonical ULID with no prefix.
 */
export function newBareUlid(): BareUlid {
  return codecs.bareUlid.decode(ulid());
}

/**
 * Parse a string into the IDL `bare_ulid` type.
 *
 * @param value A canonical (uppercase Crockford base32) ULID with no prefix.
 * @returns The ULID, or a `ValidationError`.
 */
export function parseBareUlid(
  value: string,
): Result<BareUlid, ValidationError> {
  return parse(codecs.bareUlid.decode, value);
}

/**
 * Parse a string into the IDL `ulid` type: an ID of any kind, its prefix
 * followed by a canonical ULID. Use {@link parseId} to require a kind.
 *
 * @param value An ID, such as `U01JD4Y9Q8B4N4R4E9B4S7G3T2`.
 * @returns The ID, or a `ValidationError`.
 */
export function parseUlid(value: string): Result<Ulid, ValidationError> {
  return parse(codecs.ulid.decode, value);
}

/** The prefix of each kind of ID Trellis makes, before its ULID. */
export const ID_PREFIXES = Object.freeze({
  user: "U",
  serviceDeployment: "S",
  serviceInstance: "SI",
  deviceDeployment: "D",
  deviceInstance: "DI",
  app: "A",
  role: "R",
  session: "SE",
  job: "J",
  operation: "O",
  instancePrincipal: "P",
  enrollmentSecret: "E",
  serviceClaim: "C",
  serviceUpdate: "SU",
  review: "RV",
  grant: "G",
  roleAssignment: "RA",
  oidcProvider: "OP",
  oidcRoleMapping: "OM",
  linkedSignIn: "L",
  export: "X",
  request: "RQ",
  errorReference: "ER",
  event: "EV",
  audit: "AU",
  idempotencyKey: "IK",
  allocation: "AL",
  installation: "IN",
  webhookDelivery: "WD",
  webhookAttempt: "WA",
  heartbeat: "HB",
  oauthGrant: "OG",
  portalSession: "PS",
  oauthTransaction: "OT",
  enforcementWork: "WK",
  attachment: "AT",
  connection: "CN",
  consentPresentation: "CP",
  providerNotice: "NT",
  owner: "OW",
  jobSubmission: "JS",
  jobWait: "JW",
  projection: "PJ",
  processInstance: "PI",
  serviceAccount: "SA",
  httpKey: "AK",
  httpMount: "HM",
  anonymous: "AN",
  hookSubscription: "HS",
  hookDelivery: "HD",
  accountFlow: "AF",
} as const);

/** A kind of ID Trellis makes. */
export type IdKind = keyof typeof ID_PREFIXES;

/**
 * A new ID of `kind`: its prefix, then a new ULID.
 *
 * @param kind The kind of ID, such as `"job"`.
 * @returns The ID, for example `J01JD4Y9Q8B4N4R4E9B4S7G3T2`.
 */
export function newId(kind: IdKind): Ulid {
  if (kind === "event") {
    // The ULID encoder draws one fraction per base32 digit. Fill all 16
    // bytes at once, with fresh randomness for every publication.
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    let index = 0;
    const id = ulid(Date.now(), () => bytes[index++] / 256);
    return codecs.ulid.decode(`${ID_PREFIXES[kind]}${id}`);
  }
  return codecs.ulid.decode(`${ID_PREFIXES[kind]}${ulid()}`);
}

/**
 * Parse an ID that came from outside as an ID of one of `kinds`: the prefix of
 * one of them, then a canonical ULID. A bare ULID is an ID of no kind and is
 * refused. The text is kept as it is; what parses is only uppercase letters
 * and digits, so it is one NATS subject token.
 *
 * @param value The ID's text.
 * @param kinds The kinds it may be.
 * @returns The ID, or a `ValidationError` naming what is wrong.
 */
export function parseId(
  value: string,
  ...kinds: IdKind[]
): Result<Ulid, ValidationError> {
  const parsed = parseUlid(value);
  if (isErr(parsed)) return parsed;
  const prefix = value.slice(0, value.length - 26);
  if (kinds.some((kind) => ID_PREFIXES[kind] === prefix)) {
    return parsed;
  }
  return err(
    new ValidationError({
      errors: [
        {
          path: "",
          message: `${value} is not ${kinds.map((kind) => `a ${kind} ID`).join(" or ")}`,
        },
      ],
    }),
  );
}
