import type { Capability, Choice } from "../portal_types";

/** Who is signed in, as they know themselves. */
export interface SignedInAs {
  name: string | null;
  username: string | null;
  email: string | null;
}

export interface EnrollmentReview {
  roles?:
    | {
        roleId: string;
        title: string;
        description: string;
        required: boolean;
        available: boolean;
      }[]
    | null;
  reviewId: string;
  state: string;
  revision: string;
  expiresAt: string;
  participantId: string;
  deviceType: string;
  deviceName: string;
  instanceId: string;
  canDecide: boolean;
  signedInAs: SignedInAs;
}

/** Uppercases a typed device code and groups it as `XXXX-XXXX`. */
export function formatDeviceCode(value: string): string {
  const code = value
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, "")
    .slice(0, 8);
  return code.length > 4 ? `${code.slice(0, 4)}-${code.slice(4)}` : code;
}

/** Up to two initials of a name, for an account without a picture. */
export function initials(name: string): string {
  return name
    .split(/[\s@._-]+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part.charAt(0).toUpperCase())
    .join("");
}

/** A name, a username, an email: the distinct ones, most familiar first. */
export function knownAs(person: SignedInAs): string[] {
  return [...new Set([person.name, person.username, person.email])].filter(
    (part): part is string => !!part,
  );
}

export function normalizeEnrollmentCode(value: string): string {
  return value
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, "")
    .slice(0, 8);
}

export function readableName(name: string): string {
  if (!/^[A-Za-z][a-zA-Z0-9]*(\.[A-Za-z][a-zA-Z0-9]*)*$/.test(name))
    return name;
  const words = (name.split(".").at(-1) ?? name)
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

/** This browser's Portal CSRF token, as its cookie holds it now. */
export function readCsrf(): string {
  return (
    document.cookie
      .split(";")
      .map((cookie) => cookie.trim())
      .find((cookie) => cookie.startsWith("__Host-trellis-portal-csrf="))
      ?.slice("__Host-trellis-portal-csrf=".length) ?? ""
  );
}

// "trellis.auth.v1:users.edit" → "users": capabilities are named area.action,
// so people choose by area. A capability group is its own row.
export function areaOf(capabilityId: string): string {
  const local = capabilityId.slice(capabilityId.indexOf(":") + 1);
  return local.split(".")[0] ?? local;
}

export function sentence(name: string): string {
  const words = name.replace(/([a-z0-9])([A-Z])/g, "$1 $2").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

export function toChoice(capability: Capability): Choice {
  return {
    id: capability.capabilityId,
    title: capability.title,
    description:
      capability.kind === "group"
        ? capability.grants || capability.description
        : capability.description,
    members: capability.members?.map((member) => member.title) ?? [],
    administrative: capability.administrative,
    required: capability.required,
    available: capability.available,
  };
}
