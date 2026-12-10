export interface Capability {
  capabilityId: string;
  apiId: string;
  /** The title of the API the capability belongs to. */
  apiTitle: string | null;
  title: string;
  description: string;
  grants: string;
  /** A group stands for the capabilities it lists. */
  kind: "capability" | "group";
  members: { capabilityId: string; title: string }[] | null;
  /** Manages this Trellis installation. */
  administrative: boolean;
  required: boolean;
  available: boolean;
  selected: boolean;
}

export interface Consent {
  transaction: string;
  presentationId: string;
  /** The person's display name, when it is more than their username. */
  name: string | null;
  username: string | null;
  email: string | null;
  clientId: string;
  clientName: string | null;
  registered: boolean;
  redirectUri: string | null;
  capabilities: Capability[];
  /** Administration needs a separate confirmation step. */
  confirmAdministration: boolean;
  /** Workspace tenant title when signing into a non-default tenant. */
  tenantTitle?: string | null;
}

export interface SignedInAs {
  name: string | null;
  username: string | null;
  email: string | null;
}

/** A workspace tenant the signed-in user can choose during sign-in. */
export interface WorkspaceChoice {
  tenantId: string;
  title: string;
  description?: string | null;
}

/**
 * Workspace selection step shown when a signed-in user belongs to more
 * than one workspace tenant or when `prompt=select_account` is requested.
 */
export interface WorkspaceSelection {
  transaction: string;
  clientId: string;
  clientName: string | null;
  name: string | null;
  username: string | null;
  email: string | null;
  workspaces: WorkspaceChoice[];
  /** Currently selected or previously active workspace ID, if any. */
  selectedTenantId?: string | null;
}

/**
 * One step of a Device Code sign-in: continuing as the signed-in account,
 * typing the device's code, then confirming the device's details.
 */
export interface DeviceStep {
  step: "account" | "code" | "confirm";
  transaction: string;
  signedInAs: SignedInAs & { avatar: string | null };
  /** What the device's request carries, once its code was entered. */
  request?: {
    clientId: string;
    clientName: string | null;
    registered: boolean;
    userCode: string;
    /** When the device asked, in epoch milliseconds. */
    requestedAt: number;
    /** The network address the device asked from. */
    requestedFrom: string | null;
    /** The name the device reported for itself; nothing vouches for it. */
    deviceName: string | null;
  };
}

export interface Provider {
  providerId: string;
  displayName: string;
}

/** Installation or client branding; consent itself is never themed. */
export interface Theme {
  name: string | null;
  logo: string | null;
  colors: Record<string, string>;
  darkColors: Record<string, string>;
  copy: Record<string, string>;
}

/** The sign-in methods the server accepts. */
export interface SignIn {
  localIdentity: boolean;
  providers: Provider[];
  /** Whether this sign-in's app lets people create their own account. */
  signUp: { password: boolean; providers: boolean };
  /** Shortest password a new account may have. */
  passwordMinLength: number;
  /** What an OIDC provider reported when it last refused this sign-in. */
  refusal?: Refusal;
}

/** An OIDC provider's own reason for refusing a sign-in. */
export interface Refusal {
  provider: string | null;
  error: string;
  description: string;
  /** The provider's own words, rather than Trellis's account of a failed step. */
  fromProvider: boolean;
  /** When Trellis itself failed the sign-in: the reference its log line has. */
  reference?: string | null;
}

/** One consent row. */
export interface Choice {
  id: string;
  title: string;
  description: string;
  members: string[];
  administrative: boolean;
  required: boolean;
  available: boolean;
}

export interface Group {
  key: string;
  /** The API's ID, or `null` for administration. */
  apiId: string | null;
  /** The API's title, or its ID when it has none. */
  api: string | null;
  label: string;
  description: string;
  admin: boolean;
  choices: Choice[];
}

/**
 * `value` when it is an error reference, `ER` and a ULID, which finds the
 * failure's line in the Trellis log; otherwise null, so nothing else is
 * shown as one.
 */
export function errorReference(
  value: string | null | undefined,
): string | null {
  return value && /^ER[0-7][0-9A-HJKMNP-TV-Z]{25}$/.test(value) ? value : null;
}
