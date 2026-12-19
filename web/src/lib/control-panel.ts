import { apis } from "./trellis-apis.ts";

import type { OwnAuthoritySnapshot } from "@oatscenter/trellis";

/** Advisory capabilities and actions from the verified promoted installation. */
export type Authority = Pick<
  OwnAuthoritySnapshot,
  "authorityDigest" | "capabilities" | "actions" | "extensions"
>;

const HEALTH_API = apis.health.API.identity;
const EVENTS_API = apis.events.API.identity;
const JOBS_API = apis.jobs.API.identity;

/** One exact API-surface permission atom required by a route or action. */
export type ExactPermission = {
  api: string;
  surface: OwnAuthoritySnapshot["actions"][number]["action"]["kind"] | "feed";
  name: string;
  action: OwnAuthoritySnapshot["actions"][number]["action"]["direction"];
};

type Requirement = {
  administrative?: boolean;
  permission?: ExactPermission;
  /** Met by holding at least one of these, for pages with independent parts. */
  anyPermission?: readonly ExactPermission[];
};

type DisplayProfile = {
  displayName?: string | null;
};

export const routeTitles = {
  "/profile": "Account",
  "/profile/apps": "Your Apps",
  "/admin": "Overview",
  "/admin/users": "Users",
  "/admin/users/edit": "Edit User",
  "/admin/users/new": "Create User",
  "/admin/sessions": "Sessions",
  "/admin/services": "Services",
  "/admin/tenants": "Tenants",
  "/admin/devices": "Devices",
  "/admin/resources": "Resources",
  "/admin/diagnostics": "Diagnostics",
  "/admin/sessions/revoke": "Revoke Session",
  "/admin/sessions/kick": "Kick Connection",
  "/admin/services/new": "New Service",
  "/admin/services/registries": "Package Registries",
  "/admin/devices/profiles/new": "New Device Type",
  "/admin/devices/profiles/disable": "Disable Device Type",
  "/admin/devices/instances/provision": "Add Device",
  "/admin/devices/instances/disable": "Disable Device",
  "/admin/health-events": "Health",
  "/admin/events": "Events",
  "/admin/jobs": "Jobs",
  "/admin/apps": "Connected Apps",
  "/admin/apps/revoke": "Disconnect App",
  "/admin/roles": "Roles",
  "/admin/roles/edit": "Edit Role",
  "/admin/roles/new": "New Role",
  "/admin/clients": "Apps",
  "/admin/apis": "APIs",
  "/admin/http": "HTTP APIs",
  "/admin/service-accounts": "Service accounts",
  "/profile/keys": "Personal API keys",
  "/admin/sign-in": "Sign-in",
  "/admin/sign-in/appearance": "Sign-in",
  "/admin/audit": "Audit",
} as const;

/**
 * Titles for routes whose last path segment is an opaque target ID. The title
 * depends only on the current path, so a target change replaces it immediately
 * and no previous target's name can linger.
 */
const detailRouteTitles: ReadonlyArray<
  readonly [prefix: string, title: string]
> = [
  ["/admin/services/", "Service"],
  ["/admin/jobs/", "Job"],
];

type AppPathname = keyof typeof routeTitles;

export type NavItem = {
  href: AppPathname;
  label: string;
  icon: string;
  /** Extra words the command palette matches this page by. */
  keywords?: string;
  requires?: readonly Requirement[];
};

export type NavSection = {
  title: string;
  items: NavItem[];
};

const ADMIN_ONLY: readonly Requirement[] = [{ administrative: true }];

const navSections: NavSection[] = [
  {
    title: "",
    items: [
      {
        href: "/admin",
        label: "Overview",
        icon: "home",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/health-events",
        label: "Health",
        icon: "activity",
        requires: [
          {
            permission: {
              api: HEALTH_API,
              surface: "rpc",
              name: "Query",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/events",
        label: "Events",
        icon: "fileText",
        requires: [
          {
            permission: {
              api: EVENTS_API,
              surface: "rpc",
              name: "Query",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/jobs",
        label: "Jobs",
        icon: "cog",
        requires: [
          {
            permission: {
              api: JOBS_API,
              surface: "rpc",
              name: "Query",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/sessions",
        label: "Sessions",
        icon: "monitor",
        requires: ADMIN_ONLY,
      },
    ],
  },
  {
    title: "Access",
    items: [
      {
        href: "/admin/users",
        label: "Users",
        icon: "user",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/roles",
        label: "Roles",
        icon: "shield",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/clients",
        label: "Apps",
        icon: "appWindow",
        keywords: "apps oauth clients connected grants",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "OAuthClients.List",
              action: "call",
            },
          },
        ],
      },
    ],
  },
  {
    title: "Platform",
    items: [
      {
        href: "/admin/tenants",
        label: "Tenants",
        icon: "layers",
        keywords: "tenants workspaces scopes system",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/services",
        label: "Services",
        icon: "box",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/service-accounts",
        label: "Service accounts",
        icon: "key",
        keywords: "machine automation API keys grants integrations",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "ServiceAccounts.List",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/devices",
        label: "Devices",
        icon: "laptop",
        requires: ADMIN_ONLY,
      },
      {
        href: "/admin/apis",
        label: "APIs",
        icon: "braces",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "Apis.List",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/http",
        label: "HTTP APIs",
        icon: "globe",
        keywords: "webhooks subscriptions routes paths publish endpoints IDL",
        requires: [
          {
            anyPermission: ["HttpApis.List", "HttpHooks.List"].map((name) => ({
              api: apis.auth.API.identity,
              surface: "rpc" as const,
              name,
              action: "call" as const,
            })),
          },
        ],
      },
      {
        href: "/admin/sign-in",
        label: "Sign-in",
        icon: "key",
        keywords: "methods password oidc providers appearance branding theme",
        // Methods need "Manage this Trellis" or "Manage users"; appearance
        // needs the Portal themes. The page shows the tabs each allows.
        requires: [
          {
            anyPermission: [
              {
                api: apis.auth.API.identity,
                surface: "rpc",
                name: "SignInSettings.Get",
                action: "call",
              },
              {
                api: apis.auth.API.identity,
                surface: "rpc",
                name: "OIDCProviders.List",
                action: "call",
              },
              {
                api: apis.auth.API.identity,
                surface: "rpc",
                name: "PortalThemes.Get",
                action: "call",
              },
            ],
          },
        ],
      },
      {
        href: "/admin/resources",
        label: "Resources",
        icon: "database",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "Resources.List",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/diagnostics",
        label: "Diagnostics",
        icon: "server",
        keywords: "doctor problems certificates disk storage failures",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "Runtime.Diagnostics",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/admin/audit",
        label: "Audit",
        icon: "shield",
        keywords: "security audit log events history compliance",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "Audit.Query",
              action: "call",
            },
          },
        ],
      },
    ],
  },
  {
    title: "Account",
    items: [
      { href: "/profile", label: "Account", icon: "settings" },
      {
        href: "/profile/keys",
        label: "Personal API keys",
        icon: "key",
        keywords: "HTTP credentials tokens",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "HttpKeys.List",
              action: "call",
            },
          },
        ],
      },
      {
        href: "/profile/apps",
        label: "Your apps",
        icon: "plug",
        requires: [
          {
            permission: {
              api: apis.auth.API.identity,
              surface: "rpc",
              name: "Delegations.List",
              action: "call",
            },
          },
        ],
      },
    ],
  },
];

/** True when the owner authorized the exact action through its verified accepted catalog. */
export function hasExactPermission(
  authority: Authority,
  required: ExactPermission,
): boolean {
  return authority.actions.some(
    ({ apiId, action }) =>
      apiId === required.api &&
      action.kind ===
        (required.surface === "feed" ? "live" : required.surface) &&
      action.name === required.name &&
      action.direction === required.action,
  );
}

const ADMINISTRATIVE_CAPABILITIES: ReadonlySet<string> = new Set([
  "trellis.auth.v1:accounts.manage",
  "trellis.auth.v1:users.manage",
  "trellis.auth.v1:roles.manage",
  "trellis.auth.v1:apis.accept",
  "trellis.auth.v1:apis.forceReplace",
  "trellis.auth.v1:clients.manage",
  "trellis.auth.v1:platform.manage",
  "trellis.auth.v1:config.read",
  "trellis.auth.v1:config.manage",
  "trellis.auth.v1:config.manageSecrets",
  "trellis.auth.v1:resources.inspectData",
]);

/** Whether a capability is an administrative action. */
export function isAdministrativeCapability(capabilityId: string): boolean {
  return ADMINISTRATIVE_CAPABILITIES.has(capabilityId);
}

/** Human-facing operator classification: holds any administrative capability. */
export function hasPlatformAdmin(
  authority: Pick<Authority, "capabilities"> | null,
): boolean {
  return (
    authority?.capabilities.some(({ capabilityId }) =>
      isAdministrativeCapability(capabilityId),
    ) ?? false
  );
}

function meetsRequirements(
  authority: Authority | null,
  requirements: readonly Requirement[],
): boolean {
  return requirements.every(
    (requirement) =>
      (!requirement.administrative || hasPlatformAdmin(authority)) &&
      (requirement.permission === undefined ||
        (authority !== null &&
          hasExactPermission(authority, requirement.permission))) &&
      (requirement.anyPermission === undefined ||
        (authority !== null &&
          requirement.anyPermission.some((permission) =>
            hasExactPermission(authority, permission),
          ))),
  );
}

export function canAccessRoute(
  pathname: string,
  authority: Authority | null,
): boolean {
  if (!pathname.startsWith("/admin")) return true;
  const item = navSections
    .flatMap((section) => section.items)
    .filter(
      (candidate) =>
        pathname === candidate.href ||
        pathname.startsWith(`${candidate.href}/`),
    )
    .sort((left, right) => right.href.length - left.href.length)[0];
  return (
    item !== undefined && meetsRequirements(authority, item.requires ?? [])
  );
}

export function requiresAdministrativeRoute(pathname: string): boolean {
  return pathname === "/admin" || pathname.startsWith("/admin/");
}

export function getVisibleNavSections(
  authority: Authority | null,
): NavSection[] {
  return navSections
    .map((section) => ({
      ...section,
      items: section.items.filter((item) =>
        meetsRequirements(authority, item.requires ?? []),
      ),
    }))
    .filter((section) => section.items.length > 0);
}

function hasRouteTitle(pathname: string): pathname is keyof typeof routeTitles {
  return Object.hasOwn(routeTitles, pathname);
}

export function getPageTitle(pathname: string): string {
  if (hasRouteTitle(pathname)) return routeTitles[pathname];
  const detail = detailRouteTitles.find(
    ([prefix]) =>
      pathname.startsWith(prefix) && pathname.length > prefix.length,
  );
  return detail?.[1] ?? "Trellis";
}

export function getRoleLabel(
  authority: Pick<Authority, "capabilities"> | null,
): string {
  return hasPlatformAdmin(authority) ? "Operator" : "Member";
}

export function getInitials(
  profile: DisplayProfile | null | undefined,
): string {
  const name = profile?.displayName?.trim();
  if (!name) return "TR";

  const parts = name.split(/\s+/).filter(Boolean);
  const initials = parts
    .slice(0, 2)
    .map((part) => part[0]?.toUpperCase() ?? "")
    .join("");
  return initials || name.slice(0, 2).toUpperCase();
}
