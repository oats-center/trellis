import type { Authority } from "../control-panel.ts";

export const ADMIN_SCOPE_EXTENSION = "trellis.adminScope.v1";

export type AdminScope = {
  system: boolean;
  tenants: Record<string, string[]>;
};

export type TenantSummary = {
  tenantId: string;
  title: string;
  state: string;
};

/** Parses the signed `trellis.adminScope.v1` extension from session authority. */
export function parseAdminScope(
  authority: Authority | null,
): AdminScope | null {
  const raw = authority?.extensions?.[ADMIN_SCOPE_EXTENSION];
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  const system = obj.system === true;
  const tenants: Record<string, string[]> = {};
  if (
    obj.tenants &&
    typeof obj.tenants === "object" &&
    !Array.isArray(obj.tenants)
  ) {
    for (const [tid, caps] of Object.entries(
      obj.tenants as Record<string, unknown>,
    )) {
      if (Array.isArray(caps)) {
        tenants[tid] = caps.filter((c): c is string => typeof c === "string");
      }
    }
  }
  return { system, tenants };
}

/** Routes that are strictly installation-wide and hidden from Workspace Admins. */
export const SYSTEM_ONLY_ROUTE_PREFIXES = [
  "/admin/tenants",
  "/admin/sign-in",
  "/admin/services/registries",
  "/admin/sessions",
] as const;

export function isSystemOnlyRoute(href: string): boolean {
  return SYSTEM_ONLY_ROUTE_PREFIXES.some(
    (prefix) => href === prefix || href.startsWith(`${prefix}/`),
  );
}

/** Whether a Console route should re-mount cleanly when the active tenant changes. */
export function routeUsesTenantScope(pathname: string): boolean {
  const normalized = pathname.startsWith("/console")
    ? pathname.slice("/console".length) || "/"
    : pathname;
  if (
    normalized === "/profile" ||
    normalized.startsWith("/profile/") ||
    normalized === "/admin/tenants" ||
    normalized.startsWith("/admin/tenants/") ||
    normalized === "/admin/sign-in" ||
    normalized.startsWith("/admin/sign-in/") ||
    normalized === "/admin/services/registries" ||
    normalized.startsWith("/admin/services/registries/")
  ) {
    return false;
  }
  return normalized.startsWith("/admin");
}
