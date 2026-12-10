import type { Authority } from "../control-panel.ts";
import { traverseAll, type PageRequest } from "./paging.ts";

export const ADMIN_SCOPE_EXTENSION = "trellis.adminScope.v1";
export const TENANT_EXTENSION = "trellis.tenant.v1";

const MAX_U64 = 18446744073709551615n;

export const BYTE_QUOTA_UNITS = [
  { id: "B", label: "B", factor: 1n },
  { id: "KiB", label: "KiB", factor: 1024n },
  { id: "MiB", label: "MiB", factor: 1024n * 1024n },
  { id: "GiB", label: "GiB", factor: 1024n * 1024n * 1024n },
  { id: "TiB", label: "TiB", factor: 1024n * 1024n * 1024n * 1024n },
] as const;

export type ByteQuotaUnit = (typeof BYTE_QUOTA_UNITS)[number]["id"];

export type AdminScope = {
  system: boolean;
  tenants: Record<string, string[]>;
};

export type TenantSummary = {
  tenantId: string;
  title: string;
  state: string;
};

/** Parses the signed `trellis.tenant.v1` extension from session authority. */
export function parseSessionTenant(authority: Authority | null): string | null {
  const raw = authority?.extensions?.[TENANT_EXTENSION];
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    return trimmed || null;
  }
  if (raw && typeof raw === "object" && !Array.isArray(raw)) {
    const obj = raw as Record<string, unknown>;
    const value =
      typeof obj.tenantId === "string"
        ? obj.tenantId
        : typeof obj.tenant_id === "string"
          ? obj.tenant_id
          : undefined;
    const trimmed = value?.trim();
    return trimmed || null;
  }
  return null;
}

/**
 * Splits a byte-cap value into an exact integer and the largest binary unit
 * that divides it evenly, so editing never rounds away non-MiB caps.
 */
export function decomposeByteQuota(bytes?: bigint | number | string | null): {
  value: string;
  unit: ByteQuotaUnit;
} {
  if (bytes === undefined || bytes === null) {
    return { value: "", unit: "MiB" };
  }
  try {
    const raw = typeof bytes === "bigint" ? bytes : BigInt(bytes);
    if (raw <= 0n) return { value: "", unit: "MiB" };
    for (let i = BYTE_QUOTA_UNITS.length - 1; i >= 0; i -= 1) {
      const option = BYTE_QUOTA_UNITS[i]!;
      if (raw >= option.factor && raw % option.factor === 0n) {
        return { value: (raw / option.factor).toString(), unit: option.id };
      }
    }
    return { value: raw.toString(), unit: "B" };
  } catch {
    return { value: "", unit: "MiB" };
  }
}

/** Parses an exact optional byte-cap input into `uint64` bytes (or `undefined` when blank). */
export function parseByteQuota(
  raw: string | number | null | undefined,
  unit: ByteQuotaUnit,
  label: string,
): { ok: true; value: bigint | undefined } | { ok: false; error: string } {
  const trimmed = String(raw ?? "").trim();
  if (!trimmed) return { ok: true, value: undefined };
  if (!/^\d+$/.test(trimmed)) {
    return { ok: false, error: `${label} must be a positive whole number.` };
  }
  const amount = BigInt(trimmed);
  if (amount <= 0n) {
    return { ok: false, error: `${label} must be greater than zero.` };
  }
  const factor =
    BYTE_QUOTA_UNITS.find((option) => option.id === unit)?.factor ?? 1n;
  const total = amount * factor;
  if (total > MAX_U64) {
    return { ok: false, error: `${label} exceeds the maximum supported size.` };
  }
  return { ok: true, value: total };
}

/** Parses an exact optional positive integer quota (or `undefined` when blank). */
export function parseCountQuota(
  raw: string | number | null | undefined,
  label: string,
): { ok: true; value: bigint | undefined } | { ok: false; error: string } {
  const trimmed = String(raw ?? "").trim();
  if (!trimmed) return { ok: true, value: undefined };
  if (!/^\d+$/.test(trimmed)) {
    return { ok: false, error: `${label} must be a positive whole number.` };
  }
  const value = BigInt(trimmed);
  if (value <= 0n) {
    return { ok: false, error: `${label} must be greater than zero.` };
  }
  if (value > MAX_U64) {
    return {
      ok: false,
      error: `${label} exceeds the maximum supported value.`,
    };
  }
  return { ok: true, value };
}

/** Traverses all cursor pages of workspace tenants (excluding `system`). */
export async function loadAllTenants(
  loadPage: (page: PageRequest) => Promise<{
    items: readonly {
      tenantId: string;
      title?: string | null;
      state?: string | null;
    }[];
    page?: { nextCursor?: string };
  }>,
): Promise<{
  tenants: TenantSummary[];
  complete: boolean;
  error?: unknown;
}> {
  const traversed = await traverseAll(async (page) => {
    const response = await loadPage(page);
    return {
      items: response.items,
      cursor: response.page?.nextCursor,
    };
  });
  const tenants = traversed.items
    .filter((t) => t.tenantId !== "system")
    .map((t) => ({
      tenantId: t.tenantId,
      title: t.title || t.tenantId,
      state: t.state ?? "active",
    }));
  return {
    tenants,
    complete: traversed.complete,
    ...(traversed.error !== undefined ? { error: traversed.error } : {}),
  };
}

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
