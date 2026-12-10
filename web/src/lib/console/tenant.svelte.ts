import { createContext } from "svelte";
import type { Authority } from "../control-panel.ts";
import {
  setActiveConsoleTenant,
  type TrellisConsoleClient,
} from "../trellis-context.svelte.ts";
import {
  ADMIN_SCOPE_EXTENSION,
  isSystemOnlyRoute,
  loadAllTenants,
  parseAdminScope,
  parseSessionTenant,
  routeUsesTenantScope,
  SYSTEM_ONLY_ROUTE_PREFIXES,
  TENANT_EXTENSION,
  type AdminScope,
  type TenantSummary,
} from "./tenant.ts";

export {
  ADMIN_SCOPE_EXTENSION,
  isSystemOnlyRoute,
  parseAdminScope,
  parseSessionTenant,
  routeUsesTenantScope,
  SYSTEM_ONLY_ROUTE_PREFIXES,
  TENANT_EXTENSION,
  type AdminScope,
  type TenantSummary,
};

const TENANT_STORAGE_KEY = "trellis.console.tenant";

function readInitialTenant(): string {
  if (typeof window === "undefined") return "default";
  try {
    const fromUrl = new URL(window.location.href).searchParams
      .get("tenant")
      ?.trim();
    if (fromUrl && fromUrl !== "system") return fromUrl;
    const saved = window.localStorage.getItem(TENANT_STORAGE_KEY)?.trim();
    if (saved && saved !== "system") return saved;
  } catch {
    // Ignore storage/URL access errors in restricted environments.
  }
  return "default";
}

function persistTenant(tenantId: string): void {
  if (typeof window === "undefined") return;
  try {
    if (tenantId === "default") {
      window.localStorage.removeItem(TENANT_STORAGE_KEY);
    } else {
      window.localStorage.setItem(TENANT_STORAGE_KEY, tenantId);
    }
    const url = new URL(window.location.href);
    if (tenantId === "default") {
      url.searchParams.delete("tenant");
    } else {
      url.searchParams.set("tenant", tenantId);
    }
    window.history.replaceState(window.history.state, "", url);
  } catch {
    // Ignore storage/history errors in restricted environments.
  }
}

export class TenantController {
  #activeTenantId = $state<string>(readInitialTenant());
  #tenants = $state.raw<TenantSummary[]>([
    { tenantId: "default", title: "Default", state: "active" },
  ]);
  #scope = $state.raw<AdminScope | null>(null);
  #loaded = $state(false);
  #incomplete = $state(false);

  constructor() {
    setActiveConsoleTenant(this.#activeTenantId);
  }

  get activeTenantId(): string {
    return this.#activeTenantId;
  }

  get scope(): AdminScope | null {
    return this.#scope;
  }

  /** System admins (or legacy sessions without `trellis.adminScope.v1`) see all workspaces. */
  get isSystemAdmin(): boolean {
    return this.#scope === null ? true : this.#scope.system;
  }

  get administeredTenantIds(): string[] {
    if (!this.#scope) return [];
    return Object.keys(this.#scope.tenants);
  }

  get availableTenants(): TenantSummary[] {
    const workspaceOnly = this.#tenants.filter(
      (t) => t.tenantId !== "system" && t.state !== "disabled",
    );
    if (this.isSystemAdmin) {
      return workspaceOnly.length > 0
        ? workspaceOnly
        : [{ tenantId: "default", title: "Default", state: "active" }];
    }
    const allowed = new Set(this.administeredTenantIds);
    const filtered = workspaceOnly.filter((t) => allowed.has(t.tenantId));
    if (filtered.length > 0) return filtered;
    return this.administeredTenantIds.map((tenantId) => ({
      tenantId,
      title: tenantId === "default" ? "Default" : tenantId,
      state: "active",
    }));
  }

  get activeTenant(): TenantSummary {
    return (
      this.availableTenants.find(
        (t) => t.tenantId === this.#activeTenantId,
      ) ?? {
        tenantId: this.#activeTenantId,
        title:
          this.#activeTenantId === "default" ? "Default" : this.#activeTenantId,
        state: "active",
      }
    );
  }

  syncAuthority(authority: Authority | null): void {
    const parsed = parseAdminScope(authority);
    this.#scope = parsed;
    const sessionTenant = parseSessionTenant(authority);
    if (parsed && !parsed.system) {
      const allowed = Object.keys(parsed.tenants);
      if (allowed.length > 0 && !allowed.includes(this.#activeTenantId)) {
        this.selectTenant(
          sessionTenant && allowed.includes(sessionTenant)
            ? sessionTenant
            : allowed[0]!,
        );
      }
    } else if (!parsed && sessionTenant && sessionTenant !== "system") {
      this.#activeTenantId = sessionTenant;
      setActiveConsoleTenant(sessionTenant);
    }
  }

  selectTenant(tenantId: string): void {
    const cleaned = tenantId.trim() || "default";
    if (cleaned === "system") return;
    if (!this.isSystemAdmin && this.administeredTenantIds.length > 0) {
      if (!this.administeredTenantIds.includes(cleaned)) return;
    }
    this.#activeTenantId = cleaned;
    setActiveConsoleTenant(cleaned);
    persistTenant(cleaned);
  }

  async refresh(trellis: TrellisConsoleClient): Promise<void> {
    const result = await loadAllTenants((page) =>
      trellis.tenantsList({ page }).orThrow(),
    );
    if (result.tenants.length > 0) {
      this.#tenants = result.tenants;
    }
    this.#incomplete = !result.complete && result.tenants.length > 0;
    this.#loaded = true;
  }

  get loaded(): boolean {
    return this.#loaded;
  }

  get incomplete(): boolean {
    return this.#incomplete;
  }
}

const [getTenantControllerContext, setTenantControllerContext] =
  createContext<TenantController>();

export function provideTenantController(
  controller: TenantController,
): TenantController {
  return setTenantControllerContext(controller);
}

export function getTenantController(): TenantController {
  return getTenantControllerContext();
}
