import {
  createTrellisApp,
  type TrellisClientFor,
} from "@oatscenter/trellis-svelte";
import { request as consoleRequest } from "../../../ts/packages/trellis/internal_sdk/generated/apps/console/mod.js";
import { APP_CONFIG } from "./config.ts";

export type TrellisConsoleClient = TrellisClientFor<typeof consoleRequest>;

let selectedTrellisUrl: string | undefined = APP_CONFIG.authUrl;
let activeConsoleTenantId = "default";

/** Sets the active workspace tenant injected into tenant-scoped Console calls. */
export function setActiveConsoleTenant(tenantId: string): void {
  activeConsoleTenantId = tenantId.trim() || "default";
}

/** Returns the active workspace tenant ID (`"default"` for the root workspace). */
export function getActiveConsoleTenant(): string {
  return activeConsoleTenantId;
}

/** Installation-wide methods that must never receive an implicit `tenantId`. */
const GLOBAL_CLIENT_METHODS = new Set([
  "tenantsList",
  "tenantsGet",
  "tenantsCreate",
  "tenantsUpdate",
  "tenantsEnable",
  "tenantsDisable",
  "tenantsDelete",
  "usersResolve",
  "usersList",
  "usersGet",
  "usersUpdate",
  "usersDisable",
  "usersEnable",
  "usersDelete",
  "sessionsMe",
  "sessionsList",
  "sessionsRevoke",
  "connectionsKick",
  "issuersList",
  "issuersRotate",
  "registriesList",
  "registriesPut",
  "registriesDelete",
  "signInGet",
  "signInUpdate",
  "oidcProvidersList",
  "oidcProvidersPut",
  "oidcProvidersDelete",
  "oidcRoleMappingsList",
  "oidcRoleMappingsPut",
  "oidcRoleMappingsDelete",
  "portalThemesGet",
  "portalThemesPut",
  "portalThemesDelete",
  "runtimeVersion",
  "logout",
]);

function withActiveTenant(client: TrellisConsoleClient): TrellisConsoleClient {
  return new Proxy(client, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (
        typeof prop !== "string" ||
        typeof value !== "function" ||
        GLOBAL_CLIENT_METHODS.has(prop)
      ) {
        return value;
      }
      return (...args: unknown[]) => {
        const tid = activeConsoleTenantId;
        if (
          tid &&
          tid !== "default" &&
          args.length > 0 &&
          args[0] &&
          typeof args[0] === "object" &&
          !Array.isArray(args[0]) &&
          (args[0] as Record<string, unknown>).tenantId === undefined
        ) {
          const nextArgs = [
            { ...(args[0] as Record<string, unknown>), tenantId: tid },
            ...args.slice(1),
          ];
          return (value as (...a: unknown[]) => unknown).apply(
            target,
            nextArgs,
          );
        }
        return (value as (...a: unknown[]) => unknown).apply(target, args);
      };
    },
  });
}

/** Sets the Trellis URL selected for the console's provider connection. */
export function setSelectedTrellisUrl(trellisUrl: string | undefined): void {
  selectedTrellisUrl = trellisUrl;
}

export const trellisApp = createTrellisApp({
  request: consoleRequest,
  trellisUrl: () => selectedTrellisUrl,
});

/**
 * The client the sign-in callback page connected, held for the Console shell
 * it navigates to, so the destination neither reloads nor connects again. The
 * shell takes it once; a shell mounted later connects for itself.
 */
export const signInHandoff: { client?: TrellisConsoleClient } = {};

export function getTrellis(): TrellisConsoleClient {
  return withActiveTenant(trellisApp.getTrellis());
}

export function getAuthenticatedUser(trellis: TrellisConsoleClient) {
  return trellis.usersResolve({}).orThrow();
}

export function getConnection() {
  return trellisApp.getConnection();
}
