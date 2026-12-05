/**
 * Classifies Trellis platform/system entities vs. domain workspace entities.
 *
 * Until first-class Trellis Tenants land, the console presents a two-scope lens:
 * - `"system"` — built-in Trellis control-plane runtimes, APIs, resources, and
 *   capabilities (`trellis.*`, `platform`, `jobsRuntime`, `eventsRuntime`,
 *   `healthRuntime`, `system`).
 * - `"domain"` — everything belonging to the operator's application workspace
 *   (e.g. `krishi.*`).
 */

export type ConsoleScope = "domain" | "system";
export type ScopeFilter = "all" | ConsoleScope;

const SYSTEM_SERVICE_KEYS = new Set([
  "platform",
  "jobsruntime",
  "jobs-runtime",
  "jobs_runtime",
  "eventsruntime",
  "events-runtime",
  "events_runtime",
  "healthruntime",
  "health-runtime",
  "health_runtime",
  "system",
  "trellis",
]);

/**
 * Returns true when an identifier (API id, capability id, service name,
 * deployment slug, event subject, job subject, or resource owner) belongs to
 * the Trellis system scope rather than a domain workspace.
 */
export function isSystemIdentifier(value: string | null | undefined): boolean {
  const raw = value?.trim().toLowerCase();
  if (!raw) return false;
  if (SYSTEM_SERVICE_KEYS.has(raw)) return true;
  if (
    raw.startsWith("trellis.") ||
    raw.startsWith("trellis:") ||
    raw.startsWith("trellis/") ||
    raw.startsWith("trellis-") ||
    raw.startsWith("trellis_")
  ) {
    return true;
  }
  if (
    raw.includes("trellis.platform") ||
    raw.includes("trellis.auth") ||
    raw.includes("trellis.jobs") ||
    raw.includes("trellis.events") ||
    raw.includes("trellis.health") ||
    raw.includes("trellis.state") ||
    raw.includes("trellis.files")
  ) {
    return true;
  }
  // Built-in deployment labels like "Jobs runtime", "Events runtime", "Health runtime", "Platform".
  const compact = raw.replace(/[\s_-]+/g, "");
  return SYSTEM_SERVICE_KEYS.has(compact);
}

/** Classifies an entity into `"system"` or `"domain"` from any non-empty identifiers. */
export function classifyScope(
  ...identifiers: (string | null | undefined)[]
): ConsoleScope {
  for (const id of identifiers) {
    if (isSystemIdentifier(id)) return "system";
  }
  return "domain";
}

/**
 * Checks whether an entity with the given scope matches an active scope filter.
 */
export function matchesScopeFilter(
  scope: ConsoleScope,
  filter: ScopeFilter,
): boolean {
  return filter === "all" || scope === filter;
}

/**
 * Infers a human-readable workspace label from domain identifiers when possible
 * (for example `krishi.sherpa@v1` -> `"Krishi"`), falling back to `"Workspace"`.
 */
export function inferWorkspaceLabel(
  identifiers: readonly (string | null | undefined)[],
  fallback = "Workspace",
): string {
  const counts = new Map<string, number>();
  for (const value of identifiers) {
    const raw = value?.trim();
    if (!raw || isSystemIdentifier(raw)) continue;
    const head = raw.split(/[.@:/\s-]+/)[0]?.trim();
    if (!head || head.length < 2 || /^\d+$/.test(head)) continue;
    const lower = head.toLowerCase();
    if (
      lower === "ghcr" ||
      lower === "docker" ||
      lower === "svc" ||
      lower === "app" ||
      lower === "service" ||
      lower === "api" ||
      lower === "v1"
    ) {
      continue;
    }
    counts.set(lower, (counts.get(lower) ?? 0) + 1);
  }
  let best: string | null = null;
  let bestCount = 0;
  for (const [token, count] of counts) {
    if (count > bestCount) {
      best = token;
      bestCount = count;
    }
  }
  if (!best) return fallback;
  return best.charAt(0).toUpperCase() + best.slice(1);
}
