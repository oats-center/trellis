import type { Context, Span } from "@opentelemetry/api";
import { SpanKind } from "@opentelemetry/api";
import type { PermissionAtom } from "../participant_runtime/api.ts";
import { getTracer } from "./core.ts";
import { routeToken, type TrellisRouteFamily } from "./metrics.ts";

const TRELLIS_INSTRUMENTATION_SCOPE = "@oatscenter/trellis";

/** Returns the shared Trellis tracer. */
export function getTrellisTracer() {
  return getTracer(TRELLIS_INSTRUMENTATION_SCOPE);
}

/** Resolves one bounded registered route token for span and metric labels. */
export function trellisRoute(
  family: TrellisRouteFamily,
  descriptor: string,
): string {
  return routeToken(family, descriptor);
}

// The permission comes from a descriptor, never a resolved NATS subject.
// A metric token can overflow even for a known, registered method.
function rpcSpan(
  side: "client" | "server",
  route: string,
  permission?: PermissionAtom,
  parent?: Context,
): Span {
  const api = permission && `${permission.apiId}@${permission.apiVersion}`;
  const method = permission?.surfaceName ?? route;
  const destination = api ? `${api}:${method}` : route;
  return getTrellisTracer().startSpan(
    `trellis.rpc.${side} ${destination}`,
    {
      kind: side === "client" ? SpanKind.CLIENT : SpanKind.SERVER,
      attributes: {
        "rpc.system": "trellis",
        "rpc.service": api,
        "rpc.method": method,
        "messaging.system": "nats",
        "messaging.destination": destination,
        "trellis.route": destination,
      },
    },
    parent,
  );
}

/** Starts a logical client span, using the declared RPC identity when available. */
export function startClientSpan(
  route: string,
  permission?: PermissionAtom,
): Span {
  return rpcSpan("client", route, permission);
}

/** Starts a handler span under the context extracted from the request. */
export function startServerSpan(
  route: string,
  parentContext?: Context,
  permission?: PermissionAtom,
): Span {
  return rpcSpan("server", route, permission, parentContext);
}
