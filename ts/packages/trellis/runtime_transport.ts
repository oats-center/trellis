import { wsconnect } from "@nats-io/nats-core";
import type { Authenticator, NatsConnection } from "@nats-io/nats-core";

type RuntimeTransportEndpoints = {
  natsServers: string[];
};

type RuntimeTransports = {
  native?: RuntimeTransportEndpoints;
  websocket?: RuntimeTransportEndpoints;
};

export const DEFAULT_RUNTIME_MAX_RECONNECT_ATTEMPTS = -1;
/**
 * A generation-managed connection never reconnects in place: the attachment is
 * immutable for its generation, so any loss closes it and the manager opens a
 * replacement generation with its own admission. In-place reconnection would
 * let a socket silently outlive the authorization context it was admitted with.
 */
export const GENERATION_MAX_RECONNECT_ATTEMPTS = 0;
export const DEFAULT_SERVICE_RUNTIME_WAIT_ON_FIRST_CONNECT = true;

export type RuntimeTransportConnectOptions = {
  servers: string | string[];
  token?: string;
  authenticator?: Authenticator | Authenticator[];
  inboxPrefix?: string;
  maxReconnectAttempts?: number;
  waitOnFirstConnect?: boolean;
} & Record<string, unknown>;

export type RuntimeTransport = {
  connect(options: RuntimeTransportConnectOptions): Promise<NatsConnection>;
};

type NativeGlobalThis = typeof globalThis & {
  document?: unknown;
  window?: unknown;
};

export function selectRuntimeTransportServers(
  transports: RuntimeTransports,
): string[] {
  if (isBrowserRuntime()) {
    if (transports.websocket?.natsServers?.length) {
      return transports.websocket.natsServers;
    }
    if (transports.native?.natsServers?.length) {
      return transports.native.natsServers;
    }
  } else {
    if (transports.native?.natsServers?.length) {
      return transports.native.natsServers;
    }
    if (transports.websocket?.natsServers?.length) {
      return transports.websocket.natsServers;
    }
  }

  throw new Error("No supported NATS transport endpoints available");
}

function isBrowserRuntime(): boolean {
  const browserGlobal = globalThis as NativeGlobalThis;
  return (
    typeof browserGlobal.window !== "undefined" &&
    typeof browserGlobal.document !== "undefined"
  );
}

function usesWebSocketTransport(servers: string | string[]): boolean {
  const values = Array.isArray(servers) ? servers : [servers];
  return values.some(
    (server) => server.startsWith("ws://") || server.startsWith("wss://"),
  );
}

/** Dynamic import that keeps Node-only transport modules out of browser bundles. */
function runtimeImport<TModule>(specifier: string): Promise<TModule> {
  return import(specifier) as Promise<TModule>;
}

/** Loads WebSocket transport in browsers and native Node transport in Node. */
export async function loadDefaultRuntimeTransport(): Promise<RuntimeTransport> {
  if (isBrowserRuntime()) {
    return {
      connect: wsconnect,
    };
  }

  return {
    connect: async (options) => {
      // The issuer accepted for these servers' installation, and only it.
      const certModuleUrl = new URL(
        import.meta.url.endsWith(".ts")
          ? "./native/certificate_acceptance.ts"
          : "./native/certificate_acceptance.js",
        import.meta.url,
      ).href;
      const { acceptedIssuersFor, installationWebSocket } =
        await runtimeImport<
          typeof import("./native/certificate_acceptance.ts")
        >(certModuleUrl);
      if (usesWebSocketTransport(options.servers)) {
        return await wsconnect({
          ...options,
          wsFactory: async (url: string) => ({
            socket: installationWebSocket(url),
            encrypted: url.startsWith("wss://"),
          }),
        });
      }
      const { connect } = await runtimeImport<
        typeof import("@nats-io/transport-node")
      >(["@nats-io", "transport-node"].join("/"));
      const servers = Array.isArray(options.servers)
        ? options.servers
        : [options.servers];
      // Plain `nats://` stays plaintext: a development installation serves
      // native NATS that way on loopback.
      const ca = servers.some((server) => server?.startsWith("tls://"))
        ? acceptedIssuersFor(servers)
        : undefined;
      return await connect(
        ca ? { ...options, tls: { ca: ca.join("\n") } } : options,
      );
    },
  };
}
