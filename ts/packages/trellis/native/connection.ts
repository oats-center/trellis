import {
  AsyncResult,
  Result,
  UnexpectedError,
  isErr,
} from "@oatscenter/result";
import {
  type AppConfigOf,
  connectAppConfig,
  type ParticipantConfig,
} from "../service/config.ts";
import { logger as noopLogger } from "../globals.ts";
import { connectAdmitted } from "../auth/connection.ts";
import {
  nkeyTransportPublicKey,
  verifyOAuthAdmissionWasm,
} from "../auth/protocol_wasm.ts";
import { utf8 } from "../auth/utils.ts";
import { loadDefaultRuntimeTransport } from "../runtime_transport.ts";
import type { AppRequestDescriptor } from "../generated_support.ts";
import type { ClientOpts } from "../client.ts";
import type { ClientResourceMigrations } from "../client_connect.ts";
import { createCallerRuntime, type CallerRuntime } from "../caller.ts";
import { getCallerRuntime } from "../participant_runtime/participant.ts";
import type { RuntimeApi } from "../participant_runtime/api.ts";
import {
  Trellis,
  type RuntimeStateStores,
  type TrellisOpts,
} from "../session.ts";
import {
  observeTrellisConnection,
  transitionConnectionAvailability,
} from "../connection.ts";
import type { OwnAuthorityView } from "../own_authority.ts";
import { AuthError } from "../errors/AuthError.ts";
import { TransportError } from "../errors/TransportError.ts";
import type { NativeOAuthSession } from "./oauth.ts";
import { discoverNativeOAuth } from "./discovery.ts";

/** The shared admitted connection: one authority owner and ordinary generation manager. */
export type NativeSessionConnection = Awaited<
  ReturnType<typeof connectAdmitted>
> & {
  /** Stop transport work and join exclusive credential-custody release. */
  close(): Promise<void>;
  /** Observe terminal transport completion after credential custody is released. */
  closed(): Promise<void | Error>;
};

/** Connect a verified native OAuth session through the unchanged admission/authority/transport pipeline. Consumes session connection ownership. */
export function connectNativeSession(
  options: ClientOpts & {
    session: NativeOAuthSession;
    servers: readonly string[];
    /** Sentinel user JWT from discovery; read from the session's issuer when omitted. */
    natsSentinel?: string;
  },
): AsyncResult<
  NativeSessionConnection,
  AuthError | TransportError | UnexpectedError
> {
  return AsyncResult.from(
    (async () => {
      const session = options.session;
      let custody:
        ReturnType<NativeOAuthSession["claimConnection"]> | undefined;
      let connected: Awaited<ReturnType<typeof connectAdmitted>> | undefined;
      try {
        custody = session.claimConnection();
        let admission = session.admission;
        const trust = session.trust;
        const natsSentinel =
          options.natsSentinel ??
          (
            await discoverNativeOAuth(session.scope.issuer, {
              signal: options.signal,
            })
          ).orThrow().natsSentinel;
        connected = await connectAdmitted({
          servers: [...options.servers],
          trellisInstanceId: trust.instanceId,
          transportAudience: trust.account,
          issuers: [trust.issuer],
          rotationSequence: trust.rotationSequence,
          natsSentinel,
          auth: session.auth,
          runtimeId: session.runtimeId,
          kind: "user",
          timeout: options.timeout,
          signal: options.signal,
          transport: await loadDefaultRuntimeTransport(),
          admission: async () => {
            // A transport attempt does not spend OAuth custody. Reuse only
            // admission the shared verifier still accepts under current pins.
            const verified = await verifyOAuthAdmissionWasm(utf8(admission), {
              issuer: (connected?.owner.trustSnapshot ?? trust).issuer,
              trellisInstanceId: trust.instanceId,
              transportAudience: trust.account,
              transportPublicKey: nkeyTransportPublicKey(
                session.auth.sessionNkey,
              ),
              nowUnixSeconds: session.auth.currentIat(),
              maximumLifetimeSeconds: 300,
            });
            if (verified.ok) return admission;
            if (!connected)
              throw new AuthError({ reason: "OAuthRecoveryRequired" });
            const refreshed = (
              await session.refresh({
                signal: options.signal,
              })
            ).take();
            if (isErr(refreshed)) throw refreshed.error;
            admission = refreshed.admission;
            return admission;
          },
        });
        custody.bindOwner(connected.owner);
        const own = connected.owner.own();
        try {
          if (
            own.authority.binding.kind !== "native" ||
            own.authority.binding.clientId !== session.scope.clientId ||
            own.authority.binding.durableDpopJkt !== session.durableDpopJkt ||
            own.authority.loginSessionId !== session.loginSessionId ||
            own.authority.oauthGrantId !== session.oauthGrantId ||
            own.authority.principalId !== session.principalId
          )
            throw new AuthError({ reason: "InvalidCredential" });
        } catch (error) {
          await connected.manager.close();
          throw error;
        } finally {
          own.release();
        }
        const manager = connected.manager;
        const claimedCustody = custody;
        const closed = manager.closed().then(async (result) => {
          await claimedCustody.close();
          return result;
        });
        // Retain the original rejection for close()/closed(), even when no
        // observer is installed when an unsolicited terminal closure occurs.
        void closed.catch(() => undefined);
        let closing: Promise<void> | undefined;
        return Result.ok({
          ...connected,
          closed: () => closed,
          close: () =>
            (closing ??= (async () => {
              try {
                await manager.close();
              } finally {
                await closed;
              }
            })()),
        });
      } catch (cause) {
        try {
          await connected?.manager.close();
        } finally {
          await custody?.close();
        }
        return Result.err(
          cause instanceof AuthError || cause instanceof TransportError
            ? cause
            : new UnexpectedError({ cause }),
        );
      }
    })(),
  );
}

/** Native generated facade options. Application requests select local surfaces, never wire authorization. */
export type NativeClientConnectOptions<T extends AppRequestDescriptor> =
  ClientOpts & {
    request: T;
    session: NativeOAuthSession;
    servers: readonly string[];
    resourceMigrations?: ClientResourceMigrations<T>;
  };

/** Ordinary generated caller with the shared promoted own-authority view. */
export type ConnectedNativeClient<T extends AppRequestDescriptor> =
  CallerRuntime<T> & {
    readonly ownAuthority: OwnAuthorityView;
    /** Settings an administrator keeps for this app, typed from its `config` fields. */
    readonly config: ParticipantConfig<AppConfigOf<T>>;
    /** Refresh authenticated authority through the shared connection owner. */
    refreshAuthority(): Promise<void>;
  };

/** Open a generated native application using exclusively owned, issuer-verified OAuth custody. */
export function connectNativeClient<const T extends AppRequestDescriptor>(
  options: NativeClientConnectOptions<T>,
): AsyncResult<
  ConnectedNativeClient<T>,
  AuthError | TransportError | UnexpectedError
> {
  return AsyncResult.from(
    (async () => {
      if (options.request.kind !== "native")
        return Result.err(
          new AuthError({
            reason: "AppKindMismatch",
            message: `connectNativeClient needs a native app request, but '${options.request.id}' is a ${options.request.kind} app request; declare it with 'agent' in IDL`,
            context: { expected: "native", actual: options.request.kind },
          }),
        );
      const result = (await connectNativeSession(options)).take();
      if (isErr(result)) return Result.err(result.error);
      const connected = result;
      try {
        const runtime = getCallerRuntime(options.request);
        let readyView: OwnAuthorityView | undefined;
        const connection = observeTrellisConnection({
          kind: "client",
          transport: {
            status: async function* () {
              for await (const status of connected.manager.status()) {
                const view = readyView;
                if (
                  status &&
                  typeof status === "object" &&
                  Reflect.get(status, "type") === "reconnect" &&
                  view &&
                  !view.current
                ) {
                  // The logical attachment is covered before reconnect, but
                  // its verified advisory projection completes asynchronously.
                  // Publish client readiness only after both are installed.
                  let unsubscribe = () => {};
                  try {
                    const projected = new Promise<boolean>((resolve) => {
                      unsubscribe = view.subscribe((snapshot) => {
                        if (snapshot) resolve(true);
                      });
                    });
                    if (
                      !(await Promise.race([
                        projected,
                        connected.closed().then(() => false),
                      ]))
                    )
                      return;
                  } finally {
                    unsubscribe();
                  }
                }
                yield status;
              }
            },
            closed: () => connected.closed(),
            close: () => connected.close(),
            isClosed: () => connected.manager.isClosed(),
            getServer: () => connected.manager.currentNats().getServer(),
          },
          log: false,
        });
        transitionConnectionAvailability(connection, true, "connected");
        const trellis = new Trellis<RuntimeApi, "client", RuntimeStateStores>(
          options.name ?? options.request.id,
          connected.manager.currentNats(),
          {
            sessionKey: connected.auth.sessionKey,
            sign: connected.auth.sign,
            signLiveData: connected.auth.signLiveData,
            currentIat: connected.auth.currentIat,
            contextDigest: () => connected.owner.ownDigest ?? "",
            authorityOwner: connected.owner,
          },
          {
            api: runtime.usedApi as RuntimeApi,
            connection,
            transport: connected.manager,
            timeout: options.timeout,
            log: options.log,
            stream: options.stream,
            state: runtime.state as TrellisOpts<RuntimeApi>["state"],
            stateMigrations: options.resourceMigrations?.state,
          },
          connected.inboxPrefix,
        );
        const ownAuthority = trellis.ownAuthority;
        if (!ownAuthority) throw new AuthError({ reason: "Unavailable" });
        readyView = ownAuthority;
        await ownAuthority.refresh();
        if (!ownAuthority.current)
          throw new AuthError({ reason: "Unavailable" });
        const config = await connectAppConfig<AppConfigOf<T>>({
          fields: options.request.config,
          clientId: options.session.scope.clientId,
          read: () => trellis.requestAppConfig(),
          transport: connected.manager,
          closed: connected.manager.closed(),
          log: options.log ?? noopLogger,
          timeoutMs: options.timeout ?? 30_000,
        });
        return Result.ok(
          Object.assign(
            createCallerRuntime(trellis, options.request, runtime.actions),
            {
              ownAuthority,
              config,
              refreshAuthority: async () => {
                await connected.refreshAuthority();
                await ownAuthority.refresh();
              },
            },
          ),
        );
      } catch (cause) {
        await connected.close();
        return Result.err(
          cause instanceof AuthError || cause instanceof TransportError
            ? cause
            : new UnexpectedError({ cause }),
        );
      }
    })(),
  );
}
