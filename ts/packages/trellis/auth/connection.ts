import { ClosedConnectionError, type NatsConnection } from "@nats-io/nats-core";
import { z } from "zod";
import { SessionAuthorityOwner, type VerifiedAuthority } from "./authority.ts";
import { requestOwnAdmission } from "./admission.ts";
import { AuthError } from "../errors/AuthError.ts";
import { TransportError } from "../errors/TransportError.ts";
import { createAuth, type TrellisAuth } from "./session_auth.ts";
import { base64urlDecode, base64urlEncode, sha256, utf8 } from "./utils.ts";
import {
  initializeProtocolWasm,
  protocolBindings,
  nkeyTransportPublicKey,
  signProvisionedAdmissionWasm,
  verifyOAuthAdmissionWasm,
  createSessionAuthorityHandleWasm,
  assertSessionAuthorityHandleCurrentWasm,
  transportAuthorizationDigestWasm,
  classifyTransportAuthorizationWasm,
  prepareTransportPolicy,
  type AuthorityIssuerKey,
  type AdmissionContext,
  type TransportAuthorizationV1,
  type OAuthAdmission,
  type SessionAuthority,
} from "./protocol_wasm.ts";
import {
  loadDefaultRuntimeTransport,
  type RuntimeTransport,
} from "../runtime_transport.ts";
import {
  TransportGenerationManager,
  type TransportGeneration,
  type TransportGenerationPrepared,
  type TransportGenerationConnect,
  type OwnAdmission,
} from "../transport/generations.ts";
import { Backoff } from "../backoff.ts";

/** Provisioned connectivity and trust; never principal, deployment, participant or implementation assertions. */
export type ProvisionedConnectionOptions = {
  servers: string[];
  trellisInstanceId: string;
  transportAudience: string;
  issuers: readonly AuthorityIssuerKey[];
  /** Sentinel user JWT from the installation's metadata. */
  natsSentinel: string;
  seed: string;
  /** Timeout in milliseconds. Device requests default to 30 seconds. */
  timeout?: number;
  signal?: AbortSignal;
};

/** Subjects on which Auth announces a new provider of an API the session calls. */
const PROVIDERS_NOTICE_SUBJECT_PREFIX = "trellis.auth.providers.";
const ISSUER_NOTICE_SUBJECT = "trellis.auth.issuers";
/** Pause before renewing again after a renewal Auth did not answer. */
const RENEWAL_RETRY_MS = 1_000;
/** Keepalive ping interval so proxies do not idle-drop WebSockets and dead sockets surface quickly. */
const TRANSPORT_PING_INTERVAL_MS = 25_000;
/** Missed keepalive pings before nats.js emits staleConnection and closes the generation. */
const TRANSPORT_MAX_PING_OUT = 2;
/** Bounded RTT probe timeout when a suspended browser tab or network wakes up. */
const WAKE_LIVENESS_PROBE_TIMEOUT_MS = 15_000;
/** Authority remaining-lifetime threshold on tab wake that triggers an immediate renewal. */
const WAKE_RENEWAL_LEAD_SECONDS = 75;

type WakeEventTarget = {
  addEventListener(type: string, listener: (event: unknown) => void): void;
  removeEventListener(type: string, listener: (event: unknown) => void): void;
};

type BrowserWakeGlobals = typeof globalThis & {
  document?: WakeEventTarget & { visibilityState?: string };
  window?: WakeEventTarget;
};

const policySchema = z
  .object({
    format: z.literal("trellis.transport-authorization.v1"),
    account: z.string(),
    publishAllow: z.array(z.string()),
    subscribeAllow: z.array(z.string()),
    response: z
      .object({ maxMessages: z.number().int(), ttlMs: z.number().int() })
      .nullable(),
    hardExpiresAt: z.number().int().nullable(),
  })
  .transform(prepareTransportPolicy);
const registrySchema = z.object({
  materialBucket: z.string(),
  revocationBucket: z.string(),
  issuer: z.object({
    keyId: z.string(),
    publicKey: z.string(),
    state: z.enum(["active", "retired", "revoked"]),
  }),
  rotationSequence: z.string(),
  transportAuthorization: policySchema,
  admittedTransportAuthorization: policySchema,
  attachmentId: z.string(),
});

/** Direct service/device CONNECT with an identity-signed credential and a fresh runtime key. */
export async function connectProvisioned(
  options: ProvisionedConnectionOptions,
  kind: "service" | "device",
  hooks: {
    onPreActivate?(
      generation: TransportGeneration,
      retainAuthority: () => VerifiedAuthority,
    ): Promise<void>;
    onDrain?(generation: TransportGeneration): void;
  } = {},
  transport?: RuntimeTransport,
) {
  await initializeProtocolWasm();
  const runtimeId = base64urlEncode(crypto.getRandomValues(new Uint8Array(16)));
  let owner: SessionAuthorityOwner | undefined;
  const auth = await createAuth({
    sessionKeySeed: base64urlEncode(crypto.getRandomValues(new Uint8Array(32))),
    contextDigest: () => owner?.ownDigest ?? "",
  });
  const identity = await createAuth({ sessionKeySeed: options.seed });
  const credentialId = base64urlEncode(
    await sha256(base64urlDecode(identity.sessionKey)),
  );
  const connected = await connectAdmitted({
    ...options,
    auth,
    runtimeId,
    kind,
    hooks,
    transport,
    admission: async () => {
      const issuedAt = auth.currentIat();
      return await signProvisionedAdmissionWasm(
        {
          format: "trellis.provisioned-admission.v1",
          trellisInstanceId: options.trellisInstanceId,
          transportAudience: options.transportAudience,
          credentialId,
          runtimeId,
          transportPublicKey: nkeyTransportPublicKey(auth.sessionNkey),
          issuedAt,
          expiresAt: issuedAt + 60,
        },
        base64urlDecode(options.seed),
      );
    },
  });
  owner = connected.owner;
  return connected;
}

/**
 * Make a generation's flush settle when its connection closes.
 *
 * nats.js fails a pending flush only when it redials in place. A generation
 * never does, so without this a flush awaiting a lost connection's `PONG`
 * would wait forever instead of failing with the loss. One close watcher
 * serves every flush, and each flush leaves the pending set when it settles,
 * so a long-lived connection retains nothing per completed flush.
 */
function settleFlushOnClose(nc: NatsConnection): NatsConnection {
  const flush = nc.flush.bind(nc);
  const pending = new Set<(error: Error) => void>();
  let closedWith: Error | undefined;
  void nc.closed().then((error) => {
    closedWith = error ?? new ClosedConnectionError();
    for (const reject of pending) reject(closedWith);
    pending.clear();
  });
  nc.flush = () => {
    if (closedWith) return Promise.reject(closedWith);
    return new Promise<void>((resolve, reject) => {
      pending.add(reject);
      flush().then(
        () => {
          pending.delete(reject);
          resolve();
        },
        (error: unknown) => {
          pending.delete(reject);
          reject(error);
        },
      );
    });
  };
  return nc;
}

/** One signed-admission connection path for OAuth and provisioned runtimes. */
export async function connectAdmitted(options: {
  servers: string[];
  trellisInstanceId: string;
  transportAudience: string;
  issuers: readonly AuthorityIssuerKey[];
  rotationSequence?: string;
  /** Sentinel user JWT from the installation's metadata. */
  natsSentinel: string;
  auth: TrellisAuth;
  runtimeId: string;
  kind: "user" | "service" | "device";
  timeout?: number;
  signal?: AbortSignal;
  admission(): Promise<string>;
  transport?: RuntimeTransport;
  hooks?: {
    onPreActivate?(
      generation: TransportGeneration,
      retainAuthority: () => VerifiedAuthority,
    ): Promise<void>;
    onDrain?(generation: TransportGeneration): void;
  };
}) {
  // Browsers cannot load the protocol build synchronously: load it once here.
  await initializeProtocolWasm();
  const owner = new SessionAuthorityOwner({
    instanceId: options.trellisInstanceId,
    account: options.transportAudience,
    issuers: options.issuers,
    rotationSequence: options.rotationSequence,
    now: options.auth.currentIat,
  });
  options.auth.authorityOwner = owner;
  const transport = options.transport ?? (await loadDefaultRuntimeTransport());
  const inboxPrefix = `_INBOX.trellis.${base64urlEncode(await sha256(base64urlDecode(options.auth.sessionKey)))}`;
  let desired: TransportAuthorizationV1 | undefined;
  let installed: AdmissionContext | undefined;
  // Retain verified identity/lifetime for private renewal, not application use.
  let installedAuthority: Readonly<SessionAuthority> | undefined;
  let preparationEpoch = 0;
  let renewalTimer: ReturnType<typeof setTimeout> | undefined;
  let renewalAbort: AbortController | undefined;
  let renewalTask: Promise<void> | undefined;
  // Set by a notice that arrives while a renewal is in flight: that renewal
  // may already hold Auth's answer from before the change it announces.
  let renewalNoticed = false;
  let mirrorRecovery: AbortController | undefined;
  const credentials = new WeakMap<
    NatsConnection,
    { credential: string; attachmentId: string }
  >();
  const openSocket = async (
    connect: TransportGenerationConnect,
    credential: string,
  ) => {
    // Capture the challenge at CONNECT. Later INFO updates need not carry it.
    let challenge: string | undefined;
    const nc = settleFlushOnClose(
      await transport.connect({
        servers: connect.servers,
        authenticator: [
          ...connect.authenticators,
          (nonce?: string) => {
            if (!nonce || challenge)
              throw new Error("AdmissionAttachmentMismatch");
            challenge = nonce;
          },
        ],
        inboxPrefix,
        reconnect: false,
        pingInterval: TRANSPORT_PING_INTERVAL_MS,
        maxPingOut: TRANSPORT_MAX_PING_OUT,
        timeout: connect.timeoutMs ?? 30_000,
      }),
    );
    try {
      if (!challenge) throw new Error("AdmissionAttachmentMismatch");
      const attachmentId = protocolBindings().admission_attachment_id(
        options.auth.sessionNkey,
        challenge,
      );
      credentials.set(nc, { credential, attachmentId });
      return nc;
    } catch (error) {
      await nc.close();
      throw error;
    }
  };
  const noticed = new WeakSet<NatsConnection>();
  const preparedCredentials = new WeakMap<TransportGenerationConnect, string>();
  const pendingAdmissions = new WeakMap<
    NatsConnection,
    Promise<OwnAdmission>
  >();
  const candidates = new WeakMap<
    NatsConnection,
    {
      context: AdmissionContext;
      policy: TransportAuthorizationV1;
      admission: OwnAdmission;
      candidate?: Awaited<ReturnType<SessionAuthorityOwner["prepareOwn"]>>;
      committed: boolean;
      clientId: number | undefined;
      serverId: string | undefined;
      oauth?: OAuthAdmission;
      dispose(): void;
    }
  >();
  const readAdmission = async (
    nc: NatsConnection,
    fresh = false,
    signal = options.signal,
  ): Promise<OwnAdmission> => {
    const existing = candidates.get(nc);
    if (existing && !fresh) {
      if (
        existing.clientId !== nc.info?.client_id ||
        existing.serverId !== nc.info?.server_id
      )
        throw new Error("AdmissionAttachmentChanged");
      return existing.admission;
    }
    const pending = pendingAdmissions.get(nc);
    if (pending) return pending;
    const lookup = (async () => {
      const epoch = ++preparationEpoch;
      const originalDigest = owner.ownDigest;
      const socket = credentials.get(nc);
      if (!socket) throw new Error("AdmissionUnavailable");
      const { credential, attachmentId } = socket;
      let oauth: OAuthAdmission | undefined = existing?.oauth;
      if (options.kind === "user" && !oauth) {
        const verified = await verifyOAuthAdmissionWasm(utf8(credential), {
          issuer: owner.trustSnapshot.issuer,
          trellisInstanceId: options.trellisInstanceId,
          transportAudience: options.transportAudience,
          transportPublicKey: nkeyTransportPublicKey(options.auth.sessionNkey),
          nowUnixSeconds: options.auth.currentIat(),
          maximumLifetimeSeconds: 300,
        });
        if (
          !verified.ok ||
          verified.admission.credential.runtimeId !== options.runtimeId
        )
          throw new Error("AdmissionBindingMismatch");
        oauth = verified.admission.credential;
      }
      // The challenge identifies the expected socket, but grants nothing.
      // Require the independent broker marker and the signed Auth response.
      const [attachmentInfo, context] = await Promise.all([
        nc.request("$SYS.REQ.USER.INFO", undefined, {
          timeout: options.timeout ?? 30_000,
        }),
        requestOwnAdmission({
          nc,
          owner,
          auth: options.auth,
          runtimeId: options.runtimeId,
          attachmentId,
          timeoutMs: options.timeout ?? 30_000,
          signal,
        }),
      ]);
      if (
        attachmentInfo.json<{ data?: { user?: unknown } }>().data?.user !==
        `trellis.auth.v1:${attachmentId}`
      )
        throw new Error("AdmissionAttachmentMismatch");
      // HTTP Date drops fractional seconds. If issuance crossed a second
      // boundary, this verified, nonce-bound reply gives a newer lower bound
      // on the issuer's clock before we check the authority's notBefore.
      if (
        options.kind === "user" &&
        context.issuedAt > options.auth.currentIat()
      )
        options.auth.setServerClockOffsetMs(
          context.issuedAt * 1000 - Date.now(),
        );
      const registry = registrySchema.parse(context.registry);
      // Every generation opens with reconnect disabled. The marker read on
      // this socket cannot change attachments. Require the signed registry
      // to bind that exact marker and reject a closed generation.
      if (
        nc.isClosed() ||
        registry.attachmentId !== attachmentId ||
        registry.transportAuthorization.account !== options.transportAudience ||
        registry.admittedTransportAuthorization.account !==
          options.transportAudience
      )
        throw new Error("AdmissionAttachmentMismatch");
      // Verify against the key that signed this answer. A rotation during the
      // renewal moves the owner's pin on, but that key stays live through its
      // overlap, and the issuer notice renews again under the new one.
      const issuer = owner.liveIssuer(context.issuerKeyId);
      if (!issuer) throw new Error("AdmissionSuperseded");
      const verified = await createSessionAuthorityHandleWasm({
        authorityBytes: utf8(context.sessionAuthority),
        verification: {
          issuer,
          trellisInstanceId: options.trellisInstanceId,
          transportAudience: options.transportAudience,
          policy: owner.policy(),
          purpose: "live",
          revocationCutoff: null,
        },
      });
      const authority = verified.verified.authority;
      try {
        if (
          authority.runtimeId !== options.runtimeId ||
          authority.sessionPublicKey !== options.auth.sessionKey ||
          authority.inboxPrefix !== inboxPrefix ||
          (oauth
            ? authority.principalId !== oauth.principalId ||
              authority.oauthGrantId !== oauth.oauthGrantId ||
              authority.loginSessionId !== oauth.loginSessionId ||
              authority.binding.kind !== oauth.binding.bindingKind ||
              ((authority.binding.kind === "browser" ||
                authority.binding.kind === "native") &&
                authority.binding.clientId !== oauth.clientId) ||
              (authority.binding.kind === "browser" &&
                oauth.binding.bindingKind === "browser" &&
                authority.binding.origin !== oauth.binding.browserOrigin) ||
              (authority.binding.kind === "native" &&
                oauth.binding.bindingKind === "native" &&
                authority.binding.durableDpopJkt !==
                  oauth.binding.nativeDpopJkt)
            : authority.binding.kind !== options.kind)
        )
          throw new Error("AdmissionBindingMismatch");
        const policyChanged =
          !desired ||
          (await transportAuthorizationDigestWasm(desired)) !==
            (await transportAuthorizationDigestWasm(
              registry.transportAuthorization,
            ));
        const assertCurrent = () => {
          if (
            epoch !== preparationEpoch ||
            owner.ownDigest !== originalDigest ||
            signal?.aborted ||
            nc.isClosed() ||
            !owner.liveIssuer(authority.issuerKeyId)
          )
            throw new Error("AdmissionSuperseded");
          assertSessionAuthorityHandleCurrentWasm(
            verified.handle,
            owner.policy(),
            owner.isRevoked(authority.authorizationSessionId),
          );
          const value = candidates.get(nc);
          if (value && !value.committed)
            value.candidate?.assertPreparedCurrent();
        };
        const admission = {
          attachmentId: registry.attachmentId,
          contextDigest: verified.verified.authorityDigest,
          policy: registry.admittedTransportAuthorization,
          desiredPolicy: registry.transportAuthorization,
          assertCurrent,
        };
        assertCurrent();
        let disposed = false;
        const value = {
          context,
          policy:
            !policyChanged && desired
              ? desired
              : registry.transportAuthorization,
          admission,
          committed: false,
          clientId: nc.info?.client_id,
          serverId: nc.info?.server_id,
          oauth,
          candidate: undefined as
            | Awaited<ReturnType<SessionAuthorityOwner["prepareOwn"]>>
            | undefined,
          dispose: () => {
            if (disposed) return;
            disposed = true;
            value.candidate?.dispose();
            verified.handle.free();
          },
        };
        candidates.set(nc, value);
        existing?.dispose();
        if (!installed && policyChanged)
          desired = registry.transportAuthorization;
        void nc.closed().then(value.dispose);
        return admission;
      } catch (error) {
        verified.handle.free();
        throw error;
      }
    })();
    pendingAdmissions.set(nc, lookup);
    try {
      return await lookup;
    } finally {
      pendingAdmissions.delete(nc);
    }
  };
  const prepare = async (): Promise<
    TransportGenerationPrepared | undefined
  > => {
    if (!desired) return undefined;
    const policy = desired;
    const admission = await options.admission();
    const connect = await options.auth.natsConnectOptions({
      inboxPrefix,
      admission,
      natsSentinel: options.natsSentinel,
    });
    const prepared: TransportGenerationPrepared = {
      policy,
      policyDigest: await transportAuthorizationDigestWasm(policy),
      connect: {
        servers: options.servers,
        authenticators: Array.isArray(connect.authenticator)
          ? connect.authenticator
          : [connect.authenticator],
        inboxPrefix,
        timeoutMs: options.timeout ?? 30_000,
      },
    };
    preparedCredentials.set(prepared.connect, admission);
    return prepared;
  };
  const manager = new TransportGenerationManager({
    kind: options.kind,
    restoresIntake: options.hooks?.onPreActivate !== undefined,
    nowSeconds: options.auth.currentIat,
    desiredPolicy: () => desired,
    applicationUsable: () => {
      try {
        owner.own().release();
        return true;
      } catch {
        return false;
      }
    },
    prepare,
    readAdmission,
    open: async (connect) => {
      const credential = preparedCredentials.get(connect);
      if (!credential) throw new Error("AdmissionUnavailable");
      return openSocket(connect, credential);
    },
    onPreActivate: async (generation) => {
      mirrorRecovery?.abort();
      const value = candidates.get(generation.nc);
      if (!value) throw new Error("AdmissionUnavailable");
      // The revocation mirror only informs verification of other parties'
      // messages, so activation does not wait for its snapshot. A mirror that
      // fails is recovered in the background.
      await owner.attach(
        generation.nc,
        registrySchema.parse(value.context.registry),
        { signal: options.signal, timeoutMs: options.timeout, inboxPrefix },
      );
      if (!value.committed) {
        value.candidate?.dispose();
        value.candidate = await owner.prepareOwn(
          utf8(value.context.sessionAuthority),
          {
            runtimeId: options.runtimeId,
            sessionPublicKey: options.auth.sessionKey,
          },
        );
      }
      await options.hooks?.onPreActivate?.(generation, () => {
        if (value.committed) return owner.own();
        if (!value.candidate) throw new Error("AdmissionUnavailable");
        return value.candidate.retain();
      });
    },
    onDrain: options.hooks?.onDrain,
    onActivate: (generation) => {
      const value = candidates.get(generation.nc);
      if (!value) throw new Error("AdmissionUnavailable");
      if (!noticed.has(generation.nc)) {
        noticed.add(generation.nc);
        // Routes name the providers that existed at admission. Auth announces
        // one added since, and renewing adopts the route to it at once. Auth
        // also announces an issuer key rotation or revocation: renewing moves
        // this session onto authority the current key signed, and the re-check
        // ends a revoked key's overlap.
        for (const subject of value.admission.policy.subscribeAllow) {
          if (
            !subject.startsWith(PROVIDERS_NOTICE_SUBJECT_PREFIX) &&
            subject !== ISSUER_NOTICE_SUBJECT
          )
            continue;
          generation.nc.subscribe(subject, {
            callback: (error) => {
              if (error || manager.isClosed()) return;
              if (renewalTask) renewalNoticed = true;
              else
                void refreshAuthority().catch(() => {
                  /* typed failure is retained by closed() */
                });
              if (subject === ISSUER_NOTICE_SUBJECT)
                void owner.recheckRetiringIssuers();
            },
          });
        }
      }
      if (value.committed) return;
      if (!value.candidate) throw new Error("AdmissionUnavailable");
      value.candidate.commit();
      installedAuthority = value.candidate.authority;
      value.committed = true;
      const policyChanged = desired !== value.policy;
      desired = value.policy;
      installed = value.context;
      if (policyChanged) manager.authorizationPromoted();
      scheduleRenewal();
    },
  });
  const scheduleRenewal = () => {
    if (renewalTimer !== undefined) clearTimeout(renewalTimer);
    renewalTimer = undefined;
    if (manager.isClosed() || options.signal?.aborted || !installedAuthority)
      return;
    const remaining = installedAuthority.expiresAt - options.auth.currentIat();
    // A supported short-lived authority can have less than the usual lead
    // left after verification. Renew within its lifetime instead of treating
    // that still-valid authority as expired or spinning on immediate renewals.
    const lead = Math.min(
      60 + (crypto.getRandomValues(new Uint32Array(1))[0] % 16),
      remaining / 2,
    );
    const delay = Math.max(0, (remaining - lead) * 1000);
    renewalTimer = setTimeout(() => {
      renewalTimer = undefined;
      void refreshAuthority().catch(() => {
        /* typed failure is retained by closed() */
      });
    }, delay);
  };
  /** Revalidate current authority through the admitted runtime key without rotating OAuth custody or replacing an equal-policy attachment. */
  const refreshAuthority = (): Promise<void> => {
    if (renewalTask) {
      // Transport loss cancels the attempt, but broker-info requests can only
      // be bounded by their transport timeout. Join settlement, not its cancelled
      // result, before the single renewal owner starts another exchange.
      if (renewalAbort?.signal.aborted) {
        return renewalTask
          .catch(() => {})
          .then(() => {
            if (manager.isClosed() || options.signal?.aborted)
              throw new Error("AdmissionUnavailable");
            return refreshAuthority();
          });
      }
      return renewalTask;
    }
    const controller = new AbortController();
    renewalAbort = controller;
    const signal = options.signal
      ? AbortSignal.any([options.signal, renewalAbort.signal])
      : renewalAbort.signal;
    // Set when the attachment this renewal leased closed under it: ordinary
    // transport recovery then owns readmission, and this failure ends nothing.
    let withdrawn = false;
    // Set when the renewal failed without Auth refusing it, so another runs.
    let retry = false;
    const task = (async () => {
      // A reduction can withdraw the attachment while the existing admission
      // pipeline is preparing its replacement. Explicit renewal must join that
      // bounded recovery rather than treating an unpublished interval as final.
      const deadlineMs = Date.now() + (options.timeout ?? 30_000);
      let lease = await manager.acquirePublishedAttachment();
      if (!lease) {
        const available = await manager.acquireCurrent({ deadlineMs, signal });
        available.release();
        lease = await manager.acquirePublishedAttachment();
      }
      if (!lease)
        throw new TransportError({
          code: "trellis.transport.unavailable",
          message: "No covered attachment is available for authority renewal.",
          hint: "Reconnect when the runtime is available.",
        });
      try {
        const logicalSession = installedAuthority?.authorizationSessionId;
        if (!logicalSession) throw new Error("AdmissionUnavailable");
        await readAdmission(lease.nc, true, signal);
        const value = candidates.get(lease.nc);
        if (!value) throw new Error("AdmissionUnavailable");
        value.candidate = await owner.prepareOwn(
          utf8(value.context.sessionAuthority),
          {
            runtimeId: options.runtimeId,
            sessionPublicKey: options.auth.sessionKey,
          },
        );
        const candidate = value.candidate;
        if (candidate.authority.authorizationSessionId !== logicalSession)
          throw new AuthError({
            reason: "OAuthRecoveryRequired",
            message: "Authority renewal retired the previous logical session.",
          });
        const relation = await classifyTransportAuthorizationWasm(
          value.admission.policy,
          value.policy,
          options.auth.currentIat(),
        );
        if (relation === "reduction_required")
          throw new AuthError({
            reason: "OAuthRecoveryRequired",
            message: "Authority reduction requires a new admitted attachment.",
          });
        const committed = await manager.commitOnPublished(
          lease.generationId,
          () => {
            if (signal.aborted) return false;
            value.admission.assertCurrent?.();
            candidate.assertPreparedCurrent();
            candidate.commit();
            installedAuthority = candidate.authority;
            value.committed = true;
            desired = value.policy;
            installed = value.context;
            return true;
          },
        );
        if (!committed) throw new Error("AdmissionSuperseded");
        manager.authorizationPromoted();
        scheduleRenewal();
      } catch (error) {
        if (lease.nc.isClosed()) withdrawn = true;
        throw error;
      } finally {
        lease.release();
      }
    })();
    renewalTask = task
      .catch(async (error) => {
        if (!signal.aborted && !manager.isClosed() && !withdrawn) {
          // Only a verified answer that retires or reduces this session ends
          // it. Auth sends no unsigned refusal: when it is overloaded or slow,
          // the admission reply never comes and the renewal times out. That is
          // unavailability, so renewal runs again; once the installed
          // authority expires, it no longer authorizes application work.
          if (error instanceof AuthError) await manager.terminate(error);
          else retry = true;
        }
        throw error;
      })
      .finally(() => {
        if (renewalAbort === controller) {
          renewalTask = undefined;
          renewalAbort = undefined;
        }
        if (renewalTask || manager.isClosed() || options.signal?.aborted)
          return;
        // One trailing renewal covers every notice received meanwhile.
        if (renewalNoticed) {
          renewalNoticed = false;
          void refreshAuthority().catch(() => {
            /* typed failure is retained by closed() */
          });
        } else if (retry) {
          if (renewalTimer !== undefined) clearTimeout(renewalTimer);
          renewalTimer = setTimeout(() => {
            renewalTimer = undefined;
            void refreshAuthority().catch(() => {
              /* each failure schedules its own retry */
            });
          }, RENEWAL_RETRY_MS);
        }
      });
    return renewalTask;
  };
  let nc: NatsConnection | undefined;
  try {
    if (options.signal?.aborted) throw options.signal.reason;
    const credential = await options.admission();
    const authOptions = await options.auth.natsConnectOptions({
      inboxPrefix,
      admission: credential,
      natsSentinel: options.natsSentinel,
    });
    const connect: TransportGenerationConnect = {
      servers: options.servers,
      authenticators: Array.isArray(authOptions.authenticator)
        ? authOptions.authenticator
        : [authOptions.authenticator],
      inboxPrefix,
      timeoutMs: options.timeout,
    };
    nc = await openSocket(connect, credential);
    const admission = await readAdmission(nc);
    const prepared: TransportGenerationPrepared = {
      contextDigest: admission.contextDigest,
      policy: admission.policy,
      policyDigest: await transportAuthorizationDigestWasm(admission.policy),
      connect,
    };
    await manager.initialize(nc, prepared);
    const abort = () => void manager.close();
    options.signal?.addEventListener("abort", abort, { once: true });
    let wakeProbeTask: Promise<void> | undefined;
    const probeWakeLiveness = (): void => {
      if (wakeProbeTask || manager.isClosed() || options.signal?.aborted) {
        return;
      }
      wakeProbeTask = (async () => {
        const lease = await manager.acquirePublishedAttachment();
        if (!lease) {
          // Pull a pending idle-backoff recovery attempt forward on tab/network wake.
          const releaseDemand = manager.demandRecovery();
          releaseDemand();
          return;
        }
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          const alive = await Promise.race([
            lease.nc.rtt().then(
              () => true,
              () => false,
            ),
            new Promise<boolean>((resolve) => {
              timer = setTimeout(
                () => resolve(false),
                WAKE_LIVENESS_PROBE_TIMEOUT_MS,
              );
            }),
          ]);
          if (manager.isClosed() || options.signal?.aborted) return;
          if (!alive) {
            // The underlying WebSocket is half-open/dead after tab suspension;
            // closing it immediately drives generation recovery instead of
            // letting foreground RPCs hang until request timeout.
            void lease.nc.close();
            return;
          }
          if (
            installedAuthority &&
            installedAuthority.expiresAt - options.auth.currentIat() <=
              WAKE_RENEWAL_LEAD_SECONDS
          ) {
            void refreshAuthority().catch(() => {
              /* typed failure is retained by closed() */
            });
          }
        } finally {
          if (timer !== undefined) clearTimeout(timer);
          lease.release();
        }
      })()
        .catch(() => {
          /* expected if the connection closed mid-probe; recovery/closed() owns terminal state */
        })
        .finally(() => {
          wakeProbeTask = undefined;
        });
    };
    const browserGlobals = globalThis as BrowserWakeGlobals;
    const onVisibilityChange = () => {
      if (browserGlobals.document?.visibilityState === "visible") {
        probeWakeLiveness();
      }
    };
    const onOnline = () => {
      probeWakeLiveness();
    };
    const onPageShow = (event: unknown) => {
      if ((event as { persisted?: boolean } | null)?.persisted) {
        probeWakeLiveness();
      }
    };
    browserGlobals.document?.addEventListener(
      "visibilitychange",
      onVisibilityChange,
    );
    browserGlobals.window?.addEventListener("online", onOnline);
    browserGlobals.window?.addEventListener("pageshow", onPageShow);
    void (async () => {
      for await (const status of manager.status()) {
        const type = (status as { type?: string }).type;
        if (type === "disconnect") {
          mirrorRecovery?.abort();
          if (renewalTimer !== undefined) clearTimeout(renewalTimer);
          renewalTimer = undefined;
          renewalAbort?.abort();
          owner.setTransportAvailable(false);
        }
        if (type === "reconnect") {
          owner.setTransportAvailable(true);
          scheduleRenewal();
        }
      }
    })();
    void manager.closed().finally(() => {
      browserGlobals.document?.removeEventListener(
        "visibilitychange",
        onVisibilityChange,
      );
      browserGlobals.window?.removeEventListener("online", onOnline);
      browserGlobals.window?.removeEventListener("pageshow", onPageShow);
      mirrorRecovery?.abort();
      owner.stop();
      if (renewalTimer !== undefined) clearTimeout(renewalTimer);
      renewalAbort?.abort();
      options.signal?.removeEventListener("abort", abort);
      unsubscribeOwner();
    });
    const onOwnerChange = () => {
      if (manager.isClosed()) return;
      if (owner.mirrorFailed) {
        // Reattach the mirror in the background. Nothing waits for it:
        // renewal and application work carry on with the revocations
        // observed so far.
        if (mirrorRecovery) return;
        const controller = new AbortController();
        mirrorRecovery = controller;
        const signal = options.signal
          ? AbortSignal.any([options.signal, controller.signal])
          : controller.signal;
        void (async () => {
          const backoff = new Backoff(100, 5_000);
          while (!signal.aborted && !manager.isClosed() && owner.mirrorFailed) {
            try {
              const lease = await manager.acquirePublishedAttachment();
              if (!lease) return; // ordinary transport recovery owns replacement
              try {
                const value = candidates.get(lease.nc);
                if (!value) return;
                const { caughtUp } = await owner.attach(
                  lease.nc,
                  registrySchema.parse(value.context.registry),
                  {
                    signal,
                    timeoutMs: options.timeout,
                    inboxPrefix,
                  },
                );
                await caughtUp;
              } finally {
                lease.release();
              }
            } catch {
              // A failed mirror never clears observed cutoffs.
            }
            if (!signal.aborted && owner.mirrorFailed) {
              await new Promise<void>((resolve) => {
                const done = () => {
                  clearTimeout(timer);
                  signal.removeEventListener("abort", done);
                  resolve();
                };
                const timer = setTimeout(done, backoff.failed());
                signal.addEventListener("abort", done, { once: true });
                if (signal.aborted) done();
              });
            }
          }
        })().finally(() => {
          if (mirrorRecovery === controller) mirrorRecovery = undefined;
        });
      } else if (owner.ownRevoked) {
        if (renewalTimer !== undefined) clearTimeout(renewalTimer);
        renewalTimer = undefined;
        // The old own remains revoked while preactivation attaches coverage
        // for its replacement. A requested renewal may be awaiting that very
        // replacement. Do not cancel it for this predecessor notification.
        try {
          void manager.currentNats().close();
        } catch {
          /* replacement already owns recovery */
        }
      } else {
        // Promotion, retirement or a rotation can change what own authority
        // permits without a transport change.
        manager.applicationUsabilityChanged();
      }
    };
    const unsubscribeOwner = owner.subscribeChanges(onOwnerChange);
    // A mirror that already failed while connecting is recovered now.
    if (owner.mirrorFailed) onOwnerChange();
    return {
      manager,
      owner,
      auth: options.auth,
      inboxPrefix,
      refreshAuthority,
      get context() {
        if (!installed) throw new Error("AdmissionUnavailable");
        return installed;
      },
    };
  } catch (error) {
    owner.stop();
    await manager.close();
    await nc?.close();
    throw error;
  }
}
