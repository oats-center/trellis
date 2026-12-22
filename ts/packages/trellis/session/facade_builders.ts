import { AsyncResult, err } from "@oatscenter/result";
import type { JsonValue } from "../codec.ts";
import { TransferError, TransportError } from "../errors/index.ts";
import type {
  DeleteOutput as StateDeleteResponse,
  GetOutput as StateGetResponse,
  PutOutput as StateSetResponse,
  RegisterOutput as StateRegisterResponse,
} from "../internal_sdk/generated/apis/state/mod.js";
import type { ResourceMigrations } from "../kv.ts";
import {
  OperationInvoker,
  operationStartSubject,
  type OperationTransport,
} from "../operations.ts";
import type {
  PermissionAtom as DescriptorPermissionAtom,
  RuntimeApi,
} from "../participant_runtime/api.ts";
import { trellisRoute } from "../telemetry/mod.ts";
import {
  createTransferHandle,
  type FileInfo,
  type SendTransferGrant,
  type TransferBody,
  type TransferOperationError,
} from "../transfer.ts";
import type { SessionContext } from "./context.ts";
import type { OperationsOf, RuntimeStateStores } from "./contract_types.ts";
import { subscribeLive, watchJson } from "./live_transport.ts";
import type { OperationSurface, RuntimeOperationDesc } from "./operations.ts";
import { requestBuiltRpc, requestJson } from "./rpc_client.ts";
import {
  STATE_RUNTIME_RPC,
  type StateFacade,
  StateHandle,
  type ValueStateStoreClient,
} from "./state.ts";
import type { TrellisMode } from "./types.ts";

/** Builds the state store facade bound to a `Trellis` session. */
export function createStateFacade<
  TA extends RuntimeApi,
  TState extends RuntimeStateStores,
  TRequests,
>(
  ctx: SessionContext<TA, TRequests>,
  state: TState | undefined,
  resourceGeneration: () => number,
  resourceAvailability: (name: string) => boolean,
  stateMigrations: Readonly<
    Record<string, ResourceMigrations<unknown> | undefined>
  >,
): StateFacade<TState> {
  const stores = (state ?? {}) as RuntimeStateStores;
  const facade: Record<string, ValueStateStoreClient<unknown>> = {};
  const stateRpc = (name: "Register" | "Get" | "Put" | "Delete") => {
    const descriptor = Object.values(ctx.api.rpc).find(
      (candidate) =>
        candidate.permission.apiId === "trellis.state" &&
        candidate.permission.apiVersion === "v1" &&
        candidate.permission.surfaceName === name,
    );
    if (!descriptor) {
      throw new Error(`Generated participant is missing State.${name}`);
    }
    return descriptor;
  };
  for (const [resourceName, descriptor] of Object.entries(stores)) {
    Object.defineProperty(facade, resourceName, {
      enumerable: true,
      get: () => {
        const generation = resourceGeneration();
        return new StateHandle({
          resourceName,
          definition: descriptor,
          migrations: stateMigrations[resourceName],
          registration: descriptor.registration,
          isCurrent: () => generation === resourceGeneration(),
          isAvailable: () => resourceAvailability(resourceName),
          calls: {
            watch: (input, opts) => {
              const live = Object.values(ctx.api.lives ?? {}).find(
                (candidate) =>
                  candidate.permission.apiId === "trellis.state" &&
                  candidate.permission.apiVersion === "v1" &&
                  candidate.permission.surfaceName === "Watch",
              );
              if (!live)
                throw new Error("Generated participant is missing State.Watch");
              return subscribeLive<
                typeof input,
                StateGetResponse,
                TA,
                TRequests
              >(ctx, "State.Watch", live, input, opts);
            },
            register: (input) =>
              requestBuiltRpc<StateRegisterResponse, TA, TRequests>(
                ctx,
                "State.Register",
                input,
                {
                  ...STATE_RUNTIME_RPC.Register,
                  subject: stateRpc("Register").subject,
                  permission: stateRpc("Register").permission,
                },
              ),
            get: (input) =>
              requestBuiltRpc<StateGetResponse, TA, TRequests>(
                ctx,
                "State.Get",
                input,
                {
                  ...STATE_RUNTIME_RPC.Get,
                  subject: stateRpc("Get").subject,
                  permission: stateRpc("Get").permission,
                },
              ),
            set: (input) =>
              requestBuiltRpc<StateSetResponse, TA, TRequests>(
                ctx,
                "State.Put",
                {
                  resourceName: input.resourceName,
                  representationVersion: Number(input.representationVersion),
                  value: input.value,
                  mode: input.mode,
                  ...(input.revision === undefined
                    ? {}
                    : { revision: input.revision }),
                },
                {
                  ...STATE_RUNTIME_RPC.Put,
                  subject: stateRpc("Put").subject,
                  permission: stateRpc("Put").permission,
                },
              ),
            delete: (input) =>
              requestBuiltRpc<StateDeleteResponse, TA, TRequests>(
                ctx,
                "State.Delete",
                {
                  resourceName: input.resourceName,
                  ...(input.revision === undefined
                    ? {}
                    : { revision: input.revision }),
                },
                {
                  ...STATE_RUNTIME_RPC.Delete,
                  subject: stateRpc("Delete").subject,
                  permission: stateRpc("Delete").permission,
                },
              ),
          },
        });
      },
    });
  }
  return facade as StateFacade<TState>;
}

/** Builds an operation invoker surface for one contract operation. */
export function createOperationHandle<
  TA extends RuntimeApi,
  TMode extends TrellisMode,
  TRequests,
  O extends OperationsOf<TA>,
>(
  ctx: SessionContext<TA, TRequests>,
  operation: O,
  unavailable?: () => TransportError | undefined,
): OperationSurface<TA, TMode, O> {
  const descriptor = ctx.api["operations"]?.[operation];
  if (!descriptor) {
    throw ctx.unknownApiError("operation", operation.toString());
  }

  const transport: OperationTransport = {
    requestJson: (subject, body, expectedDeploymentId) => {
      const route = trellisRoute("operation", operation.toString());
      const error = unavailable?.();
      const permissions = descriptor.permissions;
      const boundStart =
        expectedDeploymentId === undefined
          ? undefined
          : operationStartSubject(descriptor, expectedDeploymentId);
      const isStart = subject === descriptor.subject || subject === boundStart;
      if (
        !isStart &&
        (boundStart === undefined || subject !== `${boundStart}.control`)
      ) {
        return AsyncResult.from(
          Promise.resolve(
            err(
              new TransportError({
                code: "trellis.operation.invalid_route",
                message:
                  "Operation subject does not match its descriptor and deployment.",
                hint: "Use the generated Operation start or restored owner reference.",
              }),
            ),
          ),
        );
      }
      const control =
        body && typeof body === "object" && !Array.isArray(body)
          ? body
          : undefined;
      const permission = isStart
        ? permissions.invoke
        : control?.action === "cancel"
          ? permissions.cancel
          : control?.action === "signal" && typeof control.signal === "string"
            ? permissions.control[control.signal]
            : permissions.observe;
      return error
        ? AsyncResult.from(Promise.resolve(err(error)))
        : requestJson(
            ctx,
            subject,
            body as JsonValue,
            route,
            permission,
            expectedDeploymentId,
          );
    },
    watchJson: (subject, body, decodeEvent, expectedDeploymentId) => {
      const error = unavailable?.();
      if (error) return AsyncResult.from(Promise.resolve(err(error)));
      const permissions = Reflect.get(descriptor as object, "permissions") as
        Record<string, DescriptorPermissionAtom> | undefined;
      const observe = permissions?.observe;
      return watchJson(
        ctx,
        subject,
        body as JsonValue,
        decodeEvent,
        observe,
        expectedDeploymentId,
        subject.slice(0, -".control".length),
      );
    },
    putTransfer: (
      grant: SendTransferGrant,
      body: TransferBody,
    ): AsyncResult<FileInfo, TransferOperationError> =>
      AsyncResult.from(
        (async () => {
          const handle = createTransferHandle(
            ctx.transport,
            ctx.auth,
            ctx.timeout,
            grant,
            ctx.connection.live,
          );
          if (!(handle instanceof Object) || !("send" in handle)) {
            return err(
              new TransferError({
                operation: "transfer",
                context: { reason: "invalid_operation_transfer_grant" },
              }),
            );
          }
          return await handle.send(body);
        })(),
      ),
  };

  return new OperationInvoker(
    transport,
    descriptor as TA["operations"][O] & RuntimeOperationDesc,
  ) as OperationSurface<TA, TMode, O>;
}
