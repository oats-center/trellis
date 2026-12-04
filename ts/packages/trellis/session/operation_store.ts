import { isErr } from "@oatscenter/result";
import { TypedKV } from "../kv.ts";
import { operationRecordRepresentation } from "../service/runtime/operation_record.ts";
import type { TrellisTransportProvider } from "../transport/generations.ts";
import type {
  DurableOperationRecord,
  RuntimeOperationRecord,
} from "./operations.ts";

/** Internal operation store state owned by one `Trellis` session. */
export type OperationStoreState = {
  store?: Promise<TypedKV<DurableOperationRecord>>;
  deploymentId?: string;
};

/** Opens (or returns the cached) deployment-scoped operation KV bucket. */
export async function openOperationStoreHandle(
  state: OperationStoreState,
  transport: TrellisTransportProvider,
  timeout: number,
): Promise<TypedKV<DurableOperationRecord>> {
  if (!state.store) {
    if (!state.deploymentId) {
      throw new Error(
        "Service operation runtime requires a deployment operation store id",
      );
    }
    const bucket = `trellis_operations_${state.deploymentId}`;
    const operationStore = (async (): Promise<
      TypedKV<DurableOperationRecord>
    > => {
      const result = await TypedKV.open<DurableOperationRecord>(
        transport,
        bucket,
        operationRecordRepresentation,
        {
          // The platform producer owns framework retention and size limits.
          bindOnly: true,
          acquireTimeoutMs: timeout,
        },
      );
      const value = result.take();
      if (isErr(value)) {
        throw value.error;
      }
      return value;
    })();
    state.store = operationStore;
  }
  return state.store;
}

/** Loads one durable operation record by id, or null if absent. */
export async function loadOperationRecord(
  getStore: () => Promise<TypedKV<DurableOperationRecord>>,
  operationId: string,
): Promise<DurableOperationRecord | null> {
  const store = await getStore();
  const entry = await store.getEntry(operationId);
  const value = entry.take();
  if (isErr(value)) {
    throw value.error;
  }
  if (!value) return null;
  return value.value ?? null;
}

/** Persists a fenced operation; fresh admission must never replace an invocation. */
export async function saveOperationRecord(
  getStore: () => Promise<TypedKV<DurableOperationRecord>>,
  runtime: RuntimeOperationRecord,
  createOnly = false,
): Promise<void> {
  const store = await getStore();
  const loaded = await store.getEntry(runtime.id);
  const loadedValue = loaded.take();
  if (isErr(loadedValue)) throw loadedValue.error;
  const existing = loadedValue?.value;
  if (
    (createOnly && loadedValue !== undefined) ||
    (existing && existing.revision !== runtime.revision)
  ) {
    throw new Error("operation revision conflict");
  }
  const revision = existing ? runtime.revision + 1 : runtime.revision;
  const record: DurableOperationRecord = {
    invocationId: runtime.id,
    deploymentId: runtime.deploymentId,
    callerSessionKey: runtime.callerSessionKey,
    invocationDigest: runtime.invocationDigest,
    caller: runtime.caller,
    creatorPrincipalId: runtime.creatorPrincipalId,
    creatorBinding: runtime.creatorBinding,
    apiId: runtime.apiId,
    operation: runtime.operation,
    input: runtime.input,
    ...(runtime.telemetry ? { telemetry: runtime.telemetry } : {}),
    revision,
    ownerInstanceId: runtime.ownerInstanceId,
    ownerConnectionId: runtime.ownerConnectionId,
    ownerEpoch: runtime.ownerEpoch,
    leaseExpiresAt: runtime.leaseExpiresAt,
    ...(existing?.cancelRequestedAt || runtime.cancelRequestedAt
      ? {
          cancelRequestedAt:
            existing?.cancelRequestedAt ?? runtime.cancelRequestedAt,
        }
      : {}),
    ...(runtime.transferGrant ? { transferGrant: runtime.transferGrant } : {}),
    ...(runtime.uploadState ? { uploadState: runtime.uploadState } : {}),
    sequence: runtime.sequence,
    signalSequence: runtime.signalSequence,
    signals: runtime.signals,
    snapshot: { ...runtime.snapshot, revision },
  };
  const saved =
    createOnly || loadedValue === undefined
      ? await store.create(runtime.id, record)
      : await store.replace(runtime.id, loadedValue.revision, record);
  const value = saved.take();
  if (isErr(value)) throw value.error;
  runtime.cancelRequestedAt = record.cancelRequestedAt;
  runtime.revision = revision;
  runtime.snapshot.revision = revision;
}
