/**
 * Narrow internal data-plane driver seams for pub/sub, KV, blob storage, and job queues.
 *
 * NATS and JetStream remain the sole implementations in this release; these
 * internal interfaces isolate transport and storage backend mechanics so future
 * S3/PostgreSQL drivers can be plugged in without breaking public SDK APIs.
 *
 * @internal
 */

/** Internal pub/sub transport driver seam. @internal */
export interface PubSubDriver {
  publish(subject: string, payload: Uint8Array): Promise<void>;
}

/** Internal key-value storage driver seam. @internal */
export interface KvDriver {
  get(
    key: string,
  ): Promise<{ value: Uint8Array; revision: string } | undefined>;
  put(key: string, value: Uint8Array): Promise<string>;
  delete(key: string): Promise<void>;
}

/** Internal blob/object storage driver seam (ready for S3-compatible backends). @internal */
export interface BlobStoreDriver {
  getObject(key: string): Promise<Uint8Array | undefined>;
  putObject(key: string, payload: Uint8Array): Promise<void>;
  deleteObject(key: string): Promise<void>;
}

/** Internal job queue driver seam. @internal */
export interface JobQueueDriver {
  enqueue(subject: string, payload: Uint8Array): Promise<void>;
}
