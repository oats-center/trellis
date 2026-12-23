import type { LoggerLike } from "./globals.ts";

/** Transport options shared by caller connections. */
export type ClientOpts = {
  name?: string;
  log?: LoggerLike;
  /** Request timeout in milliseconds (default 30,000). Also bounds transfer activation and each cancellation exchange. The body has its own lifetime. */
  timeout?: number;
  /** Abandons an in-progress bootstrap and NATS connect when aborted. */
  signal?: AbortSignal;
  stream?: string;
};
