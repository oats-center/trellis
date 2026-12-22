import { DATA_TRAILER_BYTES } from "./protocol.ts";
import { parentPort } from "node:worker_threads";
import { liveVerifyServerProof } from "../auth/message_digests.ts";
import { base64urlEncode } from "../auth/utils.ts";
import { initializeProtocolWasmSync } from "../auth/protocol_wasm.ts";
initializeProtocolWasmSync();
// Concurrent Watches interleave on each worker. Keep at most one transcript
// template per pending slot. The digest builder checks the subject and
// authority digest on every use, including across a renewal.
const templates = new Map<string, object>();
parentPort?.on(
  "message",
  async ({
    id,
    data,
    subject,
    key,
  }: {
    id: number;
    data: Uint8Array;
    subject: string;
    key: string;
  }) => {
    try {
      let template = templates.get(subject);
      if (!template) {
        if (templates.size >= 32) {
          const oldest = templates.keys().next();
          if (!oldest.done) templates.delete(oldest.value);
        }
        template = {};
        templates.set(subject, template);
      }
      await liveVerifyServerProof(
        base64urlEncode(data.subarray(-64)),
        base64urlEncode(data.subarray(-DATA_TRAILER_BYTES, -64)),
        subject,
        data.subarray(0, -DATA_TRAILER_BYTES),
        key,
        template,
      );
      parentPort?.postMessage({ id, valid: true });
    } catch {
      parentPort?.postMessage({ id, valid: false });
    }
  },
);

parentPort?.postMessage("ready");
