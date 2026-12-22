// Independent strict verifier for the signed gRPC comparator.
import { parentPort, workerData } from "node:worker_threads";
import {
  initializeProtocolWasmSync,
  verifyProofDigest,
} from "../../../ts/packages/trellis/auth/protocol_wasm.ts";

initializeProtocolWasmSync();
parentPort.on("message", ({ signature, digest }) => {
  verifyProofDigest(signature, digest, workerData);
  parentPort.postMessage(true);
});
parentPort.postMessage("ready");
