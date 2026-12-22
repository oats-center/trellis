/**
 * Compare a running native SHA-256 plus the shared WASM DATA proof digest
 * with three standalone SHA-256 implementations. The Node SDK computes its
 * DATA proof digest natively. Single-threaded, warm, in-process.
 *
 *   node tools/perf/frame_digest.ts
 */
import "@oatscenter/trellis/service";
import { transferDataPrefix } from "../../ts/packages/trellis/auth/message_digests.ts";
import { createHash } from "node:crypto";
import { sha256 as noble } from "@noble/hashes/sha256";
import { sha256 as jsSha256 } from "js-sha256";
import {
  transferFrameDigest,
  transferGenerateId,
} from "../../ts/packages/trellis/auth/protocol_wasm.ts";

const totalBytes = 256 * 1024 * 1024;
const transferId = transferGenerateId();
const rows: string[] = [
  "| Frame | Path | MiB/s | µs / frame |",
  "|---:|---|---:|---:|",
];
for (const frameBytes of [256 * 1024, 1024 * 1024]) {
  const frame = Uint8Array.from({ length: frameBytes }, (_, i) => i % 251);
  const frames = totalBytes / frameBytes;
  const paths: Array<[string, () => void]> = [
    [
      "native SHA-256 + WASM prefix proof",
      () => {
        const hash = createHash("sha256");
        for (let seq = 1; seq <= frames; seq++) {
          hash.update(frame);
          transferFrameDigest(
            {
              transferId,
              direction: "send",
              sequence: String(seq),
              kind: "data",
            },
            transferDataPrefix(
              (seq - 1) * frameBytes,
              frameBytes,
              hash.copy().digest(),
            ),
          );
        }
      },
    ],
    [
      "@noble/hashes incremental",
      () => {
        const hash = noble.create();
        for (let i = 0; i < frames; i++) hash.update(frame);
        hash.digest();
      },
    ],
    [
      "js-sha256 incremental (Object Store default)",
      () => {
        const hash = jsSha256.create();
        for (let i = 0; i < frames; i++) hash.update(frame);
        hash.digest();
      },
    ],
    [
      "node:crypto incremental",
      () => {
        const hash = createHash("sha256");
        for (let i = 0; i < frames; i++) hash.update(frame);
        hash.digest();
      },
    ],
  ];
  for (const [name, run] of paths) {
    run(); // warm
    const samples: number[] = [];
    for (let trial = 0; trial < 3; trial++) {
      const started = performance.now();
      run();
      samples.push(performance.now() - started);
    }
    const ms = samples.sort((a, b) => a - b)[1];
    rows.push(
      `| ${frameBytes / 1024} KiB | ${name} | ${(totalBytes / 1048576 / (ms / 1000)).toFixed(0)} | ${((1000 * ms) / frames).toFixed(0)} |`,
    );
  }
}
console.log(rows.join("\n"));
