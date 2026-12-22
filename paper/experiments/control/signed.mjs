// Shared application signing, payloads and mTLS transport for the Node controls.
import { NativeLiveDataSigner } from "../../../ts/packages/trellis/auth/protocol_wasm.ts";
import { createInterface } from "node:readline";
import { z } from "zod";
import { spawnTracked } from "../../../ts/integration/_support/process.ts";
import { deadline } from "../../../benchmarks/runtime/model.ts";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  createHash,
  generateKeyPairSync,
  randomBytes,
  sign,
  verify,
} from "node:crypto";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import * as grpc from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";
import { generateHttpTls } from "../../../benchmarks/runtime/http_security.ts";
const { Data } = grpc.loadPackageDefinition(
  loadSync(join(import.meta.dirname, "calls.proto"), { defaults: true }),
);
export const longWatch =
  z.enum(["0", "1"]).default("0").parse(process.env.CONTROL_LONG_WATCH) === "1";
const width = longWatch ? 5 : 4;
const values = Array.from(
  { length: longWatch ? 16_384 : 256 },
  (_, i) => i.toString().padStart(width, "0") + "x".repeat(128 - width),
);
const digest = (fields) =>
  createHash("sha256").update(JSON.stringify(fields)).digest();
const queryHash = (method, q) =>
  digest(["query", method, q.value, q.nonce, q.timestamp, q.proofs]);
// The array commits to every member and its position within this Watch.
const watchHash = (hash, first, readings) =>
  digest(["watch", hash, first, readings]);
const groupSize = 16;

export { Data, digest, watchHash, groupSize, values };

/** Create a local mTLS certificate valid for the gRPC client's localhost target. */
export async function prepareTls(dir) {
  await generateHttpTls(dir);
  await writeFile(
    join(dir, "server.ext"),
    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n",
  );
  execFileSync(
    "openssl",
    [
      "x509",
      "-req",
      "-in",
      "server.csr",
      "-CA",
      "ca.pem",
      "-CAkey",
      "ca.key",
      "-CAcreateserial",
      "-out",
      "server.pem",
      "-days",
      "2",
      "-extfile",
      "server.ext",
    ],
    { cwd: dir, stdio: "pipe" },
  );
}

/** Serve authenticated Echo and Watch with the same producer as the NATS controls. */
export async function startSignedProvider(tls, cleanup) {
  const provider = generateKeyPairSync("ed25519");
  // Use the selected DATA signing backend for both Watch providers.
  const dataSigner = NativeLiveDataSigner
    ? new NativeLiveDataSigner(
        Buffer.from(
          provider.privateKey.export({ format: "jwk" }).d,
          "base64url",
        ),
      )
    : undefined;
  const seen = new Set();

  function authenticate(method, q) {
    const hash = queryHash(method, q);
    assert(
      verify(
        null,
        hash,
        tls.verifyingKey,
        Buffer.from(q.signature, "base64url"),
      ),
    );
    assert(Math.abs(Date.now() - Number(q.timestamp)) < 60_000);
    assert(!seen.has(q.nonce));
    seen.add(q.nonce);
    return hash;
  }

  // Both transports sign exactly the same ordered Protobuf messages.
  function* groups(request) {
    const hash = authenticate("Watch", request).toString("hex");
    // "single" is ordinary streaming: one reading in each message.
    const size = request.value === "single" ? 1 : groupSize;
    for (let first = 0; first < values.length;) {
      const readings = values.slice(first, first + (first === 0 ? 1 : size));
      let signature = "";
      if (request.proofs) {
        const digest = watchHash(hash, first, readings);
        signature = (
          dataSigner
            ? dataSigner.signDigest(digest)
            : sign(null, digest, provider.privateKey)
        ).toString("base64url");
      }
      yield { values: readings, signature };
      first += readings.length;
    }
  }

  const server = new grpc.Server();
  cleanup.defer(() => server.forceShutdown());
  server.addService(Data.service, {
    Echo(call, cb) {
      const hash = authenticate("Echo", call.request).toString("hex");
      const { value } = call.request;
      const signature = sign(
        null,
        digest(["item", hash, 0, value]),
        provider.privateKey,
      ).toString("base64url");
      cb(null, { value, signature });
    },
    async Watch(call) {
      for (const group of groups(call.request)) {
        if (!call.write(group)) await once(call, "drain");
      }
      call.end();
    },
  });
  const port = await new Promise((resolve, reject) =>
    server.bindAsync(
      "127.0.0.1:0",
      grpc.ServerCredentials.createSsl(
        tls.ca,
        [{ private_key: tls.serverKey, cert_chain: tls.serverCert }],
        true,
      ),
      (err, p) => (err ? reject(err) : resolve(p)),
    ),
  );
  return { provider, port, groups };
}

/** Connect the signed control client to the local provider. */
export function connectGrpc(port, tls, cleanup) {
  const client = new Data(
    "localhost:" + port,
    grpc.credentials.createSsl(tls.ca, tls.clientKey, tls.clientCert),
  );
  cleanup.defer(() => client.close());

  return client;
}

/** Start the optional streaming mTLS proxy and expose its PID for CPU sampling. */
export async function connectGrpcEdge(dir, port, tls, cleanup) {
  const edgeBin = z
    .string()
    .min(1)
    .optional()
    .parse(process.env.CONTROL_GRPC_EDGE);
  if (!edgeBin) return;
  const proxy = spawnTracked(edgeBin, [
    dir,
    "https://127.0.0.1:" + port,
    "grpc",
  ]);
  cleanup.defer(async () => {
    proxy.kill();
    await proxy.exited;
  });
  proxy.stderr.pipe(process.stderr, { end: false });
  const lines = createInterface({ input: proxy.stdout });
  try {
    const ready = await deadline(lines[Symbol.asyncIterator]().next(), 10000);
    return {
      pid: proxy.pid,
      grpc: connectGrpc(
        z.coerce.number().int().positive().parse(ready.value),
        tls,
        cleanup,
      ),
    };
  } finally {
    lines.close();
  }
}

/** Bind each control query to a fresh nonce and return the digest for response checks. */
export function signedQuery(method, value, tls, proofs = true) {
  const q = {
    value,
    nonce: randomBytes(16).toString("hex"),
    timestamp: String(Date.now()),
    proofs,
  };
  const h = queryHash(method, q);
  q.signature = sign(null, h, tls.signingKey).toString("base64url");
  return { q, hash: h.toString("hex") };
}
