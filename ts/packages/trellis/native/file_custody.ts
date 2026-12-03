import {
  createHash,
  createPrivateKey,
  generateKeyPairSync,
  randomBytes,
  sign as cryptoSign,
  type KeyObject,
  type webcrypto,
} from "node:crypto";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { z } from "zod";
import type { RuntimeAuthorizationTrust } from "../auth/authority.ts";
import { base64urlEncode, sha256 } from "../auth/utils.ts";
import { AuthError } from "../errors/AuthError.ts";
import {
  validateNativeScope,
  validateNativeTrust,
  type NativeCredentialScope,
  type NativeOAuthCustody,
  type NativeOAuthCustodyLease,
  type NativeOAuthGrant,
} from "./custody.ts";

/** Options for {@link FileNativeOAuthCustody}. */
export type FileNativeOAuthCustodyOptions = Readonly<{
  /**
   * Absolute directory where owner-only (`0o700`) credential files and locks
   * are persisted. Use {@link FileNativeOAuthCustody.defaultDirectory} for an
   * XDG/platform state directory.
   */
  directory: string;
}>;

const grantSchema = z.object({
  principalId: z.string().min(1).max(4096),
  oauthGrantId: z.string().min(1).max(4096),
  loginSessionId: z.string().min(1).max(4096),
  refreshToken: z.string().min(1).max(16384),
});

const storedTrustSchema = z.object({
  instanceId: z.string().min(1),
  account: z.string().min(1),
  issuer: z.object({
    keyId: z.string().min(1),
    publicKey: z.string().min(1),
    state: z.enum(["active", "revoked", "retired"]),
  }),
  rotationSequence: z.string().regex(/^(0|[1-9][0-9]*)$/),
});

const secretPayloadSchema = z.object({
  privateKeyJwk: z.record(z.string(), z.unknown()),
  grant: grantSchema.optional(),
});

const storedRecordSchema = z.object({
  version: z.literal(1),
  scope: z.object({
    issuer: z.string().min(1),
    instanceId: z.string().min(1),
    account: z.string().min(1),
    clientId: z.string().min(1),
    credentialHandle: z.string().min(1),
  }),
  publicJwk: z.object({
    kty: z.literal("EC"),
    crv: z.literal("P-256"),
    x: z.string().min(1),
    y: z.string().min(1),
  }),
  trust: storedTrustSchema,
  spent: z.boolean(),
  secret: secretPayloadSchema,
});

type StoredRecord = z.infer<typeof storedRecordSchema>;
type SecretPayload = z.infer<typeof secretPayloadSchema>;

const MAX_CREDENTIAL_BYTES = 64 * 1024;
const activeInProcessLocks = new Set<string>();

function invalidCredential(message: string, cause?: unknown): AuthError {
  return new AuthError({ reason: "InvalidCredential", message, cause });
}

function assertSupportedPlatform(): void {
  if (process.platform === "win32") {
    throw invalidCredential(
      "Owner-only FileNativeOAuthCustody is not supported on Windows; supply a custom NativeOAuthCustody implementation with explicit ACL protection",
    );
  }
}

function assertPrivateMetadata(
  stat: fs.Stats,
  isDir: boolean,
  target: string,
): void {
  assertSupportedPlatform();
  if (stat.isSymbolicLink()) {
    throw invalidCredential(
      `OAuth custody path must not be a symlink: ${target}`,
    );
  }
  if (isDir ? !stat.isDirectory() : !stat.isFile()) {
    throw invalidCredential(
      `OAuth custody path has unexpected file type: ${target}`,
    );
  }
  const uid = typeof process.getuid === "function" ? process.getuid() : -1;
  if (uid < 0 || stat.uid !== uid) {
    throw invalidCredential(
      `OAuth custody path must be owned by current user: ${target}`,
    );
  }
  if ((stat.mode & 0o077) !== 0) {
    throw invalidCredential(
      `OAuth custody path must be owner-only (0o700/0o600): ${target}`,
    );
  }
  if (!isDir && stat.nlink !== 1) {
    throw invalidCredential(
      `OAuth custody file must not have hard links: ${target}`,
    );
  }
}

function ensurePrivateDirectory(directory: string): void {
  assertSupportedPlatform();
  if (!path.isAbsolute(directory)) {
    throw new AuthError({
      reason: "InvalidScope",
      message: "OAuth custody directory must be an absolute path",
    });
  }
  fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
  const stat = fs.lstatSync(directory);
  assertPrivateMetadata(stat, true, directory);
}

function writeAtomicPrivateFile(filePath: string, data: Buffer): void {
  assertSupportedPlatform();
  if (data.length > MAX_CREDENTIAL_BYTES) {
    throw invalidCredential("OAuth custody record exceeds maximum size");
  }
  const tmpPath = `${filePath}.${process.pid}.${randomBytes(8).toString("hex")}.tmp`;
  const flags =
    fs.constants.O_WRONLY |
    fs.constants.O_CREAT |
    fs.constants.O_EXCL |
    (fs.constants.O_NOFOLLOW ?? 0);
  const fd = fs.openSync(tmpPath, flags, 0o600);
  try {
    fs.writeFileSync(fd, data);
    fs.fsyncSync(fd);
  } catch (cause) {
    try {
      fs.closeSync(fd);
    } catch {
      // ignore
    }
    try {
      fs.unlinkSync(tmpPath);
    } catch {
      // ignore
    }
    throw cause;
  }
  fs.closeSync(fd);
  fs.renameSync(tmpPath, filePath);
  const dirFd = fs.openSync(path.dirname(filePath), fs.constants.O_RDONLY);
  try {
    fs.fsyncSync(dirFd);
  } finally {
    fs.closeSync(dirFd);
  }
}

type ExclusiveLock = {
  release(): Promise<void>;
};

async function acquireExclusiveLock(
  lockKey: string,
  directory: string,
): Promise<ExclusiveLock> {
  if (activeInProcessLocks.has(lockKey)) {
    throw new AuthError({ reason: "CredentialAlreadyConnected" });
  }
  activeInProcessLocks.add(lockKey);

  const hash = createHash("sha256").update(lockKey).digest("hex").slice(0, 24);
  const sockPath = path.join(directory, `${hash}.sock`);
  if (Buffer.byteLength(sockPath) <= 96) {
    const tryListen = (): Promise<net.Server> =>
      new Promise((resolve, reject) => {
        const server = net.createServer();
        server.once("error", reject);
        server.listen(sockPath, () => {
          server.removeListener("error", reject);
          try {
            fs.chmodSync(sockPath, 0o600);
          } catch {
            // ignore
          }
          resolve(server);
        });
      });
    try {
      const server = await tryListen();
      return {
        async release() {
          await new Promise<void>((resolve) => server.close(() => resolve()));
          try {
            fs.unlinkSync(sockPath);
          } catch {
            // ignore
          }
          activeInProcessLocks.delete(lockKey);
        },
      };
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === "EADDRINUSE") {
        const alive = await new Promise<boolean>((resolve) => {
          const probe = net.createConnection(sockPath);
          probe.once("connect", () => {
            probe.destroy();
            resolve(true);
          });
          probe.once("error", () => {
            probe.destroy();
            resolve(false);
          });
        });
        if (alive) {
          activeInProcessLocks.delete(lockKey);
          throw new AuthError({ reason: "CredentialAlreadyConnected" });
        }
        try {
          fs.unlinkSync(sockPath);
          const server = await tryListen();
          return {
            async release() {
              await new Promise<void>((resolve) =>
                server.close(() => resolve()),
              );
              try {
                fs.unlinkSync(sockPath);
              } catch {
                // ignore
              }
              activeInProcessLocks.delete(lockKey);
            },
          };
        } catch (retryErr) {
          activeInProcessLocks.delete(lockKey);
          const retryCode = (retryErr as NodeJS.ErrnoException).code;
          if (retryCode === "EADDRINUSE") {
            throw new AuthError({ reason: "CredentialAlreadyConnected" });
          }
          throw invalidCredential(
            "Failed to acquire OAuth custody lock",
            retryErr,
          );
        }
      }
      activeInProcessLocks.delete(lockKey);
      throw invalidCredential("Failed to acquire OAuth custody lock", err);
    }
  }

  const lockFile = path.join(directory, `${hash}.lock`);
  const createLock = (): number =>
    fs.openSync(
      lockFile,
      fs.constants.O_WRONLY |
        fs.constants.O_CREAT |
        fs.constants.O_EXCL |
        (fs.constants.O_NOFOLLOW ?? 0),
      0o600,
    );
  let fd: number;
  try {
    fd = createLock();
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "EEXIST") {
      let stale = false;
      try {
        const pid = Number.parseInt(
          fs.readFileSync(lockFile, "utf8").trim(),
          10,
        );
        if (Number.isInteger(pid) && pid > 0) {
          try {
            process.kill(pid, 0);
          } catch (killErr) {
            if ((killErr as NodeJS.ErrnoException).code === "ESRCH") {
              stale = true;
            }
          }
        }
      } catch {
        // ignore
      }
      if (!stale) {
        activeInProcessLocks.delete(lockKey);
        throw new AuthError({ reason: "CredentialAlreadyConnected" });
      }
      try {
        fs.unlinkSync(lockFile);
        fd = createLock();
      } catch {
        activeInProcessLocks.delete(lockKey);
        throw new AuthError({ reason: "CredentialAlreadyConnected" });
      }
    } else {
      activeInProcessLocks.delete(lockKey);
      throw invalidCredential("Failed to acquire OAuth custody lock", err);
    }
  }
  fs.writeFileSync(fd, `${process.pid}\n`);
  fs.closeSync(fd);
  return {
    async release() {
      try {
        fs.unlinkSync(lockFile);
      } catch {
        // ignore
      }
      activeInProcessLocks.delete(lockKey);
    },
  };
}

/**
 * Persistent owner-only disk custody for native OAuth credentials (Unix).
 * Holds an exclusive cross-process lock, durably fences spent refresh tokens
 * before network exchanges, and never exposes private signing material.
 */
export class FileNativeOAuthCustody implements NativeOAuthCustody {
  readonly #directory: string;

  /** Create a persistent custody store rooted at an absolute owner-only directory. */
  constructor(options: FileNativeOAuthCustodyOptions) {
    if (
      typeof options === "object" &&
      options !== null &&
      "backend" in options &&
      (options as Readonly<Record<string, unknown>>)["backend"] !== undefined
    ) {
      throw new AuthError({
        reason: "InvalidScope",
        message:
          "FileNativeOAuthCustody does not support OS keychain backends; supply a custom NativeOAuthCustody implementation instead",
      });
    }
    if (!path.isAbsolute(options.directory)) {
      throw new AuthError({
        reason: "InvalidScope",
        message: "FileNativeOAuthCustody directory must be an absolute path",
      });
    }
    this.#directory = options.directory;
  }

  /**
   * Resolve the default per-user state directory for `appName` (`$XDG_STATE_HOME`
   * on Linux, `~/Library/Application Support` on macOS).
   */
  static defaultDirectory(appName: string): string {
    const clean = appName.trim();
    if (!clean || /[/\\]/.test(clean) || clean === "." || clean === "..") {
      throw new AuthError({
        reason: "InvalidScope",
        message: "appName must be a single path segment",
      });
    }
    if (process.platform === "darwin") {
      return path.join(
        os.homedir(),
        "Library",
        "Application Support",
        clean,
        "oauth",
      );
    }
    const xdg =
      process.env["XDG_STATE_HOME"] ||
      path.join(os.homedir(), ".local", "state");
    return path.join(xdg, clean, "oauth");
  }

  /** Acquire an exclusive cross-process lease for `scope`, restoring any persisted trust and grant. */
  async acquire(
    scope: NativeCredentialScope,
    initialTrust: RuntimeAuthorizationTrust,
    signal?: AbortSignal,
  ): Promise<NativeOAuthCustodyLease> {
    assertSupportedPlatform();
    signal?.throwIfAborted();
    validateNativeScope(scope);
    ensurePrivateDirectory(this.#directory);

    const canonicalScope = JSON.stringify({
      issuer: scope.issuer,
      instanceId: scope.instanceId,
      account: scope.account,
      clientId: scope.clientId,
      credentialHandle: scope.credentialHandle,
    });
    const slotId = base64urlEncode(
      await sha256(new TextEncoder().encode(canonicalScope)),
    );
    const realDir = fs.realpathSync(this.#directory);
    const lock = await acquireExclusiveLock(`${realDir}:${slotId}`, realDir);

    try {
      signal?.throwIfAborted();
      const recordPath = path.join(realDir, `${slotId}.json`);
      let record: StoredRecord;

      if (fs.existsSync(recordPath)) {
        const stat = fs.lstatSync(recordPath);
        assertPrivateMetadata(stat, false, recordPath);
        if (stat.size > MAX_CREDENTIAL_BYTES) {
          throw invalidCredential("OAuth custody record exceeds maximum size");
        }
        const raw = fs.readFileSync(recordPath, "utf8");
        record = storedRecordSchema.parse(JSON.parse(raw));
        if (
          record.scope.issuer !== scope.issuer ||
          record.scope.instanceId !== scope.instanceId ||
          record.scope.account !== scope.account ||
          record.scope.clientId !== scope.clientId ||
          record.scope.credentialHandle !== scope.credentialHandle
        ) {
          throw invalidCredential("OAuth custody scope mismatch");
        }
        await validateNativeTrust(scope, record.trust);
      } else {
        await validateNativeTrust(scope, initialTrust);
        const { privateKey, publicKey } = generateKeyPairSync("ec", {
          namedCurve: "P-256",
        });
        const privateKeyJwk = privateKey.export({ format: "jwk" }) as Record<
          string,
          unknown
        >;
        const pub = publicKey.export({ format: "jwk" }) as {
          kty: "EC";
          crv: "P-256";
          x: string;
          y: string;
        };
        record = {
          version: 1,
          scope: { ...scope },
          publicJwk: { kty: "EC", crv: "P-256", x: pub.x, y: pub.y },
          trust: structuredClone(initialTrust),
          spent: false,
          secret: { privateKeyJwk },
        };
        writeAtomicPrivateFile(
          recordPath,
          Buffer.from(JSON.stringify(record), "utf8"),
        );
      }

      const signingKey = createPrivateKey({
        key: record.secret.privateKeyJwk,
        format: "jwk",
      });
      return new FileNativeOAuthLease(lock, recordPath, record, signingKey);
    } catch (err) {
      await lock.release();
      throw err;
    }
  }
}

class FileNativeOAuthLease implements NativeOAuthCustodyLease {
  readonly scope: NativeCredentialScope;
  readonly #lock: ExclusiveLock;
  readonly #recordPath: string;
  #record: StoredRecord;
  readonly #signingKey: KeyObject;
  #closed = false;

  constructor(
    lock: ExclusiveLock,
    recordPath: string,
    record: StoredRecord,
    signingKey: KeyObject,
  ) {
    this.scope = Object.freeze({ ...record.scope });
    this.#lock = lock;
    this.#recordPath = recordPath;
    this.#record = record;
    this.#signingKey = signingKey;
  }

  get trust(): RuntimeAuthorizationTrust {
    this.#assertOpen();
    return structuredClone(this.#record.trust);
  }

  get publicJwk(): Readonly<webcrypto.JsonWebKey> {
    this.#assertOpen();
    return { ...this.#record.publicJwk };
  }

  get refreshAvailable(): boolean {
    this.#assertOpen();
    return this.#record.secret.grant !== undefined && !this.#record.spent;
  }

  get principalId(): string | undefined {
    this.#assertOpen();
    return this.#record.secret.grant?.principalId;
  }

  async sign(input: Uint8Array<ArrayBuffer>): Promise<ArrayBuffer> {
    this.#assertOpen();
    const sig = cryptoSign("sha256", input, {
      key: this.#signingKey,
      dsaEncoding: "ieee-p1363",
    });
    const out = new Uint8Array(sig.byteLength);
    out.set(sig);
    return out.buffer;
  }

  async beginRotation(): Promise<string> {
    this.#assertOpen();
    if (!this.#record.secret.grant || this.#record.spent) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
    this.#record.spent = true;
    this.#flush();
    return this.#record.secret.grant.refreshToken;
  }

  async abandonRotation(): Promise<void> {
    this.#assertOpen();
    if (!this.#record.secret.grant || !this.#record.spent) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
    this.#record.spent = false;
    try {
      this.#flush();
    } catch (err) {
      this.#record.spent = true;
      throw err;
    }
  }

  async retainRotatedToken(refreshToken: string): Promise<void> {
    this.#assertOpen();
    if (!this.#record.secret.grant) return;
    if (
      !this.#record.spent ||
      this.#record.secret.grant.refreshToken === refreshToken
    ) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
    const previous = this.#record.secret.grant;
    const nextSecret: SecretPayload = {
      ...this.#record.secret,
      grant: grantSchema.parse({ ...previous, refreshToken }),
    };
    const previousSecret = this.#record.secret;
    this.#record.secret = nextSecret;
    this.#record.spent = false;
    try {
      this.#flush();
    } catch (err) {
      this.#record.secret = previousSecret;
      this.#record.spent = true;
      throw err;
    }
  }

  async install(grant: NativeOAuthGrant): Promise<void> {
    this.#assertOpen();
    const selected = grantSchema.parse(grant);
    if (
      this.#record.secret.grant &&
      this.#record.secret.grant.principalId !== selected.principalId
    ) {
      throw new AuthError({ reason: "InvalidCredential" });
    }
    const previousSecret = this.#record.secret;
    const previousSpent = this.#record.spent;
    this.#record.secret = { ...this.#record.secret, grant: selected };
    this.#record.spent = false;
    try {
      this.#flush();
    } catch (err) {
      this.#record.secret = previousSecret;
      this.#record.spent = previousSpent;
      throw err;
    }
  }

  async retainTrust(trust: RuntimeAuthorizationTrust): Promise<void> {
    this.#assertOpen();
    await validateNativeTrust(this.scope, trust, this.#record.trust);
    this.#assertOpen();
    const previous = this.#record.trust;
    this.#record.trust = structuredClone(trust);
    try {
      this.#flush();
    } catch (err) {
      this.#record.trust = previous;
      throw err;
    }
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#lock.release();
  }

  #flush(): void {
    writeAtomicPrivateFile(
      this.#recordPath,
      Buffer.from(JSON.stringify(this.#record), "utf8"),
    );
  }

  #assertOpen(): void {
    if (this.#closed) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
  }
}
