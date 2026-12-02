import { execFileSync } from "node:child_process";
import {
  createCipheriv,
  createDecipheriv,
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

/** Storage backend mode for persistent native OAuth custody. */
export type FileNativeOAuthCustodyBackend = "file" | "keychain" | "auto";

/** Options for {@link FileNativeOAuthCustody} and {@link KeychainNativeOAuthCustody}. */
export type FileNativeOAuthCustodyOptions = Readonly<{
  /**
   * Absolute directory where owner-only (`0o700`) credential files and locks
   * are persisted. Use {@link FileNativeOAuthCustody.defaultDirectory} for an
   * XDG/platform state directory.
   */
  directory: string;
  /**
   * Storage backend for secret material:
   * - `"file"` (default): owner-only `0o600` files in `directory`.
   * - `"keychain"`: wraps the private key and refresh grant with an AES-256-GCM
   *   key stored in the OS keychain (`security` on macOS, `secret-tool` on Linux);
   *   fails if the OS keychain is unavailable.
   * - `"auto"`: uses the OS keychain when available, falling back to `"file"` for
   *   newly created credentials when no keychain CLI is installed.
   */
  backend?: FileNativeOAuthCustodyBackend;
  /** Keychain service name used when `backend` is `"keychain"` or `"auto"`. */
  keychainService?: string;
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
    state: z.enum(["active", "retiring", "retired"]),
  }),
  rotationSequence: z.string().regex(/^(0|[1-9][0-9]*)$/),
});

const secretPayloadSchema = z.object({
  privateKeyJwk: z.record(z.string(), z.unknown()),
  grant: grantSchema.optional(),
});

const sealedPayloadSchema = z.object({
  version: z.literal(1),
  nonce: z.string().min(1),
  tag: z.string().min(1),
  ciphertext: z.string().min(1),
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
  secret: secretPayloadSchema.optional(),
  sealedSecret: sealedPayloadSchema.optional(),
});

type StoredRecord = z.infer<typeof storedRecordSchema>;
type SecretPayload = z.infer<typeof secretPayloadSchema>;

const MAX_CREDENTIAL_BYTES = 64 * 1024;
const activeInProcessLocks = new Set<string>();

function invalidCredential(message: string, cause?: unknown): AuthError {
  return new AuthError({ reason: "InvalidCredential", message, cause });
}

function assertPrivateMetadata(
  stat: fs.Stats,
  isDir: boolean,
  target: string,
): void {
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
  if (process.platform !== "win32") {
    const uid = typeof process.getuid === "function" ? process.getuid() : -1;
    if (uid >= 0 && stat.uid !== uid) {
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
}

function ensurePrivateDirectory(directory: string): void {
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
  if (process.platform !== "win32") {
    try {
      const dirFd = fs.openSync(path.dirname(filePath), fs.constants.O_RDONLY);
      try {
        fs.fsyncSync(dirFd);
      } finally {
        fs.closeSync(dirFd);
      }
    } catch {
      // Some filesystems do not support fsync on directories.
    }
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
  if (process.platform === "win32") {
    const pipePath = `\\\\.\\pipe\\trellis-oauth-${hash}`;
    const server = net.createServer();
    try {
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(pipePath, () => {
          server.removeListener("error", reject);
          resolve();
        });
      });
    } catch (err) {
      activeInProcessLocks.delete(lockKey);
      const code = (err as NodeJS.ErrnoException).code;
      if (code === "EADDRINUSE" || code === "EACCES") {
        throw new AuthError({ reason: "CredentialAlreadyConnected" });
      }
      throw invalidCredential("Failed to acquire OAuth custody lock", err);
    }
    return {
      async release() {
        await new Promise<void>((resolve) => server.close(() => resolve()));
        activeInProcessLocks.delete(lockKey);
      },
    };
  }

  // Unix: bind a short domain socket path (sun_path <= 104 bytes) in directory
  // if short enough, otherwise use an exclusive PID lockfile in directory.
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
        // Probe whether a live holder is listening; if ECONNREFUSED, socket is stale.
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

  // Fallback for very long directory paths (> 96 bytes): exclusive PID lockfile.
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

function loadOrCreateKeychainKey(
  service: string,
  account: string,
  createIfMissing: boolean,
): Buffer | undefined {
  if (process.platform === "darwin") {
    try {
      const existing = execFileSync(
        "security",
        ["find-generic-password", "-s", service, "-a", account, "-w"],
        { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] },
      ).trim();
      const key = Buffer.from(existing, "base64url");
      if (key.length === 32) return key;
    } catch {
      if (!createIfMissing) return undefined;
    }
    if (!createIfMissing) return undefined;
    const fresh = randomBytes(32);
    execFileSync(
      "security",
      [
        "add-generic-password",
        "-U",
        "-s",
        service,
        "-a",
        account,
        "-w",
        fresh.toString("base64url"),
      ],
      { stdio: ["ignore", "ignore", "ignore"] },
    );
    return fresh;
  }
  if (process.platform === "linux") {
    try {
      const existing = execFileSync(
        "secret-tool",
        ["lookup", "service", service, "account", account],
        { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] },
      ).trim();
      const key = Buffer.from(existing, "base64url");
      if (key.length === 32) return key;
    } catch {
      if (!createIfMissing) return undefined;
    }
    if (!createIfMissing) return undefined;
    const fresh = randomBytes(32);
    execFileSync(
      "secret-tool",
      ["store", `--label=${service}`, "service", service, "account", account],
      {
        input: fresh.toString("base64url"),
        stdio: ["pipe", "ignore", "ignore"],
      },
    );
    return fresh;
  }
  return undefined;
}

function sealSecret(key: Buffer, aad: string, payload: SecretPayload) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, nonce);
  cipher.setAAD(Buffer.from(aad, "utf8"));
  const encrypted = Buffer.concat([
    cipher.update(JSON.stringify(payload), "utf8"),
    cipher.final(),
  ]);
  return {
    version: 1 as const,
    nonce: nonce.toString("base64url"),
    tag: cipher.getAuthTag().toString("base64url"),
    ciphertext: encrypted.toString("base64url"),
  };
}

function unsealSecret(
  key: Buffer,
  aad: string,
  sealed: z.infer<typeof sealedPayloadSchema>,
): SecretPayload {
  const decipher = createDecipheriv(
    "aes-256-gcm",
    key,
    Buffer.from(sealed.nonce, "base64url"),
  );
  decipher.setAAD(Buffer.from(aad, "utf8"));
  decipher.setAuthTag(Buffer.from(sealed.tag, "base64url"));
  const decrypted = Buffer.concat([
    decipher.update(Buffer.from(sealed.ciphertext, "base64url")),
    decipher.final(),
  ]);
  return secretPayloadSchema.parse(JSON.parse(decrypted.toString("utf8")));
}

/**
 * Persistent owner-only disk (and optional OS keychain) custody for native
 * OAuth credentials. Holds an exclusive cross-process lock, durably fences
 * spent refresh tokens before network exchanges, and never exposes private
 * signing material.
 */
export class FileNativeOAuthCustody implements NativeOAuthCustody {
  readonly #directory: string;
  readonly #backend: FileNativeOAuthCustodyBackend;
  readonly #keychainService: string;

  /** Create a persistent custody store rooted at an absolute owner-only directory. */
  constructor(options: FileNativeOAuthCustodyOptions) {
    if (!path.isAbsolute(options.directory)) {
      throw new AuthError({
        reason: "InvalidScope",
        message: "FileNativeOAuthCustody directory must be an absolute path",
      });
    }
    this.#directory = options.directory;
    this.#backend = options.backend ?? "file";
    this.#keychainService = options.keychainService ?? "trellis-native-oauth";
  }

  /**
   * Resolve the default per-user state directory for `appName` (`$XDG_STATE_HOME`
   * on Linux, `~/Library/Application Support` on macOS, `%LOCALAPPDATA%` on Windows).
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
    if (process.platform === "win32") {
      const local =
        process.env["LOCALAPPDATA"] ||
        path.join(os.homedir(), "AppData", "Local");
      return path.join(local, clean, "oauth");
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
      let secret: SecretPayload;
      let wrappingKey: Buffer | undefined;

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
        if (record.sealedSecret) {
          wrappingKey = loadOrCreateKeychainKey(
            this.#keychainService,
            slotId,
            false,
          );
          if (!wrappingKey) {
            throw invalidCredential(
              "OS keychain key unavailable for sealed OAuth custody record",
            );
          }
          secret = unsealSecret(
            wrappingKey,
            canonicalScope,
            record.sealedSecret,
          );
        } else if (record.secret) {
          if (this.#backend === "keychain") {
            throw invalidCredential(
              "Unsealed file custody record cannot be opened with backend 'keychain'",
            );
          }
          secret = record.secret;
        } else {
          throw invalidCredential(
            "OAuth custody record is missing key material",
          );
        }
      } else {
        await validateNativeTrust(scope, initialTrust);
        if (this.#backend === "keychain" || this.#backend === "auto") {
          try {
            wrappingKey = loadOrCreateKeychainKey(
              this.#keychainService,
              slotId,
              true,
            );
          } catch (cause) {
            if (this.#backend === "keychain") {
              throw invalidCredential(
                "OS keychain unavailable for OAuth custody",
                cause,
              );
            }
          }
          if (this.#backend === "keychain" && !wrappingKey) {
            throw invalidCredential(
              "OS keychain unavailable for OAuth custody",
            );
          }
        }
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
        secret = { privateKeyJwk };
        record = {
          version: 1,
          scope: { ...scope },
          publicJwk: { kty: "EC", crv: "P-256", x: pub.x, y: pub.y },
          trust: structuredClone(initialTrust),
          spent: false,
          ...(wrappingKey
            ? { sealedSecret: sealSecret(wrappingKey, canonicalScope, secret) }
            : { secret }),
        };
        writeAtomicPrivateFile(
          recordPath,
          Buffer.from(JSON.stringify(record), "utf8"),
        );
      }

      const signingKey = createPrivateKey({
        key: secret.privateKeyJwk as webcrypto.JsonWebKey,
        format: "jwk",
      });
      return new FileNativeOAuthLease(
        lock,
        recordPath,
        canonicalScope,
        record,
        secret,
        signingKey,
        wrappingKey,
      );
    } catch (err) {
      await lock.release();
      throw err;
    }
  }
}

/**
 * Convenience persistent custody that requires OS keychain sealing (`backend: "keychain"`).
 * Fails closed if the platform keychain CLI (`security` on macOS, `secret-tool` on Linux)
 * is unavailable.
 */
export class KeychainNativeOAuthCustody extends FileNativeOAuthCustody {
  constructor(options: Omit<FileNativeOAuthCustodyOptions, "backend">) {
    super({ ...options, backend: "keychain" });
  }
}

class FileNativeOAuthLease implements NativeOAuthCustodyLease {
  readonly scope: NativeCredentialScope;
  readonly #lock: ExclusiveLock;
  readonly #recordPath: string;
  readonly #aad: string;
  #record: StoredRecord;
  #secret: SecretPayload;
  readonly #signingKey: KeyObject;
  readonly #wrappingKey: Buffer | undefined;
  #closed = false;

  constructor(
    lock: ExclusiveLock,
    recordPath: string,
    aad: string,
    record: StoredRecord,
    secret: SecretPayload,
    signingKey: KeyObject,
    wrappingKey: Buffer | undefined,
  ) {
    this.scope = Object.freeze({ ...record.scope });
    this.#lock = lock;
    this.#recordPath = recordPath;
    this.#aad = aad;
    this.#record = record;
    this.#secret = secret;
    this.#signingKey = signingKey;
    this.#wrappingKey = wrappingKey;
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
    return this.#secret.grant !== undefined && !this.#record.spent;
  }

  get principalId(): string | undefined {
    this.#assertOpen();
    return this.#secret.grant?.principalId;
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
    if (!this.#secret.grant || this.#record.spent) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
    this.#record.spent = true;
    this.#flush();
    return this.#secret.grant.refreshToken;
  }

  async abandonRotation(): Promise<void> {
    this.#assertOpen();
    if (!this.#secret.grant || !this.#record.spent) {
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
    if (!this.#secret.grant) return;
    if (
      !this.#record.spent ||
      this.#secret.grant.refreshToken === refreshToken
    ) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
    const previous = this.#secret.grant;
    this.#secret = {
      ...this.#secret,
      grant: grantSchema.parse({ ...previous, refreshToken }),
    };
    this.#record.spent = false;
    try {
      this.#flush();
    } catch (err) {
      this.#secret = { ...this.#secret, grant: previous };
      this.#record.spent = true;
      throw err;
    }
  }

  async install(grant: NativeOAuthGrant): Promise<void> {
    this.#assertOpen();
    const selected = grantSchema.parse(grant);
    if (
      this.#secret.grant &&
      this.#secret.grant.principalId !== selected.principalId
    ) {
      throw new AuthError({ reason: "InvalidCredential" });
    }
    const previousGrant = this.#secret.grant;
    const previousSpent = this.#record.spent;
    this.#secret = { ...this.#secret, grant: selected };
    this.#record.spent = false;
    try {
      this.#flush();
    } catch (err) {
      this.#secret = { ...this.#secret, grant: previousGrant };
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
    const persisted: StoredRecord = {
      version: 1,
      scope: this.#record.scope,
      publicJwk: this.#record.publicJwk,
      trust: this.#record.trust,
      spent: this.#record.spent,
      ...(this.#wrappingKey
        ? {
            sealedSecret: sealSecret(
              this.#wrappingKey,
              this.#aad,
              this.#secret,
            ),
          }
        : { secret: this.#secret }),
    };
    writeAtomicPrivateFile(
      this.#recordPath,
      Buffer.from(JSON.stringify(persisted), "utf8"),
    );
  }

  #assertOpen(): void {
    if (this.#closed) {
      throw new AuthError({ reason: "OAuthRecoveryRequired" });
    }
  }
}
