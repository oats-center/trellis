import { type ChildProcess, execFile, spawn } from "node:child_process";
import { openSync, closeSync } from "node:fs";
import * as fs from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { extract } from "tar";
import { ulid } from "ulid";
import { z } from "zod";
import {
  nativeTarget,
  trellisTestCacheDir,
  verifyNativeArchive,
} from "./native_distribution.ts";
import type { ReservedPort } from "./ports.ts";
import rawPostgresBinaries from "./postgres-binaries.json" with { type: "json" };

const execFileAsync = promisify(execFile);

const postgresPinsSchema = z.object({
  default_version: z.string(),
  versions: z.record(
    z.string(),
    z.object({
      sha256: z.record(z.string(), z.string()),
    }),
  ),
});

const REQUIRED_BINARIES = [
  "bin/postgres",
  "bin/initdb",
  "bin/pg_isready",
  "bin/createdb",
] as const;

/** Handle for a managed local PostgreSQL instance owned by a test runtime. */
export type ManagedPostgresHandle = {
  /** Connection URL for the `trellis` database on loopback. */
  readonly url: string;
  /** Reserved loopback TCP port PostgreSQL is listening on. */
  readonly port: number;
  /** Stops PostgreSQL cleanly and releases its reserved port. */
  stop(timeoutMs?: number): Promise<void>;
};

async function isExecutableFile(path: string): Promise<boolean> {
  try {
    const info = await fs.stat(path);
    return info.isFile() && (info.mode & 0o111) !== 0;
  } catch {
    return false;
  }
}

async function validatePostgresDir(dir: string): Promise<string> {
  const canonical = await fs.realpath(dir);
  for (const binary of REQUIRED_BINARIES) {
    const full = join(canonical, binary);
    if (!(await isExecutableFile(full))) {
      throw new Error(
        `PostgreSQL directory ${canonical} is missing executable ${binary}`,
      );
    }
  }
  return canonical;
}

async function matchesPostgresCache(
  dir: string,
  expectedSha: string,
): Promise<string | undefined> {
  try {
    const recorded = (
      await fs.readFile(join(dir, ".trellis-postgres-sha256"), "utf8")
    ).trim();
    if (recorded.toLowerCase() !== expectedSha.toLowerCase()) {
      return undefined;
    }
    return await validatePostgresDir(dir);
  } catch {
    return undefined;
  }
}

async function findExtractedPostgresRoot(
  dir: string,
): Promise<string | undefined> {
  if (await isExecutableFile(join(dir, "bin/postgres"))) {
    return dir;
  }
  const entries = await fs.readdir(dir, { withFileTypes: true });
  for (const entry of entries) {
    if (!entry.isDirectory()) continue;
    const candidate = join(dir, entry.name);
    if (await isExecutableFile(join(candidate, "bin/postgres"))) {
      return candidate;
    }
  }
  return undefined;
}

/**
 * Resolves the PostgreSQL distribution root from `TRELLIS_TEST_POSTGRES_DIR`,
 * an existing verified cache, or a SHA-256-verified pinned download.
 */
export async function resolvePostgresDistribution(): Promise<string> {
  const configured = process.env.TRELLIS_TEST_POSTGRES_DIR;
  if (configured && configured.length > 0) {
    return await validatePostgresDir(configured);
  }

  const pins = postgresPinsSchema.parse(rawPostgresBinaries);
  const requested = process.env.TRELLIS_TEST_POSTGRES_VERSION?.trim();
  const version =
    requested && requested.length > 0 ? requested : pins.default_version;
  const versionPin = pins.versions[version];
  if (!versionPin) {
    throw new Error(`PostgreSQL version ${version} is not pinned`);
  }
  const target = nativeTarget(process.platform, process.arch);
  const expected = versionPin.sha256[target];
  if (!expected) {
    throw new Error(`No PostgreSQL ${version} pin for ${target}`);
  }

  const pgCache = join(trellisTestCacheDir(), "postgres");
  const installDir = join(pgCache, `${version}-${target}`);
  const cached = await matchesPostgresCache(installDir, expected);
  if (cached) return cached;

  const sharedRoots: string[] = [];
  if (process.env.TRELLIS_CACHE_DIR) {
    sharedRoots.push(join(process.env.TRELLIS_CACHE_DIR, "postgres"));
  }
  if (process.env.XDG_CACHE_HOME) {
    sharedRoots.push(join(process.env.XDG_CACHE_HOME, "trellis", "postgres"));
  }
  if (process.env.HOME) {
    sharedRoots.push(join(process.env.HOME, ".cache", "trellis", "postgres"));
  }
  for (const root of sharedRoots) {
    for (const candidate of [
      join(root, version),
      join(root, `postgresql-${version}-${target}`),
      join(root, `${version}-${target}`),
    ]) {
      const hit = await matchesPostgresCache(candidate, expected);
      if (hit) return hit;
    }
  }

  await fs.mkdir(pgCache, { recursive: true, mode: 0o700 });
  const url = `https://github.com/theseus-rs/postgresql-binaries/releases/download/${version}/postgresql-${version}-${target}.tar.gz`;
  const response = await fetch(url, { signal: AbortSignal.timeout(300_000) });
  if (!response.ok) {
    throw new Error(
      `PostgreSQL ${version} download failed (${response.status}): ${url}`,
    );
  }
  const archiveBytes = new Uint8Array(await response.arrayBuffer());
  await verifyNativeArchive(archiveBytes, expected);

  const staging = await fs.mkdtemp(join(pgCache, ".postgres-"));
  let quarantine: string | undefined;
  try {
    const archivePath = join(staging, "archive.tar.gz");
    const extractDir = join(staging, "extract");
    await fs.mkdir(extractDir, { mode: 0o700 });
    await fs.writeFile(archivePath, archiveBytes, { mode: 0o600 });
    await extract({ file: archivePath, cwd: extractDir });
    const extractedRoot = await findExtractedPostgresRoot(extractDir);
    if (!extractedRoot) {
      throw new Error("PostgreSQL archive is missing bin/postgres");
    }
    await fs.writeFile(
      join(extractedRoot, ".trellis-postgres-sha256"),
      `${expected}\n`,
      { mode: 0o600 },
    );
    try {
      await fs.rename(extractedRoot, installDir);
    } catch (error) {
      const winner = await matchesPostgresCache(installDir, expected);
      if (!winner) {
        quarantine = join(pgCache, `.corrupt-${ulid()}`);
        await fs.rename(installDir, quarantine).catch(() => undefined);
        await fs.rename(extractedRoot, installDir).catch(() => {
          throw error;
        });
      }
    }
    return await validatePostgresDir(installDir);
  } finally {
    await fs
      .rm(staging, { recursive: true, force: true })
      .catch(() => undefined);
    if (quarantine) {
      await fs
        .rm(quarantine, { recursive: true, force: true })
        .catch(() => undefined);
    }
  }
}

function postgresEnv(
  postgresDir: string,
  baseEnv: Record<string, string>,
): Record<string, string> {
  const env: Record<string, string> = { ...baseEnv };
  const libDir = join(postgresDir, "lib");
  const key =
    process.platform === "darwin" ? "DYLD_LIBRARY_PATH" : "LD_LIBRARY_PATH";
  env[key] = env[key] ? `${libDir}:${env[key]}` : libDir;
  return env;
}

/**
 * Initializes PGDATA in `<workdir>/postgres`, starts PostgreSQL on `portLease`,
 * waits for `pg_isready`, and creates the `trellis` database.
 */
export async function startManagedPostgres(args: {
  workdir: string;
  portLease: ReservedPort;
  environment: Record<string, string>;
  startupTimeoutMs: number;
}): Promise<ManagedPostgresHandle> {
  const postgresDir = await resolvePostgresDistribution();
  const pgdata = join(args.workdir, "postgres");
  const logsDir = join(args.workdir, "logs");
  await fs.mkdir(pgdata, { recursive: true, mode: 0o700 });
  await fs.mkdir(logsDir, { recursive: true, mode: 0o700 });
  const env = postgresEnv(postgresDir, args.environment);
  const port = args.portLease.port;
  const portStr = String(port);

  await execFileAsync(
    join(postgresDir, "bin/initdb"),
    [
      "-D",
      pgdata,
      "-U",
      "trellis",
      "--auth=trust",
      "--encoding=UTF8",
      "--locale=C",
      "--no-instructions",
      "--no-sync",
      "--wal-segsize=1",
      "-c",
      "dynamic_shared_memory_type=mmap",
    ],
    { env, timeout: args.startupTimeoutMs },
  );

  await fs.writeFile(
    join(pgdata, "postgresql.auto.conf"),
    [
      "listen_addresses = '127.0.0.1'",
      `port = ${port}`,
      "unix_socket_directories = ''",
      "max_connections = 80",
      "dynamic_shared_memory_type = mmap",
      "shared_buffers = '16MB'",
      "work_mem = '2MB'",
      "maintenance_work_mem = '16MB'",
      "min_wal_size = '4MB'",
      "max_wal_size = '128MB'",
      "checkpoint_timeout = '1h'",
      "autovacuum = off",
      "wal_level = minimal",
      "max_wal_senders = 0",
      "fsync = off",
      "synchronous_commit = off",
      "full_page_writes = off",
      "logging_collector = off",
      "",
    ].join("\n"),
    { mode: 0o600 },
  );

  await args.portLease.releaseForSpawn();

  const logPath = join(logsDir, "postgres.log");
  const logFd = openSync(logPath, "a", 0o600);
  let child: ChildProcess;
  try {
    child = spawn(join(postgresDir, "bin/postgres"), ["-D", pgdata], {
      env,
      stdio: ["ignore", logFd, logFd],
    });
  } finally {
    closeSync(logFd);
  }

  let exited = false;
  let exitCode: number | null = null;
  let exitSignal: NodeJS.Signals | null = null;
  const exitPromise = new Promise<void>((resolve) => {
    child.once("exit", (code, signal) => {
      exited = true;
      exitCode = code;
      exitSignal = signal;
      resolve();
    });
  });

  let stopped = false;
  const stop = async (timeoutMs = 15_000): Promise<void> => {
    if (stopped) return;
    stopped = true;
    try {
      if (!exited && child.pid !== undefined) {
        child.kill("SIGINT");
        const deadline = Date.now() + timeoutMs;
        while (!exited && Date.now() < deadline) {
          await Promise.race([exitPromise, sleep(50)]);
        }
        if (!exited) {
          child.kill("SIGKILL");
          await Promise.race([exitPromise, sleep(5_000)]);
        }
      }
    } finally {
      await args.portLease.release();
    }
  };

  try {
    const deadline = Date.now() + Math.min(args.startupTimeoutMs, 30_000);
    let ready = false;
    while (Date.now() < deadline) {
      if (exited) {
        const log = await fs
          .readFile(logPath, "utf8")
          .catch(() => "")
          .then((text) => text.slice(-4096));
        throw new Error(
          `PostgreSQL exited before readiness (code=${exitCode}, signal=${exitSignal}): ${log}`,
        );
      }
      try {
        await execFileAsync(
          join(postgresDir, "bin/pg_isready"),
          ["-h", "127.0.0.1", "-p", portStr, "-U", "trellis", "-q"],
          { env, timeout: 5_000 },
        );
        ready = true;
        break;
      } catch {
        await sleep(50);
      }
    }
    if (!ready) {
      const log = await fs
        .readFile(logPath, "utf8")
        .catch(() => "")
        .then((text) => text.slice(-4096));
      throw new Error(
        `PostgreSQL did not become ready on 127.0.0.1:${port}: ${log}`,
      );
    }

    await execFileAsync(
      join(postgresDir, "bin/createdb"),
      ["-h", "127.0.0.1", "-p", portStr, "-U", "trellis", "trellis"],
      { env, timeout: args.startupTimeoutMs },
    );

    return {
      url: `postgres://trellis@127.0.0.1:${port}/trellis`,
      port,
      stop,
    };
  } catch (error) {
    await stop().catch(() => undefined);
    throw error;
  }
}

/**
 * Executes one or more SQL statements against `postgresUrl` using the pinned
 * PostgreSQL distribution's `psql` binary.
 */
export async function execPostgresSql(
  postgresUrl: string,
  sql: string,
): Promise<void> {
  const postgresDir = await resolvePostgresDistribution();
  const env = postgresEnv(postgresDir, process.env as Record<string, string>);
  await execFileAsync(
    join(postgresDir, "bin/psql"),
    [
      "--no-psqlrc",
      "-X",
      "-v",
      "ON_ERROR_STOP=1",
      "-qAt",
      "-d",
      postgresUrl,
      "-c",
      sql,
    ],
    { env, timeout: 30_000 },
  );
}

/**
 * Executes a `SELECT` query against `postgresUrl` and returns its rows parsed
 * from PostgreSQL `json_agg(row_to_json(...))`.
 */
export async function queryPostgresJson<T>(
  postgresUrl: string,
  query: string,
): Promise<T[]> {
  const postgresDir = await resolvePostgresDistribution();
  const env = postgresEnv(postgresDir, process.env as Record<string, string>);
  const wrapped = `SELECT coalesce(json_agg(row_to_json(t)), '[]'::json)::text FROM (${query}) t`;
  const { stdout } = await execFileAsync(
    join(postgresDir, "bin/psql"),
    [
      "--no-psqlrc",
      "-X",
      "-v",
      "ON_ERROR_STOP=1",
      "-qAt",
      "-d",
      postgresUrl,
      "-c",
      wrapped,
    ],
    { env, timeout: 30_000, maxBuffer: 16 * 1024 * 1024 },
  );
  const trimmed = stdout.trim();
  return trimmed.length === 0 ? [] : (JSON.parse(trimmed) as T[]);
}
