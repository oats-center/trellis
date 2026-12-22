// Disposable loopback testkit only. One group of signed publications is a
// simulated day. Keep all real message, signature and projection timestamps.
import { jetstreamManager } from "@nats-io/jetstream";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { appendFileSync, writeFileSync } from "node:fs";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import {
  apis,
  apps,
  participants,
} from "../../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "../../../ts/integration/_support/runtime.ts";
import { apps as studyApps } from "./retention/generated/index.js";
import {
  execPostgresSql,
  queryPostgresJson,
} from "../../../ts/packages/trellis-testkit/src/postgres.ts";

const [file, mode, perDay, days, driver = "target/debug/survey-retention"] =
  process.argv.slice(2);
const daily = Number(perDay),
  duration = Number(days);
assert(["auto", "weekly", "off", "calendar"].includes(mode));
assert(Number.isSafeInteger(daily) && daily >= 100 && daily % 10 === 0);
assert(Number.isSafeInteger(duration) && duration >= 90);
writeFileSync(file, "", { flag: "wx" });
const run = promisify(execFile);
await withTrellisRuntime(async (runtime) => {
  const db = runtime.postgresUrl;
  const sql = (statement) => execPostgresSql(db, statement);
  const rows = (statement) => queryPostgresJson(db, statement);

  const subject =
    apis.RuntimeTrellisEventsV1.API.actions["event:Alpha"].subject;
  if (mode === "auto") {
    await sql("ALTER SYSTEM SET autovacuum_naptime = '1s'");
    await sql("ALTER SYSTEM SET autovacuum = on");
    await sql("SELECT pg_reload_conf()");
  }
  await runtime.waitFor(
    async () =>
      (await rows("SELECT current_setting('autovacuum') AS enabled"))[0]
        .enabled === (mode === "auto" ? "on" : "off"),
  );
  if (mode !== "calendar") {
    await sql("CREATE EXTENSION pg_stat_statements");
    await sql(
      "CREATE TABLE retention_cohorts (day integer PRIMARY KEY, tenant_id text, first_ns bigint, last_ns bigint)",
    );
  }
  await runtime.registerService({
    name: "history-service",
    contract: participants.EventServiceBoth.participant,
  });
  const writers = [];
  for (let i = 0; i < 4; i++)
    writers.push(
      await runtime.connectClient({
        name: "producer-" + i,
        contract: apps.Alpha.request,
      }),
    );
  const operator = await runtime.connectClient({
    name: "operator",
    contract: studyApps.Reader.request,
  });
  const nc = await runtime.connectNats();
  try {
    const { streams } = await jetstreamManager(nc);
    const initial = await streams.info("trellis");
    assert.equal(initial.config.max_age, 90 * 86400 * 1e9);
    assert.equal(initial.state.messages, 0);
    const sizes = async () =>
      (
        await rows(`SELECT pg_table_size(relid) AS heap, pg_indexes_size(relid) AS indexes,
   pg_total_relation_size('trellis_events.event_sources') AS sources,
   (SELECT count(*) FROM trellis_events.event_sources) AS source_count,
   n_dead_tup AS estimated_dead,autovacuum_count AS autovac, vacuum_count AS manual,
   (SELECT json_object_agg(indexrelname,pg_relation_size(indexrelid)) FROM pg_stat_user_indexes i WHERE i.relid=t.relid) AS by_index
   FROM pg_stat_user_tables t WHERE relid='trellis_events.events'::regclass`)
      )[0];
    const base = await sizes();
    async function publish(writer, first, count) {
      const start = performance.now();
      for (let i = 0; i < count; i += 10) {
        await delay(Math.max(0, start + (i * 1000) / 375 - performance.now()));
        await Promise.all(
          Array.from({ length: 10 }, (_, j) =>
            writer
              .publishAlpha({
                site: "ledger-cost",
                value: String(first + i + j).padStart(55 + j * 10, "0"),
              })
              .orThrow(),
          ),
        );
      }
    }

    async function measure(window, live, targets) {
      const times = {};
      const timed = async (name, call) => {
        const start = performance.now();
        const result = await call();
        (times[name] ??= []).push(performance.now() - start);
        return result;
      };
      const recent = {
        window,
        sort: { field: "eventTime", direction: "desc" },
        page: { limit: 40 },
      };
      // Same five concurrent RPCs as the Events screen on initial load.
      for (let i = 0; i < 12; i++) {
        const [page, metrics] = await timed("panels", () =>
          Promise.all([
            timed("rows", () => operator.query(recent).orThrow()),
            timed("metrics", () => operator.metrics({ window }).orThrow()),
            operator.diagnostics({}).orThrow(),
            operator
              .consumersQuery({ order: "attention", page: { limit: 20 } })
              .orThrow(),
            operator
              .deadLettersQuery({
                state: ["dead", "replayPending", "replaying"],
                page: { limit: 20 },
              })
              .orThrow(),
          ]),
        );
        assert.equal(Number(metrics.summary.total), live);
        if (mode === "calendar") {
          assert.equal(Number(metrics.summary.uniqueSubjects), 1);
          assert.equal(
            Number(metrics.summary.byVerificationStatus.verified),
            100,
          );
          assert.equal(Number(metrics.summary.integrityExceptions), live - 100);
          assert.equal(
            metrics.buckets.reduce((n, b) => n + Number(b.total), 0),
            live,
          );
        }
        assert.equal(page.items.length, 40);
        assert(page.page.nextCursor);
        const next = await timed("next", () =>
          operator
            .query({
              ...recent,
              page: { limit: 40, cursor: page.page.nextCursor },
            })
            .orThrow(),
        );
        assert.equal(
          new Set([...page.items, ...next.items].map((x) => x.eventId)).size,
          80,
        );
        const largest = await timed("largest", () =>
          operator
            .query({
              ...recent,
              sort: { field: "payloadSize", direction: "desc" },
            })
            .orThrow(),
        );
        assert.equal(largest.items.length, 40);
        assert(largest.items.every((x) => Number(x.payloadSizeBytes) === 178));
        const { id, seq } = targets[i];
        const found = await timed("suffix", () =>
          operator.query({ ...recent, search: id.slice(-14) }).orThrow(),
        );
        assert(found.items.some((x) => x.eventId === id));
        const { event } = await timed("inspect", () =>
          operator.inspect({ eventId: id }).orThrow(),
        );
        assert.equal(Number(event.row.streamSequence), seq);
        assert.equal(
          JSON.parse(Buffer.from(event.payload).toString()).site,
          "ledger-cost",
        );
      }
      return times;
    }

    // Independent query-only experiment. Use real signed publications for
    // inspection and synthetic metadata for the calendar distribution.
    if (mode === "calendar") {
      assert.equal(duration, 90);
      assert(daily >= 7200 && daily % 24 === 0);
      await publish(writers[0], 0, 100);
      const targets = await runtime.waitFor(async () => {
        const entries = await rows(
          "SELECT event_id AS id, stream_sequence AS seq FROM trellis_events.events WHERE verification_status='verified' ORDER BY stream_sequence",
        );
        return entries.length === 100 && entries;
      });
      // Half-hour centers give exact expected totals throughout each query
      // pass. Use the tenant, subject and API from this isolated installation.
      const count = daily * 90;
      const publishers = Number(process.env.CALENDAR_PUBLISHERS ?? 1);
      assert(
        Number.isSafeInteger(publishers) &&
          publishers >= 1 &&
          publishers <= count - 100,
      );
      await sql(`INSERT INTO trellis_events.event_sources
        (tenant_id,fingerprint,subject,owner_contract_id,owner_event_name,publisher_instance_id)
        SELECT tenant_id,sha256(('calendar-'||j)::bytea),subject,owner_contract_id,owner_event_name,
               'calendar-'||j
        FROM (SELECT * FROM trellis_events.event_sources LIMIT 1) original
        CROSS JOIN generate_series(0,${publishers}-1) j`);
      const [anchor] = await rows(
        "SELECT floor(extract(epoch from now())) AS seconds",
      );
      for (let offset = 0; offset < count; offset += daily * 5) {
        await sql(`INSERT INTO trellis_events.events
         (tenant_id,stream_sequence,event_id,event_time,event_time_ns,source_id,resolution,
          verification_status,payload_size_bytes,message_digest,header_count,projected_at_ns)
         SELECT tenant_id,i,'EV'||lpad(i::text,26,'0'),
           to_char(to_timestamp(stamp) AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"'),
           stamp*1000000000::bigint,source_id,'resolved','missing-proof',
           88+10*(i%10),sha256(i::text::bytea),8,stamp*1000000000::bigint
         FROM trellis_events.event_sources CROSS JOIN
           (SELECT i, ${anchor.seconds} - ((${count}-i)/${daily / 24})*3600 - 1800 AS stamp
            FROM generate_series(${Math.max(101, offset + 1)},${offset + daily * 5}) i) sample
         WHERE fingerprint=sha256(('calendar-'||(i % ${publishers}))::bytea)`);
      }
      await sql("VACUUM (ANALYZE) trellis_events.events");
      const [actual] = await rows(
        "SELECT count(*) AS total FROM trellis_events.events",
      );
      assert.equal(actual.total, count);
      const size = await sizes();
      assert.equal(size.source_count, publishers + 1);
      for (const [window, hours] of [
        ["1h", 1],
        ["24h", 24],
        ["7d", 168],
      ]) {
        const matches = 100 + (hours * daily) / 24;
        const ms = await measure(window, matches, targets);
        appendFileSync(
          file,
          JSON.stringify({
            mode,
            daily,
            window,
            matches,
            live: count,
            ...size,
            ms,
          }) + "\n",
        );
      }
      return;
    }

    const cohorts = [];
    let last = initial.state.last_seq,
      expired = 0;
    for (let day = 1; day <= duration; day++) {
      // Retire one connection after 30 days to exercise source cleanup.
      const writer = writers[day <= 30 ? 0 : 1 + (day % 3)];
      await publish(writer, (day - 1) * daily, daily);
      const info = await streams.info("trellis");
      const end = info.state.last_seq;
      assert.equal(end - last, daily);
      await runtime.waitFor(
        async () =>
          (
            await rows(
              `SELECT events_stream_sequence AS projected FROM trellis_events.projection_checkpoints WHERE events_stream_sequence >= ${end}`,
            )
          ).length === 1,
        { intervalMs: 60, timeoutMs: 60000 },
      );
      await sql(`INSERT INTO retention_cohorts SELECT ${day},tenant_id,min(projected_at_ns),max(projected_at_ns)
     FROM trellis_events.events WHERE stream_sequence > ${last} AND stream_sequence <= ${end}
     GROUP BY tenant_id HAVING count(*)=${daily} AND bool_and(verification_status='verified')`);
      const [cohort] =
        await rows(`SELECT event_id AS id,stream_sequence AS seq,subject FROM trellis_events.event_details JOIN retention_cohorts USING (tenant_id)
    WHERE day=${day} AND stream_sequence=${last + 1}`);
      assert(cohort, `day ${day} did not project ${daily} verified Events`);
      assert.equal(cohort.subject, subject);
      cohorts.push(cohort);
      last = end;
      let pruneMs = 0;
      if (day > 90) {
        const old = cohorts.shift();
        const purged = await streams.purge("trellis", { seq: cohorts[0].seq });
        assert.equal(purged.purged, daily);
        const result = JSON.parse(
          (await run(driver, [new URL(db).port, String(day)])).stdout,
        );
        assert.equal(result.removed, daily);
        pruneMs = result.ms;
        expired += result.removed;
        if (day === 91 || day % 90 === 0) {
          assert.equal(
            await streams.getMessage("trellis", { seq: old.seq }),
            null,
          );
          const missing = await operator.inspect({ eventId: old.id });
          assert(missing.isErr());
          assert.equal(missing.error.remoteError.type, "NotFoundError");
        }
      }
      if (mode === "weekly" && day % 7 === 0) {
        await sql("VACUUM (ANALYZE) trellis_events.events");
        await sql("VACUUM (ANALYZE) trellis_events.event_sources");
      }
      if (day % 5 !== 0 && day !== 91 && day !== duration) continue;
      const live = Math.min(90, day) * daily;
      const [check] = await rows(
        `SELECT count(*) AS n,min(stream_sequence) AS oldest,max(stream_sequence) AS newest FROM trellis_events.events`,
      );
      assert.deepEqual(check, {
        n: live,
        oldest: cohorts[0].seq,
        newest: last,
      });
      const state = (await streams.info("trellis")).state;
      assert.equal(state.messages, live);
      const size = await sizes();
      const sample = {
        mode,
        daily,
        day,
        live,
        expired,
        pruneMs,
        ...size,
        bytes:
          size.heap +
          size.indexes +
          size.sources -
          base.heap -
          base.indexes -
          base.sources,
        brokerBytes: state.bytes,
      };
      if (day === 30 || day % 90 === 0 || day === duration) {
        sample.ms = await measure("1h", live, cohorts);
      }
      appendFileSync(file, JSON.stringify(sample) + "\n");
      if (day % 30 === 0)
        console.error(day, sample.live, sample.bytes, sample.autovac);
    }
  } finally {
    await Promise.all([
      nc.close(),
      operator.connection.close(),
      ...writers.map((w) => w.connection.close()),
    ]);
  }
});
