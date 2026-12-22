import assert from "node:assert/strict";
import { test } from "node:test";
import { Kvm } from "@nats-io/kv";
import { TrellisService } from "@oatscenter/trellis/service";
import {
  apis,
  participants,
} from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";

test("admission reuses the retained catalog and repairs missing or replaced material", async () => {
  await withTrellisRuntime(async (runtime) => {
    const participant = participants.PositionSource.participant;
    const { seed } = await runtime.registerService({
      name: "tracker",
      contract: participant,
    });
    const connect = () =>
      TrellisService.connect({
        participant,
        seed,
        trellisUrl: runtime.trellisUrl,
      }).orThrow();
    const first = await connect();
    await first.stop();
    const broker = await runtime.connectNats();
    try {
      const material = await new Kvm(broker).open("TRELLIS_AUTH_MATERIAL");
      const keys = await Array.fromAsync(await material.keys("api.*"));
      const entries = await Promise.all(keys.map((key) => material.get(key)));
      const catalog = entries.find(
        (entry) =>
          entry?.operation === "PUT" &&
          entry.json<{ apiId: string }>().apiId === apis.positions.API.identity,
      );
      assert(catalog);
      // A key and a matching byte count alone do not identify a signed snapshot.
      for (const change of ["purge", "unchanged", "replace"]) {
        const prior = await material.get(catalog.key);
        assert(prior);
        if (change === "purge") {
          await material.purge(catalog.key);
          assert.notEqual((await material.get(catalog.key))?.operation, "PUT");
        } else if (change === "replace") {
          const changed = Uint8Array.from(catalog.value);
          changed[0] ^= 1;
          await material.put(catalog.key, changed);
        }
        const next = await connect();
        try {
          const restored = await material.get(catalog.key);
          assert(restored);
          assert.deepEqual(restored.value, catalog.value);
          if (change === "unchanged")
            assert.equal(restored.revision, prior.revision);
          await next
            .publishPosition({ site: "depot", value: change })
            .orThrow();
        } finally {
          await next.stop();
        }
      }
    } finally {
      await broker.close();
    }
  });
});
