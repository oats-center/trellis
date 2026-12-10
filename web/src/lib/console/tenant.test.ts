import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  ADMIN_SCOPE_EXTENSION,
  TENANT_EXTENSION,
  decomposeByteQuota,
  isSystemOnlyRoute,
  loadAllTenants,
  parseAdminScope,
  parseByteQuota,
  parseCountQuota,
  parseSessionTenant,
  routeUsesTenantScope,
} from "./tenant.ts";

describe("console tenant scope helpers", () => {
  it("parses trellis.adminScope.v1 from authority extensions", () => {
    const parsed = parseAdminScope({
      authorityDigest: "sha256:test",
      capabilities: [],
      actions: [],
      extensions: {
        [ADMIN_SCOPE_EXTENSION]: {
          system: false,
          tenants: {
            "krishi-dev": ["trellis.auth.v1:roles.manage"],
          },
        },
      },
    });
    assert.deepEqual(parsed, {
      system: false,
      tenants: {
        "krishi-dev": ["trellis.auth.v1:roles.manage"],
      },
    });
  });

  it("returns null when adminScope extension is absent", () => {
    assert.equal(parseAdminScope(null), null);
    assert.equal(
      parseAdminScope({
        authorityDigest: "sha256:test",
        capabilities: [],
        actions: [],
      }),
      null,
    );
  });

  it("parses trellis.tenant.v1 from object and string authority extensions", () => {
    assert.equal(
      parseSessionTenant({
        authorityDigest: "sha256:test",
        capabilities: [],
        actions: [],
        extensions: { [TENANT_EXTENSION]: { tenantId: "staging" } },
      }),
      "staging",
    );
    assert.equal(
      parseSessionTenant({
        authorityDigest: "sha256:test",
        capabilities: [],
        actions: [],
        extensions: { [TENANT_EXTENSION]: "prod" },
      }),
      "prod",
    );
    assert.equal(parseSessionTenant(null), null);
  });

  it("classifies system-only and tenant-scoped routes accurately", () => {
    assert.equal(isSystemOnlyRoute("/admin/tenants"), true);
    assert.equal(isSystemOnlyRoute("/admin/sign-in/appearance"), true);
    assert.equal(isSystemOnlyRoute("/admin/roles"), false);
    assert.equal(routeUsesTenantScope("/console/admin/services"), true);
    assert.equal(routeUsesTenantScope("/console/admin/tenants"), false);
    assert.equal(routeUsesTenantScope("/console/profile"), false);
  });

  it("paginates across nextCursor pages when loading all tenants (#259)", async () => {
    const requestedCursors: (string | undefined)[] = [];
    const result = await loadAllTenants(async (page) => {
      requestedCursors.push(page.cursor);
      if (page.cursor === undefined) {
        return {
          items: [
            { tenantId: "system", title: "System", state: "active" },
            { tenantId: "default", title: "Default", state: "active" },
          ],
          page: { nextCursor: "cursor-2" },
        };
      }
      if (page.cursor === "cursor-2") {
        return {
          items: [{ tenantId: "staging", title: "Staging", state: "active" }],
          page: { nextCursor: "cursor-3" },
        };
      }
      return {
        items: [{ tenantId: "prod", title: "Production", state: "active" }],
        page: {},
      };
    });

    assert.equal(result.complete, true);
    assert.deepEqual(requestedCursors, [undefined, "cursor-2", "cursor-3"]);
    assert.deepEqual(
      result.tenants.map((t) => t.tenantId),
      ["default", "staging", "prod"],
    );
  });

  it("stops and marks incomplete on repeated tenant pagination cursors (#259)", async () => {
    const result = await loadAllTenants(async () => ({
      items: [{ tenantId: "default", title: "Default", state: "active" }],
      page: { nextCursor: "loop" },
    }));
    assert.equal(result.complete, false);
    assert.ok(result.error instanceof Error);
  });

  it("preserves exact byte caps and clears blank quotas to unlimited (#258)", () => {
    // Exact non-MiB byte values stay exact instead of rounding to 1 MiB.
    assert.deepEqual(decomposeByteQuota(1500000n), {
      value: "1500000",
      unit: "B",
    });
    assert.deepEqual(decomposeByteQuota(524288n), {
      value: "512",
      unit: "KiB",
    });
    assert.deepEqual(decomposeByteQuota(1073741824n), {
      value: "1",
      unit: "GiB",
    });
    assert.deepEqual(decomposeByteQuota(undefined), {
      value: "",
      unit: "MiB",
    });

    // Round-trip exactness.
    for (const sample of [1n, 1536n, 524288n, 1500000n, 1073741824n]) {
      const decomposed = decomposeByteQuota(sample);
      const reparsed = parseByteQuota(
        decomposed.value,
        decomposed.unit,
        "Max storage",
      );
      assert.deepEqual(reparsed, { ok: true, value: sample });
    }

    // Blank input clears the quota.
    assert.deepEqual(parseByteQuota("   ", "MiB", "Max storage"), {
      ok: true,
      value: undefined,
    });
    assert.deepEqual(parseCountQuota("", "Max streams"), {
      ok: true,
      value: undefined,
    });

    // Invalid inputs are rejected instead of silently dropped.
    assert.equal(parseByteQuota("0", "MiB", "Max storage").ok, false);
    assert.equal(parseByteQuota("-5", "B", "Max storage").ok, false);
    assert.equal(parseByteQuota("1.5", "MiB", "Max storage").ok, false);
    assert.equal(parseCountQuota("0", "Max connections").ok, false);
  });
});
